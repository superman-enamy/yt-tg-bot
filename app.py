"""FastAPI + Pyrogram Telegram bot powered by yt-dlp with dynamic quality & format selection."""

import asyncio

try:
    asyncio.get_running_loop()
except RuntimeError:
    asyncio.set_event_loop(asyncio.new_event_loop())

import contextlib
import glob
import math
import os
import re
import shutil
import tempfile
import threading
import time
import uuid
from dataclasses import dataclass
from typing import Optional

from dotenv import load_dotenv
from fastapi import FastAPI
from pyrogram import Client, filters
from pyrogram.errors import FloodWait, MessageNotModified
from pyrogram.types import CallbackQuery, InlineKeyboardButton, InlineKeyboardMarkup, Message

from downloader import (
    JobCancelledError,
    PlaylistEntry,
    PlaylistInfo,
    VideoFormatsInfo,
    canonical_playlist_url,
    download_media,
    extract_playlist_id,
    extract_video_id,
    get_cookie_source_label,
    inspect_playlist_entries,
    inspect_video_formats,
)

load_dotenv()

API_ID = os.environ.get("API_ID")
API_HASH = os.environ.get("API_HASH")
BOT_TOKEN = os.environ.get("BOT_TOKEN")
MAX_TELEGRAM_UPLOAD_BYTES = 2000 * 1024 * 1024

WORK_ROOT = os.environ.get("WORK_DIR") or os.path.join(os.path.dirname(os.path.abspath(__file__)), "work")
TMP_ROOT = os.path.join(WORK_ROOT, "tmp")
CACHE_ROOT = os.path.join(WORK_ROOT, ".cache")
os.makedirs(TMP_ROOT, exist_ok=True)
os.makedirs(CACHE_ROOT, exist_ok=True)
os.environ["TMPDIR"] = TMP_ROOT
os.environ["TEMP"] = TMP_ROOT
os.environ["TMP"] = TMP_ROOT
os.environ["XDG_CACHE_HOME"] = CACHE_ROOT
os.environ["DENO_DIR"] = os.path.join(CACHE_ROOT, "deno")
tempfile.tempdir = TMP_ROOT

QUALITY_ALIASES = {
    "8k": "4320",
    "4320": "4320",
    "4k": "2160",
    "2160": "2160",
    "2k": "1440",
    "1440": "1440",
    "1080": "1080",
    "720": "720",
    "480": "480",
    "360": "360",
    "240": "240",
    "144": "144",
    "mp3": "mp3",
}

app = FastAPI()
bot: Optional[Client] = None
bot_start_task: Optional[asyncio.Task] = None
MAX_PARALLEL_DOWNLOADS = max(1, int(os.environ.get("MAX_PARALLEL_DOWNLOADS", "2")))
MAX_PARALLEL_UPLOADS = max(1, int(os.environ.get("MAX_PARALLEL_UPLOADS", "2")))
MAX_BUFFERED_DISK_JOBS = MAX_PARALLEL_DOWNLOADS + MAX_PARALLEL_UPLOADS
download_semaphore = asyncio.Semaphore(MAX_PARALLEL_DOWNLOADS)
upload_semaphore = asyncio.Semaphore(MAX_PARALLEL_UPLOADS)
disk_slots = asyncio.Semaphore(MAX_BUFFERED_DISK_JOBS)
BACKGROUND_TASKS: set[asyncio.Task] = set()
PENDING_PLAYLISTS: dict[str, tuple[PlaylistInfo, Optional[str], str]] = {}
PLAYLIST_QUALITY_CHOICES: list[tuple[str, str, str]] = [
    ("2160", "mp4", "4K"),
    ("2160", "webm", "4K"),
    ("1440", "mp4", "2K"),
    ("1440", "webm", "2K"),
    ("1080", "mp4", "1080p"),
    ("1080", "webm", "1080p"),
    ("720", "mp4", "720p"),
    ("720", "webm", "720p"),
    ("480", "mp4", "480p"),
    ("480", "webm", "480p"),
    ("360", "mp4", "360p"),
    ("mp3", "mp3", "MP3 Audio"),
]


@dataclass
class JobControl:
    """Cancellation handle shared across queued, download, FFmpeg, upload, and playlist tasks."""

    job_id: str
    cancel_async: asyncio.Event
    cancel_thread: threading.Event
    child_jobs: list["JobControl"]
    parent_job: Optional["JobControl"] = None
    target_url: str = ""
    target_title: str = ""

    @classmethod
    def create(
        cls,
        parent: Optional["JobControl"] = None,
        target_url: str = "",
        target_title: str = "",
    ) -> "JobControl":
        job_id = uuid.uuid4().hex[:10]
        ctrl = cls(
            job_id=job_id,
            cancel_async=asyncio.Event(),
            cancel_thread=threading.Event(),
            child_jobs=[],
            parent_job=parent,
            target_url=target_url,
            target_title=target_title,
        )
        ACTIVE_JOBS[job_id] = ctrl
        if parent is not None:
            parent.child_jobs.append(ctrl)
            if parent.is_cancelled():
                ctrl.cancel()
        return ctrl

    def is_cancelled(self) -> bool:
        return self.cancel_async.is_set() or (self.parent_job is not None and self.parent_job.is_cancelled())

    def cancel(self) -> None:
        self.cancel_async.set()
        self.cancel_thread.set()
        for child in list(self.child_jobs):
            child.cancel()

    def cleanup(self) -> None:
        ACTIVE_JOBS.pop(self.job_id, None)


def _format_job_context(title: str = "", url: str = "", icon: str = "🎬") -> str:
    """Format title + source link on one compact line by hyperlinking the title."""
    clean_title = re.sub(r"[\r\n\t]+", " ", title or "").strip()[:160]
    safe_label = clean_title.replace("[", "(").replace("]", ")").replace("`", "'")
    clean_url = (url or "").strip().replace(")", "%29")
    if safe_label and clean_url:
        return f"{icon} [{safe_label}]({clean_url})"
    if safe_label:
        return f"{icon} {safe_label}"
    if clean_url:
        return f"🔗 {clean_url}"
    return ""


def _format_cancel_notice(
    header: str,
    title: str = "",
    url: str = "",
    footer: str = "🧹 Temp files cleaned.",
    icon: str = "🎬",
) -> str:
    """Format a clear cancellation message showing the hyperlinked title/link that was stopped."""
    lines = [header]
    ctx = _format_job_context(title=title, url=url, icon=icon)
    if ctx:
        lines.append(ctx)
    if footer:
        lines.append(footer)
    return "\n".join(lines)


ACTIVE_JOBS: dict[str, JobControl] = {}


@dataclass
class BatchItem:
    """Normalized video or playlist request parsed from a user message line."""

    kind: str  # "video" or "playlist"
    url: str
    item_id: str
    spec: Optional[tuple[str, str, str]]
    range_str: Optional[str] = None


def _safe_video_filename(title: str) -> str:
    """Build a Telegram-friendly .mp4 filename from a video title."""
    cleaned = re.sub(r'[\\/:*?"<>|\r\n\t]+', " ", title or "").strip(" .")
    cleaned = re.sub(r"\s+", " ", cleaned)[:80].strip(" .")
    return f"{cleaned or 'video'}.mp4"


def _format_quality_label(width: int, height: int, requested_quality: Optional[str] = None) -> str:
    """Determine clean human-readable video quality (e.g. 480p, 1080p, 4K) from dimensions."""
    if width > 0 and height > 0:
        short_side = min(width, height)
        long_side = max(width, height)
        if long_side >= 7000 or short_side >= 4000:
            return "8K (4320p)"
        if long_side >= 3600 or short_side >= 2000:
            return "4K (2160p)"
        if long_side >= 2400 or short_side >= 1350:
            return "2K (1440p)"
        if long_side >= 1800 or short_side >= 1000:
            return "1080p"
        if long_side >= 1200 or short_side >= 680:
            return "720p"
        if long_side >= 800 or short_side >= 440:
            return "480p"
        if long_side >= 600 or short_side >= 330:
            return "360p"
        if long_side >= 400 or short_side >= 220:
            return "240p"
        return f"{short_side}p"

    if requested_quality and str(requested_quality).isdigit():
        q = int(requested_quality)
        if q == 4320:
            return "8K (4320p)"
        if q == 2160:
            return "4K (2160p)"
        if q == 1440:
            return "2K (1440p)"
        return f"{q}p"
    return "HD"


def _build_media_caption(title: str, quality_text: str, file_size: int, is_audio: bool) -> str:
    """Build a clean Telegram caption with title, quality, and size (no URL or format clutter)."""
    safe_title = (title or ("Audio" if is_audio else "Video")).strip()[:880]
    size_text = format_bytes(file_size)
    if is_audio:
        return f"🎵 **{safe_title}**\n\n🎧 **Quality:** {quality_text}\n📦 **Size:** {size_text}"
    return f"🎬 **{safe_title}**\n\n📊 **Quality:** {quality_text}\n📦 **Size:** {size_text}"


_RES_TOKEN = r"(8k|4320|4k|2160|2k|1440|1080|720|480|360|240|144)"
_QUALITY_FLAG_RE = re.compile(
    rf"(?:^|\s)-q\s*(?:"
    rf"(?P<pre_fmt>webm|mp4)\s+(?P<pre_res>{_RES_TOKEN})p?\b"
    rf"|(?P<res>{_RES_TOKEN})p?(?:(?P<attached_fmt>w|webm|mp4)\b|(?:\s+(?P<spaced_fmt>webm|mp4)\b))?"
    rf"|(?P<only_fmt>webm|mp4|mp3)\b"
    rf")",
    re.IGNORECASE,
)


def _parse_quality_flag(text: str) -> tuple[Optional[tuple[str, str, str]], str]:
    """Parse `-q` flag (including `480p webm`, `1080w`, `webm`, `mp3`) and return ((quality, mode, label), rest)."""
    match = _QUALITY_FLAG_RE.search(text or "")
    if not match:
        return None, (text or "").strip()

    only_fmt = match.group("only_fmt")
    if only_fmt:
        fmt = only_fmt.lower()
        if fmt == "mp3":
            spec = ("mp3", "mp3", "MP3")
        elif fmt == "webm":
            spec = ("2160", "webm", "WEBM")
        else:
            spec = ("2160", "mp4", "MP4")
    else:
        raw_res = (match.group("pre_res") or match.group("res")).lower()
        raw_fmt = (match.group("pre_fmt") or match.group("attached_fmt") or match.group("spaced_fmt") or "mp4").lower()
        mode = "webm" if raw_fmt in ("w", "webm") else "mp4"
        quality = QUALITY_ALIASES[raw_res]
        res_label = raw_res.upper() if raw_res.endswith("k") else f"{raw_res}P"
        label = f"{res_label} WEBM" if mode == "webm" else res_label
        spec = (quality, mode, label)

    remainder = re.sub(r"\s+", " ", text[: match.start()] + " " + text[match.end() :]).strip()
    return spec, remainder


_YOUTUBE_URL_RE = re.compile(
    r"(?:https?://)?(?:(?:www|m|music)\.)?(?:youtube\.com|youtu\.be)/\S+",
    re.IGNORECASE,
)
_RANGE_FLAG_RE = re.compile(
    r"(?:^|\s)(?:-r|--range)\s*(\d{1,5})(?:\s*(?:-|to|\.\.|:)\s*(\d{1,5}))?(?=\s|$)",
    re.IGNORECASE,
)
_RANGE_PLAIN_RE = re.compile(
    r"(?:^|\s)(?:from\s+)?(\d{1,5})\s*(?:-|to|\.\.|:)\s*(\d{1,5})(?=\s|$)",
    re.IGNORECASE,
)


def _parse_range_flag(text: str) -> tuple[Optional[str], str]:
    """Parse playlist range like '41-60', 'from 41 to 60', or '-r 41-60' into 'start-end'."""
    raw = (text or "").strip()
    if not raw:
        return None, ""
    for pattern in (_RANGE_FLAG_RE, _RANGE_PLAIN_RE):
        match = pattern.search(raw)
        if not match:
            continue
        start = max(1, int(match.group(1)))
        end = int(match.group(2)) if match.group(2) else start
        if end < start:
            start, end = end, start
        range_str = f"{start}" if (match.group(2) is None and pattern is _RANGE_FLAG_RE) else f"{start}-{end}"
        remainder = re.sub(r"\s+", " ", raw[: match.start()] + " " + raw[match.end() :]).strip()
        return range_str, remainder
    return None, raw


def _extract_youtube_token(line: str) -> tuple[Optional[str], str]:
    """Extract the first YouTube URL token (if any) and return (clean_url, remaining_text)."""
    match = _YOUTUBE_URL_RE.search(line or "")
    if not match:
        return None, (line or "").strip()
    token = match.group(0).rstrip(".,;:!?)\"'`")
    if not token.lower().startswith(("http://", "https://")):
        token = f"https://{token}"
    remainder = re.sub(r"\s+", " ", line[: match.start()] + " " + line[match.end() :]).strip()
    return token, remainder


def _parse_batch_requests(text: str) -> list[BatchItem]:
    """Parse single/multi-line video or playlist requests with optional `-q` and range flags."""
    lines = [line.strip() for line in (text or "").splitlines() if line.strip()]
    raw_items: list[BatchItem] = []
    default_spec: Optional[tuple[str, str, str]] = None
    default_range: Optional[str] = None

    for line in lines:
        url_token, non_url_text = _extract_youtube_token(line)
        spec, after_q = _parse_quality_flag(non_url_text)
        range_str, _ = _parse_range_flag(after_q)

        if not url_token:
            if spec:
                default_spec = spec
            if range_str:
                default_range = range_str
            continue

        pid = extract_playlist_id(url_token)
        vid = extract_video_id(url_token)
        is_explicit_playlist = bool(pid and ("/playlist" in url_token.lower() or not vid or range_str))
        if is_explicit_playlist and pid:
            raw_items.append(
                BatchItem(
                    kind="playlist",
                    url=canonical_playlist_url(pid),
                    item_id=pid,
                    spec=spec,
                    range_str=range_str,
                )
            )
        elif vid:
            raw_items.append(
                BatchItem(
                    kind="video",
                    url=url_token,
                    item_id=vid,
                    spec=spec,
                    range_str=range_str,
                )
            )

    resolved: list[BatchItem] = []
    for item in raw_items:
        eff_spec = item.spec or default_spec
        eff_range = item.range_str or default_range
        if item.kind == "video" and extract_playlist_id(item.url) and eff_range:
            pid = extract_playlist_id(item.url) or item.item_id
            resolved.append(
                BatchItem(
                    kind="playlist",
                    url=canonical_playlist_url(pid),
                    item_id=pid,
                    spec=eff_spec,
                    range_str=eff_range,
                )
            )
        else:
            resolved.append(
                BatchItem(
                    kind=item.kind,
                    url=item.url,
                    item_id=item.item_id,
                    spec=eff_spec,
                    range_str=eff_range,
                )
            )
    return resolved


def _make_work_dir(prefix: str) -> str:
    """Create an isolated per-job directory under disk-backed WORK_ROOT."""
    path = os.path.join(WORK_ROOT, f"{prefix}_{uuid.uuid4().hex}")
    os.makedirs(path, exist_ok=True)
    return path


def generate_progress_bar(percentage: float) -> str:
    """Render a compact 10-segment ASCII progress bar."""
    clamped = max(0.0, min(100.0, percentage))
    filled = int(math.floor(clamped / 10))
    bar = "█" * filled + "▒" * (10 - filled)
    return f"[{bar}] {clamped:.1f}%"


def format_bytes(size: float) -> str:
    """Format byte counts into human-readable units."""
    power = 1024.0
    n = 0
    units = {0: "", 1: "K", 2: "M", 3: "G", 4: "T"}
    value = float(size)
    while value >= power and n < 4:
        value /= power
        n += 1
    return f"{value:.2f} {units[n]}B"


def format_short_size(num_bytes: int) -> str:
    """Format byte counts compactly for inline keyboard buttons."""
    if num_bytes <= 0:
        return ""
    if num_bytes >= 1024 ** 3:
        return f"{num_bytes / (1024 ** 3):.1f}GB"
    if num_bytes >= 1024 ** 2:
        return f"{num_bytes / (1024 ** 2):.0f}MB"
    return f"{max(1, num_bytes // 1024)}KB"


def format_duration(seconds: int) -> str:
    """Format duration seconds as HH:MM:SS or MM:SS."""
    if seconds <= 0:
        return "0:00"
    mins, secs = divmod(seconds, 60)
    hours, mins = divmod(mins, 60)
    if hours:
        return f"{hours}:{mins:02d}:{secs:02d}"
    return f"{mins}:{secs:02d}"


def build_dynamic_keyboard(info: VideoFormatsInfo) -> InlineKeyboardMarkup:
    """Build inline buttons grouped by resolution with format (MP4/WEBM) and size."""
    rows: list[list[InlineKeyboardButton]] = []
    by_res: dict[int, list] = {}
    for opt in info.options:
        by_res.setdefault(opt.resolution, []).append(opt)

    for res in sorted(by_res.keys(), reverse=True):
        row: list[InlineKeyboardButton] = []
        for opt in by_res[res]:
            cb = f"dl|{info.video_id}|{opt.format_id}|{opt.mode}"
            if len(cb.encode("utf-8")) > 64 or "|" in opt.format_id:
                continue
            size_txt = format_short_size(opt.estimated_bytes)
            over_limit = opt.estimated_bytes > MAX_TELEGRAM_UPLOAD_BYTES
            icon = "⚠️" if over_limit else ("🎬" if opt.ext == "mp4" else "🎞")
            ext_upper = opt.ext.upper()
            text = f"{icon} {opt.label} · {ext_upper}" + (f" · {size_txt}" if size_txt else "")
            row.append(InlineKeyboardButton(text, callback_data=cb))
        if row:
            rows.append(row)

    if not rows:
        rows.append([
            InlineKeyboardButton("🎬 Best · MP4", callback_data=f"dl|{info.video_id}|best|mp4"),
        ])

    mp3_size = format_short_size(info.mp3_bytes)
    mp3_label = "🎵 MP3 Audio" + (f" · ~{mp3_size}" if mp3_size else "")
    rows.append([InlineKeyboardButton(mp3_label, callback_data=f"dl|{info.video_id}|best|mp3")])
    rows.append([InlineKeyboardButton("❌ Cancel", callback_data=f"dismiss|v|{info.video_id}")])

    return InlineKeyboardMarkup(rows)


def build_playlist_keyboard(pl_key: str) -> InlineKeyboardMarkup:
    """Build inline quality/format picker buttons for a playlist batch."""
    rows: list[list[InlineKeyboardButton]] = []
    current_row: list[InlineKeyboardButton] = []
    for quality, mode, title in PLAYLIST_QUALITY_CHOICES:
        if mode == "mp3":
            btn_text = f"🎵 {title}"
        else:
            icon = "🎬" if mode == "mp4" else "🎞"
            btn_text = f"{icon} {title} · {mode.upper()}"
        cb = f"pl|{pl_key}|{quality}|{mode}"
        current_row.append(InlineKeyboardButton(btn_text, callback_data=cb))
        if len(current_row) == 2:
            rows.append(current_row)
            current_row = []
    if current_row:
        rows.append(current_row)
    rows.append([InlineKeyboardButton("❌ Cancel", callback_data=f"dismiss|{pl_key}")])
    return InlineKeyboardMarkup(rows)


def _build_cancel_markup(job: JobControl) -> InlineKeyboardMarkup:
    """Build a cancel keyboard for an active single job, playlist item, or playlist batch."""
    if job.parent_job is not None:
        return InlineKeyboardMarkup([[
            InlineKeyboardButton("❌ Cancel Video", callback_data=f"cancel|{job.job_id}"),
            InlineKeyboardButton("🛑 Cancel Playlist", callback_data=f"cancel|{job.parent_job.job_id}"),
        ]])
    return InlineKeyboardMarkup([[
        InlineKeyboardButton("❌ Cancel", callback_data=f"cancel|{job.job_id}"),
    ]])


def _build_playlist_cancel_markup(pl_job: JobControl) -> InlineKeyboardMarkup:
    """Build a cancel-all keyboard for the playlist summary message."""
    return InlineKeyboardMarkup([[
        InlineKeyboardButton("🛑 Cancel Whole Playlist", callback_data=f"cancel|{pl_job.job_id}"),
    ]])


def _spawn_task(coro) -> asyncio.Task:
    """Run a handler job asynchronously so Pyrogram's update workers stay non-blocking for unlimited queuing."""
    task = asyncio.create_task(coro)
    BACKGROUND_TASKS.add(task)

    def _done(t: asyncio.Task) -> None:
        BACKGROUND_TASKS.discard(t)
        with contextlib.suppress(asyncio.CancelledError):
            exc = t.exception()
            if exc is not None:
                print(f"Background task error: {exc}")

    task.add_done_callback(_done)
    return task


async def _safe_edit(
    status_msg: Optional[Message],
    text: str,
    reply_markup: Optional[InlineKeyboardMarkup] = None,
    retry_on_flood: bool = False,
) -> None:
    """Edit a Telegram status message while tolerating duplicate text and FloodWait."""
    if status_msg is None:
        return
    attempts = 3 if retry_on_flood else 1
    for attempt in range(attempts):
        try:
            await status_msg.edit_text(text, disable_web_page_preview=True, reply_markup=reply_markup)
            return
        except MessageNotModified:
            return
        except FloodWait as fw:
            await asyncio.sleep(int(getattr(fw, "value", 5)) + 1)
            if attempt + 1 >= attempts:
                return
        except Exception:
            return


async def _safe_reply(
    message: Message,
    text: str,
    reply_markup: Optional[InlineKeyboardMarkup] = None,
) -> Optional[Message]:
    """Reply to a Telegram message while tolerating FloodWait."""
    for _ in range(3):
        try:
            return await message.reply_text(text, disable_web_page_preview=True, reply_markup=reply_markup)
        except FloodWait as fw:
            await asyncio.sleep(int(getattr(fw, "value", 5)) + 1)
        except Exception:
            return None
    return None


async def _safe_send_message(
    client: Client,
    chat_id: int,
    text: str,
    reply_markup: Optional[InlineKeyboardMarkup] = None,
) -> Optional[Message]:
    """Send a Telegram status message, tolerating FloodWait."""
    for _ in range(3):
        try:
            return await client.send_message(chat_id, text, disable_web_page_preview=True, reply_markup=reply_markup)
        except FloodWait as fw:
            await asyncio.sleep(int(getattr(fw, "value", 5)) + 1)
        except Exception:
            return None
    return None


async def _acquire_or_cancel(semaphore: asyncio.Semaphore, cancel_async: asyncio.Event) -> bool:
    """Wait to acquire an asyncio.Semaphore without leaking permits if cancelled."""
    if cancel_async.is_set():
        return False
    acq_task = asyncio.create_task(semaphore.acquire())
    cancel_task = asyncio.create_task(cancel_async.wait())
    try:
        done, pending = await asyncio.wait({acq_task, cancel_task}, return_when=asyncio.FIRST_COMPLETED)
        for task in pending:
            task.cancel()
        for task in pending:
            with contextlib.suppress(asyncio.CancelledError):
                await task
        if cancel_async.is_set():
            if acq_task in done and not acq_task.cancelled() and acq_task.result():
                semaphore.release()
            return False
        return True
    except BaseException:
        if not acq_task.done():
            acq_task.cancel()
        elif not acq_task.cancelled() and acq_task.result():
            semaphore.release()
        if not cancel_task.done():
            cancel_task.cancel()
        raise


async def _stream_download_progress(
    status_msg: Optional[Message],
    dl_state: dict,
    stop_event: asyncio.Event,
    label: str,
    job: JobControl,
    reply_markup: Optional[InlineKeyboardMarkup] = None,
) -> None:
    """Flush latest yt-dlp download stats with title & link every 2.5s while keeping Cancel button intact."""
    last_text = ""

    async def flush_dl() -> None:
        nonlocal last_text
        if stop_event.is_set() or job.is_cancelled():
            return
        stage = dl_state.get("stage")
        if not stage:
            return
        downloaded = dl_state.get("downloaded", 0)
        total = dl_state.get("total", 0)
        speed = dl_state.get("speed", 0.0)
        eta = dl_state.get("eta", 0)
        ctx = _format_job_context(job.target_title or str(dl_state.get("title") or ""), job.target_url)
        ctx_block = f"{ctx}\n" if ctx else ""

        if stage == "processing":
            text = f"🔧 **Processing / converting ({label})...**\n{ctx}".rstrip()
        elif total > 0:
            pct = (downloaded / total) * 100.0
            meta_parts = [f"{format_bytes(downloaded)} / {format_bytes(total)}"]
            if speed > 0:
                meta_parts.append(f"{format_bytes(speed)}/s")
            if eta > 0:
                meta_parts.append(f"ETA {eta}s")
            text = (
                f"📥 **Downloading ({label})...**\n"
                f"{ctx_block}"
                f"{generate_progress_bar(pct)}\n"
                + " · ".join(meta_parts)
            )
        else:
            speed_txt = f" · {format_bytes(speed)}/s" if speed > 0 else ""
            text = (
                f"📥 **Downloading ({label})...**\n"
                f"{ctx_block}"
                f"Downloaded: {format_bytes(downloaded)}{speed_txt}"
            )

        if text == last_text:
            return
        await _safe_edit(status_msg, text, reply_markup=reply_markup)
        last_text = text

    with contextlib.suppress(asyncio.TimeoutError):
        await asyncio.wait_for(stop_event.wait(), timeout=0.5)

    while not stop_event.is_set():
        await flush_dl()
        with contextlib.suppress(asyncio.TimeoutError):
            await asyncio.wait_for(stop_event.wait(), timeout=2.5)


async def _run_cancellable_upload(coro, cancel_async: asyncio.Event):
    """Run a Pyrogram upload coroutine and abort promptly if cancel_async fires."""
    upload_task = asyncio.create_task(coro)
    cancel_task = asyncio.create_task(cancel_async.wait())
    try:
        done, _ = await asyncio.wait({upload_task, cancel_task}, return_when=asyncio.FIRST_COMPLETED)
        if not cancel_task.done():
            cancel_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await cancel_task

        if upload_task in done:
            res = await upload_task
            if cancel_async.is_set():
                raise JobCancelledError("Cancelled by user.")
            return res

        # Wait briefly for upload_progress -> stop_transmission() to unwind cleanly
        try:
            await asyncio.wait_for(upload_task, timeout=1.5)
        except asyncio.TimeoutError:
            upload_task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await upload_task
        except Exception:
            pass
        raise JobCancelledError("Cancelled by user.")
    finally:
        if not cancel_task.done():
            cancel_task.cancel()


async def execute_download(
    client: Client,
    chat_id: int,
    url: str,
    video_id: Optional[str],
    status_msg: Optional[Message],
    label: str,
    quality: Optional[str] = None,
    format_id: Optional[str] = None,
    mode: str = "mp4",
    item_prefix: str = "",
    job: Optional[JobControl] = None,
) -> str:
    """Download media via yt-dlp on disk and upload it in parallel. Returns 'ok', 'cancelled', or 'failed'."""
    own_job = job is None
    if job is None:
        job = JobControl.create(target_url=url)
    elif not job.target_url:
        job.target_url = url

    work_dir: Optional[str] = None
    dl_state: dict = {}
    display_label = f"{item_prefix}{label}"
    cancel_markup = _build_cancel_markup(job)

    def progress_cb(stats: dict) -> None:
        dl_state.update(stats)
        t = str(stats.get("title") or "").strip()
        if t and not job.target_title:
            job.target_title = t

    def status_header() -> str:
        return _format_job_context(job.target_title, job.target_url or url)

    try:
        if job.is_cancelled():
            raise JobCancelledError("Cancelled by user.")

        if status_msg is not None and (disk_slots.locked() or download_semaphore.locked()):
            ctx = status_header()
            await _safe_edit(
                status_msg,
                f"⏳ **Queued for download ({display_label})...**" + (f"\n{ctx}" if ctx else ""),
                reply_markup=cancel_markup,
            )

        if not await _acquire_or_cancel(disk_slots, job.cancel_async):
            raise JobCancelledError("Cancelled by user.")

        try:
            if not await _acquire_or_cancel(download_semaphore, job.cancel_async):
                raise JobCancelledError("Cancelled by user.")

            try:
                work_dir = _make_work_dir("yt")
                ctx = status_header()
                start_text = f"⏳ **Starting download ({display_label})...**" + (f"\n{ctx}" if ctx else "")
                if status_msg is None:
                    status_msg = await _safe_send_message(
                        client,
                        chat_id,
                        start_text,
                        reply_markup=cancel_markup,
                    )
                else:
                    await _safe_edit(
                        status_msg,
                        start_text,
                        reply_markup=cancel_markup,
                    )

                stop_dl = asyncio.Event()
                dl_task = asyncio.create_task(
                    _stream_download_progress(
                        status_msg,
                        dl_state,
                        stop_dl,
                        display_label,
                        job=job,
                        reply_markup=cancel_markup,
                    )
                )
                try:
                    result = await asyncio.to_thread(
                        download_media,
                        url,
                        video_id,
                        work_dir,
                        quality,
                        format_id,
                        mode,
                        progress_cb,
                        job.cancel_thread,
                    )
                finally:
                    stop_dl.set()
                    await dl_task
            finally:
                download_semaphore.release()

            if job.is_cancelled():
                raise JobCancelledError("Cancelled by user.")

            if result.title and not job.target_title:
                job.target_title = result.title
            file_size = os.path.getsize(result.filepath)
            if file_size > MAX_TELEGRAM_UPLOAD_BYTES:
                await _safe_edit(
                    status_msg,
                    f"❌ `{display_label}` file is `{format_bytes(file_size)}`, which exceeds Telegram's 2 GB limit. "
                    "Please pick a smaller quality or format.",
                    retry_on_flood=True,
                )
                return "failed"

            if upload_semaphore.locked():
                ctx = status_header()
                await _safe_edit(
                    status_msg,
                    f"⏳ **Queued for upload ({display_label})...**\n{ctx}",
                    reply_markup=cancel_markup,
                )

            if not await _acquire_or_cancel(upload_semaphore, job.cancel_async):
                raise JobCancelledError("Cancelled by user.")

            try:
                last_upload_time = [time.time()]
                upload_started_at = time.monotonic()

                async def upload_progress(current: int, total: int) -> None:
                    if job.is_cancelled():
                        client.stop_transmission()
                        return
                    now = time.time()
                    if now - last_upload_time[0] < 2.5 and current < total:
                        return
                    pct = (current / total) * 100.0 if total > 0 else 0.0
                    elapsed = max(0.001, time.monotonic() - upload_started_at)
                    speed = current / elapsed
                    eta = int((total - current) / speed) if (total > current and speed > 0) else 0
                    meta_parts = [f"{format_bytes(current)} / {format_bytes(total)}"]
                    if speed > 0:
                        meta_parts.append(f"{format_bytes(speed)}/s")
                    if eta > 0:
                        meta_parts.append(f"ETA {eta}s")
                    ctx = status_header()
                    text = (
                        f"📤 **Uploading ({display_label}) to Telegram...**\n"
                        f"{ctx}\n"
                        f"{generate_progress_bar(pct)}\n"
                        + " · ".join(meta_parts)
                    )
                    last_upload_time[0] = now
                    await _safe_edit(status_msg, text, reply_markup=cancel_markup)

                await _safe_edit(
                    status_msg,
                    f"📤 **Uploading ({display_label}) to Telegram...**\n{status_header()}",
                    reply_markup=cancel_markup,
                )

                if result.is_audio:
                    caption = _build_media_caption(result.title, "MP3 (192kbps)", file_size, is_audio=True)
                    audio_kwargs: dict = {
                        "chat_id": chat_id,
                        "audio": result.filepath,
                        "title": result.title,
                        "caption": caption,
                        "progress": upload_progress,
                    }
                    if result.duration > 0:
                        audio_kwargs["duration"] = result.duration
                    if result.thumb_path and os.path.exists(result.thumb_path):
                        audio_kwargs["thumb"] = result.thumb_path
                    await _run_cancellable_upload(client.send_audio(**audio_kwargs), job.cancel_async)
                else:
                    quality_text = _format_quality_label(result.width, result.height, quality)
                    caption = _build_media_caption(result.title, quality_text, file_size, is_audio=False)
                    video_kwargs: dict = {
                        "chat_id": chat_id,
                        "video": result.filepath,
                        "file_name": _safe_video_filename(result.title),
                        "caption": caption,
                        "supports_streaming": True,
                        "progress": upload_progress,
                    }
                    if result.duration > 0:
                        video_kwargs["duration"] = result.duration
                    if result.width > 0:
                        video_kwargs["width"] = result.width
                    if result.height > 0:
                        video_kwargs["height"] = result.height
                    if result.thumb_path and os.path.exists(result.thumb_path):
                        video_kwargs["thumb"] = result.thumb_path
                    await _run_cancellable_upload(client.send_video(**video_kwargs), job.cancel_async)
            finally:
                upload_semaphore.release()
        finally:
            disk_slots.release()

        if status_msg is not None:
            with contextlib.suppress(Exception):
                await status_msg.delete()
        return "ok"

    except (JobCancelledError, asyncio.CancelledError):
        if job.parent_job is not None and job.parent_job.is_cancelled():
            if status_msg is not None:
                with contextlib.suppress(Exception):
                    await status_msg.delete()
        elif status_msg is not None:
            await _safe_edit(
                status_msg,
                _format_cancel_notice(
                    f"🛑 **Cancelled** (`{display_label}`)",
                    title=job.target_title,
                    url=job.target_url or url,
                ),
                retry_on_flood=True,
            )
        return "cancelled"

    except Exception as exc:
        if job.is_cancelled():
            if job.parent_job is not None and job.parent_job.is_cancelled():
                if status_msg is not None:
                    with contextlib.suppress(Exception):
                        await status_msg.delete()
            elif status_msg is not None:
                await _safe_edit(
                    status_msg,
                    _format_cancel_notice(
                        f"🛑 **Cancelled** (`{display_label}`)",
                        title=job.target_title,
                        url=job.target_url or url,
                    ),
                    retry_on_flood=True,
                )
            return "cancelled"
        err_text = str(exc)
        if len(err_text) > 800:
            err_text = err_text[:800] + "..."
        if status_msg is None:
            status_msg = await _safe_send_message(
                client, chat_id, f"❌ **{display_label} Download / Upload failed:**\n`{err_text}`"
            )
        else:
            await _safe_edit(status_msg, f"❌ **{display_label} Download / Upload failed:**\n`{err_text}`", retry_on_flood=True)
        return "failed"
    finally:
        job.cleanup()
        if work_dir:
            shutil.rmtree(work_dir, ignore_errors=True)


async def execute_playlist_download(
    client: Client,
    chat_id: int,
    playlist_info: PlaylistInfo,
    range_str: Optional[str],
    summary_msg: Message,
    quality: str,
    mode: str,
    label: str,
    pl_job: Optional[JobControl] = None,
    playlist_url: str = "",
) -> None:
    """Download and upload all entries in a playlist/range concurrently via the 2+2 pipeline."""
    effective_url = playlist_url or (canonical_playlist_url(playlist_info.playlist_id) if playlist_info.playlist_id else "")
    if pl_job is None:
        pl_job = JobControl.create(target_url=effective_url, target_title=playlist_info.title)
    else:
        if effective_url and not pl_job.target_url:
            pl_job.target_url = effective_url
        if playlist_info.title:
            pl_job.target_title = playlist_info.title

    entries = playlist_info.entries
    range_label = range_str or f"1-{len(entries)}"
    pl_cancel_markup = _build_playlist_cancel_markup(pl_job)

    pl_header = _format_job_context(playlist_info.title, effective_url, icon="📑")
    await _safe_edit(
        summary_msg,
        f"{pl_header}\n"
        f"🎯 Range: `{range_label}` · Total: `{len(entries)}` videos · `{label}`\n"
        "⚡ Starting parallel download & upload pipeline...",
        reply_markup=pl_cancel_markup,
    )

    try:
        async def _run_entry(entry: PlaylistEntry) -> str:
            if pl_job.is_cancelled():
                return "cancelled"
            item_job = JobControl.create(parent=pl_job, target_url=entry.url, target_title=entry.title)
            return await execute_download(
                client=client,
                chat_id=chat_id,
                url=entry.url,
                video_id=entry.video_id,
                status_msg=None,
                label=label,
                quality=quality,
                mode=mode,
                item_prefix=f"#{entry.index} ",
                job=item_job,
            )

        results = await asyncio.gather(*(_run_entry(entry) for entry in entries))
        ok_count = sum(1 for r in results if r == "ok")
        cancel_count = sum(1 for r in results if r == "cancelled")
        fail_count = len(results) - ok_count - cancel_count

        if pl_job.is_cancelled():
            summary_text = (
                f"🛑 **Playlist Cancelled**\n"
                f"{pl_header}\n"
                f"🎯 Range: `{range_label}` · `{label}`\n"
                f"✅ Uploaded: `{ok_count}` · 🧹 Stopped & cleaned: `{cancel_count}`"
                + (f" · ❌ Failed: `{fail_count}`" if fail_count else "")
            )
            await _safe_edit(summary_msg, summary_text, reply_markup=None, retry_on_flood=True)
            return

        if fail_count == 0 and cancel_count == 0:
            status_line = f"✅ Completed `{ok_count}/{len(results)}` uploads!"
        else:
            parts = [f"Uploaded: `{ok_count}/{len(results)}`"]
            if cancel_count:
                parts.append(f"Cancelled: `{cancel_count}`")
            if fail_count:
                parts.append(f"Failed/Skipped: `{fail_count}`")
            status_line = "⚠️ " + " · ".join(parts)

        await _safe_edit(
            summary_msg,
            f"{pl_header}\n"
            f"🎯 Range: `{range_label}` · `{label}`\n"
            f"{status_line}",
            reply_markup=None,
            retry_on_flood=True,
        )
    finally:
        pl_job.cleanup()


def _create_bot_client() -> Client:
    """Create and configure the Pyrogram Client with parallel uploads and all handlers."""
    client = Client(
        "my_bot",
        api_id=int(API_ID),
        api_hash=API_HASH,
        bot_token=BOT_TOKEN,
        in_memory=True,
        max_concurrent_transmissions=MAX_PARALLEL_UPLOADS,
    )

    @client.on_message(filters.command("start"))
    async def start_cmd(cli: Client, message: Message) -> None:
        cookie_state = get_cookie_source_label()
        await _safe_reply(
            message,
            "👋 **YouTube Downloader Bot (yt-dlp)**\n\n"
            "Send any YouTube video or playlist link and choose quality (**up to 4K/8K**), "
            "format (**MP4 / WEBM / MP3**), or use quick commands.\n"
            "⚡ **Unlimited queue**, **2 parallel downloads + 2 parallel uploads**, "
            "**multi-line batches**, **playlist ranges** (`41-60`), instant **Cancel**, "
            "and always **streamable MP4** with **Title + Quality + Size**.\n\n"
            "**Quick commands:**\n"
            "• `https://youtu.be/... -q 1080p`\n"
            "• `https://youtu.be/... -q 480p webm` (or `-q 480w`)\n"
            "• `https://youtu.be/... -q 1080p webm` (or `-q 1080w`)\n"
            "• `https://youtube.com/playlist?list=... 41-60 -q 1080p webm`\n"
            "• `/queue` — check active & queued tasks\n"
            f"🍪 Cookies: `{cookie_state}`",
        )

    @client.on_message(filters.command(["queue", "status"]))
    async def queue_cmd(cli: Client, message: Message) -> None:
        active_dl = MAX_PARALLEL_DOWNLOADS - download_semaphore._value
        active_ul = MAX_PARALLEL_UPLOADS - upload_semaphore._value
        active_disk = MAX_BUFFERED_DISK_JOBS - disk_slots._value
        free_mb = shutil.disk_usage(WORK_ROOT).free // (1024 * 1024)
        await _safe_reply(
            message,
            "📊 **Queue & Pipeline Status**\n\n"
            f"• Active Downloads: `{active_dl} / {MAX_PARALLEL_DOWNLOADS}`\n"
            f"• Active Uploads: `{active_ul} / {MAX_PARALLEL_UPLOADS}`\n"
            f"• Disk Pipeline Slots: `{active_disk} / {MAX_BUFFERED_DISK_JOBS}`\n"
            f"• Total Active/Queued Tasks: `{len(ACTIVE_JOBS)}`\n"
            f"• Disk Free: `{free_mb} MB`\n"
            f"• Cookies: `{get_cookie_source_label()}`",
        )

    @client.on_message(filters.text & filters.regex(r"(youtube\.com|youtu\.be)"))
    async def process_video(cli: Client, message: Message) -> None:
        items = _parse_batch_requests(message.text or "")
        if not items:
            await _safe_reply(message, "❌ Could not extract a YouTube video or playlist ID from that link.")
            return

        async def _handle_item(
            item: BatchItem,
            status_msg: Optional[Message],
            job: JobControl,
            total_items: int,
            pos: int,
        ) -> None:
            if item.kind == "playlist":
                work_dir = _make_work_dir("yt_pl")
                try:
                    pl_info = await asyncio.to_thread(
                        inspect_playlist_entries,
                        item.url,
                        item.range_str,
                        work_dir,
                        job.cancel_thread,
                    )
                except JobCancelledError:
                    job.cleanup()
                    await _safe_edit(
                        status_msg,
                        _format_cancel_notice("🛑 **Playlist fetch cancelled**", url=item.url),
                        retry_on_flood=True,
                    )
                    return
                except Exception as exc:
                    job.cleanup()
                    if job.is_cancelled():
                        await _safe_edit(
                            status_msg,
                            _format_cancel_notice("🛑 **Playlist fetch cancelled**", url=item.url),
                            retry_on_flood=True,
                        )
                        return
                    err = str(exc)
                    if len(err) > 700:
                        err = err[:700] + "..."
                    await _safe_edit(status_msg, f"❌ **Failed to fetch playlist:**\n`{err}`", retry_on_flood=True)
                    return
                finally:
                    shutil.rmtree(work_dir, ignore_errors=True)

                if job.is_cancelled():
                    job.cleanup()
                    await _safe_edit(
                        status_msg,
                        _format_cancel_notice("🛑 **Playlist fetch cancelled**", url=item.url),
                        retry_on_flood=True,
                    )
                    return

                if not pl_info.entries:
                    job.cleanup()
                    rng_msg = f" for range `{item.range_str}`" if item.range_str else ""
                    await _safe_edit(status_msg, f"❌ No downloadable videos found in playlist{rng_msg}.", retry_on_flood=True)
                    return

                if item.spec:
                    quality, mode, label = item.spec
                    await execute_playlist_download(
                        cli,
                        message.chat.id,
                        pl_info,
                        item.range_str,
                        status_msg,
                        quality=quality,
                        mode=mode,
                        label=label,
                        pl_job=job,
                        playlist_url=item.url,
                    )
                    return

                job.cleanup()
                pl_key = uuid.uuid4().hex[:8]
                if len(PENDING_PLAYLISTS) >= 500:
                    PENDING_PLAYLISTS.pop(next(iter(PENDING_PLAYLISTS)))
                PENDING_PLAYLISTS[pl_key] = (pl_info, item.range_str, item.url)
                range_label = item.range_str or f"1-{len(pl_info.entries)}"
                await _safe_edit(
                    status_msg,
                    f"{_format_job_context(pl_info.title, item.url, icon='📑')}\n"
                    f"🎯 Range: `{range_label}` · Found `{len(pl_info.entries)}` videos\n\n"
                    "Choose quality & format for all selected videos:",
                    reply_markup=build_playlist_keyboard(pl_key),
                    retry_on_flood=True,
                )
                return

            item_prefix = f"[{pos}/{total_items}] " if total_items > 1 else ""
            if item.spec:
                quality, mode, label = item.spec
                await execute_download(
                    cli,
                    message.chat.id,
                    item.url,
                    item.item_id,
                    status_msg,
                    label=label,
                    quality=quality,
                    mode=mode,
                    item_prefix=item_prefix,
                    job=job,
                )
                return

            work_dir = _make_work_dir("yt_info")
            try:
                formats_info = await asyncio.to_thread(
                    inspect_video_formats,
                    item.url,
                    work_dir,
                    job.cancel_thread,
                )
                if job.is_cancelled():
                    await _safe_edit(
                        status_msg,
                        _format_cancel_notice("🛑 **Cancelled**", url=item.url),
                        retry_on_flood=True,
                    )
                    return
                keyboard = build_dynamic_keyboard(formats_info)
                dur_str = format_duration(formats_info.duration)
                await _safe_edit(
                    status_msg,
                    f"{_format_job_context(formats_info.title, item.url, icon='🎬')}\n"
                    f"⏱ Duration: `{dur_str}`\n\n"
                    "Choose quality & format:",
                    reply_markup=keyboard,
                    retry_on_flood=True,
                )
            except JobCancelledError:
                await _safe_edit(
                    status_msg,
                    _format_cancel_notice("🛑 **Cancelled**", url=item.url),
                    retry_on_flood=True,
                )
            except Exception as exc:
                if job.is_cancelled():
                    await _safe_edit(
                        status_msg,
                        _format_cancel_notice("🛑 **Cancelled**", url=item.url),
                        retry_on_flood=True,
                    )
                    return
                err = str(exc)
                if len(err) > 700:
                    err = err[:700] + "..."
                await _safe_edit(status_msg, f"❌ **Failed to fetch video formats:**\n`{err}`", retry_on_flood=True)
            finally:
                job.cleanup()
                shutil.rmtree(work_dir, ignore_errors=True)

        async def _run_batch() -> None:
            prepared: list[tuple[BatchItem, Optional[Message], JobControl, int]] = []
            for idx, item in enumerate(items, start=1):
                prefix = f"[{idx}/{len(items)}] " if len(items) > 1 else ""
                job = JobControl.create(target_url=item.url)
                markup = _build_playlist_cancel_markup(job) if item.kind == "playlist" else _build_cancel_markup(job)
                if item.kind == "playlist":
                    rng_txt = f" (`{item.range_str}`)" if item.range_str else ""
                    status_msg = await _safe_reply(
                        message,
                        f"🔍 {prefix}**Fetching playlist items{rng_txt}...**\n🔗 {item.url}",
                        reply_markup=markup,
                    )
                elif item.spec:
                    _, _, label = item.spec
                    status_msg = await _safe_reply(
                        message,
                        f"⏳ {prefix}Preparing `{label}` download...\n🔗 {item.url}",
                        reply_markup=markup,
                    )
                else:
                    status_msg = await _safe_reply(
                        message,
                        f"🔍 {prefix}**Checking all available qualities & formats...**\n🔗 {item.url}",
                        reply_markup=markup,
                    )
                prepared.append((item, status_msg, job, idx))

            await asyncio.gather(*(_handle_item(item, sm, jb, len(items), idx) for item, sm, jb, idx in prepared))

        _spawn_task(_run_batch())

    @client.on_callback_query(filters.regex(r"^cancel\|"))
    async def on_cancel_job(cli: Client, callback_query: CallbackQuery) -> None:
        parts = (callback_query.data or "").split("|", 1)
        job_id = parts[1] if len(parts) == 2 else ""
        job = ACTIVE_JOBS.get(job_id)
        if not job:
            await callback_query.answer("Already finished or cancelled.", show_alert=False)
            with contextlib.suppress(Exception):
                await callback_query.message.edit_reply_markup(reply_markup=None)
            return
        job.cancel()
        await callback_query.answer("Cancelling and cleaning up...", show_alert=False)
        await _safe_edit(
            callback_query.message,
            _format_cancel_notice(
                "🛑 **Cancelling process...**",
                title=job.target_title,
                url=job.target_url,
                footer="🧹 Stopping & cleaning files...",
                icon="📑" if job.child_jobs else "🎬",
            ),
            reply_markup=None,
        )

    @client.on_callback_query(filters.regex(r"^dismiss\|"))
    async def on_dismiss_menu(cli: Client, callback_query: CallbackQuery) -> None:
        parts = (callback_query.data or "").split("|", 2)
        kind = parts[1] if len(parts) > 1 else ""
        title = ""
        url = ""
        if kind == "v" and len(parts) == 3 and parts[2]:
            url = f"https://www.youtube.com/watch?v={parts[2]}"
            msg_text = callback_query.message.text or ""
            first_line = msg_text.splitlines()[0] if msg_text else ""
            if first_line.startswith("🎬 "):
                title = first_line[2:].strip()
        elif kind and kind != "v":
            saved = PENDING_PLAYLISTS.pop(kind, None)
            if saved:
                pl_info, _, pl_url = saved
                title = pl_info.title
                url = pl_url
        await callback_query.answer("Cancelled.")
        await _safe_edit(
            callback_query.message,
            _format_cancel_notice("🛑 **Cancelled**", title=title, url=url, footer=""),
            reply_markup=None,
            retry_on_flood=True,
        )

    @client.on_callback_query(filters.regex(r"^pl\|"))
    async def on_playlist_quality_selected(cli: Client, callback_query: CallbackQuery) -> None:
        parts = (callback_query.data or "").split("|", 3)
        if len(parts) != 4:
            await callback_query.answer("Invalid selection.", show_alert=True)
            return

        _, pl_key, quality, mode = parts
        saved = PENDING_PLAYLISTS.pop(pl_key, None)
        if not saved:
            await callback_query.answer("Playlist session expired. Please resend the link.", show_alert=True)
            return

        pl_info, range_str, pl_url = saved
        res_name = "8K" if quality == "4320" else "4K" if quality == "2160" else "2K" if quality == "1440" else (
            "MP3" if mode == "mp3" else f"{quality}P"
        )
        label = "MP3" if mode == "mp3" else (f"{res_name} WEBM" if mode == "webm" else res_name)
        pl_job = JobControl.create(target_url=pl_url, target_title=pl_info.title)
        await callback_query.answer(f"Starting playlist ({label})...")
        _spawn_task(
            execute_playlist_download(
                cli,
                callback_query.message.chat.id,
                pl_info,
                range_str,
                callback_query.message,
                quality=quality,
                mode=mode,
                label=label,
                pl_job=pl_job,
                playlist_url=pl_url,
            )
        )

    @client.on_callback_query(filters.regex(r"^dl\|"))
    async def on_quality_selected(cli: Client, callback_query: CallbackQuery) -> None:
        parts = (callback_query.data or "").split("|", 3)
        if len(parts) != 4:
            await callback_query.answer("Invalid selection.", show_alert=True)
            return

        _, video_id, format_id, mode = parts
        url = f"https://www.youtube.com/watch?v={video_id}"
        display_ext = "MP3" if mode == "mp3" else mode.replace("m", "").upper()
        label = display_ext if format_id == "best" else f"{display_ext} #{format_id}"

        msg_text = callback_query.message.text or ""
        first_line = msg_text.splitlines()[0] if msg_text else ""
        title = first_line[2:].strip() if first_line.startswith("🎬 ") else ""

        job = JobControl.create(target_url=url, target_title=title)
        await callback_query.answer(f"Starting {display_ext}...")
        ctx = _format_job_context(title, url)
        status_msg = await callback_query.message.edit_text(
            f"⏳ Preparing `{label}` download...\n{ctx}",
            disable_web_page_preview=True,
            reply_markup=_build_cancel_markup(job),
        )
        _spawn_task(
            execute_download(
                cli,
                callback_query.message.chat.id,
                url,
                video_id,
                status_msg,
                label=label,
                format_id=format_id,
                mode=mode,
                job=job,
            )
        )

    return client


async def _start_bot_with_retry() -> None:
    """Start Pyrogram in the background with FloodWait and transient error backoff."""
    global bot
    if not (API_ID and API_HASH and BOT_TOKEN):
        print("WARNING: Telegram credentials not set. Bot will not start.")
        return

    delay = 5
    while True:
        try:
            if bot is None:
                bot = _create_bot_client()
            if not bot.is_connected:
                await bot.start()
                print(f"Telegram bot started successfully! (cookies={get_cookie_source_label()})")
            return
        except FloodWait as fw:
            wait_seconds = int(getattr(fw, "value", 15)) + 1
            print(f"Telegram FloodWait during startup: sleeping {wait_seconds}s before retry...")
            bot = None
            await asyncio.sleep(wait_seconds)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            print(f"Error starting Telegram bot: {exc}. Retrying in {delay}s...")
            bot = None
            await asyncio.sleep(delay)
            delay = min(delay * 2, 60)


def _schedule_bot_start() -> None:
    """Ensure a single background startup task is active."""
    global bot_start_task
    if bot_start_task is None or bot_start_task.done():
        bot_start_task = asyncio.create_task(_start_bot_with_retry())


def _get_storage_debug() -> dict:
    """Inspect mount types for /, /app, and /tmp plus resolved temp/cache paths."""
    mounts: dict[str, str] = {}
    with contextlib.suppress(Exception):
        with open("/proc/mounts", "r", encoding="utf-8", errors="replace") as fh:
            for line in fh:
                parts = line.split()
                if len(parts) >= 3 and parts[1] in ("/", "/app", "/tmp", "/var/tmp"):
                    mounts[parts[1]] = parts[2]
    work_free_mb = shutil.disk_usage(WORK_ROOT).free // (1024 * 1024)
    tmp_free_mb = shutil.disk_usage("/tmp").free // (1024 * 1024) if os.path.exists("/tmp") else 0
    return {
        "work_root": WORK_ROOT,
        "tmpdir": tempfile.gettempdir(),
        "xdg_cache_home": os.environ.get("XDG_CACHE_HOME", ""),
        "work_free_mb": work_free_mb,
        "tmp_free_mb": tmp_free_mb,
        "mounts": mounts,
    }


@app.on_event("startup")
async def on_startup() -> None:
    os.makedirs(TMP_ROOT, exist_ok=True)
    os.makedirs(CACHE_ROOT, exist_ok=True)
    for stale in glob.glob(os.path.join(WORK_ROOT, "yt_*")):
        shutil.rmtree(stale, ignore_errors=True)
    for stale_tmp in glob.glob(os.path.join(TMP_ROOT, "*")):
        if os.path.isdir(stale_tmp):
            shutil.rmtree(stale_tmp, ignore_errors=True)
        else:
            with contextlib.suppress(OSError):
                os.remove(stale_tmp)
    _schedule_bot_start()


@app.on_event("shutdown")
async def on_shutdown() -> None:
    global bot, bot_start_task
    for job in list(ACTIVE_JOBS.values()):
        job.cancel()
    if BACKGROUND_TASKS:
        for t in list(BACKGROUND_TASKS):
            t.cancel()
        with contextlib.suppress(Exception):
            await asyncio.wait_for(asyncio.gather(*BACKGROUND_TASKS, return_exceptions=True), timeout=5.0)
    if bot_start_task and not bot_start_task.done():
        bot_start_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await bot_start_task
    if bot and bot.is_connected:
        with contextlib.suppress(Exception):
            await bot.stop()


@app.get("/")
async def ping() -> dict:
    """Health and wake-up check endpoint for Blitz."""
    configured = bool(API_ID and API_HASH and BOT_TOKEN)
    connected = bool(bot and bot.is_connected)
    if configured and not connected:
        _schedule_bot_start()
    return {
        "status": "awake",
        "bot_configured": configured,
        "bot_connected": connected,
        "cookies": get_cookie_source_label(),
        "parallel": {
            "max_downloads": MAX_PARALLEL_DOWNLOADS,
            "max_uploads": MAX_PARALLEL_UPLOADS,
            "max_buffered_disk_jobs": MAX_BUFFERED_DISK_JOBS,
            "active_jobs": len(ACTIVE_JOBS),
            "background_tasks": len(BACKGROUND_TASKS),
        },
        "storage": _get_storage_debug(),
    }
