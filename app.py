"""FastAPI + Pyrogram Telegram bot powered by yt-dlp with dynamic quality & format selection."""

import asyncio

try:
    asyncio.get_running_loop()
except RuntimeError:
    asyncio.set_event_loop(asyncio.new_event_loop())

import contextlib
import glob
import hmac
import html
import json
import math
import os
import re
import shutil
import tempfile
import threading
import time
import uuid
from dataclasses import dataclass, field
from typing import Optional

import httpx
from dotenv import load_dotenv
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from pyrogram import Client, enums, filters
from pyrogram.errors import FloodWait, MessageNotModified, PeerIdInvalid
from pyrogram.types import CallbackQuery, InlineKeyboardButton, InlineKeyboardMarkup, Message

from tg_compat import (
    BotApiMessage,
    bot_api_call,
    bot_api_send_media_under_50mb,
    build_bot_api_text_payload,
    parse_webhook_update,
)

from downloader import (
    JobCancelledError,
    PlaylistEntry,
    PlaylistInfo,
    VideoFormatsInfo,
    canonical_playlist_url,
    canonical_video_url,
    clear_runtime_cookies,
    download_media,
    extract_playlist_id,
    extract_video_id,
    get_cookie_source_label,
    inspect_playlist_entries,
    inspect_video_formats,
    is_valid_netscape_cookies,
    normalize_youtube_url,
    save_runtime_cookies,
    set_runtime_cookie_path,
)

load_dotenv()

API_ID = os.environ.get("API_ID")
API_HASH = os.environ.get("API_HASH")
BOT_TOKEN = os.environ.get("BOT_TOKEN")
WAKE_WORKER_URL = os.environ.get("WAKE_WORKER_URL", "").strip().rstrip("/")
WORKER_BOT_SLUG = os.environ.get("WORKER_BOT_SLUG", "yt").strip() or "yt"
MAX_TELEGRAM_UPLOAD_BYTES = 2000 * 1024 * 1024
BOT_API_UPLOAD_FALLBACK_BYTES = 50 * 1024 * 1024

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
_alive_notify_lock = asyncio.Lock()
_last_alive_notify_at: float = 0.0
ALIVE_CHATS_FILE = os.path.join(WORK_ROOT, "alive_chats.json")
RUNTIME_COOKIES_FILE = os.path.join(WORK_ROOT, "cookies_override.txt")
set_runtime_cookie_path(RUNTIME_COOKIES_FILE)
_http_client: Optional[httpx.AsyncClient] = None
_http_client_loop: Optional[asyncio.AbstractEventLoop] = None
_pending_drain_done = asyncio.Event()
_processed_updates_lock = asyncio.Lock()
PROCESSED_UPDATE_IDS: dict[int, float] = {}
KNOWN_CHAT_USERNAMES: dict[int, str] = {}
_session_sync_lock = asyncio.Lock()
_session_sync_task: Optional[asyncio.Task] = None
_last_synced_peer_ids: set[int] = set()
MAX_PARALLEL_DOWNLOADS = max(1, int(os.environ.get("MAX_PARALLEL_DOWNLOADS", "2")))
MAX_PARALLEL_UPLOADS = max(1, int(os.environ.get("MAX_PARALLEL_UPLOADS", "2")))
MAX_BUFFERED_DISK_JOBS = MAX_PARALLEL_DOWNLOADS + MAX_PARALLEL_UPLOADS
download_semaphore = asyncio.Semaphore(MAX_PARALLEL_DOWNLOADS)
upload_semaphore = asyncio.Semaphore(MAX_PARALLEL_UPLOADS)
disk_slots = asyncio.Semaphore(MAX_BUFFERED_DISK_JOBS)
BACKGROUND_TASKS: set[asyncio.Task] = set()
FORMAT_LABEL_CACHE: dict[tuple[str, str, str], tuple[str, str]] = {}
MODE_DISPLAY_EXT = {
    "mp4": "MP4",
    "mp4m": "MP4",
    "webm": "WEBM",
    "webmm": "WEBM",
    "mp3": "MP3",
}
RES_DISPLAY_LABELS = {
    4320: "8K (4320p)",
    2160: "4K (2160p)",
    1440: "2K (1440p)",
}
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


def _sanitize_md_text(text: str, max_len: int = 160) -> str:
    """Clean control whitespace and Markdown-breaking characters from a video/playlist title."""
    cleaned = re.sub(r"[\r\n\t]+", " ", text or "").strip()[:max_len]
    return cleaned.replace("[", "(").replace("]", ")").replace("`", "'").replace("*", "").replace("_", " ")


def _format_job_context(title: str = "", url: str = "", icon: str = "🎬") -> str:
    """Format title + source link on one compact line by hyperlinking the title."""
    safe_label = _sanitize_md_text(title, max_len=160)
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
    list_only: bool = False
    playlist_id: Optional[str] = None


@dataclass
class PendingPlaylistSession:
    """Interactive playlist menu & multi-select state keyed by pl_key."""

    pl_info: PlaylistInfo
    range_str: Optional[str]
    pl_url: str
    selected_indices: set[int] = field(default_factory=set)


PENDING_PLAYLISTS: dict[str, PendingPlaylistSession] = {}


def _safe_video_filename(title: str) -> str:
    """Build a Telegram-friendly .mp4 filename from a video title."""
    cleaned = re.sub(r'[\\/:*?"<>|\r\n\t]+', " ", title or "").strip(" .")
    cleaned = re.sub(r"\s+", " ", cleaned)[:80].strip(" .")
    return f"{cleaned or 'video'}.mp4"


def _human_res_label(res: int) -> str:
    """Format a standard integer vertical resolution into a human-friendly label."""
    if res in RES_DISPLAY_LABELS:
        return RES_DISPLAY_LABELS[res]
    return f"{res}p" if res > 0 else "Best"


def _human_mode_ext(mode: str) -> str:
    """Resolve internal mode code ('mp4', 'mp4m', 'webm', 'webmm', 'mp3') cleanly without character stripping."""
    return MODE_DISPLAY_EXT.get((mode or "").lower(), "MP4")


def _format_quality_label(width: int, height: int, requested_quality: Optional[str] = None) -> str:
    """Determine clean human-readable video quality (e.g. 480p, 1080p, 4K (2160p)) from dimensions."""
    if width > 0 and height > 0:
        short_side = min(width, height)
        long_side = max(width, height)
        if long_side >= 7000 or short_side >= 4000:
            return _human_res_label(4320)
        if long_side >= 3600 or short_side >= 2000:
            return _human_res_label(2160)
        if long_side >= 2400 or short_side >= 1350:
            return _human_res_label(1440)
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
        return _human_res_label(int(requested_quality))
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
            spec = ("mp3", "mp3", "MP3 Audio")
        elif fmt == "webm":
            spec = ("2160", "webm", "Best WEBM")
        else:
            spec = ("2160", "mp4", "Best MP4")
    else:
        raw_res = (match.group("pre_res") or match.group("res")).lower()
        raw_fmt = (match.group("pre_fmt") or match.group("attached_fmt") or match.group("spaced_fmt") or "mp4").lower()
        mode = "webm" if raw_fmt in ("w", "webm") else "mp4"
        quality = QUALITY_ALIASES[raw_res]
        res_label = _human_res_label(int(quality))
        label = f"{res_label} {'WEBM' if mode == 'webm' else 'MP4'}"
        spec = (quality, mode, label)

    remainder = re.sub(r"\s+", " ", text[: match.start()] + " " + text[match.end() :]).strip()
    return spec, remainder


_YOUTUBE_URL_RE = re.compile(
    r"(?:https?://)?(?:(?:www|m|music|gaming)\.)?(?:youtube\.com|youtube-nocookie\.com|youtu\.be)/\S+",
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
    raw_line = line or ""
    match = _YOUTUBE_URL_RE.search(raw_line)
    if not match:
        return None, raw_line.strip()
    token = match.group(0).rstrip(".,;:!?)\"'`>]")
    if not token.lower().startswith(("http://", "https://")):
        token = f"https://{token}"
    raw_before = raw_line[: match.start()]
    before = raw_before[:-1] if raw_before and raw_before[-1] in "<(\"'`[" else raw_before
    remainder = re.sub(r"\s+", " ", before + " " + raw_line[match.end() :]).strip()
    return token, remainder


def _parse_list_flag(text: str) -> tuple[bool, str]:
    """Detect explicit `-l`, `-list`, or `--list` token in a playlist line."""
    match = re.search(r"(?:^|\s)(?:--list|-list|-l)(?=\s|$)", text or "", re.IGNORECASE)
    if not match:
        return False, (text or "").strip()
    cleaned = ((text or "")[: match.start()] + " " + (text or "")[match.end() :]).strip()
    return True, re.sub(r"\s+", " ", cleaned)


def _parse_batch_requests(text: str) -> list[BatchItem]:
    """Parse single/multi-line video or playlist requests with optional `-q`, `-list`, and range flags."""
    lines = [line.strip() for line in (text or "").splitlines() if line.strip()]
    raw_items: list[BatchItem] = []
    default_spec: Optional[tuple[str, str, str]] = None
    default_range: Optional[str] = None
    default_list = False

    for line in lines:
        url_token, non_url_text = _extract_youtube_token(line)
        spec, after_q = _parse_quality_flag(non_url_text)
        list_only, after_list = _parse_list_flag(after_q)
        range_str, _ = _parse_range_flag(after_list)

        if not url_token:
            if spec:
                default_spec = spec
            if range_str:
                default_range = range_str
            if list_only:
                default_list = True
            continue

        pid = extract_playlist_id(url_token)
        vid = extract_video_id(url_token)
        is_explicit_playlist = bool(pid and ("/playlist" in url_token.lower() or not vid or range_str or list_only))
        if is_explicit_playlist and pid:
            raw_items.append(
                BatchItem(
                    kind="playlist",
                    url=canonical_playlist_url(pid),
                    item_id=pid,
                    spec=spec,
                    range_str=range_str,
                    list_only=list_only,
                    playlist_id=pid,
                )
            )
        elif vid:
            raw_items.append(
                BatchItem(
                    kind="video",
                    url=canonical_video_url(vid),
                    item_id=vid,
                    spec=spec,
                    range_str=range_str,
                    list_only=list_only,
                    playlist_id=pid,
                )
            )

    resolved: list[BatchItem] = []
    for item in raw_items:
        eff_spec = item.spec or default_spec
        eff_range = item.range_str or default_range
        eff_list = item.list_only or default_list
        eff_pid = item.playlist_id or extract_playlist_id(item.url)
        if item.kind == "video" and eff_pid and (eff_range or eff_list):
            resolved.append(
                BatchItem(
                    kind="playlist",
                    url=canonical_playlist_url(eff_pid),
                    item_id=eff_pid,
                    spec=eff_spec,
                    range_str=eff_range,
                    list_only=eff_list,
                    playlist_id=eff_pid,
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
                    list_only=eff_list,
                    playlist_id=eff_pid,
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


PLAYLIST_PICK_PAGE_SIZE = 8


def build_dynamic_keyboard(
    info: VideoFormatsInfo,
    back_callback: Optional[str] = None,
) -> InlineKeyboardMarkup:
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
            if len(FORMAT_LABEL_CACHE) >= 2000:
                FORMAT_LABEL_CACHE.pop(next(iter(FORMAT_LABEL_CACHE)))
            FORMAT_LABEL_CACHE[(info.video_id, opt.format_id, opt.mode)] = (
                str(opt.resolution),
                f"{_human_res_label(opt.resolution)} {ext_upper}",
            )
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
    bottom_row: list[InlineKeyboardButton] = []
    if back_callback:
        bottom_row.append(InlineKeyboardButton("⬅️ Back to Playlist", callback_data=back_callback))
    bottom_row.append(InlineKeyboardButton("❌ Cancel", callback_data=f"dismiss|v|{info.video_id}"))
    rows.append(bottom_row)

    return InlineKeyboardMarkup(rows)


def build_playlist_mode_keyboard(pl_key: str) -> InlineKeyboardMarkup:
    """Build top-level playlist menu: All (One by One), Individual (multi-select), and Full Episode List."""
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("📥 All (One by One)", callback_data=f"plm|all|{pl_key}")],
        [InlineKeyboardButton("✅ Individual (Pick & Download)", callback_data=f"plm|pick|{pl_key}|0")],
        [InlineKeyboardButton("📋 Full Episode List (Titles + Links)", callback_data=f"plm|list|{pl_key}")],
        [InlineKeyboardButton("❌ Cancel", callback_data=f"dismiss|{pl_key}")],
    ])


def build_playlist_mode_text(pl_info: PlaylistInfo, range_str: Optional[str], pl_url: str) -> str:
    """Render header and playlist mode prompt (All vs Individual vs Full List)."""
    range_label = range_str or f"1-{len(pl_info.entries)}"
    return (
        f"{_format_job_context(pl_info.title, pl_url, icon='📑')}\n"
        f"🎯 Range: `{range_label}` · Found `{len(pl_info.entries)}` videos\n\n"
        "Choose an option:\n"
        "• **All (One by One)** — download & upload every video in order\n"
        "• **Individual** — select 1 or multiple videos, then choose quality\n"
        "• **Full Episode List** — get full hyperlinked YouTube titles + index numbers"
    )


def build_playlist_picker_view(
    pl_key: str,
    pl_info: PlaylistInfo,
    range_str: Optional[str],
    pl_url: str,
    page: int = 0,
    selected_indices: Optional[set[int]] = None,
) -> tuple[str, InlineKeyboardMarkup]:
    """Render a paginated multi-select list + Done button to pick 1 or multiple videos."""
    entries = pl_info.entries
    total = len(entries)
    total_pages = max(1, (total + PLAYLIST_PICK_PAGE_SIZE - 1) // PLAYLIST_PICK_PAGE_SIZE)
    page = max(0, min(page, total_pages - 1))
    start = page * PLAYLIST_PICK_PAGE_SIZE
    end = min(total, start + PLAYLIST_PICK_PAGE_SIZE)
    range_label = range_str or f"1-{total}"

    valid_selected = sorted(i for i in (selected_indices or set()) if 0 <= i < total)
    sel_count = len(valid_selected)
    sel_set = set(valid_selected)

    lines = [
        _format_job_context(pl_info.title, pl_url, icon="📑"),
        f"🎯 Range: `{range_label}` · Page `{page + 1}/{total_pages}` (`{total}` videos) · Selected: `{sel_count}`",
    ]
    if valid_selected:
        ep_nums = [f"#{entries[i].index}" for i in valid_selected[:10]]
        if sel_count > 10:
            ep_nums.append(f"+{sel_count - 10} more")
        lines.append(f"☑️ **Picked:** {', '.join(ep_nums)}")
    lines.append("\n✅ **Tap videos to select (1 or more), then tap Done:**")

    rows: list[list[InlineKeyboardButton]] = []
    for abs_idx in range(start, end):
        entry = entries[abs_idx]
        list_title = _sanitize_md_text(entry.title, max_len=70)
        is_sel = abs_idx in sel_set
        mark = "✅" if is_sel else "⬜"
        lines.append(f"{mark} `{entry.index}.` {list_title}")
        btn_title = list_title if len(list_title) <= 33 else list_title[:30].rstrip() + "..."
        rows.append([
            InlineKeyboardButton(
                f"{mark} {entry.index}. {btn_title}",
                callback_data=f"plv|{pl_key}|{abs_idx}|{page}",
            )
        ])

    if total_pages > 1:
        nav_row: list[InlineKeyboardButton] = []
        if page > 0:
            nav_row.append(InlineKeyboardButton("⬅️ Prev", callback_data=f"plm|pick|{pl_key}|{page - 1}"))
        nav_row.append(InlineKeyboardButton(f"📄 {page + 1}/{total_pages}", callback_data="plm|noop"))
        if page + 1 < total_pages:
            nav_row.append(InlineKeyboardButton("Next ➡️", callback_data=f"plm|pick|{pl_key}|{page + 1}"))
        rows.append(nav_row)

    done_row: list[InlineKeyboardButton] = [
        InlineKeyboardButton(f"✅ Done ({sel_count} selected)", callback_data=f"plm|done|{pl_key}|{page}"),
    ]
    if sel_count > 0:
        done_row.append(InlineKeyboardButton("🗑 Clear", callback_data=f"plm|clr|{pl_key}|{page}"))
    rows.append(done_row)

    rows.append([
        InlineKeyboardButton("⬅️ Back", callback_data=f"plm|menu|{pl_key}"),
        InlineKeyboardButton("❌ Cancel", callback_data=f"dismiss|{pl_key}"),
    ])
    return "\n".join(lines), InlineKeyboardMarkup(rows)


def build_selected_playlist_keyboard(
    pl_key: str,
    inspected_infos: list[VideoFormatsInfo],
    selected_count: int,
    back_callback: str,
) -> InlineKeyboardMarkup:
    """Build quality+format keyboard discovered across multiple selected playlist videos."""
    by_pair: dict[tuple[int, str], list[int]] = {}
    mp3_sizes: list[int] = []
    for info in inspected_infos:
        if info.mp3_bytes > 0:
            mp3_sizes.append(info.mp3_bytes)
        seen_for_video: set[tuple[int, str]] = set()
        for opt in info.options:
            key = (int(opt.resolution), opt.ext.lower())
            if key in seen_for_video:
                continue
            seen_for_video.add(key)
            if opt.estimated_bytes > 0:
                by_pair.setdefault(key, []).append(opt.estimated_bytes)
            else:
                by_pair.setdefault(key, [])

    rows: list[list[InlineKeyboardButton]] = []
    if by_pair:
        resolutions = sorted({res for res, _ in by_pair}, reverse=True)
        for res in resolutions:
            row: list[InlineKeyboardButton] = []
            for ext in ("mp4", "webm"):
                if (res, ext) not in by_pair:
                    continue
                sizes = by_pair[(res, ext)]
                size_note = ""
                if sizes and inspected_infos:
                    est_total = int(sum(sizes) / len(sizes) * selected_count)
                    size_txt = format_short_size(est_total)
                    if size_txt:
                        size_note = f" · ~{size_txt}"
                icon = "🎬" if ext == "mp4" else "🎞"
                res_label = _human_res_label(res)
                btn_text = f"{icon} {res_label} · {ext.upper()}{size_note}"
                cb = f"pls|{pl_key}|{res}|{ext}"
                if len(cb.encode("utf-8")) <= 64:
                    row.append(InlineKeyboardButton(btn_text, callback_data=cb))
            if row:
                rows.append(row)
        mp3_note = ""
        if mp3_sizes:
            mp3_est = format_short_size(int(sum(mp3_sizes) / len(mp3_sizes) * selected_count))
            if mp3_est:
                mp3_note = f" · ~{mp3_est}"
        rows.append([InlineKeyboardButton(f"🎵 MP3 Audio{mp3_note}", callback_data=f"pls|{pl_key}|mp3|mp3")])
    else:
        current_row: list[InlineKeyboardButton] = []
        for quality, mode, title in PLAYLIST_QUALITY_CHOICES:
            btn_text = f"🎵 {title}" if mode == "mp3" else f"{'🎬' if mode == 'mp4' else '🎞'} {title} · {mode.upper()}"
            current_row.append(InlineKeyboardButton(btn_text, callback_data=f"pls|{pl_key}|{quality}|{mode}"))
            if len(current_row) == 2:
                rows.append(current_row)
                current_row = []
        if current_row:
            rows.append(current_row)

    rows.append([
        InlineKeyboardButton("⬅️ Back to Picker", callback_data=back_callback),
        InlineKeyboardButton("❌ Cancel", callback_data=f"dismiss|{pl_key}"),
    ])
    return InlineKeyboardMarkup(rows)


def build_playlist_keyboard(pl_key: str, include_back: bool = True) -> InlineKeyboardMarkup:
    """Build inline quality/format picker buttons for downloading all selected playlist videos."""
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
    footer_row: list[InlineKeyboardButton] = []
    if include_back:
        footer_row.append(InlineKeyboardButton("⬅️ Back", callback_data=f"plm|menu|{pl_key}"))
    footer_row.append(InlineKeyboardButton("❌ Cancel", callback_data=f"dismiss|{pl_key}"))
    rows.append(footer_row)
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
    parse_mode: Optional[enums.ParseMode] = None,
) -> Optional[Message]:
    """Reply to a Telegram message while tolerating FloodWait."""
    kwargs: dict = {"disable_web_page_preview": True, "reply_markup": reply_markup}
    if parse_mode is not None:
        kwargs["parse_mode"] = parse_mode
    for _ in range(3):
        try:
            return await message.reply_text(text, **kwargs)
        except FloodWait as fw:
            await asyncio.sleep(int(getattr(fw, "value", 5)) + 1)
        except Exception:
            return None
    return None


async def _safe_send_message(
    client: Optional[Client],
    chat_id: int,
    text: str,
    reply_markup: Optional[InlineKeyboardMarkup] = None,
    parse_mode: Optional[enums.ParseMode] = None,
) -> Optional[Message]:
    """Send a Telegram status message, falling back to Bot API if MTProto peer cache is cold."""
    if client is not None and getattr(client, "is_connected", False):
        kwargs: dict = {"disable_web_page_preview": True, "reply_markup": reply_markup}
        if parse_mode is not None:
            kwargs["parse_mode"] = parse_mode
        for _ in range(3):
            try:
                return await client.send_message(chat_id, text, **kwargs)
            except FloodWait as fw:
                await asyncio.sleep(int(getattr(fw, "value", 5)) + 1)
            except PeerIdInvalid:
                break
            except Exception:
                break

    if BOT_TOKEN:
        with contextlib.suppress(Exception):
            payload = await build_bot_api_text_payload(
                chat_id=chat_id,
                text=text,
                disable_web_page_preview=True,
                reply_markup=reply_markup,
                parse_mode=parse_mode,
            )
            http_cli = _get_http_client()
            data = await bot_api_call(http_cli, BOT_TOKEN, "sendMessage", payload)
            result = data.get("result")
            if isinstance(result, dict):
                return BotApiMessage.from_raw(result, BOT_TOKEN, http_cli)  # type: ignore[return-value]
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


def _resolve_button_selection(
    reply_markup: Optional[InlineKeyboardMarkup],
    callback_data: str,
    video_id: str,
    format_id: str,
    mode: str,
) -> tuple[Optional[str], str]:
    """Resolve human-readable quality & label from the clicked button text, cache, or clean fallback."""
    if mode == "mp3":
        return "mp3", "MP3 Audio"

    ext_upper = _human_mode_ext(mode)
    if reply_markup and getattr(reply_markup, "inline_keyboard", None):
        for row in reply_markup.inline_keyboard:
            for btn in row:
                if getattr(btn, "callback_data", None) == callback_data and getattr(btn, "text", None):
                    raw_txt = re.sub(r"^[^\w\d]+", "", btn.text).strip()
                    parts = [p.strip() for p in raw_txt.split("·") if p.strip()]
                    res_match = re.search(r"\b(\d{3,4})p\b", parts[0] if parts else raw_txt, re.IGNORECASE)
                    if res_match:
                        res_val = int(res_match.group(1))
                        return str(res_val), f"{_human_res_label(res_val)} {ext_upper}"
                    if len(parts) >= 2 and parts[1].upper() in ("MP4", "WEBM"):
                        return None, f"{parts[0]} {parts[1].upper()}"

    cached = FORMAT_LABEL_CACHE.get((video_id, format_id, mode))
    if cached:
        return cached

    return None, f"{ext_upper} Video"


def _parse_env_chat_ids() -> list[int]:
    """Collect configured Telegram owner/notification chat IDs from environment variables."""
    ids: list[int] = []
    for var_name in ("OWNER_CHAT_ID", "ADMIN_ID", "NOTIFY_CHAT_IDS"):
        raw = os.environ.get(var_name, "").strip()
        if not raw:
            continue
        for token in re.split(r"[,\s]+", raw):
            token = token.strip()
            if token and re.fullmatch(r"-?\d+", token):
                cid = int(token)
                if cid not in ids:
                    ids.append(cid)
    return ids


def _load_saved_alive_state() -> dict:
    try:
        with open(ALIVE_CHATS_FILE, "r", encoding="utf-8") as fh:
            data = json.load(fh)
            if isinstance(data, dict):
                return data
    except Exception:
        pass
    return {"subscribed": [], "disabled": []}


def _save_alive_state(state: dict) -> None:
    with contextlib.suppress(Exception):
        os.makedirs(WORK_ROOT, exist_ok=True)
        with open(ALIVE_CHATS_FILE, "w", encoding="utf-8") as fh:
            json.dump(state, fh)


def _remember_alive_chat(chat_id: int, force_subscribe: bool = False) -> None:
    """Remember a Telegram chat ID for wake notifications without overriding env owner scoping."""
    env_ids = _parse_env_chat_ids()
    if env_ids and not force_subscribe:
        return
    state = _load_saved_alive_state()
    sub = [int(x) for x in state.get("subscribed", []) if isinstance(x, int) or str(x).lstrip("-").isdigit()]
    dis = [int(x) for x in state.get("disabled", []) if isinstance(x, int) or str(x).lstrip("-").isdigit()]
    if chat_id in dis and not force_subscribe:
        return
    if chat_id in dis and force_subscribe:
        dis = [x for x in dis if x != chat_id]
    if chat_id not in sub:
        sub.append(chat_id)
    _save_alive_state({"subscribed": sub[-50:], "disabled": dis})


def _set_chat_alive_pref(chat_id: int, enabled: bool) -> None:
    """Opt in or out of wake-up alive alerts for a chat."""
    state = _load_saved_alive_state()
    sub = [int(x) for x in state.get("subscribed", []) if isinstance(x, int) or str(x).lstrip("-").isdigit()]
    dis = [int(x) for x in state.get("disabled", []) if isinstance(x, int) or str(x).lstrip("-").isdigit()]
    if enabled:
        dis = [x for x in dis if x != chat_id]
        if chat_id not in sub:
            sub.append(chat_id)
    else:
        sub = [x for x in sub if x != chat_id]
        if chat_id not in dis:
            dis.append(chat_id)
    _save_alive_state({"subscribed": sub[-50:], "disabled": dis})


def _get_alive_target_chat_ids() -> list[int]:
    """Return deduplicated Telegram chat IDs that should receive wake-up notifications."""
    state = _load_saved_alive_state()
    disabled = {int(x) for x in state.get("disabled", []) if str(x).lstrip("-").isdigit()}
    targets: list[int] = []
    for cid in _parse_env_chat_ids() + [
        int(x) for x in state.get("subscribed", []) if str(x).lstrip("-").isdigit()
    ]:
        if cid not in disabled and cid not in targets:
            targets.append(cid)
    return targets


def _build_alive_message(reason: str = "awake") -> str:
    """Build an HTML status notice confirming the bot is awake and ready for tasks."""
    free_mb = shutil.disk_usage(WORK_ROOT).free // (1024 * 1024)
    header = "🟢 <b>Bot is Alive &amp; Ready!</b>" if reason == "awake" else "🟢 <b>Bot is Awake &amp; Running!</b>"
    return (
        f"{header}\n\n"
        f"⚡ <b>Pipeline:</b> {MAX_PARALLEL_DOWNLOADS} downloads + {MAX_PARALLEL_UPLOADS} uploads (Unlimited queue)\n"
        f"🍪 <b>Cookies:</b> <code>{get_cookie_source_label()}</code>\n"
        f"💾 <b>Disk Free:</b> <code>{free_mb:,} MB</code>\n\n"
        "Send any YouTube link, multi-line batch, or playlist now!"
    )


def _is_webhook_mode() -> bool:
    """Return True when the Cloudflare Auto-Wake Webhook + D1 Queue integration is configured."""
    return bool(WAKE_WORKER_URL and os.environ.get("WAKE_PING_TOKEN", "").strip() and BOT_TOKEN)


def _get_http_client() -> httpx.AsyncClient:
    """Return a shared httpx.AsyncClient bound to the current event loop."""
    global _http_client, _http_client_loop
    loop = asyncio.get_running_loop()
    if _http_client is None or _http_client.is_closed or _http_client_loop is not loop:
        _http_client = httpx.AsyncClient(timeout=20.0)
        _http_client_loop = loop
    return _http_client


def _worker_headers() -> dict[str, str]:
    return {"X-Wake-Token": os.environ.get("WAKE_PING_TOKEN", "").strip()}


def _record_known_username(obj) -> None:
    """Cache public @username -> chat_id mappings so cold MTProto starts can resolve private peers."""
    if obj is None:
        return
    msg = getattr(obj, "message", obj)
    chat = getattr(msg, "chat", None)
    if chat and getattr(chat, "id", None) is not None:
        cid = int(chat.id)
        uname = str(getattr(chat, "username", "") or "").strip()
        if uname:
            KNOWN_CHAT_USERNAMES[cid] = uname
    from_user = getattr(obj, "from_user", None)
    if from_user and getattr(from_user, "id", None) is not None:
        uid = int(from_user.id)
        uname = str(getattr(from_user, "username", "") or "").strip()
        if uname:
            KNOWN_CHAT_USERNAMES[uid] = uname


async def _mark_update_seen(update_id: int) -> bool:
    """Return True if update_id has not been processed recently, else False."""
    now = time.monotonic()
    async with _processed_updates_lock:
        if update_id in PROCESSED_UPDATE_IDS:
            return False
        PROCESSED_UPDATE_IDS[update_id] = now
        if len(PROCESSED_UPDATE_IDS) > 2000:
            cutoff = now - 3600.0
            stale = [k for k, ts in PROCESSED_UPDATE_IDS.items() if ts < cutoff]
            for k in stale:
                PROCESSED_UPDATE_IDS.pop(k, None)
            while len(PROCESSED_UPDATE_IDS) > 2000:
                PROCESSED_UPDATE_IDS.pop(next(iter(PROCESSED_UPDATE_IDS)))
        return True


async def _send_telegram_bot_api(chat_id: int, html_text: str) -> bool:
    """Send an HTML Telegram message via Bot API HTTP (works on cold start with empty MTProto peer cache)."""
    if not BOT_TOKEN:
        return False
    payload = {
        "chat_id": chat_id,
        "text": html_text,
        "parse_mode": "HTML",
        "disable_web_page_preview": True,
    }
    try:
        http_cli = _get_http_client()
        await bot_api_call(http_cli, BOT_TOKEN, "sendMessage", payload)
        return True
    except Exception:
        return False


async def _notify_alive_once(
    reason: str = "awake",
    cooldown_seconds: float = 20.0,
    skip_chats: Optional[set[int]] = None,
) -> bool:
    """Notify owner/subscribed chats once when waking up so the user knows tasks can start."""
    global _last_alive_notify_at
    if not BOT_TOKEN:
        return False
    targets = [cid for cid in _get_alive_target_chat_ids() if not skip_chats or cid not in skip_chats]
    if not targets:
        return False
    async with _alive_notify_lock:
        now = time.monotonic()
        if _last_alive_notify_at > 0 and (now - _last_alive_notify_at) < cooldown_seconds:
            return False
        text = _build_alive_message(reason=reason)
        results = await asyncio.gather(*(_send_telegram_bot_api(cid, text) for cid in targets), return_exceptions=True)
        sent_any = any(r is True for r in results)
        if sent_any:
            _last_alive_notify_at = time.monotonic()
        return sent_any


def _verify_wake_token(provided: str) -> bool:
    expected = os.environ.get("WAKE_PING_TOKEN", "").strip()
    if not expected or not provided:
        return False
    return hmac.compare_digest(provided.encode("utf-8"), expected.encode("utf-8"))


async def _fetch_worker_session() -> tuple[Optional[str], list]:
    """Load persisted Pyrogram session string and peer access hashes from Cloudflare D1."""
    if not _is_webhook_mode():
        return None, []
    try:
        resp = await _get_http_client().get(
            f"{WAKE_WORKER_URL}/internal/session/{WORKER_BOT_SLUG}",
            headers=_worker_headers(),
            timeout=10.0,
        )
        if resp.status_code != 200:
            return None, []
        data = resp.json()
        session_obj = data.get("session") if isinstance(data, dict) else None
        if not isinstance(session_obj, dict):
            return None, []
        sess_str = str(session_obj.get("session_string") or "").strip() or None
        peers = session_obj.get("peers")
        return sess_str, peers if isinstance(peers, list) else []
    except Exception as exc:
        print(f"Worker session fetch failed: {exc}")
        return None, []


async def _restore_peers_from_session(client: Client, peers: list) -> int:
    """Populate Pyrogram's in-memory SQLite peer cache from persisted D1 rows."""
    rows: list[tuple[int, int, str, Optional[str], Optional[str]]] = []
    for item in peers:
        if not isinstance(item, (list, tuple)) or len(item) < 3:
            continue
        with contextlib.suppress(Exception):
            pid = int(item[0])
            access_hash = int(item[1])
            ptype = str(item[2])
            uname = item[3] if len(item) > 3 and item[3] else None
            phone = item[4] if len(item) > 4 and item[4] else None
            rows.append((pid, access_hash, ptype, uname, phone))
            if uname and isinstance(uname, str):
                KNOWN_CHAT_USERNAMES[pid] = uname
    if not rows:
        return 0
    try:
        await client.storage.update_peers(rows)
        _last_synced_peer_ids.update(r[0] for r in rows)
        return len(rows)
    except Exception as exc:
        print(f"Peer restore failed: {exc}")
        return 0


async def _sync_worker_session(client: Optional[Client] = None, force: bool = False) -> bool:
    """Persist current Pyrogram session string & cached MTProto peers into Cloudflare D1."""
    global _last_synced_peer_ids
    if not _is_webhook_mode():
        return False
    target = client or bot
    if target is None or not getattr(target, "is_connected", False):
        return False
    async with _session_sync_lock:
        try:
            conn = getattr(target.storage, "conn", None)
            if conn is None:
                return False
            rows = conn.execute(
                "SELECT id, access_hash, type, username, phone_number FROM peers"
            ).fetchall()
            peers = [[r[0], r[1], r[2], r[3], r[4]] for r in rows]
            peer_ids = {int(r[0]) for r in rows}
            if not force and peer_ids == _last_synced_peer_ids:
                return True
            sess_str = await target.export_session_string()
            resp = await _get_http_client().post(
                f"{WAKE_WORKER_URL}/internal/session/{WORKER_BOT_SLUG}",
                headers=_worker_headers(),
                json={"session_string": sess_str, "peers": peers},
                timeout=10.0,
            )
            if resp.status_code == 200:
                _last_synced_peer_ids = peer_ids
                return True
        except Exception as exc:
            print(f"Worker session sync failed: {exc}")
        return False


def _schedule_session_sync(delay: float = 2.0, force: bool = False) -> None:
    """Debounce MTProto peer cache persistence after updates."""
    global _session_sync_task
    if not _is_webhook_mode():
        return
    if _session_sync_task and not _session_sync_task.done():
        return

    async def _debounced() -> None:
        await asyncio.sleep(delay)
        await _sync_worker_session(force=force)

    _session_sync_task = _spawn_task(_debounced())


async def _warm_mtproto_peer(client: Optional[Client], chat_id: int) -> bool:
    """Ensure Pyrogram knows the target peer access_hash, resolving @username when cached."""
    if client is None or not getattr(client, "is_connected", False):
        return False
    try:
        await client.resolve_peer(chat_id)
        return True
    except Exception:
        pass
    username = KNOWN_CHAT_USERNAMES.get(int(chat_id))
    if username:
        try:
            await client.resolve_peer(username)
            _schedule_session_sync(delay=1.0, force=True)
            return True
        except Exception:
            pass
    return False


async def _fetch_worker_cookies() -> Optional[str]:
    """Load persisted yt-dlp cookie.txt override from Cloudflare D1 when running in webhook mode."""
    if not _is_webhook_mode():
        return None
    try:
        resp = await _get_http_client().get(
            f"{WAKE_WORKER_URL}/internal/config/{WORKER_BOT_SLUG}/cookies",
            headers=_worker_headers(),
            timeout=10.0,
        )
        if resp.status_code != 200:
            return None
        data = resp.json()
        val = str(data.get("value") or "").strip() if isinstance(data, dict) else ""
        if val and is_valid_netscape_cookies(val):
            return save_runtime_cookies(val)
    except Exception as exc:
        print(f"Worker cookies fetch failed: {exc}")
    return None


async def _push_worker_cookies(cookie_text: str) -> bool:
    """Persist updated Netscape cookie.txt into Cloudflare D1 across container sleeps/rebuilds."""
    if not _is_webhook_mode():
        return False
    try:
        resp = await _get_http_client().post(
            f"{WAKE_WORKER_URL}/internal/config/{WORKER_BOT_SLUG}/cookies",
            headers=_worker_headers(),
            json={"value": cookie_text},
            timeout=10.0,
        )
        return resp.status_code == 200
    except Exception as exc:
        print(f"Worker cookies save failed: {exc}")
        return False


async def _delete_worker_cookies() -> bool:
    """Remove runtime cookie override from Cloudflare D1 so host env cookies take effect."""
    if not _is_webhook_mode():
        return False
    try:
        resp = await _get_http_client().delete(
            f"{WAKE_WORKER_URL}/internal/config/{WORKER_BOT_SLUG}/cookies",
            headers=_worker_headers(),
            timeout=10.0,
        )
        return resp.status_code == 200
    except Exception as exc:
        print(f"Worker cookies delete failed: {exc}")
        return False


async def _edit_wake_notices_alive(notices: list[dict], fallback_count: int) -> list[int]:
    """Update Worker's 'Starting bot...' offline placeholder messages to 'Bot is Alive & Ready!'."""
    edited_chats: list[int] = []
    if not BOT_TOKEN:
        return edited_chats
    http_cli = _get_http_client()
    for notice in notices:
        if not isinstance(notice, dict):
            continue
        with contextlib.suppress(Exception):
            cid = int(notice["chat_id"])
            mid = int(notice["message_id"])
            qcnt = max(1, int(notice.get("queued_count") or fallback_count or 1))
            _remember_alive_chat(cid)
            alive_notice = (
                "🟢 <b>Bot is Alive &amp; Ready!</b>\n\n"
                f"⚡ Starting <code>{qcnt}</code> queued task(s) now..."
            )
            await bot_api_call(
                http_cli,
                BOT_TOKEN,
                "editMessageText",
                {
                    "chat_id": cid,
                    "message_id": mid,
                    "text": alive_notice,
                    "parse_mode": "HTML",
                    "link_preview_options": {"is_disabled": True},
                    "disable_web_page_preview": True,
                },
            )
            if cid not in edited_chats:
                edited_chats.append(cid)
    return edited_chats


async def _fetch_and_drain_pending(max_rounds: int = 3) -> tuple[int, list[int]]:
    """Fetch queued Telegram updates & wake notices from Cloudflare D1 and execute them in order."""
    if not _is_webhook_mode():
        return 0, []
    total_updates = 0
    notice_chats: list[int] = []
    http_cli = _get_http_client()
    for _ in range(max_rounds):
        try:
            resp = await http_cli.get(
                f"{WAKE_WORKER_URL}/internal/pending/{WORKER_BOT_SLUG}",
                headers=_worker_headers(),
                timeout=12.0,
            )
            if resp.status_code != 200:
                break
            data = resp.json()
        except Exception as exc:
            print(f"Pending D1 drain fetch failed: {exc}")
            break

        updates = data.get("updates") or []
        notices = data.get("notices") or []
        if not updates and not notices:
            break

        if notices:
            edited = await _edit_wake_notices_alive(notices, len(updates))
            for cid in edited:
                if cid not in notice_chats:
                    notice_chats.append(cid)

        for upd in updates:
            if not isinstance(upd, dict):
                continue
            total_updates += 1
            await _process_webhook_update(upd, spawn_jobs=False)
            await asyncio.sleep(0.05)

        if not updates:
            break
    return total_updates, notice_chats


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
        live_label = label
        hook_res = int(dl_state.get("resolution") or 0)
        if hook_res >= 144 and live_label.endswith(("MP4 Video", "WEBM Video")):
            ext_part = "WEBM" if "WEBM" in live_label else "MP4"
            prefix_part = re.match(r"^(#\d+\s+|\[\d+/\d+\]\s+)", live_label)
            p_str = prefix_part.group(1) if prefix_part else ""
            live_label = f"{p_str}{_human_res_label(hook_res)} {ext_part}"
        ctx = _format_job_context(job.target_title or str(dl_state.get("title") or ""), job.target_url)
        ctx_block = f"{ctx}\n" if ctx else ""

        if stage == "processing":
            text = f"🔧 **Processing / converting ({live_label})...**\n{ctx}".rstrip()
        elif total > 0:
            pct = (downloaded / total) * 100.0
            meta_parts = [f"{format_bytes(downloaded)} / {format_bytes(total)}"]
            if speed > 0:
                meta_parts.append(f"{format_bytes(speed)}/s")
            if eta > 0:
                meta_parts.append(f"ETA {eta}s")
            text = (
                f"📥 **Downloading ({live_label})...**\n"
                f"{ctx_block}"
                f"{generate_progress_bar(pct)}\n"
                + " · ".join(meta_parts)
            )
        else:
            speed_txt = f" · {format_bytes(speed)}/s" if speed > 0 else ""
            text = (
                f"📥 **Downloading ({live_label})...**\n"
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


async def _send_media_resilient(
    client: Optional[Client],
    chat_id: int,
    result,
    caption: str,
    file_size: int,
    upload_progress,
    cancel_async: asyncio.Event,
) -> None:
    """Upload media via Pyrogram MTProto (up to 2 GB), warming cold peers or falling back to Bot API (<=50 MB)."""
    active_client = client if (client is not None and getattr(client, "is_connected", False)) else bot
    wait_deadline = time.monotonic() + 20.0
    while (active_client is None or not getattr(active_client, "is_connected", False)) and time.monotonic() < wait_deadline:
        if cancel_async.is_set():
            raise JobCancelledError("Cancelled by user.")
        if bot_start_task is None or bot_start_task.done():
            _schedule_bot_start()
        await asyncio.sleep(0.5)
        active_client = client if (client is not None and getattr(client, "is_connected", False)) else bot

    thumb = result.thumb_path if (result.thumb_path and os.path.exists(result.thumb_path)) else None

    async def _send_via_bot_api() -> None:
        await _run_cancellable_upload(
            bot_api_send_media_under_50mb(
                _get_http_client(),
                BOT_TOKEN or "",
                chat_id,
                result.filepath,
                caption,
                is_audio=bool(result.is_audio),
                title=result.title or "",
                duration=result.duration,
                width=result.width,
                height=result.height,
                thumb_path=thumb,
            ),
            cancel_async,
        )

    if active_client is None or not getattr(active_client, "is_connected", False):
        if file_size <= BOT_API_UPLOAD_FALLBACK_BYTES and BOT_TOKEN:
            await _send_via_bot_api()
            return
        raise RuntimeError("Telegram client not connected yet for >50 MB upload. Please wait a few seconds and retry.")

    def _build_mtproto_coro():
        if result.is_audio:
            audio_kwargs: dict = {
                "chat_id": chat_id,
                "audio": result.filepath,
                "title": result.title,
                "caption": caption,
                "progress": upload_progress,
            }
            if result.duration > 0:
                audio_kwargs["duration"] = result.duration
            if thumb:
                audio_kwargs["thumb"] = thumb
            return active_client.send_audio(**audio_kwargs)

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
        if thumb:
            video_kwargs["thumb"] = thumb
        return active_client.send_video(**video_kwargs)

    try:
        await _run_cancellable_upload(_build_mtproto_coro(), cancel_async)
        return
    except PeerIdInvalid:
        if await _warm_mtproto_peer(active_client, chat_id):
            try:
                await _run_cancellable_upload(_build_mtproto_coro(), cancel_async)
                return
            except PeerIdInvalid:
                pass
        if file_size <= BOT_API_UPLOAD_FALLBACK_BYTES and BOT_TOKEN:
            await _send_via_bot_api()
            return
        raise RuntimeError(
            "Telegram needs one message from you while the bot is Online to cache this chat for >50 MB uploads. "
            "Send /alive once and retry this link."
        )


async def execute_download(
    client: Optional[Client],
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
    url = (
        canonical_video_url(video_id.strip())
        if (video_id and re.fullmatch(r"[0-9A-Za-z_-]{11}", video_id.strip()))
        else normalize_youtube_url(url)
    )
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
            if not result.is_audio and result.width > 0 and result.height > 0:
                actual_q = _format_quality_label(result.width, result.height, quality)
                if display_label.endswith(("MP4 Video", "WEBM Video")):
                    ext_part = "WEBM" if "WEBM" in display_label else "MP4"
                    display_label = f"{item_prefix}{actual_q} {ext_part}"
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
                        stop_cli = client if (client is not None and getattr(client, "is_connected", False)) else bot
                        if stop_cli is not None:
                            with contextlib.suppress(Exception):
                                stop_cli.stop_transmission()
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
                else:
                    quality_text = _format_quality_label(result.width, result.height, quality)
                    caption = _build_media_caption(result.title, quality_text, file_size, is_audio=False)

                await _send_media_resilient(
                    client=client,
                    chat_id=chat_id,
                    result=result,
                    caption=caption,
                    file_size=file_size,
                    upload_progress=upload_progress,
                    cancel_async=job.cancel_async,
                )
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
    client: Optional[Client],
    chat_id: int,
    playlist_info: PlaylistInfo,
    range_str: Optional[str],
    summary_msg: Message,
    quality: str,
    mode: str,
    label: str,
    pl_job: Optional[JobControl] = None,
    playlist_url: str = "",
    sequential: bool = True,
) -> None:
    """Download and upload all entries in a playlist/range (sequentially one-by-one or parallel)."""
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
    mode_tag = "One by One" if sequential else "Parallel"
    pl_cancel_markup = _build_playlist_cancel_markup(pl_job)

    pl_header = _format_job_context(playlist_info.title, effective_url, icon="📑")
    await _safe_edit(
        summary_msg,
        f"{pl_header}\n"
        f"🎯 Range: `{range_label}` · Total: `{len(entries)}` videos · `{label}` · `{mode_tag}`\n"
        + ("⏳ Starting one-by-one download & upload..." if sequential else "⚡ Starting parallel download & upload pipeline..."),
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

        if sequential:
            results: list[str] = []
            for pos, entry in enumerate(entries, start=1):
                if pl_job.is_cancelled():
                    results.extend(["cancelled"] * (len(entries) - pos + 1))
                    break
                short_title = _sanitize_md_text(entry.title, max_len=48)
                await _safe_edit(
                    summary_msg,
                    f"{pl_header}\n"
                    f"🎯 Range: `{range_label}` · `{label}` · `{mode_tag}`\n"
                    f"▶️ Uploading `{pos}/{len(entries)}` (`#{entry.index}`): `{short_title}`",
                    reply_markup=pl_cancel_markup,
                )
                results.append(await _run_entry(entry))
        else:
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


async def _handle_start_cmd(cli: Optional[Client], message) -> None:
    if message.chat:
        _remember_alive_chat(message.chat.id)
    await _safe_reply(
        message,
        "👋 <b>YouTube Downloader Bot</b>\n\n"
        "Send any YouTube <b>video link</b>, <b>multi-line batch</b>, or <b>playlist URL</b> to download &amp; upload up to <b>8K/4K</b> streamable <b>MP4</b> or <b>MP3 Audio</b> (up to 2 GB).\n\n"
        "• /help — Full usage guide &amp; all examples\n"
        "• /info — Bot details, cookies, disk &amp; limits\n"
        "• /queue — Live download &amp; upload queue stats\n"
        "• /alive — Check if bot is awake &amp; ready\n"
        "• /notify — Manage auto wake-up alerts (<code>on</code> / <code>off</code>)",
        parse_mode=enums.ParseMode.HTML,
    )


async def _handle_help_cmd(cli: Optional[Client], message) -> None:
    """Send the complete, clean usage guide covering all supported bot features and flags."""
    if message.chat:
        _remember_alive_chat(message.chat.id)
    guide_html = (
        "📖 <b>Complete Usage Guide</b>\n\n"
        "<b>1️⃣ Single Video (Quality &amp; Format Picker)</b>\n"
        "Just send any YouTube link (Video / Shorts / Live):\n"
        "<pre>https://youtu.be/VIDEO_ID</pre>\n"
        "Bot checks all available resolutions (<b>8K / 4K / 2K / 1080p / 720p / 480p / MP3</b>), formats (<b>MP4 / WEBM</b>), and sizes — tap any button to start.\n\n"
        "<b>2️⃣ Quick Direct Download (No Menu)</b>\n"
        "Append <code>-q</code> to skip quality buttons:\n"
        "• <code>https://youtu.be/ID -q 1080p</code> (MP4)\n"
        "• <code>https://youtu.be/ID -q 4k</code> / <code>-q 720p</code> / <code>-q 480p</code>\n"
        "• <code>https://youtu.be/ID -q 1080p webm</code> (or <code>-q 1080w</code>)\n"
        "• <code>https://youtu.be/ID -q 480p webm</code> (or <code>-q 480w</code>)\n"
        "• <code>https://youtu.be/ID -q mp3</code> (192kbps Audio)\n\n"
        "<b>3️⃣ Multi-Line Batch Downloads (Unlimited Queue)</b>\n"
        "Paste multiple links in one message (or put one global <code>-q</code> on top):\n"
        "<pre>-q 1080p webm\n"
        "https://youtu.be/VIDEO_1\n"
        "https://youtu.be/VIDEO_2\n"
        "https://youtu.be/VIDEO_3</pre>\n\n"
        "<b>4️⃣ Playlists &amp; Ranges</b>\n"
        "Send any playlist link for 3 interactive choices:\n"
        "• <b>All (One by One)</b> — pick quality once, downloads &amp; uploads sequentially (#1 → #2 → #3)\n"
        "• <b>Individual (Pick &amp; Download)</b> — multi-select 1 or more videos (<code>⬜</code> → <code>✅</code>), tap <b>Done</b>, inspect qualities, then download 1-by-1\n"
        "• <b>Full Episode List</b> — index-numbered clickable hyperlinks with full YouTube titles\n"
        "• Range &amp; shortcuts:\n"
        "  <code>https://youtube.com/playlist?list=ID 41-60</code>\n"
        "  <code>https://youtube.com/playlist?list=ID from 41 to 60 -q 1080p webm</code>\n"
        "  <code>https://youtube.com/playlist?list=ID -list</code>\n\n"
        "<b>5️⃣ Live Cookie Updates</b>\n"
        "• Send a fresh Netscape <code>cookie.txt</code> file directly in chat (owner-only via <code>OWNER_CHAT_ID</code>) to apply immediately &amp; persist across restarts\n"
        "• /cookies — check active cookie status &amp; instructions\n"
        "• /clearcookies — remove uploaded cookies and revert to host env\n\n"
        "<b>6️⃣ Controls &amp; Commands</b>\n"
        "• Tap <code>❌ Cancel Video</code> or <code>🛑 Cancel Playlist</code> anytime to stop &amp; clean files\n"
        "• /info — Cookies, storage, limits &amp; system info\n"
        "• /queue (or /status) — Live active downloads &amp; uploads\n"
        "• /alive (or /ping) — Check bot readiness\n"
        "• /notify <code>on</code> | <code>off</code> — Toggle wake-up alive alerts"
    )
    await _safe_reply(message, guide_html, parse_mode=enums.ParseMode.HTML)


def _can_manage_cookies(message) -> tuple[bool, str]:
    """Verify sender matches configured OWNER_CHAT_ID / ADMIN_ID before updating cookies."""
    owner_ids = _parse_env_chat_ids()
    if not owner_ids:
        return (
            False,
            "⚠️ <b>Owner verification required:</b> Set <code>OWNER_CHAT_ID</code> in host environment "
            "variables to allow Telegram <code>cookie.txt</code> uploads.",
        )
    uid = getattr(getattr(message, "from_user", None), "id", None)
    cid = getattr(getattr(message, "chat", None), "id", None)
    if (uid is not None and int(uid) in owner_ids) or (cid is not None and int(cid) in owner_ids):
        return True, ""
    return (
        False,
        "⛔ Only the configured bot owner (<code>OWNER_CHAT_ID</code>) can view or update yt-dlp cookies.",
    )


def _count_cookie_rows(cookie_text: str) -> tuple[int, int]:
    """Count total Netscape rows and YouTube/Google rows without exposing secret values."""
    total_rows = 0
    yt_rows = 0
    for raw_line in (cookie_text or "").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        fields = line.split("\t")
        if len(fields) >= 7:
            total_rows += 1
            dom = fields[0].lower()
            if "youtube." in dom or "google." in dom:
                yt_rows += 1
    return total_rows, yt_rows


async def _handle_cookies_cmd(cli: Optional[Client], message) -> None:
    """Show active cookie source & explain live Telegram cookie.txt upload."""
    allowed, err_html = _can_manage_cookies(message)
    if not allowed:
        await _safe_reply(message, err_html, parse_mode=enums.ParseMode.HTML)
        return
    src = get_cookie_source_label()
    persist_note = "Cloudflare D1 + Live <code>/app/work</code>" if _is_webhook_mode() else "Live runtime storage"
    await _safe_reply(
        message,
        "🍪 <b>YouTube Cookie Settings</b>\n\n"
        f"• <b>Active Source:</b> <code>{html.escape(src)}</code>\n"
        f"• <b>Storage Mode:</b> {persist_note}\n\n"
        "<b>How to update live (no restart needed):</b>\n"
        "1. Export YouTube cookies in <b>Netscape format</b> (<code>cookie.txt</code>)\n"
        "2. Send that <code>.txt</code> file directly here in chat\n"
        "3. Use /clearcookies anytime to revert back to host <code>YT_COOKIES_GZ_B64</code>.",
        parse_mode=enums.ParseMode.HTML,
    )


async def _handle_clearcookies_cmd(cli: Optional[Client], message) -> None:
    """Clear uploaded Telegram/D1 cookie override so host env cookies take effect."""
    allowed, err_html = _can_manage_cookies(message)
    if not allowed:
        await _safe_reply(message, err_html, parse_mode=enums.ParseMode.HTML)
        return
    removed_local = clear_runtime_cookies()
    removed_d1 = await _delete_worker_cookies()
    fallback_src = get_cookie_source_label()
    await _safe_reply(
        message,
        "🧹 <b>Uploaded cookie override cleared!</b>\n"
        f"• Removed local file: <code>{'yes' if removed_local else 'none'}</code>"
        + (f" · D1 cleared: <code>{'yes' if removed_d1 else 'no'}</code>" if _is_webhook_mode() else "")
        + f"\n• <b>Active Cookie Source Now:</b> <code>{html.escape(fallback_src)}</code>",
        parse_mode=enums.ParseMode.HTML,
    )


async def _handle_document_message(cli: Optional[Client], message) -> None:
    """Accept owner-uploaded Netscape cookie.txt files cleanly in both Webhook & MTProto modes."""
    doc = getattr(message, "document", None)
    if doc is None:
        return
    allowed, err_html = _can_manage_cookies(message)
    if not allowed:
        await _safe_reply(message, err_html, parse_mode=enums.ParseMode.HTML)
        return

    filename = str(getattr(doc, "file_name", None) or "").lower()
    mime = str(getattr(doc, "mime_type", None) or "").lower()
    file_size = int(getattr(doc, "file_size", 0) or 0)
    if file_size > 2 * 1024 * 1024:
        await _safe_reply(
            message,
            "❌ <b>File too large:</b> Netscape <code>cookie.txt</code> should be under 2 MB.",
            parse_mode=enums.ParseMode.HTML,
        )
        return
    if filename and not (filename.endswith(".txt") or "cookie" in filename or mime.startswith("text/")):
        await _safe_reply(
            message,
            "⚠️ Send a Netscape <code>.txt</code> file (like <code>cookie.txt</code>) to update yt-dlp cookies.",
            parse_mode=enums.ParseMode.HTML,
        )
        return

    work_dir = _make_work_dir("yt_ck")
    try:
        dest = os.path.join(work_dir, os.path.basename(filename or "cookie.txt"))
        downloaded = await message.download(file_name=dest)
        if not downloaded or not os.path.isfile(downloaded):
            raise RuntimeError("Failed to download document from Telegram.")
        with open(downloaded, "r", encoding="utf-8", errors="replace") as fh:
            raw_content = fh.read()
        normalized = save_runtime_cookies(raw_content)
        synced_d1 = await _push_worker_cookies(normalized)
        total_rows, yt_rows = _count_cookie_rows(normalized)
        persist_msg = (
            "✅ Synced to Cloudflare D1 (persists across sleep &amp; rebuilds)"
            if synced_d1
            else ("⚠️ Local apply only (D1 sync skipped)" if _is_webhook_mode() else "💾 Applied live in local runtime storage")
        )
        await _safe_reply(
            message,
            "✅ <b>yt-dlp cookies updated live!</b>\n\n"
            f"• <b>Active Source:</b> <code>{html.escape(get_cookie_source_label())}</code>\n"
            f"• <b>Cookie Entries:</b> <code>{total_rows}</code> total (<code>{yt_rows}</code> YouTube/Google)\n"
            f"• <b>Persistence:</b> {persist_msg}\n\n"
            "Applies immediately to your next download — no restart needed!",
            parse_mode=enums.ParseMode.HTML,
        )
    except Exception as exc:
        await _safe_reply(
            message,
            f"❌ <b>Cookie update failed:</b> <code>{html.escape(str(exc)[:400])}</code>\n\n"
            "Make sure you export valid tab-separated <b>Netscape HTTP Cookie File</b> format (<code>cookie.txt</code>).",
            parse_mode=enums.ParseMode.HTML,
        )
    finally:
        shutil.rmtree(work_dir, ignore_errors=True)


async def _handle_info_cmd(cli: Optional[Client], message) -> None:
    """Display bot configuration, cookie source, disk space, and pipeline limits."""
    if message.chat:
        _remember_alive_chat(message.chat.id)
    active_dl = MAX_PARALLEL_DOWNLOADS - download_semaphore._value
    active_ul = MAX_PARALLEL_UPLOADS - upload_semaphore._value
    free_mb = shutil.disk_usage(WORK_ROOT).free // (1024 * 1024)
    delivery_mode = "Auto-Wake Webhook + D1 Queue" if _is_webhook_mode() else "MTProto Direct Polling"
    max_mb = MAX_TELEGRAM_UPLOAD_BYTES // (1024 * 1024)
    await _safe_reply(
        message,
        "ℹ️ <b>Bot &amp; System Info</b>\n\n"
        f"• <b>Cookie Source:</b> <code>{html.escape(get_cookie_source_label())}</code>\n"
        f"• <b>Delivery Mode:</b> <code>{html.escape(delivery_mode)}</code>\n"
        f"• <b>Pipeline Capacity:</b> <code>{MAX_PARALLEL_DOWNLOADS}</code> downloads + <code>{MAX_PARALLEL_UPLOADS}</code> uploads (Unlimited Queue)\n"
        f"• <b>Currently Active:</b> <code>{active_dl}</code> downloading · <code>{active_ul}</code> uploading · <code>{len(ACTIVE_JOBS)}</code> jobs\n"
        f"• <b>Max Telegram Upload:</b> <code>{max_mb} MB</code> (Streamable MP4 / MP3 with Thumbnail)\n"
        f"• <b>Disk Free:</b> <code>{free_mb:,} MB</code> (<code>{html.escape(WORK_ROOT)}</code>)\n\n"
        "Send a fresh Netscape <code>cookie.txt</code> anytime (see /cookies) · Commands: /help",
        parse_mode=enums.ParseMode.HTML,
    )


async def _handle_alive_cmd(cli: Optional[Client], message) -> None:
    if message.chat:
        _remember_alive_chat(message.chat.id)
    await _safe_reply(
        message,
        _build_alive_message(reason="wake"),
        parse_mode=enums.ParseMode.HTML,
    )


async def _handle_notify_cmd(cli: Optional[Client], message) -> None:
    if not message.chat:
        return
    arg = (message.text or "").split(None, 1)
    choice = arg[1].strip().lower() if len(arg) > 1 else "on"
    if choice in ("off", "stop", "0", "false"):
        _set_chat_alive_pref(message.chat.id, enabled=False)
        await _safe_reply(message, "🔕 Wake-up alive alerts turned **OFF** for this chat.")
    else:
        _set_chat_alive_pref(message.chat.id, enabled=True)
        await _safe_reply(message, "🔔 Wake-up alive alerts turned **ON** for this chat.")


async def _handle_queue_cmd(cli: Optional[Client], message) -> None:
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


async def _inspect_and_present_video(
    url: str,
    status_msg: Optional[Message],
    job: JobControl,
    back_callback: Optional[str] = None,
) -> None:
    """Inspect all available qualities/formats for a video and edit status_msg with the picker."""
    url = normalize_youtube_url(url)
    work_dir = _make_work_dir("yt_info")
    try:
        formats_info = await asyncio.to_thread(
            inspect_video_formats,
            url,
            work_dir,
            job.cancel_thread,
        )
        if job.is_cancelled():
            await _safe_edit(
                status_msg,
                _format_cancel_notice("🛑 **Cancelled**", url=url),
                retry_on_flood=True,
            )
            return
        keyboard = build_dynamic_keyboard(formats_info, back_callback=back_callback)
        dur_str = format_duration(formats_info.duration)
        await _safe_edit(
            status_msg,
            f"{_format_job_context(formats_info.title, url, icon='🎬')}\n"
            f"⏱ Duration: `{dur_str}`\n\n"
            "Choose quality & format:",
            reply_markup=keyboard,
            retry_on_flood=True,
        )
    except JobCancelledError:
        await _safe_edit(
            status_msg,
            _format_cancel_notice("🛑 **Cancelled**", url=url),
            retry_on_flood=True,
        )
    except Exception as exc:
        if job.is_cancelled():
            await _safe_edit(
                status_msg,
                _format_cancel_notice("🛑 **Cancelled**", url=url),
                retry_on_flood=True,
            )
            return
        err = str(exc)
        if len(err) > 700:
            err = err[:700] + "..."
        await _safe_edit(
            status_msg,
            f"❌ **Failed to fetch video formats:**\n`{err}`",
            reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("⬅️ Back to Playlist", callback_data=back_callback)]]) if back_callback else None,
            retry_on_flood=True,
        )
    finally:
        job.cleanup()
        shutil.rmtree(work_dir, ignore_errors=True)


async def _send_playlist_full_list(
    client: Optional[Client],
    chat_id: int,
    pl_info: PlaylistInfo,
    range_str: Optional[str],
    pl_url: str,
) -> int:
    """Send the complete playlist index + full YouTube title as clickable hyperlinks (chunked safely for Telegram)."""
    entries = pl_info.entries
    if not entries:
        return 0

    max_links = 40
    max_chars = 3200
    range_label = range_str or f"1-{len(entries)}"
    pl_link = f'<a href="{html.escape(pl_url, quote=True)}">{html.escape(pl_info.title)}</a>'

    chunks: list[list[str]] = []
    cur_lines: list[str] = []
    cur_len = 0
    for entry in entries:
        line = f'{entry.index}. <a href="{html.escape(entry.url, quote=True)}">{html.escape(entry.title)}</a>'
        if cur_lines and (len(cur_lines) >= max_links or cur_len + len(line) + 1 > max_chars):
            chunks.append(cur_lines)
            cur_lines = []
            cur_len = 0
        cur_lines.append(line)
        cur_len += len(line) + 1
    if cur_lines:
        chunks.append(cur_lines)

    total_parts = len(chunks)
    for part_idx, body_lines in enumerate(chunks, start=1):
        if part_idx == 1:
            part_tag = f" (Part 1/{total_parts})" if total_parts > 1 else ""
            header = (
                f"📋 <b>Full Episode List{part_tag}</b>\n"
                f"📑 {pl_link}\n"
                f"🎯 <b>Range:</b> <code>{html.escape(range_label)}</code> · <b>Total:</b> <code>{len(entries)}</code> videos\n\n"
            )
        else:
            header = f"📋 <b>Full Episode List (Part {part_idx}/{total_parts})</b>\n\n"
        await _safe_send_message(
            client,
            chat_id,
            header + "\n".join(body_lines),
            parse_mode=enums.ParseMode.HTML,
        )
        if part_idx < total_parts:
            await asyncio.sleep(0.08)
    return total_parts


async def _inspect_selected_playlist_videos(
    pl_key: str,
    selected_entries: list[PlaylistEntry],
    status_msg: Optional[Message],
    job: JobControl,
    back_callback: str,
) -> None:
    """Inspect real qualities across sampled selected playlist entries and show the shared picker."""
    sample = selected_entries[:3]
    work_dirs: list[str] = []

    async def _inspect_one(entry: PlaylistEntry) -> Optional[VideoFormatsInfo]:
        wdir = _make_work_dir("yt_sel")
        work_dirs.append(wdir)
        try:
            return await asyncio.to_thread(inspect_video_formats, entry.url, wdir, job.cancel_thread)
        except JobCancelledError:
            raise
        except Exception:
            return None

    try:
        results = await asyncio.gather(*(_inspect_one(e) for e in sample), return_exceptions=True)
        for r in results:
            if isinstance(r, JobCancelledError):
                raise r
        if job.is_cancelled():
            await _safe_edit(status_msg, _format_cancel_notice("🛑 **Cancelled**"), retry_on_flood=True)
            return

        inspected_infos = [r for r in results if isinstance(r, VideoFormatsInfo)]
        keyboard = build_selected_playlist_keyboard(
            pl_key,
            inspected_infos,
            selected_count=len(selected_entries),
            back_callback=back_callback,
        )
        picked_preview = ", ".join(f"`#{e.index}`" for e in selected_entries[:12])
        if len(selected_entries) > 12:
            picked_preview += f" (+{len(selected_entries) - 12} more)"
        sess = PENDING_PLAYLISTS.get(pl_key)
        pl_ctx = _format_job_context(sess.pl_info.title, sess.pl_url, icon="📑") if sess else "📑 **Selected Videos**"
        await _safe_edit(
            status_msg,
            f"{pl_ctx}\n"
            f"✅ Selected: `{len(selected_entries)}` videos ({picked_preview})\n"
            "📋 Mode: `One by One` (sequential download & upload)\n\n"
            "Choose quality & format for your selected videos:",
            reply_markup=keyboard,
            retry_on_flood=True,
        )
    except JobCancelledError:
        await _safe_edit(status_msg, _format_cancel_notice("🛑 **Cancelled**"), retry_on_flood=True)
    except Exception as exc:
        if job.is_cancelled():
            await _safe_edit(status_msg, _format_cancel_notice("🛑 **Cancelled**"), retry_on_flood=True)
            return
        err = str(exc)[:700]
        await _safe_edit(
            status_msg,
            f"❌ **Failed to check qualities for selected videos:**\n`{err}`",
            reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("⬅️ Back to Picker", callback_data=back_callback)]]),
            retry_on_flood=True,
        )
    finally:
        job.cleanup()
        for wd in work_dirs:
            shutil.rmtree(wd, ignore_errors=True)


async def _handle_video_message(cli: Optional[Client], message) -> None:
    if message.chat:
        _remember_alive_chat(message.chat.id)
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
                    sequential=False,
                )
                return

            job.cleanup()
            pl_key = uuid.uuid4().hex[:8]
            if len(PENDING_PLAYLISTS) >= 500:
                PENDING_PLAYLISTS.pop(next(iter(PENDING_PLAYLISTS)))
            PENDING_PLAYLISTS[pl_key] = PendingPlaylistSession(
                pl_info=pl_info,
                range_str=item.range_str,
                pl_url=item.url,
            )
            if item.list_only:
                await _send_playlist_full_list(cli, message.chat.id, pl_info, item.range_str, item.url)
            await _safe_edit(
                status_msg,
                build_playlist_mode_text(pl_info, item.range_str, item.url),
                reply_markup=build_playlist_mode_keyboard(pl_key),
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

        await _inspect_and_present_video(item.url, status_msg, job)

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


async def _handle_cancel_job(cli: Optional[Client], callback_query) -> None:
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


async def _handle_dismiss_menu(cli: Optional[Client], callback_query) -> None:
    parts = (callback_query.data or "").split("|", 2)
    kind = parts[1] if len(parts) > 1 else ""
    title = ""
    url = ""
    if kind == "v" and len(parts) == 3 and parts[2]:
        url = canonical_video_url(parts[2])
        msg_text = callback_query.message.text or ""
        first_line = msg_text.splitlines()[0] if msg_text else ""
        if first_line.startswith("🎬 "):
            title = first_line[2:].strip()
    elif kind and kind != "v":
        sess = PENDING_PLAYLISTS.pop(kind, None)
        if sess:
            title = sess.pl_info.title
            url = sess.pl_url
    await callback_query.answer("Cancelled.")
    await _safe_edit(
        callback_query.message,
        _format_cancel_notice("🛑 **Cancelled**", title=title, url=url, footer=""),
        reply_markup=None,
        retry_on_flood=True,
    )


async def _handle_playlist_mode_action(cli: Optional[Client], callback_query) -> None:
    """Handle playlist mode menu: All One-by-One, multi-select Individual picker, and Full Episode List."""
    parts = (callback_query.data or "").split("|", 3)
    action = parts[1] if len(parts) > 1 else ""
    if action == "noop":
        await callback_query.answer()
        return
    pl_key = parts[2] if len(parts) > 2 else ""
    sess = PENDING_PLAYLISTS.get(pl_key)
    if not sess:
        await callback_query.answer("Playlist session expired. Please resend the link.", show_alert=True)
        return

    pl_info, range_str, pl_url = sess.pl_info, sess.range_str, sess.pl_url
    if action == "menu":
        await callback_query.answer()
        await _safe_edit(
            callback_query.message,
            build_playlist_mode_text(pl_info, range_str, pl_url),
            reply_markup=build_playlist_mode_keyboard(pl_key),
            retry_on_flood=True,
        )
        return

    if action == "all":
        range_label = range_str or f"1-{len(pl_info.entries)}"
        await callback_query.answer("Choose quality for All (One by One)...")
        await _safe_edit(
            callback_query.message,
            f"{_format_job_context(pl_info.title, pl_url, icon='📑')}\n"
            f"🎯 Range: `{range_label}` · Total: `{len(pl_info.entries)}` videos\n"
            "📋 Mode: `All (One by One)`\n\n"
            "Choose quality & format for all videos:",
            reply_markup=build_playlist_keyboard(pl_key, include_back=True),
            retry_on_flood=True,
        )
        return

    if action == "list":
        await callback_query.answer("Sending full hyperlinked episode list...")
        _spawn_task(_send_playlist_full_list(cli, callback_query.message.chat.id, pl_info, range_str, pl_url))
        return

    if action == "clr":
        page = int(parts[3]) if len(parts) > 3 and parts[3].lstrip("-").isdigit() else 0
        sess.selected_indices.clear()
        await callback_query.answer("Cleared selections.")
        text, kb = build_playlist_picker_view(
            pl_key, pl_info, range_str, pl_url, page=page, selected_indices=sess.selected_indices
        )
        await _safe_edit(callback_query.message, text, reply_markup=kb, retry_on_flood=True)
        return

    if action == "pick":
        page = int(parts[3]) if len(parts) > 3 and parts[3].lstrip("-").isdigit() else 0
        await callback_query.answer()
        text, kb = build_playlist_picker_view(
            pl_key, pl_info, range_str, pl_url, page=page, selected_indices=sess.selected_indices
        )
        await _safe_edit(callback_query.message, text, reply_markup=kb, retry_on_flood=True)
        return

    if action == "done":
        page = int(parts[3]) if len(parts) > 3 and parts[3].lstrip("-").isdigit() else 0
        selected = sorted(i for i in sess.selected_indices if 0 <= i < len(pl_info.entries))
        if not selected:
            await callback_query.answer("Tap at least 1 video to select first.", show_alert=True)
            return

        if len(selected) == 1:
            entry = pl_info.entries[selected[0]]
            job = JobControl.create(target_url=entry.url, target_title=entry.title)
            await callback_query.answer("Checking available qualities...")
            await _safe_edit(
                callback_query.message,
                f"🔍 **Checking all available qualities & formats...**\n"
                f"{_format_job_context(entry.title, entry.url, icon='🎬')}",
                reply_markup=_build_cancel_markup(job),
                retry_on_flood=True,
            )
            _spawn_task(
                _inspect_and_present_video(
                    entry.url,
                    callback_query.message,
                    job,
                    back_callback=f"plm|pick|{pl_key}|{page}",
                )
            )
            return

        picked_entries = [pl_info.entries[i] for i in selected]
        job = JobControl.create(target_url=pl_url, target_title=pl_info.title)
        await callback_query.answer(f"Checking qualities for {len(picked_entries)} videos...")
        await _safe_edit(
            callback_query.message,
            f"🔍 **Checking available qualities for `{len(picked_entries)}` selected videos...**\n"
            f"{_format_job_context(pl_info.title, pl_url, icon='📑')}",
            reply_markup=_build_cancel_markup(job),
            retry_on_flood=True,
        )
        _spawn_task(
            _inspect_selected_playlist_videos(
                pl_key,
                picked_entries,
                callback_query.message,
                job,
                back_callback=f"plm|pick|{pl_key}|{page}",
            )
        )


async def _handle_playlist_video_pick(cli: Optional[Client], callback_query) -> None:
    """Toggle selection of a video in the Individual multi-select playlist picker."""
    parts = (callback_query.data or "").split("|", 3)
    if len(parts) < 3 or not parts[2].isdigit():
        await callback_query.answer("Invalid video selection.", show_alert=True)
        return

    pl_key = parts[1]
    abs_idx = int(parts[2])
    page = int(parts[3]) if len(parts) > 3 and parts[3].isdigit() else 0
    sess = PENDING_PLAYLISTS.get(pl_key)
    if not sess:
        await callback_query.answer("Playlist session expired. Please resend the link.", show_alert=True)
        return

    if not (0 <= abs_idx < len(sess.pl_info.entries)):
        await callback_query.answer("Video index out of range.", show_alert=True)
        return

    ep_num = sess.pl_info.entries[abs_idx].index
    if abs_idx in sess.selected_indices:
        sess.selected_indices.remove(abs_idx)
        await callback_query.answer(f"Removed #{ep_num} ({len(sess.selected_indices)} selected)")
    else:
        sess.selected_indices.add(abs_idx)
        await callback_query.answer(f"Added #{ep_num} ({len(sess.selected_indices)} selected)")

    text, kb = build_playlist_picker_view(
        pl_key, sess.pl_info, sess.range_str, sess.pl_url, page=page, selected_indices=sess.selected_indices
    )
    await _safe_edit(callback_query.message, text, reply_markup=kb, retry_on_flood=True)


async def _handle_playlist_selected_quality(cli: Optional[Client], callback_query) -> None:
    """Start one-by-one download/upload for all individually selected playlist videos."""
    parts = (callback_query.data or "").split("|", 3)
    if len(parts) != 4:
        await callback_query.answer("Invalid selection.", show_alert=True)
        return

    _, pl_key, quality, mode = parts
    sess = PENDING_PLAYLISTS.pop(pl_key, None)
    if not sess:
        await callback_query.answer("Playlist session expired. Please resend the link.", show_alert=True)
        return

    selected = sorted(i for i in sess.selected_indices if 0 <= i < len(sess.pl_info.entries))
    if not selected:
        await callback_query.answer("No videos selected. Please pick videos again.", show_alert=True)
        return

    picked_entries = [sess.pl_info.entries[i] for i in selected]
    subset_info = PlaylistInfo(
        playlist_id=sess.pl_info.playlist_id,
        title=sess.pl_info.title,
        entries=picked_entries,
    )
    if len(picked_entries) <= 6:
        custom_range = ", ".join(f"#{e.index}" for e in picked_entries)
    else:
        custom_range = f"{len(picked_entries)} selected (#{picked_entries[0].index}..#{picked_entries[-1].index})"
    res_name = _human_res_label(int(quality)) if str(quality).isdigit() else "MP3 Audio"
    label = "MP3 Audio" if mode == "mp3" else f"{res_name} {'WEBM' if mode == 'webm' else 'MP4'}"
    pl_job = JobControl.create(target_url=sess.pl_url, target_title=sess.pl_info.title)
    await callback_query.answer(f"Starting {len(picked_entries)} videos ({label})...")
    _spawn_task(
        execute_playlist_download(
            cli,
            callback_query.message.chat.id,
            subset_info,
            custom_range,
            callback_query.message,
            quality=quality,
            mode=mode,
            label=label,
            pl_job=pl_job,
            playlist_url=sess.pl_url,
            sequential=True,
        )
    )


async def _handle_playlist_quality_selected(cli: Optional[Client], callback_query) -> None:
    parts = (callback_query.data or "").split("|", 3)
    if len(parts) != 4:
        await callback_query.answer("Invalid selection.", show_alert=True)
        return

    _, pl_key, quality, mode = parts
    sess = PENDING_PLAYLISTS.pop(pl_key, None)
    if not sess:
        await callback_query.answer("Playlist session expired. Please resend the link.", show_alert=True)
        return

    pl_info, range_str, pl_url = sess.pl_info, sess.range_str, sess.pl_url
    res_name = _human_res_label(int(quality)) if str(quality).isdigit() else "MP3 Audio"
    label = "MP3 Audio" if mode == "mp3" else f"{res_name} {'WEBM' if mode == 'webm' else 'MP4'}"
    pl_job = JobControl.create(target_url=pl_url, target_title=pl_info.title)
    await callback_query.answer(f"Starting All one-by-one ({label})...")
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
            sequential=True,
        )
    )


async def _handle_quality_selected(cli: Optional[Client], callback_query) -> None:
    parts = (callback_query.data or "").split("|", 3)
    if len(parts) != 4:
        await callback_query.answer("Invalid selection.", show_alert=True)
        return

    _, video_id, format_id, mode = parts
    url = canonical_video_url(video_id)
    resolved_quality, label = _resolve_button_selection(
        getattr(callback_query.message, "reply_markup", None),
        callback_query.data or "",
        video_id,
        format_id,
        mode,
    )

    msg_text = callback_query.message.text or ""
    first_line = msg_text.splitlines()[0] if msg_text else ""
    title = first_line[2:].strip() if first_line.startswith("🎬 ") else ""

    job = JobControl.create(target_url=url, target_title=title)
    await callback_query.answer(f"Starting {label}...")
    ctx = _format_job_context(title, url)
    status_msg = callback_query.message
    await _safe_edit(
        status_msg,
        f"⏳ Preparing `{label}` download...\n{ctx}",
        reply_markup=_build_cancel_markup(job),
        retry_on_flood=True,
    )
    _spawn_task(
        execute_download(
            cli,
            callback_query.message.chat.id,
            url,
            video_id,
            status_msg,
            label=label,
            quality=resolved_quality,
            format_id=format_id,
            mode=mode,
            job=job,
        )
    )


async def _dispatch_message(cli: Optional[Client], message) -> None:
    """Route incoming Telegram messages (Pyrogram MTProto or Bot API Webhook)."""
    _record_known_username(message)
    if getattr(message, "chat", None):
        _remember_alive_chat(message.chat.id)
    if getattr(message, "document", None) is not None:
        await _handle_document_message(cli, message)
        return
    text = (getattr(message, "text", None) or "").strip()
    if not text:
        return
    if text.startswith("/"):
        cmd = text.split(None, 1)[0].split("@", 1)[0].lstrip("/").lower()
        if cmd == "start":
            await _handle_start_cmd(cli, message)
            return
        if cmd == "help":
            await _handle_help_cmd(cli, message)
            return
        if cmd == "info":
            await _handle_info_cmd(cli, message)
            return
        if cmd in ("cookies", "cookie", "setcookies"):
            await _handle_cookies_cmd(cli, message)
            return
        if cmd == "clearcookies":
            await _handle_clearcookies_cmd(cli, message)
            return
        if cmd in ("alive", "ping"):
            await _handle_alive_cmd(cli, message)
            return
        if cmd == "notify":
            await _handle_notify_cmd(cli, message)
            return
        if cmd in ("queue", "status"):
            await _handle_queue_cmd(cli, message)
            return
    if _YOUTUBE_URL_RE.search(text):
        await _handle_video_message(cli, message)


async def _dispatch_callback(cli: Optional[Client], callback_query) -> None:
    """Route inline keyboard callbacks (Pyrogram MTProto or Bot API Webhook)."""
    _record_known_username(callback_query)
    if getattr(getattr(callback_query, "message", None), "chat", None):
        _remember_alive_chat(callback_query.message.chat.id)
    data = getattr(callback_query, "data", "") or ""
    if data.startswith("cancel|"):
        await _handle_cancel_job(cli, callback_query)
    elif data.startswith("dismiss|"):
        await _handle_dismiss_menu(cli, callback_query)
    elif data.startswith("plm|"):
        await _handle_playlist_mode_action(cli, callback_query)
    elif data.startswith("plv|"):
        await _handle_playlist_video_pick(cli, callback_query)
    elif data.startswith("pls|"):
        await _handle_playlist_selected_quality(cli, callback_query)
    elif data.startswith("pl|"):
        await _handle_playlist_quality_selected(cli, callback_query)
    elif data.startswith("dl|"):
        await _handle_quality_selected(cli, callback_query)


async def _process_webhook_update(update: dict, spawn_jobs: bool = True) -> bool:
    """Deduplicate and execute a raw Telegram webhook update via Bot API + Pyrogram uploader."""
    if not BOT_TOKEN:
        return False
    raw_uid = update.get("update_id")
    if raw_uid is not None:
        with contextlib.suppress(ValueError, TypeError):
            if not await _mark_update_seen(int(raw_uid)):
                return False

    kind, obj = parse_webhook_update(update, BOT_TOKEN, _get_http_client())
    if kind == "message" and obj is not None:
        if spawn_jobs:
            _spawn_task(_dispatch_message(bot, obj))
        else:
            await _dispatch_message(bot, obj)
        return True
    if kind == "callback_query" and obj is not None:
        if spawn_jobs:
            _spawn_task(_dispatch_callback(bot, obj))
        else:
            await _dispatch_callback(bot, obj)
        return True
    return False


def _create_bot_client(session_string: Optional[str] = None) -> Client:
    """Create Pyrogram Client: passive peer-caching in webhook mode, full handlers in polling mode."""
    kwargs: dict = {
        "api_id": int(API_ID),
        "api_hash": API_HASH,
        "bot_token": BOT_TOKEN,
        "in_memory": True,
        "max_concurrent_transmissions": MAX_PARALLEL_UPLOADS,
    }
    if session_string:
        kwargs["session_string"] = session_string
    client = Client("my_bot", **kwargs)

    if _is_webhook_mode():
        @client.on_raw_update()
        async def _capture_raw_peers(cli: Client, update, users, chats) -> None:
            if users or chats:
                _schedule_session_sync(delay=2.0)

        return client

    @client.on_message(filters.command("start"))
    async def start_cmd(cli: Client, message: Message) -> None:
        await _handle_start_cmd(cli, message)

    @client.on_message(filters.command("help"))
    async def help_cmd(cli: Client, message: Message) -> None:
        await _handle_help_cmd(cli, message)

    @client.on_message(filters.command("info"))
    async def info_cmd(cli: Client, message: Message) -> None:
        await _handle_info_cmd(cli, message)

    @client.on_message(filters.command(["cookies", "cookie", "setcookies"]))
    async def cookies_cmd(cli: Client, message: Message) -> None:
        await _handle_cookies_cmd(cli, message)

    @client.on_message(filters.command("clearcookies"))
    async def clearcookies_cmd(cli: Client, message: Message) -> None:
        await _handle_clearcookies_cmd(cli, message)

    @client.on_message(filters.document)
    async def document_handler(cli: Client, message: Message) -> None:
        await _handle_document_message(cli, message)

    @client.on_message(filters.command(["alive", "ping"]))
    async def alive_cmd(cli: Client, message: Message) -> None:
        await _handle_alive_cmd(cli, message)

    @client.on_message(filters.command("notify"))
    async def notify_cmd(cli: Client, message: Message) -> None:
        await _handle_notify_cmd(cli, message)

    @client.on_message(filters.command(["queue", "status"]))
    async def queue_cmd(cli: Client, message: Message) -> None:
        await _handle_queue_cmd(cli, message)

    @client.on_message(filters.text & filters.regex(r"(?i)(youtube(?:-nocookie)?\.com|youtu\.be)"))
    async def process_video(cli: Client, message: Message) -> None:
        await _handle_video_message(cli, message)

    @client.on_callback_query(filters.regex(r"^cancel\|"))
    async def on_cancel_job(cli: Client, callback_query: CallbackQuery) -> None:
        await _handle_cancel_job(cli, callback_query)

    @client.on_callback_query(filters.regex(r"^dismiss\|"))
    async def on_dismiss_menu(cli: Client, callback_query: CallbackQuery) -> None:
        await _handle_dismiss_menu(cli, callback_query)

    @client.on_callback_query(filters.regex(r"^plm\|"))
    async def on_playlist_mode_action(cli: Client, callback_query: CallbackQuery) -> None:
        await _handle_playlist_mode_action(cli, callback_query)

    @client.on_callback_query(filters.regex(r"^plv\|"))
    async def on_playlist_video_pick(cli: Client, callback_query: CallbackQuery) -> None:
        await _handle_playlist_video_pick(cli, callback_query)

    @client.on_callback_query(filters.regex(r"^pls\|"))
    async def on_playlist_selected_quality(cli: Client, callback_query: CallbackQuery) -> None:
        await _handle_playlist_selected_quality(cli, callback_query)

    @client.on_callback_query(filters.regex(r"^pl\|"))
    async def on_playlist_quality_selected(cli: Client, callback_query: CallbackQuery) -> None:
        await _handle_playlist_quality_selected(cli, callback_query)

    @client.on_callback_query(filters.regex(r"^dl\|"))
    async def on_quality_selected(cli: Client, callback_query: CallbackQuery) -> None:
        await _handle_quality_selected(cli, callback_query)

    return client


async def _sync_bot_commands() -> None:
    """Register clean Telegram slash commands for autocomplete menus."""
    if not BOT_TOKEN:
        return
    commands = [
        {"command": "start", "description": "Welcome & quick overview"},
        {"command": "help", "description": "Complete usage guide & examples"},
        {"command": "info", "description": "Bot info, cookies, disk & limits"},
        {"command": "cookies", "description": "Update live YouTube cookies"},
        {"command": "clearcookies", "description": "Reset uploaded cookie override"},
        {"command": "queue", "description": "Live download/upload pipeline status"},
        {"command": "alive", "description": "Check if bot is awake & ready"},
        {"command": "notify", "description": "Toggle wake-up alive alerts (on/off)"},
    ]
    with contextlib.suppress(Exception):
        await bot_api_call(_get_http_client(), BOT_TOKEN, "setMyCommands", {"commands": commands})


async def _start_bot_with_retry() -> None:
    """Start Pyrogram in the background with FloodWait, session restore, and pending D1 queue drain."""
    global bot
    if not (API_ID and API_HASH and BOT_TOKEN):
        print("WARNING: Telegram credentials not set. Bot will not start.")
        _pending_drain_done.set()
        return

    delay = 5
    webhook_mode = _is_webhook_mode()
    if webhook_mode:
        _pending_drain_done.clear()

    use_saved_session = webhook_mode
    while True:
        saved_session_str: Optional[str] = None
        saved_peers: list = []
        try:
            if bot is None:
                if use_saved_session:
                    saved_session_str, saved_peers = await _fetch_worker_session()
                bot = _create_bot_client(session_string=saved_session_str)
            if not bot.is_connected:
                await bot.start()
                if webhook_mode and saved_peers:
                    restored = await _restore_peers_from_session(bot, saved_peers)
                    print(f"Restored {restored} cached MTProto peer(s) from D1.")
                if webhook_mode:
                    await _fetch_worker_cookies()
                print(
                    f"Telegram bot started successfully! "
                    f"(webhook={webhook_mode}, cookies={get_cookie_source_label()})"
                )
                await _sync_bot_commands()
                if webhook_mode:
                    if not saved_session_str:
                        await _sync_worker_session(bot, force=True)
                    _, notice_chats = await _fetch_and_drain_pending()
                    await _notify_alive_once(reason="awake", skip_chats=set(notice_chats))
                    _pending_drain_done.set()
                    await _fetch_and_drain_pending(max_rounds=1)
                else:
                    _pending_drain_done.set()
                    await _notify_alive_once(reason="awake")
            elif not _pending_drain_done.is_set():
                _pending_drain_done.set()
            return
        except FloodWait as fw:
            wait_seconds = int(getattr(fw, "value", 15)) + 1
            print(f"Telegram FloodWait during startup: sleeping {wait_seconds}s before retry...")
            bot = None
            await asyncio.sleep(wait_seconds)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            if use_saved_session and saved_session_str:
                print(f"Saved session failed ({exc}); retrying with fresh MTProto session...")
                use_saved_session = False
                bot = None
                await asyncio.sleep(1)
                continue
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
    global bot, bot_start_task, _http_client, _http_client_loop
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
        if _is_webhook_mode():
            with contextlib.suppress(Exception):
                await _sync_worker_session(bot)
        with contextlib.suppress(Exception):
            await bot.stop()
    if _http_client and not _http_client.is_closed:
        with contextlib.suppress(Exception):
            await _http_client.aclose()
    _http_client = None
    _http_client_loop = None


@app.get("/")
async def ping() -> dict:
    """Health and wake-up check endpoint for Blitz."""
    configured = bool(API_ID and API_HASH and BOT_TOKEN)
    connected = bool(bot and bot.is_connected)
    webhook_mode = _is_webhook_mode()
    draining = webhook_mode and not _pending_drain_done.is_set()
    if configured and not connected:
        _schedule_bot_start()
    return {
        "status": "awake",
        "bot_configured": configured,
        "bot_connected": connected,
        "webhook_mode": webhook_mode,
        "draining": draining,
        "cookies": get_cookie_source_label(),
        "alive_targets": len(_get_alive_target_chat_ids()),
        "parallel": {
            "max_downloads": MAX_PARALLEL_DOWNLOADS,
            "max_uploads": MAX_PARALLEL_UPLOADS,
            "max_buffered_disk_jobs": MAX_BUFFERED_DISK_JOBS,
            "active_jobs": len(ACTIVE_JOBS),
            "background_tasks": len(BACKGROUND_TASKS),
        },
        "storage": _get_storage_debug(),
    }


@app.post("/tg-update")
async def telegram_webhook_update(request: Request):
    """Receive a live forwarded Telegram update from the Cloudflare Auto-Wake Worker."""
    token = (request.headers.get("x-wake-token") or "").strip()
    if not _verify_wake_token(token):
        return JSONResponse({"ok": False, "error": "unauthorized"}, status_code=401)
    try:
        update = await request.json()
    except Exception:
        return JSONResponse({"ok": False, "error": "invalid_json"}, status_code=400)
    if not isinstance(update, dict):
        return JSONResponse({"ok": False, "error": "invalid_update"}, status_code=400)

    if _is_webhook_mode() and not _pending_drain_done.is_set():
        _schedule_bot_start()
        with contextlib.suppress(asyncio.TimeoutError):
            await asyncio.wait_for(_pending_drain_done.wait(), timeout=2.5)
        if not _pending_drain_done.is_set():
            return JSONResponse({"ok": False, "error": "draining"}, status_code=503)

    _spawn_task(_process_webhook_update(update, spawn_jobs=True))
    return {"ok": True}


@app.post("/wake")
@app.get("/wake")
async def wake_notify(request: Request):
    """Send a Telegram 'I'm Alive' alert when poked by the authorized wake worker."""
    token = (
        request.headers.get("x-wake-token")
        or request.query_params.get("token")
        or ""
    ).strip()
    if not _verify_wake_token(token):
        return JSONResponse({"ok": False, "error": "unauthorized"}, status_code=401)

    configured = bool(API_ID and API_HASH and BOT_TOKEN)
    connected = bool(bot and bot.is_connected)
    if configured and not connected:
        _schedule_bot_start()
        return {"ok": True, "bot_connected": False, "notified": False, "reason": "starting"}

    notified = await _notify_alive_once(reason="wake") if connected else False
    return {"ok": True, "bot_connected": connected, "notified": notified}
