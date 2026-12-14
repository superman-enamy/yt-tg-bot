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
import time
import uuid
from typing import Optional

from dotenv import load_dotenv
from fastapi import FastAPI
from pyrogram import Client, filters
from pyrogram.errors import FloodWait, MessageNotModified
from pyrogram.types import CallbackQuery, InlineKeyboardButton, InlineKeyboardMarkup, Message

from downloader import (
    VideoFormatsInfo,
    download_media,
    extract_video_id,
    get_cookie_source_label,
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
download_semaphore = asyncio.Semaphore(MAX_PARALLEL_DOWNLOADS)
upload_semaphore = asyncio.Semaphore(MAX_PARALLEL_UPLOADS)


def _safe_video_filename(title: str) -> str:
    """Build a Telegram-friendly .mp4 filename from a video title."""
    cleaned = re.sub(r'[\\/:*?"<>|\r\n\t]+', " ", title or "").strip(" .")
    cleaned = re.sub(r"\s+", " ", cleaned)[:80].strip(" .")
    return f"{cleaned or 'video'}.mp4"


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

    return InlineKeyboardMarkup(rows)


async def _safe_edit(status_msg: Message, text: str) -> None:
    """Edit a Telegram status message while tolerating duplicate text and FloodWait."""
    try:
        await status_msg.edit_text(text)
    except MessageNotModified:
        pass
    except FloodWait as fw:
        await asyncio.sleep(int(getattr(fw, "value", 5)) + 1)
    except Exception:
        pass


async def _stream_download_progress(
    status_msg: Message,
    dl_state: dict,
    stop_event: asyncio.Event,
    label: str,
) -> None:
    """Flush latest yt-dlp download stats cleanly every 2.0s without edit races."""
    last_text = ""

    async def flush_dl() -> None:
        nonlocal last_text
        stage = dl_state.get("stage")
        if not stage:
            return
        downloaded = dl_state.get("downloaded", 0)
        total = dl_state.get("total", 0)
        speed = dl_state.get("speed", 0.0)
        eta = dl_state.get("eta", 0)

        if stage == "processing":
            text = f"🔧 **Processing / merging ({label})...**"
        elif total > 0:
            pct = (downloaded / total) * 100.0
            meta_parts = [f"{format_bytes(downloaded)} / {format_bytes(total)}"]
            if speed > 0:
                meta_parts.append(f"{format_bytes(speed)}/s")
            if eta > 0:
                meta_parts.append(f"ETA {eta}s")
            text = (
                f"📥 **Downloading ({label})...**\n"
                f"{generate_progress_bar(pct)}\n"
                + " · ".join(meta_parts)
            )
        else:
            speed_txt = f" · {format_bytes(speed)}/s" if speed > 0 else ""
            text = (
                f"📥 **Downloading ({label})...**\n"
                f"Downloaded: {format_bytes(downloaded)}{speed_txt}"
            )

        if text == last_text:
            return
        await _safe_edit(status_msg, text)
        last_text = text

    with contextlib.suppress(asyncio.TimeoutError):
        await asyncio.wait_for(stop_event.wait(), timeout=0.5)

    while not stop_event.is_set():
        await flush_dl()
        with contextlib.suppress(asyncio.TimeoutError):
            await asyncio.wait_for(stop_event.wait(), timeout=2.5)


async def execute_download(
    client: Client,
    chat_id: int,
    url: str,
    video_id: Optional[str],
    status_msg: Message,
    label: str,
    quality: Optional[str] = None,
    format_id: Optional[str] = None,
    mode: str = "mp4",
) -> None:
    """Download media via yt-dlp on disk and upload it in parallel as streamable video/audio."""
    work_dir = _make_work_dir("yt")
    dl_state: dict = {}

    def progress_cb(stats: dict) -> None:
        dl_state.update(stats)

    try:
        if download_semaphore.locked():
            await _safe_edit(status_msg, f"⏳ **Queued for download ({label})...**")

        async with download_semaphore:
            await _safe_edit(status_msg, f"⏳ **Starting download ({label})...**")
            stop_dl = asyncio.Event()
            dl_task = asyncio.create_task(_stream_download_progress(status_msg, dl_state, stop_dl, label))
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
                )
            finally:
                stop_dl.set()
                await dl_task

        file_size = os.path.getsize(result.filepath)
        if file_size > MAX_TELEGRAM_UPLOAD_BYTES:
            await _safe_edit(
                status_msg,
                f"❌ File is `{format_bytes(file_size)}`, which exceeds Telegram's 2 GB limit. "
                "Please pick a smaller quality or format.",
            )
            return

        if upload_semaphore.locked():
            await _safe_edit(status_msg, f"⏳ **Queued for upload ({label})...**\n{result.title}")

        async with upload_semaphore:
            last_upload_time = [time.time()]
            upload_started_at = time.monotonic()

            async def upload_progress(current: int, total: int) -> None:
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
                text = (
                    f"📤 **Uploading ({label}) to Telegram...**\n"
                    f"{result.title}\n"
                    f"{generate_progress_bar(pct)}\n"
                    + " · ".join(meta_parts)
                )
                last_upload_time[0] = now
                await _safe_edit(status_msg, text)

            await _safe_edit(status_msg, f"📤 **Uploading ({label}) to Telegram...**\n{result.title}")

            if result.is_audio:
                audio_kwargs: dict = {
                    "chat_id": chat_id,
                    "audio": result.filepath,
                    "title": result.title,
                    "caption": f"🎵 **{result.title}**\n\n🔗 {url}",
                    "progress": upload_progress,
                }
                if result.duration > 0:
                    audio_kwargs["duration"] = result.duration
                if result.thumb_path and os.path.exists(result.thumb_path):
                    audio_kwargs["thumb"] = result.thumb_path
                await client.send_audio(**audio_kwargs)
            else:
                video_kwargs: dict = {
                    "chat_id": chat_id,
                    "video": result.filepath,
                    "file_name": _safe_video_filename(result.title),
                    "caption": f"🎬 **{result.title}**\n\n🔗 {url}",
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
                await client.send_video(**video_kwargs)

        with contextlib.suppress(Exception):
            await status_msg.delete()

    except Exception as exc:
        err_text = str(exc)
        if len(err_text) > 800:
            err_text = err_text[:800] + "..."
        await _safe_edit(status_msg, f"❌ **Download / Upload failed:**\n`{err_text}`")
    finally:
        shutil.rmtree(work_dir, ignore_errors=True)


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
        await message.reply_text(
            "👋 **YouTube Downloader Bot (yt-dlp)**\n\n"
            "Send any YouTube link and I'll check all available qualities (**up to 4K/8K**), "
            "formats (**MP4 / WEBM / MP3**), and sizes.\n"
            "⚡ Supports **parallel downloads & uploads**, and converts any video format (including WEBM) "
            "into **streamable MP4 video**.\n\n"
            "Quick command: `https://youtu.be/... -q 4k` / `-q 1080p` / `-q mp3`\n"
            f"🍪 Cookies: `{cookie_state}`"
        )

    @client.on_message(filters.text & filters.regex(r"(youtube\.com|youtu\.be)"))
    async def process_video(cli: Client, message: Message) -> None:
        text = (message.text or "").strip()
        q_regex = r"-q\s*(8k|4320|4k|2160|2k|1440|1080|720|480|360|240|144|mp3)p?"
        quality_match = re.search(q_regex, text, re.IGNORECASE)
        raw_q = quality_match.group(1).lower() if quality_match else None
        quality = QUALITY_ALIASES.get(raw_q) if raw_q else None
        clean_url = re.sub(q_regex, "", text, flags=re.IGNORECASE).strip()

        video_id = extract_video_id(clean_url)
        if not video_id:
            await message.reply_text("❌ Could not extract a YouTube video ID from that link.")
            return

        if quality:
            status_msg = await message.reply_text(f"⏳ Preparing `{raw_q}` download...")
            mode = "mp3" if quality == "mp3" else "mp4"
            await execute_download(
                cli,
                message.chat.id,
                clean_url,
                video_id,
                status_msg,
                label=raw_q.upper(),
                quality=quality,
                mode=mode,
            )
            return

        status_msg = await message.reply_text("🔍 **Checking all available qualities & formats...**")
        work_dir = _make_work_dir("yt_info")
        try:
            formats_info = await asyncio.to_thread(inspect_video_formats, clean_url, work_dir)
            keyboard = build_dynamic_keyboard(formats_info)
            dur_str = format_duration(formats_info.duration)
            await status_msg.edit_text(
                f"🎬 **{formats_info.title}**\n"
                f"⏱ Duration: `{dur_str}`\n\n"
                "Choose quality & format:",
                reply_markup=keyboard,
            )
        except Exception as exc:
            err = str(exc)
            if len(err) > 700:
                err = err[:700] + "..."
            await status_msg.edit_text(f"❌ **Failed to fetch video formats:**\n`{err}`")
        finally:
            shutil.rmtree(work_dir, ignore_errors=True)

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

        await callback_query.answer(f"Starting {display_ext}...")
        status_msg = await callback_query.message.edit_text(f"⏳ Preparing `{label}` download...")
        await execute_download(
            cli,
            callback_query.message.chat.id,
            url,
            video_id,
            status_msg,
            label=label,
            format_id=format_id,
            mode=mode,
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
        },
        "storage": _get_storage_debug(),
    }
