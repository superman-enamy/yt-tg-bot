"""FastAPI + Pyrogram Telegram bot powered by yt-dlp with custom cookies."""

import asyncio

try:
    asyncio.get_running_loop()
except RuntimeError:
    asyncio.set_event_loop(asyncio.new_event_loop())

import contextlib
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
from pyrogram.errors import FloodWait
from pyrogram.types import CallbackQuery, InlineKeyboardButton, InlineKeyboardMarkup, Message

from downloader import download_media, extract_video_id, get_cookie_source_label

load_dotenv()

API_ID = os.environ.get("API_ID")
API_HASH = os.environ.get("API_HASH")
BOT_TOKEN = os.environ.get("BOT_TOKEN")
MAX_TELEGRAM_UPLOAD_BYTES = 2000 * 1024 * 1024

app = FastAPI()
bot: Optional[Client] = None
bot_start_task: Optional[asyncio.Task] = None
download_semaphore = asyncio.Semaphore(2)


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


def _build_quality_keyboard(video_id: str) -> InlineKeyboardMarkup:
    """Build inline quality selection keyboard using '|' delimiter."""
    return InlineKeyboardMarkup([
        [
            InlineKeyboardButton("🎥 1080p", callback_data=f"dl|{video_id}|1080"),
            InlineKeyboardButton("🎥 720p", callback_data=f"dl|{video_id}|720"),
        ],
        [
            InlineKeyboardButton("🎥 480p", callback_data=f"dl|{video_id}|480"),
            InlineKeyboardButton("🎥 360p", callback_data=f"dl|{video_id}|360"),
        ],
        [
            InlineKeyboardButton("🎥 240p", callback_data=f"dl|{video_id}|240"),
            InlineKeyboardButton("🎵 MP3 Audio", callback_data=f"dl|{video_id}|mp3"),
        ],
    ])


async def execute_download(
    client: Client,
    chat_id: int,
    url: str,
    video_id: Optional[str],
    quality: str,
    status_msg: Message,
) -> None:
    """Download media via yt-dlp in a worker thread and upload it to Telegram."""
    work_dir = os.path.join(tempfile.gettempdir(), f"yt_{uuid.uuid4().hex}")
    loop = asyncio.get_running_loop()

    async def safe_edit(text: str) -> None:
        try:
            await status_msg.edit_text(text)
        except Exception:
            pass

    def progress_cb(stage: str, downloaded: int, total: int) -> None:
        if stage == "processing":
            label = "🔧 **Processing / merging media...**"
        elif total > 0:
            pct = (downloaded / total) * 100.0
            label = (
                f"📥 **Downloading ({quality})...**\n"
                f"{generate_progress_bar(pct)}\n"
                f"{format_bytes(downloaded)} / {format_bytes(total)}"
            )
        else:
            label = f"📥 **Downloading ({quality})...**\nDownloaded: {format_bytes(downloaded)}"
        asyncio.run_coroutine_threadsafe(safe_edit(label), loop)

    try:
        async with download_semaphore:
            await safe_edit(f"⏳ **Starting yt-dlp download ({quality})...**")
            result = await asyncio.to_thread(download_media, url, video_id, quality, work_dir, progress_cb)

            file_size = os.path.getsize(result.filepath)
            if file_size > MAX_TELEGRAM_UPLOAD_BYTES:
                await safe_edit(
                    f"❌ File is `{format_bytes(file_size)}`, which exceeds Telegram's 2 GB limit. "
                    "Please pick a lower quality."
                )
                return

            last_upload_time = [time.time()]

            async def upload_progress(current: int, total: int) -> None:
                now = time.time()
                if now - last_upload_time[0] < 2.5:
                    return
                pct = (current / total) * 100.0 if total > 0 else 0.0
                text = (
                    f"📤 **Uploading ({quality}) to Telegram...**\n"
                    f"{result.title}\n"
                    f"{generate_progress_bar(pct)}\n"
                    f"{format_bytes(current)} / {format_bytes(total)}"
                )
                last_upload_time[0] = now
                await safe_edit(text)

            await safe_edit(f"📤 **Uploading ({quality}) to Telegram...**\n{result.title}")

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
        await safe_edit(f"❌ **Download / Upload failed:**\n`{err_text}`")
    finally:
        shutil.rmtree(work_dir, ignore_errors=True)


def _create_bot_client() -> Client:
    """Create and configure the Pyrogram Client with all message and callback handlers."""
    client = Client(
        "my_bot",
        api_id=int(API_ID),
        api_hash=API_HASH,
        bot_token=BOT_TOKEN,
        in_memory=True,
    )

    @client.on_message(filters.command("start"))
    async def start_cmd(cli: Client, message: Message) -> None:
        cookie_state = get_cookie_source_label()
        await message.reply_text(
            "👋 **YouTube Downloader Bot (yt-dlp)**\n\n"
            "Send any YouTube link and choose a quality!\n"
            "You can also pass quality directly: `https://youtu.be/... -q 720p` or `-q mp3`\n"
            f"🍪 Cookies: `{cookie_state}`"
        )

    @client.on_message(filters.text & filters.regex(r"(youtube\.com|youtu\.be)"))
    async def process_video(cli: Client, message: Message) -> None:
        text = (message.text or "").strip()
        quality_match = re.search(r"-q\s*(1080|720|480|360|240|mp3)p?", text, re.IGNORECASE)
        quality = quality_match.group(1).lower() if quality_match else None
        clean_url = re.sub(r"-q\s*(1080|720|480|360|240|mp3)p?", "", text, flags=re.IGNORECASE).strip()

        video_id = extract_video_id(clean_url)
        if not video_id:
            await message.reply_text("❌ Could not extract a YouTube video ID from that link.")
            return

        if quality:
            status_msg = await message.reply_text(f"⏳ Preparing `{quality}` download...")
            await execute_download(cli, message.chat.id, clean_url, video_id, quality, status_msg)
        else:
            await message.reply_text(
                "🎬 **Choose Download Quality:**",
                reply_markup=_build_quality_keyboard(video_id),
            )

    @client.on_callback_query(filters.regex(r"^dl\|"))
    async def on_quality_selected(cli: Client, callback_query: CallbackQuery) -> None:
        parts = (callback_query.data or "").split("|", 2)
        if len(parts) != 3:
            await callback_query.answer("Invalid selection.", show_alert=True)
            return

        _, video_id, quality = parts
        url = f"https://www.youtube.com/watch?v={video_id}"
        await callback_query.answer(f"Starting {quality}...")
        status_msg = await callback_query.message.edit_text(f"⏳ Preparing `{quality}` download...")
        await execute_download(cli, callback_query.message.chat.id, url, video_id, quality, status_msg)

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


@app.on_event("startup")
async def on_startup() -> None:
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
    }
