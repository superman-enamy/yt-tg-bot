"""yt-dlp media downloader, cookie loader, thumbnail, and FFmpeg helpers."""

from __future__ import annotations

import base64
import glob
import gzip
import json
import os
import re
import shutil
import subprocess
import time
from dataclasses import dataclass
from typing import Callable, Optional

import httpx
import yt_dlp

DEFAULT_LOCAL_COOKIE_PATH = "/storage/emulated/0/Download/cookie.txt"


@dataclass
class DownloadResult:
    """Metadata and paths produced by a yt-dlp download job."""

    filepath: str
    title: str
    duration: int
    width: int
    height: int
    thumb_path: Optional[str]
    is_audio: bool


def extract_video_id(text: str) -> Optional[str]:
    """Extract an 11-character YouTube video ID from standard, Shorts, Live, or youtu.be URLs."""
    if not text:
        return None
    patterns = [
        r"(?:v=|youtu\.be\/|\/(?:shorts|live|embed|v)\/)([0-9A-Za-z_-]{11})",
    ]
    for pattern in patterns:
        match = re.search(pattern, text)
        if match:
            return match.group(1)
    return None


def _read_cookie_text() -> tuple[str, Optional[str]]:
    """Resolve cookie content from env vars or local files without returning secrets on error."""
    env_file = os.environ.get("COOKIES_FILE", "").strip()
    if env_file and os.path.isfile(env_file):
        with open(env_file, "r", encoding="utf-8", errors="replace") as fh:
            content = fh.read().strip()
        if content:
            return "file", content

    for local_name in ("cookie.txt", "cookies.txt"):
        if os.path.isfile(local_name):
            with open(local_name, "r", encoding="utf-8", errors="replace") as fh:
                content = fh.read().strip()
            if content:
                return "file", content

    gz_b64_val = os.environ.get("YT_COOKIES_GZ_B64", "").strip()
    if gz_b64_val:
        try:
            decoded = gzip.decompress(base64.b64decode(gz_b64_val)).decode("utf-8", errors="replace").strip()
            if decoded:
                return "env_gz_b64", decoded
        except Exception:
            pass

    b64_val = os.environ.get("YT_COOKIES_B64", "").strip()
    if b64_val:
        try:
            decoded = base64.b64decode(b64_val).decode("utf-8", errors="replace").strip()
            if decoded:
                return "env_b64", decoded
        except Exception:
            pass

    raw_val = os.environ.get("YT_COOKIES", "").strip()
    if raw_val:
        normalized = raw_val.replace("\\n", "\n") if "\n" not in raw_val else raw_val
        if normalized:
            return "env", normalized

    if os.path.isfile(DEFAULT_LOCAL_COOKIE_PATH):
        with open(DEFAULT_LOCAL_COOKIE_PATH, "r", encoding="utf-8", errors="replace") as fh:
            content = fh.read().strip()
        if content:
            return "local_download", content

    return "none", None


def get_cookie_source_label() -> str:
    """Return a non-sensitive label describing where cookies are loaded from."""
    source, _ = _read_cookie_text()
    return source


def materialize_cookie_file(dest_path: str) -> Optional[str]:
    """Write a per-job Netscape cookie file so yt-dlp never corrupts or mutates shared cookies."""
    _, content = _read_cookie_text()
    if not content:
        return None
    with open(dest_path, "w", encoding="utf-8") as fh:
        fh.write(content + "\n")
    try:
        os.chmod(dest_path, 0o600)
    except OSError:
        pass
    return dest_path


def detect_js_runtimes() -> dict:
    """Detect available JS runtimes for yt-dlp YouTube challenge solving."""
    if shutil.which("deno"):
        return {"deno": {}}
    if shutil.which("node"):
        return {"node": {}}
    return {}


def build_format_selector(quality: str) -> str:
    """Build yt-dlp format selector favoring H.264/AAC MP4 for native Telegram playback."""
    if quality == "mp3":
        return "bestaudio/best"
    return (
        f"bestvideo[height<=?{quality}][vcodec^=avc1]+bestaudio[acodec^=mp4a]/"
        f"bestvideo[height<=?{quality}][ext=mp4]+bestaudio[ext=m4a]/"
        f"bestvideo[height<=?{quality}]+bestaudio/"
        f"best[height<=?{quality}]/best"
    )


def get_video_metadata(filepath: str) -> tuple[int, int, int]:
    """Extract (duration, width, height) using ffprobe."""
    try:
        cmd = [
            "ffprobe",
            "-v",
            "quiet",
            "-print_format",
            "json",
            "-show_format",
            "-show_streams",
            filepath,
        ]
        result = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, check=False)
        data = json.loads(result.stdout or "{}")
        duration = int(float(data.get("format", {}).get("duration", 0) or 0))
        width = 0
        height = 0
        for stream in data.get("streams", []):
            if stream.get("codec_type") == "video":
                width = int(stream.get("width", 0) or 0)
                height = int(stream.get("height", 0) or 0)
                break
        return duration, width, height
    except Exception:
        return 0, 0, 0


def ensure_faststart(filepath: str) -> str:
    """Move MOOV atom to start of MP4 so Telegram streaming and seeking work smoothly."""
    if not filepath.lower().endswith(".mp4"):
        return filepath
    fixed_path = f"{filepath[:-4]}_faststart.mp4"
    try:
        subprocess.run(
            ["ffmpeg", "-y", "-i", filepath, "-c", "copy", "-movflags", "+faststart", fixed_path],
            check=True,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        os.remove(filepath)
        return fixed_path
    except Exception:
        if os.path.exists(fixed_path):
            os.remove(fixed_path)
        return filepath


def download_thumbnail(video_id: Optional[str], thumb_url: Optional[str], work_dir: str) -> Optional[str]:
    """Download a video thumbnail and convert it to a <=320px JPEG required by Telegram."""
    candidates = []
    if thumb_url:
        candidates.append(thumb_url)
    if video_id:
        candidates.extend([
            f"https://img.youtube.com/vi/{video_id}/maxresdefault.jpg",
            f"https://img.youtube.com/vi/{video_id}/hqdefault.jpg",
        ])

    raw_path = os.path.join(work_dir, "thumb_raw")
    jpg_path = os.path.join(work_dir, "thumb.jpg")

    with httpx.Client(timeout=15.0, follow_redirects=True) as client:
        for url in candidates:
            try:
                resp = client.get(url)
                if resp.status_code != 200 or not resp.content:
                    continue
                with open(raw_path, "wb") as tf:
                    tf.write(resp.content)
                subprocess.run(
                    ["ffmpeg", "-y", "-i", raw_path, "-vf", "scale=320:-1", "-q:v", "3", jpg_path],
                    check=True,
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                )
                if os.path.exists(jpg_path) and os.path.getsize(jpg_path) > 0:
                    return jpg_path
            except Exception:
                continue
    return None


def _find_downloaded_file(info: dict, work_dir: str, is_audio: bool) -> str:
    """Locate the final downloaded/post-processed media file in work_dir."""
    requested = info.get("requested_downloads") or []
    for entry in requested:
        candidate = entry.get("filepath")
        if candidate and os.path.isfile(candidate):
            if is_audio and not candidate.lower().endswith(".mp3"):
                mp3_candidate = os.path.splitext(candidate)[0] + ".mp3"
                if os.path.isfile(mp3_candidate):
                    return mp3_candidate
            return candidate

    candidates = [
        p
        for p in glob.glob(os.path.join(work_dir, "media.*"))
        if not p.endswith((".part", ".ytdl", ".temp")) and not os.path.basename(p).startswith("thumb")
    ]
    if candidates:
        candidates.sort(key=os.path.getmtime, reverse=True)
        return candidates[0]

    raise FileNotFoundError("yt-dlp finished without producing an output file.")


def download_media(
    url: str,
    video_id: Optional[str],
    quality: str,
    work_dir: str,
    progress_cb: Optional[Callable[[str, int, int], None]] = None,
) -> DownloadResult:
    """Download video or MP3 audio synchronously via yt-dlp using custom cookies."""
    os.makedirs(work_dir, exist_ok=True)
    is_audio = quality == "mp3"
    cookie_path = materialize_cookie_file(os.path.join(work_dir, "cookie.txt"))

    last_report = [0.0]

    def hook(d: dict) -> None:
        if not progress_cb:
            return
        status = d.get("status")
        now = time.time()
        if status == "downloading" and now - last_report[0] >= 2.5:
            downloaded = int(d.get("downloaded_bytes") or 0)
            total = int(d.get("total_bytes") or d.get("total_bytes_estimate") or 0)
            last_report[0] = now
            progress_cb("downloading", downloaded, total)
        elif status == "finished":
            progress_cb("processing", int(d.get("downloaded_bytes") or 0), int(d.get("total_bytes") or 0))

    ydl_opts: dict = {
        "outtmpl": os.path.join(work_dir, "media.%(ext)s"),
        "format": build_format_selector(quality),
        "noplaylist": True,
        "quiet": True,
        "no_warnings": True,
        "noprogress": True,
        "socket_timeout": 30,
        "retries": 3,
        "fragment_retries": 3,
        "concurrent_fragment_downloads": 4,
        "progress_hooks": [hook],
    }

    js_runtimes = detect_js_runtimes()
    if js_runtimes:
        ydl_opts["js_runtimes"] = js_runtimes

    if cookie_path:
        ydl_opts["cookiefile"] = cookie_path

    if is_audio:
        ydl_opts["postprocessors"] = [
            {
                "key": "FFmpegExtractAudio",
                "preferredcodec": "mp3",
                "preferredquality": "192",
            }
        ]
    else:
        ydl_opts["merge_output_format"] = "mp4"

    with yt_dlp.YoutubeDL(ydl_opts) as ydl:
        info = ydl.extract_info(url, download=True)

    filepath = _find_downloaded_file(info, work_dir, is_audio)
    if not is_audio:
        filepath = ensure_faststart(filepath)

    raw_title = (info.get("title") or "YouTube Video").strip()
    duration, width, height = get_video_metadata(filepath)
    if duration <= 0:
        duration = int(info.get("duration") or 0)

    thumb_path = download_thumbnail(video_id or info.get("id"), info.get("thumbnail"), work_dir)

    return DownloadResult(
        filepath=filepath,
        title=raw_title,
        duration=duration,
        width=width,
        height=height,
        thumb_path=thumb_path,
        is_audio=is_audio,
    )
