"""yt-dlp media downloader, format inspector, cookie loader, thumbnail, and FFmpeg helpers."""

from __future__ import annotations

import base64
import glob
import gzip
import json
import os
import re
import shutil
import subprocess
import threading
import time
from dataclasses import dataclass
from typing import Callable, Optional
from urllib.parse import unquote

import httpx
import yt_dlp

DEFAULT_LOCAL_COOKIE_PATH = "/storage/emulated/0/Download/cookie.txt"
_RUNTIME_COOKIE_PATH: Optional[str] = None
_COOKIE_LOCK = threading.Lock()
FFMPEG_LOCK = threading.Lock()
EXTRACT_LOCK = threading.Lock()


class JobCancelledError(yt_dlp.utils.DownloadCancelled):
    """Raised when a user cancels an active inspection, download, or FFmpeg job."""


def _check_cancelled(cancel_event: Optional[threading.Event]) -> None:
    if cancel_event is not None and cancel_event.is_set():
        raise JobCancelledError("Cancelled by user.")


def _run_cancellable_subprocess(cmd: list[str], cancel_event: Optional[threading.Event]) -> int:
    """Run a subprocess quietly while checking cancel_event every 150ms."""
    _check_cancelled(cancel_event)
    proc = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        while True:
            rc = proc.poll()
            if rc is not None:
                return rc
            if cancel_event is not None and cancel_event.is_set():
                proc.terminate()
                try:
                    proc.wait(timeout=1.5)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()
                raise JobCancelledError("Cancelled by user.")
            time.sleep(0.15)
    except BaseException:
        if proc.poll() is None:
            proc.kill()
            proc.wait()
        raise

RES_LABELS = {
    4320: "4320p 8K",
    2160: "2160p 4K",
    1440: "1440p 2K",
}


@dataclass
class FormatOption:
    """Represents one downloadable format+quality button option."""

    resolution: int
    label: str
    ext: str
    mode: str
    format_id: str
    estimated_bytes: int


@dataclass
class VideoFormatsInfo:
    """Metadata and available format options extracted for a video URL."""

    video_id: str
    title: str
    duration: int
    options: list[FormatOption]
    mp3_bytes: int


@dataclass
class PlaylistEntry:
    """Represents one video item extracted from a YouTube playlist."""

    index: int
    video_id: str
    url: str
    title: str


@dataclass
class PlaylistInfo:
    """Metadata and ordered entries extracted for a YouTube playlist/range."""

    playlist_id: str
    title: str
    entries: list[PlaylistEntry]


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


_VIDEO_ID_RE = re.compile(
    r"(?i:[?&]v=|^v=|youtu\.be\/|\/(?:shorts|live|embed|watch|v|e)\/)([0-9A-Za-z_-]{11})(?![0-9A-Za-z_-])"
)


def extract_video_id(text: str) -> Optional[str]:
    """Extract an 11-character YouTube video ID from any YouTube or youtu.be URL."""
    if not text:
        return None
    raw = text.strip()
    match = _VIDEO_ID_RE.search(raw)
    if match:
        return match.group(1)
    if "%" in raw:
        decoded = unquote(raw)
        if decoded != raw:
            match = _VIDEO_ID_RE.search(decoded)
            if match:
                return match.group(1)
    return None


def extract_playlist_id(text: str) -> Optional[str]:
    """Extract a YouTube playlist ID from a URL's list=... query parameter."""
    if not text:
        return None
    match = re.search(r"(?i:[?&]list=)([0-9A-Za-z_-]+)", text)
    return match.group(1) if match else None


def canonical_video_url(video_id: str) -> str:
    """Build a canonical desktop YouTube watch URL (`https://www.youtube.com/watch?v=ID`)."""
    return f"https://www.youtube.com/watch?v={video_id}"


def canonical_playlist_url(playlist_id: str) -> str:
    """Build a canonical YouTube playlist URL from a playlist ID."""
    return f"https://www.youtube.com/playlist?list={playlist_id}"


def normalize_youtube_url(url: str, *, allow_playlist: bool = False) -> str:
    """Rewrite any YouTube URL variant to canonical watch (or playlist) URL before yt-dlp use."""
    cleaned = (url or "").strip()
    if not cleaned:
        return ""
    vid = extract_video_id(cleaned)
    pid = extract_playlist_id(cleaned)
    if allow_playlist and pid and ("/playlist" in cleaned.lower() or not vid):
        return canonical_playlist_url(pid)
    if vid:
        return canonical_video_url(vid)
    if pid:
        return canonical_playlist_url(pid)
    return cleaned


def set_runtime_cookie_path(path: Optional[str]) -> None:
    """Configure the persistent runtime cookie file written by live Telegram updates."""
    global _RUNTIME_COOKIE_PATH
    with _COOKIE_LOCK:
        _RUNTIME_COOKIE_PATH = os.path.abspath(path) if path else None


def is_valid_netscape_cookies(content: str) -> bool:
    """Return True if text contains at least one valid 7-column Netscape cookie entry."""
    for raw_line in (content or "").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        fields = line.split("\t")
        if len(fields) >= 7 and fields[1].upper() in ("TRUE", "FALSE"):
            return True
    return False


def save_runtime_cookies(cookie_text: str) -> str:
    """Atomically save validated Netscape cookies to the configured runtime cookie path."""
    with _COOKIE_LOCK:
        target = _RUNTIME_COOKIE_PATH
    if not target:
        raise RuntimeError("Runtime cookie path is not configured.")
    normalized = (cookie_text or "").replace("\r\n", "\n").replace("\r", "\n").strip()
    if not is_valid_netscape_cookies(normalized):
        raise ValueError("Invalid Netscape cookie.txt format (expected tab-separated Netscape cookie rows).")
    if not normalized.startswith(("# Netscape HTTP Cookie File", "# HTTP Cookie File")):
        normalized = "# Netscape HTTP Cookie File\n" + normalized
    os.makedirs(os.path.dirname(target), exist_ok=True)
    tmp_path = f"{target}.tmp.{threading.get_ident()}"
    with open(tmp_path, "w", encoding="utf-8") as fh:
        fh.write(normalized + "\n")
    try:
        os.chmod(tmp_path, 0o600)
    except OSError:
        pass
    os.replace(tmp_path, target)
    return normalized


def clear_runtime_cookies() -> bool:
    """Remove any runtime Telegram/D1 cookie override so host env/local cookies take effect."""
    with _COOKIE_LOCK:
        target = _RUNTIME_COOKIE_PATH
    if not target:
        return False
    removed = False
    if os.path.isfile(target):
        os.remove(target)
        removed = True
    return removed


def _read_cookie_text() -> tuple[str, Optional[str]]:
    """Resolve cookie content from runtime Telegram/D1 override, env vars, or local files."""
    with _COOKIE_LOCK:
        runtime_path = _RUNTIME_COOKIE_PATH
    if runtime_path and os.path.isfile(runtime_path):
        with open(runtime_path, "r", encoding="utf-8", errors="replace") as fh:
            content = fh.read().strip()
        if content:
            return "telegram/d1", content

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


def _base_ydl_opts(cookie_path: Optional[str]) -> dict:
    """Build common yt-dlp options with cookies, JS runtime, and network retries."""
    opts: dict = {
        "noplaylist": True,
        "quiet": True,
        "no_warnings": True,
        "noprogress": True,
        "socket_timeout": 30,
        "retries": 3,
        "fragment_retries": 3,
    }
    js_runtimes = detect_js_runtimes()
    if js_runtimes:
        opts["js_runtimes"] = js_runtimes
    if cookie_path:
        opts["cookiefile"] = cookie_path
    return opts


def _estimate_bytes(fmt: dict, duration: float) -> int:
    """Return known filesize or approximate byte count from tbr and duration."""
    size = fmt.get("filesize") or fmt.get("filesize_approx") or 0
    if size:
        return int(size)
    tbr = fmt.get("tbr") or 0
    if duration > 0 and tbr > 0:
        return int(float(tbr) * 1000.0 / 8.0 * duration)
    return 0


def _resolution_bucket(fmt: dict) -> int:
    """Determine standard vertical quality bucket (handles landscape, Shorts, and 21:9)."""
    note = str(fmt.get("format_note") or "")
    note_match = re.search(r"(\d{3,4})p", note)
    if note_match:
        return int(note_match.group(1))
    w = int(fmt.get("width") or 0)
    h = int(fmt.get("height") or 0)
    if w and h:
        return min(w, h)
    return h


def _candidate_score(fmt: dict, res: int, ext: str) -> tuple:
    """Rank formats within the same (resolution, ext) bucket."""
    vcodec = str(fmt.get("vcodec") or "")
    is_h264 = 1 if (ext == "mp4" and res <= 1080 and vcodec.startswith("avc")) else 0
    has_size = 1 if (fmt.get("filesize") or fmt.get("filesize_approx")) else 0
    fps = float(fmt.get("fps") or 0)
    tbr = float(fmt.get("tbr") or 0)
    return (is_h264, has_size, fps, tbr)


def inspect_video_formats(
    url: str,
    work_dir: str,
    cancel_event: Optional[threading.Event] = None,
) -> VideoFormatsInfo:
    """Extract all available MP4/WEBM resolutions and MP3 size estimate for a video."""
    _check_cancelled(cancel_event)
    url = normalize_youtube_url(url)
    os.makedirs(work_dir, exist_ok=True)
    cookie_path = materialize_cookie_file(os.path.join(work_dir, "cookie.txt"))
    opts = _base_ydl_opts(cookie_path)

    with EXTRACT_LOCK:
        _check_cancelled(cancel_event)
        with yt_dlp.YoutubeDL(opts) as ydl:
            info = ydl.extract_info(url, download=False)
    _check_cancelled(cancel_event)

    duration = int(info.get("duration") or 0)
    formats = info.get("formats") or []

    audio_only = [
        f for f in formats
        if f.get("url") and f.get("vcodec") == "none" and f.get("acodec") not in (None, "none")
    ]
    m4a_audios = [f for f in audio_only if f.get("ext") == "m4a"]
    webm_audios = [f for f in audio_only if f.get("ext") in ("webm", "opus")]

    best_m4a = max(m4a_audios, key=lambda f: float(f.get("abr") or f.get("tbr") or 0), default=None)
    best_webm_audio = max(webm_audios, key=lambda f: float(f.get("abr") or f.get("tbr") or 0), default=None)
    best_any_audio = max(audio_only, key=lambda f: float(f.get("abr") or f.get("tbr") or 0), default=None)

    m4a_bytes = _estimate_bytes(best_m4a or best_any_audio or {}, duration)
    webm_audio_bytes = _estimate_bytes(best_webm_audio or best_any_audio or {}, duration)
    mp3_bytes = int(192 * 1000 / 8 * duration) if duration > 0 else _estimate_bytes(best_any_audio or {}, duration)

    best_by_key: dict[tuple[int, str], dict] = {}
    for fmt in formats:
        ext = str(fmt.get("ext") or "").lower()
        vcodec = str(fmt.get("vcodec") or "none")
        if ext not in ("mp4", "webm") or vcodec == "none" or not fmt.get("url"):
            continue
        if "storyboard" in str(fmt.get("format_note") or "").lower():
            continue
        res = _resolution_bucket(fmt)
        if res < 144:
            continue
        # Offer webm button if any compatible audio (webm or m4a) exists, or stream already includes audio
        if ext == "webm" and fmt.get("acodec") in (None, "none") and best_webm_audio is None and best_m4a is None:
            continue

        key = (res, ext)
        existing = best_by_key.get(key)
        if existing is None or _candidate_score(fmt, res, ext) > _candidate_score(existing, res, ext):
            best_by_key[key] = fmt

    options: list[FormatOption] = []
    resolutions = sorted({res for res, _ in best_by_key}, reverse=True)
    for res in resolutions:
        label = RES_LABELS.get(res, f"{res}p")
        for ext in ("mp4", "webm"):
            fmt = best_by_key.get((res, ext))
            if not fmt:
                continue
            has_audio = fmt.get("acodec") not in (None, "none")
            vid_bytes = _estimate_bytes(fmt, duration)
            if has_audio:
                total_bytes = vid_bytes
                mode = f"{ext}m"
            else:
                audio_bytes = m4a_bytes if ext == "mp4" else webm_audio_bytes
                total_bytes = (vid_bytes + audio_bytes) if vid_bytes > 0 else 0
                mode = ext

            options.append(
                FormatOption(
                    resolution=res,
                    label=label,
                    ext=ext,
                    mode=mode,
                    format_id=str(fmt["format_id"]),
                    estimated_bytes=total_bytes,
                )
            )

    return VideoFormatsInfo(
        video_id=str(info.get("id") or extract_video_id(url) or ""),
        title=str(info.get("title") or "YouTube Video").strip(),
        duration=duration,
        options=options,
        mp3_bytes=mp3_bytes,
    )


def inspect_playlist_entries(
    url: str,
    playlist_items: Optional[str],
    work_dir: str,
    cancel_event: Optional[threading.Event] = None,
) -> PlaylistInfo:
    """Extract flat entries for a playlist (optionally sliced by 1-based playlist_items like '41-60')."""
    _check_cancelled(cancel_event)
    url = normalize_youtube_url(url, allow_playlist=True)
    os.makedirs(work_dir, exist_ok=True)
    cookie_path = materialize_cookie_file(os.path.join(work_dir, "cookie.txt"))
    opts = _base_ydl_opts(cookie_path)
    opts.update({
        "noplaylist": False,
        "extract_flat": "in_playlist",
        "ignoreerrors": True,
    })
    if playlist_items:
        opts["playlist_items"] = playlist_items

    with EXTRACT_LOCK:
        _check_cancelled(cancel_event)
        with yt_dlp.YoutubeDL(opts) as ydl:
            info = ydl.extract_info(url, download=False)
    _check_cancelled(cancel_event)

    info = info or {}
    start_hint = 1
    if playlist_items:
        first_num = re.match(r"(\d+)", playlist_items.strip())
        if first_num:
            start_hint = int(first_num.group(1))

    entries: list[PlaylistEntry] = []
    raw_entries = info.get("entries") or []
    for offset, entry in enumerate(raw_entries):
        if not entry:
            continue
        vid = str(entry.get("id") or extract_video_id(str(entry.get("url") or "")) or "").strip()
        if not vid or len(vid) != 11:
            continue
        title = str(entry.get("title") or f"Video {vid}").strip()
        if title in ("[Private video]", "[Deleted video]") and not entry.get("duration"):
            continue
        raw_idx = entry.get("playlist_index")
        idx = int(raw_idx) if raw_idx else (start_hint + offset)
        entries.append(
            PlaylistEntry(
                index=idx,
                video_id=vid,
                url=canonical_video_url(vid),
                title=title,
            )
        )

    pid = str(info.get("id") or extract_playlist_id(url) or "")
    ptitle = str(info.get("title") or "YouTube Playlist").strip()
    return PlaylistInfo(playlist_id=pid, title=ptitle, entries=entries)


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


def get_stream_codecs(filepath: str) -> tuple[str, str]:
    """Return lowercased (video_codec, audio_codec) for the first video/audio streams."""
    try:
        cmd = [
            "ffprobe",
            "-v",
            "quiet",
            "-print_format",
            "json",
            "-show_streams",
            filepath,
        ]
        result = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, check=False)
        data = json.loads(result.stdout or "{}")
        vcodec = ""
        acodec = ""
        for stream in data.get("streams", []):
            ctype = stream.get("codec_type")
            cname = str(stream.get("codec_name") or "").lower()
            if ctype == "video" and not vcodec:
                vcodec = cname
            elif ctype == "audio" and not acodec:
                acodec = cname
        return vcodec, acodec
    except Exception:
        return "", ""


def ensure_streamable_mp4(filepath: str, cancel_event: Optional[threading.Event] = None) -> str:
    """Ensure any downloaded video is a faststart .mp4 container so Telegram always streams it as Video."""
    _check_cancelled(cancel_event)
    work_dir = os.path.dirname(filepath)
    out_path = os.path.join(work_dir, "media_streamable.mp4")
    if os.path.abspath(filepath) == os.path.abspath(out_path):
        out_path = os.path.join(work_dir, "media_streamable_out.mp4")

    _, acodec = get_stream_codecs(filepath)
    mp4_compatible_audio = {"", "aac", "mp3", "alac"}
    audio_args = ["-c:a", "copy"] if acodec in mp4_compatible_audio else ["-c:a", "aac", "-b:a", "192k"]

    with FFMPEG_LOCK:
        _check_cancelled(cancel_event)
        # Attempt 1: Fast lossless video copy + compatible audio + MOOV faststart into .mp4
        remux_cmd = [
            "ffmpeg", "-y", "-i", filepath,
            "-map", "0:v:0?", "-map", "0:a:0?",
            "-c:v", "copy", *audio_args,
            "-movflags", "+faststart",
            out_path,
        ]
        try:
            rc = _run_cancellable_subprocess(remux_cmd, cancel_event)
            if rc == 0 and os.path.isfile(out_path) and os.path.getsize(out_path) > 0:
                if os.path.exists(filepath):
                    os.remove(filepath)
                return out_path
        except JobCancelledError:
            if os.path.exists(out_path):
                os.remove(out_path)
            raise
        except Exception:
            pass

        if os.path.exists(out_path):
            os.remove(out_path)

        _check_cancelled(cancel_event)
        # Attempt 2: Transcode fallback (e.g., VP8/Theora that MP4 container cannot copy directly)
        transcode_cmd = [
            "ffmpeg", "-y", "-i", filepath,
            "-map", "0:v:0?", "-map", "0:a:0?",
            "-threads", "1",
            "-c:v", "libx264", "-preset", "ultrafast", "-crf", "23", "-pix_fmt", "yuv420p",
            "-c:a", "aac", "-b:a", "192k",
            "-movflags", "+faststart",
            out_path,
        ]
        try:
            rc = _run_cancellable_subprocess(transcode_cmd, cancel_event)
            if rc == 0 and os.path.isfile(out_path) and os.path.getsize(out_path) > 0:
                if os.path.exists(filepath):
                    os.remove(filepath)
                return out_path
        except JobCancelledError:
            if os.path.exists(out_path):
                os.remove(out_path)
            raise
        except Exception:
            pass

        if os.path.exists(out_path):
            os.remove(out_path)

    return filepath


def download_thumbnail(
    video_id: Optional[str],
    thumb_url: Optional[str],
    work_dir: str,
    cancel_event: Optional[threading.Event] = None,
) -> Optional[str]:
    """Download a video thumbnail and convert it to a <=320px JPEG required by Telegram."""
    _check_cancelled(cancel_event)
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
            _check_cancelled(cancel_event)
            try:
                resp = client.get(url)
                if resp.status_code != 200 or not resp.content:
                    continue
                with open(raw_path, "wb") as tf:
                    tf.write(resp.content)
                rc = _run_cancellable_subprocess(
                    ["ffmpeg", "-y", "-i", raw_path, "-vf", "scale=320:-1", "-q:v", "3", jpg_path],
                    cancel_event,
                )
                if rc == 0 and os.path.exists(jpg_path) and os.path.getsize(jpg_path) > 0:
                    return jpg_path
            except JobCancelledError:
                raise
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
    work_dir: str,
    quality: Optional[str] = None,
    format_id: Optional[str] = None,
    mode: str = "mp4",
    progress_cb: Optional[Callable[[dict], None]] = None,
    cancel_event: Optional[threading.Event] = None,
) -> DownloadResult:
    """Download an exact format_id+mode or target resolution via yt-dlp using custom cookies."""
    _check_cancelled(cancel_event)
    resolved_vid = (
        video_id.strip()
        if (video_id and re.fullmatch(r"[0-9A-Za-z_-]{11}", video_id.strip()))
        else extract_video_id(url)
    )
    url = canonical_video_url(resolved_vid) if resolved_vid else normalize_youtube_url(url)
    os.makedirs(work_dir, exist_ok=True)
    is_audio = mode == "mp3" or quality == "mp3"
    cookie_path = materialize_cookie_file(os.path.join(work_dir, "cookie.txt"))

    def hook(d: dict) -> None:
        _check_cancelled(cancel_event)
        if not progress_cb:
            return
        status = d.get("status")
        info_dict = d.get("info_dict") or {}
        hook_title = str(info_dict.get("title") or "").strip()
        hook_res = _resolution_bucket(info_dict) if (info_dict.get("height") or info_dict.get("format_note")) else 0
        if status == "downloading":
            payload = {
                "stage": "downloading",
                "downloaded": int(d.get("downloaded_bytes") or 0),
                "total": int(d.get("total_bytes") or d.get("total_bytes_estimate") or 0),
                "speed": float(d.get("speed") or 0.0),
                "eta": int(d.get("eta") or 0),
            }
            if hook_title:
                payload["title"] = hook_title
            if hook_res >= 144:
                payload["resolution"] = hook_res
            progress_cb(payload)
        elif status == "finished":
            payload = {
                "stage": "processing",
                "downloaded": int(d.get("downloaded_bytes") or 0),
                "total": int(d.get("total_bytes") or 0),
                "speed": 0.0,
                "eta": 0,
            }
            if hook_title:
                payload["title"] = hook_title
            if hook_res >= 144:
                payload["resolution"] = hook_res
            progress_cb(payload)

    def pp_hook(d: dict) -> None:
        _check_cancelled(cancel_event)
        if not progress_cb:
            return
        hook_title = str((d.get("info_dict") or {}).get("title") or "").strip()
        if d.get("status") == "started":
            payload: dict = {"stage": "processing"}
            if hook_title:
                payload["title"] = hook_title
            progress_cb(payload)

    ydl_opts = _base_ydl_opts(cookie_path)
    ydl_opts.update({
        "paths": {"home": work_dir, "temp": work_dir},
        "outtmpl": "media.%(ext)s",
        "concurrent_fragment_downloads": 1,
        "buffersize": 65536,
        "progress_hooks": [hook],
        "postprocessor_hooks": [pp_hook],
    })

    if is_audio:
        ydl_opts["format"] = "bestaudio/best"
        ydl_opts["postprocessors"] = [
            {
                "key": "FFmpegExtractAudio",
                "preferredcodec": "mp3",
                "preferredquality": "192",
            }
        ]
    elif format_id and format_id != "best":
        if mode == "mp4m":
            ydl_opts["format"] = format_id
            ydl_opts["merge_output_format"] = "mp4"
        elif mode == "webmm":
            # Progressive webm includes audio; ensure_streamable_mp4 remuxes it into streamable .mp4
            ydl_opts["format"] = format_id
        elif mode == "webm":
            # Prefer m4a audio when available so vp9+aac merges directly into .mp4 without audio transcode
            ydl_opts["format"] = f"{format_id}+bestaudio[ext=m4a]/{format_id}+bestaudio/{format_id}"
            ydl_opts["merge_output_format"] = "mp4"
        else:
            ydl_opts["format"] = f"{format_id}+bestaudio[ext=m4a]/{format_id}+bestaudio/{format_id}"
            ydl_opts["merge_output_format"] = "mp4"
    else:
        target_res = int(quality) if (quality and str(quality).isdigit()) else 1080
        if mode == "webm":
            ydl_opts["format"] = "bv*[ext=webm]+ba[ext=m4a]/bv*[ext=webm]+ba/bv*+ba/b"
            ydl_opts["format_sort"] = [f"res:{target_res}", "vext:webm", "aext:m4a:webm"]
        else:
            ydl_opts["format"] = "bv*+ba/b"
            ydl_opts["format_sort"] = [f"res:{target_res}", "ext:mp4:m4a", "vcodec:h264"]
        ydl_opts["merge_output_format"] = "mp4"

    with yt_dlp.YoutubeDL(ydl_opts) as ydl:
        info = ydl.extract_info(url, download=True)
    _check_cancelled(cancel_event)

    filepath = _find_downloaded_file(info, work_dir, is_audio)
    if not is_audio:
        filepath = ensure_streamable_mp4(filepath, cancel_event=cancel_event)
    _check_cancelled(cancel_event)

    raw_title = str(info.get("title") or "YouTube Video").strip()
    duration, width, height = get_video_metadata(filepath)
    if duration <= 0:
        duration = int(info.get("duration") or 0)

    thumb_path = download_thumbnail(
        video_id or info.get("id"),
        info.get("thumbnail"),
        work_dir,
        cancel_event=cancel_event,
    )
    _check_cancelled(cancel_event)

    return DownloadResult(
        filepath=filepath,
        title=raw_title,
        duration=duration,
        width=width,
        height=height,
        thumb_path=thumb_path,
        is_audio=is_audio,
    )
