# YouTube Telegram Downloader Bot (`yt-dlp` + Pyrogram)

FastAPI + Pyrogram Telegram bot powered by `yt-dlp[default]` and Deno, supporting up to **2 GB** Telegram uploads, custom YouTube cookies, and dynamic quality/format/size selection.

---

## Features

- **Dynamic Quality & Format Detection:** Automatically inspects each video's available streams (`4320p 8K`, `2160p 4K`, `1440p 2K`, `1080p`, `720p`, `480p`, `360p`, `240p`, `144p`) in **MP4** and **WEBM**, plus **MP3 Audio**, with estimated file sizes on each button.
- **Quick Flag Mode:** Send `<youtube-url> -q 4k` (or `-q 2k`, `-q 1080p`, `-q 720p`, `-q mp3`) to download directly without buttons.
- **Large Uploads (up to 2 GB):** Uses Pyrogram MTProto instead of the 50 MB Bot API limit.
- **Streamable Output & Thumbnails:** Moves MP4 metadata (`-movflags +faststart`), extracts `ffprobe` dimensions/duration, and converts thumbnails (including `.webp`) to Telegram-compatible JPEGs.
- **YouTube JS Challenge Ready:** Docker image bundles `deno` (`denoland/deno:bin`), `ffmpeg`, and `yt-dlp[default]` (`yt-dlp-ejs`).
- **Health Endpoint (`GET /`):** Returns `{"status": "awake", "bot_configured": ..., "bot_connected": ..., "cookies": ...}` on port `8080`, with background `FloodWait` retry handling.

---

## Project Structure

- `app.py` — FastAPI server, Pyrogram handlers, progress tracking, and lifecycle startup/reconnect logic
- `downloader.py` — `yt-dlp` format inspection, per-job cookie materialization, download, FFmpeg faststart, and thumbnail conversion
- `main.py` — Uvicorn entrypoint on `0.0.0.0:8080`
- `Dockerfile` — Python `3.11-slim` + `ffmpeg` + `deno`
- `requirements.txt` — Python dependencies (`fastapi`, `uvicorn`, `pyrogram`, `tgcrypto`, `httpx`, `python-dotenv`, `yt-dlp[default]`)

---

## Environment Variables (Set in Host Secrets, NEVER in Git)

| Variable | Purpose |
| --- | --- |
| `API_ID` | Telegram API ID |
| `API_HASH` | Telegram API Hash |
| `BOT_TOKEN` | Telegram Bot Token |
| `YT_COOKIES_GZ_B64` | Gzip + Base64-encoded Netscape `cookie.txt` (recommended for 4KB env limits) |
| `YT_COOKIES_B64` | Base64-encoded `cookie.txt` (optional alternative) |
| `YT_COOKIES` | Raw Netscape cookie text (optional alternative) |
| `COOKIES_FILE` | Path to a local cookie file (optional alternative) |

---

## Updating YouTube Cookies on Blitz

Never commit `cookie.txt` to GitHub. To refresh `YT_COOKIES_GZ_B64` from Termux:

```bash
GZB64=$(gzip -c /storage/emulated/0/Download/cookie.txt | base64 | tr -d '\n')
BLITZ_API_KEY="<YOUR_BLITZ_API_KEY>" node ~/.local/bin/blitz env set "Yt tg bot" YT_COOKIES_GZ_B64 "$GZB64"
```

---

## No-Login Wake-Up Solution (Blitz Free + Cloudflare Worker)

On Blitz's free plan:
- After **30 minutes** without HTTP traffic, the app goes into **Sleeping** mode (`waking` gate).
- After prolonged inactivity, Blitz moves it to **Paused** mode (`x-blitz-gate: paused`), where the public Blitz URL shows *"Start it again"* and asks for Blitz Dashboard login.

To wake/resume without logging into the Blitz Dashboard, use a separate **Cloudflare Worker** (`yt-bot-wake`) with secrets stored in Cloudflare (`secret_text` bindings, never in code):
- `BLITZ_API_KEY` — Blitz API key
- `WAKE_SECRET` — Secret URL token verified via SHA-256 + `timingSafeEqual`

Wake URL format (keep `?key=...` private):
```text
https://<your-worker>.workers.dev/?key=<YOUR_WAKE_SECRET>
```
Append `&format=json` for JSON responses.
