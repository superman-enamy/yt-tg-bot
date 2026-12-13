FROM python:3.11-slim

WORKDIR /app

RUN apt-get update && apt-get install -y --no-install-recommends \
    ffmpeg \
    ca-certificates \
    && rm -rf /var/lib/apt/lists/*

# Install Deno JS runtime required by yt-dlp for YouTube JS challenge solving
COPY --from=denoland/deno:bin /deno /usr/local/bin/deno

RUN mkdir -p /app/work/tmp /app/work/.cache/deno

ENV XDG_CACHE_HOME=/app/work/.cache \
    DENO_DIR=/app/work/.cache/deno \
    TMPDIR=/app/work/tmp \
    TEMP=/app/work/tmp \
    TMP=/app/work/tmp \
    PYTHONUNBUFFERED=1

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .

EXPOSE 8080

CMD ["uvicorn", "app:app", "--host", "0.0.0.0", "--port", "8080"]
