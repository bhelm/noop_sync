FROM python:3.14.4-alpine3.23@sha256:dd4d2bd5b53d9b25a51da13addf2be586beebd5387e289e798e4083d94ca837a

LABEL org.opencontainers.image.title="noop_sync" \
      org.opencontainers.image.description="Reference receiver for NOOP PUSH_PROTOCOL 1.0" \
      org.opencontainers.image.licenses="PolyForm-Noncommercial-1.0.0"

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    NOOP_SYNC_HOST=0.0.0.0 \
    NOOP_SYNC_PORT=8080 \
    NOOP_SYNC_DB=/data/noop_sync.sqlite3 \
    NOOP_SYNC_PREFIX=/noop-sync

RUN addgroup -S -g 10001 noop_sync \
    && adduser -S -D -H -u 10001 -G noop_sync noop_sync \
    && install -d -o noop_sync -g noop_sync -m 0700 /app /data

WORKDIR /app
COPY --chown=noop_sync:noop_sync noop_sync.py /app/noop_sync.py
COPY --chown=noop_sync:noop_sync LICENSE README.md /app/

USER 10001:10001
VOLUME ["/data"]
EXPOSE 8080

HEALTHCHECK --interval=30s --timeout=4s --start-period=5s --retries=3 \
  CMD ["python", "-c", "import os,urllib.request; urllib.request.urlopen('http://127.0.0.1:'+os.environ.get('NOOP_SYNC_PORT','8080')+os.environ.get('NOOP_SYNC_PREFIX','/noop-sync').rstrip('/')+'/health',timeout=3).read()"]

ENTRYPOINT ["python", "/app/noop_sync.py"]
