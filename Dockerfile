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

# Both the build and the runtime identity follow these, so an existing data volume owned by a
# fixed uid (a NAS share, a pre-provisioned bind mount) can be matched without chowning it.
ARG NOOP_SYNC_UID=10001
ARG NOOP_SYNC_GID=10001

RUN addgroup -S -g "${NOOP_SYNC_GID}" noop_sync \
    && adduser -S -D -H -u "${NOOP_SYNC_UID}" -G noop_sync noop_sync \
    && install -d -o root -g root -m 0555 /app \
    && install -d -o noop_sync -g noop_sync -m 0700 /data

WORKDIR /app
# Root-owned and world-readable, set explicitly rather than inherited: COPY preserves the mode of
# the build context, so a checkout with a restrictive umask or an inherited ACL (0660 is common on
# NAS-backed and SMB-exported working copies) produced an image whose own interpreter could not
# read the script. Explicit modes also mean the running process cannot rewrite its own code, and
# any uid can start it - which is what makes overriding the runtime user possible at all.
COPY noop_sync.py /app/noop_sync.py
COPY LICENSE README.md /app/
RUN chmod 0444 /app/noop_sync.py /app/LICENSE /app/README.md

USER ${NOOP_SYNC_UID}:${NOOP_SYNC_GID}
VOLUME ["/data"]
EXPOSE 8080

HEALTHCHECK --interval=30s --timeout=4s --start-period=5s --retries=3 \
  CMD ["python", "-c", "import os,urllib.request; urllib.request.urlopen('http://127.0.0.1:'+os.environ.get('NOOP_SYNC_PORT','8080')+os.environ.get('NOOP_SYNC_PREFIX','/noop-sync').rstrip('/')+'/health',timeout=3).read()"]

ENTRYPOINT ["python", "/app/noop_sync.py"]
