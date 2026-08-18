# noop_sync

`noop_sync` is a small, self-hosted reference receiver for NOOP `PUSH_PROTOCOL` 1.0. It accepts
authenticated NDJSON batches, validates the fixed v1 stream registry, and persists them in SQLite.
It is one-way storage: there is no restore, command, account, or two-way synchronization API.

The runtime has no third-party Python dependencies. The production image uses a digest-pinned Python
Alpine base, runs as UID/GID 10001, and supports a read-only root filesystem with only `/data` writable.

## API

- `POST <prefix>` (default `/noop-sync`)
  - `Authorization: Bearer <token>`
  - `Content-Type: application/x-ndjson; charset=utf-8`
  - maximum request body: 1,048,576 bytes
  - maximum records per request: 500
  - returns the exact protocol 1.0 acknowledgement metadata as JSON
- `GET <prefix>/health`
  - unauthenticated liveness response containing only `status` and `protocolVersion`
  - never returns source IDs, device IDs, records, database details, or credentials

Paths are exact: query strings, trailing path segments, and unsupported methods are rejected.

The receiver implements the complete 1.0 registry (eight append streams and four mutable streams),
scopes records by `(sourceId, deviceId, stream, key)`, and provides:

- append upserts;
- raw-byte SHA-256 idempotency for `(sourceId, deviceId, batchId)`;
- conflict rejection when a batch, part, or replacement ID is reused inconsistently;
- generation fencing per exact source/device/stream/window, so late parts from a superseded replacement
  can never overwrite a newer completed snapshot (parts may still arrive in any order);
- durable multipart staging;
- atomic `replace_window` apply with absence-means-delete only after every part is present;
- strict UUID, cursor, type, finite-number, key, schema, ordering, window, UTF-8, and NDJSON checks.

## Docker Compose

Create a token file outside version control:

```sh
install -d -m 700 secrets
python3 -c 'import secrets; print(secrets.token_urlsafe(48))' \
  | sudo install -o 10001 -g 10001 -m 0400 /dev/stdin secrets/noop_sync_token
cp .env.example .env
docker compose up -d --build
docker compose ps
```

The example publishes to `127.0.0.1:8080` by default. Put TLS in a reverse proxy, or explicitly
change `NOOP_SYNC_PUBLISH_ADDRESS` only when the network exposure is intentional. The Android client
permits public destinations only over HTTPS. Compose also caps the container at 128 MiB and 32 PIDs
by default; both limits are configurable through `.env`.

The SQLite database lives in the named volume `noop_sync_data`. Back up the volume consistently (stop
the container first, or use SQLite's online backup API); do not copy only the main file while WAL writes
are active.

For direct Docker use, mount a root-owned/read-only token file and a writable data volume:

```sh
docker build -t noop_sync:local .
docker volume create noop_sync_data
docker run -d --name noop_sync \
  --read-only --cap-drop ALL --security-opt no-new-privileges \
  --tmpfs /tmp:rw,noexec,nosuid,size=16m \
  -p 127.0.0.1:8080:8080 \
  -v noop_sync_data:/data \
  -v "$PWD/secrets/noop_sync_token:/run/secrets/noop_sync_token:ro" \
  -e NOOP_SYNC_TOKEN_FILE=/run/secrets/noop_sync_token \
  noop_sync:local
```

## Configuration

| Variable | Default | Purpose |
|---|---|---|
| `NOOP_SYNC_HOST` | `127.0.0.1` (`0.0.0.0` in image) | Bind address |
| `NOOP_SYNC_PORT` | `8080` | Listen port |
| `NOOP_SYNC_PREFIX` | `/noop-sync` | Exact POST path and health prefix |
| `NOOP_SYNC_DB` | `data/noop_sync.sqlite3` (`/data/noop_sync.sqlite3` in image) | SQLite path in a dedicated private directory |
| `NOOP_SYNC_TOKEN_FILE` | unset | Preferred UTF-8 bearer-token secret file |
| `NOOP_SYNC_TOKEN` | unset | Direct token, intended only for local development |

Set exactly one token source. Tokens must contain at least 32 characters; generate 48 random bytes as
shown above. The process refuses a short token, ambiguous token sources, malformed
prefixes, newline-bearing tokens, or unreadable secret files. Tokens and bodies are never logged.

## Reverse proxy requirements

TLS termination is intentionally outside this neutral reference implementation. Configure any proxy
to preserve `Authorization` and `Content-Type`, disable response/request body logging, and enforce a
request-body limit of **1,048,576 bytes or lower** before proxy buffering. The application independently
enforces the same cap from `Content-Length`, rejects transfer/content encodings, and reads no oversized
body. Apply normal connection/header timeouts at the proxy.

Do not expose the plain-HTTP container port on a public interface. A proxy must not rewrite arbitrary
paths into the configured prefix; exact-path rejection is part of the receiver boundary.

The built-in server admits exactly two concurrent request workers and applies a three-second socket
timeout. Authorization and singleton security-header validation complete before any request body is
read; short bodies and duplicate security headers are rejected.

## Local development and tests

Python 3.14 is the pinned production version; the code uses only the standard library.

```sh
python3 -m unittest -v test_noop_sync.py

NOOP_SYNC_TOKEN_FILE=/path/to/token \
NOOP_SYNC_DB=/tmp/noop-sync/noop_sync.sqlite3 \
python3 noop_sync.py --host 127.0.0.1 --port 8080 --prefix /noop-sync
```

The test suite uses temporary databases and ephemeral loopback ports. It writes no token or database
into the repository.

## Operational limits and non-goals

- This is a single-node SQLite receiver, not a horizontally replicated service.
- Bearer auth is one shared deployment secret; rotate it in NOOP and the secret file together.
- Staged replacement sets and accepted batch hashes are retained for idempotency. Operators should
  monitor database growth; protocol 1.0 defines no safe automatic idempotency expiry horizon.
- The health endpoint proves process liveness, not end-to-end Android delivery.
- There is no restore or data-read endpoint. Inspecting/exporting SQLite is an operator responsibility.

## License

Source-available under the PolyForm Noncommercial License 1.0.0. Commercial use is not granted.

Required Notice: Copyright 2026 NoopApp
