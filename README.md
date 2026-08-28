# noop_sync

`noop_sync` is a small, self-hosted reference receiver for NOOP `PUSH_PROTOCOL` 1.0. It accepts
authenticated NDJSON batches, validates the fixed v1 stream registry, and persists them in SQLite.
It is one-way storage: there is no restore, command, account, or two-way synchronization API.

The runtime has no third-party Python dependencies. The production image uses a digest-pinned Python
Alpine base, runs as UID/GID 10001 by default (configurable, see [Running as a different
UID/GID](#running-as-a-different-uidgid)), and supports a read-only root filesystem with only `/data`
writable.

## API

- `GET <prefix>` (default `/noop-sync`)
  - requires the same bearer authorization as uploads
  - requires `NOOP-Push-Accept-Version`, a comma-separated list of exact versions accepted by the
    client (for example `1.1, 1.0`)
  - selects `1.0`, or returns `406 protocol_version_not_acceptable` when there is no intersection
  - returns the selected version, persistent `receiverStateId`, and configured v1 stream subset
  - contains no records, source/device identifiers, commands, URLs, or dynamic field names
- `POST <prefix>` (default `/noop-sync`)
  - `Authorization: Bearer <token>`
  - `Content-Type: application/x-ndjson; charset=utf-8`
  - optional `Content-Encoding: gzip` (`identity` is the default)
  - maximum decoded NDJSON body: 4,194,304 bytes
  - maximum wire body: 4,259,840 bytes (4 MiB plus 64 KiB gzip overhead allowance)
  - maximum records per request: 5,000
  - returns the exact protocol 1.0 acknowledgement metadata as JSON
- `GET <prefix>/health`
  - unauthenticated liveness response containing only `status` and `protocolVersion`
  - never returns source IDs, device IDs, records, database details, or credentials

Paths are exact: query strings, trailing path segments, and unsupported methods are rejected. There
is no capability-discovery fallback: a missing or invalid discovery response must prevent upload.
Protocol failures are bounded JSON objects shaped as
`{"type":"error","protocolVersion":"1.0","code":"..."}`; they contain no request data or
free-form exception text.

By default the receiver implements the complete 1.0 registry (eight append streams and four mutable
streams). `NOOP_SYNC_STREAMS` can narrow that registry; the capability response advertises the same
allowlist and uploads for every other stream are rejected. The receiver
scopes records by `(sourceId, deviceId, stream, key)`, and provides:

Changing the allowlist affects future uploads only. Removing a stream does not delete rows already
stored by the receiver; adding it again lets clients resume from their retained per-stream cursor.

`receiverStateId` is a random UUID stored inside SQLite. Clients include it in their local progress
namespace, so a fresh or replaced receiver database cannot accidentally inherit progress for an older
receiver. An exact database migration preserves the ID. After restoring an older point-in-time backup,
rotate it as described below so clients replay data available under their normal protocol horizons.

- append upserts;
- decoded-request-byte SHA-256 idempotency for `(sourceId, deviceId, batchId)`: the canonical NDJSON
  bytes emitted by the client are hashed after content decoding, so byte-identical `identity` and
  `gzip` deliveries are the same batch;
- conflict rejection when a batch, part, or replacement ID is reused inconsistently;
- generation fencing per source/device/stream: a sender may have at most one incomplete replacement
  generation for that scope. Starting another generation supersedes every older incomplete generation,
  even with different window bounds. A new late part receives `409 replacement_superseded` and cannot
  overwrite the newer snapshot; parts of the active generation may still arrive in any order;
- authoritative mutable subwindows down to a single day, allowing clients to omit unchanged days while
  an empty changed-day replacement still propagates deletions;
- durable multipart staging;
- atomic `replace_window` apply with absence-means-delete only after every part is present;
- strict UUID, cursor, known-member type, finite-number, natural-key, ordering, window, UTF-8, and
  NDJSON checks. Natural-key members are exact because they define identity. Every known `data` member
  remains required and type-checked, while unknown header, record, window, and `data` members are
  accepted; unknown `data` members are retained. This permits additive same-major extensions without
  weakening the selected version's known schema.

## Receiver continuity and rotation

The database creates its `receiverStateId` once and preserves it in backups. Do not edit the
`receiver_metadata` table manually. To intentionally start a new continuity generation, first stop
the serving process so no client can observe the old ID after rotation, then run:

```sh
docker compose stop noop_sync
docker compose run --rm --no-deps noop_sync --rotate-receiver-state-id
docker compose up -d
```

The command atomically replaces the UUID, clears the old batch-idempotency and replacement-staging
generation, and prints the new value. It does not delete health records. Clearing old acknowledgements
is required because clients deliberately recreate deterministic batch IDs during the forced baseline;
otherwise an old acknowledgement could prevent missing receiver records from being repaired. Rotate
after replacing the database with a different dataset or restoring an older point-in-time backup. Do
not rotate for an in-place software update, token change, or lossless database migration. A changed ID
intentionally makes clients discard endpoint progress and replay; normal append idempotency and
replacement-window limits then apply inside the new generation.

## Docker Compose

Create a token file outside version control:

```sh
install -d -m 700 secrets
python3 -c 'import secrets; print(secrets.token_urlsafe(48))' \
  | sudo install -o "${NOOP_SYNC_UID:-10001}" -g "${NOOP_SYNC_GID:-10001}" -m 0400 /dev/stdin secrets/noop_sync_token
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
docker build -t noop_sync:local .        # add --build-arg NOOP_SYNC_UID=... to change the identity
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

## Running as a different UID/GID

The image builds and runs as `10001:10001`. Two variables change both, and nothing else needs editing:

```sh
NOOP_SYNC_UID=1000
NOOP_SYNC_GID=1000
```

Compose passes them to the build as `--build-arg` and sets `user:` on the service, so they apply to a
freshly built image and to a prebuilt one alike. For plain `docker build`, pass
`--build-arg NOOP_SYNC_UID=... --build-arg NOOP_SYNC_GID=...`, or override at run time with
`--user`.

This exists because a data volume frequently already has an owner - a NAS share, a pre-provisioned
bind mount, a directory another service writes - and chowning it to 10001 is not always available or
wanted. Two things must be readable/writable by whichever UID you pick:

- the token file (`0400`, owned by that UID)
- the directory behind `/data`

`/app` is root-owned and world-readable, so the interpreter can always read the script no matter which
UID runs it, and the running process cannot rewrite its own code.

One constraint: the build creates the account, so pick an ID the Alpine base does not already use.
Its system accounts occupy the low numbers (`82` is `www-data`, for instance), and `addgroup` fails on
a collision. Ordinary NAS and service ranges from `1000` upward are free.

## Configuration

| Variable | Default | Purpose |
|---|---|---|
| `NOOP_SYNC_HOST` | `127.0.0.1` (`0.0.0.0` in image) | Bind address |
| `NOOP_SYNC_PORT` | `8080` | Listen port |
| `NOOP_SYNC_PREFIX` | `/noop-sync` | Exact capability/POST path and health prefix |
| `NOOP_SYNC_STREAMS` | all 12 v1 streams | Optional comma-separated subset advertised to clients and accepted for upload; an explicitly empty value supports no streams |
| `NOOP_SYNC_DB` | `data/noop_sync.sqlite3` (`/data/noop_sync.sqlite3` in image) | SQLite path in a dedicated private directory |
| `NOOP_SYNC_TOKEN_FILE` | unset | Preferred UTF-8 bearer-token secret file |
| `NOOP_SYNC_TOKEN` | unset | Direct token, intended only for local development |
| `NOOP_SYNC_MCP_ENABLED` | false | Explicitly enable the optional read-only MCP endpoint |
| `NOOP_SYNC_MCP_PATH` | `/mcp` | Exact MCP Streamable HTTP path when enabled |
| `NOOP_SYNC_MCP_TOKEN_FILE` | unset | Preferred separate MCP read-token file |
| `NOOP_SYNC_MCP_TOKEN` | unset | Direct MCP read token, local development only |

Set exactly one token source. Tokens must contain at least 32 characters; generate 48 random bytes as
shown above. The process refuses a short token, ambiguous token sources, malformed
prefixes, newline-bearing tokens, or unreadable secret files. Tokens and bodies are never logged.

## Optional read-only MCP API

MCP is disabled by default. In that state `/mcp` is not a route, no MCP token is read, and no MCP
database connection or other runtime object is created. To enable it, set `NOOP_SYNC_MCP_ENABLED=true`
and configure exactly one MCP token source. The read token must be at least 32 characters and must
differ from the push token. Mount a second secret file in production; do not put either token in the
image or source tree.

With Docker Compose, create `secrets/noop_sync_mcp_token` with ownership readable by the container's
UID (10001 unless changed) and mode `0400`, then enable the optional override explicitly:

```sh
docker compose -f compose.yaml -f compose.mcp.yaml up -d --build
```

The endpoint implements stateless MCP Streamable HTTP (`2025-06-18`) JSON responses for `initialize`,
`ping`, `tools/list`, and `tools/call`. It intentionally offers no SSE stream and no write operation.
Its fixed tools are:

- `noop_server_info`: receiver/read capabilities, limits, and missing/partial semantics;
- `noop_list_sources`: installation/device scopes containing records;
- `noop_health_summary`: stored `dailyMetric` rows in a half-open calendar-day range;
- `noop_sleep_sessions`: stored `sleepSession` rows in a half-open Unix-time range;
- `noop_activities`: stored `workout` rows in a half-open Unix-time range;
- `noop_timeseries`: bounded raw or bucketed heart-rate, RR, battery, and raw sensor values.

The API never recomputes a health metric. Nullable fields remain null, missing rows are not
interpolated, Unix timestamps are UTC instants, and the original timezone of calendar-day keys was
not stored by PUSH_PROTOCOL 1.0. Raw skin-temperature and respiration registers remain explicitly
raw. Pagination is a signed, query-bound live keyset view rather than a point-in-time snapshot;
`partial` and `nextCursor` say when another bounded page is available. A record value over 128 KiB is
reported as omitted metadata rather than materialized through MCP. Requests are capped at 64 KiB,
tool results at 512 KiB, pages at 200 rows, database work at approximately two seconds, and aggregate
timeseries responses at 500 buckets.

On the first MCP-enabled start, a background worker backfills the internal indexed timestamp selector
for existing append streams in small committed chunks and records a migration marker when complete.
The HTTP server and ingest path start before this work; a full volume or other SQLite failure stops
the worker without restarting the server. Other MCP tools remain available, while `noop_timeseries`
returns a structured temporary-unavailable result until the index is complete. Restarting safely
resumes the remaining null selectors. Each chunk passively checkpoints WAL so the migration does not
need free space for a second database-sized transaction. This does not alter keys, values,
acknowledgements, or PUSH_PROTOCOL behavior; subsequent uploads maintain the selector as part of
their normal upsert. Disabled deployments perform no MCP migration or read initialization.

This read surface is deliberately separate from PUSH_PROTOCOL capability discovery and does not
change upload validation, acknowledgements, storage semantics, or receiver continuity. Opaque
artifacts and future `noopbak` files should use a separate artifact-store contract; they are not
health streams and are not exposed by these tools.

## Reverse proxy requirements

TLS termination is intentionally outside this neutral reference implementation. Configure any proxy
to preserve `Authorization`, `Content-Type`, and `Content-Encoding`, disable response/request body
logging, and enforce a wire request-body limit of **4,259,840 bytes** before proxy buffering. The
application independently checks that cap from `Content-Length` before reading the body and limits the
decoded NDJSON to **4,194,304 bytes**. If a proxy decompresses requests, it must remove
`Content-Encoding` and provide the corrected `Content-Length`; transparent decompression that leaves
either header stale is invalid. Apply normal connection/header timeouts at the proxy.

Do not expose the plain-HTTP container port on a public interface. A proxy must not rewrite arbitrary
paths into the configured prefix; exact-path rejection is part of the receiver boundary.

The built-in server admits exactly two concurrent request workers and applies a three-second socket
timeout. Authorization and singleton security-header validation complete before any request body is
read; short bodies and duplicate security headers are rejected. Capability discovery is also
authenticated, requires explicit version negotiation, and returns only the fixed registry subset
configured by the operator plus the database continuity UUID.

Only `identity` and one complete RFC 1952 `gzip` member are accepted. Unknown encodings return `415`.
Malformed or truncated gzip data, trailing bytes, and concatenated gzip members return `400`; decoded
gzip bombs and requests over either hard size limit return `413`. None of these failures writes data.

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
