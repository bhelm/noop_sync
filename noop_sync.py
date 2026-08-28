#!/usr/bin/env python3
"""Minimal NOOP push protocol 1.0 receiver (stdlib HTTP + SQLite)."""

from __future__ import annotations

import argparse
import base64
from contextlib import closing
import datetime as dt
import hashlib
import hmac
import json
import math
import os
import re
import socket
import sqlite3
import sys
import threading
import time
import uuid
import zlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit


MAX_BODY_BYTES = 4 * 1_048_576
MAX_WIRE_BODY_BYTES = MAX_BODY_BYTES + 65_536
MAX_RECORDS = 5_000
MAX_REPLACEMENT_RECORDS = 1_000
MAX_REPLACEMENT_BYTES = 2 * 1_048_576
MAX_PARTS = 1_000
MAX_MCP_BODY_BYTES = 64 * 1024
MAX_MCP_PAGE_SIZE = 200
MAX_MCP_TIMESERIES_BUCKETS = 500
MAX_MCP_RESULT_BYTES = 512 * 1024
MAX_MCP_RECORD_BYTES = 128 * 1024
MAX_MCP_KEY_BYTES = 16 * 1024
MAX_MCP_HTTP_BYTES = 640 * 1024
MCP_READ_VERSION = "1.0"
PROTOCOL_VERSION = "1.0"
SUPPORTED_PROTOCOL_VERSIONS = (PROTOCOL_VERSION,)
VERSION_HEADER = "NOOP-Push-Accept-Version"
UUID_RE = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[1-5][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$")
SHA_RE = re.compile(r"^[0-9a-f]{64}$")
PREFIX_RE = re.compile(r"^/[A-Za-z0-9._~/-]+$")
VERSION_RE = re.compile(r"^[0-9]+\.[0-9]+$")


class MCPReadError(Exception):
    """Bounded, machine-readable failure from the optional read surface."""

    def __init__(self, code: str, message: str, *, rpc_code: int = -32602):
        super().__init__(message)
        self.code = code
        self.message = message
        self.rpc_code = rpc_code


def _spec(keys, data, selector=None):
    return {"keys": keys, "data": data, "selector": selector}


I = "int"
N = "number"
S = "string"
B = "bool"
NI = "int?"
NN = "number?"
NS = "string?"
NB = "bool?"

REGISTRY = {
    "hrSample": _spec({"ts": I}, {"bpm": I}),
    "rrInterval": _spec({"ts": I, "rrMs": I, "seq": I}, {"ord": NI, "srcChannel": NI, "tsSuspect": NI}),
    "event": _spec({"ts": I, "kind": S}, {"payloadJSON": S}),
    "battery": _spec({"ts": I}, {"soc": NN, "mv": NI, "charging": NB}),
    "spo2Sample": _spec({"ts": I}, {"red": I, "ir": I}),
    "skinTempSample": _spec({"ts": I}, {"raw": I, "aux1Raw": NI, "aux2Raw": NI}),
    "respSample": _spec({"ts": I}, {"raw": I}),
    "gravitySample": _spec({"ts": I}, {"x": N, "y": N, "z": N, "dynAccel": NN}),
    "dailyMetric": _spec(
        {"day": "day"},
        {"totalSleepMin": NN, "efficiency": NN, "deepMin": NN, "remMin": NN,
         "lightMin": NN, "disturbances": NI, "restingHr": NI, "avgHrv": NN,
         "recovery": NN, "strain": NN, "exerciseCount": NI, "spo2Pct": NN,
         "skinTempDevC": NN, "respRateBpm": NN, "steps": NI, "activeKcalEst": NN,
         "spo2Red": NI, "spo2Ir": NI},
        "day",
    ),
    "sleepSession": _spec(
        {"startTs": I},
        {"endTs": I, "efficiency": NN, "restingHr": NI, "avgHrv": NN,
         "stagesJSON": NS, "userEdited": B, "startTsAdjusted": NI,
         "motionJSON": NS, "sleepStateJSON": NS, "stagingSparse": NB},
        "startTs",
    ),
    "workout": _spec(
        {"startTs": I, "sport": S},
        {"endTs": I, "source": S, "durationS": NN, "energyKcal": NN,
         "avgHr": NI, "maxHr": NI, "strain": NN, "distanceM": NN,
         "zonesJSON": NS, "notes": NS, "routePolyline": NS, "steps": NI},
        "startTs",
    ),
    "journal": _spec(
        {"day": "day", "question": S},
        {"answeredYes": B, "notes": NS, "numericValue": NN},
        "day",
    ),
}
APPEND_STREAMS = frozenset(list(REGISTRY)[:8])


def parse_supported_streams(raw: str | None) -> frozenset[str]:
    """Parse an optional comma-separated v1 allowlist; omission means the full registry."""
    if raw is None:
        return frozenset(REGISTRY)
    if raw == "":
        return frozenset()
    names = [item.strip() for item in raw.split(",")]
    if any(not name for name in names):
        raise ValueError("supported streams must not contain empty names")
    if len(names) != len(set(names)):
        raise ValueError("supported streams must not contain duplicates")
    unknown = set(names) - set(REGISTRY)
    if unknown:
        raise ValueError("supported streams contain an unknown protocol 1.0 stream")
    return frozenset(names)


def select_protocol_version(raw: str) -> str:
    """Select the first supported exact version in the sender's bounded preference list."""
    if len(raw) > 1_024:
        fail(400, "invalid_version_header")
    offered = [item.strip() for item in raw.split(",")]
    if (not offered or any(not VERSION_RE.fullmatch(item) for item in offered)
            or len(offered) != len(set(offered))):
        fail(400, "invalid_version_header")
    for requested in offered:
        if requested in SUPPORTED_PROTOCOL_VERSIONS:
            return requested
    fail(406, "protocol_version_not_acceptable")


class ReceiverError(Exception):
    def __init__(self, status: int, code: str):
        super().__init__(code)
        self.status = status
        self.code = code


def fail(status: int, code: str):
    raise ReceiverError(status, code)


def canonical(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"), sort_keys=True)


def parse_json(raw: bytes) -> Any:
    def object_no_duplicates(pairs):
        obj = {}
        for key, value in pairs:
            if key in obj:
                fail(400, "duplicate_json_member")
            obj[key] = value
        return obj

    try:
        return json.loads(
            raw.decode("utf-8"),
            object_pairs_hook=object_no_duplicates,
            parse_constant=lambda _: fail(400, "non_finite_number"),
        )
    except ReceiverError:
        raise
    except (UnicodeDecodeError, json.JSONDecodeError):
        fail(400, "malformed_json")


def decode_request_body(body: bytes, content_encoding: str) -> bytes:
    """Return decoded request bytes while bounding output and rejecting gzip ambiguity."""
    if len(body) > MAX_WIRE_BODY_BYTES:
        fail(413, "body_too_large")
    if content_encoding == "identity":
        if len(body) > MAX_BODY_BYTES:
            fail(413, "body_too_large")
        return body
    if content_encoding != "gzip":
        fail(415, "content_encoding_not_supported")
    try:
        decoder = zlib.decompressobj(16 + zlib.MAX_WBITS)
        decoded = decoder.decompress(body, MAX_BODY_BYTES + 1)
    except zlib.error:
        fail(400, "invalid_gzip")
    if len(decoded) > MAX_BODY_BYTES or decoder.unconsumed_tail:
        fail(413, "body_too_large")
    # One complete RFC 1952 member is accepted. Missing trailers, arbitrary trailing
    # bytes, and concatenated members are rejected so one wire request has one meaning.
    if not decoder.eof or decoder.unused_data:
        fail(400, "invalid_gzip")
    return decoded


def valid_uuid(value: Any) -> bool:
    if not isinstance(value, str) or not UUID_RE.fullmatch(value):
        return False
    try:
        return str(uuid.UUID(value)) == value
    except ValueError:
        return False


def valid_day(value: Any) -> bool:
    if not isinstance(value, str) or len(value) != 10:
        return False
    try:
        return dt.date.fromisoformat(value).isoformat() == value
    except ValueError:
        return False


def valid_typed(value: Any, kind: str) -> bool:
    nullable = kind.endswith("?")
    base = kind[:-1] if nullable else kind
    if value is None:
        return nullable
    if base == "int":
        return isinstance(value, int) and not isinstance(value, bool)
    if base == "number":
        return isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value)
    if base == "string":
        return isinstance(value, str)
    if base == "bool":
        return isinstance(value, bool)
    if base == "day":
        return valid_day(value)
    return False


def validate_cursor(value: Any, nullable: bool) -> None:
    if value is None and nullable:
        return
    if not isinstance(value, dict) or set(value) != {"rowId", "keySha256"}:
        fail(422, "invalid_cursor")
    if not valid_typed(value["rowId"], I) or value["rowId"] <= 0:
        fail(422, "invalid_cursor")
    if not isinstance(value["keySha256"], str) or not SHA_RE.fullmatch(value["keySha256"]):
        fail(422, "invalid_cursor")


def parse_batch(body: bytes, supported_streams=None) -> dict[str, Any]:
    if len(body) > MAX_BODY_BYTES:
        fail(413, "body_too_large")
    if not body or body.startswith(b"\xef\xbb\xbf") or not body.endswith(b"\n") or b"\r" in body:
        fail(400, "invalid_ndjson_framing")
    raw_lines = body[:-1].split(b"\n")
    if any(not line for line in raw_lines) or len(raw_lines) > MAX_RECORDS + 1:
        fail(400, "invalid_ndjson_framing")
    values = [parse_json(line) for line in raw_lines]
    if not values or not isinstance(values[0], dict):
        fail(400, "invalid_header")
    header = values[0]
    required = {"type", "protocolVersion", "batchId", "sourceId", "deviceId", "stream",
                "delivery", "recordCount", "startCursor", "endCursor"}
    if not required.issubset(header) or header.get("type") != "batch":
        fail(400, "invalid_header")
    if header["protocolVersion"] != "1.0":
        fail(422, "unsupported_protocol")
    if not valid_uuid(header["batchId"]) or not valid_uuid(header["sourceId"]):
        fail(422, "invalid_identifier")
    if not isinstance(header["deviceId"], str) or not header["deviceId"] or len(header["deviceId"]) > 512:
        fail(422, "invalid_device")
    stream = header["stream"]
    spec = REGISTRY.get(stream)
    if spec is None:
        fail(422, "unsupported_stream")
    if supported_streams is not None and stream not in supported_streams:
        fail(422, "unsupported_stream")
    expected_delivery = "replace_window" if spec["selector"] else "append"
    if header["delivery"] != expected_delivery:
        fail(422, "invalid_delivery")
    count = header["recordCount"]
    if not valid_typed(count, I) or count < 0 or count > MAX_RECORDS or len(values) != count + 1:
        fail(400, "record_count_mismatch")
    records = values[1:]
    seen = set()
    for record in records:
        if not isinstance(record, dict) or record.get("type") != "record":
            fail(422, "invalid_record")
        key, data = record.get("key"), record.get("data")
        if not isinstance(key, dict) or not isinstance(data, dict):
            fail(422, "invalid_record")
        # Natural keys are protocol identity and therefore exact. Data may gain
        # optional same-major members; retain them while still requiring and
        # validating every member known by this selected version.
        if set(key) != set(spec["keys"]) or not set(spec["data"]).issubset(data):
            fail(422, "registry_mismatch")
        if any(not valid_typed(key[name], kind) for name, kind in spec["keys"].items()):
            fail(422, "invalid_key_type")
        if any(not valid_typed(data[name], kind) for name, kind in spec["data"].items()):
            fail(422, "invalid_data_type")
        key_json = canonical(key)
        if key_json in seen:
            fail(409, "duplicate_key")
        seen.add(key_json)
    if expected_delivery == "append":
        if count == 0 or "window" in header:
            fail(422, "invalid_append")
        validate_cursor(header["startCursor"], nullable=True)
        validate_cursor(header["endCursor"], nullable=False)
        if header["startCursor"] is not None and header["startCursor"]["rowId"] >= header["endCursor"]["rowId"]:
            fail(422, "invalid_cursor_order")
    else:
        if header["startCursor"] is not None or header["endCursor"] is not None:
            fail(422, "invalid_replacement_cursor")
        window = header.get("window")
        validate_window(window, spec["selector"])
        order = [key_order(stream, record["key"]) for record in records]
        if order != sorted(order):
            fail(422, "replacement_not_sorted")
        selector_field = spec["selector"]
        if any(not (window["startInclusive"] <= record["key"][selector_field] < window["endExclusive"])
               for record in records):
            fail(422, "record_outside_window")
    return {"header": header, "records": records}


def validate_window(window: Any, expected_selector: str) -> None:
    fields = {"replacementId", "selector", "startInclusive", "endExclusive", "part", "parts"}
    if not isinstance(window, dict) or not fields.issubset(window):
        fail(422, "invalid_window")
    if not valid_uuid(window["replacementId"]) or window["selector"] != expected_selector:
        fail(422, "invalid_window")
    part, parts = window["part"], window["parts"]
    if not valid_typed(part, I) or not valid_typed(parts, I) or not (1 <= part <= parts <= MAX_PARTS):
        fail(422, "invalid_window")
    if expected_selector == "day":
        if not valid_day(window["startInclusive"]) or not valid_day(window["endExclusive"]):
            fail(422, "invalid_window")
    else:
        if not valid_typed(window["startInclusive"], I) or not valid_typed(window["endExclusive"], I):
            fail(422, "invalid_window")
    if window["startInclusive"] >= window["endExclusive"]:
        fail(422, "invalid_window")


def key_order(stream: str, key: dict[str, Any]):
    return tuple(value.encode("utf-8") if isinstance(value, str) else value
                 for value in (key[name] for name in REGISTRY[stream]["keys"]))


class Receiver:
    def __init__(self, db_path: str, token: str, prefix: str = "/noop-sync", supported_streams=None):
        if len(token) < 32:
            raise ValueError("bearer token must contain at least 32 characters")
        prefix = "/" + prefix.strip("/")
        if prefix == "/" or not PREFIX_RE.fullmatch(prefix) or "//" in prefix:
            raise ValueError("prefix must be a non-root URL path without query or fragment")
        if len(token) > 8192 or "\r" in token or "\n" in token or "\x00" in token:
            raise ValueError("bearer token contains invalid characters")
        self.db_path = db_path
        self.token = token
        self.prefix = prefix
        self.supported_streams = parse_supported_streams(None) if supported_streams is None else frozenset(supported_streams)
        if not self.supported_streams.issubset(REGISTRY):
            raise ValueError("supported streams contain an unknown protocol 1.0 stream")
        self._initialize()

    def capabilities(self, protocol_version=PROTOCOL_VERSION):
        return {
            "type": "capabilities",
            "protocolVersion": protocol_version,
            "receiverStateId": self.receiver_state_id,
            "streams": [name for name in REGISTRY if name in self.supported_streams],
        }

    def _connect(self):
        self._secure_database_parent()
        db = sqlite3.connect(self.db_path, timeout=10)
        db.execute("PRAGMA foreign_keys=ON")
        db.execute("PRAGMA busy_timeout=10000")
        # Touch the schema so WAL/SHM are opened before permissions are tightened.
        db.execute("SELECT 1 FROM sqlite_master LIMIT 1").fetchone()
        self._secure_database_files()
        return db

    def _secure_database_parent(self):
        if self.db_path == ":memory:":
            return
        parent = Path(self.db_path).expanduser().resolve().parent
        try:
            parent.mkdir(parents=True, mode=0o700, exist_ok=False)
            os.chmod(parent, 0o700)
        except FileExistsError:
            # Existing parents may intentionally be shared (for example /tmp or a managed
            # volume mount). Never mutate their permissions; only files owned by us are private.
            pass
        except PermissionError as exc:
            raise SystemExit(self._unwritable_parent_message(parent, exc)) from exc
        path = Path(self.db_path)
        if not path.exists():
            try:
                descriptor = os.open(path, os.O_CREAT | os.O_EXCL | os.O_RDWR, 0o600)
                os.close(descriptor)
            except FileExistsError:
                pass
            except PermissionError as exc:
                raise SystemExit(self._unwritable_parent_message(parent, exc)) from exc
        if path.exists():
            os.chmod(path, 0o600)

    @staticmethod
    def _unwritable_parent_message(parent: Path, exc: OSError) -> str:
        """Say who needs access to what, rather than raising a traceback at the operator.

        The overwhelmingly common cause is a bind-mounted or NAS-backed data directory owned by a
        different uid than the one this process runs as, which a stack trace does not name.
        """
        return (
            f"cannot create the database in {parent}: {exc.strerror}. "
            f"This process runs as uid {os.getuid()}:{os.getgid()}, so that directory must be "
            f"writable by it - check the ownership of the volume mounted at {parent}."
        )

    def _secure_database_files(self):
        if self.db_path == ":memory:":
            return
        for suffix in ("", "-wal", "-shm"):
            path = Path(self.db_path + suffix)
            if path.exists():
                os.chmod(path, 0o600)

    def _initialize(self):
        with closing(self._connect()) as db, db:
            db.execute("PRAGMA journal_mode=WAL")
            db.executescript("""
                CREATE TABLE IF NOT EXISTS receiver_metadata (
                    key TEXT PRIMARY KEY, value TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS records (
                    source_id TEXT NOT NULL, device_id TEXT NOT NULL, stream TEXT NOT NULL,
                    key_json TEXT NOT NULL, data_json TEXT NOT NULL,
                    selector_day TEXT, selector_ts INTEGER,
                    PRIMARY KEY (source_id, device_id, stream, key_json)
                );
                CREATE INDEX IF NOT EXISTS records_window_day
                    ON records(source_id, device_id, stream, selector_day);
                CREATE INDEX IF NOT EXISTS records_window_ts
                    ON records(source_id, device_id, stream, selector_ts);
                CREATE TABLE IF NOT EXISTS batches (
                    source_id TEXT NOT NULL, device_id TEXT NOT NULL, batch_id TEXT NOT NULL,
                    body_sha256 TEXT NOT NULL, ack_json TEXT NOT NULL,
                    PRIMARY KEY (source_id, device_id, batch_id)
                );
                CREATE TABLE IF NOT EXISTS replacement_sets (
                    source_id TEXT NOT NULL, device_id TEXT NOT NULL, stream TEXT NOT NULL,
                    replacement_id TEXT NOT NULL, metadata_json TEXT NOT NULL, parts INTEGER NOT NULL,
                    window_json TEXT NOT NULL, applied INTEGER NOT NULL DEFAULT 0,
                    superseded INTEGER NOT NULL DEFAULT 0,
                    PRIMARY KEY (source_id, device_id, stream, replacement_id)
                );
                CREATE TABLE IF NOT EXISTS replacement_windows (
                    source_id TEXT NOT NULL, device_id TEXT NOT NULL, stream TEXT NOT NULL,
                    window_json TEXT NOT NULL, current_replacement_id TEXT NOT NULL,
                    PRIMARY KEY (source_id, device_id, stream, window_json)
                );
                CREATE TABLE IF NOT EXISTS replacement_parts (
                    source_id TEXT NOT NULL, device_id TEXT NOT NULL, stream TEXT NOT NULL,
                    replacement_id TEXT NOT NULL, part INTEGER NOT NULL, batch_id TEXT NOT NULL,
                    body_sha256 TEXT NOT NULL, records_json TEXT NOT NULL,
                    PRIMARY KEY (source_id, device_id, stream, replacement_id, part),
                    UNIQUE (source_id, device_id, batch_id),
                    FOREIGN KEY (source_id, device_id, stream, replacement_id)
                      REFERENCES replacement_sets(source_id, device_id, stream, replacement_id)
                );
            """)
            db.execute(
                "INSERT OR IGNORE INTO receiver_metadata(key,value) VALUES('receiver_state_id',?)",
                (str(uuid.uuid4()),),
            )
            state = db.execute(
                "SELECT value FROM receiver_metadata WHERE key='receiver_state_id'"
            ).fetchone()
            if not state or not valid_uuid(state[0]):
                raise RuntimeError("database contains an invalid receiver_state_id")
            self.receiver_state_id = state[0]

    def rotate_receiver_state_id(self) -> str:
        """Start a new continuity and idempotency generation without deleting health records."""
        replacement = str(uuid.uuid4())
        with closing(self._connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            # Deterministic client batch IDs repeat during the forced baseline. Old ACKs must not
            # short-circuit reapplication when rotation is repairing a partial/stale receiver.
            db.execute("DELETE FROM replacement_parts")
            db.execute("DELETE FROM replacement_sets")
            db.execute("DELETE FROM replacement_windows")
            db.execute("DELETE FROM batches")
            db.execute(
                """INSERT INTO receiver_metadata(key,value) VALUES('receiver_state_id',?)
                   ON CONFLICT(key) DO UPDATE SET value=excluded.value""",
                (replacement,),
            )
        self.receiver_state_id = replacement
        self._secure_database_files()
        return replacement

    def authenticate(self, authorization: str | None) -> None:
        if authorization is None:
            fail(401, "authorization_required")
        expected = "Bearer " + self.token
        if not hmac.compare_digest(authorization, expected):
            fail(403, "authorization_failed")

    def handle_post(self, path: str, authorization: str | None, content_type: str | None, body: bytes):
        if path != self.prefix:
            fail(404, "not_found")
        self.authenticate(authorization)
        if content_type is None or content_type.split(";", 1)[0].strip().lower() != "application/x-ndjson":
            fail(415, "unsupported_media_type")
        parsed = parse_batch(body, self.supported_streams)
        header = parsed["header"]
        digest = hashlib.sha256(body).hexdigest()
        db = self._connect()
        try:
            db.execute("BEGIN IMMEDIATE")
            existing = db.execute(
                "SELECT body_sha256, ack_json FROM batches WHERE source_id=? AND device_id=? AND batch_id=?",
                (header["sourceId"], header["deviceId"], header["batchId"]),
            ).fetchone()
            if existing:
                if existing[0] != digest:
                    fail(409, "batch_id_conflict")
                if header["delivery"] == "replace_window":
                    replacement = db.execute(
                        """SELECT superseded FROM replacement_sets
                           WHERE source_id=? AND device_id=? AND stream=? AND replacement_id=?""",
                        (header["sourceId"], header["deviceId"], header["stream"],
                         header["window"]["replacementId"]),
                    ).fetchone()
                    if replacement and replacement[0]:
                        fail(409, "replacement_superseded")
                ack = json.loads(existing[1])
                db.commit()
                return ack
            ack = self._ack(header)
            if header["delivery"] == "append":
                self._apply_append(db, header, parsed["records"])
            else:
                self._stage_replacement(db, header, parsed["records"], digest)
            db.execute(
                "INSERT INTO batches VALUES (?,?,?,?,?)",
                (header["sourceId"], header["deviceId"], header["batchId"], digest, canonical(ack)),
            )
            db.commit()
            self._secure_database_files()
            return ack
        except BaseException:
            db.rollback()
            raise
        finally:
            db.close()

    @staticmethod
    def _ack(header):
        return {
            "protocolVersion": header["protocolVersion"],
            "batchId": header["batchId"],
            "stream": header["stream"],
            "deviceId": header["deviceId"],
            "endCursor": header["endCursor"],
            "acceptedRows": header["recordCount"],
            "status": "accepted",
        }

    @staticmethod
    def _selector(stream, key):
        selector = REGISTRY[stream]["selector"]
        if selector == "day":
            return key["day"], None
        if selector == "startTs":
            return None, key["startTs"]
        if stream in APPEND_STREAMS and "ts" in key:
            return None, key["ts"]
        return None, None

    def migrate_mcp_timeseries_chunk(self, limit: int) -> bool:
        """Backfill at most ``limit`` append rows; return true only when complete."""
        if not 1 <= limit <= 900:
            raise ValueError("MCP migration chunk must be 1..900 rows")
        with closing(self._connect()) as db, db:
            marker = db.execute("SELECT value FROM receiver_metadata WHERE key='mcp_ts_index_v1'").fetchone()
            if marker and marker[0] == "complete":
                return True
            placeholders = ",".join("?" for _ in APPEND_STREAMS)
            cursor_row = db.execute(
                "SELECT value FROM receiver_metadata WHERE key='mcp_ts_cursor_v1'"
            ).fetchone()
            after_rowid = int(cursor_row[0]) if cursor_row else 0
            targets = db.execute(
                f"""SELECT rowid FROM records
                    WHERE rowid>? AND stream IN ({placeholders}) AND selector_ts IS NULL
                    ORDER BY rowid LIMIT ?""",
                (after_rowid, *tuple(APPEND_STREAMS), limit),
            ).fetchall()
            if not targets:
                db.execute("INSERT OR REPLACE INTO receiver_metadata(key,value) VALUES('mcp_ts_index_v1','complete')")
                db.execute("DELETE FROM receiver_metadata WHERE key='mcp_ts_cursor_v1'")
                complete = True
            else:
                last_rowid = targets[-1][0]
                target_ids = [row[0] for row in targets]
                target_placeholders = ",".join("?" for _ in target_ids)
                db.execute(
                    f"""UPDATE records SET selector_ts=CAST(json_extract(key_json,'$.ts') AS INTEGER)
                        WHERE rowid IN ({target_placeholders}) AND selector_ts IS NULL""",
                    target_ids,
                )
                db.execute(
                    "INSERT OR REPLACE INTO receiver_metadata(key,value) VALUES('mcp_ts_cursor_v1',?)",
                    (str(last_rowid),),
                )
                complete = False
        # Keep WAL growth bounded. PASSIVE never blocks ingest/readers and is safe if it cannot
        # checkpoint every frame in this round.
        with closing(self._connect()) as db:
            db.execute("PRAGMA wal_checkpoint(PASSIVE)")
        return complete

    def _upsert(self, db, header, record):
        day, timestamp = self._selector(header["stream"], record["key"])
        db.execute("""
            INSERT INTO records(source_id,device_id,stream,key_json,data_json,selector_day,selector_ts)
            VALUES(?,?,?,?,?,?,?)
            ON CONFLICT(source_id,device_id,stream,key_json) DO UPDATE SET
              data_json=excluded.data_json, selector_day=excluded.selector_day, selector_ts=excluded.selector_ts
        """, (header["sourceId"], header["deviceId"], header["stream"],
              canonical(record["key"]), canonical(record["data"]), day, timestamp))

    def _apply_append(self, db, header, records):
        for record in records:
            self._upsert(db, header, record)

    def _stage_replacement(self, db, header, records, digest):
        w = header["window"]
        metadata = canonical({k: w[k] for k in ("selector", "startInclusive", "endExclusive", "parts")})
        window_identity = canonical({k: w[k] for k in ("selector", "startInclusive", "endExclusive")})
        scope = (header["sourceId"], header["deviceId"], header["stream"], w["replacementId"])
        found = db.execute(
            "SELECT metadata_json,parts,applied,superseded,window_json FROM replacement_sets WHERE source_id=? AND device_id=? AND stream=? AND replacement_id=?",
            scope,
        ).fetchone()
        if found and (found[0] != metadata or found[1] != w["parts"]):
            fail(409, "replacement_id_conflict")
        window_scope = (header["sourceId"], header["deviceId"], header["stream"], window_identity)
        current = db.execute(
            "SELECT current_replacement_id FROM replacement_windows WHERE source_id=? AND device_id=? AND stream=? AND window_json=?",
            window_scope,
        ).fetchone()
        if found and (found[3] or not current or current[0] != w["replacementId"]):
            fail(409, "replacement_superseded")
        if not found:
            db.execute(
                "UPDATE replacement_sets SET superseded=1 WHERE source_id=? AND device_id=? AND stream=? AND applied=0",
                (header["sourceId"], header["deviceId"], header["stream"]),
            )
            db.execute("""
                INSERT INTO replacement_windows VALUES (?,?,?,?,?)
                ON CONFLICT(source_id,device_id,stream,window_json) DO UPDATE SET
                  current_replacement_id=excluded.current_replacement_id
            """, (*window_scope, w["replacementId"]))
            db.execute("INSERT INTO replacement_sets VALUES (?,?,?,?,?,?,?,0,0)",
                       (*scope, metadata, w["parts"], window_identity))
        part_found = db.execute(
            "SELECT batch_id,body_sha256 FROM replacement_parts WHERE source_id=? AND device_id=? AND stream=? AND replacement_id=? AND part=?",
            (*scope, w["part"]),
        ).fetchone()
        if part_found:
            if part_found != (header["batchId"], digest):
                fail(409, "replacement_part_conflict")
            return
        records_json = canonical(records)
        db.execute("INSERT INTO replacement_parts VALUES (?,?,?,?,?,?,?,?)",
                   (*scope, w["part"], header["batchId"], digest, records_json))
        staged = db.execute(
            "SELECT part,records_json FROM replacement_parts WHERE source_id=? AND device_id=? AND stream=? AND replacement_id=? ORDER BY part",
            scope,
        ).fetchall()
        total_records = sum(len(json.loads(row[1])) for row in staged)
        total_bytes = sum(len(row[1].encode()) for row in staged)
        if total_records > MAX_REPLACEMENT_RECORDS or total_bytes > MAX_REPLACEMENT_BYTES:
            fail(413, "replacement_too_large")
        if len(staged) != w["parts"]:
            return
        if [row[0] for row in staged] != list(range(1, w["parts"] + 1)):
            fail(409, "replacement_parts_incomplete")
        all_records = [record for _, encoded in staged for record in json.loads(encoded)]
        keys = [canonical(record["key"]) for record in all_records]
        if len(keys) != len(set(keys)):
            fail(409, "duplicate_replacement_key")
        order = [key_order(header["stream"], record["key"]) for record in all_records]
        if order != sorted(order):
            fail(409, "replacement_parts_out_of_order")
        for record in all_records:
            self._upsert(db, header, record)
        self._delete_absent(db, header, w, keys)
        db.execute(
            "UPDATE replacement_sets SET applied=1 WHERE source_id=? AND device_id=? AND stream=? AND replacement_id=?",
            scope,
        )

    @staticmethod
    def _delete_absent(db, header, window, keys):
        column = "selector_day" if window["selector"] == "day" else "selector_ts"
        params = [header["sourceId"], header["deviceId"], header["stream"],
                  window["startInclusive"], window["endExclusive"]]
        sql = f"DELETE FROM records WHERE source_id=? AND device_id=? AND stream=? AND {column}>=? AND {column}<?"
        if keys:
            sql += " AND key_json NOT IN (" + ",".join("?" for _ in keys) + ")"
            params.extend(keys)
        db.execute(sql, params)


class MCPReadAPI:
    """Optional MCP 2025-03-26 read surface over the receiver's current records."""

    PROTOCOL_VERSION = "2025-06-18"
    TIMESERIES = {
        "heart_rate": ("hrSample", "$.bpm", "bpm"),
        "rr_interval": ("rrInterval", "$.rrMs", "ms"),
        "battery_soc": ("battery", "$.soc", "stored_raw"),
        "skin_temperature_raw": ("skinTempSample", "$.raw", "stored_raw"),
        "respiration_raw": ("respSample", "$.raw", "stored_raw"),
    }

    def __init__(self, receiver: Receiver, token: str, path: str = "/mcp"):
        if len(token) < 32 or len(token) > 8192 or any(ch in token for ch in "\r\n\x00"):
            raise ValueError("MCP read token must contain 32 to 8192 safe characters")
        path = "/" + path.strip("/")
        if path == receiver.prefix or path == receiver.prefix + "/health":
            raise ValueError("MCP path must not overlap the push protocol")
        if path == "/" or not PREFIX_RE.fullmatch(path) or "//" in path:
            raise ValueError("MCP path must be a non-root URL path")
        self.receiver = receiver
        self.token = token
        self.path = path
        self._read_slot = threading.BoundedSemaphore(1)
        self._index_lock = threading.Lock()
        self.timeseries_index_status = "pending"
        self._index_failure = None

    def run_timeseries_indexer(self, chunk_size: int = 500) -> None:
        """Resume the bounded migration; never let storage failure escape to server startup."""
        with self._index_lock:
            if self.timeseries_index_status in {"ready", "indexing"}:
                return
            self.timeseries_index_status = "indexing"
        try:
            while not self.receiver.migrate_mcp_timeseries_chunk(chunk_size):
                time.sleep(0.05)
            with self._index_lock:
                self.timeseries_index_status = "ready"
                self._index_failure = None
        except (sqlite3.Error, OSError, ValueError):
            with self._index_lock:
                self.timeseries_index_status = "failed"
                self._index_failure = "storage_unavailable"

    def start_timeseries_indexer(self, chunk_size: int = 500) -> None:
        thread = threading.Thread(
            target=self.run_timeseries_indexer,
            args=(chunk_size,),
            name="noop-mcp-timeseries-index",
            daemon=True,
        )
        thread.start()

    def authenticate(self, authorization: str | None) -> None:
        if authorization is None:
            raise MCPReadError("authorization_required", "Authorization is required", rpc_code=-32001)
        if not hmac.compare_digest(authorization, "Bearer " + self.token):
            raise MCPReadError("authorization_failed", "Authorization failed", rpc_code=-32001)

    @staticmethod
    def _tools():
        bounded_page = {"type": "integer", "minimum": 1, "maximum": MAX_MCP_PAGE_SIZE, "default": 100}
        scope = {
            "sourceId": {"type": "string", "format": "uuid"},
            "deviceId": {"type": "string", "minLength": 1, "maxLength": 512},
        }
        tools = [
            {"name": "noop_server_info", "description": "Describe this receiver and its read capabilities; returns no health records.", "inputSchema": {"type": "object", "properties": {}, "additionalProperties": False}},
            {"name": "noop_list_sources", "description": "List installation and device scopes that have stored records.", "inputSchema": {"type": "object", "properties": {"pageSize": bounded_page, "cursor": {"type": "string", "maxLength": 2048}}, "additionalProperties": False}},
            {"name": "noop_health_summary", "description": "Return stored dailyMetric rows. Values may be null; no metric is inferred or recomputed.", "inputSchema": {"type": "object", "properties": {**scope, "startDay": {"type": "string", "format": "date"}, "endDayExclusive": {"type": "string", "format": "date"}, "pageSize": bounded_page, "cursor": {"type": "string", "maxLength": 2048}}, "required": ["sourceId", "deviceId"], "additionalProperties": False}},
            {"name": "noop_sleep_sessions", "description": "Return stored sleepSession rows ordered by start time. Unix timestamps are UTC instants; the sender's local timezone was not stored.", "inputSchema": {"type": "object", "properties": {**scope, "startInclusive": {"type": "integer"}, "endExclusive": {"type": "integer"}, "pageSize": bounded_page, "cursor": {"type": "string", "maxLength": 2048}}, "required": ["sourceId", "deviceId"], "additionalProperties": False}},
            {"name": "noop_activities", "description": "Return stored workout rows ordered by start time. Only workouts stored by PUSH_PROTOCOL are returned.", "inputSchema": {"type": "object", "properties": {**scope, "startInclusive": {"type": "integer"}, "endExclusive": {"type": "integer"}, "pageSize": bounded_page, "cursor": {"type": "string", "maxLength": 2048}}, "required": ["sourceId", "deviceId"], "additionalProperties": False}},
            {"name": "noop_timeseries", "description": "Return bounded raw or bucket-aggregated stored samples. Raw sensor units stay raw and are not converted into clinical metrics.", "inputSchema": {"type": "object", "properties": {**scope, "metric": {"type": "string", "enum": list(MCPReadAPI.TIMESERIES)}, "startInclusive": {"type": "integer"}, "endExclusive": {"type": "integer"}, "bucketSeconds": {"type": "integer", "enum": [60, 300, 900, 3600, 86400]}, "pageSize": bounded_page, "cursor": {"type": "string", "maxLength": 2048}}, "required": ["sourceId", "deviceId", "metric", "startInclusive", "endExclusive"], "additionalProperties": False}},
        ]
        for tool in tools:
            tool["annotations"] = {"readOnlyHint": True, "destructiveHint": False, "idempotentHint": True, "openWorldHint": False}
        return tools

    def handle(self, body: bytes) -> dict[str, Any] | None:
        if len(body) > MAX_MCP_BODY_BYTES:
            raise MCPReadError("request_too_large", "MCP request exceeds 64 KiB", rpc_code=-32600)
        request = parse_json(body)
        stack = [(request, 1)]
        while stack:
            value, depth = stack.pop()
            if depth > 32:
                raise MCPReadError("invalid_request", "JSON nesting exceeds 32 levels", rpc_code=-32600)
            if isinstance(value, dict):
                stack.extend((item, depth + 1) for item in value.values())
            elif isinstance(value, list):
                stack.extend((item, depth + 1) for item in value)
        if not isinstance(request, dict) or request.get("jsonrpc") != "2.0" or not isinstance(request.get("method"), str):
            raise MCPReadError("invalid_request", "Invalid JSON-RPC request", rpc_code=-32600)
        has_id = "id" in request
        request_id = request.get("id")
        if has_id and (request_id is None or isinstance(request_id, bool) or not isinstance(request_id, (str, int))):
            raise MCPReadError("invalid_request", "JSON-RPC id must be a string or integer", rpc_code=-32600)
        method = request["method"]
        params = request.get("params", {})
        if not isinstance(params, dict):
            raise MCPReadError("invalid_params", "params must be an object")
        if method == "notifications/initialized":
            return None
        if method == "initialize":
            if (not isinstance(params.get("protocolVersion"), str)
                    or not isinstance(params.get("capabilities"), dict)
                    or not isinstance(params.get("clientInfo"), dict)
                    or not isinstance(params["clientInfo"].get("name"), str)
                    or not isinstance(params["clientInfo"].get("version"), str)):
                raise MCPReadError("invalid_params", "initialize requires protocolVersion, capabilities, and clientInfo")
            result = {"protocolVersion": self.PROTOCOL_VERSION, "capabilities": {"tools": {"listChanged": False}}, "serverInfo": {"name": "noop-sync-read", "version": MCP_READ_VERSION}}
        elif method == "tools/list":
            result = {"tools": self._tools()}
        elif method == "tools/call":
            name = params.get("name")
            arguments = params.get("arguments", {})
            if not isinstance(name, str) or not isinstance(arguments, dict):
                raise MCPReadError("invalid_params", "tools/call requires name and object arguments")
            try:
                if not self._read_slot.acquire(blocking=False):
                    raise MCPReadError("read_busy", "Another MCP read is already running; retry shortly", rpc_code=-32004)
                try:
                    value = self.call_tool(name, arguments)
                finally:
                    self._read_slot.release()
                if len(canonical(value).encode()) > MAX_MCP_RESULT_BYTES:
                    raise MCPReadError("result_too_large", "Result exceeds the MCP response limit; request a smaller page", rpc_code=-32003)
            except MCPReadError as exc:
                error = {"code": exc.code, "message": exc.message}
                result = {"content": [{"type": "text", "text": canonical(error)}], "structuredContent": {"error": error}, "isError": True}
                if not has_id:
                    return None
                return {"jsonrpc": "2.0", "id": request_id, "result": result}
            result = {"content": [{"type": "text", "text": "Structured read result attached."}], "structuredContent": value, "isError": False}
        elif method == "ping":
            result = {}
        else:
            raise MCPReadError("method_not_found", "Method not found", rpc_code=-32601)
        if not has_id:
            return None
        return {"jsonrpc": "2.0", "id": request_id, "result": result}

    def call_tool(self, name: str, args: dict[str, Any]) -> dict[str, Any]:
        methods = {
            "noop_server_info": lambda: self._server_info(args),
            "noop_list_sources": lambda: self._list_sources(args),
            "noop_health_summary": lambda: self._records("dailyMetric", args, "day"),
            "noop_sleep_sessions": lambda: self._records("sleepSession", args, "timestamp"),
            "noop_activities": lambda: self._records("workout", args, "timestamp"),
            "noop_timeseries": lambda: self._timeseries(args),
        }
        selected = methods.get(name)
        if selected is None:
            raise MCPReadError("tool_not_found", "Unknown read tool", rpc_code=-32601)
        try:
            return selected()
        except MCPReadError:
            raise
        except sqlite3.Error:
            raise MCPReadError("database_unavailable", "The receiver database is temporarily unavailable", rpc_code=-32002)

    @staticmethod
    def _reject_unknown(args, allowed):
        if set(args) - set(allowed):
            raise MCPReadError("invalid_params", "Unknown tool argument")

    @staticmethod
    def _page_size(args):
        value = args.get("pageSize", 100)
        if isinstance(value, bool) or not isinstance(value, int) or not 1 <= value <= MAX_MCP_PAGE_SIZE:
            raise MCPReadError("invalid_params", f"pageSize must be 1..{MAX_MCP_PAGE_SIZE}")
        return value

    def _cursor(self, raw, kind, context=None):
        if raw is None:
            return None
        if not isinstance(raw, str) or len(raw) > 2048:
            raise MCPReadError("invalid_cursor", "Cursor is invalid")
        try:
            encoded, signature = raw.split(".", 1)
            expected = hmac.new(self.token.encode(), encoded.encode(), hashlib.sha256).hexdigest()
            if not hmac.compare_digest(signature, expected):
                raise ValueError
            padding = "=" * (-len(encoded) % 4)
            value = json.loads(base64.urlsafe_b64decode(encoded + padding))
            context_hash = hashlib.sha256(canonical(context or {}).encode()).hexdigest()
            if (value.get("kind") != kind or value.get("receiverStateId") != self.receiver.receiver_state_id
                    or value.get("contextHash") != context_hash):
                raise ValueError
            return value
        except (ValueError, TypeError, KeyError, json.JSONDecodeError):
            raise MCPReadError("invalid_cursor", "Cursor is invalid or expired")

    def _make_cursor(self, kind, context=None, **values):
        context_hash = hashlib.sha256(canonical(context or {}).encode()).hexdigest()
        payload = canonical({"kind": kind, "receiverStateId": self.receiver.receiver_state_id, "contextHash": context_hash, **values}).encode()
        encoded = base64.urlsafe_b64encode(payload).decode().rstrip("=")
        return encoded + "." + hmac.new(self.token.encode(), encoded.encode(), hashlib.sha256).hexdigest()

    def _connect(self):
        db = sqlite3.connect(Path(self.receiver.db_path).resolve().as_uri() + "?mode=ro", uri=True, timeout=2)
        db.execute("PRAGMA query_only=ON")
        db.execute("PRAGMA trusted_schema=OFF")
        db.execute("PRAGMA busy_timeout=2000")
        deadline = time.monotonic() + 2.0
        db.set_progress_handler(lambda: 1 if time.monotonic() > deadline else 0, 10_000)
        return db

    def _server_info(self, args=None):
        self._reject_unknown(args or {}, set())
        return {"readApiVersion": MCP_READ_VERSION, "receiverStateId": self.receiver.receiver_state_id, "pushProtocolVersion": PROTOCOL_VERSION, "streams": [name for name in REGISTRY if name in self.receiver.supported_streams], "tools": [tool["name"] for tool in self._tools()], "timeseriesIndex": {"status": self.timeseries_index_status}, "limits": {"maxPageSize": MAX_MCP_PAGE_SIZE, "maxTimeseriesBuckets": MAX_MCP_TIMESERIES_BUCKETS, "maxRequestBytes": MAX_MCP_BODY_BYTES}, "semantics": {"readOnly": True, "consistency": "live-keyset", "timestampTimezone": "UTC", "calendarDayTimezone": "sender-local-unknown", "missing": "absent rows are not inferred; nullable stored fields remain null", "partial": "partial is true when another bounded page is available"}}

    def _list_sources(self, args=None):
        args = args or {}
        self._reject_unknown(args, {"pageSize", "cursor"})
        limit = self._page_size(args)
        context = {}
        cursor = self._cursor(args.get("cursor"), "sources", context)
        after = (cursor or {}).get("last", ["", ""])
        with closing(self._connect()) as db:
            rows = db.execute("""SELECT source_id,device_id
                FROM records WHERE (source_id > ? OR (source_id=? AND device_id>?))
                GROUP BY source_id,device_id ORDER BY source_id,device_id LIMIT ?""", (after[0], after[0], after[1], limit + 1)).fetchall()
        partial = len(rows) > limit
        rows = rows[:limit]
        values = [{"sourceId": r[0], "deviceId": r[1]} for r in rows]
        next_cursor = self._make_cursor("sources", context, last=[rows[-1][0], rows[-1][1]]) if partial else None
        return {"sources": values, "nextCursor": next_cursor, "partial": partial}

    def _scope(self, args, allowed):
        self._reject_unknown(args, allowed | {"sourceId", "deviceId", "pageSize", "cursor"})
        source, device = args.get("sourceId"), args.get("deviceId")
        if not valid_uuid(source) or not isinstance(device, str) or not device or len(device) > 512:
            raise MCPReadError("invalid_params", "sourceId or deviceId is invalid")
        return source, device, self._page_size(args)

    def _records(self, stream, args, selector_kind):
        source, device, limit = self._scope(args, {"startDay", "endDayExclusive"} if selector_kind == "day" else {"startInclusive", "endExclusive"})
        if selector_kind == "day":
            start, end = args.get("startDay", "0001-01-01"), args.get("endDayExclusive", "9999-12-31")
            if not valid_day(start) or not valid_day(end) or start >= end:
                raise MCPReadError("invalid_range", "Day range must be a non-empty half-open ISO date range")
            column = "selector_day"
        else:
            start, end = args.get("startInclusive", -62135596800), args.get("endExclusive", 253402300800)
            if isinstance(start, bool) or isinstance(end, bool) or not isinstance(start, int) or not isinstance(end, int) or start >= end:
                raise MCPReadError("invalid_range", "Timestamp range must be non-empty and half-open")
            column = "selector_ts"
        context = {"sourceId": source, "deviceId": device, "stream": stream, "start": start, "end": end}
        cursor = self._cursor(args.get("cursor"), stream, context)
        last_selector, last_rowid = (cursor or {}).get("last", [start, 0])
        with closing(self._connect()) as db:
            query = db.execute(f"""SELECT
                    CASE WHEN length(CAST(key_json AS BLOB))<=? THEN key_json ELSE NULL END,
                    length(CAST(key_json AS BLOB)),
                    CASE WHEN length(CAST(data_json AS BLOB))<=? THEN data_json ELSE NULL END,
                    length(CAST(data_json AS BLOB)),{column},rowid FROM records
                WHERE source_id=? AND device_id=? AND stream=? AND {column}>=? AND {column}<?
                  AND ({column}>? OR ({column}=? AND rowid>?))
                ORDER BY {column},rowid LIMIT ?""", (MAX_MCP_KEY_BYTES, MAX_MCP_RECORD_BYTES, source, device, stream, start, end, last_selector, last_selector, last_rowid, limit + 1))
            rows, result_bytes, partial = [], 0, False
            while len(rows) <= limit:
                row = query.fetchone()
                if row is None:
                    break
                charge = (len(row[0].encode()) if row[0] is not None else 128) + (len(row[2].encode()) if row[2] is not None else 128) + 256
                if rows and result_bytes + charge > MAX_MCP_RESULT_BYTES:
                    partial = True
                    break
                rows.append(row)
                result_bytes += charge
            if len(rows) > limit:
                partial = True
                rows = rows[:limit]
        records = [{**({"key": json.loads(r[0])} if r[0] is not None else {"keyOmitted": {"reason": "too_large_for_mcp", "bytes": r[1]}}), **({"data": json.loads(r[2])} if r[2] is not None else {"dataOmitted": {"reason": "too_large_for_mcp", "bytes": r[3]}})} for r in rows]
        next_cursor = self._make_cursor(stream, context, last=[rows[-1][4], rows[-1][5]]) if partial and rows else None
        return {"sourceId": source, "deviceId": device, "stream": stream, "records": records, "nextCursor": next_cursor, "partial": partial, "timezone": "sender-local-unknown" if selector_kind == "day" else "UTC", "missing": "not inferred"}

    def _timeseries(self, args):
        if self.timeseries_index_status != "ready":
            code = "timeseries_index_failed" if self.timeseries_index_status == "failed" else "timeseries_indexing"
            raise MCPReadError(code, "Timeseries reads are temporarily unavailable while the historical index is prepared", rpc_code=-32005)
        source, device, limit = self._scope(args, {"metric", "startInclusive", "endExclusive", "bucketSeconds"})
        metric = args.get("metric")
        if metric not in self.TIMESERIES:
            raise MCPReadError("invalid_metric", "Metric is not a supported stored timeseries")
        start, end = args.get("startInclusive"), args.get("endExclusive")
        if isinstance(start, bool) or isinstance(end, bool) or not isinstance(start, int) or not isinstance(end, int) or start >= end:
            raise MCPReadError("invalid_range", "Timestamp range must be non-empty and half-open")
        bucket = args.get("bucketSeconds")
        if bucket is not None and bucket not in {60, 300, 900, 3600, 86400}:
            raise MCPReadError("invalid_params", "Unsupported bucketSeconds")
        if bucket is None and end - start > 86_400:
            raise MCPReadError("range_too_large", "Raw timeseries reads are limited to 24 hours")
        if bucket is not None and end - start > bucket * 5_000:
            raise MCPReadError("range_too_large", "Timeseries range exceeds 5,000 requested buckets")
        stream, value_path, unit = self.TIMESERIES[metric]
        context = {"sourceId": source, "deviceId": device, "metric": metric, "start": start, "end": end, "bucket": bucket}
        cursor = self._cursor(args.get("cursor"), "timeseries:" + metric, context)
        value_column = "key_json" if metric == "rr_interval" else "data_json"
        value_expr = f"CAST(json_extract({value_column}, ?) AS REAL)"
        if bucket is None:
            last_ts, last_key = (cursor or {}).get("last", [start - 1, ""])
            with closing(self._connect()) as db:
                rows = db.execute(f"""SELECT selector_ts,
                        {value_expr},key_json FROM records
                    WHERE source_id=? AND device_id=? AND stream=?
                      AND json_extract({value_column}, ?) IS NOT NULL
                      AND selector_ts>=? AND selector_ts<?
                      AND (selector_ts>? OR (selector_ts=? AND key_json>?))
                    ORDER BY selector_ts,key_json LIMIT ?""",
                    (value_path, source, device, stream, value_path, start, end, last_ts, last_ts, last_key, limit + 1)).fetchall()
            partial = len(rows) > limit
            selected = rows[:limit]
            values = [{"timestamp": ts, "value": value} for ts, value, _ in selected if value is not None]
            next_last = [selected[-1][0], selected[-1][2]] if partial else None
        else:
            after_bucket = (cursor or {}).get("afterBucket", (start // bucket) * bucket - bucket)
            page_start = max(start, after_bucket + bucket)
            cap = min(limit, MAX_MCP_TIMESERIES_BUCKETS)
            with closing(self._connect()) as db:
                rows = db.execute(f"""SELECT (selector_ts / ?) * ?,
                        COUNT({value_expr}),MIN({value_expr}),MAX({value_expr}),AVG({value_expr})
                    FROM records WHERE source_id=? AND device_id=? AND stream=?
                      AND json_extract({value_column}, ?) IS NOT NULL
                      AND selector_ts>=? AND selector_ts<?
                    GROUP BY 1 HAVING ((selector_ts / ?) * ?)>?
                    ORDER BY 1 LIMIT ?""", (bucket, bucket, value_path, value_path, value_path, value_path,
                    source, device, stream, value_path, page_start, end, bucket, bucket, after_bucket, cap + 1)).fetchall()
            partial = len(rows) > cap
            selected = rows[:cap]
            values = [{"startInclusive": ts, "endExclusive": ts + bucket, "count": count, "min": minimum, "max": maximum, "average": average} for ts, count, minimum, maximum, average in selected]
            next_last = selected[-1][0] if partial else None
        next_cursor = (self._make_cursor("timeseries:" + metric, context, **({"last": next_last} if bucket is None else {"afterBucket": next_last})) if partial else None)
        return {"sourceId": source, "deviceId": device, "metric": metric, "unit": unit, "values": values, "nextCursor": next_cursor, "partial": partial, "timezone": "UTC", "missing": "empty intervals and null values are omitted; no interpolation"}


class Handler(BaseHTTPRequestHandler):
    server_version = "noop-sync/1.0"
    request_deadline = 10.0

    def setup(self):
        super().setup()
        self.connection.settimeout(self.server.request_timeout)

    def handle_one_request(self):
        deadline = threading.Timer(self.request_deadline, self._expire_request)
        deadline.daemon = True
        deadline.start()
        try:
            super().handle_one_request()
        finally:
            deadline.cancel()

    def _expire_request(self):
        try:
            self.connection.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass

    def do_GET(self):
        receiver = self.server.receiver
        try:
            mcp = getattr(receiver, "mcp_read", None)
            if mcp is not None and self.path == mcp.path:
                fail(405, "method_not_allowed")
            if self.path == receiver.prefix + "/health":
                return self._json(200, {"status": "ok", "protocolVersion": PROTOCOL_VERSION})
            if self.path != receiver.prefix:
                fail(404, "not_found")
            authorization = self._one_header("Authorization", required=True)
            receiver.authenticate(authorization)
            version_offer = self._one_header(VERSION_HEADER, required=True)
            selected = select_protocol_version(version_offer)
            self._json(200, receiver.capabilities(selected))
        except ReceiverError as exc:
            self._error(exc.status, exc.code)

    def do_POST(self):
        receiver = self.server.receiver
        mcp = getattr(receiver, "mcp_read", None)
        if mcp is not None and self.path == mcp.path:
            return self._do_mcp(mcp)
        if self.path != receiver.prefix:
            return self._error(404, "not_found")
        try:
            if self.path != receiver.prefix:
                fail(404, "not_found")
            authorization = self._one_header("Authorization", required=True)
            raw_length = self._one_header("Content-Length", required=True)
            content_type = self._one_header("Content-Type", required=True)
            transfer_encoding = self.headers.get_all("Transfer-Encoding", [])
            content_encoding = self.headers.get_all("Content-Encoding", [])
            if len(transfer_encoding) > 1 or len(content_encoding) > 1:
                fail(400, "duplicate_security_header")
            if transfer_encoding:
                fail(400, "transfer_encoding_not_supported")
            normalized_encoding = content_encoding[0].strip().lower() if content_encoding else "identity"
            if normalized_encoding not in {"identity", "gzip"}:
                fail(415, "content_encoding_not_supported")
            if content_type.split(";", 1)[0].strip().lower() != "application/x-ndjson":
                fail(415, "unsupported_media_type")
            try:
                length = int(raw_length)
            except ValueError:
                fail(400, "invalid_content_length")
            if length < 0 or length > MAX_WIRE_BODY_BYTES:
                fail(413, "body_too_large")
            if normalized_encoding == "identity" and length > MAX_BODY_BYTES:
                fail(413, "body_too_large")
            receiver.authenticate(authorization)
            wire_body = self.rfile.read(length)
            if len(wire_body) != length:
                fail(400, "short_request_body")
            body = decode_request_body(wire_body, normalized_encoding)
            ack = receiver.handle_post(
                self.path,
                authorization,
                content_type,
                body,
            )
            self._json(200, ack)
        except ReceiverError as exc:
            self._error(exc.status, exc.code)
        except (TimeoutError, socket.timeout):
            self._error(408, "request_timeout")
        except Exception:
            self._error(500, "internal_error")

    def _do_mcp(self, mcp):
        request_id = None
        notification = False
        try:
            auth_values = self.headers.get_all("Authorization", [])
            if not auth_values:
                return self._mcp_json(401, {"jsonrpc": "2.0", "id": None, "error": {"code": -32001, "message": "Authorization is required", "data": {"code": "authorization_required"}}})
            if len(auth_values) != 1:
                return self._mcp_json(400, {"jsonrpc": "2.0", "id": None, "error": {"code": -32600, "message": "A security header was repeated", "data": {"code": "duplicate_security_header"}}})
            authorization = auth_values[0]
            try:
                mcp.authenticate(authorization)
            except MCPReadError as exc:
                status = 401 if exc.code == "authorization_required" else 403
                return self._mcp_json(status, {"jsonrpc": "2.0", "id": None, "error": {"code": exc.rpc_code, "message": exc.message, "data": {"code": exc.code}}})
            if self.headers.get_all("Origin", []):
                return self._mcp_json(403, {"jsonrpc": "2.0", "id": None, "error": {"code": -32001, "message": "Browser origins are not allowed", "data": {"code": "origin_not_allowed"}}})
            protocol_headers = self.headers.get_all("MCP-Protocol-Version", [])
            if len(protocol_headers) > 1 or (protocol_headers and protocol_headers[0] != mcp.PROTOCOL_VERSION):
                return self._mcp_json(400, {"jsonrpc": "2.0", "id": None, "error": {"code": -32600, "message": "MCP protocol version is not supported", "data": {"code": "protocol_version_not_supported"}}})
            if self.headers.get_all("Transfer-Encoding", []) or self.headers.get_all("Content-Encoding", []):
                raise MCPReadError("encoding_not_supported", "MCP requests require identity encoding", rpc_code=-32600)
            types = self.headers.get_all("Content-Type", [])
            lengths = self.headers.get_all("Content-Length", [])
            if len(types) != 1 or len(lengths) != 1:
                raise MCPReadError("required_or_duplicate_header", "Content-Type and Content-Length must occur exactly once", rpc_code=-32600)
            content_type, raw_length = types[0], lengths[0]
            if content_type.split(";", 1)[0].strip().lower() != "application/json":
                raise MCPReadError("unsupported_media_type", "MCP requires application/json", rpc_code=-32600)
            try:
                length = int(raw_length)
            except ValueError:
                raise MCPReadError("invalid_content_length", "Content-Length is invalid", rpc_code=-32600)
            if length < 0 or length > MAX_MCP_BODY_BYTES:
                raise MCPReadError("request_too_large", "MCP request exceeds 64 KiB", rpc_code=-32600)
            body = self.rfile.read(length)
            if len(body) != length:
                raise MCPReadError("short_request_body", "Request body ended early", rpc_code=-32600)
            try:
                parsed = parse_json(body)
                request_id = parsed.get("id") if isinstance(parsed, dict) else None
                notification = isinstance(parsed, dict) and "id" not in parsed
                response = mcp.handle(body)
            except ReceiverError:
                raise MCPReadError("parse_error", "Malformed JSON", rpc_code=-32700)
            if response is None:
                self.send_response(202)
                self.send_header("Content-Length", "0")
                self.end_headers()
                return
            self._mcp_json(200, response)
        except MCPReadError as exc:
            if notification:
                self.send_response(202)
                self.send_header("Content-Length", "0")
                self.end_headers()
                return
            self._mcp_json(200, {"jsonrpc": "2.0", "id": request_id, "error": {"code": exc.rpc_code, "message": exc.message, "data": {"code": exc.code}}})
        except Exception:
            self._mcp_json(200, {"jsonrpc": "2.0", "id": request_id, "error": {"code": -32603, "message": "Internal error", "data": {"code": "internal_error"}}})

    def _mcp_json(self, status, value):
        body = canonical(value).encode()
        if len(body) > MAX_MCP_HTTP_BYTES:
            status = 200
            body = canonical({"jsonrpc": "2.0", "id": None, "error": {"code": -32003, "message": "Response exceeds the MCP limit", "data": {"code": "result_too_large"}}}).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.end_headers()
        try:
            self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def _one_header(self, name, required=False):
        values = self.headers.get_all(name, [])
        if len(values) > 1:
            fail(400, "duplicate_security_header")
        if not values:
            if required:
                if name == "Authorization":
                    fail(401, "authorization_required")
                fail(411 if name == "Content-Length" else 400, "required_header_missing")
            return None
        return values[0]

    def do_PUT(self):
        self._error(405, "method_not_allowed")

    do_PATCH = do_PUT
    do_DELETE = do_PUT

    def _error(self, status, code):
        self._json(status, {"type": "error", "protocolVersion": PROTOCOL_VERSION, "code": code})

    def _json(self, status, value):
        body = canonical(value).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.end_headers()
        try:
            self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def log_message(self, fmt, *args):
        # Suppress BaseHTTPRequestHandler's raw request-line logger: it includes query strings.
        pass

    def log_request(self, code="-", size="-"):
        safe_path = urlsplit(getattr(self, "path", "<invalid>")).path
        sys.stderr.write(f'noop-sync: "{self.command} {safe_path}" {code} {size}\n')


class BoundedThreadingHTTPServer(ThreadingHTTPServer):
    """Thread-per-request server with a hard two-request concurrency ceiling."""
    daemon_threads = True
    max_workers = 2
    request_timeout = 3

    def __init__(self, *args, **kwargs):
        self._worker_slots = threading.BoundedSemaphore(self.max_workers)
        super().__init__(*args, **kwargs)

    def process_request(self, request, client_address):
        self._worker_slots.acquire()
        try:
            super().process_request(request, client_address)
        except BaseException:
            self._worker_slots.release()
            raise

    def process_request_thread(self, request, client_address):
        try:
            super().process_request_thread(request, client_address)
        finally:
            self._worker_slots.release()


def main(argv=None):
    parser = argparse.ArgumentParser(description="NOOP push protocol 1.0 receiver")
    parser.add_argument("--host", default=os.environ.get("NOOP_SYNC_HOST", "127.0.0.1"))
    parser.add_argument("--port", type=int, default=int(os.environ.get("NOOP_SYNC_PORT", "8080")))
    parser.add_argument("--db", default=os.environ.get("NOOP_SYNC_DB", "data/noop_sync.sqlite3"))
    parser.add_argument("--prefix", default=os.environ.get("NOOP_SYNC_PREFIX", "/noop-sync"))
    parser.add_argument(
        "--rotate-receiver-state-id",
        action="store_true",
        help="rotate the persisted receiver continuity ID and exit (stop the serving process first)",
    )
    args = parser.parse_args(argv)
    token = load_token()
    if not token:
        parser.error("NOOP_SYNC_TOKEN or NOOP_SYNC_TOKEN_FILE must be set")
    try:
        supported_streams = parse_supported_streams(os.environ.get("NOOP_SYNC_STREAMS"))
    except ValueError as exc:
        parser.error(str(exc))
    receiver = Receiver(args.db, token, args.prefix, supported_streams)
    if args.rotate_receiver_state_id:
        print(receiver.rotate_receiver_state_id())
        return
    enabled = os.environ.get("NOOP_SYNC_MCP_ENABLED", "").lower()
    if enabled not in {"", "0", "false", "1", "true"}:
        parser.error("NOOP_SYNC_MCP_ENABLED must be true/false or 1/0")
    if enabled in {"1", "true"}:
        mcp_token = load_named_token("NOOP_SYNC_MCP_TOKEN", "NOOP_SYNC_MCP_TOKEN_FILE")
        if not mcp_token:
            parser.error("MCP is enabled but NOOP_SYNC_MCP_TOKEN or NOOP_SYNC_MCP_TOKEN_FILE is not set")
        if hmac.compare_digest(mcp_token, token):
            parser.error("MCP read token must differ from the push token")
        receiver.mcp_read = MCPReadAPI(receiver, mcp_token, os.environ.get("NOOP_SYNC_MCP_PATH", "/mcp"))
    server = BoundedThreadingHTTPServer((args.host, args.port), Handler)
    server.receiver = receiver
    if hasattr(receiver, "mcp_read"):
        receiver.mcp_read.start_timeseries_indexer()
    print(f"noop-sync listening on {args.host}:{args.port}{receiver.prefix}", file=sys.stderr)
    server.serve_forever()


def load_token() -> str | None:
    return load_named_token("NOOP_SYNC_TOKEN", "NOOP_SYNC_TOKEN_FILE")


def load_named_token(direct_name: str, file_name: str) -> str | None:
    direct = os.environ.get(direct_name)
    token_file = os.environ.get(file_name)
    if direct and token_file:
        raise SystemExit(f"set only one of {direct_name} and {file_name}")
    if not token_file:
        return direct
    try:
        with open(token_file, "rb") as handle:
            raw = handle.read(8194)
    except OSError as exc:
        raise SystemExit(
            f"could not read {file_name} ({token_file}): {exc.strerror}"
        ) from exc
    if len(raw) > 8193:
        raise SystemExit(f"{file_name} is too large")
    try:
        return raw.decode("utf-8").rstrip("\r\n")
    except UnicodeDecodeError as exc:
        raise SystemExit(f"{file_name} must be UTF-8") from exc


if __name__ == "__main__":
    main()
