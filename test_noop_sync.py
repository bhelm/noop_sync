import json
import http.client
import gzip
import sqlite3
import tempfile
import threading
import os
import stat
import socket
import time
import unittest
import uuid
from pathlib import Path

from noop_sync import (
    BoundedThreadingHTTPServer,
    Handler,
    MAX_BODY_BYTES,
    MAX_RECORDS,
    MAX_WIRE_BODY_BYTES,
    MCPReadAPI,
    Receiver,
    ReceiverError,
    load_named_token,
    parse_supported_streams,
)


SOURCE = "11111111-1111-4111-8111-111111111111"
DEVICE = "my-whoop"
TOKEN = "t" * 32


def uid(n: int) -> str:
    return str(uuid.UUID(int=n, version=4))


def encode(header, records=()):
    lines = [header, *records]
    return b"".join(
        json.dumps(line, separators=(",", ":"), sort_keys=True).encode() + b"\n"
        for line in lines
    )


def append_body(batch_id=None, bpm=61):
    batch_id = batch_id or uid(1)
    return encode(
        {
            "type": "batch",
            "protocolVersion": "1.0",
            "batchId": batch_id,
            "sourceId": SOURCE,
            "deviceId": DEVICE,
            "stream": "hrSample",
            "delivery": "append",
            "recordCount": 1,
            "startCursor": None,
            "endCursor": {"rowId": 1, "keySha256": "a" * 64},
        },
        [{"type": "record", "key": {"ts": 100}, "data": {"bpm": bpm}}],
    )


def replacement_body(replacement_id, batch_id, part, parts, records,
                     start="2026-08-05", end="2026-08-19"):
    return encode(
        {
            "type": "batch",
            "protocolVersion": "1.0",
            "batchId": batch_id,
            "sourceId": SOURCE,
            "deviceId": DEVICE,
            "stream": "journal",
            "delivery": "replace_window",
            "recordCount": len(records),
            "startCursor": None,
            "endCursor": None,
            "window": {
                "replacementId": replacement_id,
                "selector": "day",
                "startInclusive": start,
                "endExclusive": end,
                "part": part,
                "parts": parts,
            },
        },
        records,
    )


def stream_body(stream, delivery, key, data, batch_id, window=None, source=SOURCE):
    header = {
        "type": "batch", "protocolVersion": "1.0", "batchId": batch_id,
        "sourceId": source, "deviceId": DEVICE, "stream": stream,
        "delivery": delivery, "recordCount": 1,
        "startCursor": None,
        "endCursor": {"rowId": 1, "keySha256": "b" * 64} if delivery == "append" else None,
    }
    if window is not None:
        header["window"] = window
    return encode(header, [{"type": "record", "key": key, "data": data}])


class ReceiverTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.db = str(Path(self.tmp.name) / "receiver.sqlite3")
        self.receiver = Receiver(self.db, TOKEN)

    def tearDown(self):
        self.tmp.cleanup()

    def post(self, body, auth="Bearer " + TOKEN):
        return self.receiver.handle_post("/noop-sync", auth, "application/x-ndjson", body)

    def rows(self):
        with sqlite3.connect(self.db) as db:
            return db.execute(
                "SELECT stream, key_json, data_json FROM records ORDER BY stream, key_json"
            ).fetchall()

    def test_auth_is_required_before_body_parsing(self):
        with self.assertRaises(ReceiverError) as caught:
            self.post(b"not-json\n", auth=None)
        self.assertEqual(401, caught.exception.status)

    def test_append_upsert_exact_ack_and_byte_idempotency(self):
        body = append_body()
        first = self.post(body)
        second = self.post(body)
        self.assertEqual(first, second)
        self.assertEqual("accepted", first["status"])
        self.assertEqual(1, first["acceptedRows"])
        self.assertEqual(1, len(self.rows()))

    def test_receiver_state_id_survives_reopen_and_can_be_rotated(self):
        original = self.receiver.receiver_state_id
        self.assertRegex(original, r"^[0-9a-f-]{36}$")
        self.assertEqual(original, Receiver(self.db, TOKEN).receiver_state_id)

        backup_path = str(Path(self.tmp.name) / "backup.sqlite3")
        with sqlite3.connect(self.db) as source, sqlite3.connect(backup_path) as destination:
            source.backup(destination)
        self.assertEqual(original, Receiver(backup_path, TOKEN).receiver_state_id)

        self.post(append_body())
        rotated = self.receiver.rotate_receiver_state_id()
        self.assertNotEqual(original, rotated)
        self.assertEqual(rotated, Receiver(self.db, TOKEN).receiver_state_id)
        self.assertEqual(1, len(self.rows()))

    def test_rotation_drops_old_idempotency_generation_so_a_baseline_repairs_lost_records(self):
        body = append_body()
        self.post(body)
        with sqlite3.connect(self.db) as db:
            db.execute("DELETE FROM records")
            self.assertEqual(1, db.execute("SELECT COUNT(*) FROM batches").fetchone()[0])

        self.receiver.rotate_receiver_state_id()
        self.post(body)

        self.assertEqual(1, len(self.rows()))

    def test_same_version_extensions_are_preserved_but_keys_and_known_types_stay_strict(self):
        header, record = [json.loads(line) for line in append_body().splitlines()]
        header["futureHeader"] = {"optional": True}
        record["futureRecord"] = "ignored"
        record["data"]["futureMetric"] = {"value": 7}
        self.post(encode(header, [record]))
        self.assertIn('"futureMetric":{"value":7}', self.rows()[0][2])

        header["batchId"] = uid(990)
        record["key"]["futureKey"] = 1
        with self.assertRaises(ReceiverError) as caught:
            self.post(encode(header, [record]))
        self.assertEqual("registry_mismatch", caught.exception.code)

        del record["key"]["futureKey"]
        record["data"]["bpm"] = "61"
        header["batchId"] = uid(991)
        with self.assertRaises(ReceiverError) as caught:
            self.post(encode(header, [record]))
        self.assertEqual("invalid_data_type", caught.exception.code)

    def test_conflicting_batch_id_is_409_and_does_not_modify_data(self):
        batch_id = uid(4)
        self.post(append_body(batch_id, bpm=61))
        with self.assertRaises(ReceiverError) as caught:
            self.post(append_body(batch_id, bpm=99))
        self.assertEqual(409, caught.exception.status)
        self.assertIn('"bpm":61', self.rows()[0][2])

    def test_malformed_framing_registry_and_bounds_are_rejected(self):
        cases = [
            append_body()[:-1],
            b"\xef\xbb\xbf" + append_body(),
            append_body().replace(b'"bpm":61', b'"bpm":"61"'),
            append_body().replace(b'"stream":"hrSample"', b'"stream":"unknown"'),
            append_body().replace(b'"bpm":61', b'"other":61'),
            append_body().replace(b'"bpm":61', b'"bpm":61').replace(b'\n', b'\xff', 1),
            b"x" * (1_048_576 + 1),
        ]
        for body in cases:
            with self.subTest(prefix=body[:20]):
                with self.assertRaises(ReceiverError):
                    self.post(body)

    def test_record_limit_is_five_thousand(self):
        self.assertEqual(5_000, MAX_RECORDS)

    def test_configured_stream_allowlist_rejects_every_other_v1_stream(self):
        receiver = Receiver(self.db, TOKEN, supported_streams={"hrSample", "dailyMetric"})
        receiver.handle_post("/noop-sync", "Bearer " + TOKEN, "application/x-ndjson", append_body())
        unsupported = append_body(uid(991)).replace(b'"stream":"hrSample"', b'"stream":"battery"')
        with self.assertRaises(ReceiverError) as caught:
            receiver.handle_post(
                "/noop-sync", "Bearer " + TOKEN, "application/x-ndjson", unsupported
            )
        self.assertEqual(422, caught.exception.status)
        self.assertEqual("unsupported_stream", caught.exception.code)

    def test_multipart_replacement_is_staged_then_atomically_applied(self):
        replacement = uid(10)
        one = [{"type": "record", "key": {"day": "2026-08-10", "question": "coffee"},
                "data": {"answeredYes": True, "notes": None, "numericValue": None}}]
        two = [{"type": "record", "key": {"day": "2026-08-11", "question": "alcohol"},
                "data": {"answeredYes": False, "notes": "none", "numericValue": None}}]
        self.post(replacement_body(replacement, uid(11), 1, 2, one))
        self.assertEqual([], self.rows())
        self.post(replacement_body(replacement, uid(12), 2, 2, two))
        self.assertEqual(2, len(self.rows()))

        # A later authoritative empty window deletes both rows only when its sole part applies.
        self.post(replacement_body(uid(13), uid(14), 1, 1, []))
        self.assertEqual([], self.rows())

    def test_one_day_replacement_changes_only_that_day(self):
        day_ten = {"type": "record", "key": {"day": "2026-08-10", "question": "coffee"},
                   "data": {"answeredYes": True, "notes": "ten", "numericValue": None}}
        day_eleven = {"type": "record", "key": {"day": "2026-08-11", "question": "coffee"},
                      "data": {"answeredYes": True, "notes": "eleven", "numericValue": None}}
        self.post(replacement_body(uid(15), uid(16), 1, 1, [day_ten, day_eleven]))

        self.post(replacement_body(
            uid(17), uid(18), 1, 1, [], start="2026-08-10", end="2026-08-11"
        ))

        rows = self.rows()
        self.assertEqual(1, len(rows))
        self.assertIn('"day":"2026-08-11"', rows[0][1])

    def test_duplicate_key_across_multipart_set_conflicts_without_partial_apply(self):
        replacement = uid(20)
        row = {"type": "record", "key": {"day": "2026-08-10", "question": "coffee"},
               "data": {"answeredYes": True, "notes": None, "numericValue": None}}
        self.post(replacement_body(replacement, uid(21), 1, 2, [row]))
        with self.assertRaises(ReceiverError) as caught:
            self.post(replacement_body(replacement, uid(22), 2, 2, [row]))
        self.assertEqual(409, caught.exception.status)
        self.assertEqual([], self.rows())

    def test_all_twelve_registry_streams_accept_their_exact_schema(self):
        append = {
            "hrSample": ({"ts": 1}, {"bpm": 60}),
            "rrInterval": ({"ts": 2, "rrMs": 900, "seq": 0}, {"ord": None, "srcChannel": 1, "tsSuspect": 0}),
            "event": ({"ts": 3, "kind": "tap"}, {"payloadJSON": "{}"}),
            "battery": ({"ts": 4}, {"soc": 0.5, "mv": 3900, "charging": False}),
            "spo2Sample": ({"ts": 5}, {"red": 10, "ir": 11}),
            "skinTempSample": ({"ts": 6}, {"raw": 12, "aux1Raw": None, "aux2Raw": None}),
            "respSample": ({"ts": 7}, {"raw": 13}),
            "gravitySample": ({"ts": 8}, {"x": 0.1, "y": 0.2, "z": 0.3, "dynAccel": None}),
        }
        mutable = {
            "dailyMetric": (
                {"day": "2026-08-10"},
                {"totalSleepMin": None, "efficiency": None, "deepMin": None, "remMin": None,
                 "lightMin": None, "disturbances": None, "restingHr": None, "avgHrv": None,
                 "recovery": None, "strain": None, "exerciseCount": None, "spo2Pct": None,
                 "skinTempDevC": None, "respRateBpm": None, "steps": None, "activeKcalEst": None,
                 "spo2Red": None, "spo2Ir": None}, "day"),
            "sleepSession": (
                {"startTs": 100},
                {"endTs": 200, "efficiency": None, "restingHr": None, "avgHrv": None,
                 "stagesJSON": None, "userEdited": False, "startTsAdjusted": None,
                 "motionJSON": None, "sleepStateJSON": None, "stagingSparse": None}, "startTs"),
            "workout": (
                {"startTs": 100, "sport": "run"},
                {"endTs": 200, "source": "local", "durationS": None, "energyKcal": None,
                 "avgHr": None, "maxHr": None, "strain": None, "distanceM": None,
                 "zonesJSON": None, "notes": None, "routePolyline": None, "steps": None}, "startTs"),
            "journal": (
                {"day": "2026-08-10", "question": "coffee"},
                {"answeredYes": True, "notes": None, "numericValue": None}, "day"),
        }
        serial = 100
        for stream, (key, data) in append.items():
            self.post(stream_body(stream, "append", key, data, uid(serial)))
            serial += 1
        for stream, (key, data, selector) in mutable.items():
            bounds = ("2026-08-05", "2026-08-19") if selector == "day" else (0, 1000)
            window = {"replacementId": uid(serial), "selector": selector,
                      "startInclusive": bounds[0], "endExclusive": bounds[1], "part": 1, "parts": 1}
            serial += 1
            self.post(stream_body(stream, "replace_window", key, data, uid(serial), window))
            serial += 1
        self.assertEqual(12, len(self.rows()))

    def test_replacement_rejects_out_of_window_unsorted_and_conflicting_metadata(self):
        replacement = uid(300)
        later = {"type": "record", "key": {"day": "2026-08-11", "question": "z"},
                 "data": {"answeredYes": True, "notes": None, "numericValue": None}}
        earlier = {"type": "record", "key": {"day": "2026-08-10", "question": "a"},
                   "data": {"answeredYes": True, "notes": None, "numericValue": None}}
        with self.assertRaises(ReceiverError):
            self.post(replacement_body(replacement, uid(301), 1, 1, [later, earlier]))
        outside = dict(earlier, key={"day": "2020-01-01", "question": "a"})
        with self.assertRaises(ReceiverError):
            self.post(replacement_body(uid(302), uid(303), 1, 1, [outside]))
        self.post(replacement_body(replacement, uid(304), 1, 2, [earlier]))
        conflicting = json.loads(replacement_body(replacement, uid(305), 2, 2, [later]).splitlines()[0])
        conflicting["window"]["endExclusive"] = "2026-08-18"
        with self.assertRaises(ReceiverError) as caught:
            self.post(encode(conflicting, [later]))
        self.assertEqual(409, caught.exception.status)

        # Each part is internally sorted, but the complete part sequence is not.
        cross = uid(306)
        self.post(replacement_body(cross, uid(307), 1, 2, [later]))
        with self.assertRaises(ReceiverError) as caught:
            self.post(replacement_body(cross, uid(308), 2, 2, [earlier]))
        self.assertEqual(409, caught.exception.status)
        self.assertEqual([], self.rows())

    def test_replace_window_is_isolated_by_source(self):
        other = "22222222-2222-4222-8222-222222222222"
        record = {"type": "record", "key": {"day": "2026-08-10", "question": "coffee"},
                  "data": {"answeredYes": True, "notes": None, "numericValue": None}}
        first = replacement_body(uid(400), uid(401), 1, 1, [record])
        self.post(first)
        other_body = first.replace(SOURCE.encode(), other.encode()).replace(uid(400).encode(), uid(402).encode()).replace(uid(401).encode(), uid(403).encode())
        self.post(other_body)
        self.post(replacement_body(uid(404), uid(405), 1, 1, []))
        with sqlite3.connect(self.db) as db:
            counts = db.execute("SELECT source_id,count(*) FROM records GROUP BY source_id").fetchall()
        self.assertEqual([(other, 1)], counts)

    def test_new_replacement_generation_fences_late_parts_from_older_set(self):
        old_id, new_id = uid(500), uid(501)
        old_one = {"type": "record", "key": {"day": "2026-08-10", "question": "a"},
                   "data": {"answeredYes": True, "notes": "old-a", "numericValue": None}}
        old_two = {"type": "record", "key": {"day": "2026-08-11", "question": "b"},
                   "data": {"answeredYes": True, "notes": "old-b", "numericValue": None}}
        new = {"type": "record", "key": {"day": "2026-08-10", "question": "a"},
               "data": {"answeredYes": False, "notes": "new", "numericValue": None}}
        self.post(replacement_body(old_id, uid(502), 1, 2, [old_one]))
        self.post(replacement_body(new_id, uid(503), 1, 1, [new]))
        with self.assertRaises(ReceiverError) as caught:
            self.post(replacement_body(old_id, uid(504), 2, 2, [old_two]))
        self.assertEqual(409, caught.exception.status)
        rows = self.rows()
        self.assertEqual(1, len(rows))
        self.assertIn('"notes":"new"', rows[0][2])

    def test_superseded_replacement_rejects_retry_of_previously_accepted_part(self):
        old_id, new_id = uid(540), uid(541)
        old_part = replacement_body(old_id, uid(542), 1, 2, [])
        self.post(old_part)
        self.post(replacement_body(new_id, uid(543), 1, 1, []))

        with self.assertRaises(ReceiverError) as caught:
            self.post(old_part)

        self.assertEqual(409, caught.exception.status)
        self.assertEqual("replacement_superseded", caught.exception.code)

    def test_shifted_new_window_fences_late_part_from_older_generation(self):
        old_id, new_id = uid(520), uid(521)
        old_one = {"type": "record", "key": {"day": "2026-08-10", "question": "a"},
                   "data": {"answeredYes": True, "notes": "old-a", "numericValue": None}}
        old_two = {"type": "record", "key": {"day": "2026-08-11", "question": "b"},
                   "data": {"answeredYes": True, "notes": "old-b", "numericValue": None}}
        new = {"type": "record", "key": {"day": "2026-08-10", "question": "a"},
               "data": {"answeredYes": False, "notes": "shifted-new", "numericValue": None}}
        self.post(replacement_body(old_id, uid(522), 1, 2, [old_one]))
        self.post(replacement_body(new_id, uid(523), 1, 1, [new], "2026-08-06", "2026-08-20"))
        with self.assertRaises(ReceiverError) as caught:
            self.post(replacement_body(old_id, uid(524), 2, 2, [old_two]))
        self.assertEqual(409, caught.exception.status)
        rows = self.rows()
        self.assertEqual(1, len(rows))
        self.assertIn('"notes":"shifted-new"', rows[0][2])

    def test_first_observed_part_may_be_part_two_then_part_one_applies(self):
        replacement = uid(505)
        first_key = {"type": "record", "key": {"day": "2026-08-10", "question": "a"},
                     "data": {"answeredYes": True, "notes": "one", "numericValue": None}}
        second_key = {"type": "record", "key": {"day": "2026-08-11", "question": "b"},
                      "data": {"answeredYes": False, "notes": "two", "numericValue": None}}
        self.post(replacement_body(replacement, uid(506), 2, 2, [second_key]))
        self.assertEqual([], self.rows())
        self.post(replacement_body(replacement, uid(507), 1, 2, [first_key]))
        self.assertEqual(2, len(self.rows()))

    def test_existing_shared_database_parent_is_not_chmoded_but_files_are_private(self):
        private = Path(self.tmp.name) / "private"
        private.mkdir(mode=0o777)
        os.chmod(private, 0o777)
        previous = os.umask(0)
        try:
            receiver = Receiver(str(private / "data.sqlite3"), TOKEN)
            db = receiver._connect()
            db.execute("BEGIN IMMEDIATE")
            db.execute("INSERT INTO batches VALUES (?,?,?,?,?)", (SOURCE, DEVICE, uid(510), "a", "{}"))
            modes = {name: stat.S_IMODE(os.stat(private / name).st_mode)
                     for name in ("data.sqlite3", "data.sqlite3-wal", "data.sqlite3-shm")}
            db.rollback()
            db.close()
        finally:
            os.umask(previous)
        self.assertEqual(0o777, stat.S_IMODE(os.stat(private).st_mode))
        self.assertEqual({"data.sqlite3": 0o600, "data.sqlite3-wal": 0o600, "data.sqlite3-shm": 0o600}, modes)

    def test_new_dedicated_database_parent_is_created_private(self):
        dedicated = Path(self.tmp.name) / "new-parent"
        Receiver(str(dedicated / "data.sqlite3"), TOKEN)
        self.assertEqual(0o700, stat.S_IMODE(os.stat(dedicated).st_mode))

    def test_token_minimum_is_32_characters(self):
        with self.assertRaises(ValueError):
            Receiver(str(Path(self.tmp.name) / "short.sqlite3"), "x" * 31)
        Receiver(str(Path(self.tmp.name) / "enough.sqlite3"), "x" * 32)

    def test_unwritable_database_parent_names_the_directory_and_the_uid(self):
        """A bind mount owned by another uid is the common case; a traceback does not name it."""
        if os.getuid() == 0:
            self.skipTest("root ignores directory permissions")
        locked = Path(self.tmp.name) / "locked"
        locked.mkdir(mode=0o500)
        try:
            with self.assertRaises(SystemExit) as caught:
                Receiver(str(locked / "data.sqlite3"), TOKEN)
        finally:
            os.chmod(locked, 0o700)
        message = str(caught.exception)
        self.assertIn(str(locked), message)
        self.assertIn(f"uid {os.getuid()}", message)
        self.assertNotIn("Traceback", message)

    def test_token_file_failure_distinguishes_missing_from_unreadable(self):
        """Absent and unreadable are different operator problems and must not read identically."""
        env = "NOOP_SYNC_TOKEN_FILE_TEST"
        direct = "NOOP_SYNC_TOKEN_TEST_UNSET"
        missing = Path(self.tmp.name) / "absent-token"
        os.environ[env] = str(missing)
        try:
            with self.assertRaises(SystemExit) as caught:
                load_named_token(direct, env)
            absent_message = str(caught.exception)
            self.assertIn(str(missing), absent_message)

            if os.getuid() == 0:
                self.skipTest("root ignores file permissions")
            unreadable = Path(self.tmp.name) / "unreadable-token"
            unreadable.write_text("x" * 32)
            os.chmod(unreadable, 0o000)
            os.environ[env] = str(unreadable)
            try:
                with self.assertRaises(SystemExit) as denied:
                    load_named_token(direct, env)
            finally:
                os.chmod(unreadable, 0o600)
            denied_message = str(denied.exception)
            self.assertIn(str(unreadable), denied_message)
            self.assertNotEqual(absent_message, denied_message)
        finally:
            os.environ.pop(env, None)

    def test_stream_configuration_is_exact_and_empty_is_valid(self):
        self.assertEqual(frozenset({"hrSample", "journal"}), parse_supported_streams("hrSample,journal"))
        self.assertEqual(frozenset(), parse_supported_streams(""))
        with self.assertRaises(ValueError):
            parse_supported_streams("hrSample,hrSample")
        with self.assertRaises(ValueError):
            parse_supported_streams("hrSample,")
        with self.assertRaises(ValueError):
            parse_supported_streams("hrSample,futureTable")


class MCPReadAPITest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.db = str(Path(self.tmp.name) / "mcp.sqlite3")
        self.receiver = Receiver(self.db, TOKEN)
        self.mcp_token = "m" * 48
        rows = [
            (SOURCE, DEVICE, "dailyMetric", '{"day":"2026-08-24"}', '{"avgHrv":42.5,"recovery":null,"totalSleepMin":420}', "2026-08-24", None),
            (SOURCE, DEVICE, "sleepSession", '{"startTs":1000}', '{"endTs":2000,"efficiency":null,"restingHr":55}', None, 1000),
            (SOURCE, DEVICE, "workout", '{"sport":"running","startTs":3000}', '{"durationS":1200,"endTs":4200,"source":"manual"}', None, 3000),
            (SOURCE, DEVICE, "hrSample", '{"ts":100}', '{"bpm":60}', None, 100),
            (SOURCE, DEVICE, "hrSample", '{"ts":130}', '{"bpm":66}', None, 130),
        ]
        with sqlite3.connect(self.db) as db:
            db.executemany("INSERT INTO records VALUES (?,?,?,?,?,?,?)", rows)
        self.api = MCPReadAPI(self.receiver, self.mcp_token)
        self.api.run_timeseries_indexer(chunk_size=10)

    def tearDown(self):
        self.tmp.cleanup()

    def test_tools_are_fixed_and_server_info_is_honest_about_semantics(self):
        response = self.api.handle(json.dumps({"jsonrpc": "2.0", "id": 1, "method": "tools/list"}).encode())
        names = [tool["name"] for tool in response["result"]["tools"]]
        self.assertEqual(["noop_server_info", "noop_list_sources", "noop_health_summary", "noop_sleep_sessions", "noop_activities", "noop_timeseries"], names)
        info = self.api.call_tool("noop_server_info", {})
        self.assertEqual("live-keyset", info["semantics"]["consistency"])
        self.assertEqual("sender-local-unknown", info["semantics"]["calendarDayTimezone"])
        failed = self.api.handle(json.dumps({"jsonrpc": "2.0", "id": 2, "method": "tools/call", "params": {"name": "noop_health_summary", "arguments": {}}}).encode())
        self.assertTrue(failed["result"]["isError"])
        self.assertEqual("invalid_params", failed["result"]["structuredContent"]["error"]["code"])

        initialized = self.api.handle(json.dumps({"jsonrpc": "2.0", "id": "i", "method": "initialize", "params": {"protocolVersion": "2099-01-01", "capabilities": {}, "clientInfo": {"name": "future", "version": "1"}}}).encode())
        self.assertEqual("2025-06-18", initialized["result"]["protocolVersion"])
        with self.assertRaisesRegex(Exception, "id"):
            self.api.handle(json.dumps({"jsonrpc": "2.0", "id": None, "method": "ping"}).encode())

    def test_sources_and_user_facing_views_only_return_stored_values(self):
        sources = self.api.call_tool("noop_list_sources", {})
        self.assertEqual({"sourceId": SOURCE, "deviceId": DEVICE}, sources["sources"][0])
        summary = self.api.call_tool("noop_health_summary", {"sourceId": SOURCE, "deviceId": DEVICE, "startDay": "2026-08-24", "endDayExclusive": "2026-08-25"})
        self.assertIsNone(summary["records"][0]["data"]["recovery"])
        self.assertEqual("not inferred", summary["missing"])
        sleep = self.api.call_tool("noop_sleep_sessions", {"sourceId": SOURCE, "deviceId": DEVICE})
        self.assertEqual(2000, sleep["records"][0]["data"]["endTs"])
        activity = self.api.call_tool("noop_activities", {"sourceId": SOURCE, "deviceId": DEVICE})
        self.assertEqual("running", activity["records"][0]["key"]["sport"])

    def test_timeseries_raw_and_aggregate_are_bounded_and_do_not_invent_missing_samples(self):
        args = {"sourceId": SOURCE, "deviceId": DEVICE, "metric": "heart_rate", "startInclusive": 0, "endExclusive": 200}
        raw = self.api.call_tool("noop_timeseries", args)
        self.assertEqual([60, 66], [sample["value"] for sample in raw["values"]])
        aggregate = self.api.call_tool("noop_timeseries", {**args, "bucketSeconds": 300})
        self.assertEqual(63, aggregate["values"][0]["average"])
        self.assertIn("no interpolation", aggregate["missing"])
        with self.assertRaisesRegex(Exception, "pageSize"):
            self.api.call_tool("noop_timeseries", {**args, "pageSize": 201})

    def test_cursor_is_tamper_evident_and_scoped_to_receiver_continuity(self):
        first = self.api.call_tool("noop_list_sources", {"pageSize": 1})
        # Add another scope so the first page has a continuation.
        with sqlite3.connect(self.db) as db:
            db.execute("INSERT INTO records VALUES (?,?,?,?,?,?,?)", (uid(8), "other", "hrSample", '{"ts":1}', '{"bpm":1}', None, None))
        first = self.api.call_tool("noop_list_sources", {"pageSize": 1})
        cursor = first["nextCursor"]
        with self.assertRaisesRegex(Exception, "Cursor"):
            self.api.call_tool("noop_list_sources", {"cursor": cursor[:-1] + ("0" if cursor[-1] != "0" else "1")})

    def test_record_pages_omit_oversized_data_and_cursor_is_bound_to_query(self):
        huge = json.dumps({"notes": "x" * (129 * 1024), "answeredYes": True, "numericValue": None}, separators=(",", ":"))
        with sqlite3.connect(self.db) as db:
            db.execute("INSERT INTO records VALUES (?,?,?,?,?,?,?)", (SOURCE, DEVICE, "dailyMetric", '{"day":"2026-08-25"}', huge, "2026-08-25", None))
        result = self.api.call_tool("noop_health_summary", {"sourceId": SOURCE, "deviceId": DEVICE, "startDay": "2026-08-25", "endDayExclusive": "2026-08-26"})
        self.assertEqual("too_large_for_mcp", result["records"][0]["dataOmitted"]["reason"])

        with sqlite3.connect(self.db) as db:
            db.execute("INSERT INTO records VALUES (?,?,?,?,?,?,?)", (SOURCE, DEVICE, "dailyMetric", '{"day":"2026-08-26"}', '{"recovery":50}', "2026-08-26", None))
        first = self.api.call_tool("noop_health_summary", {"sourceId": SOURCE, "deviceId": DEVICE, "startDay": "2026-08-24", "endDayExclusive": "2026-08-27", "pageSize": 1})
        with self.assertRaisesRegex(Exception, "Cursor"):
            self.api.call_tool("noop_health_summary", {"sourceId": SOURCE, "deviceId": DEVICE, "startDay": "2026-08-25", "endDayExclusive": "2026-08-27", "cursor": first["nextCursor"]})

    def test_mcp_database_connection_is_query_only(self):
        with self.api._connect() as db:
            with self.assertRaises(sqlite3.OperationalError):
                db.execute("DELETE FROM records")

    def test_timeseries_uses_indexed_selector_timestamp(self):
        with self.api._connect() as db:
            plan = db.execute("""EXPLAIN QUERY PLAN SELECT selector_ts FROM records
                WHERE source_id=? AND device_id=? AND stream=? AND selector_ts>=? AND selector_ts<?
                ORDER BY selector_ts,key_json LIMIT 10""", (SOURCE, DEVICE, "hrSample", 0, 200)).fetchall()
        rendered = " ".join(row[3] for row in plan)
        self.assertIn("records_window_ts", rendered)

    def test_enabling_mcp_backfills_existing_append_timestamps_once(self):
        other_db = str(Path(self.tmp.name) / "legacy.sqlite3")
        receiver = Receiver(other_db, TOKEN)
        with sqlite3.connect(other_db) as db:
            db.execute("INSERT INTO records VALUES (?,?,?,?,?,?,?)", (SOURCE, DEVICE, "hrSample", '{"ts":77}', '{"bpm":55}', None, None))
        api = MCPReadAPI(receiver, self.mcp_token)
        self.assertEqual("pending", api.timeseries_index_status)
        api.run_timeseries_indexer(chunk_size=1)
        with sqlite3.connect(other_db) as db:
            self.assertEqual(77, db.execute("SELECT selector_ts FROM records").fetchone()[0])
            self.assertEqual("complete", db.execute("SELECT value FROM receiver_metadata WHERE key='mcp_ts_index_v1'").fetchone()[0])

    def test_timeseries_backfill_is_chunked_and_resumes_from_persisted_rowid(self):
        other_db = str(Path(self.tmp.name) / "chunks.sqlite3")
        receiver = Receiver(other_db, TOKEN)
        with sqlite3.connect(other_db) as db:
            db.executemany("INSERT INTO records VALUES (?,?,?,?,?,?,?)", [
                (SOURCE, DEVICE, "hrSample", json.dumps({"ts": ts}, separators=(",", ":")), '{"bpm":55}', None, None)
                for ts in range(1, 6)
            ])
        self.assertFalse(receiver.migrate_mcp_timeseries_chunk(2))
        with sqlite3.connect(other_db) as db:
            self.assertEqual(2, db.execute("SELECT COUNT(*) FROM records WHERE selector_ts IS NOT NULL").fetchone()[0])
            self.assertIsNotNone(db.execute("SELECT value FROM receiver_metadata WHERE key='mcp_ts_cursor_v1'").fetchone())
        self.assertFalse(receiver.migrate_mcp_timeseries_chunk(2))
        self.assertFalse(receiver.migrate_mcp_timeseries_chunk(2))
        self.assertTrue(receiver.migrate_mcp_timeseries_chunk(2))
        with sqlite3.connect(other_db) as db:
            self.assertEqual(5, db.execute("SELECT COUNT(*) FROM records WHERE selector_ts IS NOT NULL").fetchone()[0])
            self.assertIsNone(db.execute("SELECT value FROM receiver_metadata WHERE key='mcp_ts_cursor_v1'").fetchone())

    def test_full_during_background_indexing_does_not_break_mcp_or_receiver(self):
        receiver = Receiver(str(Path(self.tmp.name) / "full.sqlite3"), TOKEN)
        api = MCPReadAPI(receiver, self.mcp_token)
        receiver.migrate_mcp_timeseries_chunk = lambda _limit: (_ for _ in ()).throw(sqlite3.OperationalError("database or disk is full"))
        api.run_timeseries_indexer(chunk_size=1)
        self.assertEqual("failed", api.timeseries_index_status)
        self.assertEqual("failed", api.call_tool("noop_server_info", {})["timeseriesIndex"]["status"])
        with self.assertRaisesRegex(Exception, "temporarily unavailable"):
            api.call_tool("noop_timeseries", {"sourceId": SOURCE, "deviceId": DEVICE, "metric": "heart_rate", "startInclusive": 0, "endExclusive": 60})
        self.assertEqual([], api.call_tool("noop_list_sources", {})["sources"])

    def test_large_natural_key_is_omitted_without_blocking_the_view(self):
        huge_key = json.dumps({"sport": "x" * (520 * 1024), "startTs": 5000}, separators=(",", ":"), sort_keys=True)
        with sqlite3.connect(self.db) as db:
            db.execute("INSERT INTO records VALUES (?,?,?,?,?,?,?)", (SOURCE, DEVICE, "workout", huge_key, '{"endTs":6000,"source":"manual"}', None, 5000))
        result = self.api.call_tool("noop_activities", {"sourceId": SOURCE, "deviceId": DEVICE, "startInclusive": 4500, "endExclusive": 7000})
        self.assertEqual("too_large_for_mcp", result["records"][0]["keyOmitted"]["reason"])

    def test_auth_is_separate_and_constant_shape(self):
        self.api.authenticate("Bearer " + self.mcp_token)
        with self.assertRaisesRegex(Exception, "Authorization failed"):
            self.api.authenticate("Bearer " + TOKEN)


class HttpHandlerTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        receiver = Receiver(str(Path(self.tmp.name) / "http.sqlite3"), TOKEN)
        self.server = BoundedThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.server.receiver = receiver
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=2)
        self.tmp.cleanup()

    def request(self, method, path, body=None, headers=None):
        connection = http.client.HTTPConnection("127.0.0.1", self.server.server_port, timeout=2)
        connection.request(method, path, body=body, headers=headers or {})
        response = connection.getresponse()
        payload = response.read()
        connection.close()
        return response.status, response.getheader("Content-Type"), payload

    def test_health_has_only_operational_metadata_and_paths_methods_are_exact(self):
        status, content_type, payload = self.request("GET", "/noop-sync/health")
        self.assertEqual(200, status)
        self.assertEqual("application/json", content_type)
        self.assertNotIn(b"record", payload)
        self.assertEqual(404, self.request("GET", "/noop-sync/health?full=1")[0])
        self.assertEqual(404, self.request("POST", "/noop-sync?x=1", b"", {"Authorization": "Bearer " + TOKEN})[0])
        self.assertEqual(405, self.request("PUT", "/noop-sync", b"")[0])
        self.assertEqual(404, self.request("POST", "/mcp", b"")[0])

    def test_optional_mcp_endpoint_requires_its_own_auth_before_body_and_serves_json_rpc(self):
        mcp_token = "m" * 48
        self.server.receiver.mcp_read = MCPReadAPI(self.server.receiver, mcp_token)
        body = json.dumps({"jsonrpc": "2.0", "id": 7, "method": "initialize", "params": {"protocolVersion": "2025-06-18", "capabilities": {}, "clientInfo": {"name": "test", "version": "1"}}}).encode()
        missing = self.request("POST", "/mcp", b"not-json", {"Content-Type": "application/json"})
        wrong = self.request("POST", "/mcp", b"not-json", {"Authorization": "Bearer " + TOKEN, "Content-Type": "application/json"})
        valid = self.request("POST", "/mcp", body, {"Authorization": "Bearer " + mcp_token, "Content-Type": "application/json"})
        self.assertEqual(401, missing[0])
        self.assertEqual("authorization_required", json.loads(missing[2])["error"]["data"]["code"])
        self.assertEqual(403, wrong[0])
        self.assertEqual(200, valid[0])
        self.assertEqual("noop-sync-read", json.loads(valid[2])["result"]["serverInfo"]["name"])
        rejected_origin = self.request("POST", "/mcp", body, {"Authorization": "Bearer " + mcp_token, "Content-Type": "application/json", "Origin": "https://example.invalid"})
        rejected_version = self.request("POST", "/mcp", body, {"Authorization": "Bearer " + mcp_token, "Content-Type": "application/json", "MCP-Protocol-Version": "2099-01-01"})
        self.assertEqual(403, rejected_origin[0])
        self.assertEqual(400, rejected_version[0])

    def test_authenticated_capabilities_are_exact_bounded_and_never_expand_registry(self):
        self.server.receiver.supported_streams = frozenset({"dailyMetric", "hrSample"})
        missing = self.request("GET", "/noop-sync")
        wrong = self.request("GET", "/noop-sync", headers={"Authorization": "Bearer " + "w" * 32})
        status, content_type, payload = self.request(
            "GET", "/noop-sync", headers={
                "Authorization": "Bearer " + TOKEN,
                "NOOP-Push-Accept-Version": "1.0",
            }
        )

        self.assertEqual(401, missing[0])
        self.assertEqual(403, wrong[0])
        self.assertEqual(200, status)
        self.assertEqual("application/json", content_type)
        self.assertLessEqual(len(payload), 16 * 1024)
        self.assertEqual(
            {
                "type": "capabilities",
                "protocolVersion": "1.0",
                "receiverStateId": self.server.receiver.receiver_state_id,
                "streams": ["hrSample", "dailyMetric"],
            },
            json.loads(payload),
        )
        self.assertEqual(404, self.request(
            "GET", "/noop-sync?capabilities=1", headers={"Authorization": "Bearer " + TOKEN}
        )[0])

    def test_capabilities_require_explicit_version_negotiation_and_advertise_db_continuity(self):
        auth = {"Authorization": "Bearer " + TOKEN}
        missing = self.request("GET", "/noop-sync", headers=auth)
        unsupported = self.request(
            "GET", "/noop-sync", headers={**auth, "NOOP-Push-Accept-Version": "2.0, 1.9"}
        )
        malformed = self.request(
            "GET", "/noop-sync", headers={**auth, "NOOP-Push-Accept-Version": "1.0, latest"}
        )
        selected = self.request(
            "GET", "/noop-sync", headers={**auth, "NOOP-Push-Accept-Version": "1.1, 1.0"}
        )

        self.assertEqual(400, missing[0])
        self.assertEqual("required_header_missing", json.loads(missing[2])["code"])
        self.assertEqual(406, unsupported[0])
        self.assertEqual("protocol_version_not_acceptable", json.loads(unsupported[2])["code"])
        self.assertEqual(400, malformed[0])
        self.assertEqual("invalid_version_header", json.loads(malformed[2])["code"])
        self.assertEqual(200, selected[0])
        capabilities = json.loads(selected[2])
        self.assertEqual("1.0", capabilities["protocolVersion"])
        self.assertEqual(self.server.receiver.receiver_state_id, capabilities["receiverStateId"])

    def test_protocol_errors_have_a_bounded_machine_readable_shape(self):
        status, content_type, payload = self.request("GET", "/missing")
        self.assertEqual(404, status)
        self.assertEqual("application/json", content_type)
        self.assertLessEqual(len(payload), 256)
        self.assertEqual(
            {"type": "error", "protocolVersion": "1.0", "code": "not_found"},
            json.loads(payload),
        )

    def test_http_enforces_content_length_encoding_type_and_app_body_cap(self):
        headers = {"Authorization": "Bearer " + TOKEN, "Content-Type": "application/x-ndjson"}
        self.assertEqual(415, self.request("POST", "/noop-sync", b"x", {**headers, "Content-Encoding": "br"})[0])
        self.assertEqual(415, self.request("POST", "/noop-sync", b"x", {"Authorization": "Bearer " + TOKEN, "Content-Type": "application/json"})[0])
        connection = http.client.HTTPConnection("127.0.0.1", self.server.server_port, timeout=2)
        connection.putrequest("POST", "/noop-sync")
        connection.putheader("Authorization", "Bearer " + TOKEN)
        connection.putheader("Content-Type", "application/x-ndjson")
        connection.putheader("Content-Length", str(MAX_WIRE_BODY_BYTES + 1))
        connection.endheaders()
        response = connection.getresponse()
        response.read()
        self.assertEqual(413, response.status)
        connection.close()

    def test_gzip_and_identity_share_decoded_byte_idempotency(self):
        body = append_body()
        headers = {"Authorization": "Bearer " + TOKEN, "Content-Type": "application/x-ndjson"}
        first = self.request("POST", "/noop-sync", body, headers)
        second = self.request(
            "POST", "/noop-sync", gzip.compress(body), {**headers, "Content-Encoding": "gzip"}
        )
        self.assertEqual(200, first[0])
        self.assertEqual(first[2], second[2])
        with sqlite3.connect(self.server.receiver.db_path) as db:
            self.assertEqual(1, db.execute("SELECT count(*) FROM batches").fetchone()[0])
            self.assertEqual(1, db.execute("SELECT count(*) FROM records").fetchone()[0])

    def test_gzip_rejects_bomb_truncation_trailing_bytes_and_concatenated_members_without_writes(self):
        headers = {
            "Authorization": "Bearer " + TOKEN,
            "Content-Type": "application/x-ndjson",
            "Content-Encoding": "gzip",
        }
        valid = gzip.compress(append_body())
        cases = [
            (gzip.compress(b"x" * (MAX_BODY_BYTES + 1)), 413),
            (valid[:-4], 400),
            (valid + b"trailing", 400),
            (valid + gzip.compress(b"second member"), 400),
        ]
        for encoded, expected in cases:
            with self.subTest(expected=expected, length=len(encoded)):
                self.assertEqual(expected, self.request("POST", "/noop-sync", encoded, headers)[0])
        with sqlite3.connect(self.server.receiver.db_path) as db:
            self.assertEqual(0, db.execute("SELECT count(*) FROM batches").fetchone()[0])
            self.assertEqual(0, db.execute("SELECT count(*) FROM records").fetchone()[0])

    def test_identity_body_over_decoded_limit_is_rejected_without_writes(self):
        connection = http.client.HTTPConnection("127.0.0.1", self.server.server_port, timeout=2)
        connection.putrequest("POST", "/noop-sync")
        connection.putheader("Authorization", "Bearer " + TOKEN)
        connection.putheader("Content-Type", "application/x-ndjson")
        connection.putheader("Content-Length", str(MAX_BODY_BYTES + 1))
        connection.endheaders()  # The limit is enforced before any body read.
        response = connection.getresponse()
        response.read()
        self.assertEqual(413, response.status)
        connection.close()
        with sqlite3.connect(self.server.receiver.db_path) as db:
            self.assertEqual(0, db.execute("SELECT count(*) FROM batches").fetchone()[0])

    def test_wrong_bearer_is_rejected_before_announced_body_is_read(self):
        missing_status, _, _ = self.request(
            "POST",
            "/noop-sync",
            b"not-json\n",
            {"Content-Type": "application/x-ndjson"},
        )
        self.assertEqual(401, missing_status)

        connection = http.client.HTTPConnection("127.0.0.1", self.server.server_port, timeout=0.5)
        connection.putrequest("POST", "/noop-sync")
        connection.putheader("Authorization", "Bearer " + "w" * 32)
        connection.putheader("Content-Type", "application/x-ndjson")
        connection.putheader("Content-Length", "1000")
        connection.endheaders()  # Deliberately send no body.
        started = time.monotonic()
        try:
            response = connection.getresponse()
            response.read()
            self.assertEqual(403, response.status)
            self.assertLess(time.monotonic() - started, 0.5)
        finally:
            connection.close()

    def test_duplicate_security_headers_and_short_read_are_rejected(self):
        connection = http.client.HTTPConnection("127.0.0.1", self.server.server_port, timeout=1)
        connection.putrequest("POST", "/noop-sync")
        connection.putheader("Authorization", "Bearer " + TOKEN)
        connection.putheader("Authorization", "Bearer " + TOKEN)
        connection.putheader("Content-Type", "application/x-ndjson")
        connection.putheader("Content-Length", "0")
        connection.endheaders()
        response = connection.getresponse(); response.read()
        self.assertEqual(400, response.status)
        connection.close()

        body = append_body()
        sock = socket.create_connection(("127.0.0.1", self.server.server_port), timeout=1)
        request = (f"POST /noop-sync HTTP/1.0\r\nAuthorization: Bearer {TOKEN}\r\n"
                   f"Content-Type: application/x-ndjson\r\nContent-Length: {len(body)+20}\r\n\r\n").encode() + body
        sock.sendall(request)
        sock.shutdown(socket.SHUT_WR)
        reply = sock.recv(4096)
        sock.close()
        self.assertIn(b" 400 ", reply.split(b"\r\n", 1)[0])

    def test_server_has_exactly_two_workers_and_socket_timeout(self):
        self.assertEqual(2, self.server.max_workers)
        self.assertLessEqual(self.server.request_timeout, 5)

    def test_wall_clock_deadline_releases_both_slots_from_bytewise_slowloris(self):
        class FastDeadlineHandler(Handler):
            request_deadline = 0.25

        server = BoundedThreadingHTTPServer(("127.0.0.1", 0), FastDeadlineHandler)
        server.receiver = Receiver(str(Path(self.tmp.name) / "deadline.sqlite3"), TOKEN)
        server.request_timeout = 1
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        sockets = [socket.create_connection(("127.0.0.1", server.server_port), timeout=1) for _ in range(2)]
        stop = threading.Event()

        def drip(sock):
            payload = b"GET /noop-sync/health HTTP/1.1\r\nHost: localhost\r\n"
            try:
                for byte in payload:
                    if stop.wait(0.04):
                        return
                    sock.send(bytes([byte]))
            except OSError:
                return

        drips = [threading.Thread(target=drip, args=(sock,), daemon=True) for sock in sockets]
        for drip_thread in drips:
            drip_thread.start()
        try:
            time.sleep(0.45)
            connection = http.client.HTTPConnection("127.0.0.1", server.server_port, timeout=0.5)
            connection.request("GET", "/noop-sync/health")
            response = connection.getresponse(); response.read()
            self.assertEqual(200, response.status)
            connection.close()
        finally:
            stop.set()
            for sock in sockets:
                sock.close()
            server.shutdown(); server.server_close(); thread.join(timeout=1)


if __name__ == "__main__":
    unittest.main()
