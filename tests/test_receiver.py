import contextlib
import datetime as dt
import http.client
import io
import json
from pathlib import Path
import sqlite3
import tempfile
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from unittest import mock

from receiver import Config, EVENTS, Inbox, RateLimiter, Rejected, Server, UTC, validate


TOKEN = "test-only-not-a-live-capability-1234567890"
NOW = dt.datetime(2026, 11, 17, 15, 30, tzinfo=UTC)


def signal(**changes):
    result = dict(source_id="choose-user-source", symbol="SPY", timeframe="D",
                  bar_time="2026-11-17T00:00:00Z", sent_at="2026-11-17T15:30:00Z", event="CALL")
    result.update(changes)
    return result


class ReceiverTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.config = Config(TOKEN, str(Path(self.temp.name) / "inbox.sqlite3"), host="127.0.0.1", port=0)

    def tearDown(self):
        self.temp.cleanup()

    def valid(self, payload):
        return validate(json.dumps(payload).encode(), self.config, NOW)

    def reject(self, payload, code=None):
        with self.assertRaises(Rejected) as caught:
            self.valid(payload)
        if code:
            self.assertEqual(caught.exception.code, code)

    def test_startup_token_and_limits_required(self):
        for token in ("", "short", "x" * 31, "x" * 257, " " * 32, "é" * 32):
            with self.subTest(token_length=len(token)), self.assertRaises(ValueError):
                Config(token)
        for kwargs in ({"max_age": 0}, {"requests_per_second": float("nan")}, {"db_path": ":memory:"}):
            with self.assertRaises(ValueError):
                Config(TOKEN, **kwargs)

    def test_exactly_nine_events_and_templates(self):
        files = sorted((Path(__file__).parents[1] / "templates").glob("*.json"))
        self.assertEqual(len(EVENTS), 9)
        self.assertEqual(len(files), 9)
        self.assertEqual({json.loads(p.read_text())["event"] for p in files}, set(EVENTS))
        for file in files:
            template = json.loads(file.read_text())
            self.assertEqual(template["source_id"], "choose-user-source")
            for name, placeholder in (("symbol", "{{ticker}}"), ("timeframe", "{{interval}}"),
                                      ("bar_time", "{{time}}"), ("sent_at", "{{timenow}}")):
                self.assertEqual(template[name], placeholder)
            self.valid(signal(event=template["event"]))

    def test_old_daily_bar_is_not_stale(self):
        self.valid(signal(bar_time="2020-01-01T00:00:00Z"))

    def test_stale_and_future_sent_at_boundaries(self):
        for seconds, accepted in ((-120, True), (-121, False), (15, True), (16, False)):
            payload = signal(sent_at=(NOW + dt.timedelta(seconds=seconds)).isoformat().replace("+00:00", "Z"))
            if accepted:
                self.valid(payload)
            else:
                self.reject(payload)

    def test_missing_extra_and_nonobject_fields(self):
        for name in signal():
            payload = signal()
            del payload[name]
            self.reject(payload, "invalid_fields")
        for payload in (signal(price="25"), [], None, "text", 3):
            self.reject(payload, "invalid_fields")

    def test_optional_target_entry_bar(self):
        entry = "2026-11-16T15:30:00Z"
        self.assertEqual(self.valid(signal(event="TP1", entry_bar=entry))["entry_bar"], entry)
        self.reject(signal(entry_bar=entry), "invalid_target_entry_bar")
        self.reject(signal(event="TP1", entry_bar=signal()["bar_time"]), "invalid_target_entry_bar")
        self.reject(signal(event="TP1", entry_bar="{{time}}"), "invalid_timestamp")

    def test_spx_index_close_requires_exact_chart_and_numeric_price(self):
        payload = signal(source_id="structure-spx-1m", symbol="SPX", timeframe="1", exchange="CBOE", index_close="6000.25")
        self.assertEqual(self.valid(payload)["index_close"], "6000.25")
        for change in ({"exchange": "CBOE_DLY"}, {"symbol": "SPY"}, {"index_close": "{{close}}"},
                       {"event": "TP1"}, {"timeframe": "5"}):
            self.reject(dict(payload, **change), "invalid_spx_index_price_or_source")

    def test_strict_field_types_and_bounds(self):
        for name in signal():
            for value in (None, True, 4, [], {}, "", "x" * 129):
                with self.subTest(field=name, value=value):
                    self.reject(signal(**{name: value}))

    def test_reject_bad_json_unicode_nan_duplicate_keys(self):
        for raw in (b"\xff", b"{", b'{"x":NaN}', b'{"x":Infinity}', b'{"x":1,"x":2}',
                    b'"\\ud800"', b"[" * 1100):
            with self.subTest(raw=raw[:20]), self.assertRaises(Rejected):
                validate(raw, self.config, NOW)
        self.reject(signal(source_id="\ud800"))

    def test_timestamp_format_and_normalization(self):
        for value in ("2026-11-17", "2026-11-17T15:30:00+00:00", "2026-11-17t15:30:00z",
                      "2026-02-30T15:30:00Z", "2026-11-17T15:30:60Z", "2026-11-17T15:30:00.1234567Z"):
            for field in ("sent_at", "bar_time"):
                self.reject(signal(**{field: value}), "invalid_timestamp")
        self.assertEqual(self.valid(signal(sent_at="2026-11-17T15:30:00.000000Z"))["sent_at"],
                         "2026-11-17T15:30:00Z")

    def test_symbol_timeframe_source_and_event_validation(self):
        for symbol in ("SPY", "BRK.B", "BRK-B", "aapl"):
            self.valid(signal(symbol=symbol))
        for symbol in ("NYSE:SPY", "SPY_", "SPY1", "../", "ＳＰＹ"):
            self.reject(signal(symbol=symbol))
        for timeframe in ("1", "60", "D", "1D", "2W", "30S", "M"):
            self.valid(signal(timeframe=timeframe))
        for timeframe in ("0", "01", "1h", "", "1 D"):
            self.reject(signal(timeframe=timeframe))
        self.reject(signal(event="BUY"))
        self.reject(signal(source_id="unsafe source"))

    def test_persistent_restart_dedup_and_payload_conflict(self):
        payload = self.valid(signal())
        self.assertTrue(Inbox(self.config).insert(payload))
        self.assertFalse(Inbox(self.config).insert(payload))
        with self.assertRaises(Rejected) as caught:
            Inbox(self.config).insert(self.valid(signal(sent_at="2026-11-17T15:30:01Z")))
        self.assertEqual(caught.exception.status, 409)
        with sqlite3.connect(self.config.db_path) as db:
            self.assertEqual(db.execute("SELECT COUNT(*) FROM inbox").fetchone()[0], 1)

    def test_key_dimensions_and_source_mapping(self):
        inbox = Inbox(self.config)
        for payload in (signal(), signal(event="TP1"), signal(bar_time="2026-11-16T00:00:00Z"),
                        signal(source_id="other-source")):
            self.assertTrue(inbox.insert(self.valid(payload)))
        for changes in ({"symbol": "QQQ"}, {"timeframe": "5"}):
            with self.assertRaises(Rejected) as caught:
                inbox.insert(self.valid(signal(**changes)))
            self.assertEqual(caught.exception.code, "source_mapping_conflict")

    def test_concurrent_atomic_dedup(self):
        inbox = Inbox(self.config)
        payload = self.valid(signal())
        with ThreadPoolExecutor(max_workers=8) as pool:
            results = list(pool.map(lambda _: inbox.insert(payload), range(16)))
        self.assertEqual(results.count(True), 1)
        self.assertEqual(results.count(False), 15)

    @contextlib.contextmanager
    def running(self):
        server = Server(self.config)
        thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01})
        thread.start()
        try:
            yield server
        finally:
            server.shutdown()
            server.server_close()
            thread.join()

    def request(self, server, method="POST", path=None, body=None, headers=None):
        connection = http.client.HTTPConnection(*server.server_address, timeout=3)
        try:
            connection.request(method, path if path is not None else "/webhook/" + TOKEN,
                               body, headers or {})
            response = connection.getresponse()
            return response.status, json.loads(response.read())
        finally:
            connection.close()

    def live_body(self):
        return json.dumps(signal(sent_at=dt.datetime.now(UTC).isoformat().replace("+00:00", "Z"))).encode()

    def test_http_auth_and_health_no_sensitive_logs(self):
        output = io.StringIO()
        with contextlib.redirect_stderr(output), contextlib.redirect_stdout(output), self.running() as server:
            for path in ("/webhook/wrong", "/webhook/" + TOKEN + "?x=y", "/webhook/" + TOKEN + "/"):
                self.assertEqual(self.request(server, path=path)[0], 404)
            status, health = self.request(server, "GET", "/health")
            self.assertEqual((status, health), (200, {"status": "ok"}))
            self.assertEqual(self.request(server, "GET", "/other")[0], 404)
        self.assertEqual(output.getvalue(), "")

    def test_http_commit_before_ack_and_restart_dedup(self):
        body = self.live_body()
        for expected in (202, 200):
            with self.running() as server:
                self.assertEqual(self.request(server, body=body, headers={"Content-Type": "application/json"})[0], expected)
                with sqlite3.connect(self.config.db_path) as db:
                    self.assertEqual(db.execute("SELECT COUNT(*) FROM inbox").fetchone()[0], 1)

    def test_http_content_type_size_and_encoding(self):
        with self.running() as server:
            body = self.live_body()
            for content_type in ("text/plain", "application/json; charset=latin-1", ""):
                self.assertEqual(self.request(server, body=body, headers={"Content-Type": content_type})[0], 415)
            self.assertEqual(self.request(server, body=b"x" * 16385, headers={"Content-Type": "application/json"})[0], 413)
            for header in ("Transfer-Encoding", "Content-Encoding"):
                self.assertEqual(self.request(server, body=body, headers={"Content-Type": "application/json", header: "gzip"})[0], 400)
            self.assertEqual(self.request(server, body=b"\xff", headers={"Content-Type": "application/json"})[0], 400)
            self.assertEqual(self.request(server, body=body, headers={"Content-Type": "application/json; charset=utf-8"})[0], 202)
            self.assertEqual(self.request(server, body=body, headers={"Content-Type": 'Application/JSON; Charset="UTF-8"'})[0], 200)

    def test_http_rate_limit_and_database_failure_not_acked(self):
        with self.running() as server:
            body = self.live_body()
            with mock.patch.object(server.inbox, "insert", side_effect=sqlite3.OperationalError("private details")):
                self.assertEqual(self.request(server, body=body, headers={"Content-Type": "application/json"})[0], 503)
            server.limiter = RateLimiter(0.001, 1)
            self.assertTrue(server.limiter.allow())
            self.assertEqual(self.request(server, body=body, headers={"Content-Type": "application/json"})[0], 429)
        with sqlite3.connect(self.config.db_path) as db:
            self.assertEqual(db.execute("SELECT COUNT(*) FROM inbox").fetchone()[0], 0)

    def test_sqlite_busy_timeout_and_synchronous_full(self):
        inbox = Inbox(self.config)
        db = inbox.connect()
        try:
            self.assertEqual(db.execute("PRAGMA busy_timeout").fetchone()[0], 5000)
            self.assertEqual(db.execute("PRAGMA synchronous").fetchone()[0], 2)
            self.assertEqual(db.execute("PRAGMA journal_mode").fetchone()[0], "wal")
        finally:
            db.close()

    def test_http_missing_and_ambiguous_framing(self):
        with self.running() as server:
            cases = (
                ([("Content-Type", "application/json")], 411),
                ([("Content-Type", "application/json"), ("Content-Length", "0"), ("Content-Length", "0")], 400),
                ([("Content-Type", "application/json"), ("Content-Length", "-1")], 400),
                ([("Content-Type", "application/json"), ("Content-Type", "application/json"), ("Content-Length", "0")], 415),
            )
            for headers, expected in cases:
                connection = http.client.HTTPConnection(*server.server_address, timeout=3)
                try:
                    connection.putrequest("POST", "/webhook/" + TOKEN)
                    for name, value in headers:
                        connection.putheader(name, value)
                    connection.endheaders()
                    response = connection.getresponse()
                    self.assertEqual(response.status, expected)
                    response.read()
                finally:
                    connection.close()

    def test_http_freshness_uses_sent_at_not_bar_time(self):
        with self.running() as server:
            for offset, expected in ((-180, 400), (60, 400), (0, 202)):
                stamp = (dt.datetime.now(UTC) + dt.timedelta(seconds=offset)).isoformat().replace("+00:00", "Z")
                body = json.dumps(signal(sent_at=stamp, bar_time="2020-01-01T00:00:00Z")).encode()
                self.assertEqual(self.request(server, body=body, headers={"Content-Type": "application/json"})[0], expected)

    def test_http_duplicate_conflict_and_canonical_retry(self):
        with self.running() as server:
            payload = json.loads(self.live_body())
            headers = {"Content-Type": "application/json"}
            self.assertEqual(self.request(server, body=json.dumps(payload), headers=headers)[0], 202)
            self.assertEqual(self.request(server, body=json.dumps(payload, sort_keys=True, indent=2), headers=headers)[0], 200)
            payload["sent_at"] = (dt.datetime.now(UTC) + dt.timedelta(seconds=1)).isoformat().replace("+00:00", "Z")
            status, response = self.request(server, body=json.dumps(payload), headers=headers)
            self.assertEqual((status, response["status"]), (409, "duplicate_payload_conflict"))


if __name__ == "__main__":
    unittest.main()
