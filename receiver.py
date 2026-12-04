"""Untrusted signal inbox. This module never submits or simulates orders."""

import contextlib
import dataclasses
import datetime as dt
import hashlib
import hmac
import http.server
import json
import math
import os
from pathlib import Path
import re
import sqlite3
import threading
import time


EVENTS = (
    "CALL", "PUT", "TP1", "TP2", "TP3", "INVALIDATE_CALL",
    "INVALIDATE_PUT", "REVERSE_CALL", "REVERSE_PUT",
)
FIELDS = frozenset(("source_id", "symbol", "timeframe", "bar_time", "sent_at", "event"))
UTC = dt.timezone.utc
DATE_RE = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]{1,6})?Z", re.ASCII)


class Rejected(Exception):
    def __init__(self, status, code):
        self.status, self.code = status, code


@dataclasses.dataclass(frozen=True)
class Config:
    token: str
    db_path: str = "data/inbox.sqlite3"
    host: str = "0.0.0.0"
    port: int = 8080
    max_body: int = 16384
    max_age: float = 120
    future_tolerance: float = 15
    requests_per_second: float = 10
    burst: int = 20
    busy_timeout_ms: int = 5000
    socket_timeout: float = 5
    max_connections: int = 32

    def __post_init__(self):
        if not isinstance(self.token, str) or not re.fullmatch(r"[A-Za-z0-9_-]{32,256}", self.token):
            raise ValueError("WEBHOOK_TOKEN must be 32-256 URL-safe ASCII characters")
        if not self.db_path or self.db_path == ":memory:":
            raise ValueError("A persistent SQLite file path is required")
        if not 0 <= self.port <= 65535:
            raise ValueError("Invalid port")
        for name in ("max_body", "max_age", "future_tolerance", "requests_per_second", "burst",
                     "busy_timeout_ms", "socket_timeout", "max_connections"):
            value = getattr(self, name)
            if not math.isfinite(value) or value <= 0:
                raise ValueError("Limits must be finite and positive")

    @classmethod
    def from_env(cls):
        return cls(
            token=os.environ.get("WEBHOOK_TOKEN", ""),
            db_path=os.environ.get("WEBHOOK_DB_PATH", "data/inbox.sqlite3"),
            host=os.environ.get("WEBHOOK_HOST", "0.0.0.0"),
            port=int(os.environ.get("WEBHOOK_PORT", "8080")),
            max_age=float(os.environ.get("WEBHOOK_MAX_AGE_SECONDS", "120")),
            future_tolerance=float(os.environ.get("WEBHOOK_FUTURE_TOLERANCE_SECONDS", "15")),
            requests_per_second=float(os.environ.get("WEBHOOK_RATE_PER_SECOND", "10")),
            burst=int(os.environ.get("WEBHOOK_RATE_BURST", "20")),
        )


def utc_date(value):
    if not DATE_RE.fullmatch(value):
        raise Rejected(400, "invalid_timestamp")
    try:
        parsed = dt.datetime.fromisoformat(value[:-1] + "+00:00")
    except ValueError:
        raise Rejected(400, "invalid_timestamp") from None
    return parsed, parsed.isoformat().replace("+00:00", "Z")


def _pairs(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("Duplicate JSON key")
        result[key] = value
    return result


def _constant(_):
    raise ValueError("Non-finite JSON number")


def validate(raw, config, now=None):
    try:
        payload = json.loads(raw.decode("utf-8", errors="strict"), object_pairs_hook=_pairs,
                             parse_constant=_constant)
    except (ValueError, UnicodeError, RecursionError):
        raise Rejected(400, "invalid_json") from None
    if not isinstance(payload, dict) or set(payload) not in (
            FIELDS, FIELDS | {"entry_bar"}, FIELDS | {"index_close", "exchange"}):
        raise Rejected(400, "invalid_fields")
    if any(not isinstance(value, str) or not 1 <= len(value) <= 128 for value in payload.values()):
        raise Rejected(400, "invalid_field_type_or_length")
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,63}", payload["source_id"]):
        raise Rejected(400, "invalid_source_id")
    if not re.fullmatch(r"[A-Za-z]{1,10}(?:[.-][A-Za-z]{1,10}){0,2}", payload["symbol"]):
        raise Rejected(400, "invalid_symbol")
    # Plain ticker only, no exchange prefix. Keep case, so configure alerts consistently.
    if not re.fullmatch(r"(?:[1-9][0-9]{0,5}|(?:[1-9][0-9]{0,3})?[SDWM])", payload["timeframe"]):
        raise Rejected(400, "invalid_timeframe")
    if payload["event"] not in EVENTS:
        raise Rejected(400, "invalid_event")
    sent_at, payload["sent_at"] = utc_date(payload["sent_at"])
    bar, payload["bar_time"] = utc_date(payload["bar_time"])
    if "index_close" in payload and (
            (payload["source_id"], payload["symbol"], payload["timeframe"], payload["exchange"])
            != ("structure-spx-1m", "SPX", "1", "CBOE")
            or payload["event"] not in ("CALL", "PUT", "REVERSE_CALL", "REVERSE_PUT")
            or not re.fullmatch(r"[1-9][0-9]{2,5}(?:\.[0-9]{1,6})?", payload["index_close"])):
        raise Rejected(400, "invalid_spx_index_price_or_source")
    if "entry_bar" in payload:
        entry, payload["entry_bar"] = utc_date(payload["entry_bar"])
        if payload["event"] not in ("TP1", "TP2", "TP3") or entry >= bar:
            raise Rejected(400, "invalid_target_entry_bar")
    age = ((now or dt.datetime.now(UTC)) - sent_at).total_seconds()
    if age > config.max_age:
        raise Rejected(400, "stale_sent_at")
    if age < -config.future_tolerance:
        raise Rejected(400, "future_sent_at")
    return payload


class Inbox:
    def __init__(self, config):
        self.config = config
        Path(config.db_path).parent.mkdir(parents=True, exist_ok=True)
        with contextlib.closing(self.connect()) as db, db:
            db.execute("PRAGMA journal_mode=WAL")
            db.executescript("""
                CREATE TABLE IF NOT EXISTS sources (
                    source_id TEXT PRIMARY KEY, symbol TEXT NOT NULL, timeframe TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS inbox (
                    id INTEGER PRIMARY KEY,
                    source_id TEXT NOT NULL REFERENCES sources(source_id),
                    symbol TEXT NOT NULL, timeframe TEXT NOT NULL,
                    bar_time TEXT NOT NULL, event TEXT NOT NULL,
                    sent_at TEXT NOT NULL, received_at TEXT NOT NULL,
                    payload_json TEXT NOT NULL,
                    UNIQUE(source_id, symbol, timeframe, bar_time, event)
                );
            """)

    def connect(self):
        db = sqlite3.connect(self.config.db_path, timeout=self.config.busy_timeout_ms / 1000)
        db.execute("PRAGMA busy_timeout=%d" % self.config.busy_timeout_ms)
        db.execute("PRAGMA synchronous=FULL")
        db.execute("PRAGMA foreign_keys=ON")
        return db

    def insert(self, payload):
        serialized = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
        key = tuple(payload[name] for name in ("source_id", "symbol", "timeframe", "bar_time", "event"))
        db = self.connect()
        try:
            db.execute("BEGIN IMMEDIATE")
            source = db.execute("SELECT symbol,timeframe FROM sources WHERE source_id=?", (key[0],)).fetchone()
            if source and source != (key[1], key[2]):
                raise Rejected(409, "source_mapping_conflict")
            db.execute("INSERT OR IGNORE INTO sources VALUES (?,?,?)", key[:3])
            existing = db.execute("""SELECT payload_json FROM inbox WHERE
                source_id=? AND symbol=? AND timeframe=? AND bar_time=? AND event=?""", key).fetchone()
            if existing:
                if existing[0] != serialized:
                    raise Rejected(409, "duplicate_payload_conflict")
                db.commit()
                return False
            db.execute("""INSERT INTO inbox
                (source_id,symbol,timeframe,bar_time,event,sent_at,received_at,payload_json)
                VALUES (?,?,?,?,?,?,?,?)""", key + (payload["sent_at"], dt.datetime.now(UTC).isoformat(), serialized))
            db.commit()  # Commit must finish before the HTTP acknowledgment.
            return True
        except BaseException:
            db.rollback()
            raise
        finally:
            db.close()


class RateLimiter:
    """Global per-process bucket: no client identifiers or unbounded address map."""
    def __init__(self, rate, burst):
        self.rate, self.burst, self.tokens = rate, burst, float(burst)
        self.updated = time.monotonic()
        self.lock = threading.Lock()

    def allow(self):
        with self.lock:
            now = time.monotonic()
            self.tokens = min(self.burst, self.tokens + (now - self.updated) * self.rate)
            self.updated = now
            if self.tokens < 1:
                return False
            self.tokens -= 1
            return True


class Server(http.server.ThreadingHTTPServer):
    daemon_threads = True
    request_queue_size = 32

    def __init__(self, config):
        self.config = config
        self.inbox = Inbox(config)
        self.limiter = RateLimiter(config.requests_per_second, config.burst)
        self.slots = threading.BoundedSemaphore(config.max_connections)
        # Compare fixed-size hashes, without ever recording the capability path.
        self.route_hash = hashlib.sha256(("/webhook/" + config.token).encode()).digest()
        super().__init__((config.host, config.port), Handler)

    def get_request(self):
        request, address = super().get_request()
        request.settimeout(self.config.socket_timeout)
        return request, address

    def process_request(self, request, client_address):
        if not self.slots.acquire(blocking=False):
            try:
                request.sendall(b"HTTP/1.0 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
            except OSError:
                pass
            self.shutdown_request(request)
            return
        try:
            super().process_request(request, client_address)
        except BaseException:
            self.slots.release()
            raise

    def process_request_thread(self, request, client_address):
        try:
            super().process_request_thread(request, client_address)
        finally:
            self.slots.release()

    def handle_error(self, request, client_address):
        # Base implementation prints tracebacks. Never emit paths, payloads or auth.
        pass


class Handler(http.server.BaseHTTPRequestHandler):
    server_version = "SignalInbox"
    sys_version = ""

    def log_message(self, *_):
        pass

    def reply(self, status, code):
        self.close_connection = True
        body = json.dumps({"status": code}, separators=(",", ":")).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("Connection", "close")
        if status in (429, 503):
            self.send_header("Retry-After", "1")
        self.end_headers()
        self.wfile.write(body)

    def send_error(self, code, message=None, explain=None):
        self.reply(code, "http_error")

    def do_GET(self):
        self.reply(200, "ok") if self.path == "/health" else self.reply(404, "not_found")

    def do_POST(self):
        try:
            if not self.server.limiter.allow():
                raise Rejected(429, "rate_limited")
            candidate = hashlib.sha256(self.path.encode("utf-8", errors="strict")).digest()
            if not hmac.compare_digest(candidate, self.server.route_hash):
                raise Rejected(404, "not_found")
            if self.headers.get_all("Transfer-Encoding") or self.headers.get_all("Content-Encoding"):
                raise Rejected(400, "unsupported_encoding")
            types = self.headers.get_all("Content-Type", [])
            if len(types) != 1 or not re.fullmatch(
                r'application/json(?:[ \t]*;[ \t]*charset[ \t]*=[ \t]*(?:utf-8|"utf-8"))?',
                types[0].strip(), re.IGNORECASE | re.ASCII,
            ):
                raise Rejected(415, "json_content_type_required")
            lengths = self.headers.get_all("Content-Length", [])
            if not lengths:
                raise Rejected(411, "content_length_required")
            if len(lengths) != 1 or not re.fullmatch(r"[0-9]{1,10}", lengths[0]):
                raise Rejected(400, "invalid_content_length")
            size = int(lengths[0])
            if size > self.server.config.max_body:
                raise Rejected(413, "body_too_large")
            raw = self.rfile.read(size)
            if len(raw) != size:
                raise Rejected(400, "incomplete_body")
            payload = validate(raw, self.server.config)
            created = self.server.inbox.insert(payload)
            self.reply(202 if created else 200, "accepted" if created else "duplicate")
        except Rejected as exc:
            self.reply(exc.status, exc.code)
        except (sqlite3.Error, OSError):
            self.reply(503, "temporarily_unavailable")
        except Exception:
            self.reply(500, "internal_error")


def main():
    os.umask(0o077)
    try:
        config = Config.from_env()
        server = Server(config)
    except (ValueError, OSError, sqlite3.Error):
        raise SystemExit("Startup failed: check token, settings, bind address and writable persistent database.") from None
    print("Signal receiver ready; broker integration disabled.", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
