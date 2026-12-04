"""Single-worker IWM 0DTE paper trader. No order is inferred from webhook ACKs.

Use a dedicated, otherwise idle paper account. REST account/order/position reads
are not an atomic snapshot and cannot prove provenance of a same-symbol manual
trade that happens to leave the same quantity. Never trade alongside this worker.
If an intent is unresolved, retain the database, disable automation, and inspect
the paper account and paper_orders journal before any manual intervention. A
lookup 404 is NOT evidence that it is safe to retry a POST or erase an intent.
Market exits, cutoff timers and paper fills do not guarantee liquidation or
prevent expiration/exercise. /health in the receiver does not certify trading.
Untagged TPs are disabled for reversals and any subsequent entry attempt in the
same ET session. Later-bar direction-specific risk still applies conservatively;
without a play ID, even it cannot prove which play the sender intended.
"""

import contextlib
import datetime as dt
from decimal import Decimal, InvalidOperation
import http.client
import json
import os
import re
import sqlite3
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from zoneinfo import ZoneInfo


UTC = dt.timezone.utc
ET = ZoneInfo("America/New_York")
PACIFIC = ZoneInfo("America/Los_Angeles")
PAPER = "https://paper-api.alpaca.markets"
DATA = "https://data.alpaca.markets"
STREAM = ("structure-iwm-1m", "IWM", "1")
OPTION_PROFILES = frozenset({"IWM", "SPY", "TSLA", "NVDA", "SPCX", "SPX"})
SPX_CLOSE_TTL = 30
ENTRY_GUARD = dt.timedelta(minutes=90)
ENTRY_START = dt.time(6, 30)
ENTRY_END = dt.time(9, 30)
FLATTEN_GUARD = dt.timedelta(minutes=75)
ENTRY_TTL = dt.timedelta(seconds=20)
QUOTE_TTL = 15
SIGNAL_TTL = 120
TP_CUMULATIVE = {"TP1": 2, "TP2": 3}
PLAY_BOUNDARY_EVENTS = {"CALL", "PUT", "INVALIDATE_CALL", "INVALIDATE_PUT", "REVERSE_CALL", "REVERSE_PUT"}
MAX_SPREAD = Decimal("0.10")
STRIKE_BAND = Decimal("5")
FALLBACK_MIN_ASK = Decimal("0.15")
FALLBACK_MAX_ASK = Decimal("0.40")
ENTRY_LIMIT_OFFSET = Decimal("0.01")
STOP_RETAINED_PREMIUM = Decimal("0.80")
POLL_SECONDS = 3
MAX_BATCH = 500
API_TIMEOUT = 4
MAX_RESPONSE = 2 * 1024 * 1024
TERMINAL = {"filled", "canceled", "expired", "rejected"}
WORKING = {"new", "accepted", "pending_new", "partially_filled", "pending_cancel",
           "accepted_for_bidding", "held", "done_for_day", "stopped", "suspended",
           "calculated"}
EVENTS = {"CALL", "PUT", "TP1", "TP2", "TP3", "INVALIDATE_CALL", "INVALIDATE_PUT",
          "REVERSE_CALL", "REVERSE_PUT"}


class Blocked(Exception):
    """Only fixed, non-secret diagnostic codes belong in these exceptions."""


def utcnow():
    return dt.datetime.now(UTC)


def stamp(value):
    if not isinstance(value, str) or not re.fullmatch(
        r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d{1,9})?(?:Z|[+-]\d\d:\d\d)", value,
    ):
        raise Blocked("invalid_timestamp")
    try:
        return dt.datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(UTC)
    except (ValueError, OverflowError):
        raise Blocked("invalid_timestamp") from None


def decimal(value):
    if isinstance(value, bool) or not isinstance(value, (int, float, Decimal, str)):
        raise Blocked("invalid_number")
    try:
        result = Decimal(str(value))
    except InvalidOperation:
        raise Blocked("invalid_number") from None
    if not result.is_finite() or result.copy_abs() > 10**12:
        raise Blocked("invalid_number")
    return result


def integer(value):
    result = decimal(value)
    if result != result.to_integral_value() or result < 0:
        raise Blocked("invalid_quantity")
    return int(result)


def object_id(value):
    if not isinstance(value, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", value):
        raise Blocked("invalid_broker_id")
    return value


def enabled(env=None):
    return (os.environ if env is None else env).get("PAPER_ENGINE_ENABLED") in ("true", "1")


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def bad_constant(_):
    raise ValueError("nonfinite JSON")


class AlpacaPaper:
    def __init__(self, key, secret, feed="indicative", underlying="IWM", spx_cap=None):
        if not all(isinstance(v, str) and re.fullmatch(r"[!-~]{1,256}", v)
                   for v in (key, secret)):
            raise Blocked("missing_or_invalid_paper_credentials")
        if feed not in ("indicative", "opra"):
            raise Blocked("invalid_options_feed")
        if underlying not in OPTION_PROFILES:
            raise Blocked("unsupported_paper_option_profile")
        self.underlying = underlying
        self.spx_cap = None
        if underlying == "SPX":
            if feed != "opra":
                raise Blocked("spx_requires_opra_feed")
            try:
                self.spx_cap = decimal(spx_cap)
            except Blocked:
                raise Blocked("spx_requires_max_ask") from None
            if self.spx_cap <= 0:
                raise Blocked("spx_requires_max_ask")
        self.headers = {"APCA-API-KEY-ID": key, "APCA-API-SECRET-KEY": secret,
                        "Accept": "application/json"}
        self.feed = feed
        self.opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), NoRedirect())

    @classmethod
    def from_env(cls):
        return cls(os.environ.get("APCA_API_KEY_ID", ""), os.environ.get("APCA_API_SECRET_KEY", ""),
                   os.environ.get("ALPACA_OPTIONS_FEED", "indicative"),
                   os.environ.get("PAPER_OPTION_PROFILE", "IWM"), os.environ.get("PAPER_SPX_MAX_ASK"))

    def _request(self, route, params=None, *, method="GET", payload=None, quotes=False, missing=False):
        for attempt in range(2):
            try:
                return self._request_once(route, params, method=method, payload=payload,
                                          quotes=quotes, missing=missing)
            except Blocked as exc:
                retry = method == "GET" and attempt == 0 and str(exc) in {
                    "broker_transport_or_json", "broker_read_deadline", "broker_http_500",
                    "broker_http_502", "broker_http_503", "broker_http_504",
                }
                # Route only: never log order IDs, query parameters, or credentials.
                safe_route = "/v2/orders/{id}" if route.startswith("/v2/orders/") else route
                print(json.dumps({"broker_method": method, "broker_route": safe_route,
                                  "broker_error": str(exc), "retrying": retry}), flush=True)
                if not retry:
                    raise

    def _request_once(self, route, params=None, *, method="GET", payload=None, quotes=False, missing=False):
        params = "?" + urllib.parse.urlencode(params) if params else ""
        headers = self.headers.copy()
        body = None
        if payload is not None:
            body = json.dumps(payload, separators=(",", ":")).encode("ascii")
            headers["Content-Type"] = "application/json"
        req = urllib.request.Request((DATA if quotes else PAPER) + route + params,
                                     data=body, headers=headers, method=method)
        deadline = time.monotonic() + API_TIMEOUT
        try:
            with self.opener.open(req, timeout=API_TIMEOUT) as response:
                if method == "DELETE":
                    return None  # Cancellation only confirmed by subsequent order GET.
                raw = bytearray()
                while True:
                    if time.monotonic() > deadline:
                        raise Blocked("broker_read_deadline")
                    chunk = response.read1(65536)
                    if not chunk:
                        break
                    raw.extend(chunk)
                    if len(raw) > MAX_RESPONSE:
                        raise Blocked("broker_response_too_large")
                return json.loads(raw, parse_float=Decimal, parse_constant=bad_constant)
        except urllib.error.HTTPError as exc:
            code = exc.code
            exc.close()
            if code == 404 and missing:
                return None
            raise Blocked("broker_http_%d" % code) from None
        except (OSError, http.client.HTTPException, ValueError, RecursionError):
            raise Blocked("broker_transport_or_json") from None

    def account(self):
        return self._request("/v2/account")

    def clock(self):
        return self._request("/v2/clock")

    def positions(self):
        return self._request("/v2/positions")

    def open_orders(self):
        return self._request("/v2/orders", {"status": "open", "limit": 500})

    def order(self, client_id):
        return self._request("/v2/orders:by_client_order_id", {"client_order_id": object_id(client_id)},
                             missing=True)

    def submit(self, payload):
        return self._request("/v2/orders", method="POST", payload=payload)

    def cancel(self, broker_id):
        self._request("/v2/orders/" + object_id(broker_id), method="DELETE")

    def contracts(self, session, right):
        params = {"underlying_symbols": self.underlying, "expiration_date": session,
                  "type": right.lower(), "status": "active", "limit": 100}
        if self.underlying == "SPX":
            params["root_symbol"] = "SPXW"
        seen = set()
        for _ in range(10):
            page = self._request("/v2/options/contracts", params)
            if not isinstance(page, dict) or not isinstance(page.get("option_contracts"), list):
                raise Blocked("invalid_contract_page")
            yield from page["option_contracts"]
            token = page.get("next_page_token")
            if token is None or token == "":
                token = page.get("page_token")
            if token is None or token == "":
                return
            if not isinstance(token, str) or len(token) > 2048 or token in seen:
                raise Blocked("invalid_contract_pagination")
            seen.add(token)
            params["page_token"] = token
        raise Blocked("too_many_contract_pages")

    def quotes(self, symbols):
        if not 1 <= len(symbols) <= 100:
            raise Blocked("invalid_quote_batch")
        result = self._request("/v1beta1/options/quotes/latest",
                               {"symbols": ",".join(symbols), "feed": self.feed}, quotes=True)
        if not isinstance(result, dict) or not isinstance(result.get("quotes"), dict):
            raise Blocked("invalid_quote_response")
        return result["quotes"]

    def underlying_quote(self):
        if self.underlying == "SPX":
            raise Blocked("spx_requires_index_alert_reference")
        result = self._request("/v2/stocks/quotes/latest", {"symbols": self.underlying}, quotes=True)
        if not isinstance(result, dict) or not isinstance(result.get("quotes"), dict):
            raise Blocked("invalid_underlying_quote_response")
        return result["quotes"].get(self.underlying)

    def volumes(self, symbols, session, now):
        opening = dt.datetime.combine(dt.date.fromisoformat(session), dt.time(9, 30), tzinfo=ET)
        # Historical entitlement on the basic plan excludes recent data. Use
        # a buffer on basic and sum only completed one-minute buckets.
        through = (now - dt.timedelta(minutes=16 if self.feed == "indicative" else 0))
        end = through.replace(second=0, microsecond=0) - dt.timedelta(seconds=1)
        if end < opening:
            return {}
        if not 1 <= len(symbols) <= 100:
            raise Blocked("invalid_volume_batch")
        params = {"symbols": ",".join(symbols), "timeframe": "1Min", "limit": 1000,
                  "start": opening.isoformat(), "end": end.isoformat()}
        allowed, tokens, seen, totals = set(symbols), set(), set(), {}
        for _ in range(16):
            page = self._request("/v1beta1/options/bars", params, quotes=True)
            if not isinstance(page, dict) or not isinstance(page.get("bars"), dict):
                raise Blocked("invalid_option_volume_response")
            for symbol, bars in page["bars"].items():
                if symbol not in allowed or not isinstance(bars, list):
                    raise Blocked("invalid_option_volume_symbol")
                for bar in bars:
                    if not isinstance(bar, dict):
                        raise Blocked("invalid_option_volume_bar")
                    when = stamp(bar.get("t"))
                    key = (symbol, when)
                    if not opening <= when <= end or key in seen:
                        raise Blocked("invalid_or_duplicate_option_volume_bar")
                    seen.add(key)
                    totals[symbol] = totals.get(symbol, 0) + integer(bar.get("v"))
            token = page.get("next_page_token")
            if token in (None, ""):
                return totals
            if not isinstance(token, str) or len(token) > 2048 or token in tokens:
                raise Blocked("invalid_option_volume_pagination")
            tokens.add(token)
            params["page_token"] = token
        raise Blocked("too_many_option_volume_pages")


def account_state(account):
    if (not isinstance(account, dict) or not isinstance(account.get("status"), str)
            or any(type(account.get(flag)) is not bool for flag in
                   ("account_blocked", "trading_blocked", "trade_suspended_by_user"))):
        raise Blocked("invalid_account_response")
    return (object_id(account.get("id")), account["status"] == "ACTIVE" and not any(
        account[flag] for flag in ("account_blocked", "trading_blocked", "trade_suspended_by_user")))


def entry_window(now, close):
    return ENTRY_START <= now.astimezone(PACIFIC).time() < ENTRY_END and close - now > ENTRY_GUARD


def clock_state(clock, now):
    if not isinstance(clock, dict) or type(clock.get("is_open")) is not bool:
        raise Blocked("invalid_clock_response")
    current, close = stamp(clock.get("timestamp")), stamp(clock.get("next_close"))
    if abs((now - current).total_seconds()) > 8 or close <= current:
        raise Blocked("invalid_or_stale_clock")
    session = current.astimezone(ET).date()
    if clock["is_open"] and close.astimezone(ET).date() != session:
        raise Blocked("inconsistent_regular_close")
    return clock["is_open"], session.isoformat(), close


def contract_symbols(contracts, session, right, underlying="IWM"):
    expiration = dt.date.fromisoformat(session).strftime("%y%m%d")
    root = "SPXW" if underlying == "SPX" else underlying
    pattern = re.compile(re.escape(root) + expiration + right[0] + r"[0-9]{8}")
    symbols = set()
    for row in contracts:
        if not isinstance(row, dict):
            raise Blocked("invalid_contract_row")
        symbol = row.get("symbol")
        try:
            if (isinstance(symbol, str) and pattern.fullmatch(symbol) and
                    row.get("underlying_symbol") == underlying and row.get("root_symbol", underlying) == root
                    and row.get("expiration_date") == session and row.get("type") == right.lower()
                    and row.get("status") == "active" and row.get("tradable") is True
                    and not row.get("deliverables") and integer(row.get("size")) == 100
                    and (underlying != "SPX" or row.get("style") == "european")):
                symbols.add(symbol)
        except Blocked:
            continue  # Missing/invalid multiplier is not a standard contract.
    return sorted(symbols)


def quote_rank(symbol, quote, now):
    if not isinstance(quote, dict):
        return None
    try:
        bid, ask = decimal(quote.get("bp")), decimal(quote.get("ap"))
        bid_size, ask_size = integer(quote.get("bs")), integer(quote.get("as"))
        age = (now - stamp(quote.get("t"))).total_seconds()
    except Blocked:
        return None
    spread = ask - bid
    if (-2 <= age <= QUOTE_TTL and ask > 0
            and ask * 100 == (ask * 100).to_integral_value() and bid > 0
            and bid_size > 0 and ask_size > 0 and 0 <= spread <= MAX_SPREAD):
        return (spread, -min(bid_size, ask_size), -(bid_size + ask_size), symbol), ask
    return None


def underlying_mid(quote, now):
    if not isinstance(quote, dict):
        return None
    try:
        bid, ask = decimal(quote.get("bp")), decimal(quote.get("ap"))
        age = (now - stamp(quote.get("t"))).total_seconds()
        if 0 < bid <= ask and -2 <= age <= QUOTE_TTL:
            return (bid + ask) / 2
    except Blocked:
        pass
    return None


def strike_distance(symbol, right, spot):
    strike = Decimal(symbol[-8:]) / 1000
    return strike - spot if right == "CALL" else spot - strike


def strike_in_band(symbol, right, spot):
    return 0 <= strike_distance(symbol, right, spot) <= STRIKE_BAND


def spx_reference(signal, now):
    if not signal or signal.get("exchange") != "CBOE":
        return None
    try:
        price = decimal(signal.get("index_close"))
        close_time = stamp(signal["bar_time"]) + dt.timedelta(minutes=1)
        sent = stamp(signal["sent_at"])
        if (100 <= price < 1000000 and close_time <= sent
                and 0 <= (now - close_time).total_seconds() <= SPX_CLOSE_TTL):
            return price
    except (Blocked, KeyError):
        pass
    return None


def choose_contract(broker, session, right, now, signal=None):
    is_spx = getattr(broker, "underlying", "IWM") == "SPX"
    if is_spx and spx_reference(signal, now()) is None:
        return None
    symbols = contract_symbols(broker.contracts(session, right), session, right,
                               getattr(broker, "underlying", "IWM"))
    spot = spx_reference(signal, now()) if is_spx else underlying_mid(broker.underlying_quote(), now())
    if spot is None:
        return None
    symbols = [s for s in symbols if strike_in_band(s, right, spot)]
    quotes, volumes = {}, {}
    volume_as_of = now()
    try:
        for i in range(0, len(symbols), 100):
            volumes.update(broker.volumes(symbols[i:i + 100], session, volume_as_of))
    except Blocked as exc:
        if str(exc) != "broker_http_403":
            raise  # Don't use a partial ranking or mask transport/data failures.
        volumes.clear()
    ranked = [s for s in symbols if volumes.get(s, 0) > 0]
    fallback = not ranked
    if not fallback:
        symbols = ranked
    for i in range(0, len(symbols), 100):
        quotes.update(broker.quotes(symbols[i:i + 100]))
    when = now()
    choices = []
    for symbol in symbols:
        quote = quotes.get(symbol)
        candidate = quote_rank(symbol, quote, when)
        if candidate is None:
            continue
        rank, ask = candidate
        if is_spx and (ask > broker.spx_cap or ask % (Decimal("0.05") if ask < 3 else Decimal("0.10"))):
            continue
        if fallback and not FALLBACK_MIN_ASK <= ask <= FALLBACK_MAX_ASK:
            continue
        priority = strike_distance(symbol, right, spot) if fallback else -volumes[symbol]
        choices.append(((priority, rank), symbol, ask, quote))
    if choices:
        _, symbol, ask, quote = min(choices, key=lambda choice: choice[0])
        limit = ask if is_spx else ask + ENTRY_LIMIT_OFFSET
        if fallback:
            limit = min(limit, FALLBACK_MAX_ASK)
        return symbol, ask, quote, limit
    return None


def order_state(raw, intent):
    if not isinstance(raw, dict):
        raise Blocked("invalid_order_response")
    side = "buy" if intent["kind"] == "entry" else "sell"
    typ = "limit" if side == "buy" else "market"
    position_intent = "buy_to_open" if side == "buy" else "sell_to_close"
    broker_id = object_id(raw.get("id"))
    status = raw.get("status")
    if (raw.get("client_order_id") != intent["client_id"] or raw.get("symbol") != intent["symbol"]
            or raw.get("side") != side or raw.get("type") != typ or raw.get("time_in_force") != "day"
            or raw.get("position_intent") not in (None, position_intent)
            or integer(raw.get("qty")) != intent["qty"]
            or intent["broker_id"] not in (None, broker_id) or raw.get("replaced_by")
            or not isinstance(status, str) or status not in TERMINAL | WORKING
            or (side == "buy" and decimal(raw.get("limit_price")) != Decimal(intent["limit"]))):
        raise Blocked("broker_order_identity_or_status_mismatch")
    filled = integer(raw.get("filled_qty"))
    if (not intent["filled"] <= filled <= intent["qty"]
            or (status == "filled") != (filled == intent["qty"])):
        raise Blocked("inconsistent_broker_fill")
    return broker_id, status, filled


def check_exposure(broker, play=None, pending=None):
    orders = broker.open_orders()
    if not isinstance(orders, list):
        raise Blocked("invalid_open_orders")
    ids = []
    for row in orders:
        if not isinstance(row, dict):
            raise Blocked("invalid_open_order")
        ids.append(object_id(row.get("id")))
        if pending is not None:
            candidate_id, status, filled = order_state(row, pending)
            if status in TERMINAL or filled != pending["filled"] or candidate_id != pending["broker_id"]:
                raise Blocked("open_order_changed_during_snapshot")
    if ids != ([pending["broker_id"]] if pending else []):
        raise Blocked("external_or_unreconciled_open_orders")

    positions = broker.positions()
    if not isinstance(positions, list):
        raise Blocked("invalid_positions")
    owned = play["bought"] - play["sold"] if play else 0
    if not owned and not positions:
        return
    if (not owned or len(positions) != 1 or not isinstance(positions[0], dict)
            or positions[0].get("symbol") != play["symbol"]
            or positions[0].get("side") != "long" or integer(positions[0].get("qty")) != owned):
        raise Blocked("external_or_unreconciled_positions")
    return positions[0]


def preflight(broker, now=utcnow):
    """Read-only; requires an empty account and never initializes the journal."""
    if not account_state(broker.account())[1]:
        raise Blocked("paper_account_not_ready")
    clock = broker.clock()
    clock_state(clock, now())
    check_exposure(broker)


class PaperEngine:
    def __init__(self, db_path, broker, now=utcnow, stopping=lambda: False):
        self.path, self.broker, self.now, self.stopping = db_path, broker, now, stopping
        self.profile = getattr(broker, "underlying", "IWM")
        if self.profile not in OPTION_PROFILES:
            raise Blocked("unsupported_paper_option_profile")
        self.stream = (f"structure-{self.profile.lower()}-1m", self.profile, "1")
        with contextlib.closing(self.connect()) as db:
            db.executescript("""
                CREATE TABLE IF NOT EXISTS paper_state (
                    singleton INTEGER PRIMARY KEY CHECK(singleton=1), snapshot TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS paper_orders (
                    client_order_id TEXT PRIMARY KEY, details TEXT NOT NULL
                );
            """)
            db.execute("BEGIN IMMEDIATE")
            row = db.execute("SELECT snapshot FROM paper_state WHERE singleton=1").fetchone()
            if row is None:
                cursor = db.execute("SELECT COALESCE(MAX(id), 0) FROM inbox").fetchone()[0]
                state = dict(profile=self.profile, cursor=cursor, account=None, watermark=None, play=None, risk=None,
                              reverse=None, pending=None, last_entry_session=None, manual=False)
                db.execute("INSERT INTO paper_state VALUES (1, ?)", (json.dumps(state),))
            elif json.loads(row[0]).get("profile", "IWM") != self.profile:
                raise Blocked("paper_profile_changed_use_separate_disk")
            db.commit()

    def connect(self):
        db = sqlite3.connect(self.path, timeout=5)
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA synchronous=FULL")
        return db

    def load(self):
        with contextlib.closing(self.connect()) as db:
            return json.loads(db.execute("SELECT snapshot FROM paper_state WHERE singleton=1").fetchone()[0])

    def save(self, state, order=None, *, new=False, valid=None, flat_entry=None):
        with contextlib.closing(self.connect()) as db, db:
            if new and order["kind"] != "flatten":
                # Serialize with receiver insertions up to the durable intent
                # boundary (not through the HTTP call). Let new risk rows take
                # priority over optional buys or profit sells on the next tick.
                db.execute("BEGIN IMMEDIATE")
                queued = db.execute("""SELECT event,bar_time,sent_at,received_at FROM inbox
                    WHERE id>? AND source_id=? AND symbol=? AND timeframe=? AND event!='TP3' LIMIT 2""",
                                    (state["cursor"], *self.stream)).fetchall()
                if queued:
                    # A matching reversal can arrive while an already-flat entry
                    # is selecting a contract. All other new rows retain veto power.
                    if (flat_entry is None or len(queued) != 1
                            or not self.fresh(queued[0], self.now())
                            or queued[0]["event"] != "REVERSE_" + flat_entry["event"]
                            or stamp(queued[0]["bar_time"]) != stamp(flat_entry["bar_time"])):
                        return False
                if valid is not None and not valid():
                    return False
            if order is not None:
                if new:
                    db.execute("INSERT INTO paper_orders VALUES (?, ?)",
                               (order["client_id"], json.dumps(order)))
                else:
                    changed = db.execute("UPDATE paper_orders SET details=? WHERE client_order_id=?",
                                         (json.dumps(order), order["client_id"])).rowcount
                    if changed != 1:
                        raise Blocked("missing_order_journal")
            db.execute("UPDATE paper_state SET snapshot=? WHERE singleton=1", (json.dumps(state),))
        return True

    def read_signals(self, state, now):
        with contextlib.closing(self.connect()) as db, db:
            db.execute("BEGIN")
            rows = db.execute("""SELECT id,event,bar_time,sent_at,received_at,payload_json FROM inbox
                WHERE id>? AND source_id=? AND symbol=? AND timeframe=? ORDER BY id LIMIT ?""",
                              (state["cursor"], *self.stream, MAX_BATCH + 1)).fetchall()
            if len(rows) > MAX_BATCH:
                state["cursor"] = db.execute("SELECT MAX(id) FROM inbox").fetchone()[0]
                return [], True
        if rows:
            state["cursor"] = rows[-1]["id"]
        signals = []
        for row in rows:
            signal = dict(row)
            payload = json.loads(signal.pop("payload_json"))
            signal["entry_bar"] = payload.get("entry_bar")
            signal["index_close"] = payload.get("index_close")
            signal["exchange"] = payload.get("exchange")
            if signal["event"] == "TP3":
                self.decision("tp3_ignored", signal)
                continue
            if signal["event"] in EVENTS and self.fresh(signal, now):
                signals.append((stamp(signal["bar_time"]), signal))
            else:
                self.decision("signal_stale_or_invalid", signal)
        return signals, False

    @staticmethod
    def decision(reason, signal=None):
        # Only validated stream metadata; never copy request bodies or credentials.
        meta = {k: signal[k] for k in ("id", "event", "bar_time", "matched_entry_bar", "contract",
                                       "stop_bid", "stop_threshold", "stop_entry_avg")
                if k in signal} if signal else {}
        print(json.dumps(dict(meta, paper_decision=reason)), flush=True)

    @staticmethod
    def fresh(signal, now):
        try:
            bar, sent, received = (stamp(signal[k]) for k in ("bar_time", "sent_at", "received_at"))
        except Blocked:
            return False
        return (all(-5 <= (now - value).total_seconds() <= SIGNAL_TTL for value in (sent, received))
                and -5 <= (now - bar).total_seconds() <= SIGNAL_TTL + 60
                and bar <= sent + dt.timedelta(seconds=5))

    @staticmethod
    def set_risk(state, signal=None):
        state["reverse"] = None
        if state["play"] is not None:
            state["play"]["deferred_tp"] = None
            state["risk"] = {"reverse": signal}

    @staticmethod
    def is_companion(bar, signal, reversal):
        return (bar == stamp(reversal["bar_time"])
                and signal["event"] == reversal["event"].removeprefix("REVERSE_"))

    def signals(self, state, now, ready, recently_settled, flat_window):
        """Consume a batch once. Risk wins over fresh entries and profit targets."""
        signals, overflow = self.read_signals(state, now)
        if overflow:
            # Lost ordering certainty: skip the backlog and seek flat, never flip.
            state.pop("flat_reversal_companion", None)
            state.pop("flat_entry_companion", None)
            self.set_risk(state)
            return None, None
        prior = stamp(state["watermark"]) if state["watermark"] else None
        play = state["play"]
        if play is not None:
            entry_bar = stamp(play["entry_bar"])
            # Even a late, still-fresh boundary older than the watermark can
            # invalidate inference about future untagged targets.
            companions = {play["right"], "REVERSE_" + play["right"]}
            if any(bar.astimezone(ET).date().isoformat() == play["session"]
                   and s["event"] in PLAY_BOUNDARY_EVENTS
                   and (bar > entry_bar or (bar == entry_bar and s["event"] not in companions))
                   for bar, s in signals):
                play["untagged_tp_ambiguous"] = True
        for bar, signal in signals:
            if prior and bar < prior:
                self.decision("signal_older_than_watermark", signal)
        signals = [(bar, s) for bar, s in signals if prior is None or bar >= prior]
        latest = max((bar for bar, _ in signals), default=prior)
        prior_events = set(state.get("watermark_events", ()))
        if signals:
            state["watermark"] = latest.isoformat()
            current_events = {s["event"] for bar, s in signals if bar == latest}
            state["watermark_events"] = sorted(current_events | (prior_events if latest == prior else set()))
        play = state["play"]
        prior_reversal = state.pop("flat_reversal_companion", None)
        prior_entry = state.pop("flat_entry_companion", None)
        if play is None:
            if state["reverse"] is not None:
                if any(not self.is_companion(bar, s, state["reverse"]) for bar, s in signals):
                    state["reverse"] = None
                return None, None
            if not ready or not flat_window or state["pending"] is not None:
                for _, signal in signals:
                    self.decision("entry_gate_blocked", signal)
                return None, None
            if not signals:
                if prior_reversal and self.fresh(prior_reversal, now):
                    state["flat_reversal_companion"] = prior_reversal
                if prior_entry and self.fresh(prior_entry, now):
                    state["flat_entry_companion"] = prior_entry
                return None, None
            if len(signals) == 2 and (prior is None or latest > prior):
                for bar, signal in signals:
                    if signal["event"] in ("CALL", "PUT") and any(
                            other_bar == bar and other["event"] == "REVERSE_" + signal["event"]
                            for other_bar, other in signals):
                        return signal, None
            if len(signals) == 1:
                bar, signal = signals[0]
                if prior is None or bar > prior:
                    if signal["event"] in ("REVERSE_CALL", "REVERSE_PUT"):
                        state["flat_reversal_companion"] = signal
                    elif not recently_settled and signal["event"] in ("CALL", "PUT"):
                        return signal, None
                    elif signal["event"] in ("CALL", "PUT"):
                        # A lone entry on the closing-fill poll is still ignored.
                        # Retain it only to match an explicit reversal companion.
                        state["flat_entry_companion"] = signal
                elif (prior_reversal and self.fresh(prior_reversal, now)
                      and prior_events == {prior_reversal["event"]}
                      and self.is_companion(bar, signal, prior_reversal)):
                    return signal, None
                elif (prior_entry and self.fresh(prior_entry, now)
                      and prior_events == {prior_entry["event"]}
                      and self.is_companion(stamp(prior_entry["bar_time"]), prior_entry, signal)
                      and signal["event"].startswith("REVERSE_")):
                    return prior_entry, None
            return None, None

        entry_bar = stamp(play["entry_bar"])
        exits = [(bar, s) for bar, s in signals if bar > entry_bar
                 and bar.astimezone(ET).date().isoformat() == play["session"]]
        opposite = "PUT" if play["right"] == "CALL" else "CALL"
        invalidation = "INVALIDATE_" + play["right"]
        reversal = "REVERSE_" + opposite
        risks = [(bar, s) for bar, s in exits if s["event"] in (invalidation, reversal)]
        plain = next((s for bar, s in exits if bar == latest and s["event"] == opposite), None)
        if state["risk"] is not None:
            # A competing valid signal during a flatten voids an armed follow-on.
            armed = state["risk"]["reverse"]
            if armed and any(not self.is_companion(bar, s, armed) for bar, s in exits):
                state["risk"]["reverse"] = None
            companion = state["risk"].get("opposite_entry")
            if companion and signals:
                explicit = next((s for bar, s in exits if s["event"] == reversal
                                 and self.is_companion(stamp(companion["bar_time"]), companion, s)), None)
                if (explicit and ready and flat_window and self.fresh(companion, now)
                        and all(s is explicit or self.is_companion(bar, s, explicit) for bar, s in signals)):
                    state["risk"]["reverse"] = explicit
                    self.decision("reversal_close_then_recheck", explicit)
                state["risk"].pop("opposite_entry", None)
            return None, None
        if risks:
            risk_bar, signal = risks[0]
            can_reverse = (len(risks) == 1 and signal["event"] == reversal
                           and all(s is signal or self.is_companion(bar, s, signal) for bar, s in signals)
                           and (prior is None or risk_bar > prior or
                                (risk_bar == prior and prior_events == {opposite}))
                           and ready and flat_window and not recently_settled and state["pending"] is None
                           and play["bought"] > play["sold"])
            self.set_risk(state, signal if can_reverse else None)
            self.decision("reversal_close_then_recheck" if can_reverse else "risk_close_only", signal)
            return None, None
        if plain is not None:
            self.set_risk(state)
            if (len(signals) == 1 and ready and flat_window and not recently_settled
                    and state["pending"] is None and play["bought"] > play["sold"]):
                state["risk"]["opposite_entry"] = plain
            self.decision("opposite_signal_close_only", plain)
            return None, None
        targets = []
        for bar, signal in exits:
            if signal["event"] not in TP_CUMULATIVE:
                continue
            tagged = signal.get("entry_bar")
            if tagged is not None and stamp(tagged) != entry_bar:
                self.decision("tp_suppressed_wrong_entry_bar", signal)
            elif not ready or bar != latest:
                self.decision("tp_suppressed_not_ready_or_older_bar", signal)
            elif tagged is None and (play["quarantine_tp"] or play.get("untagged_tp_ambiguous")):
                if os.environ.get("PAPER_INFER_UNTAGGED_TP") != "true":
                    self.decision("tp_suppressed_missing_entry_bar", signal)
                elif (play.get("untagged_tp_ambiguous") or state["pending"] is not None
                      or play["bought"] <= play["sold"]):
                    self.decision("tp_suppressed_inference_ambiguous_or_unsettled", signal)
                else:
                    self.decision("tp_inferred_open_play", {**signal, "matched_entry_bar": play["entry_bar"],
                                                             "contract": play["symbol"]})
                    targets.append(signal)
            else:
                targets.append(signal)
        if not ready:
            play["deferred_tp"] = None
            return None, None
        queued = play.get("deferred_tp")
        if queued and (queued["event"] not in TP_CUMULATIVE or not self.fresh(queued, now)
                       or stamp(queued["bar_time"]) != latest):
            queued = None
        if queued and (play["quarantine_tp"] or play.get("untagged_tp_ambiguous")) and queued.get("entry_bar") is None:
            queued = None
        targets += [queued] if queued else []
        best = max(targets, key=lambda s: s["event"], default=None)
        play["deferred_tp"] = None
        if best and (target := int(best["event"][-1])) > play["tp"]:
            if state["pending"]:
                play["deferred_tp"] = best
            else:
                play["tp"] = target
                self.decision("tp_quantity_evaluated", best)
                return None, min(TP_CUMULATIVE[best["event"]], play["bought"]) - play["sold"]
        return None, None

    def reconcile(self, state):
        order = state["pending"]
        if order is None:
            return False
        raw = self.broker.order(order["client_id"])
        if raw is None:
            raise Blocked("order_intent_not_found_do_not_resubmit")
        broker_id, status, filled = order_state(raw, order)
        if (broker_id, status, filled) == (order["broker_id"], order["status"], order["filled"]):
            return False
        play = state["play"]
        fill_field = "bought" if order["kind"] == "entry" else "sold"
        play[fill_field] += filled - order["filled"]
        if order["kind"] == "entry" and filled > order["filled"]:
            play.pop("entry_avg_price", None)
            try:
                avg = decimal(raw.get("filled_avg_price"))
                if avg > 0:
                    play["entry_avg_price"] = str(avg)
            except Blocked:
                pass  # Fall back to the reconciled position's cost basis.
        if not 0 <= play["sold"] <= play["bought"] <= 3:
            raise Blocked("local_fill_invariant")
        order.update(broker_id=broker_id, status=status, filled=filled)
        terminal = status in TERMINAL
        if terminal:
            state["pending"] = None
            if order["kind"] == "flatten" and status != "filled" and play["sold"] < play["bought"]:
                # Don't repeatedly send market sells after a failed/partial flatten.
                state["manual"] = True
                self.set_risk(state)
            if play["bought"] == play["sold"]:
                if order["kind"] == "flatten" and status == "filled" and state["risk"]:
                    state["reverse"] = state["risk"]["reverse"]
                    if state["risk"].get("opposite_entry"):
                        state["flat_entry_companion"] = state["risk"]["opposite_entry"]
                state["risk"], state["play"] = None, None
        self.save(state, order)
        return terminal

    def submit(self, state, kind, qty, ask=None, valid=None, flat_entry=None):
        if self.stopping():
            return False
        play = state["play"]
        if state["pending"] or state["manual"] or type(qty) is not int or not 1 <= qty <= 3:
            raise Blocked("submission_invariant")
        order = {"client_id": "iwmp-" + uuid.uuid4().hex, "broker_id": None,
                 "symbol": play["symbol"], "kind": kind, "qty": qty,
                 "limit": format(ask, ".2f") if ask is not None else None,
                 "filled": 0, "status": "intent", "created": self.now().isoformat()}
        if kind != "entry" and qty > play["bought"] - play["sold"]:
            raise Blocked("sell_exceeds_owned")
        state["pending"] = order
        if not self.save(state, order, new=True, valid=valid, flat_entry=flat_entry):
            self.decision(kind + "_intent_not_committed", flat_entry)
            return False
        self.decision(kind + "_intent_committed", flat_entry)
        buy = kind == "entry"
        payload = {"symbol": order["symbol"], "qty": qty, "side": "buy" if buy else "sell",
                   "type": "limit" if buy else "market", "time_in_force": "day",
                   "position_intent": "buy_to_open" if buy else "sell_to_close",
                   "client_order_id": order["client_id"]}
        if buy:
            payload["limit_price"] = order["limit"]
        raw = self.broker.submit(payload)
        # Validate but don't use the POST acknowledgement as a fill or cancel signal.
        order_state(raw, order)
        return True

    def enter(self, state, signal, clock, reversed_play=False):
        is_open, session, close = clock
        right = signal["event"].split("_")[-1]
        bar = stamp(signal["bar_time"])
        if (not is_open or not entry_window(self.now(), close) or not self.fresh(signal, self.now())
                or bar.astimezone(ET).date().isoformat() != session):
            return
        is_spx = self.profile == "SPX"
        if is_spx and spx_reference(signal, self.now()) is None:
            self.decision("entry_spx_index_close_missing_or_stale", signal)
            return
        candidate = choose_contract(self.broker, session, right, self.now, signal)
        if candidate is None:
            self.decision("entry_no_qualifying_contract", signal)
            return
        symbol, _, quote, limit = candidate
        # Discovery takes time. Recheck broker flat, regular cutoff, signal and quote.
        check_exposure(self.broker)
        spot_quote = None if is_spx else self.broker.underlying_quote()
        raw_clock = self.broker.clock()
        now = self.now()
        is_open, current_session, close = clock_state(raw_clock, now)
        if (not is_open or session != current_session or not entry_window(now, close)
                or not self.fresh(signal, now) or quote_rank(symbol, quote, now) is None):
            return
        state["play"] = {"right": right, "symbol": symbol, "session": session,
                         "entry_bar": signal["bar_time"], "bought": 0, "sold": 0, "tp": 0,
                         "deferred_tp": None,
                         "quarantine_tp": reversed_play or state["last_entry_session"] == session}
        state["last_entry_session"] = session
        def still_valid():
            now = self.now()
            spot = spx_reference(signal, now) if is_spx else underlying_mid(spot_quote, now)
            return (not self.stopping() and entry_window(now, close) and self.fresh(signal, now)
                    and spot is not None and strike_in_band(symbol, right, spot)
                    and quote_rank(symbol, quote, now) is not None)

        # Consume an armed reversal atomically with its follow-on order intent.
        # If another inbox row arrived during discovery, keep the persisted arm
        # until that row is classified on the next tick, rather than dropping it.
        state["reverse"] = None
        return self.submit(state, "entry", 3, limit, still_valid,
                           flat_entry=None if reversed_play else signal)

    def premium_stop(self, state, position):
        play = state["play"]
        try:
            avg = decimal(play.get("entry_avg_price") or position.get("avg_entry_price"))
            if avg <= 0:
                raise Blocked("invalid_premium_stop_basis")
        except Blocked:
            self.decision("premium_stop_basis_unavailable")
            return
        try:
            quote = self.broker.quotes([play["symbol"]]).get(play["symbol"])
            if not isinstance(quote, dict):
                raise Blocked("missing_stop_quote")
            bid, ask = decimal(quote.get("bp")), decimal(quote.get("ap"))
            age = (self.now() - stamp(quote.get("t"))).total_seconds()
            if not (-2 <= age <= QUOTE_TTL and 0 <= bid <= ask and ask > 0):
                raise Blocked("invalid_stop_quote")
        except Blocked:
            # Quote failure must not veto an indicator invalidation or exit.
            self.decision("premium_stop_quote_unavailable_or_stale")
            return
        threshold = avg * STOP_RETAINED_PREMIUM
        if bid <= threshold:
            self.set_risk(state)
            state["risk"]["premium_stop"] = True
            self.decision("premium_stop_triggered", {"contract": play["symbol"],
                "stop_bid": str(bid), "stop_threshold": str(threshold), "stop_entry_avg": str(avg)})

    def tick(self):
        state = self.load()
        ready, account_ok, settled, verified_order, problem = False, False, False, False, None
        clock = None
        position = None
        try:
            account_id, account_ok = account_state(self.broker.account())
            if state["account"] not in (None, account_id):
                account_ok = False
                raise Blocked("paper_account_changed")
            if state["account"] is None:
                state["account"] = account_id
                self.save(state)
            settled = self.reconcile(state)
            verified_order = True
            raw_clock = self.broker.clock()
            clock = clock_state(raw_clock, self.now())
            position = check_exposure(self.broker, state["play"], state["pending"])
            if not account_ok:
                raise Blocked("paper_account_not_ready")
            ready = True
        except Blocked as exc:
            problem = exc

        now = self.now()
        play = state["play"]
        if clock:
            is_open, session, close = clock
            if play and (not is_open or close - now <= FLATTEN_GUARD or play["session"] != session):
                self.set_risk(state)
                if play["session"] < session:
                    state["manual"] = True  # Exercise/expiry may have changed the account.
            if not is_open or not entry_window(now, close):
                state["reverse"] = None
                if state["risk"]:
                    state["risk"]["reverse"] = None
                    state["risk"].pop("opposite_entry", None)
        if not ready and state["risk"]:
            state["risk"]["reverse"] = None
            state["risk"].pop("opposite_entry", None)

        if ready and clock[0] and position and not state["manual"] and (
                not state["risk"] or state["risk"].get("reverse") or state["risk"].get("opposite_entry")):
            self.premium_stop(state, position)
            now = self.now()
        flat_window = bool(clock and clock[0] and entry_window(now, clock[2]))
        entry, profit = self.signals(state, now, ready and not state["manual"], settled, flat_window)
        follow_on = state["reverse"]
        if follow_on is not None and (not ready or state["manual"] or not self.fresh(follow_on, now)):
            state["reverse"] = None
            follow_on = None
        self.save(state)

        pending = state["pending"]
        if verified_order and pending and pending["status"] != "pending_cancel":
            cancel_entry = pending["kind"] == "entry" and (
                not ready or state["risk"] or now - stamp(pending["created"]) >= ENTRY_TTL
                 or (clock and (not clock[0] or not entry_window(now, clock[2]))))
            cancel_profit = pending["kind"] == "profit" and state["risk"]
            if cancel_entry or cancel_profit:
                # Cancellation of an identified owned order reduces risk even if
                # the broader exposure snapshot was blocked. Never cancel outsiders.
                self.broker.cancel(pending["broker_id"])
        if problem:
            raise problem
        if state["manual"]:
            raise Blocked("manual_paper_intervention_required")
        if pending and now - stamp(pending["created"]) >= dt.timedelta(seconds=60):
            raise Blocked("paper_order_still_pending_operator_review")
        if not clock[0] and play and play["bought"] > play["sold"]:
            raise Blocked("session_closed_with_paper_exposure_operator_review")
        if not clock[0] or pending:
            return
        if state["risk"] and play:
            self.submit(state, "flatten", play["bought"] - play["sold"])
        elif follow_on:
            try:
                result = self.enter(state, follow_on, clock, reversed_play=True)
            except Blocked:
                # Don't re-arm after broker uncertainty. A committed order
                # intent already cleared the arm in the same transaction.
                current = self.load()
                if current["reverse"] is not None:
                    current["reverse"] = None
                    self.save(current)
                raise
            if result is None:
                state["reverse"] = None
                self.save(state)
        elif entry:
            self.enter(state, entry, clock)
        elif profit and profit > 0 and play:
            self.submit(state, "profit", profit)
