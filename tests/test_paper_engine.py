import datetime as dt
from decimal import Decimal
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
from urllib.parse import parse_qs, urlsplit

import paper_engine as p
import paper_service
from receiver import Config, Inbox


class FakeBroker:
    def __init__(self):
        self.now = dt.datetime(2026, 11, 27, 15, tzinfo=p.UTC)  # 10 ET
        self.close = self.now + dt.timedelta(hours=3)  # Synthetic 13 ET early close.
        self.is_open = True
        self.live = {}
        self.posts = []
        self.cancels = []
        self.holdings = {}
        self.other_orders = []
        self.lost = None
        self.hide = set()
        self.empty_right = None
        self.account_id = "test-paper"
        self.on_contracts = None

    def account(self):
        return dict(id=self.account_id, status="ACTIVE", account_blocked=False,
                    trading_blocked=False, trade_suspended_by_user=False)

    def clock(self):
        return dict(is_open=self.is_open, timestamp=self.now.isoformat(), next_close=self.close.isoformat())

    def contracts(self, session, right):
        if self.on_contracts:
            self.on_contracts()
        if right == self.empty_right:
            return []
        return [dict(symbol="IWM" + session[2:].replace("-", "") + right[0] + "00230000",
                     underlying_symbol="IWM", root_symbol="IWM", expiration_date=session,
                     type=right.lower(), status="active", tradable=True, size="100")]

    def quotes(self, symbols):
        return {symbol: dict(bp="0.22", ap="0.25", bs=10, t=self.now.isoformat(), **{"as": 20})
                for symbol in symbols}

    def underlying_quote(self):
        return dict(bp="230", ap="230", t=self.now.isoformat())

    def volumes(self, symbols, session, now):
        return dict.fromkeys(symbols, 100)

    def order(self, client_id):
        return None if client_id in self.hide else self.live.get(client_id, None)

    def positions(self):
        return [dict(symbol=symbol, qty=str(abs(qty)), side="long" if qty > 0 else "short")
                for symbol, qty in self.holdings.items() if qty]

    def open_orders(self):
        return self.other_orders + [order.copy() for order in self.live.values() if order["status"] in p.WORKING]

    def submit(self, payload):
        self.posts.append(payload.copy())
        if self.lost != "before":
            self.live[payload["client_order_id"]] = row = dict(payload, id="broker-" + str(len(self.posts)),
                                                               status="new", filled_qty="0")
        if self.lost:
            raise p.Blocked("synthetic_uncertain_submit")
        return row.copy()

    def cancel(self, broker_id):
        self.cancels.append(broker_id)
        row = next(order for order in self.live.values() if order["id"] == broker_id)
        row["status"] = "pending_cancel"

    def update_last(self, status, cumulative):
        row = self.live[self.posts[-1]["client_order_id"]]
        qty = cumulative - int(row["filled_qty"])
        symbol = row["symbol"]
        self.holdings[symbol] = self.holdings.get(symbol, 0) + (qty if row["side"] == "buy" else -qty)
        row.update(status=status, filled_qty=str(cumulative), filled_avg_price="0.19")


class EngineTests(unittest.TestCase):
    def test_premium_stop_inside_window_beats_explicit_reversal(self):
        self.start()
        self.buy(right="PUT")
        self.advance()
        bid = "0.16"
        self.b.quotes = lambda symbols: {s: dict(bp=bid, ap="0.19", t=self.b.now.isoformat()) for s in symbols}
        self.engine.tick()
        self.assertEqual(len(self.b.posts), 1)
        bid = "0.15"
        self.emit("REVERSE_CALL")
        self.engine.tick()
        self.assertTrue(self.engine.load()["risk"]["premium_stop"])
        self.b.update_last("filled", 3)
        self.engine.tick()
        self.assertEqual([o["side"] for o in self.b.posts], ["buy", "sell"])

    def test_premium_stop_at_boundary_overrides_reversal_after_cutoff(self):
        self.start()
        self.buy()
        self.b.now = self.b.now.replace(hour=17, minute=31)
        self.b.close = self.b.now.replace(hour=21, minute=0)
        self.b.quotes = lambda symbols: {s: dict(bp="0.152", ap="0.17", t=self.b.now.isoformat()) for s in symbols}
        self.emit("REVERSE_PUT")
        self.engine.tick()
        self.assertEqual([o["side"] for o in self.b.posts], ["buy", "sell"])
        self.assertEqual(self.b.posts[-1]["qty"], 3)
        self.assertTrue(self.engine.load()["risk"]["premium_stop"])
        self.b.update_last("filled", 3)
        self.engine.tick()
        self.assertEqual(len(self.b.posts), 2)

    def test_premium_stop_cancels_unfilled_entry_and_latches_through_recovery(self):
        self.start()
        self.buy(2, "partially_filled")
        self.b.quotes = lambda symbols: {s: dict(bp="0.15", ap="0.19", t=self.b.now.isoformat()) for s in symbols}
        self.engine.tick()
        self.assertEqual(self.b.cancels, ["broker-1"])
        self.assertEqual(len(self.b.posts), 1)
        self.b.update_last("canceled", 2)
        self.b.quotes = lambda symbols: FakeBroker.quotes(self.b, symbols)
        self.start()
        self.engine.tick()
        self.assertEqual((self.b.posts[-1]["side"], self.b.posts[-1]["qty"]), ("sell", 2))

    def test_premium_stop_after_tp1_sells_only_remainder(self):
        self.start()
        self.buy()
        self.advance()
        self.emit("TP1")
        self.engine.tick()
        self.b.update_last("filled", 2)
        self.b.quotes = lambda symbols: {s: dict(bp="0.15", ap="0.19", t=self.b.now.isoformat()) for s in symbols}
        self.engine.tick()
        self.assertEqual((self.b.posts[-1]["side"], self.b.posts[-1]["qty"]), ("sell", 1))

    def test_stale_stop_quote_does_not_sell_or_block_invalidation(self):
        self.start()
        self.buy()
        self.b.quotes = lambda symbols: {s: dict(bp="0.10", ap="0.11", t=(self.b.now - dt.timedelta(seconds=60)).isoformat()) for s in symbols}
        self.advance()
        self.engine.tick()
        self.assertEqual(len(self.b.posts), 1)
        self.emit("INVALIDATE_CALL")
        self.engine.tick()
        self.assertEqual((self.b.posts[-1]["side"], self.b.posts[-1]["qty"]), ("sell", 3))

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = str(Path(tmp.name) / "inbox.sqlite3")
        self.inbox = Inbox(Config("a" * 32, db_path=self.path))
        self.b = FakeBroker()
        self.engine = None

    def start(self):
        self.engine = p.PaperEngine(self.path, self.b, lambda: self.b.now)

    def emit(self, event, *, bar=None, age=0, stream=p.STREAM, entry_bar=None, **fields):
        s, sym, tf = stream
        sent = self.b.now - dt.timedelta(seconds=age)
        payload = dict(source_id=s, symbol=sym, timeframe=tf, event=event,
                       sent_at=sent.isoformat(), bar_time=(bar or sent).isoformat())
        if entry_bar is not None:
            payload["entry_bar"] = entry_bar.isoformat()
        payload.update(fields)
        with patch("receiver.dt.datetime", wraps=dt.datetime) as mock_time:
            mock_time.now.return_value = sent
            self.inbox.insert(payload)

    def advance(self, seconds=60):
        self.b.now += dt.timedelta(seconds=seconds)

    def buy(self, filled=3, status="filled", right="CALL"):
        self.emit(right)
        self.engine.tick()
        self.b.update_last(status, filled)
        self.engine.tick()

    def test_enrollment_baseline_and_stream_and_staleness(self):
        self.emit("CALL")
        self.start()
        self.engine.tick()
        self.assertEqual(self.b.posts, [])
        self.advance(180)
        self.emit("PUT", stream=("other", "IWM", "1"))
        self.emit("PUT", age=121)
        self.start()  # Resume original cursor, not a new enrollment.
        self.engine.tick()
        self.assertEqual(self.b.posts, [])
        self.emit("PUT")
        self.engine.tick()
        self.assertEqual(self.b.posts[-1]["qty"], 3)
        self.assertIn("P00230000", self.b.posts[-1]["symbol"])

    def test_entry_and_two_then_one_profit(self):
        self.start()
        self.buy()
        buy = self.b.posts[0]
        self.assertEqual((buy["qty"], buy["type"], buy["time_in_force"], buy["limit_price"], buy["position_intent"]),
                         (3, "limit", "day", "0.26", "buy_to_open"))
        for n, qty in ((1, 2), (2, 1)):
            self.advance()
            self.emit(f"TP{n}")
            self.engine.tick()
            order = self.b.posts[-1]
            self.assertEqual((order["qty"], order["symbol"], order["position_intent"]),
                             (qty, buy["symbol"], "sell_to_close"))
            self.b.update_last("filled", qty)
            self.engine.tick()
        self.assertEqual(len(self.b.posts), 3)
        self.assertIsNone(self.engine.load()["play"])

    def test_pending_entry_cancel_then_queued_target_capped_by_actual_fills(self):
        self.start()
        self.buy(2, "partially_filled")
        self.advance(21)
        self.emit("TP1")
        self.engine.tick()
        self.assertEqual(self.b.cancels, ["broker-1"])
        self.assertEqual(len(self.b.posts), 1)
        self.b.update_last("canceled", 2)
        self.start()
        self.engine.tick()
        self.assertEqual(self.b.posts[-1]["qty"], 2)

    def test_tp_higher_while_profit_order_pending_uses_cumulative_delta(self):
        self.start()
        self.buy()
        self.advance()
        self.emit("TP1")
        self.engine.tick()
        self.advance(5)
        self.emit("TP2")
        self.engine.tick()
        self.assertEqual(len(self.b.posts), 2)
        self.b.update_last("filled", 2)
        self.engine.tick()
        self.assertEqual(self.b.posts[-1]["qty"], 1)

    @patch.dict("os.environ", {"PAPER_INFER_UNTAGGED_TP": "false"})
    def test_reversal_only_after_full_fill_and_flat_and_quarantines_tp(self):
        self.start()
        self.buy()
        self.advance()
        self.emit("REVERSE_PUT")
        self.engine.tick()
        self.assertEqual([o["side"] for o in self.b.posts], ["buy", "sell"])
        self.assertEqual(self.b.posts[-1]["qty"], 3)
        self.b.update_last("partially_filled", 1)
        self.engine.tick()
        self.assertEqual(len(self.b.posts), 2)
        self.b.update_last("filled", 3)
        self.start()
        self.engine.tick()
        self.assertEqual(self.b.posts[-1]["side"], "buy")
        self.assertIn("P00230000", self.b.posts[-1]["symbol"])
        self.b.update_last("filled", 3)
        self.engine.tick()
        self.advance()
        self.emit("TP1")
        self.engine.tick()
        self.assertEqual(len(self.b.posts), 3)
        entry_bar = p.stamp(self.engine.load()["play"]["entry_bar"])
        for n, qty in ((1, 2), (2, 1)):
            self.advance()
            self.emit(f"TP{n}", entry_bar=entry_bar)
            self.engine.tick()
            self.assertEqual(len(self.b.posts), 3 + n)
            self.assertEqual((self.b.posts[-1]["side"], self.b.posts[-1]["qty"]), ("sell", qty))
            self.b.update_last("filled", qty)
            self.engine.tick()
        self.assertIsNone(self.engine.load()["play"])

    @patch.dict("os.environ", {"PAPER_INFER_UNTAGGED_TP": "false"})
    def test_later_play_requires_matching_tag_for_targets(self):
        self.start()
        first = self.b.now
        self.buy()
        self.advance()
        self.emit("INVALIDATE_CALL")
        self.engine.tick()
        self.b.update_last("filled", 3)
        self.engine.tick()
        self.advance()
        second = self.b.now
        self.buy()
        for tag, reason in ((None, "missing_entry_bar"), (first, "wrong_entry_bar")):
            self.advance()
            self.emit("TP1", entry_bar=tag)
            with patch.object(self.engine, "decision") as log:
                self.engine.tick()
                self.assertTrue(any(call.args[0] == "tp_suppressed_" + reason for call in log.call_args_list))
            self.assertEqual(len(self.b.posts), 3)
        self.advance()
        self.emit("TP1", entry_bar=second)
        self.start()
        self.engine.tick()
        self.assertEqual((self.b.posts[-1]["side"], self.b.posts[-1]["qty"]), ("sell", 2))
        self.b.update_last("filled", 2)
        self.engine.tick()
        self.assertEqual(self.engine.load()["play"]["sold"], 2)

    def test_tp3_does_not_close_or_veto_a_target(self):
        self.start()
        self.buy()
        self.advance()
        bar = self.b.now
        self.emit("TP3")
        self.engine.tick()
        self.assertEqual(len(self.b.posts), 1)
        self.advance(3)
        self.emit("TP1", bar=bar)
        self.engine.tick()
        self.assertEqual((self.b.posts[-1]["side"], self.b.posts[-1]["qty"]), ("sell", 2))

    @patch.dict("os.environ", {"PAPER_INFER_UNTAGGED_TP": "true"})
    def test_untagged_later_play_tp1_sells_two_then_tp2_sells_one(self):
        self.start()
        self.buy()
        self.advance()
        self.emit("INVALIDATE_CALL")
        self.engine.tick()
        self.b.update_last("filled", 3)
        self.engine.tick()
        self.advance()
        self.buy()
        self.assertTrue(self.engine.load()["play"]["quarantine_tp"])
        for event, qty in (("TP1", 2), ("TP2", 1)):
            self.advance()
            self.emit(event)
            with patch.object(self.engine, "decision") as decisions:
                self.engine.tick()
                self.assertIn("tp_inferred_open_play", [call.args[0] for call in decisions.call_args_list])
            self.assertEqual((self.b.posts[-1]["side"], self.b.posts[-1]["qty"]), ("sell", qty))
            self.b.update_last("filled", qty)
            self.engine.tick()
        self.assertEqual(len(self.b.posts), 5)
        self.assertIsNone(self.engine.load()["play"])

    @patch.dict("os.environ", {"PAPER_INFER_UNTAGGED_TP": "true"})
    def test_inferred_target_refuses_newer_play_boundary_across_restart(self):
        self.start()
        self.buy()
        self.advance()
        self.emit("REVERSE_PUT")
        self.engine.tick()
        self.b.update_last("filled", 3)
        self.engine.tick()
        self.b.update_last("filled", 3)
        self.engine.tick()
        self.advance()
        self.emit("PUT")  # A newer same-side signal did not open a broker position.
        self.engine.tick()
        self.start()
        self.advance()
        self.emit("TP1")
        with patch.object(self.engine, "decision") as decisions:
            self.engine.tick()
            self.assertIn("tp_suppressed_inference_ambiguous_or_unsettled",
                          [call.args[0] for call in decisions.call_args_list])
        self.assertEqual(len(self.b.posts), 3)

    def test_paired_reversals_both_directions_and_arrival_orders(self):
        for held, target in (("CALL", "PUT"), ("PUT", "CALL")):
            for delivery in ("batch", "entry_first", "reversal_first", "on_close_fill", "during_discovery"):
                with self.subTest(held=held, delivery=delivery), tempfile.TemporaryDirectory() as tmp:
                    self.path = str(Path(tmp) / "inbox.sqlite3")
                    self.inbox = Inbox(Config("a" * 32, db_path=self.path))
                    self.b = FakeBroker()
                    self.start()
                    self.buy(right=held)
                    self.advance(120)
                    bar = self.b.now - dt.timedelta(seconds=60)
                    rev = "REVERSE_" + target
                    self.advance(16)
                    if delivery in ("batch", "entry_first"):
                        self.emit(target, bar=bar, age=16)
                        if delivery == "entry_first":
                            self.engine.tick()
                            self.assertEqual([o["side"] for o in self.b.posts], ["buy", "sell"])
                            self.start()  # Prior candle event survives a restart.
                        self.advance(3)
                        self.emit(rev, bar=bar, age=19)
                    else:
                        self.emit(rev, bar=bar, age=16)
                    self.engine.tick()
                    self.assertEqual([o["side"] for o in self.b.posts], ["buy", "sell"])
                    self.b.update_last("partially_filled", 1)
                    self.advance(3)
                    if delivery == "reversal_first":
                        self.emit(target, bar=bar, age=19)
                    self.engine.tick()
                    self.assertEqual(len(self.b.posts), 2)
                    self.b.update_last("filled", 3)
                    if delivery == "on_close_fill":
                        self.emit(target, bar=bar, age=19)
                    if delivery == "during_discovery":
                        def companion():
                            self.b.on_contracts = None
                            self.emit(target, bar=bar, age=19)
                        self.b.on_contracts = companion
                    self.start()
                    self.engine.tick()
                    if delivery == "during_discovery":
                        self.assertEqual(len(self.b.posts), 2)
                        self.start()
                        self.engine.tick()
                    self.assertEqual([o["side"] for o in self.b.posts], ["buy", "sell", "buy"])
                    self.assertIn(target[0] + "00230000", self.b.posts[-1]["symbol"])
                    self.b.update_last("filled", 3)
                    self.engine.tick()
                    self.assertEqual(len(self.b.posts), 3)

    def test_flat_paired_entry_both_directions_and_delivery_orders(self):
        for right in ("CALL", "PUT"):
            reversal = "REVERSE_" + right
            for events in ((right, reversal), (reversal, right)):
                for mode in ("batch", "split", "close_fill"):
                    with self.subTest(events=events, mode=mode), tempfile.TemporaryDirectory() as tmp:
                        self.path = str(Path(tmp) / "inbox.sqlite3")
                        self.inbox = Inbox(Config("a" * 32, db_path=self.path))
                        self.b = FakeBroker()
                        self.start()
                        baseline = 0
                        if mode == "close_fill":
                            opposite = "PUT" if right == "CALL" else "CALL"
                            self.buy(right=opposite)
                            self.advance()
                            self.emit("INVALIDATE_" + opposite)
                            self.engine.tick()
                            self.b.update_last("filled", 3)
                            self.advance()
                            baseline = 2
                        bar = self.b.now
                        self.emit(events[0], bar=bar)
                        if mode != "batch":
                            self.engine.tick()
                            self.start()
                            self.advance(3)
                        self.emit(events[1], bar=bar)
                        self.engine.tick()
                        self.assertEqual(len(self.b.posts), baseline + 1)
                        order = self.b.posts[-1]
                        self.assertIn(right[0] + "00230000", order["symbol"])
                        self.assertEqual((order["side"], order["qty"], order["limit_price"]), ("buy", 3, "0.26"))
                        self.b.update_last("filled", 3)
                        self.start()
                        self.engine.tick()
                        self.assertEqual(len(self.b.posts), baseline + 1)

    def test_flat_entry_companion_arrives_during_discovery(self):
        self.start()
        bar = self.b.now
        self.emit("PUT", bar=bar)
        self.b.on_contracts = lambda: self.emit("REVERSE_PUT", bar=bar)
        self.engine.tick()
        self.engine.tick()
        self.assertEqual(len(self.b.posts), 1)

    def test_flat_pair_requires_fresh_unambiguous_signal_and_empty_account(self):
        for case in ("stale", "conflict", "open_order", "holding", "closed", "different_bar", "different_side"):
            with self.subTest(case=case), tempfile.TemporaryDirectory() as tmp:
                self.path = str(Path(tmp) / "inbox.sqlite3")
                self.inbox = Inbox(Config("a" * 32, db_path=self.path))
                self.b = FakeBroker()
                self.start()
                bar = self.b.now
                self.emit("REVERSE_CALL", bar=bar)
                if case in ("stale", "different_bar", "different_side", "closed"):
                    self.b.is_open = case != "closed"
                    self.engine.tick()
                    self.b.is_open = True
                    self.advance(121 if case == "stale" else 0)
                if case == "conflict":
                    self.emit("INVALIDATE_CALL", bar=bar)
                if case == "open_order":
                    self.b.other_orders = [{"id": "external"}]
                if case == "holding":
                    self.b.holdings["external"] = 1
                self.emit("PUT" if case == "different_side" else "CALL",
                          bar=bar - dt.timedelta(seconds=1) if case == "different_bar" else bar,
                          age=121 if case == "stale" else 0)
                if case in ("open_order", "holding"):
                    with self.assertRaisesRegex(p.Blocked, "external_or_unreconciled"):
                        self.engine.tick()
                    self.b.other_orders = []
                    self.b.holdings = {}
                self.engine.tick()
                self.assertEqual(self.b.posts, [])

    def test_earlier_same_candle_noncompanion_prevents_follow_on(self):
        self.start()
        self.buy()
        self.advance()
        self.emit("CALL")  # Not the entry paired with REVERSE_PUT.
        self.engine.tick()
        self.start()
        self.emit("REVERSE_PUT")
        self.engine.tick()
        self.assertEqual([o["side"] for o in self.b.posts], ["buy", "sell"])
        self.b.update_last("filled", 3)
        self.engine.tick()
        self.assertEqual(len(self.b.posts), 2)

    def test_plain_opposite_closes_old_put_and_later_put_gets_its_own_tp(self):
        with patch.dict("os.environ", {"PAPER_INFER_UNTAGGED_TP": "true"}):
            self.start()
            self.buy(right="PUT")
            self.advance()
            self.emit("CALL")
            self.engine.tick()
            self.assertEqual([o["side"] for o in self.b.posts], ["buy", "sell"])
            self.b.update_last("filled", 3)
            self.engine.tick()
            self.assertEqual(len(self.b.posts), 2)
            self.advance()
            bar = self.b.now
            self.emit("PUT", bar=bar)
            self.emit("REVERSE_PUT", bar=bar)
            self.engine.tick()
            self.assertEqual([o["side"] for o in self.b.posts], ["buy", "sell", "buy"])
            self.b.update_last("filled", 3)
            self.engine.tick()
            self.advance()
            self.emit("TP1")
            self.engine.tick()
            self.assertEqual((self.b.posts[-1]["side"], self.b.posts[-1]["qty"]), ("sell", 2))

    def test_explicit_reversal_after_plain_close_fill_can_open_only_once(self):
        self.start()
        self.buy(right="PUT")
        self.advance()
        bar = self.b.now
        self.emit("CALL", bar=bar)
        self.engine.tick()
        self.b.update_last("filled", 3)
        self.engine.tick()
        self.start()
        self.advance(5)
        self.emit("REVERSE_CALL", bar=bar)
        self.engine.tick()
        self.engine.tick()
        self.assertEqual([o["side"] for o in self.b.posts], ["buy", "sell", "buy"])
        self.assertIn("C00230000", self.b.posts[-1]["symbol"])

    def test_newer_risk_during_follow_on_discovery_prevents_flip(self):
        self.start()
        self.buy()
        self.advance()
        self.emit("REVERSE_PUT")
        self.engine.tick()
        self.b.update_last("filled", 3)

        def conflicting_exit():
            self.b.on_contracts = None
            self.advance()
            self.emit("INVALIDATE_PUT")

        self.b.on_contracts = conflicting_exit
        self.engine.tick()
        self.engine.tick()
        self.assertEqual([o["side"] for o in self.b.posts], ["buy", "sell"])

    def test_reverse_during_pending_entry_flattens_but_never_flips(self):
        self.start()
        self.buy(1, "partially_filled")
        self.advance(30)
        self.emit("REVERSE_PUT")
        self.engine.tick()
        self.assertEqual(self.b.cancels, ["broker-1"])
        self.b.update_last("canceled", 1)
        self.engine.tick()
        self.assertEqual(self.b.posts[-1]["qty"], 1)
        self.b.update_last("filled", 1)
        self.engine.tick()
        self.assertEqual(len(self.b.posts), 2)

    def test_failed_partial_reverse_latches_manual(self):
        self.start()
        self.buy()
        self.advance()
        self.emit("REVERSE_PUT")
        self.engine.tick()
        self.b.update_last("partially_filled", 1)
        self.engine.tick()
        self.b.update_last("canceled", 1)
        for _ in range(2):
            with self.assertRaisesRegex(p.Blocked, "manual_paper_intervention_required"):
                self.engine.tick()
        self.assertEqual(len(self.b.posts), 2)

    def test_rejected_reverse_flatten_never_flips(self):
        self.start()
        self.buy()
        self.advance()
        self.emit("REVERSE_PUT")
        self.engine.tick()
        self.b.update_last("rejected", 0)
        with self.assertRaisesRegex(p.Blocked, "manual"):
            self.engine.tick()
        self.assertEqual(len(self.b.posts), 2)

    def test_stale_reversal_or_no_qualifying_follow_on(self):
        self.start()
        self.buy()
        self.advance(130)
        self.emit("REVERSE_PUT", age=121)
        self.engine.tick()
        self.assertEqual(len(self.b.posts), 1)
        self.emit("REVERSE_PUT")
        self.engine.tick()
        self.b.update_last("filled", 3)
        self.b.empty_right = "PUT"
        self.engine.tick()
        self.assertEqual(len(self.b.posts), 2)
        self.assertIsNone(self.engine.load()["play"])

    def test_restart_does_not_flip_after_original_reversal_ages_out(self):
        self.start()
        self.buy()
        self.advance()
        self.emit("REVERSE_PUT")
        self.engine.tick()
        self.advance(121)
        self.b.update_last("filled", 3)
        self.start()
        self.engine.tick()
        self.assertIsNone(self.engine.load()["play"])
        self.assertEqual(len(self.b.posts), 2)

    def test_entry_ttl_cancel_and_pending_order_warning(self):
        self.start()
        self.emit("PUT")
        self.engine.tick()
        self.advance(60)
        with self.assertRaisesRegex(p.Blocked, "still_pending_operator_review"):
            self.engine.tick()
        self.assertEqual(self.b.cancels, ["broker-1"])
        self.b.update_last("canceled", 0)
        self.engine.tick()
        self.assertIsNone(self.engine.load()["play"])

    def test_manual_position_mismatch_prevents_exit(self):
        self.start()
        self.buy()
        symbol = self.b.posts[0]["symbol"]
        self.b.holdings[symbol] += 1
        self.advance()
        self.emit("INVALIDATE_CALL")
        with self.assertRaisesRegex(p.Blocked, "unreconciled_positions"):
            self.engine.tick()
        self.assertEqual(len(self.b.posts), 1)

    def test_no_flip_when_filled_order_but_broker_not_flat(self):
        self.start()
        self.buy()
        self.advance()
        self.emit("REVERSE_PUT")
        self.engine.tick()
        self.b.update_last("filled", 3)
        symbol = self.b.posts[-1]["symbol"]
        self.b.holdings[symbol] = 1
        with self.assertRaisesRegex(p.Blocked, "unreconciled_positions"):
            self.engine.tick()
        self.b.holdings[symbol] = 0
        self.engine.tick()
        self.assertEqual(len(self.b.posts), 2)

    def test_out_of_order_same_bar_and_risk_priority(self):
        self.start()
        entered = self.b.now
        self.buy()
        self.emit("INVALIDATE_CALL", bar=entered)
        self.engine.tick()
        self.advance(60)
        self.emit("CALL")  # Same side, advances the watermark without closing.
        self.engine.tick()
        self.emit("REVERSE_PUT", bar=entered + dt.timedelta(seconds=30))
        self.engine.tick()
        self.assertEqual(len(self.b.posts), 1)
        self.advance(60)
        self.emit("TP1")
        self.emit("REVERSE_PUT")
        self.emit("INVALIDATE_CALL")
        self.engine.tick()
        self.assertEqual(self.b.posts[-1]["qty"], 3)
        self.b.update_last("filled", 3)
        self.engine.tick()
        self.assertEqual(len(self.b.posts), 2)

    def test_early_close_both_guards_and_reentry_disabled(self):
        self.start()
        self.buy()
        self.b.now = self.b.close - dt.timedelta(minutes=75)
        self.engine.tick()
        self.assertEqual(self.b.posts[-1]["side"], "sell")
        self.b.update_last("filled", 3)
        self.engine.tick()
        self.emit("PUT")
        self.engine.tick()
        self.assertEqual(len(self.b.posts), 2)

    def test_90_minute_boundary_while_flat(self):
        self.start()
        self.b.close = self.b.now + dt.timedelta(minutes=90)
        self.b.now = self.b.close - dt.timedelta(minutes=90)
        self.assertTrue(p.ENTRY_START <= self.b.now.astimezone(p.PACIFIC).time() < p.ENTRY_END)
        self.emit("CALL")
        self.engine.tick()
        self.assertEqual(self.b.posts, [])

    def test_morning_window_boundaries_in_winter_and_summer(self):
        for month, utc_open in ((1, 14), (7, 13)):
            opening = dt.datetime(2026, month, 15, utc_open, 30, tzinfo=p.UTC)
            close = opening + dt.timedelta(hours=6, minutes=30)
            for offset, expected in ((-1, False), (0, True), (10799, True), (10800, False)):
                self.assertEqual(p.entry_window(opening + dt.timedelta(seconds=offset), close), expected)

    def test_cutoff_cancels_working_entry_and_allows_exit_but_not_flip(self):
        self.start()
        cutoff = self.b.now.replace(hour=17, minute=30)
        self.b.close = cutoff + dt.timedelta(hours=3, minutes=30)
        self.b.now = cutoff - dt.timedelta(seconds=5)
        self.buy(2, "partially_filled")
        self.b.now = cutoff
        self.engine.tick()
        self.assertEqual(self.b.cancels, ["broker-1"])
        self.b.update_last("canceled", 2)
        self.engine.tick()
        self.advance(60)
        self.emit("REVERSE_PUT")
        self.engine.tick()
        self.assertEqual((self.b.posts[-1]["side"], self.b.posts[-1]["qty"]), ("sell", 2))
        self.b.update_last("filled", 2)
        self.engine.tick()
        self.advance(60)
        self.emit("PUT")
        self.engine.tick()
        self.assertEqual([o["side"] for o in self.b.posts], ["buy", "sell"])

    def test_take_profit_remains_active_after_morning_cutoff(self):
        self.start()
        self.buy()
        self.b.now = self.b.now.replace(hour=17, minute=31)
        self.b.close = self.b.now.replace(hour=21, minute=0)
        self.emit("TP1")
        self.engine.tick()
        self.assertEqual((self.b.posts[-1]["side"], self.b.posts[-1]["qty"]), ("sell", 2))

    def test_contract_discovery_crossing_morning_cutoff_blocks_buy(self):
        self.start()
        self.b.now = self.b.now.replace(hour=17, minute=29, second=59)
        self.b.close = self.b.now.replace(hour=21, minute=0, second=0)
        self.emit("CALL")
        self.b.on_contracts = lambda: self.advance(1)
        self.engine.tick()
        self.assertEqual(self.b.posts, [])

    def test_market_closed_with_exposure_warns_without_submitting(self):
        self.start()
        self.buy()
        self.b.now = self.b.close
        self.b.close += dt.timedelta(days=3)
        self.b.is_open = False
        with self.assertRaisesRegex(p.Blocked, "session_closed_with_paper_exposure"):
            self.engine.tick()
        self.assertEqual(len(self.b.posts), 1)

    def test_new_risk_during_contract_discovery_prevents_entry(self):
        self.start()
        self.emit("CALL")
        self.b.on_contracts = lambda: self.emit("INVALIDATE_CALL")
        self.engine.tick()
        self.engine.tick()
        self.assertEqual(self.b.posts, [])

    def test_uncertain_buy_recovers_after_restart_without_duplicate(self):
        self.start()
        self.emit("CALL")
        self.b.lost = "after"
        with self.assertRaisesRegex(p.Blocked, "uncertain_submit"):
            self.engine.tick()
        client_id = self.b.posts[0]["client_order_id"]
        self.assertEqual(self.engine.load()["pending"]["client_id"], client_id)
        self.b.update_last("filled", 3)
        self.b.lost = None
        self.start()
        self.engine.tick()
        self.engine.tick()
        self.assertEqual(self.engine.load()["play"]["bought"], 3)
        self.assertEqual(len(self.b.posts), 1)

    def test_uncertain_sell_never_reposted_even_when_missing(self):
        self.start()
        self.buy()
        self.advance()
        self.emit("INVALIDATE_CALL")
        self.b.lost = "before"
        with self.assertRaisesRegex(p.Blocked, "uncertain_submit"):
            self.engine.tick()
        self.start()
        self.b.lost = None
        self.advance()
        self.emit("REVERSE_PUT")
        for _ in range(2):
            with self.assertRaisesRegex(p.Blocked, "not_found_do_not_resubmit"):
                self.engine.tick()
        self.assertEqual([o["side"] for o in self.b.posts], ["buy", "sell"])

    def test_external_exposure_and_account_change_fail_closed(self):
        self.start()
        self.b.other_orders = [dict(id="external")]
        self.emit("CALL")
        with self.assertRaisesRegex(p.Blocked, "open_orders"):
            self.engine.tick()
        self.b.other_orders.clear()
        self.b.holdings["SPY"] = 1
        with self.assertRaisesRegex(p.Blocked, "positions"):
            self.engine.tick()
        self.b.holdings.clear()
        self.b.account_id = "different"
        with self.assertRaisesRegex(p.Blocked, "account_changed"):
            self.engine.tick()
        self.assertEqual(self.b.posts, [])
        self.assertEqual(self.b.cancels, [])


class SelectionAndAdapterTests(unittest.TestCase):
    def test_equity_profiles_route_quote_and_contract_requests(self):
        for symbol in ("SPY", "TSLA", "NVDA", "SPCX"):
            with self.subTest(symbol=symbol):
                broker = p.AlpacaPaper("test-key", "test-secret", underlying=symbol)
                with patch.object(broker, "_request", side_effect=[
                    {"option_contracts": []}, {"quotes": {symbol: {"bp": 100}}},
                ]) as request:
                    self.assertEqual(list(broker.contracts("2026-11-27", "PUT")), [])
                    self.assertEqual(request.call_args.args[1]["underlying_symbols"], symbol)
                    self.assertEqual(broker.underlying_quote(), {"bp": 100})
                    self.assertEqual(request.call_args.args[1], {"symbols": symbol})
        with self.assertRaisesRegex(p.Blocked, "spx_requires_opra_feed"):
            p.AlpacaPaper("test-key", "test-secret", underlying="SPX")
        with self.assertRaisesRegex(p.Blocked, "spx_requires_max_ask"):
            p.AlpacaPaper("test-key", "test-secret", "opra", "SPX")

    def test_spxw_selection_uses_fresh_index_close_root_tick_and_cap(self):
        b = FakeBroker()
        b.underlying, b.spx_cap = "SPX", Decimal("2.00")
        session = "2026-11-27"
        base = dict(FakeBroker.contracts(b, session, "CALL")[0], underlying_symbol="SPX", style="european")
        symbols = [f"SPXW261127C{s*1000:08d}" for s in (6000, 6005, 6010)]
        b.contracts = lambda *_: [dict(base, symbol=s, root_symbol="SPXW") for s in symbols] + [
            dict(base, symbol="SPX261127C06005000", root_symbol="SPX")]
        b.underlying_quote = lambda: self.fail("SPX cannot use a stock quote")
        q = FakeBroker.quotes(b, symbols)
        q[symbols[1]].update(bp="1.90", ap="2.00")
        b.quotes = lambda eligible: {s: q[s] for s in eligible}
        signal = dict(exchange="CBOE", index_close="6000.50", sent_at=b.now.isoformat(),
                      bar_time=(b.now - dt.timedelta(minutes=1)).isoformat())
        selected = p.choose_contract(b, session, "CALL", lambda: b.now, signal)
        self.assertEqual((selected[0], selected[3]), (symbols[1], Decimal("2.00")))
        for ask in ("2.05", "1.99"):
            q[symbols[1]]["ap"] = ask
            self.assertIsNone(p.choose_contract(b, session, "CALL", lambda: b.now, signal))
        self.assertIsNone(p.choose_contract(b, session, "CALL", lambda: b.now, dict(signal, exchange="CBOE_DLY")))
        b.now += dt.timedelta(seconds=31)
        self.assertIsNone(p.choose_contract(b, session, "CALL", lambda: b.now, signal))

    def test_spx_alert_to_paper_intent_and_invalidation(self):
        t = EngineTests()
        t.setUp()
        try:
            t.b.underlying, t.b.spx_cap = "SPX", Decimal("2.00")
            t.b.underlying_quote = lambda: self.fail("no SPX stock-quote lookup")
            orig = t.b.contracts
            t.b.contracts = lambda sess, right: [dict(orig(sess, right)[0],
                symbol=f"SPXW261127{right[0]}06005000", underlying_symbol="SPX",
                root_symbol="SPXW", style="european")]
            t.start()
            stream = ("structure-spx-1m", "SPX", "1")
            t.emit("CALL", stream=stream, bar=t.b.now - dt.timedelta(minutes=1))
            t.engine.tick()
            self.assertEqual(t.b.posts, [])
            t.advance()
            t.emit("CALL", stream=stream, bar=t.b.now - dt.timedelta(minutes=1),
                   index_close="6000.50", exchange="CBOE")
            t.engine.tick()
            buy = t.b.posts[-1]
            self.assertEqual((buy["symbol"], buy["qty"], buy["limit_price"]),
                             ("SPXW261127C06005000", 3, "0.25"))
            t.b.update_last("filled", 3)
            t.advance()
            t.emit("INVALIDATE_CALL", stream=stream)
            t.engine.tick()
            self.assertEqual((t.b.posts[-1]["side"], t.b.posts[-1]["qty"]), ("sell", 3))
        finally:
            t.doCleanups()

    def test_profile_filters_other_inbox_streams_and_refuses_disk_switch(self):
        t = EngineTests()
        t.setUp()
        try:
            t.b.underlying = "SPY"
            original_contracts = t.b.contracts

            def contracts(session, right):
                iwm = original_contracts(session, right)[0]
                return [iwm, dict(iwm, symbol="SPY" + iwm["symbol"][3:],
                                  underlying_symbol="SPY", root_symbol="SPY")]

            t.b.contracts = contracts
            t.start()
            t.emit("CALL")
            t.engine.tick()
            self.assertEqual(t.b.posts, [])
            t.advance()
            t.emit("CALL", stream=("structure-spy-1m", "SPY", "1"))
            t.engine.tick()
            self.assertEqual(len(t.b.posts), 1)
            self.assertTrue(t.b.posts[0]["symbol"].startswith("SPY"))
            t.b.underlying = "TSLA"
            with self.assertRaisesRegex(p.Blocked, "paper_profile_changed"):
                t.start()
        finally:
            t.doCleanups()

    def test_contract_filters_and_quote_rank(self):
        b = FakeBroker()
        session = "2026-11-27"
        base = b.contracts(session, "CALL")[0]
        invalid = [dict(base, symbol="IWM261127C%08d" % i, **{k: v}) for i, (k, v) in enumerate((
            ("tradable", False), ("expiration_date", "2026-11-28"), ("size", "10"),
            ("underlying_symbol", "SPY"), ("type", "put"), ("status", "inactive"),
            ("deliverables", [{"type": "cash"}]), ("root_symbol", "IWM1"),
        ), 1)]
        valid = [dict(base, symbol="IWM261127C%08d" % i) for i in range(230000, 230004)]
        b.contracts = lambda *_: invalid + valid[::-1]
        symbols = [c["symbol"] for c in valid]
        q = b.quotes(symbols)
        q[symbols[0]]["as"] = 0
        q[symbols[1]]["bs"] = 12  # Better liquidity wins a spread tie.
        q[symbols[3]]["t"] = (b.now - dt.timedelta(seconds=16)).isoformat()
        b.quotes = lambda _: q
        self.assertEqual(p.contract_symbols(b.contracts(), session, "CALL"), symbols)
        self.assertEqual(p.choose_contract(b, session, "CALL", lambda: b.now)[:2],
                         (symbols[1], Decimal("0.25")))
        q[symbols[1]]["bp"] = "0.21"  # Spread takes precedence over liquidity.
        self.assertEqual(p.choose_contract(b, session, "CALL", lambda: b.now)[0], symbols[2])
        q[symbols[1]]["bp"], q[symbols[1]]["bs"] = "0.22", 10
        self.assertEqual(p.choose_contract(b, session, "CALL", lambda: b.now)[0], symbols[1])
        q[symbols[1]]["ap"] = "0.251"  # Reject sub-cent asks, don't round above.
        q[symbols[2]]["bp"] = "0.14"   # Too wide.
        self.assertIsNone(p.choose_contract(b, session, "CALL", lambda: b.now))

    def test_strike_band_and_volume_override_premium_and_spread_rank(self):
        b = FakeBroker()
        session = "2026-11-27"
        b.underlying_quote = lambda: dict(bp="270.99", ap="271.01", t=b.now.isoformat())
        for right, strikes in (("CALL", (270, 271, 276, 277)), ("PUT", (265, 266, 271, 272))):
            base = FakeBroker.contracts(b, session, right)[0]
            symbols = ["IWM261127" + right[0] + f"{strike * 1000:08d}" for strike in strikes]
            b.contracts = lambda *_: [dict(base, symbol=s) for s in symbols]
            b.volumes = lambda eligible, *_: (self.assertEqual(set(eligible), set(symbols[1:3])) or
                                                {symbols[1]: 50, symbols[2]: 500})
            q = FakeBroker.quotes(b, symbols)
            q[symbols[2]].update(bp="1.35", ap="1.43")
            b.quotes = lambda _: q
            self.assertEqual(p.choose_contract(b, session, right, lambda: b.now)[:2],
                             (symbols[2], Decimal("1.43")))
            q[symbols[2]]["t"] = (b.now - dt.timedelta(seconds=30)).isoformat()
            self.assertEqual(p.choose_contract(b, session, right, lambda: b.now)[0], symbols[1])
        b.volumes = lambda *_: {}
        self.assertEqual(p.choose_contract(b, session, "PUT", lambda: b.now)[0], symbols[1])

    def test_no_volume_fallback_nearest_valid_strike_and_price_bounds(self):
        b = FakeBroker()
        session = "2026-11-27"
        for right, direction in (("CALL", 1), ("PUT", -1)):
            with self.subTest(right=right):
                base = FakeBroker.contracts(b, session, right)[0]
                symbols = ["IWM261127" + right[0] + f"{(230 + direction * d) * 1000:08d}" for d in range(7)]
                b.contracts = lambda *_: [dict(base, symbol=s) for s in symbols]
                b.volumes = lambda *_: {}
                q = FakeBroker.quotes(b, symbols)
                q[symbols[0]].update(bp="0.40", ap="0.41")
                q[symbols[1]].update(bp="0.13", ap="0.14")
                q[symbols[2]].update(bp="0.36", ap="0.40")
                q[symbols[3]].update(bp="0.14", ap="0.15")
                b.quotes = lambda _: q
                self.assertEqual(p.choose_contract(b, session, right, lambda: b.now)[:2],
                                 (symbols[2], Decimal("0.40")))
                q[symbols[2]]["t"] = (b.now - dt.timedelta(seconds=30)).isoformat()
                self.assertEqual(p.choose_contract(b, session, right, lambda: b.now)[:2],
                                 (symbols[3], Decimal("0.15")))
                for s in symbols[:6]:
                    q[s]["as"] = 0
                self.assertIsNone(p.choose_contract(b, session, right, lambda: b.now))

    def test_volume_access_denied_falls_back_but_transport_failure_does_not(self):
        b = FakeBroker()
        args = b, "2026-11-27", "CALL", lambda: b.now
        with patch.object(b, "volumes", side_effect=p.Blocked("broker_http_403")):
            self.assertEqual(p.choose_contract(*args)[1], Decimal("0.25"))
        with patch.object(b, "volumes", side_effect=p.Blocked("broker_transport_or_json")):
            with self.assertRaisesRegex(p.Blocked, "broker_transport"):
                p.choose_contract(*args)

    def test_entry_limit_offset_keeps_fallback_cap(self):
        t = EngineTests()
        t.setUp()
        try:
            t.start()
            t.emit("PUT")
            t.b.volumes = lambda *_: {}
            t.b.quotes = lambda symbols: {
                s: dict(bp="0.35", ap="0.40", bs=10, t=t.b.now.isoformat(), **{"as": 20})
                for s in symbols
            }
            t.engine.tick()
            self.assertEqual(len(t.b.posts), 1)
            self.assertEqual(t.b.posts[0]["limit_price"], "0.40")
        finally:
            t.doCleanups()

    def test_option_volume_pagination_and_basic_open_delay(self):
        a = p.AlpacaPaper("test-key", "test-secret")
        symbol = "IWM261127C00271000"
        now = dt.datetime(2026, 11, 27, 15, tzinfo=p.UTC)
        with patch.object(a, "_request", side_effect=[
            {"bars": {symbol: [{"t": "2026-11-27T14:30:00Z", "v": 7}]}, "next_page_token": "abc"},
            {"bars": {symbol: [{"t": "2026-11-27T14:31:00Z", "v": 13}]}},
        ]) as request:
            self.assertEqual(a.volumes([symbol], "2026-11-27", now), {symbol: 20})
            self.assertEqual(request.call_args.args[0], "/v1beta1/options/bars")
            self.assertEqual(request.call_args.args[1]["page_token"], "abc")
            self.assertEqual(p.stamp(request.call_args.args[1]["end"]), now - dt.timedelta(minutes=16, seconds=1))
        with patch.object(a, "_request") as request:
            self.assertEqual(a.volumes([symbol], "2026-11-27", now - dt.timedelta(minutes=20)), {})
            request.assert_not_called()

    def test_strike_leaving_band_before_submit_prevents_entry(self):
        t = EngineTests()
        t.setUp()
        try:
            t.start()
            t.emit("CALL")
            with patch.object(t.b, "underlying_quote", side_effect=[
                dict(bp="230", ap="230", t=t.b.now.isoformat()),
                dict(bp="231", ap="231", t=t.b.now.isoformat()),
            ]):
                t.engine.tick()
            self.assertEqual(t.b.posts, [])
        finally:
            t.doCleanups()

    def test_api_contract_pagination_both_field_names_and_quote_route(self):
        a = p.AlpacaPaper("test-key", "test-secret", "opra")
        pages = [{"option_contracts": [1], "page_token": "token-a"},
                 {"option_contracts": [2], "next_page_token": "token-b"},
                 {"option_contracts": [3]}]
        calls = []

        def request(route, params, **kw):
            calls.append((route, params.copy(), kw))
            return {"quotes": {}} if kw.get("quotes") else pages.pop(0)

        with patch.object(a, "_request", side_effect=request):
            self.assertEqual(list(a.contracts("2026-11-27", "PUT")), [1, 2, 3])
            a.quotes(["xyz"])
        self.assertEqual([call[1].get("page_token") for call in calls[:3]], [None, "token-a", "token-b"])
        self.assertEqual(calls[-1], ("/v1beta1/options/quotes/latest", {"symbols": "xyz", "feed": "opra"},
                                     {"quotes": True}))
        self.assertIsNone(p.NoRedirect().redirect_request(None, None, 301, "", {}, "https://untrusted.invalid"))

    def test_lookup_uses_only_paper_host_and_encoded_query(self):
        a = p.AlpacaPaper("test-key", "test-secret")
        with patch.object(a.opener, "open", side_effect=OSError) as open_:
            with self.assertRaisesRegex(p.Blocked, "broker_transport"):
                a.order("client-id")
        req = open_.call_args.args[0]
        self.assertEqual(urlsplit(req.full_url).hostname, "paper-api.alpaca.markets")
        self.assertEqual(parse_qs(urlsplit(req.full_url).query), {"client_order_id": ["client-id"]})
        self.assertEqual(open_.call_args.kwargs["timeout"], p.API_TIMEOUT)

    def test_transient_get_retries_once_but_post_and_delete_never_retry(self):
        a = p.AlpacaPaper("test-key", "test-secret")
        err = p.Blocked("broker_transport_or_json")
        with patch.object(a, "_request_once", side_effect=[err, {"quotes": {}}]) as request:
            self.assertEqual(a.quotes(["TEST"]), {})
            self.assertEqual(request.call_count, 2)
        for method, error, count in (("GET", err, 2), ("POST", err, 1), ("DELETE", err, 1),
                                     ("GET", p.Blocked("broker_http_403"), 1)):
            with self.subTest(method=method, error=error), patch.object(a, "_request_once", side_effect=error) as request:
                with self.assertRaises(p.Blocked):
                    a._request("/v2/orders", method=method)
                self.assertEqual(request.call_count, count)

    def test_exact_enable_and_preflight_and_single_worker_lock(self):
        for value in (None, "", "True", "TRUE", " true", "yes", "0"):
            self.assertFalse(p.enabled({"PAPER_ENGINE_ENABLED": value}))
        for value in ("true", "1"):
            self.assertTrue(p.enabled({"PAPER_ENGINE_ENABLED": value}))
        b = FakeBroker()
        p.preflight(b, lambda: b.now)
        b.holdings["MANUAL"] = 2
        with self.assertRaisesRegex(p.Blocked, "positions"):
            p.preflight(b, lambda: b.now)
        self.assertEqual(b.posts, [])
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "inbox.sqlite3"
            with paper_service.worker_lock(path), self.assertRaisesRegex(p.Blocked, "lock_busy"):
                with paper_service.worker_lock(path):
                    self.fail("second lock succeeded")
