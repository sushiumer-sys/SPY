"""Launch the existing receiver plus one optional paper worker on the same disk.

Run `python3 paper_service.py --preflight` for a read-only paper account/clock/
exposure check (no database writes; it expects a clean dedicated account).
To recover from an unresolved intent or reconciliation mismatch, stop automation,
keep the SQLite DB and WAL, and compare its journal with the paper dashboard.
Don't clear an order merely because lookup returned 404. If necessary, intervene
in the paper dashboard and have the durable state reviewed before re-enabling.
"""

import argparse
import contextlib
import fcntl
import os
from pathlib import Path
import signal
import sqlite3
import threading

import paper_engine
import receiver


@contextlib.contextmanager
def worker_lock(db_path):
    path = Path(db_path).resolve()
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path.with_name(path.name + ".paper.lock"), "a", encoding="ascii") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise paper_engine.Blocked("paper_worker_lock_busy") from None
        yield


def work(engine, stop):
    last = None
    while not stop.is_set():
        code = None
        delay = paper_engine.POLL_SECONDS
        try:
            engine.tick()
        except paper_engine.Blocked as exc:
            code = str(exc)
        except sqlite3.Error:
            code = "sqlite_unavailable"
        except Exception:
            # A programming/state error must not cycle through order writes or
            # print a traceback that may contain account data or URLs.
            print("Paper worker stopped: unexpected internal error; operator review required.", flush=True)
            return
        if code != last:
            if code:
                print("Paper worker blocked: " + code, flush=True)
            else:
                print("Paper worker cleared its prior block.", flush=True)
            last = code
        stop.wait(delay)


def serve(config, broker):
    stop = threading.Event()
    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, lambda *_: stop.set())
    lock = worker_lock(config.db_path) if broker else contextlib.nullcontext()
    with lock, receiver.Server(config) as server:
        server.timeout = 0.5
        worker = None
        if broker:
            engine = paper_engine.PaperEngine(config.db_path, broker, stopping=stop.is_set)
            worker = threading.Thread(target=work, args=(engine, stop), name="paper-worker")
            worker.start()
        print("Signal receiver ready; paper worker " + ("enabled." if broker else "disabled."), flush=True)
        try:
            while not stop.is_set():
                server.handle_request()
        finally:
            stop.set()
            if worker:
                # Keep the exclusive lock until the worker no longer can POST.
                worker.join()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--preflight", action="store_true")
    args = parser.parse_args()
    os.umask(0o077)
    try:
        if args.preflight:
            paper_engine.preflight(paper_engine.AlpacaPaper.from_env())
            print("Read-only paper preflight passed: account, clock, and empty exposure.", flush=True)
            return
        broker = paper_engine.AlpacaPaper.from_env() if paper_engine.enabled() else None
        serve(receiver.Config.from_env(), broker)
    except paper_engine.Blocked as exc:
        raise SystemExit("Paper startup/preflight blocked: " + str(exc)) from None
    except (ValueError, OSError, sqlite3.Error):
        raise SystemExit("Startup failed: check service settings and persistent disk.") from None


if __name__ == "__main__":
    main()
