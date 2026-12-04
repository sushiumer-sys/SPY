"""Run privately in host Shell. Never prints the capability or HTTP exception URL."""
import contextlib
import datetime as dt
import json
import os
import sqlite3
import urllib.request
import uuid


def main():
    token = os.environ["WEBHOOK_TOKEN"]
    db_path = os.environ["WEBHOOK_DB_PATH"]
    now = dt.datetime.now(dt.timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")
    source = "deployment-check-" + uuid.uuid4().hex
    payload = dict(source_id=source, symbol="SPY", timeframe="1", bar_time=now,
                   sent_at=now, event="CALL")
    url = "http://127.0.0.1:" + os.environ.get("WEBHOOK_PORT", "8080") + "/webhook/" + token
    data = json.dumps(payload).encode()
    statuses = []
    for _ in range(2):
        request = urllib.request.Request(url, data=data, headers={"Content-Type": "application/json"})
        with urllib.request.urlopen(request, timeout=10) as response:
            statuses.append(response.status)
    with contextlib.closing(sqlite3.connect(db_path)) as db:
        count = db.execute("SELECT COUNT(*) FROM inbox WHERE source_id=?", (source,)).fetchone()[0]
    if statuses != [202, 200] or count != 1:
        raise RuntimeError("Unexpected acceptance/deduplication/storage results")
    print("PASS: localhost HTTP accepted=202, duplicate=200, one committed SQLite row.")
    print("This is a synthetic inbox signal, not a trade or public HTTPS delivery test.")


if __name__ == "__main__":
    try:
        main()
    except Exception:
        raise SystemExit("CHECK FAILED. Inspect settings and storage privately; no secret details printed.") from None
