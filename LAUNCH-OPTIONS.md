# Launch the Alpaca paper options profiles

This complete package is for a **new private GitHub repository**, not the existing IWM repository. Five optional Render Blueprints share the same Python code; NVDA is optional from the earlier setup. Each creates only one separately billed service and disk. No deployment, billing approval or order submission was performed by the assistant.

| Profile | Blueprint Path in Render | TradingView chart | Alert source ID |
|---|---|---|---|
| SPY | `render-spy.yaml` | SPY, 1 minute | `structure-spy-1m` |
| TSLA | `render-tsla.yaml` | TSLA, 1 minute | `structure-tsla-1m` |
| SPCX | `render-spcx.yaml` | NASDAQ:SPCX, 1 minute | `structure-spcx-1m` |
| NVDA | `render-nvda.yaml` | NVDA, 1 minute | `structure-nvda-1m` |
| SPXW options | `render-spx.yaml` | CBOE:SPX, 1 minute, standard candles and a real-time index feed | `structure-spx-1m` |

## 1. Upload once

On GitHub create a new private repo (e.g. `options-paper-profiles`). Upload the extracted contents, not the ZIP. Keep `tests/`, `templates/`, and `alerts/` as folders. Verify `paper_service.py` and the `render-*.yaml` files are at root, `tests/test_paper_engine.py` and `tests/test_receiver.py` are directly inside `tests/`, and the nine original templates are inside `templates/`. Do not upload `.env`, keys, tokens, or any SQLite database. Commit to `main`.

## 2. Start with SPY

Prepare a dedicated, empty Alpaca Paper Trading account for this service, different from your IWM account. Repeat with another dedicated account for each additional worker. Never point two workers at the same account or reuse a worker's disk for a different symbol.

In Render click **New → Blueprint → Connect** beside the new repo. Pick `main` and set **Blueprint Path** to `render-spy.yaml`. Use a new Blueprint name. Enter a new random 64-character alphanumeric `WEBHOOK_TOKEN` privately when prompted. Review the charges: one paid web service with a 1 GB disk. Click **Deploy Blueprint** only if you accept the displayed price. Repeat later with the other Blueprint paths, new names, separate tokens, and dedicated accounts. This does not update IWM.

Once Live, open that new service's **Environment**. Add its private paper `APCA_API_KEY_ID` and `APCA_API_SECRET_KEY`, leaving `PAPER_ENGINE_ENABLED=false`. The profile is preconfigured in the Blueprint. If you want the same optional inferred targets as IWM, set `PAPER_INFER_UNTAGGED_TP=true` only after verifying your alert stream. Save and deploy. A Blueprint sync can reapply its declared disabled setting; always check the running startup log after a sync.

## 3. Connect alerts and run preflight

Each set of nine copy/paste messages is under `alerts/`. In TradingView use the named conditions on your matching one-minute indicator chart, **Once Per Bar Close** if offered, and paste only the JSON for that event. Use the new service's actual HTTPS base URL plus `/webhook/` and that service's private token in **Notifications → Webhook URL**. Do not share the full URL. Verify that receiver-only operation captures a fresh signal before enabling orders.

In Render Shell run `python3 check_deployment.py` and `python3 paper_service.py --preflight` with the worker off. The first checks local storage and the second checks the paper account and empty exposure. Neither places an order. Verify a real alert in TradingView and a matching row in Render. For example, this read-only command prints the nine most recent rows from allowed options streams without showing secrets:

```bash
python3 -c 'import os,sqlite3; c=sqlite3.connect(os.environ["WEBHOOK_DB_PATH"]); c.execute("PRAGMA query_only=ON"); print(*c.execute("SELECT source_id,event,bar_time,received_at,json_extract(payload_json,?) FROM inbox WHERE source_id LIKE ? AND source_id NOT LIKE ? ORDER BY id DESC LIMIT 9", ("$.index_close","structure-%","structure-iwm-%")).fetchall(),sep="\n"); c.close()'
```

## 4. SPXW extra checks

- Before preflight, set `PAPER_SPX_MAX_ASK` to your own positive maximum premium quote per contract, in index points (one point is $100 per contract; three contracts can cost 300 times that value before fees). The code refuses to initialize SPX without a cap and `ALPACA_OPTIONS_FEED=opra`; the Blueprint sets the latter. Verify OPRA access privately. Do not copy an IWM or SPY price into the SPX alert.
- Run `python3 check_spxw.py` in Render Shell during a regular session. Check for SPXW chain results and sample OPRA quotes. It does not test quote freshness or order acceptance. If you get no results outside a trading session, test during the next regular session; do not assume an entitlement failure.
- Confirm a real `CALL`, `PUT`, `REVERSE_CALL`, or `REVERSE_PUT` alert from **CBOE:SPX** arrives with numeric `index_close` and `exchange` equal to `CBOE`. Use non-delayed standard candles; `{{close}}` is the firing bar's close, not a live quote. Known delayed exchange suffixes are rejected; the receiver cannot independently certify TradingView's data entitlement. Only select SPXW using that actual index candle close, never SPY or a ratio. The price expires 30 seconds after the one-minute candle closes; the engine skips missing or stale prices, including reversals that finish closing too late.
- Query SPX as the underlying and require same-day PM-settled SPXW contracts with the standard multiplier. Use valid tick-aligned ask as the buy limit (no equity one-cent offset). The engine inherits the $0.10 spread cap and the $15–$40 no-volume fallback. These are deliberately unchanged and can cause frequent skips on SPXW. Do not widen filters while diagnosing access. Check fills, permitted ticks and cutoff behavior on your paper account.

## 5. Enable one at a time

Only after preflight and a real alert pass, and when you can supervise, change `PAPER_ENGINE_ENABLED` to `true` and save/deploy. Confirm the worker-enabled startup log. Observe a fresh eligible signal and compare order and fill quantities in Alpaca Paper Trading. Never replay old signals. If you pause a worker, existing orders and positions are not canceled or closed by that setting.

All profiles use three same-day contracts (skip when unavailable), new entries from 6:30 to just before 9:30 a.m. Pacific, with regular and early-close guards, and existing position management after that cutoff. Eligible TP1 sells up to two, TP2 sells the remainder, and TP3 is ignored. Invalidation and close-before-flip rules are retained. Avoid reusing IWM state and do not assume a passing build verifies paper fills.

The −20% premium stop monitors the fresh bid relative to average entry premium and requests a market sell of the remaining position when triggered. It is bot-managed, not a resting stop or a guaranteed fill. For SPCX in particular, confirm same-day contract and quote availability in your Alpaca paper account before paying for a dedicated service; no expiry substitution is made. Preflight alone does not verify this.
