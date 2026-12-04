"""Verify SPXW paper chain and quote access; never send an order."""
import argparse
import datetime as dt
import decimal
import re

from paper_engine import AlpacaPaper, Blocked, ET


def inspect(broker, expiry):
    pattern = re.compile(r"SPXW" + expiry.strftime("%y%m%d") + r"[CP][0-9]{8}")
    counts = {}
    samples = []
    for right in ("call", "put"):
        result = broker._request("/v2/options/contracts", {
            "underlying_symbols": "SPX", "root_symbol": "SPXW",
            "expiration_date": expiry.isoformat(), "type": right,
            "status": "active", "limit": 100,
        })
        if not isinstance(result, dict) or not isinstance(result.get("option_contracts"), list):
            raise Blocked("unexpected_paper_contract_response")
        symbols = sorted({row["symbol"] for row in result["option_contracts"]
                          if isinstance(row, dict) and isinstance(row.get("symbol"), str)
                          and pattern.fullmatch(row["symbol"]) and row["symbol"][10] == right[0].upper()
                          and row.get("root_symbol") == "SPXW" and row.get("underlying_symbol") == "SPX"
                          and row.get("expiration_date") == expiry.isoformat()
                          and row.get("tradable") is True})
        counts[right] = len(symbols)
        if symbols:
            samples.append(symbols[len(symbols) // 2])
    quotes = broker._request("/v1beta1/options/quotes/latest", {
        "symbols": ",".join(samples), "feed": "opra",
    }, quotes=True) if samples else {"quotes": {}}
    if not isinstance(quotes, dict) or not isinstance(quotes.get("quotes"), dict):
        raise Blocked("unexpected_option_quote_response")
    return counts, samples, [s for s in samples if isinstance(quotes["quotes"].get(s), dict)]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--date", type=dt.date.fromisoformat,
                        default=dt.datetime.now(ET).date(), help="Expiration date (default: today in New York)")
    args = parser.parse_args()
    try:
        counts, samples, quoted = inspect(AlpacaPaper.from_env(), args.date)
    except (Blocked, OSError, ValueError, decimal.InvalidOperation) as exc:
        raise SystemExit("Read-only SPXW check blocked: " + (str(exc) if isinstance(exc, Blocked) else "invalid input or response")) from None
    print(f"{args.date} active/tradable SPXW first-page counts (not chain totals): {counts}")
    print("Sample contracts:", ", ".join(samples) or "none")
    print("Samples with OPRA quote records:", ", ".join(quoted) or "none")
    print("No orders placed. This does not verify quote freshness, spot SPX data, or order eligibility.")


if __name__ == "__main__":
    main()
