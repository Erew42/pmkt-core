# Contract checks

`scripts/contract_check.py` performs a minimal contract check against the public
Gamma, CLOB, and Data APIs to catch breaking drift. It is a live network check, so it
can fail because of upstream API changes, temporary network failures, rate
limits, or a lack of currently active order books in the scanned markets.
It does not exercise Data API v2 wallet or feed endpoints. The curated v2
activity contract marks `user` required because the live endpoint rejects
requests without it; the upstream v2 OpenAPI document currently marks the
parameter optional while describing the feed as user-anchored.

What it checks:
- Gamma `/markets` returns JSON and yields a CLOB token id.
- CLOB `/book`, `/price`, and `/midpoint` return JSON with stable keys.
- Data API `/v2/prices-history` answers a one-day window of hourly buckets for
  the same token with `data` and `pagination` keys.
- Data API `/v2/oi` uses the selected market's condition ID and returns a `data`
  envelope with `condition_id` rows and finite, nonnegative USD values. Omitted
  conditions are allowed and stay distinct from observed zeros.

By default it scans up to 3 pages of Gamma `/markets` to find a token with an
active order book; override with `--max-pages`.

Run:
```bash
python scripts/contract_check.py
python scripts/contract_check.py --json
```

Options:

- `--gamma-base-url`: Gamma API base URL. Default:
  `https://gamma-api.polymarket.com`.
- `--clob-base-url`: CLOB API base URL. Default:
  `https://clob.polymarket.com`.
- `--data-base-url`: public Data API base URL. Default:
  `https://data-api.polymarket.com`.
- `--timeout`: per-request timeout in seconds. Default: `20.0`.
- `--max-attempts`: maximum total request attempts for transient failures,
  including the initial attempt. Default: `4`.
- `--max-pages`: Gamma `/markets` pages to scan for a token with an active order
  book. Default: `3`.
- `--json`: print a machine-readable JSON summary instead of the text summary.

Expected output is a timestamped summary, the token id used for the token checks,
and one line per checked endpoint.

`scripts/update_openapi_examples.py` also captures `/v2/oi` for the condition
returned by `/book`. Its `--data-base-url` override and generated manifest
record the Data API host. Examples remain ignored under `generated/`.
