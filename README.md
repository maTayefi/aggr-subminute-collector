# AGGR Multi-TF Binance OHLC Collector

Autonomous price-only collector for Binance USDT perpetual futures (`BTC` and
`ETH`) across `5s`, `15s`, and `1m` grids.

## Architecture

```text
GitHub Actions (:07 and :37 UTC, subject to scheduler delays)
    |
    | single-market streaming GET requests per (symbol, timeframe)
    v
api.aggr.trade/historical/{from_ms}/{to_ms}/{interval_ms}/{market}
    |
    | strict OHLC parsing (liquidation-only rows dropped; no volume stored)
    v
UTC-day Parquet partitions + coverage manifests + health/status.json
    |
    | one parent-guarded atomic HF commit for healthy changed objects
    v
private Hugging Face Dataset: maTayefi/smp-aggr-binance-ohlc
```

Supported execution-price markets:

- `BTC`: `BINANCE_FUTURES:btcusdt`
- `ETH`: `BINANCE_FUTURES:ethusdt`

## Archive Layout

```text
ohlc/BTC/{5000|15000|60000}/YYYY/MM/DD.parquet
ohlc/ETH/{5000|15000|60000}/YYYY/MM/DD.parquet

coverage/BTC/{5000|15000|60000}/YYYY/MM/DD.json
coverage/ETH/{5000|15000|60000}/YYYY/MM/DD.json

health/status.json
```

### Schemas

- Parquet (`binance_ohlc_parquet.v1`): non-null `ts_utc: int64` (UTC Unix
  seconds), `open/high/low/close: float64`, metadata binding `schema`, `base`,
  `market`, and `source_interval_ms`.
- Partition manifest (`binance_ohlc_partition.v1`): records
  `successful_query_ranges` separately from `observed_slot_ranges` and
  `observed_slot_count`, with `market_completeness = "unproven"`. Consumers
  must verify `observed_slot_ranges` against Parquet rows when loading data.
- Health (`binance_ohlc_health.v1`): tracks per-lane (`BTC/5000`, `ETH/60000`,
  etc.) `status` (`ok` / `noop_unchanged` / `degraded`),
  `newest_observed_open_utc`, monotonic `last_successful_query_end_utc`, and
  `last_error`.

## Defaults (Env-Configurable)

| Timeframe | Rolling refetch | Retention | Max HTTP chunk |
|---|---|---|---|
| `5s` (`5000`) | `7h` | `90d` | `24h` |
| `15s` (`15000`) | `24h` | `180d` | `72h` |
| `1m` (`60000`) | `72h` | `365d` | `168h` |

Other defaults: `source_finalization_lag_seconds=60`,
`request_max_response_bytes=16777216`, `hf_commit_operation_limit=500`.

## Fault Isolation & Publication

- Every `(base, interval_ms)` lane is fetched and reconciled independently.
- Unchanged Parquet objects are never re-uploaded; unchanged manifests are
  skipped.
- Degraded lanes do not block publication of healthy lanes and never undergo
  retention deletion in that run.
- All healthy changes, bounded retention deletions, and `health/status.json`
  (reserving 1 operation slot) publish in one parent-guarded
  `HfApi.create_commit()` call and are verified against the immutable returned
  commit SHA.
- A run with any degraded lane exits non-zero (`1`) so healthy `1m` data never
  masks a failing `5s` lane.
- Atomic commits are never blindly retried after uncertain network timeouts.

## Source Semantics

- URL bounds use UNIX milliseconds; response `time` values use UNIX seconds;
  internal intervals are half-open `[from, to)`.
- If AGGR includes volume/liquidation columns, liquidation-only rows (all four
  OHLC null with positive liquidation) are validated and dropped cleanly. If
  AGGR omits volume/liquidation columns, valid OHLC-only responses are parsed
  directly.
- Exact duplicate rows inside a response collapse; conflicting rows fail
  closed. Across rolling refetches, incoming canonical rows replace older rows
  at the same timestamp while absent older rows are preserved.
- `Accept-Encoding: identity`, streamed `16 MiB` limit, bounded redirects
  (`20`), and `Retry-After` UTC `OverflowError` guards match the desktop
  client. Invalid JSON and invalid UTF-8 retain only a short decode
  diagnostic across retry backoff, not the failed decoder exception or
  its input. Exhausted decode retries report that diagnostic as the cause.

## Development & CLI

```powershell
cd C:\aggr-subminute-collector
py -3.14 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip setuptools wheel
pip install -r requirements.txt
python -m pytest -q
```

Dry run / collect:

```powershell
python -m collector dry-run --timeframe all
python -m collector collect --timeframe all
python -m collector dry-run --timeframe 1m --start "2026-08-12 13:00:00" --end "2026-08-12 13:05:00" --timezone "Asia/Tehran"
```

Manual CLI endpoints are inclusive `[A, B]` and translate internally to
`[A, B + max(selected_interval_ms))`.

`collect` and `dry-run` take the same local process lock for the resolved
`AGGR_COLLECTOR_WORK_DIR`. A second run using that directory exits before
opening the HF store or touching staging. The `.collector-run.lock` file may
remain after a run; its presence alone does not mean the directory is busy.
Use distinct local work directories for independent runs. The local lock
does not coordinate different hosts and does not replace the parent-guarded
HF commit. Direct library callers sharing a work directory must coordinate
their own access.

## Local Configuration & Token Security
Copy the example environment file and set a dedicated Hugging Face **write**
token for local runs:
```powershell
Copy-Item .env.example .env
```
```dotenv
AGGR_COLLECTOR_HF_TOKEN=hf_your_write_token
```
- Do not commit `.env` (it is git-ignored).
- Never place the token in workflow YAML, repository variables, README, logs,
  test fixtures, or screenshots.
- GitHub Actions maps the `HF_TOKEN` secret to `AGGR_COLLECTOR_HF_TOKEN`; the
  token is never printed.
- Downstream desktop consumers should use a separate **read-only** token, not
  this collector write token.
## First Run Checklist

1. Create private HF dataset `maTayefi/smp-aggr-binance-ohlc`.
2. Ensure GitHub Actions secret `HF_TOKEN` has write access to that dataset.
3. Run `python -m pytest -q`.
4. Dispatch `collect.yml` with `mode=dry-run`, `timeframe=all`.
5. Dispatch `collect.yml` with `mode=collect`, `timeframe=all` and verify
   `ohlc/...`, `coverage/...`, and `health/status.json` appear in one commit.

## Retention
- Each timeframe keeps its own rolling retention (`90d` / `180d` / `365d`).
- A UTC-day partition is eligible for deletion only when its **complete** day
  ends at or before that timeframe's retention cutoff.
- Only recognized collector-owned `ohlc/...` and `coverage/...` paths are
  deleted; unrelated repository files and `health/status.json` are ignored.
- Retention uses the remaining operation budget after additions/replacements
  and the reserved `health/status.json` slot. Complete day-pairs are deleted
  oldest-first; when more expired objects exist, later runs continue the
  bounded cleanup. A lane that degraded in the current run is never pruned.
## Limitations
- GitHub Actions schedules can be delayed or dropped; larger `15s`/`1m`
rolling windows improve recovery only while upstream AGGR still retains the
requested history. Already-expired observations cannot be reconstructed by a
later run.
- Scheduled and manual runs share one concurrency group and do not cancel an
active publisher; the schedule is not a durable queue of every execution.
- Successful HTTP responses never prove complete market observation. Empty
responses are not certified zero activity.
- No volume, trade counts, liquidations, or non-Binance markets are persisted.