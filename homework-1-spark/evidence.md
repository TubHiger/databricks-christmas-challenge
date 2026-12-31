# Evidence: Spark Homework 1

## Run settings

- Entry point: `run_pipeline`, on serverless compute
- Catalog `workspace`, schema `default`, prefix `spark_hw1`
- Symbols AAPL, MSFT, NVDA. Start 2021-01-01, end 2026-12-26 (exclusive)
- batch_id `661151500393587c19eb0670b3cc461094cd7c8c3e44bdcc50646af97534fb9e`
- `inject_bad_bar=no`, `run_storage_lab=no`

## Bronze and Silver used the same batch

| symbol | fetched_at | bars |
| --- | --- | --- |
| AAPL | 2026-12-27T06:01:04.639206+00:00 | 1502 |
| MSFT | 2026-12-27T06:01:04.639206+00:00 | 1502 |
| NVDA | 2026-12-27T06:01:04.639206+00:00 | 1502 |

Bars in this Bronze batch: 4506. Accepted in Silver: 4506. Rejected: 0.

## Silver: accepted bars per ticker

| symbol | accepted_bars | first_bar | last_bar |
| --- | --- | --- | --- |
| AAPL | 1502 | 2021-01-04 | 2026-12-24 |
| MSFT | 1502 | 2021-01-04 | 2026-12-24 |
| NVDA | 1502 | 2021-01-04 | 2026-12-24 |

Sample dates and volumes:

| symbol | bar_date | volume |
| --- | --- | --- |
| AAPL | 2026-12-22 | 32541400 |
| AAPL | 2026-12-23 | 24436300 |
| AAPL | 2026-12-24 | 12929900 |
| MSFT | 2026-12-22 | 18197500 |
| MSFT | 2026-12-23 | 12493000 |
| MSFT | 2026-12-24 | 7264200 |
| NVDA | 2026-12-22 | 206874000 |
| NVDA | 2026-12-23 | 200314100 |
| NVDA | 2026-12-24 | 116821500 |

Quarantine counts by reason for this batch:

| reject_reason | count |
| --- | --- |

No rows.

Warning count: `zero_volume = 0`

## Gold agrees with Silver (AAPL, November 2026)

| layer | sessions | total_volume |
| --- | --- | --- |
| Gold | 20 | 1005355500 |
| Silver | 20 | 1005355500 |

## Published crossover events

| source | symbol | bar_interval | bar_date | sma_50 | sma_200 | signal_type |
| --- | --- | --- | --- | --- | --- | --- |
| yahoo | AAPL | 1d | 2022-06-03 | 159.08980072021484 | 159.48685028076173 | death_cross |
| yahoo | AAPL | 1d | 2022-09-28 | 160.28839965820313 | 160.20860023498534 | golden_cross |
| yahoo | AAPL | 1d | 2022-09-30 | 159.73419952392578 | 159.86165016174317 | death_cross |
| yahoo | AAPL | 1d | 2023-03-23 | 148.34019989013672 | 147.8825996017456 | golden_cross |
| yahoo | AAPL | 1d | 2024-03-13 | 183.77119934082032 | 183.87025024414064 | death_cross |
| yahoo | AAPL | 1d | 2024-06-13 | 182.48539978027344 | 182.2823999786377 | golden_cross |
| yahoo | AAPL | 1d | 2025-04-07 | 228.19400024414062 | 228.84185005187987 | death_cross |
| yahoo | AAPL | 1d | 2025-09-15 | 221.58879974365234 | 221.55184997558592 | golden_cross |
| yahoo | MSFT | 1d | 2022-03-15 | 300.0826007080078 | 300.36400032043457 | death_cross |
| yahoo | MSFT | 1d | 2023-03-21 | 253.28080078125 | 252.5034499359131 | golden_cross |
| yahoo | MSFT | 1d | 2024-11-01 | 420.68740112304687 | 420.82829971313475 | death_cross |
| yahoo | MSFT | 1d | 2024-11-13 | 421.7072009277344 | 421.48109970092776 | golden_cross |
| yahoo | MSFT | 1d | 2024-11-25 | 421.65940063476563 | 421.81690017700197 | death_cross |
| yahoo | MSFT | 1d | 2024-12-13 | 423.9934002685547 | 423.7687498474121 | golden_cross |
| yahoo | MSFT | 1d | 2025-02-25 | 425.69919921875 | 426.2148997497559 | death_cross |
| yahoo | MSFT | 1d | 2025-06-10 | 419.99360107421876 | 418.6627500915527 | golden_cross |
| yahoo | MSFT | 1d | 2026-01-21 | 482.7220001220703 | 482.97559982299805 | death_cross |
| yahoo | MSFT | 1d | 2026-08-31 | 433.2103985595703 | 431.1686993408203 | golden_cross |
| yahoo | NVDA | 1d | 2022-04-20 | 24.41489990234375 | 24.437453708648682 | death_cross |
| yahoo | NVDA | 1d | 2023-01-24 | 16.246100006103514 | 16.243659987449647 | golden_cross |
| yahoo | NVDA | 1d | 2025-03-20 | 127.38660003662109 | 127.74961471557617 | death_cross |
| yahoo | NVDA | 1d | 2025-06-27 | 129.56120040893555 | 129.20354984283446 | golden_cross |
| yahoo | NVDA | 1d | 2026-11-27 | 202.27740173339845 | 202.67630027770997 | death_cross |

First live example of each signal, with the previous session's averages:

| signal_type | symbol | bar_date | prev_sma_50 | prev_sma_200 | sma_50 | sma_200 |
| --- | --- | --- | --- | --- | --- | --- |
| death_cross | MSFT | 2022-03-15 | 301.0660009765625 | 300.176650314331 | 300.0826007080078 | 300.36400032043457 |
| golden_cross | AAPL | 2022-09-28 | 160.3115997314453 | 160.3566502380371 | 160.28839965820313 | 160.20860023498534 |

## Replay with the saved batch_id

Silver and Gold were rerun. Bronze was not, so Yahoo was not called again.

| table | rows before | rows after | same contents |
| --- | --- | --- | --- |
| silver | 4506 | 4506 | yes |
| quarantine | 0 | 0 | yes |
| monthly | 216 | 216 | yes |
| crossovers | 23 | 23 | yes |

Silver and quarantine are compared by row count, both Gold tables by every value. Duplicate bar keys in Silver after replay: 0

## Inline check: Silver rules (made-up bars, not live data)

These rows go through the same `classify_bars` function that Silver uses.

| bar_date | volume | reject_reason |
| --- | --- | --- |
| 2025-01-04 | 1200.5 | weekend_session |
| 2025-01-06 | 1200.5 | fractional_volume |
| 2025-01-08 | 0.0 | null |

The accepted zero-volume bar, counted and summed the way the monthly rollup does it:

| sessions | total_volume |
| --- | --- |
| 1 | 0.0 |

## Inline check: crossovers (made-up prices, not live data)

UP and DOWN are flat for 200 sessions, then move. FLAT never moves. They go through the same `signals_sql` that Gold uses.

| symbol | session | prev_sma_50 | prev_sma_200 | sma_50 | sma_200 | signal_type |
| --- | --- | --- | --- | --- | --- | --- |
| DOWN | 199 | 100.0 | null | 100.0 | null | null |
| DOWN | 200 | 100.0 | null | 100.0 | 100.0 | null |
| DOWN | 201 | 100.0 | 100.0 | 99.8 | 99.95 | death_cross |
| DOWN | 202 | 99.8 | 99.95 | 99.6 | 99.9 | null |
| DOWN | 203 | 99.6 | 99.9 | 99.4 | 99.85 | null |
| FLAT | 199 | 100.0 | null | 100.0 | null | null |
| FLAT | 200 | 100.0 | null | 100.0 | 100.0 | null |
| FLAT | 201 | 100.0 | 100.0 | 100.0 | 100.0 | null |
| FLAT | 202 | 100.0 | 100.0 | 100.0 | 100.0 | null |
| FLAT | 203 | 100.0 | 100.0 | 100.0 | 100.0 | null |
| UP | 199 | 100.0 | null | 100.0 | null | null |
| UP | 200 | 100.0 | null | 100.0 | 100.0 | null |
| UP | 201 | 100.0 | 100.0 | 100.2 | 100.05 | golden_cross |
| UP | 202 | 100.2 | 100.05 | 100.4 | 100.1 | null |
| UP | 203 | 100.4 | 100.1 | 100.6 | 100.15 | null |

- Sessions 199 and 200 are warm-up: no signal.
- Session 201 is the first that can signal.
- Sessions 202 and 203 stay on the same side: no new signal.
- FLAT has equal averages: no signal.

<img width="1512" height="982" alt="Screenshot 2026-12-31 at 6 59 01 AM" src="https://github.com/user-attachments/assets/c86c7936-92c6-474c-b980-033f5bcb425b" />

