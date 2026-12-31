# Lake flow

```mermaid
flowchart TD
    Y["Yahoo Finance<br/>AAPL, MSFT, NVDA daily bars"] --> B[("prefix_bronze<br/>raw snapshots with batch_id")]
    B -- "run_pipeline passes batch_id" --> R0

    subgraph SILVER["Silver checks: the first failure sets the only reason"]
        R0["Collapse exact duplicates,<br/>then lab baseline checks"] --> R1{"1. Weekend date?"}
        R1 -- no --> R2{"2. Fractional volume?"}
        R2 -- no --> R3{"Conflicting bars<br/>for the same key?"}
        R3 -- no --> R4{"3. Volume = 0?"}
    end

    R0 -- "missing_or_unparseable_record<br/>invalid_session_date<br/>invalid_ohlcv" --> Q[("prefix_quarantine<br/>reject_reason + batch_id")]
    R1 -- "yes: weekend_session" --> Q
    R2 -- "yes: fractional_volume" --> Q
    R3 -- "yes: conflicting_bar_key" --> Q

    R4 -- "yes: count it" --> W["zero_volume warning count<br/>printed by the Silver notebook"]
    R4 -- "yes: bar is still accepted" --> S[("prefix_silver<br/>accepted daily bars")]
    R4 -- no --> S

    S --> M["Monthly rollup"] --> GM[("prefix_gold_monthly")]
    S --> A["sma_50 and sma_200 per session,<br/>compared with the previous session"] --> GC[("prefix_gold_crossovers")]

    EX1["Inline example A<br/>AAPL, Sat 2025-01-04, volume 1200.5"] -.-> R1
    EX2["Inline example B<br/>AAPL, Wed 2025-01-08, volume 0"] -.-> R4

    classDef example fill:#fff4cc,stroke:#b38600,color:#000
    class EX1,EX2 example
```

Quarantine does not feed either Gold table.

## Two bars through the diagram

Both are made-up rows from the inline checks in `04_checks`. They are not live data and are not written to the live tables.

**A. Rejected weekend bar:** AAPL, Saturday 2025-01-04, volume 1200.5. It passes the baseline checks and fails the weekend check. In the pipeline, a bar like this goes to quarantine as `weekend_session` with its `batch_id`. The fractional-volume check never applies, so it has one reason. It never reaches Gold.

**B. Accepted zero-volume bar:** AAPL, Wednesday 2025-01-08, volume 0. It passes every check and adds 1 to the `zero_volume` warning count. It still goes to Silver. In Gold it adds one session and zero volume to January 2025, and its close would count toward the moving averages.