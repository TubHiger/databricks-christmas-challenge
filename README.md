# Spark Homework 1: data quality for Yahoo Finance bars

A Databricks pipeline that downloads daily stock bars, checks their quality, and publishes monthly summaries and golden cross and death cross signals. It extends the [medallion architecture lab](https://github.com/EcZachly/medallion-architecture-lab).

| File | Purpose |
| --- | --- |
| `run_pipeline` | **Entry point.** Runs Bronze, Silver, and Gold in order and passes `batch_id` to Silver |
| `01_bronze`, `fetch_yahoo.py` | Download bars and save the raw snapshots |
| `02_silver`, `silver_rules.py` | Validate bars, quarantine rejects, count zero-volume warnings |
| `03_gold`, `gold_metrics.py` | Build the monthly summary and the crossover events |
| `04_checks` | Test the rules with made-up data, replay the batch, write `evidence.md` |
| `evidence.md` | Results of the run |
| `lake-flow.md` | Diagram |

## Run it

1. In Databricks, choose **Workspace > Create > Git folder** and paste this repo's URL.
2. Open `run_pipeline`, select **Serverless**, and check the catalog, schema, and prefix in the first cell.
3. Choose **Run all**. Bronze installs `yfinance==1.9.0` and prints the `batch_id`. If a stage fails, the later stages don't run.
4. Open `04_checks`, paste the `batch_id` into the cell that sets it, and choose **Run all**. This writes `evidence.md`.