# Retail Sales ETL & Customer Analytics with PySpark

A batch PySpark pipeline that cleans raw retail transactions and produces two sets of analytics outputs: **sales reports** for management and a **customer analytics dataset** (spend, repeat purchases, segmentation, ranking).

Built on the [UCI Online Retail II](https://archive.ics.uci.edu/dataset/502/online+retail+ii) dataset (2009–2010 file, 525,461 raw rows).

## Business scenario

A retail company receives thousands of daily sales transactions from its stores. The raw data contains missing customer IDs, invalid quantities and prices, inconsistent product descriptions and duplicate rows. Management wants a centralized, trustworthy sales analytics dataset, and the e-commerce team wants to understand purchase frequency, lifetime spend and repeat buying.

## Pipeline

```mermaid
flowchart LR
    A[Raw CSV] --> B[Read with explicit schema]
    B --> C[Clean and standardise]
    C --> D[(clean_transactions)]
    C --> E[Sales reports]
    C --> F[Customer analytics]
    E --> G[(Parquet outputs)]
    F --> G
```

### Project 1: Sales ETL

| Requirement | Implementation |
|---|---|
| Remove duplicate transactions | `dropDuplicates()` on full rows |
| Remove missing product descriptions | Null/blank descriptions filtered out after trimming |
| Handle missing customer IDs | Kept and labelled `UNKNOWN`, so revenue totals stay complete |
| Remove invalid quantities and prices | `Quantity > 0` and `UnitPrice > 0` (also removes cancellations) |
| Standardise descriptions | Trim, collapse whitespace, upper-case |
| Total sales | `total_sales()`: revenue, invoices, known customers |
| Monthly revenue | `monthly_revenue()` |
| Top-selling products | `top_products()`: ranked by units sold, with revenue |
| Country-wise revenue | `country_revenue()` |
| Customer purchase summaries | `customer_metrics` output (Project 2) |

### Project 2: Customer analytics

| Requirement | Implementation |
|---|---|
| Active customers | `IsActive`: purchased within 90 days of the latest date in the data |
| Total spend per customer | `TotalSpend` |
| Average order value | `AvgOrderValue` = spend / distinct invoices |
| Repeat customers | `IsRepeatCustomer` = more than one invoice |
| First and latest purchase | `FirstPurchase`, `LatestPurchase` |
| Rank by spending | `SpendRank` via `dense_rank()` window |
| High / medium / low segments | Spend ≥ 10,000 → High, ≥ 3,000 → Medium, otherwise Low |

Customers with an unknown ID are excluded from customer analytics, since their purchases can't be attributed.

## Results

Figures below come from running the notebook on the 2009–2010 file (revenue in GBP).

**Revenue by month** (sum across months: 10,272,136.23)

| Month | Revenue | Invoices |
|---|---:|---:|
| 2009-12 | 822,483.95 | 1,682 |
| 2010-01 | 651,155.11 | 1,105 |
| 2010-02 | 551,878.30 | 1,202 |
| 2010-03 | 830,915.26 | 1,681 |
| 2010-04 | 678,875.25 | 1,462 |
| 2010-05 | 657,705.50 | 1,500 |
| 2010-06 | 749,537.31 | 1,645 |
| 2010-07 | 648,810.27 | 1,529 |
| 2010-08 | 695,251.91 | 1,425 |
| 2010-09 | 921,696.99 | 1,839 |
| 2010-10 | 1,161,902.22 | 2,301 |
| 2010-11 | 1,464,293.14 | 2,747 |
| 2010-12 | 437,631.02 | 834 |

Revenue builds through autumn and peaks in November. The December 2010 figure is low because the source file ends in early December, so that month is partial.

**Top countries by revenue**

| Country | Revenue |
|---|---:|
| United Kingdom | 8,812,685.40 |
| EIRE | 380,909.57 |
| Netherlands | 268,784.35 |
| Germany | 202,025.39 |
| France | 147,103.14 |

**Customer segments**

| Segment | Customers | Avg. spend |
|---|---:|---:|
| High Value | 111 | 31,132.68 |
| Medium Value | 458 | 4,967.28 |
| Low Value | 3,748 | 818.43 |

## Repository structure

```
.
├── retail_pipeline/
│   ├── spark_session.py      # SparkSession setup
│   ├── cleaning.py           # explicit schema, read, data-quality rules
│   ├── sales_reports.py      # total sales, monthly, top products, country
│   ├── customer_analytics.py # metrics, segmentation, ranking
│   └── main.py               # CLI entry point, writes Parquet
├── tests/                    # pytest unit tests on small in-memory data
├── notebooks/                # original exploratory notebook (Colab)
├── data/                     # put the raw CSV here (git-ignored)
└── output/                   # Parquet outputs (git-ignored)
```

## Run it

**Requirements:** Python 3.9+, Java 17+ (needed by Spark 4.x; Spark 3.5 also runs on Java 8/11/17).

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

# Get the data: download "Online Retail II" from UCI, export the
# "Year 2009-2010" sheet to CSV, and save it as data/Year_2009_2010.csv

python -m retail_pipeline.main --input data/Year_2009_2010.csv --output output
pytest
```

Outputs are written as Parquet under `output/`: `clean_transactions`, `total_sales`, `monthly_revenue`, `top_products`, `country_revenue`, `customer_metrics`, `segment_summary`.

## Design decisions and assumptions

- **Explicit schema** instead of `inferSchema`, which avoids an extra pass over the file and makes schema changes fail loudly.
- **Customer ID cast** goes double → long → string, so IDs read `13085` rather than `13085.0`.
- **Missing customers** are retained for sales reporting (excluding them would understate revenue) and excluded for customer analytics.
- **Segment thresholds and the 90-day activity window** are my own business-rule choices, defined as constants in `customer_analytics.py`. Adjust them to fit real business definitions.
- **Single-partition ranking window** is fine for ~4k customers; at much larger scale it would need a different approach.

## Known limitations

- Non-product stock codes (postage, manual adjustments, bank charges) are not excluded from revenue.
- Exact-duplicate removal can also drop legitimately repeated identical lines on one invoice.
- Runs locally on a single machine; there is no orchestration, incremental loading or cloud storage layer.

## Skills demonstrated

PySpark DataFrame API · Spark SQL · window functions · explicit schemas · data-quality rules · aggregations · Parquet output · modular, testable pipeline code · pytest

## Data

[Online Retail II](https://archive.ics.uci.edu/dataset/502/online+retail+ii), UCI Machine Learning Repository (CC BY 4.0). The dataset is not included in this repo.
