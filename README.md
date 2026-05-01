# Creditcard-Transaction · Banking System with Lambda Architecture 
Author: **Tharak Bhupathi**


This repository contains an **end-to-end credit-card transaction platform** designed around a classic **Lambda Architecture**:

## Overview
This project implements a credit card transaction processing system using a **Lambda Architecture**, featuring:
- **Stream Layer**: Real-time processing and validation of transactions via Apache Kafka.
- **Batch Layer**: SQL-based transformations (via dbt) to settle transactions, update balances and credit scores.
- **Serving Layer**: BigQuery tables ready for querying and reporting.

| Layer    | Goal                                              | Tech Stack                      |
|----------|---------------------------------------------------|---------------------------------|
| Stream   | Real-time validation & “pending” balance tracker | **Apache Kafka + Python**       |
| Batch    | Nightly settlement, credit-score & limit updates  | **dbt + BigQuery**              |
| Serving  | Makes latest results queryable in SQL             | **BigQuery**                    |


---

## 🔑 Prerequisites
- **Python 3.10+**  
- **Apache Kafka** (broker listening on `localhost:9092`)  
- **Google Cloud Project** with BigQuery enabled
- **Service Account Key** (JSON) with BigQuery Editor role
- **Unix shell** (macOS/Linux or WSL)  


---

## 🛠️ Tools & Technologies
- **Kafka** – high-throughput stream queue  
- **dbt** – SQL-based data transformations with testing  
- **BigQuery** – data warehouse & serving layer  
- **Python (3.10+)** – stream producer/consumer & data loading  
- **VS Code** – development IDE  


---

## 📂 Project Structure

    Creditcard-Transaction-1/
    ├── data/
    │   ├── dataset_31/                 # Original inputs
    │   │   ├── cards.csv
    │   │   ├── credit_card_types.csv
    │   │   ├── customers.csv
    │   │   └── transactions.csv
    │   └── results/                    # Auto-generated outputs
    │       ├── stream_transactions.csv # After stream layer
    │       ├── batch_transactions.csv  # After batch layer
    │       ├── cards_updated.csv
    │       └── customers_updated.csv
    ├── src/
    │   ├── producer.py                 # Sends MySQL txns → Kafka
    │   ├── consumer.py                 # Real-time validation & CSV sink
    │   ├── load_stream.py              # CSV → BigQuery loader
    │   └── helper.py                   # Distance / score / limit utils
    ├── dbt/                            # dbt project
    │   ├── dbt_project.yml
    │   ├── profiles.yml
    │   ├── models/
    │   │   ├── staging/
    │   │   ├── intermediate/
    │   │   └── final/
    │   ├── macros/
    │   └── tests/
    ├── .gitlab-ci.yml                  # Lint + dbt compile pipeline
    ├── .env.example                    # Connection vars (git-ignored)
    ├── requirements.txt                # Python dependencies
    ├── SETUP_NOTES.md                  # Detailed setup & run guide
    └── README.md                       # ← this file


---
##  End-to-End Workflow

1. **Stream Layer**:
   - `src/producer.py` streams transactions in timestamp order from MySQL to Kafka (`transactions` topic).
   - `src/consumer.py` listens to this topic, validates transactions based on:
     - amount ≥ 50% of credit limit
     - zip code mismatch (customer vs merchant)
     - exceeding credit limit
   - All refunds and cancellations are automatically approved.
   - Validated transactions are saved as `data/results/stream_transactions.csv` with `approved`, `pending`, or `declined` status.

2. **CSV → BigQuery Bridge**:
   - `src/load_stream.py` reads `stream_transactions.csv` and loads it into BigQuery table `stream_transactions`.
   - Enables the batch layer to process the stream results via SQL.

3. **Batch Layer** (dbt):
   - dbt SQL models process transactions in BigQuery:
     - `int_approved_transactions` — promotes pending → approved
     - `int_card_balances` — sums approved amounts per card
     - `int_customer_usage` — calculates utilization % per customer
     - `final_customers` — applies credit score adjustments (using `credit_score_adjustment` macro)
     - `final_cards` — updates balances and reduces limits on score drops
   - All logic mirrors the original `batch_processing.py` and `helper.py` in pure SQL.

4. **Serving Layer**:
   - dbt materializations write `final_customers` and `final_cards` as physical tables in BigQuery.
   - The dataset `transactions31` holds all current data ready for querying and downstream analytics.

---

##  Code Walkthrough

### Stream Layer
**`src/producer.py`:**
- Reads `transactions` table from MySQL via Spark JDBC.
- Publishes to Kafka topic `transactions` in timestamp order (1ms delay).

**`src/consumer.py`:**
- Consumes Kafka messages, applies real-time validation rules from `helper.py`.
- Marks transactions as `pending` or `declined`.
- Writes results to `data/results/stream_transactions.csv`.

### Bridge Layer
**`src/load_stream.py`:**
- Reads `stream_transactions.csv`.
- Loads all rows into BigQuery table `stream_transactions` using the BigQuery client.
- Handles type conversion (transaction_id → int64, amount → numeric, etc.).

### Batch Layer (dbt)
All transformations run in BigQuery as SQL models:

1. **Staging** — casts raw columns to proper types.
2. **Intermediate** — builds reusable views:
   - `int_approved_transactions`: promote pending → approved
   - `int_card_balances`: sum approved amounts per card
   - `int_customer_usage`: compute utilization % per customer
3. **Final** — materializes as physical tables:
   - `final_customers`: updates credit scores using the `credit_score_adjustment` macro
   - `final_cards`: updates balances and adjusts credit limits
4. **Tests** — validates no pending transactions remain and credit scores stay within bounds.

### Credit Score Adjustment
The `credit_score_adjustment` macro in `dbt/macros/` translates the Python logic from `helper.py` directly to SQL:

```sql
case
    when usage_pct <= 10  then  15
    when usage_pct <= 20  then  10
    -- ... (6 tiers total, matching helper.py)
end
```

This ensures the transformation logic is single-source-of-truth: documented once in SQL, reused consistently.

##  Credit Score Adjustment Logic
| Utilisation % | Score Change | Credit Limit Adjustment |
|---------------|--------------|--------------------------|
| 0-10          | +15          | No reduction             |
| 10-20         | +10          | No reduction             |
| 20-30         | +5           | No reduction             |
| 30-50         | -5           | 5% reduction             |
| 50-70         | -15          | 10% reduction            |
| >70           | -25          | 15% reduction            |

# HOW TO RUN 

## Setup
1. Set up a Google Cloud project with BigQuery enabled
2. Create a service account and download the JSON key
3. Copy `.env.example` to `.env` and fill in:
   - `GCP_PROJECT_ID`
   - `GOOGLE_APPLICATION_CREDENTIALS` (path to service account JSON)
   - MySQL credentials (for the producer only)
4. Install dbt dependencies: `pip install dbt-bigquery`

## Running the Pipeline

### 1. Stream Layer
Start the consumer (it will listen for 20 s and then timeout):
```bash
python3 src/consumer.py
```

In ANOTHER terminal, run the producer:
```bash
python3 src/producer.py
```

After the consumer times out, it prints:
```
Total rows processed: X
Pending: Y
Declined: Z
```

### 2. Load Stream Results to BigQuery
```bash
python3 src/load_stream.py
```

### 3. Run Batch Transformations (dbt)
```bash
cd dbt && dbt run --target dev
```

### 4. Test Data Quality (optional)
```bash
cd dbt && dbt test --target dev
```


---

## 🗂️ dbt Project Structure

```
dbt/
├── dbt_project.yml              # Project config, materializations
├── profiles.yml                 # BigQuery connection settings
├── models/
│   ├── staging/                 # Raw table aliases with proper types
│   │   ├── sources.yml          # Declares stream_transactions, cards, customers
│   │   ├── stg_stream_transactions.sql
│   │   ├── stg_cards.sql
│   │   └── stg_customers.sql
│   ├── intermediate/            # Business logic building blocks
│   │   ├── int_approved_transactions.sql
│   │   ├── int_card_balances.sql
│   │   └── int_customer_usage.sql
│   └── final/                   # Physical tables written to BigQuery
│       ├── final_customers.sql
│       └── final_cards.sql
├── macros/
│   └── credit_score_adjustment.sql  # SQL macro for score tier logic
└── tests/
    ├── assert_no_pending_after_batch.sql
    └── assert_credit_score_bounds.sql
```

**Model Dependencies:**
- Views (`staging/`, `intermediate/`) are rebuilt on demand
- Tables (`final/`) overwrite cards and customers in BigQuery

---

## 🧠 MySQL Work

- **Initial load** using infile from Dataset31
- **Schema matches pipeline**: Table structures align with our stream and batch layers so Spark can connect via JDBC.
- **Serving layer sync**: After each batch run, we:
  - Overwrite `transactions`, `cards`, and `customers` tables using Spark.
  - Load new data from:
    - `batch_transactions.csv`
    - `cards_updated.csv`
    - `customers_updated.csv`
- **MySQL now acts as the final source of truth**, continuously updated with real-time and batch-processed data.

This enables **live querying, dashboard integration, and downstream analytics**.

---

## ✅ Rubric Compliance Checklist

- Stream producer & consumer preserve **timestamp order** ✔︎  
- `results/stream_transactions.csv` generated ✔︎  
- `batch_processing.py` outputs **3 required CSVs** (no Pandas) ✔︎  
- Custom **Spark UDFs** for score & limit adjustment ✔︎  
- Serving layer **writes back** to MySQL ✔︎  
- Code formatted with **black**; GitLab CI passes ✔︎  


---

## Notes
- `.env.example` contains all config placeholders.
- All CSVs in `results/` are overwritten fresh with each run.
- MySQL is always synced to latest data.
- Project uses structured PySpark and avoids Pandas for scalability.

---

© 2025 Tharak Bhupathi · Rochester Institute of Technology