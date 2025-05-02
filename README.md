# Project-4 · Banking System with Lambda Architecture 💳⚡️  
*Dataset ID: `dataset_31` | Author: **Tharak Bhupathi** | Course: DSCI-644*


This repository contains an **end-to-end credit-card transaction platform** designed around a classic **Lambda Architecture**:

## Overview
This project implements a credit card transaction processing system using a **Lambda Architecture**, featuring:
- **Stream Layer**: Real-time processing and validation of transactions via Apache Kafka.
- **Batch Layer**: Periodic consolidation of transactions to update balances and credit scores.
- **Serving Layer**: Overwriting MySQL tables with the latest results for querying and reporting.

| Layer    | Goal                                              | Tech Stack                    |
|----------|---------------------------------------------------|-------------------------------|
| Stream   | Real-time validation & “pending’’ balance tracker | **Apache Kafka + Python**     |
| Batch    | Nightly settlement, credit-score & limit updates  | **PySpark**                   |
| Serving  | Makes latest results queryable in SQL             | **MySQL 8 + Python**          |


---

## 🔑 Prerequisites
- **Python 3.8+**  
- **Apache Kafka** (broker listening on `localhost:9092`)  
- **MySQL 8** (user able to `CREATE/DROP` databases)  
- **Java 8+** (required by Spark JDBC driver)  
- **Unix shell** (macOS/Linux or WSL)  


---

## 🛠️ Tools & Technologies
- **Kafka** – high-throughput stream queue  
- **Spark (Python API)** – large-scale batch analytics  
- **MySQL** – serving-layer RDBMS  
- **Python (3.10+)** – orchestration & business logic  
- **VS Code** – development IDE (see sidebar screenshot)  


---

## 📂 Project Structure

    project-4/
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
    │   ├── batch_processing.py         # PySpark nightly job
    │   ├── serving_layer.py            # Writes result CSVs → MySQL
    │   └── helper.py                   # Distance / score / limit utils
    ├── regeneration.sql                # One-shot schema & seed loader
    ├── .gitlab-ci.yml                  # Lint + unit-test pipeline
    ├── .env.example                    # Connection vars (git-ignored)
    └── README.md                       # ← this file


---
]
##  End-to-End Workflow

1. **Stream Layer**:
   - `producer.py` streams transactions in timestamp order from MySQL to Kafka (`transactions` topic).
   - `consumer.py` listens to this topic, validates transactions based on:
     - amount ≥ 50% of credit limit
     - zip code mismatch (customer vs merchant)
     - exceeding credit limit
   - All refunds and cancellations are automatically approved.
   - Validated transactions are saved as `stream_transactions.csv` with `approved`, `pending`, or `declined` status.

2. **Batch Layer**:
   - `batch_processing.py` runs nightly.
   - Approves all pending transactions.
   - Updates `current_balance` in `cards.csv` → `cards_updated.csv`.
   - Aggregates balances and credit limits per customer to compute usage %.
   - Applies score adjustments using `helpers.py` logic:
     - excellent usage (<10%) → +15
     - very high usage (>70%) → -25
   - Updates customer credit score and writes to `customers_updated.csv`.
   - Reduces credit limit (only if score dropped) and saves final `cards_updated.csv`.

3. **Serving Layer**:
   - `reload_to_mysql.py` pushes batch results to MySQL using `LOAD DATA INFILE`.
   - Tables are swapped atomically via `RENAME TABLE` for downtime-free refresh.
   - The database `transactions31` holds updated customers, cards, and transactions data ready for querying.

---

##  Code Walkthrough

### Stream Layer
**Producer Highlights:**
- Uses PySpark to read from MySQL.
- Sends one transaction at a time to Kafka with a delay.

**Consumer Highlights:**
- Consumes all transactions.
- Applies business rules from `helpers.py`.
- Tracks refunds, declines, and pending transactions.
- Saves results to `data/results/stream_transactions.csv`.

### Batch Layer
- Loads `stream_transactions.csv`.
- Marks all pending as approved.
- Updates `current_balance` per card using grouped sums.
- Calculates credit usage % and adjusts scores accordingly.
- Reduces credit limits only when scores drop using logic from `helpers.py`.

### Serving Layer
- Reloads updated data from `cards_updated.csv`, `customers_updated.csv`, `batch_transactions.csv` into SQL.
- Regenerates tables using `regeneration.sql` if needed.
- Uses `.env` variables for paths and credentials.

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

# 1. Stream Layer
# Start the consumer (it will listen for 20 s and then timeout)
#   → “Waiting for producer…” prompt appears
python3 src/consumer.py

# In ANOTHER terminal:
# Run the producer (0.001 s sleep between messages)
#   → “[PRODUCED] Transaction ID: …” and real-time declines appear
python3 src/producer.py

# After the consumer’s 20 s timeout, it prints:
#   Total rows processed: X
#   Pending: Y
#   Declined: Z
# (Adjust the timeout in consumer.py if needed)

# 2. Batch Layer
python3 src/batch_processing.py

# 3. Serving Layer
python3 src/serving_layer.py

# 4. (Optional) Full DB reset & reload—only after serving layer completes:
mysql -u root -p --local-infile=1 transactions31 < src/regeneration.sql


---

## 🔁 regeneration.sql – Full Database Reset & Reload

The `regeneration.sql` script is a **one-stop SQL file** designed to completely reset and reinitialize the MySQL database for this banking system. Here's what it does in detail:

- **Drops the existing database** (`transactions31`) to remove all previous data and schema changes.
- **Creates a fresh database** and switches to it.
- **Defines tables**: 
  - `transactions` (raw data from dataset)
  - `cards` (including credit limits, balances)
  - `customers` (with demographic and credit score data)
- **Loads all initial data** using high-performance `LOAD DATA INFILE` from `dataset_31`:
  - `transactions.csv`
  - `cards.csv`
  - `customers.csv`

This guarantees a clean, reproducible start before each full stream → batch → serve cycle.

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