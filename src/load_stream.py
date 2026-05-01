"""
Loads stream_transactions.csv into BigQuery after the Kafka consumer finishes.
Replaces the missing CSV→database bridge that existed in the old MySQL pipeline.
"""

import os
import csv
from dotenv import load_dotenv
from google.cloud import bigquery

load_dotenv()

PROJECT_ID = os.environ["GCP_PROJECT_ID"]
DATASET = os.getenv("BQ_DATASET", "transactions31")
TABLE = f"{PROJECT_ID}.{DATASET}.stream_transactions"

BASE_DIR = os.getenv("OUTPUT_PATH", "/Users/tharakneo/project-4/data/results")
CSV_PATH = os.path.join(BASE_DIR, "stream_transactions.csv")


def load_rows(csv_path):
    rows = []
    with open(csv_path, newline="") as f:
        for row in csv.DictReader(f):
            rows.append(
                {
                    "transaction_id": int(row["transaction_id"]),
                    "card_id": int(row["card_id"]),
                    "merchant_name": row["merchant_name"],
                    "timestamp": row["timestamp"] or None,
                    "amount": float(row["amount"]),
                    "location": row["location"] or None,
                    "transaction_type": row["transaction_type"],
                    "related_transaction_id": (
                        int(row["related_transaction_id"])
                        if row.get("related_transaction_id")
                        else None
                    ),
                    "status": row["status"],
                }
            )
    return rows


def main():
    client = bigquery.Client(project=PROJECT_ID)

    print(f"[LOAD] Reading {CSV_PATH}")
    rows = load_rows(CSV_PATH)
    print(f"[LOAD] {len(rows)} rows read")

    job_config = bigquery.LoadJobConfig(
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
    )

    job = client.load_table_from_json(rows, TABLE, job_config=job_config)
    job.result()

    print(f"[DONE ✅] {len(rows)} rows loaded into {TABLE}")


if __name__ == "__main__":
    main()
