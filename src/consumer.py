import os
import re
import json
import csv
import mysql.connector
from kafka import KafkaConsumer
from kafka.admin import KafkaAdminClient, NewTopic
from dotenv import load_dotenv

load_dotenv()

# === Constants ===
KAFKA_TOPIC = "transactions"
BOOTSTRAP_SERVERS = "localhost:9092"

# === Paths & DB Config ===
BASE_DIR = "/Users/tharakneo/project-4/data"
RESULTS_DIR = os.path.join(BASE_DIR, "results")

MYSQL_HOST = os.getenv("MYSQL_HOST", "localhost")
MYSQL_DB = os.getenv("MYSQL_DB", "transactions31")
MYSQL_USER = os.getenv("MYSQL_USER", "root")
MYSQL_PASSWORD = os.getenv("MYSQL_PASSWORD", "")
MYSQL_PORT = int(os.getenv("MYSQL_PORT", 3306))


def reset_kafka_topic():
    try:
        admin = KafkaAdminClient(bootstrap_servers=BOOTSTRAP_SERVERS)
        admin.delete_topics([KAFKA_TOPIC])
        admin.create_topics(
            [NewTopic(name=KAFKA_TOPIC, num_partitions=1, replication_factor=1)]
        )
        print(f"[KAFKA RESET] Topic '{KAFKA_TOPIC}' has been reset.")
    except Exception as e:
        print(f"[KAFKA WARNING] Could not reset topic '{KAFKA_TOPIC}': {e}")


def extract_zip_from_address(address):
    if not address:
        return None
    m = re.search(r"\b\d{5}\b", address)
    return m.group(0) if m else None


def is_location_close_enough(zip1, zip2):
    if not zip1 or not zip2 or len(zip1) < 5 or len(zip2) < 5:
        return False
    if zip1[:1] != zip2[:1]:
        return False
    if zip1[:2] != zip2[:2]:
        return True
    return True


def load_card_data():
    conn = mysql.connector.connect(
        host=MYSQL_HOST,
        port=MYSQL_PORT,
        user=MYSQL_USER,
        password=MYSQL_PASSWORD,
        database=MYSQL_DB,
    )
    cursor = conn.cursor(dictionary=True)
    cursor.execute(
        """
        SELECT card_id, customer_id,
               CAST(credit_limit AS DECIMAL(10,2)) AS credit_limit,
               CAST(current_balance AS DECIMAL(10,2)) AS current_balance
          FROM cards
    """
    )
    cards = {
        row["card_id"]: {
            "customer_id": row["customer_id"],
            "credit_limit": float(row["credit_limit"]),
            "pending_balance": float(row["current_balance"]),
        }
        for row in cursor
    }
    cursor.close()
    conn.close()
    return cards


def load_customer_data():
    conn = mysql.connector.connect(
        host=MYSQL_HOST,
        port=MYSQL_PORT,
        user=MYSQL_USER,
        password=MYSQL_PASSWORD,
        database=MYSQL_DB,
    )
    cursor = conn.cursor(dictionary=True)
    cursor.execute("SELECT customer_id, address FROM customers")
    customers = {
        row["customer_id"]: extract_zip_from_address(row["address"]) for row in cursor
    }
    cursor.close()
    conn.close()
    return customers


def save_transaction(txn, status, writer, status_counts):
    txn["status"] = status
    for k, v in txn.items():
        if v is None:
            txn[k] = ""
    writer.writerow(txn)
    status_counts[status] = status_counts.get(status, 0) + 1


def main():
    reset_kafka_topic()
    os.makedirs(RESULTS_DIR, exist_ok=True)

    cards = load_card_data()
    customers = load_customer_data()

    # consumer_timeout_ms=10000 => stop iteration after 10s of no new data
    consumer = KafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        group_id="txn-consumer-group",
        consumer_timeout_ms=20000,
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
    )

    print("[CONSUMER STARTED] Waiting for producer…")

    seen_txns = set()
    status_counts = {"pending": 0, "declined": 0}

    output_path = os.path.join(RESULTS_DIR, "stream_transactions.csv")
    with open(output_path, "w", newline="") as f:
        fieldnames = [
            "transaction_id",
            "card_id",
            "merchant_name",
            "timestamp",
            "amount",
            "location",
            "transaction_type",
            "related_transaction_id",
            "status",
        ]
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()

        for msg in consumer:
            txn = msg.value
            tid = str(txn.get("transaction_id"))
            if tid in seen_txns:
                continue
            seen_txns.add(tid)

            cid = str(txn.get("card_id", ""))
            try:
                amount = float(txn.get("amount", 0))
            except ValueError:
                print(f"[ERROR] Bad amount in txn: {txn}")
                continue

            if cid not in cards:
                print(f"[WARNING] Unknown card {cid}, skipping Txn {tid}")
                continue

            info = cards[cid]
            ttype = txn.get("transaction_type", "").lower()

            # Refunds & cancellations → pending
            if ttype in ("refund", "cancellation"):
                save_transaction(txn, "pending", writer, status_counts)
                info["pending_balance"] += amount
                continue

            cz = customers.get(info["customer_id"])
            mz = extract_zip_from_address(txn.get("location", ""))
            reason = None

            if abs(amount) >= 0.5 * info["credit_limit"]:
                reason = "Amount ≥ 50% Credit Limit"
            elif not is_location_close_enough(cz, mz):
                reason = "Location Mismatch"
            elif info["pending_balance"] + amount > info["credit_limit"]:
                reason = "Exceeds Credit Limit"

            if reason:
                print(f"[DECLINED] {reason} – Card {cid}, Txn {tid}")
                save_transaction(txn, "declined", writer, status_counts)
            else:
                save_transaction(txn, "pending", writer, status_counts)
                info["pending_balance"] += amount

    total = sum(status_counts.values())
    print("\n[TIMEOUT] No messages for 10s — ending consumption.")
    print(f" Total rows processed: {total}")
    print(f" Pending: {status_counts.get('pending', 0)}")
    print(f" Declined: {status_counts.get('declined', 0)}")
    print("[CONSUMER DONE ✅]")


if __name__ == "__main__":
    main()
