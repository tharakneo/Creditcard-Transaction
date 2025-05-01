import csv
import json
import os
import re
from kafka import KafkaConsumer

# Paths
BASE_DIR = "/Users/tharakneo/project-4/data"
DATASET_DIR = os.path.join(BASE_DIR, "dataset_31")
RESULTS_DIR = os.path.join(BASE_DIR, "results")
CARDS_FILE = os.path.join(DATASET_DIR, "cards.csv")
CUSTOMERS_FILE = os.path.join(DATASET_DIR, "customers.csv")
OUTPUT_FILE = os.path.join(RESULTS_DIR, "stream_transactions.csv")


# === Helper Functions ===
def is_location_close_enough(zip1, zip2):
    if not zip1 or not zip2 or len(zip1) < 5 or len(zip2) < 5:
        return False
    if zip1[:1] != zip2[:1]:
        return False
    if zip1[:2] != zip2[:2]:
        return True
    return True


def extract_zip_from_address(address):
    if not address:
        return None
    m = re.search(r"\b\d{5}\b", address)
    return m.group(0) if m else None


def load_card_data():
    cards = {}
    with open(CARDS_FILE) as f:
        for row in csv.DictReader(f):
            cards[row["card_id"]] = {
                "customer_id": row["customer_id"],
                "credit_limit": float(row["credit_limit"]),
                "pending_balance": float(row["current_balance"]),
            }
    return cards


def load_customer_data():
    customers = {}
    with open(CUSTOMERS_FILE) as f:
        for row in csv.DictReader(f):
            customers[row["customer_id"]] = extract_zip_from_address(row["address"])
    return customers


def save_transaction(txn, status, writer):
    txn["status"] = status
    for k, v in txn.items():
        if v is None:
            txn[k] = ""
    writer.writerow(txn)


# === Main ===
def main():
    os.makedirs(RESULTS_DIR, exist_ok=True)
    cards = load_card_data()
    customers = load_customer_data()

    consumer = KafkaConsumer(
        "transactions",
        bootstrap_servers="localhost:9092",
        auto_offset_reset="earliest",
        consumer_timeout_ms=5000,
        value_deserializer=lambda m: json.loads(m.decode()),
    )

    print("[CONSUMER STARTED] Listening in real time…")

    seen_txns = set()
    total_count = 0
    declined_count = 0
    refund_count = 0
    refund_approved_count = 0

    with open(OUTPUT_FILE, "w", newline="") as f:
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
            total_count += 1

            try:
                cid = str(txn["card_id"])
                amount = float(txn["amount"])
            except (KeyError, ValueError):
                print(f"[ERROR] Bad txn data: {txn}")
                continue

            if cid not in cards:
                print(f"[WARNING] Unknown card {cid}, skipping Txn {tid}")
                continue

            info = cards[cid]
            ttype = txn.get("transaction_type", "").lower()

            # 1) refunds and cancellations → approved
            if ttype in ("refund", "cancellation"):
                refund_count += 1
                save_transaction(txn, "approved", writer)
                info[
                    "pending_balance"
                ] += amount  # subtracts from balance if amount is negative
                refund_approved_count += 1
                continue

            # 2) apply decline rules
            cz = customers.get(info["customer_id"])
            mz = extract_zip_from_address(txn.get("location", ""))
            reason = None

            if abs(amount) >= 0.5 * info["credit_limit"]:
                reason = "Amount ≥ 50% Credit Limit"
            elif not is_location_close_enough(cz, mz):
                reason = "Location Mismatch"
            elif (info["pending_balance"] + amount) > info["credit_limit"]:
                reason = "Exceeds Credit Limit"

            if reason:
                print(f"[DECLINED] {reason} – Card {cid}, Txn {tid}")
                save_transaction(txn, "declined", writer)
                declined_count += 1
            else:
                save_transaction(txn, "pending", writer)
                info["pending_balance"] += amount

    # final summary
    print("\n[SUMMARY]")
    print(f" Processed : {total_count} txns")
    print(f" Declined  : {declined_count}")
    print(f" Pending   : {total_count - declined_count - refund_approved_count}")
    print(f" Refunds   : {refund_count}")
    print(f" Refunds approved: {refund_approved_count}")
    print("\n[CONSUMER DONE]")


if __name__ == "__main__":
    main()
