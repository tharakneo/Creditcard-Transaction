import os
import shutil
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    when,
    sum as spark_sum,
    coalesce,
    lit,
    abs as spark_abs,
    round as spark_round,
)
from pyspark.sql.types import IntegerType, FloatType
from dotenv import load_dotenv

load_dotenv()


class BatchProcessor:
    def __init__(self):
        self.spark = SparkSession.builder.appName("BatchProcessing").getOrCreate()
        BASE = os.getenv("OUTPUT_PATH", "/Users/tharakneo/project-4/data/results")
        DS = os.path.join(BASE, "../dataset_31")

        self.stream_file = os.path.join(BASE, "stream_transactions.csv")
        self.batch_file = os.path.join(BASE, "batch_transactions.csv")
        self.cards_file = os.path.join(DS, "cards.csv")
        self.cards_updated = os.path.join(BASE, "cards_updated.csv")
        self.customers_file = os.path.join(DS, "customers.csv")
        self.customers_updated = os.path.join(BASE, "customers_updated.csv")

    def _save_single_csv(self, temp_dir, final_path):
        if os.path.exists(final_path):
            os.remove(final_path)
        for f in os.listdir(temp_dir):
            if f.startswith("part-") and f.endswith(".csv"):
                shutil.move(os.path.join(temp_dir, f), final_path)
        shutil.rmtree(temp_dir)

    def run(self):
        # Step 1: Read broken stream file with multiLine to parse related_transaction_id and status correctly
        stream_df = (
            self.spark.read.option("header", True)
            .option("inferSchema", True)
            .option("multiLine", True)
            .option("quote", '"')
            .option("escape", '"')
            .csv(self.stream_file)
        )

        # Approve all pending
        batch_df = stream_df.withColumn(
            "status",
            when(col("status") == "pending", "approved").otherwise(col("status")),
        )

        # Write clean single CSV with proper quoting
        temp_batch = "temp_batch"
        batch_df.select(
            "transaction_id",
            "card_id",
            "merchant_name",
            "timestamp",
            "amount",
            "location",
            "transaction_type",
            "related_transaction_id",
            "status",
        ).coalesce(1).write.mode("overwrite").option("header", True).option(
            "quote", '"'
        ).option(
            "escape", '"'
        ).option(
            "multiLine", False
        ).csv(
            temp_batch
        )
        self._save_single_csv(temp_batch, self.batch_file)

        # Step 2: Update Card Balances and round to 2 decimals
        cards_df = (
            self.spark.read.option("header", True)
            .option("inferSchema", True)
            .csv(self.cards_file)
        )
        approved = batch_df.filter(col("status") == "approved")
        card_sums = approved.groupBy("card_id").agg(
            spark_sum(col("amount").cast("float")).alias("total_amount")
        )
        cards_updated_df = (
            cards_df.join(card_sums, "card_id", "left")
            .withColumn(
                "current_balance",
                col("current_balance").cast("float")
                + coalesce(col("total_amount"), lit(0.0)),
            )
            .drop("total_amount")
            .withColumn("current_balance", spark_round(col("current_balance"), 2))
        )
        temp_cards = "temp_cards"
        cards_updated_df.coalesce(1).write.mode("overwrite").option("header", True).csv(
            temp_cards
        )
        self._save_single_csv(temp_cards, self.cards_updated)

        # Step 3: Update Customer Credit Score (drop score_change)
        customers_df = (
            self.spark.read.option("header", True)
            .option("inferSchema", True)
            .csv(self.customers_file)
        )
        # Compute usage percentage
        grouped = cards_updated_df.groupBy("customer_id").agg(
            spark_sum(col("current_balance").cast("float")).alias("total_balance"),
            spark_sum(col("credit_limit").cast("float")).alias("total_limit"),
        )
        usage = grouped.withColumn(
            "usage_percent", (col("total_balance") / col("total_limit")) * 100
        )

        # Define UDF for score change
        def score_change_fn(usage):
            u = float(usage or 0)
            return (
                -25
                if u > 70
                else (
                    15
                    if u <= 10
                    else 10 if u <= 20 else 5 if u <= 30 else -5 if u <= 50 else -15
                )
            )

        score_udf = self.spark.udf.register("score_udf", score_change_fn, IntegerType())
        usage_change = usage.withColumn("score_change", score_udf(col("usage_percent")))
        cust_updated = (
            customers_df.join(
                usage_change.select("customer_id", "score_change"),
                "customer_id",
                "left",
            )
            .withColumn(
                "credit_score",
                col("credit_score").cast("int") + coalesce(col("score_change"), lit(0)),
            )
            .drop("score_change")
        )
        temp_customers = "temp_customers"
        cust_updated.coalesce(1).write.mode("overwrite").option("header", True).csv(
            temp_customers
        )
        self._save_single_csv(temp_customers, self.customers_updated)

        # Step 4: Adjust Credit Limits
        orig_scores = customers_df.select(
            "customer_id", col("credit_score").cast("int").alias("orig_score")
        )
        new_scores = cust_updated.select(
            "customer_id", col("credit_score").cast("int").alias("new_score")
        )
        score_diff = new_scores.join(orig_scores, "customer_id").withColumn(
            "score_change", col("new_score") - col("orig_score")
        )

        def limit_fn(limit, change):
            if change >= 0:
                return limit
            return float(
                round(
                    limit
                    * (0.85 if change <= -20 else 0.90 if change <= -10 else 0.95),
                    -2,
                )
            )

        limit_udf = self.spark.udf.register("limit_udf", limit_fn, FloatType())
        final_cards = (
            cards_updated_df.join(
                score_diff.select("customer_id", "score_change"), "customer_id", "left"
            )
            .withColumn(
                "credit_limit", limit_udf(col("credit_limit"), col("score_change"))
            )
            .drop("score_change")
        )
        temp_cards_final = "temp_cards_final"
        final_cards.coalesce(1).write.mode("overwrite").option("header", True).csv(
            temp_cards_final
        )
        self._save_single_csv(temp_cards_final, self.cards_updated)

        print("[BATCH PROCESSING COMPLETE ✅]")


if __name__ == "__main__":
    BatchProcessor().run()
