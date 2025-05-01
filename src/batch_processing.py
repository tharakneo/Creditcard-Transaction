import os
import shutil
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, sum as spark_sum, udf, coalesce, lit
from pyspark.sql.types import IntegerType, FloatType
from dotenv import load_dotenv

load_dotenv()


# ✅ Top-level UDF (NOT in class)
def credit_score_adjustment(usage):
    try:
        usage = float(usage)
    except:
        return 0
    return (
        -25
        if usage > 70
        else (
            15
            if usage <= 10
            else 10 if usage <= 20 else 5 if usage <= 30 else -5 if usage <= 50 else -15
        )
    )


def new_credit_limit(old, change):
    if change >= 0:
        return old
    return round(old * (0.85 if change <= -20 else 0.90 if change <= -10 else 0.95), -2)


class BatchProcessor:
    def __init__(self):
        self.spark = SparkSession.builder.appName("BatchProcessing").getOrCreate()
        BASE = os.getenv("OUTPUT_PATH")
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
        for file in os.listdir(temp_dir):
            if file.startswith("part-") and file.endswith(".csv"):
                shutil.move(os.path.join(temp_dir, file), final_path)
        shutil.rmtree(temp_dir)

    def run(self):
        # Step 1: Approve Pending
        stream_df = self.spark.read.option("header", True).csv(self.stream_file)
        batch_df = stream_df.withColumn(
            "status",
            when(col("status") == "pending", "approved").otherwise(col("status")),
        )
        batch_df.coalesce(1).write.mode("overwrite").option("header", True).csv(
            "temp_batch"
        )
        self._save_single_csv("temp_batch", self.batch_file)

        # Step 2: Update Card Balances
        cards_df = self.spark.read.option("header", True).csv(self.cards_file)
        approved = batch_df.filter(col("status") == "approved")
        card_sums = approved.groupBy("card_id").agg(
            spark_sum(col("amount").cast("float")).alias("total_amount")
        )

        cards_updated = (
            cards_df.join(card_sums, "card_id", "left")
            .withColumn(
                "current_balance",
                col("current_balance").cast("float")
                + when(col("total_amount").isNull(), 0.0).otherwise(
                    col("total_amount")
                ),
            )
            .drop("total_amount")
        )
        cards_updated.coalesce(1).write.mode("overwrite").option("header", True).csv(
            "temp_cards"
        )
        self._save_single_csv("temp_cards", self.cards_updated)

        # Step 3: Proper usage % by total balance / total limit
        customers_df = self.spark.read.option("header", True).csv(self.customers_file)

        cards_grouped = cards_updated.groupBy("customer_id").agg(
            spark_sum(col("current_balance").cast("float")).alias("total_balance"),
            spark_sum(col("credit_limit").cast("float")).alias("total_limit"),
        )
        cards_grouped = cards_grouped.withColumn(
            "usage_percent", (col("total_balance") / col("total_limit")) * 100
        )

        score_udf = udf(credit_score_adjustment, IntegerType())
        usage_by_customer = cards_grouped.withColumn(
            "score_change", score_udf(col("usage_percent"))
        )

        customers_updated = customers_df.join(
            usage_by_customer.select("customer_id", "score_change"),
            "customer_id",
            "left",
        )
        customers_updated = customers_updated.withColumn(
            "credit_score",
            (col("credit_score").cast("int") + coalesce(col("score_change"), lit(0))),
        )

        customers_updated.coalesce(1).write.mode("overwrite").option(
            "header", True
        ).csv("temp_customers")
        self._save_single_csv("temp_customers", self.customers_updated)

        # Step 4: Adjust Credit Limits Based on Score Change
        original_df = customers_df.select(
            "customer_id", col("credit_score").cast("int").alias("original_score")
        )
        updated_df = customers_updated.select(
            "customer_id", col("credit_score").cast("int").alias("updated_score")
        )

        score_change_df = updated_df.join(
            original_df, "customer_id", "left"
        ).withColumn("score_change", col("updated_score") - col("original_score"))

        limit_udf = udf(new_credit_limit, FloatType())
        limit_df = (
            cards_updated.join(
                score_change_df.select("customer_id", "score_change"),
                "customer_id",
                "left",
            )
            .withColumn(
                "credit_limit",
                limit_udf(col("credit_limit").cast("float"), col("score_change")),
            )
            .drop("score_change")
        )

        limit_df.coalesce(1).write.mode("overwrite").option("header", True).csv(
            "temp_cards_final"
        )
        self._save_single_csv("temp_cards_final", self.cards_updated)

        print("[BATCH PROCESSING COMPLETE ✅]")


if __name__ == "__main__":
    BatchProcessor().run()
