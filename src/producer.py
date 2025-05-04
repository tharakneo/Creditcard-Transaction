import os
import time
import json
from decimal import Decimal
from datetime import datetime
from kafka import KafkaProducer
from pyspark.sql import SparkSession
from dotenv import load_dotenv

load_dotenv()


class StreamProducer:
    def __init__(self):
        self.spark = (
            SparkSession.builder.appName("ProducerApp")
            .config("spark.jars", os.getenv("MYSQL_CONNECTOR_PATH"))
            .getOrCreate()
        )

        self.producer = KafkaProducer(
            bootstrap_servers="localhost:9092",
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        )

    def run(self):
        transactions_df = (
            self.spark.read.format("jdbc")
            .option("url", os.getenv("MYSQL_URL"))
            .option("dbtable", os.getenv("TRANSACTIONS_TABLE"))
            .option("user", os.getenv("MYSQL_USER"))
            .option("password", os.getenv("MYSQL_PASSWORD"))
            .option("driver", "com.mysql.cj.jdbc.Driver")
            .load()
        )

        for row in transactions_df.orderBy("timestamp").collect():
            txn_dict = {
                k: (
                    float(v)
                    if isinstance(v, Decimal)
                    else (
                        v.strftime("%Y-%m-%d %H:%M:%S")
                        if isinstance(v, datetime)
                        else v
                    )
                )
                for k, v in row.asDict().items()
            }
            self.producer.send("transactions", txn_dict)
            print(f"[PRODUCED] Transaction ID: {txn_dict['transaction_id']}")
            time.sleep(0.001)

        self.producer.flush()
        self.producer.close()
        print("[PRODUCER FINISHED]")


if __name__ == "__main__":
    StreamProducer().run()
