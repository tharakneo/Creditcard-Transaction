import os
from pyspark.sql import SparkSession
from dotenv import load_dotenv

load_dotenv()

# JDBC connection variables
MYSQL_USER = os.getenv("MYSQL_USER", "root")
MYSQL_PASSWORD = os.getenv("MYSQL_PASSWORD", "7tomatoes")
MYSQL_DB = os.getenv("MYSQL_DB", "transactions31")
JDBC_PATH = os.getenv(
    "MYSQL_CONNECTOR_PATH", "/Users/tharakneo/project-4/mysql-connector-j-9.1.0.jar"
)

# CSV result files to overwrite original tables
BASE_PATH = os.getenv("OUTPUT_PATH", "/Users/tharakneo/project-4/data/results")
CSV_TABLES = {
    "transactions": f"{BASE_PATH}/batch_transactions.csv",
    "cards": f"{BASE_PATH}/cards_updated.csv",
    "customers": f"{BASE_PATH}/customers_updated.csv",
}

# Start Spark session
spark = (
    SparkSession.builder.appName("ServingLayerLoader")
    .config("spark.jars", JDBC_PATH)
    .getOrCreate()
)

# Load each CSV and overwrite its table in MySQL
for table_name, csv_path in CSV_TABLES.items():
    print(f"\n[LOADING] {csv_path} → {MYSQL_DB}.{table_name}")

    df = spark.read.option("header", "true").csv(csv_path)

    print(f"→ Table: '{table_name}'")
    print(f"→ Columns: {df.columns}")
    print(f"→ Total Rows: {df.count()}")
    print("→ Sample Data:")
    df.show(5, truncate=False)

    df.write.format("jdbc").option(
        "url", f"jdbc:mysql://localhost:3306/{MYSQL_DB}"
    ).option("driver", "com.mysql.cj.jdbc.Driver").option("dbtable", table_name).option(
        "user", MYSQL_USER
    ).option(
        "password", MYSQL_PASSWORD
    ).mode(
        "overwrite"
    ).save()

    print(f"[DONE ✅] Table '{table_name}' updated.\n")

print("[SERVING LAYER COMPLETED 🚀]")
