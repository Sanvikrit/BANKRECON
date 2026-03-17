# Bank Transaction Pipeline — Step 1: Ingestion

"""Responsibilities:
- Read the raw CSV with a strict schema
- Rename columns to snake_case
- Cast columns to their correct data types
- Add audit metadata columns
- Expose the resulting DataFrame as `ingested_df` for the next stage"""

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField,
    StringType, IntegerType, DoubleType
)
from pyspark.sql.functions import col, to_date, to_timestamp
from config.settings import COLUMN_RENAME_MAP, DATA_PATH


class BankTransactionIngestion:
    """
    Reads the raw Bank_Transaction CSV, standardises column names,
    casts types, and attaches audit metadata.
    """

    # Read everything as strings first so no data is silently dropped
    RAW_SCHEMA = StructType([
        StructField("TransactionID",           StringType(), True),
        StructField("AccountID",               StringType(), True),
        StructField("TransactionAmount",       StringType(), True),
        StructField("TransactionDate",         StringType(), True),
        StructField("TransactionType",         StringType(), True),
        StructField("Location",                StringType(), True),
        StructField("DeviceID",                StringType(), True),
        StructField("IP Address",              StringType(), True),
        StructField("MerchantID",              StringType(), True),
        StructField("Channel",                 StringType(), True),
        StructField("CustomerAge",             StringType(), True),
        StructField("CustomerOccupation",      StringType(), True),
        StructField("TransactionDuration",     StringType(), True),
        StructField("LoginAttempts",           StringType(), True),
        StructField("AccountBalance",          StringType(), True),
        StructField("PreviousTransactionDate", StringType(), True),
    ])

    def __init__(self, spark: SparkSession, data_path: str):
        self.spark     = spark
        self.data_path = DATA_PATH

    # ── private helpers ──────────────────────────────────────────────────────

    def _read_raw(self) -> DataFrame:
        return (
            self.spark.read
            .option("header", True)
            .option("inferSchema", False)
            .option("mode", "PERMISSIVE")
            .option("nullValue", "NULL")
            .option("columnNameOfCorruptRecord", "_corrupt_record")
            .csv(self.data_path, self.RAW_SCHEMA)
        )

    def _rename_columns(self, df: DataFrame) -> DataFrame:
        for old_name, new_name in COLUMN_RENAME_MAP.items():
            df = df.withColumnRenamed(old_name, new_name)
        return df

    def _cast_types(self, df: DataFrame) -> DataFrame:
        return (
            df
            .withColumn("transaction_amount",       col("transaction_amount").cast(DoubleType()))
            .withColumn("account_balance",          col("account_balance").cast(DoubleType()))
            .withColumn("customer_age",             col("customer_age").cast(IntegerType()))
            .withColumn("transaction_duration",     col("transaction_duration").cast(IntegerType()))
            .withColumn("login_attempts",           col("login_attempts").cast(IntegerType()))
            .withColumn("transaction_date",     to_date((col("transaction_timestamp"))))
            .withColumn("previous_transaction_date",to_date((col("previous_transaction_timestamp"))))
        )

    def _add_audit_columns(self, df: DataFrame) -> DataFrame:
        return (
            df
            .withColumn("pipeline_stage", F.lit("ingestion"))
            .withColumn("ingested_at",    F.current_timestamp())
            .withColumn("version",        F.lit(1))
        )

    def _report_corrupt_records(self, df: DataFrame) -> None:
        if "_corrupt_record" not in df.columns:
            return
        bad_count = df.filter(col("_corrupt_record").isNotNull()).count()
        print(f"Corrupt records found: {bad_count}")

    # ── public entry point ───────────────────────────────────────────────────

    def run(self) -> DataFrame:
        """Execute all ingestion steps and return the clean DataFrame."""
        df = self._read_raw()
        self._report_corrupt_records(df)

        # Drop the corruption-tracking column before passing downstream
        if "_corrupt_record" in df.columns:
            df = df.filter(col("_corrupt_record").isNull()).drop("_corrupt_record")

        df = self._rename_columns(df)
        df = self._cast_types(df)
        df = self._add_audit_columns(df)
        return df