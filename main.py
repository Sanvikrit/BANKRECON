from config.settings import setup_logging
setup_logging()
from pyspark.sql import SparkSession
from config.settings import DATA_PATH
from src.ingestion import BankTransactionIngestion
from src.cleaning import BankTransactionCleaning
from src.transformation import BankTransactionTransformation
from pyspark.sql import functions as F
import logging


def main():
    log = logging.getLogger(__name__)
    log.info("Pipeline started")
    
    
    spark = SparkSession.builder.appName("BankTransactionPipeline").getOrCreate()

    ingested_df  = BankTransactionIngestion(spark, DATA_PATH).run()
    cleaned_df   = BankTransactionCleaning(ingested_df).run()
    #results      = BankTransactionTransformation(cleaned_df).run()
    transformation = BankTransactionTransformation(cleaned_df)
    results        = transformation.run()

    # Unpack for easy reference in downstream cells
    enriched_df        = results["enriched_df"]
    daily_closing_df   = results["daily_closing_df"]
    daily_opening_df   = results["daily_opening_df"]
    monthly_closing_df = results["monthly_closing_df"]
    monthly_opening_df = results["monthly_opening_df"]
    account_summary_df = results["account_summary_df"]
    net_position_df    = results["net_position_df"]
    mom_balance_df     = results["mom_balance_df"]

    log.info("---Enriched sample---")
    log.info("%s",
    enriched_df.select(
        "account_id_masked", "transaction_label", "age_band",
        "transaction_date",  "transaction_month_name", "signed_amount"
    ).show(5))

    log.info("--- Daily closing balance ---")
    daily_opening_df.show(5)

    log.info("--- Daily closing balance ---")
    daily_closing_df.show(5)

    log.info("--- Monthly opening balance ---")
    monthly_opening_df.show(5)

    log.info("--- Monthly opening balance ---")
    monthly_closing_df.show(5)

    log.info("--- Account summary ---")
    account_summary_df.show(5)

    log.info("--- Net position ---")
    net_position_df.orderBy(F.col("net_signed_amount").desc()).show(5)

    log.info("--- Month-on-month balance change ---")
    mom_balance_df.show(5)

    spark.stop()

if __name__ == "__main__":
    main()