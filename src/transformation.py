# Bank Transaction Pipeline — Step 3: Transformation

"""Responsibilities:
- Enrichment: mask account IDs, label transaction direction, bucket customer age
- Date features: month name, quarter, year, day-of-month, days-since-last-transaction
- Signed amount: negative for debits, positive for credits
- Daily & monthly opening / closing balances (window functions)
- Per-account net position and transaction summary
- Month-on-month balance change

**Input:** `cleaned_df` produced by `02_bank_transaction_cleaning.ipynb`  
**Output:** multiple analytical DataFrames ready for reporting or further loading"""

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.functions import col, when, expr, to_date

class BankTransactionTransformation:
    """
    Transforms the cleaned DataFrame into a set of analytical outputs:
      - enriched_df          : base table with all derived columns
      - daily_balances_df    : opening & closing balance per account per day
      - monthly_balances_df  : opening & closing balance per account per month
      - account_summary_df   : total debits, credits, txn count and averages
      - net_position_df      : running net signed amount per account
      - mom_balance_df       : month-on-month closing balance change
    """

    def __init__(self, df: DataFrame):
        self.df = df

    # ── enrichment ───────────────────────────────────────────────────────────

    def _add_enriched_columns(self, df: DataFrame) -> DataFrame:
        """Mask account IDs, label direction, bucket age, and add date features."""

        # Convert timestamp → date once for all subsequent date operations
        df = df.withColumn("transaction_date", to_date(col("transaction_date")))

        df = (
            df
            # Privacy masking
            .withColumn(
                "account_id_masked",
                F.concat(F.lit("****"), F.substring(col("account_id"), -4, 4))
            )
            # Transaction direction label
            .withColumn(
                "transaction_label",
                when(col("transaction_type") == "CREDIT", "Money_In")
                .when(col("transaction_type") == "DEBIT",  "Money_Out")
                .otherwise("Other")
            )
            # Age band
            .withColumn(
                "age_band",
                when(col("customer_age") < 50,  "18-49")
                .when(col("customer_age") < 90, "50-89")
                .otherwise("90+")
            )
            # Signed amount: debits are negative
            .withColumn(
                "signed_amount",
                when(col("transaction_type") == "DEBIT",
                     col("transaction_amount") * -1
                ).otherwise(col("transaction_amount"))
            )
            # Date parts
            .withColumn("transaction_year",    F.year(col("transaction_date")))
            .withColumn("transaction_month",   F.month(col("transaction_date")))
            .withColumn("transaction_month_name", F.date_format(col("transaction_date"), "MMMM"))
            .withColumn("transaction_quarter", F.concat(F.lit("Q"), F.quarter(col("transaction_date"))))
            .withColumn("transaction_day",     F.dayofmonth(col("transaction_date")))
            # Days since previous transaction (negative because prev date > txn date in source)
            .withColumn(
                "days_since_last_transaction",
                F.abs(F.datediff(col("transaction_date"), col("previous_transaction_date")))
            )
        )
        return df

    # ── balance helpers (window functions) ───────────────────────────────────

    def _balance_for_window(
        self,
        df: DataFrame,
        partition_cols: list,
        balance_alias: str,
        take_last: bool
    ) -> DataFrame:
        """
        Generic helper: rank rows within each partition, then keep only rank == 1
        to get either the first (opening) or last (closing) account balance.

        take_last=True  → closing balance (order DESC → rank 1 = most recent)
        take_last=False → opening balance (order ASC  → rank 1 = earliest)
        """
        order_dir = col("transaction_id").desc() if take_last else col("transaction_id").asc()
        window    = Window.partitionBy(*partition_cols).orderBy(order_dir)
        flag_col  = "_rank"

        return (
            df
            .withColumn(flag_col, F.row_number().over(window))
            .filter(col(flag_col) == 1)
            .drop(flag_col)
            .select(
                "transaction_date",
                "account_id",
                expr(f"account_balance as {balance_alias}")
            )
        )

    def _daily_balances(self, df: DataFrame):
        closing = self._balance_for_window(
            df, ["account_id", "transaction_date"], "closing_balance", take_last=True
        )
        opening = self._balance_for_window(
            df, ["account_id", "transaction_date"], "opening_balance", take_last=False
        )
        return closing, opening

    def _monthly_balances(self, df: DataFrame):
        closing = self._balance_for_window(
            df, ["account_id", "transaction_month", "transaction_year"],
            "closing_balance", take_last=True
        )
        opening = self._balance_for_window(
            df, ["account_id", "transaction_month", "transaction_year"],
            "opening_balance", take_last=False
        )
        return closing, opening

    # ── aggregations ─────────────────────────────────────────────────────────

    def _account_summary(self, df: DataFrame) -> DataFrame:
        """Per-account debit total, credit total, transaction count and averages."""
        return df.groupBy("account_id").agg(
            F.round(F.sum(
                when(col("transaction_type") == "DEBIT",  col("transaction_amount")).otherwise(0)
            ), 2).alias("total_debits"),
            F.round(F.sum(
                when(col("transaction_type") == "CREDIT", col("transaction_amount")).otherwise(0)
            ), 2).alias("total_credits"),
            F.count("transaction_id").alias("total_transactions"),
            F.round(F.avg(col("transaction_amount")), 2).alias("avg_transaction_amount"),
            F.min(col("transaction_amount")).alias("min_transaction_amount"),
            F.max(col("transaction_amount")).alias("max_transaction_amount"),
        )

    def _net_position(self, df: DataFrame) -> DataFrame:
        """Running net signed amount per account (total credits minus total debits)."""
        window = (
            Window.partitionBy("account_id")
            .rowsBetween(Window.unboundedPreceding, Window.unboundedFollowing)
        )
        return (
            df
            .withColumn("net_signed_amount", F.round(F.sum("signed_amount").over(window), 2))
            .select("account_id", "net_signed_amount")
            .dropDuplicates(["account_id"])
        )

    def _mom_balance_change(self, df: DataFrame) -> DataFrame:
        """
        Month-on-month closing balance change per account.
        Joins each month's closing balance with the previous month's closing balance
        and calculates the difference.
        """
        # Get monthly closing balance (one row per account/month)
        month_window = (
            Window
            .partitionBy("account_id", "transaction_month", "transaction_year")
            .orderBy(col("transaction_id").desc())
        )
        monthly = (
            df
            .withColumn("_rank", F.row_number().over(month_window))
            .filter(col("_rank") == 1)
            .drop("_rank")
            .select("account_id", "account_balance", "transaction_month", "transaction_year")
        )

        # Assign a sequential number per account ordered by most recent month first
        seq_window = (
            Window
            .partitionBy("account_id")
            .orderBy(col("transaction_year").desc(), col("transaction_month").desc())
        )
        monthly = monthly.withColumn("month_seq", F.row_number().over(seq_window))

        curr = monthly.alias("curr")
        prev = monthly.alias("prev")

        return (
            curr.join(
                prev,
                (col("curr.account_id")  == col("prev.account_id")) &
                (col("curr.month_seq")   == col("prev.month_seq") + 1),
                how="left"
            )
            .withColumn(
                "mom_balance_change",
                F.round(col("curr.account_balance") - col("prev.account_balance"), 2)
            )
            .select(
                col("curr.account_id"),
                col("curr.transaction_year").alias("year"),
                col("curr.transaction_month").alias("month"),
                col("curr.account_balance").alias("closing_balance"),
                col("mom_balance_change"),
            )
        )

    # ── public entry point ───────────────────────────────────────────────────

    def run(self):
        """
        Execute all transformation steps.

        Returns a dict with keys:
          enriched_df, daily_closing_df, daily_opening_df,
          monthly_closing_df, monthly_opening_df,
          account_summary_df, net_position_df, mom_balance_df
        """
        enriched = self._add_enriched_columns(self.df)

        daily_closing,   daily_opening   = self._daily_balances(enriched)
        monthly_closing, monthly_opening = self._monthly_balances(enriched)
        account_summary  = self._account_summary(enriched)
        net_position     = self._net_position(enriched)
        mom_balance      = self._mom_balance_change(enriched)


        return {
            "enriched_df":         enriched,
            "daily_closing_df":    daily_closing,
            "daily_opening_df":    daily_opening,
            "monthly_closing_df":  monthly_closing,
            "monthly_opening_df":  monthly_opening,
            "account_summary_df":  account_summary,
            "net_position_df":     net_position,
            "mom_balance_df":      mom_balance,
        }
    