# Bank Transaction Pipeline — Step 2: Cleaning

"""Responsibilities:
- Standardise string columns (trim, upper-case, collapse whitespace)
- Round decimal columns to 2 decimal places
- Remove duplicate transactions (dedup on `transaction_id`)
- Fill missing values with sensible defaults
- Flag rows whose numeric fields fall outside expected ranges

**Input:** `ingested_df` produced by `01_bank_transaction_ingestion.ipynb`  
**Output:** `cleaned_df` consumed by `03_bank_transaction_transformation.ipynb`"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, DoubleType, IntegerType
from pyspark.sql.functions import col
from config.settings import IDENTITY_COLUMNS, NULL_FILL_VALUES, NUMERIC_RANGE_RULES

class BankTransactionCleaning:
    """
    Applies all data-quality steps to the ingested DataFrame:
      1. String standardisation
      2. Decimal rounding
      3. Duplicate removal
      4. Null filling
      5. Out-of-range flagging
    """

    def __init__(self, df: DataFrame):
        self.df = df

    # ── private helpers ──────────────────────────────────────────────────────

    def _standardise_strings(self, df: DataFrame) -> DataFrame:
        """
        For every string column that is not an identity column:
        collapse multiple spaces → single space, trim leading/trailing
        whitespace, then upper-case the value.
        """
        string_cols = [
            f.name for f in df.schema.fields
            if isinstance(f.dataType, StringType)
            and f.name not in IDENTITY_COLUMNS
        ]
        for column in string_cols:
            df = (
                df
                .withColumn(column, F.regexp_replace(col(column), r"\s{2,}", " "))
                .withColumn(column, F.trim(col(column)))
                .withColumn(column, F.upper(col(column)))
            )
        return df

    def _round_decimals(self, df: DataFrame) -> DataFrame:
        """Round all DoubleType columns to 2 decimal places."""
        decimal_cols = [
            f.name for f in df.schema.fields
            if isinstance(f.dataType, DoubleType)
        ]
        for column in decimal_cols:
            df = df.withColumn(column, F.round(col(column), 2))
        return df

    def _remove_duplicates(self, df: DataFrame) -> DataFrame:
        """Drop rows where transaction_id is duplicated, keeping the first."""
        before = df.count()
        df     = df.dropDuplicates(["transaction_id"])
        after  = df.count()
        print(f"Duplicate removal: {before - after} rows dropped ({before} → {after})")
        return df

    def _fill_nulls(self, df: DataFrame) -> DataFrame:
        """
        Drop rows missing either identity key, then fill remaining nulls
        with type-appropriate defaults.
        """
        df = df.dropna(subset=list(IDENTITY_COLUMNS))

        # Build a column-name → fill-value dict for each type
        fill_map = {}
        for field in df.schema.fields:
            if field.name in IDENTITY_COLUMNS:
                continue
            if isinstance(field.dataType, StringType):
                fill_map[field.name] = NULL_FILL_VALUES["string"]
            elif isinstance(field.dataType, DoubleType):
                fill_map[field.name] = NULL_FILL_VALUES["double"]
            elif isinstance(field.dataType, IntegerType):
                fill_map[field.name] = NULL_FILL_VALUES["integer"]

        return df.fillna(fill_map)

    def _flag_out_of_range(self, df: DataFrame) -> DataFrame:
        """
        Add a boolean flag column `flag_<column>` for each numeric column
        whose value falls outside the defined acceptable range.
        Prints a summary of how many rows are flagged per column.
        """
        for column, (min_val, max_val) in NUMERIC_RANGE_RULES.items():
            flag_col = f"flag_{column}"
            df = df.withColumn(
                flag_col,
                (col(column) < min_val) | (col(column) > max_val)
            )
            flagged_count = df.filter(col(flag_col)).count()
            if flagged_count:
                print(f"  {flag_col}: {flagged_count} flagged rows")
        return df

    def _print_null_summary(self, df: DataFrame, label: str) -> None:
        """Print a one-row table of null counts for every column."""
        print(f"\nNull summary [{label}]:")
        df.select([
            F.count(F.when(col(c).isNull(), c)).alias(c)
            for c in df.columns
        ]).show(truncate=False)

    # ── public entry point ───────────────────────────────────────────────────

    def run(self) -> DataFrame:
        """Execute all cleaning steps in order and return the cleaned DataFrame."""
        df = self.df

        df = self._standardise_strings(df)
        df = self._round_decimals(df)
        df = self._remove_duplicates(df)

        self._print_null_summary(df, "before fill")
        df = self._fill_nulls(df)
        self._print_null_summary(df, "after fill")

        print("\nOut-of-range flags:")
        df = self._flag_out_of_range(df)

        return df