import logging
import os
from datetime import datetime

LOG_DIR  = "logs"
LOG_FILE = os.path.join(LOG_DIR, f"pipeline_{datetime.now().strftime('%Y%m%d_%H%M%S')}.log")

def setup_logging():
    os.makedirs(LOG_DIR, exist_ok=True)

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
        handlers=[
            logging.FileHandler(LOG_FILE),    # saves to logs/pipeline_20240317_142301.log
            logging.StreamHandler()           # still prints to terminal
        ]
    )


# ── Configuration ────────────────────────────────────────────────────────────

DATA_PATH = r"C:\Users\shris\.cache\kagglehub\datasets\mrmars1010\iphone-customer-reviews-nlp\versions\1\Bank_Transaction.csv"

# Maps raw CSV column names -> snake_case names used throughout the pipeline
COLUMN_RENAME_MAP = {
    "TransactionID":          "transaction_id",
    "AccountID":              "account_id",
    "TransactionAmount":      "transaction_amount",
    "TransactionDate":        "transaction_timestamp",
    "TransactionType":        "transaction_type",
    "Location":               "location",
    "DeviceID":               "device_id",
    "IP Address":             "ip_address",
    "MerchantID":             "merchant_id",
    "Channel":                "channel",
    "CustomerAge":            "customer_age",
    "CustomerOccupation":     "customer_occupation",
    "TransactionDuration":    "transaction_duration",
    "LoginAttempts":          "login_attempts",
    "AccountBalance":         "account_balance",
    "PreviousTransactionDate":"previous_transaction_timestamp",
}

 # Columns whose values should never be touched (primary / foreign keys)
IDENTITY_COLUMNS = {"transaction_id", "account_id"}

 # Acceptable value ranges for numeric fields
 # Format: column_name -> (min_inclusive, max_inclusive)
NUMERIC_RANGE_RULES = {
    "transaction_amount":    (0.01, 10_000_000),
    "customer_age":          (18,   100),
    "transaction_duration":  (1,    3_600),
    "login_attempts":        (1,    20),
}

# Fill values used when a non-key column is NULL
NULL_FILL_VALUES = {
    "string":  "UNKNOWN",
    "double":  0.00,
    "integer": 0,
}