from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.types import (
    StringType,
    TimestampType,
    IntegerType,
    LongType,
    DecimalType,
    DateType,
)
from src.core.logger import get_logger
from pyspark.storagelevel import StorageLevel

logger = get_logger(__name__)
"""
- This class define the table schemas and the validation mode(strict or not)
- It stores functions to handle 4 cases in schema drift: sources have new columns, source missing columns, data type
mismatch between source and target, data values not adhere to business rules.
"""
# ============================================================
# BRONZE: fact_customer_events
# ============================================================

FACT_CUSTOMER_EVENTS = {
    "strict": False,
    "columns": {
        "event_id": {"dtype": StringType(), "nullable": True},
        "event_time": {"dtype": TimestampType(), "nullable": True},
        "_ingested_at": {"dtype": TimestampType(), "nullable": True},
    },
}

# ============================================================
# BRONZE: fact_orders_events
# ============================================================

FACT_ORDERS_EVENTS = {
    "strict": False,
    "columns": {
        "event_id": {"dtype": StringType(), "nullable": True},
        "event_time": {"dtype": TimestampType(), "nullable": True},
        "_ingested_at": {"dtype": TimestampType(), "nullable": True},
    },
}

# ============================================================
# SILVER: dim_customer
# ============================================================

DIM_CUSTOMER = {
    "strict": True,
    "columns": {
        "event_id": {"dtype": StringType(), "nullable": True},
        "event_time": {"dtype": TimestampType(), "nullable": True},
        "customer_id": {"dtype": StringType(), "nullable": True},
        "name": {"dtype": StringType(), "nullable": True},
        "email": {"dtype": StringType(), "nullable": True},
        "country": {"dtype": StringType(), "nullable": True},
        "device_id": {"dtype": StringType(), "nullable": True},
        "tier": {"dtype": StringType(), "nullable": True},
        "_ingested_at": {"dtype": TimestampType(), "nullable": True},
    },
}

# ============================================================
# SILVER: fact_orders
# ============================================================

FACT_ORDERS = {
    "strict": True,
    "columns": {
        "event_id": {"dtype": StringType(), "nullable": True},
        "event_time": {"dtype": TimestampType(), "nullable": True},
        "customer_id": {"dtype": StringType(), "nullable": False},
        "order_id": {"dtype": StringType(), "nullable": False},
        "amount": {"dtype": DecimalType(18, 2), "nullable": True},
        "status": {"dtype": StringType(), "nullable": True},
        "items": {"dtype": IntegerType(), "nullable": True},
        "session_id": {"dtype": StringType(), "nullable": True},
        "promo_code": {"dtype": StringType(), "nullable": True},
        "_ingested_at": {"dtype": TimestampType(), "nullable": True},
    },
}

# ============================================================
# GOLD: daily_orders_by_country
# ============================================================

DAILY_ORDERS_BY_COUNTRY = {
    "strict": True,
    "columns": {
        "report_date": {"dtype": DateType(), "nullable": True},
        "country": {"dtype": StringType(), "nullable": True},
        "order_count": {"dtype": LongType(), "nullable": True},
        "total_amount": {"dtype": DecimalType(18, 2), "nullable": True},
        "avg_order_value": {"dtype": DecimalType(18, 2), "nullable": True},
        "distinct_customers": {"dtype": LongType(), "nullable": True},
    },
}

# ============================================================
# Contract registry
# ============================================================

CONTRACTS = {
    "iceberg.bronze.fact_customer_events": FACT_CUSTOMER_EVENTS,
    "iceberg.bronze.fact_orders_events": FACT_ORDERS_EVENTS,
    "iceberg.silver.dim_customer": DIM_CUSTOMER,
    "iceberg.silver.fact_orders": FACT_ORDERS,
    "iceberg.gold.daily_orders_by_country": DAILY_ORDERS_BY_COUNTRY,
}


def get_contract(table_name: str) -> dict:
    """Return a contract definition by layer.table name."""
    try:
        return CONTRACTS[table_name]
    except KeyError:
        raise ValueError(
            f"Unknown table contract: {table_name!r}. "
            f"Available contracts: {list(CONTRACTS)}"
        ) from None


# ============================================================
# Native Validation & Drift Handlers
# ============================================================


def handle_missing_columns(df: DataFrame, contract: dict) -> DataFrame:
    """Detects missing columns against contract; halts pipeline if required, injects NULL if nullable."""
    schema_cols = contract["columns"]
    missing = [c for c in schema_cols if c not in df.columns]
    if not missing:
        return df

    required_missing = [c for c in missing if not schema_cols[c]["nullable"]]
    if required_missing:
        raise ValueError(f"🚨 Required columns missing from source: {required_missing}")

    for c in missing:
        col_type = schema_cols[c]["dtype"]
        df = df.withColumn(c, F.lit(None).cast(col_type))

    logger.warning("⚠️ Columns missing from source, filled with NULL: %s", missing)
    return df


def handle_datatype_drift(df: DataFrame, contract: dict) -> DataFrame:
    """Validates column types against the contract schema and raises on any mismatch."""
    schema_cols = contract["columns"]

    for col_name, col_config in schema_cols.items():
        if col_name not in df.columns:
            continue

        incoming_type = df.schema[col_name].dataType
        expected_type = col_config["dtype"]

        if incoming_type != expected_type:
            logger.error(
                "Datatype mismatch on '%s': %s -> %s",
                col_name,
                incoming_type.simpleString(),
                expected_type.simpleString(),
            )
            raise TypeError(
                f"Datatype mismatch on '{col_name}': "
                f"{incoming_type.simpleString()} -> {expected_type.simpleString()}"
            )
    return df


def handle_extra_cols(df: DataFrame, contract: dict) -> DataFrame:
    """
    Handles extra columns based on strictness (Bronze retains, Silver/Gold prune):
    1. Get the list of column from contract
    2. Find extra columns in DF that not in contract
    3. If contract enforce strict schema then only select column appear in contract
    """
    schema_cols = contract["columns"]
    contract_cols = list(schema_cols.keys())
    extra_cols = [c for c in df.columns if c not in contract_cols]

    if contract["strict"]:
        return df.select(*contract_cols)

    return df.select(*contract_cols, *extra_cols)


DEFAULT_MAX_LAG_SECONDS = 300  # 5 minutes


def _lag_condition(df: DataFrame, max_lag_seconds: int | None):
    """Returns (lag_seconds_col, is_timely_col) or (None, lit(True)) if not applicable."""
    if max_lag_seconds is None:
        return None, F.lit(True)
    if "event_time" not in df.columns:
        return None, F.lit(True)

    ingested_ts = (
        F.coalesce(F.col("_ingested_at"), F.current_timestamp())
        if "_ingested_at" in df.columns
        else F.current_timestamp()
    )
    lag_seconds = (
        F.unix_timestamp(ingested_ts) - F.unix_timestamp(F.col("event_time"))
    ).cast(LongType())

    # True when event_time is present and within SLA (null event_time is handled by completeness)
    is_timely = F.col("event_time").isNull() | (
        lag_seconds <= F.lit(int(max_lag_seconds))
    )
    return lag_seconds, is_timely


def validate_values_and_key_constraints(
    df: DataFrame,
    table_name: str,
    max_lag_seconds: int | None = None,
) -> tuple[DataFrame, DataFrame]:
    """
    Evaluates row-level business rules and ingestion lag, returning:
    - clean_df: original contract columns for valid, timely rows
    - quarantine_df: invalid or late rows with `dq_reasons` and `lag_seconds`
    """
    contract = get_contract(table_name)
    effective_lag_limit = (
        max_lag_seconds
        if max_lag_seconds is not None
        else contract.get("max_lag_seconds", DEFAULT_MAX_LAG_SECONDS)
    )

    if "silver.fact_orders" in table_name:
        rule_ok = (
            F.col("customer_id").isNotNull()
            & F.col("order_id").isNotNull()
            & (F.col("amount") >= F.lit(0))
            & (F.col("items") >= F.lit(0))
        )
    elif "fact_customer_events" in table_name or "fact_orders_events" in table_name:
        rule_ok = F.col("event_id").isNotNull() & F.col("event_time").isNotNull()
    else:
        rule_ok = F.lit(True)

    rule_ok = F.coalesce(rule_ok, F.lit(False))
    lag_seconds_col, timely_ok = _lag_condition(df, effective_lag_limit)
    timely_ok = F.coalesce(timely_ok, F.lit(False))

    reasons = [
        F.when(~rule_ok, F.lit("BUSINESS_RULE_FAILED")),
        F.when(~timely_ok, F.lit("TIMELINESS_LATE_INGESTION")),
    ]

    annotated = df.withColumn("_dq_reasons", F.array_compact(F.array(*reasons)))
    if lag_seconds_col is not None:
        annotated = annotated.withColumn("_lag_seconds", lag_seconds_col)
    else:
        annotated = annotated.withColumn("_lag_seconds", F.lit(None).cast(LongType()))

    clean_df = annotated.filter(F.size("_dq_reasons") == 0).drop(
        "_dq_reasons", "_lag_seconds"
    )

    quarantine_df = (
        annotated.filter(F.size("_dq_reasons") > 0)
        .withColumnRenamed("_dq_reasons", "dq_reasons")
        .withColumnRenamed("_lag_seconds", "lag_seconds")
    )

    logger.info(
        "Flag and Split validation completed for %s (max_lag_seconds=%s).",
        table_name,
        effective_lag_limit,
    )
    return clean_df, quarantine_df


# def validate_values_and_key_constraints(
#     df: DataFrame, table_name: str
# ) -> tuple[DataFrame, DataFrame]:
#     """
#     Evaluates row-level business rules and splits into clean and quarantine streams:
#     1. Create a new column is_valid to separate valid and invalid rows.
#     2. Evaluate is_valid based on conditional statements created from business rules.
#     3. Split into clean and quarantine df and return.
#     """
#     is_valid = F.lit(True)
#     if "silver.fact_orders" in table_name:
#         is_valid = (
#             F.col("customer_id").isNotNull()
#             & F.col("order_id").isNotNull()
#             & (F.col("amount") >= 0.0)
#             & (F.col("items") >= 0.0)
#         )
#     elif "fact_customer_events" in table_name or "fact_orders_events" in table_name:
#         is_valid = F.col("event_id").isNotNull() & F.col("event_time").isNotNull()

#     flagged_df = df.withColumn("_is_valid", F.coalesce(is_valid, F.lit(False)))

#     clean_df = flagged_df.filter(F.col("_is_valid") == True).drop("_is_valid")
#     quarantine_df = flagged_df.filter(F.col("_is_valid") == False).drop("_is_valid")

#     logger.info(
#         "Flag and Split validation completed successfully for table %s.", table_name
#     )
#     return clean_df, quarantine_df


def validate_and_split_dataframe(
    df: DataFrame, table_name: str
) -> tuple[DataFrame, DataFrame]:
    """
    Validates schema using native PySpark definitions, handles missing/drifted columns,
    and splits into (clean_df, quarantine_df).
    """
    if df is None:
        logger.info(
            "Empty dataframe passed to validate_and_split_dataframe for %s", table_name
        )
        return df, None

    contract = get_contract(table_name)

    # Apply native handlers
    df = handle_missing_columns(df, contract)
    df = handle_datatype_drift(df, contract)
    df = handle_extra_cols(df, contract)

    clean_df, quarantine_df = validate_values_and_key_constraints(df, table_name)
    return clean_df, quarantine_df
