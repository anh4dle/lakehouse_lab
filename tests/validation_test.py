from datetime import date, datetime
from decimal import Decimal

import pytest
from pyspark.sql import Row
from pyspark.sql.types import (
    DateType,
    DecimalType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)
from src.utils.validation import validate_and_split_dataframe


FACT_ORDERS_SCHEMA = StructType(
    [
        StructField("event_id", StringType(), True),
        StructField("event_time", TimestampType(), True),
        StructField("customer_id", StringType(), True),
        StructField("order_id", StringType(), True),
        StructField("amount", DecimalType(18, 2), True),
        StructField("status", StringType(), True),
        StructField("items", IntegerType(), True),
        StructField("session_id", StringType(), True),
        StructField("promo_code", StringType(), True),
        StructField("_ingested_at", TimestampType(), True),
    ]
)

DAILY_ORDERS_SCHEMA = StructType(
    [
        StructField("report_date", DateType(), True),
        StructField("country", StringType(), True),
        StructField("order_count", LongType(), True),
        StructField("total_amount", DecimalType(18, 2), True),
        StructField("avg_order_value", DecimalType(18, 2), True),
        StructField("distinct_customers", LongType(), True),
    ]
)


def test_fact_customer_events_validation(spark_client):
    """Test validation, extra column retention (Bronze strict=False), and lag quarantine."""
    data = [
        Row(
            event_id="cust_evt_001",
            event_time=datetime(2026, 5, 1, 10, 0, 0),
            _ingested_at=datetime(2026, 5, 1, 10, 5, 0),
            source_metadata="raw_payload_v1",
        ),
        Row(
            event_id=None,
            event_time=datetime(2026, 5, 1, 10, 10, 0),
            _ingested_at=datetime(2026, 5, 1, 10, 15, 0),
            source_metadata=None,
        ),
        Row(
            event_id="cust_evt_002",
            event_time=None,
            _ingested_at=datetime(2026, 5, 1, 10, 20, 0),
            source_metadata=None,
        ),
        Row(
            event_id="cust_evt_003",
            event_time=datetime(2026, 5, 1, 10, 0, 0),
            _ingested_at=datetime(2026, 5, 1, 10, 10, 0),
            source_metadata="late_payload",
        ),
    ]
    df = spark_client.spark.createDataFrame(data)
    validated_df, quarantine_df = validate_and_split_dataframe(
        df, "iceberg.bronze.fact_customer_events"
    )

    assert validated_df.count() == 1
    assert quarantine_df.count() == 3
    assert "source_metadata" in validated_df.columns
    assert "dq_reasons" in quarantine_df.columns
    assert "lag_seconds" in quarantine_df.columns

    late_row = quarantine_df.filter("event_id = 'cust_evt_003'").collect()[0]
    assert late_row["dq_reasons"] == ["TIMELINESS_LATE_INGESTION"]
    assert late_row["lag_seconds"] == 600


def test_fact_orders_events_validation(spark_client):
    """Test validation, lag quarantine, and splitting for Bronze order events."""
    data = [
        Row(
            event_id="ord_evt_001",
            event_time=datetime(2026, 5, 1, 11, 0, 0),
            _ingested_at=datetime(2026, 5, 1, 11, 5, 0),
        ),
        Row(
            event_id=None,
            event_time=datetime(2026, 5, 1, 11, 10, 0),
            _ingested_at=datetime(2026, 5, 1, 11, 15, 0),
        ),
        Row(
            event_id="ord_evt_002",
            event_time=datetime(2026, 5, 1, 11, 0, 0),
            _ingested_at=datetime(2026, 5, 1, 11, 30, 0),
        ),
    ]
    df = spark_client.spark.createDataFrame(data)
    validated_df, quarantine_df = validate_and_split_dataframe(
        df, "iceberg.bronze.fact_orders_events"
    )

    assert validated_df.count() == 1
    assert quarantine_df.count() == 2


def test_dim_customer_validation(spark_client):
    """Test validation, extra column pruning (strict=True), and lag check for Silver dim_customer."""
    data = [
        Row(
            event_id="e1",
            event_time=datetime(2026, 5, 1, 12, 0, 0),
            customer_id="c100",
            name="Alice",
            email="alice@test.com",
            country="US",
            device_id="iphone_15",
            tier="gold",
            _ingested_at=datetime(2026, 5, 1, 12, 5, 0),
            unauthorized_extra_col="should_be_dropped",
        ),
        Row(
            event_id="e2",
            event_time=datetime(2026, 5, 1, 12, 0, 0),
            customer_id="c101",
            name="Bob",
            email="bob@test.com",
            country="VN",
            device_id="android_14",
            tier="silver",
            _ingested_at=datetime(2026, 5, 1, 12, 15, 0),
            unauthorized_extra_col="should_be_dropped",
        ),
    ]
    df = spark_client.spark.createDataFrame(data)
    validated_df, quarantine_df = validate_and_split_dataframe(
        df, "iceberg.silver.dim_customer"
    )

    assert validated_df.count() == 1
    assert quarantine_df.count() == 1
    assert "unauthorized_extra_col" not in validated_df.columns
    assert "unauthorized_extra_col" not in quarantine_df.columns

    q_row = quarantine_df.collect()[0]
    assert q_row["dq_reasons"] == ["TIMELINESS_LATE_INGESTION"]
    assert q_row["lag_seconds"] == 900


def test_fact_orders_validation(spark_client):
    """Test value constraints and combined business + lag failure reasons on fact_orders."""
    data = [
        Row(
            event_id="e1",
            event_time=datetime(2026, 5, 1, 12, 0, 0),
            customer_id="c100",
            order_id="ord_01",
            amount=Decimal("150.50"),
            status="completed",
            items=2,
            session_id="sess_abc",
            promo_code="SUMMER20",
            _ingested_at=datetime(2026, 5, 1, 12, 5, 0),
        ),
        Row(
            event_id="e2",
            event_time=datetime(2026, 5, 1, 12, 0, 0),
            customer_id=None,
            order_id="ord_02",
            amount=Decimal("50.00"),
            status="completed",
            items=1,
            session_id="sess_def",
            promo_code=None,
            _ingested_at=datetime(2026, 5, 1, 12, 5, 0),
        ),
        Row(
            event_id="e3",
            event_time=datetime(2026, 5, 1, 12, 0, 0),
            customer_id="c101",
            order_id="ord_03",
            amount=Decimal("-10.00"),
            status="failed",
            items=1,
            session_id="sess_ghi",
            promo_code=None,
            _ingested_at=datetime(2026, 5, 1, 12, 5, 0),
        ),
        Row(
            event_id="e4",
            event_time=datetime(2026, 5, 1, 12, 0, 0),
            customer_id="c102",
            order_id="ord_04",
            amount=Decimal("-5.00"),
            status="failed",
            items=1,
            session_id="sess_jkl",
            promo_code=None,
            _ingested_at=datetime(2026, 5, 1, 12, 20, 0),
        ),
    ]
    df = spark_client.spark.createDataFrame(data, schema=FACT_ORDERS_SCHEMA)
    validated_df, quarantine_df = validate_and_split_dataframe(
        df, "iceberg.silver.fact_orders"
    )

    assert validated_df.count() == 1
    assert quarantine_df.count() == 3

    both_failed = quarantine_df.filter("order_id = 'ord_04'").collect()[0]
    assert set(both_failed["dq_reasons"]) == {
        "BUSINESS_RULE_FAILED",
        "TIMELINESS_LATE_INGESTION",
    }
    assert both_failed["lag_seconds"] == 1200


def test_fact_orders_datatype_mismatch_raises(spark_client):
    """Strict equality check raises TypeError on any mismatched column type (e.g. decimal(38,18))."""
    data = [
        Row(
            event_id="e1",
            event_time=datetime(2026, 5, 1, 12, 0, 0),
            customer_id="c100",
            order_id="ord_01",
            amount=Decimal("150.50"),
            status="completed",
            items=2,
            session_id="sess_abc",
            promo_code="SUMMER20",
            _ingested_at=datetime(2026, 5, 1, 12, 5, 0),
        ),
    ]
    df = spark_client.spark.createDataFrame(data)

    with pytest.raises(TypeError, match="Datatype mismatch on 'amount'"):
        validate_and_split_dataframe(df, "iceberg.silver.fact_orders")


def test_daily_orders_by_country_validation(spark_client):
    """Gold tables lack event_time, so lag check is skipped and lag_seconds is NULL."""
    data = [
        Row(
            report_date=date(2026, 5, 1),
            country="US",
            order_count=150,
            total_amount=Decimal("12500.00"),
            avg_order_value=Decimal("83.33"),
            distinct_customers=120,
        ),
        Row(
            report_date=date(2026, 5, 1),
            country="JP",
            order_count=10,
            total_amount=Decimal("-500.00"),
            avg_order_value=Decimal("-50.00"),
            distinct_customers=8,
        ),
    ]
    df = spark_client.spark.createDataFrame(data, schema=DAILY_ORDERS_SCHEMA)
    validated_df, quarantine_df = validate_and_split_dataframe(
        df, "iceberg.gold.daily_orders_by_country"
    )

    assert validated_df.count() == 2
    assert quarantine_df.count() == 0
    assert "dq_reasons" in quarantine_df.columns
    assert "lag_seconds" in quarantine_df.columns
