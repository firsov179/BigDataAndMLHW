import io
import pandas as pd
import boto3
from botocore.client import Config
from sqlalchemy import create_engine
import logging

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger(__name__)

PG_URL = "postgresql://admin:admin@postgres:5432/oildb"
MINIO_ENDPOINT = "http://minio:9000"
BUCKET = "oil-data"


def get_engine():
    return create_engine(PG_URL)


def get_s3():
    return boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id="minioadmin",
        aws_secret_access_key="minioadmin",
        config=Config(signature_version="s3v4"),
        region_name="us-east-1",
    )


def ensure_bucket(s3):
    existing = [b["Name"] for b in s3.list_buckets()["Buckets"]]
    if BUCKET not in existing:
        s3.create_bucket(Bucket=BUCKET)
        log.info(f"Bucket '{BUCKET}' created.")


def upload_parquet(s3, df: pd.DataFrame, key: str):
    buf = io.BytesIO()
    df.to_parquet(buf, index=False, engine="pyarrow")
    buf.seek(0)
    s3.put_object(Bucket=BUCKET, Key=key, Body=buf.getvalue())
    log.info(f"Uploaded s3://{BUCKET}/{key} ({len(df)} rows)")


def export_by_date(engine, s3, table: str, date_col: str):
    df = pd.read_sql(f"SELECT * FROM {table}", engine)
    df[date_col] = pd.to_datetime(df[date_col])
    for date, group in df.groupby(df[date_col].dt.date):
        key = f"{table}/date={date}/data.parquet"
        upload_parquet(s3, group, key)


def export_full(engine, s3, table: str):
    df = pd.read_sql(f"SELECT * FROM {table}", engine)
    upload_parquet(s3, df, f"{table}/full/data.parquet")


def main():
    engine = get_engine()
    s3 = get_s3()
    ensure_bucket(s3)

    log.info("=== ETL start ===")
    export_by_date(engine, s3, "production", "date")
    export_by_date(engine, s3, "well_targets", "date")
    export_by_date(engine, s3, "deliveries", "date")

    df = pd.read_sql("SELECT * FROM well_telemetry", engine)
    df["timestamp"] = pd.to_datetime(df["timestamp"])
    for date, group in df.groupby(df["timestamp"].dt.date):
        upload_parquet(s3, group, f"well_telemetry/date={date}/data.parquet")

    df = pd.read_sql("SELECT * FROM pump_sensors", engine)
    df["timestamp"] = pd.to_datetime(df["timestamp"])
    for date, group in df.groupby(df["timestamp"].dt.date):
        upload_parquet(s3, group, f"pump_sensors/date={date}/data.parquet")

    for table in ("wells", "pumps", "pump_failures", "drivers", "vehicles", "oil_stations"):
        export_full(engine, s3, table)

    log.info("=== ETL complete ===")


if __name__ == "__main__":
    main()
