"""Bronze layer: land raw files into Delta tables with Auto Loader.

Rules for Bronze: keep the data as received (no cleaning, no dropping rows),
and add metadata so every row can be traced back to its source file.
"""
from .config import Config

# source folder in the landing volume -> file format
SOURCES = {
    "transactions": "csv",
    "customers": "csv",
    "merchants": "parquet",
    "settlements": "parquet",
}


def bronze_table(cfg: Config, name: str) -> str:
    return f"{cfg.catalog}.{cfg.schema}.bronze_{name}"


def checkpoint_path(cfg: Config, name: str) -> str:
    return f"{cfg.landing_path}/_checkpoints/bronze_{name}"


def _run_once(spark, cfg: Config, name: str, fmt: str) -> None:
    from pyspark.sql import functions as F

    checkpoint = checkpoint_path(cfg, name)
    reader = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", fmt)
        .option("cloudFiles.schemaLocation", f"{checkpoint}/schema")
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
    )
    if fmt == "csv":
        # Without inferColumnTypes every CSV column stays a string: nothing is lost
        # to a bad cast. Types are applied in Silver.
        reader = reader.option("header", True)

    df = (
        reader.load(f"{cfg.landing_path}/{name}/")
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_file_modified_at", F.col("_metadata.file_modification_time"))
        .withColumn("_ingested_at", F.current_timestamp())
    )

    query = (
        df.writeStream.option("checkpointLocation", checkpoint)
        .option("mergeSchema", "true")
        .trigger(availableNow=True)  # process what is waiting, then stop
        .toTable(bronze_table(cfg, name))
    )
    query.awaitTermination()


def ingest_source(spark, cfg: Config, name: str, fmt: str, max_attempts: int = 2) -> None:
    """Incrementally load one source folder into its Bronze table.

    When a new column appears (device_type on day 3), Auto Loader records it in the
    schema location and stops the run with an UnknownFieldException on purpose.
    Starting the same stream again succeeds with the new schema, so we retry once.
    """
    for attempt in range(1, max_attempts + 1):
        try:
            _run_once(spark, cfg, name, fmt)
            return
        except Exception as exc:  # noqa: BLE001
            is_new_column = "UnknownField" in str(exc) or "UNKNOWN_FIELD" in str(exc)
            if is_new_column and attempt < max_attempts:
                print(f"[{name}] new column detected, schema updated; retrying")
                continue
            raise


def ingest_all(spark, cfg: Config) -> None:
    for name, fmt in SOURCES.items():
        print(f"Ingesting {name} ({fmt}) ...")
        ingest_source(spark, cfg, name, fmt)
