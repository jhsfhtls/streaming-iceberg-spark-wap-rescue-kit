"""PySpark + Apache Iceberg v2 SQL MERGE INTO planner for distributed execution."""

from __future__ import annotations

from sis_kit.warehouse import LEDGER_EVENTS_TABLE, TOMBSTONES_TABLE


class SparkCdcMergePlanner:
    """Builds Spark 3.5 + Iceberg v2 catalog configuration and ACID MERGE INTO SQL."""

    @staticmethod
    def build_spark_session_config(
        warehouse_uri: str,
        *,
        rest_uri: str | None = None,
        catalog_name: str = "sis_cat",
    ) -> dict[str, str]:
        """Return SparkConf settings enabling Iceberg v2 extensions, AQE, and format-version=2."""
        cfg: dict[str, str] = {
            "spark.sql.extensions": (
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"
            ),
            f"spark.sql.catalog.{catalog_name}": "org.apache.iceberg.spark.SparkCatalog",
            f"spark.sql.catalog.{catalog_name}.warehouse": warehouse_uri,
            "spark.sql.defaultCatalog": catalog_name,
            "spark.sql.adaptive.enabled": "true",
            "spark.sql.adaptive.skewJoin.enabled": "true",
            "spark.sql.iceberg.handle-timestamp-without-timezone": "true",
        }
        if rest_uri:
            cfg[f"spark.sql.catalog.{catalog_name}.type"] = "rest"
            cfg[f"spark.sql.catalog.{catalog_name}.uri"] = rest_uri
        else:
            cfg[f"spark.sql.catalog.{catalog_name}.type"] = "hadoop"
        return cfg

    @staticmethod
    def build_merge_into_sql(
        *,
        active_table: str = LEDGER_EVENTS_TABLE,
        tombstones_table: str = TOMBSTONES_TABLE,
        staging_view: str = "cdc_dedup_stage",
    ) -> tuple[str, str]:
        """Return deterministic Spark SQL MERGE INTO statements for tombstones and active rows."""
        tombstones_sql = f"""
MERGE INTO {tombstones_table} AS t
USING (
    SELECT entity_pk, source_ts_ms, lsn, event_id
    FROM {staging_view}
    WHERE op = 'd'
) AS s
ON t.entity_pk = s.entity_pk
WHEN MATCHED AND (
    s.source_ts_ms > t.deleted_source_ts_ms
    OR (s.source_ts_ms = t.deleted_source_ts_ms AND s.lsn > t.deleted_lsn)
) THEN UPDATE SET
    t.deleted_source_ts_ms = s.source_ts_ms,
    t.deleted_lsn = s.lsn,
    t.deleted_event_id = s.event_id
WHEN NOT MATCHED THEN INSERT (
    entity_pk, deleted_source_ts_ms, deleted_lsn, deleted_event_id
) VALUES (
    s.entity_pk, s.source_ts_ms, s.lsn, s.event_id
)
""".strip()

        active_sql = f"""
MERGE INTO {active_table} AS t
USING (
    SELECT s.*
    FROM {staging_view} AS s
    LEFT JOIN {tombstones_table} AS d
        ON s.entity_pk = d.entity_pk
    WHERE d.entity_pk IS NULL
       OR s.source_ts_ms > d.deleted_source_ts_ms
       OR (s.source_ts_ms = d.deleted_source_ts_ms AND s.lsn > d.deleted_lsn)
) AS s
ON t.entity_pk = s.entity_pk
WHEN MATCHED AND s.op = 'd' AND (
    s.source_ts_ms > t.source_ts_ms
    OR (s.source_ts_ms = t.source_ts_ms AND s.lsn >= t.lsn)
) THEN DELETE
WHEN MATCHED AND s.op != 'd' AND (
    s.source_ts_ms > t.source_ts_ms
    OR (s.source_ts_ms = t.source_ts_ms AND s.lsn > t.lsn)
) THEN UPDATE SET
    t.event_id = s.event_id,
    t.op = s.op,
    t.source_ts_ms = s.source_ts_ms,
    t.lsn = s.lsn,
    t.amount_decimal = CAST(s.amount_decimal AS DECIMAL(18,4)),
    t.partition_key = s.partition_key
WHEN NOT MATCHED AND s.op != 'd' THEN INSERT (
    entity_pk, event_id, op, source_ts_ms, lsn, amount_decimal, partition_key
) VALUES (
    s.entity_pk, s.event_id, s.op, s.source_ts_ms, s.lsn,
    CAST(s.amount_decimal AS DECIMAL(18,4)), s.partition_key
)
""".strip()
        return tombstones_sql, active_sql
