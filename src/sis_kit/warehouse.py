"""Offline Apache Iceberg v2 warehouse initialization using SqlCatalog + PyArrowFileIO."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.schema import Schema
from pyiceberg.types import DecimalType, LongType, NestedField, StringType

from sis_kit.shield.client_path_shield import ClientPathShield

SILVER_NAMESPACE = "sis_silver"
LEDGER_EVENTS_TABLE = f"{SILVER_NAMESPACE}.ledger_events_silver"
TOMBSTONES_TABLE = f"{SILVER_NAMESPACE}.ledger_tombstones"

LEDGER_EVENTS_SCHEMA = Schema(
    NestedField(field_id=1, name="entity_pk", field_type=StringType(), required=True),
    NestedField(field_id=2, name="event_id", field_type=StringType(), required=True),
    NestedField(field_id=3, name="op", field_type=StringType(), required=True),
    NestedField(field_id=4, name="source_ts_ms", field_type=LongType(), required=True),
    NestedField(field_id=5, name="lsn", field_type=LongType(), required=True),
    NestedField(field_id=6, name="amount_decimal", field_type=DecimalType(18, 4), required=True),
    NestedField(field_id=7, name="partition_key", field_type=StringType(), required=True),
    identifier_field_ids=[1],
)

TOMBSTONES_SCHEMA = Schema(
    NestedField(field_id=1, name="entity_pk", field_type=StringType(), required=True),
    NestedField(field_id=2, name="deleted_source_ts_ms", field_type=LongType(), required=True),
    NestedField(field_id=3, name="deleted_lsn", field_type=LongType(), required=True),
    NestedField(field_id=4, name="deleted_event_id", field_type=StringType(), required=True),
    identifier_field_ids=[1],
)


@dataclass(frozen=True)
class WarehouseBootstrapResult:
    """Summary returned after offline Iceberg v2 warehouse initialization."""

    warehouse_root: Path
    catalog_db: Path
    namespace: str
    tables: tuple[str, ...]
    format_versions: dict[str, int]


class LocalIcebergWarehouse:
    """Manages an isolated offline Iceberg v2 SqlCatalog warehouse."""

    def __init__(
        self,
        warehouse_root: Path | None = None,
        *,
        shield: ClientPathShield | None = None,
    ) -> None:
        self.shield = shield or ClientPathShield()
        target = warehouse_root or (self.shield.state_root / "warehouse")
        self.warehouse_root = self.shield.validate_output_path(
            target, allow_operations_client=False
        )
        self.data_dir = self.warehouse_root / "data"
        self.catalog_db = self.warehouse_root / "catalog.db"

    def get_catalog(self) -> SqlCatalog:
        """Create or open the offline SQLite-backed PyIceberg catalog."""
        self.warehouse_root.mkdir(parents=True, exist_ok=True)
        self.data_dir.mkdir(parents=True, exist_ok=True)
        return SqlCatalog(
            "sis_local",
            **{
                "uri": f"sqlite:///{self.catalog_db.as_posix()}",
                "warehouse": str(self.data_dir),
                "py-io-impl": "pyiceberg.io.pyarrow.PyArrowFileIO",
            },
        )

    def bootstrap(self) -> WarehouseBootstrapResult:
        """Idempotently initialize namespace and Iceberg v2 tables offline."""
        catalog = self.get_catalog()
        catalog.create_namespace_if_not_exists(SILVER_NAMESPACE)

        table_specs: tuple[tuple[str, Schema], ...] = (
            (LEDGER_EVENTS_TABLE, LEDGER_EVENTS_SCHEMA),
            (TOMBSTONES_TABLE, TOMBSTONES_SCHEMA),
        )
        format_versions: dict[str, int] = {}
        for table_id, schema in table_specs:
            table = catalog.create_table_if_not_exists(
                identifier=table_id,
                schema=schema,
                properties={"format-version": "2"},
            )
            format_versions[table_id] = int(table.metadata.format_version)

        return WarehouseBootstrapResult(
            warehouse_root=self.warehouse_root,
            catalog_db=self.catalog_db,
            namespace=SILVER_NAMESPACE,
            tables=(LEDGER_EVENTS_TABLE, TOMBSTONES_TABLE),
            format_versions=format_versions,
        )
