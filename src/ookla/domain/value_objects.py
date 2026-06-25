"""
Value Objects do Ookla Pipeline.

Objetos imutáveis que representam dados de infraestrutura e de negócio.
Trafegam entre as interfaces sem acoplamento a frameworks externos.

Particionamento padrão: year INT, month INT (ADR-001)
Paths S3: <dataset>/raw/year=YYYY/month=MM/<arquivo>.parquet
"""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date
from typing import List, Optional

from ookla.domain.enums import IngestionMode, StorageFormat


@dataclass(frozen=True)
class ColumnDefinition:
    """Representa uma única coluna de uma tabela ou arquivo."""

    name: str
    data_type: str
    nullable: bool = True
    comment: str = ""

    def __str__(self) -> str:
        return f"{self.name} {self.data_type}{'?' if self.nullable else ''}"


@dataclass(frozen=True)
class TableMetadata:
    """Representa os metadados completos de uma tabela do Hive."""

    database: str
    table_name: str
    location: str
    columns: tuple          # tuple de ColumnDefinition (frozen)
    partition_columns: tuple = field(default_factory=tuple)
    storage_format: StorageFormat = StorageFormat.PARQUET
    comment: str = ""

    @property
    def full_name(self) -> str:
        return f"{self.database}.{self.table_name}"

    @property
    def column_list(self) -> List[ColumnDefinition]:
        return list(self.columns)

    @property
    def partition_column_list(self) -> List[ColumnDefinition]:
        return list(self.partition_columns)

    @classmethod
    def create(
        cls,
        database: str,
        table_name: str,
        location: str,
        columns: List[ColumnDefinition],
        partition_columns: Optional[List[ColumnDefinition]] = None,
        storage_format: StorageFormat = StorageFormat.PARQUET,
        comment: str = "",
    ) -> "TableMetadata":
        """Fábrica que aceita listas e converte internamente para tuple."""
        return cls(
            database=database,
            table_name=table_name,
            location=location,
            columns=tuple(columns),
            partition_columns=tuple(partition_columns or []),
            storage_format=storage_format,
            comment=comment,
        )


# ─── Value Objects de Negócio ────────────────────────────────────────────────


@dataclass(frozen=True)
class OoklaDataset:
    """Representa um arquivo de dados Ookla a ser processado."""
    name: str
    file_path: str
    file_name: str
    format: StorageFormat
    reference_date: date
    size_bytes: int = 0


@dataclass(frozen=True)
class IngestionContext:
    """
    Dados de entrada de uma operação de ingestão.

    Particionamento padrão: year INT, month INT (ADR-001).
    Paths gerados: <dataset>/raw/year=YYYY/month=MM/<arquivo>.parquet

    ingestion_date é obrigatório para o Regime 3 (Acumulação Mensal —
    Buildings/SiteFinder). Para os demais regimes, pode ser None.
    """
    dataset: str
    database: str
    table_name: str
    output_path: str
    ingestion_mode: IngestionMode
    year: int                               # partição year INT (ADR-001)
    month: int                              # partição month INT (ADR-001)
    max_file_size_mb: int = 128
    min_file_size_mb: int = 32
    ingestion_date: Optional[date] = None   # Regime 3: Acumulação Mensal

    @property
    def partition_path(self) -> str:
        """Retorna o path de partição no formato year=YYYY/month=MM."""
        return f"year={self.year}/month={self.month:02d}"

    @property
    def full_output_path(self) -> str:
        return f"{self.output_path}/{self.partition_path}"


@dataclass(frozen=True)
class SchemaDiff:
    """Resultado imutável da comparação entre dois schemas."""
    file_columns: tuple
    table_columns: tuple
    added_columns: tuple = field(default_factory=tuple)
    removed_columns: tuple = field(default_factory=tuple)
    type_changed_columns: tuple = field(default_factory=tuple)

    def has_changes(self) -> bool:
        return bool(self.added_columns or self.removed_columns or self.type_changed_columns)


@dataclass(frozen=True)
class IngestionResult:
    """Resultado imutável de uma operação de ingestão."""
    success: bool
    rows_written: int = 0
    partitions_written: int = 0
    files_written: int = 0
    duration_seconds: float = 0.0
    schema_diff: Optional[SchemaDiff] = None
    error_message: str = ""


@dataclass(frozen=True)
class ReconciliationResult:
    """Resultado imutável de uma reconciliação de tabela."""
    from ookla.domain.enums import ReconciliationStatus
    status: ReconciliationStatus
    table_location: str = ""
    schema_updated: bool = False
    columns_added: tuple = field(default_factory=tuple)
    columns_removed: tuple = field(default_factory=tuple)

    def success(self) -> bool:
        from ookla.domain.enums import ReconciliationStatus
        return self.status != ReconciliationStatus.ERROR


@dataclass(frozen=True)
class PurgeContext:
    """Dados de entrada de uma operação de expurgo."""
    database: str
    table_name: str
    storage_path: str
    retention_months: int
    dry_run: bool = True


@dataclass(frozen=True)
class PurgeResult:
    """Resultado imutável de uma operação de expurgo."""
    success: bool
    files_deleted: int = 0
    bytes_freed: int = 0
    partitions_purged: int = 0
    dry_run: bool = True

    def mb_freed(self) -> float:
        return round(self.bytes_freed / (1024 * 1024), 2)
