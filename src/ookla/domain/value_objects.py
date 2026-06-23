"""
Value Objects da camada de infraestrutura.

ColumnDefinition e TableMetadata são objetos imutáveis que representam
os metadados de colunas e tabelas do Hive Metastore. Trafegam entre
as interfaces de infraestrutura sem acoplamento a frameworks externos.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import List, Optional

from ookla.domain.enums import StorageFormat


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
