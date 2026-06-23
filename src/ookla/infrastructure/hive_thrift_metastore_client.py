"""
HiveThriftMetastoreClient — Implementação de IMetastoreClient via PyHive/thrift.

Conecta ao Hive Metastore usando o protocolo thrift. Funciona tanto com o
Hive Metastore local do Docker Compose quanto com o de produção (OpenShift)
— apenas as variáveis de ambiente mudam.

Dependência:
    pip install pyhive thrift thrift-sasl
"""
from __future__ import annotations

from typing import List, Optional

try:
    from pyhive import hive
    from thrift.transport.TTransport import TTransportException
    PYHIVE_AVAILABLE = True
except ImportError:
    PYHIVE_AVAILABLE = False

from ookla.config.sub_configs import HiveMetastoreConfig
from ookla.domain.enums import StorageFormat
from ookla.domain.value_objects import ColumnDefinition, TableMetadata
from ookla.interfaces.i_metastore_client import IMetastoreClient


# Mapeamento de tipos Hive → Python (simplificado para os tipos mais comuns)
_HIVE_TYPE_MAP = {
    "string":    "STRING",
    "int":       "INT",
    "integer":   "INT",
    "bigint":    "BIGINT",
    "double":    "DOUBLE",
    "float":     "FLOAT",
    "boolean":   "BOOLEAN",
    "timestamp": "TIMESTAMP",
    "date":      "DATE",
    "binary":    "BINARY",
}

_FORMAT_MAP = {
    "parquet": StorageFormat.PARQUET,
    "orc":     StorageFormat.ORC,
    "textfile": StorageFormat.CSV,
    "json":    StorageFormat.JSON,
}


class HiveThriftMetastoreClient(IMetastoreClient):
    """
    Implementação concreta de IMetastoreClient via conexão thrift (PyHive).
    """

    def __init__(self, config: HiveMetastoreConfig) -> None:
        if not PYHIVE_AVAILABLE:
            raise ImportError(
                "pyhive não está instalado. "
                "Execute: pip install pyhive thrift thrift-sasl"
            )
        self._config = config
        self._connection = None
        self._cursor = None
        self._connect()

    def _connect(self) -> None:
        """Abre a conexão thrift com o Hive Metastore."""
        host, port = self._parse_thrift_uri(self._config.thrift_uri)
        self._connection = hive.connect(
            host=host,
            port=port,
            database=self._config.database,
            timeout=self._config.socket_timeout_ms // 1000,
        )
        self._cursor = self._connection.cursor()

    @staticmethod
    def _parse_thrift_uri(uri: str):
        """Extrai host e porta de 'thrift://host:porta'."""
        clean = uri.replace("thrift://", "")
        parts = clean.split(":")
        host = parts[0]
        port = int(parts[1]) if len(parts) > 1 else 9083
        return host, port

    def _execute(self, sql: str) -> List[tuple]:
        """Executa um SQL e retorna todas as linhas."""
        self._cursor.execute(sql)
        return self._cursor.fetchall()

    def table_exists(self, database: str, table_name: str) -> bool:
        try:
            tables = self.list_tables(database)
            return table_name.lower() in [t.lower() for t in tables]
        except Exception:
            return False

    def get_table_metadata(self, database: str, table_name: str) -> TableMetadata:
        if not self.table_exists(database, table_name):
            raise ValueError(f"Tabela não encontrada: {database}.{table_name}")
        columns = self.get_columns(database, table_name)
        rows = self._execute(f"DESCRIBE FORMATTED {database}.{table_name}")
        location = ""
        storage_format = StorageFormat.PARQUET
        for row in rows:
            if row and "Location:" in str(row[0]):
                location = str(row[1]).strip() if row[1] else ""
            if row and "InputFormat:" in str(row[0]):
                fmt_str = str(row[1]).lower() if row[1] else ""
                for key, val in _FORMAT_MAP.items():
                    if key in fmt_str:
                        storage_format = val
                        break
        return TableMetadata.create(
            database=database,
            table_name=table_name,
            location=location,
            columns=columns,
            storage_format=storage_format,
        )

    def list_tables(self, database: str) -> List[str]:
        rows = self._execute(f"SHOW TABLES IN {database}")
        return [row[0] for row in rows if row]

    def create_table(self, metadata: TableMetadata) -> None:
        if self.table_exists(metadata.database, metadata.table_name):
            raise ValueError(
                f"Tabela já existe: {metadata.full_name}. "
                f"Use drop_table() antes de recriar."
            )
        cols_ddl = ",\n  ".join(
            f"`{c.name}` {c.data_type}" for c in metadata.column_list
        )
        part_ddl = ""
        if metadata.partition_column_list:
            part_cols = ", ".join(
                f"`{c.name}` {c.data_type}"
                for c in metadata.partition_column_list
            )
            part_ddl = f"\nPARTITIONED BY ({part_cols})"

        sql = (
            f"CREATE EXTERNAL TABLE IF NOT EXISTS "
            f"{metadata.full_name} (\n  {cols_ddl}\n)"
            f"{part_ddl}\n"
            f"STORED AS {metadata.storage_format.value}\n"
            f"LOCATION '{metadata.location}'"
        )
        self._execute(sql)

    def drop_table(self, database: str, table_name: str, purge: bool = False) -> None:
        purge_clause = " PURGE" if purge else ""
        self._execute(f"DROP TABLE IF EXISTS {database}.{table_name}{purge_clause}")

    def add_partition(
        self,
        database: str,
        table_name: str,
        partition_values: dict,
    ) -> None:
        parts = " AND ".join(f"{k}='{v}'" for k, v in partition_values.items())
        self._execute(
            f"ALTER TABLE {database}.{table_name} ADD IF NOT EXISTS PARTITION ({parts})"
        )

    def repair_table(self, database: str, table_name: str) -> None:
        self._execute(f"MSCK REPAIR TABLE {database}.{table_name}")

    def get_columns(self, database: str, table_name: str) -> List[ColumnDefinition]:
        rows = self._execute(f"DESCRIBE {database}.{table_name}")
        columns = []
        for row in rows:
            if not row or not row[0] or row[0].startswith("#"):
                break  # linhas de partição e fim da tabela
            name = str(row[0]).strip()
            dtype = str(row[1]).strip() if row[1] else "STRING"
            columns.append(ColumnDefinition(
                name=name,
                data_type=_HIVE_TYPE_MAP.get(dtype.lower(), dtype.upper()),
            ))
        return columns

    def close(self) -> None:
        """Fecha a conexão com o Hive."""
        if self._cursor:
            self._cursor.close()
        if self._connection:
            self._connection.close()

    def __del__(self):
        try:
            self.close()
        except Exception:
            pass
