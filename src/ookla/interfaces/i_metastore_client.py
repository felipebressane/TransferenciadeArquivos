"""
IMetastoreClient — Interface de acesso ao catálogo de metadados (Hive Metastore).

Abstrai completamente a conexão thrift com o Hive por trás de uma API
orientada a negócio. A lógica de negócio nunca importa PyHive ou thrift
diretamente — apenas esta interface.

Implementações previstas:
    HiveThriftMetastoreClient — conexão via thrift (PyHive)
"""
from abc import ABC, abstractmethod
from typing import List, Optional

from ookla.domain.value_objects import ColumnDefinition, TableMetadata


class IMetastoreClient(ABC):
    """Contrato de acesso ao catálogo de metadados Hive."""

    @abstractmethod
    def table_exists(self, database: str, table_name: str) -> bool:
        """Verifica se uma tabela existe no metastore."""

    @abstractmethod
    def get_table_metadata(self, database: str, table_name: str) -> TableMetadata:
        """
        Retorna os metadados completos de uma tabela.

        Raises:
            ValueError: se a tabela não existir.
        """

    @abstractmethod
    def list_tables(self, database: str) -> List[str]:
        """Lista os nomes de todas as tabelas de um database."""

    @abstractmethod
    def create_table(self, metadata: TableMetadata) -> None:
        """
        Cria uma tabela no metastore com os metadados fornecidos.

        Raises:
            ValueError: se a tabela já existir.
        """

    @abstractmethod
    def drop_table(self, database: str, table_name: str, purge: bool = False) -> None:
        """
        Remove uma tabela do metastore.

        Args:
            purge: se True, remove também os dados do storage.
        """

    @abstractmethod
    def add_partition(
        self,
        database: str,
        table_name: str,
        partition_values: dict,
    ) -> None:
        """
        Adiciona uma partição a uma tabela existente.

        Args:
            partition_values: dicionário coluna→valor (ex: {"ano": "2024", "mes": "01"})
        """

    @abstractmethod
    def repair_table(self, database: str, table_name: str) -> None:
        """
        Executa MSCK REPAIR TABLE — sincroniza partições do storage
        com o metastore.
        """

    @abstractmethod
    def get_columns(self, database: str, table_name: str) -> List[ColumnDefinition]:
        """Retorna a lista de colunas de uma tabela (sem partições)."""
