"""
Interfaces de infraestrutura Spark.

ISparkSessionFactory — contrato de criação/encerramento de SparkSessions.
IDataReader          — contrato de leitura de dados (Parquet, CSV).
IDataWriter          — contrato de escrita de dados particionados.

A lógica de negócio nunca importa pyspark diretamente — apenas estas
interfaces. Isso permite testar toda a camada de negócio com mocks
sem precisar de um cluster Spark.

Implementações previstas:
    LocalSparkSessionFactory  — master local/standalone (Docker DEV)
    SparkDataReader           — leitura via PySpark
    SparkDataWriter           — escrita via PySpark
"""
from __future__ import annotations

from abc import ABC, abstractmethod
from typing import Any, Dict, List, Optional

from ookla.domain.enums import PartitionStrategy, StorageFormat
from ookla.domain.value_objects import ColumnDefinition


# ─── Type alias para evitar import direto de pyspark nas interfaces ──────────
# As implementações concretas recebem/retornam SparkSession e DataFrame reais.
# Aqui usamos Any para não forçar a dependência em quem só usa a interface.
SparkSessionType = Any
DataFrameType = Any


class ISparkSessionFactory(ABC):
    """Contrato de criação e encerramento de SparkSessions."""

    @abstractmethod
    def create_session(
        self,
        app_name: str,
        extra_configs: Optional[Dict[str, str]] = None,
    ) -> SparkSessionType:
        """
        Cria e retorna uma SparkSession configurada para o ambiente.

        Args:
            app_name:     nome da aplicação Spark (visível na Spark UI).
            extra_configs: configurações adicionais a mesclar com as padrão
                           (ex: {"spark.executor.memory": "4g"}).

        Returns:
            SparkSession pronta para uso.
        """

    @abstractmethod
    def stop_session(self) -> None:
        """Encerra a SparkSession ativa, se houver."""

    @abstractmethod
    def get_session(self) -> Optional[SparkSessionType]:
        """Retorna a SparkSession ativa, ou None se não houver."""


class IDataReader(ABC):
    """Contrato de leitura de dados em diferentes formatos."""

    @abstractmethod
    def read_parquet(
        self,
        path: str,
        schema: Optional[List[ColumnDefinition]] = None,
    ) -> DataFrameType:
        """
        Lê arquivos Parquet do storage e retorna um DataFrame.

        Args:
            path:   caminho S3A ou local dos arquivos Parquet.
            schema: schema explícito; se None, infere automaticamente.
        """

    @abstractmethod
    def read_csv(
        self,
        path: str,
        header: bool = True,
        infer_schema: bool = True,
        delimiter: str = ",",
    ) -> DataFrameType:
        """Lê arquivos CSV e retorna um DataFrame."""

    @abstractmethod
    def infer_schema(
        self,
        path: str,
        storage_format: StorageFormat = StorageFormat.PARQUET,
    ) -> List[ColumnDefinition]:
        """
        Infere o schema de um conjunto de arquivos sem carregar todos os dados.

        Returns:
            Lista de ColumnDefinition com nome, tipo e nulabilidade de cada campo.
        """


class IDataWriter(ABC):
    """Contrato de escrita de dados particionados."""

    @abstractmethod
    def write_partitioned(
        self,
        dataframe: DataFrameType,
        path: str,
        partition_columns: List[str],
        mode: str = "overwrite",
        storage_format: StorageFormat = StorageFormat.PARQUET,
    ) -> None:
        """
        Grava um DataFrame particionado no storage.

        Args:
            dataframe:         DataFrame a ser gravado.
            path:              caminho S3A ou local de destino.
            partition_columns: colunas de particionamento (ex: ["ano", "mes"]).
            mode:              modo de escrita Spark ("overwrite", "append").
            storage_format:    formato de saída (PARQUET, ORC, etc.).
        """

    @abstractmethod
    def write(
        self,
        dataframe: DataFrameType,
        path: str,
        mode: str = "overwrite",
        storage_format: StorageFormat = StorageFormat.PARQUET,
    ) -> None:
        """Grava um DataFrame sem particionamento."""
