"""
Implementações Spark da camada de infraestrutura.

LocalSparkSessionFactory — cria SparkSession configurada para DEV/local.
SparkDataReader           — leitura de Parquet e CSV via PySpark.
SparkDataWriter           — escrita particionada via PySpark.

Dependência:
    pip install pyspark

As configurações S3A (endpoint MinIO, credenciais) são injetadas
automaticamente a partir de SparkConfig + S3Config.
"""
from __future__ import annotations

from typing import Any, Dict, List, Optional

try:
    from pyspark.sql import SparkSession, DataFrame
    from pyspark.sql import types as T
    PYSPARK_AVAILABLE = True
except ImportError:
    PYSPARK_AVAILABLE = False

from ookla.config.sub_configs import S3Config, SparkConfig
from ookla.domain.enums import StorageFormat
from ookla.domain.value_objects import ColumnDefinition
from ookla.interfaces.i_spark import IDataReader, IDataWriter, ISparkSessionFactory


def _require_pyspark():
    if not PYSPARK_AVAILABLE:
        raise ImportError(
            "pyspark não está instalado. "
            "Execute: pip install pyspark"
        )


# ─── Mapeamento Spark → ColumnDefinition ────────────────────────────────────

_SPARK_TO_HIVE_TYPE = {
    "StringType":    "STRING",
    "IntegerType":   "INT",
    "LongType":      "BIGINT",
    "DoubleType":    "DOUBLE",
    "FloatType":     "FLOAT",
    "BooleanType":   "BOOLEAN",
    "TimestampType": "TIMESTAMP",
    "DateType":      "DATE",
    "BinaryType":    "BINARY",
    "ShortType":     "SMALLINT",
    "ByteType":      "TINYINT",
}


def _spark_field_to_column(field) -> ColumnDefinition:
    """Converte um StructField Spark em ColumnDefinition."""
    type_name = type(field.dataType).__name__
    hive_type = _SPARK_TO_HIVE_TYPE.get(type_name, "STRING")
    return ColumnDefinition(
        name=field.name,
        data_type=hive_type,
        nullable=field.nullable,
    )


# ─── LocalSparkSessionFactory ────────────────────────────────────────────────

class LocalSparkSessionFactory(ISparkSessionFactory):
    """
    Cria SparkSessions configuradas para o ambiente local (Docker Compose).

    Injeta automaticamente as configurações S3A para apontar para o MinIO,
    lidas a partir de SparkConfig e S3Config.
    """

    def __init__(self, spark_config: SparkConfig, s3_config: S3Config) -> None:
        _require_pyspark()
        self._spark_config = spark_config
        self._s3_config = s3_config
        self._session: Optional[SparkSession] = None

    def create_session(
        self,
        app_name: str,
        extra_configs: Optional[Dict[str, str]] = None,
    ) -> SparkSession:
        if self._session and not self._session.sparkContext._jvm is None:
            return self._session  # reutiliza sessão existente

        builder = SparkSession.builder.appName(app_name)

        # Configurações base do SparkConfig
        for key, value in self._spark_config.to_spark_conf_dict().items():
            builder = builder.config(key, value)

        # Master
        builder = builder.config("spark.master", self._spark_config.master)

        # Configurações S3A para MinIO
        s3_configs = self._build_s3a_configs()
        for key, value in s3_configs.items():
            builder = builder.config(key, value)

        # Habilitar suporte a Hive
        builder = builder.enableHiveSupport()

        # Configurações extras (override)
        if extra_configs:
            for key, value in extra_configs.items():
                builder = builder.config(key, value)

        self._session = builder.getOrCreate()
        return self._session

    def _build_s3a_configs(self) -> Dict[str, str]:
        """Monta as configurações S3A a partir do S3Config."""
        configs = {
            "spark.hadoop.fs.s3a.access.key": self._s3_config.access_key,
            "spark.hadoop.fs.s3a.secret.key": self._s3_config.secret_key,
            "spark.hadoop.fs.s3a.impl": "org.apache.hadoop.fs.s3a.S3AFileSystem",
            "spark.hadoop.fs.s3a.path.style.access": "true",
        }
        if self._s3_config.endpoint_url:
            configs["spark.hadoop.fs.s3a.endpoint"] = self._s3_config.endpoint_url
        return configs

    def stop_session(self) -> None:
        if self._session:
            self._session.stop()
            self._session = None

    def get_session(self) -> Optional[SparkSession]:
        return self._session


# ─── SparkDataReader ─────────────────────────────────────────────────────────

class SparkDataReader(IDataReader):
    """Leitura de dados (Parquet, CSV) via PySpark."""

    def __init__(self, session_factory: ISparkSessionFactory, app_name: str = "OoklaReader") -> None:
        _require_pyspark()
        self._factory = session_factory
        self._app_name = app_name

    @property
    def _spark(self) -> SparkSession:
        session = self._factory.get_session()
        if session is None:
            session = self._factory.create_session(self._app_name)
        return session

    def read_parquet(
        self,
        path: str,
        schema: Optional[List[ColumnDefinition]] = None,
    ) -> DataFrame:
        reader = self._spark.read.format("parquet")
        if schema:
            spark_schema = self._cols_to_spark_schema(schema)
            reader = reader.schema(spark_schema)
        return reader.load(path)

    def read_csv(
        self,
        path: str,
        header: bool = True,
        infer_schema: bool = True,
        delimiter: str = ",",
    ) -> DataFrame:
        return (
            self._spark.read.format("csv")
            .option("header", str(header).lower())
            .option("inferSchema", str(infer_schema).lower())
            .option("delimiter", delimiter)
            .load(path)
        )

    def infer_schema(
        self,
        path: str,
        storage_format: StorageFormat = StorageFormat.PARQUET,
    ) -> List[ColumnDefinition]:
        fmt = storage_format.value.lower()
        df = self._spark.read.format(fmt).load(path)
        return [_spark_field_to_column(f) for f in df.schema.fields]

    @staticmethod
    def _cols_to_spark_schema(columns: List[ColumnDefinition]):
        """Converte lista de ColumnDefinition para StructType do Spark."""
        _hive_to_spark = {
            "STRING":    T.StringType(),
            "INT":       T.IntegerType(),
            "BIGINT":    T.LongType(),
            "DOUBLE":    T.DoubleType(),
            "FLOAT":     T.FloatType(),
            "BOOLEAN":   T.BooleanType(),
            "TIMESTAMP": T.TimestampType(),
            "DATE":      T.DateType(),
            "BINARY":    T.BinaryType(),
            "SMALLINT":  T.ShortType(),
            "TINYINT":   T.ByteType(),
        }
        fields = [
            T.StructField(
                c.name,
                _hive_to_spark.get(c.data_type.upper(), T.StringType()),
                c.nullable,
            )
            for c in columns
        ]
        return T.StructType(fields)


# ─── SparkDataWriter ─────────────────────────────────────────────────────────

class SparkDataWriter(IDataWriter):
    """Escrita de dados (com e sem particionamento) via PySpark."""

    def __init__(self, session_factory: ISparkSessionFactory, app_name: str = "OoklaWriter") -> None:
        _require_pyspark()
        self._factory = session_factory
        self._app_name = app_name

    def write_partitioned(
        self,
        dataframe: DataFrame,
        path: str,
        partition_columns: List[str],
        mode: str = "overwrite",
        storage_format: StorageFormat = StorageFormat.PARQUET,
    ) -> None:
        (
            dataframe.write
            .mode(mode)
            .format(storage_format.value.lower())
            .partitionBy(*partition_columns)
            .save(path)
        )

    def write(
        self,
        dataframe: DataFrame,
        path: str,
        mode: str = "overwrite",
        storage_format: StorageFormat = StorageFormat.PARQUET,
    ) -> None:
        (
            dataframe.write
            .mode(mode)
            .format(storage_format.value.lower())
            .save(path)
        )
