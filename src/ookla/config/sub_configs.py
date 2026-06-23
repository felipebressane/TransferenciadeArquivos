"""
Sub-configurações do Ookla Pipeline.
Cada classe é responsável por um domínio de configuração específico.
Todas as instâncias são imutáveis (frozen dataclass).
"""
from __future__ import annotations

import json
import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import List


# ─────────────────────────────────────────────────────────────────────────────
# S3Config
# ─────────────────────────────────────────────────────────────────────────────

@dataclass(frozen=True)
class S3Config:
    """Configurações de acesso ao bucket S3 / MinIO."""

    bucket_name: str
    region: str
    raw_prefix: str
    processed_prefix: str
    access_key: str
    secret_key: str
    endpoint_url: str = ""          # vazio em produção AWS; preenchido para MinIO

    def raw_base_path(self) -> str:
        return f"s3a://{self.bucket_name}/{self.raw_prefix}"

    def processed_base_path(self) -> str:
        return f"s3a://{self.bucket_name}/{self.processed_prefix}"

    @classmethod
    def from_env(cls) -> "S3Config":
        return cls(
            bucket_name=_require("OOKLA_S3_BUCKET"),
            region=os.getenv("OOKLA_S3_REGION", "us-east-1"),
            raw_prefix=os.getenv("OOKLA_S3_RAW_PREFIX", "raw"),
            processed_prefix=os.getenv("OOKLA_S3_PROCESSED_PREFIX", "processed"),
            access_key=_require("OOKLA_S3_ACCESS_KEY"),
            secret_key=_require("OOKLA_S3_SECRET_KEY"),
            endpoint_url=os.getenv("OOKLA_S3_ENDPOINT", ""),
        )

    @classmethod
    def from_dict(cls, d: dict) -> "S3Config":
        return cls(
            bucket_name=d["bucket_name"],
            region=d.get("region", "us-east-1"),
            raw_prefix=d.get("raw_prefix", "raw"),
            processed_prefix=d.get("processed_prefix", "processed"),
            access_key=d["access_key"],
            secret_key=d["secret_key"],
            endpoint_url=d.get("endpoint_url", ""),
        )


# ─────────────────────────────────────────────────────────────────────────────
# HiveMetastoreConfig
# ─────────────────────────────────────────────────────────────────────────────

@dataclass(frozen=True)
class HiveMetastoreConfig:
    """Configurações de conexão com o Hive Metastore."""

    thrift_uri: str
    database: str
    warehouse_dir: str
    connection_timeout_ms: int = 10000
    socket_timeout_ms: int = 60000

    @classmethod
    def from_env(cls) -> "HiveMetastoreConfig":
        return cls(
            thrift_uri=_require("OOKLA_HIVE_THRIFT_URI"),
            database=os.getenv("OOKLA_HIVE_DATABASE", "ookla"),
            warehouse_dir=_require("OOKLA_HIVE_WAREHOUSE_DIR"),
            connection_timeout_ms=int(os.getenv("OOKLA_HIVE_CONN_TIMEOUT_MS", "10000")),
            socket_timeout_ms=int(os.getenv("OOKLA_HIVE_SOCKET_TIMEOUT_MS", "60000")),
        )

    @classmethod
    def from_dict(cls, d: dict) -> "HiveMetastoreConfig":
        return cls(
            thrift_uri=d["thrift_uri"],
            database=d.get("database", "ookla"),
            warehouse_dir=d["warehouse_dir"],
            connection_timeout_ms=d.get("connection_timeout_ms", 10000),
            socket_timeout_ms=d.get("socket_timeout_ms", 60000),
        )


# ─────────────────────────────────────────────────────────────────────────────
# SparkConfig
# ─────────────────────────────────────────────────────────────────────────────

@dataclass(frozen=True)
class SparkConfig:
    """Configurações do motor Spark."""

    app_name: str
    master: str
    executor_memory: str
    executor_cores: int
    num_executors: int
    driver_memory: str
    shuffle_partitions: int
    dynamic_allocation: bool

    def to_spark_conf_dict(self) -> dict:
        """Retorna dicionário pronto para SparkConf."""
        return {
            "spark.executor.memory": self.executor_memory,
            "spark.executor.cores": str(self.executor_cores),
            "spark.executor.instances": str(self.num_executors),
            "spark.driver.memory": self.driver_memory,
            "spark.sql.shuffle.partitions": str(self.shuffle_partitions),
            "spark.dynamicAllocation.enabled": str(self.dynamic_allocation).lower(),
        }

    @classmethod
    def from_env(cls) -> "SparkConfig":
        return cls(
            app_name=os.getenv("OOKLA_SPARK_APP_NAME", "OoklaPipeline"),
            master=os.getenv("OOKLA_SPARK_MASTER", "local[*]"),
            executor_memory=os.getenv("OOKLA_SPARK_EXECUTOR_MEMORY", "1g"),
            executor_cores=int(os.getenv("OOKLA_SPARK_EXECUTOR_CORES", "1")),
            num_executors=int(os.getenv("OOKLA_SPARK_NUM_EXECUTORS", "2")),
            driver_memory=os.getenv("OOKLA_SPARK_DRIVER_MEMORY", "1g"),
            shuffle_partitions=int(os.getenv("OOKLA_SPARK_SHUFFLE_PARTITIONS", "200")),
            dynamic_allocation=os.getenv("OOKLA_SPARK_DYNAMIC_ALLOCATION", "false").lower() == "true",
        )

    @classmethod
    def from_dict(cls, d: dict) -> "SparkConfig":
        return cls(
            app_name=d.get("app_name", "OoklaPipeline"),
            master=d.get("master", "local[*]"),
            executor_memory=d.get("executor_memory", "1g"),
            executor_cores=d.get("executor_cores", 1),
            num_executors=d.get("num_executors", 2),
            driver_memory=d.get("driver_memory", "1g"),
            shuffle_partitions=d.get("shuffle_partitions", 200),
            dynamic_allocation=d.get("dynamic_allocation", False),
        )


# ─────────────────────────────────────────────────────────────────────────────
# IngestionConfig
# ─────────────────────────────────────────────────────────────────────────────

@dataclass(frozen=True)
class IngestionConfig:
    """Configurações do processo de ingestão."""

    datasets: List[str]
    partition_columns: List[str]
    default_ingestion_mode: str
    batch_size: int
    max_retries: int
    retry_delay_seconds: int

    @classmethod
    def from_env(cls) -> "IngestionConfig":
        datasets_raw = os.getenv("OOKLA_INGESTION_DATASETS", "")
        datasets = [d.strip() for d in datasets_raw.split(",") if d.strip()]

        partition_cols_raw = os.getenv("OOKLA_INGESTION_PARTITION_COLS", "ano,mes")
        partition_cols = [c.strip() for c in partition_cols_raw.split(",") if c.strip()]

        return cls(
            datasets=datasets,
            partition_columns=partition_cols,
            default_ingestion_mode=os.getenv("OOKLA_INGESTION_MODE", "DATE_BASED"),
            batch_size=int(os.getenv("OOKLA_INGESTION_BATCH_SIZE", "100")),
            max_retries=int(os.getenv("OOKLA_INGESTION_MAX_RETRIES", "3")),
            retry_delay_seconds=int(os.getenv("OOKLA_INGESTION_RETRY_DELAY_S", "30")),
        )

    @classmethod
    def from_dict(cls, d: dict) -> "IngestionConfig":
        return cls(
            datasets=d.get("datasets", []),
            partition_columns=d.get("partition_columns", ["ano", "mes"]),
            default_ingestion_mode=d.get("default_ingestion_mode", "DATE_BASED"),
            batch_size=d.get("batch_size", 100),
            max_retries=d.get("max_retries", 3),
            retry_delay_seconds=d.get("retry_delay_seconds", 30),
        )


# ─────────────────────────────────────────────────────────────────────────────
# PurgeConfig
# ─────────────────────────────────────────────────────────────────────────────

@dataclass(frozen=True)
class PurgeConfig:
    """Configurações do processo de expurgo."""

    retention_months: int
    purge_schedule_cron: str
    dry_run_by_default: bool
    notify_on_purge: bool

    @classmethod
    def from_env(cls) -> "PurgeConfig":
        return cls(
            retention_months=int(os.getenv("OOKLA_PURGE_RETENTION_MONTHS", "24")),
            purge_schedule_cron=os.getenv("OOKLA_PURGE_SCHEDULE_CRON", "0 2 1 * *"),
            dry_run_by_default=os.getenv("OOKLA_PURGE_DRY_RUN", "true").lower() == "true",
            notify_on_purge=os.getenv("OOKLA_PURGE_NOTIFY", "false").lower() == "true",
        )

    @classmethod
    def from_dict(cls, d: dict) -> "PurgeConfig":
        return cls(
            retention_months=d.get("retention_months", 24),
            purge_schedule_cron=d.get("purge_schedule_cron", "0 2 1 * *"),
            dry_run_by_default=d.get("dry_run_by_default", True),
            notify_on_purge=d.get("notify_on_purge", False),
        )


# ─────────────────────────────────────────────────────────────────────────────
# Helper interno
# ─────────────────────────────────────────────────────────────────────────────

def _require(var: str) -> str:
    value = os.getenv(var)
    if not value:
        raise EnvironmentError(
            f"Variável de ambiente obrigatória não definida: '{var}'. "
            f"Verifique o arquivo de configuração ou as variáveis de ambiente do container."
        )
    return value
