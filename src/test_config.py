"""
Testes unitários — Sprint 1: Configuração e Ambiente

Cobre:
  - OoklaPipelineConfig.from_env()
  - OoklaPipelineConfig.from_json_file()
  - Todas as sub-configs (S3Config, HiveMetastoreConfig, SparkConfig,
    IngestionConfig, PurgeConfig)
  - Enums (Environment, IngestionMode, PartitionStrategy, StorageFormat,
    ReconciliationStatus)
  - Validações: variáveis obrigatórias ausentes, valores inválidos,
    arquivo JSON inexistente

Execução:
  pip install pytest
  pytest tests/unit/test_config.py -v
"""
import json
import os
import pytest
from pathlib import Path
from unittest.mock import patch

# Ajuste de path para importar o pacote src/ookla
import sys
sys.path.insert(0, str(Path(__file__).parent.parent.parent / "src"))

from ookla.config.pipeline_config import OoklaPipelineConfig
from ookla.config.sub_configs import (
    S3Config, HiveMetastoreConfig, SparkConfig,
    IngestionConfig, PurgeConfig,
)
from ookla.domain.enums import (
    Environment, IngestionMode, PartitionStrategy,
    StorageFormat, ReconciliationStatus,
)


# ─────────────────────────────────────────────────────────────────────────────
# Fixtures
# ─────────────────────────────────────────────────────────────────────────────

VALID_ENV_VARS = {
    "OOKLA_ENVIRONMENT": "DEV",
    "OOKLA_S3_BUCKET": "ookla-data",
    "OOKLA_S3_REGION": "us-east-1",
    "OOKLA_S3_RAW_PREFIX": "raw",
    "OOKLA_S3_PROCESSED_PREFIX": "processed",
    "OOKLA_S3_ACCESS_KEY": "minioadmin",
    "OOKLA_S3_SECRET_KEY": "minioadmin",
    "OOKLA_S3_ENDPOINT": "http://localhost:9000",
    "OOKLA_HIVE_THRIFT_URI": "thrift://localhost:9083",
    "OOKLA_HIVE_DATABASE": "ookla",
    "OOKLA_HIVE_WAREHOUSE_DIR": "s3a://ookla-data/warehouse",
    "OOKLA_SPARK_APP_NAME": "OoklaPipeline-TEST",
    "OOKLA_SPARK_MASTER": "local[*]",
    "OOKLA_SPARK_EXECUTOR_MEMORY": "1g",
    "OOKLA_SPARK_EXECUTOR_CORES": "1",
    "OOKLA_SPARK_NUM_EXECUTORS": "2",
    "OOKLA_SPARK_DRIVER_MEMORY": "1g",
    "OOKLA_SPARK_SHUFFLE_PARTITIONS": "10",
    "OOKLA_SPARK_DYNAMIC_ALLOCATION": "false",
    "OOKLA_INGESTION_DATASETS": "dataset_a,dataset_b",
    "OOKLA_INGESTION_PARTITION_COLS": "ano,mes",
    "OOKLA_INGESTION_MODE": "DATE_BASED",
    "OOKLA_INGESTION_BATCH_SIZE": "100",
    "OOKLA_INGESTION_MAX_RETRIES": "3",
    "OOKLA_INGESTION_RETRY_DELAY_S": "30",
    "OOKLA_PURGE_RETENTION_MONTHS": "24",
    "OOKLA_PURGE_SCHEDULE_CRON": "0 2 1 * *",
    "OOKLA_PURGE_DRY_RUN": "true",
    "OOKLA_PURGE_NOTIFY": "false",
}

VALID_JSON_PATH = str(Path(__file__).parent.parent.parent / "config" / "dev.json")


# ─────────────────────────────────────────────────────────────────────────────
# Testes — Enums
# ─────────────────────────────────────────────────────────────────────────────

class TestEnums:

    def test_environment_values(self):
        assert Environment.DEV.value == "DEV"
        assert Environment.HML.value == "HML"
        assert Environment.PRD.value == "PRD"

    def test_environment_from_string(self):
        assert Environment("DEV") == Environment.DEV
        assert Environment("PRD") == Environment.PRD

    def test_environment_invalid_raises(self):
        with pytest.raises(ValueError):
            Environment("INVALID")

    def test_ingestion_mode_values(self):
        assert IngestionMode.FULL.value == "FULL"
        assert IngestionMode.INCREMENTAL.value == "INCREMENTAL"
        assert IngestionMode.DATE_BASED.value == "DATE_BASED"

    def test_partition_strategy_values(self):
        expected = {"YEAR_MONTH", "YEAR", "DATE", "NONE"}
        actual = {e.value for e in PartitionStrategy}
        assert actual == expected

    def test_storage_format_values(self):
        expected = {"PARQUET", "ORC", "CSV", "JSON"}
        actual = {e.value for e in StorageFormat}
        assert actual == expected

    def test_reconciliation_status_values(self):
        expected = {"TABLE_FOUND", "TABLE_CREATED", "TABLE_RECREATED", "ERROR"}
        actual = {e.value for e in ReconciliationStatus}
        assert actual == expected

    def test_enums_are_strings(self):
        """Enums herdam de str — podem ser usados como strings diretamente."""
        assert IngestionMode.DATE_BASED == "DATE_BASED"
        assert StorageFormat.PARQUET == "PARQUET"


# ─────────────────────────────────────────────────────────────────────────────
# Testes — S3Config
# ─────────────────────────────────────────────────────────────────────────────

class TestS3Config:

    @patch.dict(os.environ, VALID_ENV_VARS, clear=True)
    def test_from_env_success(self):
        cfg = S3Config.from_env()
        assert cfg.bucket_name == "ookla-data"
        assert cfg.region == "us-east-1"
        assert cfg.raw_prefix == "raw"
        assert cfg.processed_prefix == "processed"
        assert cfg.access_key == "minioadmin"
        assert cfg.endpoint_url == "http://localhost:9000"

    @patch.dict(os.environ, VALID_ENV_VARS, clear=True)
    def test_raw_base_path(self):
        cfg = S3Config.from_env()
        assert cfg.raw_base_path() == "s3a://ookla-data/raw"

    @patch.dict(os.environ, VALID_ENV_VARS, clear=True)
    def test_processed_base_path(self):
        cfg = S3Config.from_env()
        assert cfg.processed_base_path() == "s3a://ookla-data/processed"

    def test_from_env_missing_bucket_raises(self):
        with patch.dict(os.environ, {}, clear=True):
            with pytest.raises(EnvironmentError, match="OOKLA_S3_BUCKET"):
                S3Config.from_env()

    def test_from_env_missing_access_key_raises(self):
        env = {**VALID_ENV_VARS}
        del env["OOKLA_S3_ACCESS_KEY"]
        with patch.dict(os.environ, env, clear=True):
            with pytest.raises(EnvironmentError, match="OOKLA_S3_ACCESS_KEY"):
                S3Config.from_env()

    def test_from_dict_success(self):
        d = {
            "bucket_name": "test-bucket",
            "region": "sa-east-1",
            "raw_prefix": "raw",
            "processed_prefix": "processed",
            "access_key": "key",
            "secret_key": "secret",
            "endpoint_url": "http://minio:9000",
        }
        cfg = S3Config.from_dict(d)
        assert cfg.bucket_name == "test-bucket"
        assert cfg.region == "sa-east-1"

    def test_is_frozen(self):
        """S3Config é imutável — não pode ser alterada após criação."""
        cfg = S3Config.from_dict({
            "bucket_name": "b", "region": "r", "raw_prefix": "raw",
            "processed_prefix": "proc", "access_key": "k", "secret_key": "s"
        })
        with pytest.raises((AttributeError, TypeError)):
            cfg.bucket_name = "outro"  # type: ignore


# ─────────────────────────────────────────────────────────────────────────────
# Testes — HiveMetastoreConfig
# ─────────────────────────────────────────────────────────────────────────────

class TestHiveMetastoreConfig:

    @patch.dict(os.environ, VALID_ENV_VARS, clear=True)
    def test_from_env_success(self):
        cfg = HiveMetastoreConfig.from_env()
        assert cfg.thrift_uri == "thrift://localhost:9083"
        assert cfg.database == "ookla"
        assert cfg.warehouse_dir == "s3a://ookla-data/warehouse"
        assert cfg.connection_timeout_ms == 10000

    def test_from_env_missing_thrift_raises(self):
        with patch.dict(os.environ, {}, clear=True):
            with pytest.raises(EnvironmentError, match="OOKLA_HIVE_THRIFT_URI"):
                HiveMetastoreConfig.from_env()

    def test_from_dict_defaults(self):
        cfg = HiveMetastoreConfig.from_dict({
            "thrift_uri": "thrift://hive:9083",
            "warehouse_dir": "s3a://bucket/wh",
        })
        assert cfg.database == "ookla"
        assert cfg.connection_timeout_ms == 10000

    def test_is_frozen(self):
        cfg = HiveMetastoreConfig.from_dict({
            "thrift_uri": "thrift://hive:9083",
            "warehouse_dir": "s3a://bucket/wh",
        })
        with pytest.raises((AttributeError, TypeError)):
            cfg.database = "outro"  # type: ignore


# ─────────────────────────────────────────────────────────────────────────────
# Testes — SparkConfig
# ─────────────────────────────────────────────────────────────────────────────

class TestSparkConfig:

    @patch.dict(os.environ, VALID_ENV_VARS, clear=True)
    def test_from_env_success(self):
        cfg = SparkConfig.from_env()
        assert cfg.app_name == "OoklaPipeline-TEST"
        assert cfg.master == "local[*]"
        assert cfg.executor_memory == "1g"
        assert cfg.executor_cores == 1
        assert cfg.dynamic_allocation is False

    @patch.dict(os.environ, VALID_ENV_VARS, clear=True)
    def test_to_spark_conf_dict(self):
        cfg = SparkConfig.from_env()
        conf = cfg.to_spark_conf_dict()
        assert conf["spark.executor.memory"] == "1g"
        assert conf["spark.executor.cores"] == "1"
        assert conf["spark.dynamicAllocation.enabled"] == "false"

    def test_dynamic_allocation_true(self):
        env = {**VALID_ENV_VARS, "OOKLA_SPARK_DYNAMIC_ALLOCATION": "true"}
        with patch.dict(os.environ, env, clear=True):
            cfg = SparkConfig.from_env()
            assert cfg.dynamic_allocation is True
            assert cfg.to_spark_conf_dict()["spark.dynamicAllocation.enabled"] == "true"

    def test_from_dict_defaults(self):
        cfg = SparkConfig.from_dict({})
        assert cfg.master == "local[*]"
        assert cfg.shuffle_partitions == 200
        assert cfg.dynamic_allocation is False


# ─────────────────────────────────────────────────────────────────────────────
# Testes — IngestionConfig
# ─────────────────────────────────────────────────────────────────────────────

class TestIngestionConfig:

    @patch.dict(os.environ, VALID_ENV_VARS, clear=True)
    def test_from_env_success(self):
        cfg = IngestionConfig.from_env()
        assert cfg.datasets == ["dataset_a", "dataset_b"]
        assert cfg.partition_columns == ["ano", "mes"]
        assert cfg.default_ingestion_mode == "DATE_BASED"
        assert cfg.batch_size == 100
        assert cfg.max_retries == 3

    def test_from_env_empty_datasets(self):
        env = {**VALID_ENV_VARS, "OOKLA_INGESTION_DATASETS": ""}
        with patch.dict(os.environ, env, clear=True):
            cfg = IngestionConfig.from_env()
            assert cfg.datasets == []

    def test_from_dict_defaults(self):
        cfg = IngestionConfig.from_dict({})
        assert cfg.partition_columns == ["ano", "mes"]
        assert cfg.default_ingestion_mode == "DATE_BASED"


# ─────────────────────────────────────────────────────────────────────────────
# Testes — PurgeConfig
# ─────────────────────────────────────────────────────────────────────────────

class TestPurgeConfig:

    @patch.dict(os.environ, VALID_ENV_VARS, clear=True)
    def test_from_env_success(self):
        cfg = PurgeConfig.from_env()
        assert cfg.retention_months == 24
        assert cfg.dry_run_by_default is True
        assert cfg.notify_on_purge is False

    def test_dry_run_false(self):
        env = {**VALID_ENV_VARS, "OOKLA_PURGE_DRY_RUN": "false"}
        with patch.dict(os.environ, env, clear=True):
            cfg = PurgeConfig.from_env()
            assert cfg.dry_run_by_default is False

    def test_from_dict_defaults(self):
        cfg = PurgeConfig.from_dict({})
        assert cfg.retention_months == 24
        assert cfg.dry_run_by_default is True


# ─────────────────────────────────────────────────────────────────────────────
# Testes — OoklaPipelineConfig
# ─────────────────────────────────────────────────────────────────────────────

class TestOoklaPipelineConfig:

    @patch.dict(os.environ, VALID_ENV_VARS, clear=True)
    def test_from_env_success(self):
        cfg = OoklaPipelineConfig.from_env()
        assert cfg.environment == Environment.DEV
        assert cfg.s3.bucket_name == "ookla-data"
        assert cfg.hive.database == "ookla"
        assert cfg.spark.master == "local[*]"
        assert cfg.ingestion.max_retries == 3
        assert cfg.purge.retention_months == 24

    @patch.dict(os.environ, VALID_ENV_VARS, clear=True)
    def test_is_dev_true(self):
        cfg = OoklaPipelineConfig.from_env()
        assert cfg.is_dev is True
        assert cfg.is_production is False

    def test_environment_prd(self):
        env = {**VALID_ENV_VARS, "OOKLA_ENVIRONMENT": "PRD"}
        with patch.dict(os.environ, env, clear=True):
            cfg = OoklaPipelineConfig.from_env()
            assert cfg.environment == Environment.PRD
            assert cfg.is_production is True
            assert cfg.is_dev is False

    def test_invalid_environment_raises(self):
        env = {**VALID_ENV_VARS, "OOKLA_ENVIRONMENT": "STAGING"}
        with patch.dict(os.environ, env, clear=True):
            with pytest.raises(ValueError, match="STAGING"):
                OoklaPipelineConfig.from_env()

    def test_from_json_file_success(self):
        cfg = OoklaPipelineConfig.from_json_file(VALID_JSON_PATH)
        assert cfg.environment == Environment.DEV
        assert cfg.s3.bucket_name == "ookla-data"
        assert cfg.hive.thrift_uri == "thrift://localhost:9083"
        assert cfg.spark.master == "local[*]"
        assert cfg.purge.dry_run_by_default is True

    def test_from_json_file_not_found_raises(self):
        with pytest.raises(FileNotFoundError, match="nao_existe.json"):
            OoklaPipelineConfig.from_json_file("nao_existe.json")

    def test_from_json_file_invalid_env_raises(self, tmp_path):
        data = json.loads(Path(VALID_JSON_PATH).read_text())
        data["environment"] = "INVALIDO"
        bad_file = tmp_path / "bad.json"
        bad_file.write_text(json.dumps(data))
        with pytest.raises(ValueError, match="INVALIDO"):
            OoklaPipelineConfig.from_json_file(str(bad_file))

    @patch.dict(os.environ, VALID_ENV_VARS, clear=True)
    def test_str_representation(self):
        cfg = OoklaPipelineConfig.from_env()
        s = str(cfg)
        assert "DEV" in s
        assert "ookla-data" in s
        assert "local[*]" in s

    @patch.dict(os.environ, VALID_ENV_VARS, clear=True)
    def test_is_frozen(self):
        cfg = OoklaPipelineConfig.from_env()
        with pytest.raises((AttributeError, TypeError)):
            cfg.environment = Environment.PRD  # type: ignore

    def test_missing_required_s3_var_raises(self):
        env = {k: v for k, v in VALID_ENV_VARS.items() if k != "OOKLA_S3_SECRET_KEY"}
        with patch.dict(os.environ, env, clear=True):
            with pytest.raises(EnvironmentError, match="OOKLA_S3_SECRET_KEY"):
                OoklaPipelineConfig.from_env()

    def test_missing_required_hive_var_raises(self):
        env = {k: v for k, v in VALID_ENV_VARS.items() if k != "OOKLA_HIVE_WAREHOUSE_DIR"}
        with patch.dict(os.environ, env, clear=True):
            with pytest.raises(EnvironmentError, match="OOKLA_HIVE_WAREHOUSE_DIR"):
                OoklaPipelineConfig.from_env()
