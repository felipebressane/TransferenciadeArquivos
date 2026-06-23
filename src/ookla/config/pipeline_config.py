"""
OoklaPipelineConfig — Classe raiz de configuração do Ookla Pipeline.

Ponto único de carregamento de toda a configuração do sistema.
Pode ser instanciada via variáveis de ambiente (from_env) ou
via arquivo JSON (from_json_file), facilitando testes e execuções locais.

Exemplo de uso:
    # Em produção (variáveis de ambiente do container):
    config = OoklaPipelineConfig.from_env()

    # Em testes ou desenvolvimento local:
    config = OoklaPipelineConfig.from_json_file("config/dev.json")
"""
from __future__ import annotations

import json
import os
from dataclasses import dataclass
from pathlib import Path

from ookla.config.sub_configs import (
    HiveMetastoreConfig,
    IngestionConfig,
    PurgeConfig,
    S3Config,
    SparkConfig,
)
from ookla.domain.enums import Environment


@dataclass(frozen=True)
class OoklaPipelineConfig:
    """Configuração raiz do Ookla Pipeline. Imutável após criação."""

    environment: Environment
    s3: S3Config
    hive: HiveMetastoreConfig
    spark: SparkConfig
    ingestion: IngestionConfig
    purge: PurgeConfig

    # ── Fábricas ──────────────────────────────────────────────────────────────

    @classmethod
    def from_env(cls) -> "OoklaPipelineConfig":
        """
        Carrega toda a configuração a partir de variáveis de ambiente.
        Método padrão para uso em produção e em containers Docker/Kubernetes.
        """
        env_str = os.getenv("OOKLA_ENVIRONMENT", "DEV").upper()
        try:
            environment = Environment(env_str)
        except ValueError:
            raise ValueError(
                f"Valor inválido para OOKLA_ENVIRONMENT: '{env_str}'. "
                f"Valores aceitos: {[e.value for e in Environment]}"
            )

        return cls(
            environment=environment,
            s3=S3Config.from_env(),
            hive=HiveMetastoreConfig.from_env(),
            spark=SparkConfig.from_env(),
            ingestion=IngestionConfig.from_env(),
            purge=PurgeConfig.from_env(),
        )

    @classmethod
    def from_json_file(cls, path: str) -> "OoklaPipelineConfig":
        """
        Carrega a configuração a partir de um arquivo JSON.
        Útil para desenvolvimento local e testes de integração.

        Estrutura esperada do JSON: ver config/dev.json de exemplo.
        """
        config_path = Path(path)
        if not config_path.exists():
            raise FileNotFoundError(
                f"Arquivo de configuração não encontrado: '{path}'"
            )

        with open(config_path, "r", encoding="utf-8") as f:
            data = json.load(f)

        env_str = data.get("environment", "DEV").upper()
        try:
            environment = Environment(env_str)
        except ValueError:
            raise ValueError(
                f"Valor inválido para 'environment' no JSON: '{env_str}'. "
                f"Valores aceitos: {[e.value for e in Environment]}"
            )

        return cls(
            environment=environment,
            s3=S3Config.from_dict(data["s3"]),
            hive=HiveMetastoreConfig.from_dict(data["hive"]),
            spark=SparkConfig.from_dict(data["spark"]),
            ingestion=IngestionConfig.from_dict(data["ingestion"]),
            purge=PurgeConfig.from_dict(data["purge"]),
        )

    # ── Propriedades auxiliares ───────────────────────────────────────────────

    @property
    def is_dev(self) -> bool:
        return self.environment == Environment.DEV

    @property
    def is_production(self) -> bool:
        return self.environment == Environment.PRD

    def __str__(self) -> str:
        return (
            f"OoklaPipelineConfig("
            f"env={self.environment.value}, "
            f"bucket={self.s3.bucket_name}, "
            f"hive={self.hive.thrift_uri}, "
            f"spark_master={self.spark.master})"
        )
