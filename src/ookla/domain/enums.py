"""
Enums centralizados do Ookla Pipeline.
Evitam strings mágicas em todo o projeto.
"""
from enum import Enum


class Environment(str, Enum):
    DEV = "DEV"
    HML = "HML"
    PRD = "PRD"


class IngestionMode(str, Enum):
    # Regime 1 — Incremental Diária: acrescenta novos registros por partição year/month
    INCREMENTAL = "INCREMENTAL"
    # Regime 2 — Substituição Completa Mensal: delete-prévio da partição + re-escrita (Android/iOS)
    FULL_REPLACE = "FULL_REPLACE"
    # Regime 3 — Acumulação Mensal: append com campo ingestion_date (Buildings/SiteFinder)
    ACCUMULATION = "ACCUMULATION"
    # Mantido para compatibilidade — equivale a INCREMENTAL com filtro por data de referência
    DATE_BASED = "DATE_BASED"


class PartitionStrategy(str, Enum):
    YEAR_MONTH = "YEAR_MONTH"   # PARTITIONED BY (year INT, month INT) — padrão obrigatório
    YEAR = "YEAR"               # PARTITIONED BY (year INT)
    DATE = "DATE"               # PARTITIONED BY (date DATE)
    NONE = "NONE"               # sem particionamento


class StorageFormat(str, Enum):
    PARQUET = "PARQUET"
    ORC = "ORC"
    CSV = "CSV"
    JSON = "JSON"


class ReconciliationStatus(str, Enum):
    TABLE_FOUND = "TABLE_FOUND"
    TABLE_CREATED = "TABLE_CREATED"
    TABLE_RECREATED = "TABLE_RECREATED"
    ERROR = "ERROR"
