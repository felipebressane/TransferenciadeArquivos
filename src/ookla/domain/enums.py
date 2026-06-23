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
    FULL = "FULL"
    INCREMENTAL = "INCREMENTAL"
    DATE_BASED = "DATE_BASED"


class PartitionStrategy(str, Enum):
    YEAR_MONTH = "YEAR_MONTH"
    YEAR = "YEAR"
    DATE = "DATE"
    NONE = "NONE"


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
