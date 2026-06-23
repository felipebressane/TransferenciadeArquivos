# Ookla Pipeline — Sprint 1: Configuração e Ambiente

## Estrutura de diretórios

Abaixo está a estrutura completa do projeto. Os arquivos da Sprint 1 estão destacados.

```
ookla-pipeline/                          # raiz do projeto (repositório git)
│
├── config/                              # ✅ SPRINT 1 — arquivos de configuração JSON
│   └── dev.json                         # configuração para ambiente DEV local (Docker)
│
├── src/                                 # código-fonte Python
│   └── ookla/                           # pacote principal
│       ├── __init__.py
│       │
│       ├── config/                      # ✅ SPRINT 1 — camada de configuração
│       │   ├── __init__.py
│       │   ├── pipeline_config.py       # OoklaPipelineConfig (classe raiz)
│       │   └── sub_configs.py           # S3Config, HiveMetastoreConfig, SparkConfig,
│       │                                #   IngestionConfig, PurgeConfig
│       │
│       ├── domain/                      # ✅ SPRINT 1 — enums e value objects
│       │   ├── __init__.py
│       │   └── enums.py                 # Environment, IngestionMode, PartitionStrategy,
│       │                                #   StorageFormat, ReconciliationStatus
│       │
│       ├── interfaces/                  # 🔜 SPRINT 2 — ABCs de infraestrutura
│       │   ├── __init__.py
│       │   ├── i_storage_client.py
│       │   ├── i_metastore_client.py
│       │   ├── i_spark_session_factory.py
│       │   ├── i_data_reader.py
│       │   └── i_data_writer.py
│       │
│       ├── infrastructure/              # 🔜 SPRINT 2 — implementações concretas de infra
│       │   ├── __init__.py
│       │   ├── minio_storage_client.py
│       │   ├── hive_thrift_metastore_client.py
│       │   ├── local_spark_session_factory.py
│       │   ├── spark_data_reader.py
│       │   └── spark_data_writer.py
│       │
│       ├── business/                    # 🔜 SPRINT 3 — interfaces e implementações de negócio
│       │   ├── __init__.py
│       │   ├── interfaces/
│       │   │   ├── i_schema_comparator.py
│       │   │   ├── i_table_reconciler.py
│       │   │   ├── i_ingestion_strategy.py
│       │   │   └── i_purge_strategy.py
│       │   ├── models/                  # Value Objects: contextos e resultados
│       │   │   ├── ingestion_context.py
│       │   │   ├── ingestion_result.py
│       │   │   ├── purge_context.py
│       │   │   ├── purge_result.py
│       │   │   ├── schema_diff.py
│       │   │   ├── reconciliation_result.py
│       │   │   └── ookla_dataset.py
│       │   ├── default_schema_comparator.py
│       │   ├── hive_table_reconciler.py
│       │   ├── date_based_ingestion_strategy.py
│       │   └── s3_purge_strategy.py
│       │
│       └── utils/                       # utilitários compartilhados (logs, helpers)
│           └── __init__.py
│
├── dags/                                # 🔜 SPRINTS 4 e 5 — DAGs do Airflow
│   ├── dag_batimento_bases.py
│   ├── dag_atualizacao_schema.py
│   ├── dag_particionamento.py
│   ├── dag_expurgo.py
│   └── dag_ingestao_diaria.py
│
├── docker-compose.yml                   # ambiente local de desenvolvimento
├── hive-conf/
│   └── hive-site.xml                    # configuração do Hive Metastore
├── logs/                                # logs do Airflow (criado automaticamente)
├── plugins/                             # plugins do Airflow (opcional)
└── README.md                            # este arquivo
```

---

## Pré-requisitos

- Python 3.11+
- pip

---

## Carregamento de configuração

### Em produção (variáveis de ambiente — Docker / OpenShift)

```python
from ookla.config.pipeline_config import OoklaPipelineConfig

config = OoklaPipelineConfig.from_env()
```

As variáveis são injetadas via `docker-compose.yml` (DEV) ou `ConfigMap` / `Secrets` (OpenShift/PRD).

### Em desenvolvimento local (arquivo JSON)

```python
from ookla.config.pipeline_config import OoklaPipelineConfig

config = OoklaPipelineConfig.from_json_file("config/dev.json")
```

---

## Variáveis de ambiente — Sprint 1

| Variável | Obrigatória | Padrão | Descrição |
|---|---|---|---|
| `OOKLA_ENVIRONMENT` | Não | `DEV` | Ambiente: `DEV`, `HML` ou `PRD` |
| `OOKLA_S3_BUCKET` | **Sim** | — | Nome do bucket S3 / MinIO |
| `OOKLA_S3_REGION` | Não | `us-east-1` | Região do S3 |
| `OOKLA_S3_RAW_PREFIX` | Não | `raw` | Prefixo dos arquivos brutos |
| `OOKLA_S3_PROCESSED_PREFIX` | Não | `processed` | Prefixo dos arquivos processados |
| `OOKLA_S3_ACCESS_KEY` | **Sim** | — | Chave de acesso S3 / MinIO |
| `OOKLA_S3_SECRET_KEY` | **Sim** | — | Chave secreta S3 / MinIO |
| `OOKLA_S3_ENDPOINT` | Não | `""` | Endpoint customizado (MinIO local) |
| `OOKLA_HIVE_THRIFT_URI` | **Sim** | — | URI thrift do Hive Metastore |
| `OOKLA_HIVE_DATABASE` | Não | `ookla` | Database padrão no Hive |
| `OOKLA_HIVE_WAREHOUSE_DIR` | **Sim** | — | Diretório warehouse do Hive |
| `OOKLA_SPARK_MASTER` | Não | `local[*]` | URL do Spark Master |
| `OOKLA_SPARK_EXECUTOR_MEMORY` | Não | `1g` | Memória por executor |
| `OOKLA_SPARK_EXECUTOR_CORES` | Não | `1` | Cores por executor |
| `OOKLA_PURGE_RETENTION_MONTHS` | Não | `24` | Meses de retenção de dados |
| `OOKLA_PURGE_DRY_RUN` | Não | `true` | Simular expurgo sem deletar |

---

## Premissas de desenvolvimento

1. **Zero hardcode** — nenhum valor de configuração fixo no código.
2. **Imutabilidade** — todas as classes de configuração são `frozen dataclass`.
3. **Desacoplamento do Airflow** — as classes de configuração e domínio não importam nada do Airflow.
4. **Testabilidade** — todo carregamento de variáveis de ambiente é mockável via `unittest.mock.patch.dict`.
5. **Portabilidade** — trocar de Docker para OpenShift exige apenas mudar as variáveis de ambiente.
