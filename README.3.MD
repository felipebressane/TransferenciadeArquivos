# Ookla Pipeline — README v3 (Pós-Handoff)

> **Versão:** Sprint 2 revisada — incorpora as decisões do handoff (itens 13/14)
> **Data:** Junho 2026
> **Status:** Sprint 1 ✅ | Sprint 2 ✅ (parcial — IFileHandler, IViewManager, ICompletionSignal, IMetricsEmitter pendentes de implementação) | Sprint 3 🔲

---

## Contexto

Pipeline de dados Big Data para processar arquivos Ookla Speedtest® entregues diariamente pelo NiFi. O processo novo (este repositório) recebe os arquivos do NiFi, valida, transforma, particiona e disponibiliza no bucket S3, com registro no Hive Metastore e geração de views Trino para consumo via Denodo/BI.

**Stack:** Apache Airflow · Apache Spark · Hive Metastore · S3/MinIO · Trino
**Ambiente DEV:** Docker Compose (ver `docker-compose.yml`)
**Ambiente PRD:** Kubernetes/OpenShift com Spark-on-K8s

---

## Estrutura de diretórios

```
ookla-pipeline/
│
├── config/
│   └── dev.json                        # Configuração do ambiente de desenvolvimento local
│
├── src/
│   └── ookla/
│       ├── __init__.py
│       │
│       ├── domain/                     # Enums e Value Objects — sem dependências externas
│       │   ├── __init__.py
│       │   ├── enums.py                # Todos os enums do domínio
│       │   └── value_objects.py        # Value Objects imutáveis (infra + negócio)
│       │
│       ├── config/                     # Camada de configuração — Sprint 1
│       │   ├── __init__.py
│       │   ├── pipeline_config.py      # OoklaPipelineConfig (raiz)
│       │   └── sub_configs.py          # S3Config, HiveMetastoreConfig, SparkConfig,
│       │                               #   IngestionConfig, PurgeConfig
│       │
│       ├── interfaces/                 # ABCs (contratos) — Sprint 2
│       │   ├── __init__.py
│       │   ├── i_storage_client.py     # IStorageClient
│       │   ├── i_metastore_client.py   # IMetastoreClient
│       │   ├── i_spark.py              # ISparkSessionFactory, IDataReader, IDataWriter
│       │   ├── i_data_validator.py     # IDataValidator + ValidationResult
│       │   ├── i_view_manager.py       # IViewManager + ViewDefinition
│       │   └── i_observability.py      # ICompletionSignal, IMetricsEmitter, ExecutionEvent
│       │
│       └── infrastructure/             # Implementações concretas — Sprint 2
│           ├── __init__.py
│           ├── minio_storage_client.py        # MinioStorageClient → IStorageClient
│           ├── hive_thrift_metastore_client.py # HiveThriftMetastoreClient → IMetastoreClient
│           └── spark_impl.py                  # LocalSparkSessionFactory → ISparkSessionFactory
│                                              # SparkDataReader → IDataReader
│                                              # SparkDataWriter → IDataWriter
│
├── dags/                               # DAGs Airflow — Sprint 4/5
│   └── (a criar)
│
├── tests_sprint2/                      # Testes unitários Sprint 2
│   └── unit/
│       └── test_infrastructure.py      # 43 testes com MagicMock
│
├── docker-compose.yml                  # Ambiente DEV local (10 serviços)
├── README.md                           # Sprint 1
├── README.2.MD                         # Sprint 2
└── README.3.MD                         # ← Este arquivo (pós-handoff)
```

---

## Módulos Python — descrição detalhada

### `domain/enums.py`

Todos os enums do projeto. Evitam strings mágicas em qualquer parte do código.

| Enum | Valores | Uso |
|---|---|---|
| `Environment` | `DEV`, `HML`, `PRD` | Identifica o ambiente de execução |
| `IngestionMode` | `INCREMENTAL`, `FULL_REPLACE`, `ACCUMULATION`, `DATE_BASED` | Regime de ingestão da base |
| `PartitionStrategy` | `YEAR_MONTH`, `YEAR`, `DATE`, `NONE` | Estratégia de particionamento |
| `StorageFormat` | `PARQUET`, `ORC`, `CSV`, `JSON` | Formato de arquivo |
| `ReconciliationStatus` | `TABLE_FOUND`, `TABLE_CREATED`, `TABLE_RECREATED`, `ERROR` | Resultado do batimento de tabelas |

**ADR-001:** Particionamento padrão adotado é `YEAR_MONTH` com colunas `year INT, month INT`.
Paths S3: `<dataset>/processed/year=YYYY/month=MM/<arquivo>.parquet`

**Regimes de ingestão (IngestionMode):**
- `INCREMENTAL` — acrescenta novos registros por partição `year/month` (uso geral)
- `FULL_REPLACE` — delete-prévio da partição + re-escrita completa (Android/iOS)
- `ACCUMULATION` — append com campo `ingestion_date DATE` (Buildings/SiteFinder)
- `DATE_BASED` — mantido para compatibilidade; equivale a INCREMENTAL com filtro por data

---

### `domain/value_objects.py`

Objetos imutáveis (`frozen=True`) que trafegam entre as camadas sem acoplamento a frameworks.

| Classe | Responsabilidade |
|---|---|
| `ColumnDefinition` | Representa uma coluna: nome, tipo, nulabilidade |
| `TableMetadata` | Metadados completos de uma tabela Hive: location, colunas, formato |
| `OoklaDataset` | Arquivo Ookla a processar: caminho, formato, data de referência, tamanho |
| `IngestionContext` | Entrada de uma operação de ingestão: dataset, `year`, `month`, regime, limites de arquivo |
| `IngestionResult` | Saída de uma ingestão: linhas, partições, arquivos gravados, duração |
| `SchemaDiff` | Diferenças entre dois schemas: colunas adicionadas, removidas, tipo alterado |
| `ReconciliationResult` | Resultado do batimento de tabela: status, schema atualizado |
| `PurgeContext` | Entrada de uma operação de expurgo: tabela, retenção, dry_run |
| `PurgeResult` | Saída de um expurgo: arquivos/bytes removidos, partições afetadas |
| `ValidationResult` | Saída de uma validação: total, duplicatas, inválidas, erros |
| `ExecutionEvent` | Evento de execução registrado pelo IMetricsEmitter: etapa, status, volume, duração |
| `ViewDefinition` | Definição de uma view Trino: tabela fonte, casts LGPD, colunas excluídas |

**Nota sobre `IngestionContext`:**
- `year: int` e `month: int` substituem `ano`/`mes` (ADR-001)
- `ingestion_date: Optional[date]` — obrigatório apenas no regime `ACCUMULATION`
- `partition_path()` → retorna `year=YYYY/month=MM` pronto para paths S3

---

### `config/pipeline_config.py`

`OoklaPipelineConfig` — classe raiz, único ponto de entrada da configuração.

```python
# Produção / Docker / Kubernetes
config = OoklaPipelineConfig.from_env()

# Desenvolvimento local / testes
config = OoklaPipelineConfig.from_json_file("config/dev.json")
```

---

### `config/sub_configs.py`

Seis sub-configs imutáveis, cada uma responsável por um domínio:

| Classe | Campos notáveis | Variáveis obrigatórias |
|---|---|---|
| `S3Config` | `bucket_name`, `raw_prefix`, `processed_prefix`, `endpoint_url` | `OOKLA_S3_BUCKET`, `OOKLA_S3_ACCESS_KEY`, `OOKLA_S3_SECRET_KEY` |
| `HiveMetastoreConfig` | `thrift_uri`, `database`, `warehouse_dir`, timeouts | `OOKLA_HIVE_THRIFT_URI`, `OOKLA_HIVE_WAREHOUSE_DIR` |
| `SparkConfig` | `master`, memória/cores, **`k8s_image`**, **`k8s_namespace`**, **`k8s_service_account`**, **`k8s_pod_template`** | — (todos opcionais com defaults) |
| `IngestionConfig` | `partition_columns` (`["year","month"]`), **`max_file_size_mb`** (128), **`min_file_size_mb`** (32) | — |
| `PurgeConfig` | `retention_months`, `dry_run_by_default` (true por padrão) | — |

**Campos K8s no SparkConfig:**
Em DEV ficam vazios — `to_spark_conf_dict()` os omite automaticamente do SparkConf.
Em PRD, o `master` vira `k8s://<api-server>` e os campos K8s são obrigatórios via ConfigMap/Secret.

**Controle de arquivo (IngestionConfig):**
- `max_file_size_mb` — arquivos maiores que esse limite são divididos (`split_and_write`)
- `min_file_size_mb` — arquivos menores que esse limite são consolidados (`merge_and_write`)

---

### `interfaces/i_storage_client.py` — `IStorageClient`

Contrato de acesso ao storage (S3/MinIO). Métodos: `list_files`, `file_exists`, `delete_file`, `delete_prefix`, `upload_file`.

---

### `interfaces/i_metastore_client.py` — `IMetastoreClient`

Contrato de acesso ao Hive Metastore. Métodos: `table_exists`, `get_table_metadata`, `list_tables`, `create_table`, `drop_table`, `add_partition`, `repair_table`, `get_columns`.

---

### `interfaces/i_spark.py` — `ISparkSessionFactory`, `IDataReader`, `IDataWriter`

- **`ISparkSessionFactory`** — criação e ciclo de vida de SparkSessions
- **`IDataReader`** — leitura de Parquet/CSV com inferência de schema
- **`IDataWriter`** — escrita particionada com controle de tamanho:
  - `write_partitioned()` — escrita padrão
  - `split_and_write()` — divide arquivos grandes (> `max_file_size_mb`)
  - `merge_and_write()` — consolida small files (< `min_file_size_mb`)

---

### `interfaces/i_data_validator.py` — `IDataValidator`

Contrato de validação de qualidade antes da escrita no bucket.
Métodos: `validate()`, `remove_duplicates()`, `filter_valid_rows()`.
Retorna `ValidationResult` com contagem de duplicatas e linhas inválidas.

---

### `interfaces/i_view_manager.py` — `IViewManager`

Contrato de gerenciamento de views Trino (Opção A — LGPD).
Cada base tem no máximo uma view: `hive.default.<base>_view`.
A view é o único ponto de máscara LGPD antes da exposição ao Denodo/BI.
Métodos: `view_exists`, `create_or_replace_view`, `drop_view`, `get_view_definition`, `list_views`.

---

### `interfaces/i_observability.py` — `ICompletionSignal`, `IMetricsEmitter`

**`ICompletionSignal`** — Port do sinal de conclusão do NiFi.
O NiFi deposita um arquivo sentinela no S3 após a ingestão diária.
Métodos: `is_ready`, `wait_for_signal`, `acknowledge`.

**`IMetricsEmitter`** — Port de métricas e observabilidade (SMART OSS).
Registra cada etapa do pipeline com alertas configuráveis. Alerta especial:
`emit_schema_change()` — disparado quando o layout/schema do arquivo muda,
conforme requisito: *"em caso de alteração de layout nos arquivos, o usuário deverá ser informado"*.
Métodos: `emit_event`, `emit_alert`, `emit_schema_change`, `emit_pipeline_summary`.

---

### `infrastructure/minio_storage_client.py` — `MinioStorageClient`

Implementação de `IStorageClient` via boto3.
Funciona com MinIO (DEV) e S3 real (PRD) — apenas variáveis de ambiente mudam.

### `infrastructure/hive_thrift_metastore_client.py` — `HiveThriftMetastoreClient`

Implementação de `IMetastoreClient` via PyHive/thrift.
Dependência: `pip install pyhive thrift thrift-sasl`

### `infrastructure/spark_impl.py`

- `LocalSparkSessionFactory` → `ISparkSessionFactory` (injeta configs S3A para MinIO)
- `SparkDataReader` → `IDataReader`
- `SparkDataWriter` → `IDataWriter`

Dependência: `pip install pyspark`

---

## Interfaces pendentes de implementação (Sprint 3)

| Interface | Implementação prevista |
|---|---|
| `IFileHandler` | `FileHandler` — detecta tipo e descompacta arquivos do NiFi |
| `IViewManager` | `TrinoViewManager` — cria/atualiza views via Trino JDBC |
| `ICompletionSignal` | `S3CompletionSignal` — verifica sentinela no bucket |
| `IMetricsEmitter` | `SmartOssEmitter` — emite métricas para o SMART OSS |
| `IDataValidator` | `DefaultDataValidator` — valida duplicatas e linhas inválidas |
| `ISchemaComparator` | `DefaultSchemaComparator` — compara schemas via SchemaDiff |
| `ITableReconciler` | `HiveTableReconciler` — batimento e recriação de tabelas |
| `IIngestionStrategy` | `IncrementalIngestionStrategy`, `FullReplaceIngestionStrategy`, `AccumulationIngestionStrategy` |
| `IPurgeStrategy` | `S3PurgeStrategy` — expurgo por partição year/month |

---

## Fluxo do pipeline (visão geral)

```
NiFi (ingestão externa)
  ↓ arquivo sentinela no S3
ICompletionSignal.is_ready()
  ↓
IFileHandler.prepare()         # detecta tipo + descompacta se necessário
  ↓
IDataValidator.validate()      # duplicatas + falhas → IMetricsEmitter.emit_alert()
  ↓
ISchemaComparator.compare()    # batimento de schema → IMetricsEmitter.emit_schema_change()
  ↓
ITableReconciler.reconcile()   # cria/recria tabela no Hive se necessário
  ↓
IIngestionStrategy.ingest()    # lê, adiciona year/month, grava particionado no S3
  │  (split se > max_file_size_mb; merge se < min_file_size_mb)
  ↓
IMetastoreClient.add_partition() + repair_table()
  ↓
IViewManager.create_or_replace_view()   # atualiza view Trino hive.default.<base>_view
  ↓
IMetricsEmitter.emit_pipeline_summary() # registro final no SMART OSS
  ↓
Trino / Denodo / BI (consumo)
```

---

## Executando os testes unitários

```bash
# Na pasta ookla-tests/ com o venv ativo:
export PYTHONPATH="../ookla-pipeline/src:$PYTHONPATH"

# Sprint 1 (4 testes)
./run_tests_com_evidencias.sh sprint1_config unit/test_config.py

# Sprint 2 (43 testes com mock)
./run_tests_com_evidencias.sh sprint2_infraestrutura unit/test_infrastructure.py
```

Os testes unitários **não precisam de Docker** — usam `MagicMock` para todas as dependências externas.

---

## Mudanças desta versão (pós-handoff)

| Item | Mudança |
|---|---|
| ADR-001 | Particionamento `ano/mes` → `year INT, month INT` em todo o modelo |
| IngestionMode | Adicionados `FULL_REPLACE` e `ACCUMULATION` (3 regimes reais) |
| IngestionContext | `year: int`, `month: int`, `partition_path()`, `ingestion_date` (Regime 3) |
| SparkConfig | 4 campos K8s opcionais: `k8s_image`, `k8s_namespace`, `k8s_service_account`, `k8s_pod_template` |
| IViewManager | Nova interface — views Trino com máscara LGPD (Opção A aprovada) |
| ICompletionSignal | Nova interface — Port do sinal de conclusão do NiFi |
| IMetricsEmitter | Nova interface — Port de observabilidade/alertas para o SMART OSS |
| ExecutionEvent | Novo Value Object — registro de cada etapa do pipeline |
| ViewDefinition | Novo Value Object — definição de view Trino com casts e máscaras LGPD |
| value_objects.py | Centraliza todos os Value Objects (infra + negócio) em um único arquivo |
