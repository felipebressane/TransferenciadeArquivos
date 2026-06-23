# Ookla Pipeline — Sprint 2: Interfaces e Implementações de Infraestrutura

## Arquivos entregues nesta sprint

```
ookla-pipeline/
└── src/ookla/
    ├── domain/
    │   └── value_objects.py          # ✅ SPRINT 2 — ColumnDefinition, TableMetadata
    ├── interfaces/                   # ✅ SPRINT 2 — ABCs (contratos)
    │   ├── __init__.py
    │   ├── i_storage_client.py       # IStorageClient
    │   ├── i_metastore_client.py     # IMetastoreClient
    │   └── i_spark.py                # ISparkSessionFactory, IDataReader, IDataWriter
    └── infrastructure/               # ✅ SPRINT 2 — implementações concretas
        ├── __init__.py
        ├── minio_storage_client.py   # MinioStorageClient (boto3 → MinIO / S3)
        ├── hive_thrift_metastore_client.py  # HiveThriftMetastoreClient (PyHive)
        └── spark_impl.py             # LocalSparkSessionFactory, SparkDataReader,
                                      #   SparkDataWriter
```

**Testes e evidências** (pasta apartada `ookla-tests/`):
```
ookla-tests/
├── run_tests_com_evidencias.sh       # script de execução com geração de evidências
├── gerar_relatorio.py                # gera o relatório HTML legível (em português)
├── explicacoes_testes.py             # explicações de todos os testes (Sprint 1 + 2)
├── identidade_visual_ookla.py        # paleta de cores e fontes do projeto
├── logo_minsait.py                   # logo Minsait em base64
├── unit/
│   ├── test_config.py                # ✅ SPRINT 1 — 4 testes de configuração
│   └── test_infrastructure.py        # ✅ SPRINT 2 — 43 testes com mocks
└── evidencias/
    └── sprint2_infraestrutura/       # gerado automaticamente ao rodar o script
        ├── junit_<timestamp>.xml
        ├── relatorio_<timestamp>.html
        ├── relatorio_legivel_<timestamp>.html
        └── console_<timestamp>.log
```

---

## Dependências da Sprint 2

Instale no ambiente virtual antes de executar as implementações concretas.
Os **testes unitários não requerem nenhuma dependência externa** — usam mocks.

```bash
# Storage (MinioStorageClient)
pip install boto3

# Metastore (HiveThriftMetastoreClient)
pip install pyhive thrift thrift-sasl

# Spark (LocalSparkSessionFactory, SparkDataReader, SparkDataWriter)
pip install pyspark
```

---

## Estrutura das interfaces (contratos)

### IStorageClient
Abstrai o acesso ao storage (S3/MinIO). Métodos:
- `list_files(prefix)` → lista objetos com o prefixo
- `file_exists(path)` → verifica existência
- `delete_file(path)` → remove um objeto
- `delete_prefix(prefix)` → remove todos os objetos do prefixo, retorna contagem
- `upload_file(local_path, remote_path)` → faz upload de arquivo local

### IMetastoreClient
Abstrai o catálogo de metadados Hive. Métodos:
- `table_exists(database, table_name)` → verifica existência
- `get_table_metadata(database, table_name)` → retorna `TableMetadata`
- `list_tables(database)` → lista tabelas do database
- `create_table(metadata)` → cria tabela no Hive
- `drop_table(database, table_name, purge)` → remove tabela
- `add_partition(database, table_name, partition_values)` → adiciona partição
- `repair_table(database, table_name)` → executa MSCK REPAIR TABLE
- `get_columns(database, table_name)` → retorna lista de `ColumnDefinition`

### ISparkSessionFactory
- `create_session(app_name, extra_configs)` → cria e retorna SparkSession
- `stop_session()` → encerra a sessão ativa
- `get_session()` → retorna a sessão ativa, ou None

### IDataReader
- `read_parquet(path, schema)` → lê Parquet, retorna DataFrame
- `read_csv(path, header, infer_schema, delimiter)` → lê CSV, retorna DataFrame
- `infer_schema(path, storage_format)` → infere schema, retorna `List[ColumnDefinition]`

### IDataWriter
- `write_partitioned(dataframe, path, partition_columns, mode, storage_format)` → grava com particionamento
- `write(dataframe, path, mode, storage_format)` → grava sem particionamento

---

## Executando os testes unitários

Os testes da Sprint 2 **não dependem de Docker, MinIO, Hive nem Spark**.
Usam `unittest.mock.MagicMock` para simular todas as dependências externas.

```bash
# Na pasta ookla-tests/, com o venv ativo:
export PYTHONPATH="../ookla-pipeline/src:$PYTHONPATH"
pytest unit/test_infrastructure.py -v
```

**Saída esperada (43 testes):**
```
unit/test_infrastructure.py::TestColumnDefinition::test_creation_with_defaults              PASSED
unit/test_infrastructure.py::TestColumnDefinition::test_creation_not_nullable               PASSED
unit/test_infrastructure.py::TestColumnDefinition::test_str_representation_nullable         PASSED
unit/test_infrastructure.py::TestColumnDefinition::test_str_representation_not_nullable     PASSED
unit/test_infrastructure.py::TestColumnDefinition::test_is_frozen                           PASSED
unit/test_infrastructure.py::TestColumnDefinition::test_equality                            PASSED
unit/test_infrastructure.py::TestColumnDefinition::test_inequality_different_type           PASSED
unit/test_infrastructure.py::TestTableMetadata::test_create_factory                         PASSED
unit/test_infrastructure.py::TestTableMetadata::test_full_name                              PASSED
unit/test_infrastructure.py::TestTableMetadata::test_default_storage_format_is_parquet      PASSED
unit/test_infrastructure.py::TestTableMetadata::test_with_partition_columns                 PASSED
unit/test_infrastructure.py::TestTableMetadata::test_is_frozen                              PASSED
unit/test_infrastructure.py::TestTableMetadata::test_column_list_returns_copy               PASSED
unit/test_infrastructure.py::TestIStorageClient::test_list_files_returns_list               PASSED
unit/test_infrastructure.py::TestIStorageClient::test_file_exists_true                      PASSED
unit/test_infrastructure.py::TestIStorageClient::test_file_exists_false                     PASSED
unit/test_infrastructure.py::TestIStorageClient::test_delete_file_called                    PASSED
unit/test_infrastructure.py::TestIStorageClient::test_delete_prefix_returns_count           PASSED
unit/test_infrastructure.py::TestIStorageClient::test_upload_file_called                    PASSED
unit/test_infrastructure.py::TestIStorageClient::test_list_files_empty_prefix_returns_empty PASSED
unit/test_infrastructure.py::TestIMetastoreClient::test_table_exists_true                   PASSED
unit/test_infrastructure.py::TestIMetastoreClient::test_table_exists_false                  PASSED
unit/test_infrastructure.py::TestIMetastoreClient::test_list_tables_returns_list            PASSED
unit/test_infrastructure.py::TestIMetastoreClient::test_get_table_metadata_returns_metadata PASSED
unit/test_infrastructure.py::TestIMetastoreClient::test_create_table_called_with_metadata   PASSED
unit/test_infrastructure.py::TestIMetastoreClient::test_drop_table_called                   PASSED
unit/test_infrastructure.py::TestIMetastoreClient::test_add_partition_called_with_values    PASSED
unit/test_infrastructure.py::TestIMetastoreClient::test_repair_table_called                 PASSED
unit/test_infrastructure.py::TestIMetastoreClient::test_get_columns_returns_list            PASSED
unit/test_infrastructure.py::TestISparkSessionFactory::test_create_session_returns_session  PASSED
unit/test_infrastructure.py::TestISparkSessionFactory::test_create_session_with_extra_configs PASSED
unit/test_infrastructure.py::TestISparkSessionFactory::test_get_session_returns_none_before_create PASSED
unit/test_infrastructure.py::TestISparkSessionFactory::test_get_session_returns_session_after_create PASSED
unit/test_infrastructure.py::TestISparkSessionFactory::test_stop_session_called             PASSED
unit/test_infrastructure.py::TestIDataReader::test_read_parquet_returns_dataframe           PASSED
unit/test_infrastructure.py::TestIDataReader::test_read_parquet_with_schema                 PASSED
unit/test_infrastructure.py::TestIDataReader::test_read_csv_returns_dataframe               PASSED
unit/test_infrastructure.py::TestIDataReader::test_infer_schema_returns_columns             PASSED
unit/test_infrastructure.py::TestIDataReader::test_infer_schema_parquet_format              PASSED
unit/test_infrastructure.py::TestIDataWriter::test_write_partitioned_called_with_correct_args PASSED
unit/test_infrastructure.py::TestIDataWriter::test_write_partitioned_with_overwrite_mode    PASSED
unit/test_infrastructure.py::TestIDataWriter::test_write_without_partition                  PASSED
unit/test_infrastructure.py::TestIDataWriter::test_write_with_orc_format                    PASSED

43 passed in 0.XXs
```

---

## Gerando evidências de execução

Use o script padronizado para gerar os 4 artefatos de rastreabilidade
(JUnit XML, HTML técnico do pytest, HTML legível com identidade visual
Minsait, e log de console):

```bash
# Na pasta ookla-tests/
./run_tests_com_evidencias.sh sprint2_infraestrutura
```

Os arquivos são gerados em `evidencias/sprint2_infraestrutura/` com timestamp.
O relatório legível (`relatorio_legivel_<timestamp>.html`) exibe:
- Logo Minsait e identidade visual do projeto no cabeçalho
- Resultado geral: total, passou, falhou, pulado
- Card por teste com resumo em português e "Ver detalhes" expansível
  mostrando o que o teste faz e o que ele garante

> Para que o relatório legível seja gerado, os seguintes arquivos devem
> estar na mesma pasta do script: `gerar_relatorio.py`,
> `explicacoes_testes.py`, `identidade_visual_ookla.py`, `logo_minsait.py`.

---

## Testes de integração (requerem Docker)

Com o Docker Compose no ar (`docker compose up -d` no `ookla-pipeline/`):

```bash
# Sprint 2 — integração real com MinIO
pytest integration/test_minio_storage.py -v

# Sprint 2 — integração real com Hive Metastore
pytest integration/test_hive_metastore.py -v

# Sprint 2 — integração real com Spark
pytest integration/test_spark.py -v
```

> Os testes de integração da Sprint 2 serão criados junto com a
> Sprint 3, que também depende dos serviços do Docker Compose.

---

## Premissas da Sprint 2

1. **Interfaces antes de implementações** — qualquer código de negócio (Sprint 3+) depende das ABCs (`interfaces/`), nunca das classes concretas (`infrastructure/`).
2. **Importação condicional de dependências** — `boto3`, `pyhive` e `pyspark` são importados dentro das implementações com `try/except`, evitando que a falta de uma biblioteca quebre toda a aplicação.
3. **Sem acoplamento ao Airflow** — nenhuma classe desta sprint importa qualquer módulo do Airflow.
4. **Trocar MinIO por S3 real** — apenas muda as variáveis `OOKLA_S3_ENDPOINT` (vazio) e credenciais. O código não muda.
5. **Trocar ambiente local por OpenShift** — apenas muda o `OOKLA_SPARK_MASTER` e variáveis de credencial. O código não muda.
