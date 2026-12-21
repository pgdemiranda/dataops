# Implementação em Cloud

[Voltar ao índice principal](../README.md)

Como este laboratório foi desenhado sobre padrões abertos (**Apache Iceberg v2**, **Iceberg REST Catalog**, **S3**, **SQL/dbt** e **SodaCL**), toda a arquitetura pode ser portada para nuvem pública preservando os mesmos princípios — trocando apenas os componentes locais por equivalentes gerenciados conforme a escala e o orçamento.

## Sumário

- [Mapa de equivalência por camada](#mapa-de-equivalência-por-camada)
- [Estratégias arquiteturais por plataforma](#estratégias-arquiteturais-por-plataforma)
- [Como escolher a estratégia](#como-escolher-a-estratégia)

## Mapa de equivalência por camada

| Camada | Local (`mimir`) | AWS | GCP | Databricks |
| :--- | :--- | :--- | :--- | :--- |
| **Origem OLTP** | PostgreSQL 17 (`wal_level=logical`) | Amazon RDS / Aurora PostgreSQL | Cloud SQL / AlloyDB for PostgreSQL | OLTP externo (RDS/Cloud SQL) ou Lakebase |
| **Ingestão CDC** | Debezium Server Iceberg | AWS DMS (CDC) ou Debezium Server em ECS Fargate | **Datastream** (serverless) ou Debezium em Cloud Run / GKE | **Lakeflow Connect** (CDC gerenciado) ou Auto Loader |
| **Object Storage** | Pigsty Silo (`warehouse`) | Amazon S3 / **Amazon S3 Tables** | **Cloud Storage (GCS)** | S3 / GCS / ADLS (storage da conta cloud) |
| **Catálogo Iceberg** | Lakekeeper (REST) | AWS Glue Data Catalog (REST) / S3 Tables Catalog | **BigLake Metastore** (Iceberg REST Catalog) | **Unity Catalog** (Delta UniForm + Iceberg REST API) |
| **Data Contracts** | Soda Core (`--group soda`) | Soda Core em ECS Task / Lambda | Soda Core em Cloud Run Jobs ou Dataplex Data Quality | Lakeflow Expectations (com quarentena) e/ou Soda Core |
| **Transformação Medallion** | DuckDB + `dbt-duckdb` | `dbt-athena` (serverless) ou `dbt-duckdb` em ECS Fargate | **`dbt-bigquery`** (BigQuery Iceberg) ou `dbt-duckdb` em Cloud Run Jobs | **`dbt-databricks`** ou Lakeflow Declarative Pipelines |
| **Manutenção & FinOps** | PyIceberg + `systemd timer` | **S3 Tables** (automático) ou Glue Table Optimizer + EventBridge | Manutenção gerenciada do BigLake Iceberg ou PyIceberg em Cloud Run Jobs + **Cloud Scheduler** | **Predictive Optimization** (`OPTIMIZE`/`VACUUM` automáticos) + Lakeflow Jobs |
| **Segurança / IAM** | Rede local (`127.0.0.1`) + STS | IAM Roles + Lake Formation (credential vending) | IAM + BigLake fine-grained access control | Unity Catalog (RBAC, row/column masking e lineage) |

## Estratégias arquiteturais por plataforma

### 1. GCP (Google Cloud Platform)
Há duas estratégias complementares no GCP dependendo do volume de dados:

- **Rota nativa serverless (BigLake + BigQuery Iceberg — ideal para escala):**
  `Cloud SQL (Postgres)` -> **`Datastream`** (CDC gerenciado sem servidor) gravando em **`GCS`** sob o **`BigLake Metastore`** (catálogo Iceberg REST aberto) -> **`dbt-bigquery`** executando `MERGE INTO` e *partition pruning* sobre *BigQuery Tables for Apache Iceberg* -> validação com `Soda Core` em **Cloud Run Jobs** (ou `Dataplex`) -> orquestração via **Cloud Scheduler + Cloud Workflows** (ou Cloud Composer/Airflow para DAGs complexos).
- **Rota ultraleve ("lift-and-shift" do `mimir` — menor custo para volumes pequenos/médios):**
  Manter exatamente o código Python/SQL deste repositório (`Soda Core`, `dbt-duckdb` e `PyIceberg`) empacotado em containers efêmeros rodando em **Cloud Run Jobs** (cobrança por segundo, zero cluster ocioso), lendo e gravando diretamente no **GCS** + **BigLake Metastore** (ou Lakekeeper no Cloud Run) e disparado pelo **Cloud Scheduler**.

### 2. AWS (Amazon Web Services)
- **Rota nativa Iceberg (`S3 Tables` + Athena):**
  `RDS / Aurora PostgreSQL` -> **`AWS DMS`** (modo CDC) ou `Debezium Server` em **ECS Fargate** -> **`Amazon S3 Tables`** (buckets especializados em Apache Iceberg com compactação, expiração de snapshots e limpeza de *orphan files* gerenciadas automaticamente pela AWS, eliminando a necessidade de manter scripts manuais da Fase 5) -> **`dbt-athena`** para `silver`/`gold` -> `Soda Core` em **ECS Task** -> agendamento com **EventBridge Scheduler + Step Functions**.
- **Rota enxuta com DuckDB:**
  Substituir o Athena por `dbt-duckdb` em **ECS Fargate** para cargas de até dezenas de GB por execução, evitando pagar por volume escaneado em queries exploratórias repetidas e mantendo compatibilidade direta com os modelos deste projeto.

### 3. Databricks (Lakehouse gerenciado ponta a ponta)
- **Rota unificada (`Lakeflow` + `Unity Catalog`):**
  `RDS / Cloud SQL` -> **`Lakeflow Connect`** (captura CDC contínua sem gerenciar conectores Debezium) -> **`Unity Catalog`** com **Delta UniForm** e **Iceberg REST API** (mesma tabela física acessível tanto via Delta quanto via motores Iceberg externos, sem duplicação de dados) -> **`dbt-databricks`** ou **Lakeflow Declarative Pipelines** usando `MERGE INTO` e **Liquid Clustering** (evolução dinâmica do particionamento estático) -> qualidade nativa com **Expectations** (suportando descarte, falha ou quarentena declarativa) -> **`Predictive Optimization`** cuidando automaticamente de compactação, *clustering* e limpeza de arquivos antigos.

## Como escolher a estratégia

- **Menor custo e reuso máximo deste repositório:** **GCP Cloud Run Jobs** ou **AWS ECS Fargate** executando `dbt-duckdb` + `Soda Core` + `PyIceberg` sobre `GCS`/`S3` + catálogo Iceberg REST gerenciado.
- **Escala analítica serverless (centenas de GB a TB+):** **GCP (`Datastream + GCS + BigLake Iceberg + dbt-bigquery`)** ou **AWS (`DMS/Debezium + S3 Tables + dbt-athena`)**.
- **Time enxuto buscando tudo integrado (CDC, governança, lineage e FinOps automático):** **Databricks (`Lakeflow Connect + Unity Catalog/UniForm + dbt-databricks + Predictive Optimization`)**.
- **Por que começar aberto com Iceberg compensa:** como os dados ficam em `.parquet` + metadados abertos Apache Iceberg no object storage, é possível iniciar na rota enxuta (`DuckDB` em Cloud Run/ECS) e promover depois para BigQuery, Athena ou Databricks sem migrar nem reescrever o histórico de dados (*zero vendor lock-in*).
