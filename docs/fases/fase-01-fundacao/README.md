# Fase 1 — Fundação

[Voltar ao índice principal](../../../README.md) | Fase anterior: Nenhuma | Próxima fase: [Fase 2 — Ingestão CDC Contínua](../fase-02-ingestao-cdc/README.md)

## Resumo

Provisionamento da infraestrutura mínima do Lakehouse local (banco OLTP/metadados, storage S3 compatível e catálogo Iceberg REST) sob limites estritos de RAM, seguido de um teste ponta a ponta que cria a primeira tabela Iceberg (`bronze.events`), grava dois lotes e valida a arquitetura de metadados descrita nos Capítulos 1 e 2 de *Apache Iceberg: The Definitive Guide* (`Catalog -> metadata.json -> Manifest List -> Manifest Files -> Data Files`).

> O ponto-chave desta fase foi comprovar na prática o desacoplamento entre catálogo e dados: o Lakekeeper gerencia apenas ponteiros atômicos e credenciais temporárias via STS, enquanto PyIceberg e DuckDB gravam e leem diretamente no Pigsty Silo — viabilizando um Lakehouse ACID completo consumindo apenas 1280M de teto permanente sem JVM.

## Sumário

- [O que foi construído](#o-que-foi-construído)
- [Como cada peça se conecta](#como-cada-peça-se-conecta)
- [Recursos e orçamento de RAM](#recursos-e-orçamento-de-ram)
- [Decisões e incidentes](#decisões-e-incidentes)
- [Como reproduzir](#como-reproduzir)
- [Resultados esperados e onde visualizar](#resultados-esperados-e-onde-visualizar)
- [Leituras relacionadas](#leituras-relacionadas)

## O que foi construído

A estrutura divide o laboratório em quatro camadas leves, todas rodando sem JVM:

- **Object Storage (Pigsty Silo):** emula o Amazon S3 / GCS localmente por meio do bucket `warehouse` (fork comunitário drop-in do MinIO), inicializado de forma idempotente por [infra/silo/init.sh](../../../infra/silo/init.sh). É nele que ficam gravados tanto os arquivos de dados (`.parquet`) quanto toda a árvore de metadados do Apache Iceberg.
- **Catálogo REST e Persistência (Lakekeeper + PostgreSQL Catalog):** o Lakekeeper é o servidor de catálogo escrito em Rust que implementa a especificação aberta Iceberg REST Catalog, configurado por [infra/lakekeeper/init.sh](../../../infra/lakekeeper/init.sh). Ele não armazena dados de tabelas; gerencia namespaces, permissões e o ponteiro atômico para o arquivo `metadata.json` vigente de cada tabela, persistindo esse estado no database dedicado `lakekeeper` dentro do PostgreSQL.
- **Banco de Origem Preparado (PostgreSQL OLTP):** sobe já na Fase 1 com `wal_level=logical` ativado e inicializado via [infra/postgres/init.sh](../../../infra/postgres/init.sh) (database `oltp`, schema `app` e role `debezium` com `REPLICATION`) para que a replicação lógica esteja pronta quando o Debezium entrar na Fase 2.
- **Clientes de Computação e Inspeção (DuckDB + PyIceberg via `uv`):** substituem o Spark, declarados em [pyproject.toml](../../../pyproject.toml) e validados por [scripts/fase1_metadata.py](../../../scripts/fase1_metadata.py) — que cria `bronze.events` com *Hidden Partitioning* por dia (`day(event_ts)` -> `event_day`), grava dois lotes em datas distintas, lê e inspeciona o `metadata.json`/manifests/data files diretamente do Silo e executa agregação SQL no DuckDB conectado ao catálogo REST do Lakekeeper.
- **Orquestração de serviços:** definida em [docker-compose.yml](../../../docker-compose.yml) com placeholders de ambiente em [.env.example](../../../.env.example).

## Como cada peça se conecta

| Serviço / Ferramenta | Porta (Host) | Protocolo | Papel na Arquitetura |
| :--- | :--- | :--- | :--- |
| Pigsty Silo (API S3) | `9000` | HTTP / S3 | Recebe leitura e escrita direta de arquivos `.parquet`, `.avro` e `.json`. |
| Pigsty Silo (Console Web) | `9001` | HTTP | Interface visual para navegar pelos objetos gravados no bucket `warehouse`. |
| Lakekeeper | `8181` | HTTP REST | Controla transações ACID, credential vending e expõe a UI do catálogo (`/ui`). |
| PostgreSQL (`lakekeeper` DB) | Interna (`5432`) | TCP / Wire | Armazena o estado transacional e os ponteiros de metadados do Lakekeeper. |
| PostgreSQL (`oltp` DB) | `5432` | TCP / Wire | Banco transacional de origem na mesma instância Postgres (preparado para CDC na Fase 2). |
| DuckDB / PyIceberg | Processo local | HTTP + S3 | Motores leves rodando via `uv` no host local. |

Os dados pesados nunca passam pelo catálogo. Quando [scripts/fase1_metadata.py](../../../scripts/fase1_metadata.py) cria uma tabela e insere linhas, ocorrem quatro passos em sequência:

1. **Descoberta (Cliente -> Lakekeeper):** o PyIceberg ou DuckDB envia uma requisição REST para `http://localhost:8181/catalog` consultando o warehouse e registrando o namespace (`bronze`).
2. **Delegação de Acesso / Credential Vending (Lakekeeper -> Cliente):** com STS habilitado no Pigsty Silo (`sts-enabled: true`, `remote-signing-enabled: false`), o Lakekeeper valida o acesso e devolve ao cliente o caminho S3 da tabela junto com credenciais temporárias geradas via AWS STS com escopo restrito ao prefixo daquela tabela.
3. **Escrita Física (Cliente -> Silo):** o cliente escreve diretamente na porta `9000` do Silo os arquivos de dados (`.parquet`), o manifest file (`*-m0.avro`), o manifest list (`snap-*.avro`) e o novo arquivo de metadados (`*.metadata.json`).
4. **Commit Atômico (Cliente -> Lakekeeper -> Postgres Catalog):** somente depois que todos os arquivos estão salvos no Silo, o cliente faz um `POST` ao Lakekeeper pedindo para apontar a tabela para o novo `metadata.json`. O Lakekeeper executa uma troca atômica (Compare-And-Swap) no PostgreSQL do catálogo — se dois pipelines tentarem gravar simultaneamente, um conclui e o outro recebe erro de conflito (`409`), garantindo isolamento transacional sem locks distribuídos.

## Recursos e orçamento de RAM

- **PostgreSQL 17 (`postgres:17-alpine`, limite `512M`):** `wal_level=logical`, isolando os databases `oltp` e `lakekeeper`.
- **Pigsty Silo (`pgsty/silo:latest`, limite `512M`):** bucket `warehouse` criado de forma idempotente pelo container one-shot `silo-init` (`64M`, `pgsty/mc:latest`).
- **Lakekeeper (`quay.io/lakekeeper/catalog:v0.15.1`, limite `256M`):** inicializado via `lakekeeper-migrate` (`256M`, one-shot) e `lakekeeper-init` (`64M`, one-shot), registrando o warehouse `lakehouse` apontando para o Silo (`s3-compat`, `path-style-access: true`, `sts-enabled: true`, `remote-signing-enabled: false`).
- **Orçamento ativo na Fase 1:** `1280M` permanentes (`postgres` + `silo` + `lakekeeper`), todas as portas com bind em `${BIND_ADDR:-127.0.0.1}`.
- **Cliente Python (`uv`, Python 3.12):** `pyiceberg[pyarrow,pyiceberg-core,s3fs]`, `pyarrow`, `duckdb` e `python-dotenv`.

## Decisões e incidentes

- **Substituição de `quay.io/minio/minio` por `pgsty/silo` + `pgsty/mc`:** o pull inicial das imagens oficiais da MinIO na Quay.io falhou com `401 Unauthorized` devido à restrição de acesso público às imagens comunitárias. Optou-se pelo fork comunitário mantido pelo projeto Pigsty (`pgsty/silo` e `pgsty/mc`) como drop-in replacement para preservar a compatibilidade S3/STS com Lakekeeper e AWS SDK v2 (Debezium na Fase 2), manter o Console Web na porta `9001` e evitar depuração de divergências de protocolo S3 fora do escopo do laboratório.
- **Extras `pyiceberg-core` e `s3fs` no PyIceberg:** ao executar `table.append()` em `bronze.events` (com *Hidden Partitioning* `DayTransform`), o PyIceberg exige o módulo Rust `pyiceberg_core` para `pyarrow_transform` no cálculo das partições. A dependência foi ajustada para `pyiceberg[pyarrow,pyiceberg-core,s3fs]` em [pyproject.toml](../../../pyproject.toml).
- **Credential Vending via STS no Pigsty Silo (`sts-enabled: true`, `remote-signing-enabled: false`):** com `sts-enabled: false`, o Lakekeeper ativou *Remote Signing* por padrão, fazendo o PyIceberg cair no fallback `FsspecFileIO`/`s3fs` e falhar com `AccessDenied` no `PutObject` concorrente de manifests no segundo `append`. Habilitar STS nativo no `storage-profile` do Lakekeeper ativou Credential Vending real via STS do Silo e restaurou o uso direto do `PyArrowFileIO`.
- **Metadados comprimidos com gzip (`*.gz.metadata.json`):** o Lakekeeper grava os arquivos de metadado Iceberg comprimidos em gzip por padrão; [scripts/fase1_metadata.py](../../../scripts/fase1_metadata.py) detecta o header `\x1f\x8b` e descomprime antes de parsear o JSON.
- **Autenticação do Lakekeeper desativada por escopo (`Warning: Authentication is OFF`):** decisão intencional para as fases iniciais do laboratório, com acesso isolado na camada de rede via `BIND_ADDR=127.0.0.1` (acesso apenas local ou via túnel SSH). Evita adicionar um IdP em JVM (como Keycloak) e OpenFGA dentro do orçamento de 2,5–3 GB de RAM; posteriormente pode ser acoplado um IdP OIDC leve em Go (ex.: Dex ou Authelia) via `LAKEKEEPER__OPENID_PROVIDER_URI`.

## Como reproduzir

1. Adicionar o hostname `silo` em `/etc/hosts` apontando para `127.0.0.1` (idempotente), mantendo `http://silo:9000` consistente entre containers e host:
   ```bash
   grep -qE '\bsilo\b' /etc/hosts || echo '127.0.0.1 silo' | sudo tee -a /etc/hosts
   ```
2. Criar o `.env` a partir de [.env.example](../../../.env.example), preencher credenciais e `LAKEKEEPER_PG_ENCRYPTION_KEY`, e subir a infraestrutura:
   ```bash
   cp .env.example .env
   docker compose up -d
   docker compose ps -a
   ```
3. Instalar dependências com `uv` e executar a validação ponta a ponta:
   ```bash
   uv sync
   uv run python scripts/fase1_metadata.py
   ```
4. Conferir o consumo real de memória:
   ```bash
   docker stats --no-stream --format "table {{.Name}}\t{{.MemUsage}}\t{{.MemPerc}}"
   ```

## Resultados esperados e onde visualizar

- **Containers:** todos os one-shots (`silo-init`, `lakekeeper-migrate`, `lakekeeper-init`) finalizam com `Exited (0)` e os três serviços permanentes ficam `Up (healthy)`.
- **`metadata.json`:** `format_version: 2`, dois snapshots encadeados (`parent_snapshot_id` do segundo apontando para o primeiro) e `metadata_log_count >= 2` (um arquivo de metadado imutável por commit).
- **`manifests` e `data files`:** dois manifests Avro (`added_snapshot_id`, contagem de arquivos e `partition_summaries`) apontando para dois `.parquet` em partições distintas derivadas de `day(event_ts)` (`event_day`) sem coluna física de partição no schema (*Hidden Partitioning*).
- **DuckDB:** agregação por dia (`count(*)` e `sum(amount)`) executada diretamente sobre `lk.bronze.events` via extensão `iceberg`.
- **Lakekeeper UI:** `http://localhost:8181/ui` — exibe o warehouse `lakehouse`, o namespace `bronze` e a tabela `events`.
- **Pigsty Silo Console Web:** `http://localhost:9001` — login com `SILO_ROOT_USER` e `SILO_ROOT_PASSWORD` do `.env`. Em `warehouse/<table_uuid>/` ficam visíveis `metadata/` (`*.gz.metadata.json`, `snap-*.avro`, `*-m0.avro`) e `data/event_day=.../` (`.parquet`).
- **Acesso remoto via túnel SSH (servidor headless):**
  ```bash
  ssh -N -L 8181:127.0.0.1:8181 -L 9001:127.0.0.1:9001 usuario@servidor
  ```

## Leituras relacionadas

- [Apache Iceberg: The Definitive Guide](../../leituras/apache-iceberg-the-definitive-guide.md) — Caps. 1, 2, 3 (leitura) e 5 (arquitetura de metadados e catálogos REST).
- [DuckDB in Action](../../leituras/duckdb-in-action.md) — Cap. 2 (2.4), Cap. 5 (5.1, 5.5), Cap. 6 (6.1–6.2, 6.5) e Cap. 10 (10.4).
