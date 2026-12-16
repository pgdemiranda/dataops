# DataOps: Lakehouse Local com CDC, Iceberg/Delta e Data Contracts

<p align="right">Pablo Gomes de Miranda</p>

## Resumo

Laboratório prático de engenharia de dados (DataOps) voltado à construção ponta a ponta de um Data Lakehouse local com captura contínua de dados (CDC), formato aberto de tabelas (Apache Iceberg) e governança orientada a Data Contracts. O ambiente foi desenhado para rodar 24/7 em hardware enxuto (orçamento total de 2,5 a 3 GB de RAM), evitando clusters JVM pesados como Kafka e Spark.

## Stack

| Camada | Ferramenta |
| :--- | :--- |
| Origem OLTP e backend do catálogo | PostgreSQL 17 (`wal_level=logical`) |
| Ingestão CDC | Debezium Server Iceberg |
| Object Storage S3 local | Pigsty Silo (`pgsty/silo` + `pgsty/mc`, fork drop-in do MinIO) |
| Catálogo Iceberg REST | Lakekeeper |
| Transformação | DuckDB + `dbt-duckdb` |
| Governança e manutenção | Soda Core + PyIceberg |
| Ambiente Python | `uv` (Python 3.12) |

## Livros Âncoras

- **Principal:** *Apache Iceberg: The Definitive Guide* (O'Reilly, 2024)
- **Apoio:** *Data Contracts* (O'Reilly, 2025)
- **Apoio:** *DuckDB in Action* (Manning, 2024)

## Roteiro em 5 Fases

1. **Fase 1 — Fundação:** provisionamento de Postgres, Pigsty Silo e Lakekeeper com limites explícitos de memória, conexão via PyIceberg e DuckDB, criação da primeira tabela Iceberg e inspeção de `metadata.json` e manifests.
2. **Fase 2 — Ingestão CDC contínua:** gerador Python populando o OLTP, Debezium Server gravando continuamente na camada `bronze` e consultas com Time Travel.
3. **Fase 3 — Data Contracts e injeção de caos:** validação com Soda Core e testes controlados diferenciando evolução segura de schema e quebra de contrato.
4. **Fase 4 — Modelagem Medallion:** transformações com `dbt-duckdb` usando `MERGE INTO` nas camadas `silver` e `gold`, com análise de `EXPLAIN` para verificar partition pruning.
5. **Fase 5 — Manutenção e FinOps:** compactação de small files e expiração de snapshots via PyIceberg agendadas com `systemd timer`.

## Diário de Bordo

### Fase 1 — Fundação

#### O que é
Provisionamento da infraestrutura mínima do Lakehouse local (banco OLTP/metadados, storage S3 compatível e catálogo Iceberg REST) sob limites estritos de RAM, seguido de um teste ponta a ponta que cria a primeira tabela Iceberg (`bronze.events`), grava dois lotes e valida a arquitetura de metadados descrita nos Capítulos 1 e 2 de *Apache Iceberg: The Definitive Guide* (`Catalog -> metadata.json -> Manifest List -> Manifest Files -> Data Files`).

#### O que foi construído na Fase 1
A estrutura divide o laboratório em quatro camadas leves, todas rodando sem JVM:

- **Object Storage (Pigsty Silo):** emula o Amazon S3 / GCS localmente por meio do bucket `warehouse` (fork comunitário drop-in do MinIO). É nele que ficam gravados tanto os arquivos de dados (`.parquet`) quanto toda a árvore de metadados do Apache Iceberg.
- **Catálogo REST e Persistência (Lakekeeper + PostgreSQL Catalog):** o Lakekeeper é o servidor de catálogo escrito em Rust que implementa a especificação aberta Iceberg REST Catalog. Ele não armazena dados de tabelas; gerencia namespaces, permissões e o ponteiro atômico para o arquivo `metadata.json` vigente de cada tabela, persistindo esse estado no database dedicado `lakekeeper` dentro do PostgreSQL.
- **Banco de Origem Preparado (PostgreSQL OLTP):** sobe já na Fase 1 com `wal_level=logical` ativado e inicializado via `infra/postgres/init.sh` (database `oltp`, schema `app` e role `debezium` com `REPLICATION`) para que a replicação lógica esteja pronta quando o Debezium entrar na Fase 2.
- **Clientes de Computação e Inspeção (DuckDB + PyIceberg via `uv`):** substituem o Spark. O PyIceberg gerencia o catálogo, cria tabelas e permite inspecionar metadados em baixo nível; o DuckDB executa SQL analítico e operações DML (`INSERT`, `UPDATE`, `DELETE`, `MERGE INTO`) diretamente contra o Lakekeeper.

#### Como cada peça se conecta

| Serviço / Ferramenta | Porta (Host) | Protocolo | Papel na Arquitetura |
| :--- | :--- | :--- | :--- |
| Pigsty Silo (API S3) | `9000` | HTTP / S3 | Recebe leitura e escrita direta de arquivos `.parquet`, `.avro` e `.json`. |
| Pigsty Silo (Console Web) | `9001` | HTTP | Interface visual para navegar pelos objetos gravados no bucket `warehouse`. |
| Lakekeeper | `8181` | HTTP REST | Controla transações ACID, credential vending e expõe a UI do catálogo (`/ui`). |
| PostgreSQL (`lakekeeper` DB) | Interna (`5432`) | TCP / Wire | Armazena o estado transacional e os ponteiros de metadados do Lakekeeper. |
| PostgreSQL (`oltp` DB) | `5432` | TCP / Wire | Banco transacional de origem na mesma instância Postgres (preparado para CDC na Fase 2). |
| DuckDB / PyIceberg | Processo local | HTTP + S3 | Motores leves rodando via `uv` no host local. |

O ponto central da arquitetura Iceberg é que os dados pesados nunca passam pelo catálogo. Quando o script Python da Fase 1 cria uma tabela e insere linhas, ocorrem quatro passos em sequência:

1. **Descoberta (Cliente -> Lakekeeper):** o PyIceberg ou DuckDB envia uma requisição REST para `http://localhost:8181/catalog` consultando o warehouse e registrando o namespace (por exemplo, `bronze`).
2. **Delegação de Acesso / Credential Vending (Lakekeeper -> Cliente):** com STS habilitado no Pigsty Silo (`sts-enabled: true`, `remote-signing-enabled: false`), o Lakekeeper valida o acesso e devolve ao cliente o caminho S3 da tabela junto com credenciais temporárias geradas via AWS STS com escopo restrito ao prefixo daquela tabela.
3. **Escrita Física (Cliente -> Silo):** o cliente escreve diretamente na porta `9000` do Silo os arquivos de dados (`.parquet`), o manifest file (`*-m0.avro`), o manifest list (`snap-*.avro`) e o novo arquivo de metadados (`*.metadata.json`).
4. **Commit Atômico (Cliente -> Lakekeeper -> Postgres Catalog):** somente depois que todos os arquivos estão salvos no Silo, o cliente faz um `POST` ao Lakekeeper pedindo para apontar a tabela para o novo `metadata.json`. O Lakekeeper executa uma troca atômica (Compare-And-Swap) no PostgreSQL do catálogo — se dois pipelines tentarem gravar simultaneamente, um conclui e o outro recebe erro de conflito (`409`), garantindo isolamento transacional sem locks distribuídos.

#### O que está sendo usado (imagens, scripts e orçamento de RAM)
- **PostgreSQL 17 (`postgres:17-alpine`, limite `512M`):** configurado com `wal_level=logical` e inicializado por `infra/postgres/init.sh`, isolando o banco `oltp` (com schema `app` e role `debezium` com `REPLICATION`) e o banco `lakekeeper`.
- **Pigsty Silo (`pgsty/silo:latest`, limite `512M`):** object storage S3 local com bucket `warehouse` criado de forma idempotente pelo container one-shot `silo-init` (`64M`, `pgsty/mc:latest`, `infra/silo/init.sh`).
- **Lakekeeper (`quay.io/lakekeeper/catalog:v0.15.1`, limite `256M`):** catálogo Iceberg REST em Rust, inicializado via `lakekeeper-migrate` (`256M`, one-shot) e `lakekeeper-init` (`64M`, one-shot, `infra/lakekeeper/init.sh`), que executa o bootstrap e registra o warehouse `lakehouse` apontando para o Silo (`s3-compat`, `path-style-access: true`, `sts-enabled: true`, `remote-signing-enabled: false`).
- **Orçamento ativo na Fase 1:** `1280M` permanentes (`postgres` + `silo` + `lakekeeper`), todas as portas com bind em `127.0.0.1`.
- **Cliente Python (`uv`, Python 3.12):** `pyiceberg[pyarrow,pyiceberg-core,s3fs]`, `pyarrow`, `duckdb` e `python-dotenv`, executados via `scripts/fase1.py` (que valida a fundação após os containers subirem: cria `bronze.events`, grava dois lotes, inspeciona `metadata.json`/manifests/arquivos Parquet e consulta a tabela via DuckDB).

#### Decisões e Incidentes
- **Substituição de `quay.io/minio/minio` por `pgsty/silo` + `pgsty/mc`:** o pull inicial das imagens oficiais da MinIO na Quay.io falhou com `401 Unauthorized` devido à restrição de acesso público às imagens comunitárias. Optou-se pelo fork comunitário mantido pelo projeto Pigsty (`pgsty/silo` e `pgsty/mc`) como drop-in replacement para preservar a compatibilidade S3/STS com Lakekeeper e AWS SDK v2 (Debezium na Fase 2), manter o Console Web na porta `9001` e evitar depuração de divergências de protocolo S3 fora do escopo do laboratório.
- **Extras `pyiceberg-core` e `s3fs` no PyIceberg:** ao executar `table.append()` em `bronze.events` (com *Hidden Partitioning* `DayTransform`), o PyIceberg exige o módulo Rust `pyiceberg_core` para `pyarrow_transform` no cálculo das partições. A dependência foi ajustada para `pyiceberg[pyarrow,pyiceberg-core,s3fs]` em `pyproject.toml`.
- **Credential Vending via STS no Pigsty Silo (`sts-enabled: true`, `remote-signing-enabled: false`):** com `sts-enabled: false`, o Lakekeeper ativou *Remote Signing* por padrão, fazendo o PyIceberg cair no fallback `FsspecFileIO`/`s3fs` e falhar com `AccessDenied` no `PutObject` concorrente de manifests no segundo `append`. Habilitar STS nativo no `storage-profile` do Lakekeeper ativou Credential Vending real via STS do Silo e restaurou o uso direto do `PyArrowFileIO`.
- **Metadados comprimidos com gzip (`*.gz.metadata.json`):** o Lakekeeper grava os arquivos de metadado Iceberg comprimidos em gzip por padrão; `scripts/fase1.py` detecta o header `\x1f\x8b` e descomprime antes de parsear o JSON.
- **Autenticação do Lakekeeper desativada por escopo (`Warning: Authentication is OFF`):** decisão intencional para as fases iniciais do laboratório, com o acesso isolado na camada de rede via `BIND_ADDR=127.0.0.1` (acesso apenas local ou via túnel SSH). Evita adicionar um IdP em JVM (como Keycloak) e OpenFGA dentro do orçamento de 2,5–3 GB de RAM; posteriormente pode ser acoplado um IdP OIDC leve em Go (ex.: Dex ou Authelia) via `LAKEKEEPER__OPENID_PROVIDER_URI` sem violar o orçamento de recursos.

#### O que `scripts/fase1.py` faz
O script não sobe a infraestrutura (isso é feito pelo `docker compose up -d`); ele valida a fundação ponta a ponta com os containers já ativos:

1. Conecta ao catálogo Lakekeeper via PyIceberg (`http://localhost:8181/catalog`, warehouse `lakehouse`) e cria o namespace `bronze`.
2. Cria a tabela Iceberg `bronze.events` com schema explícito (`event_id`, `user_id`, `amount`, `event_ts`) e *Hidden Partitioning* por dia (`day(event_ts)` -> `event_day`).
3. Grava dois lotes via `table.append()` em datas distintas, gerando dois commits atômicos e dois snapshots encadeados.
4. Lê o `metadata.json` atual diretamente do Silo e imprime a árvore de metadados: snapshots, manifests (Avro) e data files (Parquet).
5. Conecta o DuckDB ao catálogo REST do Lakekeeper (`ATTACH ... TYPE iceberg`) e executa uma agregação SQL sobre `lk.bronze.events`.

#### Como fazer
1. Adicionar o hostname `silo` à tabela local de DNS do Linux (`/etc/hosts`), apontando para `127.0.0.1`. Assim, o mesmo endereço `http://silo:9000` usado entre os containers na rede Docker passa a resolver também para o Python e o DuckDB rodando no host:
   ```bash
   grep -qE '\bsilo\b' /etc/hosts || echo '127.0.0.1 silo' | sudo tee -a /etc/hosts
   ```
   Como o comando funciona:
   - `grep -qE '\bsilo\b' /etc/hosts`: verifica silenciosamente (`-q`) se a palavra exata `silo` (`\b` = limite de palavra) já existe em `/etc/hosts`.
   - `||`: só executa o lado direito se o `grep` não encontrar nada (garante idempotência e evita linhas duplicadas).
   - `echo '127.0.0.1 silo' | sudo tee -a /etc/hosts`: acrescenta (`-a`, sem sobrescrever) o mapeamento ao final de `/etc/hosts` com permissão de `root` (`sudo tee -a` evita o erro de permissão que ocorreria com `sudo echo ... >> /etc/hosts`).
2. Criar o `.env` a partir do exemplo, ajustar credenciais e a chave `LAKEKEEPER_PG_ENCRYPTION_KEY`, e subir a infraestrutura com Docker Compose:
   ```bash
   cp .env.example .env
   vim .env
   docker compose up -d
   docker compose ps -a
   ```
3. Instalar dependências com `uv` e rodar `scripts/fase1.py` (validação ponta a ponta de escrita Iceberg, inspeção de metadados e leitura no DuckDB):
   ```bash
   uv sync
   uv run python scripts/fase1.py
   ```
4. Conferir o consumo real de memória:
   ```bash
   docker stats --no-stream --format "table {{.Name}}\t{{.MemUsage}}\t{{.MemPerc}}"
   ```

#### O que esperar
- Todos os containers one-shot (`silo-init`, `lakekeeper-migrate`, `lakekeeper-init`) finalizam com `Exited (0)` e os três serviços permanentes ficam `Up (healthy)`.
- **`metadata.json`:** `format_version: 2`, dois snapshots encadeados (`parent_snapshot_id` do segundo apontando para o primeiro) e `metadata_log_count >= 2` (um arquivo de metadado imutável por commit).
- **`manifests`:** dois manifests Avro gerados pelos dois `append`, cada um com `added_snapshot_id`, contagem de arquivos adicionados e `partition_summaries` (`lower_bound`/`upper_bound`).
- **`data files`:** dois arquivos `.parquet` gravados em partições distintas derivadas de `day(event_ts)` (`event_day`) sem coluna física de partição no schema (Hidden Partitioning).
- **`duckdb query`:** agregação por dia (`count(*)` e `sum(amount)`) executada diretamente sobre `lk.bronze.events` via extensão `iceberg` do DuckDB conectada ao catálogo REST do Lakekeeper.

#### Onde visualizar
- **Lakekeeper UI (Catálogo Iceberg):** `http://localhost:8181/ui` — exibe o warehouse `lakehouse`, o namespace `bronze` e a tabela `events` (schema, snapshots e `storage-profile`).
- **Pigsty Silo Console Web (Object Storage S3):** `http://localhost:9001` — login com `SILO_ROOT_USER` e `SILO_ROOT_PASSWORD` do `.env`. Dentro de `warehouse/<table_uuid>/` ficam visíveis `metadata/` (`*.gz.metadata.json`, `snap-*.avro`, `*-m0.avro`) e `data/event_day=.../` (`.parquet`).
- **Acesso remoto via SSH (quando rodando em servidor headless):** como `BIND_ADDR=127.0.0.1`, execute o túnel no terminal da máquina cliente (onde está o navegador) para acessar as interfaces localmente sem expor portas na rede:
  ```bash
  ssh -N -L 8181:127.0.0.1:8181 -L 9001:127.0.0.1:9001 usuario@servidor
  ```

### Fase 2 — Ingestão CDC Contínua

#### O que é
Implementação de ingestão contínua por **CDC (Change Data Capture)** baseado em log de transações: um gerador Python executa operações transacionais (`INSERT`, `UPDATE` e `DELETE`) no PostgreSQL OLTP, o **Debezium Server Iceberg** captura essas mudanças em tempo real a partir do WAL e grava micro-lotes diretamente nas tabelas Iceberg da camada `bronze` (`bronze.customers` e `bronze.orders`). Com múltiplos snapshots encadeados gerados continuamente, validamos consultas de **Time Travel** por versão (`AT (VERSION => ...)`) e por timestamp (`AT (TIMESTAMP => ...)`) usando DuckDB e PyIceberg.

#### O papel do Debezium (e por que sem Kafka)
A abordagem tradicional de replicar bancos transacionais por **polling** (`SELECT ... WHERE updated_at > ...` periódico) sobrecarrega o OLTP, perde exclusões (`DELETE`) e perde estados intermediários entre duas execuções. O **Debezium** resolve isso com CDC baseado em log:

- **Leitura direta do WAL:** toda escrita no PostgreSQL passa primeiro pelo *Write-Ahead Log*. Com `wal_level=logical`, plugin nativo `pgoutput`, uma `PUBLICATION` (`dbz_publication`) e um *replication slot* (`dbz_slot`), o Debezium se conecta como uma réplica lógica e recebe cada mudança em tempo real quase sem impacto nas consultas OLTP.
- **Snapshot inicial + streaming contínuo:** na primeira subida, ele faz a leitura inicial das tabelas existentes (`__op = 'r'`) e emenda automaticamente no fluxo contínuo do WAL (`__op = 'c'` insert, `'u'` update, `'d'` delete).
- **Checkpoint por LSN:** cada evento do WAL carrega um **LSN** (*Log Sequence Number*). O Debezium registra o último LSN confirmado no Iceberg, retomando exatamente de onde parou após reinicializações sem perda de eventos.
- **Por que Debezium Server Iceberg (Quarkus) sem Kafka:** na arquitetura clássica (Debezium + Kafka Connect + Kafka + Spark/Flink), o custo de RAM em JVM estouraria o orçamento do laboratório. O **Debezium Server** é empacotado sobre o **Quarkus** (framework Java voltado a containers com inicialização rápida e baixo consumo de memória) e escreve diretamente no sink Iceberg — eliminando Kafka e Spark.

#### O que foi construído na Fase 2
- **Schema OLTP e publicação lógica (`infra/postgres/schema.sql`):** cria de forma idempotente as tabelas `app.customers` e `app.orders` com `REPLICA IDENTITY FULL` e declara a `PUBLICATION dbz_publication` sob autoria do `postgres`, preservando privilégio mínimo na role `debezium` (`REPLICATION` + `SELECT`, sem superusuário). O arquivo também foi montado em `/docker-entrypoint-initdb.d/02-schema.sql` no `docker-compose.yml` para inicialização automática em ambientes novos.
- **Debezium Server Iceberg (`infra/debezium/application.properties` + `docker-compose.yml`):** serviço permanente `lakehouse-debezium` conectado ao Postgres via `pgoutput`, ao catálogo REST do Lakekeeper (`http://lakekeeper:8181/catalog`, warehouse `lakehouse`, namespace `bronze`) e ao Pigsty Silo via `S3FileIO`. Usa o transform `ExtractNewRecordState` (`unwrap`) para achatar o envelope de eventos e injetar `__op`, `__deleted`, `__source_ts_ms` e `__lsn`.
- **Gerador OLTP (`scripts/oltp_generator.py`):** script Python (`psycopg`) que simula carga transacional em ondas (`--batches`) ou modo contínuo (`--continuous`), combinando criação de clientes e pedidos, progressão de status (`pending -> paid -> shipped -> delivered`), upgrade de `tier` e remoção de pedidos (`DELETE`).
- **Validação de Time Travel (`scripts/fase2_timetravel.py`):** inspeciona o schema auto-criado e o histórico de snapshots em `bronze.orders`, executa leituras históricas via PyIceberg (`table.scan(snapshot_id=...)`) e DuckDB (`AT (VERSION => ...)` e `AT (TIMESTAMP => ...)`) e reconstrói a trilha completa de mudanças por pedido ordenada pelo `__lsn`.

#### Como cada peça se conecta

| Serviço / Ferramenta | Porta (Host) | Protocolo | Papel na Arquitetura (Fase 2) |
| :--- | :--- | :--- | :--- |
| Gerador OLTP (`oltp_generator.py`) | Processo local | TCP / PostgreSQL | Executa transações (`INSERT`, `UPDATE`, `DELETE`) em `oltp.app.*`. |
| PostgreSQL (`oltp` DB) | `5432` | TCP / `pgoutput` | Grava mutações no WAL e as transmite via `dbz_publication` / `dbz_slot`. |
| Debezium Server Iceberg | `8080` (app) / `9000` (interna health) | HTTP / S3 / REST | Consome o WAL, achata eventos em micro-lotes, grava Parquet/Avro no Silo e commita no Lakekeeper. |
| Pigsty Silo (API S3) | `9000` | HTTP / S3 | Armazena os data files `.parquet` e metadados Iceberg de `bronze.customers`, `bronze.orders` e offsets. |
| Lakekeeper | `8181` | HTTP REST | Cria tabelas sob demanda, entrega credenciais STS e executa commits atômicos por micro-lote. |
| DuckDB / PyIceberg | Processo local | HTTP + S3 | Leem snapshots atuais e históricos (Time Travel) diretamente da camada `bronze`. |

O fluxo ponta a ponta de uma transação OLTP até o Time Travel segue cinco passos:

1. **Escrita OLTP (Python -> Postgres):** `oltp_generator.py` executa um bloco de `INSERT`/`UPDATE`/`DELETE` e faz `COMMIT` no banco `oltp`.
2. **Captura no WAL (Postgres -> Debezium):** o Postgres transmite as alterações confirmadas pelo *replication slot* `dbz_slot` usando o protocolo lógico `pgoutput`.
3. **Transformação e agrupamento (Debezium):** o SMT `ExtractNewRecordState` achata cada evento em colunas planas com `__op`, `__deleted`, `__source_ts_ms` e `__lsn`; o sink Iceberg agrupa o micro-lote em memória (`poll.interval.ms=2000`, `max.batch.size=512`).
4. **Escrita S3 e commit atômico (Debezium -> Silo + Lakekeeper):** o Debezium grava novos arquivos `.parquet` e manifests no Silo e envia o commit atômico ao Lakekeeper para `bronze.customers` e `bronze.orders` (gerando um novo snapshot imutável por lote). Em seguida, atualiza o offset do WAL na tabela Iceberg `bronze._debezium_offset_storage`.
5. **Leitura e Time Travel (DuckDB / PyIceberg -> Lakekeeper + Silo):** os clientes consultam o snapshot vigente ou viajam para qualquer snapshot anterior por ID (`AT (VERSION => ...)`) ou timestamp (`AT (TIMESTAMP => ...)`), lendo apenas os manifests e arquivos Parquet pertencentes àquele ponto no tempo.

#### O que está sendo usado (imagens, scripts e orçamento de RAM)
- **Debezium Server Iceberg (`ghcr.io/memiiso/debezium-server-iceberg:1.3.0.Final`, limite `768M`):** Quarkus 3.33 + Debezium 3.7 + Apache Iceberg 1.12 sobre Java 21, com heap limitado por `JAVA_OPTS="-Xms192m -Xmx448m -XX:+UseG1GC"`.
- **Orçamento ativo atualizado (Fase 1 + Fase 2):** teto permanente de `2048M` (`512M` Postgres + `512M` Silo + `256M` Lakekeeper + `768M` Debezium), mantendo folga dentro da meta de 2,5–3 GB.
- **Consumo real medido após ingestão:** ~`771 MiB` no total (`lakehouse-debezium` ~`484 MiB`, `lakehouse-silo` ~`115 MiB`, `lakehouse-postgres` ~`87 MiB`, `lakehouse-lakekeeper` ~`86 MiB`).
- **Nova dependência Python (`uv`):** `psycopg[binary]>=3.2.0` adicionada em `pyproject.toml`.

#### Decisões e Incidentes
- **Idempotência de `infra/lakekeeper/init.sh` (`HTTP 400 CreateWarehouseStorageProfileOverlap`):** ao reexecutar o `docker compose up -d`, o container `lakekeeper-init` falhou porque o Lakekeeper `v0.15.1` retorna `HTTP 400` (e não `409`) quando o `storage-profile` colide com o warehouse já criado — além de um `HTTP 500` transitório quando o `postgres` foi recriado enquanto o pool `sqlx` do Lakekeeper (`test_before_acquire: false`) mantinha conexões antigas. O script foi corrigido para consultar `GET /management/v1/info` (`bootstrapped`) e `GET /management/v1/warehouse` antes de enviar `POST`, tornando o bootstrap verdadeiramente idempotente.
- **Convenções do Quarkus no Debezium `1.3.0.Final`:** inspecionando `/debezium/run.sh`, confirmou-se que o processo lê `/debezium/config/application.properties` (não `/debezium/conf/`) e expõe o endpoint de saúde `/q/health` na interface de gerenciamento interna na porta `9000` (não `8080`). O volume e o `healthcheck` do `docker-compose.yml` foram ajustados de acordo.
- **Remoção de `LAKEKEEPER__BASE_URI`:** manter `LAKEKEEPER__BASE_URI=http://localhost:8181` fazia o endpoint `/catalog/v1/config` devolver `localhost:8181` nas *overrides*, fazendo o Debezium dentro do container tentar conectar em si mesmo (`Connection refused`). Sem essa variável, o Lakekeeper infere o host dinamicamente pelo header HTTP `Host` de cada requisição (`lakekeeper:8181` dentro da rede Docker e `localhost:8181` no host/navegador).
- **Iceberg `format-version=2`, `upsert=false`, `REPLICA IDENTITY FULL` e `decimal.handling.mode=double`:** a versão `1.3.0.Final` adota Iceberg v3 por padrão; fixar `format-version=2` garante compatibilidade plena com DuckDB e PyIceberg. Usar `upsert=false` (append-only) transforma a `bronze` em log imutável completo de auditoria (preparando o terreno para `MERGE INTO` na `silver` na Fase 4), enquanto `REPLICA IDENTITY FULL` + `delete.tombstone.handling.mode=rewrite` preserva todos os campos da linha mesmo em eventos de `DELETE`. `decimal.handling.mode=double` evita serialização de `NUMERIC(12,2)` em bytes base64.
- **Offsets no próprio Iceberg (`IcebergOffsetBackingStore`):** por padrão, o `debezium-server-iceberg` persiste o offset do WAL na tabela `bronze._debezium_offset_storage` dentro do próprio Lakekeeper, deixando o container do Debezium stateless e versionando o estado do conector junto ao Lakehouse.
- **Ordenação de snapshots por `timestamp_ms` e desempate CDC por `__lsn`:** dois aprendizados práticos surgiram ao consultar a `bronze`: (1) o array `metadata.snapshots` retornado pelo catálogo não tem garantia de ordem cronológica (vem ordenado por `snapshot_id`), devendo ser sempre ordenado por `timestamp_ms` ou `sequence_number`; (2) operações executadas na mesma transação OLTP (ex.: `INSERT` e `DELETE` do mesmo pedido no mesmo lote) compartilham exatamente o mesmo `__source_ts_ms`, exigindo ordenação por `__lsn` para reconstruir a sequência exata do WAL.
- **Observação para a Fase 5 (small files):** cada onda gravou um arquivo Parquet de ~3,8 KB em `bronze.orders` e `bronze.customers`, reproduzindo de forma realista o acúmulo de *small files* típico de ingestão streaming que será tratado com compactação e expiração de snapshots na Fase 5.

#### O que os scripts da Fase 2 fazem
- **`scripts/oltp_generator.py`:** executa ondas transacionais no banco `oltp`. Na 1ª onda insere 3 clientes e 5 pedidos `pending`; nas ondas seguintes insere novos clientes/pedidos, avança o `status` de 2 pedidos existentes, promove o `tier` de 1 cliente e deleta 1 pedido. Suporta execução finita (`--batches N --interval S`) e streaming contínuo (`--continuous`).
- **`scripts/fase2_timetravel.py`:** lista o schema e os snapshots ordenados cronologicamente de `bronze.orders`, compara contagens entre o 1º e o último snapshot via PyIceberg, executa consultas SQL de Time Travel no DuckDB usando `AT (VERSION => ...)` e `AT (TIMESTAMP => ...)`, exibe a distribuição por `__op`/`__deleted` e imprime a trilha completa de mudanças de pedidos alterados ou removidos ordenada por `__lsn`.

#### Como fazer e comandos úteis
1. Aplicar o schema OLTP e a publicação lógica no PostgreSQL em execução (idempotente) e validar privilégios da role `debezium`:
   ```bash
   docker exec -i lakehouse-postgres psql -v ON_ERROR_STOP=1 -U postgres -d oltp < infra/postgres/schema.sql
   docker exec lakehouse-postgres psql -U postgres -d oltp -c "\dRp+ dbz_publication" -c "SELECT table_schema, table_name, has_table_privilege('debezium', format('%I.%I', table_schema, table_name), 'SELECT') AS dbz_select FROM information_schema.tables WHERE table_schema = 'app';"
   ```
2. Garantir `DEBEZIUM_IMAGE=ghcr.io/memiiso/debezium-server-iceberg:1.3.0.Final` no `.env`, validar o `docker-compose.yml` e subir os serviços:
   ```bash
   docker compose config --quiet && echo OK
   docker compose up -d
   docker compose ps -a
   ```
3. Conferir os logs do Debezium e o *replication slot* ativo no PostgreSQL:
   ```bash
   docker logs lakehouse-debezium --tail 30
   docker exec lakehouse-postgres psql -U postgres -d oltp -c "SELECT slot_name, plugin, active, restart_lsn FROM pg_replication_slots;"
   ```
4. Sincronizar dependências Python (`psycopg[binary]`), gerar 3 ondas de eventos OLTP e validar o Time Travel:
   ```bash
   uv sync
   uv run python scripts/oltp_generator.py --batches 3 --interval 5
   sleep 5
   uv run python scripts/fase2_timetravel.py
   ```
5. Opcional — deixar o gerador rodando em modo contínuo (interromper com `Ctrl+C`) e acompanhar o consumo de RAM:
   ```bash
   uv run python scripts/oltp_generator.py --continuous --interval 5
   docker stats --no-stream --format "table {{.Name}}\t{{.MemUsage}}\t{{.MemPerc}}"
   ```

#### O que esperar
- Todos os quatro serviços permanentes (`postgres`, `silo`, `lakekeeper`, `debezium`) ficam `Up (healthy)` e o slot `dbz_slot` aparece com `active = t` em `pg_replication_slots`.
- Após 3 ondas do gerador, o Debezium cria automaticamente `bronze.customers` (7 eventos em 3 snapshots) e `bronze.orders` (17 eventos em 3 snapshots), com commits de ~100 ms cada.
- **`scripts/fase2_timetravel.py`:**
  - `AT (VERSION => snapshot_1)`: retorna apenas os 5 eventos iniciais (`__op = 'c'`), antes de qualquer `UPDATE` ou `DELETE`.
  - `AT (TIMESTAMP => ...)`: retorna o estado intermediário do snapshot 2 (`11` eventos: `c`, `u` e `d`).
  - Consulta atual: retorna todos os `17` eventos (`11` `c`, `4` `u`, `2` `d` com `__deleted = 'true'`).
  - Trilha CDC ordenada por `__lsn`: exibe a evolução completa de cada pedido (`pending -> paid -> shipped`) e exclusões na sequência exata do WAL.

#### Onde visualizar
- **Lakekeeper UI:** `http://localhost:8181/ui` — dentro de `lakehouse -> bronze`, ficam visíveis `customers`, `orders` e `_debezium_offset_storage`, com histórico de snapshots e schemas evoluídos automaticamente.
- **Pigsty Silo Console Web:** `http://localhost:9001` — no bucket `warehouse`, cada tabela possui sua pasta `<table_uuid>/` contendo `metadata/` (um `*.gz.metadata.json` e `snap-*.avro` por micro-lote) e `data/` (arquivos `.parquet` pequenos gerados a cada onda).
- **Endpoint do Debezium (host local):** `http://localhost:8080` (com interface de gerenciamento `/q/health` na porta `9000` interna do container).
