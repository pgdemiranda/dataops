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

- **Principal:** [*Apache Iceberg: The Definitive Guide* (O'Reilly, 2024)](docs/leituras/apache-iceberg-the-definitive-guide.md)
- **Apoio:** [*Data Contracts* (O'Reilly, 2025)](docs/leituras/data-contracts.md)
- **Apoio:** [*DuckDB in Action* (Manning, 2024)](docs/leituras/duckdb-in-action.md)

## Roteiro em 5 Fases

1. **Fase 1 — Fundação:** provisionamento de Postgres, Pigsty Silo e Lakekeeper com limites explícitos de memória, conexão via PyIceberg e DuckDB, criação da primeira tabela Iceberg e inspeção de `metadata.json` e manifests.
2. **Fase 2 — Ingestão CDC contínua:** gerador Python populando o OLTP, Debezium Server gravando continuamente na camada `bronze` e consultas com Time Travel.
3. **Fase 3 — Data Contracts e injeção de caos:** validação com Soda Core e testes controlados diferenciando evolução segura de schema e quebra de contrato.
4. **Fase 4 — Modelagem Medallion:** transformações com `dbt-duckdb` usando `MERGE INTO` nas camadas `silver` e `gold`, com análise de `EXPLAIN` para verificar partition pruning.
5. **Fase 5 — Manutenção e FinOps:** compactação de small files e expiração de snapshots via PyIceberg agendadas com `systemd timer`.

## Operação do Laboratório

### Subir o laboratório
```bash
docker compose up -d
docker compose ps -a
```

Se quiser reativar a manutenção automática diária via `systemd --user`:
```bash
systemctl --user enable --now lakehouse-maintenance.timer
systemctl --user list-timers lakehouse-maintenance.timer
```

Para executar uma rodada ponta a ponta do pipeline (OLTP -> CDC -> Data Contract -> Medallion -> Manutenção):
```bash
uv run python scripts/oltp_generator.py --batches 2 --interval 5
sleep 5
uv run --group soda python scripts/fase3_contracts.py
uv run --env-file .env --group dbt dbt build --project-dir transform --profiles-dir transform
uv run python scripts/fase5_maintenance.py
```

### Descer e desativar recursos ao encerrar os estudos (preservando dados)
Desative primeiro o timer do `systemd` (evitando execuções falhas às `03:00` com a stack parada) e depois desça os containers sem `-v` para preservar os volumes (`pg_data`, `silo_data` e `debezium_data`):
```bash
systemctl --user disable --now lakehouse-maintenance.timer
systemctl --user list-timers lakehouse-maintenance.timer
docker compose down
```

Se não utilizar outros serviços `systemd --user` em background no servidor, também é possível desativar o *linger*:
```bash
loginctl disable-linger "$USER"
```

### Remoção total (opcional — apaga dados e volumes)
Apenas se quiser zerar completamente o banco, o catálogo, o bucket S3 e remover os links do `systemd --user`:
```bash
systemctl --user disable --now lakehouse-maintenance.timer
rm -f ~/.config/systemd/user/lakehouse-maintenance.service ~/.config/systemd/user/lakehouse-maintenance.timer
systemctl --user daemon-reload
docker compose down -v
```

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
- **Cliente Python (`uv`, Python 3.12):** `pyiceberg[pyarrow,pyiceberg-core,s3fs]`, `pyarrow`, `duckdb` e `python-dotenv`, executados via `scripts/fase1_metadata.py` (que valida a fundação após os containers subirem: cria `bronze.events`, grava dois lotes, inspeciona `metadata.json`/manifests/arquivos Parquet e consulta a tabela via DuckDB).

#### Decisões e Incidentes
- **Substituição de `quay.io/minio/minio` por `pgsty/silo` + `pgsty/mc`:** o pull inicial das imagens oficiais da MinIO na Quay.io falhou com `401 Unauthorized` devido à restrição de acesso público às imagens comunitárias. Optou-se pelo fork comunitário mantido pelo projeto Pigsty (`pgsty/silo` e `pgsty/mc`) como drop-in replacement para preservar a compatibilidade S3/STS com Lakekeeper e AWS SDK v2 (Debezium na Fase 2), manter o Console Web na porta `9001` e evitar depuração de divergências de protocolo S3 fora do escopo do laboratório.
- **Extras `pyiceberg-core` e `s3fs` no PyIceberg:** ao executar `table.append()` em `bronze.events` (com *Hidden Partitioning* `DayTransform`), o PyIceberg exige o módulo Rust `pyiceberg_core` para `pyarrow_transform` no cálculo das partições. A dependência foi ajustada para `pyiceberg[pyarrow,pyiceberg-core,s3fs]` em `pyproject.toml`.
- **Credential Vending via STS no Pigsty Silo (`sts-enabled: true`, `remote-signing-enabled: false`):** com `sts-enabled: false`, o Lakekeeper ativou *Remote Signing* por padrão, fazendo o PyIceberg cair no fallback `FsspecFileIO`/`s3fs` e falhar com `AccessDenied` no `PutObject` concorrente de manifests no segundo `append`. Habilitar STS nativo no `storage-profile` do Lakekeeper ativou Credential Vending real via STS do Silo e restaurou o uso direto do `PyArrowFileIO`.
- **Metadados comprimidos com gzip (`*.gz.metadata.json`):** o Lakekeeper grava os arquivos de metadado Iceberg comprimidos em gzip por padrão; `scripts/fase1_metadata.py` detecta o header `\x1f\x8b` e descomprime antes de parsear o JSON.
- **Autenticação do Lakekeeper desativada por escopo (`Warning: Authentication is OFF`):** decisão intencional para as fases iniciais do laboratório, com o acesso isolado na camada de rede via `BIND_ADDR=127.0.0.1` (acesso apenas local ou via túnel SSH). Evita adicionar um IdP em JVM (como Keycloak) e OpenFGA dentro do orçamento de 2,5–3 GB de RAM; posteriormente pode ser acoplado um IdP OIDC leve em Go (ex.: Dex ou Authelia) via `LAKEKEEPER__OPENID_PROVIDER_URI` sem violar o orçamento de recursos.

#### O que `scripts/fase1_metadata.py` faz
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
3. Instalar dependências com `uv` e rodar `scripts/fase1_metadata.py` (validação ponta a ponta de escrita Iceberg, inspeção de metadados e leitura no DuckDB):
   ```bash
   uv sync
   uv run python scripts/fase1_metadata.py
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
6. Pausar ou descer a stack sem perder dados (os volumes nomeados `pg_data`, `silo_data` e `debezium_data` preservam o banco, os arquivos Iceberg e o offset do WAL — **não** usar `-v`):
   ```bash
   docker compose down
   docker compose up -d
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
- **Debezium Server (serviço headless, sem UI web):** o monitoramento é feito por logs, endpoints HTTP do Quarkus (porta `9000` interna, já que a `9000` do host pertence ao Silo) e lag do replication slot no PostgreSQL:
  ```bash
  docker logs -f lakehouse-debezium
  docker exec lakehouse-debezium curl -s http://localhost:9000/q/health
  docker exec lakehouse-debezium curl -s http://localhost:9000/q/metrics | grep -i debezium | head -n 30
  docker exec lakehouse-postgres psql -U postgres -d oltp -c "SELECT slot_name, active, pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)) AS wal_lag FROM pg_replication_slots;"
  ```
  Caso queira acessar `/q/health` e `/q/metrics` diretamente pelo host (ou integrá-los a Prometheus/Grafana), basta mapear `"${BIND_ADDR:-127.0.0.1}:9090:9000"` no serviço `debezium` do `docker-compose.yml`.

### Fase 3 — Data Contracts e Injeção de Caos

#### O que é
Implementação de governança orientada a **Data Contracts** na fronteira entre o OLTP e a camada `bronze` usando **Soda Core** (`soda-core-duckdb`) sobre **DuckDB** e **Lakekeeper**, sem introduzir novos containers nem JVM. A fase comprova na prática a diferença entre **evolução segura de schema** (*backward-compatible* via *Field IDs* do Apache Iceberg) e **quebra de contrato** (semântica e estrutural), culminando na auditoria histórica via **Time Travel** e na recuperação instantânea com **Snapshot Rollback** atômico no Iceberg.

#### O papel do Soda Core (e diferença para o dbt)
- **Soda Core como compilador de regras (SQL pushdown):** o Soda não carrega dados em memória no Python nem transforma tabelas. Ele lê contratos declarativos em **SodaCL** (`contracts/bronze.yml`), compila múltiplos checks da mesma tabela em uma única consulta SQL otimizada e empurra a execução para o DuckDB, devolvendo relatório estruturado e código de saída (`0` = aprovado, `2` = violação de contrato, `3` = erro de execução/schema).
- **Soda Core vs. dbt na arquitetura Medallion:**
  - **Soda Core (Fase 3):** atua como *quality gate* na entrada (`bronze`), desacoplado do código de transformação, validando o acordo entre produtor e consumidor (colunas obrigatórias, tipos, domínios de negócio e formatos) antes de consumir computação nas camadas seguintes.
  - **dbt (Fase 4):** atua na transformação (`bronze -> silver -> gold` com `MERGE INTO`), e seus testes (`unique`, `not_null`, `relationships`) garantem que a própria lógica SQL de modelagem não introduziu bugs (por exemplo, unicidade de `order_id` após deduplicação na `silver`).

#### O que foi construído na Fase 3
- **Contrato de dados (`contracts/bronze.yml`):** define 18 checks em SodaCL cobrindo `bronze_orders` (10 checks) e `bronze_customers` (8 checks):
  - **Contrato estrutural (`schema`):** exige colunas obrigatórias (`when required column missing`) e tipos exatos no DuckDB (`when wrong column type`: `BIGINT`, `VARCHAR`, `DOUBLE`), permitindo adição retrocompatível de novas colunas opcionais.
  - **Completude:** `missing_count = 0` nas chaves e atributos essenciais (`order_id`, `customer_id`, `status`, `amount`, `name`, `email`).
  - **Domínio e semântica:** `row_count > 0`, `min(amount) > 0`, `status` em `[pending, paid, shipped, delivered, cancelled]`, `currency` em `[BRL]`, `tier` em `[standard, silver, gold]`, regex de e-mail e `__op` em `[r, c, u, d]`.
- **Runner de validação (`scripts/fase3_contracts.py`):** conecta o DuckDB em memória ao Lakekeeper (`ATTACH ... TYPE iceberg`), cria views leves (`bronze_orders` e `bronze_customers`) sem cópia física de dados, passa a conexão ao Soda (`scan.add_duckdb_connection(con)`), imprime o resultado por check e propaga o `exit_code` real. Suporta `--orders-snapshot <id>` (validação de contrato sobre snapshots históricos via Time Travel) e `--verbose`.

#### Como cada peça se conecta

| Componente | Execução | Papel na Arquitetura (Fase 3) |
| :--- | :--- | :--- |
| `contracts/bronze.yml` | Arquivo local (SodaCL) | Especificação declarativa das cláusulas estruturais e semânticas do contrato. |
| `scripts/fase3_contracts.py` | Processo local (`uv`) | Orquestra DuckDB + Soda Core e expõe `exit_code` (`0`/`2`/`3`) como *quality gate*. |
| DuckDB (`:memory:`) | Processo local | Cria views sobre `lk.bronze.*` (atual ou `AT (VERSION => ...)`) e executa o SQL gerado pelo Soda. |
| Lakekeeper + Pigsty Silo | Containers ativos | Entregam metadados/snapshots (inclusive rollback via PyIceberg) e arquivos `.parquet` sob demanda. |

O fluxo de governança e recuperação funciona em quatro etapas:

1. **Baseline verde:** o Soda traduz os 18 checks em queries agregadas sobre as views `bronze_orders` e `bronze_customers` -> `18/18 [PASS]` (`exit_code=0`).
2. **Evolução segura (`ALTER TABLE app.orders ADD COLUMN payment_method VARCHAR(20)`):** novos eventos chegam pelo Debezium (`allow-field-addition=true`), o Iceberg registra um novo *Field ID* em `metadata.json` sem reescrever arquivos `.parquet` antigos (linhas antigas projetam `NULL`, novas retornam `'pix'`/`'card'`) e o contrato permanece `18/18 [PASS]`.
3. **Injeção de caos (quebra controlada):**
   - **Quebra semântica (via CDC real):** um pedido com `status = 'BROKEN_STATUS'`, `amount = -99.90` e `currency = 'USD'` entra na `bronze` e é imediatamente barrado pelo Soda (`exit_code=2`, 3 `[FAIL]`), enquanto `--orders-snapshot <id_limpo>` comprova que o snapshot anterior permanece `18/18 [PASS]`.
   - **Quebra estrutural:** remover coluna obrigatória (`currency`) ou alterar tipo (`amount` para `VARCHAR`) interrompe a validação imediatamente (`Binder Error` / falha de schema, `exit_code != 0`).
4. **Recuperação atômica (Snapshot Rollback):** remove-se o registro tóxico do OLTP, aguarda-se o Debezium avançar o LSN no `_debezium_offset_storage` e executa-se `manage_snapshots().rollback_to_snapshot(<id_limpo>).commit()` via PyIceberg, restaurando `bronze.orders` instantaneamente para o estado limpo (`18/18 [PASS]`, `exit_code=0`).

#### O que está sendo usado (pacotes e orçamento de RAM)
- **Novas dependências Python (`uv`):** `soda-core-duckdb` (`3.3.20`, instalando `soda-core==3.3.20` e `ruamel-yaml==0.17.40`) e `setuptools`.
- **Orçamento de RAM:** inalterado (`2048M` de teto permanente nos 4 containers das Fases 1 e 2; o Soda Core roda sob demanda no host local com custo permanente zero).

#### Decisões e Incidentes
- **`ModuleNotFoundError: No module named 'distutils'` no Python 3.12:** o `soda-core==3.3.20` importa `distutils.util.strtobool` em `soda_telemetry.py`, módulo removido da biblioteca padrão a partir do Python 3.12. Adicionar `setuptools` via `uv add setuptools` restaurou a compatibilidade sem alterar a versão do Python (`3.12`) nem do DuckDB (`2.0.1`).
- **Ausência de `duplicate_count(order_id) = 0` na `bronze`:** decisão intencional de modelagem — como a camada `bronze` é um log CDC *append-only*, o mesmo `order_id` aparece múltiplas vezes (`c`, `u`, `d`). A unicidade por chave primária pertence ao contrato da camada `silver` (após `MERGE INTO` na Fase 4).
- **Schema sem `when forbidden column present`:** manter apenas `when required column missing` e `when wrong column type` formaliza no contrato a permissão para evoluções *backward-compatible* (adição de colunas opcionais) enquanto bloqueia remoções ou mudanças de tipo incompatíveis.
- **Ordem correta no rollback com CDC ativo:** antes de executar `rollback_to_snapshot` no Iceberg, é necessário deletar a linha tóxica no Postgres e aguardar o Debezium confirmar o novo LSN em `bronze._debezium_offset_storage`; assim o conector não reprocessa os eventos descartados. Os arquivos `.parquet` dos snapshots descartados permanecem no Silo até a expiração de snapshots na Fase 5.
- **Validação de YAML sem `pyyaml`:** o Soda Core empacota `ruamel.yaml` em vez de `pyyaml`, permitindo validar a sintaxe de `contracts/bronze.yml` diretamente com `ruamel.yaml` sem adicionar dependência extra.

#### Como fazer e comandos úteis
1. Instalar as dependências do Soda Core (com compatibilidade `distutils` para Python 3.12) e validar o import:
   ```bash
   uv add soda-core-duckdb setuptools
   uv run python -c "from soda.scan import Scan; print('Soda OK')"
   ```
2. Validar a sintaxe do contrato YAML e rodar o baseline verde (sempre a partir da raiz do projeto):
   ```bash
   uv run python -c "from ruamel.yaml import YAML; YAML().load(open('contracts/bronze.yml')); print('YAML OK')"
   uv run python scripts/fase3_contracts.py
   ```
3. Testar **evolução segura de schema** no OLTP, verificar `NULL` nos registros antigos e revalidar o contrato:
   ```bash
   docker exec lakehouse-postgres psql -v ON_ERROR_STOP=1 -U postgres -d oltp -c "ALTER TABLE app.orders ADD COLUMN IF NOT EXISTS payment_method VARCHAR(20);"
   docker exec lakehouse-postgres psql -v ON_ERROR_STOP=1 -U postgres -d oltp -c "INSERT INTO app.orders (customer_id, status, amount, payment_method) VALUES (1, 'pending', 199.90, 'pix'), (2, 'paid', 350.00, 'card');"
   sleep 5
   uv run python scripts/fase2_timetravel.py
   uv run python scripts/fase3_contracts.py
   ```
4. Testar **injeção de caos (quebra semântica)** e comprovar o snapshot limpo anterior via Time Travel (substituindo `<SNAPSHOT_LIMPO>` pelo último `snapshot_id` obtido no passo 3):
   ```bash
   docker exec lakehouse-postgres psql -v ON_ERROR_STOP=1 -U postgres -d oltp -c "INSERT INTO app.orders (customer_id, status, amount, currency, payment_method) VALUES (1, 'BROKEN_STATUS', -99.90, 'USD', 'pix');"
   sleep 5
   uv run python scripts/fase3_contracts.py
   uv run python scripts/fase3_contracts.py --orders-snapshot <SNAPSHOT_LIMPO>
   ```
5. Restaurar a saúde do OLTP e executar o **rollback atômico** de `bronze.orders` no Iceberg:
   ```bash
   docker exec lakehouse-postgres psql -v ON_ERROR_STOP=1 -U postgres -d oltp -c "DELETE FROM app.orders WHERE status = 'BROKEN_STATUS';"
   sleep 5
   uv run python -c "import sys; (sys.path.insert(0,'scripts'), (t := __import__('fase2_timetravel').get_catalog().load_table('bronze.orders')), t.manage_snapshots().rollback_to_snapshot(<SNAPSHOT_LIMPO>).commit(), t.refresh(), print('Rollback OK:', t.current_snapshot().snapshot_id))"
   uv run python scripts/fase3_contracts.py
   ```

#### O que esperar
- **Baseline e evolução segura:** `18/18 [PASS]` e `exit_code=0`, com `row_count` subindo de `17` para `19`, `payment_method` surgindo como `string` no schema Iceberg e linhas antigas retornando `NULL` sem reescrita dos arquivos `.parquet` anteriores.
- **Injeção de caos (estado atual):** `exit_code=2` com 3 `[FAIL]` em `bronze_orders` (`invalid_count(status) = 1`, `min(amount) = -99.9`, `invalid_count(currency) = 1`) enquanto o `Contrato estrutural` permanece `[PASS]`.
- **Time Travel sobre o contrato (`--orders-snapshot <SNAPSHOT_LIMPO>`):** `18/18 [PASS]` (`exit_code=0`, `row_count=19`).
- **Pós-rollback:** `Rollback OK: <SNAPSHOT_LIMPO>` e `scripts/fase3_contracts.py` novamente em `18/18 [PASS]` (`exit_code=0`), com `bronze.orders` limpa para a modelagem Medallion da Fase 4.

#### Onde visualizar
- **Lakekeeper UI (`http://localhost:8181/ui`):** em `lakehouse -> bronze -> orders`, o histórico exibe o schema evoluído com `payment_method` e os snapshots criados durante a evolução, o caos e o rollback.
- **Pigsty Silo Console (`http://localhost:9001`):** em `warehouse/<table_uuid>/metadata/`, cada etapa gera um novo `*.gz.metadata.json` imutável (inclusive o commit de rollback apontando `current-snapshot-id` de volta para o snapshot limpo).

### Fase 4 — Modelagem Medallion (`dbt-duckdb` + `MERGE INTO` + *Partition Pruning*)

#### O que é
Implementação das camadas analíticas **`silver`** e **`gold`** da arquitetura Medallion usando **`dbt-duckdb`** (`1.12.0`) sobre **DuckDB `2.0.1`** conectado diretamente ao catálogo REST do **Lakekeeper** e ao **Pigsty Silo**, sem arquivo `.duckdb` local persistente e sem Spark. A `silver` deduplica o log CDC *append-only* da `bronze` usando `QUALIFY` ordenado por `__lsn` e aplica cargas incrementais via **`MERGE INTO`** nativo no Iceberg (Merge-on-Read com *positional deletes*); a `gold` consolida métricas diárias de negócio com `FILTER (WHERE ...)` e `GROUP BY ALL`; e `scripts/fase4_explain.py` comprova *partition pruning* e *projection pushdown* via `EXPLAIN` / `EXPLAIN ANALYZE`.

#### O que foi construído na Fase 4
- **Isolamento de dependências com `uv` (`pyproject.toml`):** separação de `soda` (`soda-core-duckdb`, `setuptools`) e `dbt` (`dbt-core>=1.9.0`, `dbt-duckdb>=1.12.0`) em `[dependency-groups]` declarados mutuamente exclusivos em `[tool.uv] conflicts`, mantendo ambos atualizados no mesmo `uv.lock`.
- **Projeto dbt (`transform/`):**
  - `transform/dbt_project.yml`: mapeia `models/silver` para `+schema: silver` e `models/gold` para `+schema: gold`.
  - `transform/profiles.yml`: DuckDB `:memory:` com `database: lk`, secret S3 apontando para `silo:9000` (derivado de `S3_ENDPOINT` via filtro Jinja `replace`), `attach` do catálogo Iceberg REST do Lakekeeper (`authorization_type: none`) e `capabilities` explícitas para Iceberg (`supports_rename: false`, `supports_drop_cascade: false`, `native_partitioned_by: true`).
  - `transform/macros/generate_schema_name.sql`: preserva exatamente `silver` e `gold` como namespaces no Lakekeeper (em vez de `silver_gold`).
  - `transform/models/bronze/sources.yml`: declara `source('bronze', 'customers')` e `source('bronze', 'orders')` apontando para `lk.bronze.*`.
- **Camada `silver` (`transform/models/silver/`):**
  - `customers.sql` (`lk.silver.customers`): incremental (`merge`, `unique_key='customer_id'`), deduplicação por `QUALIFY row_number() OVER (PARTITION BY customer_id ORDER BY __lsn DESC) = 1`, watermark incremental `WHERE __lsn > max(last_lsn)` e flag `is_deleted`.
  - `orders.sql` (`lk.silver.orders`): mesma mecânica incremental + `partition_by='order_date'` (`CAST(created_at AS DATE)`) e normalização de `coalesce(payment_method, 'unknown')` cobrindo a evolução de schema da Fase 3.
  - `schema.yml`: 11 testes de modelagem (`unique`, `not_null`, `relationships` de `orders.customer_id -> customers.customer_id`, `accepted_values`).
- **Camada `gold` (`transform/models/gold/`):**
  - `daily_revenue.sql` (`lk.gold.daily_revenue`): incremental (`merge`, chave composta `['order_date', 'customer_tier']`, `partition_by='order_date'`), cruzando `silver.orders` ativos (`WHERE NOT o.is_deleted`) com `silver.customers`, calculando `orders_count`, `confirmed_orders`, `pix_orders`, `card_orders`, `gross_revenue` e `avg_ticket` via `FILTER (WHERE ...)` e `GROUP BY ALL`.
  - `schema.yml`: 4 testes `not_null` nos campos principais da visão executiva.
- **Inspeção física e plano de execução (`scripts/fase4_explain.py`):** lista o `partition_spec` e os arquivos `.parquet` (data files `content: 0` e positional delete files `content: 1`) de `silver.orders` via PyIceberg, imprime o `MERGE INTO` compilado pelo dbt, exibe `gold.daily_revenue` e executa `EXPLAIN` e `EXPLAIN ANALYZE` filtrando uma única partição `order_date`.

#### Como cada peça se conecta

| Componente | Execução | Papel na Arquitetura (Fase 4) |
| :--- | :--- | :--- |
| Soda Core (`--group soda`) | Processo local (`uv`) | *Quality gate* na fronteira da `bronze` antes da transformação rodar. |
| `dbt-duckdb` (`--group dbt`) | Processo local (`uv`) | Compila SQL modular (`QUALIFY`, `MERGE INTO`, `FILTER`), gerencia o DAG `silver -> gold` e executa `dbt test`. |
| DuckDB `2.0.1` (`:memory:`) | Embutido no `dbt-duckdb` | Executa `CREATE TABLE ... PARTITIONED BY`, `MERGE INTO` (Merge-on-Read) e consultas vetorizadas com *partition pruning*. |
| Lakekeeper + Pigsty Silo | Containers ativos | Criam os namespaces `silver` e `gold`, versionam cada `MERGE INTO` como novo snapshot Iceberg e gravam data/delete files particionados por `order_date`. |

O pipeline Medallion ponta a ponta executa em quatro etapas encadeadas:

1. **Captura contínua (OLTP -> `bronze`):** `oltp_generator.py` gera `INSERT`/`UPDATE`/`DELETE` no Postgres; o Debezium grava eventos imutáveis na `bronze`.
2. **Quality Gate (`bronze`):** `fase3_contracts.py` (`--group soda`) valida o contrato antes de liberar a transformação.
3. **Transformação incremental (`bronze -> silver -> gold`):** `dbt build` (`--group dbt`) lê apenas eventos acima do último `__lsn`, deduplica com `QUALIFY`, aplica `MERGE INTO ... UPDATE BY NAME / INSERT BY NAME` em `lk.silver.*` (gerando *positional deletes* para linhas atualizadas), executa os 11 testes da `silver`, atualiza `lk.gold.daily_revenue` e executa os 4 testes da `gold`.
4. **Leitura otimizada (`EXPLAIN ANALYZE`):** consultas filtradas por `order_date` consultam os metadados do Iceberg no Lakekeeper e baixam exclusivamente o `.parquet` da partição correspondente no Silo, lendo apenas as colunas projetadas.

#### O que está sendo usado (pacotes e orçamento de RAM)
- **Novas dependências Python (`uv`, grupo `dbt`):** `dbt-core` (`1.12.8`, com `dbt-adapters==1.25.0` e `protobuf==6.33.6`) e `dbt-duckdb` (`1.12.0`).
- **Orçamento de RAM:** inalterado (`2048M` de teto permanente nos 4 containers das Fases 1 e 2; o `dbt-duckdb` executa sob demanda em memória no host em menos de 1 segundo).

#### Decisões e Incidentes
- **Conflito transitivo entre `soda-core` e `dbt-duckdb` (`Capability.MicrobatchConcurrency`):** `soda-core==3.3.20` trava `protobuf==4.25.9` (`<5`), o que forçou o `uv` a rebaixar `dbt-core` para `1.8.8` e `dbt-adapters` para `1.7.0`, quebrando o `dbt-duckdb 1.12.0` com `AttributeError: type object 'Capability' has no attribute 'MicrobatchConcurrency'`. A solução adotada — alinhada a boas práticas de produção — foi isolar `soda` e `dbt` em `[dependency-groups]` com `[tool.uv] conflicts` em `pyproject.toml`, permitindo `protobuf 4.25.9` no grupo `soda` e `protobuf 6.33.6` + `dbt-core 1.12.8` no grupo `dbt` dentro do mesmo `uv.lock`.
- **`capabilities` explícitas no `profiles.yml`:** catálogos Iceberg REST não suportam `DROP ... CASCADE` nem `RENAME TABLE` em rebuilds e exigem declaração de `native_partitioned_by: true` para que o `dbt-duckdb 1.12.0` emita `CREATE TABLE ... PARTITIONED BY (order_date)` nativamente.
- **Grão estável na `gold` com `FILTER (WHERE ...)`:** agrupar `gold.daily_revenue` por `(order_date, customer_tier)` usando agregações condicionais `count(*) FILTER (WHERE ...)` evita linhas obsoletas em `MERGE INTO` quando um pedido muda de `status` (ex.: `pending -> paid`), ao contrário de incluir `status` na chave composta.
- **Soft-delete na `silver` vs. filtro na `gold`:** manter pedidos deletados em `silver.orders` com `is_deleted = true` preserva rastreabilidade e integridade referencial; `gold.daily_revenue` aplica `WHERE NOT o.is_deleted` para refletir apenas receita ativa.
- **Merge-on-Read (*positional deletes*) observável na `silver`:** ao atualizar pedidos antigos da partição `2026-12-16`, o `MERGE INTO` do DuckDB gravou um novo arquivo de dados com as 2 linhas atualizadas e um arquivo `*-deletes.parquet` (`content: 1`) invalidando as posições antigas sem reescrever o arquivo original de 11 linhas — gerando material concreto para a compactação da Fase 5.
- **Carregamento de `.env` sem `export` manual:** o `dbt` não lê `.env` nativamente; usar `uv run --env-file .env --group dbt ...` injeta as credenciais do `.env` diretamente no processo.

#### Como fazer e comandos úteis
1. Recalcular o lock com os grupos `soda` e `dbt` e validar a conexão do dbt ao Lakekeeper:
   ```bash
   uv lock
   uv run --group dbt dbt --version
   uv run --env-file .env --group dbt dbt debug --project-dir transform --profiles-dir transform
   ```
2. Executar o pipeline completo em cadeia (novas ondas OLTP -> Quality Gate Soda -> `dbt build` `silver` + `gold` + 15 testes):
   ```bash
   uv run python scripts/oltp_generator.py --batches 2 --interval 5
   sleep 5
   uv run --group soda python scripts/fase3_contracts.py
   uv run --env-file .env --group dbt dbt build --project-dir transform --profiles-dir transform
   ```
3. Inspecionar partições, *positional deletes*, SQL `MERGE INTO` compilado, `gold.daily_revenue` e planos `EXPLAIN` / `EXPLAIN ANALYZE`:
   ```bash
   uv run python scripts/fase4_explain.py
   ```

#### O que esperar
- **`dbt debug`:** `Connection test: [OK connection ok]` e `All checks passed!`.
- **`dbt build`:** `PASS=18 WARN=0 ERROR=0` em menos de 1 segundo (3 modelos incrementais — `silver.customers`, `silver.orders`, `gold.daily_revenue` — e 15 testes de dados incluindo `unique` e `relationships`). Em reexecuções sem novos eventos no WAL, `silver` retorna `OK 0` (idempotente).
- **`scripts/fase4_explain.py`:**
  - `silver.orders` com `partition_spec: [1000: order_date: identity(7)]`, partições físicas distintas no Silo (`2026-12-16`, `2026-12-18`, `2026-12-19`) e arquivo de *positional delete* (`"content": 1`, `*-deletes.parquet`) gerado pelo `MERGE INTO` em `2026-12-16`.
  - SQL compilado mostrando `MERGE INTO "lk"."silver"."orders" ... WHEN MATCHED THEN UPDATE BY NAME WHEN NOT MATCHED THEN INSERT BY NAME`.
  - `EXPLAIN ANALYZE` filtrando `WHERE order_date = DATE '2026-12-19'` comprovando **`Total Files Read: 1`** (de 5 arquivos totais), **`#GET: 1`**, **`Projections: order_id, status, amount`** (*projection pushdown*), **`Data Read: 1.6 kB`** e **`Total Time: ~0.0027s`** — pulando completamente as partições anteriores (incluindo o arquivo de deletes de `2026-12-16`).

#### Onde visualizar
- **Lakekeeper UI (`http://localhost:8181/ui`):** dentro do warehouse `lakehouse`, além de `bronze`, passam a aparecer os namespaces **`silver`** (`customers`, `orders`) e **`gold`** (`daily_revenue`), cada um com seus snapshots, schemas e especificações de partição.
- **Pigsty Silo Console (`http://localhost:9001`):** nas pastas `<table_uuid>/data/` de `silver.orders` e `gold.daily_revenue`, ficam visíveis os diretórios particionados `order_date=YYYY-MM-DD/` contendo os arquivos `.parquet` de dados e `*-deletes.parquet`.

### Fase 5 — Manutenção e FinOps

#### O que é
Encerramento operacional do Lakehouse com rotinas automatizadas de **manutenção Iceberg e FinOps** — compactação de *small files*, consolidação de *positional deletes* Merge-on-Read, ordenação (*sorting*) de dados e expiração de snapshots antigos — implementadas 100% em **PyIceberg** (sem Spark/JVM) e agendadas para rodar 24/7 no `mimir` via **`systemd --user` timer** com custo zero de RAM ociosa.

#### O que foi construído na Fase 5
- **Script de manutenção e auditoria (`scripts/fase5_maintenance.py`):**
  - **Auditoria via `table.inspect.entries()`:** coleta por tabela o total de snapshots, data files (`content == 0`), *delete files* ativos (`content != 0` com `sequence_number >= min(data_sequence_number)`) e tamanho físico em KB para as 5 tabelas de negócio (`bronze.customers`, `bronze.orders`, `silver.customers`, `silver.orders`, `gold.daily_revenue`), preservando `bronze._debezium_offset_storage` intocada.
  - **Compactação e ordenação idempotentes:** executa `table.scan().to_arrow()` (aplicando *positional deletes* pendentes), ordena pelas chaves analíticas (`__lsn` na `bronze`; `customer_id`, `(order_date, order_id)` na `silver`; `order_date` na `gold`) e grava com `table.overwrite()` somente quando há *delete files* ativos ou mais de um arquivo pequeno na mesma partição (`< --target-mb`, padrão `64 MB`).
  - **Expiração de snapshots (`table.maintenance.expire_snapshots()`):** mantém sempre as referências protegidas (`main`/tags/branches) e os últimos `--retain-last` snapshots cronológicos (padrão `2`), expirando o restante (inclusive snapshots descartados pelo rollback da Fase 3).
  - **Modos de execução:** `--dry-run` (simulação segura sem alterar tabelas) e `--benchmark` (`EXPLAIN ANALYZE` no DuckDB sobre `silver.orders` na partição `2026-12-16` para medição objetiva de FinOps/latência).
- **Infraestrutura de agendamento (`infra/systemd/`):**
  - `infra/systemd/lakehouse-maintenance.service`: unit `Type=oneshot` executando `uv run python scripts/fase5_maintenance.py --retain-last 2 --target-mb 64` no diretório do projeto com caminho explícito de `PATH` e `ExecStart`.
  - `infra/systemd/lakehouse-maintenance.timer`: agendamento diário às `03:00` (`OnCalendar=*-*-* 03:00:00`) com jitter de até 5 minutos (`RandomizedDelaySec=300`) e execução atrasada garantida após reboot (`Persistent=true`).
  - Instalação via symlinks idempotentes em `~/.config/systemd/user/` combinada com `loginctl enable-linger "$USER"` para operação contínua mesmo sem sessão SSH ativa.

#### Como cada peça se conecta

| Componente | Execução | Papel na Arquitetura (Fase 5) |
| :--- | :--- | :--- |
| `lakehouse-maintenance.timer` | `systemd --user` (daemon do SO) | Dispara o serviço diariamente às `03:00` (com `Persistent=true` e jitter). |
| `lakehouse-maintenance.service` | `systemd --user` (`oneshot`) | Aciona o `scripts/fase5_maintenance.py` via `uv` e registra saída no `journald`. |
| `scripts/fase5_maintenance.py` | Processo efêmero (`uv`) | Audita metadados via PyIceberg, compacta/ordena `.parquet` e expira snapshots no Lakekeeper. |
| Lakekeeper + Pigsty Silo | Containers ativos | Recebem commits atômicos de `overwrite` e `remove-snapshots`, reduzindo arquivos lidos e `#GET`. |

#### Resultados medidos (Antes vs. Depois)

| Tabela | Antes (snapshots / data / del / KB) | Depois (snapshots / data / active del / KB) | Ganho |
| :--- | :---: | :---: | :--- |
| `bronze.customers` | `5` / `5` / `0` / `16,08 KB` | `2` / `1` / `0` / `4,29 KB` | `-80%` arquivos, `-73%` tamanho |
| `bronze.orders` | `8` / `6` / `0` / `22,75 KB` | `2` / `1` / `0` / `5,25 KB` | `-83%` arquivos, `-77%` tamanho |
| `silver.customers` | `2` / `3` / `1` / `5,30 KB` | `2` / `1` / `0` / `3,76 KB` | `0` deletes ativos, `1` arquivo |
| `silver.orders` | `2` / `4` / `1` / `9,07 KB` | `2` / `3` (1/partição) / `0` / `14,00 KB` | `1` arquivo por partição, `0` deletes ativos |
| `gold.daily_revenue` | `3` / `7` / `4` / `12,71 KB` | `2` / `3` (1/partição) / `0` / `9,93 KB` | `-57%` data files, `0` deletes ativos |

**Impacto medido no `EXPLAIN ANALYZE` (`silver.orders`, partição `order_date = '2026-12-16'`):**
- **`Total Files Read`:** `2 -> 1` (**-50%**)
- **`#GET` no Pigsty Silo (HTTPFS):** `8 -> 4` (**-50%**)
- **`Data Read`:** `19,3 kB -> 12,8 kB` (**-34%**)
- **Tempo de scan:** `60,0 ms -> 10,0 ms` (**6x mais rápido**)

#### O que está sendo usado (orçamento de RAM)
- **Containers permanentes:** inalterados (`2048M` de teto total entre Postgres, Silo, Lakekeeper e Debezium).
- **Orquestração (`systemd --user`):** **0 MB de RAM ociosa** entre execuções; cada execução registrada pelo `systemd` consumiu apenas **`545ms` de CPU e `94,8M` de pico de memória**.

#### Decisões e Incidentes
- **`table.maintenance` como `@property` no PyIceberg `0.12.0`:** a API de expiração é acessada como propriedade (`table.maintenance.expire_snapshots().by_ids(ids).commit()`), não como método (`table.maintenance()`).
- **Distinção entre *delete files* ativos e obsoletos por `sequence_number` (Iceberg v2):** o `table.overwrite()` do PyIceberg remove manifestos de dados antigos (`content=0`) e escreve novos data files com `sequence_number` maior, mas mantém entradas antigas de *delete files* (`content=1`) no manifesto. Pela especificação Iceberg v2, um *delete file* com `sequence_number = D` só afeta data files com `sequence_number <= D` — por isso o DuckDB os ignora na leitura, mas `table.inspect.files()` ainda os lista. Trocar a auditoria para `table.inspect.entries()` e filtrar `sequence_number >= min(data_sequence_number)` tornou a detecção precisa e o script **100% idempotente** nas 5 tabelas (`compaction: skip` na 2ª execução).
- **`systemd --user` + `linger` em vez de Airflow/Dagster/cron:** mantém o laboratório dentro do orçamento de 2,5–3 GB sem adicionar serviços em background, oferece logs estruturados nativos no `journald`, métricas automáticas de CPU/pico de RAM por execução, `Persistent=true` e instalação sem `root`.
- **Tabela de offsets do Debezium preservada:** `bronze._debezium_offset_storage` fica deliberadamente fora da lista `TABLES` para não interferir no controle de LSN gerenciado pelo conector CDC.

#### Como fazer e comandos úteis
1. Rodar o diagnóstico inicial sem alterar dados (`--dry-run --benchmark`):
   ```bash
   uv run python scripts/fase5_maintenance.py --dry-run --benchmark
   ```
2. Executar compactação + ordenação + expiração, validar idempotência na 2ª rodada e reconfirmar Soda Core + `dbt test`:
   ```bash
   uv run python scripts/fase5_maintenance.py --benchmark
   uv run python scripts/fase5_maintenance.py
   uv run --group soda python scripts/fase3_contracts.py
   uv run --env-file .env --group dbt dbt test --project-dir transform --profiles-dir transform
   ```
3. Instalar e habilitar os units do `systemd --user` (idempotente; conferir `which uv` caso o binário não esteja em `~/.local/bin/uv`):
   ```bash
   mkdir -p ~/.config/systemd/user
   ln -sf "$PWD"/infra/systemd/lakehouse-maintenance.* ~/.config/systemd/user/
   systemctl --user daemon-reload
   systemctl --user enable --now lakehouse-maintenance.timer
   loginctl enable-linger "$USER"
   ```
4. Operar e monitorar o agendamento com `systemctl --user` e `journalctl --user`:
   ```bash
   # Ver próximo disparo e última execução do timer
   systemctl --user list-timers lakehouse-maintenance.timer

   # Disparar uma execução manual imediata controlada pelo systemd
   systemctl --user start lakehouse-maintenance.service

   # Ver status atual do timer e do serviço
   systemctl --user status lakehouse-maintenance.timer lakehouse-maintenance.service

   # Inspecionar logs, CPU e pico de RAM das execuções no journald
   journalctl --user -u lakehouse-maintenance.service -n 30 --no-pager

   # Acompanhar logs em tempo real
   journalctl --user -u lakehouse-maintenance.service -f

   # Pausar/desativar o agendamento se quiser desligar a stack por longo período
   systemctl --user disable --now lakehouse-maintenance.timer
   ```

#### O que esperar
- Na 1ª execução de `scripts/fase5_maintenance.py`: redução de *small files* na `bronze` (`-73%` a `-77%`), eliminação de *delete files* ativos na `silver`/`gold`, queda de `#GET` (`8 -> 4`) e `Total Files Read` (`2 -> 1`) em `silver.orders / 2026-12-16` e retenção de apenas `2` snapshots por tabela.
- Na 2ª execução: todas as 5 tabelas retornam `delete_files=0`, `compaction: skip (already optimal)` e `expiration: skip`.
- Validações pós-manutenção: Soda Core `18/18 [PASS]` (`exit_code=0`) e `dbt test` `15/15 PASS`.
- No `journalctl --user`: `Finished lakehouse-maintenance.service` com consumo de `~545ms` de CPU e `~95M` de pico de RAM.

#### Onde visualizar
- **Logs operacionais (`journalctl`):** `journalctl --user -u lakehouse-maintenance.service -n 30 --no-pager` — histórico completo de cada execução agendada ou manual, com consumo de CPU e memória.
- **Lakekeeper UI (`http://localhost:8181/ui`):** cada tabela nos namespaces `bronze`, `silver` e `gold` exibe o histórico enxuto com apenas os `2` snapshots mais recentes após expiração.
- **Pigsty Silo Console (`http://localhost:9001`):** em `warehouse/<table_uuid>/data/`, arquivos consolidados por partição (`1` `.parquet` por partição `order_date` na `silver`/`gold` e `1` `.parquet` consolidado na `bronze`).

## Implementação em Cloud

Como este laboratório foi desenhado sobre padrões abertos (**Apache Iceberg v2**, **Iceberg REST Catalog**, **S3**, **SQL/dbt** e **SodaCL**), toda a arquitetura pode ser portada para nuvem pública preservando os mesmos princípios — trocando apenas os componentes locais por equivalentes gerenciados conforme a escala e o orçamento.

### Mapa de equivalência por camada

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

### Estratégias arquiteturais por plataforma

#### 1. GCP (Google Cloud Platform)
Há duas estratégias complementares no GCP dependendo do volume de dados:

- **Rota nativa serverless (BigLake + BigQuery Iceberg — ideal para escala):**
  `Cloud SQL (Postgres)` -> **`Datastream`** (CDC gerenciado sem servidor) gravando em **`GCS`** sob o **`BigLake Metastore`** (catálogo Iceberg REST aberto) -> **`dbt-bigquery`** executando `MERGE INTO` e *partition pruning* sobre *BigQuery Tables for Apache Iceberg* -> validação com `Soda Core` em **Cloud Run Jobs** (ou `Dataplex`) -> orquestração via **Cloud Scheduler + Cloud Workflows** (ou Cloud Composer/Airflow para DAGs complexos).
- **Rota ultraleve ("lift-and-shift" do `mimir` — menor custo para volumes pequenos/médios):**
  Manter exatamente o código Python/SQL deste repositório (`Soda Core`, `dbt-duckdb` e `PyIceberg`) empacotado em containers efêmeros rodando em **Cloud Run Jobs** (cobrança por segundo, zero cluster ocioso), lendo e gravando diretamente no **GCS** + **BigLake Metastore** (ou Lakekeeper no Cloud Run) e disparado pelo **Cloud Scheduler**.

#### 2. AWS (Amazon Web Services)
- **Rota nativa Iceberg (`S3 Tables` + Athena):**
  `RDS / Aurora PostgreSQL` -> **`AWS DMS`** (modo CDC) ou `Debezium Server` em **ECS Fargate** -> **`Amazon S3 Tables`** (buckets especializados em Apache Iceberg com compactação, expiração de snapshots e limpeza de *orphan files* gerenciadas automaticamente pela AWS, eliminando a necessidade de manter scripts manuais da Fase 5) -> **`dbt-athena`** para `silver`/`gold` -> `Soda Core` em **ECS Task** -> agendamento com **EventBridge Scheduler + Step Functions**.
- **Rota enxuta com DuckDB:**
  Substituir o Athena por `dbt-duckdb` em **ECS Fargate** para cargas de até dezenas de GB por execução, evitando pagar por volume escaneado em queries exploratórias repetidas e mantendo compatibilidade direta com os modelos deste projeto.

#### 3. Databricks (Lakehouse gerenciado ponta a ponta)
- **Rota unificada (`Lakeflow` + `Unity Catalog`):**
  `RDS / Cloud SQL` -> **`Lakeflow Connect`** (captura CDC contínua sem gerenciar conectores Debezium) -> **`Unity Catalog`** com **Delta UniForm** e **Iceberg REST API** (mesma tabela física acessível tanto via Delta quanto via motores Iceberg externos, sem duplicação de dados) -> **`dbt-databricks`** ou **Lakeflow Declarative Pipelines** usando `MERGE INTO` e **Liquid Clustering** (evolução dinâmica do particionamento estático) -> qualidade nativa com **Expectations** (suportando descarte, falha ou quarentena declarativa) -> **`Predictive Optimization`** cuidando automaticamente de compactação, *clustering* e limpeza de arquivos antigos.

### Como escolher a estratégia
- **Menor custo e reuso máximo deste repositório:** **GCP Cloud Run Jobs** ou **AWS ECS Fargate** executando `dbt-duckdb` + `Soda Core` + `PyIceberg` sobre `GCS`/`S3` + catálogo Iceberg REST gerenciado.
- **Escala analítica serverless (centenas de GB a TB+):** **GCP (`Datastream + GCS + BigLake Iceberg + dbt-bigquery`)** ou **AWS (`DMS/Debezium + S3 Tables + dbt-athena`)**.
- **Time enxuto buscando tudo integrado (CDC, governança, lineage e FinOps automático):** **Databricks (`Lakeflow Connect + Unity Catalog/UniForm + dbt-databricks + Predictive Optimization`)**.
- **Por que começar aberto com Iceberg compensa:** como os dados ficam em `.parquet` + metadados abertos Apache Iceberg no object storage, é possível iniciar na rota enxuta (`DuckDB` em Cloud Run/ECS) e promover depois para BigQuery, Athena ou Databricks sem migrar nem reescrever o histórico de dados (*zero vendor lock-in*).

## Próximos Passos

Possíveis evoluções para as próximas iterações do laboratório, mantendo a filosofia enxuta no `mimir` (sem Kafka nem Spark):

1. **Write-Audit-Publish (WAP) com Branches do Iceberg (Cap. 10 de *Apache Iceberg*):** gravar novas cargas em uma *branch* Iceberg isolada (`create_branch`), executar Soda Core e `dbt test` sobre a *branch* e só promover com `fast_forward_branch` para `main` quando todas as validações passarem — evitando que dados inválidos toquem a `main`.
2. **Quarentena de dados (*Data Quarantining*) e contratos na `silver`/`gold` (Cap. 6 de *Data Contracts*):** evoluir o *circuit breaker* atual para desviar apenas linhas inválidas para uma tabela de quarentena (`quarantine.orders`) enquanto registros válidos seguem para a `silver`, além de formalizar contratos também na saída das camadas analíticas.
3. **SCD Type 2 + `ASOF JOIN` na Medallion (Cap. 4.8 de *DuckDB in Action*):** modelar `silver.customers` como SCD Type 2 (histórico completo de mudanças de `tier` com `valid_from`/`valid_to`) e usar `ASOF JOIN` na `gold` para associar cada pedido ao `tier` vigente do cliente no instante exato da compra.
4. **Orquestração baseada em Assets (Cap. 8.4 de *DuckDB in Action*):** substituir a execução manual encadeada (`Soda -> dbt -> manutenção`) por um orquestrador leve como Dagster (para grafo visual de linhagem, *retries* e histórico) ou por um fluxo unificado acionado pelo `systemd`.
5. **FinOps completo — limpeza física de *orphan files* e teste de escala (100k–1M linhas):** validar a remoção física real dos arquivos `.parquet` expirados/órfãos no Pigsty Silo e executar benchmarks com centenas de milhares de registros para quantificar em escala o ganho de *sorting*, *partition pruning* e compactação.
6. **Segurança e observabilidade 24/7 (Cap. 12 de *Apache Iceberg*):**
   - **Segurança:** habilitar autenticação OIDC leve no Lakekeeper (ex.: Dex ou Authelia em Go, ~30–50 MB de RAM) com papéis separados por camada (`debezium` gravando apenas na `bronze`, `dbt` na `silver`/`gold` e perfis somente leitura na `gold`).
   - **Observabilidade:** coletar `/q/metrics` do Debezium, `wal_lag` do PostgreSQL e falhas de Data Contracts com alertas leves (ex.: webhook/ntfy/Telegram ou VictoriaMetrics).

### Ordem natural sugerida para a Iteração 2
Combinar **1 (WAP com Branches Iceberg)** + **2 (Quarentena)** + **3 (SCD Type 2 + `ASOF JOIN`)**, aprofundando diretamente os três livros âncoras sem adicionar nenhum container novo ao orçamento de RAM.
