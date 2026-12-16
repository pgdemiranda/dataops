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
