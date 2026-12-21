# Fase 2 — Ingestão CDC Contínua

[Voltar ao índice principal](../../../README.md) | Fase anterior: [Fase 1 — Fundação](../fase-01-fundacao/README.md) | Próxima fase: [Fase 3 — Data Contracts e Injeção de Caos](../fase-03-data-contracts/README.md)

## Resumo

Implementação de ingestão contínua por **CDC (Change Data Capture)** baseado em log de transações: um gerador Python executa operações transacionais (`INSERT`, `UPDATE` e `DELETE`) no PostgreSQL OLTP, o **Debezium Server Iceberg** captura essas mudanças em tempo real a partir do WAL e grava micro-lotes diretamente nas tabelas Iceberg da camada `bronze` (`bronze.customers` e `bronze.orders`). Com múltiplos snapshots encadeados gerados continuamente, validamos consultas de **Time Travel** por versão (`AT (VERSION => ...)`) e por timestamp (`AT (TIMESTAMP => ...)`) usando DuckDB e PyIceberg.

> Usar Debezium Server Iceberg (Quarkus) direto no WAL eliminou Kafka e Spark sem abrir mão de CDC real com `REPLICA IDENTITY FULL` e checkpoint por LSN. Dois detalhes práticos se mostraram essenciais ao consultar a `bronze`: snapshots precisam ser ordenados por `timestamp_ms`, e eventos da mesma transação OLTP só se desempatam corretamente pelo `__lsn`.

## Sumário

- [O papel do Debezium (e por que sem Kafka)](#o-papel-do-debezium-e-por-que-sem-kafka)
- [O que foi construído](#o-que-foi-construído)
- [Como cada peça se conecta](#como-cada-peça-se-conecta)
- [Recursos e orçamento de RAM](#recursos-e-orçamento-de-ram)
- [Decisões e incidentes](#decisões-e-incidentes)
- [Como reproduzir](#como-reproduzir)
- [Resultados esperados e onde visualizar](#resultados-esperados-e-onde-visualizar)
- [Leituras relacionadas](#leituras-relacionadas)

## O papel do Debezium (e por que sem Kafka)

A abordagem tradicional de replicar bancos transacionais por **polling** (`SELECT ... WHERE updated_at > ...` periódico) sobrecarrega o OLTP, perde exclusões (`DELETE`) e perde estados intermediários entre duas execuções. O **Debezium** resolve isso com CDC baseado em log:

- **Leitura direta do WAL:** toda escrita no PostgreSQL passa primeiro pelo *Write-Ahead Log*. Com `wal_level=logical`, plugin nativo `pgoutput`, uma `PUBLICATION` (`dbz_publication`) e um *replication slot* (`dbz_slot`), o Debezium se conecta como réplica lógica e recebe cada mudança em tempo real quase sem impacto nas consultas OLTP.
- **Snapshot inicial + streaming contínuo:** na primeira subida, lê as tabelas existentes (`__op = 'r'`) e emenda automaticamente no fluxo contínuo do WAL (`__op = 'c'` insert, `'u'` update, `'d'` delete).
- **Checkpoint por LSN:** cada evento do WAL carrega um **LSN** (*Log Sequence Number*). O Debezium registra o último LSN confirmado no Iceberg, retomando exatamente de onde parou após reinicializações sem perda de eventos.
- **Por que Debezium Server Iceberg (Quarkus) sem Kafka:** na arquitetura clássica (Debezium + Kafka Connect + Kafka + Spark/Flink), o custo de RAM em JVM estouraria o orçamento do laboratório. O **Debezium Server** sobre **Quarkus** escreve diretamente no sink Iceberg, mantendo o consumo real sob controle.

## O que foi construído

- **Schema OLTP e publicação lógica ([infra/postgres/schema.sql](../../../infra/postgres/schema.sql)):** cria de forma idempotente `app.customers` e `app.orders` com `REPLICA IDENTITY FULL` e declara a `PUBLICATION dbz_publication` sob autoria do `postgres`, preservando privilégio mínimo na role `debezium` (`REPLICATION` + `SELECT`, sem superusuário). Montado também em `/docker-entrypoint-initdb.d/02-schema.sql` no [docker-compose.yml](../../../docker-compose.yml).
- **Debezium Server Iceberg ([infra/debezium/application.properties](../../../infra/debezium/application.properties) + [docker-compose.yml](../../../docker-compose.yml)):** serviço permanente `lakehouse-debezium` conectado ao Postgres via `pgoutput`, ao Lakekeeper (`http://lakekeeper:8181/catalog`, warehouse `lakehouse`, namespace `bronze`) e ao Pigsty Silo via `S3FileIO`. Usa o transform `ExtractNewRecordState` (`unwrap`) para achatar o envelope de eventos e injetar `__op`, `__deleted`, `__source_ts_ms` e `__lsn`.
- **Gerador OLTP ([scripts/oltp_generator.py](../../../scripts/oltp_generator.py)):** script Python (`psycopg`) que simula carga transacional em ondas (`--batches`) ou modo contínuo (`--continuous`), combinando criação de clientes e pedidos, progressão de status (`pending -> paid -> shipped -> delivered`), upgrade de `tier` e remoção de pedidos (`DELETE`).
- **Validação de Time Travel ([scripts/fase2_timetravel.py](../../../scripts/fase2_timetravel.py)):** lista o schema auto-criado e os snapshots ordenados cronologicamente de `bronze.orders`, compara contagens entre o 1º e o último snapshot via PyIceberg (`table.scan(snapshot_id=...)`), executa Time Travel no DuckDB (`AT (VERSION => ...)` e `AT (TIMESTAMP => ...)`) e reconstrói a trilha completa de mudanças por pedido ordenada pelo `__lsn`.

## Como cada peça se conecta

| Serviço / Ferramenta | Porta (Host) | Protocolo | Papel na Arquitetura (Fase 2) |
| :--- | :--- | :--- | :--- |
| Gerador OLTP (`oltp_generator.py`) | Processo local | TCP / PostgreSQL | Executa transações (`INSERT`, `UPDATE`, `DELETE`) em `oltp.app.*`. |
| PostgreSQL (`oltp` DB) | `5432` | TCP / `pgoutput` | Grava mutações no WAL e as transmite via `dbz_publication` / `dbz_slot`. |
| Debezium Server Iceberg | `8080` (app) / `9000` (interna health) | HTTP / S3 / REST | Consome o WAL, achata eventos em micro-lotes, grava Parquet/Avro no Silo e commita no Lakekeeper. |
| Pigsty Silo (API S3) | `9000` | HTTP / S3 | Armazena os data files `.parquet` e metadados Iceberg de `bronze.customers`, `bronze.orders` e offsets. |
| Lakekeeper | `8181` | HTTP REST | Cria tabelas sob demanda, entrega credenciais STS e executa commits atômicos por micro-lote. |
| DuckDB / PyIceberg | Processo local | HTTP + S3 | Leem snapshots atuais e históricos (Time Travel) diretamente da camada `bronze`. |

O fluxo ponta a ponta de uma transação OLTP até o Time Travel segue cinco passos:

1. **Escrita OLTP (Python -> Postgres):** [scripts/oltp_generator.py](../../../scripts/oltp_generator.py) executa um bloco de `INSERT`/`UPDATE`/`DELETE` e faz `COMMIT` no banco `oltp`.
2. **Captura no WAL (Postgres -> Debezium):** o Postgres transmite as alterações confirmadas pelo *replication slot* `dbz_slot` via `pgoutput`.
3. **Transformação e agrupamento (Debezium):** o SMT `ExtractNewRecordState` achata cada evento em colunas planas com `__op`, `__deleted`, `__source_ts_ms` e `__lsn`; o sink Iceberg agrupa o micro-lote em memória (`poll.interval.ms=2000`, `max.batch.size=512`).
4. **Escrita S3 e commit atômico (Debezium -> Silo + Lakekeeper):** o Debezium grava novos `.parquet` e manifests no Silo e envia o commit atômico ao Lakekeeper para `bronze.customers` e `bronze.orders` (novo snapshot imutável por lote), atualizando o offset em `bronze._debezium_offset_storage`.
5. **Leitura e Time Travel (DuckDB / PyIceberg -> Lakekeeper + Silo):** os clientes consultam o snapshot vigente ou viajam para qualquer snapshot anterior por ID ou timestamp, lendo apenas os manifests e data files pertencentes àquele ponto no tempo.

## Recursos e orçamento de RAM

- **Debezium Server Iceberg (`ghcr.io/memiiso/debezium-server-iceberg:1.3.0.Final`, limite `768M`):** Quarkus 3.33 + Debezium 3.7 + Apache Iceberg 1.12 sobre Java 21, com heap limitado por `JAVA_OPTS="-Xms192m -Xmx448m -XX:+UseG1GC"`.
- **Orçamento ativo atualizado (Fase 1 + Fase 2):** teto permanente de `2048M` (`512M` Postgres + `512M` Silo + `256M` Lakekeeper + `768M` Debezium), com folga dentro da meta de 2,5–3 GB.
- **Consumo real medido após ingestão:** ~`771 MiB` no total (`lakehouse-debezium` ~`484 MiB`, `lakehouse-silo` ~`115 MiB`, `lakehouse-postgres` ~`87 MiB`, `lakehouse-lakekeeper` ~`86 MiB`).
- **Nova dependência Python (`uv`):** `psycopg[binary]>=3.2.0` adicionada em [pyproject.toml](../../../pyproject.toml).

## Decisões e incidentes

- **Idempotência de [infra/lakekeeper/init.sh](../../../infra/lakekeeper/init.sh) (`HTTP 400 CreateWarehouseStorageProfileOverlap`):** ao reexecutar `docker compose up -d`, o `lakekeeper-init` falhou porque o Lakekeeper `v0.15.1` retorna `HTTP 400` (e não `409`) quando o `storage-profile` colide com o warehouse já criado — além de um `HTTP 500` transitório quando o `postgres` foi recriado enquanto o pool `sqlx` do Lakekeeper (`test_before_acquire: false`) mantinha conexões antigas. O script passou a consultar `GET /management/v1/info` (`bootstrapped`) e `GET /management/v1/warehouse` antes de enviar `POST`.
- **Convenções do Quarkus no Debezium `1.3.0.Final`:** inspecionando `/debezium/run.sh`, confirmou-se que o processo lê `/debezium/config/application.properties` (não `/debezium/conf/`) e expõe `/q/health` na porta interna `9000` (não `8080`). Volume e `healthcheck` no [docker-compose.yml](../../../docker-compose.yml) foram ajustados.
- **Remoção de `LAKEKEEPER__BASE_URI`:** fixar `LAKEKEEPER__BASE_URI=http://localhost:8181` fazia `/catalog/v1/config` devolver `localhost:8181` nas *overrides*, quebrando a conexão do Debezium dentro do container (`Connection refused`). Sem essa variável, o Lakekeeper infere o host dinamicamente pelo header HTTP `Host` (`lakekeeper:8181` na rede Docker e `localhost:8181` no host).
- **Iceberg `format-version=2`, `upsert=false`, `REPLICA IDENTITY FULL` e `decimal.handling.mode=double`:** fixar `format-version=2` mantém compatibilidade plena com DuckDB e PyIceberg (a versão `1.3.0.Final` usa v3 por padrão). `upsert=false` (append-only) transforma a `bronze` em log imutável completo de auditoria (base para `MERGE INTO` na Fase 4); `REPLICA IDENTITY FULL` + `delete.tombstone.handling.mode=rewrite` preserva todos os campos mesmo em `DELETE`; `decimal.handling.mode=double` evita serialização de `NUMERIC(12,2)` em bytes base64.
- **Offsets no próprio Iceberg (`IcebergOffsetBackingStore`):** o offset do WAL é persistido na tabela `bronze._debezium_offset_storage`, deixando o container do Debezium stateless.
- **Ordenação de snapshots por `timestamp_ms` e desempate CDC por `__lsn`:** `metadata.snapshots` não tem garantia de ordem cronológica (vem ordenado por `snapshot_id`), devendo sempre ser ordenado por `timestamp_ms` ou `sequence_number`; além disso, operações na mesma transação OLTP compartilham o mesmo `__source_ts_ms`, exigindo ordenação por `__lsn`.
- **Semente para a Fase 5 (*small files*):** cada onda gravou um `.parquet` de ~3,8 KB em `bronze.orders` e `bronze.customers`, reproduzindo de forma realista o acúmulo de *small files* tratado na Fase 5.

## Como reproduzir

1. Aplicar o schema OLTP e a publicação lógica no PostgreSQL em execução (idempotente) e validar privilégios da role `debezium`:
   ```bash
   docker exec -i lakehouse-postgres psql -v ON_ERROR_STOP=1 -U postgres -d oltp < infra/postgres/schema.sql
   docker exec lakehouse-postgres psql -U postgres -d oltp -c "\dRp+ dbz_publication" -c "SELECT table_schema, table_name, has_table_privilege('debezium', format('%I.%I', table_schema, table_name), 'SELECT') AS dbz_select FROM information_schema.tables WHERE table_schema = 'app';"
   ```
2. Garantir `DEBEZIUM_IMAGE=ghcr.io/memiiso/debezium-server-iceberg:1.3.0.Final` no `.env`, validar o Compose e subir os serviços:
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
4. Sincronizar dependências Python, gerar 3 ondas de eventos OLTP e validar o Time Travel:
   ```bash
   uv sync
   uv run python scripts/oltp_generator.py --batches 3 --interval 5
   sleep 5
   uv run python scripts/fase2_timetravel.py
   ```
5. Opcional — rodar o gerador em modo contínuo (`Ctrl+C` para interromper) e acompanhar RAM:
   ```bash
   uv run python scripts/oltp_generator.py --continuous --interval 5
   docker stats --no-stream --format "table {{.Name}}\t{{.MemUsage}}\t{{.MemPerc}}"
   ```

## Resultados esperados e onde visualizar

- **Containers e slot:** os quatro serviços permanentes (`postgres`, `silo`, `lakekeeper`, `debezium`) ficam `Up (healthy)` e `dbz_slot` aparece com `active = t` em `pg_replication_slots`.
- **Tabelas criadas:** após 3 ondas, o Debezium cria automaticamente `bronze.customers` (7 eventos em 3 snapshots) e `bronze.orders` (17 eventos em 3 snapshots), com commits de ~100 ms cada.
- **`scripts/fase2_timetravel.py`:**
  - `AT (VERSION => snapshot_1)`: retorna os 5 eventos iniciais (`__op = 'c'`), antes de qualquer `UPDATE` ou `DELETE`.
  - `AT (TIMESTAMP => ...)`: retorna o estado intermediário do snapshot 2 (`11` eventos: `c`, `u` e `d`).
  - Consulta atual: retorna todos os `17` eventos (`11` `c`, `4` `u`, `2` `d` com `__deleted = 'true'`).
  - Trilha CDC ordenada por `__lsn`: exibe a evolução completa de cada pedido (`pending -> paid -> shipped`) e exclusões na sequência exata do WAL.
- **Lakekeeper UI (`http://localhost:8181/ui`):** em `lakehouse -> bronze`, exibe `customers`, `orders` e `_debezium_offset_storage`.
- **Pigsty Silo Console (`http://localhost:9001`):** em `warehouse/<table_uuid>/`, exibe `metadata/` (um `*.gz.metadata.json` e `snap-*.avro` por micro-lote) e `data/` (`.parquet` por onda).
- **Debezium Server (headless):** monitoramento por logs, endpoints internos do Quarkus e lag do slot no PostgreSQL:
  ```bash
  docker logs -f lakehouse-debezium
  docker exec lakehouse-debezium curl -s http://localhost:9000/q/health
  docker exec lakehouse-debezium curl -s http://localhost:9000/q/metrics | grep -i debezium | head -n 30
  docker exec lakehouse-postgres psql -U postgres -d oltp -c "SELECT slot_name, active, pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)) AS wal_lag FROM pg_replication_slots;"
  ```

## Leituras relacionadas

- [Apache Iceberg: The Definitive Guide](../../leituras/apache-iceberg-the-definitive-guide.md) — Cap. 3 (updates/time travel), Cap. 11 (conceitos de streaming) e Cap. 14 (CDC).
- [Data Contracts](../../leituras/data-contracts.md) — Cap. 2 (pp. 34–45, *OLTP vs. OLAP*).
- [DuckDB in Action](../../leituras/duckdb-in-action.md) — Cap. 4 (4.5, 4.6) e Cap. 5 (5.3 JSON).
