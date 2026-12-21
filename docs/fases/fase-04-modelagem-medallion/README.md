# Fase 4 — Modelagem Medallion (`dbt-duckdb` + `MERGE INTO` + *Partition Pruning*)

[Voltar ao índice principal](../../../README.md) | Fase anterior: [Fase 3 — Data Contracts e Injeção de Caos](../fase-03-data-contracts/README.md) | Próxima fase: [Fase 5 — Manutenção e FinOps](../fase-05-manutencao-finops/README.md)

## Resumo

Implementação das camadas analíticas **`silver`** e **`gold`** da arquitetura Medallion usando **`dbt-duckdb`** (`1.12.0`) sobre **DuckDB `2.0.1`** conectado diretamente ao catálogo REST do **Lakekeeper** e ao **Pigsty Silo**, sem arquivo `.duckdb` local persistente e sem Spark. A `silver` deduplica o log CDC *append-only* da `bronze` usando `QUALIFY` ordenado por `__lsn` e aplica cargas incrementais via **`MERGE INTO`** nativo no Iceberg (Merge-on-Read com *positional deletes*); a `gold` consolida métricas diárias de negócio com `FILTER (WHERE ...)` e `GROUP BY ALL`; e [scripts/fase4_explain.py](../../../scripts/fase4_explain.py) comprova *partition pruning* e *projection pushdown* via `EXPLAIN` / `EXPLAIN ANALYZE`.

> Rodar `dbt-duckdb` inteiramente em memória conectado ao Lakekeeper entregou `MERGE INTO` incremental, particionamento nativo Iceberg e 15 testes de modelagem em menos de 1 segundo — além de gerar *positional deletes* reais em `silver.orders` que alimentam diretamente a compactação da Fase 5.

## Sumário

- [O que foi construído](#o-que-foi-construído)
- [Como cada peça se conecta](#como-cada-peça-se-conecta)
- [Recursos e orçamento de RAM](#recursos-e-orçamento-de-ram)
- [Decisões e incidentes](#decisões-e-incidentes)
- [Como reproduzir](#como-reproduzir)
- [Resultados esperados e onde visualizar](#resultados-esperados-e-onde-visualizar)
- [Leituras relacionadas](#leituras-relacionadas)

## O que foi construído

- **Isolamento de dependências com `uv` ([pyproject.toml](../../../pyproject.toml)):** separação de `soda` (`soda-core-duckdb`, `setuptools`) e `dbt` (`dbt-core>=1.9.0`, `dbt-duckdb>=1.12.0`) em `[dependency-groups]` declarados mutuamente exclusivos em `[tool.uv] conflicts`, mantendo ambos resolvidos no mesmo `uv.lock`.
- **Configuração do projeto dbt (`transform/`):**
  - [transform/dbt_project.yml](../../../transform/dbt_project.yml): mapeia `models/silver` para `+schema: silver` e `models/gold` para `+schema: gold`.
  - [transform/profiles.yml](../../../transform/profiles.yml): DuckDB `:memory:` com `database: lk`, secret S3 apontando para `silo:9000` (derivado de `S3_ENDPOINT` via filtro Jinja `replace`), `attach` do catálogo Iceberg REST do Lakekeeper (`authorization_type: none`) e `capabilities` explícitas para Iceberg (`supports_rename: false`, `supports_drop_cascade: false`, `native_partitioned_by: true`).
  - [transform/macros/generate_schema_name.sql](../../../transform/macros/generate_schema_name.sql): preserva exatamente `silver` e `gold` como namespaces no Lakekeeper (evitando `silver_gold`).
  - [transform/models/bronze/sources.yml](../../../transform/models/bronze/sources.yml): declara `source('bronze', 'customers')` e `source('bronze', 'orders')` apontando para `lk.bronze.*`.
- **Camada `silver` (`transform/models/silver/`):**
  - [customers.sql](../../../transform/models/silver/customers.sql) (`lk.silver.customers`): incremental (`merge`, `unique_key='customer_id'`), deduplicação por `QUALIFY row_number() OVER (PARTITION BY customer_id ORDER BY __lsn DESC) = 1`, watermark incremental `WHERE __lsn > max(last_lsn)` e flag `is_deleted`.
  - [orders.sql](../../../transform/models/silver/orders.sql) (`lk.silver.orders`): mesma mecânica incremental + `partition_by='order_date'` (`CAST(created_at AS DATE)`) e normalização de `coalesce(payment_method, 'unknown')` cobrindo a evolução de schema da Fase 3.
  - [schema.yml](../../../transform/models/silver/schema.yml): 11 testes de modelagem (`unique`, `not_null`, `relationships` de `orders.customer_id -> customers.customer_id`, `accepted_values`).
- **Camada `gold` (`transform/models/gold/`):**
  - [daily_revenue.sql](../../../transform/models/gold/daily_revenue.sql) (`lk.gold.daily_revenue`): incremental (`merge`, chave composta `['order_date', 'customer_tier']`, `partition_by='order_date'`), cruzando `silver.orders` ativos (`WHERE NOT o.is_deleted`) com `silver.customers`, calculando `orders_count`, `confirmed_orders`, `pix_orders`, `card_orders`, `gross_revenue` e `avg_ticket` via `FILTER (WHERE ...)` e `GROUP BY ALL`.
  - [schema.yml](../../../transform/models/gold/schema.yml): 4 testes `not_null` nos campos principais da visão executiva.
- **Inspeção física e plano de execução ([scripts/fase4_explain.py](../../../scripts/fase4_explain.py)):** lista o `partition_spec` e os arquivos `.parquet` (data files `content: 0` e positional delete files `content: 1`) de `silver.orders` via PyIceberg, imprime o `MERGE INTO` compilado pelo dbt, exibe `gold.daily_revenue` e executa `EXPLAIN` e `EXPLAIN ANALYZE` filtrando uma única partição `order_date`.

## Como cada peça se conecta

| Componente | Execução | Papel na Arquitetura (Fase 4) |
| :--- | :--- | :--- |
| Soda Core (`--group soda`) | Processo local (`uv`) | *Quality gate* na fronteira da `bronze` antes da transformação rodar. |
| `dbt-duckdb` (`--group dbt`) | Processo local (`uv`) | Compila SQL modular (`QUALIFY`, `MERGE INTO`, `FILTER`), gerencia o DAG `silver -> gold` e executa `dbt test`. |
| DuckDB `2.0.1` (`:memory:`) | Embutido no `dbt-duckdb` | Executa `CREATE TABLE ... PARTITIONED BY`, `MERGE INTO` (Merge-on-Read) e consultas vetorizadas com *partition pruning*. |
| Lakekeeper + Pigsty Silo | Containers ativos | Criam os namespaces `silver` e `gold`, versionam cada `MERGE INTO` como novo snapshot Iceberg e gravam data/delete files particionados por `order_date`. |

O pipeline Medallion ponta a ponta executa em quatro etapas encadeadas:

1. **Captura contínua (OLTP -> `bronze`):** [scripts/oltp_generator.py](../../../scripts/oltp_generator.py) gera `INSERT`/`UPDATE`/`DELETE` no Postgres; o Debezium grava eventos imutáveis na `bronze`.
2. **Quality Gate (`bronze`):** [scripts/fase3_contracts.py](../../../scripts/fase3_contracts.py) (`--group soda`) valida o contrato antes de liberar a transformação.
3. **Transformação incremental (`bronze -> silver -> gold`):** `dbt build` (`--group dbt`) lê apenas eventos acima do último `__lsn`, deduplica com `QUALIFY`, aplica `MERGE INTO ... UPDATE BY NAME / INSERT BY NAME` em `lk.silver.*` (gerando *positional deletes* para linhas atualizadas), executa os 11 testes da `silver`, atualiza `lk.gold.daily_revenue` e executa os 4 testes da `gold`.
4. **Leitura otimizada (`EXPLAIN ANALYZE`):** consultas filtradas por `order_date` consultam os metadados do Iceberg no Lakekeeper e baixam exclusivamente o `.parquet` da partição correspondente no Silo, lendo apenas as colunas projetadas.

## Recursos e orçamento de RAM

- **Novas dependências Python (`uv`, grupo `dbt`):** `dbt-core` (`1.12.8`, com `dbt-adapters==1.25.0` e `protobuf==6.33.6`) e `dbt-duckdb` (`1.12.0`).
- **Orçamento de RAM:** inalterado (`2048M` de teto permanente nos 4 containers das Fases 1 e 2; o `dbt-duckdb` executa sob demanda em memória no host em menos de 1 segundo).

## Decisões e incidentes

- **Conflito transitivo entre `soda-core` e `dbt-duckdb` (`Capability.MicrobatchConcurrency`):** `soda-core==3.3.20` trava `protobuf==4.25.9` (`<5`), forçando o `uv` a rebaixar `dbt-core` para `1.8.8` e `dbt-adapters` para `1.7.0`, quebrando o `dbt-duckdb 1.12.0` com `AttributeError: type object 'Capability' has no attribute 'MicrobatchConcurrency'`. Isolar `soda` e `dbt` em `[dependency-groups]` com `[tool.uv] conflicts` em [pyproject.toml](../../../pyproject.toml) permitiu `protobuf 4.25.9` no grupo `soda` e `protobuf 6.33.6` + `dbt-core 1.12.8` no grupo `dbt` dentro do mesmo `uv.lock`.
- **`capabilities` explícitas no [transform/profiles.yml](../../../transform/profiles.yml):** catálogos Iceberg REST não suportam `DROP ... CASCADE` nem `RENAME TABLE` em rebuilds e exigem declaração de `native_partitioned_by: true` para que o `dbt-duckdb 1.12.0` emita `CREATE TABLE ... PARTITIONED BY (order_date)` nativamente.
- **Grão estável na `gold` com `FILTER (WHERE ...)`:** agrupar `gold.daily_revenue` por `(order_date, customer_tier)` usando agregações condicionais `count(*) FILTER (WHERE ...)` evita linhas obsoletas em `MERGE INTO` quando um pedido muda de `status` (ex.: `pending -> paid`), ao contrário de incluir `status` na chave composta.
- **Soft-delete na `silver` vs. filtro na `gold`:** manter pedidos deletados em `silver.orders` com `is_deleted = true` preserva rastreabilidade e integridade referencial; `gold.daily_revenue` aplica `WHERE NOT o.is_deleted` para refletir apenas receita ativa.
- **Merge-on-Read (*positional deletes*) observável na `silver`:** ao atualizar pedidos antigos da partição `2026-12-16`, o `MERGE INTO` do DuckDB gravou um novo arquivo de dados com as 2 linhas atualizadas e um arquivo `*-deletes.parquet` (`content: 1`) invalidando as posições antigas sem reescrever o arquivo original de 11 linhas — gerando material concreto para a compactação da Fase 5.
- **Carregamento de `.env` sem `export` manual:** o `dbt` não lê `.env` nativamente; usar `uv run --env-file .env --group dbt ...` injeta as credenciais diretamente no processo.

## Como reproduzir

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

## Resultados esperados e onde visualizar

- **`dbt debug`:** `Connection test: [OK connection ok]` e `All checks passed!`.
- **`dbt build`:** `PASS=18 WARN=0 ERROR=0` em menos de 1 segundo (3 modelos incrementais — `silver.customers`, `silver.orders`, `gold.daily_revenue` — e 15 testes de dados incluindo `unique` e `relationships`). Em reexecuções sem novos eventos no WAL, `silver` retorna `OK 0` (idempotente).
- **[scripts/fase4_explain.py](../../../scripts/fase4_explain.py):**
  - `silver.orders` com `partition_spec: [1000: order_date: identity(7)]`, partições físicas distintas no Silo (`2026-12-16`, `2026-12-18`, `2026-12-19`) e arquivo de *positional delete* (`"content": 1`, `*-deletes.parquet`) gerado pelo `MERGE INTO` em `2026-12-16`.
  - SQL compilado mostrando `MERGE INTO "lk"."silver"."orders" ... WHEN MATCHED THEN UPDATE BY NAME WHEN NOT MATCHED THEN INSERT BY NAME`.
  - `EXPLAIN ANALYZE` filtrando `WHERE order_date = DATE '2026-12-19'` comprovando **`Total Files Read: 1`** (de 5 arquivos totais), **`#GET: 1`**, **`Projections: order_id, status, amount`** (*projection pushdown*), **`Data Read: 1.6 kB`** e **`Total Time: ~0.0027s`** — pulando completamente as partições anteriores (incluindo o delete file de `2026-12-16`).
- **Lakekeeper UI (`http://localhost:8181/ui`):** além de `bronze`, exibe os namespaces **`silver`** (`customers`, `orders`) e **`gold`** (`daily_revenue`), com snapshots, schemas e especificações de partição.
- **Pigsty Silo Console (`http://localhost:9001`):** nas pastas `<table_uuid>/data/` de `silver.orders` e `gold.daily_revenue`, exibe os diretórios particionados `order_date=YYYY-MM-DD/` com data files e `*-deletes.parquet`.

## Leituras relacionadas

- [DuckDB in Action](../../leituras/duckdb-in-action.md) — Cap. 3 (p. 35, *Merging*), Cap. 8 (8.1 e 8.3 `dbt`) e Cap. 10 (10.2 `EXPLAIN`).
- [Apache Iceberg: The Definitive Guide](../../leituras/apache-iceberg-the-definitive-guide.md) — Cap. 4 (ordenação e layout de tabelas).
