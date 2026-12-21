# Fase 3 — Data Contracts e Injeção de Caos

[Voltar ao índice principal](../../../README.md) | Fase anterior: [Fase 2 — Ingestão CDC Contínua](../fase-02-ingestao-cdc/README.md) | Próxima fase: [Fase 4 — Modelagem Medallion](../fase-04-modelagem-medallion/README.md)

## Resumo

Implementação de governança orientada a **Data Contracts** na fronteira entre o OLTP e a camada `bronze` usando **Soda Core** (`soda-core-duckdb`) sobre **DuckDB** e **Lakekeeper**, sem introduzir novos containers nem JVM. A fase comprova na prática a diferença entre **evolução segura de schema** (*backward-compatible* via *Field IDs* do Apache Iceberg) e **quebra de contrato** (semântica e estrutural), culminando na auditoria histórica via **Time Travel** e na recuperação instantânea com **Snapshot Rollback** atômico no Iceberg.

> Combinar Soda Core como *quality gate* na entrada da `bronze` com *Field IDs* e *Snapshot Rollback* do Iceberg separa claramente evolução retrocompatível de corrupção de dados — e exige atenção à ordem do rollback com CDC ativo (limpar o OLTP e deixar o Debezium avançar o LSN antes de reverter o snapshot).

## Sumário

- [O papel do Soda Core (e diferença para o dbt)](#o-papel-do-soda-core-e-diferença-para-o-dbt)
- [O que foi construído](#o-que-foi-construído)
- [Como cada peça se conecta](#como-cada-peça-se-conecta)
- [Recursos e orçamento de RAM](#recursos-e-orçamento-de-ram)
- [Decisões e incidentes](#decisões-e-incidentes)
- [Como reproduzir](#como-reproduzir)
- [Resultados esperados e onde visualizar](#resultados-esperados-e-onde-visualizar)
- [Leituras relacionadas](#leituras-relacionadas)

## O papel do Soda Core (e diferença para o dbt)

- **Soda Core como compilador de regras (SQL pushdown):** o Soda não carrega dados em memória no Python nem transforma tabelas. Ele lê contratos declarativos em **SodaCL** ([contracts/bronze.yml](../../../contracts/bronze.yml)), compila múltiplos checks da mesma tabela em uma única consulta SQL otimizada e empurra a execução para o DuckDB, devolvendo relatório estruturado e código de saída (`0` = aprovado, `2` = violação de contrato, `3` = erro de execução/schema).
- **Soda Core vs. dbt na arquitetura Medallion:**
  - **Soda Core (Fase 3):** atua como *quality gate* na entrada (`bronze`), desacoplado do código de transformação, validando o acordo entre produtor e consumidor (colunas obrigatórias, tipos, domínios de negócio e formatos) antes de consumir computação nas camadas seguintes.
  - **dbt (Fase 4):** atua na transformação (`bronze -> silver -> gold` com `MERGE INTO`), e seus testes (`unique`, `not_null`, `relationships`) garantem que a própria lógica SQL de modelagem não introduziu bugs.

## O que foi construído

- **Contrato de dados ([contracts/bronze.yml](../../../contracts/bronze.yml)):** define 18 checks em SodaCL cobrindo `bronze_orders` (10 checks) e `bronze_customers` (8 checks):
  - **Contrato estrutural (`schema`):** exige colunas obrigatórias (`when required column missing`) e tipos exatos no DuckDB (`when wrong column type`: `BIGINT`, `VARCHAR`, `DOUBLE`), permitindo adição retrocompatível de novas colunas opcionais.
  - **Completude:** `missing_count = 0` nas chaves e atributos essenciais (`order_id`, `customer_id`, `status`, `amount`, `name`, `email`).
  - **Domínio e semântica:** `row_count > 0`, `min(amount) > 0`, `status` em `[pending, paid, shipped, delivered, cancelled]`, `currency` em `[BRL]`, `tier` em `[standard, silver, gold]`, regex de e-mail e `__op` em `[r, c, u, d]`.
- **Runner de validação ([scripts/fase3_contracts.py](../../../scripts/fase3_contracts.py)):** conecta o DuckDB em memória ao Lakekeeper (`ATTACH ... TYPE iceberg`), cria views leves (`bronze_orders` e `bronze_customers`) sem cópia física de dados, passa a conexão ao Soda (`scan.add_duckdb_connection(con)`), imprime o resultado por check e propaga o `exit_code` real. Suporta `--orders-snapshot <id>` (validação de contrato sobre snapshots históricos via Time Travel) e `--verbose`.

## Como cada peça se conecta

| Componente | Execução | Papel na Arquitetura (Fase 3) |
| :--- | :--- | :--- |
| [contracts/bronze.yml](../../../contracts/bronze.yml) | Arquivo local (SodaCL) | Especificação declarativa das cláusulas estruturais e semânticas do contrato. |
| [scripts/fase3_contracts.py](../../../scripts/fase3_contracts.py) | Processo local (`uv`) | Orquestra DuckDB + Soda Core e expõe `exit_code` (`0`/`2`/`3`) como *quality gate*. |
| DuckDB (`:memory:`) | Processo local | Cria views sobre `lk.bronze.*` (atual ou `AT (VERSION => ...)`) e executa o SQL gerado pelo Soda. |
| Lakekeeper + Pigsty Silo | Containers ativos | Entregam metadados/snapshots (inclusive rollback via PyIceberg) e arquivos `.parquet` sob demanda. |

O fluxo de governança e recuperação funciona em quatro etapas:

1. **Baseline verde:** o Soda traduz os 18 checks em queries agregadas sobre `bronze_orders` e `bronze_customers` -> `18/18 [PASS]` (`exit_code=0`).
2. **Evolução segura (`ALTER TABLE app.orders ADD COLUMN payment_method VARCHAR(20)`):** novos eventos chegam pelo Debezium (`allow-field-addition=true`), o Iceberg registra um novo *Field ID* em `metadata.json` sem reescrever arquivos `.parquet` antigos (linhas antigas projetam `NULL`, novas retornam `'pix'`/`'card'`) e o contrato permanece `18/18 [PASS]`.
3. **Injeção de caos (quebra controlada):**
   - **Quebra semântica (via CDC real):** um pedido com `status = 'BROKEN_STATUS'`, `amount = -99.90` e `currency = 'USD'` entra na `bronze` e é imediatamente barrado pelo Soda (`exit_code=2`, 3 `[FAIL]`), enquanto `--orders-snapshot <id_limpo>` comprova que o snapshot anterior permanece `18/18 [PASS]`.
   - **Quebra estrutural:** remover coluna obrigatória (`currency`) ou alterar tipo (`amount` para `VARCHAR`) interrompe a validação imediatamente (`Binder Error` / falha de schema, `exit_code != 0`).
4. **Recuperação atômica (Snapshot Rollback):** remove-se o registro tóxico do OLTP, aguarda-se o Debezium avançar o LSN no `_debezium_offset_storage` e executa-se `manage_snapshots().rollback_to_snapshot(<id_limpo>).commit()` via PyIceberg, restaurando `bronze.orders` instantaneamente para o estado limpo (`18/18 [PASS]`, `exit_code=0`).

## Recursos e orçamento de RAM

- **Novas dependências Python (`uv`, grupo `soda` em [pyproject.toml](../../../pyproject.toml)):** `soda-core-duckdb` (`3.3.20`, instalando `soda-core==3.3.20` e `ruamel-yaml==0.17.40`) e `setuptools`.
- **Orçamento de RAM:** inalterado (`2048M` de teto permanente nos 4 containers das Fases 1 e 2; o Soda Core roda sob demanda no host local com custo permanente zero).

## Decisões e incidentes

- **`ModuleNotFoundError: No module named 'distutils'` no Python 3.12:** o `soda-core==3.3.20` importa `distutils.util.strtobool` em `soda_telemetry.py`, módulo removido da biblioteca padrão a partir do Python 3.12. Adicionar `setuptools` restaurou a compatibilidade sem alterar o Python (`3.12`) nem o DuckDB (`2.0.1`).
- **Ausência de `duplicate_count(order_id) = 0` na `bronze`:** decisão intencional de modelagem — como a camada `bronze` é um log CDC *append-only*, o mesmo `order_id` aparece múltiplas vezes (`c`, `u`, `d`). A unicidade por chave primária pertence à camada `silver` (após `MERGE INTO` na Fase 4).
- **Schema sem `when forbidden column present`:** manter apenas `when required column missing` e `when wrong column type` formaliza a permissão para evoluções *backward-compatible* (adição de colunas opcionais) enquanto bloqueia remoções ou mudanças de tipo incompatíveis.
- **Ordem correta no rollback com CDC ativo:** antes de executar `rollback_to_snapshot` no Iceberg, é necessário deletar a linha tóxica no Postgres e aguardar o Debezium confirmar o novo LSN em `bronze._debezium_offset_storage`; assim o conector não reprocessa os eventos descartados. Os `.parquet` dos snapshots descartados permanecem no Silo até a expiração de snapshots na Fase 5.
- **Validação de YAML sem `pyyaml`:** o Soda Core empacota `ruamel.yaml`, permitindo validar a sintaxe de [contracts/bronze.yml](../../../contracts/bronze.yml) sem adicionar dependência extra.

## Como reproduzir

1. Validar a sintaxe do contrato YAML e rodar o baseline verde (a partir da raiz do projeto):
   ```bash
   uv run --group soda python -c "from ruamel.yaml import YAML; YAML().load(open('contracts/bronze.yml')); print('YAML OK')"
   uv run --group soda python scripts/fase3_contracts.py
   ```
2. Testar **evolução segura de schema** no OLTP, verificar `NULL` nos registros antigos e revalidar o contrato:
   ```bash
   docker exec lakehouse-postgres psql -v ON_ERROR_STOP=1 -U postgres -d oltp -c "ALTER TABLE app.orders ADD COLUMN IF NOT EXISTS payment_method VARCHAR(20);"
   docker exec lakehouse-postgres psql -v ON_ERROR_STOP=1 -U postgres -d oltp -c "INSERT INTO app.orders (customer_id, status, amount, payment_method) VALUES (1, 'pending', 199.90, 'pix'), (2, 'paid', 350.00, 'card');"
   sleep 5
   uv run python scripts/fase2_timetravel.py
   uv run --group soda python scripts/fase3_contracts.py
   ```
3. Testar **injeção de caos (quebra semântica)** e comprovar o snapshot limpo anterior via Time Travel (substituindo `<SNAPSHOT_LIMPO>` pelo último `snapshot_id` do passo 2):
   ```bash
   docker exec lakehouse-postgres psql -v ON_ERROR_STOP=1 -U postgres -d oltp -c "INSERT INTO app.orders (customer_id, status, amount, currency, payment_method) VALUES (1, 'BROKEN_STATUS', -99.90, 'USD', 'pix');"
   sleep 5
   uv run --group soda python scripts/fase3_contracts.py
   uv run --group soda python scripts/fase3_contracts.py --orders-snapshot <SNAPSHOT_LIMPO>
   ```
4. Restaurar o OLTP e executar o **rollback atômico** de `bronze.orders` no Iceberg:
   ```bash
   docker exec lakehouse-postgres psql -v ON_ERROR_STOP=1 -U postgres -d oltp -c "DELETE FROM app.orders WHERE status = 'BROKEN_STATUS';"
   sleep 5
   uv run python -c "import sys; (sys.path.insert(0,'scripts'), (t := __import__('fase2_timetravel').get_catalog().load_table('bronze.orders')), t.manage_snapshots().rollback_to_snapshot(<SNAPSHOT_LIMPO>).commit(), t.refresh(), print('Rollback OK:', t.current_snapshot().snapshot_id))"
   uv run --group soda python scripts/fase3_contracts.py
   ```

## Resultados esperados e onde visualizar

- **Baseline e evolução segura:** `18/18 [PASS]` (`exit_code=0`), `row_count` subindo de `17` para `19`, `payment_method` como `string` no schema Iceberg e linhas antigas projetando `NULL` sem reescrita dos `.parquet` anteriores.
- **Injeção de caos (estado atual):** `exit_code=2` com 3 `[FAIL]` em `bronze_orders` (`invalid_count(status) = 1`, `min(amount) = -99.9`, `invalid_count(currency) = 1`) enquanto o contrato estrutural permanece `[PASS]`.
- **Time Travel sobre o contrato (`--orders-snapshot <SNAPSHOT_LIMPO>`):** `18/18 [PASS]` (`exit_code=0`, `row_count=19`).
- **Pós-rollback:** `Rollback OK: <SNAPSHOT_LIMPO>` e `scripts/fase3_contracts.py` novamente em `18/18 [PASS]` (`exit_code=0`).
- **Lakekeeper UI (`http://localhost:8181/ui`):** em `lakehouse -> bronze -> orders`, exibe o schema evoluído com `payment_method` e os snapshots da evolução, do caos e do rollback.
- **Pigsty Silo Console (`http://localhost:9001`):** em `warehouse/<table_uuid>/metadata/`, cada etapa gera um `*.gz.metadata.json` imutável (inclusive o commit de rollback restaurando `current-snapshot-id`).

## Leituras relacionadas

- [Data Contracts](../../leituras/data-contracts.md) — Cap. 3 (pp. 63–69), Cap. 4 (pp. 90–97, 102–105) e Caps. 5, 6 e 7 inteiros.
- [Apache Iceberg: The Definitive Guide](../../leituras/apache-iceberg-the-definitive-guide.md) — Cap. 10 (qualidade e versionamento) e Cap. 12 (opcional).
- [DuckDB in Action](../../leituras/duckdb-in-action.md) — Cap. 3 (3.5) e Cap. 6 (6.5 Arrow + PyIceberg).
