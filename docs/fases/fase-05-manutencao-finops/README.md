# Fase 5 — Manutenção e FinOps

[Voltar ao índice principal](../../../README.md) | Fase anterior: [Fase 4 — Modelagem Medallion](../fase-04-modelagem-medallion/README.md) | Próxima fase: Concluída (ver [Arquitetura em Cloud](../../arquitetura-cloud.md))

## Resumo

Encerramento operacional do Lakehouse com rotinas automatizadas de **manutenção Iceberg e FinOps** — compactação de *small files*, consolidação de *positional deletes* Merge-on-Read, ordenação (*sorting*) de dados e expiração de snapshots antigos — implementadas 100% em **PyIceberg** (sem Spark/JVM) e agendadas para rodar 24/7 no `mimir` via **`systemd --user` timer** com custo zero de RAM ociosa.

> A compactação e a limpeza de *positional deletes* reduziram em até 83% o número de arquivos na `bronze` e deixaram o scan de `silver.orders` 6x mais rápido com metade das requisições `#GET` no S3 — rodando sob `systemd --user` com 0 MB de RAM ociosa e ~95 MB de pico em 545 ms de CPU.

## Sumário

- [O que foi construído](#o-que-foi-construído)
- [Como cada peça se conecta](#como-cada-peça-se-conecta)
- [Resultados medidos (Antes vs. Depois)](#resultados-medidos-antes-vs-depois)
- [Recursos e orçamento de RAM](#recursos-e-orçamento-de-ram)
- [Decisões e incidentes](#decisões-e-incidentes)
- [Como reproduzir](#como-reproduzir)
- [Resultados esperados e onde visualizar](#resultados-esperados-e-onde-visualizar)
- [Leituras relacionadas](#leituras-relacionadas)

## O que foi construído

- **Script de manutenção e auditoria ([scripts/fase5_maintenance.py](../../../scripts/fase5_maintenance.py)):**
  - **Auditoria via `table.inspect.entries()`:** coleta por tabela o total de snapshots, data files (`content == 0`), *delete files* ativos (`content != 0` com `sequence_number >= min(data_sequence_number)`) e tamanho físico em KB para as 5 tabelas de negócio (`bronze.customers`, `bronze.orders`, `silver.customers`, `silver.orders`, `gold.daily_revenue`), preservando `bronze._debezium_offset_storage` intocada.
  - **Compactação e ordenação idempotentes:** executa `table.scan().to_arrow()` (aplicando *positional deletes* pendentes), ordena pelas chaves analíticas (`__lsn` na `bronze`; `customer_id`, `(order_date, order_id)` na `silver`; `order_date` na `gold`) e grava com `table.overwrite()` somente quando há *delete files* ativos ou mais de um arquivo pequeno na mesma partição (`< --target-mb`, padrão `64 MB`).
  - **Expiração de snapshots (`table.maintenance.expire_snapshots()`):** mantém sempre as referências protegidas (`main`/tags/branches) e os últimos `--retain-last` snapshots cronológicos (padrão `2`), expirando o restante (inclusive snapshots descartados pelo rollback da Fase 3).
  - **Modos de execução:** `--dry-run` (simulação segura sem alterar tabelas) e `--benchmark` (`EXPLAIN ANALYZE` no DuckDB sobre `silver.orders` na partição `2026-12-16` para medição objetiva de FinOps/latência).
- **Infraestrutura de agendamento (`infra/systemd/`):**
  - [infra/systemd/lakehouse-maintenance.service](../../../infra/systemd/lakehouse-maintenance.service): unit `Type=oneshot` executando `uv run python scripts/fase5_maintenance.py --retain-last 2 --target-mb 64` no diretório do projeto com caminho explícito de `PATH` e `ExecStart`.
  - [infra/systemd/lakehouse-maintenance.timer](../../../infra/systemd/lakehouse-maintenance.timer): agendamento diário às `03:00` (`OnCalendar=*-*-* 03:00:00`) com jitter de até 5 minutos (`RandomizedDelaySec=300`) e execução atrasada garantida após reboot (`Persistent=true`).
  - Instalação via symlinks idempotentes em `~/.config/systemd/user/` combinada com `loginctl enable-linger "$USER"` para operação contínua mesmo sem sessão SSH ativa.

## Como cada peça se conecta

| Componente | Execução | Papel na Arquitetura (Fase 5) |
| :--- | :--- | :--- |
| [lakehouse-maintenance.timer](../../../infra/systemd/lakehouse-maintenance.timer) | `systemd --user` (daemon do SO) | Dispara o serviço diariamente às `03:00` (com `Persistent=true` e jitter). |
| [lakehouse-maintenance.service](../../../infra/systemd/lakehouse-maintenance.service) | `systemd --user` (`oneshot`) | Aciona o [scripts/fase5_maintenance.py](../../../scripts/fase5_maintenance.py) via `uv` e registra saída no `journald`. |
| [scripts/fase5_maintenance.py](../../../scripts/fase5_maintenance.py) | Processo efêmero (`uv`) | Audita metadados via PyIceberg, compacta/ordena `.parquet` e expira snapshots no Lakekeeper. |
| Lakekeeper + Pigsty Silo | Containers ativos | Recebem commits atômicos de `overwrite` e `remove-snapshots`, reduzindo arquivos lidos e `#GET`. |

## Resultados medidos (Antes vs. Depois)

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

## Recursos e orçamento de RAM

- **Containers permanentes:** inalterados (`2048M` de teto total entre Postgres, Silo, Lakekeeper e Debezium).
- **Orquestração (`systemd --user`):** **0 MB de RAM ociosa** entre execuções; cada execução registrada pelo `systemd` consumiu apenas **`545ms` de CPU e `94,8M` de pico de memória**.

## Decisões e incidentes

- **`table.maintenance` como `@property` no PyIceberg `0.12.0`:** a API de expiração é acessada como propriedade (`table.maintenance.expire_snapshots().by_ids(ids).commit()`), não como método (`table.maintenance()`).
- **Distinção entre *delete files* ativos e obsoletos por `sequence_number` (Iceberg v2):** o `table.overwrite()` do PyIceberg remove manifestos de dados antigos (`content=0`) e escreve novos data files com `sequence_number` maior, mas mantém entradas antigas de *delete files* (`content=1`) no manifesto. Pela especificação Iceberg v2, um *delete file* com `sequence_number = D` só afeta data files com `sequence_number <= D` — por isso o DuckDB os ignora na leitura, mas `table.inspect.files()` ainda os lista. Trocar a auditoria para `table.inspect.entries()` e filtrar `sequence_number >= min(data_sequence_number)` tornou a detecção precisa e o script **100% idempotente** nas 5 tabelas (`compaction: skip` na 2ª execução).
- **`systemd --user` + `linger` em vez de Airflow/Dagster/cron:** mantém o laboratório dentro do orçamento de 2,5–3 GB sem adicionar serviços em background, oferece logs estruturados nativos no `journald`, métricas automáticas de CPU/pico de RAM por execução, `Persistent=true` e instalação sem `root`.
- **Tabela de offsets do Debezium preservada:** `bronze._debezium_offset_storage` fica deliberadamente fora da lista `TABLES` para não interferir no controle de LSN gerenciado pelo conector CDC.

## Como reproduzir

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
   systemctl --user list-timers lakehouse-maintenance.timer
   systemctl --user start lakehouse-maintenance.service
   systemctl --user status lakehouse-maintenance.timer lakehouse-maintenance.service
   journalctl --user -u lakehouse-maintenance.service -n 30 --no-pager
   systemctl --user disable --now lakehouse-maintenance.timer
   ```

## Resultados esperados e onde visualizar

- **1ª execução:** redução de *small files* na `bronze` (`-73%` a `-77%`), eliminação de *delete files* ativos na `silver`/`gold`, queda de `#GET` (`8 -> 4`) e `Total Files Read` (`2 -> 1`) em `silver.orders / 2026-12-16` e retenção de apenas `2` snapshots por tabela.
- **2ª execução:** todas as 5 tabelas retornam `delete_files=0`, `compaction: skip (already optimal)` e `expiration: skip`.
- **Validações pós-manutenção:** Soda Core `18/18 [PASS]` (`exit_code=0`) e `dbt test` `15/15 PASS`.
- **Logs (`journalctl`):** `journalctl --user -u lakehouse-maintenance.service -n 30 --no-pager` mostra `Finished lakehouse-maintenance.service` com `~545ms` de CPU e `~95M` de pico de RAM.
- **Lakekeeper UI (`http://localhost:8181/ui`):** cada tabela nos namespaces `bronze`, `silver` e `gold` exibe histórico enxuto com apenas os `2` snapshots mais recentes.
- **Pigsty Silo Console (`http://localhost:9001`):** em `warehouse/<table_uuid>/data/`, arquivos consolidados por partição (`1` `.parquet` por partição `order_date` na `silver`/`gold` e `1` `.parquet` consolidado na `bronze`).

## Leituras relacionadas

- [Apache Iceberg: The Definitive Guide](../../leituras/apache-iceberg-the-definitive-guide.md) — Cap. 4 (compactação) e Cap. 10 (tabelas de metadados).
- [DuckDB in Action](../../leituras/duckdb-in-action.md) — Cap. 10 (10.2 `EXPLAIN ANALYZE` e 10.4 Parquet em S3).
