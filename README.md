# DataOps: Lakehouse Local com CDC, Iceberg e Data Contracts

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
| Governança e manutenção | Soda Core + PyIceberg + `systemd --user` |
| Ambiente Python | `uv` (Python 3.12) |

## Livros Âncoras

- **Principal:** [*Apache Iceberg: The Definitive Guide* (O'Reilly, 2024)](docs/leituras/apache-iceberg-the-definitive-guide.md)
- **Apoio:** [*Data Contracts* (O'Reilly, 2025)](docs/leituras/data-contracts.md)
- **Apoio:** [*DuckDB in Action* (Manning, 2024)](docs/leituras/duckdb-in-action.md)

## Fases do Laboratório

| Fase | Status | Resumo |
| :--- | :--- | :--- |
| [Fase 1 — Fundação](docs/fases/fase-01-fundacao/README.md) | Concluída | Postgres, Pigsty Silo e Lakekeeper com limites de RAM, primeira tabela Iceberg e inspeção de `metadata.json` e manifests. |
| [Fase 2 — Ingestão CDC Contínua](docs/fases/fase-02-ingestao-cdc/README.md) | Concluída | Gerador OLTP, Debezium Server gravando na `bronze` via WAL e consultas de Time Travel por versão e timestamp. |
| [Fase 3 — Data Contracts e Injeção de Caos](docs/fases/fase-03-data-contracts/README.md) | Concluída | Validação declarativa com Soda Core, evolução segura de schema vs. quebra de contrato e recuperação com Snapshot Rollback. |
| [Fase 4 — Modelagem Medallion](docs/fases/fase-04-modelagem-medallion/README.md) | Concluída | Camadas `silver` e `gold` em `dbt-duckdb` com `MERGE INTO` incremental, 15 testes e prova de *partition pruning* com `EXPLAIN`. |
| [Fase 5 — Manutenção e FinOps](docs/fases/fase-05-manutencao-finops/README.md) | Concluída | Compactação de *small files*, limpeza de *positional deletes*, expiração de snapshots via PyIceberg e agendamento em `systemd --user`. |

## Documentação Complementar

- [Implementação em Cloud](docs/arquitetura-cloud.md) — mapa de equivalência por camada e estratégias arquiteturais para GCP, AWS e Databricks.

## Operação do Laboratório

### Subir o laboratório
```bash
make up
make ps
```

Se quiser reativar a manutenção automática diária via `systemd --user`:
```bash
systemctl --user enable --now lakehouse-maintenance.timer
systemctl --user list-timers lakehouse-maintenance.timer
```

### Executar uma rodada ponta a ponta do pipeline
```bash
make pipeline
```

### Encerrar preservando dados
Desative primeiro o timer do `systemd` (evitando execuções falhas às `03:00` com a stack parada) e depois desça os containers sem `-v` para preservar os volumes (`pg_data`, `silo_data` e `debezium_data`):
```bash
systemctl --user disable --now lakehouse-maintenance.timer
systemctl --user list-timers lakehouse-maintenance.timer
make down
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

## Próximos Passos (Iteração 2)

1. **Write-Audit-Publish (WAP) com Branches Iceberg:** gravar cargas em branch isolada, rodar Soda + `dbt test` e promover com `fast_forward_branch` para `main`.
2. **Quarentena de dados e contratos na `silver`/`gold`:** desviar registros inválidos para `quarantine.orders` sem interromper registros válidos.
3. **SCD Type 2 + `ASOF JOIN`:** manter histórico de `tier` em `silver.customers` e associar pedidos ao `tier` vigente no instante da compra.
4. **Orquestração baseada em Assets:** substituir a cadeia manual (`Soda -> dbt -> manutenção`) por um fluxo unificado ou Dagster.
5. **FinOps em escala (100k–1M linhas):** limpeza física de *orphan files* no Silo e benchmark de compactação e *sorting* em maior volume.
6. **Segurança e observabilidade 24/7:** OIDC leve no Lakekeeper (Dex/Authelia) e alertas de `wal_lag` e falhas de contrato.

## Estrutura do Repositório

```text
dataops/
├── AGENTS.md
├── README.md
├── Makefile
├── docker-compose.yml
├── .env.example
├── pyproject.toml
├── contracts/                   # Contratos SodaCL (bronze.yml)
├── infra/                       # Scripts idempotentes (postgres, silo, lakekeeper, debezium, systemd)
├── scripts/                     # Gerador OLTP e scripts de validação/manutenção por fase
├── src/                         # Pacote Python do projeto
├── transform/                   # Projeto dbt-duckdb (bronze sources, silver e gold)
└── docs/
    ├── arquitetura-cloud.md     # Portabilidade para AWS, GCP e Databricks
    ├── leituras/                # Mapas de leitura dos livros âncoras
    └── fases/                   # Diário de bordo detalhado por fase
```
