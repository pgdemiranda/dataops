# Apache Iceberg: The Definitive Guide (O'Reilly, 2024)

- **Papel no laboratório:** Livro principal (âncora)
- **Fases cobertas:** Fases 1, 2, 3, 4 e 5
- **Nota de edição:** Otimização/Compactação no Cap. 4, Catálogos no Cap. 5, Produção/Qualidade/Tabelas de Metadados no Cap. 10, Streaming no Cap. 11 e CDC nos estudos de caso do Cap. 14.

## Mapa por Fase

| Fase | Capítulos | Foco no `dataops` |
| :--- | :--- | :--- |
| **Fase 1 — Fundação** | Caps. 1, 2, 3 (leitura) e 5 | Arquitetura `metadata.json -> manifest list -> manifest files -> .parquet`, catálogos REST (Lakekeeper) e `scripts/fase1_metadata.py`. |
| **Fase 2 — Ingestão CDC** | Cap. 3 (updates/time travel), Cap. 11 (conceitos) e Cap. 14 (CDC) | Micro-lotes do `debezium-server-iceberg`, commits atômicos na `bronze` e `scripts/fase2_timetravel.py`. |
| **Fase 3 — Data Contracts** | Cap. 10 (qualidade e versionamento) e Cap. 12 (opcional) | Governança, versionamento de tabela/catálogo, isolamento e `rollback_to_snapshot` com `scripts/fase3_contracts.py`. |
| **Fase 4 — Medallion (`dbt`)** | Cap. 4 (ordenação/layout) | Organização de dados na `silver` e `gold` para leitura rápida e *partition pruning* no DuckDB. |
| **Fase 5 — Manutenção & FinOps** | Cap. 4 (compactação) e Cap. 10 (tabelas de metadados) | Combate a *small files*, compactação e expiração de snapshots via PyIceberg + `systemd timer`. |

## Leitura Obrigatória

| Lido | Capítulo | Fase | Prioridade | Aplicação prática no `dataops` |
| :---: | :--- | :---: | :--- | :--- |
| [ ] | **Cap. 1** — *Introduction to Apache Iceberg* | 1 | Obrigatória (revisão rápida) | Consolida o problema histórico que motivou a Fase 1: por que pastas Parquet soltas (estilo Hive) sofrem com listagens lentas (`LIST`), falta de atomicidade e concorrência insegura em object storage. |
| [ ] | **Cap. 2** — *The Architecture of Apache Iceberg* | 1 | Obrigatória | Explica exatamente a árvore inspecionada no bucket `warehouse` do `pgsty/silo`: `metadata.json -> manifest list -> manifest files (estatísticas min/max) -> .parquet`. Base para depurar qualquer problema de tabela ou metadado. |
| [ ] | **Cap. 3** — *Lifecycle of Write and Read Queries* | 1 e 2 | Obrigatória | Detalha commits atômicos (controle de concorrência otimista), leitura seletiva via metadados e funcionamento interno de `UPDATE`, `DELETE` e *time travel* — essencial para interpretar o que cada micro-lote do Debezium gera na `bronze`. |
| [ ] | **Cap. 4** — *Optimizing the Performance of Iceberg Tables* | 4 e 5 | Obrigatória | Trata de compactação (*compaction*) e ordenação (*sorting*). Na Fase 4, orienta o layout da `silver`/`gold` para leitura rápida no DuckDB; na Fase 5, embasa o script PyIceberg que reduz *small files* acumulados pelo CDC. |
| [ ] | **Cap. 5** — *Iceberg Catalogs* | 1 | Obrigatória | Explica o papel central do catálogo na consistência transacional e compara implementações. Base conceitual direta para entender o Lakekeeper (REST Catalog sobre PostgreSQL) separando ponteiros de metadados do armazenamento físico no S3. |
| [ ] | **Cap. 10** — *Apache Iceberg in Production* | 3 e 5 | Obrigatória | Foca em qualidade de dados em produção, tabelas de metadados para monitorar saúde das tabelas (base para auditar snapshots, manifestos e arquivos órfãos na Fase 5) e versionamento de tabela/catálogo (isolamento e publicação segura na Fase 3). |

## Leitura Seletiva (Apenas Conceitos — Ignorar Código JVM/Cloud)

| Lido | Capítulo | Fase | Prioridade | Aplicação prática no `dataops` |
| :---: | :--- | :---: | :--- | :--- |
| [ ] | **Cap. 11** — *Streaming with Apache Iceberg* | 2 | Seletiva (conceitos) | Os exemplos usam Spark, Flink e AWS Glue; filtre apenas os padrões de ingestão contínua — compromisso entre baixa latência, frequência de commit e fragmentação de arquivos — traduzindo para o ajuste de batch/poll no `debezium-server-iceberg`. |
| [ ] | **Cap. 14** — *Real-World Use Cases of Apache Iceberg* | 2 | Seletiva (apenas CDC) | A seção de **Change Data Capture (CDC)** sintetiza um caso real completo de replicação OLTP -> Iceberg para validar a modelagem da `bronze`. O trecho de dashboards de BI é opcional. |
| [ ] | **Cap. 12** — *Governance and Security* | 1 e 3 | Opcional | Conecta camadas de controle em *storage* e *catalog* ao funcionamento de *credential vending* via STS e isolamento por prefixo no Lakekeeper. |

## Pode Pular Neste Laboratório

- **Cap. 6 (*Apache Spark*)**, **Cap. 7 (*Dremio*)**, **Cap. 8 (*AWS Glue*)** e **Cap. 9 (*Apache Flink*):** plataformas fora da stack enxuta no `mimir`.
- **Cap. 13 (*Migrating to Apache Iceberg*):** voltado a migração de bases e tabelas legadas; não se aplica a um laboratório iniciado do zero via CDC.

## Referência Complementar Pós-2024
Para recursos que evoluíram após a publicação do livro — em especial `ATTACH ... TYPE iceberg` e DML (`MERGE INTO`) no DuckDB via REST Catalog no Lakekeeper, além de *schema evolution* automático no `debezium-server-iceberg` — consultar a documentação oficial atual das ferramentas em paralelo.
