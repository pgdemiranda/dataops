# DuckDB in Action (Manning, 2024)

- **Papel no laboratório:** Livro de apoio
- **Fases cobertas:** Fases 1, 2, 3, 4 e 5

## Mapa por Fase

| Fase | Capítulos / Seções | Foco no `dataops` |
| :--- | :--- | :--- |
| **Fase 1 — Fundação** | Cap. 2 (2.4, p. 15); Cap. 5 (5.1, 5.5); Cap. 6 (6.1–6.2, 6.5); Cap. 10 (10.4, p. 252) | Extensões (`iceberg`, `httpfs`), uso sem `.duckdb` persistente, Parquet/S3 e integração Python/Arrow com PyIceberg. |
| **Fase 2 — Ingestão CDC** | Cap. 4 (4.5, 4.6 *QUALIFY*); Cap. 5 (5.3 JSON) | Inspeção de payloads CDC e preparação para deduplicação via *window functions* e `QUALIFY`. |
| **Fase 3 — Data Contracts** | Cap. 3 (3.5, *by name*/`SELECT`); Cap. 6 (6.5 Arrow + PyIceberg) | SQL resiliente a evolução de schema e troca em memória sem cópia entre DuckDB e PyIceberg. |
| **Fase 4 — Medallion (`dbt`)** | Cap. 3 (p. 35, *Merging*); **Cap. 8 (8.1 e 8.3 `dbt`)**; Cap. 10 (10.2 `EXPLAIN`) | Guia operacional do projeto `dbt-duckdb`, `MERGE INTO` na `silver`/`gold` e prova de *partition pruning* com `EXPLAIN`. |
| **Fase 5 — Manutenção & FinOps** | Cap. 10 (10.2 `EXPLAIN ANALYZE` e 10.4 Parquet em S3) | Quantificação de ganho de leitura antes e depois da compactação de *small files* no `pgsty/silo`. |

## Leitura Obrigatória

| Lido | Capítulo / Seção | Páginas | Fase | Aplicação prática no `dataops` |
| :---: | :--- | :---: | :---: | :--- |
| [ ] | **Cap. 2 — 2.4** (*DuckDB's extension system*) | 15 | 1 | Explica como o carregamento dinâmico de extensões (`iceberg`, `httpfs`) funciona por baixo dos panos. |
| [ ] | **Cap. 3 — 3.5** (*DuckDB-specific SQL extensions*) | 50–56 | 3 e 4 | `SELECT` avançado (`EXCLUDE`/`REPLACE`), *inserting by name*, aliases em qualquer cláusula e `GROUP BY ALL`/`ORDER BY ALL` — acelera modelos na `silver`/`gold` e lida melhor com mudanças de coluna na `bronze`. |
| [ ] | **Cap. 5 — 5.1** (*Without persistence*) | 99 | 1 | Justifica o modelo sem arquivo `.duckdb` persistente adotado em todos os scripts do laboratório (`duckdb.connect(":memory:")`). |
| [ ] | **Cap. 5 — 5.3** (*Shredding nested JSON*) | 102 | 2 | Dá fluência para desempacotar payloads JSON e estruturas aninhadas vindas do CDC do Debezium. |
| [ ] | **Cap. 5 — 5.5** (*Analyzing and querying Parquet files*) | 113 | 1 | Leitura direta e inspeção de arquivos Parquet, formato físico dos data files do Iceberg. |
| [ ] | **Cap. 6 — 6.1** (*Getting started*) e **6.2** (*Relational API*) | 124; 125–133 | 1 e 3 | Estrutura o uso limpo de conexões e composição de queries em scripts Python gerenciados com `uv`. |
| [ ] | **Cap. 6 — 6.5** (*Interoperability with Apache Arrow and Polars*) | 141 | 1 e 3 | Parte mais importante do capítulo: permite trocar tabelas entre PyIceberg e DuckDB via Arrow sem duplicar memória no orçamento enxuto do `mimir`. |
| [ ] | **Cap. 8 — 8.1** (*Role of DuckDB in pipelines*) e **8.3** (*Data transformation and modeling with dbt*) | 164; 171–181 | 4 | Leia inteiro: guia operacional da Fase 4 (setup, `sources`, `models` e testes). No livro a origem são CSVs; no lab substitui-se pelas tabelas Iceberg catalogadas no Lakekeeper. |
| [ ] | **Cap. 10 — 10.2** (*Query planning and execution*) | 243–247 | 4 e 5 | Otimizador, execução vetorizada e leitura de planos com `EXPLAIN` e `EXPLAIN ANALYZE` — central para comprovar *filter/projection pushdown* e *partition pruning* na Fase 4 e ganhos de compactação na Fase 5. |
| [ ] | **Cap. 10 — 10.4** (*Exploring the New York Taxi dataset from Parquet files*) | 251–259 | 1 e 5 | Reúne credenciais S3 (p. 252), inspeção de schema Parquet (pp. 252–253), criação de views (p. 254) e consultas analíticas direto sobre múltiplos arquivos no object storage (`pgsty/silo`). |

## Leitura Seletiva (Sob Demanda)

| Lido | Capítulo / Seção | Páginas | Fase | Aplicação prática no `dataops` |
| :---: | :--- | :---: | :---: | :--- |
| [ ] | **Cap. 1 — 1.3, 1.4 e 1.6** (*When should you use / not use / Where does DuckDB fit in?*) | 4–6 | 1 | Delimita tecnicamente a fronteira entre PostgreSQL (OLTP na origem), Lakekeeper (catálogo concorrente) e DuckDB (OLAP/transformação). |
| [ ] | **Cap. 2 — 2.3** (*CLI, dot commands, arguments*) | 13 | 1 | Agiliza inspeções rápidas e depuração SQL direto pelo terminal no `mimir`. |
| [ ] | **Cap. 3 — 3.4** (*Merging data*) | 35 | 4 | Introdução rápida ao padrão de merge aplicado nas cargas incrementais (`MERGE INTO`). |
| [ ] | **Cap. 4 — 4.5** (*Window functions*) e **4.6** (*QUALIFY* e *FILTER*) | 69–77; 78–81 | 2 e 4 | Ferramentas centrais para deduplicação de eventos CDC na passagem `bronze -> silver` (manter apenas o estado mais recente de cada chave primária ordenado por `__lsn` com `QUALIFY`). |
| [ ] | **Cap. 4 — 4.8** (*ASOF JOIN*) e **4.9** (*Table functions*) | 86; 90 | 4 | Opcional: `ASOF JOIN` ajuda em cruzamentos temporais na `gold`; funções de tabela ajudam a entender funções nativas de inspeção de metadados. |
| [ ] | **Cap. 5 — 5.4** (*CSV to Parquet*) e **5.6** (*SQLite and other databases*) | 108; 116 | 1 e 2 | 5.4 esclarece opções de escrita Parquet; 5.6 serve de referência para comparar consulta federada direta no Postgres versus desacoplamento via CDC. |
| [ ] | **Cap. 6 — 6.4** (*User-defined functions*) | 136 | 3 e 4 | Apenas se surgir lógica Python customizada que fique mais legível do que SQL puro ou SodaCL. |
| [ ] | **Cap. 7 — 7.3** (*Managing S3 secrets*) | 156 | 1 | Referência conceitual de segredos S3 (validar sempre a sintaxe atual de `CREATE SECRET` na documentação oficial do DuckDB). |
| [ ] | **Cap. 8 — 8.4** (*Orchestrating with Dagster*) | 182–190 | 4 e 5 | Referência futura caso decida trocar `systemd timer` / CLI por orquestração baseada em assets (pular *Uploading to MotherDuck*, p. 191). |
| [ ] | **Cap. 10 — 10.3** (*Exporting to Parquet*) | 248 | 5 | Consulta rápida sobre geração e organização de arquivos Parquet. |

## Pode Pular Neste Laboratório

- **Cap. 2 (2.1, 2.2, 2.5)** e **Cap. 3 (3.1–3.4, exceto *Merging data* na p. 35):** instalação, CSV básico e revisão de SQL tradicional.
- **Cap. 5 (5.2 e 5.7):** parsing de CSV e Excel.
- **Cap. 6 (6.3, p. 134):** foco em pandas (aqui priorizamos Arrow/PyIceberg para poupar RAM).
- **Cap. 7 (quase todo, pp. 144–162, exceto 7.3 p. 156):** MotherDuck e recursos de nuvem proprietária.
- **Cap. 8 (8.2, p. 165):** ingestão com `dlt` (no projeto esse papel é do Debezium CDC).
- **Cap. 9 (pp. 193–222):** apps Streamlit e Apache Superset (fora do escopo do lab).
- **Cap. 10 (10.1, pp. 224–242):** carga massiva de CSV em arquivo `.duckdb` local.
- **Cap. 11 e Apêndice (pp. 262–265):** conclusão e outras APIs cliente.

## Referência Complementar Pós-2024
Para recursos evoluídos após a edição de 2024 — principalmente a sintaxe atual de `CREATE SECRET`, `ATTACH ... TYPE iceberg` no Lakekeeper, `AT (VERSION/TIMESTAMP => ...)` e `MERGE INTO` em tabelas Iceberg no DuckDB 2.x — manter a documentação oficial do DuckDB como apoio.
