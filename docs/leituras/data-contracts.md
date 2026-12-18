# Data Contracts: Developing Production-Grade Pipelines at Scale (O'Reilly, 2025)

- **Papel no laboratório:** Livro de apoio
- **Fases cobertas:** Fases 2 e 3

## Mapa por Fase

| Fase | Capítulos / Seções | Foco no `dataops` |
| :--- | :--- | :--- |
| **Fase 2 — Ingestão CDC** | Cap. 2 (pp. 34–45, *OLTP vs. OLAP*) | Entender a fronteira entre o banco transacional (`oltp.app.*`) e o consumo analítico (`bronze.*`) via CDC. |
| **Fase 3 — Data Contracts** | Cap. 3 (pp. 63–69); Cap. 4 (pp. 90–97, 102–105); **Caps. 5, 6 e 7 inteiros** | Base direta de `contracts/bronze.yml`, `scripts/fase3_contracts.py`, evolução segura vs. quebra de contrato, injeção de caos e rollback. |

## Leitura Obrigatória

| Lido | Capítulo / Seção | Páginas | Fase | Prioridade | Aplicação prática no `dataops` |
| :---: | :--- | :---: | :---: | :--- | :--- |
| [ ] | **Cap. 2** — *OLTP Versus OLAP* (especialmente *Translation Issues*, p. 36) e *Measuring Data Quality* (p. 40) | 34–45 | 2 e 3 | Obrigatória (cirúrgica) | Explica por que alterações válidas no PostgreSQL OLTP chegam semanticamente distorcidas ao Iceberg e define dimensões mensuráveis de qualidade traduzidas em checks no Soda Core. |
| [ ] | **Cap. 3** — *The Dangers of Database Migrations* (p. 63) e *Role of Change Management / Entropic Behavior / Data Drift* (pp. 65–69) | 63–69 | 3 | Obrigatória (cirúrgica) | Fundamenta os experimentos de injeção de caos da Fase 3: mostra como migrações (`ALTER TABLE`) e degradação gradual de regras de negócio (*semantic drift*) quebram tabelas downstream mesmo sem erro de sintaxe SQL. |
| [ ] | **Cap. 4** — *Data Contract Workflow* (p. 90), *Where to Implement* (p. 94) e *Data Contracts vs. Data Observability* (p. 102) | 90–97; 102–105 | 3 | Obrigatória (cirúrgica) | Posiciona corretamente o portão de validação (`scripts/fase3_contracts.py`) entre `bronze` e `silver` e traça a fronteira entre regras determinísticas de contrato (Soda Core) e detecção estatística de anomalias (observabilidade). |
| [ ] | **Cap. 5** — *Data Assets and Contract Definition* (*Transactional DBs*, p. 113; *Event Sourcing/Streams*, p. 117; *Data Contract Spec*, p. 122; *Business Logic*, p. 128; *Schema Registry and Data Catalogs*, p. 130) | 109–133 | 3 | Obrigatória | Guia conceitual de `contracts/bronze.yml`: separa schema estrutural, regras semânticas de negócio e metadados operacionais, cobrindo bancos OLTP (Postgres), fluxos de eventos (Debezium) e integração com catálogos (Lakekeeper). *(As subseções Analytics Databases, p. 112, e First-Party Data, Third-Party Platform, p. 120, podem ser lidas na diagonal.)* |
| [ ] | **Cap. 6** — *Detection and Prevention* (*Data Quarantining*, p. 140; *CDC, Stream Processing, and Live Data Monitoring*, p. 141; *Lineage*, p. 142; *Static Code Analysis*, p. 146; *Version Control*, p. 149; *CI/CD*, p. 150; *Violation Monitoring and Alerts*, p. 152) | 135–156 | 3 | Obrigatória | Fundamenta a lógica operacional do quality gate (`scripts/fase3_contracts.py`): quando parar a promoção (*circuit breaker* via `exit_code != 0`), quando desviar linhas ruins para quarentena sem interromper a ingestão do Debezium e como versionar/automatizar validações em CI/CD. |
| [ ] | **Cap. 7** — *Implementing Data Contracts* (*Components A–D*, pp. 166–176) e *Data Contract Violation Scenario* (pp. 178–189) | 159–189 | 3 | Obrigatória (máxima) | Espelha de ponta a ponta o fluxo prático da Fase 3: conecta ativos de dados, definição do contrato, detecção/prevenção e percorre um cenário real de quebra por migração, disparo de erro, reversão (*rollback*), ajuste do contrato e revalidação. |

## Leitura Opcional

| Lido | Capítulo / Seção | Páginas | Fase | Prioridade | Aplicação prática no `dataops` |
| :---: | :--- | :---: | :---: | :--- | :--- |
| [ ] | **Cap. 8** — *Real-World Case Studies* (Convoy p. 192; Glassdoor p. 196; Adevinta Spain p. 200) | 191–207 | 3 | Opcional | Mostra escolhas de trade-off e arquitetura em empresas que colocaram contratos em produção; bom repertório para além do laboratório solo. |
| [ ] | **Conclusion** — *AI and the Future of Data Contracts* | 303 | — | Opcional | Leitura curta conectando a camada de contratos e semântica do Lakehouse ao consumo por pipelines e agentes de IA. |
