# Architecture Decision Records (ADRs): Databricks LLM FinOps Lakehouse

Este documento registra as seis decisões arquiteturais centrais do projeto **Databricks LLM FinOps Lakehouse**, resumindo o contexto e a solução adotada em cada camada da arquitetura.

---

## ADR-01: Databricks Free Edition (Serverless + Managed Volumes)

- **Contexto:** O projeto precisava rodar um pipeline Lakehouse completo na nuvem (com Unity Catalog, ingestão incremental via Auto Loader (`cloudFiles`), Lakeflow Spark Declarative Pipelines, Serverless SQL Warehouse e AI/BI Genie), sem gerar surpresas na fatura nem travar em limites de cota de assinatura gratuita de cloud.
- **Decisão:** Adotar o **Databricks Free Edition** com computação **100% Serverless** (`serverless: true` no pipeline, `performance_target: STANDARD` no job e `Serverless Starter Warehouse` `f11a1cd5d28bb67d`) e **Unity Catalog Managed Volumes** (`workspace.llm_finops_landing.raw_files`) como landing zone.

---

## ADR-02: Domínio FinOps & Observabilidade de LLMs + Gerador Sintético em 3 Lotes Progressivos

- **Contexto:** Projetos baseados em CSVs estáticos costumam virar pipelines batch únicos (`overwrite`), que não demonstram na prática como um Lakehouse se comporta diante de arquivos chegando ao longo do tempo, reenvios duplicados, linhas corrompidas e evolução de schema.
- **Decisão:** Construir o projeto no domínio de **FinOps e Observabilidade de LLMs** (monitoramento de custo por token, latência P50/P95, erros/timeouts, feedback e orçamentos por time) aliado a um **gerador sintético determinístico (`seed=42`) em 3 lotes progressivos** em [generate_batch.py](../data_generator/generate_batch.py) e [finops_utils.py](../data_generator/finops_utils.py).

---

## ADR-03: Auto Loader (`cloudFiles`) com `schemaEvolutionMode=addNewColumns` e `_rescued_data`

- **Contexto:** Arquivos NDJSON de telemetria e CSVs de catálogos chegam incrementalmente no Volume `/Volumes/workspace/llm_finops_landing/raw_files`. Além disso, provedores de LLM lançam novas métricas no payload (como `cached_tokens` e `reasoning_tokens` no Lote 3) e eventuais bugs de serialização enviam tipos inválidos.
- **Decisão:** Padronizar toda a camada Bronze em [bronze_autoloader.py](../src/pipelines/bronze_autoloader.py) usando **Auto Loader (`spark.readStream.format("cloudFiles")`)** com:
  - `cloudFiles.schemaEvolutionMode = "addNewColumns"`
  - `cloudFiles.inferColumnTypes = "true"`
  - `rescuedDataColumn = "_rescued_data"`
  - Colunas de linhagem técnica: `_ingested_at` e `_source_file` (`_metadata.file_path`).

---

## ADR-04: Lakeflow Spark Declarative Pipelines + Tabela de Quarentena

- **Contexto:** Em pipelines de dados de FinOps, simplesmente deletar linhas inválidas sem rastreabilidade impede responder por que requisições saíram da contagem. Por outro lado, falhar o pipeline inteiro por causa de 1 registro malformado trava toda a observabilidade.
- **Decisão:** Implementar a orquestração declarativa com **Lakeflow Spark Declarative Pipelines** (`from pyspark import pipelines as dp`, `serverless: true`), combinando:
  - `@dp.expect_all_or_drop(LLM_REQUEST_QUALITY_RULES)` na tabela limpa `workspace.llm_finops_silver.llm_requests` (com `dropDuplicates(["request_id"])`);
  - Uma tabela gêmea de **Quarentena** (`workspace.llm_finops_silver.llm_requests_quarantine`) alimentada pela mesma transformação base `_prepare_llm_requests_stream()`, gravando `quarantine_reason` concatenado (ex.: `invalid_or_unknown_model_id; invalid_output_tokens`, `invalid_latency_ms; rescued_data_present`) e `quarantined_at`.

---

## ADR-05: Star Schema + `mart_finops_daily` + Comentários no Unity Catalog + `column_configs` no AI/BI Genie

- **Contexto:** Uma camada Gold bem modelada para analistas SQL ainda pode induzir um assistente de Text-to-SQL (AI/BI Genie) a erros sutis de negócio, principalmente somar um orçamento mensal repetido em múltiplas linhas diárias (**fan-out**) ou calcular "média de P95" em cima de uma tabela já agregada por dia.
- **Decisão:** Construir a Gold em [gold_finops_model.sql](../src/pipelines/gold_finops_model.sql) como um **Star Schema** (`dim_models`, `dim_teams`, `dim_date`, `fct_llm_requests`) **mais** uma tabela agregada executiva (`mart_finops_daily`), acompanhados de:
  1. **Comentários ricos de tabela e coluna no Unity Catalog** (incluindo unidade em USD/ms e regras de cálculo);
  2. **Instruções explícitas de roteamento** em [instructions.md](../genie/instructions.md), 8 queries certificadas em [certified_queries.sql](../genie/certified_queries.sql) e metadados `column_configs` em [genie_space.json](../genie/genie_space.json) (com sinônimos em português, `enable_entity_matching: true` e `enable_format_assistance: true`, ordenados alfabeticamente por `column_name` conforme exigência da API do Genie).

---

## ADR-06: Databricks Asset Bundles (DABs) + GitHub Issues

- **Contexto:** Pipelines e Jobs criados manualmente na interface web do Databricks não são versionáveis, não têm code review e dificultam a reprodução do ambiente em outro catálogo ou workspace.
- **Decisão:** Definir toda a infraestrutura de dados e execução como código usando **Databricks Asset Bundles (DABs)** ([databricks.yml](../databricks.yml), [llm_finops.pipeline.yml](../resources/llm_finops.pipeline.yml) e [llm_finops.job.yml](../resources/llm_finops.job.yml)) e organizar o controle de entregas por **GitHub Issues** e **Pull Requests** validados com **GitHub Actions CI**.
