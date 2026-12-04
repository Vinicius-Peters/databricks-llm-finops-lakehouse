# Walkthrough Técnico por Etapa — Waves 1 a 6

Este diário técnico registra **o passo a passo real** de construção, deploy, testes de resiliência e validação de Analytics/IA do projeto **Databricks LLM FinOps Lakehouse**, com os comandos, artefatos e números observados em cada etapa.

---

## Visão Geral do Fluxo em 6 Waves

| Wave | Cards / Issues | Foco Principal | Resultado Verificado |
| :--- | :--- | :--- | :--- |
| **Wave 1** | Cards #1 e #2 | Fundação GitHub, DABs e Unity Catalog | Repo criado, 11 Issues, `Validation OK!`, 4 schemas + Volume |
| **Wave 2** | Cards #3, #4 e #5 | Construção paralela (Dados, Pipeline, Genie) | 8/8 testes locais, bundle validado, assets do Genie prontos |
| **Wave 3** | Card #6 | Deploy DABs + Carga Base (Lote 1) | `TERMINATED SUCCESS` na 1ª tentativa; Silver/Gold = 2.000 |
| **Wave 4** | Cards #7 e #8 | Duplicatas, Dados Sujos e Schema Evolution | Quarentena = 40, Silver/Gold = 2.600, `SCHEMA_CHANGE` OK |
| **Wave 5** | Card #9 | Validação SQL + AI/BI Genie Space ao vivo | 12/12 SQLs OK; Genie `01f1f00ff3061e60906f327f5bd2238a` 3/3 |
| **Wave 6** | Cards #10 e #11 | Documentação humana, ADRs e diário técnico | README, `DECISIONS.md` e `WALKTHROUGH_ETAPAS.md` na `main` |

---

## Wave 1 — Fundação (Cards #1 e #2)

**Objetivo:** Estruturar o repositório, o backlog rastreável no GitHub, o esqueleto do Databricks Asset Bundle e a base de governança no Unity Catalog antes de escrever código de transformação.

### O que foi feito
1. **Repositório e Planejamento (Card #1):**
   - Criado o repositório público `Vinicius-Peters/databricks-llm-finops-lakehouse` e abertas **11 GitHub Issues** organizadas com labels por camada/onda.
   - Configurado o arquivo raiz [databricks.yml](file:///B:/PROJETOS/databricks-llm-finops-lakehouse/databricks.yml) com `bundle.name: databricks-llm-finops-lakehouse`, target `dev` (`mode: development`, `profile: DEFAULT`) e variáveis parametrizadas:
     - `catalog`: `workspace`
     - `landing_schema`: `llm_finops_landing`
     - `bronze_schema`: `llm_finops_bronze`
     - `silver_schema`: `llm_finops_silver`
     - `gold_schema`: `llm_finops_gold`
     - `volume_name`: `raw_files`
     - `warehouse_id`: `f11a1cd5d28bb67d` (`Serverless Starter Warehouse`)
   - Executada validação do bundle com saída **`Validation OK!`**.
2. **Setup do Unity Catalog (Card #2):**
   - Criado e executado [unity_catalog_setup.sql](file:///B:/PROJETOS/databricks-llm-finops-lakehouse/src/setup/unity_catalog_setup.sql) no Serverless SQL Warehouse `f11a1cd5d28bb67d`, provisionando no catálogo `workspace`:
     - Schema `workspace.llm_finops_landing`
     - Schema `workspace.llm_finops_bronze`
     - Schema `workspace.llm_finops_silver`
     - Schema `workspace.llm_finops_gold`
     - Managed Volume `workspace.llm_finops_landing.raw_files` (caminho `/Volumes/workspace/llm_finops_landing/raw_files`).

---

## Wave 2 — Construção Paralela (Cards #3, #4 e #5)

**Objetivo:** Acelerar o desenvolvimento dividindo o projeto em **3 subagentes paralelos** atuando em diretórios totalmente isolados, evitando conflitos de escrita.

### Frentes Executadas em Paralelo
1. **Frente Dados & Testes — Card #3 (`data_generator/` e `tests/`):**
   - Implementados [finops_utils.py](file:///B:/PROJETOS/databricks-llm-finops-lakehouse/data_generator/finops_utils.py) (catálogo de 6 modelos e 5 times, constantes de schema base/evoluído e `calculate_cost_usd` com 50% de desconto para `cached_tokens`) e [generate_batch.py](file:///B:/PROJETOS/databricks-llm-finops-lakehouse/data_generator/generate_batch.py) para gerar os 3 lotes determinísticos (`seed=42`).
   - Criada a suíte [test_finops_logic.py](file:///B:/PROJETOS/databricks-llm-finops-lakehouse/tests/test_finops_logic.py), validada localmente com **8/8 testes passando**.
2. **Frente Pipeline Lakeflow & DABs — Card #4 (`src/pipelines/` e `resources/`):**
   - **Bronze ([bronze_autoloader.py](file:///B:/PROJETOS/databricks-llm-finops-lakehouse/src/pipelines/bronze_autoloader.py)):** ingestão incremental com Auto Loader (`cloudFiles`) para `llm_requests_raw` (NDJSON, `cluster_by_auto=True`), `models_raw` (CSV com header) e `teams_raw` (CSV com header), habilitando `schemaEvolutionMode=addNewColumns`, `inferColumnTypes=true`, `_rescued_data`, `_ingested_at` e `_source_file`.
   - **Silver ([silver_expectations.py](file:///B:/PROJETOS/databricks-llm-finops-lakehouse/src/pipelines/silver_expectations.py)):** Materialized Views `models` e `teams` com `@dp.expect_or_drop` e deduplicação por `_ingested_at`; Streaming Table `llm_requests` com `@dp.expect_all_or_drop(LLM_REQUEST_QUALITY_RULES)`, deduplicação por `request_id` e cálculo de `cost_usd`; Streaming Table `llm_requests_quarantine` capturando motivos explícitos em `quarantine_reason`.
   - **Gold ([gold_finops_model.sql](file:///B:/PROJETOS/databricks-llm-finops-lakehouse/src/pipelines/gold_finops_model.sql)):** Materialized Views `dim_models`, `dim_teams`, `dim_date`, `fct_llm_requests` e `mart_finops_daily` com `CLUSTER BY` e comentários ricos de tabela/coluna no Unity Catalog.
   - **Recursos DABs:** definidos [llm_finops.pipeline.yml](file:///B:/PROJETOS/databricks-llm-finops-lakehouse/resources/llm_finops.pipeline.yml) (`llm_finops_pipeline`, `serverless: true`) e [llm_finops.job.yml](file:///B:/PROJETOS/databricks-llm-finops-lakehouse/resources/llm_finops.job.yml) (`llm_finops_pipeline_job`, `performance_target: STANDARD`), validados com `bundle validate --strict`.
3. **Frente AI/BI Genie — Card #5 (`genie/`):**
   - Criados [instructions.md](file:///B:/PROJETOS/databricks-llm-finops-lakehouse/genie/instructions.md) (regras de roteamento entre `mart_finops_daily` e `fct_llm_requests`, fórmula de orçamento sem fan-out, latência somente em `status = 'success'`, feedback sem nulos), **8 queries certificadas** em [certified_queries.sql](file:///B:/PROJETOS/databricks-llm-finops-lakehouse/genie/certified_queries.sql) e **12 perguntas de benchmark** com SQL esperado e asserções em [benchmark_questions.json](file:///B:/PROJETOS/databricks-llm-finops-lakehouse/genie/benchmark_questions.json).

---

## Wave 3 — Deploy & Carga Base (Card #6)

**Objetivo:** Publicar o bundle no workspace Databricks, subir o Lote 1 para o Managed Volume e validar a execução ponta a ponta na primeira carga.

### Execução e Resultados Verificados
1. **`databricks bundle deploy`:** criou com sucesso o pipeline `llm_finops_pipeline` e o job `llm_finops_pipeline_job`.
2. **Upload do Lote 1:** enviados para `/Volumes/workspace/llm_finops_landing/raw_files` os catálogos `models.csv` (6 modelos), `teams.csv` (5 times) e `llm_requests_batch_01.json` (2.000 eventos válidos).
3. **Execução do Job (`llm_finops_pipeline_job`):** concluído com status **`TERMINATED SUCCESS` na primeira tentativa**.
4. **Contagens conferidas no Unity Catalog após o Lote 1:**
   - Bronze (`llm_requests_raw`): **2.000** linhas
   - Silver (`llm_requests`): **2.000** linhas
   - Quarentena (`llm_requests_quarantine`): **0** linhas
   - Gold `fct_llm_requests`: **2.000** linhas
   - Gold `dim_date`: **60** dias
   - Gold `mart_finops_daily`: **1.218** linhas agregadas

---

## Wave 4 — Resiliência, Qualidade e Schema Evolution (Cards #7 e #8)

**Objetivo:** Provar em produção (sem alterar o código do pipeline) que a arquitetura resiste a reenvios duplicados, registros sujos, evolução real de schema e payload malformado.

### Etapa 4A — Lote 2: Duplicatas e Dados Sujos (Card #7)
1. **Carga:** upload de `llm_requests_batch_02.json` com **+355 linhas**, compostas por:
   - **300** eventos válidos inéditos (`req_b2_00001` a `req_b2_00300`)
   - **25** duplicatas idênticas de eventos do Lote 1 (`req_b1_00001` a `req_b1_00025`)
   - **30** registros sujos (`req_b2_dirty_*`)
2. **Execução:** job concluído com **`TERMINATED SUCCESS`**.
3. **Contagens e auditoria da Quarentena após o Lote 2:**
   - Bronze (`llm_requests_raw`): **2.355** linhas (acumulado de **2 arquivos**; Auto Loader processou apenas o Lote 2)
   - Silver (`llm_requests`): **2.300** linhas (`distinct(request_id) = 2.300` — as 25 duplicatas foram eliminadas)
   - Quarentena (`llm_requests_quarantine`): **30** linhas com motivos exatos:
     - **10** com `invalid_latency_ms` (`latency_ms = -150`)
     - **10** com `invalid_input_tokens` (`input_tokens = null`)
     - **10** com `invalid_or_unknown_model_id; invalid_output_tokens` (`model_id = "unknown-model-99"` e `output_tokens = -50`)
   - Gold (`fct_llm_requests`): **2.300** linhas.

### Etapa 4B — Lote 3: Schema Evolution & `_rescued_data` (Card #8)
1. **Carga:** upload de `llm_requests_batch_03.json` com **+310 linhas**, compostas por:
   - **300** eventos evoluídos contendo duas colunas novas no JSON: `cached_tokens` e `reasoning_tokens`
   - **10** eventos malformados (`req_b3_malformed_*`) com strings inválidas em `input_tokens` ou `latency_ms`
2. **Comportamento observado no Lakeflow / Auto Loader:**
   - O Auto Loader detectou automaticamente as novas colunas `cached_tokens` e `reasoning_tokens` via `schemaEvolutionMode=addNewColumns`.
   - O Lakeflow Spark Declarative Pipelines disparou um **restart automático de `SCHEMA_CHANGE` (`Update 8e5748`)** e concluiu a atualização com **`TERMINATED SUCCESS`**, sem intervenção manual nem perda de dados dos lotes anteriores.
3. **Contagens e métricas consolidadas após o Lote 3:**
   - Bronze (`llm_requests_raw`): **2.665** linhas (**3 arquivos**, sendo **10** registros com `_rescued_data` preenchido)
   - Silver (`llm_requests`): **2.600** linhas válidas e únicas
   - Quarentena (`llm_requests_quarantine`): **40** linhas acumuladas (**+10** novas do Lote 3):
     - **+5** com `invalid_latency_ms; rescued_data_present`
     - **+5** com `invalid_input_tokens; rescued_data_present`
   - Gold (`fct_llm_requests`): **2.600** linhas, com:
     - **194** requisições com `cached_tokens > 0`
     - **127** requisições com `reasoning_tokens > 0`
     - Custo total acumulado na Gold: **USD 27,63**.

---

## Wave 5 — AI/BI Genie & Analytics em Linguagem Natural (Card #9)

**Objetivo:** Garantir que todas as consultas de negócio funcionem diretamente sobre a Gold e validar a precisão do AI/BI Genie com perguntas reais em português.

### Execução e Validação
1. **Benchmark SQL na Gold:** executadas e validadas **12/12 queries SQL** de [benchmark_questions.json](file:///B:/PROJETOS/databricks-llm-finops-lakehouse/genie/benchmark_questions.json) contra `workspace.llm_finops_gold` no `Serverless Starter Warehouse`.
2. **Criação do Genie Space via CLI:**
   - Provisionado o espaço **`LLM FinOps & Observability Assistant`** (ID: **`01f1f00ff3061e60906f327f5bd2238a`**) a partir da definição em [genie_space.json](file:///B:/PROJETOS/databricks-llm-finops-lakehouse/genie/genie_space.json).
   - Ajuste técnico importante descoberto na criação via API/CLI: os `column_configs` de cada tabela precisam estar **ordenados alfabeticamente por `column_name`** para serem aceitos pela validação da API do Genie.
3. **Testes ao vivo em português via CLI (3/3 perguntas com 100% de precisão):**
   - **Pergunta 1 (Gasto por provedor):** retornou **Anthropic com 47,69%** de participação (**USD 13,18** sobre o total de USD 27,63).
   - **Pergunta 2 (Latência P95 por modelo em chamadas bem-sucedidas):** aplicou corretamente o filtro `status = 'success'` na `fct_llm_requests` e calculou **Gemini 2.5 Pro com P95 = 4.336,3 ms**.
   - **Pergunta 3 (Custo por resposta bem avaliada):** calculou corretamente `cost / positive_feedback`, identificando **Gemini 2.5 Flash com USD 0,0034** por feedback positivo.

---

## Wave 6 — Documentação Humana & ADRs (Cards #10 e #11)

**Objetivo:** Consolidar toda a arquitetura, justificativas de engenharia e evidências reais em documentação legível para equipe, portfólio e revisão técnica.

### Entregas Finais na `main`
- **Card #10:** [README.md](file:///B:/PROJETOS/databricks-llm-finops-lakehouse/README.md) humanizado com visão geral da arquitetura Medallion, resultados consolidados e instruções de uso.
- **Card #11:**
  - [DECISIONS.md](file:///B:/PROJETOS/databricks-llm-finops-lakehouse/docs/DECISIONS.md) — 6 Architecture Decision Records detalhando contexto, alternativas descartadas e trade-offs.
  - [WALKTHROUGH_ETAPAS.md](file:///B:/PROJETOS/databricks-llm-finops-lakehouse/docs/WALKTHROUGH_ETAPAS.md) — este diário técnico registrando o passo a passo verificado das Waves 1 a 6.
