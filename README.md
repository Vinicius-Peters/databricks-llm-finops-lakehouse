# Databricks LLM FinOps Lakehouse

[![CI](https://github.com/Vinicius-Peters/databricks-llm-finops-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/Vinicius-Peters/databricks-llm-finops-lakehouse/actions/workflows/ci.yml)
![Python 3.10+](https://img.shields.io/badge/Python-3.10%2B-3776AB?logo=python&logoColor=white)
![Databricks Lakeflow & Genie](https://img.shields.io/badge/Databricks-Lakeflow%20%7C%20Unity%20Catalog%20%7C%20Genie-FF3621?logo=databricks&logoColor=white)

> **Repositório:** `Vinicius-Peters/databricks-llm-finops-lakehouse`

Quando uma empresa começa a colocar múltiplos LLMs em produção (Google Gemini, OpenAI GPT, Anthropic Claude), o primeiro sintoma quase nunca é um erro de código: é a fatura no fim do mês sem ninguém saber explicar direito para onde o dinheiro foi. Time X subiu um agente novo com retry agressivo, alguém deixou um modelo *flagship* respondendo tarefa simples em *staging*, o P95 subiu em um provedor específico e, no fim, ninguém sabe qual modelo entrega o menor custo por resposta que o usuário realmente aprovou.

Construí este projeto para resolver exatamente esse tipo de visibilidade usando uma arquitetura Lakehouse ponta a ponta no **Databricks Free Edition (Serverless, custo zero)**. A ideia não foi montar um "hello world" estático com um CSV único, mas simular o ciclo real de ingestão incremental: dados limpos na base, retries duplicados e registros corrompidos no segundo lote, evolução de schema no terceiro lote com campos novos (`cached_tokens` e `reasoning_tokens`) e valores malformados caindo em `_rescued_data`, tudo validado até a camada Gold e consultado em português no **AI/BI Genie**.

---

## Arquitetura do Projeto

```mermaid
flowchart LR
    V["Unity Catalog Managed Volume<br/>/Volumes/workspace/llm_finops_landing/raw_files"] --> B["Bronze: Auto Loader (cloudFiles)<br/>llm_requests_raw · models_raw · teams_raw<br/>schemaEvolutionMode=addNewColumns + _rescued_data"]
    B --> S["Silver: Lakeflow SDP (PySpark)<br/>Deduplicação + Expectations<br/>llm_requests · models · teams"]
    B --> Q["Quarentena: Silver<br/>llm_requests_quarantine<br/>Registros inválidos ou resgatados"]
    S --> G["Gold: Star Schema (SQL Materialized Views + Liquid Clustering)<br/>dim_models · dim_teams · dim_date<br/>fct_llm_requests · mart_finops_daily"]
    G --> AI["AI/BI Genie<br/>LLM FinOps &amp; Observability Assistant"]
```

### Stack e Decisões Principais

- **Compute & Orquestração:** Databricks Free Edition (`$0` Serverless) com **Databricks Asset Bundles (DABs)** ([`databricks.yml`](databricks.yml), [`resources/llm_finops.pipeline.yml`](resources/llm_finops.pipeline.yml) e [`resources/llm_finops.job.yml`](resources/llm_finops.job.yml)) e **Serverless SQL Warehouse**.
- **Governança & Storage:** **Unity Catalog** no catálogo `workspace`, separado por camadas (`llm_finops_landing`, `llm_finops_bronze`, `llm_finops_silver`, `llm_finops_gold`) e Managed Volume em `/Volumes/workspace/llm_finops_landing/raw_files` ([`src/setup/unity_catalog_setup.sql`](src/setup/unity_catalog_setup.sql)).
- **Ingestão Incremental (Bronze):** **Auto Loader (`cloudFiles`)** em [`src/pipelines/bronze_autoloader.py`](src/pipelines/bronze_autoloader.py) com `cloudFiles.schemaEvolutionMode = addNewColumns`, inferência de tipos e coluna `_rescued_data` para não perder nenhum payload inesperado.
- **Qualidade & Transformação (Silver):** **Lakeflow Spark Declarative Pipelines** usando a API moderna `from pyspark import pipelines as dp` ([`src/pipelines/silver_expectations.py`](src/pipelines/silver_expectations.py)). Aqui entram deduplicação por `request_id`, normalização de custos (incluindo desconto de 50% em `cached_tokens`), regras `@dp.expect_all_or_drop` e roteamento explícito dos registros problemáticos para `llm_requests_quarantine` com o motivo (`quarantine_reason`).
- **Modelagem Analítica (Gold):** Materialized Views em SQL com **Liquid Clustering** ([`src/pipelines/gold_finops_model.sql`](src/pipelines/gold_finops_model.sql)) formando um Star Schema (`dim_models`, `dim_teams`, `dim_date`, `fct_llm_requests`) além do mart agregado `mart_finops_daily`, documentados com `COMMENT` em tabelas e colunas para orientar o Genie.
- **Analytics Conversacional:** Espaço **AI/BI Genie** (`LLM FinOps & Observability Assistant`) configurado em [`genie/`](genie/) com instruções de roteamento entre `mart_finops_daily` e `fct_llm_requests`, regras de negócio e queries certificadas.

---

## O Que Aconteceu na Prática: Execução em 3 Batches

Em vez de rodar tudo de uma vez e assumir que funcionou, executei o pipeline incrementalmente em três ondas de dados geradas de forma determinística pelo [`data_generator/generate_batch.py`](data_generator/generate_batch.py):

| Batch | Cenário testado | Entrada no Volume | Bronze (`llm_requests_raw`) | Silver (`llm_requests`) | Quarentena (`llm_requests_quarantine`) | Gold (`fct_llm_requests`) |
| :--- | :--- | :--- | :---: | :---: | :---: | :---: |
| **Batch 1 (Base)** | Carga inicial limpa | `2.000` eventos + `6` modelos + `5` times | `2000` (`1` arquivo) | `2000` | `0` | `2000` (`dim_date = 60`, `mart_finops_daily = 1218`) |
| **Batch 2 (Qualidade & Idempotência)** | Incremental + retries + dados sujos | `+355` eventos (`300` válidos, `25` retries duplicados, `30` sujos) | `2355` (`2` arquivos) | `2300` (`2300` distintos) | `30` | `2300` |
| **Batch 3 (Schema Evolution & `_rescued_data`)** | Novas colunas + tipos quebrados | `+310` eventos (`300` com `cached_tokens`/`reasoning_tokens`, `10` malformados) | `2665` (`3` arquivos, `10` em `_rescued_data`) | `2600` | `40` (`30` do B2 + `10` do B3) | `2600` (gasto total **USD 27.63**) |

Os detalhes que mais importaram em cada execução:

1. **Batch 1 (Base):** Subiu os 2.000 eventos iniciais junto dos catálogos de 6 modelos e 5 times, populando a fato com `2000` linhas, `dim_date` com `60` dias e `mart_finops_daily` com `1218` combinações diárias por time e modelo.
2. **Batch 2 (Qualidade & Idempotência):** Ao soltar apenas o segundo arquivo JSON no Volume, o Auto Loader leu só o arquivo novo (`source_files = 2`, Bronze foi de `2000` para `2355`). Na Silver, o `dropDuplicates(["request_id"])` barrou os `25` retries duplicados mantendo `2300` registros distintos, enquanto as expectations desviaram exatamente os `30` registros inválidos para `llm_requests_quarantine`:
   - `10` por `invalid_latency_ms`
   - `10` por `invalid_input_tokens`
   - `10` por `invalid_or_unknown_model_id; invalid_output_tokens`
   - A camada Gold permaneceu íntegra em `2300` linhas.
3. **Batch 3 (Schema Evolution & `_rescued_data`):** O terceiro arquivo trouxe duas colunas novas (`cached_tokens` e `reasoning_tokens`) e `10` eventos com strings no lugar de números (`"corrupted_value"` em `input_tokens` e `"NaN_error"` em `latency_ms`). O Auto Loader detectou as colunas novas, o Lakeflow disparou a recuperação automática de `SCHEMA_CHANGE` e concluiu com `TERMINATED SUCCESS` **sem nenhuma intervenção manual**. No fim:
   - Bronze chegou a `2665` linhas (`3` arquivos), com `10` linhas capturadas em `_rescued_data`.
   - Quarentena somou `40` linhas (`30` do Batch 2 + `10` com motivo `rescued_data_present` no Batch 3).
   - Silver e Gold fecharam sincronizados em `2600` requisições válidas, sendo `194` linhas com `cached_tokens > 0`, `127` linhas com `reasoning_tokens > 0` e gasto acumulado de **USD 27.63**.

---

## AI/BI Genie na Prática

Não basta ter tabela Gold se o time de negócio ou FinOps precisa abrir ticket para escrever SQL. Configurei o **LLM FinOps & Observability Assistant** no AI/BI Genie ([`genie/instructions.md`](genie/instructions.md) e [`genie/genie_space.json`](genie/genie_space.json)) e validei **12/12 queries SQL certificadas** ([`genie/certified_queries.sql`](genie/certified_queries.sql)) diretamente contra `workspace.llm_finops_gold`.

Três perguntas reais que testei ao vivo no Genie e o que ele retornou:

1. **Distribuição de gasto por provedor**
   - *Pergunta:* `"Quanto gastamos por provedor e qual a participação percentual de cada um?"`
   - *Resultado real:* **Anthropic** USD 13.18 (`47.69%`), **OpenAI** USD 8.02 (`29.02%`) e **Google** USD 6.44 (`23.29%`).

2. **Latência média e P95 sem armadilha de agregação**
   - *Pergunta:* `"Qual a latência média e P95 por modelo considerando apenas chamadas bem-sucedidas?"`
   - *Comportamento verificado:* Em vez de cometer o erro clássico de tirar média do `p95_latency_ms` pré-agregado da `mart_finops_daily`, o Genie seguiu as instruções do espaço, roteou a consulta para `fct_llm_requests`, filtrou `status = 'success'` e aplicou `PERCENTILE_CONT(0.95)` (ex.: **Gemini 2.5 Pro** com P95 de `4,336.3 ms`).

3. **Eficiência real: custo por resposta bem avaliada**
   - *Pergunta:* `"Qual modelo tem o menor custo por resposta bem avaliada (feedback positivo)?"`
   - *Resultado real:* **Gemini 2.5 Flash** (tier `fast`) liderou com **USD 0.0034** por feedback positivo (`USD 0.50` de gasto total dividido por `149` avaliações positivas).

---

## Por dentro do Genie:

Para ver como o espaço responde a uma pergunta composta (misturando FinOps e qualidade na mesma interação), testei o seguinte prompt direto na interface do **AI/BI Genie**:

> *"Qual o custo de LLM por time e por departamento desde o inicio do ano? Como tem sido a taxa de aprovacao?"*

A partir dessa única pergunta em linguagem natural, o Genie consultou a camada Gold seguindo as regras configuradas em `genie/instructions.md` (calculando a taxa de aprovação apenas sobre respostas avaliadas e mantendo os custos em USD), gerou gráficos interativos e entregou um resumo executivo com os principais destaques:

- **Custo e taxa de aprovação por time:** o time **Data & BI Intelligence** liderou o gasto com **USD 6.10** (`547` requisições), seguido por **Growth & Content** (**USD 5.83**) e **Customer Support AI** (**USD 5.61**), mantendo a taxa de aprovação consistente acima de 70% em todos os times.

![Custo e Taxa de Aprovação por Time no AI/BI Genie](docs/assets/genie_custo_taxa_aprovacao_time.jpg)

- **Visão consolidada por departamento:** **Data Platform** (**USD 6.10**) e **Marketing** (**USD 5.83**) aparecem no topo, com custo médio por requisição muito próximo entre áreas (entre **USD 0.0100** e **USD 0.0112**).

![Custo Total por Departamento no AI/BI Genie](docs/assets/genie_custo_departamento.png)

- **Destaques de aprovação e insights automáticos:** **Fraud & Risk Analytics** (`72.9%`) e **Developer Platform** (`72.46%`) lideraram em qualidade percebida, com variação total de apenas `2.86` pontos percentuais entre o melhor e o pior time.

![Destaques de Aprovação e Insights no AI/BI Genie](docs/assets/genie_destaques_aprovacao_insights.jpg)

---

## Estrutura do Repositório

```text
.
├── databricks.yml                  # Definição do Databricks Asset Bundle (variáveis e target dev)
├── pyproject.toml                  # Configuração do projeto Python e pytest
├── data_generator/                 # Gerador determinístico de lotes (Batch 1, 2 e 3) e regras de custo
├── docs/                           # Documentação técnica aprofundada (Architecture Decision Records)
├── genie/                          # Instruções, benchmark questions e SQLs certificados do AI/BI Genie
├── resources/                      # Manifestos DAB do pipeline Lakeflow e do job agendado
├── src/
│   ├── setup/                      # DDL do Unity Catalog (schemas e Managed Volume)
│   └── pipelines/                  # Bronze (Auto Loader), Silver (SDP/Expectations), Gold (Star Schema SQL)
└── tests/                          # Testes unitários da lógica FinOps e geração de batches
```

---

## Documentação Aprofundada

Se quiser entender o racional por trás de cada escolha arquitetural do projeto:

- **[`docs/DECISIONS.md`](docs/DECISIONS.md)**: Architecture Decision Records (ADRs) com o contexto e a decisão técnica de cada camada (Free Edition Serverless, Auto Loader, Lakeflow SDP com quarentena, Star Schema + Liquid Clustering e curadoria do Genie).

---

## Como Reproduzir

### Pré-requisitos

- Conta no **Databricks** (testado no **Databricks Free Edition** com Serverless Compute e SQL Warehouse habilitados)
- **Databricks CLI** autenticada e **Python 3.10+**

### Passo a passo

1. **Autentique o Databricks CLI e ajuste seu Warehouse ID** (se necessário em [`databricks.yml`](databricks.yml)):

   ```bash
   databricks configure
   ```

2. **Crie os schemas e o Managed Volume no Unity Catalog:**
   Execute o script [`src/setup/unity_catalog_setup.sql`](src/setup/unity_catalog_setup.sql) no SQL Editor do Databricks (usando o catálogo `workspace`).

3. **Gere os arquivos locais e envie o Batch 1 para o Volume:**

   ```bash
   python data_generator/generate_batch.py --batch 1
   databricks fs cp data_output/models/models.csv dbfs:/Volumes/workspace/llm_finops_landing/raw_files/models/models.csv
   databricks fs cp data_output/teams/teams.csv dbfs:/Volumes/workspace/llm_finops_landing/raw_files/teams/teams.csv
   databricks fs cp data_output/llm_requests/llm_requests_batch_01.json dbfs:/Volumes/workspace/llm_finops_landing/raw_files/llm_requests/llm_requests_batch_01.json
   ```

4. **Faça o deploy do bundle e rode o pipeline:**

   ```bash
   databricks bundle deploy
   databricks bundle run llm_finops_pipeline_job
   ```

5. **(Opcional) Simule os Batches 2 e 3 incrementalmente:**
   Gere e suba um lote por vez (`--batch 2` e depois `--batch 3`), disparando `databricks bundle run llm_finops_pipeline_job` após cada upload para observar a deduplicação, a quarentena e a evolução automática de schema:

   ```bash
   python data_generator/generate_batch.py --batch 2
   databricks fs cp data_output/llm_requests/llm_requests_batch_02.json dbfs:/Volumes/workspace/llm_finops_landing/raw_files/llm_requests/llm_requests_batch_02.json
   databricks bundle run llm_finops_pipeline_job

   python data_generator/generate_batch.py --batch 3
   databricks fs cp data_output/llm_requests/llm_requests_batch_03.json dbfs:/Volumes/workspace/llm_finops_landing/raw_files/llm_requests/llm_requests_batch_03.json
   databricks bundle run llm_finops_pipeline_job
   ```

6. **(Opcional) Rode os testes unitários e o runner de benchmarks do Genie:**

   ```bash
   python -m unittest discover -s tests -v
   python genie/run_benchmarks.py --dry-run
   # Para executar os 12 benchmarks reais contra o SQL Warehouse:
   python genie/run_benchmarks.py --warehouse-id f11a1cd5d28bb67d --profile DEFAULT
   ```
