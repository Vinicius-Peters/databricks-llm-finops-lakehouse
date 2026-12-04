# Architecture Decision Records (ADRs) — Databricks LLM FinOps Lakehouse

Este documento registra as seis decisões arquiteturais centrais do projeto **Databricks LLM FinOps Lakehouse**. O objetivo não é apenas listar o que foi implementado, mas explicar **o contexto, as alternativas descartadas e os trade-offs reais** que justificam cada escolha — útil tanto para manutenção quanto para discussões técnicas e entrevistas de Engenharia de Dados.

---

## ADR-01: Databricks Free Edition (Serverless + Managed Volumes) vs. Azure Databricks PAYG + ADLS Gen2

- **Status:** Aceita
- **Contexto:** O projeto precisava rodar um pipeline Lakehouse completo na nuvem — com Unity Catalog, ingestão incremental via Auto Loader (`cloudFiles`), Lakeflow Spark Declarative Pipelines, Serverless SQL Warehouse e AI/BI Genie — sem gerar surpresas na fatura nem travar em limites de cota de assinatura gratuita de cloud.
- **Decisão:** Adotar o **Databricks Free Edition** com computação **100% Serverless** (`serverless: true` no pipeline, `performance_target: STANDARD` no job e `Serverless Starter Warehouse` `f11a1cd5d28bb67d`) e **Unity Catalog Managed Volumes** (`workspace.llm_finops_landing.raw_files`) como landing zone.
- **Alternativas Descartadas:**
  - *Azure Databricks Pay-As-You-Go + ADLS Gen2 (Storage Account + Service Principal + Access Connector):* descartado por exigir provisionamento de infraestrutura externa, gerar custo recorrente (estimado em ~USD 10–20 para testes e experimentação contínua) e frequentemente esbarrar em cotas restritas de vCPUs em contas Azure Free Trial para clusters Spark clássicos.
  - *Docker local com PySpark / Delta Lake OSS:* descartado porque não permite exercitar Unity Catalog nativo, Managed Volumes, Lakeflow Declarative Pipelines gerenciados, DABs nem AI/BI Genie em ambiente real de plataforma.
- **Trade-offs & Porquês:**
  - **Prós:** Custo zero ($0), zero gerenciamento de VMs/redes/credenciais de storage (IAM/SPN), início instantâneo com Serverless e **portabilidade de código de 100%** — basta trocar a variável `LANDING_BASE_PATH` / Volume externo (`abfss://` ou `s3://`) em `databricks.yml` e `src/pipelines/bronze_autoloader.py` para migrar o mesmo Auto Loader para Azure ou AWS em produção.
  - **Contras aceitos:** Limitações de ambiente compartilhado/free (ausência de controle granular de VPC/Private Link e clusters clássicos customizados), irrelevantes para este escopo analítico porque toda a carga roda em Serverless.

---

## ADR-02: Domínio FinOps & Observabilidade de LLMs + Gerador Sintético em 3 Lotes Progressivos vs. Dataset Estático (Kaggle/Olist)

- **Status:** Aceita
- **Contexto:** Projetos de portfólio baseados em CSVs estáticos (como Olist ou vendas de e-commerce do Kaggle) costumam virar pipelines batch únicos (`overwrite`), que não demonstram na prática como um Lakehouse se comporta diante de arquivos chegando ao longo do tempo, reenvios duplicados, linhas corrompidas e evolução de schema.
- **Decisão:** Construir o projeto no domínio de **FinOps e Observabilidade de LLMs** (monitoramento de custo por token, latência P50/P95, erros/timeouts, feedback e orçamentos por time) aliado a um **gerador sintético determinístico (`seed=42`) em 3 lotes progressivos** em [generate_batch.py](file:///B:/PROJETOS/databricks-llm-finops-lakehouse/data_generator/generate_batch.py) e [finops_utils.py](file:///B:/PROJETOS/databricks-llm-finops-lakehouse/data_generator/finops_utils.py).
- **Alternativas Descartadas:**
  - *Dataset público estático (Kaggle/Olist/NYC Taxi):* descartado por ser um "snapshot congelado", sem evolução temporal de contrato de JSON e sem falhas realistas de telemetria de API.
  - *Consumo de APIs reais de LLM em tempo real para gerar dados:* descartado pelo custo desnecessário de tokens apenas para popular telemetria e pela falta de reprodutibilidade determinística para testes automatizados.
- **Trade-offs & Porquês:**
  - **Prós:** Os 3 lotes foram desenhados cirurgicamente para provar quatro capacidades de engenharia em execução real:
    1. **Lote 1 (`llm_requests_batch_01.json`, 2.000 eventos):** carga inicial limpa cobrindo 60 dias, 6 modelos (`Google`, `OpenAI`, `Anthropic`) e 5 times internos.
    2. **Lote 2 (`llm_requests_batch_02.json`, +355 eventos):** 300 válidos + **25 duplicatas exatas** do Lote 1 (prova deduplicação) + **30 registros sujos** divididos em 3 tipos de falha (latência negativa `-150`, `input_tokens` nulo e `model_id = "unknown-model-99"` com `output_tokens = -50`).
    3. **Lote 3 (`llm_requests_batch_03.json`, +310 eventos):** 300 eventos com **Schema Evolution real** adicionando `cached_tokens` (desconto de 50% no cálculo de custo) e `reasoning_tokens`, mais **10 registros malformados** com strings em campos numéricos para acionar `_rescued_data`.
  - **Contras aceitos:** Os padrões estatísticos são sintéticos (não representam tráfego orgânico de uma empresa específica), mas o código de cálculo (`calculate_cost_usd`) e as validações são cobertos por testes unitários em [test_finops_logic.py](file:///B:/PROJETOS/databricks-llm-finops-lakehouse/tests/test_finops_logic.py).

---

## ADR-03: Auto Loader (`cloudFiles`) com `schemaEvolutionMode=addNewColumns` e `_rescued_data` vs. Leitura Batch `spark.read.json`

- **Status:** Aceita
- **Contexto:** Arquivos NDJSON de telemetria e CSVs de catálogos chegam incrementalmente no Volume `/Volumes/workspace/llm_finops_landing/raw_files`. Além disso, provedores de LLM lançam novas métricas no payload (como `cached_tokens` e `reasoning_tokens` no Lote 3) e eventuais bugs de serialização enviam tipos inválidos.
- **Decisão:** Padronizar toda a camada Bronze em [bronze_autoloader.py](file:///B:/PROJETOS/databricks-llm-finops-lakehouse/src/pipelines/bronze_autoloader.py) usando **Auto Loader (`spark.readStream.format("cloudFiles")`)** com:
  - `cloudFiles.schemaEvolutionMode = "addNewColumns"`
  - `cloudFiles.inferColumnTypes = "true"`
  - `rescuedDataColumn = "_rescued_data"`
  - Colunas de linhagem técnica: `_ingested_at` e `_source_file` (`_metadata.file_path`).
- **Alternativas Descartadas:**
  - *`spark.read.json(...)` em modo batch com `overwrite` ou lista manual de arquivos:* descartado porque obriga a reprocessar todo o histórico a cada execução ou exige controle artesanal de quais arquivos já foram lidos; além disso, falha ou descarta campos quando o schema muda entre lotes.
  - *`schemaEvolutionMode = "failOnNewColumns"` ou schema rígido sem `_rescued_data`:* descartado porque qualquer novo campo no Lote 3 derrubaria o pipeline produtivo e qualquer string num campo inteiro quebraria o parse do arquivo inteiro.
- **Trade-offs & Porquês:**
  - **Prós:** Processamento incremental **exactly-once** gerenciado por checkpoint do Structured Streaming (reprocessar o pipeline sem novos arquivos não duplica nada); detecção automática de novas colunas na Bronze (`SCHEMA_CHANGE` tratado pelo Lakeflow) e preservação integral de dados que não bateram com o tipo inferido dentro de `_rescued_data` para auditoria posterior.
  - **Contras aceitos:** Exige cuidado na Silver para lidar com colunas que podem ainda não existir antes do primeiro arquivo evoluído chegar (resolvido com helpers defensivos como `_optional_token_col` em [silver_expectations.py](file:///B:/PROJETOS/databricks-llm-finops-lakehouse/src/pipelines/silver_expectations.py)) e provoca um reinício automático controlado no primeiro lote que introduz novas colunas.

---

## ADR-04: Lakeflow Spark Declarative Pipelines + Tabela de Quarentena vs. Notebooks Imperativos + Drop Silencioso

- **Status:** Aceita
- **Contexto:** Em pipelines de dados de FinOps, simplesmente deletar linhas inválidas com `.filter(...)` ou `@dp.expect_or_drop` sem rastreabilidade cria um problema clássico: o financeiro ou a engenharia pergunta "por que 40 requisições sumiram da contagem?" e não há evidência para responder. Por outro lado, falhar o pipeline inteiro (`expect_or_fail`) por causa de 1 registro malformado trava toda a observabilidade.
- **Decisão:** Implementar a orquestração declarativa com **Lakeflow Spark Declarative Pipelines** (`from pyspark import pipelines as dp`, `serverless: true`), combinando:
  - `@dp.expect_all_or_drop(LLM_REQUEST_QUALITY_RULES)` na tabela limpa `workspace.llm_finops_silver.llm_requests` (com `dropDuplicates(["request_id"])`);
  - Uma tabela gêmea de **Quarentena** (`workspace.llm_finops_silver.llm_requests_quarantine`) alimentada pela mesma transformação base `_prepare_llm_requests_stream()`, gravando `quarantine_reason` concatenado (ex.: `invalid_or_unknown_model_id; invalid_output_tokens`, `invalid_latency_ms; rescued_data_present`) e `quarantined_at`.
- **Alternativas Descartadas:**
  - *Notebooks Python/SQL imperativos encadeados manualmente em um Job:* descartado porque obriga a escrever lógica manual de `MERGE`, gerenciamento de ordem DAG entre Bronze → Silver → Gold, checkpoints e controle de concorrência.
  - *Apenas `@dp.expect_or_drop` sem tabela de quarentena:* descartado porque, embora proteja a Gold, descarta silenciosamente os registros problemáticos sem permitir reprocessamento ou diagnóstico dos motivos por arquivo de origem (`_source_file`).
- **Trade-offs & Porquês:**
  - **Prós:** O grafo de dependências (`bronze` → `silver` → `gold`) é inferido declarativamente; as 7 regras de qualidade ficam centralizadas no dicionário `LLM_REQUEST_QUALITY_RULES`; a Silver limpa garante unicidade por `request_id` e aplica o desconto de 50% sobre `cached_tokens` com clamping seguro; e a quarentena oferece auditoria completa de cada rejeição.
  - **Contras aceitos:** A tabela de quarentena lê a mesma fonte streaming da Bronze e aplica `_prepare_llm_requests_stream()` em um segundo ramo do DAG, adicionando um pequeno custo computacional em troca de governança e auditabilidade explícitas.

---

## ADR-05: Star Schema + `mart_finops_daily` + Comentários no Unity Catalog + `column_configs` no AI/BI Genie

- **Status:** Aceita
- **Contexto:** Uma camada Gold bem modelada para analistas SQL ainda pode induzir um assistente de Text-to-SQL (AI/BI Genie) a erros sutis de negócio — principalmente somar um orçamento mensal repetido em múltiplas linhas diárias (**fan-out**) ou calcular "média de P95" em cima de uma tabela já agregada por dia.
- **Decisão:** Construir a Gold em [gold_finops_model.sql](file:///B:/PROJETOS/databricks-llm-finops-lakehouse/src/pipelines/gold_finops_model.sql) como um **Star Schema** (`dim_models`, `dim_teams`, `dim_date`, `fct_llm_requests`) **mais** uma tabela agregada executiva (`mart_finops_daily`), acompanhados de:
  1. **Comentários ricos de tabela e coluna no Unity Catalog** (incluindo unidade em USD/ms e regras de cálculo);
  2. **Instruções explícitas de roteamento** em [instructions.md](file:///B:/PROJETOS/databricks-llm-finops-lakehouse/genie/instructions.md), 8 queries certificadas em [certified_queries.sql](file:///B:/PROJETOS/databricks-llm-finops-lakehouse/genie/certified_queries.sql) e metadados `column_configs` em [genie_space.json](file:///B:/PROJETOS/databricks-llm-finops-lakehouse/genie/genie_space.json) (com sinônimos em português, `enable_entity_matching: true` e `enable_format_assistance: true`, ordenados alfabeticamente por `column_name` conforme exigência da API do Genie).
- **Alternativas Descartadas:**
  - *Expor apenas uma One Big Table (OBT) desnormalizada para o Genie:* descartado porque mistura granularidades (orçamento mensal por time vs. evento por requisição) e dificulta queries de catálogo/dimensão limpas e percentis corretos.
  - *Expor apenas a tabela fato e as dimensões sem `mart_finops_daily`:* descartado porque perguntas executivas simples (gasto diário por provedor/time, taxa de feedback, tendência mensal) ficariam repetindo joins e `COUNT_IF` desnecessariamente.
- **Trade-offs & Porquês:**
  - **Prós:** Separação clara de responsabilidades:
    - `mart_finops_daily` (granularidade `full_date × team_name × model_name`) acelera visão executiva e traz `p50_latency_ms` e `p95_latency_ms` pré-calculados apenas sobre `status = 'success'`.
    - `fct_llm_requests` (granularidade por `request_id`) responde por `application_name`, `environment` (`prod`/`staging`), quebra `error` vs. `timeout`, e cálculo exato de `PERCENTILE_CONT(0.95)` em recortes multi-dia ou multi-modelo (evitando o erro matemático de tirar média de percentis diários).
    - As instruções do Genie explicitam que `monthly_budget_usd` se repete na `mart_finops_daily` e deve ser agregado com `MAX(monthly_budget_usd)` (ou via `dim_teams`), bloqueando fan-out de orçamento.
  - **Contras aceitos:** Manter duas superfícies de consumo (`mart_finops_daily` e `fct_llm_requests`) exige documentação semântica disciplinada para o Genie escolher a tabela certa — exatamente o que foi mitigado e validado com 12 benchmarks SQL na Wave 5.

---

## ADR-06: Databricks Asset Bundles (DABs) + GitHub Issues em 6 Waves vs. Configuração Manual na UI

- **Status:** Aceita
- **Contexto:** Pipelines e Jobs criados clicando manualmente na interface web do Databricks não são versionáveis, não têm code review e quebram facilmente ao tentar reproduzir o ambiente em outro catálogo ou workspace. Além disso, o desenvolvimento envolvia frentes distintas (gerador de dados, pipeline Lakeflow, assets do Genie e documentação).
- **Decisão:** Definir toda a infraestrutura de dados e execução como código usando **Databricks Asset Bundles (DABs)** — [databricks.yml](file:///B:/PROJETOS/databricks-llm-finops-lakehouse/databricks.yml), [llm_finops.pipeline.yml](file:///B:/PROJETOS/databricks-llm-finops-lakehouse/resources/llm_finops.pipeline.yml) e [llm_finops.job.yml](file:///B:/PROJETOS/databricks-llm-finops-lakehouse/resources/llm_finops.job.yml) — e organizar a entrega no GitHub em **11 Issues distribuídas em 6 Waves**, permitindo execução paralela com subagentes em diretórios isolados na Wave 2.
- **Alternativas Descartadas:**
  - *Criar pipeline, job e variáveis clicando na UI do Databricks:* descartado por falta de rastreabilidade no Git, impossibilidade de validação estática (`databricks bundle validate`) e risco de drift entre código local e workspace.
  - *Desenvolvimento monolítico sequencial sem escopo isolado:* descartado porque atrasaria a entrega de componentes independentes (`data_generator/`, `src/pipelines/`, `genie/`) que só dependiam do contrato de schemas definido na Wave 1.
- **Trade-offs & Porquês:**
  - **Prós:** Parametrização limpa de `catalog`, `landing_schema`, `bronze_schema`, `silver_schema`, `gold_schema`, `volume_name` e `warehouse_id` no target `dev`; validação pré-deploy via CLI; deploy reprodutível com `databricks bundle deploy`; e paralelização segura na Wave 2 (três frentes sem conflito de arquivos) guiada por issues rastreáveis no repositório.
  - **Contras aceitos:** No target `dev` em `mode: development`, o DAB prefixa recursos em ambiente de desenvolvimento e exige atenção ao sincronismo entre `databricks.yml` e objetos já existentes (como o Genie Space, criado via CLI usando `genie/genie_space.json`).
