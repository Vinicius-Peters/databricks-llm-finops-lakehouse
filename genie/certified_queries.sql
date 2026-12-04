-- =============================================================================
-- Certified FinOps Queries for Databricks Genie Space
-- Schema: workspace.llm_finops_gold
-- =============================================================================

-- -----------------------------------------------------------------------------
-- 1. Uso de Orçamento Mensal por Time (Monthly Spend vs Budget by Team)
-- -----------------------------------------------------------------------------
SELECT
    CAST(DATE_TRUNC('MONTH', m.full_date) AS DATE) AS billing_month,
    m.team_name,
    m.department,
    ROUND(MAX(m.monthly_budget_usd), 2) AS monthly_budget_usd,
    ROUND(SUM(m.total_cost_usd), 2) AS monthly_spend_usd,
    ROUND(
        SUM(m.total_cost_usd) * 100.0 / NULLIF(MAX(m.monthly_budget_usd), 0),
        2
    ) AS budget_utilization_pct,
    ROUND(MAX(m.monthly_budget_usd) - SUM(m.total_cost_usd), 2) AS remaining_budget_usd
FROM workspace.llm_finops_gold.mart_finops_daily AS m
GROUP BY
    CAST(DATE_TRUNC('MONTH', m.full_date) AS DATE),
    m.team_name,
    m.department
ORDER BY
    billing_month DESC,
    budget_utilization_pct DESC;


-- -----------------------------------------------------------------------------
-- 2. Custo por Resposta Bem Avaliada por Modelo (Cost per Positive Feedback)
-- -----------------------------------------------------------------------------
SELECT
    m.provider,
    m.model_name,
    m.tier,
    ROUND(SUM(m.total_cost_usd), 2) AS total_cost_usd,
    SUM(m.positive_feedback_count) AS positive_feedback_count,
    SUM(m.negative_feedback_count) AS negative_feedback_count,
    ROUND(
        SUM(m.positive_feedback_count) * 100.0
        / NULLIF(SUM(m.positive_feedback_count + m.negative_feedback_count), 0),
        2
    ) AS positive_feedback_rate_pct,
    ROUND(
        SUM(m.total_cost_usd) / NULLIF(SUM(m.positive_feedback_count), 0),
        4
    ) AS cost_per_positive_feedback_usd
FROM workspace.llm_finops_gold.mart_finops_daily AS m
GROUP BY
    m.provider,
    m.model_name,
    m.tier
ORDER BY
    cost_per_positive_feedback_usd ASC;


-- -----------------------------------------------------------------------------
-- 3. Latência P95 e P50 por Modelo em Chamadas Bem-Sucedidas (status = 'success')
-- -----------------------------------------------------------------------------
SELECT
    dm.provider,
    dm.model_name,
    dm.tier,
    COUNT(*) AS success_requests,
    ROUND(AVG(r.latency_ms), 2) AS avg_latency_ms,
    ROUND(
        PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY r.latency_ms),
        2
    ) AS p50_latency_ms,
    ROUND(
        PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY r.latency_ms),
        2
    ) AS p95_latency_ms
FROM workspace.llm_finops_gold.fct_llm_requests AS r
INNER JOIN workspace.llm_finops_gold.dim_models AS dm
    ON r.model_id = dm.model_id
WHERE
    r.status = 'success'
GROUP BY
    dm.provider,
    dm.model_name,
    dm.tier
ORDER BY
    p95_latency_ms DESC;


-- -----------------------------------------------------------------------------
-- 4. Tendência Semanal de Custo (Weekly Cost Trend)
-- -----------------------------------------------------------------------------
SELECT
    CAST(DATE_TRUNC('WEEK', m.full_date) AS DATE) AS week_start_date,
    SUM(m.total_requests) AS total_requests,
    SUM(m.total_tokens) AS total_tokens,
    ROUND(SUM(m.total_cost_usd), 2) AS total_cost_usd,
    ROUND(
        SUM(m.total_cost_usd) / NULLIF(SUM(m.total_requests), 0),
        6
    ) AS avg_cost_per_request_usd
FROM workspace.llm_finops_gold.mart_finops_daily AS m
GROUP BY
    CAST(DATE_TRUNC('WEEK', m.full_date) AS DATE)
ORDER BY
    week_start_date ASC;


-- -----------------------------------------------------------------------------
-- 5. Taxa de Erro e Timeout por Ambiente e Aplicação
-- -----------------------------------------------------------------------------
SELECT
    r.environment,
    r.application_name,
    COUNT(*) AS total_requests,
    COUNT_IF(r.status = 'error') AS error_requests,
    COUNT_IF(r.status = 'timeout') AS timeout_requests,
    ROUND(COUNT_IF(r.status = 'error') * 100.0 / NULLIF(COUNT(*), 0), 2) AS error_rate_pct,
    ROUND(COUNT_IF(r.status = 'timeout') * 100.0 / NULLIF(COUNT(*), 0), 2) AS timeout_rate_pct,
    ROUND(COUNT_IF(r.status != 'success') * 100.0 / NULLIF(COUNT(*), 0), 2) AS total_non_success_rate_pct
FROM workspace.llm_finops_gold.fct_llm_requests AS r
GROUP BY
    r.environment,
    r.application_name
ORDER BY
    total_non_success_rate_pct DESC,
    total_requests DESC;


-- -----------------------------------------------------------------------------
-- 6. Uso de Prompt Caching e Valor Bruto de Tokens em Cache por Modelo
-- -----------------------------------------------------------------------------
SELECT
    dm.provider,
    dm.model_name,
    COUNT(*) AS total_requests,
    SUM(r.input_tokens) AS total_input_tokens,
    SUM(r.cached_tokens) AS total_cached_tokens,
    ROUND(
        SUM(r.cached_tokens) * 100.0 / NULLIF(SUM(r.input_tokens), 0),
        2
    ) AS cache_hit_rate_pct,
    ROUND(SUM(r.cost_usd), 2) AS actual_cost_usd,
    ROUND(
        SUM((r.cached_tokens / 1000000.0) * dm.input_cost_per_1m),
        2
    ) AS cached_tokens_full_input_value_usd
FROM workspace.llm_finops_gold.fct_llm_requests AS r
INNER JOIN workspace.llm_finops_gold.dim_models AS dm
    ON r.model_id = dm.model_id
GROUP BY
    dm.provider,
    dm.model_name
ORDER BY
    total_cached_tokens DESC;


-- -----------------------------------------------------------------------------
-- 7. Top 10 Aplicações Mais Caras (Top Expensive Applications)
-- -----------------------------------------------------------------------------
SELECT
    r.application_name,
    r.environment,
    dt.team_name,
    dt.department,
    COUNT(*) AS total_requests,
    SUM(r.total_tokens) AS total_tokens,
    ROUND(SUM(r.cost_usd), 2) AS total_cost_usd,
    ROUND(AVG(r.cost_usd), 4) AS avg_cost_per_request_usd
FROM workspace.llm_finops_gold.fct_llm_requests AS r
INNER JOIN workspace.llm_finops_gold.dim_teams AS dt
    ON r.team_id = dt.team_id
GROUP BY
    r.application_name,
    r.environment,
    dt.team_name,
    dt.department
ORDER BY
    total_cost_usd DESC
LIMIT 10;


-- -----------------------------------------------------------------------------
-- 8. Participação de Gasto por Provedor (Provider Share of Spend)
-- -----------------------------------------------------------------------------
SELECT
    m.provider,
    SUM(m.total_requests) AS total_requests,
    SUM(m.total_tokens) AS total_tokens,
    ROUND(SUM(m.total_cost_usd), 2) AS total_cost_usd,
    ROUND(
        SUM(m.total_cost_usd) * 100.0
        / NULLIF(SUM(SUM(m.total_cost_usd)) OVER (), 0),
        2
    ) AS spend_share_pct
FROM workspace.llm_finops_gold.mart_finops_daily AS m
GROUP BY
    m.provider
ORDER BY
    total_cost_usd DESC;
