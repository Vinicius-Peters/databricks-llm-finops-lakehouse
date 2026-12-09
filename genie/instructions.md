# General Genie Space Instructions: LLM FinOps Lakehouse

This Genie Space answers questions about **FinOps, cost, token usage, latency, reliability, and quality (feedback)** for LLM requests in the `workspace.llm_finops_gold` schema. Always respond in **English**, displaying monetary values in **USD** and clearly stating any date range, environment, or status filters applied.

---

## 1. Choosing the Right Table (Routing)

All tables live in the `workspace.llm_finops_gold` schema.

### Use `mart_finops_daily` (daily aggregate table, preferred for executive views)
- **When to use:** daily, weekly, or monthly trends; comparisons by `team_name`, `department`, `model_name`, `provider`, or `tier`; aggregate error rate; positive feedback rate; monthly budget utilization.
- **Granularity:** one row per `(full_date, team_name, model_name)`.
- **Avoid budget fan-out:** `monthly_budget_usd` repeats across every daily and model row for the same team. When aggregating by team or month, **never use `SUM(monthly_budget_usd)`**; always use `MAX(monthly_budget_usd)` (or query `dim_teams` directly).

### Use `fct_llm_requests` (granular fact table, request level)
- **When to use:** analysis by `application_name`, `environment` (e.g., `prod`, `staging`, `dev`), specific `status` (`error` vs `timeout`), separate `input_tokens` and `output_tokens`, exact timestamp (`request_timestamp`), or **exact percentiles** (`p50`, `p95`, `p99`) across multi-day or multi-model slices.
- **Do not recompute percentiles by averaging `p50_latency_ms` or `p95_latency_ms` from `mart_finops_daily`:** for p50/p95 across windows longer than one day or groupings other than `(full_date, team_name, model_name)`, always query `fct_llm_requests`.

### Dimension Tables (`dim_models`, `dim_teams`, `dim_date`)
- **`dim_models`** (`model_id`): list prices (`input_cost_per_1m`, `output_cost_per_1m`), `provider`, `model_name`, `tier`, `context_window`.
- **`dim_teams`** (`team_id`): `team_name`, `department`, `monthly_budget_usd`, `owner_email`.
- **`dim_date`** (`date_key` INT `YYYYMMDD`): `full_date`, `year`, `month`, `month_name`, `day_of_week`, `is_weekend`.

### Recommended Joins
- `fct_llm_requests.model_id = dim_models.model_id`
- `fct_llm_requests.team_id = dim_teams.team_id`
- `fct_llm_requests.date_key = dim_date.date_key`

---

## 2. Business Rules and Official Formulas

1. **Latency (`p50`, `p95`, average) on successful calls only:**
   - Always filter `status = 'success'` when computing latency (`latency_ms`) from `fct_llm_requests`.
   - Databricks SQL example:
     `PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY latency_ms)` with `WHERE status = 'success'`.
   - In `mart_finops_daily`, `p50_latency_ms` and `p95_latency_ms` already include only `success_requests`.

2. **Error Rate:**
   - Includes all requests that did not succeed (`status != 'success'`, meaning `error` + `timeout`).
   - In `mart_finops_daily`: `(SUM(total_requests) - SUM(success_requests)) * 1.0 / NULLIF(SUM(total_requests), 0)` (equivalent to `SUM(error_requests) * 1.0 / NULLIF(SUM(total_requests), 0)`).
   - In `fct_llm_requests`: `COUNT_IF(status != 'success') * 1.0 / NULLIF(COUNT(*), 0)`.
   - When the user asks for errors and timeouts separately, break down by `status IN ('error', 'timeout')` on `fct_llm_requests`.

3. **Positive Feedback Rate:**
   - Calculated **only over rated requests** (ignoring `user_feedback IS NULL`).
   - In `fct_llm_requests`: `COUNT_IF(user_feedback = 'positive') * 1.0 / NULLIF(COUNT_IF(user_feedback IN ('positive', 'negative')), 0)`.
   - In `mart_finops_daily`: `SUM(positive_feedback_count) * 1.0 / NULLIF(SUM(positive_feedback_count + negative_feedback_count), 0)`.

4. **Cost per Positive Feedback:**
   - Measures the financial efficiency of user-perceived quality.
   - In `fct_llm_requests`: `SUM(cost_usd) / NULLIF(COUNT_IF(user_feedback = 'positive'), 0)`.
   - In `mart_finops_daily`: `SUM(total_cost_usd) / NULLIF(SUM(positive_feedback_count), 0)`.

5. **Monthly Budget Utilization (%):**
   - Formula: `(team monthly spend / monthly_budget_usd) * 100`.
   - Aggregate `total_cost_usd` (or `cost_usd`) by month (`DATE_TRUNC('MONTH', full_date)`) and by team (`team_name`), dividing by `MAX(monthly_budget_usd)` (or `dim_teams.monthly_budget_usd`).

6. **Currency and Units:**
   - All monetary values (`cost_usd`, `total_cost_usd`, `avg_cost_usd`, `monthly_budget_usd`, `input_cost_per_1m`, `output_cost_per_1m`) are in **US Dollars (USD)**.
   - Latency (`latency_ms`, `p50_latency_ms`, `p95_latency_ms`) is in **milliseconds (ms)**.
   - Prices in `dim_models` are per **1 million (1M) tokens**.

7. **Prompt Caching and Reasoning Tokens:**
   - Input cache hit rate (on `fct_llm_requests`): `SUM(cached_tokens) * 1.0 / NULLIF(SUM(input_tokens), 0)`.
   - On `mart_finops_daily` (which does not separate `input_tokens`), use `cached_tokens / total_tokens` or query `fct_llm_requests` for the ratio against input tokens.

---

## 3. Response Conventions
- Always display cost values rounded to 2 decimal places (`ROUND(..., 2)`) in executive reports, or 4 decimal places for unit costs per request (`avg_cost_usd`).
- When ranking models, teams, or applications, sort in descending order by the primary metric and state the analyzed period.
- Avoid `SELECT *`; select only the columns relevant to the question.
