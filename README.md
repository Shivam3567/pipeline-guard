# Pipeline Guard

[![CI](https://github.com/Shivam3567/pipeline-guard/actions/workflows/ci.yml/badge.svg)](https://github.com/Shivam3567/pipeline-guard/actions/workflows/ci.yml)
[![Python 3.10+](https://img.shields.io/badge/python-3.10%2B-blue)](https://www.python.org/)
[![License: MIT](https://img.shields.io/badge/license-MIT-green)](LICENSE)

A self-checking **PySpark + Delta Lake medallion pipeline** for IPL cricket data,
with a **25-check data-quality framework** that records every result to an
append-only audit trail and stops the run on critical failures, plus an
**LLM-powered natural-language → SQL assistant** over the Gold layer whose SQL is
validated before it is allowed to execute.

Everything runs locally with `pip install -e ".[dev]"` and the same package runs on
Databricks through thin notebooks. No placeholders, no pseudo-code, no paid
service required.

---

## What it demonstrates

- **Bronze → Silver → Gold** Delta pipeline over all three required source
  formats: CSV (`matches.csv`), Parquet (`deliveries.parquet`) and JSON
  (`players.json`).
- **Ten data-quality families, 25 checks** — completeness, uniqueness, validity
  (range + accepted values), foreign-key consistency, team-pairing consistency,
  freshness, schema drift, and source→Bronze / Bronze→Silver reconciliation.
- **Configurable criticality**: a critical check aborts the pipeline and exits
  `1`; warnings are recorded and the run continues.
- **Audit trail** in `pipeline_runs` and `pipeline_run_checks`, always appended,
  never overwritten.
- **Business-ready Gold SQL** written as reviewed `.sql` assets using named CTEs
  and window functions (top scorers, bowler economy, running team wins,
  de-duplication, season summary).
- **Guardrailed NL→SQL assistant** with a table allowlist, SELECT-only
  validation, PII-safe prompts, a hard row cap, and pluggable free providers
  (Groq / OpenAI / Ollama), plus a deterministic credential-free `offline`
  fallback.
- **20-question execution-accuracy evaluation** with JSON + Markdown reports.
- **111 tests**, `ruff` clean, and a GitHub Actions workflow that boots real
  Spark + Delta.

---

## Architecture

```mermaid
flowchart LR
    subgraph Sources
        M[matches.csv]
        D[deliveries.csv<br/>converted to Parquet]
        P[players.json]
        T[team_aliases.csv]
    end

    subgraph Lakehouse["Delta lakehouse"]
        B[(Bronze<br/>raw + lineage)]
        S[(Silver<br/>typed, canonical, deduped)]
        G[(Gold<br/>5 SQL tables)]
    end

    DQ{{25 DQ checks<br/>10 families}}
    AUD[(audit<br/>pipeline_runs<br/>pipeline_run_checks)]
    AI[NL to SQL assistant<br/>guardrails + row cap]
    EV[20-question<br/>execution-accuracy eval]

    M --> B
    D --> B
    P --> B
    T --> S
    B --> S
    S --> G
    B -. reads .-> DQ
    S -. reads .-> DQ
    DQ --> AUD
    G --> AI
    AI --> EV
```

The package owns every step; entry points are thin:

```
run_all.py ──► pipeline.run_pipeline ──► ingest.bronze / transform.silver / gold.build_gold / dq.run_checks
scripts/ask.py ──► ai.ask ──► guardrails.validate_sql ──► Spark
scripts/run_eval.py ──► ai.run_eval ──► reports
notebooks/*.py ──► the same functions (Databricks cluster session injected)
```

---

## Measured results

Produced by the commands in [Quickstart](#quickstart) on 2026-12-08
(Windows, Python 3.13, PySpark 4.2.0, Delta 4.4.1, `local[2]`).

| Stage | Rows | Notes |
|---|---:|---|
| Landing sources | **130,186** | 538 matches + 129,508 deliveries + 140 players |
| Bronze | 130,186 | byte-for-byte copy + `_ingested_at`, `_source_file`, `_source_format` |
| Silver | **130,169** | 536 matches + 129,493 deliveries + 140 players; duplicates and blanks removed |
| `gold_top_scorers` | 80 | top 10 per season × 8 seasons |
| `gold_bowler_economy` | 360 | 10 teams-ish × 8 seasons, minimum 60 balls |
| `gold_team_wins_running` | 1,072 | one row per team per match (536 × 2) |
| `gold_deliveries_dedup` | 129,493 | `ROW_NUMBER` demo over Bronze, reconciles exactly to Silver |
| `gold_season_summary` | 8 | one row per season |

| Check | Result |
|---|---|
| Full pipeline run (`run_all.py`) | exit **0**, **343.02 s** cold start, 4 SUCCESS rows in `pipeline_runs` |
| Data-quality suite | **25 checks: 24 PASS, 1 warning** (0 critical failures) |
| Warning | `timeliness_players_freshness`: **20/140 (14.29%)** stale vs 10% threshold |
| AI evaluation (`offline`) | **20/20 (100%)** execution accuracy in **52.96 s** |
| Test suite | **114 passed** (27 Spark integration, 87 fast) |
| Lint | `ruff check src scripts tests notebooks run_all.py` → clean |

The AI number is the **deterministic `offline` fallback**, not a hosted model. It
is what makes CI and air-gapped demos possible. To measure a real model, run the
same harness with a key:

```bash
LLM_PROVIDER=groq GROQ_API_KEY=... python scripts/run_eval.py --provider groq
```

The report below is the committed `eval/ai_eval.md` from the verified offline run:

```
provider: offline
execution accuracy: 20/20 (100.0%) in 52.96s
```

Example answer:

```
Q: Who scored the most runs in the 2018 season?
provider=offline tables=gold_top_scorers rows=1

batter       runs  season_rank  team
Tushar Menon 554   1            Mumbai Indians
```

---

## Quickstart

### Prerequisites

- **Python 3.10+** (tested on 3.13 locally; CI uses 3.11).
- **Java 17+** (Spark 4.x requirement).
- ~1 GB free disk for the small demo (PySpark + JARs dominate).

### 1. Install

```bash
git clone <your-fork-url> pipeline-guard
cd pipeline-guard

python -m venv .venv
# Windows (PowerShell)
.\.venv\Scripts\Activate.ps1
# macOS / Linux
source .venv/bin/activate

pip install -e ".[dev]"
```

The versions are pinned in `pyproject.toml` / `requirements.txt`:
`pyspark==4.2.0`, `delta-spark==4.4.1`. `pip install -e ".[dev]"` includes them; a
runtime-only install uses `pip install -e ".[spark]"`. The built wheel itself does
**not** depend on PySpark or Delta, because Databricks already provides both — see
[Databricks](#databricks). If you prefer the minimal dependency path,
`pip install -r requirements-dev.txt` also works, but the editable install is what
CI uses.

Windows only — install Hadoop's `winutils.exe` once (auto-detected by the Spark
factory):

```powershell
python scripts/setup_winutils.py
```

Optional but recommended — pre-download the exact nine Delta runtime JARs so no
Maven resolution happens at submit time:

```bash
python scripts/fetch_delta_jars.py
```

If they are absent, the code falls back to resolving Delta from Maven (cached in
`~/.ivy2` after the first run).

### 2. Generate the sample data and run everything

```bash
python run_all.py --generate
```

This generates `matches.csv`, `deliveries.csv`, `players.json`, converts
deliveries to Parquet, then runs Bronze → Silver → Gold → DQ. It prints a summary
and the audit paths, and exits `0`.

To run against existing landing files without regenerating:

```bash
python run_all.py                  # all four steps
python run_all.py --steps dq       # re-check the current lakehouse
python run_all.py --steps gold,dq  # rebuild Gold and re-check
```

### 3. Ask questions

```bash
# credential-free, deterministic fallback
python scripts/ask.py --provider offline --show-sql \
  "Who scored the most runs in the 2018 season?"

# a hosted model (Groq is the default provider)
export GROQ_API_KEY=...            # PowerShell: $env:GROQ_API_KEY="..."
python scripts/ask.py --provider groq "Top 5 bowlers by economy in 2025"

# machine-readable output
python scripts/ask.py --json "How many matches were played in 2022?"
```

`ask.py` exits `1` and prints `ASSISTANT ERROR: ...` when the assistant refuses a
question, when a provider is misconfigured, or when generated SQL fails
validation. It never guesses.

### 4. Reproduce the evaluation

```bash
python scripts/run_eval.py --provider offline
# writes eval/ai_eval.json + eval/ai_eval.md and prints PASS/FAIL per case

# hosted model + a gate that fails CI below 80%
python scripts/run_eval.py --provider groq --min-accuracy 0.8
```

### 5. Tests and lint

```bash
pytest -q                    # 111 tests (boots Spark once for the slow suite)
pytest -m "not slow"         # 84 fast, Spark-free tests
ruff check src scripts tests notebooks run_all.py
```

The slow suite builds one small deterministic dataset in a temp lakehouse and
runs the real Bronze → Silver → Gold → DQ path once. Spark tests are marked
`slow` automatically based on the fixture they request.

---

## Using your own (real Kaggle) data

The committed dataset is synthetic because the Kaggle IPL data cannot be
redistributed. The loader path for real files is already there:

1. Put `matches.csv` and `deliveries.csv` in `data/landing/`.
2. Convert deliveries to Parquet:

   ```bash
   python scripts/csv_to_parquet.py
   ```

3. Provide `players.json` in the documented shape (`player_id`, `player_name`,
   `team`, `role`, `country`, `date_of_birth`, `updated_at`). The generated file
   is a valid example; the pipeline fails loudly if it is missing rather than
   silently skipping the player dimension.
4. Run `python run_all.py`.

The generator reproduces the Kaggle shape faithfully: 8 seasons (2018–2025),
the 8→10 team expansion in 2022, ball-by-ball deliveries with extras and
wickets, mixed team aliases, NULL optional fields, duplicate rows and 20 stale
player records — the warts the pipeline is designed to catch.

---

## Source → Bronze → Silver → Gold mapping

| Source | Bronze (raw + lineage) | Silver (typed contract) | Gold consumers |
|---|---|---|---|
| `matches.csv` | `bronze.matches` — all 18 source columns as strings + `_ingested_at`, `_source_file`, `_source_format` | `silver.matches` — `id→match_id`, typed season/date/margins, booleans, blanks→NULL, `team_aliases.csv` canonicalisation, dedup by `match_id` | `gold_top_scorers`, `gold_team_wins_running`, `gold_season_summary` |
| `deliveries.csv` → `deliveries.parquet` | `bronze.deliveries` — Parquet schema preserved, no transformation | `silver.deliveries` — `over→over_no` (reserved word), typed runs, lowercased extras/dismissals, canonical teams, dedup by `(match_id, inning, over_no, ball)` | `gold_top_scorers`, `gold_bowler_economy`, `gold_deliveries_dedup`, `gold_season_summary` |
| `players.json` | `bronze.players` — inferred fields + lineage | `silver.players` — canonical teams, lowercased roles, parsed DOB/timestamp, dedup by `player_id` | Validity + freshness DQ (player dimension) |
| `data/reference/team_aliases.csv` | — | Lookup used by every Silver transform; conflicting/blank alias rows are rejected | — |

Silver never silently drops a required key: rows with NULL/blank required
columns are counted and removed, and the counts appear in the step log. Bronze
schema drift is observed and reported as a DQ finding rather than blocked, so a
new upstream column can flow through while still alerting.

### Gold SQL files

| Table | Grain | Technique | Rows (demo) |
|---|---|---|---:|
| `gold_top_scorers` | season × batter, top 10 | `ROW_NUMBER()` for season rank; a second window picks the team a player appeared for most | 80 |
| `gold_bowler_economy` | season × bowler (≥60 balls) | `RANK()` by economy; standard economy convention (batter runs + wides + no-balls, legal balls only, run-outs not credited) | 360 |
| `gold_team_wins_running` | team × match | `UNION ALL` participants + `SUM()/COUNT()` window through each match | 1,072 |
| `gold_deliveries_dedup` | delivery natural key | `ROW_NUMBER() OVER (PARTITION BY key ORDER BY _ingested_at DESC) = 1`, plus `duplicate_count` | 129,493 |
| `gold_season_summary` | season | Aggregates + `ROW_NUMBER()` to pick the champion (ties broken alphabetically) | 8 |

Each file is a single statement with named CTEs. The same SQL is the definition
the NL→SQL assistant is asked to reproduce, so there is one meaning of "top
scorer" or "economy" in the repository, not two.

---

## Data quality

### The ten families (25 checks)

| Family | Checks | What is verified |
|---|---:|---|
| Completeness | 3 | NULL/blank rate on required columns per Silver table, thresholds from config |
| Uniqueness | 3 | Natural keys are unique (`match_id`; delivery key; `player_id`) |
| Validity — range | 4 | Runs identity, over/ball/innings, season, winning margin |
| Validity — accepted values | 5 | Toss decision, result, player role, extras type, dismissal kind |
| Consistency — FK | 1 | Every delivery references an existing match |
| Consistency — team pairing | 1 | Teams differ, winner participated, deliveries use the fixture teams |
| Timeliness / freshness | 1 | Share of player records older than the freshness window |
| Schema drift | 1 | Bronze/Silver columns and types match their contracts |
| Reconciliation source→Bronze | 3 | Latest Bronze batch equals the current source row count |
| Reconciliation Bronze→Silver | 3 | Distinct Bronze natural keys equal Silver rows (duplicates tolerated, row loss not) |

### Criticality is configuration

`conf/config.yaml` lists `critical_checks`. Anything not listed is a warning.
`schema_drift_action: warn | fail` lets local runs warn while production fails.
A check that raises is recorded as a failure; it never aborts the other 24.

### Audit trail

`pipeline_runs` — exactly the required contract:

| Column | Type | Meaning |
|---|---|---|
| `run_id` | string | shared by every step of one run |
| `step` | string | `bronze` / `silver` / `gold` / `dq` |
| `status` | string | `SUCCESS` / `FAILED` |
| `rows_in` | long | step input rows |
| `rows_out` | long | step output rows |
| `failed_checks` | int | failed checks recorded by that step |
| `duration` | double | wall-clock seconds |
| `timestamp` | timestamp | UTC |

`pipeline_run_checks` is the per-check companion:
`run_id, step, check_id, check_type, table_name, status, critical, observed,
threshold, detail, duration_ms, timestamp`.

Both live in their own `audit` layer (`lakehouse/audit/...` locally,
`<catalog>.audit_*` in Unity Catalog) and are **always appended**, independent of
`ingestion.write_mode`.

```sql
-- local
SELECT run_id, step, status, rows_in, rows_out, failed_checks, duration, timestamp
FROM delta.`lakehouse/audit/pipeline_runs`
ORDER BY timestamp DESC;

-- Databricks
SELECT * FROM workspace.pipeline_guard.audit_pipeline_runs ORDER BY timestamp DESC;
```

### Failure proof (automated)

`tests/test_pipeline.py::test_critical_dq_failure_is_audited_and_recovers`
injects one orphan delivery (`match_id = 999999`) and proves the full contract:

1. `run_all`-equivalent run raises `CriticalCheckFailure` and exits non-zero.
2. `pipeline_runs` gains a **FAILED** row with `failed_checks = 3`:
   - `consistency_deliveries_match_fk` (critical)
   - `reconciliation_deliveries_bronze_to_silver` (critical)
   - `timeliness_players_freshness` (the normal warning)
3. All **25** per-check rows are persisted for that failed run.
4. Rebuilding Silver restores the exact row count.
5. The next DQ run is **SUCCESS** with only the freshness warning.

Audit history is append-only; nothing is updated or deleted.

---

## NL→SQL assistant

### Trust boundary

```
question
  → sanitize (collapse whitespace, redact email/phone, 500-char cap)
  → prompt built from Gold SCHEMAS only (no rows; forbidden columns removed)
  → provider (Groq / OpenAI / Ollama / offline)
  → extract SQL
  → sqlglot validation (single SELECT/UNION, allowlist, no qualified names,
    no forbidden columns, no write/DDL/command nodes)
  → Spark execution with a hard limit(max_rows + 1)
  → Answer(sql, rows, tables, attempts, truncated, latency)
```

The model is untrusted input. Nothing executes before validation. The row cap is
enforced by the executor, not by trusting the model to write `LIMIT`. A rejected
answer gets **one** repair attempt for real providers; `offline` does not pretend
to repair.

### Guardrails (covered by tests)

```
DELETE FROM gold_top_scorers               → only SELECT queries are allowed
INSERT INTO gold_top_scorers ...           → only SELECT queries are allowed
DROP TABLE gold_top_scorers                → only SELECT queries are allowed
SHOW TABLES                                → only SELECT queries are allowed
SELECT * FROM silver_matches               → not on the assistant allowlist
SELECT * FROM main.gold_top_scorers        → qualified table name is not allowed
SELECT player_email FROM gold_top_scorers  → forbidden column(s) requested
SELECT ...; SELECT ...                     → exactly one statement is allowed
```

### Prompt hygiene and PII

- The prompt contains **table schemas only** — never rows.
- Columns named in `ai.forbidden_columns` are removed from the prompt context
  and rejected if a query asks for them.
- Likely emails/phone numbers in the question are redacted before the prompt is
  sent.
- Questions are length-capped and whitespace-collapsed.

### Providers

| `LLM_PROVIDER` | Endpoint | Key | Notes |
|---|---|---|---|
| `groq` (default) | `api.groq.com/openai/v1` | `GROQ_API_KEY` | free tier, fast Llama models |
| `openai` | `api.openai.com/v1` or `LLM_BASE_URL` | `OPENAI_API_KEY` | any OpenAI-compatible endpoint |
| `ollama` | `localhost:11434/v1` | none | local models |
| `offline` | — | none | deterministic intent matcher for demos/CI; **not a model** |

All three hosted/local options use one stdlib OpenAI-compatible HTTP client; no
vendor SDK is required. Switching providers is an environment-variable change.

`offline` understands the 20 evaluation question shapes and refuses anything else
with an explanatory error instead of fabricating SQL. This is deliberate: the
honest fallback keeps CI credential-free without claiming a model score.

### Evaluation methodology

- 20 cases in `src/pipeline_guard/ai/cases.yaml`, each with a question, reference
  SQL and expected columns.
- **Execution accuracy**, not string matching: predicted and reference rows must
  agree as a multiset on every expected column. Extra predicted columns are
  tolerated only when all expected columns are present and equal.
- Every reference query passes the same guardrails as model output, so a bad case
  file fails fast.
- A failure is reported with its cause (guardrail rejection, provider error,
  execution error, result mismatch) in both JSON and Markdown.

Reports: `eval/ai_eval.json`, `eval/ai_eval.md` (committed from the verified run).

---

## Databricks

The same tested package runs on Databricks; only configuration differs.
`conf/config.databricks.yaml` is a deep-merged overlay, so thresholds and AI
settings are guaranteed identical to local.

The overlay targets the **`workspace` catalog** — the workspace-local catalog
every account gets automatically. If your account already has a `main` catalog
(common on new workspaces), change `catalog:` and the five `/Volumes/<catalog>/`
paths in `conf/config.databricks.yaml`; nothing in the Python code changes.

### One-time setup

```sql
CREATE SCHEMA IF NOT EXISTS workspace.pipeline_guard;

CREATE VOLUME IF NOT EXISTS workspace.pipeline_guard.landing;
CREATE VOLUME IF NOT EXISTS workspace.pipeline_guard.reference;
CREATE VOLUME IF NOT EXISTS workspace.pipeline_guard.lakehouse;
CREATE VOLUME IF NOT EXISTS workspace.pipeline_guard.logs;
CREATE VOLUME IF NOT EXISTS workspace.pipeline_guard.eval;
CREATE VOLUME IF NOT EXISTS workspace.pipeline_guard.conf;
CREATE VOLUME IF NOT EXISTS workspace.pipeline_guard.wheels;
```

Then upload the deployment inputs. The notebooks read their config from the
Volume (the `config` widget, default
`/Volumes/workspace/pipeline_guard/conf/config.yaml`), so thresholds can change
without rebuilding the wheel:

```bash
python -m pip wheel . --no-deps -w dist

databricks fs cp -r data/landing  dbfs:/Volumes/workspace/pipeline_guard/landing
databricks fs cp data/reference/team_aliases.csv \
  dbfs:/Volumes/workspace/pipeline_guard/reference/team_aliases.csv
databricks fs cp -r conf dbfs:/Volumes/workspace/pipeline_guard/conf
databricks fs cp dist/pipeline_guard-1.0.0-py3-none-any.whl \
  dbfs:/Volumes/workspace/pipeline_guard/wheels/pipeline_guard-1.0.0-py3-none-any.whl

# Import each notebook individually: `import-dir --overwrite` can leave a
# previous revision active, so a job may silently run stale code.
for nb in notebooks/*.py; do
  databricks workspace import \
    "/Workspace/Users/<you>/pipeline-guard/notebooks/$(basename "$nb" .py)" \
    --file "$nb" --language PYTHON --format SOURCE --overwrite
done
```

### On a classic cluster

Use a runtime that ships **Spark 4.x + Delta 4.x** (DBR 17 or later). The wheel
has no PySpark/Delta dependency, so a plain install pulls only `PyYAML`,
`python-dotenv` and `sqlglot` and leaves the runtime's Spark/Delta untouched.
`notebooks/00_setup.py` performs it once per cluster:

```python
%pip install /Volumes/workspace/pipeline_guard/wheels/pipeline_guard-1.0.0-py3-none-any.whl
dbutils.library.restartPython()
```

### On serverless compute

Serverless runs get a fresh environment per run, so a `%pip` from a previous
notebook does not carry over. Declare the wheel as the job environment instead —
the platform installs it (and its three libraries) before the notebook starts:

```json
{
  "run_name": "pipeline-guard",
  "tasks": [
    {
      "task_key": "pipeline",
      "notebook_task": { "notebook_path": "/Workspace/Users/<you>/pipeline-guard/notebooks/01_run_pipeline" },
      "environment_key": "default"
    }
  ],
  "environments": [
    {
      "environment_key": "default",
      "spec": {
        "client": "1",
        "dependencies": ["/Volumes/workspace/pipeline_guard/wheels/pipeline_guard-1.0.0-py3-none-any.whl"]
      }
    }
  ]
}
```

```bash
databricks jobs submit --json @run.json --run-name pipeline-guard
```

Then run, in order:

| Notebook | Purpose |
|---|---|
| `notebooks/00_setup.py` | classic clusters only: install the wheel once per cluster |
| `notebooks/01_run_pipeline.py` | run Bronze→Silver→Gold→DQ with widgets for profile/steps/run_id |
| `notebooks/02_dq_report.py` | latest run, per-family rollup, failed checks |
| `notebooks/03_gold_queries.py` | business queries over the five Gold tables |
| `notebooks/04_ask_assistant.py` | interactive NL→SQL with provider/question widgets |

The notebooks inject the cluster Spark session into `run_pipeline(..., spark=...)`
so the session's lifetime stays under Databricks' control. Audit tables become
managed Unity Catalog tables (`workspace.pipeline_guard.audit_pipeline_runs`,
`audit_pipeline_run_checks`).

Every notebook exposes `profile` and `config` widgets; point `config` at another
Volume file to run with a variant configuration without touching code.

Set `LLM_PROVIDER` and the key as cluster environment variables/secrets, or use
`provider=offline` for a no-key demo.

### Verified on Databricks

Run on 2026-12-09 on a **serverless-only** Free Edition workspace
(`workspace` catalog, no classic clusters), through `databricks jobs submit`
with the wheel declared as a job environment dependency:

| Notebook | Result |
|---|---|
| `00_setup` | SUCCESS |
| `01_run_pipeline` | SUCCESS, run `pipeline-20261209T075031Z-212002` |
| `02_dq_report` | SUCCESS |
| `03_gold_queries` | SUCCESS |
| `04_ask_assistant` (`provider=offline`) | SUCCESS |

Unity Catalog counts matched the local run exactly: Bronze 538 / 129,508 / 140,
Silver 536 / 129,493 / 140, Gold 80 / 360 / 1,072 / 129,493 / 8. The DQ suite
landed the same **24 PASS + 1 non-critical freshness warning**, and
`audit_pipeline_runs` held 12 rows (including the intentionally failed attempts
made while debugging the deployment).

Free Edition is serverless-only: `clusters create` returns
`Current organization ... does not have any associated worker environments`, so
the classic-cluster path cannot be exercised there. The serverless job
definition above is the verified path.

---

## Design decisions

**Why Delta Lake, not plain Parquet?**
The pipeline needs ACID overwrites (idempotent demo runs), safe appends (the
audit trail must never lose history), schema evolution for Bronze, and time
travel for debugging. Delta gives all four in one format and works both as
path-based tables locally and as Unity Catalog tables in Databricks.

**Why path-based tables locally and Unity Catalog in the cloud?**
Local runs must not depend on a Hive metastore or admin rights; addressing tables
by directory keeps CI and laptops deterministic. A single `storage.backend`
switch flips the same `Catalog` class to `<catalog>.<table>` naming in Databricks,
with no changes to pipeline code.

**Why is Bronze untouched?**
Bronze is an audit log of what arrived. Types are whatever the source produced;
Silver owns casting, standardisation and dedup. This separation makes source
problems debuggable — you can always compare the exact landed bytes to Silver.

**Why schema drift is observed, not blocked, by default?**
Fail-closed ingestion is often the wrong default: a new upstream column should
not stop the business. Bronze records unexpected/missing columns, the DQ
`schema_drift` check reports them, and `schema_drift_action` decides warn vs fail.
The policy is explicit and environment-specific.

**Why de-duplicate with `ROW_NUMBER()` over `_ingested_at`?**
It makes reruns idempotent and deterministic: the newest ingested copy wins, ties
are identical. The same pattern is demonstrated on raw Bronze in
`gold_deliveries_dedup`, so the teaching example and the production transform
cannot drift apart.

**Why a separate `audit` layer?**
Run history is append-only and must survive Bronze overwrites. Keeping it out of
the medallion layers also means you can grant read access to audit without
exposing data tables.

**Why SQL files for Gold?**
Analysts can review and run them; the assistant has a canonical semantics to
reproduce; each is one statement with named CTEs and window functions instead of
opaque DataFrame chains.

**Why validate generated SQL instead of trusting the prompt?**
Prompts are advisory; the validator is enforcement. Fail-closed checks for
statement type, allowlisted tables, qualified names, forbidden columns and
statement count mean a prompt injection or a bad model answer cannot mutate data
or escape the Gold layer. The row limit is enforced in code for the same reason.

**Why execution accuracy rather than SQL string comparison?**
Two different queries can be equally correct. Comparing result multisets on the
declared output columns measures what matters — did the answer return the right
data? — without punishing stylistic differences.

**Why an `offline` provider?**
CI, reviewers and air-gapped machines need a deterministic path through the real
guardrails, executor and evaluation harness without a paid key. It is explicitly
documented as not being a language model, so the 20/20 result is never presented
as a hosted-model score.

**Other deliberate choices**

- Config-driven paths/tables/thresholds; Python never hardcodes a location.
- A single Spark factory pins Delta wiring, worker Python and Windows Hadoop
  prerequisites for scripts, tests and notebooks.
- Loud failures: missing files, empty sources, schema-contract violations and
  critical DQ failures raise; `run_all.py` maps them to exit code `1`.
- Append-only audit writes are best-effort only for recording the failure row
  itself; the original exception is always re-raised.

---

## Repository layout

```
pipeline-guard/
├── run_all.py                     # one-command pipeline entry point
├── conf/
│   ├── config.yaml                # paths, tables, DQ thresholds, AI settings
│   └── config.databricks.yaml     # deep-merged cloud overlay
├── data/
│   ├── landing/                   # generated sources (gitignored)
│   └── reference/team_aliases.csv # single alias source of truth
├── src/pipeline_guard/
│   ├── config.py                  # YAML + env + validation + profiles
│   ├── spark.py                   # Delta session factory
│   ├── catalog.py                 # path/Unity table access + views
│   ├── schemas.py                 # source/Silver/audit contracts + domain rules
│   ├── logging_utils.py           # run-scoped correlation id logging
│   ├── pipeline.py                # step orchestration + audit writes
│   ├── ingest/bronze.py           # raw ingestion + lineage
│   ├── transform/silver.py        # typing, aliases, dedup, contracts
│   ├── gold/                      # 5 reviewed SQL files + runner
│   ├── dq/                        # 25 checks, runner, report objects
│   └── ai/                        # context, guardrails, providers, assistant, eval
├── scripts/
│   ├── generate_sample_data.py    # deterministic IPL-shaped generator
│   ├── csv_to_parquet.py          # real-Kaggle loader path
│   ├── fetch_delta_jars.py        # pin Delta runtime JARs
│   ├── setup_winutils.py          # Windows Spark prerequisite
│   ├── ask.py                     # CLI question
│   └── run_eval.py                # CLI evaluation
├── notebooks/                     # thin Databricks wrappers (00–04)
├── tests/                         # 111 tests; Spark fixtures build a tiny lakehouse
├── eval/                          # committed evaluation reports
├── .github/workflows/ci.yml       # lint + tests with Spark/Delta
└── pyproject.toml
```

---

## Demo and resume checklist

### Live demo (about 6 minutes)

1. **Run the pipeline** — `python run_all.py --generate` (already-generated data
   is fine; skip `--generate` if you want it faster). Show the step table, status,
   and the printed audit path.
2. **Show DQ** — `python run_all.py --steps dq`; point out 25 checks, 24 pass,
   1 non-critical freshness warning, and that the run still exits `0`.
3. **Show Gold SQL** — open `src/pipeline_guard/gold/sql/top_scorers.sql` and
   `bowler_economy.sql`; explain the `ROW_NUMBER`/`RANK` choices and the 60-ball
   qualifier.
4. **Ask a question** — `python scripts/ask.py --provider offline --show-sql
   "Who scored the most runs in the 2018 season?"`; then show a refusal:
   `python scripts/ask.py --provider offline "Write me a poem"` exits `1`.
5. **Show the evaluation** — `python scripts/run_eval.py --provider offline`;
   open `eval/ai_eval.md`; note 20/20 execution accuracy and that the harness is
   provider-agnostic.
6. **Prove the guard** — run the failure test:
   `pytest tests/test_pipeline.py::test_critical_dq_failure_is_audited_and_recovers -q`;
   explain the FAILED audit row, full check report, restore and recovery.
7. **Tests/CI** — `pytest -m "not slow"` for the fast loop; mention the full suite
   and the GitHub Actions workflow with Java 17 + pinned Delta JARs.

### Resume-ready bullets

- Built a PySpark + Delta Lake medallion pipeline (130k rows, 3 source formats)
  with a 25-check, 10-family data-quality framework that blocks critical failures
  and writes a full audit trail to `pipeline_runs`.
- Wrote five reviewed Gold SQL models with CTEs and window functions (top
  scorers, bowler economy, running wins, dedup, season summary) and validated
  them with execution-accuracy tests.
- Shipped a guardrailed NL→SQL assistant (SELECT-only, table allowlist, PII-safe
  prompts, hard row cap) with a provider-agnostic 20-question evaluation harness;
  measured 20/20 on the deterministic offline provider and made the same harness
  measure hosted models by environment variable.
- Delivered 111 pytest tests, `ruff`-clean code, config-driven local/Databricks
  execution, and CI that boots real Spark + Delta.

### Interview talking points

- Why criticality is configuration, and which checks are critical.
- How source→Bronze and Bronze→Silver reconciliation tolerate duplicates but
  not row loss.
- Why the assistant's row limit is enforced by `DataFrame.limit`, not by
  trusting the model.
- Why the offline provider is honest about not being an LLM, and how to measure a
  hosted model with the same harness.
- Tradeoffs/limitations: synthetic demo data; local scale is a single node;
  overwrite mode for idempotent demos (append + Silver dedup is the production
  path); no scheduler is bundled (Databricks Workflows or Airflow can call
  `run_pipeline`); hosted-model accuracy must be measured with a key.

---

## License

MIT. See `LICENSE`.
