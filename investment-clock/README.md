# Investment Clock

Macro cycle tracker based on the Merrill Lynch Investment Clock framework.
Maps the US economy onto 4 phases using FRED data + Hodrick-Prescott filter,
then uses a human-in-the-loop workflow with Gemini Deep Research + Claude analysis.

---

## Phases

| Phase | Growth | Inflation | Best Asset | ETFs |
|---|---|---|---|---|
| Reflation | Below trend | Below trend | Government Bonds | IYF, IYK, IYC |
| Recovery | Above trend | Below trend | Equities | IYW, IYZ, IYM |
| Overheat | Above trend | Above trend | Commodities | IYE, IYJ, IYM |
| Stagflation | Below trend | Above trend | Cash | IDU, IYH, IYK |

---

## Weekly Workflow (Automated)

Scheduled as the standalone **`investment-clock`** job on the SOPHIE job desk (every Friday at 19:00):

```bash
cd F:/workspace/sophie-pipeline
.venv/Scripts/python.exe investment-clock/analyze.py --with-etl --date YYYY-MM-DD
```

Pipeline stages:
1. **FRED ETL + prompt generation** (`src/agents/investment_clock.py` + `generate_prompt.py`): upserts `investment_clock_data` and writes `investment-clock/prompts/YYYY-MM-DD.md`.
2. **Research brief** (`analyze.py`): queries `investment_clock_data`, 24-month trajectory, and prior 3 evaluations from Postgres, and writes `investment-clock/prompts/brief_YYYY-MM-DD.md`.
3. **Delegation through SOPHIE -> Antigravity (`agy`)**: runs headless `sophie` (`vercel/deepseek/deepseek-v4.1-flash`, `--no-plugins --auto-approve`) which calls `agy --model gemini-4-neon-high --mode accept-edits --add-dir F:/workspace/sophie-pipeline` to perform live web research and write `Result-YYYY-MM-DD.md` and `eval_YYYY-MM-DD.json`, then checks both files.
4. **Validation + DB upsert** (`analyze.py` + `insert_evaluation.py`): strictly validates all 13 JSON fields (including `phase_probabilities`, `monitoring_triggers`, and `sector_rationale` with bare ETF tickers) and upserts all 14 columns into `investment_clock_evaluation`.

Requires `FRED_API_KEY` and `DATABASE_URL` in `sophie-pipeline/.env`, `VERCEL_AI_GATEWAY_API_KEY` in `~/sophie-code-cache/.env` (loaded automatically by the job desk and `sophie`), and `agy` signed in on this machine.

### Manual Commands

```bash
# Dry run (checks DB context, prompt, sophie/agy paths, writes brief only with --write-brief or prints plan)
.venv/Scripts/python.exe investment-clock/analyze.py --date YYYY-MM-DD --dry-run

# ETL + prompt only
uv run python investment-clock/run.py

# ETL + prompt + full automated research & evaluation
uv run python investment-clock/run.py --analyze
```

### Legacy Manual Flow (Optional)

Copy `investment-clock/prompts/YYYY-MM-DD.md` into Gemini Deep Research, save `Result-YYYY-MM-DD.md`, and run `/investment-clock-analyze` or `insert_evaluation.py`.

---

## File Structure

```
investment-clock/
├── README.md                        this file
├── run.py                           ETL + prompt generator (optional --analyze / --date)
├── generate_prompt.py               prompt generation logic (imported by run.py / analyze.py)
├── analyze.py                       full automated runner: brief -> sophie (Vercel DeepSeek) -> agy (Gemini Neon) -> validate -> DB
├── insert_evaluation.py             upserts all 14 columns into investment_clock_evaluation
└── prompts/
    ├── YYYY-MM-DD.md                generated quantitative prompt
    ├── brief_YYYY-MM-DD.md          self-contained brief handed to agy
    ├── Result-YYYY-MM-DD.md         deep research paper written by agy
    └── eval_YYYY-MM-DD.json         structured evaluation JSON written by agy and validated before upsert
```

Related files elsewhere in the repo:

```
src/agents/investment_clock.py       ETL agent (FRED fetch + HP filter + DB upsert)
sql/create_investment_clock_tables.sql   DB schema (run once to create tables)
```

---

## Database Tables

| Table | Updated by | Purpose |
|---|---|---|
| `investment_clock_data` | ETL agent (Step 1) | FRED metrics + HP filter Z-scores for every month |
| `investment_clock_evaluation` | Claude skill (Step 4) | Weekly LLM judgment after Gemini research |

---

## One-time Setup

### 1. Create DB tables

```bash
cd F:/workspace/sophie-pipeline
uv run python -c "
from src.tools.api_db import get_db_connection
conn = get_db_connection()
cur = conn.cursor()
cur.execute(open('sql/create_investment_clock_tables.sql').read())
conn.commit(); cur.close(); conn.close()
print('Done')
"
```

### 2. Add FRED API key to `.env`

```
FRED_API_KEY=your_key_here
```

Get a free key at: https://fred.stlouisfed.org/docs/api/api_key.html

### 3. Install new dependencies

```bash
cd F:/workspace/sophie-pipeline
uv sync
```
