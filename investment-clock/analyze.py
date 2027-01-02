"""
Investment Clock — automated end-to-end runner.

Flow (run standalone on the SOPHIE job desk every Friday):
  1. Optionally run FRED ETL + prompt generation (`--with-etl`).
  2. Query Postgres for quantitative context (`investment_clock_data`, 24-month trajectory,
     prior 3 `investment_clock_evaluation` rows) and write a self-contained brief to
     `investment-clock/prompts/brief_{date}.md`.
  3. Invoke headless SOPHIE (`sophie_code -n`, Vercel AI Gateway DeepSeek
     `deepseek/deepseek-v4.1-flash` by default, `--no-plugins --auto-approve`) and ask her
     to delegate the live web research and file drafting to Antigravity (`agy` CLI,
     `gemini-4-neon-high`, `--mode accept-edits`, no `--dangerously-skip-permissions`),
     then inspect and verify both output files.
  4. Deterministically validate `Result-{date}.md` and `eval_{date}.json` (all 13 JSON fields,
     enums, ranges, probability sum ~100, bare ETF tickers matching `final_phase`).
  5. Upsert all 14 columns into `investment_clock_evaluation`.

Usage:
    python investment-clock/analyze.py --with-etl
    python investment-clock/analyze.py --date 2027-01-01
    python investment-clock/analyze.py --date 2027-01-01 --dry-run
"""

from __future__ import annotations

import argparse
import datetime
import importlib.util
import json
import os
import pathlib
import re
import shutil
import subprocess
import sys
import time
from typing import Any

ROOT = pathlib.Path(__file__).resolve().parent.parent
CLOCK_DIR = pathlib.Path(__file__).resolve().parent
PROMPTS_DIR = CLOCK_DIR / "prompts"

if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

VALID_PHASES = ("Reflation", "Recovery", "Overheat", "Stagflation")
VALID_DIRECTIONS = ("clockwise", "counterclockwise", "stable")
VALID_ASSETS = ("Government Bonds", "Equities", "Commodities", "Cash")
PHASE_ETFS: dict[str, tuple[str, ...]] = {
    "Reflation": ("IYF", "IYK", "IYC"),
    "Recovery": ("IYW", "IYZ", "IYM"),
    "Overheat": ("IYE", "IYJ", "IYM"),
    "Stagflation": ("IDU", "IYH", "IYK"),
}
PHASE_MAP: dict[str, tuple[str, list[str]]] = {
    "Reflation": ("Government Bonds", ["Financials", "Consumer Staples", "Consumer Discretionary"]),
    "Recovery": ("Equities", ["Technology", "Telecom", "Materials"]),
    "Overheat": ("Commodities", ["Energy", "Industrials", "Materials"]),
    "Stagflation": ("Cash", ["Utilities", "Healthcare", "Consumer Staples"]),
}

PROMPT_DATE_RE = re.compile(r"^(\d{4}-\d{2}-\d{2})\.md$")
DEFAULT_PROVIDER = "vercel"
DEFAULT_MODEL = "deepseek/deepseek-v4.1-flash"
DEFAULT_AGY_MODEL = "gemini-4-neon-high"
DEFAULT_AGY_TIMEOUT = "15m"
DEFAULT_TIMEOUT = 1500
MIN_PAPER_CHARS = 800
REQUIRED_KEYS = (
    "final_phase",
    "phase_confidence",
    "phase_direction",
    "reasoning",
    "outlook",
    "key_indicators",
    "risks",
    "best_asset",
    "recommended_sectors",
    "gemini_research_summary",
    "phase_probabilities",
    "monitoring_triggers",
    "sector_rationale",
)


def _load_sibling(name: str):
    spec = importlib.util.spec_from_file_location(name, CLOCK_DIR / f"{name}.py")
    if spec is None or spec.loader is None:
        raise ImportError(f"Could not load sibling module {name}.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _posix(path: pathlib.Path) -> str:
    return path.resolve().as_posix()


def resolve_biz_date(
    explicit_date: str | None = None,
    with_etl: bool = False,
    prompts_dir: pathlib.Path = PROMPTS_DIR,
) -> str:
    """Resolve the YYYY-MM-DD date to analyze."""
    if explicit_date:
        datetime.date.fromisoformat(explicit_date)
        return explicit_date
    if with_etl:
        return datetime.date.today().strftime("%Y-%m-%d")
    candidates = sorted(
        m.group(1)
        for p in prompts_dir.glob("*.md")
        if (m := PROMPT_DATE_RE.match(p.name))
    )
    if not candidates:
        raise FileNotFoundError(f"No YYYY-MM-DD.md prompt files found in {prompts_dir}")
    return candidates[-1]


def sophie_python() -> pathlib.Path:
    """Locate sophie-code's .venv Python interpreter."""
    code_dir = pathlib.Path(os.environ.get("SOPHIE_CODE_DIR") or (ROOT.parent / "sophie-code"))
    py = code_dir / ".venv" / ("Scripts/python.exe" if os.name == "nt" else "bin/python")
    if not py.is_file():
        raise FileNotFoundError(
            f"sophie-code venv Python not found at {py} (set SOPHIE_CODE_DIR if checked out elsewhere)"
        )
    return py


def agy_binary() -> pathlib.Path:
    """Locate the Antigravity (`agy`) CLI executable."""
    explicit = os.environ.get("AGY_BIN")
    if explicit:
        p = pathlib.Path(explicit)
        if p.is_file():
            return p
        raise FileNotFoundError(f"AGY_BIN not found: {explicit}")
    found = shutil.which("agy")
    if found:
        return pathlib.Path(found)
    fallback = pathlib.Path.home() / "AppData" / "Local" / "agy" / "bin" / "agy.exe"
    if fallback.is_file():
        return fallback
    raise FileNotFoundError("agy CLI not found on PATH (set AGY_BIN to its full path)")


def query_db_context(biz_date: str) -> dict[str, Any]:
    """Fetch latest quantitative row, 24-month trajectory, and prior 3 evaluations."""
    from psycopg2.extras import RealDictCursor
    from src.tools.api_db import get_db_connection

    conn = get_db_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)
    try:
        cur.execute("""
            SELECT
              TO_CHAR(biz_date, 'YYYY-MM-DD') AS biz_date,
              ROUND(growth_z_score::numeric, 4) AS growth_z,
              ROUND(inflation_z_score::numeric, 4) AS inflation_z,
              data_phase,
              ROUND(clock_angle::numeric, 2) AS clock_angle,
              ROUND(gdp_value::numeric, 2) AS gdp,
              ROUND(cpi_value::numeric, 2) AS cpi,
              ROUND(tcu_value::numeric, 1) AS tcu,
              ROUND(unrate_value::numeric, 1) AS unrate,
              ROUND(indpro_value::numeric, 2) AS indpro,
              ROUND(cli_value::numeric, 2) AS cli,
              ROUND(icsa_value::numeric, 0) AS icsa,
              ROUND(cpi_yoy::numeric, 2) AS cpi_yoy,
              ROUND(cpi_mom_ann::numeric, 2) AS cpi_mom_ann,
              ROUND(pce_yoy::numeric, 2) AS pce_yoy,
              ROUND(pce_mom_ann::numeric, 2) AS pce_mom_ann,
              ROUND(t5yie_value::numeric, 2) AS t5yie,
              ROUND(ppi_yoy::numeric, 2) AS ppi_yoy
            FROM investment_clock_data
            WHERE biz_date <= %s::date
            ORDER BY biz_date DESC LIMIT 1
        """, (biz_date,))
        latest = dict(cur.fetchone() or {})

        cur.execute("""
            SELECT DISTINCT ON (date_trunc('month', biz_date))
              TO_CHAR(biz_date, 'YYYY-MM') AS month,
              ROUND(growth_z_score::numeric, 3) AS growth_z,
              ROUND(inflation_z_score::numeric, 3) AS inflation_z,
              data_phase
            FROM investment_clock_data
            WHERE biz_date >= (%s::date - INTERVAL '24 months')
              AND biz_date <= %s::date
            ORDER BY date_trunc('month', biz_date), biz_date DESC
        """, (biz_date, biz_date))
        trajectory = [dict(r) for r in cur.fetchall()]

        cur.execute("""
            SELECT
              TO_CHAR(biz_date, 'YYYY-MM-DD') AS biz_date,
              final_phase,
              ROUND(phase_confidence::numeric, 1) AS confidence,
              phase_direction,
              reasoning,
              outlook
            FROM investment_clock_evaluation
            WHERE biz_date < %s::date
            ORDER BY biz_date DESC LIMIT 3
        """, (biz_date,))
        prior_evals = [dict(r) for r in cur.fetchall()]
    finally:
        cur.close()
        conn.close()

    return {"latest": latest, "trajectory": trajectory, "prior_evals": prior_evals}


def validate_evaluation(data: Any) -> dict[str, Any]:
    """Validate structured evaluation JSON before inserting into Postgres."""
    if not isinstance(data, dict):
        raise ValueError("Evaluation JSON must be an object")

    missing = [k for k in REQUIRED_KEYS if k not in data or data[k] is None]
    if missing:
        raise ValueError(f"Evaluation JSON missing required keys: {', '.join(missing)}")

    phase = data["final_phase"]
    if phase not in VALID_PHASES:
        raise ValueError(f"Invalid final_phase {phase!r}; expected one of {VALID_PHASES}")

    conf = data["phase_confidence"]
    if isinstance(conf, bool) or not isinstance(conf, (int, float)) or not (0 <= conf <= 100):
        raise ValueError(f"Invalid phase_confidence {conf!r}; expected number 0..100")

    direction = data["phase_direction"]
    if direction not in VALID_DIRECTIONS:
        raise ValueError(f"Invalid phase_direction {direction!r}; expected one of {VALID_DIRECTIONS}")

    asset = data["best_asset"]
    if asset not in VALID_ASSETS:
        raise ValueError(f"Invalid best_asset {asset!r}; expected one of {VALID_ASSETS}")

    for text_key in ("reasoning", "outlook", "gemini_research_summary"):
        if not isinstance(data[text_key], str) or not data[text_key].strip():
            raise ValueError(f"{text_key} must be a non-empty string")

    for list_key in ("key_indicators", "risks", "recommended_sectors"):
        val = data[list_key]
        if not isinstance(val, list) or not val or not all(isinstance(x, str) and x.strip() for x in val):
            raise ValueError(f"{list_key} must be a non-empty list of strings")

    probs = data["phase_probabilities"]
    if not isinstance(probs, list) or not probs:
        raise ValueError("phase_probabilities must be a non-empty list")
    total_prob = 0.0
    for item in probs:
        if not isinstance(item, dict) or item.get("phase") not in VALID_PHASES:
            raise ValueError(f"Invalid phase_probabilities item: {item!r}")
        p = item.get("probability")
        if isinstance(p, bool) or not isinstance(p, (int, float)) or not (0 <= p <= 100):
            raise ValueError(f"Invalid probability value in phase_probabilities: {item!r}")
        total_prob += float(p)
    if not (95 <= total_prob <= 105):
        raise ValueError(f"phase_probabilities sum to {total_prob}, expected ~100 (95..105)")

    triggers = data["monitoring_triggers"]
    if not isinstance(triggers, list) or not triggers:
        raise ValueError("monitoring_triggers must be a non-empty list")
    for item in triggers:
        if not isinstance(item, dict) or not all(
            isinstance(item.get(k), str) and item[k].strip() for k in ("indicator", "threshold", "meaning")
        ):
            raise ValueError(f"Invalid monitoring_triggers item: {item!r}")

    rationales = data["sector_rationale"]
    if not isinstance(rationales, list) or not rationales:
        raise ValueError("sector_rationale must be a non-empty list")
    expected_etfs = PHASE_ETFS[phase]
    seen_etfs = set()
    for item in rationales:
        if not isinstance(item, dict) or not all(
            isinstance(item.get(k), str) and item[k].strip() for k in ("etf", "rationale")
        ):
            raise ValueError(f"Invalid sector_rationale item: {item!r}")
        etf = item["etf"].strip().upper()
        item["etf"] = etf
        seen_etfs.add(etf)
    if not set(expected_etfs) <= seen_etfs:
        raise ValueError(
            f"sector_rationale ETFs {sorted(seen_etfs)} must include bare tickers {list(expected_etfs)} for phase {phase}"
        )

    return data


def _json_default(obj: Any) -> Any:
    return float(obj) if hasattr(obj, "__float__") else str(obj)


def build_brief(
    biz_date: str,
    prompt_text: str,
    db_ctx: dict[str, Any],
    result_path: pathlib.Path,
    eval_path: pathlib.Path,
) -> str:
    """Build the self-contained brief handed to Antigravity (`agy`)."""
    traj_lines = "\n".join(
        f"  {r['month']}  growth_z={float(r['growth_z']):+.3f}  inflation_z={float(r['inflation_z']):+.3f}  phase={r['data_phase']}"
        for r in db_ctx["trajectory"]
    ) or "  (none)"
    prior_json = json.dumps(db_ctx["prior_evals"], indent=2, default=_json_default)
    latest_json = json.dumps(db_ctx["latest"], indent=2, default=_json_default)

    return f"""# Investment Clock Deep Research Brief — {biz_date}

## 1. The Question & Deliverable
Conduct live macroeconomic deep research as of **{biz_date}** to validate the Merrill Lynch Investment Clock phase and produce **two files**:
1. Full research paper: `{_posix(result_path)}`
2. Structured evaluation JSON: `{_posix(eval_path)}`

## 2. Entry Points & Boundaries
| What | Path / Rule |
|---|---|
| Repo | `{_posix(ROOT)}` |
| Quantitative prompt | `{_posix(PROMPTS_DIR / f'{biz_date}.md')}` |
| May write | **ONLY** `{_posix(result_path)}` and `{_posix(eval_path)}` |
| Forbidden | No shell commands, no database writes, no git commit/push, no uploads, no logins |
| Privacy | Do NOT read `.env` or key files. Do NOT put private wiki text into web searches. |

## 3. Research & Source Rules
- Search the live web for macroeconomic data as of **{biz_date}**:
  - Federal Reserve: latest FOMC decision, minutes, speeches, dot plot, CME FedWatch probabilities
  - Inflation: latest CPI, Core PCE, PPI Final Demand, 5-year breakeven inflation, crude oil (WTI/Brent)
  - Growth: latest GDP print, Atlanta Fed GDPNow, ISM / S&P Global PMIs, housing starts/permits, retail sales, industrial production
  - Labor: nonfarm payrolls, unemployment rate, initial & continuing jobless claims
  - Markets & financial conditions: S&P 500, Nasdaq, VIX, 2Y/10Y Treasury yields, credit spreads, DXY
  - Exogenous shocks: tariffs, geopolitics, policy error risks
- **Cite a URL and date for every external claim.** "Not found" is not "no"; explicitly state anything you could not verify.
- **Never fabricate or guess numbers.** Use only the quantitative context below, prior evaluations, or figures verified directly from sources you retrieved.

## 4. Required Format for `{result_path.name}`
Markdown paper covering:
1. Executive Summary (3–5 sentences)
2. Phase Determination Snapshot (final phase, confidence 0–100, direction, key supporting evidence, key risks)
3. All 9 numbered research sections answering the questions below with source links and dates
4. Asset Allocation & ETF rationale, Historical Analog comparison, and 3–6 Month Outlook
5. "What Could Not Be Checked" (if any data point was unavailable or paywalled)

## 5. Required Format for `{eval_path.name}`
Valid raw JSON ONLY (no markdown fences, no trailing commas) with **all 13 required keys**:
- `"final_phase"`: `"Reflation"` | `"Recovery"` | `"Overheat"` | `"Stagflation"`
- `"phase_confidence"`: number `0`–`100`
- `"phase_direction"`: `"clockwise"` | `"counterclockwise"` | `"stable"`
- `"reasoning"`: exactly 3–4 concise bullet strings separated by `\\n`. Start each with `• `. Each <= 22 words. Cover Z-score signal, trajectory, macro catalyst, and continuity with prior evaluation.
- `"outlook"`: exactly 2–3 concise bullet strings separated by `\\n`. Start each with `• `. Each <= 18 words. Cover most likely path, key risk caveat, and one watchlist catalyst.
- `"key_indicators"`: 3–5 concise strings (each <= 18 words), leading with metric name and value.
- `"risks"`: 2–3 concise strings (each <= 16 words), starting with the risk driver noun.
- `"best_asset"`: exact phase mapping:
  - Reflation -> `"Government Bonds"`
  - Recovery -> `"Equities"`
  - Overheat -> `"Commodities"`
  - Stagflation -> `"Cash"`
- `"recommended_sectors"`: 3 sector names matching `final_phase`:
  - Reflation: `["Financials", "Consumer Staples", "Consumer Discretionary"]`
  - Recovery: `["Technology", "Telecom", "Materials"]`
  - Overheat: `["Energy", "Industrials", "Materials"]`
  - Stagflation: `["Utilities", "Healthcare", "Consumer Staples"]`
- `"gemini_research_summary"`: 1–2 sentences max stating the single most decisive macro finding that drove the phase call.
- `"phase_probabilities"`: 3 objects `{{"phase": "...", "probability": int}}` whose probabilities sum to **100**.
- `"monitoring_triggers"`: 3 objects `{{"indicator": "...", "threshold": "...", "meaning": "..."}}`.
- `"sector_rationale"`: 3 objects `{{"etf": "<BARE TICKER>", "rationale": "..."}}` using **bare ETF tickers ONLY** (no sector name in parentheses):
  - Reflation: `"IYF"`, `"IYK"`, `"IYC"`
  - Recovery: `"IYW"`, `"IYZ"`, `"IYM"`
  - Overheat: `"IYE"`, `"IYJ"`, `"IYM"`
  - Stagflation: `"IDU"`, `"IYH"`, `"IYK"`

## 6. Quantitative Context (latest `investment_clock_data` row)
```json
{latest_json}
```

## 7. 24-Month Trajectory
```text
{traj_lines}
```

## 8. Prior 3 Evaluations (for continuity)
```json
{prior_json}
```

## 9. Quantitative Prompt ({biz_date}.md)
```text
{prompt_text}
```
"""


def build_agent_task(
    biz_date: str,
    brief_path: pathlib.Path,
    result_path: pathlib.Path,
    eval_path: pathlib.Path,
    agy_exe: pathlib.Path,
    agy_model: str = DEFAULT_AGY_MODEL,
    agy_timeout: str = DEFAULT_AGY_TIMEOUT,
) -> str:
    """Build the headless SOPHIE task instructing her to delegate the research to `agy`."""
    brief_posix = _posix(brief_path)
    root_posix = _posix(ROOT)
    agy_cmd = (
        f'"{agy_exe}" --model {agy_model} --mode accept-edits '
        f'--add-dir "{root_posix}" --print-timeout {agy_timeout} '
        f'-p "Read {brief_posix} and do exactly what it says, including saving both answer files."'
    )
    rel_result = f"/investment-clock/prompts/{result_path.name}"
    rel_eval = f"/investment-clock/prompts/{eval_path.name}"

    return f"""You are coordinating the automated weekly Investment Clock run for biz_date = {biz_date}.

Delegate the live internet research and drafting to Antigravity (`agy`) — do NOT do the web research yourself and do NOT pass `--dangerously-skip-permissions`.
Do NOT touch the database, git, `.env`, or any file outside `{rel_result}` and `{rel_eval}`.

Steps:
1. Run this exact command with `execute` and wait for it to complete:
   `{agy_cmd}`
2. Inspect the exit code and output from `agy`:
   - If `agy` failed, timed out, or reported that tool calls were blocked/refused, print the exact error and stop immediately (do NOT fabricate either output file).
3. After `agy` exits 0, verify both files:
   - Check `{rel_result}` exists and is substantial (read the first 40 lines with `read_file`).
   - Read `{rel_eval}` with `read_file` and verify it is valid JSON (no markdown fences) containing all 13 required keys:
     `final_phase`, `phase_confidence`, `phase_direction`, `reasoning`, `outlook`, `key_indicators`, `risks`, `best_asset`, `recommended_sectors`, `gemini_research_summary`, `phase_probabilities` (summing to 100), `monitoring_triggers`, and `sector_rationale` (bare ETF tickers only, matching `final_phase`: Reflation=IYF/IYK/IYC, Recovery=IYW/IYZ/IYM, Overheat=IYE/IYJ/IYM, Stagflation=IDU/IYH/IYK).
   - If `{rel_eval}` only has a minor formatting issue (such as markdown fences, trailing comma, or `"IYE (Energy)"` instead of `"IYE"`), fix ONLY that formatting via `write_file` without inventing or altering facts.
   - If substantive content is missing, report what is missing and stop.
4. Reply with a short 3-line summary: final phase/confidence/direction, both file paths, and anything `agy` noted could not be checked.
"""


def run_sophie(task: str, provider: str, model: str, timeout: int) -> None:
    """Invoke headless SOPHIE on Vercel DeepSeek to delegate to `agy` and verify its files."""
    py = sophie_python()
    cmd = [
        str(py),
        "-m",
        "sophie_code",
        "-n",
        task,
        "--provider",
        provider,
        "--model",
        model,
        "--no-plugins",
        "--auto-approve",
        "--cwd",
        str(ROOT),
    ]
    env = os.environ.copy()
    env["PYTHONIOENCODING"] = "utf-8"
    env["SOPHIE_OPEN_ERRORS"] = "0"
    # agy --model gemini-4-neon-high commonly takes 6-13 minutes; never let SOPHIE's default 300s kill it.
    env["SOPHIE_EXECUTE_TIMEOUT"] = str(max(timeout, 1200))
    print(f"Running SOPHIE headless: provider={provider} model={model} timeout={timeout}s", flush=True)
    proc = subprocess.run(cmd, cwd=str(ROOT), env=env, timeout=timeout)
    if proc.returncode != 0:
        raise RuntimeError(f"SOPHIE headless run exited with code {proc.returncode}")


def run_analysis(
    biz_date: str | None = None,
    *,
    with_etl: bool = False,
    provider: str = DEFAULT_PROVIDER,
    model: str = DEFAULT_MODEL,
    agy_model: str = DEFAULT_AGY_MODEL,
    agy_timeout: str = DEFAULT_AGY_TIMEOUT,
    dry_run: bool = False,
    skip_db: bool = False,
    timeout: int = DEFAULT_TIMEOUT,
) -> int:
    """Execute the full Investment Clock ETL -> brief -> SOPHIE -> agy -> validate -> DB pipeline."""
    resolved_date = resolve_biz_date(biz_date, with_etl=with_etl)
    prompt_path = PROMPTS_DIR / f"{resolved_date}.md"
    brief_path = PROMPTS_DIR / f"brief_{resolved_date}.md"
    result_path = PROMPTS_DIR / f"Result-{resolved_date}.md"
    eval_path = PROMPTS_DIR / f"eval_{resolved_date}.json"

    if with_etl and not dry_run:
        print("=" * 60, flush=True)
        print("STEP 1: Running FRED ETL + Prompt Generation", flush=True)
        print("=" * 60, flush=True)
        from src.agents.investment_clock import run_etl

        run_etl()
        gp_mod = _load_sibling("generate_prompt")
        prompt_text, resolved_date = gp_mod.generate_prompt(prompt_date=resolved_date)
        prompt_path = gp_mod.save_and_print(prompt_text, resolved_date)
        brief_path = PROMPTS_DIR / f"brief_{resolved_date}.md"
        result_path = PROMPTS_DIR / f"Result-{resolved_date}.md"
        eval_path = PROMPTS_DIR / f"eval_{resolved_date}.json"
    elif not prompt_path.is_file():
        raise FileNotFoundError(
            f"Prompt file not found: {prompt_path}. Pass --with-etl or run investment-clock/run.py --date {resolved_date}."
        )
    else:
        prompt_text = prompt_path.read_text(encoding="utf-8")

    print("=" * 60, flush=True)
    print(f"STEP 2: Querying DB context & preparing brief for {resolved_date}", flush=True)
    print("=" * 60, flush=True)
    db_ctx = query_db_context(resolved_date)
    if not db_ctx["latest"]:
        raise RuntimeError(f"No investment_clock_data row found on or before {resolved_date}")

    sophie_py = sophie_python()
    agy_exe = agy_binary()
    brief = build_brief(resolved_date, prompt_text, db_ctx, result_path, eval_path)
    task = build_agent_task(
        resolved_date,
        brief_path,
        result_path,
        eval_path,
        agy_exe=agy_exe,
        agy_model=agy_model,
        agy_timeout=agy_timeout,
    )

    if dry_run:
        print(f"DRY RUN — biz_date={resolved_date}")
        print(f"  sophie         : {sophie_py} ({provider}/{model})")
        print(f"  agy            : {agy_exe} ({agy_model}, print-timeout={agy_timeout})")
        print(f"  prompt path    : {prompt_path} ({len(prompt_text)} chars)")
        print(f"  brief target   : {brief_path} ({len(brief)} chars)")
        print(f"  result target  : {result_path}")
        print(f"  eval target    : {eval_path}")
        print(
            f"  latest DB row  : {db_ctx['latest'].get('biz_date')} {db_ctx['latest'].get('data_phase')} "
            f"G={db_ctx['latest'].get('growth_z')} I={db_ctx['latest'].get('inflation_z')}"
        )
        print(f"  trajectory pts : {len(db_ctx['trajectory'])}, prior evals: {len(db_ctx['prior_evals'])}")
        print(f"  task length    : {len(task)} chars")
        return 0

    PROMPTS_DIR.mkdir(parents=True, exist_ok=True)
    brief_path.write_text(brief, encoding="utf-8")
    print(f"Brief saved to {brief_path} ({len(brief)} chars)", flush=True)

    print("=" * 60, flush=True)
    print(f"STEP 3: SOPHIE ({provider}/{model}) -> agy ({agy_model})", flush=True)
    print("=" * 60, flush=True)
    started_at = time.time() - 2.0  # slack for NTFS timestamp granularity
    run_sophie(task, provider=provider, model=model, timeout=timeout)

    if not result_path.is_file() or result_path.stat().st_mtime < started_at:
        raise RuntimeError(f"Expected freshly written research paper at {result_path}")
    paper_text = result_path.read_text(encoding="utf-8")
    if len(paper_text.strip()) < MIN_PAPER_CHARS:
        raise RuntimeError(f"Research paper at {result_path} is too short ({len(paper_text)} chars)")

    if not eval_path.is_file() or eval_path.stat().st_mtime < started_at:
        raise RuntimeError(f"Expected freshly written evaluation JSON at {eval_path}")
    evaluation = json.loads(eval_path.read_text(encoding="utf-8"))
    evaluation = validate_evaluation(evaluation)
    eval_path.write_text(json.dumps(evaluation, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")

    if not skip_db:
        print("=" * 60, flush=True)
        print(f"STEP 4: Upserting investment_clock_evaluation for {resolved_date}", flush=True)
        print("=" * 60, flush=True)
        ins_mod = _load_sibling("insert_evaluation")
        ins_mod.insert_evaluation(str(eval_path), resolved_date)

    print(
        f"Done: {resolved_date} -> {evaluation['final_phase']} "
        f"({evaluation['phase_confidence']}%, {evaluation['phase_direction']}, "
        f"best_asset={evaluation['best_asset']})",
        flush=True,
    )
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Automated Investment Clock pipeline (ETL -> brief -> SOPHIE -> agy -> validate -> DB)"
    )
    parser.add_argument("--date", default=None, help="As-of date YYYY-MM-DD (defaults to today with --with-etl, else latest prompt)")
    parser.add_argument("--with-etl", action="store_true", help="Run FRED ETL + prompt generation first")
    parser.add_argument("--provider", default=DEFAULT_PROVIDER, help=f"SOPHIE model provider (default: {DEFAULT_PROVIDER})")
    parser.add_argument("--model", default=DEFAULT_MODEL, help=f"SOPHIE model ID (default: {DEFAULT_MODEL})")
    parser.add_argument("--agy-model", default=DEFAULT_AGY_MODEL, help=f"Antigravity model ID (default: {DEFAULT_AGY_MODEL})")
    parser.add_argument("--agy-timeout", default=DEFAULT_AGY_TIMEOUT, help=f"agy --print-timeout (default: {DEFAULT_AGY_TIMEOUT})")
    parser.add_argument("--timeout", type=int, default=DEFAULT_TIMEOUT, help=f"SOPHIE subprocess timeout in seconds (default: {DEFAULT_TIMEOUT})")
    parser.add_argument("--skip-db", action="store_true", help="Write & validate files without upserting Postgres")
    parser.add_argument("--dry-run", action="store_true", help="Validate inputs and print plan without running SOPHIE/agy or writing DB")
    args = parser.parse_args(argv)
    return run_analysis(
        biz_date=args.date,
        with_etl=args.with_etl,
        provider=args.provider,
        model=args.model,
        agy_model=args.agy_model,
        agy_timeout=args.agy_timeout,
        dry_run=args.dry_run,
        skip_db=args.skip_db,
        timeout=args.timeout,
    )


if __name__ == "__main__":
    raise SystemExit(main())
