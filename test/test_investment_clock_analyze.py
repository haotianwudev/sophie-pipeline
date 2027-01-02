"""Unit tests for the automated Investment Clock runner and Vercel DeepSeek provider."""

from __future__ import annotations

import importlib.util
import json
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

from src.llm.models import ModelProvider, get_model, get_model_info

ROOT = Path(__file__).resolve().parent.parent


def _load(name: str):
    spec = importlib.util.spec_from_file_location(name, ROOT / "investment-clock" / f"{name}.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _sample_eval() -> dict:
    return {
        "final_phase": "Overheat",
        "phase_confidence": 78,
        "phase_direction": "clockwise",
        "reasoning": "• Growth Z (+0.840) holds above trend.\n• Inflation Z (+0.691) stays elevated.\n• Forward PMIs softened.",
        "outlook": "• Base case transitions toward Stagflation.\n• Watch January FOMC decision.",
        "key_indicators": ["Growth Z +0.840", "Inflation Z +0.691", "PPI YoY 5.71%"],
        "risks": ["Policy overtightening into slowing growth", "Sticky services inflation"],
        "best_asset": "Commodities",
        "recommended_sectors": ["Energy", "Industrials", "Materials"],
        "gemini_research_summary": "Quantitative coordinates stay in Overheat while real-time activity cools.",
        "phase_probabilities": [
            {"phase": "Overheat", "probability": 45},
            {"phase": "Stagflation", "probability": 45},
            {"phase": "Recovery", "probability": 10},
        ],
        "monitoring_triggers": [
            {"indicator": "10Y Yield", "threshold": "> 5.0%", "meaning": "Tighter financial conditions"},
        ],
        "sector_rationale": [
            {"etf": "iye", "rationale": "Energy cash flows hedge sticky inflation."},
            {"etf": "IYJ", "rationale": "Industrials hold cyclical pricing power."},
            {"etf": "IYM", "rationale": "Materials capture upstream cost pressures."},
        ],
    }


def test_resolve_biz_date_picks_latest_prompt_excluding_results(tmp_path):
    mod = _load("analyze")
    (tmp_path / "2026-12-18.md").write_text("p1", encoding="utf-8")
    (tmp_path / "Result-2026-12-25.md").write_text("r", encoding="utf-8")
    (tmp_path / "brief_2026-12-25.md").write_text("b", encoding="utf-8")
    (tmp_path / "2026-12-25.md").write_text("p2", encoding="utf-8")
    assert mod.resolve_biz_date(prompts_dir=tmp_path) == "2026-12-25"
    assert mod.resolve_biz_date("2027-01-01", prompts_dir=tmp_path) == "2027-01-01"


def test_validate_evaluation_accepts_valid_and_normalizes_etfs():
    mod = _load("analyze")
    out = mod.validate_evaluation(_sample_eval())
    assert [x["etf"] for x in out["sector_rationale"]] == ["IYE", "IYJ", "IYM"]


def test_validate_evaluation_rejects_bad_payloads():
    mod = _load("analyze")

    missing = _sample_eval()
    missing.pop("phase_probabilities")
    with pytest.raises(ValueError, match="phase_probabilities"):
        mod.validate_evaluation(missing)

    bad_sum = _sample_eval()
    bad_sum["phase_probabilities"] = [{"phase": "Overheat", "probability": 60}]
    with pytest.raises(ValueError, match="sum to"):
        mod.validate_evaluation(bad_sum)

    bad_etf = _sample_eval()
    bad_etf["sector_rationale"][0]["etf"] = "IYE (Energy)"
    with pytest.raises(ValueError, match="bare tickers"):
        mod.validate_evaluation(bad_etf)


def test_build_brief_and_agent_task_follow_agy_guardrails(tmp_path):
    mod = _load("analyze")
    result_path = tmp_path / "Result-2027-01-01.md"
    eval_path = tmp_path / "eval_2027-01-01.json"
    brief_path = tmp_path / "brief_2027-01-01.md"
    db_ctx = {"latest": {"biz_date": "2026-12-31", "data_phase": "Overheat"}, "trajectory": [], "prior_evals": []}

    brief = mod.build_brief("2027-01-01", "prompt body", db_ctx, result_path, eval_path)
    assert "prompt body" in brief
    assert "Do NOT read `.env`" in brief
    assert "bare ETF tickers" in brief

    task = mod.build_agent_task(
        "2027-01-01", brief_path, result_path, eval_path,
        agy_exe=Path("C:/bin/agy.exe"), agy_model="gemini-4-neon-high", agy_timeout="15m",
    )
    assert "--model gemini-4-neon-high" in task
    assert "--mode accept-edits" in task
    assert "do NOT pass `--dangerously-skip-permissions`" in task


def test_insert_evaluation_writes_all_14_columns(tmp_path):
    mod = _load("insert_evaluation")
    eval_file = tmp_path / "eval_2027-01-01.json"
    eval_file.write_text(json.dumps(_sample_eval()), encoding="utf-8")

    cur = MagicMock()
    conn = MagicMock()
    conn.cursor.return_value = cur
    with patch.object(mod, "get_db_connection", return_value=conn):
        mod.insert_evaluation(str(eval_file), "2027-01-01")

    sql, params = cur.execute.call_args[0]
    assert "phase_probabilities" in sql
    assert "monitoring_triggers" in sql
    assert "sector_rationale" in sql
    assert len(params) == 14
    assert params[0] == "2027-01-01"
    assert json.loads(params[11])[0]["phase"] == "Overheat"
    conn.commit.assert_called_once()


def test_vercel_provider_model_config(monkeypatch):
    info = get_model_info("deepseek/deepseek-v4.1-flash")
    assert info is not None
    assert info.provider == ModelProvider.VERCEL
    assert info.has_json_mode() is False

    monkeypatch.delenv("VERCEL_AI_GATEWAY_API_KEY", raising=False)
    monkeypatch.delenv("AI_GATEWAY_API_KEY", raising=False)
    monkeypatch.delenv("VERCEL_OIDC_TOKEN", raising=False)
    with pytest.raises(ValueError, match="VERCEL_AI_GATEWAY_API_KEY"):
        get_model("deepseek/deepseek-v4.1-flash", ModelProvider.VERCEL)

    monkeypatch.setenv("VERCEL_AI_GATEWAY_API_KEY", "test-key")
    llm = get_model("deepseek/deepseek-v4.1-flash", ModelProvider.VERCEL)
    assert llm.model_name == "deepseek/deepseek-v4.1-flash"
    assert "ai-gateway.vercel.sh" in llm.openai_api_base
