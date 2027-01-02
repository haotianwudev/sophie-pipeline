"""
Investment Clock — combined runner.
Step 1: Fetch FRED data, apply HP filter, upsert to investment_clock_data.
Step 2: Generate Gemini Deep Research prompt and save to investment-clock/prompts/.

Usage:
    cd F:/workspace/sophie-pipeline
    uv run python investment-clock/run.py
"""

import sys
import pathlib

ROOT = pathlib.Path(__file__).parent.parent
sys.path.insert(0, str(ROOT))

from src.agents.investment_clock import run_etl

# Load generate_prompt from the same directory as this script
import importlib.util
_spec = importlib.util.spec_from_file_location(
    "generate_prompt",
    pathlib.Path(__file__).parent / "generate_prompt.py"
)
_mod = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_mod)
generate_prompt = _mod.generate_prompt
save_and_print = _mod.save_and_print


def main():
    import argparse
    import datetime

    parser = argparse.ArgumentParser(description="Investment Clock ETL + prompt generator")
    parser.add_argument("--date", default=None, help="As-of date YYYY-MM-DD for the prompt file (defaults to today)")
    parser.add_argument("--analyze", action="store_true",
                        help="Also run automated deep research, evaluation, and DB upsert via analyze.py")
    args = parser.parse_args()
    if args.date:
        datetime.date.fromisoformat(args.date)

    print("=" * 60)
    print("STEP 1: Running FRED ETL + HP Filter")
    print("=" * 60)
    run_etl()

    print()
    print("=" * 60)
    print("STEP 2: Generating Research Prompt")
    print("=" * 60)
    prompt, today = generate_prompt(prompt_date=args.date)
    save_and_print(prompt, today)

    if args.analyze:
        print()
        print("=" * 60)
        print("STEP 3: Running Automated Research & Evaluation (Vercel DeepSeek)")
        print("=" * 60)
        _analyze_spec = importlib.util.spec_from_file_location(
            "analyze",
            pathlib.Path(__file__).parent / "analyze.py",
        )
        _analyze_mod = importlib.util.module_from_spec(_analyze_spec)
        _analyze_spec.loader.exec_module(_analyze_mod)
        sys.exit(_analyze_mod.run_analysis(biz_date=today))

    print()
    print("Next step (automated): python investment-clock/analyze.py --date " + today)
    print(f"Outputs: investment-clock/prompts/Result-{today}.md and eval_{today}.json")


if __name__ == "__main__":
    main()
