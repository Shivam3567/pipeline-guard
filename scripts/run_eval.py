"""Run the 20-question NL-to-SQL evaluation and write JSON + Markdown reports.

Examples
--------
    python scripts/run_eval.py                       # configured provider
    python scripts/run_eval.py --provider offline    # credential-free smoke test
    python scripts/run_eval.py --min-accuracy 0.8    # exit 1 below 80%

The Gold step must have run first: ``python run_all.py --steps gold``.
"""

from __future__ import annotations

import argparse
import sys
from dataclasses import replace
from pathlib import Path

from pipeline_guard.ai import run_eval, write_report
from pipeline_guard.catalog import CatalogError
from pipeline_guard.config import apply_cli_overrides, load_settings
from pipeline_guard.logging_utils import configure_logging, get_logger
from pipeline_guard.spark import build_spark, stop_spark

logger = get_logger("run_eval")


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--profile", default=None, help="config profile (local|databricks)")
    parser.add_argument("--lakehouse", default=None, help="override the lakehouse path")
    parser.add_argument(
        "--provider",
        default=None,
        choices=["groq", "openai", "ollama", "offline"],
        help="override ai.provider for this run",
    )
    parser.add_argument("--cases", default=None, help="alternative cases.yaml")
    parser.add_argument("--out-dir", default=None, help="report directory (default: eval/)")
    parser.add_argument(
        "--min-accuracy",
        type=float,
        default=None,
        help="exit 1 when accuracy is below this fraction (e.g. 0.8)",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    settings = load_settings(profile=args.profile)
    settings = apply_cli_overrides(settings, lakehouse=args.lakehouse)
    if args.provider:
        settings = replace(settings, ai=replace(settings.ai, provider=args.provider))
    configure_logging(settings=settings)

    spark = build_spark(settings, "eval")
    try:
        summary = run_eval(settings, spark, cases=_load_cases(args.cases))
    except (RuntimeError, CatalogError) as exc:
        print(f"\nEVALUATION FAILED: {exc}", file=sys.stderr)
        return 1
    finally:
        stop_spark()

    out_dir = Path(args.out_dir) if args.out_dir else settings.paths.eval
    json_path, markdown_path = write_report(summary, out_dir)

    print(f"\nprovider: {summary.provider}")
    for result in summary.results:
        flag = "PASS" if result.passed else "FAIL"
        detail = f"  {result.error}" if result.error else ""
        print(f"{flag}  {result.case_id}  {result.question}{detail}")
    print(
        f"\nexecution accuracy: {summary.passed}/{summary.total} "
        f"({summary.accuracy:.1%}) in {summary.duration_seconds:.2f}s"
    )
    print(f"reports: {json_path}")
    print(f"         {markdown_path}")

    if args.min_accuracy is not None and summary.accuracy < args.min_accuracy:
        print(
            f"\nACCURACY GATE FAILED: {summary.accuracy:.1%} < {args.min_accuracy:.1%}",
            file=sys.stderr,
        )
        return 1
    return 0


def _load_cases(path: str | None):
    if not path:
        return None
    from pipeline_guard.ai import load_cases

    return load_cases(path)


if __name__ == "__main__":
    sys.exit(main())
