"""Ask the Pipeline Guard NL-to-SQL assistant a question.

Examples
--------
    python scripts/ask.py "Who scored the most runs in 2018?"
    python scripts/ask.py --provider groq --show-sql "Top 5 bowlers by economy in 2025"
    python scripts/ask.py --json "How many matches were played in 2022?"

The Gold step must have run first: ``python run_all.py --steps gold``.
"""

from __future__ import annotations

import argparse
import json
import sys
from dataclasses import replace

from pipeline_guard.ai import AssistantError, ProviderError, ask
from pipeline_guard.catalog import Catalog, CatalogError
from pipeline_guard.config import apply_cli_overrides, load_settings
from pipeline_guard.logging_utils import configure_logging, get_logger
from pipeline_guard.spark import build_spark, stop_spark

logger = get_logger("ask")


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("question", nargs="+", help="natural-language question")
    parser.add_argument("--profile", default=None, help="config profile (local|databricks)")
    parser.add_argument("--lakehouse", default=None, help="override the lakehouse path")
    parser.add_argument(
        "--provider",
        default=None,
        choices=["groq", "openai", "ollama", "offline"],
        help="override ai.provider for this question",
    )
    parser.add_argument("--max-rows", type=int, default=None, help="override ai.max_rows")
    parser.add_argument("--show-sql", action="store_true", help="print the generated SQL")
    parser.add_argument("--json", action="store_true", help="print the full answer as JSON")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    settings = load_settings(profile=args.profile)
    settings = apply_cli_overrides(settings, lakehouse=args.lakehouse)
    if args.provider or args.max_rows:
        settings = replace(
            settings,
            ai=replace(
                settings.ai,
                provider=args.provider or settings.ai.provider,
                max_rows=args.max_rows or settings.ai.max_rows,
            ),
        )
    configure_logging(settings=settings)

    question = " ".join(args.question).strip()
    spark = build_spark(settings, "ask")
    try:
        catalog = Catalog(spark, settings)
        try:
            catalog.register_layer("gold")
        except CatalogError as exc:
            raise AssistantError(
                f"Gold tables are missing ({exc}). Run 'python run_all.py --steps gold' first."
            ) from exc

        answer = ask(question, settings, spark)
        if args.json:
            print(json.dumps(answer.to_dict(), indent=2))
        else:
            print(f"\nQ: {answer.question}")
            print(
                f"provider={answer.provider} tables={', '.join(answer.tables)} "
                f"rows={answer.row_count} latency={answer.latency_seconds:.2f}s"
            )
            if args.show_sql:
                print(f"\nSQL:\n{answer.sql}\n")
            if answer.rows:
                spark.createDataFrame(answer.rows).show(truncate=False)
            else:
                print("(no rows)")
            if answer.truncated:
                print(f"NOTE: output truncated to {settings.ai.max_rows} rows")
            for note in answer.notes:
                print(f"NOTE: {note}")
        return 0
    except (AssistantError, ProviderError) as exc:
        print(f"\nASSISTANT ERROR: {exc}", file=sys.stderr)
        return 1
    finally:
        stop_spark()


if __name__ == "__main__":
    sys.exit(main())
