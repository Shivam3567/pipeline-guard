"""One-command pipeline entry point.

Examples
--------
Run Bronze -> Silver -> Gold -> DQ against existing landing files::

    python run_all.py

Generate the sample data first, then run everything::

    python run_all.py --generate

Run only the DQ step against the current lakehouse::

    python run_all.py --steps dq

Exit codes: ``0`` success, ``1`` pipeline failure (including a critical DQ
check), ``2`` invalid command-line usage.
"""

from __future__ import annotations

import argparse
import subprocess
import sys
from pathlib import Path

from pipeline_guard.config import apply_cli_overrides, load_settings
from pipeline_guard.dq import CriticalCheckFailure
from pipeline_guard.logging_utils import configure_logging, get_logger
from pipeline_guard.pipeline import ALL_STEPS, PipelineSummary, run_pipeline

logger = get_logger("run_all")


def parse_steps(value: str) -> tuple[str, ...]:
    """Accept ``bronze,silver,dq`` and return canonical order."""
    requested = {part.strip().lower() for part in value.split(",") if part.strip()}
    unknown = sorted(requested - set(ALL_STEPS))
    if unknown:
        raise argparse.ArgumentTypeError(
            f"unknown step(s) {unknown}; choose from {list(ALL_STEPS)}"
        )
    if not requested:
        raise argparse.ArgumentTypeError("at least one step is required")
    return tuple(step for step in ALL_STEPS if step in requested)


def format_summary(summary: PipelineSummary) -> str:
    lines = [
        f"run_id       : {summary.run_id}",
        f"status       : {summary.status}",
        f"duration     : {summary.duration_seconds:.2f}s",
        f"failed checks: {summary.failed_checks}",
        "",
        f"{'STEP':<10}{'STATUS':<10}{'ROWS IN':>12}{'ROWS OUT':>12}"
        f"{'FAILED':>8}{'SECONDS':>10}",
    ]
    for outcome in summary.outcomes:
        lines.append(
            f"{outcome.step:<10}{outcome.status:<10}"
            f"{outcome.rows_in:>12,}{outcome.rows_out:>12,}"
            f"{outcome.failed_checks:>8}{outcome.duration:>10.2f}"
        )
    return "\n".join(lines)


def generate_sample_data() -> None:
    """Regenerate landing files and Parquet, using this interpreter."""
    root = Path(__file__).resolve().parent
    for script in ("scripts/generate_sample_data.py", "scripts/csv_to_parquet.py"):
        logger.info("running %s", script)
        subprocess.run(
            [sys.executable, str(root / script)],
            cwd=root,
            check=True,
        )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--profile", default=None, help="config profile (local|databricks)")
    parser.add_argument("--lakehouse", default=None, help="override the lakehouse path")
    parser.add_argument(
        "--steps",
        type=parse_steps,
        default=ALL_STEPS,
        help="comma-separated subset of bronze,silver,gold,dq (default: all)",
    )
    parser.add_argument(
        "--generate",
        action="store_true",
        help="regenerate data/landing and Parquet before running (local only)",
    )
    parser.add_argument("--json-logs", action="store_true", help="emit JSON log lines")
    parser.add_argument("--run-id", default=None, help="use an explicit run id")
    args = parser.parse_args(argv)

    try:
        settings = load_settings(profile=args.profile)
        settings = apply_cli_overrides(settings, lakehouse=args.lakehouse)
        configure_logging(settings=settings, json_mode=args.json_logs)

        if args.generate:
            if settings.profile != "local":
                parser.error("--generate is only supported with the local profile")
            generate_sample_data()

        summary = run_pipeline(settings, steps=args.steps, run_id=args.run_id)
    except CriticalCheckFailure as exc:
        print(f"\nPIPELINE STOPPED BY CRITICAL DQ FAILURE: {exc}", file=sys.stderr)
        return 1
    except Exception as exc:
        print(f"\nPIPELINE FAILED: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1

    print()
    print(format_summary(summary))
    print("\nAudit trail:")
    for table in ("pipeline_runs", "pipeline_run_checks"):
        if settings.storage.backend == "unity":
            print(f"  {settings.storage.catalog}.audit_{table}")
        else:
            print(f"  {settings.layer_path('audit', table)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
