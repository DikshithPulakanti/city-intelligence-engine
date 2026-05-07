"""
Data-quality validation suite for City Intelligence Engine mart tables.

Loads mart_neighborhood_pulse and mart_displacement_risk from DuckDB,
runs Great Expectations validations, prints a summary, and saves a JSON report.

Usage:
    python pipeline/data_quality.py
    python pipeline/data_quality.py --db data/city_intelligence.duckdb
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
from datetime import date, datetime
from pathlib import Path
from typing import Any

import duckdb
import great_expectations as gx
import great_expectations.expectations as gxe
import pandas as pd

logger = logging.getLogger("cie.data_quality")
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
)

# ── Constants ─────────────────────────────────────────────────────────────────

DEFAULT_DB_PATH: str = "data/city_intelligence.duckdb"
REPORTS_DIR: Path = Path("pipeline/reports")
H3_CELL_REGEX: str = r"^[0-9a-f]{15}$"


# ── Data loading ──────────────────────────────────────────────────────────────


def load_table(db_path: str, query: str) -> pd.DataFrame:
    """Execute *query* against the DuckDB file at *db_path* and return a DataFrame."""
    conn = duckdb.connect(db_path, read_only=True)
    try:
        return conn.execute(query).df()
    finally:
        conn.close()


# ── Expectation-suite builders ────────────────────────────────────────────────


def build_pulse_suite(context: gx.DataContext) -> gx.ExpectationSuite:
    """Return a GX ExpectationSuite for mart_neighborhood_pulse."""
    suite = context.suites.add(
        gx.ExpectationSuite(name="neighborhood_pulse_suite")
    )

    # h3_cell must never be null
    suite.add_expectation(
        gxe.ExpectColumnValuesToNotBeNull(column="h3_cell")
    )
    # h3_cell must match 15-char lowercase hex (H3 resolution-8 index)
    suite.add_expectation(
        gxe.ExpectColumnValuesToMatchRegex(
            column="h3_cell",
            regex=H3_CELL_REGEX,
        )
    )
    # complaint_count is non-negative
    suite.add_expectation(
        gxe.ExpectColumnValuesToBeBetween(
            column="complaint_count",
            min_value=0,
        )
    )
    # week must never be null
    suite.add_expectation(
        gxe.ExpectColumnValuesToNotBeNull(column="week")
    )
    # (h3_cell, week) must be unique
    suite.add_expectation(
        gxe.ExpectCompoundColumnsToBeUnique(
            column_list=["h3_cell", "week"]
        )
    )

    return suite


def build_risk_suite(context: gx.DataContext) -> gx.ExpectationSuite:
    """Return a GX ExpectationSuite for mart_displacement_risk."""
    suite = context.suites.add(
        gx.ExpectationSuite(name="displacement_risk_suite")
    )

    # h3_cell must never be null
    suite.add_expectation(
        gxe.ExpectColumnValuesToNotBeNull(column="h3_cell")
    )
    # h3_cell must match H3 format
    suite.add_expectation(
        gxe.ExpectColumnValuesToMatchRegex(
            column="h3_cell",
            regex=H3_CELL_REGEX,
        )
    )
    # displacement_risk_score is clamped to [0.0, 1.0]
    suite.add_expectation(
        gxe.ExpectColumnValuesToBeBetween(
            column="displacement_risk_score",
            min_value=0.0,
            max_value=1.0,
        )
    )
    # week must never be null
    suite.add_expectation(
        gxe.ExpectColumnValuesToNotBeNull(column="week")
    )
    # (h3_cell, week) must be unique
    suite.add_expectation(
        gxe.ExpectCompoundColumnsToBeUnique(
            column_list=["h3_cell", "week"]
        )
    )

    return suite


# ── Validation runner ─────────────────────────────────────────────────────────


def run_validation(
    context: gx.DataContext,
    df: pd.DataFrame,
    suite: gx.ExpectationSuite,
    asset_name: str,
) -> dict[str, Any]:
    """
    Validate *df* against *suite* and return a structured result dict.

    Returns a mapping with keys:
        suite_name, total, passed, failed, pass_rate, results
    """
    data_source = context.data_sources.add_pandas(name=f"{asset_name}_source")
    data_asset = data_source.add_dataframe_asset(name=asset_name)
    batch_def = data_asset.add_batch_definition_whole_dataframe(
        f"{asset_name}_batch"
    )

    validation_def = context.validation_definitions.add(
        gx.ValidationDefinition(
            name=f"{asset_name}_validation",
            data=batch_def,
            suite=suite,
        )
    )

    gx_result = validation_def.run(
        batch_parameters={"dataframe": df}
    )

    results: list[dict[str, Any]] = []
    passed = 0
    failed = 0

    for r in gx_result.results:
        expectation_type: str = r.expectation_config.type
        success: bool = bool(r.success)
        results.append(
            {
                "expectation": expectation_type,
                "kwargs": r.expectation_config.kwargs,
                "success": success,
                "result": r.result,
            }
        )
        if success:
            passed += 1
        else:
            failed += 1

    total = passed + failed
    pass_rate = round(passed / total, 4) if total > 0 else 0.0

    return {
        "suite_name": suite.name,
        "total": total,
        "passed": passed,
        "failed": failed,
        "pass_rate": pass_rate,
        "results": results,
    }


# ── Reporting ─────────────────────────────────────────────────────────────────


def print_summary(report: dict[str, Any]) -> None:
    """Print a human-readable validation summary to stdout."""
    for suite_report in report["suites"]:
        name = suite_report["suite_name"]
        passed = suite_report["passed"]
        total = suite_report["total"]
        rate = suite_report["pass_rate"] * 100
        status = "PASS" if suite_report["failed"] == 0 else "FAIL"

        print(f"\n{'─' * 60}")
        print(f"  Suite : {name}")
        print(f"  Result: {status}  ({passed}/{total} expectations passed — {rate:.1f}%)")
        print(f"{'─' * 60}")

        for r in suite_report["results"]:
            icon = "✓" if r["success"] else "✗"
            print(f"  {icon}  {r['expectation']}")
            if not r["success"]:
                print(f"       kwargs : {r['kwargs']}")
                print(f"       result : {r['result']}")

    overall_pass_rate = report["overall_pass_rate"] * 100
    print(f"\n{'═' * 60}")
    print(f"  OVERALL PASS RATE: {overall_pass_rate:.1f}%")
    print(f"{'═' * 60}\n")


def save_report(report: dict[str, Any]) -> Path:
    """Serialise the full validation report to a dated JSON file."""
    REPORTS_DIR.mkdir(parents=True, exist_ok=True)
    today = date.today().isoformat()
    path = REPORTS_DIR / f"dq_report_{today}.json"
    with path.open("w") as fh:
        json.dump(report, fh, indent=2, default=str)
    logger.info("Data-quality report saved to %s", path)
    return path


# ── Entry point ───────────────────────────────────────────────────────────────


def main(db_path: str = DEFAULT_DB_PATH) -> None:
    """Run the full DQ suite and exit with a non-zero code if any expectation fails."""
    logger.info("Loading mart tables from DuckDB: %s", db_path)

    try:
        pulse_df = load_table(
            db_path,
            "SELECT * FROM mart.mart_neighborhood_pulse",
        )
        risk_df = load_table(
            db_path,
            "SELECT * FROM mart.mart_displacement_risk",
        )
    except Exception as exc:
        logger.error("Failed to load mart tables: %s", exc)
        sys.exit(1)

    logger.info(
        "Loaded neighborhood_pulse(%d rows) displacement_risk(%d rows)",
        len(pulse_df),
        len(risk_df),
    )

    if pulse_df.empty or risk_df.empty:
        logger.warning(
            "One or more mart tables are empty — run dbt first: cd pipeline/dbt && dbt run"
        )

    context = gx.get_context(mode="ephemeral")

    pulse_suite = build_pulse_suite(context)
    risk_suite = build_risk_suite(context)

    pulse_report = run_validation(context, pulse_df, pulse_suite, "neighborhood_pulse")
    risk_report = run_validation(context, risk_df, risk_suite, "displacement_risk")

    all_passed = pulse_report["passed"] + risk_report["passed"]
    all_total = pulse_report["total"] + risk_report["total"]
    overall_pass_rate = round(all_passed / all_total, 4) if all_total > 0 else 0.0

    full_report: dict[str, Any] = {
        "generated_at": datetime.utcnow().isoformat(),
        "db_path": db_path,
        "overall_pass_rate": overall_pass_rate,
        "suites": [pulse_report, risk_report],
    }

    print_summary(full_report)
    save_report(full_report)

    if risk_report["failed"] > 0 or pulse_report["failed"] > 0:
        logger.error("Data quality checks FAILED — see report for details.")
        sys.exit(1)

    logger.info("All data quality checks passed.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="Run Great Expectations DQ suite against CIE mart tables."
    )
    parser.add_argument(
        "--db",
        default=DEFAULT_DB_PATH,
        help="Path to the DuckDB file (default: %(default)s)",
    )
    args = parser.parse_args()
    main(db_path=args.db)
