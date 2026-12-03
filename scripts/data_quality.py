"""
Data Quality checks module for the weather ETL pipeline.
Run standalone to validate the data warehouse state.
"""

import psycopg2
import logging
from dataclasses import dataclass
from typing import List
from datetime import datetime, timedelta

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


@dataclass
class QualityCheck:
    name: str
    query: str
    expected: str  # 'zero_rows' | 'non_zero' | 'positive'
    severity: str  # 'critical' | 'warning'


QUALITY_CHECKS: List[QualityCheck] = [
    QualityCheck(
        name="no_null_temperatures",
        query="SELECT COUNT(*) FROM raw_weather WHERE temperature_celsius IS NULL",
        expected="zero_rows",
        severity="critical",
    ),
    QualityCheck(
        name="no_future_timestamps",
        query="SELECT COUNT(*) FROM raw_weather WHERE timestamp_utc > NOW() + INTERVAL '1 hour'",
        expected="zero_rows",
        severity="critical",
    ),
    QualityCheck(
        name="humidity_in_range",
        query="SELECT COUNT(*) FROM raw_weather WHERE humidity_percent < 0 OR humidity_percent > 100",
        expected="zero_rows",
        severity="critical",
    ),
    QualityCheck(
        name="recent_data_exists",
        query="SELECT COUNT(*) FROM raw_weather WHERE ingested_at > NOW() - INTERVAL '2 hours'",
        expected="non_zero",
        severity="warning",
    ),
    QualityCheck(
        name="all_cities_present_today",
        query="""SELECT COUNT(DISTINCT city) FROM raw_weather
                 WHERE DATE(timestamp_utc) = CURRENT_DATE""",
        expected="positive",
        severity="warning",
    ),
]


def run_quality_checks(connection_string: str) -> dict:
    results = {"passed": [], "failed": [], "warnings": []}

    with psycopg2.connect(connection_string) as conn:
        with conn.cursor() as cur:
            for check in QUALITY_CHECKS:
                cur.execute(check.query)
                count = cur.fetchone()[0]

                passed = False
                if check.expected == "zero_rows":
                    passed = count == 0
                elif check.expected == "non_zero":
                    passed = count > 0
                elif check.expected == "positive":
                    passed = count > 0

                status = "PASS" if passed else "FAIL"
                log_msg = f"[{status}] {check.name}: count={count}"

                if passed:
                    results["passed"].append(check.name)
                    logger.info(log_msg)
                elif check.severity == "critical":
                    results["failed"].append(check.name)
                    logger.error(log_msg)
                else:
                    results["warnings"].append(check.name)
                    logger.warning(log_msg)

    return results


if __name__ == "__main__":
    conn_str = "postgresql://airflow:airflow@localhost:5432/airflow"
    results = run_quality_checks(conn_str)

    print(f"\n=== Data Quality Report ===")
    print(f"Passed : {len(results['passed'])}")
    print(f"Warnings: {len(results['warnings'])}")
    print(f"Failed  : {len(results['failed'])}")

    if results["failed"]:
        print(f"\nCritical failures: {results['failed']}")
        exit(1)
