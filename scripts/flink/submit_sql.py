#!/usr/bin/env python3

import argparse
import re
import subprocess
import sys
from pathlib import Path


CONTAINER = "rma-flink-jobmanager"
SQL_CLIENT = "/opt/flink/bin/sql-client.sh"

CATALOG_FILE = Path("flink/jobs/catalog_init.runtime.sql")

ERROR_MARKERS = [
    "[ERROR] Could not execute SQL statement",
    "SqlValidatorException",
    "SqlExecutionException",
    "ValidationException",
    "TableException",
    "ParseException",
    "IllegalArgumentException",
    "Exception in thread",
]

QUALITY_EXPECTATIONS = {
    "01_gold_reconciliation.sql": 4,
    "02_gold_account_coverage.sql": 6,
    "03_identify_missing_accounts.sql": 0,
}


def check_file_exists(path: Path) -> None:
    if not path.is_file():
        raise FileNotFoundError(f"File not found: {path}")


def check_container_running() -> None:
    result = subprocess.run(
        [
            "docker",
            "inspect",
            "-f",
            "{{.State.Running}}",
            CONTAINER,
        ],
        capture_output=True,
        text=True,
    )

    if result.returncode != 0:
        raise RuntimeError("Unable to inspect Flink container.")

    if result.stdout.strip().lower() != "true":
        raise RuntimeError("Flink container is not running.")


def prepare_sql(query_file: Path) -> str:
    check_file_exists(CATALOG_FILE)
    check_file_exists(query_file)

    catalog_sql = CATALOG_FILE.read_text(encoding="utf-8")
    query_sql = query_file.read_text(encoding="utf-8")

    return (
        catalog_sql
        + "\n\n"
        + "SET 'sql-client.execution.result-mode' = 'TABLEAU';"
        + "\n\n"
        + query_sql
        + "\n"
    )


def contains_sql_error(output: str) -> bool:
    return any(marker in output for marker in ERROR_MARKERS)


def extract_result_lines(output: str) -> list[str]:
    """Extract result-table lines without printing echoed SQL/configuration."""

    selected = []

    for line in output.splitlines():
        stripped = line.strip()

        if stripped.startswith("|") and stripped.endswith("|"):
            selected.append(stripped)

        elif re.search(r"\bEmpty set\b", stripped, re.IGNORECASE):
            selected.append(stripped)

        elif re.search(r"\b\d+\s+rows?\s+in\s+set\b", stripped):
            selected.append(stripped)

    return selected


def validate_quality_result(
    query_file: Path,
    output: str,
) -> tuple[bool, str]:

    filename = query_file.name

    if filename not in QUALITY_EXPECTATIONS:
        return True, "No predefined quality validation for this SQL file."

    expected = QUALITY_EXPECTATIONS[filename]

    if filename in (
        "01_gold_reconciliation.sql",
        "02_gold_account_coverage.sql",
    ):
        status_rows = re.findall(
            r"(?m)^\s*\|.*\|\s*(PASS|FAIL)\s*\|\s*$",
            output,
        )

        if len(status_rows) != expected:
            return False, (
                f"Expected {expected} validation rows, "
                f"but found {len(status_rows)}."
            )

        failures = status_rows.count("FAIL")

        if failures:
            return False, f"{failures} quality validation(s) failed."

        return True, f"All {expected} quality validations passed."

    if filename == "03_identify_missing_accounts.sql":

        if re.search(r"\bEmpty set\b", output, re.IGNORECASE):
            return True, "No missing accounts found."

        zero_rows = re.search(
            r"\b0\s+rows?\s+in\s+set\b",
            output,
            re.IGNORECASE,
        )

        if zero_rows:
            return True, "No missing accounts found."

        nonzero_rows = re.search(
            r"\b([1-9]\d*)\s+rows?\s+in\s+set\b",
            output,
            re.IGNORECASE,
        )

        if nonzero_rows:
            return False, (
                f"Missing-account query returned "
                f"{nonzero_rows.group(1)} row(s)."
            )

        return False, "Unable to verify missing-account query result."

    return False, "Unknown quality validation."


def submit_sql(
    query_file: Path,
    timeout: int = 900,
    dry_run: bool = False,
) -> int:

    print("=" * 65)
    print("FLINK SQL SUBMISSION")
    print("=" * 65)
    print(f"SQL file       : {query_file}")
    print(f"Flink container: {CONTAINER}")
    print("Execution mode : BATCH")
    print("Result mode    : TABLEAU")
    print("=" * 65)

    try:
        combined_sql = prepare_sql(query_file)

    except (FileNotFoundError, OSError) as exc:
        print(f"ERROR: {exc}")
        return 1

    print(f"SQL characters: {len(combined_sql)}")

    if dry_run:
        print("DRY RUN: SQL prepared successfully. Nothing submitted.")
        return 0

    try:
        check_container_running()

    except RuntimeError as exc:
        print(f"ERROR: {exc}")
        return 1

    command = [
        "docker",
        "exec",
        "-i",
        CONTAINER,
        SQL_CLIENT,
        "-D",
        "execution.runtime-mode=BATCH",
        "-f",
        "/dev/stdin",
    ]

    print("\nSubmitting SQL to Flink...")

    try:
        result = subprocess.run(
            command,
            input=combined_sql,
            capture_output=True,
            text=True,
            timeout=timeout,
        )

    except subprocess.TimeoutExpired:
        print(f"FAILED: SQL exceeded {timeout} seconds.")
        return 1

    except OSError as exc:
        print(f"FAILED: Unable to execute Docker command: {exc}")
        return 1

    output = (result.stdout or "") + "\n" + (result.stderr or "")

    # Print only result rows, never the echoed catalog configuration.
    for line in extract_result_lines(result.stdout or ""):
        print(line)

    if result.returncode != 0:
        print("\nFAILED: Flink SQL Client returned a non-zero exit code.")
        return result.returncode

    if contains_sql_error(output):
        print("\nFAILED: SQL execution error detected.")
        return 1

    print("\nSQL execution: PASS")

    quality_passed, quality_message = validate_quality_result(
        query_file,
        result.stdout or "",
    )

    print(f"Data quality  : {'PASS' if quality_passed else 'FAIL'}")
    print(f"Validation    : {quality_message}")

    if not quality_passed:
        print("\nFAILED: Gold quality gate rejected the result.")
        return 1

    print("\nSUCCESS:", query_file.name)
    print("=" * 65)

    return 0


def main() -> int:

    parser = argparse.ArgumentParser(
        description="Submit and validate Flink SQL scripts."
    )

    parser.add_argument(
        "sql_file",
        type=Path,
        help="SQL file to execute.",
    )

    parser.add_argument(
        "--timeout",
        type=int,
        default=900,
        help="Maximum execution time in seconds.",
    )

    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Prepare SQL without submitting it.",
    )

    args = parser.parse_args()

    return submit_sql(
        query_file=args.sql_file,
        timeout=args.timeout,
        dry_run=args.dry_run,
    )


if __name__ == "__main__":
    sys.exit(main())
