"""
data_quality_report.py

Airflow-friendly refactor:
- Pass a dict of dataset_name -> file_path
- Runs Great Expectations validations
- Generates a PDF data quality report (ReportLab)
- Returns a JSON-serializable summary dict (good for XCom)

Expected keys in `files` (customizable):
  - "category"     -> category_tree.csv
  - "item"         -> item_properties_part1.csv
  - "interaction"  -> events.csv
"""

from __future__ import annotations

import json
import logging
import os
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Dict, List, Optional, Tuple

import pandas as pd

# Great Expectations
import great_expectations as gx

# PDF (ReportLab)
from reportlab.lib import colors
from reportlab.lib.pagesizes import A4
from reportlab.lib.styles import getSampleStyleSheet
from reportlab.platypus import Paragraph, SimpleDocTemplate, Spacer, Table, TableStyle
import sys

sys.path.append("/opt/airflow")
from pathutil import get_target_dir


# --------------------------------------------------------------------------------------
# LOGGING
# --------------------------------------------------------------------------------------

logger = logging.getLogger(__name__)
if not logger.handlers:
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s"
    )

# Silence noisy GX loggers
logging.getLogger("great_expectations").setLevel(logging.ERROR)
logging.getLogger("great_expectations.execution_engine").setLevel(logging.ERROR)
logging.getLogger("great_expectations.expectations").setLevel(logging.ERROR)


# --------------------------------------------------------------------------------------
# CONFIG / TYPES
# --------------------------------------------------------------------------------------

DEFAULT_DATASET_KEYS = {
    "category": "Category Tree",
    "item": "Item Detail",
    "interaction": "User Interaction",
}


class DataValidationError(RuntimeError):
    pass


@dataclass(frozen=True)
class DatasetResultSummary:
    dataset_key: str
    dataset_name: str
    path: str
    rows: int
    cols: int
    evaluated_expectations: int
    successful_expectations: int
    unsuccessful_expectations: int
    success_percent: float
    success: bool
    failures: List[Dict[str, Any]]  # trimmed failures for PDF readability


# --------------------------------------------------------------------------------------
# IO
# --------------------------------------------------------------------------------------


def load_csv(path: str) -> pd.DataFrame:
    if not os.path.exists(path):
        raise FileNotFoundError(f"{path} file not found at: {path}")

    logger.info("Loading %s", path)
    df = pd.read_csv(path)
    logger.info("%s loaded | shape=%s", path, df.shape)
    return df


# --------------------------------------------------------------------------------------
# GREAT EXPECTATIONS (GX)
# --------------------------------------------------------------------------------------

_GX_CONTEXT = gx.get_context()


def get_validator(df):
    return gx.validator.validator.Validator(
        execution_engine=gx.execution_engine.PandasExecutionEngine(),
        batches=[gx.core.batch.Batch(data=df)],
        data_context=_GX_CONTEXT,
        include_rendered_content=False,
        result_format="COMPLETE",
    )


def _trim_failures(
    validation_result: Any, *, max_failures: int = 25
) -> List[Dict[str, Any]]:
    """
    Convert GE ValidationResult to a small, JSON/PDF-friendly structure.
    """
    try:
        result_dict = validation_result.to_json_dict()
    except Exception:
        # best-effort fallback
        result_dict = getattr(validation_result, "__dict__", {})

    failures: List[Dict[str, Any]] = []
    for r in result_dict.get("results") or []:
        if r.get("success") is True:
            continue

        exp = r.get("expectation_config", {}) or {}
        res = r.get("result", {}) or {}

        failures.append(
            {
                "expectation_type": exp.get("expectation_type"),
                "kwargs": exp.get("kwargs", {}),
                "unexpected_count": res.get("unexpected_count"),
                "unexpected_percent": res.get("unexpected_percent"),
                "partial_unexpected_list": res.get("partial_unexpected_list", []),
            }
        )

        if len(failures) >= max_failures:
            break

    return failures


def validate_category(df: pd.DataFrame):
    logger.info("Validating Category Tree")
    v = get_validator(df)

    v.expect_table_columns_to_match_set(["categoryid", "parentid"], exact_match=True)
    v.expect_column_values_to_not_be_null("categoryid")
    v.expect_column_values_to_be_unique("categoryid")

    return v.validate()


def validate_item(df: pd.DataFrame):
    logger.info("Validating Item Detail")
    v = get_validator(df)

    v.expect_table_columns_to_match_set(
        ["timestamp", "itemid", "property", "value"], exact_match=True
    )

    v.expect_column_values_to_not_be_null("timestamp")
    v.expect_column_values_to_not_be_null("itemid")
    v.expect_column_values_to_not_be_null("property")
    v.expect_column_values_to_not_be_null("value")

    v.expect_column_values_to_be_between("timestamp", min_value=0)

    # value is mixed type → no numeric-only constraint
    return v.validate()


def validate_interaction(
    df: pd.DataFrame,
    valid_item_ids: List[Any],
    *,
    max_set_expectation_size: int = 50_000,
):
    logger.info("Validating User Interaction")
    v = get_validator(df)

    v.expect_table_columns_to_match_set(
        ["timestamp", "visitorid", "event", "itemid", "transactionid"],
        exact_match=True,
    )
    v.expect_column_values_to_not_be_null("timestamp")
    v.expect_column_values_to_not_be_null("visitorid")
    v.expect_column_values_to_not_be_null("event")
    v.expect_column_values_to_not_be_null("itemid")

    v.expect_column_values_to_be_in_set("event", ["view", "addtocart", "transaction"])

    # Optional referential check: interaction.itemid must exist in item.itemid
    # Guarded because GE in-set expectation with huge sets can be heavy.
    if valid_item_ids and len(valid_item_ids) <= max_set_expectation_size:
        v.expect_column_values_to_be_in_set("itemid", valid_item_ids)
    else:
        # If too large, do a pandas-side check and add it to the report via a soft failure note
        # (We can't easily add a custom GE expectation without more scaffolding.)
        interaction_item_ids = set(df["itemid"].dropna().unique().tolist())
        item_ids = set(valid_item_ids or [])
        invalid = interaction_item_ids - item_ids
        if invalid:
            # Force a failure that will show up in report by using a false expectation on a dummy column
            # Create a temp column and assert all values equal 1 only if no invalids.
            df2 = df.copy()
            df2["_ref_integrity_ok"] = 0  # fail
            v2 = get_validator(df2)
            v2.expect_column_values_to_be_in_set("_ref_integrity_ok", [1])
            return v2.validate()

    return v.validate()


# --------------------------------------------------------------------------------------
# PDF REPORT
# --------------------------------------------------------------------------------------


def _make_summary_table(summaries: List[DatasetResultSummary]) -> Table:
    headers = [
        "Dataset",
        "Rows",
        "Cols",
        "Checks",
        "Passed",
        "Failed",
        "Success %",
        "Status",
    ]
    data = [headers]
    for s in summaries:
        data.append(
            [
                s.dataset_name,
                str(s.rows),
                str(s.cols),
                str(s.evaluated_expectations),
                str(s.successful_expectations),
                str(s.unsuccessful_expectations),
                f"{s.success_percent:.2f}",
                "PASS" if s.success else "FAIL",
            ]
        )

    tbl = Table(data, hAlign="LEFT")
    tbl.setStyle(
        TableStyle(
            [
                ("BACKGROUND", (0, 0), (-1, 0), colors.HexColor("#F0F0F0")),
                ("TEXTCOLOR", (0, 0), (-1, 0), colors.black),
                ("FONTNAME", (0, 0), (-1, 0), "Helvetica-Bold"),
                ("GRID", (0, 0), (-1, -1), 0.5, colors.grey),
                ("ALIGN", (1, 1), (-2, -1), "RIGHT"),
                ("ALIGN", (-1, 1), (-1, -1), "CENTER"),
                ("VALIGN", (0, 0), (-1, -1), "MIDDLE"),
                (
                    "ROWBACKGROUNDS",
                    (0, 1),
                    (-1, -1),
                    [colors.white, colors.HexColor("#FAFAFA")],
                ),
            ]
        )
    )
    return tbl


def generate_pdf_report(
    output_pdf_path: str,
    run_metadata: Dict[str, Any],
    summaries: List[DatasetResultSummary],
) -> None:
    os.makedirs(os.path.dirname(output_pdf_path) or ".", exist_ok=True)

    styles = getSampleStyleSheet()
    doc = SimpleDocTemplate(output_pdf_path, pagesize=A4, title="Data Quality Report")

    story = []
    story.append(Paragraph("Data Quality Report", styles["Title"]))
    story.append(Spacer(1, 8))

    meta_lines = [
        f"<b>Run timestamp:</b> {run_metadata.get('run_timestamp')}",
        f"<b>Airflow run id:</b> {run_metadata.get('airflow_run_id', 'N/A')}",
        f"<b>Environment:</b> {run_metadata.get('environment', 'N/A')}",
    ]
    story.append(Paragraph("<br/>".join(meta_lines), styles["Normal"]))
    story.append(Spacer(1, 12))

    story.append(Paragraph("Summary", styles["Heading2"]))
    story.append(_make_summary_table(summaries))
    story.append(Spacer(1, 14))

    story.append(Paragraph("Failures (first 25 per dataset)", styles["Heading2"]))
    story.append(Spacer(1, 6))

    for s in summaries:
        story.append(Paragraph(f"{s.dataset_name}", styles["Heading3"]))
        story.append(Paragraph(f"<b>Source:</b> {s.path}", styles["Normal"]))
        story.append(Spacer(1, 6))

        if s.success:
            story.append(Paragraph("No failures - PASSED", styles["Normal"]))
            story.append(Spacer(1, 10))
            continue

        if not s.failures:
            story.append(
                Paragraph(
                    "Failed, but no failure details were captured.", styles["Normal"]
                )
            )
            story.append(Spacer(1, 10))
            continue

        for idx, f in enumerate(s.failures, start=1):
            exp = f.get("expectation_type")
            kwargs = f.get("kwargs", {})
            unexpected_count = f.get("unexpected_count")
            unexpected_percent = f.get("unexpected_percent")
            partial = f.get("partial_unexpected_list", [])

            story.append(
                Paragraph(
                    f"{idx}. <b>{exp}</b><br/>"
                    f"<b>kwargs:</b> {json.dumps(kwargs, ensure_ascii=False)}<br/>"
                    f"<b>unexpected_count:</b> {unexpected_count} | "
                    f"<b>unexpected_percent:</b> {unexpected_percent}<br/>"
                    f"<b>sample unexpected:</b> {json.dumps(partial, ensure_ascii=False)}",
                    styles["BodyText"],
                )
            )
            story.append(Spacer(1, 8))

        story.append(Spacer(1, 8))

    doc.build(story)
    logger.info("PDF report written to %s", output_pdf_path)


# --------------------------------------------------------------------------------------
# ORCHESTRATION (AIRFLOW-FRIENDLY ENTRYPOINT)
# --------------------------------------------------------------------------------------


def run_data_quality_validations(
    base_path: str,
    files: Dict[str, str],
    output_pdf_path: str,
    execution_date: Any,
    airflow_run_id: Optional[str] = None,
    environment: Optional[str] = None,
    fail_on_error: bool = True,
) -> Dict[str, Any]:
    """
    Main entrypoint for Airflow PythonOperator / @task.

    Parameters
    ----------
    files:
        Dict of csv file path.
        Must include: "category", "item", "events".
    output_pdf_path:
        Where the PDF will be saved.
    airflow_run_id, environment:
        Optional metadata for the report.
    fail_on_error:
        If True, raises DataValidationError when validations fail (Airflow will mark task failed).
        If False, returns success flags but does not raise.

    Returns
    -------
    JSON-serializable dict with overall and per-dataset results.
    """

    run_ts = datetime.utcnow().isoformat(timespec="seconds") + "Z"
    run_metadata = {
        "run_timestamp": run_ts,
        "airflow_run_id": airflow_run_id,
        "environment": environment,
    }

    # Load

    category_file = (
        f"{get_target_dir(base_path,"batch",execution_date)}/{files["category"]}"
    )
    item_file = f"{get_target_dir(base_path,"batch",execution_date)}/{files["item"]}"
    events_file = f"{get_target_dir(base_path,"api",execution_date)}/{files["events"]}"

    category_df = load_csv(category_file)
    item_df = load_csv(item_file)
    interaction_df = load_csv(events_file)

    # Validate
    category_result = validate_category(category_df)
    item_result = validate_item(item_df)

    valid_item_ids = item_df["itemid"].dropna().unique().tolist()
    interaction_result = validate_interaction(interaction_df, valid_item_ids)
    print(interaction_df.dtypes)
    print("-------")
    print(item_df.dtypes)

    # Summarize
    def summarize(
        key: str, path: str, df: pd.DataFrame, result: Any
    ) -> DatasetResultSummary:
        stats = result.statistics
        return DatasetResultSummary(
            dataset_key=key,
            dataset_name=key,
            path=path,
            rows=int(df.shape[0]),
            cols=int(df.shape[1]),
            evaluated_expectations=int(stats.get("evaluated_expectations", 0)),
            successful_expectations=int(stats.get("successful_expectations", 0)),
            unsuccessful_expectations=int(stats.get("unsuccessful_expectations", 0)),
            success_percent=float(stats.get("success_percent", 0.0)),
            success=bool(result.success),
            failures=_trim_failures(result, max_failures=25),
        )

    summaries = [
        summarize("category", files["category"], category_df, category_result),
        summarize("item", files["item"], item_df, item_result),
        summarize("events", files["events"], interaction_df, interaction_result),
    ]

    print(summaries)

    output_pdf_path = f"{output_pdf_path}/{execution_date}/data_quality/dq_report.pdf"
    # Write PDF
    # generate_pdf_report(output_pdf_path, run_metadata, summaries)

    overall_success = all(s.success for s in summaries)
    payload = {
        "overall_success": overall_success,
        "run_metadata": run_metadata,
        "output_pdf_path": output_pdf_path,
        "datasets": [
            {
                "dataset_key": s.dataset_key,
                "dataset_name": s.dataset_name,
                "path": s.path,
                "rows": s.rows,
                "cols": s.cols,
                "evaluated_expectations": s.evaluated_expectations,
                "successful_expectations": s.successful_expectations,
                "unsuccessful_expectations": s.unsuccessful_expectations,
                "success_percent": s.success_percent,
                "success": s.success,
                "failures": s.failures,
            }
            for s in summaries
        ],
    }

    if fail_on_error and not overall_success:
        # Raise after writing the report so Airflow still has the artifact.
        raise DataValidationError(
            f"Data quality validations failed. PDF report generated at: {output_pdf_path}"
        )

    return payload


op_kwargs = {
    "base_path": "/Users/gaurangagarwal/workspace/dm4ml-assignment/recomart-pipeline/data/local-lake",
    "files": {
        "category": "category_tree.csv",
        "item": "item_properties.csv",
        "events": "events.csv",
    },
    "execution_date": "2026-01-19",
    "output_pdf_path": "./test-report",
    "fail_on_error": False,
    "airflow_run_id": "1",
    "environment": "dev",
}
if __name__ == "__main__":
    run_data_quality_validations(**op_kwargs)
