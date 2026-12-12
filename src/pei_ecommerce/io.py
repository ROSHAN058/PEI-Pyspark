"""Serverless-compatible I/O utilities for reading sources and writing Delta/Parquet tables."""

from __future__ import annotations

import xml.etree.ElementTree as ET
import zipfile
from pathlib import Path
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import StringType, StructField, StructType

from pei_ecommerce.config import PipelineConfig, SourceDatasetConfig
from pei_ecommerce.exceptions import IngestionError, TransformationError
from pei_ecommerce.logging_utils import get_logger

logger = get_logger(__name__)

_XLSX_NS = {"main": "http://schemas.openxmlformats.org/spreadsheetml/2006/main"}


def get_spark_session(app_name: str = "pei_ecommerce_sales") -> SparkSession:
    """Return active SparkSession on Databricks (including Serverless) or build a local one."""
    active = SparkSession.getActiveSession()
    if active is not None:
        return active
    return SparkSession.builder.appName(app_name).getOrCreate()


def ensure_schemas(spark: SparkSession, config: PipelineConfig) -> None:
    """Create Bronze, Silver, and Gold schemas idempotently."""
    for layer in ("bronze", "silver", "gold"):
        namespace = config.schema_namespace(layer)
        logger.info("Ensuring schema exists: %s", namespace)
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {namespace}")


def _normalize_excel_cell(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, float) and value.is_integer():
        return str(int(value))
    text = str(value)
    return text if text != "" else None


def _read_xlsx_with_openpyxl(file_path: Path, sheet_name: str | None) -> tuple[list[str], list[tuple[str | None, ...]]]:
    import openpyxl  # type: ignore[import-untyped]

    wb = openpyxl.load_workbook(filename=str(file_path), read_only=True, data_only=True)
    try:
        if sheet_name and sheet_name in wb.sheetnames:
            ws = wb[sheet_name]
        else:
            ws = wb[wb.sheetnames[0]]

        rows_iter = ws.iter_rows(values_only=True)
        try:
            header_row = next(rows_iter)
        except StopIteration as exc:
            raise IngestionError(f"Excel file '{file_path}' is empty.") from exc

        headers = [str(col).strip() if col is not None else f"col_{idx}" for idx, col in enumerate(header_row)]
        num_cols = len(headers)
        records: list[tuple[str | None, ...]] = []
        for raw_row in rows_iter:
            padded = list(raw_row[:num_cols]) + [None] * max(0, num_cols - len(raw_row))
            if all(v is None or str(v).strip() == "" for v in padded):
                continue
            records.append(tuple(_normalize_excel_cell(v) for v in padded))
        return headers, records
    finally:
        wb.close()


def _col_letters_to_index(col_letters: str) -> int:
    idx = 0
    for ch in col_letters:
        idx = idx * 26 + (ord(ch.upper()) - ord("A") + 1)
    return idx - 1


def _read_xlsx_stdlib(file_path: Path) -> tuple[list[str], list[tuple[str | None, ...]]]:
    """Zero-dependency fallback XLSX reader using stdlib zipfile + ElementTree."""
    with zipfile.ZipFile(file_path) as zf:
        shared_strings: list[str] = []
        if "xl/sharedStrings.xml" in zf.namelist():
            sst_root = ET.fromstring(zf.read("xl/sharedStrings.xml"))
            for si in sst_root.findall("main:si", _XLSX_NS):
                shared_strings.append("".join(t.text or "" for t in si.findall(".//main:t", _XLSX_NS)))

        sheet_candidates = sorted(
            name for name in zf.namelist() if name.startswith("xl/worksheets/sheet") and name.endswith(".xml")
        )
        if not sheet_candidates:
            raise IngestionError(f"No worksheets found inside Excel archive: {file_path}")

        sheet_root = ET.fromstring(zf.read(sheet_candidates[0]))
        parsed_rows: list[dict[int, str | None]] = []
        max_col = -1
        for row_el in sheet_root.findall(".//main:sheetData/main:row", _XLSX_NS):
            row_map: dict[int, str | None] = {}
            for cell in row_el.findall("main:c", _XLSX_NS):
                ref = cell.attrib.get("r", "")
                col_letters = "".join(ch for ch in ref if ch.isalpha())
                if not col_letters:
                    continue
                col_idx = _col_letters_to_index(col_letters)
                max_col = max(max_col, col_idx)
                cell_type = cell.attrib.get("t")
                v_el = cell.find("main:v", _XLSX_NS)
                inline_el = cell.find("main:is", _XLSX_NS)
                if cell_type == "inlineStr" and inline_el is not None:
                    val: str | None = "".join(t.text or "" for t in inline_el.findall(".//main:t", _XLSX_NS))
                elif v_el is None or v_el.text is None:
                    val = None
                elif cell_type == "s":
                    val = shared_strings[int(v_el.text)]
                else:
                    val = v_el.text
                row_map[col_idx] = _normalize_excel_cell(val)
            parsed_rows.append(row_map)

    if not parsed_rows or max_col < 0:
        raise IngestionError(f"Excel file '{file_path}' is empty.")

    num_cols = max_col + 1
    header_map = parsed_rows[0]
    headers = [
        (header_map.get(i) or f"col_{i}").strip()
        for i in range(num_cols)
    ]
    records: list[tuple[str | None, ...]] = []
    for row_map in parsed_rows[1:]:
        row_tuple = tuple(row_map.get(i) for i in range(num_cols))
        if all(v is None or v.strip() == "" for v in row_tuple):
            continue
        records.append(row_tuple)
    return headers, records


def read_excel_to_dataframe(
    spark: SparkSession,
    path: str,
    options: dict[str, str] | None = None,
) -> DataFrame:
    """Read an Excel (.xlsx) file into a PySpark DataFrame without requiring third-party Spark JARs.

    Works on Databricks Serverless (reading directly from Unity Catalog `/Volumes/...`),
    Classic clusters, and local Spark sessions. Optionally delegates to `com.crealytics.spark.excel`
    if `excel_reader == "spark_excel"` is explicitly configured.
    """
    opts = options or {}
    reader_mode = opts.get("excel_reader", "openpyxl").lower()

    if reader_mode == "spark_excel":
        reader = spark.read.format("com.crealytics.spark.excel")
        for key, val in opts.items():
            if key not in {"excel_reader", "sheet_name"}:
                reader = reader.option(key, val)
        if "sheet_name" in opts:
            reader = reader.option("dataAddress", f"'{opts['sheet_name']}'!A1")
        return reader.load(path)

    local_path = Path(path)
    if not local_path.exists():
        raise IngestionError(f"Excel source file does not exist: {path}")

    sheet_name = opts.get("sheet_name")
    try:
        try:
            headers, records = _read_xlsx_with_openpyxl(local_path, sheet_name)
        except ModuleNotFoundError:
            logger.warning("openpyxl not available; falling back to stdlib XML XLSX reader for %s", path)
            headers, records = _read_xlsx_stdlib(local_path)
    except IngestionError:
        raise
    except Exception as exc:
        raise IngestionError(f"Failed to read Excel file '{path}': {exc}") from exc

    schema = StructType([StructField(col_name, StringType(), True) for col_name in headers])
    return spark.createDataFrame(records, schema=schema)


def read_source_dataset(
    spark: SparkSession,
    source_cfg: SourceDatasetConfig,
    full_path: str,
    schema: StructType | None = None,
) -> DataFrame:
    """Read JSON, CSV, or Excel source dataset based on JSON config."""
    fmt = source_cfg.format.lower()
    logger.info("Reading source dataset format=%s path=%s", fmt, full_path)

    # Validate local/POSIX paths early (covers local files and UC /Volumes/ paths)
    if not any(full_path.startswith(prefix) for prefix in ("s3://", "s3a://", "abfss://", "gs://", "dbfs:/")):
        if not Path(full_path).exists():
            raise IngestionError(f"Source file not found: {full_path}")

    try:
        if fmt == "excel":
            return read_excel_to_dataframe(spark, full_path, source_cfg.options)

        reader = spark.read.format(fmt)
        for key, val in source_cfg.options.items():
            reader = reader.option(key, val)
        if schema is not None:
            reader = reader.schema(schema)
        return reader.load(full_path)
    except IngestionError:
        raise
    except Exception as exc:
        raise IngestionError(f"Failed to read {fmt} dataset from '{full_path}': {exc}") from exc


def write_table(
    spark: SparkSession,
    df: DataFrame,
    full_table_name: str,
    config: PipelineConfig,
    cluster_by: list[str] | None = None,
) -> None:
    """Write a DataFrame to a managed Delta or Parquet table with optional Liquid Clustering."""
    table_format = config.transformations.table_format
    write_mode = config.transformations.write_mode
    logger.info(
        "Writing table %s (format=%s, mode=%s, cluster_by=%s)",
        full_table_name,
        table_format,
        write_mode,
        cluster_by,
    )
    try:
        writer = df.write.format(table_format).mode(write_mode)
        if table_format == "delta" and write_mode == "overwrite":
            writer = writer.option("overwriteSchema", "true")
        if cluster_by and table_format == "delta":
            writer = writer.clusterBy(*cluster_by)
        writer.saveAsTable(full_table_name)
    except Exception as exc:
        raise TransformationError(f"Failed to write table '{full_table_name}': {exc}") from exc


def read_table(spark: SparkSession, full_table_name: str) -> DataFrame:
    """Read a managed table by its fully qualified name."""
    logger.info("Reading table %s", full_table_name)
    try:
        return spark.table(full_table_name)
    except Exception as exc:
        raise TransformationError(f"Failed to read table '{full_table_name}': {exc}") from exc
