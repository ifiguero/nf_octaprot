#!/usr/bin/env -S uv run --with polars --with pyarrow python3

from __future__ import annotations

import argparse
import sys
import os
import traceback
from pathlib import Path

import polars as pl


# ---------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------

SILVER_ROOT = Path(os.environ["SILVER_DIR"])

SOFTWARE = ("msfragger", "sage", "alphadia", "diann")

PSM_COLUMNS = [
    "software_id",
    "replicate_id",
    "peptide",
    "charge",
    "scan_number",
    "retention_time",
    "confidence",
]

OUTPUT_FILE = Path("output.txt")


# ---------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------

def read_parquet(path: Path) -> pl.LazyFrame:
    """Read a Parquet file or directory as a LazyFrame."""
    if not path.exists():
        raise FileNotFoundError(f"Parquet path does not exist: {path}")

    return pl.scan_parquet(str(path / "*.parquet") if path.is_dir() else str(path))


def normalize_psm(psm: pl.LazyFrame) -> pl.LazyFrame:
    """Normalize PSM columns and data types."""
    return psm.select(
        pl.col("software_id").cast(pl.String),
        pl.col("replicate_id").cast(pl.String),
        pl.col("peptide").cast(pl.String),
        pl.col("charge").cast(pl.Int16, strict=False),
        pl.col("scan_number").cast(pl.Int64, strict=False),
        pl.col("retention_time").cast(pl.Float64, strict=False),
        pl.col("confidence").cast(pl.Float64, strict=False),
    )

def write_section(handle, title: str) -> None:
    handle.write(f"\n{'=' * 78}\n")
    handle.write(f"{title}\n")
    handle.write(f"{'=' * 78}\n")



import csv
import math


def format_cell(value) -> str:
    """Format values without losing numeric precision."""

    if value is None:
        return "NULL"

    if isinstance(value, bool):
        return str(value)

    if isinstance(value, int):
        return f"{value:_}"

    if isinstance(value, float):
        if not math.isfinite(value):
            return str(value)

        # Preserve the original floating-point representation.
        text = repr(value)

        if "e" in text.lower():
            mantissa, exponent = text.lower().split("e")
            exponent = "e" + exponent
        else:
            mantissa = text
            exponent = ""

        if "." in mantissa:
            integer, decimal = mantissa.split(".", 1)
            return f"{int(integer):_}.{decimal}{exponent}"

        return f"{int(mantissa):_}{exponent}"

    return str(value)


def write_frame(handle, frame: pl.DataFrame) -> None:
    """Write every DataFrame row and column as an untruncated TSV."""

    writer = csv.writer(
        handle,
        delimiter="\t",
        lineterminator="\n"
    )

    writer.writerow(frame.columns)

    for row in frame.iter_rows():
        writer.writerow([
            format_cell(value)
            for value in row
        ])

    handle.write("\n")


def compute_summary(fasta_id, grid_label) -> int:

    psm_path = SILVER_ROOT / "psm" / fasta_id / grid_label
    output_path = Path(f"output_{fasta_id}_{grid_label}.txt")

    if not psm_path.exists():
        raise FileNotFoundError(
            f"PSM directory does not exist: {psm_path}"
        )

    # -------------------------------------------------------------
    # 1. Load and normalize source data
    # -------------------------------------------------------------

    psm = (
        read_parquet(psm_path)
        .select(PSM_COLUMNS)
        .with_columns(
            pl.col("software_id").cast(pl.String),
            pl.col("replicate_id").cast(pl.String),
            pl.col("peptide").cast(pl.String),
            pl.col("charge").cast(pl.Int16, strict=False),
            pl.col("scan_number").cast(pl.Int64, strict=False),
            pl.col("retention_time").cast(pl.Float64, strict=False),
            pl.col("confidence").cast(pl.Float64, strict=False),
        )
        .filter(
            pl.col("software_id").is_in(SOFTWARE)
        )
        .collect()
    )

    if psm.is_empty():
        raise ValueError(f"No PSM records found in {psm_path}")

    # Use replicate_id as sample_id.
    # One observation per software/sample/peptide.
    psm = (
        psm
        .with_columns(
            pl.col("replicate_id").alias("sample_id")
        )
        .filter(
            pl.col("peptide").is_not_null()
            & pl.col("sample_id").is_not_null()
        )
        .unique(
            subset=["software_id", "sample_id", "peptide"]
        )
    )

    # -------------------------------------------------------------
    # 2. Global unique peptides per software
    # -------------------------------------------------------------

    global_unique = (
        psm
        .group_by("software_id")
        .agg(
            pl.col("peptide")
            .n_unique()
            .alias("global_unique_peptides")
        )
        .sort("software_id")
    )

    # -------------------------------------------------------------
    # 3. Per-sample match statistics per software
    # -------------------------------------------------------------

    sample_matches = (
        psm
        .group_by(["software_id", "sample_id"])
        .agg(
            pl.len().alias("peptide_sample_matches"),
            pl.col("peptide").n_unique().alias("unique_peptides")
        )
    )

    sample_statistics = (
        sample_matches
        .group_by("software_id")
        .agg(
            pl.len().alias("number_of_samples"),

            pl.col("peptide_sample_matches")
            .mean()
            .alias("mean_matches_per_sample"),

            pl.col("peptide_sample_matches")
            .median()
            .alias("median_matches_per_sample"),

            pl.col("unique_peptides")
            .mean()
            .alias("mean_unique_peptides_per_sample"),

            pl.col("unique_peptides")
            .median()
            .alias("median_unique_peptides_per_sample"),
        )
        .sort("software_id")
    )

    # -------------------------------------------------------------
    # 4. Software presence matrix
    # -------------------------------------------------------------

    presence = (
        psm
        .select(["sample_id", "peptide", "software_id"])
        .unique()
        .with_columns(
            pl.lit(True).alias("detected")
        )
        .pivot(
            on="software_id",
            index=["sample_id", "peptide"],
            values="detected",
            aggregate_function="first"
        )
    )

    # Guarantee all four software columns exist.
    for software in SOFTWARE:
        if software not in presence.columns:
            presence = presence.with_columns(
                pl.lit(None).cast(pl.Boolean).alias(software)
            )

    presence = presence.with_columns([
        pl.col(software)
        .fill_null(False)
        .alias(software)
        for software in SOFTWARE
    ])

    # Binary presence pattern following SOFTWARE order.
    presence = presence.with_columns(
        pl.concat_str([
            pl.col(software).cast(pl.Int8).cast(pl.String)
            for software in SOFTWARE
        ]).alias("presence_pattern")
    )

    # -------------------------------------------------------------
    # 5. Complete 16-combination truth table
    # -------------------------------------------------------------

    truth_table_observed = (
        presence
        .group_by("presence_pattern")
        .agg(
            pl.len().alias("peptide_sample_matches"),
            pl.col("peptide")
            .n_unique()
            .alias("global_unique_peptides")
        )
    )

    patterns = pl.DataFrame({
        "presence_pattern": [
            format(i, "04b") for i in range(16)
        ]
    })

    truth_table = (
        patterns
        .join(
            truth_table_observed,
            on="presence_pattern",
            how="left"
        )
        .with_columns(
            pl.col("peptide_sample_matches").fill_null(0),
            pl.col("global_unique_peptides").fill_null(0)
        )
    )

    # Add individual software presence columns.
    truth_table = truth_table.with_columns([
        pl.col("presence_pattern")
        .str.slice(i, 1)
        .cast(pl.Int8)
        .alias(software)
        for i, software in enumerate(SOFTWARE)
    ])

    truth_table = truth_table.select([
        "presence_pattern",
        *SOFTWARE,
        "peptide_sample_matches",
        "global_unique_peptides"
    ])

    # -------------------------------------------------------------
    # 6. Matches shared by all four software
    # -------------------------------------------------------------

    all_four = (
        presence
        .filter(
            pl.all_horizontal([
                pl.col(software) for software in SOFTWARE
            ])
        )
    )

    all_four_summary = pl.DataFrame({
        "peptide_sample_matches": [all_four.height],
        "global_unique_peptides": [
            all_four["peptide"].n_unique()
        ]
    })

    # -------------------------------------------------------------
    # 7. Overlap by number of software detecting a match
    # -------------------------------------------------------------

    overlap_summary = (
        presence
        .with_columns(
            pl.sum_horizontal([
                pl.col(software).cast(pl.Int8)
                for software in SOFTWARE
            ]).alias("software_count")
        )
        .group_by("software_count")
        .agg(
            pl.len().alias("peptide_sample_matches"),
            pl.col("peptide")
            .n_unique()
            .alias("global_unique_peptides")
        )
        .sort("software_count")
    )

    # -------------------------------------------------------------
    # 8. Top 10 global peptides per software
    # -------------------------------------------------------------

    top_peptides = (
        psm
        .group_by(["software_id", "peptide"])
        .agg(
            pl.col("sample_id")
            .n_unique()
            .alias("sample_count"),

            pl.len()
            .alias("peptide_sample_matches")
        )
        .sort(
            ["software_id", "sample_count", "peptide"],
            descending=[False, True, False]
        )
        .group_by(
            "software_id",
            maintain_order=True
        )
        .head(10)
    )

    # -------------------------------------------------------------
    # 9. Exclusive matches per software
    # -------------------------------------------------------------

    exclusive_matches = (
        presence
        .with_columns(
            pl.sum_horizontal([
                pl.col(software).cast(pl.Int8)
                for software in SOFTWARE
            ]).alias("software_count")
        )
        .filter(
            pl.col("software_count") == 1
        )
        .select([
            "sample_id",
            "peptide",
            *SOFTWARE
        ])
        .unpivot(
            on=SOFTWARE,
            index=["sample_id", "peptide"],
            variable_name="software_id",
            value_name="detected"
        )
        .filter(
            pl.col("detected")
        )
        .group_by("software_id")
        .agg(
            pl.len().alias("exclusive_peptide_sample_matches"),
            pl.col("peptide")
            .n_unique()
            .alias("exclusive_global_peptides")
        )
        .sort("software_id")
    )

    # -------------------------------------------------------------
    # 10. Write report
    # -------------------------------------------------------------

    with output_path.open("w", encoding="utf-8", newline="") as handle:

        write_section(
            handle,
            "GLOBAL UNIQUE PEPTIDES PER SOFTWARE"
        )
        write_frame(handle, global_unique)

        write_section(
            handle,
            "PER-SOFTWARE SAMPLE MATCH STATISTICS"
        )
        write_frame(handle, sample_statistics)

        write_section(
            handle,
            "SOFTWARE PRESENCE TRUTH TABLE"
        )

        handle.write(
            "Bit order: " + " | ".join(SOFTWARE) + "\n"
        )
        write_frame(handle, truth_table)

        write_section(
            handle,
            "MATCHES SHARED BY ALL FOUR SOFTWARE"
        )
        write_frame(handle, all_four_summary)

        write_section(
            handle,
            "OVERLAP BY NUMBER OF SOFTWARE"
        )
        write_frame(handle, overlap_summary)

        write_section(
            handle,
            "EXCLUSIVE MATCHES PER SOFTWARE"
        )
        write_frame(handle, exclusive_matches)

        write_section(
            handle,
            "TOP 10 GLOBAL PEPTIDES PER SOFTWARE"
        )
        write_frame(handle, top_peptides)

    print(f"Report written to: {output_path}")

    return 0




# ---------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------

def main() -> int:

    parser = argparse.ArgumentParser(
        description="Validate that PSM scan numbers are MS2-only."
    )

    parser.add_argument("fasta_id", help="Fasta identifier")
    parser.add_argument("grid_label", help="Deep scan identifier")


    args = parser.parse_args()

    try:
        compute_summary(args.fasta_id, args.grid_label)

    except Exception as exc:
        print(f"ERROR: {exc}\n{traceback.format_exc()}", file=sys.stderr, end="")
        return 2


if __name__ == "__main__":
    import os

    raise SystemExit(main())
