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


def percentile_stats(column: str) -> list[pl.Expr]:
    return [
        pl.col(column).mean().alias(f"{column}_mean"),
        pl.col(column).std().alias(f"{column}_std"),
        pl.col(column).median().alias(f"{column}_median"),
        pl.col(column).min().alias(f"{column}_min"),
        pl.col(column).max().alias(f"{column}_max"),
        pl.col(column).quantile(0.25).alias(f"{column}_q25"),
        pl.col(column).quantile(0.75).alias(f"{column}_q75"),
    ]


def write_section(handle, title: str) -> None:
    handle.write(f"\n{'=' * 78}\n")
    handle.write(f"{title}\n")
    handle.write(f"{'=' * 78}\n")


def write_frame(handle, frame: pl.DataFrame) -> None:
    handle.write(str(frame))
    handle.write("\n")


# ---------------------------------------------------------------------
# Validation
# ---------------------------------------------------------------------

def validate_ms2_only(fasta_id, grid_label) -> int:

    ms1_metadata_path = Path(SILVER_ROOT / "ms1_metadata")
    psm_path = Path( SILVER_ROOT / "psm" /  fasta_id / grid_label )
    output_path = Path( f"output_{fasta_id}_{grid_label}.txt" )


    # Load PSM data lazily.
    psm = read_parquet(psm_path)

    # Only non-null scan numbers and replicate IDs can be validated.
    psm_keys = (
        psm.filter( pl.col("scan_number").is_not_null() & pl.col("replicate_id").is_not_null() )
        .select("replicate_id", "scan_number")
        .unique()
    )

    # Obtain only replicate IDs represented in PSM data.
    # This avoids processing unrelated metadata replicates.
    psm_replicates = psm_keys.select("replicate_id").unique()

    # Metadata is one row per accession, so filter replicate IDs first.
    # Then select distinct scan numbers, removing accession-level duplication.
    ms1 = (
        read_parquet( ms1_metadata_path )
        .select(
            pl.col("replicate_id").cast(pl.String),
            pl.col("scan_number").cast(pl.Int64, strict=False),
        )
        .join(
            psm_replicates,
            on="replicate_id",
            how="semi",
        )
        .filter(pl.col("scan_number").is_not_null())
        .select("replicate_id", "scan_number")
        .unique()
    )

    # Match using BOTH replicate_id and scan_number.
    # Semi-join avoids multiplying PSM rows.
    offending_keys = psm_keys.join(
        ms1,
        on=["replicate_id", "scan_number"],
        how="inner",
    )

    # Recover the original PSM records for offending scan keys.
    offending_psms = (
        psm.join(
            offending_keys,
            on=["replicate_id", "scan_number"],
            how="semi",
        )
        .sort(["replicate_id", "software_id", "scan_number"])
    )

    # Collect validation results.
    offending_count = offending_psms.select(pl.len()).collect().item()

    total_psms = psm.select(pl.len()).collect().item()

    unique_keys = psm_keys.select(pl.len()).collect().item()

    null_scan_count = (
        psm.filter(pl.col("scan_number").is_null())
        .select(pl.len())
        .collect()
        .item()
    )

    null_replicate_count = (
        psm.filter(pl.col("replicate_id").is_null())
        .select(pl.len())
        .collect()
        .item()
    )

    # -----------------------------------------------------------------
    # Generate report
    # -----------------------------------------------------------------

    with output_path.open("w", encoding="utf-8") as report:

        write_section(report, "PSM MS2-ONLY VALIDATION")

        report.write(f"PSM dataset:              {psm_path}\n")
        report.write(f"MS1 metadata:             {ms1_metadata_path}\n")
        report.write(f"Total PSM elements:       {total_psms:,}\n")
        report.write(f"Unique PSM scan keys:     {unique_keys:,}\n")
        report.write(f"PSMs with null scan:      {null_scan_count:,}\n")
        report.write(f"PSMs with null replicate: {null_replicate_count:,}\n")
        report.write(f"Offending PSM elements:   {offending_count:,}\n")

        # -------------------------------------------------------------
        # Validation failure
        # -------------------------------------------------------------

        if offending_count > 0:

            write_section(report, "VALIDATION FAILED")

            report.write(
                "PSM records matching MS1 metadata were detected.\n"
                "Matching requires both replicate_id and scan_number.\n\n"
            )

            # -------------------------------------------------------------
            # 1. Summary per engine
            # -------------------------------------------------------------

            write_section(report, "OFFENDING PSM SUMMARY PER ENGINE")

            engine_summary = (
                offending_psms
                .group_by("software_id")
                .agg(
                    pl.col("replicate_id").n_unique().alias(
                        "affected_replicates"
                    ),
                    pl.len().alias("offending_psm_count"),
                    pl.col("peptide").n_unique().alias(
                        "unique_offending_peptides"
                    ),
                    pl.col("scan_number").n_unique().alias(
                        "unique_offending_scans"
                    ),
                )
                .sort("software_id")
                .collect()
            )

            write_frame(report, engine_summary)

            # -------------------------------------------------------------
            # 2. Offending PSM count per engine and replicate
            # -------------------------------------------------------------

            write_section(report, "OFFENDING PSM PER REPLICATE")

            replicate_summary = (
                offending_psms
                .group_by(["software_id", "replicate_id"])
                .agg(
                    pl.len().alias("offending_psm_count"),
                    pl.col("scan_number").n_unique().alias(
                        "unique_offending_scans"
                    ),
                    pl.col("peptide").n_unique().alias(
                        "unique_offending_peptides"
                    ),
                )
                .sort(["software_id", "replicate_id"])
                .collect()
            )

            write_frame(report, replicate_summary)


            # -------------------------------------------------------------
            # Final result
            # -------------------------------------------------------------

            write_section(report, "FINAL RESULT")

            report.write(
                f"FAILED: {offending_count:,} offending PSM records detected.\n"
            )

            return 0
        # -------------------------------------------------------------
        # Validation success: descriptive statistics
        # -------------------------------------------------------------

        write_section(report, "VALIDATION PASSED")

        report.write(
            "No PSM scan_number matches an MS1 scan_number "
            "within the same replicate_id.\n"
        )

        write_section(report, "GENERAL STATISTICS")

        # Software-level PSM and peptide statistics.
        software_stats = (
            psm.group_by("software_id")
            .agg(
                pl.len().alias("psm_count"),
                pl.col("peptide").n_unique().alias("unique_peptides"),
                pl.col("replicate_id").n_unique().alias("replicates"),
                pl.col("scan_number").n_unique().alias("unique_scans"),
                pl.col("charge").mean().alias("mean_charge"),
                pl.col("confidence").mean().alias("mean_confidence"),
                pl.col("retention_time").mean().alias("mean_rt"),
            )
            .with_columns(
                (pl.col("psm_count") / pl.col("replicates"))
                .alias("psms_per_replicate")
            )
            .sort("software_id")
            .collect()
        )

        write_frame(report, software_stats)

        # Peptide counts per software, including per-replicate variation.
        write_section(report, "PEPTIDE COUNTS PER SOFTWARE")

        peptide_per_software = (
            psm.group_by("software_id")
            .agg(
                pl.col("peptide").n_unique().alias("unique_peptides"),
                pl.col("peptide").count().alias("peptide_observations"),
                pl.col("replicate_id").n_unique().alias("replicates"),
            )
            .sort("software_id")
            .collect()
        )

        write_frame(report, peptide_per_software)

        # Calculate peptide diversity per replicate.
        replicate_peptides = (
            psm.group_by(["software_id", "replicate_id"])
            .agg(
                pl.col("peptide").n_unique().alias("unique_peptides"),
                pl.len().alias("psm_count"),
                pl.col("scan_number").n_unique().alias("unique_scans"),
            )
        )

        replicate_stats = (
            replicate_peptides
            .group_by("software_id")
            .agg(
                pl.col("unique_peptides").mean().alias("peptides_mean"),
                pl.col("unique_peptides").std().alias("peptides_std"),
                pl.col("unique_peptides").median().alias("peptides_median"),
                pl.col("unique_peptides").min().alias("peptides_min"),
                pl.col("unique_peptides").max().alias("peptides_max"),
                pl.col("psm_count").mean().alias("psms_mean"),
                pl.col("psm_count").std().alias("psms_std"),
                pl.col("unique_scans").mean().alias("scans_mean"),
                pl.col("unique_scans").std().alias("scans_std"),
            )
            .sort("software_id")
            .collect()
        )

        write_section(report, "PER-REPLICATE DISTRIBUTION")

        report.write(
            "Mean, standard deviation, median, minimum and maximum "
            "peptide counts across replicates.\n\n"
        )

        write_frame(report, replicate_stats)

        # -------------------------------------------------------------
        # Additional sample characteristics
        # -------------------------------------------------------------

        # write_section(report, "CHARGE DISTRIBUTION")
        #
        # charge_stats = (
        #     psm.group_by(["software_id", "charge"])
        #     .agg(pl.len().alias("psm_count"))
        #     .sort(["software_id", "charge"])
        #     .collect()
        # )
        #
        # write_frame(report, charge_stats)

        # write_section(report, "RETENTION TIME DISTRIBUTION")
        #
        # rt_stats = (
        #     psm.group_by("software_id")
        #     .agg(
        #         pl.col("retention_time").mean().alias("rt_mean"),
        #         pl.col("retention_time").std().alias("rt_std"),
        #         pl.col("retention_time").median().alias("rt_median"),
        #         pl.col("retention_time").min().alias("rt_min"),
        #         pl.col("retention_time").max().alias("rt_max"),
        #     )
        #     .sort("software_id")
        #     .collect()
        # )
        #
        # write_frame(report, rt_stats)

        # -------------------------------------------------------------
        # Software overlap
        # -------------------------------------------------------------

        # write_section(report, "PEPTIDE OVERLAP BETWEEN SOFTWARE")
        #
        # peptide_overlap = (
        #     psm.filter(pl.col("peptide").is_not_null())
        #     .group_by("peptide")
        #     .agg(
        #         pl.col("software_id").n_unique().alias("software_count")
        #     )
        #     .group_by("software_count")
        #     .agg(pl.len().alias("unique_peptides"))
        #     .sort("software_count")
        #     .collect()
        # )
        #
        # write_frame(report, peptide_overlap)

        # -------------------------------------------------------------
        # Replicate coverage
        # -------------------------------------------------------------

        # write_section(report, "REPLICATE COVERAGE")
        #
        # replicate_coverage = (
        #     psm.group_by("replicate_id")
        #     .agg(
        #         pl.col("software_id").n_unique().alias("software_count"),
        #         pl.col("peptide").n_unique().alias("unique_peptides"),
        #         pl.len().alias("psm_count"),
        #     )
        #     .group_by("software_count")
        #     .agg(
        #         pl.len().alias("replicate_count"),
        #         pl.col("unique_peptides").mean().alias("mean_peptides"),
        #         pl.col("unique_peptides").std().alias("std_peptides"),
        #     )
        #     .sort("software_count")
        #     .collect()
        # )
        #
        # write_frame(report, replicate_coverage)
        #
        # # -------------------------------------------------------------
        # # PSM confidence distribution
        # # -------------------------------------------------------------
        #
        # write_section(report, "CONFIDENCE DISTRIBUTION")
        #
        # confidence_stats = (
        #     psm.group_by("software_id")
        #     .agg(
        #         pl.col("confidence").mean().alias("confidence_mean"),
        #         pl.col("confidence").std().alias("confidence_std"),
        #         pl.col("confidence").median().alias("confidence_median"),
        #         pl.col("confidence").min().alias("confidence_min"),
        #         pl.col("confidence").max().alias("confidence_max"),
        #     )
        #     .sort("software_id")
        #     .collect()
        # )
        #
        # write_frame(report, confidence_stats)

        write_section(report, "FINAL RESULT")
        report.write(
            "SUCCESS: No MS1 scan numbers were found in PSM data.\n"
        )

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
        validate_ms2_only(args.fasta_id, args.grid_label)

    except Exception as exc:
        print(f"ERROR: {exc}\n{traceback.format_exc()}", file=sys.stderr, end="")
        return 2


if __name__ == "__main__":
    import os

    raise SystemExit(main())
