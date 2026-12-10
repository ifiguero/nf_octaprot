#!/usr/bin/env -S uv run --with polars --with pyarrow --with matplotlib python3

from __future__ import annotations

import argparse
import sys
import os
import traceback
from pathlib import Path

import polars as pl
import matplotlib.pyplot as plt
import matplotlib.ticker as mticker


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

OUTPUT_DIR = Path(".")

SOFTWARE_COLORS = {
    "msfragger": "tab:blue",
    "sage": "tab:orange",
    "alphadia": "tab:green",
    "diann": "tab:red",
}


# ---------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------

def read_parquet(path: Path) -> pl.LazyFrame:
    """Read a Parquet file or directory as a LazyFrame."""
    if not path.exists():
        raise FileNotFoundError(f"Parquet path does not exist: {path}")

    return pl.scan_parquet(
        str(path / "*.parquet") if path.is_dir() else str(path)
    )


def get_isolation_window_table(metadata_path: Path) -> pl.DataFrame:
    """
    Create one isolation-window record per replicate.

    Replicates without an isolation_window entry are retained with
    a null isolation_window.
    """
    metadata = read_parquet(metadata_path).collect()

    required_columns = {"replicate_id", "accession", "value"}

    if not required_columns.issubset(metadata.columns):
        raise ValueError(
            f"Metadata must contain columns: {required_columns}"
        )

    isolation_windows = (
        metadata
        .filter(
            pl.col("accession") == "ms2:isolation_window_avg"
        )
        .select([
            pl.col("replicate_id").cast(pl.String),
            pl.col("value")
            .cast(pl.Float64, strict=False)
            .alias("isolation_window")
        ])
    )

    # Require a single isolation window per replicate.
    duplicates = (
        isolation_windows
        .group_by("replicate_id")
        .len()
        .filter(pl.col("len") > 1)
    )

    if not duplicates.is_empty():
        raise ValueError(
            "Multiple isolation_window metadata entries found for "
            f"replicates: {duplicates['replicate_id'].to_list()}"
        )

    return isolation_windows


def prepare_psm(
    psm_path: Path,
    isolation_windows: pl.DataFrame,
) -> pl.DataFrame:
    """Load PSM data and attach isolation-window metadata."""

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

    psm = (
        psm
        .join(
            isolation_windows,
            on="replicate_id",
            how="left"
        )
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

    return psm


def calculate_replicate_counts(psm: pl.DataFrame) -> pl.DataFrame:
    """
    Calculate total and unique peptide counts per software/replicate.

    Total hits:
        Number of distinct peptide/sample observations.

    Unique hits:
        Peptides detected exclusively by one software within
        the same replicate.
    """

    presence = (
        psm
        .select([
            "sample_id",
            "replicate_id",
            "isolation_window",
            "peptide",
            "software_id"
        ])
        .unique()
        .with_columns(
            pl.lit(True).alias("detected")
        )
        .pivot(
            on="software_id",
            index=[
                "sample_id",
                "replicate_id",
                "isolation_window",
                "peptide"
            ],
            values="detected",
            aggregate_function="first"
        )
    )

    for software in SOFTWARE:
        if software not in presence.columns:
            presence = presence.with_columns(
                pl.lit(False).alias(software)
            )

    presence = presence.with_columns([
        pl.col(software)
        .fill_null(False)
        .alias(software)
        for software in SOFTWARE
    ])

    presence = presence.with_columns(
        pl.sum_horizontal([
            pl.col(software).cast(pl.Int8)
            for software in SOFTWARE
        ]).alias("software_count")
    )

    # Total hits per software and replicate.
    total_counts = (
        psm
        .group_by([
            "software_id",
            "replicate_id",
            "isolation_window"
        ])
        .agg(
            pl.len().alias("total_hits")
        )
    )

    # Exclusive hits per software and replicate.
    exclusive = (
        presence
        .filter(
            pl.col("software_count") == 1
        )
        .select([
            "replicate_id",
            "isolation_window",
            *SOFTWARE
        ])
        .unpivot(
            on=SOFTWARE,
            index=[
                "replicate_id",
                "isolation_window"
            ],
            variable_name="software_id",
            value_name="detected"
        )
        .filter(
            pl.col("detected")
        )
        .group_by([
            "software_id",
            "replicate_id",
            "isolation_window"
        ])
        .agg(
            pl.len().alias("unique_hits")
        )
    )

    counts = (
        total_counts
        .join(
            exclusive,
            on=[
                "software_id",
                "replicate_id",
                "isolation_window"
            ],
            how="left"
        )
        .with_columns(
            pl.col("unique_hits").fill_null(0)
        )
        .sort([
            "isolation_window",
            "replicate_id",
            "software_id"
        ])
    )

    return counts


def plot_replicate_counts(
    counts: pl.DataFrame,
    output_path: Path,
    log_scale: bool = False,
) -> None:
    """
    Plot total and exclusive PSM counts per replicate.

    Replicates are sorted by isolation_window and replicate_id.
    X-axis labels show the isolation window only when it changes.
    """

    if counts.is_empty():
        raise ValueError("No replicate counts available for plotting")

    # One ordered record per replicate.
    replicates = (
        counts
        .select([
            "replicate_id",
            "isolation_window"
        ])
        .unique()
        .sort([
            "isolation_window",
            "replicate_id"
        ])
    )

    replicate_ids = replicates["replicate_id"].to_list()
    isolation_values = replicates["isolation_window"].to_list()

    x_positions = list(range(len(replicate_ids)))

    # Show isolation-window labels only when they change.
    x_labels = []
    previous_window = object()

    for isolation_window in isolation_values:
        if isolation_window != previous_window:
            if isolation_window is None:
                x_labels.append("NA")
            else:
                x_labels.append(
                    f"{isolation_window:g}"
                )
            previous_window = isolation_window
        else:
            x_labels.append("")

    fig, ax = plt.subplots(
        figsize=(
            max(16, len(replicate_ids) * 0.045),
            7
        )
    )

    for software in SOFTWARE:
        software_data = (
            counts
            .filter(
                pl.col("software_id") == software
            )
            .sort([
                "isolation_window",
                "replicate_id"
            ])
        )

        total_map = {
            row["replicate_id"]: row["total_hits"]
            for row in software_data.iter_rows(named=True)
        }

        unique_map = {
            row["replicate_id"]: row["unique_hits"]
            for row in software_data.iter_rows(named=True)
        }

        total_values = [
            total_map.get(replicate_id, 0)
            for replicate_id in replicate_ids
        ]

        unique_values = [
            unique_map.get(replicate_id, 0)
            for replicate_id in replicate_ids
        ]

        color = SOFTWARE_COLORS[software]

        ax.plot(
            x_positions,
            total_values,
            color=color,
            linestyle="-",
            linewidth=1.2,
            label=f"{software} - total",
        )

        ax.plot(
            x_positions,
            unique_values,
            color=color,
            linestyle="--",
            linewidth=1.2,
            label=f"{software} - unique",
        )

    if log_scale:
        ax.set_yscale("log")
        ax.set_ylabel("PSM count (log scale)")
    else:
        ax.set_ylabel("PSM count")

    ax.set_xlabel("Replicates (isolation window)")

    ax.set_xticks(x_positions)
    ax.set_xticklabels(
        x_labels,
        rotation=90,
        fontsize=7
    )

    ax.set_xlim(
        -1,
        len(replicate_ids)
    )

    ax.grid(
        axis="y",
        linestyle=":",
        alpha=0.5
    )

    ax.legend(
        loc="upper left",
        bbox_to_anchor=(1.01, 1),
        fontsize=9,
        ncol=1
    )

    title = "PSM counts per replicate"

    if log_scale:
        title += " (log scale)"

    ax.set_title(title)

    fig.tight_layout()

    fig.savefig(
        output_path,
        dpi=300,
        bbox_inches="tight"
    )

    plt.close(fig)

    print(f"Plot written to: {output_path}")


# ---------------------------------------------------------------------
# Main computation
# ---------------------------------------------------------------------

def compute_summary(fasta_id, grid_label) -> int:

    metadata_path = SILVER_ROOT / "sample_metadata"
    psm_path = SILVER_ROOT / "psm" / fasta_id / grid_label

    if not psm_path.exists():
        raise FileNotFoundError(
            f"PSM directory does not exist: {psm_path}"
        )

    OUTPUT_DIR.mkdir(
        parents=True,
        exist_ok=True
    )

    # -------------------------------------------------------------
    # 1. Load isolation-window metadata
    # -------------------------------------------------------------

    isolation_windows = get_isolation_window_table(
        metadata_path
    )

    if isolation_windows.is_empty():
        raise ValueError(
            "No isolation_window metadata entries found"
        )

    # -------------------------------------------------------------
    # 2. Load PSMs and join isolation-window metadata
    # -------------------------------------------------------------

    psm = prepare_psm(
        psm_path,
        isolation_windows
    )

    # -------------------------------------------------------------
    # 3. Calculate total and exclusive PSM counts
    # -------------------------------------------------------------

    counts = calculate_replicate_counts(psm)

    # -------------------------------------------------------------
    # 4. Save linear-scale plot
    # -------------------------------------------------------------

    linear_output = (
        OUTPUT_DIR
        / f"psm_counts_{fasta_id}_{grid_label}.png"
    )

    plot_replicate_counts(
        counts,
        linear_output,
        log_scale=False
    )

    # -------------------------------------------------------------
    # 5. Save logarithmic-scale plot
    # -------------------------------------------------------------

    log_output = (
        OUTPUT_DIR
        / f"psm_counts_{fasta_id}_{grid_label}_log.png"
    )

    plot_replicate_counts(
        counts,
        log_output,
        log_scale=True
    )

    return 0


# ---------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------

def main() -> int:

    parser = argparse.ArgumentParser(
        description="Plot PSM counts per replicate and isolation window."
    )

    parser.add_argument("fasta_id", help="Fasta identifier")
    parser.add_argument("grid_label", help="Deep scan identifier")

    args = parser.parse_args()

    try:
        return compute_summary(
            args.fasta_id,
            args.grid_label
        )

    except Exception as exc:
        print(
            f"ERROR: {exc}\n{traceback.format_exc()}",
            file=sys.stderr,
            end=""
        )
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
