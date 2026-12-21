#!/usr/bin/env -S uv run --with polars --with biopython --with pyteomics python3

"""
Usage:

    ./digest_database.py \
        --fasta proteins.fasta \
        --enzyme trypsin \
        --missed-cleavages 2 \
        --min-length 7 \
        --max-length 40
"""

from __future__ import annotations

import argparse
import hashlib
import re
import sys
from pathlib import Path

import polars as pl
from Bio import SeqIO
from pyteomics import mass, parser


PROTON_MASS = 1.007276466621

CHARGES = range(1, 6)

SCHEMA = {
    "protein_id": pl.String,
    "protein_description": pl.String,
    "peptide": pl.String,
    "monoisotopic_mass": pl.Float32,
    "average_mass": pl.Float32,
    **{
        f"mz_{charge}": pl.Float32
        for charge in CHARGES
    },
}


def protein_filename(protein_id: str) -> str:
    """Generate a filesystem-safe, collision-resistant filename."""
    slug = re.sub(r"[^a-zA-Z0-9_.-]", "_", protein_id)[:60]
    digest = hashlib.sha256(protein_id.encode()).hexdigest()[:12]
    return f"{slug}_{digest}.parquet"



def peptide_properties(peptide: str) -> dict:
    """Calculate peptide masses and m/z values for charges 1-5.

    Returns null mass values for peptides containing unsupported
    or ambiguous amino-acid residues.
    """

    # Standard amino acids supported by the default Pyteomics model.
    valid_residues = set("ACDEFGHIKLMNPQRSTVWY")

    if not peptide or not set(peptide).issubset(valid_residues):
        return {
            "monoisotopic_mass": None,
            "average_mass": None,
            **{f"mz_{charge}": None for charge in CHARGES},
        }

    try:
        mono_mass = mass.calculate_mass(
            sequence=peptide,
            ion_type="M",
            charge=0,
        )

        average_mass = mass.calculate_mass(
            sequence=peptide,
            ion_type="M",
            charge=0,
            average=True,
        )

        properties = {
            "monoisotopic_mass": mono_mass,
            "average_mass": average_mass,
        }

        for charge in CHARGES:
            properties[f"mz_{charge}"] = (
                mono_mass + charge * PROTON_MASS
            ) / charge

        return properties

    except (ValueError, KeyError):
        return {
            "monoisotopic_mass": None,
            "average_mass": None,
            **{f"mz_{charge}": None for charge in CHARGES},
        }



def digest_protein(
    sequence: str,
    enzyme_rule: str,
    missed_cleavages: int,
    min_length: int,
    max_length: int,
) -> list[str]:
    """Perform in-silico digestion and return unique peptide sequences."""

    return sorted(
        {
            peptide
            for _, peptide in parser.icleave(
                sequence,
                enzyme_rule,
                missed_cleavages=missed_cleavages,
                min_length=min_length,
                max_length=max_length,
            )
            if peptide
        }
    )


def build_database(args: argparse.Namespace) -> None:
    fasta = Path(args.fasta)
    output = Path("peptides")

    if not fasta.is_file():
        raise FileNotFoundError(f"FASTA file not found: {fasta}")

    output.mkdir(parents=True, exist_ok=True)

    enzyme_rule = parser.expasy_rules[args.enzyme]

    total_proteins = 0
    total_peptides = 0
    total_invalid_mass = 0


    for record in SeqIO.parse(str(fasta), "fasta"):
        protein_id = record.id
        description = record.description
        sequence = str(record.seq).upper()

        if not sequence:
            continue

        peptides = digest_protein(
            sequence=sequence,
            enzyme_rule=enzyme_rule,
            missed_cleavages=args.missed_cleavages,
            min_length=args.min_length,
            max_length=args.max_length,
        )

        if not peptides:
            continue

        rows = []

        for peptide in peptides:
            properties = peptide_properties(peptide)

            if properties["monoisotopic_mass"] is None:
                total_invalid_mass += 1

            rows.append(
                {
                    "protein_id": protein_id,
                    "protein_description": description,
                    "peptide": peptide,
                    **properties,
                }
            )

        df = pl.DataFrame(
            rows,
            schema=SCHEMA,
        )

        df.write_parquet(
            output / protein_filename(protein_id),
            compression="zstd",
            compression_level=3,
        )

        total_proteins += 1
        total_peptides += len(peptides)

        if total_proteins % 1000 == 0:
            print(
                f"Processed {total_proteins:,} proteins | "
                f"{total_peptides:,} protein-peptide pairs",
                file=sys.stderr,
            )

    print(
        f"\nDatabase generated successfully:\n"
        f"Directory: {output}\n"
        f"Proteins: {total_proteins:,}\n"
        f"Protein-peptide pairs: {total_peptides:,}",
        f"Peptides without calculated masses: {total_invalid_mass:,}",
        file=sys.stderr,
    )


def main() -> None:
    cli = argparse.ArgumentParser(
        description="Build a protein-peptide Parquet database using in-silico digestion."
    )

    cli.add_argument(
        "--fasta",
        required=True,
        help="Input FASTA file.",
    )

    cli.add_argument(
        "--enzyme",
        default="trypsin",
        choices=sorted(parser.expasy_rules),
        help="Digestion enzyme (default: trypsin).",
    )

    cli.add_argument(
        "--missed-cleavages",
        type=int,
        default=2,
        help="Maximum number of missed cleavages (default: 2).",
    )

    cli.add_argument(
        "--min-length",
        type=int,
        default=7,
        help="Minimum peptide length (default: 7).",
    )

    cli.add_argument(
        "--max-length",
        type=int,
        default=40,
        help="Maximum peptide length (default: 40).",
    )

    args = cli.parse_args()

    if args.missed_cleavages < 0:
        cli.error("--missed-cleavages must be >= 0")

    if args.min_length < 1:
        cli.error("--min-length must be >= 1")

    if args.max_length < args.min_length:
        cli.error("--max-length must be >= --min-length")

    build_database(args)


if __name__ == "__main__":
    main()
