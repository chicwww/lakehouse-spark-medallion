"""Affiche le rangement physique des tables Delta : fichiers, taille, partitions.

Exemples :
    python scripts/table_layout.py                  # argent, quarantaine et or
    python scripts/table_layout.py --lake /tmp/lake

Code de sortie : 0 si au moins une table Delta est trouvée, 1 sinon.
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from delta.tables import DeltaTable  # noqa: E402

from lakehouse.gold import GOLD_TABLES, USER_TABLES  # noqa: E402
from lakehouse.layers import quarantine_path, table_path  # noqa: E402
from lakehouse.layout import describe_layout, table_layout  # noqa: E402
from lakehouse.source import TABLE_KEYS  # noqa: E402
from lakehouse.spark import build_session  # noqa: E402


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--lake", type=Path, default=ROOT / "data" / "lake")
    return parser.parse_args(argv)


def delta_paths(lake: Path) -> dict[str, Path]:
    """Nom affiché et chemin de chaque table Delta attendue (bronze reste en Parquet)."""
    paths = {f"silver/{t}": table_path(lake, "silver", t) for t in TABLE_KEYS}
    paths |= {f"quarantine/{t}": quarantine_path(lake, t) for t in TABLE_KEYS}
    return paths | {f"gold/{t}": table_path(lake, "gold", t) for t in (*GOLD_TABLES, *USER_TABLES)}


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    spark = build_session("lakehouse-layout")
    try:
        found = {
            name: path
            for name, path in delta_paths(args.lake).items()
            if DeltaTable.isDeltaTable(spark, str(path))
        }
        for name, path in found.items():
            print(describe_layout(name, table_layout(spark, path)))
    finally:
        spark.stop()
    if not found:
        print(f"ABSENT aucune table Delta dans {args.lake}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
