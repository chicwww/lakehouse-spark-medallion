"""Construit la couche or (data/lake/gold) à partir de la couche argent.

Exemples :
    python scripts/build_gold.py                # toutes les années en argent
    python scripts/build_gold.py --years 2025   # une seule année recalculée

Code de sortie : 0 si toutes les tables sont écrites, 1 sinon (table argent absente,
année incomplète, totaux qui ne retombent pas sur l'argent).
"""

from __future__ import annotations

import argparse
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from pyspark.errors import PySparkException  # noqa: E402

from lakehouse.gold import build_gold  # noqa: E402
from lakehouse.source import attribution  # noqa: E402
from lakehouse.spark import build_session  # noqa: E402


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--lake", type=Path, default=ROOT / "data" / "lake")
    parser.add_argument("--years", type=int, nargs="+", help="défaut : toutes les années en argent")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    print(attribution())
    spark = build_session("lakehouse-gold")
    try:
        start = time.perf_counter()
        result = build_gold(spark, args.lake, args.years)
        seconds = time.perf_counter() - start
    except (PySparkException, ValueError) as error:
        print(f"ÉCHEC  couche or : {error}".splitlines()[0], file=sys.stderr)
        return 1
    finally:
        spark.stop()
    for table, rows in result.rows.items():
        print(f"OK     {table}  {rows} lignes")
    print(f"       {result.accidents} accident(s), {seconds:.1f} s")
    print(f"       accidents sans usager : {result.accidents_without_users}")
    print(f"       usagers sans accident, non comptés : {result.orphan_users}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
