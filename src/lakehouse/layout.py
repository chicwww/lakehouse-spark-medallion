"""Rangement physique d'une table Delta : fichiers, taille, partitions (jour 43).

Règle de la doc Delta (« Best practices ») : partitionner par une colonne seulement
si chaque partition doit contenir au moins 1 Go. En dessous, on crée surtout de
petits fichiers. Ce module mesure les tables pour comparer la règle à la réalité.

Les chiffres viennent de DESCRIBE DETAIL (`numFiles`, `sizeInBytes`,
`partitionColumns`) : ils décrivent la dernière version, pas les anciens fichiers
encore sur le disque avant VACUUM.
Sources : https://docs.delta.io/best-practices/ et https://docs.delta.io/delta-utility/
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import SparkSession

from lakehouse.bronze import PARTITION_COLUMN

MIN_PARTITION_BYTES = 1024**3  # 1 Go par partition, conseil de la doc Delta


@dataclass(frozen=True)
class TableLayout:
    """Mesures d'une table Delta dans sa dernière version."""

    files: int
    size_bytes: int
    partition_columns: tuple[str, ...]
    years: int

    @property
    def bytes_per_year(self) -> int:
        return self.size_bytes // self.years if self.years else 0

    @property
    def below_partition_rule(self) -> bool:
        """Vrai si la table est partitionnée alors qu'une année pèse moins de 1 Go."""
        return bool(self.partition_columns) and self.bytes_per_year < MIN_PARTITION_BYTES


def table_layout(spark: SparkSession, path: Path) -> TableLayout:
    """Lit DESCRIBE DETAIL et compte les années présentes."""
    table = DeltaTable.forPath(spark, str(path))
    detail = table.detail().first()
    years = table.toDF().select(PARTITION_COLUMN).distinct().count()
    columns = tuple(detail["partitionColumns"])
    return TableLayout(detail["numFiles"], detail["sizeInBytes"], columns, years)


def describe_layout(name: str, layout: TableLayout) -> str:
    """Une ligne lisible par table, avec un rappel si la règle de 1 Go n'est pas atteinte."""
    partitions = ", ".join(layout.partition_columns) or "aucune"
    line = (
        f"{name}  {layout.files} fichier(s)  {layout.size_bytes / 1024:.1f} Kio  "
        f"{layout.years} année(s)  partition : {partitions}"
    )
    return (
        f"{line}  (moins de 1 Go par année, voir ADR 0002)" if layout.below_partition_rule else line
    )
