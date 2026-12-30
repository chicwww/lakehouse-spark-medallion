"""Couche or : premiers agrégats métier sur les accidents (jour 41).

Deux tables, avec les mêmes mesures :
- accidents_par_mois : une ligne par année et par mois ;
- accidents_par_departement : une ligne par année et par département.

Piège évité : un accident a plusieurs usagers. Joindre puis compter les lignes
compterait l'accident une fois par usager. On ramène donc d'abord les usagers à
une ligne par accident, puis on joint, puis on agrège.

Ce qui manque est compté au lieu d'être caché : gravité non renseignée,
accidents sans usager en argent, usagers dont l'accident n'est pas en argent.
Avant toute écriture, `reconcile` vérifie que les totaux retombent sur la couche argent.
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from lakehouse.bronze import PARTITION_COLUMN
from lakehouse.layers import table_path
from lakehouse.silver import write_years

# Codes de la variable `grav` (description ONISR du 23 oct. 2024).
SEVERITY = {"indemnes": 1, "tues": 2, "blesses_hospitalises": 3, "blesses_legers": 4}
USER_MEASURES = ("usagers", *SEVERITY, "gravite_non_renseignee")
ACCIDENT_KEY = [PARTITION_COLUMN, "num_acc"]

# Grain de chaque table or : les colonnes qui identifient une ligne.
GOLD_TABLES: dict[str, tuple[str, ...]] = {
    "accidents_par_mois": (PARTITION_COLUMN, "mois"),
    "accidents_par_departement": (PARTITION_COLUMN, "dep"),
}


@dataclass(frozen=True)
class GoldResult:
    """Bilan : lignes par table or, et ce qui n'a pas pu être rattaché."""

    rows: dict[str, int]
    accidents: int
    accidents_without_users: int
    orphan_users: int


def users_by_accident(usagers: DataFrame) -> DataFrame:
    """Une ligne par accident : nombre d'usagers, total et par gravité."""
    by_severity = [F.count_if(F.col("grav") == code).alias(n) for n, code in SEVERITY.items()]
    return usagers.groupBy(*ACCIDENT_KEY).agg(
        F.count("*").alias("usagers"),
        *by_severity,
        F.count_if(F.col("grav").isNull()).alias("gravite_non_renseignee"),
    )


def accident_facts(caracteristiques: DataFrame, usagers: DataFrame) -> DataFrame:
    """Une ligne par accident, avec son mois, son département et ses usagers comptés.

    Jointure à gauche : un accident sans usager reste compté, ses mesures valent NULL.
    """
    accidents = caracteristiques.select(*ACCIDENT_KEY, "mois", "dep")
    return accidents.join(users_by_accident(usagers), ACCIDENT_KEY, "left")


def _total(name: str) -> Column:
    return F.coalesce(F.sum(name), F.lit(0)).alias(name)


def aggregate(facts: DataFrame, grain: Iterable[str]) -> DataFrame:
    """Agrège les accidents au grain demandé.

    Le ratio ne divise que par les accidents dont on connaît les usagers ;
    `try_divide` rend NULL si ce nombre est nul, au lieu d'arrêter le calcul.
    """
    known = F.col("accidents") - F.col("accidents_sans_usager")
    return (
        facts.groupBy(*grain)
        .agg(
            F.count("*").alias("accidents"),
            F.count_if(F.col("usagers").isNull()).alias("accidents_sans_usager"),
            *(_total(name) for name in USER_MEASURES),
        )
        .withColumn("tues_pour_100_accidents", F.round(F.try_divide(F.col("tues") * 100, known), 2))
    )


def count_orphan_users(caracteristiques: DataFrame, usagers: DataFrame) -> int:
    """Usagers dont l'accident est absent (par exemple parti en quarantaine)."""
    return usagers.join(caracteristiques, ACCIDENT_KEY, "left_anti").count()


def reconcile(table: DataFrame, accidents: int, attached_users: int) -> None:
    """Refuse une table or dont les totaux ne retombent pas sur la couche argent."""
    row = table.agg(_total("accidents"), _total("usagers")).first()
    found = (row["accidents"], row["usagers"])
    if found != (accidents, attached_users):
        raise ValueError(
            f"totaux or {found} différents de l'argent {(accidents, attached_users)} "
            "(accidents, usagers rattachés)"
        )


def _years(df: DataFrame) -> set[int]:
    return {int(r[0]) for r in df.select(PARTITION_COLUMN).distinct().collect()}


def years_to_build(
    caracteristiques: DataFrame, usagers: DataFrame, years: Iterable[int] | None = None
) -> list[int]:
    """Années à calculer ; chacune doit exister dans les deux tables argent.

    Sans ce contrôle, une année sans fichier usagers donnerait « 0 tué ».
    """
    left, right = _years(caracteristiques), _years(usagers)
    wanted = left | right if years is None else {int(y) for y in years}
    missing = sorted(wanted - (left & right))
    if missing:
        raise ValueError(f"années absentes de caracteristiques ou usagers en argent : {missing}")
    if not wanted:
        raise ValueError("aucune année en argent")
    return sorted(wanted)


def build_gold(
    spark: SparkSession, lake_root: str | Path, years: Iterable[int] | None = None
) -> GoldResult:
    """Lit l'argent, vérifie les totaux des deux tables, puis écrit gold/<table> en Delta."""

    def silver(table: str) -> DataFrame:
        return spark.read.format("delta").load(str(table_path(lake_root, "silver", table)))

    caracteristiques, usagers = silver("caracteristiques"), silver("usagers")
    selected = years_to_build(caracteristiques, usagers, years)
    caracteristiques = caracteristiques.where(F.col(PARTITION_COLUMN).isin(*selected))
    usagers = usagers.where(F.col(PARTITION_COLUMN).isin(*selected))

    accidents = caracteristiques.count()
    orphans = count_orphan_users(caracteristiques, usagers)
    attached = usagers.count() - orphans
    facts = accident_facts(caracteristiques, usagers).persist()
    try:
        tables = {name: aggregate(facts, grain) for name, grain in GOLD_TABLES.items()}
        for table in tables.values():
            reconcile(table, accidents, attached)
        for name, table in tables.items():
            write_years(spark, table, table_path(lake_root, "gold", name), selected)
        rows = {name: table.count() for name, table in tables.items()}
        without_users = facts.where(F.col("usagers").isNull()).count()
    finally:
        facts.unpersist()
    return GoldResult(rows, accidents, without_users, orphans)
