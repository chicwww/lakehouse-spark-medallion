"""Couche or : agrégats métier sur les accidents et les usagers (jours 41 et 42).

Trois tables au grain de l'accident, avec les mêmes mesures :
- accidents_par_mois : une ligne par année et par mois ;
- accidents_par_departement : une ligne par année et par département ;
- accidents_par_heure : une ligne par année, jour de la semaine et heure.

Une table au grain de l'usager :
- usagers_par_profil : une ligne par année, catégorie d'usager et tranche d'âge.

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
    "accidents_par_heure": (PARTITION_COLUMN, "jour_semaine", "heure"),
}
USER_TABLES: dict[str, tuple[str, ...]] = {
    "usagers_par_profil": (PARTITION_COLUMN, "categorie", "tranche_age"),
}

UNKNOWN = "non renseigné"
# Codes de la variable `catu` (même description ONISR).
CATEGORIES = {1: "conducteur", 2: "passager", 3: "piéton"}
# Tranches d'âge des « Chiffres clés 2025 » de l'ONISR : dernier âge inclus, libellé.
AGE_BANDS = (
    (13, "0-13 ans"), (17, "14-17 ans"), (24, "18-24 ans"),
    (34, "25-34 ans"), (64, "35-64 ans"), (74, "65-74 ans"),
)  # fmt: skip
OLDEST_BAND, MAX_AGE = "75 ans et plus", 120


@dataclass(frozen=True)
class GoldResult:
    """Bilan : lignes par table or, et ce qui n'a pas pu être rattaché."""

    rows: dict[str, int]
    accidents: int
    accidents_without_users: int
    orphan_users: int


def _user_counts() -> list[Column]:
    """Nombre d'usagers, total et par gravité, dans l'ordre de USER_MEASURES."""
    by_severity = [F.count_if(F.col("grav") == code).alias(n) for n, code in SEVERITY.items()]
    unknown = F.count_if(F.col("grav").isNull()).alias("gravite_non_renseignee")
    return [F.count("*").alias("usagers"), *by_severity, unknown]


def users_by_accident(usagers: DataFrame) -> DataFrame:
    """Une ligne par accident : nombre d'usagers, total et par gravité."""
    return usagers.groupBy(*ACCIDENT_KEY).agg(*_user_counts())


def accident_facts(caracteristiques: DataFrame, usagers: DataFrame) -> DataFrame:
    """Une ligne par accident, avec ses axes d'analyse et ses usagers comptés.

    Jointure à gauche : un accident sans usager reste compté, ses mesures valent NULL.
    `jour_semaine` va de 1 (lundi) à 7 (dimanche) ; `F.weekday` commence à 0.
    """
    weekday = (F.weekday("date_accident") + 1).alias("jour_semaine")
    accidents = caracteristiques.select(*ACCIDENT_KEY, "mois", "dep", weekday, "heure")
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


def user_category() -> Column:
    """Libellé de `catu` ; un code hors de la description ONISR reste visible."""
    code = F.col("catu")
    label = F.when(code.isNull(), UNKNOWN)
    for value, name in CATEGORIES.items():
        label = label.when(code == value, name)
    return label.otherwise(F.concat(F.lit("code "), code.cast("string")))


def age_band() -> Column:
    """Tranche d'âge, avec l'âge atteint dans l'année (année du fichier moins `an_nais`).

    Le jour de naissance n'est pas publié : l'âge réel peut être inférieur d'un an.
    Un âge négatif ou supérieur à MAX_AGE est classé « non renseigné ».
    """
    age = F.col(PARTITION_COLUMN).cast("int") - F.col("an_nais")
    band = F.when(age.isNull() | ~age.between(0, MAX_AGE), UNKNOWN)
    for last, name in AGE_BANDS:
        band = band.when(age <= last, name)
    return band.otherwise(OLDEST_BAND)


def aggregate_users(
    caracteristiques: DataFrame, usagers: DataFrame, grain: Iterable[str]
) -> DataFrame:
    """Agrège les usagers rattachés à un accident, au grain demandé.

    `left_semi` garde les mêmes usagers que les autres tables or, sans multiplier
    les lignes. Le ratio ne divise que par les usagers dont la gravité est connue.
    """
    attached = usagers.join(caracteristiques, ACCIDENT_KEY, "left_semi")
    profiled = attached.withColumns({"categorie": user_category(), "tranche_age": age_band()})
    known = F.col("usagers") - F.col("gravite_non_renseignee")
    ratio = F.round(F.try_divide(F.col("tues") * 100, known), 2)
    counted = profiled.groupBy(*grain).agg(*_user_counts())
    return counted.withColumn("tues_pour_100_usagers", ratio)


def count_orphan_users(caracteristiques: DataFrame, usagers: DataFrame) -> int:
    """Usagers dont l'accident est absent (par exemple parti en quarantaine)."""
    return usagers.join(caracteristiques, ACCIDENT_KEY, "left_anti").count()


def reconcile(table: DataFrame, accidents: int, attached_users: int) -> None:
    """Refuse une table or dont les totaux ne retombent pas sur la couche argent.

    Une table au grain de l'usager n'a pas de colonne `accidents` : seuls ses usagers
    sont contrôlés.
    """
    expected = {"accidents": accidents, "usagers": attached_users}
    checked = [name for name in expected if name in table.columns]
    row = table.agg(*(_total(name) for name in checked)).first()
    for name in checked:
        if row[name] != expected[name]:
            raise ValueError(
                f"total or {name} = {row[name]}, différent de l'argent ({expected[name]})"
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
    """Lit l'argent, vérifie les totaux de chaque table, puis écrit gold/<table> en Delta."""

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
        for name, grain in USER_TABLES.items():
            tables[name] = aggregate_users(caracteristiques, usagers, grain)
        for table in tables.values():
            reconcile(table, accidents, attached)
        for name, table in tables.items():
            # Quelques centaines de lignes : un seul fichier, sans partition (ADR 0002).
            path = table_path(lake_root, "gold", name)
            write_years(spark, table.coalesce(1), path, selected, partitioned=False)
        rows = {name: table.count() for name, table in tables.items()}
        without_users = facts.where(F.col("usagers").isNull()).count()
    finally:
        facts.unpersist()
    return GoldResult(rows, accidents, without_users, orphans)
