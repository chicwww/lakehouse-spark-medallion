"""Couche or, sur de petites tables argent synthétiques (valeurs inventées)."""

import pytest
from pyspark.sql import functions as F

from lakehouse.gold import (
    AGE_BANDS,
    GOLD_TABLES,
    USER_TABLES,
    accident_facts,
    age_band,
    aggregate,
    aggregate_users,
    build_gold,
    count_orphan_users,
    reconcile,
    years_to_build,
)
from lakehouse.layers import table_path
from lakehouse.layout import table_layout
from lakehouse.silver import write_years
from lakehouse.spark import build_session

CARAC = "num_acc string, mois int, dep string, annee int"
USAGERS = "num_acc string, id_usager string, grav int, annee int"
ACCIDENTS = [
    ("A1", 1, "39", 2021),
    ("A2", 1, "2A", 2021),
    ("A3", 2, "39", 2021),  # aucun usager en argent
    ("B1", 1, "39", 2022),
]
PEOPLE = [
    ("A1", "u1", 2, 2021),
    ("A1", "u2", 3, 2021),
    ("A1", "u3", 1, 2021),
    ("A2", "u4", 4, 2021),
    ("A2", "u5", None, 2021),  # gravité non renseignée
    ("Z9", "u6", 2, 2021),  # accident absent de l'argent
    ("B1", "u7", 1, 2022),
]


def accidents_df(spark, rows, heure=17):
    """Accidents avec les axes de temps : le 4 du mois, à la même heure."""
    date = F.make_date("annee", "mois", F.lit(4))
    df = spark.createDataFrame(rows, CARAC)
    return df.withColumns({"date_accident": date, "heure": F.lit(heure)})


def users_df(spark, rows, catu=1, an_nais=1990):
    df = spark.createDataFrame(rows, USAGERS)
    return df.withColumns({"catu": F.lit(catu), "an_nais": F.lit(an_nais)})


@pytest.fixture(scope="module")
def spark():
    session = build_session("gold-tests", "local[2]")
    yield session
    session.stop()


@pytest.fixture
def carac(spark):
    return accidents_df(spark, ACCIDENTS)


@pytest.fixture
def usagers(spark):
    return users_df(spark, PEOPLE)


def by_grain(df, *grain):
    return {tuple(r[g] for g in grain): r.asDict() for r in df.collect()}


def test_accident_with_several_users_is_counted_once(carac, usagers):
    monthly = aggregate(accident_facts(carac, usagers), GOLD_TABLES["accidents_par_mois"])
    january = by_grain(monthly, "annee", "mois")[(2021, 1)]
    assert january == {
        "annee": 2021, "mois": 1, "accidents": 2, "accidents_sans_usager": 0,
        "usagers": 5, "indemnes": 1, "tues": 1, "blesses_hospitalises": 1,
        "blesses_legers": 1, "gravite_non_renseignee": 1, "tues_pour_100_accidents": 50.0,
    }  # fmt: skip


def test_accident_without_users_is_kept_and_ratio_is_null_not_zero(carac, usagers):
    monthly = aggregate(accident_facts(carac, usagers), GOLD_TABLES["accidents_par_mois"])
    february = by_grain(monthly, "annee", "mois")[(2021, 2)]
    assert (february["accidents"], february["accidents_sans_usager"]) == (1, 1)
    assert february["usagers"] == 0
    assert february["tues_pour_100_accidents"] is None


def test_department_ratio_ignores_accidents_without_users(carac, usagers):
    by_dep = aggregate(accident_facts(carac, usagers), GOLD_TABLES["accidents_par_departement"])
    rows = by_grain(by_dep, "annee", "dep")
    assert set(rows) == {(2021, "39"), (2021, "2A"), (2022, "39")}
    # Deux accidents dans le 39 en 2021, dont un sans usager : 1 tué pour 1 accident connu.
    assert rows[(2021, "39")]["accidents"] == 2
    assert rows[(2021, "39")]["tues_pour_100_accidents"] == 100.0


def test_same_accident_number_in_two_years_is_not_mixed(spark):
    carac = accidents_df(spark, [("A1", 1, "39", 2021), ("A1", 1, "39", 2022)])
    usagers = spark.createDataFrame([("A1", "u1", 2, 2021), ("A1", "u2", 1, 2022)], USAGERS)
    rows = by_grain(aggregate(accident_facts(carac, usagers), ["annee"]), "annee")
    assert (rows[(2021,)]["tues"], rows[(2022,)]["tues"]) == (1, 0)


def test_orphan_users_are_counted_and_totals_reconcile(carac, usagers):
    assert count_orphan_users(carac, usagers) == 1
    for grain in GOLD_TABLES.values():
        reconcile(aggregate(accident_facts(carac, usagers), grain), 4, 6)


def test_reconcile_refuses_users_counted_twice(spark, carac, usagers):
    duplicated = carac.unionByName(accidents_df(spark, [ACCIDENTS[0]]))
    monthly = aggregate(accident_facts(duplicated, usagers), ["annee", "mois"])
    with pytest.raises(ValueError, match="total or usagers"):
        reconcile(monthly, duplicated.count(), 6)


def test_hours_use_monday_as_day_one_and_keep_an_unknown_hour(spark, usagers):
    monday = accidents_df(spark, [("A1", 1, "39", 2021)])  # lundi 4 janvier 2021
    sunday = accidents_df(spark, [("A2", 7, "39", 2021)], heure=0)  # dimanche 4 juillet 2021
    unknown = accidents_df(spark, [("A3", 7, "39", 2021)], heure=None)
    carac = monday.unionByName(sunday).unionByName(unknown)
    hourly = aggregate(accident_facts(carac, usagers), GOLD_TABLES["accidents_par_heure"])
    rows = by_grain(hourly, "jour_semaine", "heure")
    assert set(rows) == {(1, 17), (7, 0), (7, None)}
    assert rows[(1, 17)]["tues"] == 1


def test_age_band_limits_and_impossible_ages(spark):
    ages = {0: "0-13 ans", 74: "65-74 ans", 75: "75 ans et plus", 120: "75 ans et plus"}
    ages |= {last: name for last, name in AGE_BANDS}
    ages |= {14: "14-17 ans", 18: "18-24 ans", 25: "25-34 ans", 35: "35-64 ans", 65: "65-74 ans"}
    ages |= {-1: "non renseigné", 121: "non renseigné", None: "non renseigné"}
    rows = [(age, None if age is None else 2021 - age, 2021) for age in ages]
    df = spark.createDataFrame(rows, "age int, an_nais int, annee int")
    assert {r["age"]: r["t"] for r in df.select("age", age_band().alias("t")).collect()} == ages


def test_user_profile_counts_only_attached_users_and_known_severity(spark, carac):
    drivers = users_df(spark, PEOPLE[:2])
    walkers = users_df(spark, PEOPLE[3:6], catu=3, an_nais=1940)  # u6 n'a pas d'accident
    others = users_df(spark, [PEOPLE[2]], catu=4, an_nais=None)
    people = drivers.unionByName(walkers).unionByName(others)
    profile = aggregate_users(carac, people, USER_TABLES["usagers_par_profil"])
    rows = by_grain(profile, "categorie", "tranche_age")
    assert set(rows) == {
        ("conducteur", "25-34 ans"), ("piéton", "75 ans et plus"), ("code 4", "non renseigné"),
    }  # fmt: skip
    assert rows[("conducteur", "25-34 ans")]["tues_pour_100_usagers"] == 50.0
    walkers_row = rows[("piéton", "75 ans et plus")]
    assert (walkers_row["usagers"], walkers_row["gravite_non_renseignee"]) == (2, 1)
    reconcile(profile, 4, 5)
    with pytest.raises(ValueError, match="total or usagers = 5"):
        reconcile(profile, 4, 6)


def test_profile_ratio_is_null_when_no_severity_is_known(spark, carac):
    people = users_df(spark, [("A1", "u1", None, 2021)])
    row = aggregate_users(carac, people, USER_TABLES["usagers_par_profil"]).first()
    assert (row["usagers"], row["tues_pour_100_usagers"]) == (1, None)


def test_year_without_users_is_refused_instead_of_giving_zero_deaths(carac, usagers):
    assert years_to_build(carac, usagers) == [2021, 2022]
    assert years_to_build(carac, usagers, [2022]) == [2022]
    with pytest.raises(ValueError, match=r"\[2022\]"):
        years_to_build(carac, usagers.where("annee = 2021"))
    with pytest.raises(ValueError, match=r"\[2030\]"):
        years_to_build(carac, usagers, [2021, 2030])


def test_build_gold_writes_delta_and_replaces_only_the_requested_year(
    spark, tmp_path, carac, usagers
):
    write_years(spark, carac, table_path(tmp_path, "silver", "caracteristiques"), [2021, 2022])
    users_path = table_path(tmp_path, "silver", "usagers")
    write_years(spark, usagers, users_path, [2021, 2022])
    result = build_gold(spark, tmp_path)
    assert result.rows == {
        "accidents_par_mois": 3,
        "accidents_par_departement": 3,
        "accidents_par_heure": 3,
        "usagers_par_profil": 2,
    }
    assert (result.accidents, result.accidents_without_users, result.orphan_users) == (4, 1, 1)

    gold_path = table_path(tmp_path, "gold", "accidents_par_mois")
    layout = table_layout(spark, gold_path)
    assert (layout.partition_columns, layout.files, layout.years) == ((), 1, 2)

    # Les deux années changent en argent, une seule est recalculée en or.
    write_years(spark, usagers.withColumn("grav", F.lit(2)), users_path, [2021, 2022])
    build_gold(spark, tmp_path, [2022])
    gold = spark.read.format("delta").load(str(gold_path))
    tues = {(r["annee"], r["mois"]): r["tues"] for r in gold.collect()}
    assert tues == {(2021, 1): 1, (2021, 2): 0, (2022, 1): 1}
    # Sans partition, l'année gardée et l'année recalculée tiennent dans deux fichiers au plus.
    assert table_layout(spark, gold_path).files <= 2
