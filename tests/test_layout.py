"""Rangement des tables Delta : mesures lues dans DESCRIBE DETAIL et règle de 1 Go."""

import pytest

from lakehouse.layout import MIN_PARTITION_BYTES, TableLayout, describe_layout, table_layout
from lakehouse.silver import write_years
from lakehouse.spark import build_session


def test_rule_compares_the_size_of_one_year_not_of_the_table():
    def below(size, columns=("annee",), years=2):
        return TableLayout(2, size, columns, years).below_partition_rule

    assert below(2 * MIN_PARTITION_BYTES - 2)
    assert not below(2 * MIN_PARTITION_BYTES)
    assert not below(1024, columns=())  # pas de partition : rien à signaler
    assert below(0, years=0)  # table vide : pas de division par zéro


def test_description_shows_partitions_and_the_reminder():
    small = describe_layout("silver/lieux", TableLayout(7, 2048, ("annee",), 7))
    assert small.startswith("silver/lieux  7 fichier(s)  2.0 Kio  7 année(s)  partition : annee")
    assert "ADR 0002" in small
    flat = describe_layout("gold/x", TableLayout(1, 2048, (), 7))
    assert flat.endswith("partition : aucune")


@pytest.fixture(scope="module")
def spark():
    session = build_session("layout-tests", "local[2]")
    yield session
    session.stop()


def test_partitioned_table_needs_one_file_per_year_flat_table_only_one(spark, tmp_path):
    years = list(range(2019, 2026))
    rows = spark.createDataFrame([(i, y) for i, y in enumerate(years)], "id int, annee int")
    one_task = rows.coalesce(1)
    write_years(spark, one_task, tmp_path / "parts", years)
    write_years(spark, one_task, tmp_path / "flat", years, partitioned=False)
    parts = table_layout(spark, tmp_path / "parts")
    flat = table_layout(spark, tmp_path / "flat")
    assert (parts.files, parts.partition_columns, parts.years) == (7, ("annee",), 7)
    assert (flat.files, flat.partition_columns, flat.years) == (1, (), 7)
    assert flat.size_bytes < parts.size_bytes


def test_flat_table_replaces_one_year_and_keeps_the_others(spark, tmp_path):
    path = tmp_path / "flat"
    first = spark.createDataFrame([(1, 2019), (2, 2020), (3, 2020)], "id int, annee int")
    write_years(spark, first.coalesce(1), path, [2019, 2020], partitioned=False)
    again = spark.createDataFrame([(9, 2020)], "id int, annee int")
    write_years(spark, again, path, [2020], partitioned=False)
    rows = spark.read.format("delta").load(str(path)).collect()
    assert {(r["id"], r["annee"]) for r in rows} == {(1, 2019), (9, 2020)}
    with pytest.raises(Exception, match="(?i)replaceWhere|does not conform|match"):
        write_years(spark, again, path, [2019], partitioned=False)
