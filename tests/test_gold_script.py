"""Bout en bout : CSV synthétiques, bronze, argent, puis `make gold` (scripts/build_gold.py)."""

import importlib.util
from pathlib import Path

SCRIPTS = Path(__file__).resolve().parents[1] / "scripts"
CARAC = (
    '"Num_Acc";"jour";"mois";"an";"hrmn";"lum";"dep";"com";"agg";"int";"atm";"col";"adr";"lat";"long"\n'
    '"201900000001";"30";"11";"2019";"17:45";"1";"39";"39198";"2";"1";"1";"3";"";"47,0920";"5,4900"\n'
    '"201900000002";"30";"02";"2019";"08:05";"1";"39";"39198";"2";"1";"1";"3";"";"47,0920";"5,4900"\n'
)
USAGERS = (
    '"Num_Acc";"id_usager";"id_vehicule";"num_veh";"place";"catu";"grav";"sexe";"an_nais";'
    '"trajet";"secu1";"secu2";"secu3";"locp";"actp";"etatp"\n'
    '"201900000001";"1";"10";"A01";"1";"1";"2";"1";"1980";"5";"1";"0";"-1";"-1";"-1";"-1"\n'
    '"201900000001";"2";"10";"A01";"2";"2";"4";"2";"1990";"5";"1";"0";"-1";"-1";"-1";"-1"\n'
    '"201900000002";"3";"11";"A01";"1";"1";"1";"1";"1970";"5";"1";"0";"-1";"-1";"-1";"-1"\n'
)


def run(name, *args):
    spec = importlib.util.spec_from_file_location(name, SCRIPTS / f"{name}.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.main([str(a) for a in args])


def test_from_csv_to_gold(tmp_path, capsys):
    raw, lake = tmp_path / "raw", tmp_path / "lake"
    (raw / "2019").mkdir(parents=True)
    (raw / "2019" / "caracteristiques.csv").write_text(CARAC, encoding="utf-8")
    (raw / "2019" / "usagers.csv").write_text(USAGERS, encoding="utf-8")
    tables = ["--tables", "caracteristiques", "usagers"]

    assert run("build_gold", "--lake", lake) == 1  # argent absent
    assert "ÉCHEC  couche or" in capsys.readouterr().err

    assert run("ingest_bronze", "--raw", raw, "--lake", lake, "--years", 2019, *tables) == 0
    assert run("build_silver", "--lake", lake, *tables) == 0
    capsys.readouterr()
    assert run("build_gold", "--lake", lake) == 0
    out = capsys.readouterr().out
    assert "OK     accidents_par_mois  1 lignes" in out
    assert "OK     accidents_par_departement  1 lignes" in out
    assert "OK     accidents_par_heure  1 lignes" in out
    assert "OK     usagers_par_profil  2 lignes" in out
    # Le 30 février part en quarantaine : son usager n'a plus d'accident.
    assert "1 accident(s)" in out
    assert "usagers sans accident, non comptés : 1" in out
    assert (lake / "gold/accidents_par_mois/_delta_log").is_dir()

    assert run("table_layout", "--lake", lake) == 0
    out = capsys.readouterr().out
    assert "silver/usagers  " in out and "partition : annee" in out
    assert "gold/usagers_par_profil  1 fichier(s)" in out and "partition : aucune" in out
    assert run("table_layout", "--lake", tmp_path / "vide") == 1
