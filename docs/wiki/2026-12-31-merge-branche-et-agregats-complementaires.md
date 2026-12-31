# Jour 42 (2026-12-31) : MERGE branché dans l'argent, deux agrégats de plus en or

## Ce qui a été construit

### 1. `make silver ARGS=--merge`

`merge_into` existait depuis le jour 37 mais aucune commande ne l'utilisait.
`build_silver` a maintenant deux modes d'écriture.

| Mode | Lignes écrites | Lignes disparues de la source |
|---|---|---|
| `replace` (défaut) | toutes celles des années traitées | retirées de l'argent |
| `merge` | seulement les nouvelles et les modifiées | gardées, et comptées |

En mode `merge`, la commande affiche les lignes insérées, mises à jour,
inchangées, et celles que le lot ne contient plus (`count_absent`). La
quarantaine est remplacée dans les deux modes : elle décrit le dernier passage.

### 2. Deux tables or

| Table | Une ligne = |
|---|---|
| `gold/accidents_par_heure` | une année, un jour de la semaine (1 = lundi, 7 = dimanche) et une heure |
| `gold/usagers_par_profil` | une année, une catégorie d'usager et une tranche d'âge |

`accidents_par_heure` a les mêmes mesures que les tables du
[jour 41](2026-12-30-couche-or-premiers-agregats.md). Une heure non renseignée
forme une ligne à part, avec `heure` à NULL.

`usagers_par_profil` compte des usagers. `tues_pour_100_usagers` divise par les
usagers dont la gravité est connue, et vaut NULL s'il n'y en a aucun.

## Pourquoi ces choix

- **`replace` reste le mode par défaut.** Le résultat est alors l'image exacte
  de la source. `merge` sert quand un fichier republié change peu de lignes : une
  ligne identique garde sa date d'ingestion d'origine.
- **Compter les lignes absentes.** Un accident valide hier et rejeté aujourd'hui
  va en quarantaine, mais son ancienne version reste en argent. Le compteur le
  signale ; relancer sans `--merge` le retire.
- **Même périmètre d'usagers partout.** `usagers_par_profil` ne prend que les
  usagers rattachés à un accident (jointure `left_semi`). Son total est donc égal
  à celui des trois autres tables, et `reconcile` le vérifie avant l'écriture.
- **Codes inconnus visibles.** Un `catu` absent de la description ONISR donne
  « code 4 », par exemple, et reste dans le total.
- **Tranches d'âge de l'ONISR** (0-13, 14-17, 18-24, 25-34, 35-64, 65-74, 75 et
  plus), pour pouvoir comparer plus tard avec ses publications.

## Vérification

- CI du dépôt, exécution n° 4 (commit `69447c2`) : verte, **158 tests réussis
  dans le conteneur** en 8 min 22 s (7 nouveaux), avec le vrai Delta Lake.
- En local, Ruff sans erreur. Maven Central y est refusé : les tests des calculs
  ont tourné sur une session Spark sans Delta, et le MERGE seulement dans la CI.
- Quatre erreurs provoquées dans `gold.py`, toutes vues en échec : semaine
  commençant le dimanche, usagers sans accident comptés, borne d'âge décalée d'un
  an, ratio divisé par tous les usagers. Aucune erreur n'a été provoquée sur le
  mode `merge`.
- Mesure locale sur des tables **synthétiques** en Parquet (125 000 accidents,
  250 000 usagers, 2 cœurs) : les quatre agrégats et leur contrôle en 6,8 s, puis
  3,5 s et 2,7 s dans la même session, écriture Delta non comprise.

## Sources (consultées le 2026-12-31)

- Delta Lake, « Table deletes, updates, and merges » : dédoublonner la source
  avant un MERGE, clause `whenNotMatchedBySource` pour supprimer ou modifier les
  lignes absentes du lot (API Python depuis Delta 2.3), <https://docs.delta.io/delta-update/>
- ONISR, « Description des bases de données annuelles » (23 octobre 2024) :
  codes de `catu` et de `grav`, définition de `an_nais`,
  <https://www.onisr.securite-routiere.gouv.fr/sites/default/files/2024-10/Description%20des%20bases%20de%20donn%C3%A9es%20annuelles.pdf>
- ONISR, « Chiffres clés 2025 définitifs » (29 mai 2026) : tranches d'âge,
  <https://www.onisr.securite-routiere.gouv.fr/sites/default/files/2026-05/2026%2005%2029%20Chiffres%20cles%202025%20definitifs.pdf>
- Docstring de `pyspark.sql.functions.weekday` (PySpark 4.3.0 installé) : 0 pour
  lundi, depuis Spark 3.5.0. Dernières versions vérifiées sur PyPI : PySpark
  4.3.0, delta-spark 4.5.0.

## Limites

- Jamais lancé sur les vrais fichiers BAAC : aucun chiffre réel n'est publié ici.
- `whenNotMatchedBySource` permettrait de supprimer les lignes absentes dans le
  même MERGE. Ce n'est pas fait : un lot partiel effacerait des lignes valides.
- Le gain de temps du mode `merge` n'est pas mesuré. Il relit toute la bronze des
  années traitées et ajoute un comptage.
- L'âge est l'année du fichier moins l'année de naissance : l'âge réel au moment
  de l'accident peut être inférieur d'un an. Au-delà de 120 ans, ou négatif, il
  est classé « non renseigné » (seuil choisi par le projet).
- Depuis 2021, les usagers en fuite sont inclus, avec un âge parfois manquant.
- `accidents_par_heure` compte des accidents sans tenir compte du trafic : une
  heure chargée n'est pas forcément une heure plus dangereuse.
- Les quatre tables or sont écrites dans quatre transactions séparées.
