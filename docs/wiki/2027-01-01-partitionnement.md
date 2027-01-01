# Jour 43 (2027-01-01) : partitionnement, mesuré puis décidé

## Ce qui a été construit

- `src/lakehouse/layout.py` et `make layout` : pour chaque table Delta (argent,
  quarantaine, or), nombre de fichiers, taille, années et colonnes de partition, lus
  dans `DESCRIBE DETAIL`. Une table partitionnée dont une année pèse moins de 1 Go
  est signalée.
- `write_years(..., partitioned=False)` : création d'une table Delta sans partition.
- Les quatre tables or sont écrites **sans partition, dans un seul fichier**. Le
  jour 41 avait noté ces petits fichiers comme un choix à revoir.
- [ADR 0002](../decisions/0002-partitionnement-des-tables.md) : la décision pour
  chaque couche, les options écartées et les cas où la revoir.

## Pourquoi

La documentation Delta conseille au moins 1 Go par partition. Les quatre fichiers
BAAC d'une année font ensemble 34,3 Mo de CSV au maximum (année 2025, manifeste). En
or, partitionner ne fait que multiplier les fichiers. En argent, l'année reste la
partition, parce que c'est l'unité de rechargement : l'écart à la règle est écrit
dans l'ADR.

## Mesures

Tables **synthétiques** (385 000 accidents, 770 000 usagers, 7 années), fichiers
**Parquet** écrits par Spark 4.3.0 en local, 2 cœurs, médiane de 9 lectures après une
lecture de chauffe. Le script de mesure n'est pas versionné ; le benchmark du jour 44
le sera.

| Table or | Lignes | Par `annee` | Un fichier | Lecture entière |
|---|---|---|---|---|
| `accidents_par_mois` | 84 | 7 fichiers, 23,8 Kio | 6,2 Kio | 226 ms contre 182 ms |
| `accidents_par_departement` | 665 | 7 fichiers, 40,9 Kio | 13,3 Kio | 207 ms contre 159 ms |
| `accidents_par_heure` | 1 176 | 7 fichiers, 47,8 Kio | 18,2 Kio | 176 ms contre 155 ms |
| `usagers_par_profil` | 147 | 7 fichiers, 24,2 Kio | 6,9 Kio | 174 ms contre 145 ms |

À l'inverse, sur la table usagers, lire **une seule année** prend 157 ms avec des
partitions (14 fichiers) et 217 ms sans (2 fichiers où les années sont mélangées).

Les écarts de temps sont de quelques dizaines de millisecondes sur une seule machine :
ils indiquent un sens, pas un gain à annoncer. Le nombre de fichiers et la taille sont
le résultat le plus solide.

## Vérification

- CI du dépôt, exécution n° 6 (commit `e635fb4`) : verte, **162 tests réussis dans le
  conteneur** en 10 min 53 s (4 nouveaux), avec le vrai Delta Lake. Les tests
  vérifient 7 fichiers avec partitions et 1 sans, et qu'une année remplacée dans une
  table sans partition laisse les autres intactes. Aucune erreur volontaire n'a été
  provoquée ce jour.
- En local, Ruff sans erreur. Maven Central y est refusé, donc Delta n'y tourne pas :
  seuls les 2 tests sans Spark de `test_layout.py` et les mesures en Parquet y ont été
  exécutés.

## Sources (consultées le 2027-01-01)

- Delta Lake, « Best practices » (1 Go par partition, colonnes à forte cardinalité à
  éviter) : <https://docs.delta.io/best-practices/>
- Delta Lake, « Table utility commands » (`numFiles`, `sizeInBytes`,
  `partitionColumns`) : <https://docs.delta.io/delta-utility/>
- Delta Lake, « Table batch reads and writes » (`replaceWhere`, hors partition depuis
  la version 1.1.0) : <https://docs.delta.io/delta-batch/>
- Delta Lake, « Use liquid clustering for Delta tables » :
  <https://docs.delta.io/delta-clustering/>
- Blog Delta Lake, partitionnement « à la Hive » :
  <https://delta.io/blog/pros-cons-hive-style-partionining/>
- Dernières versions vérifiées sur PyPI : PySpark 4.3.0, delta-spark 4.5.0.

## Limites

- Aucune mesure sur les vrais fichiers BAAC, ni sur des tables Delta : le journal
  `_delta_log` n'est pas compté dans les tailles ci-dessus.
- Une table or créée avant ce jour garde ses partitions. Supprimer `data/lake/gold`
  puis relancer `make gold` change son rangement.
- Recalculer les années une par une laisse plusieurs fichiers en or ; une construction
  complète revient à un seul fichier par table.
- `make layout` mesure la taille moyenne par année, pas la taille de chaque partition :
  une année très grosse parmi des petites ne serait pas vue.
- Le liquid clustering a été étudié dans la documentation, pas essayé.
