# ADR 0002 : partitionner par année en bronze et en argent, pas en or

## Statut

Accepté le 2027-01-01. Remplace le choix du jour 41 (tables or partitionnées par
`annee`).

## Contexte

Partitionner une table, c'est ranger ses lignes dans un dossier par valeur d'une
colonne (`annee=2019/`, `annee=2020/`…). Jusqu'ici, toutes les tables du projet
étaient partitionnées par `annee`, sans justification mesurée.

La documentation de Delta Lake donne deux règles : ne pas partitionner par une
colonne qui a énormément de valeurs distinctes, et ne partitionner que si chaque
partition doit contenir au moins 1 Go.

Ce que l'on sait des données :

- les fichiers BAAC font de 25,7 à 34,3 Mo de CSV par an, pour les **quatre** tables
  réunies (tailles publiées, `sources/baac-manifest.csv`) ; le plus gros fichier
  fait 14 Mo ;
- une table or compte de quelques dizaines à quelques centaines de lignes par an ;
- la source est publiée, corrigée et rechargée **par année entière**.

Aucune table n'atteint donc 1 Go par partition, ni même au total.

## Options étudiées

| Option | Pour | Contre |
|---|---|---|
| Tout partitionner par `annee` (avant) | une seule règle | 7 fichiers minuscules par table or |
| Ne rien partitionner | suit la règle de 1 Go à la lettre | remplacer une année oblige à réécrire les fichiers qui la mélangent à d'autres |
| **Bronze et argent par `annee`, or sans partition** | le rangement suit l'unité de rechargement ; or tient dans un fichier | deux règles à expliquer |
| Partitionner par `dep` ou par mois | utile pour un filtre sur un département | environ 100 dossiers par an, des fichiers de quelques Ko |
| Liquid clustering (`CLUSTER BY`) | conseillé pour des filtres sur une colonne à forte cardinalité ou des volumes déséquilibrés | incompatible avec le partitionnement, demande `OPTIMIZE`, inutile à ce volume |

## Décision

| Couche | Partition | Raison |
|---|---|---|
| bronze (Parquet) | `annee` | sans journal Delta, la partition est ce qui permet de remplacer une année sans toucher aux autres |
| argent et quarantaine (Delta) | `annee` | **écart assumé à la règle de 1 Go** : l'année est l'unité de chargement, de remplacement (`replaceWhere`) et de filtre |
| or (Delta) | aucune, écriture en un fichier (`coalesce(1)`) | table minuscule, lue en entier |

`replaceWhere` accepte un filtre sur une colonne qui n'est pas une partition depuis
Delta Lake 1.1.0 : `build_gold --years 2025` continue donc de ne remplacer qu'une
année.

## Conséquences

- Mesure sur des tables **synthétiques** en Parquet : une table or passe de 7 fichiers
  à 1, et occupe 2,6 à 3,8 fois moins de place (détail dans la
  [page du jour 43](../wiki/2027-01-01-partitionnement.md)).
- Recalculer une seule année en or relit et réécrit le fichier entier. À quelques
  Ko, ce coût est négligeable.
- Deux calculs or lancés en même temps sur deux années différentes peuvent entrer
  en conflit, puisqu'ils touchent au même fichier. Le projet lance un seul calcul à
  la fois.
- Une table or déjà créée avec des partitions les garde : il faut supprimer
  `data/lake/gold` et relancer `make gold` pour changer son rangement.
- `make layout` affiche fichiers, taille et partitions, et signale les tables
  partitionnées sous le seuil. Le message est attendu pour l'argent.

## Quand revoir cette décision

- Si une année d'une table argent approche 1 Go : la règle est alors respectée.
- Si les requêtes filtrent surtout par département sur un gros volume : essayer le
  liquid clustering à la place des partitions.
- Si les années 2005 à 2018 sont ajoutées : 21 partitions au lieu de 7, à remesurer.

## Sources (consultées le 2027-01-01)

- Delta Lake, « Best practices », choix de la colonne de partition :
  <https://docs.delta.io/best-practices/>
- Delta Lake, « Table batch reads and writes », `replaceWhere` :
  <https://docs.delta.io/delta-batch/>
- Delta Lake, « Use liquid clustering for Delta tables » :
  <https://docs.delta.io/delta-clustering/>
- Blog Delta Lake, avantages et inconvénients du partitionnement « à la Hive » :
  <https://delta.io/blog/pros-cons-hive-style-partionining/>
