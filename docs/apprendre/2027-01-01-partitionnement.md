# Partitionner une table, ou pas (jour 43)

## Le concept en deux phrases

Partitionner, c'est ranger les lignes dans un dossier par valeur d'une colonne. Une
requête qui filtre sur cette colonne n'ouvre que le bon dossier, mais trop de
partitions donnent trop de petits fichiers, et la lecture ralentit.

## Une image

Imagine des factures rangées dans un classeur par année. Pour retrouver 2023, tu
ouvres un seul classeur. Mais si tu as dix factures en tout, sept classeurs
presque vides prennent plus de place et de temps qu'une seule pochette.

## Ce que le projet a mesuré

Données synthétiques, 7 années, fichiers Parquet :

| Table | Par année | Sans partition |
|---|---|---|
| `accidents_par_mois` (84 lignes) | 7 fichiers, 23,8 Kio | 1 fichier, 6,2 Kio |
| usagers (770 000 lignes), lire une année | 157 ms | 217 ms |

La petite table est mieux sans partition. La grande gagne un peu quand on filtre sur
une année. La réponse dépend donc de la taille et de l'usage.

Pourquoi sept petits fichiers pèsent-ils plus qu'un seul ? Chaque fichier Parquet
contient son propre schéma et ses propres statistiques. Avec 12 lignes par fichier,
ces informations pèsent plus que les données.

## Ce que fait chaque partie du code

- `write_years(..., partitioned=False)` : crée la table Delta sans dossier par année.
- `table.coalesce(1)` : demande à Spark d'écrire un seul fichier. À réserver aux
  petites tables, car une seule tâche fait alors tout le travail d'écriture.
- `replaceWhere` : remplace seulement les lignes d'une année, même sans partition.
- `table_layout` : lit `DESCRIBE DETAIL`, la commande Delta qui donne le nombre de
  fichiers, la taille et les colonnes de partition.
- `make layout` : affiche ces mesures pour toutes les tables.

## Pourquoi c'est dans un portfolio de data engineer

Choisir le rangement physique d'une table est une décision de conception : elle
change le coût et la vitesse sans changer les résultats. L'ADR montre le
raisonnement, y compris le cas où le projet s'écarte du conseil officiel.

## Question d'entretien et réponse type

**« Comment choisissez-vous une colonne de partition ? »**

Réponse type : « Je regarde trois choses. Le nombre de valeurs distinctes : jamais un
identifiant. La taille de chaque partition : la documentation Delta conseille au
moins 1 Go. Et l'usage : la colonne doit servir aux filtres ou au rechargement. Dans
mon projet, l'argent est partitionné par année même si une année est petite, parce
que la source est republiée par année entière et que je remplace une année à la fois.
La couche or n'est pas partitionnée : elle tient dans un seul fichier. »

**Question piège : « Sans partition, Delta lit-il toujours toute la table ? »**

Non. Delta garde dans son journal le minimum et le maximum des colonnes de chaque
fichier. Si un fichier ne peut pas contenir la valeur cherchée, il est ignoré. On
appelle cela le *data skipping*. Cela marche bien quand les lignes proches sont dans
le même fichier, mal quand tout est mélangé.

## Deux mots à ne pas confondre

- **Partition de table** : un dossier sur le disque (`annee=2023/`).
- **Partition Spark** : un morceau de données traité par une tâche, en mémoire.
  `coalesce(1)` agit sur celle-ci.

## Pour aller plus loin

- Décision complète : [ADR 0002](../decisions/0002-partitionnement-des-tables.md)
- Page de wiki du jour : [partitionnement](../wiki/2027-01-01-partitionnement.md)
