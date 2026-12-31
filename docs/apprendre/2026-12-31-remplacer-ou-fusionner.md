# Remplacer ou fusionner, et une table or au grain de l'usager (jour 42)

## Le concept en deux phrases

Quand un fichier source est republié, on peut réécrire toute l'année
(**remplacer**) ou n'écrire que les différences (**fusionner**, `MERGE`).
Remplacer donne une copie exacte ; fusionner garde l'histoire des lignes, mais ne
voit pas celles qui ont disparu.

## Un exemple avec 4 accidents

| Accident | Hier en argent | Nouveau fichier | Résultat du MERGE |
|---|---|---|---|
| 0001 | présent | identique | inchangé, garde son ancienne date d'ingestion |
| 0002 | 08:05 | 09:05 | mis à jour |
| 0008 | présent | date fausse (31 juin) | va en quarantaine, l'ancienne version reste |
| 0009 | absent | présent | inséré |

Le cas 0008 est le piège. MERGE ne parle que des lignes du lot : il ne sait pas
que 0008 n'y est plus. Le programme affiche donc « 1 absente(s) du lot,
gardée(s) ». Ce tableau est exactement le test
`test_merge_mode_writes_only_what_changed_and_counts_absent_rows`.

## Ce que fait chaque partie du code

- `build_silver(..., mode="merge")` : même nettoyage que d'habitude, seule la
  dernière étape change (`merge_into` à la place de `write_years`).
- `count_absent` : jointure `left_anti` entre l'argent et le lot. Elle garde les
  lignes de gauche qui n'ont pas de correspondance à droite.
- `age_band` : une suite de `when`. On teste les âges du plus petit au plus
  grand, donc le premier seuil respecté donne la bonne tranche.
- `user_category` : traduit le code `catu` (1 conducteur, 2 passager, 3 piéton).
- `aggregate_users` : garde les usagers dont l'accident existe (`left_semi`),
  puis compte par profil.

## Trois jointures à ne pas confondre

| Jointure | Ce qu'elle rend |
|---|---|
| `left` | toutes les lignes de gauche, complétées par la droite |
| `left_semi` | les lignes de gauche qui ont une correspondance, sans colonne de droite |
| `left_anti` | les lignes de gauche qui n'ont pas de correspondance |

`left_semi` et `left_anti` sont des filtres : elles ne multiplient jamais les
lignes.

## Pourquoi c'est dans un portfolio de data engineer

Les chargements incrémentaux font partie du travail courant sur un lakehouse. Ce
projet montre les deux stratégies sur la même table, avec un test pour le cas où
elles donnent un résultat différent.

## Question d'entretien et réponse type

**« Quand utilisez-vous un MERGE, et quand réécrivez-vous une partition ? »**

Réponse type : « Je réécris la partition quand je reçois un fichier complet pour
la période : c'est simple, on peut relancer sans risque, et les lignes supprimées
à la source disparaissent. J'utilise MERGE quand je reçois seulement des
changements, ou quand je veux savoir quelles lignes ont bougé. Dans ce cas je
dédoublonne le lot sur la clé, et je décide quoi faire des lignes absentes : les
compter, ou les supprimer avec `whenNotMatchedBySource` si je suis sûre que le
lot est complet. »

**Question piège : « Peut-on additionner `accidents` dans `usagers_par_profil` ? »**

La colonne n'y est pas, et c'est voulu. Un accident avec un conducteur et un
piéton serait compté dans deux lignes. À ce grain, on compte des personnes.

## Pour aller plus loin

- Page de wiki du jour : [MERGE branché et agrégats](../wiki/2026-12-31-merge-branche-et-agregats-complementaires.md)
- Fiche du jour 37 : [MERGE et empreintes](2026-12-26-merge-et-empreintes.md)
