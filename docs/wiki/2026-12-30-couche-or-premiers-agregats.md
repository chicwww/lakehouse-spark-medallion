# Jour 41 (2026-12-30) : couche or, premiers agrégats métier

Le jour 40 (29 décembre) n'a pas été réalisé ; sa tâche est faite ici.

## Ce qui a été construit

- `src/lakehouse/gold.py` : deux tables Delta, partitionnées par `annee`.

| Table | Une ligne = |
|---|---|
| `gold/accidents_par_mois` | une année et un mois |
| `gold/accidents_par_departement` | une année et un département (code INSEE, texte) |

Les deux tables ont les mêmes mesures :

| Colonne | Définition |
|---|---|
| `accidents` | accidents présents en argent |
| `accidents_sans_usager` | accidents dont aucun usager n'est en argent |
| `usagers` | usagers rattachés à ces accidents |
| `indemnes`, `tues`, `blesses_hospitalises`, `blesses_legers` | usagers selon `grav` (1, 2, 3, 4) |
| `gravite_non_renseignee` | usagers dont `grav` est vide en argent |
| `tues_pour_100_accidents` | tués pour 100 accidents dont les usagers sont connus, NULL si aucun |

- `scripts/build_gold.py` et `make gold` (`make gold ARGS="--years 2025"` pour
  une seule année).
- Tests : 8 dans `tests/test_gold.py`, 1 de bout en bout dans
  `tests/test_gold_script.py` (CSV synthétiques, bronze, argent, or).

## Pourquoi ces choix

- **Agréger avant de joindre.** Un accident a plusieurs usagers : une jointure
  directe le compterait une fois par usager. Les usagers sont ramenés à une
  ligne par accident avant la jointure.
- **Contrôle des totaux avant écriture.** `reconcile` compare chaque table à
  l'argent : même nombre d'accidents, et usagers en or = usagers en argent
  moins ceux dont l'accident est absent. Un écart arrête la construction.
- **Montrer ce qui manque.** Un accident en quarantaine laisse ses usagers sans
  accident : ils ne sont pas dans les agrégats, mais `make gold` affiche leur
  nombre.
- **Refuser une année incomplète.** Une année présente dans une seule des deux
  tables argent est refusée, sinon elle afficherait « 0 tué ».
- **Écriture par année** avec `write_years` (jour 36) : `replaceWhere` remplace
  les années demandées et laisse les autres intactes.

## Vérification

- CI du dépôt, exécution n° 2 (commit `bced7ae`) : verte, **151 tests réussis
  dans le conteneur** en 8 min 18 s (9 nouveaux), avec le vrai Delta Lake.
- En local, Ruff sans erreur. Maven Central y est refusé, donc pas de Delta :
  les tests des calculs ont tourné sur une session Spark sans Delta.
- Quatre erreurs provoquées, toutes vues en échec : jointure sans
  préagrégation, jointure `inner` au lieu de `left`, ratio divisé par tous les
  accidents, contrôle des années incomplètes retiré.
- Mesure locale sur des tables **synthétiques** en Parquet (125 000 accidents,
  250 000 usagers, 2 cœurs) : les deux agrégats et leur contrôle en 6,0 s, puis
  2,2 s et 2,0 s dans la même session. L'écriture Delta n'est pas comprise.

## Sources (consultées le 2026-12-30)

- ONISR, « Description des bases de données annuelles » (23 octobre 2024) :
  codes de `grav`, codes de `dep`, avertissements sur les blessés hospitalisés
  et les usagers en fuite —
  <https://www.onisr.securite-routiere.gouv.fr/sites/default/files/2024-10/Description%20des%20bases%20de%20donn%C3%A9es%20annuelles.pdf>
- Delta Lake, « Table batch reads and writes » : `replaceWhere` remplace en une
  transaction les lignes du prédicat et laisse les autres —
  <https://docs.delta.io/delta-batch/>
- Docstrings de PySpark 4.3.0 installé : `count_if` et `try_divide` (depuis
  Spark 3.5.0). Versions actuelles vérifiées sur PyPI : PySpark 4.3.0,
  delta-spark 4.5.0.

## Limites

- Jamais lancé sur les vrais fichiers BAAC : aucun chiffre réel sur les
  accidents n'est publié ici.
- « Blessé hospitalisé » : l'ONISR indique que l'indicateur n'est plus labellisé
  par la statistique publique depuis 2019. Il est à lire avec prudence.
- Depuis 2021, les usagers en fuite sont inclus, avec parfois une gravité
  manquante : regarder `gravite_non_renseignee` avant de comparer 2020 et 2021.
- La source est une « base brute non corrigée des erreurs de saisies » (ONISR) :
  les totaux peuvent différer des bilans officiels, à confirmer.
- Les comptes par département ne tiennent compte ni de la population ni du
  trafic : ils ne mesurent pas un risque.
- Les deux tables sont écrites dans deux transactions : si la seconde échoue,
  la première est déjà à jour. Relancer `make gold` corrige l'écart.
- Une année retirée des deux tables argent reste en or.
- Partitionner d'aussi petites tables par année crée de petits fichiers : choix
  à réexaminer au jour 43.
