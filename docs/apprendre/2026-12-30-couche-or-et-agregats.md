# Couche or, agrégats et piège de la jointure (jour 41)

## Le concept en deux phrases

La couche or contient des tables petites et prêtes à l'usage, qui répondent
chacune à une question métier (« combien d'accidents par mois ? »). On la
calcule à partir de l'argent, jamais à partir du fichier brut.

## Le mot à connaître : le grain

Le **grain** d'une table, c'est ce que représente une ligne.

| Table | Une ligne = |
|---|---|
| argent `caracteristiques` | un accident |
| argent `usagers` | une personne impliquée dans un accident |
| or `accidents_par_mois` | une année et un mois |
| or `accidents_par_departement` | une année et un département |

## Le piège : joindre avant d'agréger

Un accident avec 3 usagers, joint directement à la table des usagers, devient
3 lignes. Un simple `count` annonce alors 3 accidents au lieu d'un. En anglais,
on parle de *fan-out*. La solution tient en trois étapes :

1. ramener les usagers à **une ligne par accident** ;
2. joindre (une ligne contre une ligne, rien ne se multiplie) ;
3. agréger au grain voulu.

## Ce que fait chaque partie du code

- `users_by_accident` : étape 1. `count_if(grav == 2)` compte les tués.
- `accident_facts` : étape 2, avec une jointure à gauche (`left`) pour garder
  les accidents dont aucun usager n'est en argent.
- `aggregate` : étape 3. La même fonction sert aux deux tables, seul le grain
  change. `try_divide` rend NULL au lieu d'une erreur si on divise par zéro.
- `count_orphan_users` : une jointure `left_anti` garde les usagers dont
  l'accident n'existe pas en argent, par exemple parti en quarantaine.
- `reconcile` : compare les totaux de la table or à ceux de l'argent et refuse
  d'écrire s'ils diffèrent.
- `years_to_build` : refuse une année sans usagers. Sinon la table dirait
  « 0 tué », ce qui est faux : on ne sait pas.
- `build_gold` : lit l'argent, contrôle, puis écrit les deux tables Delta.

## Zéro ou NULL ?

Zéro veut dire « on a compté, il n'y en a pas ». NULL veut dire « on ne sait
pas ». Le ratio `tues_pour_100_accidents` vaut NULL quand aucun accident du
groupe n'a d'usager connu.

## Pourquoi c'est dans un portfolio de data engineer

Un tableau de bord faux vient souvent d'une jointure qui multiplie les lignes,
sans aucun message d'erreur. Montrer qu'on connaît le grain de ses tables et
qu'on vérifie les totaux avant de publier montre qu'on livre des chiffres
défendables.

## Question d'entretien et réponse type

**« Après une jointure, votre nombre d'accidents a doublé. Que se passe-t-il ? »**

Réponse type : « La clé de jointure n'est pas unique d'un côté : j'ai joint une
table au grain accident avec une table au grain usager. Je vérifie l'unicité de
la clé, puis j'agrège la table la plus détaillée au grain de l'autre avant de
joindre. J'ajoute un contrôle qui compare les totaux avant et après, pour que
l'erreur bloque l'écriture la prochaine fois. »

**Question piège : « Pourquoi ne pas mettre un `distinct` à la fin ? »**

Un `count(distinct num_acc)` corrige le nombre d'accidents, mais pas les sommes
des autres colonnes, qui restent multipliées. Il cache la cause au lieu de la
corriger.

## Pour aller plus loin

- Page de wiki du jour : [couche or](../wiki/2026-12-30-couche-or-premiers-agregats.md)
- Variables et codes : description ONISR, lien dans la page de wiki.
