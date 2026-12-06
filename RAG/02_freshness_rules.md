# Règles de fraîcheur des données (document synthétique)

| Âge du snapshot | Statut |
|---|---|
| Moins de 6 heures | Frais |
| 6 à 24 heures | Acceptable, aucune action requise |
| Plus de 24 heures | **Obsolète (stale)** : à signaler comme cause probable d'écart |

## Règles
1. Un snapshot est jugé obsolète uniquement s'il dépasse 24 heures par rapport à l'heure d'exécution du pipeline.
2. Un statut SUCCESS_WITH_WARNINGS mentionnant une table non rafraîchie renforce l'hypothèse d'obsolescence.
3. Si un snapshot est obsolète, les différences de features qui en découlent (par exemple sales_7d) sont des **symptômes**. La cause racine est l'obsolescence, pas la feature.
