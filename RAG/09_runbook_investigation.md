# Runbook d'investigation d'un écart Batch / Real-Time (document synthétique)

1. Calculer l'écart absolu et relatif. S'il est inférieur ou égal à 5 %, vérifier les entrées et conclure NO_ISSUE si rien ne diffère.
2. Comparer les snapshots. Appliquer les règles de fraîcheur (seuil de 24 h).
3. Comparer les features. Distinguer cause et symptôme : une différence de feature peut venir d'un snapshot obsolète.
4. Comparer les configurations : version du modèle, feature set, preprocessing, horizon.
5. Consulter les logs : statut, warnings, versions de code et de données.
6. S'il existe plusieurs différences, identifier la cause principale (celle qui explique le plus l'écart) et lister les causes secondaires.
7. Rédiger le rapport : cause racine, preuves, confiance, recommandation. Ne jamais affirmer ce qui n'a pas été vérifié.
