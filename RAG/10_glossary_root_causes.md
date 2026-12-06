# Glossaire des causes racines (document synthétique)

- **DATA_MISMATCH** : les deux systèmes ont lu des données sources différentes (ex. versions de données différentes) sans que le snapshot soit obsolète.
- **FEATURE_MISMATCH** : une ou plusieurs features diffèrent à l'entrée du modèle (promotion, price...) pour des raisons de logique de calcul ou de synchronisation.
- **CONFIG_MISMATCH** : les paramètres du modèle diffèrent (horizon, feature set, preprocessing).
- **MODEL_VERSION_MISMATCH** : les versions du modèle diffèrent.
- **STALE_DATA** : un des snapshots dépasse le seuil de fraîcheur (24 h).
- **NO_ISSUE** : l'écart est dans la tolérance et aucune différence d'entrée n'est détectée.
