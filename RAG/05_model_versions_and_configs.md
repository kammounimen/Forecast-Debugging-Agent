# Versions de modèles et configurations (document synthétique)

## Paramètres attendus identiques entre Batch et Real-Time
- model_version
- feature_set_version (FS1 ou FS2)
- preprocessing (standardization ou normalization)
- forecast_horizon_days (7 par défaut)

## Impact connu
- **forecast_horizon_days** : un horizon de 14 jours au lieu de 7 augmente typiquement la prévision de 30 à 50 %.
- **model_version V3 vs V2** : V3 prévoit en moyenne 15 à 25 % de plus, car il intègre la saisonnalité de fin d'année.
- **feature_set FS2 vs FS1** : FS2 ajoute des variables de promotion.
- **preprocessing** : normalization et standardization donnent des échelles différentes, ce qui décale les prévisions de manière imprévisible si les deux pipelines ne sont pas alignés.
