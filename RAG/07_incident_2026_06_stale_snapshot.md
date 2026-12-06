# Incident passé : snapshot Batch obsolète (juin 2026, document synthétique)

**Symptôme** : prévisions Batch inférieures de 25 % au Real-Time pour 40 produits.
**Cause racine** : la table sales_daily n'avait pas été rafraîchie pendant 2 jours, le Batch a donc utilisé un snapshot de 48 h.
**Preuve** : data_snapshot_timestamp du Batch antérieur de 48 h à celui du Real-Time, avec le warning "Upstream table sales_daily not refreshed". Les valeurs de sales_7d différaient comme conséquence.
**Résolution** : relance du job d'ingestion, puis relance du Batch.
**Recommandation type** : relancer l'ingestion en amont, puis le Batch, et ajouter une alerte sur l'âge des snapshots.
