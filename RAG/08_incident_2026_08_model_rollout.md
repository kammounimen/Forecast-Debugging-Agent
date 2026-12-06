# Incident passé : déploiement partiel du modèle V3 (août 2026, document synthétique)

**Symptôme** : écart de 20 % entre Batch et Real-Time, sans différence de features ni de snapshot.
**Cause racine** : le modèle V3 avait été déployé sur le service Real-Time mais pas encore sur le pipeline Batch, resté en V2.
**Preuve** : model_version = V2 en Batch et V3 en Real-Time dans model_configs.
**Résolution** : déploiement de V3 sur le Batch.
**Recommandation type** : aligner les versions de modèle entre les deux pipelines avant tout nouveau déploiement.
