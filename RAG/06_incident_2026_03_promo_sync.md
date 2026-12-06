# Incident passé : promotion non synchronisée (mars 2026, document synthétique)

**Symptôme** : écart de 300 unités sur plusieurs produits, Real-Time supérieur au Batch.
**Cause racine** : le calendrier des promotions était lu en temps réel par le pipeline Real-Time, mais seulement mis à jour une fois par jour pour le Batch.
**Preuve** : feature promotion = 0 en Batch et 1 en Real-Time pour les produits concernés.
**Résolution** : synchronisation du calendrier de promotions vers le snapshot Batch toutes les heures.
**Recommandation type** : vérifier la logique de synchronisation de la feature promotion entre les deux pipelines.
