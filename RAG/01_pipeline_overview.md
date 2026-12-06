# Vue d'ensemble des pipelines de prévision (document synthétique)

## Pipeline Batch
- Exécution quotidienne à 03:00.
- Utilise un snapshot de données figé à 01:00 le même jour.
- Durée typique : environ 30 minutes pour tous les produits.
- Produit les prévisions pour le lendemain (J+1), horizon par défaut de 7 jours.

## Pipeline Real-Time
- Exécution à la demande, déclenchée à chaque nouvel événement de vente.
- Lit le snapshot le plus récent disponible, mis à jour toutes les heures.
- Durée typique : moins de 15 secondes par produit.

## Conséquence
Un décalage de snapshot de 1 à 6 heures entre les deux pipelines est **normal** et attendu. Il ne constitue pas à lui seul une anomalie.
