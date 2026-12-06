# Définition des features (document synthétique)

| Feature | Définition | Source |
|---|---|---|
| sales_7d | Somme des ventes unitaires des 7 derniers jours | Table sales_daily |
| promotion | 1 si le produit est en promotion le jour prévu, 0 sinon | Calendrier promotions |
| price | Prix de vente unitaire en vigueur | Table price_list |
| stock_level | Niveau de stock au moment du snapshot | Table inventory |

## Sensibilité
- **promotion** : forte influence sur la demande (une promotion peut augmenter la prévision de 20 à 40 %).
- **price** : un prix plus élevé réduit généralement la demande prévue.
- **sales_7d** : influence modérée, fortement liée à la fraîcheur du snapshot.
- **stock_level** : influence faible.
