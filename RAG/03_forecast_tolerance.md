# Tolérance d'écart entre Batch et Real-Time (document synthétique)

- Un écart relatif inférieur ou égal à **5 %** entre Batch et Real-Time est considéré comme normal.
- Il s'explique par les mises à jour horaires de données et ne nécessite aucune investigation.
- Au-delà de 5 %, une investigation est requise.
- Si aucune différence d'entrée (features, configuration, version, snapshot) n'est détectée et que l'écart est sous 5 %, la conclusion correcte est : **aucun problème (NO_ISSUE)**.

Écart relatif = (Real-Time - Batch) / Batch.
