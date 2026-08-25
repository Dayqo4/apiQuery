/// Objectifs ///

Model de base pour : 

API --> data lake (Stockage brut) --> BigQuery (analyse)

# installation et authentification 

.env est une clée d'appel aux serveurs GCP 

- ingestion de data 
- inserted_at (horodater chaque ingestion date:heure)
- row_hash (empreinte numérique unique des données métier, a calculer avant inserted at) 
- enrichir ligne 
- get existing hashes ()
- get recent hashes ()
get last inserted at (uniquement nouvelle donénes)