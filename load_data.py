import os
import requests
import hashlib
import json
from pathlib import Path
from datetime import datetime, timezone
from google.cloud import bigquery
from dotenv import load_dotenv

BASE_DIR = Path(__file__).resolve().parent
load_dotenv(BASE_DIR / ".env")

credentials_path = os.getenv("GOOGLE_APPLICATION_CREDENTIALS")
if credentials_path:
    credentials_file = Path(credentials_path)
    if not credentials_file.is_absolute():
        credentials_file = (BASE_DIR / credentials_file).resolve()
    if not credentials_file.exists():
        raise FileNotFoundError(
            f"Le fichier de credentials GCP est introuvable: {credentials_file}. "
            "Vérifie le chemin dans le fichier .env."
        )
    os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = str(credentials_file)

client = bigquery.Client()
TABLE_ID = "data-quest-joran.raw_data.raw_users"

def calculer_hash(row: dict) -> str:
    row_str = json.dumps(row, sort_keys=True, ensure_ascii=False)
    return hashlib.sha256(row_str.encode()).hexdigest()

def enrichir_lignes(data: list) -> list:
    now = datetime.now(timezone.utc).isoformat()
    enriched = []
    for row in data:
        row_copy = dict(row)
        row_copy["row_hash"] = calculer_hash(row)
        row_copy["inserted_at"] = now
        enriched.append(row_copy)
    return enriched

def get_existing_hashes(table_id: str) -> set:
    try:
        query = f"SELECT DISTINCT row_hash FROM `{table_id}`"
        return {row.row_hash for row in client.query(query).result()}
    except Exception:
        return set()

def get_last_inserted_at(table_id: str):
    """Return the last `inserted_at` value from the BigQuery table.

    Returns a `datetime` when parsing succeeds, the raw value when parsing
    fails, or `None` if no rows are present or an error occurs.
    """
    try:
        query = f"SELECT MAX(inserted_at) as last FROM `{table_id}`"
        result = client.query(query).result()
        row = next(iter(result), None)
        if row and getattr(row, "last", None):
            last_val = row.last
            try:
                return datetime.fromisoformat(last_val)
            except Exception:
                return last_val
        return None
    except Exception:
        return None

def ingest_data():
    url = "https://jsonplaceholder.typicode.com/users"
    response = requests.get(url)
    response.raise_for_status()
    data = response.json()

    if not isinstance(data, list):
        raise ValueError(f"L'API n'a retourné une liste de données valide: {type(data).__name__}")

    if not data:
        print("Aucune donnée reçue depuis l'API.")
        return

    enriched = enrichir_lignes(data)

    existing = get_existing_hashes(TABLE_ID)
    nouvelles = [row for row in enriched if row["row_hash"] not in existing]

    last = get_last_inserted_at(TABLE_ID)
    if last:
        print(f"Dernière insertion: {last}")

    if not nouvelles:
        print("Aucune nouvelle ligne : tout est déjà en base.")
        return

    job_config = bigquery.LoadJobConfig(
        source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
        autodetect=True,
    )
    client.load_table_from_json(nouvelles, TABLE_ID, job_config=job_config).result()
    print(f"{len(nouvelles)} nouvelles lignes insérées.")


if __name__ == "__main__":
    ingest_data()