"""Cloud Function: llama a la API de OpenAQ (latest) y publica cada
medición en Pub/Sub, ya con el esquema de la tabla de BigQuery."""
import json
import os
import requests
from google.cloud import pubsub_v1

PROJECT_ID = os.environ["GCP_PROJECT"]
TOPIC = os.environ.get("TOPIC", "air-quality-raw")
OPENAQ_KEY = os.environ["OPENAQ_KEY"]

publisher = pubsub_v1.PublisherClient()
topic_path = publisher.topic_path(PROJECT_ID, TOPIC)


def ingest(request):
    # locations_id 2178 es la estación que ya usamos en batch; puedes cambiarla
    url = "https://api.openaq.org/v3/locations/2178/latest"
    resp = requests.get(
        url, headers={"X-API-Key": OPENAQ_KEY}, timeout=30
    )
    resp.raise_for_status()
    results = resp.json().get("results", [])

    publicadas = 0
    for r in results:
        registro = {
            "station_id": str(r.get("locationsId", "2178")),
            "station_name": "Del Norte-2178",
            "parameter": str(r.get("sensorsId", "")),
            "value": float(r.get("value")) if r.get("value") is not None else None,
            "unit": None,
            "measured_at": (r.get("datetime") or {}).get("utc"),
            "lat": (r.get("coordinates") or {}).get("latitude"),
            "lon": (r.get("coordinates") or {}).get("longitude"),
            "source": "streaming",
        }
        publisher.publish(topic_path, json.dumps(registro).encode("utf-8"))
        publicadas += 1

    return f"Publicadas {publicadas} mediciones", 200