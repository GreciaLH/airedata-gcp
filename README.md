# AireData GCP — Plataforma de datos de calidad del aire

Pipeline de datos *end-to-end* en Google Cloud Platform que ingiere datos de calidad del aire desde dos fuentes heterogéneas (un histórico en ficheros y una API en tiempo real), los procesa a escala y los deja listos para análisis en un almacén analítico, de forma automatizada, segura y con coste controlado.

Proyecto de portfolio orientado a roles de **Data Engineering en GCP**.

---

## Arquitectura

El sistema implementa **dos rutas de ingesta** que confluyen en una única tabla de BigQuery:

```
┌──────────────────────── RUTA BATCH (histórico) ────────────────────────┐
│                                                                         │
│  Ficheros CSV.gz ──▶ Cloud Storage ──▶ Dataproc/PySpark ──▶ BigQuery    │
│  (OpenAQ S3)         (data lake)       (limpieza, casting,  (raw)       │
│                                         agregación)                     │
└─────────────────────────────────────────────────────────────────────────┘

┌──────────────────────── RUTA STREAMING (tiempo real) ──────────────────┐
│                                                                         │
│  API OpenAQ ──▶ Cloud Function ──▶ Pub/Sub ──▶ Dataflow ──▶ BigQuery    │
│  (v3 /latest)   (gen2, Python)     (cola)      (template)   (raw)       │
└─────────────────────────────────────────────────────────────────────────┘

         Orquestación:  Cloud Composer (Airflow) — DAG batch
         Seguridad:     IAM con service accounts de permisos mínimos
```

Ambas fuentes escriben en la misma tabla `air_quality.measurements_raw`, distinguidas por una columna `source` (`batch` / `streaming`), lo que permite consultar histórico y tiempo real de forma unificada.

---

## Stack tecnológico

| Capa | Servicio |
|------|----------|
| Data lake | Cloud Storage |
| Procesamiento batch | Dataproc Serverless (PySpark) |
| Ingesta API | Cloud Functions (2ª gen) |
| Mensajería | Pub/Sub |
| Procesamiento streaming | Dataflow (plantilla Pub/Sub → BigQuery) |
| Almacén analítico | BigQuery (particionado y clusterizado) |
| Orquestación | Cloud Composer (Airflow) |
| Seguridad | Cloud IAM |
| Lenguajes | Python (PySpark) |

---

## Fuente de datos

[OpenAQ](https://openaq.org), plataforma abierta de datos de calidad del aire.

- **Histórico (batch):** archivo público en S3 (`openaq-data-archive`), estación 2178 (Del Norte, Albuquerque), año 2023 — 8 contaminantes, formato CSV comprimido.
- **Tiempo real (streaming):** API REST v3, endpoint `/latest`, autenticada con API key.

---

## Estructura del repositorio

```
airedata-gcp/
├── README.md
├── infra/
│   └── setup.sh                       # aprovisionamiento (APIs, bucket, dataset, IAM)
├── ingestion/
│   └── cloud_function/
│       ├── main.py                    # función de ingesta API → Pub/Sub
│       └── requirements.txt
├── processing/
│   └── transform_air_quality.py       # job PySpark (Dataproc)
├── warehouse/
│   └── ddl_tables.sql                 # tabla particionada/clusterizada
├── orchestration/
│   └── air_quality_pipeline.py        # DAG de Composer
└── docs/
    └── arquitectura.png               # diagrama
```

---

## Las dos rutas en detalle

### Ruta batch
Un job de **PySpark** ejecutado en **Dataproc Serverless** lee los ficheros comprimidos del data lake, normaliza y castea los tipos (timestamps, decimales), descarta lecturas inválidas, y escribe en BigQuery. La tabla está **particionada por fecha** y **clusterizada por estación y contaminante**, de modo que las consultas filtradas escanean solo lo necesario.

### Ruta streaming
Una **Cloud Function** (2ª gen) consulta la API de OpenAQ, transforma cada medición al esquema de la tabla y la publica en un topic de **Pub/Sub**. Un job de **Dataflow** (plantilla oficial Pub/Sub → BigQuery) consume la cola y escribe las mediciones en la misma tabla, en tiempo casi real.

---

## Decisiones de diseño

- **Dataproc Serverless en lugar de clúster:** sin ciclo de vida de infraestructura que gestionar, se paga solo por el tiempo de proceso del job. Decisión orientada a coste (FinOps).
- **Particionado + clustering en BigQuery:** particionado por `DATE(measured_at)` (el filtro más habitual) y clusterizado por `station_id` y `parameter`. Reduce coste y latencia de consulta.
- **Service accounts de permisos mínimos:** una identidad por servicio, con solo los roles necesarios (p. ej. `bigquery.dataEditor` + `bigquery.jobUser` para el job de escritura), en lugar de credenciales amplias.
- **Gestión de secretos:** la API key de OpenAQ se inyecta como variable de entorno, nunca escrita en el código ni versionada.
- **Misma tabla para batch y streaming:** unifica histórico y tiempo real, con una columna `source` para trazabilidad del origen.

---

## Problemas reales resueltos

El pipeline se construyó depurando una serie de errores de producción típicos en data engineering:

1. **Conector Spark-BigQuery duplicado:** Dataproc Serverless incluye el conector preinstalado; añadirlo de nuevo con `--jars` provoca un conflicto de clases. Solución: omitir el jar.
2. **Permisos IAM de BigQuery:** escribir datos requiere `bigquery.dataEditor`, pero *lanzar* el load job requiere además `bigquery.jobUser`. Son grants separados y ambos necesarios.
3. **Desajuste de esquema:** Spark infería `lat`/`lon` como string; BigQuery los esperaba `FLOAT64` y rechazaba la carga. Solución: casteo explícito en el job.
4. **`batch_id` de Dataproc en Composer:** la plantilla `{{ ts_nodash }}` de Airflow genera una `T` mayúscula que viola el patrón de Dataproc (solo minúsculas). Solución: filtro `{{ ts_nodash | lower }}`.
5. **Orden en Pub/Sub:** una suscripción solo recibe mensajes publicados *después* de su creación; el consumidor debe existir antes de publicar.

---

## Resultados

Pipeline verificado con datos reales en BigQuery, ambas rutas conviviendo:

| source    | filas  | desde               | hasta               |
|-----------|--------|---------------------|---------------------|
| batch     | 53 241 | 2023-01-01 08:00:00 | 2024-01-01 07:00:00 |
| streaming | 16     | 2026-06-27 10:00:00 | 2026-06-27 10:00:00 |

---

## Reproducir

Requiere una cuenta de GCP con facturación y una API key de OpenAQ.

```bash
# 1. Aprovisionamiento
bash infra/setup.sh

# 2. Carga batch (Dataproc Serverless)
gcloud storage cp processing/transform_air_quality.py gs://TU_BUCKET/code/
gcloud dataproc batches submit pyspark gs://TU_BUCKET/code/transform_air_quality.py \
  --region=europe-southwest1 --service-account=SA_DATAPROC \
  -- "gs://TU_BUCKET/historico/*.csv.gz" "air_quality.measurements_raw" "TU_BUCKET"

# 3. Ingesta streaming (función + Dataflow)
gcloud functions deploy ingest-air-quality --gen2 --runtime=python312 \
  --source=ingestion/cloud_function --entry-point=ingest --trigger-http \
  --set-env-vars="GCP_PROJECT=TU_PROYECTO,OPENAQ_KEY=TU_KEY"
```

---

## Estado y trabajo futuro

- **Batch y streaming:** completos y verificados.
- **Orquestación:** DAG implementado y desplegado en Composer (dispara el batch de Dataproc y la validación en BigQuery); validación *end-to-end* del DAG pendiente de afinar la compatibilidad del operador.
- **Mejoras previstas:** mapear el identificador de sensor de la ruta streaming a nombres legibles de contaminante (consistencia con batch), poblar el campo `unit` en streaming, y añadir un esquema explícito en la lectura de Spark para mayor robustez.

---