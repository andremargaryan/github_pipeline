# Image Airflow custom : base officielle + dépendances applicatives de l'ETL.
# Construite automatiquement par docker compose (build: .).
FROM apache/airflow:2.9.2-python3.11

# Les libs ETL ne sont pas dans l'image de base ; on les fige dans l'image
# (plus rapide et reproductible qu'un _PIP_ADDITIONAL_REQUIREMENTS au runtime).
COPY requirements-etl.txt /tmp/requirements-etl.txt
RUN pip install --no-cache-dir -r /tmp/requirements-etl.txt
