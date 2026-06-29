"""
DAG : GitHub Trends ETL Pipeline
Orchestre l'extraction hebdomadaire des repos GitHub tendance et le chargement
de snapshots datés dans l'entrepôt PostgreSQL (lu ensuite par Metabase).

Les modules ETL (extract/transform/load) sont montés depuis ./etl sur
/opt/airflow/github_pipeline, ajouté au PYTHONPATH dans docker-compose.yml.
La visualisation est assurée par Metabase, pas par le pipeline.
"""

from __future__ import annotations

import logging
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

# Logger
log = logging.getLogger(__name__)


def notify_failure(context) -> None:
    """on_failure_callback — déclenché pour CHAQUE tâche qui échoue définitivement.

    Couvre tout le pipeline (extract → transform → load), contrairement à une
    tâche aval qui ne verrait que l'échec de sa dépendance directe.
    Branchez ici Slack, PagerDuty, email…
    """
    ti = context["task_instance"]
    log.error(
        "ÉCHEC pipeline — tâche '%s' (run %s). Logs : %s",
        ti.task_id,
        context.get("run_id"),
        getattr(ti, "log_url", "n/a"),
    )


# Arguments par défaut appliqués à toutes les tâches
DEFAULT_ARGS = {
    "owner": "data-team",
    "depends_on_past": False,                      # chaque run est indépendant
    "email": ["alerts@yourcompany.com"],
    "email_on_failure": True,
    "email_on_retry": False,
    "retries": 3,                                  # 3 tentatives en cas d'échec
    "retry_delay": timedelta(minutes=5),           # attente entre les tentatives
    "retry_exponential_backoff": True,             # backoff exponentiel
    "execution_timeout": timedelta(minutes=30),    # timeout par tâche
    "on_failure_callback": notify_failure,         # alerte sur n'importe quelle tâche
}


def run_extract(**kwargs) -> dict:
    """
    PHASE 1 — Extraction des données depuis l'API GitHub REST.
    Fenêtre temporelle fournie par Airflow (data_interval_start) pour la repro.
    """
    from extract import extract

    since = kwargs["data_interval_start"].strftime("%Y-%m-%d")
    log.info("=== PHASE 1 — EXTRACT === (repos actifs depuis %s)", since)
    try:
        result = extract(since=since)
        log.info("Extraction terminée avec succès.")
        return {"status": "ok", "phase": "extract", "repos": len(result)}
    except Exception as exc:
        log.error("Échec de l'extraction : %s", exc)
        raise  # Airflow capte l'exception et déclenche les retries


def run_transform(**kwargs) -> dict:
    """
    PHASE 2 — Nettoyage et transformation des données brutes.
    Lit raw_data.json, produit clean_data.csv.
    """
    from transform import transform

    log.info("=== PHASE 2 — TRANSFORM ===")
    ti = kwargs["ti"]
    log.info("Métadonnées reçues de l'extraction : %s", ti.xcom_pull(task_ids="extract"))

    try:
        result = transform()
        log.info("Transformation terminée avec succès.")
        return {"status": "ok", "phase": "transform", "repos": len(result)}
    except Exception as exc:
        log.error("Échec de la transformation : %s", exc)
        raise


def run_load(**kwargs) -> dict:
    """
    PHASE 3 — Chargement d'un snapshot daté dans l'entrepôt PostgreSQL.
    Lit clean_data.csv, ajoute les lignes dans la table 'repositories'.
    """
    from load import load

    snapshot_date = kwargs["ds"]
    log.info("=== PHASE 3 — LOAD === (snapshot %s)", snapshot_date)
    try:
        load(snapshot_date=snapshot_date)
        log.info("Chargement terminé avec succès.")
        return {"status": "ok", "phase": "load", "snapshot": snapshot_date}
    except Exception as exc:
        log.error("Échec du chargement : %s", exc)
        raise


def run_notify(**kwargs) -> None:
    """
    PHASE FINALE — Notification de fin de pipeline.
    Agrège les résultats XCom et logue un résumé.
    """
    ti = kwargs["ti"]
    phases = ["extract", "transform", "load"]
    results = {p: ti.xcom_pull(task_ids=p) for p in phases}

    log.info("=" * 50)
    log.info("   PIPELINE TERMINÉ")
    log.info("=" * 50)
    for phase, meta in results.items():
        log.info("  %-12s → %s", phase.upper(), meta)
    log.info("Snapshot chargé dans l'entrepôt PostgreSQL — dashboards Metabase à jour.")


# Définition du DAG
with DAG(
    dag_id="github_trends_etl",
    description="Pipeline ETL GitHub Trends — Extract / Transform / Load vers PostgreSQL",
    default_args=DEFAULT_ARGS,
    # Lancement hebdomadaire le lundi à 02h00 UTC
    schedule="0 2 * * 1",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["etl", "github", "trends"],
) as dag:

    # 1. EXTRACT
    extract_task = PythonOperator(
        task_id="extract",
        python_callable=run_extract,
        pool="github_api_pool",  # limite la concurrence API (plugin)
    )

    # 2. TRANSFORM
    transform_task = PythonOperator(
        task_id="transform",
        python_callable=run_transform,
    )

    # 3. LOAD
    load_task = PythonOperator(
        task_id="load",
        python_callable=run_load,
    )

    # 4. NOTIFY (succès — l'échec est géré par on_failure_callback)
    notify_task = PythonOperator(
        task_id="notify_success",
        python_callable=run_notify,
    )

    # Dépendances
    extract_task >> transform_task >> load_task >> notify_task
