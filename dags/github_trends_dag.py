"""
DAG : GitHub Trends ETL Pipeline
Reproduit la logique de main.py avec les bonnes pratiques Airflow.

Les modules ETL (extract/transform/load/visualize) sont montés depuis ./etl
sur /opt/airflow/github_pipeline, ajouté au PYTHONPATH dans docker-compose.yml.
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

    Couvre tout le pipeline (extract → … → visualize), contrairement à une tâche
    aval qui ne verrait que l'échec de sa dépendance directe.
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
    Appelle extract() depuis le module monté (PYTHONPATH).
    Pousse un résumé dans XCom pour les tâches suivantes.
    """
    from extract import extract

    since = kwargs["data_interval_start"].strftime("%Y-%m-%d")
    log.info("=== PHASE 1 — EXTRACT === (repos actifs depuis %s)", since)
    try:
        result = extract(since=since)
        log.info("Extraction terminée avec succès.")
        # Retourner un résumé léger (stocké dans XCom). On évite de pousser
        # tout le dataset : seulement le nombre de repos récupérés.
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
    extract_meta = ti.xcom_pull(task_ids="extract")
    log.info("Métadonnées reçues de l'extraction : %s", extract_meta)

    try:
        result = transform()
        log.info("Transformation terminée avec succès.")
        return {"status": "ok", "phase": "transform", "repos": len(result)}
    except Exception as exc:
        log.error("Échec de la transformation : %s", exc)
        raise


def run_load(**kwargs) -> dict:
    """
    PHASE 3 — Chargement des données dans la base SQLite.
    Lit clean_data.csv, écrit dans github_trends.db.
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


def run_visualize(**kwargs) -> dict:
    """PHASE 4 — Génération des 3 graphiques matplotlib."""
    from visualize import visualize  # via PYTHONPATH=/opt/airflow/github_pipeline

    log.info("=== PHASE 4 — VISUALIZE ===")
    try:
        visualize()
        log.info("Graphiques générés dans output/")
        return {"status": "ok", "phase": "visualize"}
    except Exception as exc:
        log.error("Échec de la visualisation : %s", exc)
        raise


def run_notify(**kwargs) -> None:
    """
    PHASE FINALE — Notification de fin de pipeline.
    Agrège les résultats XCom et logue un résumé.
    Vous pouvez brancher ici Slack, email, webhook…
    """
    ti = kwargs["ti"]
    phases = ["extract", "transform", "load", "visualize"]
    results = {p: ti.xcom_pull(task_ids=p) for p in phases}

    log.info("=" * 50)
    log.info("   PIPELINE TERMINÉ")
    log.info("=" * 50)
    for phase, meta in results.items():
        log.info("  %-12s → %s", phase.upper(), meta)
    log.info("Fichiers générés (dans DATA_DIR / OUTPUT_DIR) :")
    log.info("  raw_data.json, clean_data.csv, github_trends.db")
    log.info("  output/bar_chart.png, scatter_plot.png, pie_chart.png")


# Définition du DAG
with DAG(
    dag_id="github_trends_etl",
    description="Pipeline ETL GitHub Trends — Extract / Transform / Load / Visualize",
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

    # 4. VISUALIZE
    visualize_task = PythonOperator(
        task_id="visualize",
        python_callable=run_visualize,
    )

    # 5. NOTIFY (succès — l'échec est géré par on_failure_callback)
    notify_task = PythonOperator(
        task_id="notify_success",
        python_callable=run_notify,
    )

    # Dépendances
    extract_task >> transform_task >> load_task >> visualize_task >> notify_task
