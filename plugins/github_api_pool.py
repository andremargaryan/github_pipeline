"""
plugins/github_api_pool.py
──────────────────────────
Crée automatiquement un Pool Airflow pour limiter les appels simultanés
à l'API GitHub (limite : 5 000 req/h par token).

Chargé au démarrage du Scheduler via le système de plugins Airflow.
"""

from __future__ import annotations

import logging

from airflow.plugins_manager import AirflowPlugin
from airflow.utils.db import provide_session
from airflow.models.pool import Pool

log = logging.getLogger(__name__)

GITHUB_API_POOL = "github_api_pool"
GITHUB_API_SLOTS = 10  # max 10 appels concurrents à l'API GitHub


@provide_session
def _create_pool(session=None) -> None:
    """Crée le pool s'il n'existe pas déjà."""
    existing = session.query(Pool).filter(Pool.pool == GITHUB_API_POOL).first()
    if not existing:
        pool = Pool(
            pool=GITHUB_API_POOL,
            slots=GITHUB_API_SLOTS,
            description="Limite les appels concurrents à l'API REST GitHub",
        )
        session.add(pool)
        session.commit()
        log.info("Pool '%s' créé avec %d slots.", GITHUB_API_POOL, GITHUB_API_SLOTS)
    else:
        log.info("Pool '%s' déjà existant (%d slots).", GITHUB_API_POOL, existing.slots)


class GithubApiPoolPlugin(AirflowPlugin):
    name = "github_api_pool_plugin"

    def on_load(self, *args, **kwargs):  # type: ignore[override]
        try:
            _create_pool()
        except Exception as exc:  # pragma: no cover
            log.warning("Impossible de créer le pool GitHub : %s", exc)
