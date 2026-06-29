import os
import pandas as pd
from datetime import datetime
from sqlalchemy import create_engine, inspect, text

# Dossier des artefacts (CSV intermédiaire) ; en local, défaut = CWD
DATA_DIR = os.getenv("DATA_DIR", ".")

# Entrepôt : PostgreSQL en prod (via WAREHOUSE_URI), SQLite en repli local
WAREHOUSE_URI = os.getenv(
    "WAREHOUSE_URI",
    "sqlite:///" + os.path.join(DATA_DIR, "github_trends.db"),
)


def load(snapshot_date=None):
    """Charge le CSV propre dans l'entrepôt (mode historique) et lance des analyses.

    Écrit dans PostgreSQL en production (WAREHOUSE_URI) ou SQLite en local.
    Chaque exécution AJOUTE un snapshot daté (`snapshot_date`) — insertion
    idempotente : on purge la même date avant de réinsérer.
    `snapshot_date` (YYYY-MM-DD) est fourni par Airflow (ds) ; à défaut : aujourd'hui.
    """
    if snapshot_date is None:
        snapshot_date = datetime.utcnow().strftime("%Y-%m-%d")

    # 1. Charger le CSV propre
    print("Chargement de clean_data.csv...")
    clean_path = os.path.join(DATA_DIR, "clean_data.csv")
    df = pd.read_csv(clean_path)
    df["snapshot_date"] = snapshot_date
    print(f"  {len(df)} repos chargés (snapshot {snapshot_date})")

    # 2. Connexion à l'entrepôt
    engine = create_engine(WAREHOUSE_URI)
    print(f"\nÉcriture dans l'entrepôt ({engine.url.drivername})...")

    # 3. Insertion idempotente du snapshot
    if inspect(engine).has_table("repositories"):
        with engine.begin() as conn:
            conn.execute(
                text("DELETE FROM repositories WHERE snapshot_date = :d"),
                {"d": snapshot_date},
            )
    df.to_sql("repositories", engine, if_exists="append", index=False)
    print(f"  {len(df)} repos ajoutés pour le snapshot {snapshot_date}")

    # 4. Analyses (SQL compatible SQLite et PostgreSQL)
    print("\n" + "=" * 50)
    print(f"ANALYSES — snapshot {snapshot_date}")
    print("=" * 50)

    print("\n TOP repos par langage :")
    q1 = text("""
        SELECT language, name, stars
        FROM repositories
        WHERE snapshot_date = :d
          AND language IN ('python', 'javascript', 'go', 'rust')
        ORDER BY language, stars DESC
        LIMIT 20
    """)
    df1 = pd.read_sql(q1, engine, params={"d": snapshot_date})
    print(df1.to_string(index=False))

    print("\n Moyenne étoiles et forks par langage :")
    q2 = text("""
        SELECT language,
               COUNT(*)          AS nb_repos,
               ROUND(AVG(stars)) AS avg_stars,
               ROUND(AVG(forks)) AS avg_forks
        FROM repositories
        WHERE snapshot_date = :d
        GROUP BY language
        ORDER BY avg_stars DESC
    """)
    df2 = pd.read_sql(q2, engine, params={"d": snapshot_date})
    print(df2.to_string(index=False))

    print("\n Top progressions d'étoiles (semaine sur semaine) :")
    q3 = text("""
        WITH deltas AS (
            SELECT full_name, language, snapshot_date, stars,
                   stars - LAG(stars) OVER (
                       PARTITION BY full_name ORDER BY snapshot_date
                   ) AS stars_gained
            FROM repositories
        )
        SELECT full_name, language, stars, stars_gained
        FROM deltas
        WHERE snapshot_date = :d AND stars_gained IS NOT NULL
        ORDER BY stars_gained DESC
        LIMIT 15
    """)
    df3 = pd.read_sql(q3, engine, params={"d": snapshot_date})
    if df3.empty:
        print("  (pas encore d'historique : la tendance apparaîtra dès le 2e run)")
    else:
        print(df3.to_string(index=False))

    engine.dispose()
    print(f"\nSnapshot {snapshot_date} chargé dans l'entrepôt.")
    return df1, df2, df3


if __name__ == "__main__":
    load()
