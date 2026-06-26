import os
import pandas as pd
import sqlite3
from datetime import datetime

# Dossier des artefacts (monté sur /opt/airflow/data dans Airflow ; CWD en local)
DATA_DIR = os.getenv("DATA_DIR", ".")

def load(snapshot_date=None):
    """Charge le CSV propre dans SQLite (mode historique) et lance des analyses.

    Chaque exécution AJOUTE un snapshot daté (`snapshot_date`) au lieu d'écraser,
    ce qui permet d'analyser l'évolution semaine après semaine.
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

    # 2. Créer la base SQLite + définir le schéma
    print("\nCréation de la base github_trends.db...")
    os.makedirs(DATA_DIR, exist_ok=True)
    db_path = os.path.join(DATA_DIR, "github_trends.db")
    conn = sqlite3.connect(db_path)
    cursor = conn.cursor()

    cursor.execute("""
        CREATE TABLE IF NOT EXISTS repositories (
            id              INTEGER PRIMARY KEY AUTOINCREMENT,
            name            TEXT NOT NULL,
            full_name       TEXT NOT NULL,
            language        TEXT,
            stars           INTEGER,
            forks           INTEGER,
            fork_star_ratio REAL,
            age_days        INTEGER,
            popularity      TEXT,
            description     TEXT,
            created_at      TEXT,
            url             TEXT,
            snapshot_date   TEXT NOT NULL,
            UNIQUE(full_name, snapshot_date)
        )
    """)
    conn.commit()
    print("  Table 'repositories' prête (mode historique)")

    # 3. Insérer le snapshot (idempotent : on purge la même date avant d'ajouter)
    cursor.execute("DELETE FROM repositories WHERE snapshot_date = ?", (snapshot_date,))
    conn.commit()
    df.to_sql(
        name="repositories",
        con=conn,
        if_exists="append",    # accumule les snapshots au lieu d'écraser
        index=False
    )
    print(f"  {len(df)} repos ajoutés pour le snapshot {snapshot_date}")

    # 4. Requêtes SQL d'analyse (sur le snapshot courant + tendance historique)
    print("\n" + "="*50)
    print(f"ANALYSES SQL — snapshot {snapshot_date}")
    print("="*50)

    # Requête 1 — Top repos par langage (snapshot courant)
    print("\n TOP repos par langage :")
    query1 = """
        SELECT language, name, stars
        FROM repositories
        WHERE snapshot_date = ?
          AND language IN ('python', 'javascript', 'go', 'rust')
        ORDER BY language, stars DESC
        LIMIT 20
    """
    df1 = pd.read_sql_query(query1, conn, params=(snapshot_date,))
    print(df1.to_string(index=False))

    # Requête 2 — Moyenne des étoiles et forks par langage (snapshot courant)
    print("\n Moyenne étoiles et forks par langage :")
    query2 = """
        SELECT
            language,
            COUNT(*)                       AS nb_repos,
            ROUND(AVG(stars), 0)           AS avg_stars,
            ROUND(AVG(forks), 0)           AS avg_forks,
            ROUND(AVG(fork_star_ratio), 4) AS avg_ratio
        FROM repositories
        WHERE snapshot_date = ?
        GROUP BY language
        ORDER BY avg_stars DESC
    """
    df2 = pd.read_sql_query(query2, conn, params=(snapshot_date,))
    print(df2.to_string(index=False))

    # Requête 3 — TENDANCE : repos ayant gagné le plus d'étoiles vs snapshot précédent
    print("\n Top progressions d'étoiles (semaine sur semaine) :")
    query3 = """
        WITH deltas AS (
            SELECT
                full_name,
                language,
                snapshot_date,
                stars,
                stars - LAG(stars) OVER (
                    PARTITION BY full_name ORDER BY snapshot_date
                ) AS stars_gained
            FROM repositories
        )
        SELECT full_name, language, stars, stars_gained
        FROM deltas
        WHERE snapshot_date = ?
          AND stars_gained IS NOT NULL
        ORDER BY stars_gained DESC
        LIMIT 15
    """
    df3 = pd.read_sql_query(query3, conn, params=(snapshot_date,))
    if df3.empty:
        print("  (pas encore d'historique : la tendance apparaîtra dès le 2e run)")
    else:
        print(df3.to_string(index=False))

    # 5. Fermer la connexion
    conn.close()
    print("\nBase de données fermée.")
    print(f"Phase terminée ! Snapshot {snapshot_date} ajouté à github_trends.db")

    return df1, df2, df3


if __name__ == "__main__":
    load()