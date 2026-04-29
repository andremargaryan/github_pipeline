import pandas as pd
import sqlite3

def load():
    """Charge le CSV propre dans une base SQLite et lance des analyses."""

    # 1. Charger le CSV propre
    print("Chargement de clean_data.csv...")
    df = pd.read_csv("clean_data.csv")
    print(f"  {len(df)} repos chargés")

    # 2. Créer la base SQLite + définir le schéma
    print("\nCréation de la base github_trends.db...")
    conn = sqlite3.connect("github_trends.db")
    cursor = conn.cursor()

    cursor.execute("""
        CREATE TABLE IF NOT EXISTS repositories (
            id              INTEGER PRIMARY KEY AUTOINCREMENT,
            name            TEXT NOT NULL,
            full_name       TEXT UNIQUE NOT NULL,
            language        TEXT,
            stars           INTEGER,
            forks           INTEGER,
            fork_star_ratio REAL,
            age_days        INTEGER,
            popularity      TEXT,
            description     TEXT,
            created_at      TEXT,
            url             TEXT
        )
    """)
    conn.commit()
    print("  Table 'repositories' créée")

    # 3. Insérer les données avec pandas
    df.to_sql(
        name="repositories",
        con=conn,
        if_exists="replace",   # remplace la table si elle existe déjà
        index=False
    )
    print(f"  {len(df)} repos insérés dans la base")

    # 4. Requêtes SQL d'analyse
    print("\n" + "="*50)
    print("ANALYSES SQL")
    print("="*50)

    # Requête 1 — Top 5 repos par langage
    print("\n TOP 5 repos par langage :")
    query1 = """
        SELECT language, name, stars
        FROM repositories
        WHERE language IN ('python', 'javascript', 'go', 'rust')
        ORDER BY language, stars DESC
        LIMIT 20
    """
    df1 = pd.read_sql_query(query1, conn)
    print(df1.to_string(index=False))

    # Requête 2 — Moyenne des étoiles et forks par langage
    print("\n Moyenne étoiles et forks par langage :")
    query2 = """
        SELECT 
            language,
            COUNT(*)                    AS nb_repos,
            ROUND(AVG(stars), 0)        AS avg_stars,
            ROUND(AVG(forks), 0)        AS avg_forks,
            ROUND(AVG(fork_star_ratio), 4) AS avg_ratio
        FROM repositories
        GROUP BY language
        ORDER BY avg_stars DESC
    """
    df2 = pd.read_sql_query(query2, conn)
    print(df2.to_string(index=False))

    # Requête 3 — Répartition des catégories de popularité
    print("\n Répartition par popularité :")
    query3 = """
        SELECT 
            popularity,
            COUNT(*)                        AS nb_repos,
            ROUND(AVG(stars), 0)            AS avg_stars,
            ROUND(100.0 * COUNT(*) / 
                (SELECT COUNT(*) FROM repositories), 1) AS pourcentage
        FROM repositories
        GROUP BY popularity
        ORDER BY avg_stars DESC
    """
    df3 = pd.read_sql_query(query3, conn)
    print(df3.to_string(index=False))

    # 5. Fermer la connexion
    conn.close()
    print("\nBase de données fermée.")
    print("Phase 4 terminée ! Fichier généré : github_trends.db")

    return df1, df2, df3


if __name__ == "__main__":
    load()