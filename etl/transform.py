import os
import pandas as pd
import json
from datetime import datetime

# Dossier des artefacts (monté sur /opt/airflow/data dans Airflow ; CWD en local)
DATA_DIR = os.getenv("DATA_DIR", ".")

def transform():
    """Charge, nettoie et enrichit les données brutes."""
    
    # 1. Charger le JSON dans un DataFrame
    print("Chargement du fichier raw_data.json...")
    
    raw_path = os.path.join(DATA_DIR, "raw_data.json")
    with open(raw_path, "r", encoding="utf-8") as f:
        data = json.load(f)
    
    df = pd.DataFrame(data)
    print(f"  {len(df)} repos chargés")

    # 2. Supprimer les doublons
    before = len(df)
    df = df.drop_duplicates(subset="full_name")
    after = len(df)
    print(f"  Doublons supprimés : {before - after}")

    # 3. Gérer les valeurs nulles
    df["description"] = df["description"].fillna("No description")
    df["language"] = df["language"].fillna("Unknown")
    df = df.dropna(subset=["stars", "forks", "created_at"])
    print(f"  Valeurs nulles gérées")

    # 4. Normaliser les langages
    df["language"] = df["language"].str.lower().str.strip()
    
    # Uniformiser les noms
    language_map = {
        "javascript": "javascript",
        "js": "javascript",
        "typescript": "typescript",
        "ts": "typescript",
        "python": "python",
        "py": "python",
        "golang": "go",
        "go": "go",
        "rust": "rust",
        "rs": "rust"
    }
    df["language"] = df["language"].map(language_map).fillna(df["language"])
    print(f"  Langages normalisés")

    # 5. Colonnes dérivées
    
    # Ratio forks/étoiles (popularité relative)
    df["fork_star_ratio"] = (df["forks"] / df["stars"]).round(4)
    
    # Âge du repo en jours
    df["created_at"] = pd.to_datetime(df["created_at"])
    today = pd.Timestamp(datetime.today().date())
    df["age_days"] = (today - df["created_at"].dt.tz_localize(None)).dt.days
    
    # Catégorie de popularité selon les étoiles
    def categorize(stars):
        if stars >= 50000:
            return "legendary"
        elif stars >= 20000:
            return "very_popular"
        elif stars >= 5000:
            return "popular"
        else:
            return "rising"
    
    df["popularity"] = df["stars"].apply(categorize)
    print(f"  Colonnes dérivées calculées")

    # 6. Réordonner les colonnes proprement
    df = df[[
        "name", "full_name", "language", "stars", "forks",
        "fork_star_ratio", "age_days", "popularity",
        "description", "created_at", "url"
    ]]

    df = df.sort_values("stars", ascending=False).reset_index(drop=True)

    # 7. Exporter en CSV
    os.makedirs(DATA_DIR, exist_ok=True)
    clean_path = os.path.join(DATA_DIR, "clean_data.csv")
    df.to_csv(clean_path, index=False, encoding="utf-8")
    print(f"\nTerminé ! {len(df)} repos propres sauvegardés dans {clean_path}")
    
    # Aperçu rapide
    print("\nAperçu des 5 premiers repos :")
    print(df[["name", "language", "stars", "popularity"]].head())
    
    return df


if __name__ == "__main__":
    transform()