import requests
import json
import os
import time
from dotenv import load_dotenv

# Charger le token depuis .env
load_dotenv()
TOKEN = os.getenv("GITHUB_TOKEN")

HEADERS = {
    "Authorization": f"token {TOKEN}",
    "Accept": "application/vnd.github.v3+json"
}

LANGUAGES = ["Python", "JavaScript", "Go", "Rust"]

def fetch_repos(language, max_pages=3):
    """Récupère les repos les plus étoilés pour un langage donné."""
    repos = []
    
    for page in range(1, max_pages + 1):
        url = "https://api.github.com/search/repositories"
        params = {
            "q": f"stars:>1000 language:{language}",
            "sort": "stars",
            "order": "desc",
            "per_page": 30,
            "page": page
        }
        
        print(f"  Fetching {language} — page {page}...")
        
        response = requests.get(url, headers=HEADERS, params=params)
        
        # Gestion des erreurs HTTP
        if response.status_code == 403:
            print("Rate limit atteint, pause de 60 secondes...")
            time.sleep(60)
            response = requests.get(url, headers=HEADERS, params=params)
        
        if response.status_code != 200:
            print(f"Erreur {response.status_code} pour {language} page {page}")
            break
        
        data = response.json()
        items = data.get("items", [])
        
        if not items:
            print(f"  Plus de résultats pour {language}")
            break
        
        # Filtrer uniquement les champs utiles
        for repo in items:
            repos.append({
                "name": repo["name"],
                "full_name": repo["full_name"],
                "language": repo["language"],
                "stars": repo["stargazers_count"],
                "forks": repo["forks_count"],
                "description": repo["description"],
                "created_at": repo["created_at"],
                "url": repo["html_url"]
            })
        
        # Pause pour respecter le rate limit GitHub (10 req/sec)
        time.sleep(1)
    
    return repos


def extract():
    """Fonction principale : extrait tous les repos et sauvegarde en JSON."""
    all_repos = []
    
    for language in LANGUAGES:
        print(f"\nExtraction : {language}")
        repos = fetch_repos(language)
        all_repos.extend(repos)
        print(f"  {len(repos)} repos récupérés")
    
    # Sauvegarder en JSON brut
    with open("raw_data.json", "w", encoding="utf-8") as f:
        json.dump(all_repos, f, indent=2, ensure_ascii=False)
    
    print(f"\nTerminé ! {len(all_repos)} repos sauvegardés dans raw_data.json")
    return all_repos


if __name__ == "__main__":
    extract()