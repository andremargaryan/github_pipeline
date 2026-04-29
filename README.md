# GitHub Trends Pipeline

Pipeline ETL complet qui extrait, transforme, charge et visualise
les données des repos GitHub les plus populaires via l'API GitHub.

---

## Schema du pipeline

extract.py → raw_data.json
          → transform.py → clean_data.csv
                        → load.py → github_trends.db
                                 → visualize.py → output/


## Installation

# Cloner le projet
git clone https://github.com/ton-username/github_pipeline.git
cd github_pipeline

# Créer l'environnement virtuel
python3 -m venv venv
source venv/bin/activate

# Installer les dépendances
pip install requests pandas matplotlib python-dotenv

# Configurer le token GitHub
cp .env.example .env
# Editer .env et ajouter ton token


## Lancer le pipeline

python3 main.py


## Fichiers générés

| Fichier               | Description                        |
|-----------------------|------------------------------------|
| raw_data.json         | Données brutes extraites de l'API  |
| clean_data.csv        | Données nettoyées et enrichies     |
| github_trends.db      | Base de données SQLite             |
| output/bar_chart.png  | Moyenne des étoiles par langage    |
| output/scatter_plot.png | Étoiles vs Forks par langage     |
| output/pie_chart.png  | Répartition par popularité         |


## Structure du projet

github_pipeline/
├── extract.py        # Appel API GitHub
├── transform.py      # Nettoyage avec pandas
├── load.py           # Stockage SQLite + requêtes SQL
├── visualize.py      # Graphiques matplotlib
├── main.py           # Orchestration du pipeline
├── .env              # Token GitHub (non commité)
├── .env.example      # Template du .env
└── output/           # Graphiques générés


## Technologies

- Python 3
- requests — appels API
- pandas — transformation des données
- sqlite3 — base de données locale
- matplotlib — visualisations