# GitHub Trends Pipeline

Pipeline de données **hebdomadaire** qui suit les dépôts GitHub les plus actifs
par langage. Orchestré avec **Apache Airflow**, stocké dans **PostgreSQL** et
visualisé dans **Metabase**. Chaque semaine, un *snapshot* daté est ajouté à
l'entrepôt, ce qui permet d'analyser les **tendances** dans le temps (progression
d'étoiles, momentum par langage) plutôt qu'une simple photo figée.

---

## Architecture

```
GitHub API  ──►  Airflow (DAG)  ──►  PostgreSQL « warehouse »  ──►  Metabase
                 extract/transform/load     snapshot hebdomadaire      dashboards
```

| Composant              | Rôle                              | URL locale                          |
|------------------------|-----------------------------------|-------------------------------------|
| Airflow (CeleryExecutor) | Orchestration                   | http://localhost:8080 (admin/admin) |
| PostgreSQL `warehouse` | Entrepôt analytique (snapshots)   | localhost:5433                      |
| Metabase               | Dashboards BI                     | http://localhost:3000               |

## Stack

- **Apache Airflow 2.9** — orchestration (Postgres + Redis + Celery)
- **PostgreSQL 15** — entrepôt analytique
- **Metabase** — visualisation / dashboards
- **Python** — requests, PyGithub, pandas, SQLAlchemy
- **Docker Compose** — entièrement self-hosted

## Prérequis

- Docker + Docker Compose
- Un token GitHub (un scope public en lecture seule suffit)

## Démarrage

```bash
# 1. Configurer l'environnement
cp .env.example .env
echo "AIRFLOW_UID=$(id -u)" >> .env
# éditer .env : renseigner GITHUB_TOKEN (et idéalement AIRFLOW__CORE__FERNET_KEY)

# 2. Construire l'image et lancer la stack
docker compose up airflow-init        # init Airflow (1re fois)
docker compose up -d --build

# 3. Créer le pool de concurrence API (1re fois)
docker compose exec airflow-scheduler \
  airflow pools set github_api_pool 10 "Limite la concurrence API GitHub"
```

- **Airflow** : http://localhost:8080 → activer / déclencher le DAG `github_trends_etl`
- **Metabase** : http://localhost:3000 → créer le compte admin puis connecter l'entrepôt (voir plus bas)

## Le DAG `github_trends_etl`

`extract → transform → load → notify_success`

- **extract** — repos populaires *actifs sur la semaine* (`pushed:>=`), par langage, via l'API GitHub. La fenêtre est dérivée de la date logique Airflow (reproductible).
- **transform** — nettoyage / enrichissement avec pandas → `clean_data.csv`.
- **load** — ajoute un **snapshot daté** (`snapshot_date`) dans la table `repositories` de l'entrepôt (insertion idempotente : la même date est purgée avant réinsertion).
- Planification : **tous les lundis à 02h00 UTC** (`catchup=False`), 3 tentatives avec backoff, et `on_failure_callback` couvrant tout le pipeline.

> La visualisation n'est plus produite par le pipeline : elle est assurée par Metabase, qui lit l'entrepôt en direct.

## Données — table `repositories`

Un enregistrement = un repo pour un snapshot donné. Colonnes clés : `full_name`,
`language`, `stars`, `forks`, `fork_star_ratio`, `age_days`, `popularity`,
`created_at`, `snapshot_date`. L'accumulation des snapshots permet de calculer la
progression semaine sur semaine via une fonction fenêtre (`LAG` sur `snapshot_date`).

## Dashboards Metabase

1. http://localhost:3000 → créer le compte admin.
2. **Admin settings → Databases → Add** : PostgreSQL, host `warehouse`, port `5432`, base `github_trends`, utilisateur/mot de passe `analytics` / `analytics`.
3. **+ New → SQL query**, puis 3 visualisations de tendance :

**Top gagnants de la semaine** (barres)
```sql
WITH deltas AS (
  SELECT full_name, language, snapshot_date, stars,
         stars - LAG(stars) OVER (PARTITION BY full_name ORDER BY snapshot_date) AS stars_gained
  FROM repositories)
SELECT full_name, stars_gained
FROM deltas
WHERE snapshot_date = (SELECT MAX(snapshot_date) FROM repositories)
  AND stars_gained IS NOT NULL
ORDER BY stars_gained DESC
LIMIT 15;
```

**Momentum par langage** (courbes — X = `snapshot_date`, série = `language`)
```sql
WITH deltas AS (
  SELECT language, full_name, snapshot_date,
         stars - LAG(stars) OVER (PARTITION BY full_name ORDER BY snapshot_date) AS stars_gained
  FROM repositories)
SELECT snapshot_date, language, SUM(stars_gained) AS weekly_gain
FROM deltas
WHERE stars_gained IS NOT NULL
GROUP BY snapshot_date, language
ORDER BY snapshot_date;
```

**Étoiles vs croissance** (nuage — X = `stars`, Y = `stars_gained`, couleur = `language`)
```sql
WITH deltas AS (
  SELECT full_name, language, snapshot_date, stars,
         stars - LAG(stars) OVER (PARTITION BY full_name ORDER BY snapshot_date) AS stars_gained
  FROM repositories)
SELECT full_name, language, stars, stars_gained
FROM deltas
WHERE snapshot_date = (SELECT MAX(snapshot_date) FROM repositories)
  AND stars_gained > 0;
```

> Les graphiques de tendance ont besoin d'**au moins 2 snapshots** (une semaine de
> recul) pour afficher des écarts. Ils se remplissent automatiquement au fil des runs.

## Développement local (sans Docker)

```bash
python3 -m venv venv && source venv/bin/activate
pip install -r requirements.txt
cp .env.example .env   # renseigner GITHUB_TOKEN
python3 main.py
```

Sans variable `WAREHOUSE_URI`, l'entrepôt par défaut est un fichier SQLite
(`data/github_trends.db`) — pratique pour tester hors Docker.

## Structure du projet

```
github_pipeline/
├── dags/github_trends_dag.py     # DAG Airflow (extract → transform → load → notify)
├── etl/
│   ├── extract.py                # API GitHub → raw_data.json
│   ├── transform.py              # nettoyage pandas → clean_data.csv
│   └── load.py                   # snapshot daté → entrepôt (Postgres / SQLite)
├── plugins/github_api_pool.py    # pool de concurrence API GitHub
├── docker-compose.yml            # Airflow + Postgres + warehouse + Metabase
├── Dockerfile                    # image Airflow + dépendances ETL
├── requirements-etl.txt          # dépendances installées dans l'image
├── requirements.txt              # dépendances pour le dev local (venv)
├── main.py                       # exécution locale du pipeline
├── .env.example                  # template de configuration
└── README.md
```
