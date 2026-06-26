import os
import sqlite3
import pandas as pd
import matplotlib
matplotlib.use("Agg")  # backend non-interactif (conteneur / serveur, sans écran)
import matplotlib.pyplot as plt
import matplotlib.ticker as mticker

# Dossiers configurables (Airflow fournit DATA_DIR et OUTPUT_DIR via l'environnement)
DATA_DIR = os.getenv("DATA_DIR", ".")
OUTPUT_DIR = os.getenv("OUTPUT_DIR", "output")

# Couleur par langage (alignée sur le reste de la stack)
LANG_COLORS = {
    "python": "#378ADD",
    "javascript": "#EF9F27",
    "go": "#1D9E75",
    "rust": "#D85A30",
}
DEFAULT_COLOR = "#888780"

# Message affiché tant qu'il n'y a pas assez d'historique
WAITING = "En attente d'un 2e snapshot\n(les tendances apparaissent au run suivant)"


def _load_history():
    """Charge tous les snapshots et calcule le gain d'étoiles HEBDO par repo.

    `stars_gained` = étoiles du repo ce snapshot − étoiles au snapshot précédent
    du même repo (semaine sur semaine). NaN pour le 1er snapshot d'un repo.
    """
    db_path = os.path.join(DATA_DIR, "github_trends.db")
    if not os.path.exists(db_path):
        return pd.DataFrame()

    conn = sqlite3.connect(db_path)
    try:
        df = pd.read_sql_query(
            "SELECT full_name, language, stars, forks, snapshot_date FROM repositories",
            conn,
        )
    finally:
        conn.close()

    if df.empty:
        return df

    df = df.sort_values(["full_name", "snapshot_date"])
    df["stars_gained"] = df.groupby("full_name")["stars"].diff()
    return df


def _colors_for(languages):
    return [LANG_COLORS.get(str(l).lower(), DEFAULT_COLOR) for l in languages]


def _placeholder(filename, message=WAITING):
    """Génère un PNG d'attente lisible (évite un graphique vide ou un crash)."""
    fig, ax = plt.subplots(figsize=(10, 6))
    ax.text(0.5, 0.5, message, ha="center", va="center", fontsize=14, color=DEFAULT_COLOR)
    ax.axis("off")
    plt.tight_layout()
    plt.savefig(f"{OUTPUT_DIR}/{filename}", dpi=150)
    plt.close()


def visualize():
    """Génère 3 graphiques de TENDANCE depuis l'historique (github_trends.db)."""
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    hist = _load_history()
    print("Génération des graphiques de tendance...")

    if hist.empty:
        print("  Aucune donnée en base — graphiques ignorés.")
        return

    latest = hist["snapshot_date"].max()

    # ── Graphique 1 — Top gagnants d'étoiles de la semaine (Δ vs semaine précédente) ──
    gainers = (
        hist[(hist["snapshot_date"] == latest) & hist["stars_gained"].notna()]
        .sort_values("stars_gained", ascending=False)
        .head(15)
    )
    if gainers.empty:
        _placeholder("weekly_gainers.png")
        print("  weekly_gainers.png : en attente d'historique")
    else:
        g = gainers.iloc[::-1]  # le plus grand en haut
        fig, ax = plt.subplots(figsize=(10, 6))
        bars = ax.barh(g["full_name"], g["stars_gained"],
                       color=_colors_for(g["language"]), edgecolor="white")
        ax.set_title(f"Top gagnants d'étoiles — semaine du {latest}",
                     fontsize=15, fontweight="bold", pad=12)
        ax.set_xlabel("Étoiles gagnées sur la semaine", fontsize=12)
        ax.xaxis.set_major_formatter(mticker.FuncFormatter(lambda x, _: f"+{int(x):,}"))
        ax.bar_label(bars, fmt=lambda x: f"+{int(x):,}", padding=4, fontsize=9)
        ax.spines[["top", "right"]].set_visible(False)
        ax.tick_params(labelsize=9)
        plt.tight_layout()
        plt.savefig(f"{OUTPUT_DIR}/weekly_gainers.png", dpi=150)
        plt.close()
        print("  weekly_gainers.png généré")

    # ── Graphique 2 — Momentum par langage (étoiles gagnées par semaine) ──
    momentum = (
        hist[hist["stars_gained"].notna()]
        .groupby(["snapshot_date", "language"])["stars_gained"]
        .sum()
        .reset_index()
    )
    if momentum.empty:
        _placeholder("language_momentum.png")
        print("  language_momentum.png : en attente d'historique")
    else:
        pivot = momentum.pivot(index="snapshot_date", columns="language",
                               values="stars_gained").fillna(0)
        keep = [l for l in ["python", "javascript", "go", "rust"] if l in pivot.columns]
        if not keep:
            keep = list(pivot.columns)
        fig, ax = plt.subplots(figsize=(10, 6))
        for lang in keep:
            ax.plot(pivot.index, pivot[lang], marker="o",
                    color=LANG_COLORS.get(lang, DEFAULT_COLOR), label=lang)
        ax.set_title("Momentum par langage (étoiles gagnées / semaine)",
                     fontsize=15, fontweight="bold", pad=12)
        ax.set_xlabel("Snapshot", fontsize=12)
        ax.set_ylabel("Étoiles gagnées sur la semaine", fontsize=12)
        ax.yaxis.set_major_formatter(mticker.FuncFormatter(lambda x, _: f"{int(x):,}"))
        ax.legend(title="Langage", fontsize=10)
        ax.spines[["top", "right"]].set_visible(False)
        fig.autofmt_xdate()
        plt.tight_layout()
        plt.savefig(f"{OUTPUT_DIR}/language_momentum.png", dpi=150)
        plt.close()
        print("  language_momentum.png généré")

    # ── Graphique 3 — Étoiles actuelles vs croissance de la semaine ──
    pos = hist[(hist["snapshot_date"] == latest)
               & hist["stars_gained"].notna()
               & (hist["stars_gained"] > 0)]
    if pos.empty:
        _placeholder("stars_vs_growth.png")
        print("  stars_vs_growth.png : en attente d'historique")
    else:
        fig, ax = plt.subplots(figsize=(10, 6))
        for lang in pos["language"].unique():
            sub = pos[pos["language"] == lang]
            ax.scatter(sub["stars"], sub["stars_gained"],
                       label=lang, alpha=0.7, s=70,
                       color=LANG_COLORS.get(str(lang).lower(), DEFAULT_COLOR),
                       edgecolors="white", linewidths=0.5)
        ax.set_xscale("log")
        ax.set_title(f"Étoiles vs croissance — semaine du {latest}",
                     fontsize=15, fontweight="bold", pad=12)
        ax.set_xlabel("Étoiles totales (échelle log)", fontsize=12)
        ax.set_ylabel("Étoiles gagnées sur la semaine", fontsize=12)
        ax.xaxis.set_major_formatter(mticker.FuncFormatter(lambda x, _: f"{int(x):,}"))
        ax.legend(title="Langage", fontsize=10)
        ax.spines[["top", "right"]].set_visible(False)
        plt.tight_layout()
        plt.savefig(f"{OUTPUT_DIR}/stars_vs_growth.png", dpi=150)
        plt.close()
        print("  stars_vs_growth.png généré")

    print(f"\nGraphiques de tendance générés dans {OUTPUT_DIR}")


if __name__ == "__main__":
    visualize()
