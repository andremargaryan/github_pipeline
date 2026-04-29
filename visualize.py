import pandas as pd
import matplotlib.pyplot as plt
import matplotlib.ticker as mticker
import os

OUTPUT_DIR = "output"

def visualize():
    """Génère 3 graphiques depuis clean_data.csv."""
    
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    df = pd.read_csv("clean_data.csv")
    print("Génération des graphiques...")

    # Graphique 1 — Bar chart : moyenne des étoiles par langage
    avg_stars = (
        df.groupby("language")["stars"]
        .mean()
        .sort_values(ascending=False)
        .head(8)
    )

    fig, ax = plt.subplots(figsize=(10, 6))
    bars = ax.bar(avg_stars.index, avg_stars.values, color="steelblue", edgecolor="white")
    ax.set_title("Moyenne des étoiles par langage", fontsize=16, fontweight="bold", pad=15)
    ax.set_xlabel("Langage", fontsize=12)
    ax.set_ylabel("Moyenne des étoiles", fontsize=12)
    ax.yaxis.set_major_formatter(mticker.FuncFormatter(lambda x, _: f"{int(x):,}"))
    ax.bar_label(bars, fmt=lambda x: f"{int(x):,}", padding=5, fontsize=9)
    ax.spines[["top", "right"]].set_visible(False)
    plt.tight_layout()
    plt.savefig(f"{OUTPUT_DIR}/bar_chart.png", dpi=150)
    plt.close()
    print("  bar_chart.png généré")

    # Graphique 2 — Scatter plot : étoiles vs forks
    languages = df["language"].value_counts().head(4).index.tolist()
    colors = ["steelblue", "tomato", "seagreen", "darkorange"]

    fig, ax = plt.subplots(figsize=(10, 6))
    for lang, color in zip(languages, colors):
        subset = df[df["language"] == lang]
        ax.scatter(
            subset["stars"],
            subset["forks"],
            label=lang,
            alpha=0.6,
            color=color,
            edgecolors="white",
            linewidths=0.5,
            s=60
        )
    ax.set_title("Étoiles vs Forks par langage", fontsize=16, fontweight="bold", pad=15)
    ax.set_xlabel("Étoiles", fontsize=12)
    ax.set_ylabel("Forks", fontsize=12)
    ax.xaxis.set_major_formatter(mticker.FuncFormatter(lambda x, _: f"{int(x):,}"))
    ax.yaxis.set_major_formatter(mticker.FuncFormatter(lambda x, _: f"{int(x):,}"))
    ax.legend(title="Langage", fontsize=10)
    ax.spines[["top", "right"]].set_visible(False)
    plt.tight_layout()
    plt.savefig(f"{OUTPUT_DIR}/scatter_plot.png", dpi=150)
    plt.close()
    print("  scatter_plot.png généré")

    # Graphique 3 — Pie chart : répartition par popularité
    popularity_counts = df["popularity"].value_counts()
    colors_pie = ["gold", "steelblue", "tomato", "seagreen"]
    explode = [0.05] * len(popularity_counts)

    fig, ax = plt.subplots(figsize=(8, 8))
    wedges, texts, autotexts = ax.pie(
        popularity_counts.values,
        labels=popularity_counts.index,
        autopct="%1.1f%%",
        colors=colors_pie[:len(popularity_counts)],
        explode=explode,
        startangle=140,
        textprops={"fontsize": 12}
    )
    for autotext in autotexts:
        autotext.set_fontweight("bold")
    ax.set_title("Répartition des repos par popularité", fontsize=16, fontweight="bold", pad=20)
    plt.tight_layout()
    plt.savefig(f"{OUTPUT_DIR}/pie_chart.png", dpi=150)
    plt.close()
    print("  pie_chart.png généré")

    print(f"\nTous les graphiques sont dans le dossier /{OUTPUT_DIR}")


if __name__ == "__main__":
    visualize()
