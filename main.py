import time
from etl.extract import extract
from etl.transform import transform
from etl.load import load
from etl.visualize import visualize

def main():
    start = time.time()
    
    print("=" * 50)
    print("   GITHUB TRENDS PIPELINE")
    print("=" * 50)

    print("\n PHASE 1 — EXTRACT")
    print("-" * 50)
    extract()

    print("\n PHASE 2 — TRANSFORM")
    print("-" * 50)
    transform()

    print("\n PHASE 3 — LOAD")
    print("-" * 50)
    load()

    print("\n PHASE 4 — VISUALIZE")
    print("-" * 50)
    visualize()

    duration = round(time.time() - start, 2)
    print("\n" + "=" * 50)
    print(f"   PIPELINE TERMINÉ en {duration} secondes")
    print("=" * 50)
    print("\nFichiers générés :")
    print("  raw_data.json       — données brutes")
    print("  clean_data.csv      — données nettoyées")
    print("  github_trends.db    — base SQLite")
    print("  output/bar_chart.png")
    print("  output/scatter_plot.png")
    print("  output/pie_chart.png")


if __name__ == "__main__":
    main()
