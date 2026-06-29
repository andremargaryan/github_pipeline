import time
from etl.extract import extract
from etl.transform import transform
from etl.load import load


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

    duration = round(time.time() - start, 2)
    print("\n" + "=" * 50)
    print(f"   PIPELINE TERMINÉ en {duration} secondes")
    print("=" * 50)
    print("\nDonnées générées :")
    print("  raw_data.json    — données brutes")
    print("  clean_data.csv   — données nettoyées")
    print("  entrepôt         — table 'repositories' (snapshot daté)")
    print("\n(visualisation : Metabase — voir README)")


if __name__ == "__main__":
    main()
