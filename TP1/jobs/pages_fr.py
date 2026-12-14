"""Les quatre analyses RDD des pageviews Wikipedia FR."""
import argparse
import json
from datetime import datetime
from operator import add
from pathlib import Path


def parse_line(line):
    # Une ligne donne le projet, le titre, le nombre de vues et un champ inutilisé.
    fields = line.split()
    if len(fields) != 4:
        return []
    project, title, views, _ = fields
    if project not in {"fr", "fr.m"} or title == "-" or ":" in title:
        return []
    try:
        count = int(views)
    except ValueError:
        return []
    return [(title, count)] if count >= 0 else []


def analyse(sc, paths):
    # On additionne les vues de chaque article, sur mobile, desktop et toutes les heures.
    pages = sc.textFile(",".join(str(p) for p in paths)).flatMap(parse_line).reduceByKey(add).cache()
    try:
        # Q1 : une clé correspond maintenant à un article distinct.
        distinct = pages.count()
        # Q2 : somme des vues de tous les articles retenus.
        total = pages.values().sum()
        # Q3 : les vues sont triées par ordre décroissant.
        top = pages.takeOrdered(10, key=lambda row: (-row[1], row[0]))
        # Q4 : les mots d'un titre sont séparés par des underscores.
        words = pages.map(lambda row: (len(row[0].split("_")), row[1])).reduceByKey(add).sortByKey().collect()
        return {"pages_distinctes": distinct, "vues_totales": total,
                "top10": top, "vues_par_nombre_mots": words}
    finally:
        pages.unpersist()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("jour", help="Jour au format AAAAMMJJ")
    parser.add_argument("--data", type=Path, default=Path("/work/data/pageviews"))
    parser.add_argument("--output", type=Path, help="Enregistrer aussi les réponses en JSON")
    args = parser.parse_args()
    try:
        datetime.strptime(args.jour, "%Y%m%d")
    except ValueError:
        parser.error("jour invalide : format AAAAMMJJ attendu")
    paths = [args.data / args.jour / f"pageviews-{args.jour}-{hour:02d}0000.gz" for hour in range(24)]
    missing = [str(p) for p in paths if not p.is_file()]
    if missing:
        parser.error("Il faut les 24 fichiers horaires. Manquants : " + ", ".join(missing))
    from pyspark import SparkContext
    sc = SparkContext.getOrCreate()
    try:
        if sc.master.startswith("local"):
            raise RuntimeError("Soumettre au cluster avec --master spark://spark-master:7077")
        result = analyse(sc, paths)
        if args.output:
            args.output.parent.mkdir(parents=True, exist_ok=True)
            args.output.write_text(json.dumps({"jour": args.jour, **result}, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        print("Q1 - Pages distinctes :", result["pages_distinctes"])
        print("Q2 - Vues totales :", result["vues_totales"])
        print("Q3 - Les 10 articles les plus vus :")
        for title, views in result["top10"]:
            print(f"{title}\t{views}")
        print("Q4 - Nombre de mots du titre / vues :")
        for words, views in result["vues_par_nombre_mots"]:
            print(f"{words}\t{views}")
    finally:
        sc.stop()


if __name__ == "__main__":
    main()
