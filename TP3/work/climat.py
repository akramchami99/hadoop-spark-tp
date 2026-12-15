"""Exercices 10 à 12. Une observation par heure UTC."""
import argparse
from pyspark.sql import SparkSession, functions as F, Window
from meteo import dossier, sauver, envoyer, producteur, HDFS


def session(nom):
    return (SparkSession.builder.appName(nom).master("spark://spark-master:7077")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", "3").getOrCreate())


def calcul(spark, pays, ville, fin):
    base = dossier(pays, ville)
    fichiers = [f"{HDFS}{base}/weather_history_raw/{an}.json" for an in range(fin-9,fin+1)]
    df = spark.read.json(fichiers).selectExpr(
        "to_timestamp(time) as instant", "temperature_2m as temp", "wind_speed_10m as wind",
        "wind_gusts_10m as gust", "precipitation as rain", "weather_code as code").cache()
    if df.dropna().count() != df.count() or df.filter(
            "temp < -50 or temp > 60 or wind < 0 or wind > 60").take(1):
        raise ValueError("Mesures manquantes ou hors limites")
    jours = df.groupBy(F.to_date("instant").alias("jour")).agg(
        F.max("temp").alias("chaud"), F.min("temp").alias("froid"),
        F.max("gust").alias("rafale"), F.sum("rain").alias("pluie"))
    semaine = Window.orderBy("jour").rowsBetween(-6,0)
    jours = jours.withColumn("pluie_7j", F.when(F.count("*").over(semaine)==7,
                                                F.sum("pluie").over(semaine))).cache()
    records = dict(country=pays, city=ville, debut=fin-9, fin=fin)
    for nom in ["chaud","froid","rafale","pluie","pluie_7j"]:
        ordre = F.asc(nom) if nom=="froid" else F.desc(nom)
        ligne = jours.orderBy(ordre, "jour").first()
        records[nom] = dict(date=str(ligne.jour), valeur=round(ligne[nom],2))
    print(records)
    p = producteur()
    envoyer(p,"weather_records",records)
    p.close()
    sauver(base+"/weather_records/records.json",[records])

    # La probabilité est la part des heures avec au moins une alerte.
    alerte = ((F.col("temp")>=25) | (F.col("wind")>=10)).cast("double")
    stats = [F.avg(alerte).alias("alert_probabilities"), F.count("*").alias("heures")]
    for nom in ("temp","wind"):
        for suffixe, fonction in [("mean",F.avg),("std",F.stddev_pop),("min",F.min),("max",F.max)]:
            stats.append(fonction(nom).alias(nom+"_"+suffixe))
        for suffixe, q in [("q25",0.25),("median",0.5),("q75",0.75)]:
            stats.append(F.percentile_approx(nom,q,10000).alias(nom+"_"+suffixe))
    profil = df.groupBy(F.month("instant").alias("month")).agg(*stats).orderBy("month")
    lignes = [dict(r.asDict(),city=ville,country=pays,year=fin) for r in profil.collect()]
    if [r["month"] for r in lignes]!=list(range(1,13)) or any(
            None in r.values() for r in lignes):
        raise ValueError("Profil incomplet")
    champs = ["country","city","month","temp_mean","wind_mean","alert_probabilities"]
    sauver(base+"/seasonal_profile/profile.json", [{k:r[k] for k in champs} for r in lignes])
    sauver(f"{base}/seasonal_profile_enriched/{fin}/profile.json",lignes)
    serie = df.groupBy(F.date_format("instant","yyyy-MM").alias("mois")).agg(
        F.avg("temp").alias("temperature"),F.avg("wind").alias("vent"),
        F.sum("rain").alias("pluie")).orderBy("mois")
    sauver(base+"/historique_mensuel.json",[r.asDict() for r in serie.collect()])
    df.unpersist()
    jours.unpersist()


if __name__=="__main__":
    from datetime import date
    parser = argparse.ArgumentParser()
    parser.add_argument("--fin",type=int,default=date.today().year-1)
    args = parser.parse_args()
    spark = session("Climat")
    try:
        lieux = spark.read.json(HDFS+"/hdfs-data/*/*/weather_history_raw/*.json")
        for lieu in lieux.select("country","city").distinct().collect():
            calcul(spark, lieu.country, lieu.city, args.fin)
    finally:
        spark.stop()
