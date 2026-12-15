"""Exercices 4, 5 et 13. Toutes les dates sont en UTC."""
import argparse
from datetime import date
from pyspark.sql import functions as F
from climat import session
from meteo import BROKER, HDFS, dossier, sauver, envoyer, producteur

schema = """country string, city string, event_time string,
temperature double, windspeed double, weather_code int"""


def source(topic, structure):
    kafka = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", BROKER)
             .option("subscribe",topic).option("startingOffsets","earliest").load())
    return (kafka.select(F.from_json(F.col("value").cast("string"),structure).alias("m"))
            .select("m.*").withColumn("event_time",F.to_timestamp("event_time")).dropna(subset=["city","country","event_time","temperature","windspeed"]))


def niveau(nom, bas, haut):
    return (F.when(F.col(nom)<bas,"level_0").when(F.col(nom)<=haut,"level_1")
            .otherwise("level_2"))


def publier(topic):
    def lot(df, numero):
        p = None
        groupes = {}
        try:
            for texte in df.toJSON().toLocalIterator():
                import json
                x = json.loads(texte)
                if p is None:
                    p = producteur()
                envoyer(p,topic,x)
                base = dossier(x["country"],x["city"])
                if topic=="weather_windows":
                    groupes.setdefault(base+"/agregats.json", []).append(x)
                if topic=="weather_anomalies":
                    dt = x["event_time"]
                    chemin = f"{base}/anomalies/{dt[:4]}/{dt[5:7]}/anomalies.json"
                    groupes.setdefault(chemin, []).append(x)
            for chemin, lignes in groupes.items():
                sauver(chemin, lignes, True)
        finally:
            if p:
                p.close()
    return lot


def demarrer(df, nom, mode="append"):
    sortie = (df.writeStream.outputMode(mode).foreachBatch(publier(nom))
              .option("checkpointLocation", HDFS+"/tp3/checkpoints/"+nom))
    if args.once:
        sortie.trigger(availableNow=True).start().awaitTermination()
    else:
        sortie.trigger(processingTime="30 seconds").start()


def anomalie(df, variable, valeur, reference, genre):
    return df.select("country","city","event_time", F.lit(variable).alias("variable"),
                     F.col(valeur).cast("double").alias("observed_value"),
                     F.col(reference).alias("expected_value"), F.lit(True).alias("is_anomaly"),
                     genre.alias("anomaly_type"))


if __name__=="__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--once",action="store_true")
    parser.add_argument("--fin",type=int,default=date.today().year-1)
    parser.add_argument("--sans-profil",action="store_true")
    args = parser.parse_args()
    spark = session("Météo en direct")
    spark.sparkContext.setLogLevel("WARN")
    brut = source("weather_stream",schema)
    transforme = (brut.withColumn("wind_alert_level",niveau("windspeed",10,20))
                   .withColumn("heat_alert_level",niveau("temperature",25,35)))
    demarrer(transforme,"weather_transformed")

    mesures = source("weather_transformed",schema+", wind_alert_level string, heat_alert_level string")
    vent = F.col("wind_alert_level")!="level_0"
    chaleur = F.col("heat_alert_level")!="level_0"
    cles = ["country","city"]
    fenetres = (mesures.withWatermark("event_time","15 minutes")
                .groupBy(*cles,F.window("event_time","5 minutes","1 minute"))
                .agg(F.avg("temperature").alias("moyenne"), F.min("temperature").alias("minimum"),
                     F.max("temperature").alias("maximum"), F.sum(vent.cast("int")).alias("vent"),
                     F.sum(chaleur.cast("int")).alias("chaleur"),
                     *[F.sum((F.col(t+"_alert_level")==f"level_{n}").cast("int")).alias(f"{t}_{n}")
                       for t in ["wind","heat"] for n in [1,2]])
                .withColumn("total",F.col("vent")+F.col("chaleur"))
                .select("*","window.start","window.end").drop("window"))
    demarrer(fenetres,"weather_windows","update")

    if not args.sans_profil:
        profils = spark.read.json(HDFS+f"/hdfs-data/*/*/seasonal_profile_enriched/{args.fin}/profile.json")
        ref = F.broadcast(profils)
        joint = mesures.withColumn("month",F.month("event_time")).join(ref,cles+["month"])
        ecart = F.col("temperature")-F.col("temp_mean")
        t = anomalie(joint.filter(F.abs(ecart)>5),"temperature","temperature","temp_mean",
                     F.when(ecart>0,"chaleur").otherwise("froid"))
        v = anomalie(joint.filter("windspeed > wind_mean + 2 * wind_std"),
                     "windspeed","windspeed","wind_mean",F.lit("vent"))
        # Comparer la fréquence observée sur la journée au profil du mois.
        jours = (mesures.withWatermark("event_time","1 hour")
                 .groupBy(*cles,F.window("event_time","1 day"))
                 .agg(F.max("event_time").alias("event_time"),F.count("*").alias("n"),
                      F.avg((vent|chaleur).cast("double")).alias("taux"))
                 .withColumn("month",F.month("event_time")).join(ref,cles+["month"]))
        freq = anomalie(jours.filter("n >= 8 AND abs(taux-alert_probabilities)>0.20"),
                        "alert_rate","taux","alert_probabilities",F.lit("frequence"))
        demarrer(t.unionByName(v).unionByName(freq),"weather_anomalies","update")
    if not args.once:
        spark.streams.awaitAnyTermination()
    spark.stop()
