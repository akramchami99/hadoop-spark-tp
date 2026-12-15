"""Exercices 1 à 3, 6, 7 et 9."""
import argparse
import json
import time
from datetime import date
import requests
from hdfs import InsecureClient
from kafka import KafkaConsumer, KafkaProducer, TopicPartition
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

BROKER = "kafka:9092"
HDFS = "hdfs://namenode:9000"
fs = InsecureClient("http://namenode:9870", user="root")
topics = ["weather_stream", "weather_transformed", "weather_history_raw",
          "weather_records", "weather_anomalies", "weather_windows"]


def dossier(pays, ville):
    for nom in (pays, ville):
        if not nom.strip() or nom in (".", "..") or "/" in nom or "\\" in nom:
            raise ValueError("Nom de lieu invalide")
    return f"/hdfs-data/{pays}/{ville}"


def sauver(chemin, lignes, ajouter=False):
    fs.makedirs(chemin.rsplit("/", 1)[0])
    suite = ajouter and bool(fs.status(chemin, strict=False))
    texte = "".join(json.dumps(x, ensure_ascii=False, allow_nan=False)+"\n" for x in lignes)
    fs.write(chemin, data=texte, encoding="utf-8", append=suite, overwrite=not suite, replication=None if suite else 1)


def producteur():
    return KafkaProducer(bootstrap_servers=BROKER, acks="all",
                         value_serializer=lambda x: json.dumps(x).encode())


def envoyer(p, topic, objet):
    cle = (objet.get("country", "") + "/" + objet.get("city", "")).encode()
    return p.send(topic, key=cle, value=objet).get(timeout=45)


def lire(topic, stocker=False, limite=0):
    c = KafkaConsumer(topic, bootstrap_servers=BROKER, auto_offset_reset="earliest",
                      group_id="stockage-meteo" if stocker else None,
                      enable_auto_commit=False, value_deserializer=json.loads)
    try:
        for i, msg in enumerate(c, 1):
            x = msg.value
            print(x, flush=True)
            if stocker:
                base = dossier(x["country"], x["city"])
                sauver(base+"/mesures.json", [x], True)
                if x["heat_alert_level"] != "level_0" or x["wind_alert_level"] != "level_0":
                    sauver(base+"/alerts.json", [x], True)
                c.commit({TopicPartition(topic, msg.partition): offset_suivant(msg)})
            if i == limite:
                break
    finally:
        c.close()


def offset_suivant(msg):
    from kafka.structs import OffsetAndMetadata
    return OffsetAndMetadata(msg.offset+1, "", -1)


def api(service, params):
    r = requests.get("https://"+service+".open-meteo.com/v1/"+{
        "geocoding-api": "search", "api": "forecast", "archive-api": "archive"
    }[service], params=params, timeout=90)
    r.raise_for_status()
    return r.json()


def position(a):
    dossier(a.pays, a.ville)
    if a.coord:
        lat, lon = a.coord
    else:
        lieux = api("geocoding-api", dict(name=a.ville, language="fr", count=100))
        lieu = next((x for x in lieux.get("results", [])
                     if a.pays.casefold() in (x.get("country","").casefold(),
                                               x.get("country_code","").casefold())), None)
        if not lieu:
            raise ValueError("Ville introuvable, préciser --coord LAT LON")
        lat, lon = lieu["latitude"], lieu["longitude"]
    return dict(latitude=lat, longitude=lon, wind_speed_unit="ms", timezone="UTC")


def current_weather(a, p, coords):
    dernier = None
    while True:
        r = api("api", dict(coords, current="temperature_2m,wind_speed_10m,weather_code"))["current"]
        if r["time"] != dernier:
            x = dict(city=a.ville, country=a.pays, event_time=r["time"]+":00Z",
                     temperature=r["temperature_2m"], windspeed=r["wind_speed_10m"],
                     weather_code=r["weather_code"])
            envoyer(p, "weather_stream", x)
            print(x, flush=True)
            dernier = r["time"]
        if a.once:
            return
        time.sleep(a.interval)


def historique(a, p, coords):
    # On relit les messages Kafka aux offsets confirmés avant de les stocker.
    topic = "weather_history_raw"
    c = KafkaConsumer(bootstrap_servers=BROKER, enable_auto_commit=False,
                      value_deserializer=json.loads, consumer_timeout_ms=30000)
    base = dossier(a.pays, a.ville)+"/"+topic
    for an in range(a.fin-9, a.fin+1):
        chemin = f"{base}/{an}.json"
        if fs.status(chemin, strict=False) and not a.force:
            continue
        r = api("archive-api", dict(coords, start_date=f"{an}-01-01", end_date=f"{an}-12-31",
                hourly="temperature_2m,wind_speed_10m,wind_gusts_10m,precipitation,weather_code"))
        h = r["hourly"]
        n = (date(an+1,1,1)-date(an,1,1)).days*24
        if any(len(v)!=n for v in h.values()):
            raise ValueError(f"Année incomplète {an}")
        lignes = []
        for i in range(0,n,744):
            bloc = {k:v[i:i+744] for k,v in h.items()}
            meta = envoyer(p, topic, dict(country=a.pays, city=a.ville, hourly=bloc))
            tp = TopicPartition(topic, meta.partition)
            c.assign([tp])
            c.seek(tp, meta.offset)
            msg = next(c)
            if msg.offset != meta.offset:
                raise RuntimeError("Décalage Kafka inattendu")
            contenu = msg.value["hourly"]
            for valeurs in zip(*contenu.values()):
                lignes.append(dict(zip(contenu, valeurs), country=a.pays, city=a.ville))
        sauver(chemin, lignes)
        print(an, len(lignes), flush=True)
    c.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("action", choices=["init","lire","stocker","current_weather","historique"])
    parser.add_argument("topic", nargs="?", default="weather_stream")
    parser.add_argument("--ville", default="Paris")
    parser.add_argument("--pays", default="France")
    parser.add_argument("--coord", nargs=2, type=float)
    parser.add_argument("--fin", type=int, default=date.today().year-1)
    parser.add_argument("--interval", type=int, default=60)
    parser.add_argument("--limite", type=int, default=0)
    parser.add_argument("--once", action="store_true")
    parser.add_argument("--force", action="store_true")
    a = parser.parse_args()
    if a.action in ("lire","stocker"):
        stocker = a.action == "stocker"
        lire("weather_transformed" if stocker else a.topic, stocker, a.limite)
    else:
        if a.action == "init":
            admin = KafkaAdminClient(bootstrap_servers=BROKER)
            for topic in topics:
                try:
                    admin.create_topics([NewTopic(topic, 1, 1)])
                except TopicAlreadyExistsError:
                    pass
            admin.close()
        p = producteur()
        try:
            if a.action == "init":
                envoyer(p, "weather_stream", {"msg":"Hello Kafka"})
            elif a.action == "historique":
                historique(a,p,position(a))
            else:
                current_weather(a,p,position(a))
        finally:
            p.close()
