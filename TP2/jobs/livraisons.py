"""TP2 : ventes et livraisons. Les étapes suivent les questions du notebook."""

# %% 1.1) La session Spark et les fonctions fournies.
import os
from pathlib import Path
from pyspark.sql import SparkSession, functions as F, types as T
from pyspark.sql.window import Window
from pyspark import StorageLevel

spark = (SparkSession.builder.appName("livraisons")
         .master(os.environ.get("SPARK_MASTER", "spark://spark-master:7077"))
         .config("spark.sql.session.timeZone", "Europe/Paris")
         .config("spark.sql.shuffle.partitions", "16")
         .getOrCreate())
DATA = os.environ.get("DATA_DIR", "/work/data")
RESULTATS = os.environ.get("RESULTATS_DIR", "/work/resultats")
Path(RESULTATS).mkdir(parents=True, exist_ok=True)

def haversine(lon1, lat1, lon2, lat2):
    lon1, lat1, lon2, lat2 = [F.col(c) if isinstance(c, str) else c for c in (lon1, lat1, lon2, lat2)]
    a = (F.sin(F.radians(lat2-lat1)/2)**2
         + F.cos(F.radians(lat1))*F.cos(F.radians(lat2))*F.sin(F.radians(lon2-lon1)/2)**2)
    return 12742.0 * F.asin(F.sqrt(F.least(F.lit(1.0), F.greatest(F.lit(0.0), a))))

def schema(fields):
    return T.StructType([T.StructField(name, kind, True) for name, kind in fields])

def read_csv(relative, fields):
    return (spark.read.option("header", True).option("mode", "FAILFAST")
            .option("timestampFormat", "yyyy-MM-dd HH:mm:ss")
            .schema(schema(fields)).csv(f"{DATA}/{relative}"))

def show(df, n=20):
    df.show(n, truncate=False)

def materialise(df):
    df = df.persist(StorageLevel.MEMORY_AND_DISK)
    df.count()
    return df

S, D, TS, B = T.StringType(), T.DoubleType(), T.TimestampType(), T.BooleanType()

# %% 1.2) Définissez un schéma explicite (`StructType`) pour chacun des 4 fichiers CSV, puis chargez `produits.csv`, `commandes.csv`, `communes.csv` et **tous** les fichiers GPS en une seule lecture (`vehicules/*/*.csv`). Les horodatages doivent être de type `timestamp`, `dans_vehicule` de type `boolean`, les nombres de type `double`.
produits = read_csv("produits.csv", [("produit_id", S), ("nom", S), ("categorie", S),
    ("sous_categorie", S), ("prix", D), ("poids_kg", D)])
journal = read_csv("commandes.csv", [("commande_id", S), ("client_id", S),
    ("horodatage", TS), ("evenement", S), ("livreur_id", S), ("detail", S)])
journal = materialise(journal)
communes = read_csv("communes.csv", [("commune", S), ("code_postal", S), ("lon", D), ("lat", D)])
gps = read_csv("vehicules/*/*.csv", [("timestamp", TS), ("livreur_id", S),
    ("lon", D), ("lat", D), ("vitesse_kmh", D), ("dans_vehicule", B), ("charge_kg", D)])
for nom, df in [("produits", produits), ("journal", journal), ("communes", communes), ("gps", gps)]:
    print(nom, df.count())

# %% 1.3) L'identifiant du véhicule n'est pas une colonne des fichiers GPS : il est dans le chemin du fichier. Ajoutez une colonne `vehicule_id` (fonction `F.input_file_name()`), et une colonne `jour` (la date du point).
gps = (gps.withColumn("vehicule_id", F.regexp_extract(F.input_file_name(), r"vehicules/([^/]+)/", 1))
       .withColumn("jour", F.to_date("timestamp")))
gps = materialise(gps)
show(gps, 5)

# %% 2.1) Combien y a-t-il de commandes, de clients, de livreurs et de véhicules ?
show(journal.agg(F.countDistinct("commande_id").alias("commandes"),
    F.countDistinct("client_id").alias("clients"), F.countDistinct("livreur_id").alias("livreurs")))
show(gps.agg(F.countDistinct("vehicule_id").alias("vehicules")))

# %% 2.2) Comptez les événements du journal par type.
show(journal.groupBy("evenement").count().orderBy("evenement"))

# %% 2.3) Pour chaque commande, comptez ses événements `chargee`. Combien de commandes ont été chargées 0, 1, 2, 3… fois ?
chargements = journal.groupBy("commande_id").agg(
    F.sum(F.when(F.col("evenement") == "chargee", 1).otherwise(0)).alias("nb_chargements"))
show(chargements.groupBy("nb_chargements").count().orderBy("nb_chargements"))

# %% 2.4) Pour chaque événement `chargee`, trouvez l'événement qui le précède dans la vie de la même commande. Comptez les `chargee` par événement précédent.
# Priorité explicite en cas d'horodatages identiques.
priorite = F.create_map(*[F.lit(x) for pair in [("commande", 0), ("chargee", 1),
    ("echec", 2), ("reportee", 3), ("livree", 4), ("retour", 5)] for x in pair])
w_commande = Window.partitionBy("commande_id").orderBy("horodatage", priorite[F.col("evenement")])
show(journal.withColumn("precedent", F.lag("evenement").over(w_commande))
     .filter(F.col("evenement") == "chargee").groupBy("precedent").count().orderBy("precedent"))

# %% 2.5) Au 31/12/2025, combien de commandes ne sont pas livrées ? Séparez les commandes abandonnées (événement `retour`) des commandes encore en cours.
etat_2025 = (journal.filter(F.col("horodatage") < F.lit("2026-01-01").cast("timestamp"))
    .groupBy("commande_id").agg(
        F.max(F.when(F.col("evenement") == "livree", 1).otherwise(0)).alias("livree"),
        F.max(F.when(F.col("evenement") == "retour", 1).otherwise(0)).alias("retour")))
show(etat_2025.filter("livree = 0").withColumn("statut",
    F.when(F.col("retour") == 1, "abandonnee").otherwise("en cours")).groupBy("statut").count())

# %% 3.1) Les produits d'une commande sont dans la colonne `detail` de l'événement `commande`. Construisez la table `lignes` : une ligne par produit commandé, avec `commande_id`, `client_id`, `horodatage`, `produit_id`, `quantite`.
achats = journal.filter(F.col("evenement") == "commande")
lignes = (achats.select("commande_id", "client_id", "horodatage", F.explode(F.split("detail", r"\|" )).alias("article"))
    .withColumn("produit_id", F.regexp_extract("article", r"^(.+)x(\d+)$", 1))
    .withColumn("quantite", F.regexp_extract("article", r"x(\d+)$", 1).cast("double")).drop("article"))
show(lignes, 5)

# %% 3.2) Ajoutez à `lignes` les colonnes du catalogue et le `montant` de chaque ligne. Construisez la table `commandes` : une ligne par commande, avec `montant`, `poids_kg` et `nb_lignes`.
lignes = lignes.join(produits, "produit_id", "left").withColumn("montant", F.col("quantite") * F.col("prix"))
assert lignes.filter(F.col("prix").isNull() | F.col("quantite").isNull()).limit(1).count() == 0
commandes = (lignes.groupBy("commande_id", "client_id", "horodatage").agg(
    F.sum("montant").alias("montant"), F.sum(F.col("quantite")*F.col("poids_kg")).alias("poids_kg"),
    F.count("produit_id").alias("nb_lignes")))
show(commandes, 5)
commandes = materialise(commandes)
lignes = materialise(lignes)

# %% 4.1) Pour chaque véhicule et chaque jour, gardez le premier et le dernier point GPS. Arrondissez leurs coordonnées à 0,01° et comptez les journées par position arrondie. Combien d'entrepôts y a-t-il ?
w_vj = Window.partitionBy("vehicule_id", "jour").orderBy("timestamp")
premiers = gps.withColumn("rang", F.row_number().over(w_vj)).filter("rang = 1").drop("rang")
derniers = gps.withColumn("rang", F.row_number().over(w_vj.orderBy(F.col("timestamp").desc()))).filter("rang = 1").drop("rang")
def positions(df):
    return df.withColumn("lon_r", F.round("lon", 2)).withColumn("lat_r", F.round("lat", 2))
positions_debut = positions(premiers)
positions_debut = materialise(positions_debut)
show(positions_debut.groupBy("lon_r", "lat_r").count().orderBy("lon_r"))
show(positions(derniers).groupBy("lon_r", "lat_r").count().orderBy("lon_r"))
print("Entrepôts :", positions_debut.select("lon_r", "lat_r").distinct().count())

# %% 4.2) Construisez la table `entrepots` (`entrepot`, `lon`, `lat`) : `E1`, `E2`… par longitude croissante, position = moyenne des premiers points. Construisez la table `vehicule_entrepot` (`vehicule_id`, `entrepot`) et comptez les véhicules par entrepôt.
entrepots = (positions_debut.groupBy("lon_r", "lat_r").agg(F.avg("lon").alias("lon"), F.avg("lat").alias("lat"))
    .withColumn("entrepot", F.concat(F.lit("E"), F.row_number().over(Window.orderBy("lon", "lat")))))
affectations = positions_debut.select("vehicule_id", "lon_r", "lat_r").distinct()
assert affectations.groupBy("vehicule_id").count().filter("count > 1").count() == 0, "Véhicule multi-entrepôt"
vehicule_entrepot = affectations.join(entrepots, ["lon_r", "lat_r"]).select("vehicule_id", "entrepot")
entrepots = entrepots.select("entrepot", "lon", "lat")
entrepots = materialise(entrepots)
show(entrepots)
show(vehicule_entrepot.groupBy("entrepot").count().orderBy("entrepot"))

# %% 5.1) Ajoutez à `gps` une colonne `changement` : 1 si le livreur vient de descendre du véhicule (point précédent du même livreur, le même jour, `dans_vehicule = true` ; point courant `false`), 0 sinon. Le premier point de la journée vaut 0.
cles = ["livreur_id", "jour", "numero_livraison"]
w_jour = Window.partitionBy("livreur_id", "jour").orderBy("timestamp")
gps = gps.withColumn("changement", F.when(
    (F.lag("dans_vehicule").over(w_jour) == True) & (F.col("dans_vehicule") == False), 1).otherwise(0))
exemple = (F.col("livreur_id") == "L001") & (F.col("jour") == "2025-01-06")
show(gps.filter(exemple & (F.col("changement") == 1)).orderBy("timestamp"), 100)

# %% 5.2) Ajoutez une colonne `numero_livraison` : la somme cumulée de `changement` pour chaque livreur et chaque jour. Elle vaut 0 au chargement du matin.
gps = gps.withColumn("numero_livraison", F.sum("changement").over(w_jour.rowsBetween(Window.unboundedPreceding, Window.currentRow)))
gps = materialise(gps)
show(gps.filter(exemple).groupBy("numero_livraison").agg(F.min("timestamp").alias("debut"),
    F.max("timestamp").alias("fin"), F.sum(F.when(~F.col("dans_vehicule"), 1).otherwise(0)).alias("minutes_a_pied")))

# %% 5.3) Construisez la table `livraisons` : une ligne par (`livreur_id`, `jour`, `numero_livraison`), calculée sur les seuls points où le livreur est à pied, avec `vehicule_id`, `debut`, `fin`, `duree_min` (nombre de points) et la position moyenne `lon`, `lat`. Combien de lignes contient-elle ?
livraisons = gps.filter(~F.col("dans_vehicule")).groupBy(*cles).agg(
    F.first("vehicule_id").alias("vehicule_id"), F.min("timestamp").alias("debut"),
    F.max("timestamp").alias("fin"), F.count("timestamp").alias("duree_min"),
    F.avg("lon").alias("lon"), F.avg("lat").alias("lat"))
livraisons = materialise(livraisons)
print("Périodes à pied :", livraisons.count())

# %% 5.4) Ajoutez à chaque livraison ses signatures et ses échecs. Un événement `livree` ou `echec` appartient à une livraison quand il a le même livreur, le même jour, et un horodatage compris entre `debut` et `fin`, avec 1 minute de marge de chaque côté : les points GPS sont à la minute, les événements à la seconde.
evenements = (journal.filter(F.col("evenement").isin("livree", "echec"))
    .withColumn("jour", F.to_date("horodatage")))
l, e = livraisons.alias("l"), evenements.alias("e")
condition = ((F.col("l.livreur_id") == F.col("e.livreur_id")) & (F.col("l.jour") == F.col("e.jour"))
    & (F.col("e.horodatage") >= F.col("l.debut") - F.expr("INTERVAL 1 MINUTE"))
    & (F.col("e.horodatage") <= F.col("l.fin") + F.expr("INTERVAL 1 MINUTE")))
livraisons_ev = l.join(e, condition, "left").select("l.*", F.col("e.horodatage").alias("signature"),
    F.col("e.evenement"), F.col("e.commande_id"), F.col("e.client_id"))
livraisons_ev = materialise(livraisons_ev)
# Vérifier que la marge ne rattache pas un événement à plusieurs périodes.
event_keys = ["livreur_id", "jour", "signature", "evenement", "commande_id", "client_id"]
assert livraisons_ev.filter("signature IS NOT NULL").groupBy(*event_keys).count().filter("count > 1").count() == 0
show(livraisons_ev, 5)

# %% 5.5) Combien d'événements `livree` et `echec` du journal ne sont rattachés à aucune livraison ?
attaches = livraisons_ev.filter("signature IS NOT NULL").select(
    "livreur_id", "jour", F.col("signature").alias("horodatage"), "evenement", "commande_id", "client_id")
non_rattaches = evenements.join(attaches, ["livreur_id", "jour", "horodatage", "evenement", "commande_id", "client_id"], "left_anti")
show(non_rattaches.groupBy("evenement").count())

# %% 5.6) Toutes les périodes à pied ne sont pas des livraisons. Ajoutez à `livraisons_ev` une colonne `type` :
dist_entrepot = (livraisons.alias("l").crossJoin(F.broadcast(entrepots.alias("e")))
    .groupBy(*[F.col("l."+c) for c in cles]).agg(
        F.min(haversine(F.col("l.lon"), F.col("l.lat"), F.col("e.lon"), F.col("e.lat"))).alias("distance_entrepot_km")))
comptes_ev = livraisons_ev.groupBy(*cles).agg(F.count("signature").alias("nb_evenements"))
periodes = (livraisons.join(dist_entrepot, cles).join(comptes_ev, cles).withColumn("type",
    F.when(F.col("nb_evenements") > 0, "livraison").when(F.col("distance_entrepot_km") < 0.3, "entrepot").otherwise("pause")))
livraisons_ev = livraisons_ev.join(periodes.select(*cles, "type"), cles)
periodes = materialise(periodes)
# Statistiques par période, sans compter plusieurs fois les livraisons multi-commandes.
show(periodes.groupBy("type").agg(F.count("*").alias("nb_periodes"), F.avg("duree_min").alias("duree_moyenne_min"),
    F.avg(F.hour("debut") + F.minute("debut")/60 + F.second("debut")/3600).alias("heure_moyenne_debut")))

# %% 5.7) Une même livraison peut compter plusieurs événements : plusieurs commandes à la même adresse, remises à pied l'une après l'autre. Combien de livraisons ont 1, 2, 3… événements ? Combien concernent au moins 2 clients différents ?
multi = livraisons_ev.groupBy(*cles).agg(F.count("signature").alias("nb_evenements"), F.countDistinct("client_id").alias("nb_clients"))
show(multi.filter("nb_evenements > 0").groupBy("nb_evenements").count().orderBy("nb_evenements"))
print("Livraisons avec au moins 2 clients :", multi.filter("nb_clients >= 2").count())

# %% 5.8) Ajoutez une colonne `duree_ev_min` à chaque événement : le temps écoulé depuis l'événement précédent de la même livraison, ou depuis le début de la livraison pour le premier. Quelle est la durée moyenne d'une remise signée ? D'un échec ?
w_ev = Window.partitionBy(*cles).orderBy("signature", "commande_id", "evenement")
livraisons_ev = livraisons_ev.withColumn("duree_ev_min", F.when(F.col("signature").isNotNull(),
    (F.col("signature").cast("long") - F.coalesce(F.lag("signature").over(w_ev), F.col("debut")).cast("long"))/60))
# La marge GPS peut produire une première durée légèrement négative ; conserver la valeur mesurée.
livraisons_ev = materialise(livraisons_ev)
show(livraisons_ev.filter("signature IS NOT NULL").groupBy("evenement").agg(F.avg("duree_ev_min").alias("duree_moyenne_min")))

# %% 5.9) Pour chaque livreur : nombre de livraisons signées, nombre d'échecs, nombre de jours travaillés, livraisons signées par jour. Affichez les 10 livreurs qui signent le plus de livraisons par jour.
jours_livreur = gps.groupBy("livreur_id").agg(F.countDistinct("jour").alias("jours_travailles"))
performance = livraisons_ev.groupBy("livreur_id").agg(
    F.sum(F.when(F.col("evenement") == "livree", 1).otherwise(0)).alias("signees"),
    F.sum(F.when(F.col("evenement") == "echec", 1).otherwise(0)).alias("echecs"))
performance = performance.join(jours_livreur, "livreur_id").withColumn("signees_par_jour", F.col("signees")/F.col("jours_travailles"))
show(performance.orderBy(F.desc("signees_par_jour"), "livreur_id"), 10)

# %% 6.1) Ajoutez à `gps` une colonne `distance_km` : la distance depuis le point précédent du même livreur, le même jour (`haversine`). Le premier point de la journée vaut 0.
gps = (gps.withColumn("lon_precedente", F.lag("lon").over(w_jour))
       .withColumn("lat_precedente", F.lag("lat").over(w_jour)))
gps = gps.withColumn("distance_km", F.when(F.col("lon_precedente").isNull(), 0.0)
    .otherwise(haversine("lon_precedente", "lat_precedente", "lon", "lat"))).drop("lon_precedente", "lat_precedente")
gps = gps.persist(StorageLevel.MEMORY_AND_DISK)

# %% 6.2) Kilomètres parcourus sur l'année par chaque véhicule : les 10 premiers, et le total de la flotte.
km_vehicule = gps.groupBy("vehicule_id").agg(F.sum("distance_km").alias("km"))
show(km_vehicule.orderBy(F.desc("km"), "vehicule_id"), 10)
show(km_vehicule.agg(F.sum("km").alias("km_flotte")))

# %% 6.3) Kilomètres parcourus sur l'année par chaque livreur : les 10 premiers.
show(gps.groupBy("livreur_id").agg(F.sum("distance_km").alias("km")).orderBy(F.desc("km"), "livreur_id"), 10)

# %% 6.4) Kilomètres parcourus par jour : moyenne par véhicule-jour, pour chaque entrepôt.
km_jour = gps.groupBy("vehicule_id", "jour").agg(F.sum("distance_km").alias("km"))
show(km_jour.join(vehicule_entrepot, "vehicule_id").groupBy("entrepot").agg(F.avg("km").alias("km_moyen_vehicule_jour")))

# %% 6.5) Distance entre deux livraisons : la somme de `distance_km` de chaque (`livreur_id`, `jour`, `numero_livraison`), c'est-à-dire le trajet qui suit la livraison jusqu'à la suivante. Moyenne et médiane, pour les livraisons de type `livraison`.
trajets = gps.groupBy(*cles).agg(F.sum("distance_km").alias("distance_suivante_km"))
trajets_livraison = trajets.join(periodes.filter("type = 'livraison'").select(*cles), cles)
show(trajets_livraison.agg(F.avg("distance_suivante_km").alias("moyenne_km"),
    F.percentile_approx("distance_suivante_km", 0.5, 10000).alias("mediane_km")))

# %% 7.1) Chiffre d'affaires par mois (mois de la commande).
# CA commandé, y compris les commandes encore en cours ou retournées.
ca_mensuel = commandes.groupBy(F.date_format("horodatage", "yyyy-MM").alias("mois")).agg(F.sum("montant").alias("ca"))
show(ca_mensuel.orderBy("mois"))

# %% 7.2) Panier moyen : montant moyen d'une commande.
show(commandes.agg(F.avg("montant").alias("panier_moyen")))

# %% 7.3) Panier médian.
show(commandes.agg(F.percentile_approx("montant", 0.5, 10000).alias("panier_median")))

# %% 7.4) Top 10 des produits par chiffre d'affaires.
show(lignes.groupBy("produit_id", "nom").agg(F.sum("montant").alias("ca")).orderBy(F.desc("ca"), "produit_id"), 10)

# %% 7.5) Top 10 des produits par quantité vendue.
show(lignes.groupBy("produit_id", "nom").agg(F.sum("quantite").alias("quantite")).orderBy(F.desc("quantite"), "produit_id"), 10)

# %% 7.6) Top 10 des clients par dépense sur l'année.
show(commandes.groupBy("client_id").agg(F.sum("montant").alias("ca")).orderBy(F.desc("ca"), "client_id"), 10)

# %% 7.7) Top 10 des clients par nombre de commandes.
show(commandes.groupBy("client_id").count().orderBy(F.desc("count"), "client_id"), 10)

# %% 8.1) Délai entre la commande et sa livraison, en jours calendaires (date de la signature − date de la commande). Combien de commandes livrées pour chaque délai ?
signatures = journal.filter("evenement = 'livree'").groupBy("commande_id").agg(F.min("horodatage").alias("date_signature"))
delais = commandes.join(signatures, "commande_id", "left").withColumn("delai_jours", F.datediff("date_signature", "horodatage"))
show(delais.filter("date_signature IS NOT NULL").groupBy("delai_jours").count().orderBy("delai_jours"))

# %% 8.2) Part des commandes livrées le lendemain, pour chaque mois de commande.
# Dénominateur : toutes les commandes du mois, même non livrées.
show(delais.groupBy(F.date_format("horodatage", "yyyy-MM").alias("mois")).agg(
    F.avg(F.when(F.col("delai_jours") == 1, 1.0).otherwise(0.0)).alias("part_livree_lendemain")).orderBy("mois"))

# %% 8.3) Construisez la table `suivi` : une ligne par commande, avec `nb_tentatives` (événements `livree` + `echec`), `nb_echecs` et `issue` (`livree`, `retour` ou `en cours`). Combien de commandes pour chaque nombre de tentatives ?
suivi = journal.groupBy("commande_id").agg(
    F.sum(F.when(F.col("evenement").isin("livree", "echec"), 1).otherwise(0)).alias("nb_tentatives"),
    F.sum(F.when(F.col("evenement") == "echec", 1).otherwise(0)).alias("nb_echecs"),
    F.max(F.when(F.col("evenement") == "livree", 1).otherwise(0)).alias("est_livree"),
    F.max(F.when(F.col("evenement") == "retour", 1).otherwise(0)).alias("est_retour"))
suivi = suivi.withColumn("issue", F.when(F.col("est_livree") == 1, "livree")
    .when(F.col("est_retour") == 1, "retour").otherwise("en cours")).drop("est_livree", "est_retour")
show(suivi.groupBy("nb_tentatives").count().orderBy("nb_tentatives"))

# %% 8.4) Motifs d'échec : nombre d'échecs par motif.
show(journal.filter("evenement = 'echec'").groupBy("detail").count().orderBy(F.desc("count")))

# %% 8.5) Top 10 des clients au plus fort taux d'échec (échecs / tentatives), parmi les clients qui ont au moins 10 tentatives.
qualite_client = commandes.select("commande_id", "client_id").join(suivi, "commande_id").groupBy("client_id").agg(
    F.sum("nb_tentatives").alias("tentatives"), F.sum("nb_echecs").alias("echecs"))
qualite_client = qualite_client.withColumn("taux_echec", F.when(F.col("tentatives") > 0, F.col("echecs")/F.col("tentatives")))
show(qualite_client.filter("tentatives >= 10").orderBy(F.desc("taux_echec"), "client_id"), 10)

# %% 9.1) Construisez la table `clients` : `client_id`, `nb_commandes`, `ca` (somme des montants), `panier_moyen`.
clients = commandes.groupBy("client_id").agg(F.count("*").alias("nb_commandes"), F.sum("montant").alias("ca"), F.avg("montant").alias("panier_moyen"))
show(clients, 5)

# %% 9.2) Ajoutez `premiere_commande` et `derniere_commande` (dates).
dates_client = commandes.groupBy("client_id").agg(F.min(F.to_date("horodatage")).alias("premiere_commande"),
    F.max(F.to_date("horodatage")).alias("derniere_commande"))
clients = clients.join(dates_client, "client_id", "left")

# %% 9.3) Ajoutez `lon` et `lat` : la position moyenne des livraisons où le client a signé. Combien de clients n'ont aucune position ?
# Une position par client et période signée, même si plusieurs commandes sont signées sur place.
positions_client = (livraisons_ev.filter("evenement = 'livree'").select("client_id", *cles, "lon", "lat")
    .dropDuplicates(["client_id"] + cles).groupBy("client_id").agg(F.avg("lon").alias("lon"), F.avg("lat").alias("lat")))
clients = clients.join(positions_client, "client_id", "left")
print("Clients sans position :", clients.filter("lon IS NULL OR lat IS NULL").count())

# %% 9.4) Ajoutez `commune` et `code_postal` : la commune dont le centre (`communes.csv`) est le plus proche de la position du client.
proches = (clients.filter("lon IS NOT NULL AND lat IS NOT NULL").alias("c")
    .crossJoin(F.broadcast(communes.alias("m"))).select(F.col("c.client_id"), F.col("m.commune"), F.col("m.code_postal"),
        haversine(F.col("c.lon"), F.col("c.lat"), F.col("m.lon"), F.col("m.lat")).alias("distance_km")))
proches = proches.withColumn("rang", F.row_number().over(Window.partitionBy("client_id").orderBy("distance_km", "commune", "code_postal")))
clients = clients.join(proches.filter("rang = 1").select("client_id", "commune", "code_postal"), "client_id", "left")

# %% 9.5) Les 10 communes qui passent le plus de commandes, avec leur chiffre d'affaires.
show(clients.groupBy("commune", "code_postal").agg(F.sum("nb_commandes").alias("nb_commandes"), F.sum("ca").alias("ca")).orderBy(F.desc("nb_commandes")), 10)

# %% 9.6) Ajoutez `tentatives`, `echecs` et `taux_echec` (à partir de `suivi`, 8.3).
clients = clients.join(qualite_client, "client_id", "left")

# %% 9.7) Ajoutez `categorie_dominante` (la catégorie où le client dépense le plus) et `part_dominante` (part de sa dépense dans cette catégorie).
depenses_categorie = lignes.groupBy("client_id", "categorie").agg(F.sum("montant").alias("ca_categorie"))
dominante = (depenses_categorie.withColumn("rang", F.row_number().over(Window.partitionBy("client_id").orderBy(F.desc("ca_categorie"), "categorie")))
    .filter("rang = 1").select("client_id", F.col("categorie").alias("categorie_dominante"), "ca_categorie"))
clients = clients.join(dominante, "client_id", "left").withColumn("part_dominante", F.col("ca_categorie")/F.col("ca")).drop("ca_categorie")

# %% 9.8) Ajoutez `unites_par_ligne` : la quantité moyenne par ligne de commande.
unites = lignes.groupBy("client_id").agg(F.avg("quantite").alias("unites_par_ligne"))
clients = clients.join(unites, "client_id", "left")

# %% 9.9) Segments de dépense annuelle (`ca`) : moins de 1 000 €, 1 000 à 5 000 €, 5 000 à 20 000 €, 20 000 à 50 000 €, 50 000 € et plus. Ajoutez la colonne `segment`, puis pour chaque segment : nombre de clients, chiffre d'affaires, chiffre d'affaires moyen par client, part du chiffre d'affaires total.
clients = clients.withColumn("segment", F.when(F.col("ca") < 1000, "1 - moins de 1 000 €")
    .when(F.col("ca") < 5000, "2 - 1 000 à 5 000 €").when(F.col("ca") < 20000, "3 - 5 000 à 20 000 €")
    .when(F.col("ca") < 50000, "4 - 20 000 à 50 000 €").otherwise("5 - 50 000 € et plus"))
clients = materialise(clients)
ca_total = commandes.agg(F.sum("montant").alias("ca_total"))
segments = clients.groupBy("segment").agg(F.count("*").alias("nb_clients"), F.sum("ca").alias("ca"), F.avg("ca").alias("ca_moyen"))
show(segments.crossJoin(ca_total).withColumn("part_ca", F.col("ca")/F.col("ca_total")).drop("ca_total").orderBy("segment"))

# %% 9.10) Nouveaux clients par mois (mois de la première commande), en tableau et en graphique.
import matplotlib.pyplot as plt
import seaborn as sns
sns.set_theme(style="whitegrid")
nouveaux = clients.groupBy(F.date_format("premiere_commande", "yyyy-MM").alias("mois")).count().orderBy("mois")
show(nouveaux)
fig, ax = plt.subplots(figsize=(10, 4))
p = nouveaux.toPandas()
ax.bar(p["mois"], p["count"], color="#215c91")
ax.set(xlabel="Mois", ylabel="Nouveaux clients", title="Nouveaux clients par mois")
plt.xticks(rotation=45); fig.tight_layout()
fig.savefig(f"{RESULTATS}/nouveaux_clients.png", dpi=150); plt.show()

# %% 9.11) Pour chaque catégorie dominante : nombre de clients et chiffre d'affaires.
show(clients.groupBy("categorie_dominante").agg(F.count("*").alias("nb_clients"), F.sum("ca").alias("ca")).orderBy(F.desc("ca")))

# %% 9.12) Clients atypiques : les 10 clients dont `unites_par_ligne` est la plus élevée, avec le rapport à la moyenne de tous les clients, leur `ca` et leur `categorie_dominante`.
moyenne_unites = clients.agg(F.avg("unites_par_ligne").alias("moyenne_clients"))
show(clients.crossJoin(moyenne_unites).withColumn("rapport_moyenne", F.col("unites_par_ligne")/F.col("moyenne_clients"))
    .select("client_id", "unites_par_ligne", "rapport_moyenne", "ca", "categorie_dominante")
    .orderBy(F.desc("unites_par_ligne"), "client_id"), 10)

# %% 10.1) Heatmap jour de la semaine × heure du nombre de commandes passées.
commandes_h = commandes.groupBy(((F.dayofweek("horodatage")+5)%7).alias("jour_semaine"), F.hour("horodatage").alias("heure")).count()
heat = commandes_h.toPandas().pivot(index="jour_semaine", columns="heure", values="count").reindex(index=range(7), columns=range(24)).fillna(0)
heat.index = ["Lundi", "Mardi", "Mercredi", "Jeudi", "Vendredi", "Samedi", "Dimanche"]
fig, ax = plt.subplots(figsize=(12, 4))
sns.heatmap(heat, cmap="Blues", vmin=0, ax=ax)
ax.set(title="Commandes par jour et heure", xlabel="Heure", ylabel="Jour")
fig.tight_layout(); fig.savefig(f"{RESULTATS}/commandes_jour_heure.png", dpi=150); plt.show()

# %% 10.2) Carte du nombre de livraisons signées par commune ou arrondissement (`communes.geojson`, carte choroplèthe).
import json
import plotly.express as px
geojson = json.loads(Path(f"{DATA}/communes.geojson").read_text(encoding="utf-8"))
signes_commune = (livraisons_ev.filter("evenement = 'livree'").join(clients.select("client_id", "commune", "code_postal"), "client_id")
    .groupBy("commune", "code_postal").count())
carte = communes.select("commune", "code_postal").distinct().join(signes_commune, ["commune", "code_postal"], "left").fillna({"count": 0}).toPandas()
carte["zone"] = carte["commune"] + "|" + carte["code_postal"]
for feature in geojson["features"]:
    feature["properties"]["zone"] = str(feature["properties"]["commune"]) + "|" + str(feature["properties"]["code_postal"])
fig = px.choropleth(carte, geojson=geojson, locations="zone", featureidkey="properties.zone", color="count",
    color_continuous_scale="Blues", range_color=(0, max(1, carte["count"].max())), hover_name="commune",
    title="Livraisons signées par commune (centre le plus proche)")
fig.update_geos(fitbounds="locations", visible=False)
fig.write_html(f"{RESULTATS}/livraisons_communes.html", include_plotlyjs=True)
fig.show()

# %% 10.3) Heatmap heure × mois de la vitesse moyenne quand le livreur est à bord et que le véhicule roule.
vitesses = gps.filter(F.col("dans_vehicule") & (F.col("vitesse_kmh") > 0)).groupBy(
    F.hour("timestamp").alias("heure"), F.month("timestamp").alias("mois")).agg(F.avg("vitesse_kmh").alias("vitesse"))
heat = vitesses.toPandas().pivot(index="heure", columns="mois", values="vitesse").reindex(index=range(24), columns=range(1, 13))
# Les cases sans observation restent vides (pas une vitesse nulle).
fig, ax = plt.subplots(figsize=(10, 7))
sns.heatmap(heat, cmap="Blues", vmin=0, ax=ax)
ax.set(title="Vitesse moyenne en mouvement (km/h)", xlabel="Mois", ylabel="Heure")
fig.tight_layout(); fig.savefig(f"{RESULTATS}/vitesse_heure_mois.png", dpi=150); plt.show()

# %% 10.4) Treemap du chiffre d'affaires : catégorie → sous-catégorie.
ca_categories = lignes.groupBy("categorie", "sous_categorie").agg(F.sum("montant").alias("ca")).toPandas()
fig = px.treemap(ca_categories, path=["categorie", "sous_categorie"], values="ca", color="ca",
    color_continuous_scale="Blues", range_color=(0, ca_categories["ca"].max()), title="Chiffre d'affaires par catégorie et sous-catégorie")
fig.write_html(f"{RESULTATS}/ca_categories.html", include_plotlyjs=True); fig.show()
