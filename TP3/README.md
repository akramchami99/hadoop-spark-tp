# TP3 - Météo avec Kafka, Spark et HDFS

J'ai pris Paris comme exemple. Le producteur envoie les mesures dans Kafka. Spark attribue un niveau d'alerte à chaque mesure, puis compare les valeurs au profil du mois. Le tableau de bord lit les résultats dans HDFS.

## Résultats pour Paris

Les [12 profils mensuels](resultats/profil.json) regroupent 87 672 observations horaires du 1er janvier 2016 au 31 décembre 2025. Les dates sont en UTC. Les [records](resultats/records.json) correspondent aux données de la grille Open-Meteo aux coordonnées de Paris.

| Mesure | Valeur | Date |
|---|---:|---|
| Température maximale | 40,7 °C | 25 juillet 2019 |
| Température minimale | -10,2 °C | 8 février 2018 |
| Rafale maximale | 28,8 m/s | 3 janvier 2018 |
| Pluie sur une journée | 55,8 mm | 9 octobre 2024 |
| Pluie sur sept jours consécutifs | 93,7 mm | du 27 mai au 2 juin 2016 |

Le 15 décembre 2026 à 13 h UTC, la température était de 12,6 °C pour une moyenne de décembre de 5,92 °C. La différence de +6,68 °C déclenche une [anomalie](resultats/anomalie.json). La température reste inférieure à 25 °C, donc le niveau d'alerte chaleur reste à `level_0`.

## Lancement avec Docker

Depuis le dossier TP3, démarrer les services utiles. Arrêter les autres TP si les ports sont occupés.

```powershell
docker compose build spark-master
docker compose up -d --no-build namenode datanode kafka spark-master spark-worker pyspark-notebook dashboard
docker compose exec namenode hdfs dfsadmin -report
```

Une fois le DataNode actif et Kafka démarré, créer les topics et afficher le premier message.

```powershell
docker compose exec pyspark-notebook python3 meteo.py init
docker compose exec pyspark-notebook python3 meteo.py lire weather_stream --limite 1
```

### Historique et profils

```powershell
docker compose exec pyspark-notebook python3 meteo.py historique --ville Paris --pays France --fin 2025
docker compose exec pyspark-notebook python3 climat.py --fin 2025
```

Le téléchargement reprend à la première année absente. L'option `--force` permet de remplacer les années existantes. Pour ajouter une ville, relancer le producteur historique avec son nom et son pays, puis recalculer les profils avant de lancer le flux.

### Temps réel

Ouvrir trois terminaux dans TP3. Lancer une commande par terminal.

```powershell
docker compose exec pyspark-notebook python3 meteo.py stocker
docker compose exec pyspark-notebook python3 flux.py --fin 2025
docker compose exec pyspark-notebook python3 meteo.py current_weather --ville Paris --pays France
```

Le producteur interroge l'API chaque minute et n'envoie que les nouveaux horaires pendant son exécution. Pour spécifier les coordonnées, ajouter `--coord 48.8566 2.3522` en gardant la ville et le pays correspondants. Pour une seule mesure, lancer le producteur avec `--once` puis le job Spark avec `--once`. Le consommateur accepte aussi le nom d'un topic, par exemple `python3 meteo.py lire weather_anomalies` dans le conteneur.

Ouvrir le [tableau de bord](http://localhost:8501). Les onglets affichent les mesures et les alertes, l'historique, les comparaisons et les anomalies. Les courbes en direct se remplissent au fil des relevés. Les autres interfaces sont [Spark](http://localhost:8080), [HDFS](http://localhost:9870) et [JupyterLab](http://localhost:8888).

Arrêter les commandes avec Ctrl+C puis utiliser `docker compose stop`. Pour reprendre, utiliser `docker compose start` et relancer les trois commandes. Garder le conteneur Kafka pour conserver les offsets associés aux checkpoints Spark dans HDFS.

## Répartition des exercices

| Exercices | Fichier | Travail réalisé |
|---|---|---|
| 1 à 3 et 6 | [meteo.py](work/meteo.py) | Création des topics, message Hello Kafka, consommateur et météo par coordonnées ou géocodage |
| 4 et 5 | [flux.py](work/flux.py) | Transformation du flux et fenêtres de 5 minutes décalées d'une minute par ville et pays |
| 7 et 9 | [meteo.py](work/meteo.py) | Archivage des alertes et transfert des données horaires par blocs dans Kafka puis HDFS |
| 8 et interface finale | [dashboard.py](work/dashboard.py) | Courbes, alertes par niveau, code météo dominant par pays, records et anomalies |
| 10 à 12 | [climat.py](work/climat.py) | Records et profils sur 12 mois avec moyennes, extrema, écarts-types, médianes et quartiles |
| 13 | [flux.py](work/flux.py) | Jointure du flux avec le profil par pays, ville et mois, publication des anomalies |

## Choix de calcul

- Le vent est demandé en m/s. Le niveau 1 va de 10 à 20 m/s inclus pour le vent et de 25 à 35 °C inclus pour la chaleur. Au-dessus, le niveau passe à 2. En dessous, il reste à 0.
- Une mesure peut compter deux alertes dans une fenêtre. La probabilité mensuelle compte une seule fois chaque heure avec au moins une alerte. Les fenêtres se recouvrent, donc leurs totaux ne s'additionnent pas.
- Les profils exigent douze mois, des mesures renseignées, une température entre -50 et 60 °C et un vent entre 0 et 60 m/s.
- Une anomalie correspond à un écart absolu de température supérieur à 5 °C ou à un vent supérieur à la moyenne plus deux écarts-types. Pour la fréquence, j'ai choisi un écart supérieur à 20 points entre le taux du jour et le taux historique du mois, à partir de huit mesures. Ce seuil est une règle pédagogique.
- Les topics sont `weather_stream`, `weather_transformed`, `weather_windows`, `weather_history_raw`, `weather_records` et `weather_anomalies`. Les chemins avec des barres obliques sont réservés à HDFS. Sous `/hdfs-data/{pays}/{ville}/`, on retrouve les mesures, les alertes, les agrégats, les archives, les records, les profils et les anomalies. L'année du profil enrichi désigne la dernière année de la décennie. Les fichiers HDFS contiennent un objet JSON par ligne.
- En cas de reprise après une interruption entre l'écriture et la validation d'un lot, un message peut être rejoué. Les graphiques dédupliquent les lignes identiques.

Sources des données [Open-Meteo](https://open-meteo.com/en/docs), [géocodage](https://open-meteo.com/en/docs/geocoding-api) et [archives](https://open-meteo.com/en/docs/historical-weather-api), sous [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/).
