# TP1 - Pages vues de Wikipédia

Le programme [jobs/pages_fr.py](jobs/pages_fr.py) répond aux quatre questions du sujet avec l'API RDD de Spark.

Je garde uniquement les projets `fr` et `fr.m`, puis j'exclus la page `-` et les titres contenant `:`. Un `reduceByKey` additionne ensuite les vues de chaque article sur les 24 heures et les deux projets. Le RDD obtenu est mis en cache car il sert aux quatre questions.

## Lancement

Depuis le dossier `TP1`, avec Docker Desktop démarré :

```powershell
python telecharger.py 20261101
New-Item -ItemType Directory -Force data/spark-events
docker compose -f docker-compose.1w.yml up -d
docker exec crunch-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /work/jobs/pages_fr.py 20261101
```

Le job est soumis au cluster, sans utiliser `local[*]`. Les 24 fichiers horaires doivent être présents avant le calcul. Le fichier `docker-compose.1w.yml` correspond au cluster à un worker indiqué dans le sujet ; le fichier Compose fourni au départ est aussi conservé.

Pour arrêter le cluster :

```powershell
docker compose -f docker-compose.1w.yml down
```

## Résultats

Pour le 1er novembre 2026, on obtient **1 208 051 pages distinctes** et **17 403 080 vues**. Le top 10 et les résultats par nombre de mots sont dans [validation/resultats.md](validation/resultats.md).

Les résultats ont été comparés à une lecture des 24 fichiers sans Spark.
