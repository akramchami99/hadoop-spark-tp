# TP2 - Commandes et livraisons

Le travail est dans [notebooks/exercice_livraisons.ipynb](notebooks/exercice_livraisons.ipynb). Les cellules suivent les questions du sujet, avec les calculs, les sorties et quelques remarques pour expliquer la méthode. La proposition MongoDB est à la fin du notebook.

## Lancement

Depuis le dossier `TP2`, avec Docker Desktop démarré :

```powershell
docker compose build spark-master
docker compose up -d --no-build
```

Ouvrir [JupyterLab](http://localhost:8888), puis le notebook et lancer les cellules dans l'ordre. Spark utilise le cluster `spark://spark-master:7077`. Les données sont montées dans `/work/data`.

Pour arrêter :

```powershell
docker compose down
```

## Méthode

Les fichiers CSV sont lus avec des schémas explicites. Les fenêtres servent à retrouver les événements précédents, les changements d'état du livreur et les distances entre points GPS. Les jointures permettent ensuite de relier les commandes, les livraisons et les clients.

Quelques choix pour les calculs :

- Le CA correspond aux commandes passées, y compris celles qui sont retournées ou encore en cours.
- Les dates sont interprétées dans le fuseau `Europe/Paris`.
- Une période à pied n'est comptée qu'une fois dans les moyennes, même si plusieurs commandes y sont remises.
- La commune d'un client est déterminée par le centre le plus proche, comme demandé en 9.4.
- Les médianes sont calculées avec `percentile_approx`.

## Résultats

Les fichiers contiennent **271 617 commandes**, **8 000 clients** et **5 174 905 points GPS**. Le CA commandé est de **56 321 837,95 €**. On retrouve trois entrepôts de 24 véhicules chacun. Tous les événements de livraison et d'échec ont été rattachés à une période GPS.

Les tableaux détaillés sont dans le notebook et dans [validation/resultats.md](validation/resultats.md). Les graphiques sont aussi exportés dans `resultats/`.

L'export Python du notebook est disponible dans [jobs/livraisons.py](jobs/livraisons.py).
