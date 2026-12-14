# TP2 - Résultats de l’exécution
Exécution complète sur Spark 3.5.7 en cluster, sur les CSV fournis.

| Indicateur | Résultat |
| --- | ---: |
| Commandes | 271 617 |
| Clients | 8 000 |
| Livreurs | 90 |
| Véhicules | 72 |
| Entrepôts | 3 (24 véhicules chacun) |
| Points GPS | 5 174 905 |
| Lignes de commande | 4 779 049 |
| CA commandé | 56 321 837,95 € |
| Commandes livrées | 268 682 |
| Commandes abandonnées | 1 194 |
| Commandes encore en cours | 1 741 |
| Périodes à pied | 273 593 |
| Périodes avec livraison ou échec | 246 258 |
| Événements non rattachés au GPS | 0 |

Les tableaux détaillés sont enregistrés ci-dessous et dans le notebook. Les graphiques sont intégrés au notebook et exportés dans `resultats/`. Les valeurs flottantes des tableaux conservent la précision affichée par Spark.

## 1.2) Définissez un schéma explicite (`StructType`) pour chacun des 4 fichiers CSV, puis chargez `produits.csv`, `commandes.csv`, `communes.csv` et **tous** les fichiers GPS en une seule lecture (`vehicules/*/*.csv`). Les horodatages doivent être de type `timestamp`, `dans_vehicule` de type `boolean`, les nombres de type `double`.

```text
produits 233
journal 846535
communes 142
gps 5174905
```

## 1.3) L'identifiant du véhicule n'est pas une colonne des fichiers GPS : il est dans le chemin du fichier. Ajoutez une colonne `vehicule_id` (fonction `F.input_file_name()`), et une colonne `jour` (la date du point).

```text
+-------------------+----------+--------+---------+-----------+-------------+---------+-----------+----------+
|timestamp          |livreur_id|lon     |lat      |vitesse_kmh|dans_vehicule|charge_kg|vehicule_id|jour      |
+-------------------+----------+--------+---------+-----------+-------------+---------+-----------+----------+
|2025-10-01 07:40:00|L001      |2.277083|48.936735|0.0        |false        |2581.6   |V18        |2025-10-01|
|2025-10-01 07:41:00|L001      |2.277083|48.936735|0.0        |false        |2581.6   |V18        |2025-10-01|
|2025-10-01 07:42:00|L001      |2.277084|48.936734|0.0        |false        |2581.6   |V18        |2025-10-01|
|2025-10-01 07:43:00|L001      |2.277083|48.936734|0.0        |false        |2581.6   |V18        |2025-10-01|
|2025-10-01 07:44:00|L001      |2.277084|48.936733|0.0        |false        |2581.6   |V18        |2025-10-01|
+-------------------+----------+--------+---------+-----------+-------------+---------+-----------+----------+
only showing top 5 rows
```

## 2.1) Combien y a-t-il de commandes, de clients, de livreurs et de véhicules ?

```text
+---------+-------+--------+
|commandes|clients|livreurs|
+---------+-------+--------+
|271617   |8000   |90      |
+---------+-------+--------+

+---------+
|vehicules|
+---------+
|72       |
+---------+
```

## 2.2) Comptez les événements du journal par type.

```text
+---------+------+
|evenement|count |
+---------+------+
|chargee  |286862|
|commande |271617|
|echec    |11220 |
|livree   |268682|
|reportee |6960  |
|retour   |1194  |
+---------+------+
```

## 2.3) Pour chaque commande, comptez ses événements `chargee`. Combien de commandes ont été chargées 0, 1, 2, 3… fois ?

```text
+--------------+------+
|nb_chargements|count |
+--------------+------+
|0             |1637  |
|1             |254229|
|2             |14673 |
|3             |1026  |
|4             |51    |
|5             |1     |
+--------------+------+
```

## 2.4) Pour chaque événement `chargee`, trouvez l'événement qui le précède dans la vie de la même commande. Comptez les `chargee` par événement précédent.

```text
+---------+------+
|precedent|count |
+---------+------+
|commande |269980|
|echec    |9950  |
|reportee |6932  |
+---------+------+
```

## 2.5) Au 31/12/2025, combien de commandes ne sont pas livrées ? Séparez les commandes abandonnées (événement `retour`) des commandes encore en cours.

```text
+----------+-----+
|statut    |count|
+----------+-----+
|abandonnee|1194 |
|en cours  |1741 |
+----------+-----+
```

## 3.1) Les produits d'une commande sont dans la colonne `detail` de l'événement `commande`. Construisez la table `lignes` : une ligne par produit commandé, avec `commande_id`, `client_id`, `horodatage`, `produit_id`, `quantite`.

```text
+-----------+---------+-------------------+----------+--------+
|commande_id|client_id|horodatage         |produit_id|quantite|
+-----------+---------+-------------------+----------+--------+
|C0000001   |CL05658  |2025-01-01 00:03:44|P0037     |5.0     |
|C0000001   |CL05658  |2025-01-01 00:03:44|P0063     |1.0     |
|C0000001   |CL05658  |2025-01-01 00:03:44|P0019     |2.0     |
|C0000001   |CL05658  |2025-01-01 00:03:44|P0067     |1.0     |
|C0000001   |CL05658  |2025-01-01 00:03:44|P0069     |2.0     |
+-----------+---------+-------------------+----------+--------+
only showing top 5 rows
```

## 3.2) Ajoutez à `lignes` les colonnes du catalogue et le `montant` de chaque ligne. Construisez la table `commandes` : une ligne par commande, avec `montant`, `poids_kg` et `nb_lignes`.

```text
+-----------+---------+-------------------+------------------+-----------------+---------+
|commande_id|client_id|horodatage         |montant           |poids_kg         |nb_lignes|
+-----------+---------+-------------------+------------------+-----------------+---------+
|C0000016   |CL04943  |2025-01-01 03:17:31|296.65            |66.68            |38       |
|C0000017   |CL05325  |2025-01-01 03:58:08|21.5              |11.15            |6        |
|C0000021   |CL05353  |2025-01-01 06:07:52|193.20000000000002|42.14            |26       |
|C0000029   |CL03767  |2025-01-01 07:28:01|159.1             |68.75999999999999|24       |
|C0000034   |CL07443  |2025-01-01 07:50:51|100.09999999999997|39.06            |18       |
+-----------+---------+-------------------+------------------+-----------------+---------+
only showing top 5 rows
```

## 4.1) Pour chaque véhicule et chaque jour, gardez le premier et le dernier point GPS. Arrondissez leurs coordonnées à 0,01° et comptez les journées par position arrondie. Combien d'entrepôts y a-t-il ?

```text
+-----+-----+-----+
|lon_r|lat_r|count|
+-----+-----+-----+
|2.28 |48.94|3208 |
|2.35 |48.75|2967 |
|2.45 |48.91|4217 |
+-----+-----+-----+

+-----+-----+-----+
|lon_r|lat_r|count|
+-----+-----+-----+
|2.28 |48.94|3208 |
|2.35 |48.75|2967 |
|2.45 |48.91|4217 |
+-----+-----+-----+

Entrepôts : 3
```

## 4.2) Construisez la table `entrepots` (`entrepot`, `lon`, `lat`) : `E1`, `E2`… par longitude croissante, position = moyenne des premiers points. Construisez la table `vehicule_entrepot` (`vehicule_id`, `entrepot`) et comptez les véhicules par entrepôt.

```text
+--------+------------------+------------------+
|entrepot|lon               |lat               |
+--------+------------------+------------------+
|E1      |2.277068913341646 |48.93671290461345 |
|E2      |2.3515135942028986|48.747046985844285|
|E3      |2.4489591059995264|48.906701645482585|
+--------+------------------+------------------+

+--------+-----+
|entrepot|count|
+--------+-----+
|E1      |24   |
|E2      |24   |
|E3      |24   |
+--------+-----+
```

## 5.1) Ajoutez à `gps` une colonne `changement` : 1 si le livreur vient de descendre du véhicule (point précédent du même livreur, le même jour, `dans_vehicule = true` ; point courant `false`), 0 sinon. Le premier point de la journée vaut 0.

```text
+-------------------+----------+--------+---------+-----------+-------------+---------+-----------+----------+----------+
|timestamp          |livreur_id|lon     |lat      |vitesse_kmh|dans_vehicule|charge_kg|vehicule_id|jour      |changement|
+-------------------+----------+--------+---------+-----------+-------------+---------+-----------+----------+----------+
|2025-01-06 09:54:00|L001      |2.311953|48.871389|0.0        |false        |1143.9   |V10        |2025-01-06|1         |
|2025-01-06 10:00:00|L001      |2.313447|48.870848|0.0        |false        |1089.1   |V10        |2025-01-06|1         |
|2025-01-06 10:09:00|L001      |2.316012|48.872919|0.0        |false        |1085.5   |V10        |2025-01-06|1         |
|2025-01-06 10:23:00|L001      |2.325412|48.874465|0.0        |false        |959.0    |V10        |2025-01-06|1         |
|2025-01-06 10:36:00|L001      |2.32844 |48.866695|0.0        |false        |916.7    |V10        |2025-01-06|1         |
|2025-01-06 10:54:00|L001      |2.337183|48.866435|0.0        |false        |915.7    |V10        |2025-01-06|1         |
|2025-01-06 11:12:00|L001      |2.317523|48.857452|0.0        |false        |874.0    |V10        |2025-01-06|1         |
|2025-01-06 11:38:00|L001      |2.317717|48.850169|0.0        |false        |840.6    |V10        |2025-01-06|1         |
|2025-01-06 12:02:00|L001      |2.312056|48.845401|0.0        |false        |530.9    |V10        |2025-01-06|1         |
|2025-01-06 12:15:00|L001      |2.305215|48.854413|0.0        |false        |496.5    |V10        |2025-01-06|1         |
|2025-01-06 13:04:00|L001      |2.298876|48.845968|0.0        |false        |496.5    |V10        |2025-01-06|1         |
|2025-01-06 13:42:00|L001      |2.326214|48.891988|0.0        |false        |218.3    |V10        |2025-01-06|1         |
|2025-01-06 13:53:00|L001      |2.324882|48.892465|0.0        |false        |195.5    |V10        |2025-01-06|1         |
|2025-01-06 14:30:00|L001      |2.318646|48.943696|0.0        |false        |101.8    |V10        |2025-01-06|1         |
|2025-01-06 14:52:00|L001      |2.174799|48.890474|0.0        |false        |73.2     |V10        |2025-01-06|1         |
|2025-01-06 15:11:00|L001      |2.277145|48.936768|0.0        |false        |0.0      |V10        |2025-01-06|1         |
+-------------------+----------+--------+---------+-----------+-------------+---------+-----------+----------+----------+
```

## 5.2) Ajoutez une colonne `numero_livraison` : la somme cumulée de `changement` pour chaque livreur et chaque jour. Elle vaut 0 au chargement du matin.

```text
+----------------+-------------------+-------------------+--------------+
|numero_livraison|debut              |fin                |minutes_a_pied|
+----------------+-------------------+-------------------+--------------+
|9               |2025-01-06 12:02:00|2025-01-06 12:14:00|4             |
|11              |2025-01-06 13:04:00|2025-01-06 13:41:00|8             |
|14              |2025-01-06 14:30:00|2025-01-06 14:51:00|3             |
|3               |2025-01-06 10:09:00|2025-01-06 10:22:00|10            |
|4               |2025-01-06 10:23:00|2025-01-06 10:35:00|4             |
|6               |2025-01-06 10:54:00|2025-01-06 11:11:00|4             |
|13              |2025-01-06 13:53:00|2025-01-06 14:29:00|10            |
|2               |2025-01-06 10:00:00|2025-01-06 10:08:00|7             |
|12              |2025-01-06 13:42:00|2025-01-06 13:52:00|9             |
|7               |2025-01-06 11:12:00|2025-01-06 11:37:00|18            |
|5               |2025-01-06 10:36:00|2025-01-06 10:53:00|8             |
|8               |2025-01-06 11:38:00|2025-01-06 12:01:00|17            |
|15              |2025-01-06 14:52:00|2025-01-06 15:10:00|9             |
|0               |2025-01-06 07:43:00|2025-01-06 09:53:00|44            |
|1               |2025-01-06 09:54:00|2025-01-06 09:59:00|4             |
|10              |2025-01-06 12:15:00|2025-01-06 13:03:00|42            |
|16              |2025-01-06 15:11:00|2025-01-06 15:23:00|13            |
+----------------+-------------------+-------------------+--------------+
```

## 5.3) Construisez la table `livraisons` : une ligne par (`livreur_id`, `jour`, `numero_livraison`), calculée sur les seuls points où le livreur est à pied, avec `vehicule_id`, `debut`, `fin`, `duree_min` (nombre de points) et la position moyenne `lon`, `lat`. Combien de lignes contient-elle ?

```text
Périodes à pied : 273593
```

## 5.4) Ajoutez à chaque livraison ses signatures et ses échecs. Un événement `livree` ou `echec` appartient à une livraison quand il a le même livreur, le même jour, et un horodatage compris entre `debut` et `fin`, avec 1 minute de marge de chaque côté : les points GPS sont à la minute, les événements à la seconde.

```text
+----------+----------+----------------+-----------+-------------------+-------------------+---------+------------------+------------------+-------------------+---------+-----------+---------+
|livreur_id|jour      |numero_livraison|vehicule_id|debut              |fin                |duree_min|lon               |lat               |signature          |evenement|commande_id|client_id|
+----------+----------+----------------+-----------+-------------------+-------------------+---------+------------------+------------------+-------------------+---------+-----------+---------+
|L001      |2025-01-16|0               |V02        |2025-01-16 07:38:00|2025-01-16 08:10:00|33       |2.277061090909092 |48.93669360606062 |NULL               |NULL     |NULL       |NULL     |
|L001      |2025-01-16|1               |V02        |2025-01-16 08:52:00|2025-01-16 08:59:00|8        |2.194079125       |48.87026425000001 |2025-01-16 08:54:02|livree   |C0006959   |CL00919  |
|L001      |2025-01-16|2               |V02        |2025-01-16 09:08:00|2025-01-16 09:13:00|6        |2.1927183333333335|48.86713183333333 |2025-01-16 09:09:57|livree   |C0007119   |CL03829  |
|L001      |2025-01-16|3               |V02        |2025-01-16 09:19:00|2025-01-16 09:27:00|9        |2.1882567777777777|48.867216888888876|2025-01-16 09:24:57|livree   |C0007139   |CL02023  |
|L001      |2025-01-16|4               |V02        |2025-01-16 09:35:00|2025-01-16 09:40:00|6        |2.1917623333333336|48.87345116666666 |2025-01-16 09:36:40|livree   |C0007382   |CL05985  |
+----------+----------+----------------+-----------+-------------------+-------------------+---------+------------------+------------------+-------------------+---------+-----------+---------+
only showing top 5 rows
```

## 5.5) Combien d'événements `livree` et `echec` du journal ne sont rattachés à aucune livraison ?

```text
+---------+-----+
|evenement|count|
+---------+-----+
+---------+-----+
```

## 5.6) Toutes les périodes à pied ne sont pas des livraisons. Ajoutez à `livraisons_ev` une colonne `type` :

```text
+---------+-----------+------------------+-------------------+
|type     |nb_periodes|duree_moyenne_min |heure_moyenne_debut|
+---------+-----------+------------------+-------------------+
|entrepot |22368      |27.21244635193133 |11.679572007629945 |
|livraison|246258     |8.317918605689968 |12.188622366244624 |
|pause    |4967       |37.496074088987314|12.354566807596807 |
+---------+-----------+------------------+-------------------+
```

## 5.7) Une même livraison peut compter plusieurs événements : plusieurs commandes à la même adresse, remises à pied l'une après l'autre. Combien de livraisons ont 1, 2, 3… événements ? Combien concernent au moins 2 clients différents ?

```text
+-------------+------+
|nb_evenements|count |
+-------------+------+
|1            |217538|
|2            |24873 |
|3            |3053  |
|4            |592   |
|5            |155   |
|6            |29    |
|7            |8     |
|8            |5     |
|9            |4     |
|10           |1     |
+-------------+------+

Livraisons avec au moins 2 clients : 12536
```

## 5.8) Ajoutez une colonne `duree_ev_min` à chaque événement : le temps écoulé depuis l'événement précédent de la même livraison, ou depuis le début de la livraison pour le premier. Quelle est la durée moyenne d'une remise signée ? D'un échec ?

```text
+---------+------------------+
|evenement|duree_moyenne_min |
+---------+------------------+
|livree   |4.240630001265437 |
|echec    |2.0239512774806885|
+---------+------------------+
```

## 5.9) Pour chaque livreur : nombre de livraisons signées, nombre d'échecs, nombre de jours travaillés, livraisons signées par jour. Affichez les 10 livreurs qui signent le plus de livraisons par jour.

```text
+----------+-------+------+----------------+------------------+
|livreur_id|signees|echecs|jours_travailles|signees_par_jour  |
+----------+-------+------+----------------+------------------+
|L076      |468    |24    |15              |31.2              |
|L089      |804    |42    |26              |30.923076923076923|
|L070      |543    |28    |18              |30.166666666666668|
|L086      |713    |26    |24              |29.708333333333332|
|L081      |615    |18    |21              |29.285714285714285|
|L072      |490    |21    |17              |28.823529411764707|
|L079      |459    |16    |16              |28.6875           |
|L085      |715    |36    |25              |28.6              |
|L080      |457    |18    |16              |28.5625           |
|L082      |451    |19    |16              |28.1875           |
+----------+-------+------+----------------+------------------+
only showing top 10 rows
```

## 6.2) Kilomètres parcourus sur l'année par chaque véhicule : les 10 premiers, et le total de la flotte.

```text
+-----------+------------------+
|vehicule_id|km                |
+-----------+------------------+
|V36        |17442.24339183078 |
|V35        |17182.57908509517 |
|V21        |17031.269570811823|
|V20        |16900.65573624631 |
|V34        |16864.604456958496|
|V19        |16024.787595436625|
|V41        |15516.088329702518|
|V40        |15488.454323375343|
|V54        |15379.721872070424|
|V53        |15358.673978261877|
+-----------+------------------+
only showing top 10 rows

+------------------+
|km_flotte         |
+------------------+
|521788.51360492763|
+------------------+
```

## 6.3) Kilomètres parcourus sur l'année par chaque livreur : les 10 premiers.

```text
+----------+-----------------+
|livreur_id|km               |
+----------+-----------------+
|L055      |9734.637686378726|
|L056      |9594.92360453386 |
|L064      |9511.06984637281 |
|L057      |9463.417185483007|
|L051      |9446.30804601416 |
|L050      |9364.561911280272|
|L058      |9318.67956745551 |
|L047      |9235.18549079882 |
|L059      |9225.778117781996|
|L060      |9152.323389720634|
+----------+-----------------+
only showing top 10 rows
```

## 6.4) Kilomètres parcourus par jour : moyenne par véhicule-jour, pour chaque entrepôt.

```text
+--------+----------------------+
|entrepot|km_moyen_vehicule_jour|
+--------+----------------------+
|E1      |45.82876665526147     |
|E2      |55.769985591559816    |
|E3      |49.63250721477028     |
+--------+----------------------+
```

## 6.5) Distance entre deux livraisons : la somme de `distance_km` de chaque (`livreur_id`, `jour`, `numero_livraison`), c'est-à-dire le trajet qui suit la livraison jusqu'à la suivante. Moyenne et médiane, pour les livraisons de type `livraison`.

```text
+------------------+------------------+
|moyenne_km        |mediane_km        |
+------------------+------------------+
|1.5657429340171396|0.8440707401891885|
+------------------+------------------+
```

## 7.1) Chiffre d'affaires par mois (mois de la commande).

```text
+-------+------------------+
|mois   |ca                |
+-------+------------------+
|2025-01|3330814.2499999995|
|2025-02|3251159.9499999997|
|2025-03|3775388.3000000003|
|2025-04|3966928.4500000007|
|2025-05|4194991.2         |
|2025-06|4410672.05        |
|2025-07|4226598.299999998 |
|2025-08|3525075.4499999997|
|2025-09|5566650.699999998 |
|2025-10|5299971.400000001 |
|2025-11|6523520.499999996 |
|2025-12|8250067.399999999 |
+-------+------------------+
```

## 7.2) Panier moyen : montant moyen d'une commande.

```text
+-----------------+
|panier_moyen     |
+-----------------+
|207.3575584370636|
+-----------------+
```

## 7.3) Panier médian.

```text
+------------------+
|panier_median     |
+------------------+
|122.79999999999998|
+------------------+
```

## 7.4) Top 10 des produits par chiffre d'affaires.

```text
+----------+-----------------------+------------------+
|produit_id|nom                    |ca                |
+----------+-----------------------+------------------+
|P0096     |Café en grains 6x1 kg  |2247675.0         |
|P0049     |Lait demi-écrémé 6x1 L |1621428.7999996564|
|P0097     |Dosettes café x150     |1384866.0         |
|P0057     |Comté 12 mois 250 g    |1300460.0000002356|
|P0098     |Gobelets carton x1000  |1141788.0         |
|P0018     |Café en grains 1 kg    |1135793.400000121 |
|P0083     |Eau gazeuse 6x1 L      |1129588.2000000882|
|P0150     |Cartouche d'encre noire|1045053.0000000547|
|P0065     |Pavés de saumon x2     |1043281.9000000783|
|P0068     |Oranges 2 kg           |1038729.9000001088|
+----------+-----------------------+------------------+
only showing top 10 rows
```

## 7.5) Top 10 des produits par quantité vendue.

```text
+----------+---------------------+--------+
|produit_id|nom                  |quantite|
+----------+---------------------+--------+
|P0082     |Eau minérale 6x1,5 L |290586.0|
|P0084     |Eau de source 6x50 cl|289794.0|
|P0083     |Eau gazeuse 6x1 L    |289638.0|
|P0048     |Lait demi-écrémé 1 L |269998.0|
|P0070     |Carottes 1 kg        |268828.0|
|P0058     |Mozzarella 125 g     |268634.0|
|P0076     |Citrons x4           |268581.0|
|P0073     |Salade batavia       |268435.0|
|P0053     |Crème fraîche 20 cl  |268346.0|
|P0069     |Tomates grappe 1 kg  |268067.0|
+----------+---------------------+--------+
only showing top 10 rows
```

## 7.6) Top 10 des clients par dépense sur l'année.

```text
+---------+------------------+
|client_id|ca                |
+---------+------------------+
|CL00034  |436778.7          |
|CL03089  |357505.4000000001 |
|CL02239  |244599.89999999997|
|CL05203  |212285.50000000003|
|CL04015  |204201.8          |
|CL03099  |183802.69999999998|
|CL07784  |124598.04999999999|
|CL03672  |112956.84999999999|
|CL05722  |109450.84999999999|
|CL02517  |92314.6           |
+---------+------------------+
only showing top 10 rows
```

## 7.7) Top 10 des clients par nombre de commandes.

```text
+---------+-----+
|client_id|count|
+---------+-----+
|CL02239  |64   |
|CL03053  |61   |
|CL04015  |60   |
|CL05203  |59   |
|CL03672  |57   |
|CL07784  |55   |
|CL02517  |54   |
|CL06092  |53   |
|CL05722  |51   |
|CL06965  |50   |
+---------+-----+
only showing top 10 rows
```

## 8.1) Délai entre la commande et sa livraison, en jours calendaires (date de la signature − date de la commande). Combien de commandes livrées pour chaque délai ?

```text
+-----------+------+
|delai_jours|count |
+-----------+------+
|1          |198280|
|2          |53588 |
|3          |12435 |
|4          |3168  |
|5          |923   |
|6          |201   |
|7          |67    |
|8          |9     |
|9          |7     |
|10         |4     |
+-----------+------+
```

## 8.2) Part des commandes livrées le lendemain, pour chaque mois de commande.

```text
+-------+---------------------+
|mois   |part_livree_lendemain|
+-------+---------------------+
|2025-01|0.7951315952057334   |
|2025-02|0.7950047423332279   |
|2025-03|0.7641341774963901   |
|2025-04|0.7293244949494949   |
|2025-05|0.6982955108512536   |
|2025-06|0.7522810003309224   |
|2025-07|0.7632072297264818   |
|2025-08|0.7524560339599757   |
|2025-09|0.7747973975573564   |
|2025-10|0.7611857488209884   |
|2025-11|0.604104465885163    |
|2025-12|0.692216836044194    |
+-------+---------------------+
```

## 8.3) Construisez la table `suivi` : une ligne par commande, avec `nb_tentatives` (événements `livree` + `echec`), `nb_echecs` et `issue` (`livree`, `retour` ou `en cours`). Combien de commandes pour chaque nombre de tentatives ?

```text
+-------------+------+
|nb_tentatives|count |
+-------------+------+
|0            |1663  |
|1            |260399|
|2            |9162  |
|3            |393   |
+-------------+------+
```

## 8.4) Motifs d'échec : nombre d'échecs par motif.

```text
+----------------+-----+
|detail          |count|
+----------------+-----+
|absent          |8697 |
|acces_impossible|1372 |
|refus           |1151 |
+----------------+-----+
```

## 8.5) Top 10 des clients au plus fort taux d'échec (échecs / tentatives), parmi les clients qui ont au moins 10 tentatives.

```text
+---------+----------+------+-------------------+
|client_id|tentatives|echecs|taux_echec         |
+---------+----------+------+-------------------+
|CL06349  |78        |39    |0.5                |
|CL05794  |73        |34    |0.4657534246575342 |
|CL04500  |69        |32    |0.463768115942029  |
|CL01308  |74        |33    |0.44594594594594594|
|CL02052  |72        |32    |0.4444444444444444 |
|CL04097  |67        |29    |0.43283582089552236|
|CL07039  |64        |25    |0.390625           |
|CL00327  |67        |26    |0.3880597014925373 |
|CL06732  |14        |4     |0.2857142857142857 |
|CL07431  |16        |4     |0.25               |
+---------+----------+------+-------------------+
only showing top 10 rows
```

## 9.1) Construisez la table `clients` : `client_id`, `nb_commandes`, `ca` (somme des montants), `panier_moyen`.

```text
+---------+------------+------------------+------------------+
|client_id|nb_commandes|ca                |panier_moyen      |
+---------+------------+------------------+------------------+
|CL01116  |44          |1564.3500000000001|35.55340909090909 |
|CL03079  |42          |2559.2            |60.93333333333333 |
|CL07267  |45          |1340.4500000000003|29.787777777777784|
|CL07978  |46          |5510.7            |119.79782608695652|
|CL04029  |45          |7956.6            |176.81333333333333|
+---------+------------+------------------+------------------+
only showing top 5 rows
```

## 9.3) Ajoutez `lon` et `lat` : la position moyenne des livraisons où le client a signé. Combien de clients n'ont aucune position ?

```text
Clients sans position : 0
```

## 9.5) Les 10 communes qui passent le plus de commandes, avec leur chiffre d'affaires.

```text
+------------------------+-----------+------------+------------------+
|commune                 |code_postal|nb_commandes|ca                |
+------------------------+-----------+------------+------------------+
|Paris 15e Arrondissement|75015      |8502        |1766454.9499999997|
|Paris 11e Arrondissement|75011      |8440        |2174361.299999999 |
|Paris 13e Arrondissement|75013      |7072        |1404475.0000000005|
|Paris 19e Arrondissement|75019      |6727        |1468068.4499999997|
|Paris 18e Arrondissement|75018      |5952        |1405370.0         |
|Paris 14e Arrondissement|75014      |5557        |1146159.1999999995|
|Paris 20e Arrondissement|75020      |5517        |1061663.9         |
|Paris 16e Arrondissement|75016;75116|4965        |1123763.3499999999|
|Aubervilliers           |93300      |4499        |814918.8500000001 |
|Paris 17e Arrondissement|75017      |4436        |886341.65         |
+------------------------+-----------+------------+------------------+
only showing top 10 rows
```

## 9.9) Segments de dépense annuelle (`ca`) : moins de 1 000 €, 1 000 à 5 000 €, 5 000 à 20 000 €, 20 000 à 50 000 €, 50 000 € et plus. Ajoutez la colonne `segment`, puis pour chaque segment : nombre de clients, chiffre d'affaires, chiffre d'affaires moyen par client, part du chiffre d'affaires total.

```text
+---------------------+----------+--------------------+------------------+--------------------+
|segment              |nb_clients|ca                  |ca_moyen          |part_ca             |
+---------------------+----------+--------------------+------------------+--------------------+
|1 - moins de 1 000 € |598       |381647.55000000005  |638.2066053511707 |0.006776191329885404|
|2 - 1 000 à 5 000 €  |3794      |1.0140538099999998E7|2672.782841328413 |0.18004629232807226 |
|3 - 5 000 à 20 000 € |3065      |2.72383904E7        |8886.913670473083 |0.48362041068654515 |
|4 - 20 000 à 50 000 €|530       |1.6314267100000001E7|30781.63603773585 |0.28966148289555294 |
|5 - 50 000 € et plus |13        |2246994.8000000003  |172845.75384615388|0.03989562275994589 |
+---------------------+----------+--------------------+------------------+--------------------+
```

## 9.10) Nouveaux clients par mois (mois de la première commande), en tableau et en graphique.

```text
+-------+-----+
|mois   |count|
+-------+-----+
|2025-01|4826 |
|2025-02|287  |
|2025-03|311  |
|2025-04|293  |
|2025-05|331  |
|2025-06|296  |
|2025-07|321  |
|2025-08|319  |
|2025-09|288  |
|2025-10|322  |
|2025-11|303  |
|2025-12|103  |
+-------+-----+
```

## 9.11) Pour chaque catégorie dominante : nombre de clients et chiffre d'affaires.

```text
+-------------------+----------+--------------------+
|categorie_dominante|nb_clients|ca                  |
+-------------------+----------+--------------------+
|Frais              |5393      |4.1299299400000006E7|
|Boissons           |709       |9527896.9           |
|Épicerie           |1462      |3110141.95          |
|Électronique       |15        |1705462.9500000002  |
|Livres             |399       |583397.1500000001   |
|Maison             |18        |72557.99999999999   |
|Collection         |1         |18192.9             |
|Hygiène et beauté  |3         |4888.700000000001   |
+-------------------+----------+--------------------+
```

## 9.12) Clients atypiques : les 10 clients dont `unites_par_ligne` est la plus élevée, avec le rapport à la moyenne de tous les clients, leur `ca` et leur `categorie_dominante`.

```text
+---------+------------------+------------------+------------------+-------------------+
|client_id|unites_par_ligne  |rapport_moyenne   |ca                |categorie_dominante|
+---------+------------------+------------------+------------------+-------------------+
|CL00034  |219.23762376237624|75.86844218430102 |436778.7          |Électronique       |
|CL03089  |39.55263157894737 |13.687415921989661|357505.4000000001 |Électronique       |
|CL03099  |33.96551724137931 |11.753962832038749|183802.69999999998|Électronique       |
|CL05722  |23.506569343065692|8.134583683905516 |109450.84999999999|Épicerie           |
|CL07784  |20.524449877750612|7.10260407037824  |124598.04999999999|Épicerie           |
|CL03672  |20.50586701434159 |7.096173363486003 |112956.84999999999|Épicerie           |
|CL02517  |19.04237288135593 |6.589722791225509 |92314.6           |Épicerie           |
|CL06092  |16.3824419778002  |5.669238384820054 |58813.549999999996|Épicerie           |
|CL03053  |14.907473309608541|5.158816983575336 |59428.75          |Épicerie           |
|CL02968  |14.0              |4.844780619094144 |3560.0            |Boissons           |
+---------+------------------+------------------+------------------+-------------------+
only showing top 10 rows
```
