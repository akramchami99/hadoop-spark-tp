# TP1 - Résultats du 1er novembre 2026

Exécution sur le cluster Spark 3.5.1, avec les 24 fichiers horaires Wikimedia. Les quatre réponses sont identiques à une seconde lecture indépendante des fichiers gzip, sans Spark. Le test RDD synthétique a aussi réussi sur le cluster.

- **Q1 - Pages distinctes : 1 208 051**
- **Q2 - Vues totales : 17 403 080**

## Q3 - Les dix articles les plus vus

| Article | Vues |
| --- | ---: |
| Florence_Arthaud | 371 289 |
| Olivier_de_Kersauson | 57 441 |
| Vianney | 40 305 |
| Flo_(film) | 37 461 |
| Gabby_Williams | 33 661 |
| Route_du_Rhum | 33 596 |
| Laurent_Bourgnon | 32 463 |
| Rebecca_(film,_1940) | 31 640 |
| Christine_Lagarde | 25 547 |
| Stéphane_Caillard | 24 647 |

## Q4 - Vues par nombre de mots dans le titre

| Mots | Vues |
| ---: | ---: |
| 1 | 2 601 470 |
| 2 | 9 365 850 |
| 3 | 2 649 563 |
| 4 | 1 270 839 |
| 5 | 770 307 |
| 6 | 336 671 |
| 7 | 194 321 |
| 8 | 86 121 |
| 9 | 73 708 |
| 10 | 24 422 |
| 11 | 16 481 |
| 12 | 5 888 |
| 13 | 3 612 |
| 14 | 1 817 |
| 15 | 834 |
| 16 | 450 |
| 17 | 354 |
| 18 | 99 |
| 19 | 63 |
| 20 | 34 |
| 21 | 26 |
| 22 | 20 |
| 23 | 20 |
| 24 | 5 |
| 25 | 4 |
| 26 | 68 |
| 27 | 19 |
| 29 | 6 |
| 30 | 2 |
| 31 | 1 |
| 32 | 2 |
| 33 | 2 |
| 36 | 1 |

Filtres : projets `fr` et `fr.m` uniquement ; exclusion de `-` et des titres contenant `:`. Les titres sont conservés tels qu’ils figurent dans les fichiers. Les vues des deux projets et de toutes les heures sont additionnées.
