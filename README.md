# Analyse des consultations de Wikipédia FR avec PySpark

Analyse d'une journée de statistiques de consultation de Wikipédia en français (1er décembre 2026)
avec PySpark.

## Données

Fichiers horaires de Wikimedia : https://dumps.wikimedia.org/other/pageviews/2026/2026-12/

- 24 fichiers `pageviews-20261201-HH0000.gz`, un par heure (environ 1 Go au total)
- chaque ligne : `projet titre nb_vues taille`
- tous les wikis de toutes les langues sont mélangés, on ne garde que `fr` (Wikipédia FR sur ordinateur) et `fr.m` (Wikipédia FR sur mobile)
- l'heure n'est pas dans les lignes, on la récupère dans le nom du fichier

## Lancer

```bash
pip install pyspark

./telechargement.sh 20261201
spark-submit --master "local[*]" analyse.py 20261201
```

Sur un cluster Spark (1 master + 2 workers) avec Docker :

```bash
docker compose up -d
docker compose exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 /projet/analyse.py 20261201 /projet/data/20261201
```

Interface du master : http://localhost:8080

Les tableaux s'affichent dans le terminal et sont aussi enregistrés en CSV dans `resultats/`.

## Résultats

### 1. Combien de vues et de pages sur la journée ?

| | |
|---|---|
| vues totales | 14 558 683 |
| pages différentes consultées | 1 492 300 |
| dont articles | 1 338 170 |

Les « articles » excluent les pages techniques (Spécial:, Wikipédia:, Utilisateur:, Discussion:, Catégorie:, etc.).

### 2. Quels sont les 10 articles les plus consultés ?

| # | Article | Vues |
|---|---|---|
| 1 | Michael Caine | 171 984 |
| 2 | Liste de sondages sur l'élection présidentielle française de 2027 | 63 985 |
| 3 | David Lisnard | 34 698 |
| 4 | Leïla Bekhti | 24 094 |
| 5 | Edward Snowden | 22 169 |
| 6 | General Sherman (arbre) | 19 326 |
| 7 | Shakira Caine | 18 855 |
| 8 | Robert Ménard | 17 992 |
| 9 | Le Canon français | 13 061 |
| 10 | La Comtesse de Monte-Cristo | 12 970 |

Michael Caine est loin devant avec presque 3 fois plus de vues que le 2e. Shakira Caine (sa femme)
est aussi dans le top 10, donc le pic vient probablement d'une actualité le concernant.
Il y a aussi beaucoup de politique française (sondages 2027, David Lisnard, Robert Ménard).

### 3. Ordinateur ou mobile ?

| Support | Vues | % |
|---|---|---|
| mobile | 9 198 747 | 63,2 % |
| ordinateur | 5 359 936 | 36,8 % |

Presque 2 vues sur 3 viennent du mobile. Pour les articles du top 10 c'est encore plus marqué
(entre 63 % et 93 % de mobile), sûrement parce que les gens cherchent les sujets d'actualité sur leur téléphone.
Le seul article un peu plus « ordinateur » est la liste de sondages (63 %), une page avec de grands tableaux
plus lisibles sur un grand écran.

### 4. À quelle heure Wikipédia FR est-il le plus consulté ?

- pic : **21h UTC** (22h heure française), 1 124 599 vues
- creux : **5h UTC** (6h heure française), 161 404 vues

Le pic est environ 7 fois plus élevé que le creux. Le trafic monte à partir de 7h-8h, reste élevé
toute l'après-midi puis atteint son maximum en soirée (20h-22h UTC), quand les gens sont chez eux.

## Fichiers

- `telechargement.sh` : télécharge les 24 fichiers d'une journée
- `analyse.py` : le job PySpark (les 4 questions)
- `docker-compose.yml` : cluster Spark (master + 2 workers)
- `resultats/` : les résultats en CSV
