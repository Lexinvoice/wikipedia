import glob
import os
import shutil
import sys
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

jour = sys.argv[1] if len(sys.argv) > 1 else "20261201"
chemin = sys.argv[2] if len(sys.argv) > 2 else "data/" + jour

spark = SparkSession.builder.appName("wikipedia-fr-" + jour).getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
debut = time.time()

# format d'une ligne : projet titre nb_vues taille
lignes = spark.read.text(chemin + "/pageviews-*.gz").withColumn("fichier", F.col("_metadata.file_path"))

colonnes = F.split("value", " ")
df = lignes.select(
    colonnes[0].alias("projet"),
    colonnes[1].alias("titre"),
    colonnes[2].cast("int").alias("vues"),
    F.regexp_extract("fichier", r"-(\d{2})0000\.gz", 1).cast("int").alias("heure"),
)

# fr = wikipedia fr sur ordinateur, fr.m = wikipedia fr sur mobile
fr = df.filter(F.col("projet").isin("fr", "fr.m") & F.col("vues").isNotNull()).cache()

espaces = "^(Spécial|Special|Wikipédia|Wikipedia|Utilisateur|User|Discussion|Talk|Fichier|File|Catégorie|Category|Modèle|Template|Aide|Help|Portail|Projet|Module|MediaWiki|Référence|Sujet|Média)(_[^:]*)?:"
articles = fr.filter(~F.col("titre").rlike(espaces) & (F.col("titre") != "-"))


print("\n=== Question 1 : volume de consultation de la journee ===")
total = fr.agg(F.sum("vues")).first()[0]
nb_pages = fr.select("titre").distinct().count()
nb_articles = articles.select("titre").distinct().count()
print("vues totales :", f"{total:,}".replace(",", " "))
print("pages differentes consultees :", f"{nb_pages:,}".replace(",", " "))
print("dont articles :", f"{nb_articles:,}".replace(",", " "))


print("\n=== Question 2 : les 10 articles les plus consultes ===")
top = (
    articles.groupBy("titre")
    .agg(F.sum("vues").alias("vues"))
    .orderBy(F.desc("vues"))
    .limit(10)
)
top.show(truncate=False)


print("=== Question 3 : ordinateur ou mobile ? ===")
support = (
    fr.withColumn("support", F.when(F.col("projet") == "fr.m", "mobile").otherwise("ordinateur"))
    .groupBy("support")
    .agg(F.sum("vues").alias("vues"))
    .withColumn("pourcentage", F.round(F.col("vues") * 100 / total, 1))
)
support.show()

# pour chaque article du top 10, la part de mobile
part_mobile = (
    articles.join(top.select("titre"), "titre")
    .groupBy("titre")
    .agg(
        F.sum("vues").alias("vues"),
        F.round(F.sum(F.when(F.col("projet") == "fr.m", F.col("vues")).otherwise(0)) * 100 / F.sum("vues"), 1).alias("pct_mobile"),
    )
    .orderBy(F.desc("vues"))
)
part_mobile.show(truncate=False)


print("=== Question 4 : a quelle heure wikipedia fr est le plus consulte ? ===")
par_heure = fr.groupBy("heure").agg(F.sum("vues").alias("vues")).orderBy("heure")
par_heure.show(24)
pic = par_heure.orderBy(F.desc("vues")).first()
creux = par_heure.orderBy("vues").first()
print(f"pic : {pic['heure']}h UTC ({pic['vues']} vues), creux : {creux['heure']}h UTC ({creux['vues']} vues)")


def sauvegarder(resultat, nom):
    dossier = "resultats/" + nom
    resultat.coalesce(1).write.mode("overwrite").csv(dossier, header=True)
    fichier = glob.glob(dossier + "/part-*.csv")[0]
    shutil.move(fichier, dossier + "/" + nom + ".csv")
    for f in os.listdir(dossier):
        if f != nom + ".csv":
            os.remove(dossier + "/" + f)


sauvegarder(top, "top10")
sauvegarder(support, "support")
sauvegarder(part_mobile, "top10_mobile")
sauvegarder(par_heure, "par_heure")

print(f"\ntemps d'execution : {time.time() - debut:.1f} s")
spark.stop()
