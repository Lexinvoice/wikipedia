#!/bin/bash
# telecharge les 24 fichiers horaires d'une journee
JOUR=${1:-20261201}
ANNEE=${JOUR:0:4}
MOIS=${JOUR:4:2}
URL=https://dumps.wikimedia.org/other/pageviews/$ANNEE/$ANNEE-$MOIS

mkdir -p data/$JOUR
for h in $(seq -w 0 23); do
  f=pageviews-$JOUR-${h}0000.gz
  if [ ! -f data/$JOUR/$f ]; then
    echo $f
    curl -s -f -o data/$JOUR/$f $URL/$f
  fi
done
