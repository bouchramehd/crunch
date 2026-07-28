# Crunch — Pipeline batch Spark et observabilité

## 1. Préparer les données

```bash
python scripts/download_pageviews.py 2026-06-01 --days 7
```

Cela télécharge 168 fichiers dans `data/raw/2026-06/`.

## 2. Démarrer une variante

```bash
docker compose -f docker-compose.1w.yml up -d --scale spark-worker=1
python run_job.py check
```

Pour les autres variantes :

```bash
docker compose -f docker-compose.1w.yml down
docker compose -f docker-compose.2w.yml up -d --scale spark-worker=2

docker compose -f docker-compose.2w.yml down
docker compose -f docker-compose.4w.yml up -d --scale spark-worker=4
```

## 3. Exécuter les jobs

```bash
python run_job.py top100 2026-06
python run_job.py monument 2026-06 Tour_Eiffel
python run_job.py monument 2026-06 Sagrada_Família
python run_job.py monument 2026-06 Mont-Saint-Michel
```

Les résultats sont écrits dans des dossiers horodatés sous `data/out/` et chaque exécution est ajoutée à `data/out/runs.csv`.

## 4. Interfaces

- Spark master : http://localhost:8080
- Spark UI pendant un job : http://localhost:4040
- History Server : http://localhost:18080
- Prometheus : http://localhost:9090
- Grafana : http://localhost:3000 (`admin` / `admin`)
- cAdvisor : http://localhost:8085

## 5. Incohérence du sujet

Le document annonce trois jobs et quatre runs par variante, mais il ne contient que les sections `top100` et `monument`, et seulement trois commandes par variante. Il faut demander au professeur la section 4.4 ainsi que les commandes 4, 8 et 12 avant le rendu final.
