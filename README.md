# Pedali.ma — Analyse des trajets et rééquilibrage des stations

**KARYM YASSER · MESTASSI MOUAD · Groupe 5IASDR4**

Pedali.ma analyse un historique synthétique de 50 000 événements de vélos et de trottinettes, puis traite de nouveaux événements depuis Kafka. Spark alimente les couches Bronze, Silver et Gold dans MinIO. GraphFrames et GraphX analysent ensuite le réseau de stations.

## 1. Démarrer les services

Depuis la racine du projet, avec **Docker Desktop en mode conteneurs Linux** et **Python 3** sur Windows, créez un fichier `.env` à côté de `docker-compose.yml` et renseignez des identifiants locaux.

```dotenv
MINIO_ROOT_USER=pedaliadmin
MINIO_ROOT_PASSWORD=remplacer-par-un-mot-de-passe-local
```

```powershell
docker compose config --quiet
docker compose up -d --build
docker compose ps
```

Le premier démarrage télécharge les images et compile MinIO. Vérifiez que Kafka, MinIO, Jupyter, le master Spark et les deux workers sont actifs. Pour reprendre après un arrêt des conteneurs, ouvrez Docker Desktop et exécutez `docker compose start`.

| Service | Accès depuis Windows |
|---|---|
| Spark Master | [http://127.0.0.1:18080](http://127.0.0.1:18080), avec deux workers actifs |
| MinIO | [http://127.0.0.1:19001](http://127.0.0.1:19001), avec les identifiants du fichier `.env` |
| JupyterLab | [http://127.0.0.1:18888](http://127.0.0.1:18888), avec le token affiché par la commande ci-dessous |
| Kafka | `127.0.0.1:19092` pour le producteur Windows, `kafka:9092` depuis Docker |

```powershell
docker compose exec jupyter /opt/jupyter/bin/jupyter server list
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic trips --partitions 3 --replication-factor 1
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic trips
```

Dans MinIO, créez le bucket `lake` s’il est absent. Ne partagez pas le token Jupyter ni le fichier `.env`.

## 2. Préparer l’historique

Gardez `producer.py` et `stations.json` côte à côte à la racine du projet.

```powershell
python .\producer.py --mode file --n 50000 --seed 42
(Get-Content .\trips_history.jsonl | Measure-Object -Line).Lines
```

Le compteur attendu est **50 000**. Dans MinIO, créez le chemin `lake/bronze/history/`, puis déposez-y `trips_history.jsonl` et `stations.json`. Le référentiel contient **400 stations**.

## 3. Exécuter les notebooks dans l’ordre

Ouvrez les notebooks dans JupyterLab depuis le dossier déjà monté dans le conteneur. Exécutez les cellules une par une. Saisissez les identifiants MinIO lorsqu’ils sont demandés. Après les contrôles et la capture des résultats, exécutez `spark.stop()` avant de passer à un autre notebook ou à GraphX pour libérer les workers.

| Ordre | Notebook ou script | Rôle |
|---|---|---|
| 1 | `01_cluster_check.ipynb` | Vérifier les workers avec le résultat distribué `[2, 4, 6, 8]`. |
| 2 | `02_minio_check.ipynb` | Écrire et relire un Parquet de test dans MinIO. |
| 3 | `03_rdd_analysis.ipynb` | Lire les événements avec les RDD, calculer les recettes et les durées, puis relever le DAG. |
| 4 | `04_dataframe_analysis.ipynb` | Comparer RDD, DataFrame et SQL, joindre les stations et créer `silver/trips_history/`. |
| 5 | `05_kafka_streaming.ipynb` | Vérifier la lecture Kafka, écrire Bronze, tester les sorties console et le watermark, puis écrire `silver/trips_clean/` et tester la reprise. |
| 6 | `06_gold_kpis.ipynb` | Relire Silver et produire les fenêtres fixes en Delta, les fenêtres glissantes et les sessions. |
| 7 | `07_station_graph.ipynb` | Exporter le graphe commun à partir de `silver/trips_history/`. |
| 8 | `08_graphframes.ipynb`, première partie | Installer les dépendances dans Jupyter, charger le graphe, détecter les cycles et liaisons réciproques, puis calculer les soldes. |
| 9 | `notebooks/pedali_graphx.scala` | Calculer les degrés, PageRank, les composantes et les distances vers les gares. Voir la commande ci-dessous. |
| 10 | `08_graphframes.ipynb`, suite | Relire GraphX, comparer les degrés et PageRank, produire les recommandations, exporter les résultats et générer la carte. |

Pour reprendre le notebook 08 après `spark.stop()`, redémarrez son kernel et relancez les cellules d’installation, de configuration et de lecture avant les comparaisons.

### Streaming et reprise

Installez le client Python une fois dans votre environnement local.

```powershell
if (-not (Test-Path .\.venv\Scripts\python.exe)) { python -m venv .venv }
.\.venv\Scripts\python.exe -m pip install kafka-python
```

Dans le notebook 05, démarrez la requête Kafka avec `latest` et attendez qu’elle soit prête avant de lancer le producteur. Cette commande envoie 300 événements pour l’aperçu. Pour le test des sorties console, utilisez `--max-events 600`.

```powershell
.\.venv\Scripts\python.exe .\producer.py --mode kafka --bootstrap 127.0.0.1:19092 --topic trips --rate 20 --max-events 300
```

Créez le topic dédié avant d’exécuter les cellules du test de watermark. Envoyez ensuite les trois messages de test dans l’ordre décrit dans le notebook et attendez l’avancement du watermark avant d’envoyer le dernier message.

```powershell
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic trips_watermark_test --partitions 1 --replication-factor 1
```

Pour le test de reprise, relevez les offsets Silver, arrêtez la requête Silver, lancez le producteur pendant deux minutes, puis redémarrez la requête avec le **même checkpoint** et comparez les offsets.

```powershell
.\.venv\Scripts\python.exe .\producer.py --mode kafka --bootstrap 127.0.0.1:19092 --topic trips --rate 20 --duration 120
```

Les fenêtres Gold en mode `append` apparaissent après leur clôture par le watermark de 10 minutes. Si Gold est vide, faites avancer le temps des événements en publiant des événements plus récents, puis relancez Silver et Gold avec leurs checkpoints existants. Les écritures batch en `errorifexists` protègent les exports existants. Pour rejouer une démo sur des données déjà préparées, utilisez leurs cellules de relecture.

## 4. Lancer GraphX depuis PowerShell

Exécutez cette commande après l’export du graphe dans le notebook 07. Le script Scala est monté sous `/notebooks` dans le conteneur Jupyter. Saisissez les mêmes identifiants que dans MinIO.

```powershell
$env:MINIO_ROOT_USER = (Read-Host 'Nom utilisateur MinIO').Trim()
$minioSecret = Read-Host 'Mot de passe MinIO' -AsSecureString
$env:MINIO_ROOT_PASSWORD = [System.Net.NetworkCredential]::new('', $minioSecret).Password

try {
    docker compose exec -e MINIO_ROOT_USER -e MINIO_ROOT_PASSWORD jupyter `
        /opt/spark/bin/spark-shell `
        --master spark://spark-master:7077 `
        --name "Pedali GraphX" `
        --executor-memory 1g `
        --conf spark.driver.host=jupyter `
        --conf spark.driver.bindAddress=0.0.0.0 `
        --conf spark.jars.ivy=/tmp/pedali-ivy `
        --repositories https://repo.maven.apache.org/maven2 `
        --packages org.apache.hadoop:hadoop-aws:3.3.4 `
        -i /notebooks/pedali_graphx.scala
} finally {
    Remove-Item Env:MINIO_ROOT_USER, Env:MINIO_ROOT_PASSWORD -ErrorAction SilentlyContinue
    Remove-Variable minioSecret -ErrorAction SilentlyContinue
}
```

Après les résultats, tapez `:quit`. GraphX écrit sous `lake/gold/graph_analysis/graphx_station_metrics/` et `lake/gold/graph_analysis/graphx_shortest_paths/`. Le notebook 08 relit ces résultats et enregistre la carte dans `notebooks/pedali_reseau_marrakech.png`.

## 5. Vérifier la démo

- **Batch** — 50 000 événements lus et 49 040 lignes relues dans le Parquet Silver historique après déduplication.
- **Streaming** — événements visibles dans Kafka et Bronze, rejet d’un événement tardif lors du test, puis reprise de Silver depuis ses offsets. La table `gold/kpi_city_10min/` est consultable avec `DESCRIBE HISTORY`.
- **Graphe** — 400 stations, 12 393 arêtes par période et 10 354 liaisons orientées après regroupement des périodes. Les degrés concordent entre GraphFrames et GraphX. Le cycle touristique de Marrakech et les propositions de rééquilibrage sont disponibles dans `gold/graph_analysis/results/`.
- **Carte** — 90 stations à Marrakech. La surface des points suit le PageRank et l’épaisseur des liaisons suit le nombre de trajets.

**Versions utilisées** — Spark 3.5.6, Scala 2.12.18, Kafka 3.9.1, Hadoop S3A 3.3.4, JupyterLab 4.4.9, Delta Lake 3.3.1 et GraphFrames 0.12.3.

