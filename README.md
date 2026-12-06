# FastFood.ma — Projet Big Data (six parties)

Projet PySpark exécuté sur Windows avec Docker Desktop. Le sujet de référence est `Projet_EcosystemeBigData2.pdf` (lu intégralement). Les fichiers originaux `producer.py` et `restaurants.json` du professeur étaient absents : leurs remplacements **synthétiques** ont été explicitement autorisés. Les 200 restaurants sont fictifs ; aucun résultat ne décrit une activité commerciale réelle.

## État des validations

Les six parties sont exécutées et vérifiées. L'historique contient 50 000 événements. Le dernier test de reprise dure 130,1 secondes : Silver passe de 5 845 à 8 183 lignes, puis reste à 8 183 après une seconde reprise sans entrée. Sur 8 402 événements Kafka, l'oracle confirme 43 retards et 176 doublons écartés ; Gold et les trois fenêtres concordent avec les calculs indépendants.

Une panne d'entrée/sortie Docker a interrompu le premier essai streaming ; un redémarrage sans réinitialisation et la libération d'espace ont permis de poursuivre. Le MERGE Gold utilise la session du micro-batch pour résoudre sa vue temporaire. Le contrôle des retards applique la règle exacte de Spark 3.5 (watermark du batch précédent). Les données des essais précédents ont été conservées : elles expliquent le total Kafka supérieur à celui d'une seule démonstration. Aucun volume ni aucune donnée n'a été supprimé.

## Démarrage

Depuis le dossier contenant ce README :

```powershell
# Seulement lors d'une première installation, sans .env existant :
if (-not (Test-Path .env)) { Copy-Item .env.example .env }
# Renseigner MINIO_ROOT_USER, MINIO_ROOT_PASSWORD et JUPYTER_TOKEN dans .env.
New-Item -ItemType Directory -Force runtime/spark-events

docker compose config --quiet
docker compose up -d --build --wait
docker compose ps

docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --create --if-not-exists --topic orders --partitions 3 --replication-factor 1
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --describe --topic orders
docker compose run --rm mc mb --ignore-existing local/lake
docker compose run --rm mc ls local
```

Conserver le `.env` existant lors d'une reprise : changer le mot de passe sans coordination empêche l'accès aux données. Le projet publie les ports uniquement sur 127.0.0.1. Prévoir environ 8 Go de RAM pour Docker et au moins 10 Go de disque libre après installation. Le History Server est un service supplémentaire pour consulter les applications terminées.

| Interface | URL | À observer |
|---|---|---|
| Spark Master | http://localhost:8080 | 2 Workers ALIVE |
| MinIO | http://localhost:9001 | Identifiants de `.env`, bucket lake |
| JupyterLab | http://localhost:8888/lab | Jeton JUPYTER_TOKEN de `.env` |
| Spark application active | http://localhost:4040 | Jobs, stages, SQL |
| Spark History | http://localhost:18080 | DAG des applications terminées |

Versions : Spark 3.5.7 / Scala 2.12 / Java 17, Kafka 3.9.1 KRaft, GraphFrames **0.8.3-spark3.5-s_2.12**, Delta Lake 3.3.2, Hadoop AWS 3.3.4. Les connecteurs sont téléchargés lors du build, avec leurs versions dans `scripts/download_jars.py`. Le manifeste SHA-256 est conservé dans l'image sous `/opt/extra-jars/manifest.json`.

## Exécuter les parties dans l'ordre

### 1. Cluster

Ouvrir `notebooks/01_verifier_cluster.ipynb` dans JupyterLab, ou :

```powershell
docker compose exec -T jupyter /opt/jupyter/bin/jupyter nbconvert --to notebook --execute /opt/notebooks/01_verifier_cluster.ipynb --output 01_verifier_cluster.verification.ipynb
```

Attendu : Spark 3.5.7, master `spark://spark-master:7077`, application `FastFood.ma - Partie 1`, parallélisme 2 et somme 55. Le Driver est dans Jupyter, les Executors sur les Workers ; le Master standalone attribue leurs ressources. Le SparkContext relie le Driver au cluster. Spark réduit les matérialisations disque intermédiaires de MapReduce et permet le streaming avec une API structurée.

### 2. Producteur et RDD

```powershell
# Seulement si data/orders_history.jsonl est absent :
docker compose exec -T jupyter /opt/jupyter/bin/python /opt/project/producer.py --mode file --n 50000
powershell -ExecutionPolicy Bypass -File scripts/run.ps1 -Part 2
```

Le producteur refuse d'écraser un historique. La graine 2026 rend le fichier reproductible. Il inclut environ 5 % de retards de 1 à 15 minutes et 2 % de copies exactes de `(order_id,status)`. Les changements d'état ne sont pas des doublons. Le manifeste observé compte 50 000 événements, 1 040 doublons et 2 484 retards.

Le script copie le JSONL dans `lake/bronze/history/` sans écraser un objet différent, utilise `sc.textFile`, `json.loads`, `filter`, `map`, `reduceByKey` et `takeOrdered`. Les montants sont additionnés en centimes. Le panier moyen réduit les couples (somme,nombre) en un passage. Un oracle Python indépendant confirme les résultats. Les doublons bruts restent inclus dans les parties batch ; le dédoublonnage est demandé en Partie 6. `toDebugString` et le DAG montrent le shuffle et ses deux stages.

### 3. SQL et DataFrames

```powershell
powershell -ExecutionPolicy Bypass -File scripts/run.ps1 -Part 3
```

Schémas explicites, égalité des CA RDD/DataFrame/SQL, jointure avec les restaurants et CA ville/catégorie. La petite dimension est diffusée (`BroadcastHashJoin`). Le plan complet est dans `evidence/partie3_explain.txt`.

`distance_band` : court si distance < 2 km, moyen de 2 à 5 inclus, long au-delà. La comparaison UDF/native force l'évaluation du résultat par groupBy, avec cache commun, échauffement puis trois essais alternés. Les temps RDD/DF/SQL subissent les effets de démarrage/cache ; ce n'est pas un benchmark universel. Les 50 000 lignes nettoyées et enrichies sont stockées dans `lake/silver/orders_history/`, partitionné par ville. Un résultat existant est relu et contrôlé, jamais écrasé silencieusement.

### 4. GraphFrames

```powershell
powershell -ExecutionPolicy Bypass -File scripts/run.ps1 -Part 4
```

Graphe biparti clients/restaurants, arêtes agrégées par couple pour DELIVERED. Degrés entrants/sortants, PageRank (0,15 ; 10 itérations), composantes connexes, motifs, recommandation excluant les restaurants déjà visités et aggregateMessages. Les composantes sont vérifiées par union-find et les montants par groupBy.

Avec la version GraphFrames imposée, AQE est désactivé, le Driver dispose de 2 Go et les composantes prennent un checkpoint à chaque itération dans MinIO : ces réglages corrigent l'expansion du plan constatée lors du premier essai. Les checkpoints de graphe utilisent un identifiant distinct à chaque exécution ; aucun ancien checkpoint n'est effacé.

### 5. Structured Streaming

```powershell
powershell -ExecutionPolicy Bypass -File scripts/run.ps1 -Part 5
```

Le script lance lui-même `producer.py --mode kafka --rate 20 --n 1200`, lit Kafka, parse avec le schéma explicite, affiche les événements en append et les comptes ville/statut en complete. Les JSON Kafka originaux sont archivés dans `lake/bronze/orders_raw/`. Le sink `text` conserve exactement le JSONL ; les fichiers portent l'extension `.txt`.

Une sonde isolée envoie un événement à l'heure, attend l'avancement du watermark de 10 minutes puis envoie un événement à -15 minutes. Les assertions vérifient l'événement à l'heure, l'absence du retardé dans l'agrégat, `numRowsDroppedByWatermark`, plusieurs micro-batches et l'égalité Bronze/Kafka. Le retardé reste archivé dans Bronze. Un watermark seul ne filtre pas une écriture brute.

### 6. Pipeline et reprise réelle

```powershell
powershell -ExecutionPolicy Bypass -File scripts/run.ps1 -Part 6
```

Cette commande est une démonstration automatisée, pas un simple calcul batch. Elle archive Bronze, dédoublonne `(order_id,status)` avec watermark, enrichit par jointure stream-static et écrit Silver en Parquet partitionné par `city` et `date`. Gold lit Silver avec un autre checkpoint.

- Tumbling 10 minutes : nombre et CA des DELIVERED, pour ne pas tripler le montant au fil des états.
- Sliding 10 minutes / pas 5 minutes : CANCELLED / (DELIVERED + CANCELLED), par ville.
- Session par livreur, inactivité de 5 minutes : durée observée dernier-premier et durée de fenêtre incluant les cinq minutes finales.

Gold Delta est écrit par MERGE idempotent de valeurs absolues sur `(city,window_start,window_end)`, dans `lake/gold/kpi_city_10min/`. Le script affiche `DESCRIBE HISTORY`, arrête Silver/Gold pendant que le producteur émet 2 400 événements sur **deux minutes réelles**, puis reprend avec les mêmes checkpoints. Une seconde reprise sans entrée doit laisser les comptages inchangés.

L'oracle de reprise relit les offsets de chaque batch et utilise le watermark du batch précédent pour les événements en retard, conformément à `PropagateWatermarkSimulator` de Spark 3.5.7. Il compare exactement les clés attendues à Silver et distingue les exclusions voulues (retards/doublons) d'une perte technique. Gold, sliding et sessions sont comparés à des calculs batch ou Python. Sliding/session utilisent des sinks mémoire en complete pour la démonstration ; seules Bronze, Silver et Gold sont durables.

`dropDuplicates` avec une clé sans event_time, conformément à la consigne, n'évincera pas toutes les clés de façon bornée dans Spark 3.5. Une vraie production doit étudier `dropDuplicatesWithinWatermark` et la réconciliation des retards. Le PC local et le broker unique ne constituent pas une architecture haute disponibilité.

### Contrôles complémentaires

```powershell
docker compose run --rm mc ls --recursive local/lake/
docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:29092 --describe --group fastfood-p6-silver
```

Spark Structured Streaming ne committe pas ses offsets de progression comme un consumer Kafka classique. Un groupe absent ou sans offsets engagés est possible : la preuve de reprise est dans `lake/checkpoints/p6/silver/offsets/`, pas dans un CURRENT-OFFSET inventé. Ne jamais lancer deux requêtes Silver simultanées avec le même group.id ou checkpoint.

Pour montrer la différence, `scripts/audit_consumer.py` lit le topic avec un **autre groupe**, `fastfood-audit`, puis committe ses propres offsets. Ce groupe de comparaison n'est jamais présenté comme celui de Spark et ne modifie pas le topic :

```powershell
docker compose exec -T jupyter /opt/jupyter/bin/python /opt/project/scripts/audit_consumer.py
docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:29092 --describe --group fastfood-audit
```

## Soutenance : scénario de 10 minutes

Préparer Docker, les fichiers de preuve et deux terminaux dans le projet. Pour la démonstration interactive :

```powershell
# Terminal A : pipeline permanent, checkpoints existants conservés
docker compose exec jupyter /opt/jupyter/bin/python -u /opt/project/scripts/06_pipeline.py --live

# Terminal B : flux réel de test (Ctrl+C pour arrêter)
docker compose exec jupyter /opt/jupyter/bin/python -u /opt/project/producer.py --mode kafka --rate 20
```

| Temps | Démonstration / commentaire |
|---|---|
| 0:00–1:00 | Présenter les données synthétiques, l'architecture et les deux Workers dans Spark Master. |
| 1:00–2:00 | Montrer topic à trois partitions, lake et chemins Bronze/Silver/Gold. Démarrer A puis B. |
| 2:00–3:00 | Montrer CA/panier moyen et DAG RDD : lazy, action, shuffle, lineage. |
| 3:00–4:00 | Montrer explain(True), BroadcastHashJoin, comparaison UDF/native et Parquet partitionné. |
| 4:00–5:00 | Montrer PageRank, composantes et recommandation ; distinguer popularité et volume. |
| 5:00–6:00 | Observer les micro-batches/offsets du terminal A ; montrer la preuve du retard de 15 minutes. |
| 6:00–8:00 | Arrêter A avec Ctrl+C, laisser B tourner deux minutes ; expliquer les trois fenêtres et les checkpoints. |
| 8:00–9:00 | Relancer A avec la même commande ; observer la reprise puis Gold et son historique via les preuves/commande batch. |
| 9:00–10:00 | Résumer exactement-once, exclusions du watermark et limites ; arrêter B puis A proprement. |

La durée de démarrage Spark dépend du PC : préparer les interfaces et les captures comme secours, sans les présenter comme une exécution en direct.

Les commandes interactives gardent le terminal Docker actif (sans `-T`) pour transmettre Ctrl+C au processus Python et arrêter proprement les requêtes.

Le terminal A affiche Gold et son historique toutes les trente secondes environ. Après arrêt du pipeline, on peut également exécuter la lecture batch suivante (elle demande des cœurs Spark, donc éviter de la lancer lorsque le pipeline occupe les deux Workers) :

```powershell
docker compose exec -T jupyter /opt/jupyter/bin/python /opt/project/scripts/inspect_pipeline.py
```

## Livrables et preuves

[Rapport PDF de 8 pages](livrables/Rapport_FastFood_ma.pdf) · [Soutenance de 10 minutes](livrables/Soutenance_10_minutes.pdf) · [Captures légendées](evidence/README.md) · [Vérification finale](evidence/verification_finale.json).

| Partie | Commit vérifié et poussé |
|---|---|
| 1 — Docker et cluster | [f3f05f2](https://github.com/aminebenserrar/fastfood-bigdata/commit/f3f05f271138ab979bf76897d79bc1a5ae6d335b) |
| 2 — Historique et RDD | [e447da6](https://github.com/aminebenserrar/fastfood-bigdata/commit/e447da609e0836fa20bee332b7663dc7a45c5084) |
| 3 — SQL et Parquet | [bbfe659](https://github.com/aminebenserrar/fastfood-bigdata/commit/bbfe659f12c986e736443bf1c6842a96fe3b3f88) |
| 4 — GraphFrames | [3c65937](https://github.com/aminebenserrar/fastfood-bigdata/commit/3c659379360922718963f20f835a47811475a5e2) |
| 5 — Streaming et watermark | [56df59e](https://github.com/aminebenserrar/fastfood-bigdata/commit/56df59edf3d9e91231b1b7ba212286c91947f8cb) |
| 6 — Pipeline et reprise | [9c14739](https://github.com/aminebenserrar/fastfood-bigdata/commit/9c14739) |

`evidence/` contient les résultats JSON, les plans, les captures légendées et les sorties de contrôle. Les captures terminal sont des mises en page de sorties réellement enregistrées ; leur source est indiquée. `scripts/capture.py` photographie les pages Spark avec Edge en mode headless ; `scripts/evidence_page.py` rend les sorties texte.

Le générateur `scripts/build_report.py` produit `livrables/Rapport_FastFood_ma.pdf` seulement lorsque les six parties ont leurs résultats réels. Pour le régénérer sur Windows : `python -m pip install -r requirements-report.txt`, puis `python scripts/build_report.py`. Les captures utilisent Microsoft Edge installé sur Windows.

`python scripts/validate_deliverables.py` vérifie les six ensembles de résultats, la conservation de l'historique, les neuf captures, les PDF et l'absence de données/volumes/secrets locaux dans les fichiers suivis. Les huit pages du rapport et la fiche de soutenance ont également été rendues et contrôlées visuellement.

## Préservation des données

`.env`, `data/`, `runtime/`, les journaux volumineux, checkpoints et notebooks exécutés sont hors Git. Les volumes `kafka-data` et `minio-data` gardent les données. Aucun `down -v`, `prune`, suppression de checkpoint ou réécriture Git ne fait partie des commandes normales. Pour arrêter sans supprimer : `docker compose stop` ; pour reprendre : `docker compose up -d --wait`.

## Références

- Sujet local : Projet_EcosystemeBigData2.pdf.
- [Spark 3.5.7 Structured Streaming](https://spark.apache.org/docs/3.5.7/structured-streaming-programming-guide.html)
- [Spark 3.5.7 Kafka](https://spark.apache.org/docs/3.5.7/structured-streaming-kafka-integration.html)
- [Spark 3.5.7 : propagation du watermark](https://github.com/apache/spark/blob/v3.5.7/sql/core/src/main/scala/org/apache/spark/sql/execution/streaming/WatermarkPropagator.scala)
- [Compatibilité Delta / Spark](https://docs.delta.io/releases/)
- [Delta streaming](https://docs.delta.io/delta-streaming/)
- [GraphFrames](https://graphframes.io/)
