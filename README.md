# FastFood.ma – Étape 1

## Partie 4 : GraphFrames

Exécuter `powershell -ExecutionPolicy Bypass -File scripts/run.ps1 -Part 4` après la Partie 3.
La version est exactement `graphframes:graphframes:0.8.3-spark3.5-s_2.12`.
Pour cette ancienne version, AQE est désactivé et le Driver utilise 2 Go ; les composantes
connexes prennent un checkpoint à chaque itération dans MinIO. Les résultats sont contrôlés
par union-find pour les composantes et par groupBy pour aggregateMessages. La recommandation
exclut les restaurants déjà visités. `evidence/partie4_resultats.json` contient tous les top 10,
les motifs, la comparaison PageRank/top RDD et le CA de chaque restaurant.

## Partie 3 : SQL, DataFrames et Parquet

Exécuter `powershell -ExecutionPolicy Bypass -File scripts/run.ps1 -Part 3` après la Partie 2.
Les schémas sont explicites ; les CA RDD, DataFrame et SQL sont comparés exactement en centimes.
La jointure diffuse les 200 restaurants (`BroadcastHashJoin`). `evidence/partie3_explain.txt`
conserve les plans analysé, optimisé et physique. Les 50 000 lignes enrichies sont écrites dans
`s3a://lake/silver/orders_history/`, avec quatre partitions `city=...`.
Les bornes 2 km et 5 km appartiennent à la classe « moyen ». Le benchmark UDF/native force un
groupBy sur le résultat, utilise le même cache, un échauffement puis trois mesures alternées.
Les temps RDD/DF/SQL comprennent des effets de démarrage et de cache : ils illustrent cette
machine et ne constituent pas un benchmark universel. Un dossier Parquet existant est relu
et contrôlé, jamais écrasé silencieusement.

Le projet démarre un cluster Spark 3.5.7 en mode standalone avec un Master et deux Workers, un broker Kafka en mode KRaft, MinIO et JupyterLab. Chaque Worker annonce un cœur et 1 Go de mémoire pour les Executors.

## 1. Démarrer l'environnement

Sous Windows, ouvre Docker Desktop, attends que le moteur soit démarré, puis ouvre PowerShell dans le dossier qui contient `docker-compose.yml`.

Copier `.env.example` vers `.env` et renseigner les trois valeurs locales avant un premier lancement. Conserver le `.env` existant lors d?une reprise.

```powershell
docker compose version
docker compose up -d --build --wait
docker compose ps
```

Le premier démarrage télécharge les images et construit celle de JupyterLab. Prévois environ 6 Go de RAM disponibles pour Docker. Docker Desktop permet d'utiliser Docker Compose sur Windows. Aucune installation séparée de Java, Python ou Spark sur Windows n'est nécessaire pour cette étape.

## 2. Créer le topic et le bucket

```powershell
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --create --if-not-exists --topic orders --partitions 3 --replication-factor 1
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --describe --topic orders
docker compose run --rm mc mb --ignore-existing local/lake
docker compose run --rm mc ls local
```

La commande Kafka doit afficher `PartitionCount: 3`. Dans MinIO, la liste doit contenir `lake/`.

## 3. Vérifier Spark depuis Jupyter

| Interface | Adresse | Vérification |
| --- | --- | --- |
| Spark Master | http://localhost:8080 | `Alive Workers: 2` |
| MinIO | http://localhost:9001 | Connexion avec les valeurs de `.env`, puis bucket `lake` |
| JupyterLab | http://localhost:8888/lab | Ouvrir `01_verifier_cluster.ipynb` et exécuter les cellules dans l'ordre |
| Spark Application UI | http://localhost:4040 | Onglets Jobs et Executors pendant que le notebook tourne |

Le notebook affiche Spark 3.5.7, `spark://spark-master:7077`, le nom de l'application, `sc.defaultParallelism` (2 avec cette configuration) et le résultat d'un calcul RDD (55).

Pour le compte rendu, prends une capture de Spark Master avec les deux Workers actifs, une du bucket `lake` dans MinIO et une de la sortie du notebook. La sortie de `--describe` servira de preuve pour les trois partitions.

## 4. Expliquer le déploiement dans le rapport

Le **Driver** tourne dans le conteneur Jupyter. Il lance l'application et planifie ses tâches. Le **SparkContext** appartient au Driver et donne accès au cluster et aux RDD. Le **Cluster Manager** est le Master Spark standalone. Il attribue des ressources à l'application sur les Workers. Les **Executors** tournent sur les Workers et exécutent les tâches envoyées par le Driver.

Hadoop MapReduce écrit les résultats intermédiaires sur le stockage entre les jobs, ce qui ajoute des entrées-sorties. Spark peut réutiliser des données en mémoire, par exemple l'historique des commandes pour le chiffre d'affaires et le panier moyen. MapReduce est conçu pour le traitement batch, tandis que Spark Structured Streaming peut lire Kafka en micro-batch et mettre à jour régulièrement les indicateurs par ville.

## Réseau et dépannage

- Dans les conteneurs, utilise `kafka:29092`, `http://minio:9000` et `spark://spark-master:7077`. Un producteur lancé sur Windows utilise `localhost:9092`.
- Si le port 8080 est occupé, crée un fichier `.env` dans ce dossier avec `SPARK_MASTER_UI_PORT=8082`, relance Compose et ouvre http://localhost:8082.
- Si un service échoue, lance `docker compose ps -a`, puis `docker compose logs --tail 80` suivi du nom du service, par exemple `docker compose logs --tail 80 kafka`.
- Pour arrêter les conteneurs tout en gardant les données Kafka et MinIO, utilise `docker compose down`.

Les images MinIO et mc utilisées ici sont des builds communautaires des sources MinIO. Les identifiants fournis servent au déploiement local. Les ports publiés sont accessibles sur l'adresse de boucle locale.

[Docker Desktop pour Windows](https://docs.docker.com/desktop/setup/install/windows-install/) · [Spark standalone](https://spark.apache.org/docs/3.5.7/spark-standalone.html) · [Apache Kafka dans Docker](https://kafka.apache.org/39/getting-started/docker/) · [Builds MinIO](https://github.com/golithus/minio-builds/releases)

## Origine des donn?es

Les fichiers `producer.py` et `restaurants.json` du professeur ?taient absents. Leur remplacement synth?tique a ?t? autoris? par Amine : 200 restaurants fictifs, quatre villes, ?v?nements avec environ 5 % de retards (jusqu?? 15 minutes) et 2 % de doublons. Les r?sultats du projet portent sur ces donn?es de test, jamais sur une activit? commerciale r?elle.

## Partie 2 : historique et RDD

```powershell
docker compose exec -T jupyter /opt/jupyter/bin/python /opt/project/producer.py --mode file --n 50000
powershell -ExecutionPolicy Bypass -File scripts/run.ps1 -Part 2
```

Ne r?g?n?rer l'historique que s'il est absent : le producteur refuse d'?craser un fichier. Il produit exactement 50 000 lignes, doublons inclus ; la graine 2026 permet de reproduire le jeu. Le script copie le JSONL dans `lake/bronze/history/` sans ?craser un objet diff?rent. Les montants sont additionn?s en centimes pour ?viter les erreurs d'arrondi. Les ?v?nements DELIVERED bruts sont compt?s ? cette ?tape ; le d?doublonnage intervient en Partie 6. Les assertions comparent les r?sultats ? un calcul Python ind?pendant.

Le service Spark History sur http://localhost:18080 conserve les DAG/stages via `runtime/spark-events/` (hors Git). Les d?pendances S3, Kafka, GraphFrames et Delta sont fig?es dans `scripts/download_jars.py` et pr?install?es dans l'image.
