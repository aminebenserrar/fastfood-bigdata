# Preuves d'exécution

Les données sont synthétiques. Les chiffres viennent des exécutions Docker et les assertions
échouent si les résultats ne concordent pas avec les contrôles indépendants.

| Capture | Légende et source |
|---|---|
| `01_spark_master.png` | Interface réelle du Master, deux Workers ALIVE. |
| `02_dag_stages.png` | History Server, job CA RDD, DAG et deux stages avec shuffle. |
| `03_dag_stages.png` | History Server, dernier job du CA DataFrame ; AQE réutilise des stages déjà exécutés, affichés « skipped ». |
| `03_explain.png` | Mise en page de la sortie réelle `partie3_explain.txt`, sans modification du plan. |
| `04_pagerank_composantes.png` | Résumé exact de `partie4_resultats.json` : PageRank, degrés, composantes, recommandation. |
| `05_microbatches.png` | Extraits des sorties console enregistrées pendant la Partie 5 ; le fichier texte indique la source. |
| `06_minio_layers.png` | Extrait de `mc ls --recursive local/lake/` montrant les trois couches ; liste complète dans `minio_recursive.txt`. |
| `06_history_reprise.png` | Historique Delta et comptages réels avant/après reprise, dérivés des JSON de la Partie 6. |
| `06_consumer_groups.png` | Résultat exact de `kafka-consumer-groups.sh --describe` ; les offsets de progression Spark sont dans ses checkpoints. |

Les grandes captures sont livrées en pleine résolution. Les versions HTML des sorties texte
permettent également de zoomer ou de sélectionner le texte. Aucun terminal ni résultat fictif
n'est fabriqué : seule la présentation de sorties enregistrées est adaptée pour la lisibilité.

Les chemins `runtime/` et `data/` restent locaux. Les preuves compactes JSON et les captures
sont versionnées ; les journaux complets Spark et les fichiers de données volumineux ne le sont pas.
