"""Rapport PDF local, fondé exclusivement sur les résultats enregistrés."""
import json
from pathlib import Path
from xml.sax.saxutils import escape
from reportlab.lib import colors
from reportlab.lib.pagesizes import A4
from reportlab.lib.styles import getSampleStyleSheet,ParagraphStyle
from reportlab.lib.units import cm
from reportlab.pdfbase import pdfmetrics
from reportlab.pdfbase.ttfonts import TTFont
from reportlab.platypus import SimpleDocTemplate,Paragraph,Spacer,Table,TableStyle,Image,PageBreak
from pypdf import PdfReader

ROOT=Path(__file__).resolve().parents[1]; E=ROOT/'evidence'; OUT=ROOT/'livrables'; OUT.mkdir(exist_ok=True)
def load(n): return json.loads((E/n).read_text(encoding='utf-8-sig'))
r2=load('partie2_resultats.json'); r3=load('partie3_resultats.json'); r4=load('partie4_resultats.json')
r5=load('partie5_resultats.json'); r6=load('partie6_resultats.json'); history=load('partie6_history.json')
pdfmetrics.registerFont(TTFont('Arial','C:/Windows/Fonts/arial.ttf'))
pdfmetrics.registerFont(TTFont('ArialBold','C:/Windows/Fonts/arialbd.ttf'))
pdfmetrics.registerFontFamily('Arial',normal='Arial',bold='ArialBold')
styles=getSampleStyleSheet()
styles.add(ParagraphStyle(name='BodyFR',fontName='Arial',fontSize=10,leading=14,spaceAfter=8,textColor=colors.HexColor('#183044')))
styles.add(ParagraphStyle(name='TitleFR',fontName='ArialBold',fontSize=21,leading=25,spaceAfter=15,textColor=colors.HexColor('#114b5f')))
styles.add(ParagraphStyle(name='SubFR',fontName='ArialBold',fontSize=12,leading=15,spaceBefore=8,spaceAfter=7,textColor=colors.HexColor('#114b5f')))
styles.add(ParagraphStyle(name='SmallFR',fontName='Arial',fontSize=8,leading=11,spaceAfter=6))
story=[]
def title(t): story.append(Paragraph(escape(t),styles['TitleFR']))
def sub(t): story.append(Paragraph(escape(t),styles['SubFR']))
def para(t): story.append(Paragraph(t,styles['BodyFR']))
def table(rows,widths=None):
    cells=[[Paragraph(escape(str(c)),styles['SmallFR']) for c in row] for row in rows]
    t=Table(cells,colWidths=widths,repeatRows=1,hAlign='LEFT')
    t.setStyle(TableStyle([('BACKGROUND',(0,0),(-1,0),colors.HexColor('#e0eff2')),('VALIGN',(0,0),(-1,-1),'TOP'),
        ('GRID',(0,0),(-1,-1),.3,colors.HexColor('#bbccd2')),('LEFTPADDING',(0,0),(-1,-1),7),('RIGHTPADDING',(0,0),(-1,-1),7)]))
    story.extend([t,Spacer(1,8)])
def figure(name,caption,maxh=8*cm):
    img=Image(str(E/name)); ratio=min(17*cm/img.imageWidth,maxh/img.imageHeight)
    img.drawWidth=img.imageWidth*ratio; img.drawHeight=img.imageHeight*ratio
    story.extend([img,Paragraph(escape(caption),styles['SmallFR'])])
def page(): story.append(PageBreak())
def money(x): return f'{x:,.2f}'.replace(',',' ').replace('.',',')

title('FastFood.ma — Pipeline Big Data')
para('Rapport technique • Amine Benserrar • 6 décembre 2026<br/>Spark 3.5.7 / Kafka KRaft / MinIO / GraphFrames / Delta Lake')
sub('1. Déploiement et positionnement')
para('Le cluster fonctionne dans Docker Desktop sur Windows : un Master, deux Workers (un cœur chacun), Kafka, MinIO et Jupyter. Un History Server supplémentaire conserve les DAG après la fin des applications. Le topic <b>orders</b> a trois partitions ; le bucket <b>lake</b> existe. Le notebook de contrôle utilise <b>spark://spark-master:7077</b>, affiche deux cœurs et calcule 55.')
table([['Composant','Rôle dans ce déploiement'],['Driver','Processus PySpark dans Jupyter : construit le plan, demande les ressources et ordonne les tâches.'],['Executors','Processus JVM sur les deux Workers : exécutent les tâches et conservent les partitions en mémoire.'],['Cluster Manager','Le Master standalone affecte les ressources ; les Workers hébergent les Executors.'],['SparkContext','Point de liaison du Driver au cluster, création des RDD et soumission des jobs.']],[4*cm,13*cm])
para('MapReduce matérialise de nombreux résultats intermédiaires sur disque : Spark peut réutiliser les données en mémoire pour calculer CA, panier moyen et graphes. MapReduce est centré sur le batch ; Structured Streaming réutilise les API structurées pour actualiser les indicateurs Kafka en micro-batches.')
figure('01_spark_master.png','Figure 1 — Spark Master : deux Workers ALIVE ; capture réelle.',9*cm)
para('<b>Périmètre :</b> les fichiers du professeur n’étaient pas disponibles. Le producteur et les 200 restaurants sont des remplacements synthétiques autorisés. Tous les chiffres ci-dessous décrivent ce jeu de test.')
page()

title('2. Historique et SparkCore / RDD')
m=load('historique_manifest.json')
para(f"Le producteur génère exactement {m['events']} événements, dont {m['duplicates']} doublons injectés (2,08 %) et {m['late']} retards (4,97 %, de 1 à 15 minutes). Les quatre états sont CREATED, PICKED_UP, DELIVERED et CANCELLED. Le JSONL est copié dans lake/bronze/history/ ; {r2['delivered']} événements DELIVERED sont retenus.")
table([['Ville','CA (MAD)','Livraisons','Panier moyen (MAD)']]+[[r['city'],money(r['ca_mad']),r['orders'],money(r['panier_moyen_mad'])] for r in r2['cities']],[4*cm,4.5*cm,3*cm,5.5*cm])
para('Top 5 par nombre de livraisons : '+', '.join(f'{k} ({v})' for k,v in r2['top5'])+'. Les doublons restent inclus dans ce batch, comme le prescrit le filtre du sujet ; le dédoublonnage arrive en Partie 6.')
para('textFile, map(json.loads), filter et reduceByKey sont des transformations paresseuses. collect et takeOrdered déclenchent le calcul. Le panier moyen utilise une seule réduction des couples (somme en centimes, nombre). Les résultats sont comparés à un oracle Python indépendant sur les 50 000 lignes.')
para(f"Le job CA comporte {r2['ca_stages']} stages. reduceByKey redistribue les enregistrements selon leur clé ville : c’est le shuffle, frontière entre stages. toDebugString montre ShuffledRDD. Le lineage décrit les dépendances ; après la perte d’une partition, Spark recalcule sa lignée à partir des sources, tant qu’elles restent disponibles.")
figure('02_dag_stages.png','Figure 2 — DAG du job CA RDD, deux stages et échanges shuffle. Version pleine taille dans evidence/.',10*cm)
page()

title('3. Spark SQL et DataFrames')
para('Les JSON sont lus avec StructType explicite, sans inférence. Le CA DataFrame et SQL est exactement égal au CA RDD en centimes. La jointure avec les 200 restaurants permet le CA par ville et catégorie. Les 50 000 lignes enrichies sont relues et vérifiées dans lake/silver/orders_history/, partitionné par city.')
table([['Calcul','Temps mesuré'],['RDD, CA',f"{r2['ca_seconds']:.3f} s"],['DataFrame, CA',f"{r3['ca_df_seconds']:.3f} s"],['SQL, CA',f"{r3['ca_sql_seconds']:.3f} s"],['UDF distance_band, médiane de 3 essais',f"{r3['median_seconds']['udf']:.3f} s"],['when/otherwise, médiane de 3 essais',f"{r3['median_seconds']['native']:.3f} s"]],[11*cm,6*cm])
para('Les seuils testés sont : court si distance &lt; 2 ; moyen si 2 ≤ distance ≤ 5 ; long au-delà. Les versions UDF et native produisent les mêmes comptes. Le benchmark évalue le résultat par groupBy (un simple count aurait pu éliminer la colonne), sur le même cache, après échauffement et avec alternance des essais. Les mesures RDD/DF/SQL ne neutralisent pas tous les effets de démarrage et de cache : aucune accélération universelle n’en est déduite.')
sub('Lecture de explain(True)')
para('Le plan logique décrit lecture, filtre et jointure. Le plan analysé résout colonnes et types. Catalyst simplifie le plan optimisé et pousse les projections/filtres possibles. Le plan physique observé utilise <b>BroadcastHashJoin</b> : le petit référentiel est diffusé aux Executors. BroadcastExchange matérialise cette diffusion ; la grande table n’a pas à être entièrement repartitionnée pour cette jointure. Les plans complets sont dans evidence/partie3_explain.txt.')
table([['API','Typage et optimisation'],['RDD','Objets Python libres ; transformations explicites ; pas d’optimisation relationnelle Catalyst.'],['DataFrame','Schéma de colonnes, contrôlé à l’analyse ; Catalyst et exécution JVM optimisée (Tungsten / génération de code).'],['Dataset typé','API Scala/Java, types de domaine et encoders ; bénéficie de Catalyst. Pas d’API Dataset typée équivalente en PySpark.']],[4*cm,13*cm])
para('Une UDF Python traverse la frontière JVM/Python et reste opaque pour plusieurs optimisations ; when/otherwise reste dans le moteur SQL. Les captures 03_dag_stages.png et 03_explain.png documentent l’exécution réelle.')
page()

title('4. Analyse du graphe')
para(f"GraphFrames 0.8.3-spark3.5-s_2.12 représente {r4['vertices']} sommets et {r4['edges']} arêtes. Les sommets sont les clients et restaurants ; une arête client → restaurant agrège le nombre de livraisons et leur montant. inDegree compte les clients distincts, outDegree les restaurants distincts d’un client.")
table([['Rang','Restaurant PageRank','Score','Restaurant degré','Clients distincts']]+[[i+1,r4['top10_PageRank'][i]['id'],f"{r4['top10_PageRank'][i]['pagerank']:.5f}",r4['top10_inDegrees'][i]['id'],r4['top10_inDegrees'][i]['inDegree']] for i in range(10)],[1.3*cm,4.6*cm,3*cm,4.8*cm,3.3*cm])
para('PageRank utilise resetProbability=0,15 et 10 itérations. Le top RDD compte les livraisons ; PageRank dépend du nombre et de la structure des relations et ne pondère pas automatiquement par le montant ou le nombre de commandes de chaque arête. Intersection des deux top 5 : '+', '.join(r4['top5_overlap'])+'.')
para(f"Composantes connexes (direction ignorée) : <b>{r4['components']}</b> ; plus grande : <b>{r4['largest_component']}</b> sommets. Un union-find Python confirme ces deux valeurs. Avec la version imposée, AQE est désactivé pour éviter l’expansion du plan ; le Driver dispose de 2 Go et un checkpoint est pris à chaque itération.")
rec=r4['recommendation']; motif=r4['motifs'][0]
para(f"Le motif (c)→(r1), (c)→(r2), avec r1 ≠ r2 et même catégorie, trouve par exemple {motif['customer']} chez {motif['r1']} et {motif['r2']}. Recommandation : {rec['restaurant']} à {rec['customer']}, catégorie {rec['category']}, après exclusion des restaurants déjà visités. aggregateMessages envoie le montant vers dst ; les 200 résultats concordent avec groupBy.")
para('GraphX offre Graph[VD, ED], des RDD et Pregel en Scala. GraphFrames expose des DataFrames, motifs et optimisations Catalyst depuis PySpark. Dans Pregel, les sommets reçoivent des messages, mettent à jour leur état puis envoient de nouveaux messages à chaque super-étape. PageRank itère ce mécanisme ; aggregateMessages réalise ici une seule agrégation des messages, sans boucle de convergence.')
page()

title('5. Structured Streaming et watermark')
para(f"Le producteur a publié {r5['producer_events']} événements à 20 événements/s. Le sink console a traité {r5['console_data_batches']} micro-batches contenant des données. Bronze contient {r5['bronze_lines']} lignes, exactement autant que la source Kafka lors du contrôle.")
para('Kafka → from_json (schéma explicite) → sinks : console append pour les événements, console complete pour les comptes ville/statut, et fichiers JSONL bruts dans lake/bronze/orders_raw/. Le sink text conserve le JSON original sans réécriture ; ses fichiers ont l’extension .txt. Chaque requête possède son checkpoint propre.')
sub('Test contrôlé d’un retard de 15 minutes')
table([['Observation','Valeur réelle'],['Événement à l’heure',r5['on_time']['event_time']],['Watermark avant injection tardive',r5['watermark_before_late']],['Événement retardé',r5['late_event']['event_time']],['Lignes écartées par watermark (sonde)',r5['late_dropped']],['Événement tardif absent du résultat',r5['late_absent_from_result']]],[8*cm,9*cm])
para('La sonde isolée utilise une fenêtre d’une minute avec watermark de dix minutes. L’événement tardif est plus ancien que la limite déjà matérialisée : il est écarté de l’agrégat avec état, mais reste dans Bronze. Un watermark ne supprime pas automatiquement un flux brut ; son effet dépend de l’opération avec état. La limite dépend du plus grand event_time observé, et non simplement de l’horloge du PC.')
sub('Table infinie, triggers et sorties')
para('La source ajoute des lignes à une table conceptuellement infinie ; les transformations maintiennent la table de résultat, et le sink en publie les changements. Le trigger de cinq secondes lance des micro-batches ; si un batch dure plus longtemps, ce n’est pas une garantie de latence de cinq secondes. Le mode continu vise une plus faible latence, avec moins d’opérations compatibles et une garantie at-least-once.')
table([['Mode','Ce qui est émis'],['append','Nouvelles lignes définitives ; agrégats fenêtrés seulement après finalisation par watermark.'],['update','Lignes du résultat modifiées dans le batch.'],['complete','Toute la table agrégée à chaque batch ; l’état complet est conservé.']],[3*cm,14*cm])
para('Preuves : partie5_progress.json contient les offsets et métriques ; 05_microbatches.png montre plusieurs sorties console successives.')
page()

title('6. Pipeline Silver et Gold')
para('Le flux valide est dédoublonné par (order_id, status), avec watermark de dix minutes. Un changement d’état reste donc un événement distinct. La jointure stream-static apporte nom, catégorie et coordonnées ; distance_band et date sont ajoutés. Silver est un sink Parquet append avec partitions city/date et journal de commits Spark.')
table([['Fenêtre','Définition retenue'],['Tumbling 10 min','CA et nombre des commandes DELIVERED, pour ne pas compter trois fois le prix d’une commande. Montants additionnés en centimes.'],['Sliding 10 min / pas 5 min','Annulations / (DELIVERED + CANCELLED), par ville et fenêtre. Les seuls états terminaux constituent le dénominateur.'],['Session, inactivité 5 min','Par courier_id ; durée observée = dernier événement − premier. La fenêtre inclut aussi les cinq minutes finales d’inactivité, présentées séparément.']],[4.3*cm,12.7*cm])
para('Gold lit Silver avec son propre checkpoint et actualise lake/gold/kpi_city_10min/ en Delta Lake 3.3.2. foreachBatch réalise un MERGE sur (ville, début, fin), avec les valeurs absolues du résultat. Rejouer un batch remplace les mêmes clés et ne réadditionne pas les montants. Un seul écrivain Gold est lancé à la fois.')
table([['Ville','Début de fenêtre (UTC)','Livraisons','CA (MAD)']]+[[r['city'],r['window_start'],r['orders'],money(r['ca_mad'])] for r in r6['gold'][:10]],[3*cm,6*cm,3*cm,5*cm])
para(f"Le tableau présente un extrait de 10 lignes. Les {len(r6['gold'])} lignes Gold sont égales au recalcul batch depuis Silver sur ce jeu. Les fenêtres sliding sont comprises entre 0 et 1 ; {r6['session_count']} sessions de livreurs sont observées. Les sorties sliding/session sont démonstratives, en mémoire et en mode complete ; elles ne sont pas présentées comme des tables durables.")
para('Limite à connaître : dropDuplicates avec une clé sans event_time, tel que demandé, ne permet pas une éviction bornée de toutes les clés dans Spark 3.5. Pour un flux durable à très grande échelle, étudier dropDuplicatesWithinWatermark et une politique métier de réconciliation des retards. Ici, les enregistrements trop anciens restent auditables dans Bronze.')
page()

title('7. Reprise, offsets et exactly-once')
para(f"Les requêtes Silver et Gold ont été réellement arrêtées pendant {r6['downtime_seconds']:.1f} secondes. Le producteur a continué à publier {r6['producer_during_stop']} événements. Après redémarrage avec les mêmes checkpoints, les query IDs sont conservés et la lecture reprend aux offsets sauvegardés.")
table([['Contrôle','Résultat'],['Silver avant arrêt',r6['before']],['Silver après reprise',r6['after']],['Silver après une seconde reprise sans nouvelles données',r6['after_second_restart']],['Événements Kafka examinés par l’oracle',r6['replay_oracle']['raw_kafka']],['Retards rejetés par watermark',r6['replay_oracle']['late_discarded']],['Doublons rejetés',r6['replay_oracle']['duplicates_discarded']],['Clés Silver exactement égales au rejeu Python',r6['replay_oracle']['keys_exactly_match']]],[12*cm,5*cm])
para('L’oracle rejoue chaque intervalle [startOffset, endOffset[ et le batchWatermarkMs du batch précédent (règle Spark 3.5 pour les retards) depuis les fichiers checkpoints/p6/silver/offsets/. Il distingue les exclusions voulues (retard et doublons) d’une perte technique. L’absence de perte est vérifiée pour les événements admissibles ; elle ne signifie pas que le watermark conserve tous les événements tardifs.')
table([['Version Delta','Horodatage','Opération']]+[[h['version'],h['timestamp'],h['operation']] for h in history[:6]],[3*cm,8*cm,6*cm])
para('DESCRIBE HISTORY confirme les transactions Delta. La source Kafka est rejouable ; les checkpoints conservent progression et état ; les sinks Parquet/Delta empêchent la duplication logique grâce aux commits ou au MERGE idempotent. Console n’est pas un stockage transactionnel : un rejeu peut réafficher une ligne.')
para('La commande kafka-consumer-groups.sh --describe est exécutée et capturée. Structured Streaming ne publie pas ses offsets de progression comme un consumer Kafka classique : un groupe absent ou sans offsets engagés n’invalide pas la reprise. Les checkpoints Spark sont l’autorité ; aucune valeur CURRENT-OFFSET fictive n’est ajoutée.')
para('Le groupe distinct fastfood-audit sert de comparaison : un consumer classique lit réellement le topic et committe ses propres offsets. Ses CURRENT-OFFSET et son lag sont consultables ; ce groupe n’est pas celui de Spark.')
para('Preuves complètes : partie6_offsets.json, partie6_progress.json, partie6_history.json, partie6_resultats.json et 06_consumer_groups.png.')
page()

title('8. Reproduction, preuves et limites')
para('Le dépôt privé est disponible à https://github.com/aminebenserrar/fastfood-bigdata. Un commit français clôt chaque partie après vérification. Le README contient les commandes de lancement, d’exécution et le scénario de soutenance de dix minutes.')
table([['Preuve','Fichier dans evidence/'],['Cluster','01_spark_master.png'],['RDD : DAG et stages','02_dag_stages.png'],['SQL : DAG, stages, plan','03_dag_stages.png ; 03_explain.png'],['Graphes','04_pagerank_composantes.png'],['Streaming','05_microbatches.png ; partie5_progress.json'],['Stockage Bronze/Silver/Gold','06_minio_layers.png ; minio_recursive.txt'],['Delta et reprise','06_history_reprise.png ; partie6_offsets.json'],['Groupes Kafka','06_consumer_groups.png ; kafka_consumer_groups.txt']],[6*cm,11*cm])
para('Les captures des interfaces sont réelles. Certaines sorties terminal sont mises en page à partir des fichiers de logs et de résultats enregistrés ; leur légende indique cette provenance. Les fichiers pleine taille sont fournis séparément pour conserver la lisibilité.')
sub('Précautions de reproduction')
para('Conserver .env, les volumes Kafka/MinIO et les checkpoints. Ne pas lancer deux écrivains Silver/Gold concurrents avec le même checkpoint. Le producteur refuse d’écraser un historique ; la copie MinIO refuse un objet différent. Les événements sont synthétiques ; aucune conclusion commerciale ne doit être tirée de ces indicateurs. Le broker unique et le PC local sont adaptés au TP, pas à une haute disponibilité réelle.')
sub('Références techniques')
for label,url in [
    ('Sujet du projet','Projet_EcosystemeBigData2.pdf, pages 2 à 8 (pagination du document)'),
    ('Spark 3.5.7, Structured Streaming','https://spark.apache.org/docs/3.5.7/structured-streaming-programming-guide.html'),
    ('Spark 3.5.7, intégration Kafka','https://spark.apache.org/docs/3.5.7/structured-streaming-kafka-integration.html'),
    ('Compatibilité Delta/Spark','https://docs.delta.io/releases/'),
    ('Delta, écriture streaming','https://docs.delta.io/delta-streaming/'),
    ('GraphFrames, API et algorithmes','https://graphframes.io/')]:
    story.append(Paragraph(escape(label+' : '+url),styles['SmallFR']))

def footer(canvas,doc):
    canvas.setFont('Arial',8); canvas.setFillColor(colors.HexColor('#607d8b'))
    canvas.drawString(1.7*cm,1*cm,'FastFood.ma • Données synthétiques • Résultats exécutés sur Docker Windows')
    canvas.drawRightString(A4[0]-1.7*cm,1*cm,str(doc.page))

path=OUT/'Rapport_FastFood_ma.pdf'
doc=SimpleDocTemplate(str(path),pagesize=A4,rightMargin=1.7*cm,leftMargin=1.7*cm,topMargin=1.5*cm,bottomMargin=1.7*cm,
    title='FastFood.ma — Rapport Big Data',author='Amine Benserrar')
doc.build(story,onFirstPage=footer,onLaterPages=footer)
pages=len(PdfReader(path).pages)
assert pages<=10,f'Rapport trop long : {pages} pages'
print(path,'pages:',pages)

# Fiche séparée de soutenance, sans allonger le rapport de huit pages.
defense=[Paragraph('Soutenance FastFood.ma — 10 minutes',styles['TitleFR']),
    Paragraph('Préparer Docker, Spark Master, MinIO, le History Server et les captures. Ouvrir deux terminaux dans le projet. Les données de démonstration sont synthétiques.',styles['BodyFR'])]
schedule=[['Temps','Action et message à expliquer'],
    ['0:00–1:00','Présenter l’objectif et l’architecture ; montrer deux Workers ALIVE.'],
    ['1:00–2:00','Montrer orders (3 partitions) et lake. Lancer le pipeline (A), puis le producteur (B).'],
    ['2:00–3:00','CA / panier moyen et DAG RDD : action, shuffle, deux stages, lineage.'],
    ['3:00–4:00','explain(True), BroadcastHashJoin, schémas, Parquet et mesure UDF/native.'],
    ['4:00–5:00','PageRank et composantes ; distinguer influence, clients distincts et nombre de livraisons.'],
    ['5:00–6:00','Observer les progressions Kafka ; expliquer la preuve du retard de 15 minutes et sa conservation Bronze.'],
    ['6:00–8:00','Arrêter A avec Ctrl+C, laisser B produire deux minutes. Expliquer tumbling, sliding et session.'],
    ['8:00–9:00','Relancer A avec les mêmes checkpoints. Montrer les nouveaux micro-batches, Gold et DESCRIBE HISTORY.'],
    ['9:00–10:00','Expliquer exactly-once et les exclusions voulues. Arrêter B puis A ; répondre aux questions.']]
t=Table([[Paragraph(escape(c),styles['SmallFR']) for c in row] for row in schedule],colWidths=[3*cm,14*cm])
t.setStyle(TableStyle([('BACKGROUND',(0,0),(-1,0),colors.HexColor('#e0eff2')),('GRID',(0,0),(-1,-1),.3,colors.grey),('VALIGN',(0,0),(-1,-1),'TOP'),('TOPPADDING',(0,0),(-1,-1),6),('BOTTOMPADDING',(0,0),(-1,-1),6)]))
defense.extend([t,Spacer(1,12),Paragraph('Commandes à préparer',styles['SubFR'])])
for label,cmd in [('A — pipeline','docker compose exec jupyter /opt/jupyter/bin/python -u /opt/project/scripts/06_pipeline.py --live'),
                  ('B — producteur','docker compose exec jupyter /opt/jupyter/bin/python -u /opt/project/producer.py --mode kafka --rate 20')]:
    defense.append(Paragraph(escape(label+' : '+cmd),styles['SmallFR']))
defense.append(Paragraph(f"Preuve de secours réellement exécutée : Silver {r6['before']} → {r6['after']}, puis {r6['after_second_restart']} après une seconde reprise sans entrée. Gold est comparé au batch ; les offsets Kafka sont contrôlés dans le checkpoint. Ne pas présenter une capture comme une exécution en direct.",styles['BodyFR']))
defense.append(Paragraph('Questions à préparer : pourquoi le groupe Spark peut-il être absent de kafka-consumer-groups ? Pourquoi un watermark ne filtre-t-il pas Bronze ? Pourquoi ne pas sommer CREATED et DELIVERED ? Pourquoi l’UDF traverse-t-elle Python/JVM ? Que recalcule Spark si une partition est perdue ?',styles['SmallFR']))
SimpleDocTemplate(str(OUT/'Soutenance_10_minutes.pdf'),pagesize=A4,leftMargin=1.7*cm,rightMargin=1.7*cm,topMargin=1.5*cm,bottomMargin=1.7*cm).build(defense,onFirstPage=footer,onLaterPages=footer)
