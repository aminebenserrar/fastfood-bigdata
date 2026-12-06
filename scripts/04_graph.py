"""Partie 4 : graphe biparti, algorithmes et validations indépendantes."""
import json
import uuid
from pyspark.sql import functions as F
from graphframes import GraphFrame
from graphframes.lib import AggregateMessages as AM
from common import EVIDENCE,LAKE,session,refs,save

spark=session(4,driver_memory='2g'); sc=spark.sparkContext
# GraphFrames 0.8.3 : éviter l'expansion des plans AQE dans l'algorithme itératif.
spark.conf.set('spark.sql.adaptive.enabled','false')
orders=spark.read.parquet(LAKE+'/silver/orders_history/').filter(F.col('status')=='DELIVERED')
clients=orders.select(F.col('customer_id').alias('id')).distinct().withColumn('type',F.lit('client')).withColumn('city',F.lit(None).cast('string')).withColumn('category',F.lit(None).cast('string'))
restaurants=refs(spark).select(F.col('restaurant_id').alias('id'),F.lit('restaurant').alias('type'),F.col('restaurant_city').alias('city'),'category')
vertices=clients.unionByName(restaurants).cache()
edges=(orders.groupBy('customer_id','restaurant_id').agg(F.count('*').alias('orders'),F.sum(F.round(F.col('amount_mad')*100).cast('long')).alias('amount_cents'))
       .select(F.col('customer_id').alias('src'),F.col('restaurant_id').alias('dst'),'orders','amount_cents').cache())
g=GraphFrame(vertices,edges)
indeg=g.inDegrees.orderBy(F.desc('inDegree'),'id').limit(10).collect()
outdeg=g.outDegrees.orderBy(F.desc('outDegree'),'id').limit(10).collect()
assert sum(r.inDegree for r in g.inDegrees.collect())==edges.count()
pr=g.pageRank(resetProbability=.15,maxIter=10)
toppr=pr.vertices.filter(F.col('type')=='restaurant').orderBy(F.desc('pagerank'),'id').limit(10).collect()
sc.setCheckpointDir(LAKE+'/checkpoints/graphframes/'+uuid.uuid4().hex)
components=g.connectedComponents(checkpointInterval=1).cache()
sizes=components.groupBy('component').count().orderBy(F.desc('count'))
ncomponents=sizes.count(); largest=sizes.first()['count']
# Oracle union-find Python vérifie les composantes (pas seulement leur affichage).
parent={r.id:r.id for r in vertices.select('id').collect()}
def root(x):
    while parent[x]!=x:
        parent[x]=parent[parent[x]]; x=parent[x]
    return x
for e in edges.select('src','dst').collect(): parent[root(e.src)]=root(e.dst)
counts={}
for v in parent: counts[root(v)]=counts.get(root(v),0)+1
assert len(counts)==ncomponents and max(counts.values())==largest
motifs=(g.find('(c)-[e1]->(r1); (c)-[e2]->(r2)')
        .filter((F.col('r1.id')<F.col('r2.id')) & (F.col('r1.category')==F.col('r2.category'))))
examples=motifs.select(F.col('c.id').alias('customer'),F.col('r1.id').alias('r1'),F.col('r2.id').alias('r2'),F.col('r1.category').alias('category')).orderBy('customer','r1','r2').limit(5).collect()
assert examples
sample=examples[0]
visited=edges.filter(F.col('src')==sample.customer).select(F.col('dst').alias('id'))
candidates=(pr.vertices.filter((F.col('type')=='restaurant') & (F.col('category')==sample.category))
            .join(visited,'id','left_anti').orderBy(F.desc('pagerank'),'id'))
recommendation=candidates.first()
assert recommendation is not None and visited.filter(F.col('id')==recommendation.id).count()==0
messages=g.aggregateMessages(F.sum(AM.msg).alias('ca_cents'),sendToDst=AM.edge['amount_cents'])
grouped=edges.groupBy('dst').agg(F.sum('amount_cents').alias('expected'))
assert messages.join(grouped,messages.id==grouped.dst).filter(F.col('ca_cents')!=F.col('expected')).count()==0
assert messages.count()==grouped.count()
top5=json.loads((EVIDENCE/'partie2_resultats.json').read_text())['top5']
save('partie4_resultats.json',dict(app_id=sc.applicationId,vertices=vertices.count(),edges=edges.count(),
    top10_inDegrees=[r.asDict() for r in indeg],top10_outDegrees=[r.asDict() for r in outdeg],
    top10_PageRank=[r.asDict() for r in toppr],components=ncomponents,largest_component=largest,
    components_oracle_verified=True,motifs=[r.asDict() for r in examples],
    recommendation=dict(customer=sample.customer,category=sample.category,restaurant=recommendation.id,already_visited=False),
    aggregateMessages=[r.asDict() for r in messages.orderBy('id').collect()],aggregateMessages_verified=True,
    rdd_top5=top5,top5_overlap=sorted(set(x[0] for x in top5)&set(r.id for r in toppr[:5]))))
spark.stop()
