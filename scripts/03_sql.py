"""Partie 3 : schémas, CA DataFrame/SQL, jointure, UDF, Parquet et plans."""
import contextlib
import io
import json
import time
from statistics import median
from pyspark.sql import functions as F
from pyspark.sql.types import StringType
from common import ROOT,LAKE,EVIDENCE,session,schemas,refs,band,save,jobs

spark=session(3); sc=spark.sparkContext
orders=spark.read.schema(schemas()[0]).json(LAKE+'/bronze/history/orders_history.jsonl')
restaurants=refs(spark)
assert orders.count()==50000 and restaurants.count()==200
valid=orders.filter(F.col('order_id').isNotNull() & F.col('event_time').isNotNull() & (F.col('amount_mad')>=0))
delivered=valid.filter(F.col('status')=='DELIVERED').withColumn('cents',F.round(F.col('amount_mad')*100).cast('long'))
sc.setJobGroup('p3-ca','CA DataFrame')
t=time.perf_counter(); df_ca=delivered.groupBy('city').agg(F.sum('cents').alias('cents')).orderBy('city').collect(); df_time=time.perf_counter()-t
df_jobs=jobs(spark,'p3-ca')
delivered.createOrReplaceTempView('delivered')
t=time.perf_counter(); sql_ca=spark.sql('SELECT city, sum(cents) AS cents FROM delivered GROUP BY city ORDER BY city').collect(); sql_time=time.perf_counter()-t
expected=json.loads((EVIDENCE/'partie2_resultats.json').read_text())
expected_ca={r['city']:round(r['ca_mad']*100) for r in expected['cities']}
assert {r.city:r.cents for r in df_ca}=={r.city:r.cents for r in sql_ca}==expected_ca
sc.setJobGroup('p3-join','Jointure stream statique en batch et CA par categorie')
joined=valid.join(F.broadcast(restaurants),'restaurant_id','left')
buf=io.StringIO()
with contextlib.redirect_stdout(buf): joined.explain(True)
(EVIDENCE/'partie3_explain.txt').write_text(buf.getvalue(),encoding='utf-8')
assert 'BroadcastHashJoin' in buf.getvalue()
category_ca=joined.filter(F.col('status')=='DELIVERED').groupBy('city','category').agg(F.round(F.sum('amount_mad'),2).alias('ca_mad')).orderBy('city','category').collect()
def distance_band(value):
    if value is None: return None
    return 'court' if value<2 else ('moyen' if value<=5 else 'long')
udf_band=F.udf(distance_band,StringType())
# Cache identique, échauffement des deux variantes puis 3 essais alternés.
dist=valid.select('distance_km').cache(); dist.count()
versions={'udf':udf_band(F.col('distance_km')),'native':band(F.col('distance_km'))}
timings={k:[] for k in versions}; bands={}
for iteration in range(4):
    for name in (['udf','native'] if iteration%2==0 else ['native','udf']):
        t=time.perf_counter()
        rows=dist.select(versions[name].alias('band')).groupBy('band').count().collect()
        elapsed=time.perf_counter()-t
        bands[name]={r.band:r['count'] for r in rows}
        if iteration: timings[name].append(elapsed)
assert bands['udf']==bands['native']
# Limites exactes de la consigne.
boundary=spark.createDataFrame([(1.99,),(2.0,),(5.0,),(5.01,)],['distance_km'])
assert [r.band for r in boundary.select(band(F.col('distance_km')).alias('band')).collect()]==['court','moyen','moyen','long']
clean=joined.withColumn('distance_band',band(F.col('distance_km')))
path=LAKE+'/silver/orders_history/'
# Un résultat existant est relu et vérifié, jamais supprimé.
if not sc._jvm.org.apache.hadoop.fs.FileSystem.get(sc._jvm.java.net.URI(path),sc._jsc.hadoopConfiguration()).exists(sc._jvm.org.apache.hadoop.fs.Path(path)):
    clean.write.mode('errorifexists').partitionBy('city').parquet(path)
stored=spark.read.parquet(path)
assert stored.count()==50000 and stored.filter(F.col('category').isNull()).count()==0
assert stored.select('city').distinct().count()==4
assert {r.city:r.cents for r in stored.filter(F.col('status')=='DELIVERED').groupBy('city').agg(F.sum(F.round(F.col('amount_mad')*100).cast('long')).alias('cents')).collect()}==expected_ca
save('partie3_resultats.json',dict(app_id=sc.applicationId,rows=stored.count(),cities=4,
    ca_df_seconds=df_time,ca_sql_seconds=sql_time,ca_rdd_seconds=expected['ca_seconds'],
    ca=[r.asDict() for r in df_ca],category_ca=[r.asDict() for r in category_ca],
    udf_seconds=timings,median_seconds={k:median(v) for k,v in timings.items()},bands=bands['native'],
    equality_verified=True,physical_join='BroadcastHashJoin',df_jobs=df_jobs,join_jobs=jobs(spark,'p3-join')))
spark.stop()
