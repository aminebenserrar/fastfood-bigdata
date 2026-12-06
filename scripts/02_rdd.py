"""Partie 2 : les doublons bruts restent inclus, conformément à filter DELIVERED."""
import json
import time
from collections import defaultdict,Counter
from common import ROOT,LAKE,EVIDENCE,session,save,upload_once,jobs

history=ROOT/'data/orders_history.jsonl'
upload_once(history,'bronze/history/orders_history.jsonl')
spark=session(2); sc=spark.sparkContext
sc.setJobGroup('p2-ca','CA et panier moyen RDD : reduceByKey')
start=time.perf_counter()
rdd=sc.textFile(LAKE+'/bronze/history/orders_history.jsonl',minPartitions=2).map(json.loads)
delivered=rdd.filter(lambda x:x['status']=='DELIVERED')
ca=delivered.map(lambda x:(x['city'],int(round(x['amount_mad']*100)))).reduceByKey(lambda a,b:a+b)
revenue=dict(ca.collect())
elapsed=time.perf_counter()-start
ca_jobs=jobs(spark,'p2-ca')
stats=delivered.map(lambda x:(x['city'],(int(round(x['amount_mad']*100)),1))).reduceByKey(lambda a,b:(a[0]+b[0],a[1]+b[1])).collect()
top=delivered.map(lambda x:(x['restaurant_id'],1)).reduceByKey(lambda a,b:a+b).takeOrdered(5,key=lambda kv:(-kv[1],kv[0]))
lineage=ca.toDebugString().decode()
(EVIDENCE/'partie2_lineage.txt').write_text(lineage,encoding='utf-8')
# Oracle Python indépendant sur les 50 000 lignes.
expected=defaultdict(lambda:[0,0]); counts=Counter(); total=0
for line in history.open(encoding='utf-8'):
    e=json.loads(line); total+=1
    if e['status']=='DELIVERED':
        expected[e['city']][0]+=int(round(e['amount_mad']*100)); expected[e['city']][1]+=1
        counts[e['restaurant_id']]+=1
assert total==50000
assert revenue=={city:v[0] for city,v in expected.items()}
assert dict(stats)=={city:tuple(v) for city,v in expected.items()}
assert top==sorted(counts.items(),key=lambda x:(-x[1],x[0]))[:5]
save('partie2_resultats.json',dict(app_id=sc.applicationId,synthetic=True,events=total,
    delivered=sum(v[1] for v in expected.values()),ca_seconds=elapsed,
    cities=[dict(city=city,ca_mad=cents/100,orders=n,panier_moyen_mad=round(cents/100/n,4)) for city,(cents,n) in sorted(stats)],
    top5=top,ca_jobs=ca_jobs,ca_stages=len({s for j in ca_jobs for s in j['stages']}),oracle_verified=True))
spark.stop()
