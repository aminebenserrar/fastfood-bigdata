"""Lecture batch de Silver/Gold pour la soutenance, sans modifier les données."""
import hashlib
import json
import urllib.request
from common import session,LAKE,ROOT,s3,save

spark=session('6 - inspection')
try:
    silver=spark.read.parquet(LAKE+'/silver/orders_clean/')
    total=silver.count(); unique=silver.select('order_id','status').distinct().count()
    print('Silver total:',total,'Cles distinctes:',unique)
    assert total==unique
    stored=s3().get_object(Bucket='lake',Key='bronze/history/orders_history.jsonl')['Body'].read()
    digest=hashlib.sha256(stored).hexdigest()
    assert digest==hashlib.sha256((ROOT/'data/orders_history.jsonl').read_bytes()).hexdigest()
    history_count=spark.read.parquet(LAKE+'/silver/orders_history/').count()
    assert history_count==50000
    cluster=json.load(urllib.request.urlopen('http://spark-master:8080/json/'))
    assert cluster['aliveworkers']==2
    spark.read.format('delta').load(LAKE+'/gold/kpi_city_10min/').orderBy('window_start','city').show(100,truncate=False)
    spark.sql('DESCRIBE HISTORY delta.`s3a://lake/gold/kpi_city_10min/`').select('version','timestamp','operation','operationMetrics').show(20,truncate=False)
    save('verification_stockage.json',dict(history_sha256=digest,history_sha256_matches=True,
        silver_history_rows=history_count,silver_stream_rows=total,silver_unique_keys=unique,alive_workers=2))
finally: spark.stop()
