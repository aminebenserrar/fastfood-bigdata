"""Partie 5 : console, Bronze brut, agrégat complete et retard contrôlé."""
import json
import subprocess
import sys
import time
import uuid
from datetime import datetime,timedelta,timezone
from pyspark.sql import functions as F
from kafka import KafkaProducer
from common import ROOT,LAKE,session,stream,save,s3

spark=session(5)
run=uuid.uuid4().hex[:8]
raw,parsed=stream(spark,'fastfood-p5')
queries=[]
def remember(q): queries.append(q); return q
console=remember(parsed.writeStream.format('console').outputMode('append').option('truncate','false').option('numRows',5)
    .option('checkpointLocation',LAKE+'/checkpoints/p5/console').trigger(processingTime='5 seconds').start())
# Le sink text conserve exactement chaque JSON Kafka (JSONL, extension .txt).
bronze=remember(raw.select(F.col('value').cast('string').alias('value')).writeStream.format('text').outputMode('append')
    .option('path',LAKE+'/bronze/orders_raw/').option('checkpointLocation',LAKE+'/checkpoints/p5/bronze')
    .trigger(processingTime='5 seconds').start())
counts=remember(parsed.groupBy('city','status').count().writeStream.format('console').outputMode('complete')
    .option('numRows',20).option('truncate','false').option('checkpointLocation',LAKE+'/checkpoints/p5/counts')
    .trigger(processingTime='5 seconds').start())
# Sonde isolée : mêmes règles de watermark, sans confondre les retards aléatoires.
probe=(parsed.filter(F.col('order_id').startswith('TEST-WM-'+run))
       .withWatermark('event_time','10 minutes').groupBy(F.window('event_time','1 minute'),'order_id').count())
wm=remember(probe.writeStream.format('memory').queryName('watermark_probe').outputMode('update')
    .option('checkpointLocation',LAKE+'/checkpoints/p5/watermark/'+run).trigger(processingTime='5 seconds').start())
progress={}
try:
    producer=subprocess.Popen([sys.executable,str(ROOT/'producer.py'),'--mode','kafka','--rate','20','--n','1200','--run-id','P5-'+run])
    producer.wait(timeout=180)
    assert producer.returncode==0
    for q in queries: q.processAllAvailable()
    sender=KafkaProducer(bootstrap_servers='kafka:29092',value_serializer=lambda x:json.dumps(x).encode(),acks='all')
    now=datetime.now(timezone.utc)
    base=dict(restaurant_id='R-001',customer_id='C-TEST',city='Casablanca',status='CREATED',amount_mad=50.0,items_count=1,distance_km=1.0,courier_id='L-TEST')
    ontime=dict(base,order_id='TEST-WM-'+run+'-ONTIME',event_time=now.isoformat())
    sender.send('orders',value=ontime).get(timeout=30)
    wm.processAllAvailable()
    # Une micro-batch vide matérialise le watermark calculé à la précédente.
    wm.processAllAvailable()
    before=wm.lastProgress
    watermark=before.get('eventTime',{}).get('watermark')
    assert watermark and datetime.fromisoformat(watermark.replace('Z','+00:00'))>now-timedelta(minutes=15)
    late=dict(base,order_id='TEST-WM-'+run+'-LATE15',event_time=(now-timedelta(minutes=15)).isoformat())
    sender.send('orders',value=late).get(timeout=30); sender.flush(); sender.close()
    for q in queries: q.processAllAvailable()
    rows=spark.sql('SELECT order_id, count FROM watermark_probe').collect()
    assert ontime['order_id'] in [r.order_id for r in rows]
    assert late['order_id'] not in [r.order_id for r in rows]
    dropped=sum(o.get('numRowsDroppedByWatermark',0) for p in wm.recentProgress for o in p.get('stateOperators',[]))
    assert dropped>=1
    bronze_lines=spark.read.text(LAKE+'/bronze/orders_raw/').count()
    raw_batch=(spark.read.format('kafka').option('kafka.bootstrap.servers','kafka:29092').option('subscribe','orders').load())
    assert bronze_lines==raw_batch.count()
    batches=[p for p in console.recentProgress if p['numInputRows']>0]
    assert len(batches)>=2
    progress={name:q.recentProgress for name,q in [('console',console),('bronze',bronze),('counts',counts),('watermark',wm)]}
    save('partie5_resultats.json',dict(app_id=spark.sparkContext.applicationId,synthetic=True,
        producer_events=1200,bronze_lines=bronze_lines,console_data_batches=len(batches),
        on_time=ontime,late_event=late,watermark_before_late=watermark,
        late_dropped=dropped,late_absent_from_result=True,bronze_matches_kafka=True))
    save('partie5_progress.json',progress)
finally:
    for q in queries: q.stop()
    spark.stop()
