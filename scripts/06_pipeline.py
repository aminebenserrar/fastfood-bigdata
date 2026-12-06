"""Partie 6 : Silver durable, fenêtres, Delta idempotent et reprise réelle de 120 s."""
import argparse
import json
import subprocess
import sys
import time
import uuid
from datetime import datetime,timezone
from pyspark.sql import functions as F
from common import ROOT,EVIDENCE,LAKE,session,schemas,refs,band,save,s3

p=argparse.ArgumentParser(); p.add_argument('--live',action='store_true'); args=p.parse_args()
spark=session(6); sc=spark.sparkContext
SILVER=LAKE+'/silver/orders_clean/'
GOLD=LAKE+'/gold/kpi_city_10min/'
CHECK=LAKE+'/checkpoints/p6/'
all_progress={}; queries=[]

def bronze_query():
    raw=(spark.readStream.format('kafka').option('kafka.bootstrap.servers','kafka:29092')
         .option('subscribe','orders').option('startingOffsets','earliest').option('maxOffsetsPerTrigger',1000).load())
    q=(raw.select(F.col('value').cast('string').alias('value')).writeStream.format('text').outputMode('append')
       .option('path',LAKE+'/bronze/orders_raw/').option('checkpointLocation',LAKE+'/checkpoints/p5/bronze')
       .trigger(processingTime='5 seconds').start())
    queries.append(q); return q

def silver_query():
    raw=(spark.readStream.format('kafka').option('kafka.bootstrap.servers','kafka:29092')
         .option('subscribe','orders').option('startingOffsets','earliest')
         .option('kafka.group.id','fastfood-p6-silver').option('maxOffsetsPerTrigger',1000).load())
    parsed=raw.select(F.from_json(F.col('value').cast('string'),schemas()[0]).alias('o')).select('o.*')
    valid=parsed.filter(F.col('order_id').isNotNull() & F.col('event_time').isNotNull() &
                        F.col('status').isin('CREATED','PICKED_UP','DELIVERED','CANCELLED') & (F.col('amount_mad')>=0))
    dedup=valid.withWatermark('event_time','10 minutes').dropDuplicates(['order_id','status'])
    enriched=(dedup.join(F.broadcast(refs(spark)),'restaurant_id','left')
              .withColumn('distance_band',band(F.col('distance_km'))).withColumn('date',F.to_date('event_time')))
    q=(enriched.writeStream.format('parquet').partitionBy('city','date').outputMode('append')
       .option('path',SILVER).option('checkpointLocation',CHECK+'silver').trigger(processingTime='5 seconds').start())
    queries.append(q); return q

def silver_stream():
    schema=spark.read.parquet(SILVER).schema
    return spark.readStream.schema(schema).parquet(SILVER)

def merge_gold(batch,batch_id):
    # Valeurs absolues de l'agrégat ; un rejeu remplace les mêmes clés, ne les additionne pas.
    if batch.isEmpty(): return
    batch.createOrReplaceTempView('gold_updates')
    fs=sc._jvm.org.apache.hadoop.fs.FileSystem.get(sc._jvm.java.net.URI(GOLD),sc._jsc.hadoopConfiguration())
    if not fs.exists(sc._jvm.org.apache.hadoop.fs.Path(GOLD+'_delta_log')):
        batch.write.format('delta').mode('errorifexists').save(GOLD)
    else:
        batch.sparkSession.sql(f'''MERGE INTO delta.`{GOLD}` t USING gold_updates s
            ON t.city=s.city AND t.window_start=s.window_start AND t.window_end=s.window_end
            WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *''').collect()

def gold_query():
    delivered=silver_stream().filter(F.col('status')=='DELIVERED').withWatermark('event_time','10 minutes')
    agg=(delivered.groupBy('city',F.window('event_time','10 minutes')).agg(
        F.count('*').alias('orders'),F.sum(F.round(F.col('amount_mad')*100).cast('long')).alias('ca_cents'))
        .select('city',F.col('window.start').alias('window_start'),F.col('window.end').alias('window_end'),
                'orders','ca_cents',(F.col('ca_cents')/100).alias('ca_mad')))
    q=(agg.writeStream.outputMode('update').foreachBatch(merge_gold)
       .option('checkpointLocation',CHECK+'gold').trigger(processingTime='5 seconds').start())
    queries.append(q); return q

def capture_progress(q):
    for progress in q.recentProgress: all_progress[progress['batchId']]=progress

def count_silver(): return spark.read.parquet(SILVER).count()

def checkpoint_offsets():
    client=s3(); prefix='checkpoints/p6/silver/offsets/'
    objects=client.list_objects_v2(Bucket='lake',Prefix=prefix).get('Contents',[])
    entries={}
    for obj in objects:
        suffix=obj['Key'][len(prefix):]
        if suffix.isdigit(): entries[int(suffix)]=client.get_object(Bucket='lake',Key=obj['Key'])['Body'].read().decode()
    return entries

def kafka_rows():
    return (spark.read.format('kafka').option('kafka.bootstrap.servers','kafka:29092').option('subscribe','orders')
            .load().select('partition','offset',F.col('value').cast('string').alias('value')).collect())

def verify_replay(rows,offset_logs):
    # Rejoue, en Python, les bornes de chaque micro-batch et son watermark enregistré.
    accepted={}; previous={}; raw_processed=0; late=0; duplicates=0; previous_watermark=0
    for bid,content in sorted(offset_logs.items()):
        lines=content.splitlines(); meta=json.loads(lines[1]); end=json.loads(lines[2]).get('orders',{})
        # Spark 3.5 PropagateWatermarkSimulator utilise le watermark du batch
        # precedent pour les retards, celui du batch courant pour l'eviction.
        # Source : apache/spark v3.5.7, WatermarkPropagator.scala.
        wm=previous_watermark
        for r in sorted(rows,key=lambda x:(x.partition,x.offset)):
            if previous.get(str(r.partition),0)<=r.offset<end.get(str(r.partition),0):
                raw_processed+=1; event=json.loads(r.value)
                ts=datetime.fromisoformat(event['event_time'].replace('Z','+00:00')).timestamp()*1000
                if ts<=wm: late+=1; continue
                key=(event['order_id'],event['status'])
                if key in accepted: duplicates+=1
                else: accepted[key]=event
        previous=end
        previous_watermark=meta.get('batchWatermarkMs',0)
    actual=spark.read.parquet(SILVER)
    actual_keys={(r.order_id,r.status) for r in actual.select('order_id','status').collect()}
    assert actual_keys==set(accepted),f'Oracle replay: actual={len(actual_keys)}, attendu={len(accepted)}, manque={len(set(accepted)-actual_keys)}'
    assert actual.count()==len(actual_keys)
    assert raw_processed==len(rows)
    return dict(raw_kafka=raw_processed,accepted=len(accepted),late_discarded=late,duplicates_discarded=duplicates,
                keys_exactly_match=True,end_offsets=previous)

try:
    bronze=bronze_query()
    silver=silver_query(); silver.processAllAvailable(); capture_progress(silver)
    gold=gold_query(); gold.processAllAvailable()
    if args.live:
        print('PIPELINE ACTIF : Kafka -> Silver -> Gold Delta. Ctrl+C pour arreter sans effacer les checkpoints.',flush=True)
        tick=0
        while True:
            time.sleep(10)
            tick+=1
            if silver.exception(): raise silver.exception()
            if gold.exception(): raise gold.exception()
            print(json.dumps({'silver':silver.lastProgress,'gold':gold.lastProgress},default=str),flush=True)
            if tick%3==0:
                spark.read.format('delta').load(GOLD).orderBy(F.desc('window_start'),'city').show(12,truncate=False)
                spark.sql(f'DESCRIBE HISTORY delta.`{GOLD}`').select('version','timestamp','operation').show(5,truncate=False)
    before=count_silver(); query_id=str(silver.id); gold_id=str(gold.id)
    before_logs=checkpoint_offsets()
    save('partie6_avant.json',dict(silver_rows=before,query_id=query_id,gold_id=gold_id,offsets=before_logs))
    gold.stop(); silver.stop(); capture_progress(silver)
    stopped=time.monotonic()
    producer=subprocess.Popen([sys.executable,str(ROOT/'producer.py'),'--mode','kafka','--rate','20','--n','2400','--run-id','P6-'+uuid.uuid4().hex[:8]])
    while producer.poll() is None:
        time.sleep(10)
        print(f'REPRISE : requetes arretees depuis {time.monotonic()-stopped:.1f} s ; producteur actif a 20 evenements/s',flush=True)
    assert producer.returncode==0
    downtime=time.monotonic()-stopped
    assert downtime>=120
    silver=silver_query(); assert str(silver.id)==query_id
    silver.processAllAvailable(); capture_progress(silver)
    gold=gold_query(); assert str(gold.id)==gold_id
    gold.processAllAvailable()
    after=count_silver(); assert after>before
    bronze.processAllAvailable()
    rows=kafka_rows(); logs=checkpoint_offsets(); oracle=verify_replay(rows,logs)
    assert spark.read.text(LAKE+'/bronze/orders_raw/').count()==len(rows)
    # Reprise supplémentaire sans nouvel événement : cardinalité strictement inchangée.
    gold.stop(); silver.stop()
    silver=silver_query(); silver.processAllAvailable(); capture_progress(silver)
    assert count_silver()==after
    gold=gold_query(); gold.processAllAvailable()
    # Fenêtres sliding/session : sorties complètes en mémoire pour la démonstration.
    st=silver_stream().withWatermark('event_time','10 minutes')
    sliding=(st.filter(F.col('status').isin('DELIVERED','CANCELLED')).groupBy('city',F.window('event_time','10 minutes','5 minutes'))
             .agg(F.count('*').alias('terminal_events'),F.sum(F.when(F.col('status')=='CANCELLED',1).otherwise(0)).alias('cancelled'))
             .withColumn('cancellation_rate',F.col('cancelled')/F.col('terminal_events')))
    sliding_q=sliding.writeStream.format('memory').queryName('sliding_results').outputMode('complete').start(); queries.append(sliding_q)
    sessions=(st.groupBy('courier_id',F.session_window('event_time','5 minutes')).agg(F.count('*').alias('events'),
        F.min('event_time').alias('first_event'),F.max('event_time').alias('last_event'))
        .withColumn('duration_seconds',F.col('last_event').cast('long')-F.col('first_event').cast('long'))
        .withColumn('window_duration_seconds',F.col('session_window.end').cast('long')-F.col('session_window.start').cast('long')))
    session_q=sessions.writeStream.format('memory').queryName('session_results').outputMode('complete').start(); queries.append(session_q)
    sliding_q.processAllAvailable(); session_q.processAllAvailable()
    sliding_rows=spark.sql('SELECT * FROM sliding_results ORDER BY city, window.start').collect()
    session_rows=spark.sql('SELECT * FROM session_results ORDER BY events DESC, courier_id').collect()
    assert sliding_rows and session_rows and all(0<=r.cancellation_rate<=1 for r in sliding_rows)
    # Oracle Python des fenêtres sliding et des sessions, depuis les lignes Silver.
    clean_rows=spark.read.parquet(SILVER).collect()
    sliding_expected={}; couriers={}
    for r in clean_rows:
        ts=int(r.event_time.replace(tzinfo=timezone.utc).timestamp())
        couriers.setdefault(r.courier_id,[]).append(ts)
        if r.status in ('DELIVERED','CANCELLED'):
            boundary=ts//300*300
            for start in (boundary-300,boundary):
                key=(r.city,start); a=sliding_expected.setdefault(key,[0,0]); a[0]+=1; a[1]+=int(r.status=='CANCELLED')
    sliding_actual={(r.city,int(r.window.start.replace(tzinfo=timezone.utc).timestamp())):[r.terminal_events,r.cancelled] for r in sliding_rows}
    assert sliding_actual==sliding_expected
    session_expected={}
    for courier,times in couriers.items():
        times.sort(); start=last=times[0]; n=1
        for ts in times[1:]:
            if ts>last+300:
                session_expected[(courier,start)]=(last,n); start=ts; n=0
            last=ts; n+=1
        session_expected[(courier,start)]=(last,n)
    session_actual={(r.courier_id,int(r.first_event.replace(tzinfo=timezone.utc).timestamp())):
                    (int(r.last_event.replace(tzinfo=timezone.utc).timestamp()),r.events) for r in session_rows}
    assert session_actual==session_expected
    table=spark.read.format('delta').load(GOLD)
    assert table.count()>0 and table.count()==table.select('city','window_start','window_end').distinct().count()
    # Batch oracle : même définition métier (seulement les états DELIVERED).
    expected=(spark.read.parquet(SILVER).filter(F.col('status')=='DELIVERED').groupBy('city',F.window('event_time','10 minutes'))
              .agg(F.count('*').alias('orders'),F.sum(F.round(F.col('amount_mad')*100).cast('long')).alias('ca_cents')))
    expected_map={(r.city,r.window.start,r.window.end):(r.orders,r.ca_cents) for r in expected.collect()}
    actual_map={(r.city,r.window_start,r.window_end):(r.orders,r.ca_cents) for r in table.collect()}
    assert actual_map==expected_map,'Gold doit correspondre au batch Silver sur ce jeu'
    history=spark.sql(f'DESCRIBE HISTORY delta.`{GOLD}`')
    history.select('version','timestamp','operation','operationMetrics').show(truncate=False)
    gold_rows=[r.asDict() for r in table.orderBy('city','window_start').collect()]
    save('partie6_history.json',[r.asDict(recursive=True) for r in history.collect()])
    save('partie6_offsets.json',logs)
    save('partie6_progress.json',all_progress)
    save('partie6_resultats.json',dict(app_id=sc.applicationId,before=before,after=after,after_second_restart=after,
        downtime_seconds=downtime,producer_during_stop=2400,same_query_id=True,same_gold_query_id=True,
        replay_oracle=oracle,gold=gold_rows,gold_matches_batch=True,sliding_oracle_verified=True,session_oracle_verified=True,
        sliding=[r.asDict(recursive=True) for r in sliding_rows],sessions=[r.asDict(recursive=True) for r in session_rows[:10]],
        session_count=len(session_rows),history_versions=history.count()))
except KeyboardInterrupt: print('Arret demande, donnees et checkpoints conserves.',flush=True)
finally:
    for q in queries:
        if q.isActive: q.stop()
    spark.stop()
