"""Configuration commune, schémas explicites, preuves et accès MinIO."""
import json
import os
import time
from pathlib import Path

ROOT=Path('/opt/project')
EVIDENCE=ROOT/'evidence'
LAKE='s3a://lake'

def session(part, driver_memory='1g'):
    from pyspark.sql import SparkSession
    (ROOT/'runtime/spark-events').mkdir(parents=True,exist_ok=True)
    jars=','.join(str(p) for p in sorted(Path('/opt/extra-jars').glob('*.jar')))
    builder=(SparkSession.builder.appName(f'FastFood.ma - Partie {part}')
        .master('spark://spark-master:7077')
        .config('spark.driver.host','jupyter').config('spark.driver.bindAddress','0.0.0.0')
        .config('spark.cores.max','2').config('spark.executor.cores','1')
        .config('spark.executor.memory','768m').config('spark.driver.memory',driver_memory)
        .config('spark.jars',jars).config('spark.sql.shuffle.partitions','4')
        .config('spark.sql.session.timeZone','UTC')
        .config('spark.eventLog.enabled','true').config('spark.eventLog.dir','file:/opt/project/runtime/spark-events')
        .config('spark.hadoop.fs.s3a.endpoint','http://minio:9000')
        .config('spark.hadoop.fs.s3a.access.key',os.environ['MINIO_ROOT_USER'])
        .config('spark.hadoop.fs.s3a.secret.key',os.environ['MINIO_ROOT_PASSWORD'])
        .config('spark.hadoop.fs.s3a.path.style.access','true')
        .config('spark.hadoop.fs.s3a.connection.ssl.enabled','false')
        .config('spark.hadoop.fs.s3a.aws.credentials.provider','org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider')
        .config('spark.sql.extensions','io.delta.sql.DeltaSparkSessionExtension')
        .config('spark.sql.catalog.spark_catalog','org.apache.spark.sql.delta.catalog.DeltaCatalog')
        .config('spark.databricks.delta.snapshotPartitions','2')
        .config('spark.sql.streaming.noDataMicroBatches.enabled','true'))
    spark=builder.getOrCreate(); spark.sparkContext.setLogLevel('WARN')
    assert spark.version.startswith('3.5.') and spark.sparkContext.master=='spark://spark-master:7077'
    return spark

def schemas():
    from pyspark.sql.types import StructType,StructField,StringType,DoubleType,IntegerType,TimestampType
    order=StructType([StructField(n,t,True) for n,t in [
        ('order_id',StringType()),('restaurant_id',StringType()),('customer_id',StringType()),
        ('city',StringType()),('status',StringType()),('amount_mad',DoubleType()),
        ('items_count',IntegerType()),('distance_km',DoubleType()),('courier_id',StringType()),
        ('event_time',TimestampType())]])
    ref=StructType([StructField(n,t,True) for n,t in [
        ('restaurant_id',StringType()),('name',StringType()),('city',StringType()),
        ('category',StringType()),('latitude',DoubleType()),('longitude',DoubleType())]])
    return order,ref

def refs(spark):
    return spark.read.schema(schemas()[1]).json(str(ROOT/'restaurants.json')).withColumnRenamed('city','restaurant_city')

def band(c):
    from pyspark.sql import functions as F
    return F.when(c<2,'court').when(c<=5,'moyen').otherwise('long')

def save(name,value):
    EVIDENCE.mkdir(exist_ok=True)
    (EVIDENCE/name).write_text(json.dumps(value,ensure_ascii=False,indent=2,default=str),encoding='utf-8')
    display=json.dumps(value,ensure_ascii=False,default=str)
    print(display if len(display)<6000 else f'Preuve enregistree : evidence/{name} ({len(display)} caracteres)',flush=True)

def s3():
    import boto3
    return boto3.client('s3',endpoint_url='http://minio:9000',
        aws_access_key_id=os.environ['MINIO_ROOT_USER'],aws_secret_access_key=os.environ['MINIO_ROOT_PASSWORD'])

def upload_once(local,key):
    import hashlib
    from botocore.exceptions import ClientError
    client=s3(); data=Path(local).read_bytes()
    try:
        existing=client.get_object(Bucket='lake',Key=key)['Body'].read()
        if hashlib.sha256(existing).digest()!=hashlib.sha256(data).digest():
            raise RuntimeError(f'{key} existe avec un contenu différent : aucun écrasement autorisé')
    except ClientError as e:
        if e.response['Error']['Code'] not in ('NoSuchKey','404'): raise
        client.put_object(Bucket='lake',Key=key,Body=data)

def jobs(spark,group):
    tracker=spark.sparkContext.statusTracker()
    result=[]
    for jid in sorted(tracker.getJobIdsForGroup(group)):
        job=tracker.getJobInfo(jid)
        result.append(dict(job=jid,stages=list(map(int,job.stageIds)),status=job.status))
    return result

def stream(spark,group):
    from pyspark.sql import functions as F
    raw=(spark.readStream.format('kafka').option('kafka.bootstrap.servers','kafka:29092')
         .option('subscribe','orders').option('startingOffsets','earliest')
         .option('groupIdPrefix',group).option('maxOffsetsPerTrigger',1000).load())
    parsed=raw.select(F.from_json(F.col('value').cast('string'),schemas()[0]).alias('o')).select('o.*')
    return raw,parsed
