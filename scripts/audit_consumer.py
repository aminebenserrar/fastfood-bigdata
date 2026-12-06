"""Consumer Kafka classique de comparaison ; ce groupe N'EST PAS celui de Spark.

Lecture seule du topic, commit de ses propres offsets dans fastfood-audit.
Aucune injection d'offsets dans le groupe Spark.
"""
import json
from kafka import KafkaConsumer

c=KafkaConsumer('orders',bootstrap_servers='kafka:29092',group_id='fastfood-audit',
    enable_auto_commit=False,auto_offset_reset='earliest',consumer_timeout_ms=5000)
count=0
try:
    for message in c: count+=1
    c.commit()
    print(json.dumps(dict(group='fastfood-audit',is_spark_group=False,read_this_run=count,
        positions={str(p.partition):c.position(p) for p in c.assignment()}),indent=2))
finally: c.close()
