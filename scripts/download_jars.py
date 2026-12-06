"""Versions figées : Hadoop identique à celui de Spark 3.5.7, GraphFrames du sujet."""
import hashlib
import json
import urllib.request
from pathlib import Path

MAVEN='https://repo.maven.apache.org/maven2/'
ARTIFACTS=[
 ('org/apache/hadoop','hadoop-aws','3.3.4'),
 ('com/amazonaws','aws-java-sdk-bundle','1.12.262'),
 ('org/apache/spark','spark-sql-kafka-0-10_2.12','3.5.7'),
 ('org/apache/spark','spark-token-provider-kafka-0-10_2.12','3.5.7'),
 ('org/apache/kafka','kafka-clients','3.4.1'),
 ('org/apache/commons','commons-pool2','2.11.1'),
 ('io/delta','delta-spark_2.12','3.3.2'),
 ('io/delta','delta-storage','3.3.2'),
]
dest=Path('/opt/extra-jars'); dest.mkdir(exist_ok=True)
urls=[MAVEN+f'{group}/{name}/{version}/{name}-{version}.jar' for group,name,version in ARTIFACTS]
urls+=['https://repos.spark-packages.org/graphframes/graphframes/0.8.3-spark3.5-s_2.12/graphframes-0.8.3-spark3.5-s_2.12.jar']
manifest=[]
for url in urls:
    path=dest/url.rsplit('/',1)[1]
    if not path.exists(): urllib.request.urlretrieve(url,path)
    manifest.append(dict(file=path.name,url=url,sha256=hashlib.sha256(path.read_bytes()).hexdigest()))
    print(path.name,flush=True)
(dest/'manifest.json').write_text(json.dumps(manifest,indent=2))
