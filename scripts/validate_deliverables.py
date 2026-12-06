"""Vérification locale des livrables, sans relancer les traitements ni effacer de données."""
import ast
import json
import subprocess
from pathlib import Path
from pypdf import PdfReader
from PIL import Image

root=Path(__file__).resolve().parents[1]; e=root/'evidence'
def load(name): return json.loads((e/name).read_text(encoding='utf-8-sig'))
for f in (root/'scripts').glob('*.py'): ast.parse(f.read_text(encoding='utf-8'),filename=str(f))
ast.parse((root/'producer.py').read_text(encoding='utf-8'))
notebook_proof=(e/'partie1_notebook.txt').read_text(encoding='utf-8-sig')
assert all(x in notebook_proof for x in ('3.5.7','spark://spark-master:7077','55'))
storage=load('verification_stockage.json')
assert storage['alive_workers']==2 and storage['history_sha256_matches']
assert storage['silver_history_rows']==50000
assert storage['silver_stream_rows']==storage['silver_unique_keys']
r2=load('partie2_resultats.json'); r3=load('partie3_resultats.json'); r4=load('partie4_resultats.json')
r5=load('partie5_resultats.json'); r6=load('partie6_resultats.json')
assert r2['events']==50000 and r2['oracle_verified']
assert r3['rows']==50000 and r3['equality_verified']
assert r4['components_oracle_verified'] and r4['aggregateMessages_verified']
assert r5['console_data_batches']>=2 and r5['late_dropped']>=1 and r5['bronze_matches_kafka']
assert r6['downtime_seconds']>=120 and r6['same_query_id'] and r6['same_gold_query_id']
assert r6['after']==r6['after_second_restart'] and r6['after']>r6['before']
assert r6['replay_oracle']['keys_exactly_match'] and r6['gold_matches_batch']
assert r6['sliding_oracle_verified'] and r6['session_oracle_verified']
oracle=r6['replay_oracle']
assert oracle['raw_kafka']==oracle['accepted']+oracle['duplicates_discarded']+oracle['late_discarded']
assert storage['silver_stream_rows']==r6['after']
captures=['01_spark_master','02_dag_stages','03_dag_stages','03_explain','04_pagerank_composantes',
          '05_microbatches','06_minio_layers','06_history_reprise','06_consumer_groups']
for name in captures:
    with Image.open(e/(name+'.png')) as im:
        assert im.width>=1000 and im.height>=400
pdf=PdfReader(root/'livrables/Rapport_FastFood_ma.pdf')
assert 1<=len(pdf.pages)<=10
assert all(len(p.extract_text().strip())>80 for p in pdf.pages)
defense=PdfReader(root/'livrables/Soutenance_10_minutes.pdf')
assert 1<=len(defense.pages)<=2
tracked=subprocess.check_output(['git','ls-files'],cwd=root,text=True).splitlines()
local_secrets=[]
if (root/'.env').exists():
    for line in (root/'.env').read_text(encoding='utf-8-sig').splitlines():
        if line.startswith(('MINIO_ROOT_PASSWORD=','JUPYTER_TOKEN=')):
            value=line.split('=',1)[1].strip().strip('"').strip("'")
            if value: local_secrets.append(value.encode())
for f in tracked:
    assert not f.startswith(('data/','runtime/','checkpoints/'))
    assert f!='.env' and not f.endswith('.execute.ipynb')
    assert (root/f).stat().st_size<10*1024*1024
    assert not any(secret in (root/f).read_bytes() for secret in local_secrets),f'Secret local dans {f}'
result=dict(parts_verified=6,pdf_pages=len(pdf.pages),captures_verified=len(captures),
            synthetic_data=True,forbidden_files_tracked=False,source_syntax_valid=True)
(e/'verification_finale.json').write_text(json.dumps(result,indent=2),encoding='utf-8')
print(json.dumps(result,indent=2))
