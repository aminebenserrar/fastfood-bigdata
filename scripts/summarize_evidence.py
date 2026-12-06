"""Extraits lisibles, dérivés uniquement des fichiers de résultats vérifiés."""
import json
from pathlib import Path

root=Path(__file__).resolve().parents[1]; evidence=root/'evidence'
def load(n): return json.loads((evidence/n).read_text(encoding='utf-8-sig'))
if (evidence/'partie4_resultats.json').exists():
    d=load('partie4_resultats.json')
    lines=[f"Application : {d['app_id']}",f"Sommets : {d['vertices']} | Aretes : {d['edges']}",
           f"Composantes connexes : {d['components']} | Plus grande : {d['largest_component']}",
           f"Oracle union-find : {d['components_oracle_verified']}",'','Top 10 PageRank (resetProbability=0.15, maxIter=10)']
    lines += [f"{i:2d}. {r['id']:8s} {r['city']:12s} {r['pagerank']:.6f}" for i,r in enumerate(d['top10_PageRank'],1)]
    lines+=['','Top 10 restaurants / clients distincts']+[f"{r['id']}: {r['inDegree']}" for r in d['top10_inDegrees']]
    lines+=['',f"aggregateMessages == groupBy : {d['aggregateMessages_verified']}",f"Recommandation : {d['recommendation']}"]
    (evidence/'partie4_resume.txt').write_text('\n'.join(lines),encoding='utf-8')
if (evidence/'partie6_resultats.json').exists():
    d=load('partie6_resultats.json'); h=load('partie6_history.json')
    lines=[f"Application : {d['app_id']}",f"Arret reel : {d['downtime_seconds']:.1f} secondes",f"Messages produits pendant l'arret : {d['producer_during_stop']}",
           f"Silver avant : {d['before']} | apres : {d['after']} | 2e reprise sans entree : {d['after_second_restart']}",
           f"Meme query ID : {d['same_query_id']} | meme Gold ID : {d['same_gold_query_id']}",
           f"Oracle de rejeu : {d['replay_oracle']}",f"Gold == batch Silver : {d['gold_matches_batch']}",'',
           'DESCRIBE HISTORY delta.`s3a://lake/gold/kpi_city_10min/`','Version | Timestamp | Operation']
    lines += [f"{r['version']:7d} | {r['timestamp']} | {r['operation']}" for r in h]
    lines+=['','Gold : ville | debut | commandes livrees | CA (MAD)']
    lines += [f"{r['city']:12s} | {r['window_start']} | {r['orders']:5d} | {r['ca_mad']:10.2f}" for r in d['gold']]
    (evidence/'partie6_resume.txt').write_text('\n'.join(lines),encoding='utf-8')
