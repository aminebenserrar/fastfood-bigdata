"""Extraits lisibles des commandes intégrales enregistrées (aucune donnée inventée)."""
from pathlib import Path

e=Path(__file__).resolve().parents[1]/'evidence'
if (e/'minio_recursive.txt').exists():
    lines=(e/'minio_recursive.txt').read_text(encoding='utf-8-sig').splitlines()
    groups=[('Bronze JSONL',lambda s:'bronze/' in s and '_spark_metadata' not in s),
            ('Silver Parquet',lambda s:'silver/' in s and '.parquet' in s),
            ('Gold journal Delta',lambda s:'gold/' in s and '_delta_log/' in s),
            ('Gold donnees Parquet',lambda s:'gold/' in s and '.parquet' in s)]
    out=['Commande : docker compose run --rm mc ls --recursive local/lake/',
         'Extrait ; sortie complete dans evidence/minio_recursive.txt.','']
    for label,match in groups:
        selected=[s for s in lines if match(s)]
        assert selected,label
        out += [label]+selected[:4]+['']
    (e/'minio_layers_extrait.txt').write_text('\n'.join(out),encoding='utf-8')
if (e/'kafka_audit_groups.txt').exists():
    out=(e/'kafka_consumer_groups.txt').read_text(encoding='utf-8-sig')
    out+='\nComparaison : fastfood-audit est un consumer classique independant, PAS Spark.\n'
    out+=(e/'kafka_audit_groups.txt').read_text(encoding='utf-8-sig')
    out+='\nLes offsets Spark viennent de checkpoints/p6/silver/offsets/ ; voir partie6_offsets.json.\n'
    (e/'kafka_comparaison.txt').write_text(out,encoding='utf-8')
