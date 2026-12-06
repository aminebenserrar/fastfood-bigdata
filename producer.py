"""Producteur SYNTHETIQUE : remplacement explicite du fichier professeur absent.

50 000 événements incluent ~2 % de copies (order_id,status), ~5 % de retards
de 1 à 15 min. Les changements d'état d'une commande ne sont PAS des doublons.
"""
import argparse
import json
import random
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent

def restaurants():
    cities = [('Casablanca',33.5731,-7.5898),('Rabat',34.0209,-6.8416),
              ('Marrakech',31.6295,-7.9811),('Tanger',35.7595,-5.8340)]
    categories = ['pizza','tacos','sushi','marocain','burger']
    return [dict(restaurant_id=f'R-{i:03d}', name=f'Restaurant synthetique {i:03d}',
                 city=cities[(i-1)//50][0], category=categories[(i-1)%5],
                 latitude=round(cities[(i-1)//50][1]+(i%10)*0.002,6),
                 longitude=round(cities[(i-1)//50][2]+(i%7)*0.002,6))
            for i in range(1,201)]

def events(n, seed, live=False, run_id='HISTORY'):
    rng = random.Random(seed)
    refs = [json.loads(line) for line in (ROOT/'restaurants.json').read_text(encoding='utf-8').splitlines() if line.strip()]
    base = datetime(2026,11,15,8,tzinfo=timezone.utc)
    previous = None
    order = 0
    while n is None or n > 0:
        order += 1
        restaurant = rng.choice(refs)
        # Client fidèle à sa ville, avec quelques clients inter-villes.
        city_index = ['Casablanca','Rabat','Marrakech','Tanger'].index(restaurant['city'])
        customer = rng.randrange(1,1001)+city_index*1000 if rng.random()<.94 else rng.randrange(1,4001)
        info = dict(order_id=f'ORD-{run_id}-{order:07d}',restaurant_id=restaurant['restaurant_id'],
                    customer_id=f'C-{customer:05d}',city=restaurant['city'],
                    amount_mad=rng.randrange(3500,30001)/100,items_count=rng.randint(1,5),
                    distance_km=round(rng.uniform(.3,12),2),courier_id=f'L-{city_index}-{rng.randint(1,20):02d}')
        states = ['CREATED','CANCELLED'] if rng.random()<.12 else ['CREATED','PICKED_UP','DELIVERED']
        for status in states:
            if n is not None and n<=0: return
            now = datetime.now(timezone.utc) if live else base+timedelta(seconds=order*2+states.index(status)*30)
            late = rng.random()<.05
            timestamp = now-timedelta(seconds=rng.randint(60,900)) if late else now
            event = dict(info,status=status,event_time=timestamp.isoformat(timespec='seconds').replace('+00:00','Z'))
            # Exact copy conservant l'heure d'origine, pour tester la clé de dédoublonnage.
            if previous is not None and rng.random()<.02:
                yield dict(previous), True, False
            else:
                yield event, False, late
                previous = event
            if n is not None: n -= 1

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--mode',choices=['file','kafka'],required=True)
    p.add_argument('--n',type=int)
    p.add_argument('--rate',type=float,default=20)
    p.add_argument('--seed',type=int,default=2026)
    p.add_argument('--output',default=str(ROOT/'data/orders_history.jsonl'))
    p.add_argument('--bootstrap',default='kafka:29092')
    p.add_argument('--run-id')
    a=p.parse_args()
    if a.rate<=0: p.error('--rate doit être positif')
    n=a.n if a.n is not None else (50000 if a.mode=='file' else None)
    if n is not None and n<=0: p.error('--n doit être positif')
    run=a.run_id or ('HISTORY' if a.mode=='file' else uuid.uuid4().hex[:10])
    counts=dict(events=0,duplicates=0,late=0,synthetic=True,run_id=run,seed=a.seed)
    f=producer=None
    if a.mode=='file':
        out=Path(a.output); out.parent.mkdir(parents=True,exist_ok=True)
        f=out.open('x',encoding='utf-8') # jamais d'écrasement d'un historique existant
    else:
        from kafka import KafkaProducer
        producer=KafkaProducer(bootstrap_servers=a.bootstrap,acks='all',retries=5,
                               value_serializer=lambda x:json.dumps(x).encode(),key_serializer=lambda x:x.encode())
    started=time.monotonic()
    try:
        for event,duplicate,late in events(n,a.seed,a.mode=='kafka',run):
            if f: f.write(json.dumps(event,ensure_ascii=False)+'\n')
            else: producer.send('orders',key=event['order_id'],value=event).get(timeout=30)
            counts['events']+=1; counts['duplicates']+=int(duplicate); counts['late']+=int(late)
            if producer:
                time.sleep(max(0,started+counts['events']/a.rate-time.monotonic()))
    except KeyboardInterrupt: pass
    finally:
        if f: f.close()
        if producer: producer.flush(); producer.close()
        print(json.dumps(counts,ensure_ascii=False),flush=True)
        if f: Path(str(out)+'.manifest.json').write_text(json.dumps(counts,indent=2),encoding='utf-8')

if __name__=='__main__': main()
