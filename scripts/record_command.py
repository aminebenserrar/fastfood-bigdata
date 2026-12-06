"""Enregistre stdout/stderr sans le reformatage d'erreurs natives de PowerShell."""
import argparse
import subprocess
from pathlib import Path
p=argparse.ArgumentParser(); p.add_argument('output'); p.add_argument('command',nargs=argparse.REMAINDER); a=p.parse_args()
r=subprocess.run(a.command,stdout=subprocess.PIPE,stderr=subprocess.STDOUT,encoding='utf-8',errors='replace')
Path(a.output).write_text('Commande : '+' '.join(a.command)+'\n\n'+r.stdout+'\nCode retour : '+str(r.returncode)+'\n',encoding='utf-8')
print(r.stdout); print('Code retour :',r.returncode)
raise SystemExit(r.returncode)
