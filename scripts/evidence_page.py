"""Met en page des sorties réellement enregistrées, sans les inventer."""
import argparse
import html
from pathlib import Path
from playwright.sync_api import sync_playwright

p=argparse.ArgumentParser(); p.add_argument('source'); p.add_argument('output'); p.add_argument('--title',required=True)
a=p.parse_args(); source=Path(a.source); out=Path(a.output)
raw=source.read_bytes()
text=raw.decode('utf-16' if raw.startswith((b'\xff\xfe',b'\xfe\xff')) else 'utf-8-sig')
page='<!doctype html><meta charset="utf-8"><style>body{font:18px Arial;margin:40px;color:#152b40}h1{font-size:28px}pre{font:15px Consolas,monospace;white-space:pre-wrap;overflow-wrap:anywhere;background:#f1f5f8;padding:20px;line-height:1.5}small{color:#526578}</style>'
page+='<h1>'+html.escape(a.title)+'</h1><small>Source : '+html.escape(str(source))+' — sortie réelle, données synthétiques</small><pre>'+html.escape(text)+'</pre>'
html_path=out.with_suffix('.html'); html_path.write_text(page,encoding='utf-8')
with sync_playwright() as pw:
    browser=pw.chromium.launch(channel='msedge',headless=True)
    tab=browser.new_page(viewport={'width':1440,'height':1000})
    tab.goto(html_path.resolve().as_uri()); tab.screenshot(path=str(out),full_page=True); browser.close()
print(out)
