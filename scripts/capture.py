"""Captures locales réelles (secours si navigateur intégré indisponible)."""
import argparse
from pathlib import Path
from playwright.sync_api import sync_playwright

p = argparse.ArgumentParser()
p.add_argument('url')
p.add_argument('output')
p.add_argument('--dag', action='store_true')
a = p.parse_args()
Path(a.output).parent.mkdir(parents=True, exist_ok=True)
with sync_playwright() as pw:
    browser = pw.chromium.launch(channel='msedge', headless=True)
    page = browser.new_page(viewport={'width': 1440, 'height': 1000}, device_scale_factor=1)
    page.goto(a.url, wait_until='networkidle')
    if a.dag:
        page.get_by_text('DAG Visualization', exact=False).first.click()
        page.mouse.move(1400, 50)
        page.wait_for_timeout(1000)
    page.screenshot(path=a.output, full_page=True)
    print(page.title(), a.output)
    browser.close()
