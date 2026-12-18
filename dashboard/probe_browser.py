"""Real-browser check: watches the dashboard page and logs when each 'newest <id>' first appears in the DOM."""

import argparse
import csv
import re
import time

from playwright.sync_api import sync_playwright

parser = argparse.ArgumentParser()
parser.add_argument("--seconds", type=float, default=200)
parser.add_argument("--url", default="http://localhost:8501")
parser.add_argument("--out", default="data/eval/probe_browser.csv")
args = parser.parse_args()

seen = {}
with sync_playwright() as p, open(args.out, "w", newline="", encoding="utf-8") as fh:
    out = csv.writer(fh)
    out.writerow(["id_transaction", "t_visible_ms"])
    browser = p.chromium.launch()
    page = browser.new_page(viewport={"width": 1500, "height": 900})
    page.goto(args.url)
    page.wait_for_selector("text=Alert feed", timeout=60000)
    end = time.time() + args.seconds
    while time.time() < end:
        text = page.evaluate("document.body.innerText")
        now = int(time.time() * 1000)
        m = re.search(r"newest (\S+)", text)
        if m and m.group(1) not in seen and m.group(1) != "-":
            seen[m.group(1)] = now
            out.writerow([m.group(1), now])
            fh.flush()
        time.sleep(0.05)
    browser.close()
print("browser distinct newest ids:", len(seen))
