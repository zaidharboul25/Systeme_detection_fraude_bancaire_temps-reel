"""Measure when injected alerts become the newest visible row in real dashboard pages."""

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

seen: set[tuple[str, str]] = set()
with sync_playwright() as p, open(args.out, "w", newline="", encoding="utf-8") as fh:
    out = csv.writer(fh)
    out.writerow(["id_transaction", "view", "t_visible_ms"])
    browser = p.chromium.launch()
    try:
        high = browser.new_page(viewport={"width": 1500, "height": 900})
        high.goto(args.url)
        high.wait_for_selector("text=Alert feed", timeout=60000)

        all_severities = browser.new_page(viewport={"width": 1500, "height": 900})
        all_severities.goto(args.url)
        all_severities.wait_for_selector("text=Alert feed", timeout=60000)
        toggle_label = all_severities.get_by_text("Show all severities (default: high only)", exact=False).first
        toggle_label.click(timeout=10000)
        all_severities.wait_for_selector("text=Alert feed", timeout=10000)

        pages = (("high", high), ("all", all_severities))
        end = time.time() + args.seconds
        while time.time() < end:
            now_ms = int(time.time() * 1000)
            for view, page in pages:
                text = page.evaluate("document.body.innerText")
                match = re.search(r"newest\s+(\S+)", text)
                if match and match.group(1) != "-":
                    key = (match.group(1), view)
                    if key not in seen:
                        seen.add(key)
                        out.writerow([key[0], view, now_ms])
            fh.flush()
            time.sleep(0.05)
    finally:
        browser.close()

for view in ("high", "all"):
    print(f"browser newest-id observations ({view}): {sum(1 for _, v in seen if v == view)}")
