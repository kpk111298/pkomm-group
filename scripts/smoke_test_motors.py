"""
Smoke test for the live Pkomm Motors dashboard, run after a deploy.

Checks the things a visitor would notice first:
1. The app starts, which means the warehouse was rebuilt from the landing zone.
2. How it runs shows the landing zone and how many deliveries built the warehouse.
3. Cut a file short ends in quarantine, and nothing from that night loads.

Run by .github/workflows/smoke-test-motors.yml after every push to main that
touches Pkomm Motors, and on demand.
"""

import re
import sys
import time

from playwright.sync_api import sync_playwright

URL = "https://pkomm-group.streamlit.app/"


def check(label, ok, detail=""):
    print(f"{'PASS' if ok else 'FAIL'}  {label}{': ' + detail if detail else ''}")
    return ok


def main():
    results = []
    with sync_playwright() as p:
        browser = p.chromium.launch()
        page = browser.new_page(viewport={"width": 1280, "height": 1000})
        t0 = time.time()
        page.goto(URL, wait_until="domcontentloaded", timeout=120_000)
        page.wait_for_timeout(5_000)
        wake = page.get_by_role("button", name="Yes, get this app back up!")
        if wake.count():
            wake.first.click()
        app = page.frame_locator("iframe[title='streamlitApp']")

        app.get_by_role("button", name="Executive").click(timeout=300_000)
        results.append(check("App started", True, f"{time.time() - t0:.0f}s from first request"))

        app.get_by_role("tab", name="How it runs").click(timeout=60_000)
        note = app.locator("p.pk-quiet", has_text="rebuilt").first
        note.wait_for(timeout=60_000)
        text = note.inner_text()
        m = re.search(r"(\d+) deliveries, (\d+) files and ([\d,]+) rows", text)
        results.append(check("Warehouse rebuilt from the landing zone", bool(m) and m.group(1) == "92",
                             m.group(0) if m else text[:120]))
        took = re.search(r"loaded in ([\d.]+)s\. The whole rebuild, with every dbt test, took ([\d.]+)s", text)
        if took:
            print(f"INFO  On this server: loaded in {took.group(1)}s, full rebuild {took.group(2)}s")

        app.get_by_role("button", name="Cut a file short").click()
        app.get_by_text("What the loader recorded").wait_for(timeout=180_000)
        callout = app.locator(".pk-callout").first.inner_text()
        quarantined = app.get_by_text("Quarantined").count() > 0
        same = re.search(r"([\d,]+) raw rows before, ([\d,]+) after", callout)
        results.append(check("Cut a file short is quarantined", quarantined))
        results.append(check("Nothing from that night loaded", bool(same) and same.group(1) == same.group(2),
                             same.group(0) if same else callout[:120]))
        browser.close()
    sys.exit(0 if all(results) else 1)


if __name__ == "__main__":
    main()
