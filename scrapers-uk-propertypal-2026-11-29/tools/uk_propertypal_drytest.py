#!/usr/bin/env python3
"""One-city dry test, and a page-1 probe, for the UK_PROPERTYPAL scraper.

  cd ~/airflow/dags && python3 uk_propertypal_drytest.py BELFAST --probe
  cd ~/airflow/dags && python3 uk_propertypal_drytest.py BELFAST

RUN --probe FIRST, AND READ IT BEFORE TRUSTING A FULL RUN. The scraper was
written from a container that cannot reach propertypal.com - it sits behind
Cloudflare and answers 403 with "Just a moment..." - so no CSS class name in
CARD_SELECTORS was ever seen on the real page. --probe fetches page 1 and 2 and
prints which path actually parsed them:

  * ``__NEXT_DATA__`` or ``ld+json``  -> the site ships a JSON blob; good, that
    survives a reskin and the selectors never mattered.
  * ``cards:<selector>``              -> one of the CSS guesses happened to be
    right.
  * ``cards:heuristic``               -> the price-anchored fallback did it.
    Also fine, and the expected case.

and what the pages said about themselves ("Page 1 of 68 (816 properties)"), the
cards seen, the rows kept, the skip reasons, a few sample rows and the paging
form it used. The raw HTML is written to /tmp/pp_probe_<CITY>_<N>.html, which is
what to read if the numbers look wrong.

The full run is extract -> transform -> load in one process with an in-memory
XCom, because `airflow tasks test` gives each invocation its own DAG run and the
XCom that py_extract_data_X pushes would be invisible to py_transform_X.
SCRAPER_DRY_RUN=1 is set here, so load() prints its counts and rolls back; a full
Belfast run is ~69 pages at one fetch every DELAY_SECONDS, so budget 10 minutes.

Everything runs under `if __name__ == "__main__"`, because Airflow's safe-mode
scanner parses any file in the dags folder that mentions "airflow" and "dag", and
this one does; the install script also adds it to .airflowignore.
"""
import datetime
import os
import sys
import time

os.environ.setdefault("AIRFLOW_HOME", os.path.expanduser("~/airflow"))
os.environ["SCRAPER_DRY_RUN"] = "1"
DAGS = os.path.expanduser("~/airflow/dags")
sys.path.insert(0, DAGS)


class TI:
    """The slice of a TaskInstance these three callables actually use."""

    def __init__(self):
        self.values = {}

    def xcom_push(self, key=None, value=None, **kw):
        self.values[key] = value

    def xcom_pull(self, task_ids=None, key="return_value", **kw):
        return self.values.get(task_ids)


def pick_city(x, argv):
    args = [a for a in argv if not a.startswith("--")]
    wanted = (args[0] if args else "BELFAST").replace("_", " ")
    match = [k for k in x.locations_dict if k.upper() == wanted.upper()]
    if not match:
        sys.exit(f"{wanted} is not one of the UK_PROPERTYPAL locations: "
                 f"{', '.join(sorted(x.locations_dict))}")
    city = match[0]
    print("city:", city)
    print("target value:", x.locations_dict[city])
    return city


def probe(x, city, n_pages=2):
    from packages._helpers.stealth import StealthFetcher

    slug = x.parse_target(x.locations_dict[city])
    print("slug:", slug)

    urls = [x.page_url(slug, n) for n in range(1, n_pages + 1)]
    for url in urls:
        ok = x.robots_ok(url)
        print(f"robots.txt allows {url}: {ok}")
        if not ok:
            sys.exit("that URL is disallowed; nothing was fetched")

    fetcher = StealthFetcher(
        profile=f"pp_probe_{slug}",
        proxy_countries=x.PROXY_COUNTRIES,
        locale="en-GB",
        wait_selector="a[href*='/property-to-rent'], script#__NEXT_DATA__, footer",
    )
    pages = []
    try:
        for n, url in enumerate(urls, 1):
            print(f"\n=== fetching {url}", flush=True)
            pages.append((n, url, fetcher.get(url, first=(n == 1))))
            if n < len(urls):
                time.sleep(x.DELAY_SECONDS)
    finally:
        fetcher.close()

    total_rows = 0
    for n, url, html in pages:
        print(f"\n--- page {n}: {url}")
        if not html:
            print("    not loaded: blocked, failed, or the page does not exist.")
            print("    Cloudflare is the usual reason. Check the Webshare pool and "
                  "that solve_cloudflare is on.")
            continue
        out = f"/tmp/pp_probe_{city.replace(' ', '_')}_{n}.html"
        try:
            with open(out, "w", encoding="utf-8") as f:
                f.write(html)
        except OSError:
            out = "(not saved)"
        stated_pages, stated_listings = x.page_total(html)
        rows, seen, skipped, how = x.parse_page(html)
        total_rows += len(rows)
        print(f"    the page states {stated_listings} listings over "
              f"{stated_pages} pages")
        print(f"    parsed via {how}: {seen} cards, {len(rows)} rows kept, "
              f"skipped {skipped or '{}'}; raw HTML {out}")
        for row in rows[:3]:
            print("     ", row)

    print(f"\n{total_rows} rows from the first {len(pages)} page(s) of {city}.")
    if total_rows == 0:
        print("NO ROWS. If the pages show cards but none were kept, read the skip "
              "reasons above - room_share and per_person are deliberate. If they "
              "show no cards at all, open the raw HTML: either an anti-bot page was "
              "served, or propertypal moved and the price pattern needs looking at. "
              "Do NOT start by editing CARD_SELECTORS; the heuristic does not use "
              "them.")
    elif "heuristic" in str(pages and how):
        print("Parsed by the price heuristic, which is the expected path. If you want "
              "a selector instead, the raw HTML above is where to read the real "
              "class names.")
    print("\nNothing was saved and nothing was installed.")


def main(argv):
    from packages.uk import uk_propertypal_extr as x
    from packages._helpers.targets import apply_targets

    print("targets source:", apply_targets(x, "UK_PROPERTYPAL"))
    city = pick_city(x, argv)
    if "--probe" in argv:
        probe(x, city)
        return

    ti = TI()
    ctx = {"run_id": "pp_drytest_"
                     + datetime.datetime.utcnow().strftime("%Y%m%dT%H%M%SZ")}
    for prefix, fn in [("py_extract_data_", x.extract),
                       ("py_transform_", x.transform),
                       ("py_load_", x.load)]:
        task_id = prefix + city.replace(" ", "_")
        print(f"\n=== {task_id}", flush=True)
        returned = fn(city, ti, **ctx)
        ti.values[task_id] = returned
        print("returned:", returned, flush=True)
    print("\nDry run only: load rolled back, nothing was written to housing_entry.")


if __name__ == "__main__":
    main(sys.argv[1:])
