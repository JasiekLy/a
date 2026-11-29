# dags/packages/papua_new_guinea/pg_extr.py
"""Papua New Guinea - hausples.com.pg rentals.

Added 2026-11-29 ("Add 9 new country scrapers" thread). The only real PNG
property portal. Inventory is small: 466 rental listings nationally, 402 of them
in Port Moresby (the site's own counts, read 2026-11-29).

Beware the site's own numbers: the homepage says "994 homes" and the rent page's
meta description claims "47,000+ listings", while the rent page itself shows 466.
466 is the one that matches "Page 1 of 24" at ~20 cards a page, so that is the
figure to trust, and the scraper takes its page count from the footer rather than
from any marketing number.

robots.txt, read 2026-11-29, User-agent: *
  Disallow: /api/, /dashboard/, /admin/, /django-admin/, /accounts/,
            /initiate-chat/, a listing-image path, /listings/*/print/
  A named-bot block (008, oodlebot, TrovitBot, cbBot, spider, AhrefsBot,
  MJ12bot, BLEXBot, YakazBot, proximic, rogerbot, dotbot) gets Disallow: /
  Sitemap: https://www.hausples.com.pg/sitemap.xml
  No Crawl-delay.
=> ``/rent/<slug>/`` and ``?page=N`` are allowed; this scraper uses only those.

THE THING THAT MATTERS HERE: prices are PER WEEK
  Cards read "K4,000/wk" and the site's own price filter is labelled
  "Price (per week)". So every figure is multiplied by 52/12 = 4.333, not by 4
  and not stored raw. Storing the weekly figure as a monthly rent would make PNG
  look 77% cheaper than it is; multiplying by 4 would be 7.7% low.
  ``packages/_helpers/structured.to_monthly`` does the conversion, and a card
  whose period is daily is dropped rather than scaled - that is the bug the old
  Azerbaijan scraper shipped (gunlukevler.az daily price x 30).

Page shape (read 2026-11-29)
  * ``https://www.hausples.com.pg/rent/<slug>/?page=N``, about 20 cards a page
  * header "Found 402 residential properties for rent in Port Moresby"
  * footer "Page 1 of 21"
  * district paths exist: /rent/port-moresby/, /rent/boroko/, /rent/town/,
    /rent/ncd/ - which is what the ScrapeTarget rows hold
  * prices in kina ("K4,000/wk"); some cards read "POA/wk" (price on
    application). Those carry no number, so the price-anchored card finder does
    not discover them at all - they are missing from the per-page "seen" count
    rather than listed as skipped. Compare "seen" against the site's own "Found
    N" header to see how many ads are priced on application.
  * bedrooms and floor size in square metres appear on some cards and not others
    - the ones without a size keep the listing and get an inferred size, per the
    standing rule, and the run logs real vs inferred

Not verified: the markup. This container cannot reach hausples.com.pg, so no
class name below was ever seen. Parsing goes __NEXT_DATA__ -> JSON-LD ->
structure-agnostic cards, and the probe script reports which path fired.
"""
import gc
import re
from time import sleep

from packages._helpers import nextjs_listings as NL
from packages._helpers import pipeline as P
from packages._helpers.sizes import fill_sizes

CODE = "PG"
BASE = "https://www.hausples.com.pg/rent"
DELAY_SECONDS = 5
MAX_PAGES = 30               # the whole country is ~24 pages, so this is the cap
CARDS_PER_PAGE = 20

# Kina PER MONTH, after the weekly conversion. A K1,000/wk flat is K4,333/month,
# and Port Moresby is an expensive posting city, so the ceiling is high.
RENT_MIN, RENT_MAX = 300, 200_000
CURRENCY = "PGK"

locations_dict = {
    "Port Moresby": "port-moresby",
    "Lae": "lae",
}

PROXY_COUNTRIES = ["AU", "NZ", "SG", "GB", "US"]

#: "K4,000/wk", "PGK 4,000", "K4,000 per week". POA cards carry no number and are
#: skipped by the parser.
#:
#: Deliberately NOT case-insensitive, and the K needs a non-letter before it.
#: With re.I this pattern matched the "k 1" inside "POA/wk 1 bed", so a
#: price-on-application card came through as a rent of K1 a week - 4.33 kina a
#: month. Caught by test_pg_converts_weekly_price_to_monthly.
PRICE_RE = re.compile(r"(?:\bPGK\s*|(?<![A-Za-z])K)\s*\d[\d.,]*")

# The first two were read off the live page on 2026-11-29; the rest are guesses
# kept as a fallback for a reskin. s3-rcard is the card, s3-cardlink the anchor
# wrapping it.
CARD_SELECTORS = (
    "[class*='s3-rcard']",
    "[class*='s3-cardlink']",
    "div[class*='listing-card']",
    "article[class*='listing']",
    "div[class*='property-card']",
    "li[class*='listing']",
)

CFG = {
    "price_re": PRICE_RE,
    # every price on this site is weekly; a card that states its own period wins
    "default_period": "wk",
    "drop_for_sale": True,
    "card_selectors": CARD_SELECTORS,
}

_SLUG_RE = re.compile(r"^[a-z0-9][a-z0-9\-]*$", re.I)


class Settings:
    extraction_pool = "disregard_bans"
    maintenance_pool = "maintenance_pool"
    prefix = "PG"
    interval = "41 2 * * 2"
    tags = ["Papua New Guinea"]
    locations = list(locations_dict.keys())


settings = Settings()


def _slug(location_ENG):
    raw = str(locations_dict.get(location_ENG) or "").strip().strip("/")
    default = {"Port Moresby": "port-moresby", "Lae": "lae"}.get(location_ENG)
    if raw.startswith("http"):
        m = re.search(r"/rent/([a-z0-9\-/]+?)/?(?:\?|$)", raw, re.I)
        if m:
            return m.group(1).strip("/")
        print(f"{location_ENG}: target value is a URL this scraper cannot use "
              f"({raw[:60]!r})")
    elif _SLUG_RE.match(raw) or (raw and "/" in raw and " " not in raw):
        return raw
    elif raw:
        print(f"{location_ENG}: target value {raw[:60]!r} is not a /rent/ slug")
    if not default:
        raise ValueError(
            f"{location_ENG}: no usable hausples slug. The ScrapeTarget value "
            f"must be a slug like 'port-moresby' or a full /rent/... URL.")
    print(f"{location_ENG}: falling back to {default!r}")
    return default


def _page_url(slug, page):
    base = f"{BASE}/{slug}/"
    return base if page <= 1 else f"{base}?page={page}"


def extract(location_ENG, ti, **context):
    from packages._helpers.stealth import StealthFetcher

    slug = _slug(location_ENG)
    fetcher = StealthFetcher(
        profile=f"pg_{location_ENG.replace(' ', '_')}",
        proxy_countries=PROXY_COUNTRIES,
        locale="en-AU",
        wait_selector="a[href*='/listings/'], footer",
    )
    rows, skipped_total, hows, pages = [], {}, {}, MAX_PAGES
    try:
        for page in range(1, MAX_PAGES + 1):
            url = _page_url(slug, page)
            html = fetcher.get(url, first=(page == 1))
            if html is None:
                print(f"[page {page}] failed after retries")
                break
            if page == 1:
                total = NL.total_listings(html)
                site_pages = NL.last_page(html)
                if total:
                    pages = min(-(-total // CARDS_PER_PAGE), MAX_PAGES)
                if site_pages:
                    pages = min(pages, site_pages, MAX_PAGES)
                print(f"{location_ENG}: {total} ads advertised, site says "
                      f"{site_pages} pages, reading {pages}")

            items, seen, skipped, how = NL.parse_page(html, location_ENG, CFG)
            hows[how] = hows.get(how, 0) + 1
            for k, v in skipped.items():
                skipped_total[k] = skipped_total.get(k, 0) + v
            rows.extend(items)
            print(f"[page {page}] via {how} seen={seen} kept={len(items)}")
            if seen == 0 or page >= pages:
                break
            sleep(DELAY_SECONDS)
    finally:
        fetcher.close()

    fill_sizes(rows, location_ENG)
    print(f"{location_ENG}: {len(rows)} listings (weekly prices converted to "
          f"monthly x52/12), parser paths {hows}, skipped {skipped_total}")
    out = P.save(rows, CODE, location_ENG, context,
                 source="hausples.com.pg /rent/")
    del rows
    gc.collect()
    return out


def transform(location_ENG, ti, **context):
    return P.transform(CODE, location_ENG, ti, context, RENT_MIN, RENT_MAX)


def load(location_ENG, ti, **context):
    return P.load(CODE, location_ENG, ti, context, currency=CURRENCY)
