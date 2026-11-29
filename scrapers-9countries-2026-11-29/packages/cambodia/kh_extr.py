# dags/packages/cambodia/kh_extr.py
"""Cambodia - realestate.com.kh rentals.

Added 2026-11-29 ("Add 9 new country scrapers" thread). Biggest Cambodian
property portal: 10,167 rental listings nationally, 8,680 of them in Phnom Penh
(the site's own counts, read 2026-11-29).

robots.txt, read 2026-11-29, User-agent: *
  Disallow: /api/, /v1/, /dashboard/, /admin/, /django-admin/, /accounts/,
            /initiate-chat/, a listing-image path, /listings/*/print/
  A named-bot block (008, oodlebot, TrovitBot, cbBot, spider, AhrefsBot,
  MJ12bot, BLEXBot, YakazBot, proximic, rogerbot, dotbot) gets Disallow: /
  Sitemap: https://www.realestate.com.kh/sitemap.xml
  No Crawl-delay.
=> ``/rent/<slug>/`` and ``?page=N`` are both allowed. This scraper uses only
   those. It must not be pointed at an /api/ or /v1/ endpoint, which is the
   breach the SAU and EG scrapers had.

Page shape (read 2026-11-29)
  * ``https://www.realestate.com.kh/rent/<slug>/?page=N``, about 20 cards a page
  * header "Found 8,680 residential properties for rent in Phnom Penh"
  * footer "Page 1 of 434"
  * district paths exist: /rent/phnom-penh/, /rent/chroy-changvar/, /rent/bkk-1/,
    /rent/chamkarmon/ - which is what the ScrapeTarget rows hold
  * cards carry price in USD ("$1,900"), bedrooms ("4 bed") and floor size in
    square metres ("184m2"). Bathrooms are only in the URL slug, so they are not
    collected. No rental period on the card; the page's own FAQ and market stats
    say the figures are monthly, so ``default_period="month"``.

The trap on this site
  /rent/ mixes pure rentals with dual-listed ads titled "For Sale & Rent" or
  "For Sale/Rent", and the price shown on those is not labelled - it may be the
  sale price. A $45,000 sale price stored as a monthly rent passes any sane
  RENT_MAX and would poison the Phnom Penh median permanently, while dropping
  those cards only costs some rows. So they are dropped and counted
  (``for_sale_or_mixed`` in the skip log). Prefer pointing the ScrapeTarget at
  ``long-term-rental`` shards where the admin wants maximum purity.

Not verified: the markup. This container cannot reach realestate.com.kh, so no
class name below was ever seen on the real page. Parsing therefore goes
__NEXT_DATA__ -> JSON-LD -> structure-agnostic cards (packages/_helpers/cards.py),
and ``tools/kh_drytest.py`` plus ``scripts/vps_9countries_probe.sh`` report which
path fired before the DAG is unpaused.
"""
import gc
import re
from time import sleep

from packages._helpers import nextjs_listings as NL
from packages._helpers import pipeline as P
from packages._helpers.sizes import fill_sizes

CODE = "KH"
BASE = "https://www.realestate.com.kh/rent"
DELAY_SECONDS = 5            # Jan's pacing rule; the stealth helper adds backoff
MAX_PAGES = 40               # ~20 cards a page, so up to 800 ads a shard
CARDS_PER_PAGE = 20

# USD per month. Phnom Penh rents run from ~$150 for a room to ~$8,000 for a
# villa; the ceiling is deliberately well under a plausible sale price so a
# mislabelled dual listing that slips past FOR_SALE_RE still cannot land.
RENT_MIN, RENT_MAX = 80, 25_000
CURRENCY = "USD"

# name -> URL slug of /rent/<slug>/. Replaced at DAG parse time by the admin's
# ScrapeTarget rows (apply_targets in KH_combined.py); these are the fallback.
locations_dict = {
    "Phnom Penh": "phnom-penh",
    "Siem Reap": "siem-reap",
    "Sihanoukville": "sihanoukville",
}

# The pool rarely holds KH exits and the site serves worldwide, so nearby and
# common exits are fine.
PROXY_COUNTRIES = ["KH", "TH", "VN", "SG", "GB", "US"]

#: "$1,900", "USD 1,900", "$1,900/month"
PRICE_RE = re.compile(r"(?:US\$|USD|\$)\s*\d[\d.,]*\s*(?:/\s*\w+)?")

#: Tried in order, then the structure-agnostic finder. None of these was seen on
#: the real page - they are the shapes this platform's markup is likely to use,
#: and select_cards rejects any that does not return priced blocks.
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
    "default_period": "month",
    "drop_for_sale": True,
    "card_selectors": CARD_SELECTORS,
}

_SLUG_RE = re.compile(r"^[a-z0-9][a-z0-9\-]*$", re.I)


class Settings:
    extraction_pool = "disregard_bans"
    maintenance_pool = "maintenance_pool"
    prefix = "KH"
    interval = "23 2 * * 2"          # Tuesday 02:23 UTC, off the fleet's busy hours
    tags = ["Cambodia"]
    locations = list(locations_dict.keys())


settings = Settings()


def _slug(location_ENG):
    """The admin's value if it is a usable slug, else the hardcoded one.

    The CA/rew.ca lesson of 2026-11-12: a value pasted from a browser address bar
    is not always a slug that fits the template, and a bad one burns every retry.
    """
    raw = str(locations_dict.get(location_ENG) or "").strip().strip("/")
    default = {"Phnom Penh": "phnom-penh", "Siem Reap": "siem-reap",
               "Sihanoukville": "sihanoukville"}.get(location_ENG)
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
            f"{location_ENG}: no usable realestate.com.kh slug. The ScrapeTarget "
            f"value must be a slug like 'phnom-penh' or a full /rent/... URL.")
    print(f"{location_ENG}: falling back to {default!r}")
    return default


def _page_url(slug, page):
    base = f"{BASE}/{slug}/"
    return base if page <= 1 else f"{base}?page={page}"


def extract(location_ENG, ti, **context):
    # imported here, not at DAG parse time: Scrapling and Xvfb are heavy
    from packages._helpers.stealth import StealthFetcher

    slug = _slug(location_ENG)
    fetcher = StealthFetcher(
        profile=f"kh_{location_ENG.replace(' ', '_')}",
        proxy_countries=PROXY_COUNTRIES,
        locale="en-US",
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
    print(f"{location_ENG}: {len(rows)} listings, parser paths {hows}, "
          f"skipped {skipped_total}")
    out = P.save(rows, CODE, location_ENG, context,
                 source="realestate.com.kh /rent/")
    del rows
    gc.collect()
    return out


def transform(location_ENG, ti, **context):
    return P.transform(CODE, location_ENG, ti, context, RENT_MIN, RENT_MAX)


def load(location_ENG, ti, **context):
    return P.load(CODE, location_ENG, ti, context, currency=CURRENCY)
