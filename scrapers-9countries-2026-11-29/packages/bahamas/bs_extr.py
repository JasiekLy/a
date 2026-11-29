# dags/packages/bahamas/bs_extr.py
"""Bahamas - bettermcrbahamas.com rentals.

Added 2026-11-29 ("Add 9 new country scrapers" thread).

READ THIS BEFORE TRUSTING ANY BAHAMAS NUMBER
  This is the weakest source in the nine-country batch, and it is weak in a way
  that biases the result rather than just thinning it:

  * It is ONE brokerage (Better Homes and Gardens MCR Bahamas), not a portal.
    310 rental listings for the whole country ("310 Real Estate Listings for Rent
    in Bahamas", read 2026-11-29).
  * The inventory is luxury. The first page runs $12,000 to $50,000 a month -
    Old Fort Bay houses, Ocean Club Estates, private islands in the Exuma Cays.
    A median from this is the median of a high-end agency's book, NOT the median
    Bahamian rent, which is an order of magnitude lower.
  * It mixes commercial space, long-term homes and daily short-lets in one list.

  The scraper filters commercial and daily listings out and converts square feet,
  so what it stores is at least a monthly residential rent. But the sample is
  still luxury-skewed, and the methodology file for BS must say so. Jan was told
  this on 2026-11-29 and can drop the scraper; it ships paused like the rest.
  A better Bahamas source would be the BREA MLS (mlsbahamas.com), whose
  robots.txt could not be read at all, so it was not used.

robots.txt, read 2026-11-29, User-agent: *
  Disallows language and section patterns only: ``*/schools*``,
  ``*/reno/search*``, ``*brochure*``, ``*/brokersprint*``, ``/fra/article/*``,
  ``/deu*``, ``/spa*`` and similar. Nothing covers ``/rentals/``.
  ``Crawl-Delay: 5``  <- honoured below; DELAY_SECONDS is not lowered.
  Sitemap: https://www.bettermcrbahamas.com/sitemap.xml
=> ``/rentals/bhs/list-view/`` is allowed. (The page also carries a meta robots
   "noindex, nofollow", which governs search indexing, not crawling, and does not
   change the robots.txt verdict.)

Page shape (read 2026-11-29)
  * ``https://www.bettermcrbahamas.com/rentals/bhs/list-view/`` and
    ``.../list-view/2-pg`` for page 2 - an ``N-pg`` suffix, not ``?page=N``
  * cards show the period explicitly ("$50,000 Monthly", "$32,000 Daily"),
    bedrooms, full and partial baths, and "Sq. Ft."
  * the page's currency filter is set to USD and cards print a bare "$"

Currency: Bahamian dollars are pegged 1:1 to USD, so no conversion is needed and
the bare "$" is unambiguous in value. Stored as BSD.

No island in the URL, so this uses the croatia/oglasnik pattern: one national
crawl per run cached for 6 hours, each ad matched to a city by its own location
text ("Nassau", "Paradise Island", "Old Fort Bay", "Exuma Cays").

Not verified: the markup. This container cannot reach bettermcrbahamas.com, so no
class name below was ever seen; the robots rules, the count, the field set, the
formats and the ``N-pg`` paging were all read on 2026-11-29.
"""
import gc
import re

from packages._helpers import cards as C
from packages._helpers import natscan as NS
from packages._helpers import pipeline as P
from packages._helpers import structured as S
from packages._helpers.sizes import SIZE_MAX, SIZE_MIN, fill_sizes

CODE = "BS"
SITE_KEY = "bettermcr_bs"
BASE = "https://www.bettermcrbahamas.com/rentals/bhs/list-view/"
DELAY_SECONDS = 6            # robots.txt says Crawl-Delay: 5; sit above it
MAX_PAGES = 20               # 310 ads at ~20 a page is ~16
SCAN_TTL_HOURS = 6

# BSD per month (pegged 1:1 to USD). The floor keeps out a nightly rate that
# somehow kept its "Monthly" label; the ceiling is high because this book really
# does carry $50,000/month houses.
RENT_MIN, RENT_MAX = 500, 120_000
CURRENCY = "BSD"

locations_dict = {
    "Nassau": "Nassau, New Providence, Cable Beach, Old Fort Bay, "
              "West Bay Street, Paradise Island, Ocean Club Estates, Lyford Cay",
    "Freeport": "Freeport, Grand Bahama, Lucaya",
}

PROXY_COUNTRIES = ["BS", "US", "CA", "GB"]

#: "$50,000 Monthly", "$12,000", "B$2,500"
PRICE_RE = re.compile(r"(?:B\$|BSD|US\$|USD|\$)\s*\d[\d.,]*", re.I)

#: a shop, a dock or a whole island is not a dwelling we can compare
#:
#: "lot" must NOT appear as a bare word here: Bahamian addresses use it as a
#: house number, so "Ocean Drive Lot-6" and "The Sunset Stay Lot-5" are houses,
#: not land parcels. The site's own land category reads "Lots/Acreage", which is
#: what the slash form below matches. Caught by
#: test_bs_converts_square_feet_to_square_metres.
COMMERCIAL_RE = re.compile(
    r"\b(commercial|warehouse|office|retail|shop\s?space|industrial|mall|"
    r"marina|dock|private\s+island|vacant\s+land|land\s*/\s*acreage|"
    r"lots?\s*/\s*acreage|acreage)\b", re.I)
FOR_SALE_RE = re.compile(r"for\s+sale", re.I)

CARD_SELECTORS = (
    "div[class*='listing-item']",
    "div[class*='property-item']",
    "article[class*='listing']",
    "li[class*='listing']",
)


class Settings:
    extraction_pool = "disregard_bans"
    maintenance_pool = "maintenance_pool"
    prefix = "BS"
    interval = "52 3 * * 3"
    tags = ["Bahamas"]
    locations = list(locations_dict.keys())


settings = Settings()


def _page_url(page):
    return BASE if page <= 1 else f"{BASE}{page}-pg"


def parse_card(card):
    """One card -> (row with ``_location``, skip_reason)."""
    text = C.describe(card, limit=600)
    if COMMERCIAL_RE.search(text):
        return None, "commercial"
    if FOR_SALE_RE.search(text):
        return None, "for_sale_or_mixed"

    price_text = C.field(card, PRICE_RE)
    if not price_text:
        return None, "no_price"
    amount = S.parse_amount(price_text)
    if amount is None:
        return None, "unparseable_price"

    # the period is printed next to the price ("$32,000 Daily"), and a daily one
    # must be dropped, never scaled - hence no default_period here
    period = S.period_from_text(text) or _trailing_period(text)
    rent, reason = S.to_monthly(amount, period)
    if rent is None:
        return None, reason

    beds = C.field(card, r"(\d+)\s*(?:bed(?:room)?s?|bd\b|br\b)")
    rooms = S.rooms_from_bedrooms(beds, text)
    if rooms is None:
        return None, "no_bedrooms"

    size = S.parse_area_sqm(text)
    if size is not None and not (SIZE_MIN <= size <= SIZE_MAX):
        size = None

    href = C.ad_href(card)
    ad_id = C.listing_id(href)
    location = C.field(
        card,
        r"(Nassau|New Providence|Cable Beach|Old Fort Bay|West Bay Street|"
        r"Paradise Island|Ocean Club Estates|Lyford Cay|Freeport|Grand Bahama|"
        r"Lucaya|Exuma(?:\s+Cays)?|Abaco|Eleuthera|Bimini|Andros|"
        r"Nicholls Town)") or ""
    desc = " | ".join(p for p in (f"#{ad_id}" if ad_id else "", text) if p)
    return {
        "city": "",
        "description": desc[:1000],
        "rent": rent,
        "rooms": rooms,
        "size": size,
        "other_cost": 0,
        "_location": location or text[:120],
    }, None


def _trailing_period(text):
    """'$50,000 Monthly' -> 'monthly'. The word sits after the price here."""
    m = re.search(r"\b(monthly|weekly|daily|nightly|annually|yearly)\b",
                  str(text or ""), re.I)
    return m.group(1).lower() if m else None


def _parse_page(html):
    from bs4 import BeautifulSoup

    soup = BeautifulSoup(html, "html.parser")
    found, how = C.select_cards(soup, CARD_SELECTORS, price_re=PRICE_RE)
    rows, skipped = [], {}
    for card in found:
        row, reason = parse_card(card)
        if row:
            rows.append(row)
        else:
            skipped[reason] = skipped.get(reason, 0) + 1
    return rows, len(found), skipped, f"cards:{how}"


def extract(location_ENG, ti, **context):
    from packages._helpers.stealth import StealthFetcher

    fetcher = StealthFetcher(
        profile="bs_bettermcr",
        proxy_countries=PROXY_COUNTRIES,
        locale="en-BS",
        wait_selector="a[href*='/listing'], footer",
    )
    try:
        national = NS.national_scan(
            SITE_KEY, _page_url,
            lambda url, first: fetcher.get(url, first=first),
            _parse_page,
            delay=DELAY_SECONDS, ttl_hours=SCAN_TTL_HOURS,
        )
    finally:
        fetcher.close()

    rows, considered = NS.rows_for_city(
        national, location_ENG, locations_dict.get(location_ENG))
    if not rows and considered:
        raise RuntimeError(
            f"{location_ENG}: the national scan found {considered} ads but none "
            f"matched {locations_dict.get(location_ENG)!r}. Fix the alias list on "
            f"the {CODE} ScrapeTarget row.")

    fill_sizes(rows, location_ENG)
    print(f"{location_ENG}: NOTE this source is one luxury brokerage - see the "
          f"module docstring before reporting a median")
    out = P.save(NS.strip_location(rows), CODE, location_ENG, context,
                 source="bettermcrbahamas.com /rentals/bhs/list-view/")
    del rows
    gc.collect()
    return out


def transform(location_ENG, ti, **context):
    return P.transform(CODE, location_ENG, ti, context, RENT_MIN, RENT_MAX)


def load(location_ENG, ti, **context):
    return P.load(CODE, location_ENG, ti, context, currency=CURRENCY)
