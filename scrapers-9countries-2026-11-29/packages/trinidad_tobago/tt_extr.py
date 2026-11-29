# dags/packages/trinidad_tobago/tt_extr.py
"""Trinidad and Tobago - propsnoop.com rentals.

Added 2026-11-29 ("Add 9 new country scrapers" thread). 822 rental listings
("Showing 1 - 12 of 822 properties", read 2026-11-29) - the largest TT rental
inventory found. The runner-up, terracaribbean.com/Trinidad/Rent, has 63 and
cleaner fields; trinidadrealestate.co.tt has about 19 and is too small to use.

robots.txt, read 2026-11-29
  ``User-agent: *`` disallows only ``/wp-admin/`` (with an Allow for
  ``/wp-admin/admin-ajax.php``). ``User-agent: AhrefsBot`` gets ``Disallow: /``.
  ``/action/for-rent/`` is NOT disallowed.
=> the one path this scraper reads is allowed.

THE TRAP HERE: the 822 includes commercial space
  The site's own meta description says "houses, apartments and commercial
  spaces", and the rent list really does carry warehouses and offices at
  TTD 47,592/month alongside flats at TTD 3,000. A warehouse in the residential
  median would wreck it, so anything matching ``COMMERCIAL_RE`` is dropped and
  counted. One card also shows a data-quality mismatch at source - titled "for
  Sale" while tagged For Rent - so "for sale" wording is dropped too.

Currency: TTD and USD both appear
  Cards print the code explicitly ("TTD 6,500/month", "USD 4,250/month"), which
  is better than most sites in this batch. USD is converted to TTD; the rate
  comes from the Airflow Variable ``tt_usd_ttd``, else env ``TT_USD_TTD``, else
  the constant below.
  ACTION FOR JAN: set the Variable so the constant does not drift.

Period: shown on the card as "/month", so no guessing. A card with a daily
period is dropped rather than scaled.

No city in the URL, so this uses the croatia/oglasnik pattern: one national crawl
per run, cached in /tmp for 6 hours, each ad matched to a city by its own
location text ("St. Augustine, North East", "Diego Martin, North West"). The
ScrapeTarget value is a comma-separated alias list, not a slug.

Floor size is usually absent on residential cards (the commercial ones show
"7200.00 ft2"), so most sizes will be inferred by ``fill_sizes`` and the run logs
real vs inferred. Where a size IS given it is in square feet and converted.

Not verified: the markup. This container cannot reach propsnoop.com, so no class
name below was ever seen; the robots rules, counts, field set and formats were
all read on 2026-11-29.
"""
import gc
import os
import re

from packages._helpers import cards as C
from packages._helpers import natscan as NS
from packages._helpers import pipeline as P
from packages._helpers import structured as S
from packages._helpers.sizes import SIZE_MAX, SIZE_MIN, fill_sizes

CODE = "TT"
SITE_KEY = "propsnoop_tt"
BASE = "https://propsnoop.com/action/for-rent/"
DELAY_SECONDS = 5
MAX_PAGES = 70               # 822 ads at 12 a page is 69
SCAN_TTL_HOURS = 6

# TTD per month. A one-bed in Diego Martin is ~TTD 3,000; a Maraval penthouse
# ~TTD 14,000; the ceiling allows a USD 4,250 house (~TTD 29,000).
RENT_MIN, RENT_MAX = 1_000, 120_000
CURRENCY = "TTD"

USD_TTD_FALLBACK = 6.8

locations_dict = {
    "Port of Spain": "Port of Spain, Woodbrook, St Clair, Newtown, St James, "
                     "Cascade, Maraval, Belmont",
    "San Fernando": "San Fernando, Penal, Marabella, Gasparillo",
    "Chaguanas": "Chaguanas, Couva, McBean, Enterprise",
    "Tunapuna": "Tunapuna, St Augustine, Trincity, Arouca, Auzonville",
}

PROXY_COUNTRIES = ["TT", "US", "GB", "CA"]

#: "TTD 6,500/month", "USD 4,250/month", "$6,500"
PRICE_RE = re.compile(r"(?:TTD|TT\$|USD|US\$|\$)\s*\d[\d.,]*", re.I)
_USD_RE = re.compile(r"\b(?:USD|US\$)\s*[\d.]", re.I)
_TTD_RE = re.compile(r"\b(?:TTD|TT\$)\s*[\d.]", re.I)

#: a warehouse, office or shop is not a home
COMMERCIAL_RE = re.compile(
    r"\b(commercial|warehouse|office|retail|shop\s?space|industrial|"
    r"business\s+space|showroom|bond|factory|land\b|plot\b)\b", re.I)
FOR_SALE_RE = re.compile(r"for\s+sale", re.I)

CARD_SELECTORS = (
    "div[class*='property-item']",
    "div[class*='listing-item']",
    "article[class*='property']",
    "div[class*='property-card']",
)


class Settings:
    extraction_pool = "disregard_bans"
    maintenance_pool = "maintenance_pool"
    prefix = "TT"
    interval = "35 3 * * 3"
    tags = ["Trinidad and Tobago"]
    locations = list(locations_dict.keys())


settings = Settings()


def usd_to_ttd():
    try:
        from airflow.models import Variable
        value = Variable.get("tt_usd_ttd", default_var=None)
        if value:
            return float(value), "airflow variable tt_usd_ttd"
    except Exception:
        pass
    value = os.environ.get("TT_USD_TTD")
    if value:
        try:
            return float(value), "env TT_USD_TTD"
        except ValueError:
            print(f"TT_USD_TTD={value!r} is not a number - ignoring")
    return USD_TTD_FALLBACK, f"hardcoded fallback {USD_TTD_FALLBACK}"


def _page_url(page):
    return BASE if page <= 1 else f"{BASE}page/{page}/"


def parse_card(card, rate):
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

    rent, reason = S.to_monthly(
        amount, S.period_from_text(price_text) or S.period_from_text(text),
        default_period="month")
    if rent is None:
        return None, reason

    if _USD_RE.search(price_text) or _USD_RE.search(text[:80]):
        rent = round(rent * rate, 2)
        currency = "USD"
    else:
        # a bare "$" on a .tt site is TTD; the site also prints "TTD" explicitly
        currency = "TTD"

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
        r"(Port of Spain|Woodbrook|St\.?\s*Clair|Newtown|St\.?\s*James|Cascade|"
        r"Maraval|Belmont|San Fernando|Penal|Marabella|Gasparillo|Chaguanas|"
        r"Couva|McBean|Enterprise|Tunapuna|St\.?\s*Augustine|Trincity|Arouca|"
        r"Auzonville|Diego Martin|Arima|Sangre Grande|Point Fortin|Tobago|"
        r"Scarborough|North East|North West|Central|South)") or ""
    desc = " | ".join(p for p in (f"#{ad_id}" if ad_id else "", text) if p)
    return {
        "city": "",
        "description": desc[:1000],
        "rent": rent,
        "rooms": rooms,
        "size": size,
        "other_cost": 0,
        "_location": location or text[:120],
        "_currency": currency,
    }, None


def _parse_page_factory(rate, stats):
    from bs4 import BeautifulSoup

    def parse_page(html):
        soup = BeautifulSoup(html, "html.parser")
        found, how = C.select_cards(soup, CARD_SELECTORS, price_re=PRICE_RE)
        rows, skipped = [], {}
        for card in found:
            row, reason = parse_card(card, rate)
            if row:
                currency = row.pop("_currency")
                stats[currency] = stats.get(currency, 0) + 1
                rows.append(row)
            else:
                skipped[reason] = skipped.get(reason, 0) + 1
        return rows, len(found), skipped, f"cards:{how}"

    return parse_page


def extract(location_ENG, ti, **context):
    from packages._helpers.stealth import StealthFetcher

    rate, source = usd_to_ttd()
    print(f"{location_ENG}: USD->TTD rate {rate} from {source}")

    fetcher = StealthFetcher(
        profile="tt_propsnoop",
        proxy_countries=PROXY_COUNTRIES,
        locale="en-TT",
        wait_selector="a[href*='/property/'], footer",
    )
    stats = {}
    try:
        national = NS.national_scan(
            SITE_KEY, _page_url,
            lambda url, first: fetcher.get(url, first=first),
            _parse_page_factory(rate, stats),
            delay=DELAY_SECONDS, ttl_hours=SCAN_TTL_HOURS,
        )
    finally:
        fetcher.close()

    print(f"currency split across the national scan: {stats}")
    rows, considered = NS.rows_for_city(
        national, location_ENG, locations_dict.get(location_ENG))
    if not rows and considered:
        raise RuntimeError(
            f"{location_ENG}: the national scan found {considered} ads but none "
            f"matched {locations_dict.get(location_ENG)!r}. Fix the alias list on "
            f"the {CODE} ScrapeTarget row.")

    fill_sizes(rows, location_ENG)
    out = P.save(NS.strip_location(rows), CODE, location_ENG, context,
                 source="propsnoop.com /action/for-rent/")
    del rows
    gc.collect()
    return out


def transform(location_ENG, ti, **context):
    return P.transform(CODE, location_ENG, ti, context, RENT_MIN, RENT_MAX)


def load(location_ENG, ti, **context):
    return P.load(CODE, location_ENG, ti, context, currency=CURRENCY)
