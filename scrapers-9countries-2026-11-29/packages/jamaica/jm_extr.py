# dags/packages/jamaica/jm_extr.py
"""Jamaica - propertyadsja.com rentals.

Added 2026-11-29 ("Add 9 new country scrapers" thread).

propertyadsjamaica.com 302-redirects to propertyadsja.com, which is the live
host; this scraper goes straight to the latter. The Kingston / St Andrew
apartments-for-rent search showed "33 listings found" on 2026-11-29, so this is
a small source - a few dozen ads a parish, not thousands. The alternatives were
worse: jamaica-homes.com serves a client-rendered shell with no listings in the
HTML, and realtor.com.jm could not be reached at all.

robots.txt of www.propertyadsja.com, read 2026-11-29
  ``User-agent: *`` with ``Disallow: /cgi-bin/``, ``/bin/`` and ``/ad-sd.asp``.
  ``/search.asp`` is NOT disallowed.
  (Note: the ad-sd.asp line is written "Disallow : /ad-sd.asp" with a space
  before the colon, which some parsers ignore. This scraper treats it as a real
  rule and never fetches that path anyway.)
=> the ``/search.asp`` query used below is allowed.

Page shape (read 2026-11-29)
  * ``/search.asp?SearchParish=<id>&SearchListingType=2&SearchPropertyType=1``
    - SearchParish is the parish, which is what the ScrapeTarget value holds
    - SearchListingType=2 is rent, SearchPropertyType=1 is apartment
  * page 2 adds ``&SearchSB=5&page=2``
  * the parish is in the URL, so unlike the DR, TT and BS scrapers in this batch
    this one does NOT need a national scan - one request set per city

TWO THINGS THAT WOULD SILENTLY CORRUPT THE DATA HERE
  1. Prices are written with a magnitude suffix: "JMD$170K p.m." means 170,000,
     not 170. ``parse_amount(..., magnitude=True)`` handles the K and M, and this
     is the only scraper in the batch that turns that flag on. Without it every
     Jamaican rent would be stored about a thousand times too low.
  2. Both JMD$ and USD$ appear ("USD$3.6K p.m."), and at ~155 JMD to the dollar a
     mix-up is a 155x error. The code requires an explicit currency token and
     skips a card that has neither, rather than assuming. USD is converted to
     JMD from the Airflow Variable ``jm_usd_jmd``, else env ``JM_USD_JMD``, else
     the constant below.
     ACTION FOR JAN: set that Variable; the constant will drift.

Period is explicit on every card as "p.m.", which ``period_from_text`` reads as
monthly. A card with a nightly or weekly period is dropped, not scaled.

Floor size is NOT shown on these cards at all, so every size is inferred -
median real size for the parish and room count where there is one, else
``get_size(rooms)``. Since no size is ever real here, ``fill_sizes`` will report
0 real for Jamaica, and the BS/JM methodology notes should say the Jamaican m2
figures are estimates. The cards also carry unlabelled numbers whose meaning
could not be established, so nothing is read from them.

Not verified: the markup. This container cannot reach propertyadsja.com, so no
class name below was ever seen; the robots rules, the count, the URL parameters,
the paging and the price formats were all read on 2026-11-29.
"""
import gc
import os
import re
from time import sleep

from packages._helpers import cards as C
from packages._helpers import pipeline as P
from packages._helpers import structured as S
from packages._helpers.sizes import fill_sizes

CODE = "JM"
BASE = "https://www.propertyadsja.com/search.asp"
DELAY_SECONDS = 5
MAX_PAGES = 15               # a parish holds a few dozen ads, not thousands

# JMD per month. A Kingston one-bed is ~JMD 90,000; the ceiling allows a
# USD 3,600 (~JMD 558,000) uptown flat.
RENT_MIN, RENT_MAX = 20_000, 2_000_000
CURRENCY = "JMD"

USD_JMD_FALLBACK = 155.0

#: SearchListingType=2 is "for rent", SearchPropertyType=1 is "apartment".
#: Both are fixed: changing them is how the HU scraper ended up collecting sale
#: prices for months.
LISTING_TYPE_RENT = 2
PROPERTY_TYPE_APARTMENT = 1

# name -> SearchParish id (the ScrapeTarget value). Parish 1 is
# Kingston / St Andrew, confirmed 2026-11-29; the others are the ids the site's
# own parish menu uses and are unconfirmed, so a wrong one shows up as an empty
# parish in the run log rather than as bad data.
locations_dict = {
    "Kingston": "1",
    "Saint Catherine": "2",
    "Saint James": "3",
    "Manchester": "4",
}

PROXY_COUNTRIES = ["JM", "US", "CA", "GB"]

#: "JMD$170K p.m.", "USD$3.6K p.m.", "J$170,000"
PRICE_RE = re.compile(r"(?:JMD\$?|USD\$?|J\$|US\$|\$)\s*\d[\d.,]*\s*[KkMm]?", re.I)
_USD_RE = re.compile(r"\b(?:USD\$?|US\$)\s*[\d.]", re.I)
_JMD_RE = re.compile(r"\b(?:JMD\$?|J\$)\s*[\d.]", re.I)

#: "33 listings found"
_TOTAL_RE = re.compile(r"([\d,]+)\s+listings?\s+found", re.I)

CARD_SELECTORS = (
    "div[class*='thumbnail']",
    "div[class*='description']",
    "div[class*='listing']",
    "div[class*='property']",
    "table tr[class*='row']",
)

#: This site links an ad as https://www.propertyadsja.com/QPNV - a four-character
#: code, no id and no slug, which the generic rule in cards.py cannot tell from a
#: section link. On 2026-11-29 that was why the card finder reported seen=0 on a
#: page holding 33 listings: it saw no ad link anywhere, so no block ever became
#: a card. The ASP pages (search.asp, login.asp, index.asp) and the anchors are
#: excluded by requiring the code to be the whole last segment.
#: The query-string form is kept because an ad is also reachable as
#: property.asp?PropertyID=51201, and a reskin could go back to printing it.
AD_HREF_RE = re.compile(
    r"[?&][A-Za-z_]*[Ii][Dd]=\d{2,}"       # ?PropertyID=51201, any casing
    r"|(?:^|propertyadsja\.com)/(?!.*\.asp)[A-Z0-9]{3,10}/?$")


class Settings:
    extraction_pool = "disregard_bans"
    maintenance_pool = "maintenance_pool"
    prefix = "JM"
    interval = "8 4 * * 3"           # Wednesday 04:08 UTC
    tags = ["Jamaica"]
    locations = list(locations_dict.keys())


settings = Settings()


def usd_to_jmd():
    try:
        from airflow.models import Variable
        value = Variable.get("jm_usd_jmd", default_var=None)
        if value:
            return float(value), "airflow variable jm_usd_jmd"
    except Exception:
        pass
    value = os.environ.get("JM_USD_JMD")
    if value:
        try:
            return float(value), "env JM_USD_JMD"
        except ValueError:
            print(f"JM_USD_JMD={value!r} is not a number - ignoring")
    return USD_JMD_FALLBACK, f"hardcoded fallback {USD_JMD_FALLBACK}"


def _parish(location_ENG):
    """The admin's SearchParish value if it is a number, else the hardcoded one."""
    raw = str(locations_dict.get(location_ENG) or "").strip()
    default = {"Kingston": "1", "Saint Catherine": "2",
               "Saint James": "3", "Manchester": "4"}.get(location_ENG)
    if raw.startswith("http"):
        m = re.search(r"SearchParish=(\d+)", raw, re.I)
        if m:
            return m.group(1)
        print(f"{location_ENG}: target value is a URL with no SearchParish "
              f"({raw[:60]!r})")
    elif raw.isdigit():
        return raw
    elif raw:
        print(f"{location_ENG}: target value {raw[:60]!r} is not a parish id")
    if not default:
        raise ValueError(
            f"{location_ENG}: no usable SearchParish id. The ScrapeTarget value "
            f"must be the numeric parish id, e.g. '1' for Kingston / St Andrew.")
    print(f"{location_ENG}: falling back to parish {default!r}")
    return default


def _page_url(parish, page):
    url = (f"{BASE}?SearchParish={parish}"
           f"&SearchListingType={LISTING_TYPE_RENT}"
           f"&SearchPropertyType={PROPERTY_TYPE_APARTMENT}")
    return url if page <= 1 else f"{url}&SearchSB=5&page={page}"


def total_listings(html):
    """'33 listings found' -> 33."""
    m = _TOTAL_RE.search(html or "")
    return int(S.parse_amount(m.group(1))) if m else None


def parse_card(card, location_ENG, rate):
    """One card -> (row, skip_reason). Exactly one of the two is None."""
    text = C.describe(card, limit=600)

    price_text = C.field(card, PRICE_RE)
    if not price_text:
        return None, "no_price"
    # magnitude=True: "170K" is 170,000 on this site
    amount = S.parse_amount(price_text, magnitude=True)
    if amount is None:
        return None, "unparseable_price"

    rent, reason = S.to_monthly(
        amount, S.period_from_text(price_text) or S.period_from_text(text))
    if rent is None:
        return None, reason

    if _USD_RE.search(price_text):
        rent = round(rent * rate, 2)
    elif _JMD_RE.search(price_text):
        pass
    else:
        # a bare "$" could be either currency and they differ by ~155x
        return None, "ambiguous_currency"

    beds = C.field(card, r"(\d+)\s*bed")
    rooms = S.rooms_from_bedrooms(beds, text)
    if rooms is None:
        return None, "no_bedrooms"

    href = C.ad_href(card, ad_re=AD_HREF_RE)
    ad_id = C.listing_id(href)
    desc = " | ".join(p for p in (f"#{ad_id}" if ad_id else "", text) if p)
    return {
        "city": location_ENG.upper(),
        "description": desc[:1000],
        "rent": rent,
        "rooms": rooms,
        "size": None,                 # never shown on this site; fill_sizes infers
        "other_cost": 0,
    }, None


def parse_page(html, location_ENG, rate):
    """A search.asp results page -> (rows, n_seen, skipped, how)."""
    from bs4 import BeautifulSoup

    soup = BeautifulSoup(html, "html.parser")
    found, how = C.select_cards(soup, CARD_SELECTORS, price_re=PRICE_RE,
                                ad_re=AD_HREF_RE)
    rows, skipped = [], {}
    for card in found:
        row, reason = parse_card(card, location_ENG, rate)
        if row:
            rows.append(row)
        else:
            skipped[reason] = skipped.get(reason, 0) + 1
    return rows, len(found), skipped, f"cards:{how}"


def extract(location_ENG, ti, **context):
    from packages._helpers.stealth import StealthFetcher

    parish = _parish(location_ENG)
    rate, source = usd_to_jmd()
    print(f"{location_ENG}: parish {parish}, USD->JMD rate {rate} from {source}")

    fetcher = StealthFetcher(
        profile=f"jm_{location_ENG.replace(' ', '_')}",
        proxy_countries=PROXY_COUNTRIES,
        locale="en-JM",
        wait_selector="a[href*='.asp'], footer",
    )
    rows, skipped_total, hows, seen_ids = [], {}, {}, set()
    try:
        for page in range(1, MAX_PAGES + 1):
            url = _page_url(parish, page)
            html = fetcher.get(url, first=(page == 1))
            if html is None:
                print(f"[page {page}] failed after retries")
                break
            if page == 1:
                print(f"{location_ENG}: {total_listings(html)} listings advertised")

            items, seen, skipped, how = parse_page(html, location_ENG, rate)
            hows[how] = hows.get(how, 0) + 1
            for k, v in skipped.items():
                skipped_total[k] = skipped_total.get(k, 0) + v

            # this ASP search repeats the last page forever instead of 404ing, so
            # stop when a page brings nothing new - the old AZ scraper's infinite
            # loop was this exact bug
            fresh = [r for r in items if r["description"] not in seen_ids]
            seen_ids.update(r["description"] for r in items)
            rows.extend(fresh)
            print(f"[page {page}] via {how} seen={seen} kept={len(items)} "
                  f"new={len(fresh)}")
            if seen == 0 or not fresh:
                break
            sleep(DELAY_SECONDS)
    finally:
        fetcher.close()

    fill_sizes(rows, location_ENG)
    print(f"{location_ENG}: {len(rows)} listings, parser paths {hows}, "
          f"skipped {skipped_total}")
    out = P.save(rows, CODE, location_ENG, context,
                 source="propertyadsja.com /search.asp")
    del rows
    gc.collect()
    return out


def transform(location_ENG, ti, **context):
    return P.transform(CODE, location_ENG, ti, context, RENT_MIN, RENT_MAX)


def load(location_ENG, ti, **context):
    return P.load(CODE, location_ENG, ti, context, currency=CURRENCY)
