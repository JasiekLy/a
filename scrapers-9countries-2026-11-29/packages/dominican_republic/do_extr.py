# dags/packages/dominican_republic/do_extr.py
"""Dominican Republic - corotos.com.do rentals.

Added 2026-11-29 ("Add 9 new country scrapers" thread). 6,651 rental apartments
nationally (the site's own count, "6.651 resultados", read 2026-11-29).

Why corotos and not supercasas
  supercasas.com is the better-known DR portal, but its rental-only search lives
  under ``/buscar/``, and its robots.txt disallows both ``/buscador/`` and
  ``/buscar/`` for User-agent: *. The only allowed listing paths there
  (``/apartamentos/``) are unfiltered and mix sale with rent. That is exactly the
  trap the EG scraper fell into with ``/en/search?*``, so supercasas is off the
  table unless they give us a feed. encuentra24's DR site refused every fetch.

robots.txt of corotos.com.do, read 2026-11-29
  ``User-agent: *`` appears twice: ``Allow: /`` in the first group, and in the
  second a Disallow list of ``/cable``, ``/api``, ``/admin``,
  ``/listings/autocomplete``, ``/listings/contact_by_whatsapp``,
  ``/listings/contact_by_email``, ``/listings/contact_by_phone``,
  ``/listings/*/show_phone``, ``/listings/*/schedule_visit_whatsapp``, ``/_nuxt``
  and ``/app_users``.
  ``/sc/`` and ``/anuncio/`` are NOT disallowed.
  Sitemap: https://www.corotos.com.do/sitemap_index.xml
=> ``/sc/inmuebles-en-alquiler/apartamentos`` is allowed, which is the one path
   this scraper reads. It must never touch ``/api`` or a ``contact_by_*`` URL.

No city in the URL
  The rental results path carries no city, so this follows the croatia/oglasnik
  pattern (notes/croatia-oglasnik-lessons.md): one national crawl per run, cached
  in /tmp for 6 hours, with each ad matched to a city by its own location text.
  The ScrapeTarget value is therefore a comma-separated alias list, not a slug -
  e.g. ``Distrito Nacional, Santo Domingo`` - because that is what the site
  prints ("Distrito Nacional", "Santo Domingo Este", "Higüey").

Currency: the cards mix RD$ and US$
  Both appear, and the database stores one number per city with no currency
  column, so USD figures are converted to DOP. The rate is NOT fetched from the
  Mercer API the infocasas scraper uses - that code carries hardcoded client
  credentials in the repo, which should not spread to new files. Instead the rate
  comes from the Airflow Variable ``do_usd_dop``, else the env var
  ``DO_USD_DOP``, else ``USD_DOP_FALLBACK`` below.
  ACTION FOR JAN: that fallback is a constant and will drift. Set the Variable in
  the Airflow UI and revisit it a couple of times a year, or the DR series will
  slowly skew. Every run prints the rate it used and the RD$/US$ split.

Period: the cards show none
  corotos has separate categories for vacation homes ("Casas vacacionales y
  Villas") and shared rooms ("Habitaciones y Viviendas compartidas"); this
  scraper reads only ``inmuebles-en-alquiler/apartamentos``, where the figures
  are monthly, so ``default_period="month"``. A card that does state a daily
  period is dropped, not scaled.

Fields seen on the cards (2026-11-29): price with RD$ or US$, "2 habs",
"106 m²", "2 baños", and the municipality. Bathrooms are not stored - the
housing_entry table has no column for them.

Not verified: the markup. This container cannot reach corotos.com.do, so no class
name below was ever seen; the robots rules, counts, field set and formats above
were all read. Parsing goes __NEXT_DATA__ -> JSON-LD -> structure-agnostic cards.
"""
import gc
import os
import re

from packages._helpers import cards as C
from packages._helpers import natscan as NS
from packages._helpers import pipeline as P
from packages._helpers import structured as S
from packages._helpers.sizes import SIZE_MAX, SIZE_MIN, fill_sizes

CODE = "DO"
SITE_KEY = "corotos_do"
BASE = "https://www.corotos.com.do/sc/inmuebles-en-alquiler/apartamentos"
DELAY_SECONDS = 5
MAX_PAGES = 60               # 6,651 ads at ~24 a page is ~278; 60 pages ~1,400 ads
SCAN_TTL_HOURS = 6

# DOP per month after conversion. A Santo Domingo one-bed runs ~RD$17,000-25,000;
# the ceiling allows a high-end Piantini flat at US$3,000 (~RD$186,000).
RENT_MIN, RENT_MAX = 5_000, 1_500_000
CURRENCY = "DOP"

#: Used only when neither the Airflow Variable ``do_usd_dop`` nor ``DO_USD_DOP``
#: is set. A constant, so it drifts - see the module docstring.
USD_DOP_FALLBACK = 62.0

# name -> alias list the site prints for that city (the ScrapeTarget value)
locations_dict = {
    "Santo Domingo": "Distrito Nacional, Santo Domingo, Santo Domingo Este, "
                     "Santo Domingo Norte, Santo Domingo Oeste",
    "Santiago": "Santiago, Santiago de los Caballeros",
    "Punta Cana": "Punta Cana, Higuey, Higüey, La Altagracia",
}

PROXY_COUNTRIES = ["DO", "US", "PR", "ES", "GB"]

#: "RD$42,000", "US$1,350", "RD$ 42.000"
PRICE_RE = re.compile(r"(?:RD\$|US\$|USD|DOP|\$)\s*\d[\d.,]*", re.I)
_USD_RE = re.compile(r"\b(?:US\$|USD)\s*[\d.]", re.I)
_DOP_RE = re.compile(r"\b(?:RD\$|DOP)\s*[\d.]", re.I)

CARD_SELECTORS = (
    "div[class*='listing-card']",
    "article[class*='listing']",
    "div[class*='ad-card']",
    "li[class*='listing']",
)


class Settings:
    extraction_pool = "disregard_bans"
    maintenance_pool = "maintenance_pool"
    prefix = "DO"
    interval = "17 3 * * 3"          # Wednesday 03:17 UTC
    tags = ["Dominican Republic"]
    locations = list(locations_dict.keys())


settings = Settings()


def usd_to_dop():
    """The USD->DOP rate, from the Airflow Variable, then env, then the constant."""
    try:
        from airflow.models import Variable
        value = Variable.get("do_usd_dop", default_var=None)
        if value:
            return float(value), "airflow variable do_usd_dop"
    except Exception:
        pass
    value = os.environ.get("DO_USD_DOP")
    if value:
        try:
            return float(value), "env DO_USD_DOP"
        except ValueError:
            print(f"DO_USD_DOP={value!r} is not a number - ignoring")
    return USD_DOP_FALLBACK, f"hardcoded fallback {USD_DOP_FALLBACK}"


def _page_url(page):
    return BASE if page <= 1 else f"{BASE}?page={page}"


#: corotos mixes categories: a card in /inmuebles-en-alquiler/ can still be a
#: sale, and a sale price stored as a monthly rent is the worst single error this
#: batch can make (the 2026-11-29 probe saw one card at RD$15,562,000, which the
#: bounds dropped). A card that says "venta" and never says "alquil-" is skipped
#: and counted; the bounds stay as the backstop for the rest.
_SALE_ES_RE = re.compile(r"\b(?:en\s+venta|venta|se\s+vende|vendo)\b", re.I)
_RENT_ES_RE = re.compile(r"\balquil", re.I)


def parse_card(card, rate):
    """One card -> (row with ``_location``, skip_reason). Exactly one is None."""
    text = C.describe(card, limit=600)

    if _SALE_ES_RE.search(text) and not _RENT_ES_RE.search(text):
        return None, "for_sale"

    price_text = C.field(card, PRICE_RE)
    if not price_text:
        return None, "no_price"
    amount = S.parse_amount(price_text)
    if amount is None:
        return None, "unparseable_price"

    rent, reason = S.to_monthly(
        amount, S.period_from_text(price_text) or _period_es(text),
        default_period="month")
    if rent is None:
        return None, reason

    # currency: US$ and RD$ both appear; store DOP
    if _USD_RE.search(price_text) or _USD_RE.search(text[:80]):
        rent = round(rent * rate, 2)
        currency = "USD"
    elif _DOP_RE.search(price_text):
        currency = "DOP"
    else:
        # a bare "$" on this site means DOP far more often than USD, but guessing
        # either way would silently mis-scale by ~62x, so skip and count it
        return None, "ambiguous_currency"

    beds = C.field(card, r"(\d+)\s*(?:habs?\b|habitacion|habitaciones|dorm)")
    rooms = S.rooms_from_bedrooms(beds, text)
    if rooms is None:
        return None, "no_bedrooms"

    size = S.parse_area_sqm(text)
    if size is not None and not (SIZE_MIN <= size <= SIZE_MAX):
        size = None

    href = C.ad_href(card)
    ad_id = C.listing_id(href)
    location = C.field(card, r"(Distrito Nacional|Santo Domingo(?:\s+\w+)?|"
                             r"Santiago(?:\s+de\s+los\s+Caballeros)?|Higu[eü]ey|"
                             r"La Altagracia|Punta Cana|La Romana|Puerto Plata|"
                             r"San Crist[oó]bal|La Vega|San Pedro de Macor[ií]s)") or ""
    desc = " | ".join(p for p in (f"#{ad_id}" if ad_id else "", text) if p)
    return {
        "city": "",                      # filled in by rows_for_city
        "description": desc[:1000],
        "rent": rent,
        "rooms": rooms,
        "size": size,
        "other_cost": 0,
        "_location": location or text[:120],
        "_currency": currency,
    }, None


_ES_PERIOD = {"mes": "month", "mensual": "month", "día": "day",
              "dia": "day", "diario": "day", "año": "year", "ano": "year",
              "anual": "year", "semana": "week", "semanal": "week"}


def _period_es(text):
    """'US$ 850/Mes' -> 'month', '/Día' -> 'day'. None when the card says nothing."""
    m = re.search(r"(?:/|\bpor\s+)\s*(mes|mensual|d[ií]a|diario|a[nñ]o|anual|"
                  r"semana|semanal)\b", str(text or ""), re.I)
    if not m:
        return None
    return _ES_PERIOD.get(m.group(1).lower().replace("í", "i").replace("ñ", "n"))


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

    rate, source = usd_to_dop()
    print(f"{location_ENG}: USD->DOP rate {rate} from {source}")

    fetcher = StealthFetcher(
        profile="do_corotos",            # one profile: it is one national crawl
        proxy_countries=PROXY_COUNTRIES,
        locale="es-DO",
        wait_selector="a[href*='/anuncio/'], footer",
    )
    stats = {}
    try:
        national = NS.national_scan(
            SITE_KEY,
            _page_url,
            lambda url, first: fetcher.get(url, first=first),
            _parse_page_factory(rate, stats),
            delay=DELAY_SECONDS,
            ttl_hours=SCAN_TTL_HOURS,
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
            f"the {CODE} ScrapeTarget row - the site's own wording changed, or "
            f"this city is spelled differently there.")

    fill_sizes(rows, location_ENG)
    out = P.save(NS.strip_location(rows), CODE, location_ENG, context,
                 source="corotos.com.do /sc/inmuebles-en-alquiler/apartamentos")
    del rows
    gc.collect()
    return out


def transform(location_ENG, ti, **context):
    return P.transform(CODE, location_ENG, ti, context, RENT_MIN, RENT_MAX)


def load(location_ENG, ti, **context):
    return P.load(CODE, location_ENG, ti, context, currency=CURRENCY)
