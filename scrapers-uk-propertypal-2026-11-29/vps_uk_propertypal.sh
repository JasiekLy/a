#!/usr/bin/env bash
# vps_uk_propertypal.sh - the Belfast propertypal scraper (code UK_PROPERTYPAL).
#
# One new scraper, with its code embedded in this file - nothing to scp:
#   UK_PROPERTYPAL   propertypal.com   /property-to-rent/belfast
#                    816 Belfast rentals over 68 pages (read 2026-11-29)
#
# It is an ADDITIONAL UK source. The existing UK DAG (rightmove.co.uk,
# packages/uk/uk_ex.py) is NOT touched by any phase here, and no phase writes to
# housing_entry.
#
# Run it from Jan's laptop:
#     ssh ubuntu@51.75.73.232 'bash -s' < vps_uk_propertypal.sh                 # look
#     ssh ubuntu@51.75.73.232 'bash -s -- test'     < vps_uk_propertypal.sh
#     ssh ubuntu@51.75.73.232 'bash -s -- probe'    < vps_uk_propertypal.sh
#     ssh ubuntu@51.75.73.232 'bash -s -- install'  < vps_uk_propertypal.sh
#     ssh ubuntu@51.75.73.232 'bash -s -- dry-test' < vps_uk_propertypal.sh
#     ssh ubuntu@51.75.73.232 'bash -s -- rollback' < vps_uk_propertypal.sh
#
# Default phase is `look`, which changes nothing. `install` is the only phase
# that writes into the dags directory, and it installs the DAG PAUSED.
# Unpausing stays Jan's step in the Airflow UI.
#
# SUGGESTED ORDER:  look -> test -> probe -> install -> dry-test -> unpause
#
# WHY THE PROBE PHASE MATTERS HERE
# propertypal.com sits behind Cloudflare and answers the container that wrote
# this scraper with 403 "Just a moment...". So its robots.txt, its listing count,
# its paging form (/page-2, verified), its price wording ("£1,840 per month") and
# its card fields were all read and are real - but the MARKUP was never seen.
# The parser therefore reads embedded JSON first (__NEXT_DATA__, then JSON-LD,
# matched by record shape) and falls back to a price-anchored card finder that
# uses no class names. `probe` goes out through the stealth browser and the proxy
# pool and prints which of those paths actually parsed the live page. Run it
# before `install`, and do not unpause if it reports 0 rows kept.

set -uo pipefail

PHASE="${1:-look}"
AIRFLOW_HOME_DIR="/home/ubuntu/airflow"
DAGS="$AIRFLOW_HOME_DIR/dags"
PY="$AIRFLOW_HOME_DIR/bin/python"
CODE="UK_PROPERTYPAL"
STAMP="$(date -u +%Y%m%dT%H%M%SZ)"
BACKUP="/home/ubuntu/backups/scrapers-uk-propertypal-$STAMP"
WORK="/tmp/uk-propertypal-$STAMP"

say()  { printf '\n=== %s\n' "$*"; }
note() { printf '    %s\n' "$*"; }

# --------------------------------------------------------------- the payload
# Writes every file this change adds into $WORK, mirroring the dags layout.
# Called by the test, probe and install phases. Touches nothing outside $WORK.
write_files() {
  mkdir -p "$WORK/packages/uk" "$WORK/packages/_helpers" "$WORK/tools" \
           "$WORK/fixtures"
  : > "$WORK/packages/__init__.py"
  : > "$WORK/packages/uk/__init__.py"
  : > "$WORK/packages/_helpers/__init__.py"
  mkdir -p "$(dirname "$WORK/UK_PROPERTYPAL_combined.py")"
  cat > "$WORK/UK_PROPERTYPAL_combined.py" <<'__COMBINED_EOF__'
from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from datetime import datetime
from packages.uk import uk_propertypal_extr as extractor
from packages._helpers.targets import apply_targets

# Locations come from the admin's ScrapeTarget rows, not from the dict in the
# extractor. apply_targets returns "db" when the snapshot was applied and
# "fallback" when it used the hardcoded dict - printed so a run says which.
# A ScrapeTarget value here is the propertypal place slug ("belfast",
# "lisburn", "londonderry") or a whole search URL; a new NI city is a new row
# and no code change.
TARGETS_SOURCE = apply_targets(extractor, "UK_PROPERTYPAL")

locations = extractor.settings.locations
fixed_start_date = datetime(2026, 11, 29)

dag_name = extractor.settings.prefix + ""
dag_name = dag_name.replace(" ", "_")
dag = DAG(
    dag_name,
    default_args={'start_date': fixed_start_date},
    schedule=extractor.settings.interval,
    tags=extractor.settings.tags,
    catchup=False,
    # One city at a time: Belfast alone is ~69 pages at one fetch every
    # DELAY_SECONDS, and propertypal should see one page at a time from us in
    # total rather than per city. It is weekly, so a slow run is fine.
    max_active_tasks=1,
)

for location_ENG in locations:
    location_var = location_ENG.replace(" ", "_")

    extractTask = PythonOperator(
        task_id=f'py_extract_data_{location_var}',
        python_callable=extractor.extract,
        op_kwargs={'location_ENG': location_ENG},
        dag=dag,
        retries=4,
        retry_exponential_backoff=True,
        pool=extractor.settings.extraction_pool,
    )

    transformTask = PythonOperator(
        task_id=f'py_transform_{location_var}',
        python_callable=extractor.transform,
        op_kwargs={'location_ENG': location_ENG},
        dag=dag,
        retries=2,
        pool=extractor.settings.maintenance_pool,
    )

    loadTask = PythonOperator(
        task_id=f'py_load_{location_var}',
        python_callable=extractor.load,
        op_kwargs={'location_ENG': location_ENG},
        dag=dag,
        retries=2,
        pool=extractor.settings.maintenance_pool,
    )

    extractTask >> transformTask >> loadTask
__COMBINED_EOF__
  mkdir -p "$(dirname "$WORK/packages/uk/uk_propertypal_extr.py")"
  cat > "$WORK/packages/uk/uk_propertypal_extr.py" <<'__EXTR_EOF__'
# dags/packages/uk/uk_propertypal_extr.py
"""United Kingdom - propertypal.com rentals. Northern Ireland source.

Written 2026-11-29 ("Add Belfast propertypal scraper" thread). Jan asked for
https://www.propertypal.com/property-to-rent/belfast following the normal
pattern.

Scraper code UK_PROPERTYPAL, so the existing UK DAG (rightmove.co.uk,
packages/uk/uk_ex.py) is untouched. This is an ADDITIONAL source, not a
replacement: rightmove's UK locations_dict carries 23 GB cities and Belfast is
not one of them, so the two do not overlap today. PropertyPal is the Northern
Irish portal, which is the gap it fills.

robots.txt (https://www.propertypal.com/robots.txt, read 2026-11-29)
---------------------------------------------------------------------
The ``User-agent: *`` block disallows, in full::

    /search                      /lightbox/*
    /premium/featured-property/* /wapi/*
    /premium/premier-listing/*   /save-search
    /premium/checkout            /property-print
    /letting-agent-fees          /user/*   /my/*   /cdn-cgi/*
    /letting-agent-fees/*        /map/*    /*/*/map
    /return-on-investment        /*/*/gallery  /*/*/slideshow
    /commercial-terms            /*/*/tour1 /tour2 /video1 /video2
                                 /*/*/enquiry /stamp-duty /share /promote

Nothing covers ``/property-to-rent/<place>`` or its ``/page-N`` URLs, so the
whole paginated search is allowed - unlike fotocasa, which disallows its page
2+. There is **no Crawl-delay line**, so DELAY_SECONDS is this project's own
default of 5s rather than a site-stated one. The file also has an explicit
``User-agent: Claude-User / Disallow:`` block (the site allows Claude's
user-initiated fetcher outright), which is how the facts below were read.
A copy of the file as read is in ``fixtures/robots.txt``; ``robots_ok()`` below
enforces the deny list in code so a bad ScrapeTarget value cannot walk into one.
No rule here is overridden - unlike the Africa and fotocasa scrapers, this one
needs no robots override at all.

Page shape (read 2026-11-29 on the live site, text only)
--------------------------------------------------------
``https://www.propertypal.com/property-to-rent/belfast``
  * says "Page 1 of 68 (816 properties)" and "816 properties found for Property
    To Rent in Belfast". The count moves between fetches - the second read, a
    minute later, said "Page 2 of 69 (817 properties)" - so the page total is
    read as a hint and the crawl stops on the first empty page, never on an
    arithmetic page count.
  * ~12 cards a page.
``.../belfast/page-2``  <- VERIFIED page-2 form. Not ``?page=2``, which errored.
  Its first card differed from page 1's, so it really is page 2.

A card, as the page renders it::

    Marketed by 360 Residential Ltd | PRIME | GOLD | £1,840 per month |
    Flat 1-23 Camden Street, Belfast, BT9 6AT | 4 Bed Apartment | 4  2  1

  * price is "£1,840 per month", sometimes prefixed "Price £995 per month"
  * the bedroom count is in the TYPE LINE ("4 Bed Apartment", "2 Bed 2nd Floor
    Apartment"), not in a labelled field
  * the three bare numbers at the end are bedrooms / bathrooms / receptions,
    with no unit labels at all - which is why they are not parsed: a bare "4 2 1"
    cannot be told from a house number or a postcode fragment with any
    confidence, and the type line gives the same bedroom count with a label
  * **no floor area on any card** on either page read. UK sites often print
    ft2; propertypal's result cards print none, so sizes come from
    ``sizes.fill_sizes`` (Jan approved inferred sizes, 2026-11-11) and
    ``parse_area_sqm`` is still applied in case a card ever carries one.
  * every price on pages 1 and 2 read "per month". No "per week" / "pw" was
    seen, but propertypal does publish weekly lets, so the weekly case is
    handled (x 52/12) rather than assumed away.

Not verified: the markup. This container cannot reach propertypal.com - it sits
behind Cloudflare and answers 403 with a "Just a moment..." challenge to
anything but a real browser - so no CSS class name or id below was ever seen.
Everything is therefore parsed the way the nine-country batch parses: embedded
JSON first (``__NEXT_DATA__``, then JSON-LD, searched by record SHAPE and not by
key path), then a card heuristic that anchors on the price and reads the card's
whole text. The React lesson from 2026-11-29 applies: a price split as
``£<!-- -->1,840`` is matched because ``cards._price_elements`` tests an
element's whole text, never a single text node.

Fetching needs the shared stealth browser (Cloudflare), the same
``StealthFetcher`` the Africa, PK, SAU and ES_FOTOCASA scrapers use.

What is deliberately dropped, and why it matters for the median
--------------------------------------------------------------
``/property-to-rent/belfast`` is not only self-contained flats:

  * **room shares.** Page 1 carried "Single Room" at "£550 per month". A room in
    a shared house is not a dwelling and its rent is not comparable to a flat's,
    so SHARE_RE drops it. Dropping it raises the median; keeping it would have
    mixed two different goods.
  * **per-person student lets.** "£450 per person per month" on a 4-bed is a
    quarter of the real rent. PER_PERSON_RE drops those rather than storing a
    figure four times too low.
  * **commercial space, land, parking and garages**, via COMMERCIAL_RE.
  * **POA / "rent on application"** - no number to store.

Each drop is counted and printed per page, so a run says what it threw away.
"""
import gc
import posixpath
import re
from urllib.parse import urlsplit

from packages._helpers import cards as C
from packages._helpers import pipeline as P
from packages._helpers import structured as S
from packages._helpers.sizes import SIZE_MAX, SIZE_MIN, fill_sizes

CODE = "UK_PROPERTYPAL"
BASE = "https://www.propertypal.com"
SEARCH_PREFIX = "/property-to-rent"

DELAY_SECONDS = 5          # no Crawl-delay in propertypal's robots.txt; project default
MAX_PAGES = 120            # Belfast was 69 pages on 2026-11-29; headroom, meant not to bite
ADS_PER_PAGE = 12          # observed; only used for the "pages look right" log line

# GBP a month. The floor is above a weekly figure that lost its "per week" label
# (a £150/wk room would scale to £650, so the floor cannot catch that - PER_PERSON
# and SHARE do); the ceiling allows the genuine £6-8k Malone Road houses.
RENT_MIN, RENT_MAX = 150, 10_000
CURRENCY = "GBP"

#: ScrapeTarget value is the propertypal place slug, so a new NI city needs a new
#: ScrapeTarget row and no code change: Lisburn -> "lisburn", Derry ->
#: "londonderry", and so on. A full search URL is accepted too (see parse_target).
locations_dict = {
    "Belfast": "belfast",
}

PROXY_COUNTRIES = ["GB", "IE", "NL", "DE"]


class Settings:
    extraction_pool = "disregard_bans"
    maintenance_pool = "maintenance_pool"
    prefix = "UK_PROPERTYPAL"
    interval = "35 4 * * 4"            # weekly, Thursday 04:35 UTC
    tags = ["United Kingdom", "Northern Ireland", "propertypal"]
    locations = locations_dict


settings = Settings()

# ----------------------------------------------------------------- robots.txt
#: The ``User-agent: *`` Disallow list, as read 2026-11-29. Prefix rules.
_ROBOTS_DENY_PREFIX = (
    "/search", "/premium/featured-property/", "/premium/premier-listing/",
    "/premium/checkout", "/letting-agent-fees", "/return-on-investment",
    "/commercial-terms", "/cdn-cgi/", "/user/", "/my/", "/map/",
    "/lightbox/", "/wapi/", "/save-search", "/property-print",
)
#: The ``/*/*/<leaf>`` rules: a two-segment path followed by one of these.
_ROBOTS_DENY_LEAF = (
    "map", "gallery", "slideshow", "tour1", "tour2", "video1", "video2",
    "enquiry", "stamp-duty", "share", "promote",
)


def robots_ok(url):
    """True when propertypal's robots.txt lets ``User-agent: *`` fetch this URL.

    Every rule is a plain prefix or a ``/*/*/<leaf>`` suffix, and none of them
    touches ``/property-to-rent/<place>`` or ``/property-to-rent/<place>/page-N``,
    so a listing crawl is allowed outright. This is checked before every fetch
    anyway, because the place slug comes from a ScrapeTarget row the admin edits.
    """
    parts = urlsplit(str(url or ""))
    if parts.scheme and parts.scheme not in ("http", "https"):
        return False
    if parts.netloc and not parts.netloc.lower().endswith("propertypal.com"):
        return False
    # normalise first: a ScrapeTarget value of "../../search" would otherwise
    # build /property-to-rent/../../search, which no prefix rule below matches
    # but which the SITE resolves to /search - a disallowed path. Caught by
    # test_crawl_refuses_a_disallowed_url_before_fetching_it.
    path = posixpath.normpath(parts.path or "/").lower()
    if parts.path.endswith("/") and not path.endswith("/"):
        path += "/"
    if any(path == bad.rstrip("/") or path.startswith(bad)
           for bad in _ROBOTS_DENY_PREFIX):
        return False
    segments = [s for s in path.split("/") if s]
    if len(segments) == 3 and segments[-1] in _ROBOTS_DENY_LEAF:
        return False
    return True


# ------------------------------------------------------------------ URL shapes
_SEARCH_PATH_RE = re.compile(
    r"^/property-to-rent/([^/\s\"']+)(?:/page-(\d+))?/?$", re.I)


def parse_target(value, default="belfast"):
    """A ScrapeTarget value -> a propertypal place slug.

    Accepts the slug ("belfast"), a path ("/property-to-rent/belfast") or a whole
    search URL. Anything else is refused loudly instead of being turned into a
    wrong page - the admin edits these rows by hand.
    """
    raw = str(value or "").strip()
    if not raw:
        return default
    if raw.startswith(("http://", "https://")):
        parts = urlsplit(raw)
        if parts.netloc and not parts.netloc.lower().endswith("propertypal.com"):
            raise ValueError(f"target {raw!r} is not a propertypal.com URL")
        m = _SEARCH_PATH_RE.match(parts.path or "")
        if not m:
            raise ValueError(f"target {raw!r} is not a propertypal rental search URL")
        return m.group(1).lower()
    if raw.startswith("/"):
        m = _SEARCH_PATH_RE.match(raw)
        if not m:
            raise ValueError(f"target {raw!r} is not a propertypal rental search path")
        return m.group(1).lower()
    if not re.fullmatch(r"[a-z0-9][a-z0-9\-]*", raw, re.I):
        raise ValueError(f"target {raw!r} is not a place slug")
    return raw.lower()


def page_url(slug, page=1):
    """``belfast``, 2 -> ``https://www.propertypal.com/property-to-rent/belfast/page-2``.

    The ``/page-N`` form was verified on 2026-11-29; ``?page=2`` errored.
    """
    path = f"{SEARCH_PREFIX}/{slug}"
    if page and page > 1:
        path = f"{path}/page-{int(page)}"
    return BASE + path


# ------------------------------------------------------------ page level bits
#: "Page 1 of 68 (816 properties)" -> ("68", "816")
_PAGING_RE = re.compile(
    r"page\s+\d[\d,]*\s+of\s+(\d[\d,]*)\s*\(\s*(\d[\d,]*)\s*propert", re.I)
#: "816 properties found for Property To Rent in Belfast"
_FOUND_RE = re.compile(r"(\d[\d,]*)\s*propert(?:y|ies)\s+found", re.I)
_TAG_RE = re.compile(r"<[^>]+>")


def _strip_tags(html):
    return re.sub(r"\s+", " ", _TAG_RE.sub(" ", str(html or ""))).strip()


def page_total(html):
    """(pages, listings) as the page states them, or (None, None).

    Only ever a hint. The count moved by one between two reads a minute apart on
    2026-11-29, so the crawl is ended by the first empty page, not by this.
    """
    text = _strip_tags(html)
    m = _PAGING_RE.search(text)
    if m:
        return (int(m.group(1).replace(",", "")),
                int(m.group(2).replace(",", "")))
    m = _FOUND_RE.search(text)
    if m:
        total = int(m.group(1).replace(",", ""))
        return (max(1, -(-total // ADS_PER_PAGE)), total)
    return None, None


# --------------------------------------------------------------- card patterns
#: "£1,840 per month", "Price £995 per month", "£250 per week", "GBP 1,200 pcm"
PRICE_RE = re.compile(r"(?:£|GBP\s*)\s*\d[\d.,]*", re.I)

#: the type line carries the labelled bedroom count: "4 Bed Apartment",
#: "2 Bed 2nd Floor Apartment", "3 Bedroom Semi-detached House"
BEDS_RE = re.compile(r"(\d+)\s*(?:bed(?:room)?s?)\b", re.I)
STUDIO_RE = re.compile(r"\b(studio|bedsit)\b", re.I)

#: a room in someone else's house: not a dwelling, and its rent is not a flat's.
#: "Single Room" was on page 1 at £550 on 2026-11-29.
SHARE_RE = re.compile(
    r"\b(?:single|double|twin|en[-\s]?suite|shared)\s+room\b"
    r"|\broom\s+(?:to\s+let|to\s+rent|in\s+(?:a\s+)?(?:shared|house))\b"
    r"|\bhouse\s*share\b|\bflat\s*share\b|\bshared\s+(?:house|flat|accommodation)\b"
    r"|\broom\s+only\b", re.I)

#: "£450 per person per month" on a 4-bed is a quarter of the rent
PER_PERSON_RE = re.compile(r"per\s+(?:person|student|room|bed)\b", re.I)

#: not a home we can compare
COMMERCIAL_RE = re.compile(
    r"\b(commercial|office|retail|industrial|warehouse|workshop|shop\s*unit|"
    r"business\s+(?:premises|unit)|licensed\s+premises|car\s*park(?:ing)?\s*space|"
    r"parking\s+space|lock[-\s]?up|garage|storage\s+unit|land|site|"
    r"development\s+opportunity|farm\s*land|allotment)\b", re.I)

#: no number to store
POA_RE = re.compile(
    r"\b(?:poa|p\.o\.a\.?|price\s+on\s+application|rent\s+on\s+application|"
    r"on\s+application)\b", re.I)

FOR_SALE_RE = re.compile(r"\bfor\s+sale\b|\boffers?\s+(?:around|over|in\s+the)\b", re.I)

#: postcode, used as the neighbourhood hint in the description ("BT9 6AT")
POSTCODE_RE = re.compile(r"\b(BT\d{1,2}[A-Z]?)\s*\d[A-Z]{2}\b", re.I)

#: CSS guesses, tried before the heuristic and accepted only if >= 2 of them
#: actually hold a price. NEVER SEEN on the real page - see the module docstring.
CARD_SELECTORS = (
    "li[class*='propbox']",
    "div[class*='propbox']",
    "div[class*='PropertyBox']",
    "article[class*='property']",
    "li[class*='property-result']",
    "div[data-testid*='property-card']",
)


def _period(text):
    """The rent's period token, or None.

    ``structured.period_from_text`` already reads "per month" and "/wk"; this
    adds the British shorthands propertypal and its agents use - "pcm", "pm",
    "pw" - and the bare "monthly"/"weekly" forms.
    """
    low = str(text or "").lower()
    if re.search(r"\bp\.?\s?c\.?\s?m\b|\bper\s+calendar\s+month\b", low):
        return "month"
    token = S.period_from_text(low)
    if token:
        return token
    if re.search(r"\bmonthly\b", low):
        return "month"
    if re.search(r"\bweekly\b", low):
        return "week"
    return None


def parse_card(card_text, href=None, size_text=None):
    """One card's text -> (row, skip_reason). Exactly one of the two is None.

    Split out from the bs4 walk so the tests can drive it with the card strings
    the live page actually printed.
    """
    text = re.sub(r"\s+", " ", str(card_text or "")).strip()
    if not text:
        return None, "empty_card"
    if SHARE_RE.search(text):
        return None, "room_share"
    if PER_PERSON_RE.search(text):
        return None, "per_person"
    if COMMERCIAL_RE.search(text):
        return None, "commercial"
    if FOR_SALE_RE.search(text):
        return None, "for_sale"

    price_text = PRICE_RE.search(text)
    if not price_text:
        return None, "poa" if POA_RE.search(text) else "no_price"
    amount = S.parse_amount(price_text.group(0))
    if amount is None:
        return None, "unparseable_price"

    # the period word sits after the price ("£1,840 per month"), so read the rest
    # of the card from the price onwards rather than the whole string - an agent's
    # name ("Weekly Lettings Ltd") must not decide the period
    period = _period(text[price_text.end():price_text.end() + 60]) or _period(text)
    rent, reason = S.to_monthly(amount, period)
    if rent is None:
        return None, reason

    beds = BEDS_RE.search(text)
    rooms = S.rooms_from_bedrooms(beds.group(1) if beds else None, text)
    if rooms is None:
        return None, "no_bedrooms"

    size = S.parse_area_sqm(size_text if size_text is not None else text)
    if size is not None and not (SIZE_MIN <= size <= SIZE_MAX):
        size = None

    ad_id = C.listing_id(href)
    postcode = POSTCODE_RE.search(text)
    desc = " | ".join(p for p in (
        f"#{ad_id}" if ad_id else "",
        f"{postcode.group(1).upper()}" if postcode else "",
        text,
    ) if p)
    return {
        "description": desc[:1000],
        "rent": rent,
        "rooms": rooms,
        "size": size,
        "other_cost": 0,
    }, None


# ----------------------------------------------------------------- JSON path
#: keys a propertypal listing record would carry in any embedded blob. Matched by
#: shape, so the path to them does not have to be known (and could not be).
_JSON_ANY = ("price", "displayprice", "rent", "priceandtype", "offers")
_JSON_ALL = ()


def _row_from_json(rec):
    """One JSON listing record -> (row, skip_reason)."""
    title = S.get_path(rec, "displayAddress", "address", "name", "title",
                       "shortDescription", default="") or ""
    kind = S.get_path(rec, "propertyType", "type", "typeName", "priceAndType",
                      default="") or ""
    price = S.get_path(rec, "displayPrice", "priceText", "price", "rent",
                       "priceAndType", default="")
    if isinstance(price, dict):
        price = (S.get_path(price, "displayPrice", "text", "amount", "price",
                            "value", default="") or "")
    period = S.get_path(rec, "priceType", "period", "rentPeriod", "frequency",
                        "pricePeriod", default="") or ""
    beds = S.get_path(rec, "numBedrooms", "bedrooms", "beds", "numberOfRooms",
                      default=None)
    area = S.get_path(rec, "floorArea", "size", "area", "floorSize", default=None)
    if isinstance(area, dict):
        area = S.get_path(area, "value", "text", "name", default=None)
    url = S.get_path(rec, "url", "link", "href", "propertyUrl", default=None)

    text = " | ".join(str(p) for p in (title, kind, price, period) if p not in (None, ""))
    row, reason = parse_card(
        text if PRICE_RE.search(text) else f"{text} | £{S.parse_amount(price) or ''}",
        href=url,
        size_text=str(area) if area not in (None, "") else None,
    )
    if row is None and reason == "no_bedrooms" and beds not in (None, ""):
        row, reason = parse_card(f"{text} | {int(float(beds))} bed",
                                 href=url,
                                 size_text=str(area) if area not in (None, "") else None)
    return row, reason


def parse_page_json(html):
    """Rows from the page's embedded JSON, or None when there is none to read.

    ``__NEXT_DATA__`` first, then JSON-LD. Returns None - not [] - when no blob
    was found at all, so the caller can tell "no JSON here" from "JSON with
    nothing usable in it" and fall through to the markup.
    """
    blobs = []
    nxt = S.next_data(html)
    if nxt is not None:
        blobs.append(("__NEXT_DATA__", nxt))
    ld = S.json_ld(html)
    if ld:
        blobs.append(("ld+json", ld))
    if not blobs:
        return None

    for how, blob in blobs:
        records = S.find_records(blob, _JSON_ANY, _JSON_ALL, min_items=2)
        if not records:
            continue
        rows, skipped = [], {}
        for rec in records:
            row, reason = _row_from_json(rec)
            if row:
                rows.append(row)
            else:
                skipped[reason] = skipped.get(reason, 0) + 1
        if rows:
            return rows, len(records), skipped, how
    return None


def parse_page_markup(html):
    """Rows from the card markup: CSS guesses first, else the price heuristic."""
    from bs4 import BeautifulSoup

    soup = BeautifulSoup(html, "html.parser")
    found, how = C.select_cards(soup, CARD_SELECTORS, price_re=PRICE_RE)
    rows, skipped = [], {}
    for card in found:
        row, reason = parse_card(C.describe(card, limit=600),
                                 href=C.ad_href(card))
        if row:
            rows.append(row)
        else:
            skipped[reason] = skipped.get(reason, 0) + 1
    return rows, len(found), skipped, f"cards:{how}"


def parse_page(html):
    """(rows, seen, skipped, how). JSON first, markup second."""
    via_json = parse_page_json(html)
    if via_json is not None:
        return via_json
    return parse_page_markup(html)


def _dedupe(rows, seen_keys):
    """Keep rows whose ``#<id>`` (or whole description) has not been seen.

    propertypal re-serves a promoted "PRIME | GOLD" listing on several pages, and
    the live total moved between fetches, so the same ad can appear twice in one
    crawl. The croatia/oglasnik lesson: dedupe per ad, not per text.
    """
    out = []
    for row in rows:
        desc = row.get("description") or ""
        m = re.match(r"#([^\s|]+)", desc)
        key = m.group(1) if m else desc[:200]
        if key in seen_keys:
            continue
        seen_keys.add(key)
        out.append(row)
    return out


def crawl(slug, fetch, delay_sleep=None, max_pages=MAX_PAGES):
    """Walk ``/property-to-rent/<slug>`` page by page. Returns (rows, stats).

    ``fetch(url, first)`` returns HTML or None. Ends on the first page that
    yields no cards - the page total is only a log line, because propertypal's
    own count moved between two reads on 2026-11-29.
    """
    import random
    import time

    sleep = delay_sleep or (lambda: time.sleep(random.uniform(
        DELAY_SECONDS, DELAY_SECONDS * 1.6)))
    rows, seen_keys = [], set()
    stats = {"pages": 0, "seen": 0, "skipped": {}, "how": "", "blocked": 0,
             "stated_pages": None, "stated_listings": None, "capped": False}

    for page in range(1, max_pages + 1):
        url = page_url(slug, page)
        if not robots_ok(url):
            raise RuntimeError(f"{url} is disallowed by propertypal's robots.txt")
        if page > 1:
            sleep()
        html = fetch(url, page == 1)
        if not html:
            stats["blocked"] += 1
            if page == 1:
                raise RuntimeError(
                    f"page 1 blocked for {slug} ({url}). propertypal sits behind "
                    f"Cloudflare; check the stealth session and the proxy pool.")
            print(f"  page {page}: blocked or empty response; stopping")
            break

        if page == 1:
            pages, listings = page_total(html)
            stats["stated_pages"], stats["stated_listings"] = pages, listings
            print(f"{slug}: the page states {listings} listings over {pages} pages")

        page_rows, seen, skipped, how = parse_page(html)
        stats["pages"] += 1
        stats["seen"] += seen
        stats["how"] = how
        for reason, count in skipped.items():
            stats["skipped"][reason] = stats["skipped"].get(reason, 0) + count

        if not seen:
            if page == 1:
                raise RuntimeError(
                    f"{slug}: 0 cards on page 1 via {how}. Either propertypal "
                    f"changed or an anti-bot page was served - check the HTML "
                    f"before touching the selectors.")
            print(f"  page {page}: no cards; end of the search")
            break

        fresh = _dedupe(page_rows, seen_keys)
        rows.extend(fresh)
        print(f"  page {page}: {seen} cards, {len(page_rows)} parsed, "
              f"{len(fresh)} new (total {len(rows)}) via {how}")
    else:
        stats["capped"] = True
        print(f"{slug}: stopped at MAX_PAGES={max_pages}; the search may hold more")

    return rows, stats


# ------------------------------------------------------------- airflow tasks
def extract(location_ENG, ti, **context):
    from packages._helpers.stealth import StealthFetcher

    slug = parse_target(locations_dict.get(location_ENG), default="belfast")
    print(f"{location_ENG}: propertypal slug {slug!r} -> {page_url(slug)}")

    fetcher = StealthFetcher(
        profile=f"uk_propertypal_{slug}",
        proxy_countries=PROXY_COUNTRIES,
        locale="en-GB",
        wait_selector="a[href*='/property-to-rent'], footer",
    )
    try:
        rows, stats = crawl(slug, lambda url, first: fetcher.get(url, first=first))
    finally:
        fetcher.close()

    print(f"{location_ENG}: {len(rows)} rows from {stats['pages']} pages "
          f"({stats['seen']} cards seen) via {stats['how']}")
    if stats["skipped"]:
        print(f"{location_ENG}: skipped " + ", ".join(
            f"{v} {k}" for k, v in sorted(stats["skipped"].items())))

    for row in rows:
        row["city"] = location_ENG.upper()
    fill_sizes(rows, location_ENG)

    out = P.save(rows, CODE, location_ENG, context,
                 source=f"propertypal.com {SEARCH_PREFIX}/{slug}")
    del rows
    gc.collect()
    return out


def transform(location_ENG, ti, **context):
    return P.transform(CODE, location_ENG, ti, context, RENT_MIN, RENT_MAX)


def load(location_ENG, ti, **context):
    return P.load(CODE, location_ENG, ti, context, currency=CURRENCY)
__EXTR_EOF__
  mkdir -p "$(dirname "$WORK/tools/uk_propertypal_drytest.py")"
  cat > "$WORK/tools/uk_propertypal_drytest.py" <<'__DRYTEST_EOF__'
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
__DRYTEST_EOF__
  mkdir -p "$(dirname "$WORK/test_uk_propertypal_extr.py")"
  cat > "$WORK/test_uk_propertypal_extr.py" <<'__TESTS_EOF__'
"""Offline tests for the propertypal (UK_PROPERTYPAL) scraper.

No network, no Airflow, no bs4 fixtures scraped from the real site - the
container that wrote this scraper cannot reach propertypal.com (Cloudflare 403),
so the HTML fixtures here are HAND-BUILT around the card text the live page
really printed on 2026-11-29, read through a fetcher the site's robots.txt
allows by name. The verbatim strings are:

    "£1,840 per month"        "Flat 1-23 Camden Street, Belfast, BT9 6AT"
    "4 Bed Apartment"         "Price £995 per month"
    "2 Bed 2nd Floor Apartment"   "Single Room"   "£550 per month"
    "Page 1 of 68 (816 properties)"
    "816 properties found for Property To Rent in Belfast"

What that means for these tests: they prove the parsing RULES, the robots gate,
the URL shapes and the crawl loop. They cannot prove the class names in
CARD_SELECTORS, which is why the parser does not depend on them - the heuristic
path is exercised here on markup that carries no propertypal class at all.

Run: python -m pytest test_uk_propertypal_extr.py -q
"""
import os
import sys

import pytest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from packages.uk import uk_propertypal_extr as E  # noqa: E402


# --------------------------------------------------------------------- robots
@pytest.mark.parametrize("url", [
    "https://www.propertypal.com/property-to-rent/belfast",
    "https://www.propertypal.com/property-to-rent/belfast/page-2",
    "https://www.propertypal.com/property-to-rent/belfast/page-69",
    "https://www.propertypal.com/property-to-rent/lisburn",
    "/property-to-rent/belfast",
])
def test_robots_allows_the_rental_search_and_its_pages(url):
    assert E.robots_ok(url)


@pytest.mark.parametrize("url", [
    "https://www.propertypal.com/search",
    "https://www.propertypal.com/search?q=belfast",
    "https://www.propertypal.com/map/belfast",
    "https://www.propertypal.com/save-search",
    "https://www.propertypal.com/property-print",
    "https://www.propertypal.com/user/123",
    "https://www.propertypal.com/my/saved",
    "https://www.propertypal.com/wapi/listings",
    "https://www.propertypal.com/lightbox/4",
    "https://www.propertypal.com/cdn-cgi/trace",
    "https://www.propertypal.com/letting-agent-fees",
    "https://www.propertypal.com/letting-agent-fees/belfast",
    "https://www.propertypal.com/premium/checkout",
    "https://www.propertypal.com/return-on-investment",
    "https://www.propertypal.com/commercial-terms",
])
def test_robots_refuses_the_disallowed_paths(url):
    assert not E.robots_ok(url)


@pytest.mark.parametrize("leaf", [
    "map", "gallery", "slideshow", "tour1", "tour2", "video1", "video2",
    "enquiry", "stamp-duty", "share", "promote",
])
def test_robots_refuses_the_two_segment_leaf_rules(leaf):
    """``Disallow: /*/*/gallery`` and friends: a listing's media sub-pages."""
    assert not E.robots_ok(
        f"https://www.propertypal.com/flat-1-23-camden-street-belfast/848269/{leaf}")
    # the listing itself is allowed - only the leaf is not
    assert E.robots_ok(
        "https://www.propertypal.com/flat-1-23-camden-street-belfast/848269")


def test_robots_refuses_another_host():
    assert not E.robots_ok("https://www.rightmove.co.uk/property-to-rent/belfast")


def test_the_deny_list_matches_the_robots_fixture():
    """Every ``User-agent: *`` Disallow line in the fixture is enforced in code.

    The fixture is propertypal.com/robots.txt as read on 2026-11-29. If the file
    is ever re-fetched and a new rule appears, this test is what fails.
    """
    path = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                        "fixtures", "robots.txt")
    with open(path, encoding="utf-8") as f:
        lines = f.read().splitlines()

    rules, in_star = [], False
    for line in lines:
        low = line.strip().lower()
        if low.startswith("user-agent:"):
            in_star = low.split(":", 1)[1].strip() == "*"
            continue
        if in_star and low.startswith("disallow:"):
            value = line.split(":", 1)[1].strip()
            if value:
                rules.append(value)
    assert rules, "the fixture has no User-agent: * Disallow lines"

    for rule in rules:
        if rule.startswith("/*/*/"):
            probe = ("https://www.propertypal.com/a-street-belfast/848269/"
                     + rule[len("/*/*/"):].rstrip("*"))
        else:
            probe = "https://www.propertypal.com" + rule.replace("*", "x")
        assert not E.robots_ok(probe), f"robots rule {rule!r} is not enforced"


# ------------------------------------------------------------------ URL shapes
def test_page_url_uses_the_verified_page_n_form():
    assert E.page_url("belfast") == \
        "https://www.propertypal.com/property-to-rent/belfast"
    assert E.page_url("belfast", 1) == \
        "https://www.propertypal.com/property-to-rent/belfast"
    assert E.page_url("belfast", 2) == \
        "https://www.propertypal.com/property-to-rent/belfast/page-2"
    assert E.page_url("londonderry", 12) == \
        "https://www.propertypal.com/property-to-rent/londonderry/page-12"
    # ?page=2 is the form that errored on 2026-11-29 - it must not come back
    assert "?" not in E.page_url("belfast", 2)


@pytest.mark.parametrize("value,expected", [
    ("belfast", "belfast"),
    ("Belfast", "belfast"),
    ("  lisburn  ", "lisburn"),
    ("/property-to-rent/belfast", "belfast"),
    ("https://www.propertypal.com/property-to-rent/belfast", "belfast"),
    ("https://www.propertypal.com/property-to-rent/belfast/page-3", "belfast"),
    ("", "belfast"),
    (None, "belfast"),
])
def test_parse_target_accepts_a_slug_a_path_or_a_url(value, expected):
    assert E.parse_target(value) == expected


@pytest.mark.parametrize("value", [
    "https://www.rightmove.co.uk/property-to-rent/belfast",
    "https://www.propertypal.com/property-for-sale/belfast",
    "https://www.propertypal.com/search?q=belfast",
    "/map/belfast",
    "belfast, lisburn",          # a list is not supported: one row, one city
])
def test_parse_target_refuses_anything_else_loudly(value):
    with pytest.raises(ValueError):
        E.parse_target(value)


# -------------------------------------------------------------- page counters
def test_page_total_reads_the_stated_paging_line():
    html = "<div>Page 1 of 68 (816 properties)</div>"
    assert E.page_total(html) == (68, 816)


def test_page_total_falls_back_to_the_found_line():
    html = "<h1>816 properties found for Property To Rent in Belfast</h1>"
    pages, listings = E.page_total(html)
    assert listings == 816
    assert pages == 68          # ceil(816/12), and the site said 68


def test_page_total_is_none_when_the_page_says_nothing():
    assert E.page_total("<div>Belfast</div>") == (None, None)


# ------------------------------------------------------------- card parsing
def test_parses_the_first_real_card_of_page_one():
    text = ("Marketed by 360 Residential Ltd PRIME | GOLD £1,840 per month "
            "Flat 1-23 Camden Street, Belfast, BT9 6AT 4 Bed Apartment")
    row, reason = E.parse_card(
        text, href="/flat-1-23-camden-street-belfast/848269")
    assert reason is None
    assert row["rent"] == 1840
    assert row["rooms"] == 5            # 4 bed + 1, the fleet convention
    assert row["size"] is None          # no floor area on a propertypal card
    assert row["other_cost"] == 0
    assert row["description"].startswith("#848269 | BT9 |")


def test_parses_the_price_prefixed_form_seen_on_page_two():
    text = ("Price £995 per month Unit 3, 1B Ravenscroft Avenue, Belfast, "
            "BT5 5BA 2 Bed 2nd Floor Apartment")
    row, reason = E.parse_card(text, href="/unit-3-1b-ravenscroft-avenue/901234")
    assert reason is None
    assert row["rent"] == 995
    assert row["rooms"] == 3


def test_converts_a_weekly_rent_to_a_month():
    """No weekly let was on pages 1-2, but propertypal publishes them."""
    row, reason = E.parse_card(
        "£250 per week 14 Agincourt Avenue, Belfast, BT7 1RL 1 Bed Apartment",
        href="/14-agincourt-avenue/5551")
    assert reason is None
    assert row["rent"] == round(250 * 52 / 12, 2)      # 1083.33, not 1000
    assert row["rooms"] == 2


@pytest.mark.parametrize("price_text", ["£1,200 pcm", "£1,200 PCM",
                                        "£1,200 per calendar month",
                                        "£1,200 pm", "£1,200 monthly"])
def test_reads_the_british_monthly_shorthands(price_text):
    row, reason = E.parse_card(f"{price_text} 5 Malone Road, Belfast, BT9 6RU "
                               "2 Bed Apartment", href="/malone/7001")
    assert reason is None
    assert row["rent"] == 1200


def test_an_agents_name_does_not_decide_the_period():
    """"Weekly Lettings Ltd" must not turn a monthly rent into a weekly one."""
    row, reason = E.parse_card(
        "Marketed by Weekly Lettings Ltd £900 per month 3 Ormeau Road, Belfast, "
        "BT7 1SH 1 Bed Apartment", href="/ormeau/7002")
    assert reason is None
    assert row["rent"] == 900


def test_a_studio_is_one_room():
    row, reason = E.parse_card(
        "£700 per month 2 Donegall Square, Belfast, BT1 5GB Studio Apartment",
        href="/donegall/7003")
    assert reason is None
    assert row["rooms"] == 1


def test_reads_a_floor_area_if_a_card_ever_carries_one():
    """Cards showed none on 2026-11-29; ft2 is converted if that changes."""
    row, reason = E.parse_card(
        "£1,100 per month 9 Stranmillis Road, Belfast, BT9 5AF 2 Bed Apartment "
        "861 sq ft", href="/stranmillis/7004")
    assert reason is None
    assert row["size"] == round(861 * 0.092903, 1)     # 80.0 m2
    assert 15 <= row["size"] <= 800


# ------------------------------------------------------------ what gets dropped
def test_drops_the_single_room_share_seen_on_page_one():
    """Verbatim from the live page: "Single Room", "Price £550 per month"."""
    row, reason = E.parse_card(
        "Marketed by Property Snap PRIME | GOLD Price £550 per month "
        "2 Lisburn Avenue, Belfast, BT9 7FX Single Room",
        href="/2-lisburn-avenue/7005")
    assert row is None
    assert reason == "room_share"


@pytest.mark.parametrize("phrase", [
    "Single Room", "Double Room", "En-suite Room", "Twin Room",
    "Room to Let", "Room to Rent", "House Share", "Flat Share",
    "Shared House", "Room in a shared house",
])
def test_drops_every_room_share_wording(phrase):
    row, reason = E.parse_card(
        f"£500 per month 1 University Street, Belfast, BT7 1FY {phrase}",
        href="/university/7006")
    assert row is None and reason == "room_share"


def test_drops_a_per_person_student_let():
    """£450 per person on a 4-bed is a quarter of the rent, not the rent."""
    row, reason = E.parse_card(
        "£450 per person per month 100 Elmwood Avenue, Belfast, BT9 6AY "
        "4 Bed Apartment", href="/elmwood/7007")
    assert row is None
    assert reason == "per_person"


@pytest.mark.parametrize("kind", [
    "Office", "Retail Unit", "Commercial Premises", "Industrial Unit",
    "Warehouse", "Car Parking Space", "Parking Space", "Lock-up", "Garage",
    "Storage Unit", "Development Opportunity", "Site",
])
def test_drops_commercial_space_land_and_parking(kind):
    row, reason = E.parse_card(
        f"£1,000 per month 1 Great Victoria Street, Belfast, BT2 7BA {kind}",
        href="/gvs/7008")
    assert row is None and reason == "commercial"


def test_drops_a_listing_with_no_number_to_store():
    row, reason = E.parse_card(
        "Price on Application 1 Chichester Street, Belfast, BT1 4JE "
        "3 Bed Apartment", href="/chichester/7009")
    assert row is None and reason == "poa"


def test_drops_a_card_with_no_bedroom_count_rather_than_guessing_one():
    """The EG/BG bug: an unlabelled card must not become rooms=1."""
    row, reason = E.parse_card(
        "£1,000 per month 7 Botanic Avenue, Belfast, BT7 1JG Apartment",
        href="/botanic/7010")
    assert row is None and reason == "no_bedrooms"


def test_drops_a_card_whose_price_has_no_period():
    row, reason = E.parse_card(
        "£1,000 7 Botanic Avenue, Belfast, BT7 1JG 2 Bed Apartment",
        href="/botanic/7011")
    assert row is None and reason == "unknown_period"


def test_drops_a_nightly_short_let_instead_of_scaling_it():
    """The old AZ bug: a daily rate times 30 is not a rent."""
    row, reason = E.parse_card(
        "£95 per night 1 Victoria Street, Belfast, BT1 3GG 2 Bed Apartment",
        href="/victoria/7012")
    assert row is None and reason == "short_let"


def test_drops_a_sale_listing_that_wandered_in():
    row, reason = E.parse_card(
        "Offers around £185,000 12 Cregagh Road, Belfast, BT6 8PX "
        "3 Bed Semi-detached House", href="/cregagh/7013")
    assert row is None and reason == "for_sale"


# ------------------------------------------------------------- the whole page
PAGE1_CARDS = [
    ("Marketed by 360 Residential Ltd PRIME | GOLD £1,840 per month "
     "Flat 1-23 Camden Street, Belfast, BT9 6AT 4 Bed Apartment",
     "/flat-1-23-camden-street-belfast/848269"),
    ("Marketed by Piney £1,680 per month 193 Dunluce Avenue, Lisburn Road, "
     "Belfast, BT9 7AX 4 Bed Mid-terrace House", "/193-dunluce-avenue/848270"),
    ("Marketed by Re Lettings £930 per month 27A Eastleigh Dale, Belfast, "
     "BT4 3DT 1 Bed Apartment", "/27a-eastleigh-dale/848271"),
    ("Marketed by Property Snap PRIME | GOLD Price £550 per month "
     "2 Lisburn Avenue, Belfast, BT9 7FX Single Room", "/2-lisburn-avenue/848272"),
    ("Marketed by R Stanley Laird & Son £1,850 per month Unit 2, 23 Rugby "
     "Avenue, Belfast, BT7 1RD 5 Bed Apartment", "/unit-2-23-rugby-avenue/848273"),
    ("Marketed by R Stanley Laird & Son £1,600 per month Unit 8, 58-60 Cromwell "
     "Road, Belfast, BT7 1JY 4 Bed Apartment", "/unit-8-58-60-cromwell-road/848274"),
]


def _html_page(cards, paging="Page 1 of 68 (816 properties)"):
    """A results page in markup that carries NO propertypal class name.

    Deliberately so: it forces ``cards.select_cards`` past every CSS guess and
    onto the price heuristic, which is the path that has to work, because the
    real class names could not be read.
    """
    blocks = "".join(
        f'<li><div><a href="{href}">photo</a>'
        f'<a href="{href}"><span>{text}</span></a></div></li>'
        for text, href in cards)
    return (f"<html><body><p>{paging}</p><ul class='results'>{blocks}</ul>"
            f"<nav><a href='/property-to-rent/belfast/page-2'>2</a></nav>"
            f"</body></html>")


def test_parses_a_whole_page_through_the_heuristic():
    rows, seen, skipped, how = E.parse_page(_html_page(PAGE1_CARDS))
    assert how == "cards:heuristic"
    assert seen == 6
    assert len(rows) == 5                   # the Single Room is dropped
    assert skipped == {"room_share": 1}
    assert [r["rent"] for r in rows] == [1840, 1680, 930, 1850, 1600]
    assert [r["rooms"] for r in rows] == [5, 5, 2, 6, 5]
    assert all(r["description"].startswith("#8482") for r in rows)


def test_a_react_split_price_is_still_found():
    """``£<!-- -->1,840``: the 9-country lesson of 2026-11-29."""
    html = ("<html><body><li><div><a href='/camden/848269'>photo</a>"
            "<a href='/camden/848269'><span><span>£</span>"
            "<span>1,840</span><span> per month</span>"
            "<span> Flat 1-23 Camden Street, Belfast, BT9 6AT 4 Bed Apartment"
            "</span></span></a></div></li></body></html>")
    rows, seen, _, how = E.parse_page(html)
    assert seen == 1 and how == "cards:heuristic"
    assert rows[0]["rent"] == 1840


def test_a_css_selector_is_used_when_one_actually_matches():
    """If propertypal's real class is one of the guesses, that path is taken."""
    blocks = "".join(
        f'<li class="propbox propbox--standard"><a href="{href}">{text}</a></li>'
        for text, href in PAGE1_CARDS[:3])
    rows, seen, _, how = E.parse_page(f"<html><body><ul>{blocks}</ul></body></html>")
    assert how == "cards:li[class*='propbox']"
    assert seen == 3 and len(rows) == 3


# ----------------------------------------------------------------- JSON paths
def test_reads_ld_json_in_preference_to_the_markup():
    ld = """<script type="application/ld+json">
    {"@context":"https://schema.org","@graph":[
      {"@type":"Residence","name":"Flat 1-23 Camden Street, Belfast, BT9 6AT",
       "propertyType":"4 Bed Apartment","price":"£1,840 per month",
       "url":"/flat-1-23-camden-street-belfast/848269"},
      {"@type":"Residence","name":"27A Eastleigh Dale, Belfast, BT4 3DT",
       "propertyType":"1 Bed Apartment","price":"£930 per month",
       "url":"/27a-eastleigh-dale/848271"}]}
    </script>"""
    rows, seen, skipped, how = E.parse_page(_html_page(PAGE1_CARDS) + ld)
    assert how == "ld+json"
    assert seen == 2
    assert [r["rent"] for r in rows] == [1840, 930]
    assert [r["rooms"] for r in rows] == [5, 2]


def test_reads_next_data_when_the_page_ships_one():
    nxt = """<script id="__NEXT_DATA__" type="application/json">
    {"props":{"pageProps":{"searchResult":{"properties":[
      {"displayAddress":"Flat 1-23 Camden Street, Belfast, BT9 6AT",
       "displayPrice":"\\u00a31,840 per month","propertyType":"Apartment",
       "numBedrooms":4,"url":"/flat-1-23-camden-street-belfast/848269"},
      {"displayAddress":"27A Eastleigh Dale, Belfast, BT4 3DT",
       "displayPrice":"\\u00a3930 per month","propertyType":"Apartment",
       "numBedrooms":1,"url":"/27a-eastleigh-dale/848271"},
      {"displayAddress":"2 Lisburn Avenue, Belfast, BT9 7FX",
       "displayPrice":"\\u00a3550 per month","propertyType":"Single Room",
       "numBedrooms":1,"url":"/2-lisburn-avenue/848272"}]}}}}
    </script>"""
    rows, seen, skipped, how = E.parse_page(nxt)
    assert how == "__NEXT_DATA__"
    assert seen == 3
    assert [r["rent"] for r in rows] == [1840, 930]
    assert skipped == {"room_share": 1}
    assert [r["rooms"] for r in rows] == [5, 2]


def test_json_with_a_floor_area_keeps_the_real_size():
    nxt = """<script id="__NEXT_DATA__" type="application/json">
    {"d":{"hits":[
      {"displayAddress":"9 Stranmillis Road, Belfast","displayPrice":"\\u00a31,100 per month",
       "numBedrooms":2,"floorArea":{"value":"861 sq ft"},"url":"/a/1"},
      {"displayAddress":"11 Stranmillis Road, Belfast","displayPrice":"\\u00a31,200 per month",
       "numBedrooms":2,"floorArea":{"value":"915 sq ft"},"url":"/a/2"}]}}
    </script>"""
    rows, _, _, how = E.parse_page(nxt)
    assert how == "__NEXT_DATA__"
    assert rows[0]["size"] == round(861 * 0.092903, 1)
    assert rows[1]["size"] == round(915 * 0.092903, 1)


def test_unusable_json_falls_through_to_the_markup():
    """A blob with no listing records must not shadow the cards."""
    junk = ('<script id="__NEXT_DATA__" type="application/json">'
            '{"props":{"pageProps":{"abTests":{"a":1}}}}</script>')
    rows, seen, _, how = E.parse_page(junk + _html_page(PAGE1_CARDS))
    assert how == "cards:heuristic"
    assert len(rows) == 5


# -------------------------------------------------------------- the crawl loop
def _fetcher(pages):
    """pages: {page_number: html}. Records the URLs asked for."""
    calls = []

    def fetch(url, first):
        calls.append(url)
        page = 1
        if "/page-" in url:
            page = int(url.rsplit("/page-", 1)[1])
        return pages.get(page)

    return fetch, calls


def test_crawl_walks_pages_until_one_comes_back_empty():
    page2 = [("Price £995 per month Unit 3, 1B Ravenscroft Avenue, Belfast, "
              "BT5 5BA 2 Bed 2nd Floor Apartment", "/ravenscroft/901234")]
    fetch, calls = _fetcher({
        1: _html_page(PAGE1_CARDS),
        2: _html_page(page2, paging="Page 2 of 69 (817 properties)"),
        3: "<html><body><p>Page 3 of 69</p></body></html>",
    })
    rows, stats = E.crawl("belfast", fetch, delay_sleep=lambda: None)
    assert calls == [
        "https://www.propertypal.com/property-to-rent/belfast",
        "https://www.propertypal.com/property-to-rent/belfast/page-2",
        "https://www.propertypal.com/property-to-rent/belfast/page-3",
    ]
    assert stats["pages"] == 3
    assert stats["stated_pages"] == 68 and stats["stated_listings"] == 816
    assert stats["skipped"] == {"room_share": 1}
    assert len(rows) == 6                     # 5 from page 1, 1 from page 2
    assert not stats["capped"]


def test_crawl_stops_when_a_later_page_is_blocked_and_keeps_what_it_has():
    fetch, calls = _fetcher({1: _html_page(PAGE1_CARDS), 2: None})
    rows, stats = E.crawl("belfast", fetch, delay_sleep=lambda: None)
    assert len(rows) == 5
    assert stats["blocked"] == 1
    assert stats["pages"] == 1


def test_crawl_fails_loudly_when_page_one_is_blocked():
    """A green DAG with zero rows is the failure this project keeps hitting."""
    fetch, _ = _fetcher({})
    with pytest.raises(RuntimeError, match="page 1 blocked"):
        E.crawl("belfast", fetch, delay_sleep=lambda: None)


def test_crawl_fails_loudly_when_page_one_has_no_cards():
    fetch, _ = _fetcher({1: "<html><body><p>Page 1 of 68 (816 properties)</p>"
                            "</body></html>"})
    with pytest.raises(RuntimeError, match="0 cards on page 1"):
        E.crawl("belfast", fetch, delay_sleep=lambda: None)


def test_crawl_deduplicates_a_promoted_listing_repeated_across_pages():
    """A "PRIME | GOLD" ad is re-served on later pages; store it once."""
    repeat = [PAGE1_CARDS[0]]
    fetch, _ = _fetcher({
        1: _html_page(PAGE1_CARDS),
        2: _html_page(repeat, paging="Page 2 of 68 (816 properties)"),
        3: "<html><body></body></html>",
    })
    rows, _ = E.crawl("belfast", fetch, delay_sleep=lambda: None)
    assert len(rows) == 5
    assert sum(1 for r in rows if r["description"].startswith("#848269")) == 1


def test_crawl_marks_itself_capped_at_max_pages():
    fetch, calls = _fetcher({n: _html_page(
        [(f"£{1000 + n} per month {n} Test Street, Belfast, BT1 1AA "
          "2 Bed Apartment", f"/test-street/{900000 + n}")])
        for n in range(1, 10)})
    rows, stats = E.crawl("belfast", fetch, delay_sleep=lambda: None, max_pages=3)
    assert stats["capped"]
    assert stats["pages"] == 3 and len(calls) == 3
    assert len(rows) == 3


def test_crawl_refuses_a_disallowed_url_before_fetching_it():
    calls = []

    def fetch(url, first):
        calls.append(url)
        return _html_page(PAGE1_CARDS)

    with pytest.raises(RuntimeError, match="robots.txt"):
        E.crawl("../../search", fetch, delay_sleep=lambda: None)
    assert calls == []


# --------------------------------------------------------------- size filling
def test_sizes_are_inferred_because_the_cards_carry_none():
    from packages._helpers.sizes import fill_sizes, get_size

    rows, _ = E.crawl(
        "belfast",
        _fetcher({1: _html_page(PAGE1_CARDS), 2: "<html></html>"})[0],
        delay_sleep=lambda: None)
    assert all(r["size"] is None for r in rows)
    n_real, n_median, n_table = fill_sizes(rows, "Belfast")
    assert (n_real, n_median) == (0, 0)
    assert n_table == len(rows)
    assert all(r["size"] == get_size(r["rooms"]) for r in rows)


def test_settings_match_the_dag_and_the_pipeline():
    assert E.CODE == "UK_PROPERTYPAL" == E.settings.prefix
    assert E.CURRENCY == "GBP"
    assert E.RENT_MIN < 500 < E.RENT_MAX
    assert "Belfast" in E.locations_dict
    assert E.locations_dict["Belfast"] == "belfast"
    assert E.settings.locations is E.locations_dict   # apply_targets needs the dict
__TESTS_EOF__
  mkdir -p "$(dirname "$WORK/fixtures/robots.txt")"
  cat > "$WORK/fixtures/robots.txt" <<'__ROBOTS_EOF__'
User-agent: *
Disallow: /search
Disallow: /premium/featured-property/*
Disallow: /premium/premier-listing/*
Disallow: /premium/checkout
Disallow: /letting-agent-fees
Disallow: /letting-agent-fees/*
Disallow: /return-on-investment
Disallow: /commercial-terms
Disallow: /cdn-cgi/*
Disallow: /user/*
Disallow: /my/*
Disallow: /map/*
Disallow: /*/*/map
Disallow: /*/*/gallery
Disallow: /*/*/slideshow
Disallow: /*/*/tour1
Disallow: /*/*/tour2
Disallow: /*/*/video1
Disallow: /*/*/video2
Disallow: /*/*/enquiry
Disallow: /*/*/stamp-duty
Disallow: /*/*/share
Disallow: /*/*/promote
Disallow: /lightbox/*
Disallow: /wapi/*
Disallow: /save-search
Disallow: /property-print

Sitemap: https://www.propertypal.com/sitemap.xml

User-agent: Claude-User
Disallow:

User-agent: ChatGPT-User
Disallow:

User-agent: Mediapartners-Google*
Disallow:

User-agent: AmazonAdBot
Disallow:

User-agent: GurujiBot
Disallow: /

User-agent: Sogou web spider
Disallow: /

User-agent: Sogou pic spider
Disallow: /

User-agent: Sogou
Disallow: /

User-agent: Sosospider
Disallow: /

User-agent: Baiduspider
Disallow: /

User-agent: OOZBOT
Disallow: /

User-agent: Tagoobot
Disallow: /

User-agent: 80legs
Disallow: /

User-agent: Jyxobot
Disallow: /
__ROBOTS_EOF__
}

# The shared helpers this scraper imports. cards.py, structured.py and
# pipeline.py arrived with the nine-country batch EARLIER THE SAME DAY, so they
# may or may not be installed yet; sizes.py, stealth.py, targets.py and proxy.py
# are older and must already be there. For each of the three: if the dags tree
# has it, that copy is used (never overwritten); if not, the copy embedded here
# is written. The four older ones are copied out of the dags tree so that $WORK
# is a complete importable package - "packages" resolves to ONE directory, so a
# half-populated $WORK cannot fall back to $DAGS for the rest.
sync_helpers() {
  local missing=0
  for f in sizes targets stealth proxy; do
    if [ -f "$DAGS/packages/_helpers/$f.py" ]; then
      cp "$DAGS/packages/_helpers/$f.py" "$WORK/packages/_helpers/"
    else
      note "MISSING $DAGS/packages/_helpers/$f.py  <-- this scraper imports it"
      missing=1
    fi
  done
  for f in cards structured pipeline; do
    if [ -f "$DAGS/packages/_helpers/$f.py" ]; then
      cp "$DAGS/packages/_helpers/$f.py" "$WORK/packages/_helpers/"
      note "using the installed packages/_helpers/$f.py"
    else
      write_shared_"$f"
      note "packages/_helpers/$f.py is NOT installed; using the copy in this script"
    fi
  done
  return $missing
}

write_shared_cards() {
  mkdir -p "$(dirname "$WORK/packages/_helpers/cards.py")"
  cat > "$WORK/packages/_helpers/cards.py" <<'__CARDS_EOF__'
"""Find listing cards in a results page without knowing the site's class names.

Why this exists
---------------
The nine-country build of 2026-11-29 was written from a container that cannot
reach any of the target portals, so no CSS selector in those scrapers could be
checked against real markup. Hardcoding a guessed ``div.property-card`` is the
failure mode this project keeps hitting: the DAG goes green and collects nothing.

So instead of naming the card, we find it by what it contains. On every rental
results page a card is the smallest block that holds BOTH a price and a link to
the ad. That is true of Next.js sites, WordPress sites and the 2003-era ASP page
Jamaica runs on, and it survives a reskin.

``find_cards`` is the fallback. The extractors try ``__NEXT_DATA__`` and JSON-LD
first (see ``structured.py``); this is for the sites that ship neither.

Used by the KH / PG / DO / BS / JM / TT scrapers. Pure bs4 + re, no network, no
Airflow, so it is unit-testable offline.
"""
import re

# "$1,900", "RD$ 35,000", "TTD 6,500", "K4,000", "JMD$170K", "400 EUR", "€350"
# The bare K (Papua New Guinean kina) needs the lookbehind: without it "BKK1"
# in "Two bed, BKK1" - a Phnom Penh district - reads as a price of 1 kina, and
# the card finder anchors on the title of every Cambodian ad.
PRICE_RE = re.compile(
    r"(?:"
    r"(?:US\$|RD\$|TT\$|J\$|B\$|G\$|JMD\$?|TTD|GYD|BSD|USD|EUR|AZN|PGK|KHR|DOP|"
    r"[$€£₼]|(?<![A-Za-z0-9])K)\s*\d[\d\s.,]*\s*[KkMm]?"
    r"|"
    r"\d[\d\s.,]*\s*(?:US\$|RD\$|TT\$|JMD|TTD|GYD|BSD|USD|EUR|AZN|PGK|KHR|DOP|\$|€)"
    r")"
)

# "2 bed", "3 Bedrooms", "2 habs", "2 otaqlı", "1+1", "4 bd"
ROOM_RE = re.compile(
    r"\b\d+\s*(?:\+\s*\d+)?\s*"
    r"(?:bed(?:room)?s?|bd|br|hab(?:itacion|itaciones|s)?|dorm(?:itorio)?s?|"
    r"otaq(?:lı|li)?|dhoma|bedrm)\b",
    re.I,
)

# The href of an ad, as opposed to a nav link: a numeric id or a long slug in the
# path, OR an id in the query string. The query-string form matters for the
# classic-ASP portals in this batch: propertyadsja.com links its ads as
# /property.asp?PropertyID=12345, whose path holds no id at all, so a
# path-only rule would classify every Jamaican ad as navigation and the card
# finder would return nothing.
_AD_HREF_RE = re.compile(
    r"/\d{3,}"                                   # /104821
    r"|/[a-z0-9][a-z0-9\-]{12,}"                 # /two-bed-flat-in-kingston
    r"|[?&][a-z_]*id=\d{2,}"                     # ?PropertyID=12345
    r"|[?&][a-z_]*(?:ref|code|listing)=\w{3,}",  # ?ref=ABC123
    re.I,
)

MAX_CARD_CHARS = 900     # a block longer than this is a container, not a card
MIN_CARD_CHARS = 12
MAX_CARDS = 400          # a results page never legitimately holds more


def _text(node):
    if node is None:
        return ""
    return re.sub(r"\s+", " ", node.get_text(" ", strip=True))


def _is_ad_link(href):
    if not href:
        return False
    href = str(href)
    if href.startswith(("#", "mailto:", "tel:", "javascript:")):
        return False
    return bool(_AD_HREF_RE.search(href))


def ad_href(card):
    """The ad's own URL from inside a card, or None.

    Picks the first link that looks like an ad rather than navigation, which is
    what the ``#<id>`` prefix of the description is built from.
    """
    for a in card.find_all("a", href=True):
        if _is_ad_link(a["href"]):
            return a["href"]
    return None


def _ad_hrefs(node):
    """Distinct ad URLs inside a block.

    Distinct matters: a card normally links the same ad twice, once from the
    photo and once from the title, so counting raw <a> tags would reject it.
    """
    out = []
    for a in node.find_all("a", href=True):
        href = str(a["href"]).split("#")[0]
        if _is_ad_link(href) and href not in out:
            out.append(href)
    return out


def listing_id(href):
    """'/apartamentos-alquiler-malecon/1457529/' -> '1457529'.

    Falls back to the last slug segment so the ``#<id>`` dedupe prefix is stable
    even on sites with no numeric id. The croatia/oglasnik lesson of 2026-11-11:
    without a per-ad id the duplicate check collapses two different ads that
    happen to share rent, rooms and text.
    """
    if not href:
        return None
    raw = str(href).split("#")[0]
    path, _, query = raw.partition("?")
    path = path.rstrip("/")

    # an id in the query string wins, because on the ASP portals that is the only
    # place it appears (/property.asp?PropertyID=12345)
    if query:
        m = re.search(r"[?&]?[a-z_]*(?:id|ref|code|listing)=([\w-]{2,})", query, re.I)
        if m:
            return m.group(1)[:60]

    if not path:
        return None
    nums = re.findall(r"(\d{3,})", path)
    if nums:
        return nums[-1]
    seg = path.split("/")[-1]
    return seg[:60] or None


def _price_elements(soup, price_re):
    """The smallest elements whose own text holds a price, in document order.

    Why not ``soup.find_all(string=price_re)``, which is the obvious way: that
    tests one text node at a time, and React and Next.js split a price across
    several. ``{"$"}{price}`` renders as ``$<!-- -->1,200`` - two text nodes with
    a comment between them - and ``<span>$</span><span>1,200</span>`` is just as
    common. Neither node matches a price pattern on its own, so a text-node
    search finds nothing on exactly the modern sites this helper exists for.

    That is what made KH and PG report ``seen=0`` against their real pages on
    2026-11-29 while all 93 unit tests passed: the fixtures wrote each price as
    one string, so the fixtures could not show the bug.

    Testing an element's whole text instead - "$ 1,200" after
    ``get_text(" ", strip=True)`` - finds the price however the markup splits it.
    An element is kept only if no child element also holds a price, so the anchor
    is the innermost price block rather than every ancestor of it.
    """
    cache = {}

    def text_of(el):
        key = id(el)
        if key not in cache:
            cache[key] = _text(el)
        return cache[key]

    out = []
    for el in soup.find_all(True):
        text = text_of(el)
        # longer than a card can be: climbing from here could only fail
        if not text or len(text) > MAX_CARD_CHARS or not price_re.search(text):
            continue
        if any(price_re.search(text_of(c))
               for c in el.find_all(True, recursive=False)):
            continue
        out.append(el)
    return out


def find_cards(soup, price_re=PRICE_RE, require_room=False, room_re=ROOM_RE):
    """Every listing card on the page, as bs4 elements, in document order.

    A card is the smallest ancestor of a price that links to exactly ONE ad and is
    under ``MAX_CARD_CHARS`` of text. The price itself is located by
    ``_price_elements``, which matches an element's whole text rather than a
    single text node - see there for why that distinction decides whether this
    function returns anything at all on a React-rendered page.

    The one-ad rule is what keeps this honest. A "Rentals from $500" banner has no
    ad link of its own, so the climb would otherwise run all the way to <body>,
    which does contain ad links - and the whole page would come back as a single
    card, swallowing every real listing. As soon as a block holds two different
    ads it is a grid, not a card, so we stop climbing and that price yields
    nothing. This also makes nesting impossible, so no de-duplication of parents
    and children is needed.

    ``require_room=True`` also demands a bedroom-ish string in the block, which
    cuts parking spaces and marketing panels.
    """
    found, seen = [], set()

    for anchor in _price_elements(soup, price_re):
        node, card = anchor, None
        while node is not None and getattr(node, "name", None) not in (None, "html"):
            text = _text(node)
            if len(text) > MAX_CARD_CHARS:
                break
            hrefs = _ad_hrefs(node)
            if len(hrefs) > 1:
                break                      # a results grid, not a card
            if hrefs and len(text) >= MIN_CARD_CHARS:
                if not require_room or room_re.search(text):
                    card = node
                break                      # one ad: this is the card, or nothing
            node = node.parent
        if card is None:
            continue
        if id(card) in seen:
            continue
        seen.add(id(card))
        found.append(card)
        if len(found) >= MAX_CARDS:
            break

    return found


def select_cards(soup, selectors, price_re=PRICE_RE, require_room=False):
    """Cards from the first selector that yields a plausible grid, else the heuristic.

    ``selectors`` is an ordered tuple of CSS guesses. Each is tried and accepted
    only if it returns at least 2 elements that actually contain a price - so a
    selector that still matches after a reskin, but now matches the wrong thing,
    is rejected instead of silently returning empty rows.

    Returns ``(cards, how)`` where ``how`` names the selector used or
    ``"heuristic"``, so the run log and the probe phase can say which path fired.
    """
    for sel in selectors or ():
        try:
            nodes = soup.select(sel)
        except Exception:
            continue
        priced = [n for n in nodes if price_re.search(_text(n))]
        if len(priced) >= 2:
            return priced, sel
    return find_cards(soup, price_re=price_re, require_room=require_room), "heuristic"


def field(card, *patterns, flags=re.I):
    """First regex group matched anywhere in the card's text, or None.

    The extractors use this for "3 bed", "2 Banos", "184m2" and friends instead of
    a child selector, for the same reason as above. Accepts either a pattern
    string or an already-compiled pattern - the extractors keep their price
    patterns compiled at module level, and re.search() refuses a flags argument
    alongside a compiled pattern.
    """
    text = _text(card)
    for pat in patterns:
        m = pat.search(text) if isinstance(pat, re.Pattern) \
            else re.search(pat, text, flags)
        if m:
            return m.group(1) if m.groups() else m.group(0)
    return None


def describe(card, limit=240):
    """The card's visible text, squeezed, for the description column."""
    return _text(card)[:limit]
__CARDS_EOF__
}

write_shared_structured() {
  mkdir -p "$(dirname "$WORK/packages/_helpers/structured.py")"
  cat > "$WORK/packages/_helpers/structured.py" <<'__STRUCTURED_EOF__'
"""Structured-data extraction shared by the scrapers added from 2026-11-29 on.

Why this exists
---------------
The nine-country build of 2026-11-29 was done from a container that cannot reach
any of the target portals (the egress policy blocks them), so no selector in those
scrapers could be checked against real markup. Guessed CSS selectors are the known
failure mode in this project - a scraper that runs clean and collects nothing.

So the new scrapers parse in this order:

  1. ``next_data(html)``  - the ``__NEXT_DATA__`` blob a Next.js site ships with the
     page. Both realestate.com.kh and hausples.com.pg are Next.js.
  2. ``json_ld(html)``    - schema.org blocks.
  3. a per-site CSS fallback in the extractor itself.

(1) and (2) do not depend on class names or DOM shape at all, which is the point:
they keep working when the site reskins, and they are the only paths that could be
written honestly without seeing the markup.

``find_records`` walks parsed JSON looking for the listing dicts, matched by the
keys they carry rather than by their position in the tree, because the path to them
("props.pageProps.searchResult.hits" and the like) is exactly the part that could
not be verified.

Nothing here imports Airflow or touches the network, so it is unit-testable offline
and importable at DAG parse time.
"""
import json
import re

# ``<script id="__NEXT_DATA__" type="application/json">{...}</script>``
_NEXT_RE = re.compile(
    r'<script[^>]+id=["\']__NEXT_DATA__["\'][^>]*>(.*?)</script>',
    re.I | re.S,
)
_LD_RE = re.compile(
    r'<script[^>]+type=["\']application/ld\+json["\'][^>]*>(.*?)</script>',
    re.I | re.S,
)

# How many months one period is worth. Daily is deliberately absent: a daily rate is
# a short-let price, not a rent, and multiplying it up is the bug the old AZ scraper
# shipped (gunlukevler.az daily price x 30). Callers skip periods they don't know.
PERIOD_MONTHS = {
    "month": 1.0,
    "monthly": 1.0,
    "mo": 1.0,
    "pm": 1.0,
    "week": 52.0 / 12.0,      # 4.333 weeks a month, not 4
    "weekly": 52.0 / 12.0,
    "wk": 52.0 / 12.0,
    "w": 52.0 / 12.0,
    "fortnight": 26.0 / 12.0,
    "quarter": 1.0 / 3.0,
    "year": 1.0 / 12.0,
    "yearly": 1.0 / 12.0,
    "annual": 1.0 / 12.0,
    "annually": 1.0 / 12.0,
    "yr": 1.0 / 12.0,
    "pa": 1.0 / 12.0,
}

# Periods we recognise but refuse to convert, so a caller can tell "unknown" from
# "known short-let" and skip the latter loudly.
SHORT_LET_PERIODS = {"day", "daily", "night", "nightly", "per night", "d"}


def _loads(raw):
    """Parse one script body, or None. Site JSON is often sloppy; never raise."""
    if not raw:
        return None
    text = raw.strip()
    # strip CDATA wrappers and HTML comment guards some CMSes add
    text = re.sub(r"^<!\[CDATA\[", "", text)
    text = re.sub(r"\]\]>$", "", text)
    text = re.sub(r"^<!--", "", text)
    text = re.sub(r"-->$", "", text)
    try:
        return json.loads(text.strip())
    except (ValueError, TypeError):
        return None


def next_data(html):
    """The page's parsed ``__NEXT_DATA__``, or None when there is none."""
    if not html:
        return None
    m = _NEXT_RE.search(html)
    return _loads(m.group(1)) if m else None


def json_ld(html):
    """Every parseable ``application/ld+json`` block, flattened.

    ``@graph`` wrappers are unwrapped and top-level lists are spread, so the caller
    gets a flat list of dicts whatever shape the site used.
    """
    out = []
    if not html:
        return out
    for m in _LD_RE.finditer(html):
        parsed = _loads(m.group(1))
        if parsed is None:
            continue
        for item in parsed if isinstance(parsed, list) else [parsed]:
            if not isinstance(item, dict):
                continue
            graph = item.get("@graph")
            if isinstance(graph, list):
                out.extend(g for g in graph if isinstance(g, dict))
            else:
                out.append(item)
    return out


def find_records(blob, any_keys, all_keys=(), min_items=2, _depth=0):
    """Find the listing records inside parsed JSON, by shape rather than by path.

    Returns the longest list of dicts where every dict carries each key in
    ``all_keys`` and at least one key in ``any_keys``. Key matching is
    case-insensitive and ignores ``_`` and ``-``, so ``numberOfRooms``,
    ``number_of_rooms`` and ``NumberOfRooms`` all match ``numberofrooms``.

    ``min_items`` guards against latching onto a one-element list such as the
    breadcrumb or the "featured listing" box.
    """
    any_set = {_norm_key(k) for k in any_keys}
    all_set = {_norm_key(k) for k in all_keys}
    best = []

    def matches(d):
        keys = {_norm_key(k) for k in d}
        if not all_set <= keys:
            return False
        return bool(any_set & keys) if any_set else True

    def walk(node, depth):
        nonlocal best
        if depth > 12:
            return
        if isinstance(node, list):
            dicts = [x for x in node if isinstance(x, dict)]
            if len(dicts) >= min_items and dicts and all(matches(d) for d in dicts):
                if len(dicts) > len(best):
                    best = dicts
            for item in node:
                walk(item, depth + 1)
        elif isinstance(node, dict):
            for value in node.values():
                walk(value, depth + 1)

    walk(blob, _depth)
    return best


def _norm_key(key):
    return re.sub(r"[_\-\s]", "", str(key)).lower()


def get_path(node, *names, default=None):
    """First present value among several key spellings, searched shallowly.

    ``get_path(card, "price", "rent", "amount")`` returns the first of those keys
    that exists at the top level of ``card``, else looks one level into any nested
    dicts. Spelling-tolerant like ``find_records``.
    """
    if not isinstance(node, dict):
        return default
    wanted = [_norm_key(n) for n in names]
    flat = {_norm_key(k): v for k, v in node.items()}
    for name in wanted:
        if name in flat and flat[name] not in (None, ""):
            return flat[name]
    for value in node.values():
        if isinstance(value, dict):
            inner = {_norm_key(k): v for k, v in value.items()}
            for name in wanted:
                if name in inner and inner[name] not in (None, ""):
                    return inner[name]
    return default


def period_from_text(text):
    """'K4,000/wk' -> 'wk'. Returns the raw period token, lowercased, or None."""
    if not text:
        return None
    low = str(text).lower()
    # "per night", "a month", "/wk", "per week", "monthly"
    m = re.search(
        r"(?:/|\bper\b|\ba\b|\beach\b)\s*"
        r"(night|nightly|day|daily|week|weekly|wk|w|fortnight|month|monthly|mo|pm|"
        r"quarter|year|yearly|annual|annually|yr)\b",
        low,
    )
    if m:
        return m.group(1)
    m = re.search(
        r"\b(nightly|daily|weekly|monthly|annually|annual|yearly|"
        r"p\.?a\.?|p\.?m\.?|p\.?w\.?)\b", low)
    if m:
        return m.group(1).replace(".", "")
    return None


def to_monthly(amount, period, default_period=None):
    """Normalise a rent to a monthly figure.

    Returns ``(monthly_amount, reason)``. Exactly one of the two is None.

    ``reason`` is ``"short_let"`` for a nightly or daily rate and
    ``"unknown_period"`` when neither ``period`` nor ``default_period`` is a period
    this module knows - both of which the caller should skip and count, never guess.
    """
    try:
        value = float(amount)
    except (TypeError, ValueError):
        return None, "unparseable_amount"
    if value <= 0:
        return None, "unparseable_amount"

    token = (str(period).strip().lower() if period else None) or default_period
    if not token:
        return None, "unknown_period"
    token = str(token).strip().lower().lstrip("/").strip()
    token = re.sub(r"^(per|a|each)\s+", "", token)
    token = token.replace(".", "")

    if token in SHORT_LET_PERIODS:
        return None, "short_let"
    if token in PERIOD_MONTHS:
        return round(value * PERIOD_MONTHS[token], 2), None
    return None, "unknown_period"


_NUM_RE = re.compile(r"(\d[\d\s.,]*)")


#: a magnitude suffix written straight after the number: "170K", "1.2M"
_MAGNITUDE_RE = re.compile(r"\s*([KkMm])\b")
MAGNITUDES = {"k": 1_000.0, "m": 1_000_000.0}


def parse_amount(text, magnitude=False):
    """'K4,000/wk' -> 4000.0, '$1,900' -> 1900.0, 'US$ 1.250,50' -> 1250.5, None if none.

    Handles both decimal conventions: a comma used as the decimal mark (``1.250,50``)
    and as the thousands separator (``1,250.50``), by trusting whichever separator
    comes last and appears once with 1-2 trailing digits.

    ``magnitude=True`` also reads a K or M suffix written straight after the
    number, so propertyadsja.com's ``JMD$170K p.m.`` is 170,000 rather than 170.
    It is off by default because a bare ``m`` after a number usually means metres
    on these sites, and silently multiplying a 106 m2 flat by a million would be
    far worse than missing a suffix. Only Jamaica turns it on.
    """
    if text is None:
        return None
    if isinstance(text, (int, float)):
        return float(text) if text > 0 else None
    s = str(text)
    m = _NUM_RE.search(s)
    if not m:
        return None
    raw = m.group(1).strip().replace(" ", "")
    if not raw:
        return None

    factor = 1.0
    if magnitude:
        suffix = _MAGNITUDE_RE.match(s[m.end(1):])
        if suffix:
            factor = MAGNITUDES[suffix.group(1).lower()]

    last_dot, last_comma = raw.rfind("."), raw.rfind(",")
    if last_dot == -1 and last_comma == -1:
        cleaned = raw
    else:
        # the separator nearer the end is the decimal mark, but only if it looks
        # like one: a single occurrence followed by 1-2 digits
        dec_pos = max(last_dot, last_comma)
        dec_sep = raw[dec_pos]
        tail = raw[dec_pos + 1:]
        if len(tail) in (1, 2) and tail.isdigit() and raw.count(dec_sep) == 1:
            cleaned = raw[:dec_pos].replace(",", "").replace(".", "") + "." + tail
        else:
            cleaned = raw.replace(",", "").replace(".", "")
    try:
        value = float(cleaned) * factor
    except ValueError:
        return None
    return value if value > 0 else None


_STUDIO_RE = re.compile(r"\b(studio|bedsitter|bachelor|efficiency|monopiso)\b", re.I)


def rooms_from_bedrooms(bedrooms, text=""):
    """Fleet convention: rooms = bedrooms + 1, and a studio is 1 room.

    17 of the scrapers in the 2026-11-11 dump do exactly this, and the Cyprus and
    P24AF files call it the current methodology, so the new scrapers follow it. The
    EG scraper's raw-bedroom count is the documented exception, kept only to match
    bayut.eg, and is not copied here.

    Returns None when the card gives neither a bedroom count nor a studio hint, so
    the caller skips and counts the card instead of inventing ``rooms=1`` - the
    bug the EG and BG scrapers shipped.
    """
    if bedrooms is None or str(bedrooms).strip() == "":
        return 1 if _STUDIO_RE.search(str(text or "")) else None
    try:
        count = int(float(str(bedrooms).strip()))
    except (TypeError, ValueError):
        return 1 if _STUDIO_RE.search(str(text or "")) else None
    if count <= 0:
        return 1                      # "0 bed" is how these sites write a studio
    if count > 20:
        return None                   # a typo or a building, not a home
    return count + 1


_SQM_RE = re.compile(
    r"(\d[\d\s.,]*)\s*(m²|m2|sqm|sq\.?\s*m|square\s*met(?:er|re)s?)", re.I)
_SQFT_RE = re.compile(
    r"(\d[\d\s.,]*)\s*(ft²|ft2|sqft|sq\.?\s*ft|square\s*f(?:ee|oo)t)", re.I)
SQFT_TO_SQM = 0.092903


def parse_area_sqm(text):
    """'184m²' -> 184.0, '1,200 sq ft' -> 111.5, None when there is no area.

    Square metres win when a card carries both, since that is the stored unit.
    """
    if text is None:
        return None
    if isinstance(text, (int, float)):
        return float(text) if text > 0 else None
    s = str(text)
    m = _SQM_RE.search(s)
    if m:
        return parse_amount(m.group(1))
    m = _SQFT_RE.search(s)
    if m:
        value = parse_amount(m.group(1))
        return round(value * SQFT_TO_SQM, 1) if value else None
    return None
__STRUCTURED_EOF__
}

write_shared_pipeline() {
  mkdir -p "$(dirname "$WORK/packages/_helpers/pipeline.py")"
  cat > "$WORK/packages/_helpers/pipeline.py" <<'__PIPELINE_EOF__'
"""Shared transform/load for the scrapers added on 2026-11-29.

Six new scrapers (KH, PG, DO, BS, JM, TT) were added in one go, and their
transform and load steps are identical - bounds, IQR, the one-month duplicate
check, ``resolve_city``, ``record_counts`` and the ``SCRAPER_DRY_RUN`` rollback.
Writing that six times is how the fleet drifted before: the EG scraper has no dry
run, the old AZ one inserted a tuple as a city id, HU scraped sale prices for
months. One copy, six callers.

Each extractor still defines its own ``extract`` / ``transform`` / ``load`` so
Airflow's PythonOperator keeps finding them by name; they just delegate here.

Imports Airflow and psycopg2 lazily, so this module is safe at DAG parse time.
"""
import os
import re
from datetime import datetime

import pandas as pd
import pytz

from packages._helpers.sizes import SIZE_MAX, SIZE_MIN
from packages._helpers.targets import record_counts, resolve_city

COLUMNS = ["city", "description", "rent", "rooms", "size", "other_cost"]
COMPARE_COLS = ["rent", "other_cost", "rooms", "description"]
WARSAW = "Europe/Warsaw"


def tmp_path(code, location_ENG, context=None, suffix=""):
    """A per-run parquet path, so two runs of one DAG never share a file."""
    run_id = re.sub(r"[^A-Za-z0-9]", "", str((context or {}).get("run_id") or "run"))[-16:]
    loc = re.sub(r"[^A-Za-z0-9_]", "", location_ENG.replace(" ", "_"))
    return f"/tmp/housing_{code}_{loc}_{run_id}{suffix}.parquet"


def unlink(path):
    try:
        if path:
            os.unlink(path)
    except OSError:
        pass


def save(rows, code, location_ENG, context, require_rows=True, source=""):
    """Write extract()'s rows to parquet, or fail loudly when there are none.

    The standing rule after the Pakistan 503 and Egypt checks: a run that
    collected nothing must fail the task, never write an empty parquet, because a
    green DAG with zero rows is invisible until a month of data is missing.
    """
    if require_rows and not rows:
        raise RuntimeError(
            f"No listings collected for {location_ENG} ({code}). Every page was "
            f"blocked, empty, or parsed to nothing{' - ' + source if source else ''}. "
            f"Check whether the site changed or is serving an anti-bot page.")
    out = tmp_path(code, location_ENG, context)
    pd.DataFrame(rows, columns=COLUMNS).to_parquet(out, index=False)
    return out


def transform(code, location_ENG, ti, context, rent_min, rent_max):
    """Coerce, bound, de-duplicate and de-outlier. Returns the clean parquet path."""
    from airflow.exceptions import AirflowSkipException

    location_var = location_ENG.replace(" ", "_")
    src = ti.xcom_pull(task_ids=f"py_extract_data_{location_var}")
    if not src:
        raise AirflowSkipException(f"No extract output for {location_ENG}")
    df = pd.read_parquet(src)

    num = ["rent", "rooms", "size", "other_cost"]
    df[num] = df[num].apply(pd.to_numeric, errors="coerce")
    df = df.dropna(subset=["rent", "rooms", "size"]).drop_duplicates()

    before = len(df)
    df = df[df["rent"].between(rent_min, rent_max)
            & df["size"].between(SIZE_MIN, SIZE_MAX)
            & (df["rooms"] >= 1)]
    print(f"{location_ENG}: dropped {before - len(df)} of {before} rows outside "
          f"rent {rent_min:,}-{rent_max:,} or size {SIZE_MIN}-{SIZE_MAX} m2")

    df = drop_iqr_outliers(df)
    if df.empty:
        raise AirflowSkipException(f"No clean rows for {location_ENG}")

    out = tmp_path(code, location_ENG, context, "_clean")
    df.to_parquet(out, index=False)
    unlink(src)
    print(f"{location_ENG}: {len(df)} clean rows -> {out}")
    return out


def drop_iqr_outliers(df):
    """Drop rent outliers per room count (1.5 x IQR), skipping thin groups.

    A group under 8 rows is left alone: with 5 listings the quartiles are noise
    and the rule would throw away real spread.
    """
    keep = pd.Series(True, index=df.index)
    for _, g in df.groupby("rooms"):
        if len(g) < 8:
            continue
        q1, q3 = g["rent"].quantile([0.25, 0.75])
        iqr = q3 - q1
        keep[g.index] = g["rent"].between(q1 - 1.5 * iqr, q3 + 1.5 * iqr)
    return df[keep]


def load(code, location_ENG, ti, context, currency=""):
    """Insert the new rows for this location, or roll back under SCRAPER_DRY_RUN.

    New rows are those whose (rent, other_cost, rooms, description) is not already
    in the last month for that city. Because every new scraper puts ``#<listing
    id>`` at the front of the description, that key is per-ad rather than per text,
    which is the croatia/oglasnik lesson.
    """
    from airflow.exceptions import AirflowSkipException
    from airflow.providers.postgres.hooks.postgres import PostgresHook
    from psycopg2.extras import execute_values

    location_var = location_ENG.replace(" ", "_")
    src = ti.xcom_pull(task_ids=f"py_transform_{location_var}")
    if not src:
        raise AirflowSkipException(f"Nothing to load for {location_ENG}")
    df = pd.read_parquet(src)
    if df.empty:
        raise AirflowSkipException(f"Nothing to load for {location_ENG}")
    df = df.astype({"rent": "float", "rooms": "float", "size": "float",
                    "other_cost": "float", "description": "string"})

    conn = PostgresHook(postgres_conn_id="LW").get_conn()
    try:
        with conn.cursor() as cur:
            city_name = location_ENG.upper().strip()
            found = resolve_city(cur, code, location_ENG, city_name)
            if found is None:
                raise ValueError(
                    f"City not found for {location_ENG}: no city on the {code} scrape "
                    f"target and no housing_city named {city_name}. Add the city in "
                    f"the admin and point the ScrapeTarget row at it.")
            city_id = found[0]

            cur.execute(
                """SELECT rent, other_cost, rooms, description FROM housing_entry
                   WHERE city_id = %s
                     AND date_of_retrieval >= CURRENT_DATE - INTERVAL '1 month'""",
                (city_id,),
            )
            old = pd.DataFrame(cur.fetchall(), columns=COMPARE_COLS)
            if not old.empty:
                old = old.astype({"rent": float, "other_cost": float,
                                  "rooms": float, "description": str})
                key_old = set(map(tuple, old.values.tolist()))
                mask = [tuple(r) not in key_old
                        for r in df[COMPARE_COLS].values.tolist()]
                new_rows = df[mask]
            else:
                new_rows = df

            now = datetime.now(pytz.timezone(WARSAW))
            values = [(r.rent, r.other_cost, r.size, r.rooms, r.description, city_id, now)
                      for r in new_rows.itertuples(index=False)]

            if os.environ.get("SCRAPER_DRY_RUN"):
                print(f"DRY RUN {city_name} ({code}): {len(df)} scraped, "
                      f"{len(values)} would be inserted; median rent "
                      f"{df['rent'].median():,.0f} {currency}")
                print(df.assign(r=df["rooms"].clip(upper=5))
                        .groupby("r")["rent"].agg(["count", "median"]))
                print(f"median size {df['size'].median():,.0f} m2")
                conn.rollback()
                return

            if values:
                execute_values(cur, """INSERT INTO housing_entry
                    (rent, other_cost, size, rooms, description, city_id,
                     date_of_retrieval) VALUES %s""", values, page_size=1000)
            record_counts(cur, code, location_ENG, len(df), len(values))
            print(f"{city_name} ({code}): {len(df)} scraped, {len(values)} new")
        conn.commit()
    finally:
        conn.close()
        unlink(src)
__PIPELINE_EOF__
}


# ----------------------------------------------------------------------- look
phase_look() {
  say "where things are"
  note "AIRFLOW_HOME=$AIRFLOW_HOME_DIR"
  for p in "$PY" "$DAGS" "$AIRFLOW_HOME_DIR/bin/airflow"; do
    [ -e "$p" ] && note "found   $p" || note "MISSING $p   <-- stop and check"
  done

  say "scrapers repo state"
  if [ -d "$DAGS/.git" ]; then
    git -C "$DAGS" log --oneline -5 2>/dev/null | sed 's/^/    /'
    note "branch: $(git -C "$DAGS" rev-parse --abbrev-ref HEAD 2>/dev/null)"
    note "uncommitted files: $(git -C "$DAGS" status --porcelain 2>/dev/null | wc -l)"
  else
    note "$DAGS is not a git repo"
  fi

  say "does UK_PROPERTYPAL already exist?"
  if [ -f "$DAGS/${CODE}_combined.py" ]; then
    note "${CODE}_combined.py ALREADY PRESENT  <-- install would back it up and overwrite"
  else
    note "not installed"
  fi
  [ -f "$DAGS/packages/uk/uk_propertypal_extr.py" ] \
    && note "packages/uk/uk_propertypal_extr.py ALREADY PRESENT" \
    || note "packages/uk/uk_propertypal_extr.py is new"

  say "the existing UK scraper (rightmove) - nothing here touches it"
  for f in "$DAGS/UK_combined.py" "$DAGS/packages/uk/uk_ex.py"; do
    [ -f "$f" ] && note "present, left alone: $f" || note "not found: $f"
  done
  note "rightmove's locations_dict has 23 GB cities and no Belfast, so the two"
  note "sources do not overlap today. propertypal is the Northern Irish portal."

  say "shared helpers this scraper imports"
  for f in sizes targets stealth proxy; do
    [ -f "$DAGS/packages/_helpers/$f.py" ] \
      && note "$f.py present, good (older helper, never touched here)" \
      || note "$f.py MISSING  <-- stop and check"
  done
  for f in cards structured pipeline; do
    [ -f "$DAGS/packages/_helpers/$f.py" ] \
      && note "$f.py present (from the nine-country batch); install leaves it alone" \
      || note "$f.py not installed; install would add the copy embedded here"
  done

  say "the admin side"
  note "This scraper reads its locations from ScrapeTarget rows, code UK_PROPERTYPAL."
  note "A row's VALUE is the propertypal place slug, so:"
  note "  Belfast -> belfast      (the one Jan asked for)"
  note "  Lisburn -> lisburn,  Derry -> londonderry,  Bangor -> bangor"
  note "A whole search URL works too. Each row also needs its city picked, or"
  note "load() fails with 'City not found' rather than guessing."
  note "Until a row exists the hardcoded fallback is Belfast alone."

  say "what this scraper drops on purpose"
  note "room shares ('Single Room', £550/month was on page 1), per-person student"
  note "lets, commercial space, land, parking, garages and POA listings. Each drop"
  note "is counted and printed per page. Floor areas are NOT on propertypal cards,"
  note "so sizes come from sizes.fill_sizes (Jan approved inferred sizes 2026-11-11)."

  say "nothing was changed"
  note "next: 'test' (offline, fast), then 'probe' (live, ~1 minute)"
}

# ----------------------------------------------------------------------- test
phase_test() {
  say "offline unit tests - no network, no database, nothing installed"
  write_files
  sync_helpers || { note "a helper is missing; cannot run the tests"; return 1; }
  (cd "$WORK" && PYTHONPATH="$WORK" "$PY" -m pytest test_uk_propertypal_extr.py -q \
    2>&1 | tail -25) | sed 's/^/    /'
  note "106 tests expected. They prove the parsing rules, the robots.txt gate,"
  note "the /page-N URL form and the crawl loop against hand-built pages. They do"
  note "NOT prove that the scraper understands the real propertypal markup - that"
  note "is what 'probe' is for."
}

# ---------------------------------------------------------------------- probe
phase_probe() {
  say "probing propertypal from this box, through the stealth browser"
  note "this GETs pages 1 and 2 of /property-to-rent/belfast and nothing else"
  note "robots.txt is checked in code before each fetch"
  write_files
  sync_helpers || { note "a helper is missing; cannot probe"; return 1; }
  (cd "$WORK" && PYTHONPATH="$WORK" AIRFLOW_HOME="$AIRFLOW_HOME_DIR" \
    timeout -k 60 900 "$PY" tools/uk_propertypal_drytest.py BELFAST --probe 2>&1 \
    | tail -60) | sed 's/^/    /'
  say "what to look for"
  note "- 'robots.txt allows ...: True' on both URLs."
  note "- 'the page states N listings over M pages' - it said 816 over 68 on"
  note "  2026-11-29, and the number moves by a listing or two between reads."
  note "- 'parsed via __NEXT_DATA__' or 'ld+json' is the best case; 'cards:...'"
  note "  a real selector; 'cards:heuristic' the expected fallback. All three are"
  note "  fine. What is NOT fine is '0 rows kept'."
  note "- the sample rows: rent in the hundreds-to-low-thousands, rooms = beds+1,"
  note "  size None at this stage (filled in later from the room count)."
  note "- 'not loaded' on both pages means Cloudflare won: check the Webshare pool."
  note "Raw HTML is left in /tmp/pp_probe_BELFAST_*.html - read that before"
  note "touching any selector."
}

# -------------------------------------------------------------------- install
phase_install() {
  write_files
  sync_helpers || { note "a helper is missing; not installing"; return 1; }

  say "backing up anything install would overwrite"
  mkdir -p "$BACKUP"
  [ -f "$DAGS/${CODE}_combined.py" ] && cp -v "$DAGS/${CODE}_combined.py" "$BACKUP/"
  [ -f "$DAGS/packages/uk/uk_propertypal_extr.py" ] \
    && cp -v "$DAGS/packages/uk/uk_propertypal_extr.py" "$BACKUP/"
  note "backup dir: $BACKUP (empty is fine - it means nothing was overwritten)"

  say "installing into $DAGS"
  mkdir -p "$DAGS/packages/uk" "$DAGS/packages/_helpers" "$DAGS/tools"
  install -m 644 -v "$WORK/${CODE}_combined.py" "$DAGS/${CODE}_combined.py"
  install -m 644 -v "$WORK/packages/uk/uk_propertypal_extr.py" \
    "$DAGS/packages/uk/uk_propertypal_extr.py"
  install -m 644 -v "$WORK/tools/uk_propertypal_drytest.py" \
    "$DAGS/tools/uk_propertypal_drytest.py"
  # the three shared helpers: only if the dags tree has none. sync_helpers has
  # already copied the installed version into $WORK when there was one, so
  # comparing is enough to know we are not clobbering a newer file.
  for f in cards structured pipeline; do
    if [ -f "$DAGS/packages/_helpers/$f.py" ]; then
      note "left alone: packages/_helpers/$f.py (already installed)"
    else
      install -m 644 -v "$WORK/packages/_helpers/$f.py" \
        "$DAGS/packages/_helpers/$f.py"
    fi
  done
  note "the tests and fixtures are NOT installed into the dags tree"

  say "checking .airflowignore"
  if grep -qx 'packages/' "$DAGS/.airflowignore" 2>/dev/null; then
    note "ok, packages/ is ignored"
  else
    note "WARNING: packages/ is not in $DAGS/.airflowignore - the extractor"
    note "module may be parsed as a DAG. Add a 'packages/' line."
  fi
  if grep -qx 'tools/' "$DAGS/.airflowignore" 2>/dev/null; then
    note "ok, tools/ is ignored"
  else
    note "adding 'tools/' to $DAGS/.airflowignore (the dry-test file mentions"
    note "airflow and dag, so safe mode would otherwise parse it)"
    printf 'tools/\n' >> "$DAGS/.airflowignore"
  fi

  say "does the DAG file parse?"
  if (cd "$DAGS" && "$PY" -c \
      "import ast;ast.parse(open('${CODE}_combined.py').read())" 2>/dev/null); then
    note "${CODE}_combined.py parses"
  else
    note "${CODE}_combined.py FAILED to parse"
  fi

  say "pausing the DAG - it must not start on its own"
  (cd "$AIRFLOW_HOME_DIR" && AIRFLOW_HOME="$AIRFLOW_HOME_DIR" \
    ./bin/airflow dags pause "$CODE" >/dev/null 2>&1) \
    && note "$CODE paused" \
    || note "$CODE not registered yet (the scheduler needs a minute; re-run this phase)"

  say "Airflow's own view"
  (cd "$AIRFLOW_HOME_DIR" && AIRFLOW_HOME="$AIRFLOW_HOME_DIR" \
    ./bin/airflow dags list 2>/dev/null | grep -E "^(UK_PROPERTYPAL|UK)\b") \
    | sed 's/^/    /' || note "none visible yet"
  say "import errors, if any"
  (cd "$AIRFLOW_HOME_DIR" && AIRFLOW_HOME="$AIRFLOW_HOME_DIR" \
    ./bin/airflow dags list-import-errors 2>/dev/null | head -30) | sed 's/^/    /'

  say "next"
  note "add the ScrapeTarget row (code UK_PROPERTYPAL, name Belfast, value belfast,"
  note "city = Belfast) in the admin, then run 'dry-test'. Do not unpause until"
  note "probe and dry-test both look right."
}

# ------------------------------------------------------------------- dry-test
phase_dry_test() {
  say "dry run - SCRAPER_DRY_RUN=1, load() rolls back"
  note "this DOES crawl the live search through the proxy pool: ~69 pages at one"
  note "every 5 s, so give it 10 minutes. Nothing is written to housing_entry."
  if [ ! -f "$DAGS/packages/uk/uk_propertypal_extr.py" ]; then
    note "not installed yet - run the 'install' phase first"
    return 1
  fi
  (cd "$DAGS" && SCRAPER_DRY_RUN=1 AIRFLOW_HOME="$AIRFLOW_HOME_DIR" \
    timeout -k 60 2400 "$PY" tools/uk_propertypal_drytest.py BELFAST 2>&1 \
    | tail -60) | sed 's/^/    /'
  say "what to look for"
  note "- 'targets source: db' once the ScrapeTarget row exists ('fallback' means"
  note "  the row is missing and the hardcoded Belfast slug was used)."
  note "- the row count: 816 listings minus the room shares, per-person lets,"
  note "  commercial units and POA ads, so several hundred is right."
  note "- 'DRY RUN BELFAST (UK_PROPERTYPAL): N scraped, M would be inserted'"
  note "  with a median rent that looks like Belfast (roughly £700-£1,200 for"
  note "  1-2 beds on the 2026-11-29 page). A median near £300 would mean weekly"
  note "  prices were read as monthly; near £3,000 that the filters let student"
  note "  blocks through."
  note "- 'City not found' means the ScrapeTarget row has no city picked."
}

# ------------------------------------------------------------------- rollback
phase_rollback() {
  say "removing the UK_PROPERTYPAL scraper"
  note "this does NOT touch the existing UK (rightmove) scraper, and it does not"
  note "delete any housing_entry rows."
  (cd "$AIRFLOW_HOME_DIR" && AIRFLOW_HOME="$AIRFLOW_HOME_DIR" \
    ./bin/airflow dags pause "$CODE" >/dev/null 2>&1) \
    && note "$CODE paused" || note "$CODE was not registered"
  for f in "$DAGS/${CODE}_combined.py" \
           "$DAGS/packages/uk/uk_propertypal_extr.py" \
           "$DAGS/tools/uk_propertypal_drytest.py"; do
    [ -f "$f" ] && rm -v "$f" || note "already absent: $f"
  done
  note "the shared helpers in packages/_helpers are left in place: other scrapers"
  note "use them. The newest backup, if install made one, is under"
  note "/home/ubuntu/backups/scrapers-uk-propertypal-*"
  note "ScrapeTarget rows are not touched; delete the UK_PROPERTYPAL ones in the"
  note "admin if you want them gone."
}

case "$PHASE" in
  look)      phase_look ;;
  test)      phase_test ;;
  probe)     phase_probe ;;
  install)   phase_install ;;
  dry-test)  phase_dry_test ;;
  rollback)  phase_rollback ;;
  *)
    echo "unknown phase: $PHASE"
    echo "usage: bash -s -- [look|test|probe|install|dry-test|rollback]"
    exit 2
    ;;
esac
