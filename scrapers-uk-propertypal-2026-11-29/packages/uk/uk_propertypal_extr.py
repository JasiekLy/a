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
