#!/usr/bin/env bash
# vps_9countries.sh - the 2026-11-29 nine-country scraper batch.
#
# Six new scrapers, with their code embedded in this file - nothing to scp:
#   KH Cambodia           realestate.com.kh     8,680 Phnom Penh rentals
#   PG Papua New Guinea   hausples.com.pg       402 Port Moresby
#   DO Dominican Republic corotos.com.do        6,651 rental apartments
#   TT Trinidad & Tobago  propsnoop.com         822 (commercial filtered out)
#   JM Jamaica            propertyadsja.com     ~33 a parish
#   BS Bahamas            bettermcrbahamas.com  310, one luxury brokerage
#
# Azerbaijan, Kosovo and Guyana were NOT built; the `look` phase says why.
#
# Run it from Jan's laptop:
#     ssh ubuntu@51.75.73.232 'bash -s' < vps_9countries.sh                 # look
#     ssh ubuntu@51.75.73.232 'bash -s -- probe'    < vps_9countries.sh
#     ssh ubuntu@51.75.73.232 'bash -s -- diagnose' < vps_9countries.sh   # if a
#         probe reports kept=0: describes the page rather than judging it
#     ssh ubuntu@51.75.73.232 'bash -s -- test'     < vps_9countries.sh
#     ssh ubuntu@51.75.73.232 'bash -s -- install'  < vps_9countries.sh
#     ssh ubuntu@51.75.73.232 'bash -s -- dry-test' < vps_9countries.sh
#     ssh ubuntu@51.75.73.232 'bash -s -- rollback' < vps_9countries.sh
#
# Default phase is `look`, which changes nothing. `install` is the only phase
# that writes into the dags directory, and it installs the DAGs PAUSED.
# Unpausing stays Jan's step in the Airflow UI; nothing here clears or triggers
# a run, and no phase writes to housing_entry.
#
# SUGGESTED ORDER:  look -> probe -> test -> install -> dry-test -> unpause
#
# WHY THE PROBE PHASE MATTERS MORE THAN USUAL HERE
# These scrapers were written in a container that cannot reach any of the six
# portals. Their robots.txt rules, listing counts, field sets, price formats,
# rental periods and paging were all read and are real; the MARKUP was never
# seen. They parse __NEXT_DATA__ and JSON-LD first and fall back to a
# structure-agnostic card finder, and their unit tests pass against synthetic
# pages - but only `probe` tells you whether they understand the real thing.
# Run `probe` before `install`, and do not unpause a scraper whose probe
# reports kept=0.
#
# 2026-11-29, after the first run on the box: the first probe died importing
# sizes.py (fixed - write_files now copies the installed sizes.py and targets.py
# into $WORK for every phase), and the dry run found nothing on either Next.js
# page. The card finder was searching one text node at a time, which cannot see
# a price React split into "$<!-- -->1,200"; it now matches whole elements. The
# shared price pattern also read the K1 inside the district name BKK1 as a kina
# price. Both are fixed, and `probe --diagnose` was added to describe a page
# rather than judge it, for the next time one comes back empty.

set -uo pipefail

PHASE="${1:-look}"
shift || true
DIAG_CODES="${*:-}"      # only the diagnose phase reads these
AIRFLOW_HOME_DIR="/home/ubuntu/airflow"
DAGS="$AIRFLOW_HOME_DIR/dags"
PY="$AIRFLOW_HOME_DIR/bin/python"
CODES="KH PG DO BS JM TT"
STAMP="$(date -u +%Y%m%dT%H%M%SZ)"
BACKUP="/home/ubuntu/backups/scrapers-9countries-$STAMP"
WORK="/tmp/9countries-$STAMP"
PROBE_DIR="/tmp/probe-9countries-$STAMP"

say()  { printf '\n=== %s\n' "$*"; }
note() { printf '    %s\n' "$*"; }

# --------------------------------------------------------------- the payload
# Writes every file this change adds into $WORK, mirroring the dags layout.
# Called by the probe, test and install phases. Touches nothing outside $WORK.
write_files() {
  mkdir -p "$WORK"
  mkdir -p "$WORK/packages/_helpers"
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

  mkdir -p "$WORK/packages/_helpers"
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

# Links that sit INSIDE a card but are not the ad. Every card on the
# realestate.com.kh / hausples.com.pg platform carries a WhatsApp link, a
# Telegram link, a phone link and the agent's office page, and wa.me/447... and
# /offices/semchan-...-6174/ both look exactly like an ad id to a generic rule.
# On 2026-11-29 that was why both sites reported seen=0 with 20 cards in front
# of us: the card held five "ads", so the finder called it a results grid and
# threw it away.
NON_AD_HOST_RE = re.compile(
    r"//(?:[a-z0-9-]+\.)*(?:wa\.me|whatsapp\.com|t\.me|telegram\.(?:me|org)|"
    r"facebook\.com|fb\.me|messenger\.com|instagram\.com|twitter\.com|x\.com|"
    r"linkedin\.com|youtube\.com|youtu\.be|pinterest\.[a-z.]+|tiktok\.com|"
    r"viber\.com|line\.me|maps\.google\.[a-z.]+|goo\.gl)/", re.I)

# sections of a portal that are not an individual ad
NON_AD_PATH_RE = re.compile(
    r"/(?:offices?|agents?|agenc(?:y|ies)|brokers?|realtors?|developers?|"
    r"profiles?|users?|members?|dashboard|login|signin|sign-in|signup|register|"
    r"account|favou?rites|bookmarks|compare|search|advertise[a-z-]*)(?:/|$|\?)",
    re.I)

MAX_CARD_ADS = 3         # a card may link the ad, the agent and a contact page
MAX_CARD_CHARS = 900     # a block longer than this is a container, not a card
MIN_CARD_CHARS = 12
MAX_CARDS = 400          # a results page never legitimately holds more


def _text(node):
    if node is None:
        return ""
    return re.sub(r"\s+", " ", node.get_text(" ", strip=True))


def _is_ad_link(href, ad_re=None):
    """Does this href point at one listing, as opposed to a nav or contact link?

    ``ad_re`` overrides the generic shape for a site whose ad URLs do not carry
    an id or a slug at all: propertyadsja.com links its ads as
    ``propertyadsja.com/QPNV``, a four-character code, which no generic rule can
    tell from a section link - so JM passes its own pattern rather than this
    module guessing.
    """
    if not href:
        return False
    href = str(href)
    if href.startswith(("#", "mailto:", "tel:", "javascript:", "sms:", "data:")):
        return False
    if NON_AD_HOST_RE.search(href):
        return False
    if ad_re is not None:
        return bool(ad_re.search(href))
    if NON_AD_PATH_RE.search(href.split("?")[0]):
        return False
    return bool(_AD_HREF_RE.search(href))


def ad_href(card, ad_re=None):
    """The ad's own URL from inside a card, or None.

    Picks the first link that looks like an ad rather than navigation, which is
    what the ``#<id>`` prefix of the description is built from.
    """
    for a in card.find_all("a", href=True):
        if _is_ad_link(a["href"], ad_re):
            return a["href"]
    return None


def _ad_hrefs(node, ad_re=None):
    """Distinct ad URLs inside a block.

    Distinct matters: a card normally links the same ad twice, once from the
    photo and once from the title, so counting raw <a> tags would reject it.
    """
    out = []
    for a in node.find_all("a", href=True):
        href = str(a["href"]).split("#")[0]
        if _is_ad_link(href, ad_re) and href not in out:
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


def find_cards(soup, price_re=PRICE_RE, require_room=False, room_re=ROOM_RE,
               ad_re=None):
    """Every listing card on the page, as bs4 elements, in document order.

    A card is the smallest ancestor of a price that links to at least one ad, at
    most ``MAX_CARD_ADS`` of them, and is under ``MAX_CARD_CHARS`` of text. The price itself is located by
    ``_price_elements``, which matches an element's whole text rather than a
    single text node - see there for why that distinction decides whether this
    function returns anything at all on a React-rendered page.

    Two things keep this honest. A "Rentals from $500" banner has no ad link of
    its own, so the climb would otherwise run all the way to <body>, which does
    contain ad links - and the whole page would come back as a single card,
    swallowing every real listing. The text cap stops that climb, and a block
    holding more than ``MAX_CARD_ADS`` distinct ads is a grid rather than a card.

    More than one ad link is only tolerated while the block still shows a single
    price: one card, one rent. Two ads and two prices is a grid, which is what
    stops the banner climb in a short page where the text cap alone would not.

    It was exactly ONE ad until 2026-11-29, which was too strict and silently
    threw away every card on two of the six sites: a card on the
    realestate.com.kh / hausples.com.pg platform links the ad, the agent's
    office, WhatsApp, Telegram and a phone number, so it counted as five ads and
    read as a grid. The messaging and agent links are now excluded by
    ``NON_AD_HOST_RE`` and ``NON_AD_PATH_RE``, and a small count of genuine ad
    links is tolerated. Stopping at the FIRST ancestor that holds an ad link
    still keeps the result innermost, so parents and children cannot both be
    returned.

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
            hrefs = _ad_hrefs(node, ad_re)
            if len(hrefs) > MAX_CARD_ADS:
                break                      # a results grid, not a card
            if len(hrefs) > 1 and len(price_re.findall(text)) > 1:
                break                      # several ads AND several prices: a grid
            if hrefs and len(text) >= MIN_CARD_CHARS:
                if not require_room or room_re.search(text):
                    card = node
                break                      # this is the card, or nothing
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


def select_cards(soup, selectors, price_re=PRICE_RE, require_room=False,
                 ad_re=None):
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
    return (find_cards(soup, price_re=price_re, require_room=require_room,
                       ad_re=ad_re), "heuristic")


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


# Text that is on the card but is not about the property, and - this is the
# point - CHANGES while the ad does not. The one-month duplicate check in
# pipeline.load compares the description, so "1 week, 3 days ago" baked into it
# makes the same ad look like a new ad on next week's run. Seen on the live
# realestate.com.kh cards on 2026-11-29: "‹ › 1/3 1 week, 3 days ago Featured
# Price Negotiable $1,900 Brand-New Twin Modern Villa".
_VOLATILE_RE = re.compile(
    r"\b\d+\s*(?:second|minute|hour|day|week|month|year)s?(?:\s*,\s*"
    r"\d+\s*(?:second|minute|hour|day|week|month|year)s?)*\s+ago\b"   # 1 week, 3 days ago
    r"|\bjust\s+now\b|\b(?:yesterday|today)\b"
    r"|[‹›«»]|\b\d{1,2}\s*/\s*\d{1,2}\b(?!\s*(?:m|ft|sq))"          # ‹ › 1/3 carousel
    r"|\b(?:featured|highlighted|promoted|sponsored|premium|urgent|"
    r"new\s+listing|hot\s+deal|verified|360°?)\b",
    re.I)


def describe(card, limit=240):
    """The card's visible text, squeezed, for the description column.

    Carousel counters, "Featured" badges and relative ages are stripped: they
    say nothing about the property and they change on their own, which would
    defeat the one-month duplicate check that compares this text.
    """
    text = _VOLATILE_RE.sub(" ", _text(card))
    return re.sub(r"\s{2,}", " ", text).strip()[:limit]
__CARDS_EOF__

  mkdir -p "$WORK/packages/_helpers"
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

  mkdir -p "$WORK/packages/_helpers"
  cat > "$WORK/packages/_helpers/natscan.py" <<'__NATSCAN_EOF__'
"""One national crawl per run, shared by every active city of that country.

The croatia/oglasnik pattern of 2026-11-11, written down in
``notes/croatia-oglasnik-lessons.md`` and now implemented once instead of per
scraper. It is for portals that have no city in the URL, or a JavaScript-only
city filter: corotos.com.do, propsnoop.com and bettermcrbahamas.com are all like
that.

The shape:
  * crawl the single national rentals list once per run;
  * match each ad to a city from the ad's OWN location text;
  * cache the crawl in ``/tmp/<site_key>_scan.json`` for a few hours, so a dry run
    and the real run - and the three city tasks of one DAG - do not each re-fetch
    the whole site.

That is one polite crawl per run, however many cities are active, which is the
whole point: without the cache, a country with four ScrapeTarget rows would hit
the portal four times over.

The cache is keyed by site and by calendar day, never shared between sites, and a
corrupt or stale file is ignored rather than trusted.
"""
import json
import os
import re
import time

CACHE_DIR = "/tmp"
DEFAULT_TTL_HOURS = 6


def _cache_path(site_key):
    safe = re.sub(r"[^A-Za-z0-9_.-]", "_", str(site_key))
    return os.path.join(CACHE_DIR, f"{safe}_scan.json")


def _read_cache(site_key, ttl_hours):
    path = _cache_path(site_key)
    try:
        age = time.time() - os.path.getmtime(path)
    except OSError:
        return None
    if age > ttl_hours * 3600:
        print(f"scan cache {path} is {age / 3600:.1f} h old (ttl {ttl_hours} h) "
              f"- refetching")
        return None
    try:
        with open(path, encoding="utf-8") as f:
            payload = json.load(f)
    except Exception as e:
        print(f"scan cache {path} unusable ({type(e).__name__}) - refetching")
        return None
    rows = payload.get("rows")
    if not isinstance(rows, list) or not rows:
        return None
    print(f"scan cache {path} hit: {len(rows)} rows, {age / 60:.0f} min old, "
          f"{payload.get('pages')} pages")
    return rows


def _write_cache(site_key, rows, pages, hows):
    path = _cache_path(site_key)
    try:
        tmp = f"{path}.{os.getpid()}.part"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump({"rows": rows, "pages": pages, "hows": hows,
                       "written_at": time.time()}, f)
        os.replace(tmp, path)        # atomic, so a concurrent reader never sees half
        print(f"scan cached to {path}: {len(rows)} rows from {pages} pages")
    except Exception as e:
        print(f"could not write scan cache ({type(e).__name__}) - continuing")


def national_scan(site_key, page_urls, fetch, parse_page, delay=5,
                  ttl_hours=DEFAULT_TTL_HOURS, stop_when_empty=True,
                  page_limit_from=None):
    """Crawl the national list once (or reuse today's cache) and return all rows.

    ``page_urls`` is a callable ``page -> url`` or a finite iterable of urls.
    ``fetch`` is ``url, first -> html or None``.
    ``parse_page`` is ``html -> (rows, n_seen, skipped, how)``.
    ``page_limit_from`` is an optional ``html -> int`` read on page 1, so the crawl
    stops at the site's own last page instead of the hardcoded cap.

    Rows are returned exactly as ``parse_page`` produced them, so each must carry
    whatever location text the caller needs for ``rows_for_city``.
    """
    cached = _read_cache(site_key, ttl_hours)
    if cached is not None:
        return cached

    if callable(page_urls):
        max_pages = 10_000
        urls = None
    else:
        urls = list(page_urls)
        max_pages = len(urls)

    rows, skipped_total, hows = [], {}, {}
    pages_read, limit = 0, max_pages
    for page in range(1, max_pages + 1):
        url = page_urls(page) if urls is None else urls[page - 1]
        html = fetch(url, page == 1)
        if html is None:
            print(f"[page {page}] failed after retries - stopping scan")
            break
        if page == 1 and page_limit_from is not None:
            try:
                site_pages = page_limit_from(html)
            except Exception:
                site_pages = None
            if site_pages:
                limit = min(limit, int(site_pages))
                print(f"site reports {site_pages} pages; reading up to {limit}")

        items, seen, skipped, how = parse_page(html)
        hows[how] = hows.get(how, 0) + 1
        for k, v in (skipped or {}).items():
            skipped_total[k] = skipped_total.get(k, 0) + v
        rows.extend(items)
        pages_read = page
        print(f"[page {page}] via {how} seen={seen} kept={len(items)} "
              f"running total {len(rows)}")
        if stop_when_empty and seen == 0:
            break
        if page >= limit:
            break
        time.sleep(delay)

    print(f"national scan of {site_key}: {len(rows)} rows from {pages_read} "
          f"pages, parser paths {hows}, skipped {skipped_total}")
    if rows:
        _write_cache(site_key, rows, pages_read, hows)
    return rows


def _norm(text):
    """Fold case, accents and punctuation so 'Higüey' matches 'higuey'."""
    import unicodedata
    s = unicodedata.normalize("NFKD", str(text or ""))
    s = "".join(c for c in s if not unicodedata.combining(c))
    return re.sub(r"[^a-z0-9]+", " ", s.lower()).strip()


def rows_for_city(rows, location_ENG, aliases, location_field="_location"):
    """The rows whose own location text matches this city, with ``city`` set.

    ``aliases`` is the ScrapeTarget value: a comma-separated list of the names the
    site uses for this city, e.g. ``"Distrito Nacional, Santo Domingo"``. Matching
    is on normalised whole words, so "Santiago" does not swallow
    "Santiago Rodriguez" unless that is listed too.

    Returns ``(matched_rows, n_considered)``.
    """
    wanted = [_norm(a) for a in str(aliases or "").split(",") if _norm(a)]
    if not wanted:
        wanted = [_norm(location_ENG)]

    out = []
    for row in rows:
        hay = _norm(row.get(location_field, ""))
        if not hay:
            continue
        if any(re.search(rf"(?:^|\s){re.escape(w)}(?:\s|$)", hay) for w in wanted):
            new = dict(row)
            new["city"] = location_ENG.upper()
            new.pop(location_field, None)
            out.append(new)
    print(f"{location_ENG}: {len(out)} of {len(rows)} national rows matched "
          f"{wanted}")
    return out, len(rows)


def strip_location(rows):
    """Drop the helper field before the rows go to parquet."""
    return [{k: v for k, v in r.items() if k != "_location"} for r in rows]
__NATSCAN_EOF__

  mkdir -p "$WORK/packages/_helpers"
  cat > "$WORK/packages/_helpers/nextjs_listings.py" <<'__NEXTJS_EOF__'
"""Shared parser for realestate.com.kh and hausples.com.pg.

The two portals run what looks like the same platform: byte-for-byte the same
``robots.txt`` template (same named-bot block, same ``/api/ /dashboard/ /admin/
/django-admin/ /accounts/ /initiate-chat/ /listings/*/print/`` disallow list),
the same Next.js front end, the same ``/rent/<slug>/?page=N`` URLs, the same
"Found N residential properties for rent in X" header and the same "Page 1 of N"
footer. Observed 2026-11-29.

So one parser, two thin country modules (``cambodia/kh_extr.py`` and
``papua_new_guinea/pg_extr.py``) that supply the currency, the default rental
period and the bounds.

IMPORTANT - what is and is not verified. The page text above was read through a
text-extraction fetch on 2026-11-29: the counts, the field set, the price
formats, the ``?page=N`` paging and the per-district paths are all real. The
markup is NOT: this container cannot reach either host, so no CSS class name
here was ever seen. That is why parsing goes

    __NEXT_DATA__ (markup-independent)  ->  JSON-LD  ->  structure-agnostic cards

and why ``probe()`` exists: run it on the VPS against a saved page and it says
which path fired and what it got, before the DAG is unpaused.
"""
import re

from packages._helpers import cards as C
from packages._helpers import structured as S
from packages._helpers.sizes import SIZE_MAX, SIZE_MIN

# "Found 8,680 residential properties for rent in Phnom Penh"
_TOTAL_RE = re.compile(
    r"found\s+([\d,.\s]+)\s+(?:residential\s+)?propert(?:y|ies)", re.I)
# "Page 1 of 434"
_PAGES_RE = re.compile(r"page\s+\d+\s+of\s+([\d,.\s]+)", re.I)

# A card on these sites shows the type as a heading ("Villa", "Condo",
# "Shophouse"). These ones are not homes.
NON_RESIDENTIAL_RE = re.compile(
    r"\b(land|lot|office|retail|shop\s?space|commercial|warehouse|factory|"
    r"business\s+for\s+sale|hotel|guesthouse\s+business)\b", re.I)

# "For Sale", "For Sale & Rent", "For Sale/Rent": the price shown on these cards
# may be the SALE price, and nothing on the card says which. A $45,000 sale price
# stored as a monthly rent would wreck the median far worse than a few missing
# rentals, so these are dropped and counted. See the module docstring of
# cambodia/kh_extr.py.
FOR_SALE_RE = re.compile(r"for\s+sale", re.I)

# POA / "Price Negotiable" with no number
_NO_PRICE_RE = re.compile(r"\b(poa|price\s+on\s+application|negotiable)\b", re.I)


def total_listings(html):
    """'Found 8,680 residential properties for rent in Phnom Penh' -> 8680."""
    m = _TOTAL_RE.search(html or "")
    return int(S.parse_amount(m.group(1))) if m else None


def last_page(html):
    """'Page 1 of 434' -> 434."""
    m = _PAGES_RE.search(html or "")
    return int(S.parse_amount(m.group(1))) if m else None


# --------------------------------------------------------------- __NEXT_DATA__
#: keys a listing record carries, used to find it by shape rather than by path.
#: The 2026-11-29 probe showed why `all_keys` must stay empty here: this
#: platform's records are keyed `pk`, not `id` - its nested `owners` and
#: `agents` objects use `pk` too - so requiring `id` of every record rejected
#: the one array that holds the listings, and the parser fell through to the
#: markup. The price keys alone are selective enough: the other arrays in the
#: blob are search-form options with nothing but `label` and `value`.
_ANY = ["price", "rent", "priceValue", "displayPrice", "displayRent",
        "rentalPrice", "rentIsDisplayed"]
_ALL = []


def _from_next_data(html):
    blob = S.next_data(html)
    if blob is None:
        return None
    recs = S.find_records(blob, any_keys=_ANY, all_keys=_ALL)
    return recs or None


def _row_from_record(rec, location_ENG, cfg):
    """One __NEXT_DATA__ listing dict -> (row, skip_reason)."""
    title = str(S.get_path(rec, "title", "headline", "name", default="") or "")
    type_text = str(S.get_path(rec, "propertyType", "category", "type",
                               default="") or "")
    blob_text = f"{title} {type_text}"
    if NON_RESIDENTIAL_RE.search(blob_text):
        return None, "non_residential"
    if cfg.get("drop_for_sale") and FOR_SALE_RE.search(blob_text):
        return None, "for_sale_or_mixed"

    # displayRent comes first: on this platform it is the rent as the site
    # prints it ("K4,000/wk", "$1,200"), while displayPrice on a rental card can
    # be the sale price of the same unit
    amount = S.parse_amount(S.get_path(
        rec, "displayRent", "rent", "price", "priceValue", "displayPrice",
        "rentalPrice", "amount"))
    if amount is None:
        return None, "no_price"

    period = (S.get_path(rec, "pricePeriod", "period", "rentalPeriod", "priceType")
              or S.period_from_text(str(S.get_path(
                  rec, "displayRent", "displayPrice", default=""))))
    rent, reason = S.to_monthly(amount, period, default_period=cfg["default_period"])
    if rent is None:
        return None, reason

    bedrooms = S.get_path(rec, "bedrooms", "beds", "numberOfRooms", "bedroom")
    rooms = S.rooms_from_bedrooms(bedrooms, blob_text)
    if rooms is None:
        return None, "no_bedrooms"

    size = S.parse_area_sqm(S.get_path(
        rec, "floorArea", "area", "size", "landArea", "builtUpArea"))
    if size is not None and not (SIZE_MIN <= size <= SIZE_MAX):
        size = None                   # a typo or a land area, not a floor size

    slug = str(S.get_path(rec, "slug", "url", "link", "path", default="") or "")
    ad_id = S.get_path(rec, "id", "pk", "listingId") or C.listing_id(slug)
    location = str(S.get_path(rec, "location", "address", "area", "district",
                              "suburb", "commune", default="") or "")
    desc = " | ".join(p for p in (f"#{ad_id}" if ad_id else "", title,
                                  type_text, location) if p)
    return {
        "city": location_ENG.upper(),
        "description": (desc or "no description")[:1000],
        "rent": rent,
        "rooms": rooms,
        "size": size,
        "other_cost": 0,
    }, None


# ------------------------------------------------------------------- card path
def _row_from_card(card, location_ENG, cfg):
    text = C.describe(card, limit=600)
    if NON_RESIDENTIAL_RE.search(text):
        return None, "non_residential"
    if cfg.get("drop_for_sale") and FOR_SALE_RE.search(text):
        return None, "for_sale_or_mixed"

    price_text = C.field(card, cfg["price_re"])
    if not price_text:
        return None, "poa_or_no_price" if _NO_PRICE_RE.search(text) else "no_price"
    amount = S.parse_amount(price_text)
    if amount is None:
        return None, "unparseable_price"

    rent, reason = S.to_monthly(
        amount, S.period_from_text(price_text) or S.period_from_text(text),
        default_period=cfg["default_period"])
    if rent is None:
        return None, reason

    beds = C.field(card, r"(\d+)\s*(?:bed(?:room)?s?|bd\b|br\b)")
    rooms = S.rooms_from_bedrooms(beds, text)
    if rooms is None:
        return None, "no_bedrooms"

    size = S.parse_area_sqm(text)
    if size is not None and not (SIZE_MIN <= size <= SIZE_MAX):
        size = None                   # let fill_sizes infer rather than drop the ad
    href = C.ad_href(card) or ""
    ad_id = C.listing_id(href)
    # A /new-developments/ card is one unit type in a building the developer is
    # letting, not a single ad - usually serviced or luxury, which pulls a
    # city median up. It carries a real bedroom count, a real size and a real
    # rent, so it is kept rather than thrown away, but it is marked so the rows
    # can be told apart later. Port Moresby's first page is mostly these.
    project = "/new-developments/" in href
    desc = f"#{ad_id} | {text}" if ad_id else text
    if project:
        desc = f"[project] {desc}"
    return {
        "city": location_ENG.upper(),
        "description": desc[:1000],
        "rent": rent,
        "rooms": rooms,
        "size": size,
        "other_cost": 0,
    }, None


# ----------------------------------------------------------------------- entry
def parse_page(html, location_ENG, cfg):
    """A results page -> (rows, n_seen, skipped, how).

    ``how`` is "next_data", "json_ld" or the card path used, so the run log says
    which parser actually fired - the thing that cannot be known before the
    scraper first runs against the real site.
    """
    from bs4 import BeautifulSoup

    rows, skipped = [], {}

    records = _from_next_data(html)
    if records:
        for rec in records:
            row, reason = _row_from_record(rec, location_ENG, cfg)
            (rows.append(row) if row else
             skipped.__setitem__(reason, skipped.get(reason, 0) + 1))
        if rows:
            return rows, len(records), skipped, "next_data"

    blocks = S.json_ld(html)
    offers = [b for b in blocks
              if str(b.get("@type", "")).lower() in
              ("apartment", "house", "residence", "singlefamilyresidence",
               "product", "offer", "realestatelisting")]
    if len(offers) >= 2:
        rows, skipped = [], {}
        for rec in offers:
            row, reason = _row_from_record(rec, location_ENG, cfg)
            (rows.append(row) if row else
             skipped.__setitem__(reason, skipped.get(reason, 0) + 1))
        if rows:
            return rows, len(offers), skipped, "json_ld"

    soup = BeautifulSoup(html, "html.parser")
    found, how = C.select_cards(soup, cfg.get("card_selectors", ()),
                                price_re=cfg["price_re"], require_room=False)
    rows, skipped = [], {}
    for card in found:
        row, reason = _row_from_card(card, location_ENG, cfg)
        (rows.append(row) if row else
         skipped.__setitem__(reason, skipped.get(reason, 0) + 1))
    return rows, len(found), skipped, f"cards:{how}"


def probe(html, location_ENG, cfg):
    """What this page would yield, for the VPS probe phase. Never raises."""
    out = {
        "chars": len(html or ""),
        "has_next_data": S.next_data(html) is not None,
        "json_ld_blocks": len(S.json_ld(html)),
        "total_listings": total_listings(html),
        "last_page": last_page(html),
    }
    try:
        rows, seen, skipped, how = parse_page(html, location_ENG, cfg)
        out.update(how=how, seen=seen, kept=len(rows), skipped=skipped,
                   sample=rows[:3])
    except Exception as e:
        out.update(error=f"{type(e).__name__}: {e}")
    return out
__NEXTJS_EOF__

  mkdir -p "$WORK/packages/cambodia"
  cat > "$WORK/packages/cambodia/kh_extr.py" <<'__KH_EXTR_EOF__'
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
__KH_EXTR_EOF__

  mkdir -p "$WORK/packages/papua_new_guinea"
  cat > "$WORK/packages/papua_new_guinea/pg_extr.py" <<'__PG_EXTR_EOF__'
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
__PG_EXTR_EOF__

  mkdir -p "$WORK/packages/dominican_republic"
  cat > "$WORK/packages/dominican_republic/do_extr.py" <<'__DO_EXTR_EOF__'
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
__DO_EXTR_EOF__

  mkdir -p "$WORK/packages/bahamas"
  cat > "$WORK/packages/bahamas/bs_extr.py" <<'__BS_EXTR_EOF__'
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
__BS_EXTR_EOF__

  mkdir -p "$WORK/packages/jamaica"
  cat > "$WORK/packages/jamaica/jm_extr.py" <<'__JM_EXTR_EOF__'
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
__JM_EXTR_EOF__

  mkdir -p "$WORK/packages/trinidad_tobago"
  cat > "$WORK/packages/trinidad_tobago/tt_extr.py" <<'__TT_EXTR_EOF__'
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
__TT_EXTR_EOF__

  mkdir -p "$WORK/."
  cat > "$WORK/KH_combined.py" <<'__KH_DAG_EOF__'
from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from datetime import datetime
from packages.cambodia import kh_extr as extractor
from packages._helpers.targets import apply_targets

# Locations come from the admin's ScrapeTarget rows, not from the dict in the
# extractor. apply_targets returns "db" when the snapshot was applied and
# "fallback" when it used the hardcoded dict - printed so a run says which.
TARGETS_SOURCE = apply_targets(extractor, "KH")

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
__KH_DAG_EOF__

  mkdir -p "$WORK/."
  cat > "$WORK/PG_combined.py" <<'__PG_DAG_EOF__'
from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from datetime import datetime
from packages.papua_new_guinea import pg_extr as extractor
from packages._helpers.targets import apply_targets

# Locations come from the admin's ScrapeTarget rows, not from the dict in the
# extractor. apply_targets returns "db" when the snapshot was applied and
# "fallback" when it used the hardcoded dict - printed so a run says which.
TARGETS_SOURCE = apply_targets(extractor, "PG")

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
__PG_DAG_EOF__

  mkdir -p "$WORK/."
  cat > "$WORK/DO_combined.py" <<'__DO_DAG_EOF__'
from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from datetime import datetime
from packages.dominican_republic import do_extr as extractor
from packages._helpers.targets import apply_targets

# Locations come from the admin's ScrapeTarget rows, not from the dict in the
# extractor. apply_targets returns "db" when the snapshot was applied and
# "fallback" when it used the hardcoded dict - printed so a run says which.
TARGETS_SOURCE = apply_targets(extractor, "DO")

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
__DO_DAG_EOF__

  mkdir -p "$WORK/."
  cat > "$WORK/BS_combined.py" <<'__BS_DAG_EOF__'
from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from datetime import datetime
from packages.bahamas import bs_extr as extractor
from packages._helpers.targets import apply_targets

# Locations come from the admin's ScrapeTarget rows, not from the dict in the
# extractor. apply_targets returns "db" when the snapshot was applied and
# "fallback" when it used the hardcoded dict - printed so a run says which.
TARGETS_SOURCE = apply_targets(extractor, "BS")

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
__BS_DAG_EOF__

  mkdir -p "$WORK/."
  cat > "$WORK/JM_combined.py" <<'__JM_DAG_EOF__'
from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from datetime import datetime
from packages.jamaica import jm_extr as extractor
from packages._helpers.targets import apply_targets

# Locations come from the admin's ScrapeTarget rows, not from the dict in the
# extractor. apply_targets returns "db" when the snapshot was applied and
# "fallback" when it used the hardcoded dict - printed so a run says which.
TARGETS_SOURCE = apply_targets(extractor, "JM")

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
__JM_DAG_EOF__

  mkdir -p "$WORK/."
  cat > "$WORK/TT_combined.py" <<'__TT_DAG_EOF__'
from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from datetime import datetime
from packages.trinidad_tobago import tt_extr as extractor
from packages._helpers.targets import apply_targets

# Locations come from the admin's ScrapeTarget rows, not from the dict in the
# extractor. apply_targets returns "db" when the snapshot was applied and
# "fallback" when it used the hardcoded dict - printed so a run says which.
TARGETS_SOURCE = apply_targets(extractor, "TT")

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
__TT_DAG_EOF__

  mkdir -p "$WORK/tools"
  cat > "$WORK/tools/probe_new_scrapers.py" <<'__PROBE_TOOL_EOF__'
#!/usr/bin/env python3
"""Probe the six new portals from the VPS and say what each parser actually got.

This is the missing verification step for the 2026-11-29 nine-country build. The
container those scrapers were written in cannot reach any of the six hosts, so
every CSS selector in them is a guess and the parsers fall back to a
structure-agnostic card finder. This script answers, against the real pages:

  * does the path we intend to use actually come back 200, or an anti-bot page?
  * is the listing data in __NEXT_DATA__, in JSON-LD, or only in the markup?
  * which parser path fires, and how many cards does it find per page?
  * do the rents, rooms and sizes it extracts look like real local prices?

Run it BEFORE unpausing anything. If a scraper reports kept=0, or a median that
is obviously wrong for the city, fix the parser - do not unpause.

Usage, on the VPS, from the dags directory:

    cd ~/airflow/dags
    ~/airflow/bin/python tools/probe_new_scrapers.py              # all six
    ~/airflow/bin/python tools/probe_new_scrapers.py KH PG        # just some
    ~/airflow/bin/python tools/probe_new_scrapers.py --save /tmp/probe
    ~/airflow/bin/python tools/probe_new_scrapers.py --file /tmp/probe/KH.html KH
    ~/airflow/bin/python tools/probe_new_scrapers.py --diagnose KH   # what IS on it
    ~/airflow/bin/python tools/probe_new_scrapers.py --robots     # robots only
    ~/airflow/bin/python tools/probe_new_scrapers.py --azerbaijan # bina.az check

It only ever GETs the listing path each scraper is written to use, one page per
site, and it never writes to the database.
"""
import argparse
import json
import os
import re
import sys
import urllib.request

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

UA = ("Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) "
      "Chrome/124.0 Safari/537.36")

#: code -> (module path, page-1 URL, the robots path to check, locale)
SITES = {
    "KH": ("packages.cambodia.kh_extr",
           "https://www.realestate.com.kh/rent/phnom-penh/",
           "/rent/phnom-penh/", "en-US"),
    "PG": ("packages.papua_new_guinea.pg_extr",
           "https://www.hausples.com.pg/rent/port-moresby/",
           "/rent/port-moresby/", "en-AU"),
    "DO": ("packages.dominican_republic.do_extr",
           "https://www.corotos.com.do/sc/inmuebles-en-alquiler/apartamentos",
           "/sc/inmuebles-en-alquiler/apartamentos", "es-DO"),
    "TT": ("packages.trinidad_tobago.tt_extr",
           "https://propsnoop.com/action/for-rent/",
           "/action/for-rent/", "en-TT"),
    "BS": ("packages.bahamas.bs_extr",
           "https://www.bettermcrbahamas.com/rentals/bhs/list-view/",
           "/rentals/bhs/list-view/", "en-BS"),
    "JM": ("packages.jamaica.jm_extr",
           "https://www.propertyadsja.com/search.asp?SearchParish=1"
           "&SearchListingType=2&SearchPropertyType=1",
           "/search.asp", "en-JM"),
}

#: Azerbaijan was reported BLOCKED on 2026-11-29: arenda.az disallows its only
#: listing path (/filtirli-axtaris/), and bina.az and tap.az refused every fetch
#: from the research container - which may have been about that container's IP
#: rather than about us. These two URLs are here so the VPS can settle it. If
#: bina.az answers 200 from the VPS and its robots.txt allows the rent path, an
#: AZ_BINA scraper becomes worth building (the existing AZ scraper reads
#: gunlukevler.az, a DAILY-let site, and multiplies by 30).
AZ_CHECKS = [
    "https://bina.az/robots.txt",
    "https://www.bina.az/robots.txt",
    "https://tap.az/robots.txt",
    "https://arenda.az/robots.txt",
    "https://bina.az/kiraye/menziller",
]


def get(url, timeout=40):
    """Plain GET. Returns (status, body_text, error)."""
    req = urllib.request.Request(url, headers={
        "User-Agent": UA,
        "Accept": "text/html,application/xhtml+xml,text/plain,*/*",
        "Accept-Language": "en;q=0.9",
    })
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            body = r.read().decode("utf-8", "replace")
            return r.status, body, None
    except Exception as e:
        code = getattr(e, "code", None)
        return code, "", f"{type(e).__name__}: {e}"


BLOCK_TITLES = ("just a moment", "attention required", "access denied",
                "security check", "verifying you are human", "ddos-guard",
                "are you a robot", "captcha")


def looks_blocked(html):
    m = re.search(r"<title[^>]*>(.*?)</title>", html or "", re.I | re.S)
    title = (m.group(1) if m else "").strip().lower()[:120]
    hit = [b for b in BLOCK_TITLES if b in title]
    return (title, hit)


# ------------------------------------------------------------------- robots
def robots_report(code):
    module, url, path, _ = SITES[code]
    host = re.match(r"(https?://[^/]+)", url).group(1)
    status, body, err = get(f"{host}/robots.txt")
    print(f"\n--- {code}  {host}/robots.txt")
    if err:
        print(f"    FETCH FAILED  {err}")
        print(f"    cannot confirm the rules from here; do NOT unpause {code} "
              f"until robots.txt has been read")
        return
    print(f"    status {status}, {len(body)} bytes")

    # the rules that apply to User-agent: * only
    star, current = [], None
    for line in body.splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        key, _, value = line.partition(":")
        key, value = key.strip().lower(), value.strip()
        if key == "user-agent":
            current = value
        elif current == "*" and key in ("disallow", "allow", "crawl-delay"):
            star.append((key, value))

    delays = [v for k, v in star if k == "crawl-delay"]
    if delays:
        print(f"    Crawl-delay: {delays[0]}  <-- the scraper must sleep at least this")
    hits = []
    for key, value in star:
        if key != "disallow" or not value:
            continue
        pattern = "^" + re.escape(value).replace(r"\*", ".*")
        if re.match(pattern, path):
            hits.append(value)
    print(f"    checking our path {path!r} against {len(star)} rules for '*'")
    if hits:
        print(f"    *** DISALLOWED by {hits} - this scraper must not run ***")
    else:
        print(f"    OK: not disallowed for User-agent: *")


# -------------------------------------------------------------------- probe
def probe(code, html, label):
    module_path, url, _, _ = SITES[code]
    __import__(module_path)
    mod = sys.modules[module_path]

    print(f"\n=== {code}  ({label})")
    title, blocked = looks_blocked(html)
    print(f"    {len(html)} bytes, <title> {title!r}")
    if blocked:
        print(f"    *** looks like an anti-bot page ({blocked}) - stop here, do "
              f"not try to evade it ***")
        return

    from packages._helpers import structured as S
    nd = S.next_data(html)
    ld = S.json_ld(html)
    print(f"    __NEXT_DATA__: {'present' if nd else 'absent'}   "
          f"JSON-LD blocks: {len(ld)}")

    if code in ("KH", "PG"):
        from packages._helpers import nextjs_listings as NL
        print(f"    site total: {NL.total_listings(html)}   "
              f"last page: {NL.last_page(html)}")
        rows, seen, skipped, how = NL.parse_page(html, "Probe", mod.CFG)
    elif code == "JM":
        print(f"    site total: {mod.total_listings(html)}")
        rows, seen, skipped, how = mod.parse_page(html, "Probe", 155.0)
    elif code == "DO":
        rows, seen, skipped, how = mod._parse_page_factory(62.0, {})(html)
    elif code == "TT":
        rows, seen, skipped, how = mod._parse_page_factory(6.8, {})(html)
    else:
        rows, seen, skipped, how = mod._parse_page(html)

    print(f"    parser path: {how}")
    print(f"    cards seen: {seen}   rows kept: {len(rows)}   skipped: {skipped}")
    if not rows and len(html) < 20000:
        # bettermcrbahamas.com answers a plain GET with 2.5 KB, status 202, no
        # title and no links at all. That is a challenge or a JS shell, not a
        # thin results page, and no parser fix can help it.
        links = html.count("<a ")
        print(f"    *** this is not a results page: {len(html):,} bytes, "
              f"{links} <a> tags. A plain GET cannot read this site - the page "
              f"is a challenge or a JS shell. Nothing to fix in the parser; the "
              f"only thing that might read it is the stealth browser the "
              f"scrapers themselves use, which dry-test exercises. ***")
        return
    if not rows:
        print(f"    *** kept 0 rows. The parser does not understand this page. "
              f"Fix {module_path} before unpausing. ***")
        return

    rents = sorted(r["rent"] for r in rows)
    sizes = [r["size"] for r in rows if r.get("size")]
    mid = rents[len(rents) // 2]
    print(f"    rent on this page: min {rents[0]:,.0f}  median {mid:,.0f}  "
          f"max {rents[-1]:,.0f}  ({mod.CURRENCY})")
    print(f"    bounds are {mod.RENT_MIN:,}-{mod.RENT_MAX:,}; "
          f"{sum(1 for r in rents if not mod.RENT_MIN <= r <= mod.RENT_MAX)} "
          f"of {len(rents)} rows fall outside and would be dropped")
    print(f"    real sizes on the card: {len(sizes)} of {len(rows)}"
          + (f", median {sorted(sizes)[len(sizes) // 2]:,.0f} m2" if sizes else ""))
    print(f"    rooms seen: "
          f"{sorted({r['rooms'] for r in rows})}")
    # 170 characters, not 90: the rental PERIOD is the highest-risk field in this
    # batch (PG is weekly, BS mixes daily in) and it is only visible in the card
    # text, so the sample has to be long enough to show "K4,000/wk".
    for row in rows[:4]:
        print(f"      rent={row['rent']:>12,.0f}  rooms={row['rooms']}  "
              f"size={row['size']}")
        print(f"            {row['description'][:170]!r}")


# ----------------------------------------------------------------- diagnose
def _walk(blob, path="", depth=0, out=None):
    """Every list-of-dicts in a JSON blob, with where it is and what keys it has."""
    if out is None:
        out = []
    if depth > 9:
        return out
    if isinstance(blob, list):
        dicts = [x for x in blob if isinstance(x, dict)]
        if len(dicts) >= 2:
            keys = sorted({k for d in dicts[:5] for k in d})
            out.append((path or "[]", len(blob), keys))
        for i, item in enumerate(blob[:3]):
            _walk(item, f"{path}[{i}]", depth + 1, out)
    elif isinstance(blob, dict):
        for key, value in blob.items():
            _walk(value, f"{path}.{key}" if path else key, depth + 1, out)
    return out


def diagnose(code, html, label):
    """Say what is actually in the page, so the parser can be fixed from facts.

    `probe` answers "did it work". This answers "what is there", which is what
    you need when probe says kept=0: where the listing data lives, how the price
    is marked up, and what the block around it looks like.
    """
    module_path, _, _, _ = SITES[code]
    __import__(module_path)
    mod = sys.modules[module_path]
    from packages._helpers import cards as C, structured as S
    from bs4 import BeautifulSoup

    print(f"\n=== {code} DIAGNOSE  ({label})")
    title, blocked = looks_blocked(html)
    print(f"    {len(html):,} bytes, <title> {title!r}")
    if blocked:
        print(f"    *** anti-bot page ({blocked}) - nothing below is meaningful ***")
        return

    nd = S.next_data(html)
    print(f"\n    __NEXT_DATA__: {'present' if nd else 'absent'}")
    if nd:
        print(f"      top-level keys: {sorted(nd)}")
        for path, n, keys in _walk(nd)[:12]:
            print(f"      {n:>5} items at {path}")
            print(f"            keys: {keys[:18]}")
    ld = S.json_ld(html)
    print(f"    JSON-LD blocks: {len(ld)}")
    for block in ld[:6]:
        if isinstance(block, dict):
            print(f"      @type={block.get('@type')!r} keys={sorted(block)[:14]}")

    price_re = getattr(mod, "PRICE_RE", C.PRICE_RE)
    print(f"\n    price pattern in use: {price_re.pattern[:90]}")
    raw = price_re.findall(re.sub(r"<[^>]+>", " ", html))
    print(f"    raw text matches for it, tags stripped: {len(raw)}")
    print(f"      first few: {raw[:8]}")

    soup = BeautifulSoup(html, "html.parser")
    nodes = soup.find_all(string=price_re)
    anchors = C._price_elements(soup, price_re)
    print(f"    matching single TEXT NODES: {len(nodes)}   "
          f"matching ELEMENTS: {len(anchors)}")
    if nodes == [] and anchors:
        print(f"      (the price is split across text nodes - element matching "
              f"is what finds it)")

    links = soup.find_all("a", href=True)
    ad = [a for a in links if C._is_ad_link(a['href'])]
    print(f"\n    <a href> count: {len(links)}, of which look like an ad: {len(ad)}")
    shapes = {}
    for a in links:
        shape = re.sub(r"\d+", "N", str(a["href"]).split("?")[0])[:70]
        shapes[shape] = shapes.get(shape, 0) + 1
    for shape, n in sorted(shapes.items(), key=lambda kv: -kv[1])[:12]:
        mark = "ad" if C._is_ad_link(shape.replace("N", "123456")) else "  "
        print(f"      {n:>4} {mark} {shape}")

    print(f"\n    the climb from the first few prices - this is what find_cards does")
    for anchor in anchors[:3]:
        print(f"      price block <{anchor.name} class={anchor.get('class')}> "
              f"{C._text(anchor)[:60]!r}")
        node = anchor
        for step in range(7):
            node = node.parent
            if node is None or node.name in (None, "html"):
                break
            text = C._text(node)
            hrefs = C._ad_hrefs(node)
            verdict = ("TOO LONG, climb stops" if len(text) > C.MAX_CARD_CHARS
                       else "a grid, climb stops" if len(hrefs) > 1
                       else "CARD" if hrefs else "no ad link yet, keep climbing")
            print(f"        +{step + 1} <{node.name} class={str(node.get('class'))[:40]}> "
                  f"chars={len(text)} ads={len(hrefs)}  {verdict}")
            if verdict != "no ad link yet, keep climbing":
                break

    classes = {}
    for el in soup.find_all(True):
        for cls in el.get("class") or ():
            if re.search(r"card|list|item|prop|result|ad|tile", cls, re.I):
                classes[cls] = classes.get(cls, 0) + 1
    print(f"\n    card-ish class names, most common first")
    for cls, n in sorted(classes.items(), key=lambda kv: -kv[1])[:15]:
        print(f"      {n:>4}  .{cls}")
    print(f"\n    CARD_SELECTORS this scraper guesses: "
          f"{getattr(mod, 'CARD_SELECTORS', ())}")
    for sel in getattr(mod, "CARD_SELECTORS", ()) or ():
        try:
            n = len(soup.select(sel))
        except Exception as e:
            n = f"bad selector: {e}"
        print(f"      {sel!r} matches {n}")


def main():
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("codes", nargs="*", help="which scrapers (default: all six)")
    ap.add_argument("--save", metavar="DIR",
                    help="write each fetched page to DIR/<CODE>.html")
    ap.add_argument("--file", metavar="PATH",
                    help="parse this saved file instead of fetching (one code)")
    ap.add_argument("--diagnose", action="store_true",
                    help="do not judge the page, describe it: where the listing "
                         "data lives, how the price is marked up, and what the "
                         "block around it looks like. Use this when probe says "
                         "kept=0")
    ap.add_argument("--robots", action="store_true",
                    help="only check robots.txt for each site")
    ap.add_argument("--azerbaijan", action="store_true",
                    help="probe the Azerbaijani sources that could not be "
                         "verified from the build container")
    args = ap.parse_args()

    codes = [c.upper() for c in args.codes] or list(SITES)
    bad = [c for c in codes if c not in SITES]
    if bad:
        sys.exit(f"unknown code(s) {bad}; known: {sorted(SITES)}")

    if args.azerbaijan:
        print("Azerbaijan sources - reported blocked/unverified on 2026-11-29")
        for url in AZ_CHECKS:
            status, body, err = get(url)
            title, blocked = looks_blocked(body)
            print(f"\n  {url}")
            print(f"    status {status}  {len(body)} bytes  err={err}")
            if body and url.endswith("robots.txt"):
                dis = [l.strip() for l in body.splitlines()
                       if l.strip().lower().startswith("disallow")]
                print(f"    {len(dis)} Disallow lines; first few: {dis[:6]}")
            elif body:
                print(f"    <title> {title!r}  anti-bot hit: {blocked}")
        return

    if args.robots:
        for code in codes:
            robots_report(code)
        return

    if args.file:
        if len(codes) != 1:
            sys.exit("--file needs exactly one code")
        with open(args.file, encoding="utf-8", errors="replace") as f:
            html = f.read()
        if args.diagnose:
            diagnose(codes[0], html, f"saved {args.file}")
        else:
            probe(codes[0], html, f"saved {args.file}")
        return

    if args.save:
        os.makedirs(args.save, exist_ok=True)

    for code in codes:
        robots_report(code)
        _, url, _, _ = SITES[code]
        status, body, err = get(url)
        if err or not body:
            print(f"\n=== {code}  FETCH FAILED  status={status}  {err}")
            print(f"    the VPS could not read {url}")
            print(f"    try again through the proxy pool: the scrapers use "
                  f"packages/_helpers/stealth.py, not a plain GET like this")
            continue
        if args.save:
            path = os.path.join(args.save, f"{code}.html")
            with open(path, "w", encoding="utf-8") as f:
                f.write(body)
            print(f"\n    saved {len(body)} bytes to {path}")
        if args.diagnose:
            diagnose(code, body, f"live, status {status}")
        else:
            probe(code, body, f"live, status {status}")

    print("\nDone. A scraper that reported kept=0, an anti-bot page, or a median "
          "that is wrong for the city is NOT ready to unpause.")


if __name__ == "__main__":
    main()
__PROBE_TOOL_EOF__

  mkdir -p "$WORK/tests_9countries"
  cat > "$WORK/tests_9countries/test_helpers.py" <<'__TEST_HELPERS_EOF__'
"""Offline tests for packages/_helpers/structured.py and cards.py.

Run: python3 -I -m pytest test_helpers.py -q
No network, no Airflow, no database.
"""
import re

from packages._helpers import cards, structured as st


# ------------------------------------------------------------------ structured
def test_parse_amount_thousands_and_decimal_conventions():
    assert st.parse_amount("$1,900") == 1900.0
    assert st.parse_amount("K4,000/wk") == 4000.0
    assert st.parse_amount("RD$ 35,000/Mes") == 35000.0
    assert st.parse_amount("US$ 1.250,50") == 1250.5      # comma as decimal mark
    assert st.parse_amount("TTD 6,500.75/month") == 6500.75
    assert st.parse_amount("1 200 000") == 1200000.0      # space separator
    assert st.parse_amount(1350) == 1350.0
    assert st.parse_amount("POA") is None
    assert st.parse_amount("") is None
    assert st.parse_amount(None) is None
    assert st.parse_amount("0") is None


def test_parse_amount_does_not_eat_a_real_thousands_group():
    # "35,000" must not become 35.0 just because 3 digits follow the comma
    assert st.parse_amount("35,000") == 35000.0
    assert st.parse_amount("1.200") == 1200.0


def test_parse_area_sqm_units():
    assert st.parse_area_sqm("184m²") == 184.0
    assert st.parse_area_sqm("240 m2") == 240.0
    assert st.parse_area_sqm("97 sqm") == 97.0
    assert st.parse_area_sqm("1,200 sqft") == 111.5       # 1200 * 0.092903
    assert st.parse_area_sqm("7200.00 ft2") == 668.9
    assert st.parse_area_sqm("4,900 sq. ft.") == 455.2
    assert st.parse_area_sqm("no area here") is None
    assert st.parse_area_sqm(None) is None


def test_parse_area_prefers_sqm_when_card_has_both():
    assert st.parse_area_sqm("91m² / 980 sq ft") == 91.0


def test_period_from_text():
    assert st.period_from_text("K4,000/wk") == "wk"
    assert st.period_from_text("US$ 850/Mes") is None     # Spanish, handled by caller
    assert st.period_from_text("TTD 6,500/month") == "month"
    assert st.period_from_text("JMD$170K p.m.") == "pm"
    assert st.period_from_text("$32,000 Daily") == "daily"
    assert st.period_from_text("$50,000 Monthly") == "monthly"
    assert st.period_from_text("400 EUR / muaj") is None
    assert st.period_from_text("per night") == "night"
    assert st.period_from_text("") is None


def test_to_monthly_converts_week_and_year():
    monthly, reason = st.to_monthly(4000, "wk")
    assert reason is None
    assert round(monthly) == 17333                        # 4000 * 52/12
    monthly, reason = st.to_monthly(120000, "year")
    assert reason is None
    assert round(monthly) == 10000
    assert st.to_monthly(2500, "month") == (2500.0, None)


def test_to_monthly_refuses_short_let_and_unknown():
    assert st.to_monthly(50, "daily") == (None, "short_let")
    assert st.to_monthly(50, "night") == (None, "short_let")
    assert st.to_monthly(50, "per night") == (None, "short_let")
    assert st.to_monthly(1000, None) == (None, "unknown_period")
    assert st.to_monthly(1000, "per fortnight-ish") == (None, "unknown_period")
    assert st.to_monthly("abc", "month") == (None, "unparseable_amount")
    assert st.to_monthly(-5, "month") == (None, "unparseable_amount")


def test_to_monthly_uses_default_period_when_card_shows_none():
    assert st.to_monthly(42000, None, default_period="month") == (42000.0, None)
    # an explicit daily beats the monthly default -- the AZ x30 bug
    assert st.to_monthly(50, "daily", default_period="month") == (None, "short_let")


def test_next_data_and_json_ld():
    html = """
    <html><head>
    <script type="application/ld+json">{"@type":"Offer","price":"1900"}</script>
    <script type="application/ld+json">
      {"@graph":[{"@type":"Apartment","numberOfRooms":2},{"@type":"Place"}]}
    </script>
    </head><body>
    <script id="__NEXT_DATA__" type="application/json">{"props":{"a":1}}</script>
    </body></html>
    """
    assert st.next_data(html) == {"props": {"a": 1}}
    blocks = st.json_ld(html)
    assert {"@type": "Offer", "price": "1900"} in blocks
    assert any(b.get("numberOfRooms") == 2 for b in blocks)
    assert st.next_data("<html></html>") is None
    assert st.json_ld("<html></html>") == []


def test_broken_json_never_raises():
    assert st.next_data('<script id="__NEXT_DATA__">{not json</script>') is None
    assert st.json_ld('<script type="application/ld+json">{oops</script>') == []


def test_find_records_picks_the_listing_array_by_shape():
    blob = {
        "props": {"pageProps": {
            "breadcrumb": [{"name": "Rent", "url": "/rent/"}],
            "searchResult": {"hits": [
                {"id": 1, "price": 1900, "bedrooms": 4, "area": 184},
                {"id": 2, "price": 1250, "bedrooms": 4, "area": 240},
                {"id": 3, "price": 1300, "bedrooms": 5, "area": 250},
            ]},
        }}
    }
    recs = st.find_records(blob, any_keys=["price", "rent"], all_keys=["id"])
    assert len(recs) == 3
    assert recs[0]["price"] == 1900


def test_find_records_ignores_short_lists_and_spelling():
    blob = {"a": {"items": [
        {"ID": 1, "Price": 10, "Number_Of_Rooms": 2},
        {"ID": 2, "Price": 20, "Number_Of_Rooms": 3},
    ]}}
    recs = st.find_records(blob, any_keys=["numberOfRooms"], all_keys=["id"])
    assert len(recs) == 2
    # a single-element list is not a results grid
    assert st.find_records({"x": [{"id": 1, "price": 2}]},
                           any_keys=["price"], min_items=2) == []


def test_get_path_spelling_and_nesting():
    card = {"Price": {"amount": 850, "currency": "USD"}, "number_of_rooms": 2}
    assert st.get_path(card, "numberOfRooms") == 2
    assert st.get_path(card, "amount") == 850          # one level in
    assert st.get_path(card, "nope", default="x") == "x"


# ----------------------------------------------------------------------- cards
PAGE = """
<html><body>
<div class="banner">Rentals from $500 - no link here</div>
<ul>
  <li class="x"><a href="/listing/104821-two-bed-flat">Two bed flat</a>
      <span>US$ 850/Mes</span><span>2 Habitaciones</span><span>69 Mt2</span></li>
  <li class="x"><a href="/listing/104822-one-bed-flat">One bed flat</a>
      <span>RD$ 35,000/Mes</span><span>1 Habitaciones</span><span>45 Mt2</span></li>
  <li class="x"><a href="/listing/104823-studio">Studio</a>
      <span>US$ 745/Mes</span><span>1 Habitaciones</span></li>
</ul>
<a href="/about-us">About</a>
</body></html>
"""


def _soup(html):
    from bs4 import BeautifulSoup
    return BeautifulSoup(html, "html.parser")


def test_find_cards_finds_each_ad_once():
    found = cards.find_cards(_soup(PAGE))
    assert len(found) == 3
    texts = [cards.describe(c) for c in found]
    assert any("850" in t for t in texts)
    assert all("About" not in t for t in texts)


def test_find_cards_skips_a_price_with_no_ad_link():
    html = '<div>Rentals from $500</div><a href="/nav">x</a>'
    assert cards.find_cards(_soup(html)) == []


def test_find_cards_does_not_return_nested_duplicates():
    html = """<div class="outer"><div class="inner">
      <a href="/listing/999111">Flat</a><span>$1,200/month</span><span>2 bed</span>
    </div></div>"""
    found = cards.find_cards(_soup(html))
    assert len(found) == 1


def test_require_room_drops_a_priced_block_with_no_bedrooms():
    html = """<li><a href="/listing/555222">Parking space</a>
              <span>$300/month</span></li>"""
    assert cards.find_cards(_soup(html), require_room=True) == []
    assert len(cards.find_cards(_soup(html), require_room=False)) == 1


def test_select_cards_uses_selector_then_falls_back():
    soup = _soup(PAGE)
    found, how = cards.select_cards(soup, ("li.x",))
    assert how == "li.x" and len(found) == 3
    # a selector that matches nothing priced is rejected, heuristic takes over
    found, how = cards.select_cards(soup, ("div.nope", "a[href='/about-us']"))
    assert how == "heuristic" and len(found) == 3


def test_ad_href_and_listing_id():
    soup = _soup(PAGE)
    card = cards.find_cards(soup)[0]
    href = cards.ad_href(card)
    assert href == "/listing/104821-two-bed-flat"
    assert cards.listing_id(href) == "104821"
    assert cards.listing_id("/apartamentos-alquiler-malecon/1457529/") == "1457529"
    assert cards.listing_id("/rent/some-very-long-slug-name-here") == \
        "some-very-long-slug-name-here"
    assert cards.listing_id(None) is None


def test_ad_href_ignores_nav_and_tel_links():
    html = """<li><a href="#">x</a><a href="tel:12345">call</a>
              <a href="/listing/777888">Flat</a><span>$900/month</span></li>"""
    card = cards.find_cards(_soup(html))[0]
    assert cards.ad_href(card) == "/listing/777888"


def test_field_reads_values_from_card_text():
    soup = _soup(PAGE)
    card = cards.find_cards(soup)[0]
    assert cards.field(card, r"(\d+)\s*Habitaciones") == "2"
    assert cards.field(card, r"(\d+)\s*Mt2") == "69"
    assert cards.field(card, r"(\d+)\s*Banos") is None


def test_price_re_matches_the_formats_seen_on_the_six_portals():
    for text in ("$1,900", "K4,000/wk", "RD$ 35,000/Mes", "US$ 850/Mes",
                 "TTD 6,500/month", "JMD$170K p.m.", "GYD $350,000/mo",
                 "400 EUR / muaj", "$50,000 Monthly"):
        assert cards.PRICE_RE.search(text), text


def test_price_re_does_not_read_a_district_name_as_kina():
    # "BKK1" is a Phnom Penh district; the bare K must not match inside a word
    assert not cards.PRICE_RE.search("Two bed, BKK1")
    assert not cards.PRICE_RE.search("Flat in BKK3")
    assert cards.PRICE_RE.search("K4,000/wk")          # a real kina price still does
    assert cards.PRICE_RE.search("PGK 4,000")


def test_room_re_matches_the_formats_seen():
    for text in ("2 bed", "3 Bedrooms", "2 habs", "1 bd", "4 br",
                 "2 Habitaciones", "1+1 dhoma"):
        assert cards.ROOM_RE.search(text), text


# ---------------------------------------------- prices split across text nodes
# This is the shape that made KH and PG report seen=0 against the real
# realestate.com.kh and hausples.com.pg pages on 2026-11-29 while every test
# here passed: React renders {"$"}{price} as "$<!-- -->1,200", and a currency
# symbol in its own <span> is just as common, so no single text node holds a
# price and a text-node search finds nothing.
REACT_PAGE = """
<html><body>
<ul>
  <li><a href="/rent/phnom-penh/104821-two-bed">Two bed, BKK1</a>
      <div class="p">$<!-- -->1,200<!-- -->/month</div>
      <div>2 Bedrooms</div><div>85 m2</div></li>
  <li><a href="/rent/phnom-penh/104822-one-bed">One bed, Toul Kork</a>
      <div class="p"><span>$</span><span>650</span><span>/month</span></div>
      <div>1 Bedroom</div><div>45 m2</div></li>
</ul>
</body></html>
"""


def test_find_cards_finds_a_price_split_by_a_react_comment_node():
    found = cards.find_cards(_soup(REACT_PAGE))
    assert len(found) == 2
    assert any("1,200" in cards.describe(c) for c in found)
    assert any("650" in cards.describe(c) for c in found)


def test_a_text_node_search_would_have_missed_those_prices():
    # the regression guard: documents WHY find_cards no longer uses string=
    soup = _soup(REACT_PAGE)
    assert soup.find_all(string=cards.PRICE_RE) == []


def test_price_elements_returns_the_innermost_block_only():
    soup = _soup(REACT_PAGE)
    hits = cards._price_elements(soup, cards.PRICE_RE)
    assert [h.get("class") for h in hits] == [["p"], ["p"]]


def test_find_cards_still_finds_a_price_in_one_string():
    assert len(cards.find_cards(_soup(PAGE))) == 3


# ------------------------------- a card that also links the agent and WhatsApp
# The shape of a real realestate.com.kh / hausples.com.pg card, read off the
# live pages on 2026-11-29. Each one links the ad, the agent's office page,
# WhatsApp, Telegram and a phone number. Under the old "exactly one ad link"
# rule that counted as five ads, so every card read as a results grid and both
# sites reported seen=0 with 20 cards on the page.
PLATFORM_PAGE = """
<html><body>
<div class="s3-results">
 <div class="s3-rcard"><a class="s3-cardlink" href="/rent/phnom-penh/1234567-2-bed-apartment-bkk1/">
      2 Bed Apartment in BKK1</a>
   <div class="s3-price">$<!-- -->1,200<!-- -->/month</div>
   <div>2 Bedrooms</div><div>85 m&sup2;</div>
   <a href="/offices/semchan-reakh-chansemrealestatecomkh-6174/">Chan Sem</a>
   <a href="https://wa.me/85512345678">WhatsApp</a>
   <a href="https://t.me/realestatecomkh">Telegram</a>
   <a href="tel:85512345678">Call</a></div>
 <div class="s3-rcard"><a class="s3-cardlink" href="/rent/phnom-penh/1234568-1-bed-toul-kork/">
      1 Bed in Toul Kork</a>
   <div class="s3-price">$<!-- -->650<!-- -->/month</div>
   <div>1 Bedroom</div><div>45 m&sup2;</div>
   <a href="/offices/realestatecomkh-main-account-mls-1/">MLS</a>
   <a href="https://wa.me/85587654321">WhatsApp</a>
   <a href="tel:85587654321">Call</a></div>
</div></body></html>
"""


def test_find_cards_keeps_a_card_that_links_the_agent_and_whatsapp():
    found = cards.find_cards(_soup(PLATFORM_PAGE))
    assert len(found) == 2
    assert [c.get("class") for c in found] == [["s3-rcard"], ["s3-rcard"]]


def test_the_ad_link_of_such_a_card_is_the_listing_not_the_agent():
    found = cards.find_cards(_soup(PLATFORM_PAGE))
    hrefs = [cards.ad_href(c) for c in found]
    assert hrefs == ["/rent/phnom-penh/1234567-2-bed-apartment-bkk1/",
                     "/rent/phnom-penh/1234568-1-bed-toul-kork/"]


def test_messaging_and_agent_links_do_not_count_as_ads():
    for href in ("https://wa.me/85512345678", "https://t.me/realestatecomkh",
                 "https://www.facebook.com/realestatekh", "tel:85512345678",
                 "/offices/semchan-reakh-chansemrealestatecomkh-6174/",
                 "/agents/jane-doe-12345/", "/profile/9988/",
                 "/advertise-on-realestate/"):
        assert not cards._is_ad_link(href), href


def test_a_grid_is_still_rejected_when_it_holds_several_prices():
    html = """<div class="grid">
      <a href="/listing/104821-two-bed">A</a><span>$900/month</span>
      <a href="/listing/104822-one-bed">B</a><span>$700/month</span></div>"""
    # the two ads sit in one block with two prices and no inner card wrapper,
    # so there is no honest card to return
    assert cards.find_cards(_soup(html)) == []


def test_ad_re_lets_a_site_define_its_own_ad_url_shape():
    # propertyadsja.com links ads as /QPNV - no id, no slug, nothing generic
    html = """<div class="col-sm-3"><div class="description">
        <a href="https://www.propertyadsja.com/QPNV">Apartment in Kingston</a>
        <span>JMD$170K p.m.</span><span>2 bed</span></div></div>"""
    assert cards.find_cards(_soup(html)) == []
    ja = re.compile(r"propertyadsja\.com/[A-Z0-9]{3,8}/?$")
    found = cards.find_cards(_soup(html), ad_re=ja)
    assert len(found) == 1
    assert cards.ad_href(found[0], ad_re=ja).endswith("/QPNV")


# ------------------------------------------- descriptions must not drift on us
def test_describe_strips_text_that_changes_while_the_ad_does_not():
    # the real shape of a realestate.com.kh card, 2026-11-29
    html = """<li class="s3-rcard"><a href="/rent/phnom-penh/269698-twin-villa/">x</a>
      <span>&lsaquo; &rsaquo; 1/3 1 week, 3 days ago Featured Price Negotiable
      $1,900 Brand-New Twin Modern Villa 184 m2 4 Bedrooms</span></li>"""
    desc = cards.describe(cards.find_cards(_soup(html))[0])
    # the carousel counter, the relative age and the badge are gone
    for gone in ("1 week", "ago", "Featured", "1/3", "‹"):
        assert gone not in desc, gone
    # everything that describes the property survives
    for kept in ("$1,900", "Brand-New Twin Modern Villa", "184 m2", "4 Bedrooms"):
        assert kept in desc, kept


def test_describe_leaves_a_stable_card_alone():
    html = """<li><a href="/listing/104821-two-bed">Two bed flat</a>
              <span>US$ 850/Mes 2 Habitaciones 69 Mt2</span></li>"""
    desc = cards.describe(cards.find_cards(_soup(html))[0])
    assert desc == "Two bed flat US$ 850/Mes 2 Habitaciones 69 Mt2"
__TEST_HELPERS_EOF__

  mkdir -p "$WORK/tests_9countries"
  cat > "$WORK/tests_9countries/test_scrapers.py" <<'__TEST_SCRAPERS_EOF__'
"""Offline tests for the six scrapers added 2026-11-29.

Every fixture below is built from field values actually read off the live pages on
2026-11-29 (prices, units, wording, period labels), but the MARKUP is invented:
this container cannot reach any of the six hosts. So these tests prove the
parsing logic - currency handling, period conversion, the sale/commercial
filters, room and size maths, the id prefix - against realistic text in plausible
markup. They do NOT prove the scrapers work against the real DOM. That is what
``scripts/vps_9countries_probe.sh`` is for, and why the card finder is
structure-agnostic rather than selector-based.

Run: python3 -I -m pytest test_scrapers.py -q
"""
import re

import pytest
from bs4 import BeautifulSoup

from packages._helpers import nextjs_listings as NL
from packages.bahamas import bs_extr as BS
from packages.cambodia import kh_extr as KH
from packages.dominican_republic import do_extr as DO
from packages.jamaica import jm_extr as JM
from packages.papua_new_guinea import pg_extr as PG
from packages.trinidad_tobago import tt_extr as TT


def soup(html):
    return BeautifulSoup(html, "html.parser")


def card(html):
    """The single card in a one-ad fixture."""
    from packages._helpers import cards as C
    found = C.find_cards(soup(html))
    assert found, "fixture produced no card"
    return found[0]


# ========================================================== Cambodia (KH)
# Observed: "$1,900", "4 bed", "184m2", type headings, "For Sale & Rent" mixing,
# header "Found 8,680 residential properties for rent in Phnom Penh",
# footer "Page 1 of 434", USD, monthly by site convention.
KH_PAGE = """
<html><body>
<h1>Found 8,680 residential properties for rent in Phnom Penh</h1>
<div>
  <div class="listing-card"><a href="/listings/104821-twin-villa">Twin Villa</a>
    <span>Veal Sbov, Chbar Ampov, Phnom Penh</span>
    <span>$1,900</span><span>4 bed</span><span>184m2</span></div>
  <div class="listing-card"><a href="/listings/104822-condo">Condo</a>
    <span>BKK 1, Boeng Keng Kang, Phnom Penh</span>
    <span>$1,300</span><span>2 bed</span><span>91m2</span></div>
  <div class="listing-card"><a href="/listings/104823-villa">Villa For Sale &amp; Rent</a>
    <span>Preaek Kampues, Dangkao</span>
    <span>$7,500</span><span>6 bed</span><span>810m2</span></div>
  <div class="listing-card"><a href="/listings/104824-shophouse">Shophouse</a>
    <span>Nirouth, Chbar Ampov</span>
    <span>$1,250</span><span>4 bed</span><span>240m2</span></div>
</div>
<footer>Page 1 of 434</footer>
</body></html>
"""


def test_kh_reads_header_and_footer_counts():
    assert NL.total_listings(KH_PAGE) == 8680
    assert NL.last_page(KH_PAGE) == 434


def test_kh_parses_cards_and_drops_the_dual_sale_listing():
    rows, seen, skipped, how = NL.parse_page(KH_PAGE, "Phnom Penh", KH.CFG)
    assert seen == 4
    # the "For Sale & Rent" villa is dropped: its price may be the sale price
    assert skipped.get("for_sale_or_mixed") == 1
    assert len(rows) == 3
    assert how.startswith("cards:")

    by_rent = {r["rent"]: r for r in rows}
    assert set(by_rent) == {1900.0, 1300.0, 1250.0}
    villa = by_rent[1900.0]
    assert villa["rooms"] == 5          # 4 bed + 1, fleet convention
    assert villa["size"] == 184.0
    assert villa["city"] == "PHNOM PENH"
    assert villa["description"].startswith("#104821")
    assert villa["other_cost"] == 0


def test_kh_rent_bounds_would_reject_a_sale_price():
    assert KH.RENT_MAX < 50_000        # a cheap sale price must not pass as rent
    assert KH.RENT_MIN > 0


def test_kh_slug_from_admin_value_and_fallback():
    KH.locations_dict["Phnom Penh"] = "phnom-penh"
    assert KH._slug("Phnom Penh") == "phnom-penh"
    KH.locations_dict["Phnom Penh"] = "https://www.realestate.com.kh/rent/bkk-1/"
    assert KH._slug("Phnom Penh") == "bkk-1"
    KH.locations_dict["Phnom Penh"] = "not a slug at all"
    assert KH._slug("Phnom Penh") == "phnom-penh"      # falls back
    KH.locations_dict["Phnom Penh"] = "phnom-penh"     # restore


def test_kh_page_url_omits_page_param_on_page_one():
    assert KH._page_url("phnom-penh", 1).endswith("/rent/phnom-penh/")
    assert KH._page_url("phnom-penh", 3).endswith("/rent/phnom-penh/?page=3")


# ===================================================== Papua New Guinea (PG)
# Observed: "K4,000/wk", "POA/wk", "3 bed", "130m2", header
# "Found 402 residential properties for rent in Port Moresby", "Page 1 of 21".
PG_PAGE = """
<html><body>
<h1>Found 402 residential properties for rent in Port Moresby</h1>
<div>
  <div class="listing-card"><a href="/listings/5501-rafflesia">Rafflesia Premium</a>
    <span>Airvos Street, Town, Port Moresby, NCD</span>
    <span>K5,000/wk</span><span>3 bed</span><span>130m2</span></div>
  <div class="listing-card"><a href="/listings/5502-kwila">Kwila Bougainville</a>
    <span>Crescent Bougainville, Town</span>
    <span>K4,000/wk</span><span>3 bed</span><span>51m2</span></div>
  <div class="listing-card"><a href="/listings/5503-marriott">Marriott Executive</a>
    <span>Stanley Esplanade, Town</span>
    <span>POA/wk</span><span>1 bed</span><span>68m2</span></div>
</div>
<footer>Page 1 of 21</footer>
</body></html>
"""


def test_pg_converts_weekly_price_to_monthly():
    rows, seen, skipped, how = NL.parse_page(PG_PAGE, "Port Moresby", PG.CFG)
    # The POA card carries no number, so the price-anchored card finder never
    # discovers it: it is absent from `seen` rather than counted as skipped.
    # That is intended - a listing with no price is unusable either way - and the
    # signal that ads are being missed is `seen` against the site's own total,
    # which the probe script prints side by side.
    assert seen == 2
    assert len(rows) == 2

    rents = sorted(r["rent"] for r in rows)
    # K4,000/wk -> 4000 * 52/12 = 17,333.33 ; K5,000/wk -> 21,666.67
    assert rents[0] == pytest.approx(17333.33, abs=0.01)
    assert rents[1] == pytest.approx(21666.67, abs=0.01)


def test_pg_weekly_conversion_is_52_over_12_not_4():
    rows, _, _, _ = NL.parse_page(PG_PAGE, "Port Moresby", PG.CFG)
    rent = min(r["rent"] for r in rows)
    assert rent != 16000.0                          # 4000 * 4 would be wrong
    assert rent == pytest.approx(4000 * 52 / 12, abs=0.01)


def test_pg_counts_and_fields():
    assert NL.total_listings(PG_PAGE) == 402
    assert NL.last_page(PG_PAGE) == 21
    rows, _, _, _ = NL.parse_page(PG_PAGE, "Port Moresby", PG.CFG)
    row = [r for r in rows if "#5502" in r["description"]][0]
    assert row["rooms"] == 4            # 3 bed + 1
    assert row["size"] == 51.0
    assert row["city"] == "PORT MOSBY".replace("MOSBY", "MORESBY")


def test_pg_default_period_is_weekly():
    assert PG.CFG["default_period"] == "wk"


# ================================================ Dominican Republic (DO)
# Observed: "RD$42,000", "US$1,350", "2 habs", "106 m2", "2 banos",
# municipality names, no period on the card, 6,651 results.
DO_PAGE = """
<html><body>
<div>
  <div class="listing-card"><a href="/anuncio/88101-el-millon">Alquilo Apartamento en el Millon</a>
    <span>RD$42,000</span><span>2 habs</span><span>106 m2</span>
    <span>2 banos</span><span>Distrito Nacional</span></div>
  <div class="listing-card"><a href="/anuncio/88102-naco">Alquiler 2 habitaciones en Naco</a>
    <span>US$1,350</span><span>2 habs</span><span>97 m2</span>
    <span>2 banos</span><span>Distrito Nacional</span></div>
  <div class="listing-card"><a href="/anuncio/88103-san-isidro">Apartamento San Isidro</a>
    <span>RD$17,000</span><span>2 habs</span><span>79 m2</span>
    <span>1 bano</span><span>Santo Domingo Este</span></div>
  <div class="listing-card"><a href="/anuncio/88104-vistacana">Apartamento Vistacana</a>
    <span>US$1,198</span><span>1 habs</span><span>40 m2</span>
    <span>1 bano</span><span>Higuey</span></div>
</div>
</body></html>
"""
DO_RATE = 62.0


def test_do_converts_usd_to_dop_and_keeps_dop():
    stats = {}
    rows, seen, skipped, how = DO._parse_page_factory(DO_RATE, stats)(DO_PAGE)
    assert seen == 4 and len(rows) == 4
    assert stats == {"DOP": 2, "USD": 2}

    ids = [(re.search(r"#(\d+)", r["description"]), r) for r in rows]
    by_id = {re.search(r"#(\d+)", r["description"]).group(1): r for r in rows}
    assert by_id["88101"]["rent"] == 42000.0                  # RD$ kept as is
    assert by_id["88102"]["rent"] == pytest.approx(1350 * 62.0)
    assert by_id["88104"]["rent"] == pytest.approx(1198 * 62.0)


def test_do_rooms_size_and_location_field():
    stats = {}
    rows, _, _, _ = DO._parse_page_factory(DO_RATE, stats)(DO_PAGE)
    row = [r for r in rows if "#88101" in r["description"]][0]
    assert row["rooms"] == 3                     # 2 habs + 1
    assert row["size"] == 106.0
    assert row["_location"] == "Distrito Nacional"


def test_do_skips_a_bare_dollar_price_rather_than_guessing():
    html = """<div><a href="/anuncio/99001-x">Apartamento</a>
              <span>$30,000</span><span>2 habs</span><span>80 m2</span></div>"""
    row, reason = DO.parse_card(card(html), DO_RATE)
    assert row is None and reason == "ambiguous_currency"


def test_do_spanish_period_daily_is_dropped_not_scaled():
    html = """<div><a href="/anuncio/99002-x">Alquiler Vacacional</a>
              <span>US$ 125/Dia</span><span>2 habs</span><span>80 m2</span></div>"""
    row, reason = DO.parse_card(card(html), DO_RATE)
    assert row is None and reason == "short_let"


def test_do_monthly_spanish_period_is_accepted():
    html = """<div><a href="/anuncio/99003-x">Apartamento</a>
              <span>US$ 850/Mes</span><span>1 habs</span><span>69 m2</span></div>"""
    row, reason = DO.parse_card(card(html), DO_RATE)
    assert reason is None
    assert row["rent"] == pytest.approx(850 * 62.0)


def test_do_city_matching_by_alias_list():
    from packages._helpers import natscan as NS
    stats = {}
    rows, _, _, _ = DO._parse_page_factory(DO_RATE, stats)(DO_PAGE)
    sd, considered = NS.rows_for_city(
        rows, "Santo Domingo", locations_dict_value := DO.locations_dict["Santo Domingo"])
    assert considered == 4
    assert len(sd) == 3                          # DN x2 + Santo Domingo Este
    assert all(r["city"] == "SANTO DOMINGO" for r in sd)
    assert all("_location" not in r for r in sd)

    pc, _ = NS.rows_for_city(rows, "Punta Cana", DO.locations_dict["Punta Cana"])
    assert len(pc) == 1                          # Higuey
    assert "locations_dict_value" in dir() or locations_dict_value


def test_do_usd_rate_prefers_env_over_fallback(monkeypatch):
    monkeypatch.setenv("DO_USD_DOP", "63.5")
    rate, source = DO.usd_to_dop()
    assert rate == 63.5 and "DO_USD_DOP" in source
    monkeypatch.setenv("DO_USD_DOP", "nonsense")
    rate, source = DO.usd_to_dop()
    assert rate == DO.USD_DOP_FALLBACK and "fallback" in source


# ============================================= Trinidad and Tobago (TT)
# Observed: "TTD 6,500/month", "USD 4,250/month", bare bed/bath numbers,
# "7200.00 ft2" on commercial units, region names, 822 results.
TT_PAGE = """
<html><body>
<div>
  <div class="property-item"><a href="/property/7001-st-augustine">Furnished 2 Bedroom Apartment</a>
    <span>TTD 6,500/month</span><span>2 bed</span><span>1 bath</span>
    <span>St. Augustine, North East</span></div>
  <div class="property-item"><a href="/property/7002-diego-martin">Upstairs 2 Bedroom Apartment</a>
    <span>TTD 5,000/month</span><span>2 bed</span><span>1 bath</span>
    <span>Diego Martin, North West</span></div>
  <div class="property-item"><a href="/property/7003-warehouse">El Socorro Warehouse</a>
    <span>TTD 47,592/month</span><span>4 bed</span>
    <span>7200.00 ft2</span><span>El Socorro, North East</span></div>
  <div class="property-item"><a href="/property/7004-goodwood">Goodwood Park house</a>
    <span>USD 4,250/month</span><span>3 bed</span><span>2 bath</span>
    <span>Diego Martin, North West</span></div>
</div>
</body></html>
"""
TT_RATE = 6.8


def test_tt_drops_commercial_and_converts_usd():
    stats = {}
    rows, seen, skipped, how = TT._parse_page_factory(TT_RATE, stats)(TT_PAGE)
    assert seen == 4
    assert skipped.get("commercial") == 1          # the warehouse
    assert len(rows) == 3
    assert stats == {"TTD": 2, "USD": 1}

    by_id = {re.search(r"#(\d+)", r["description"]).group(1): r for r in rows}
    assert by_id["7001"]["rent"] == 6500.0
    assert by_id["7004"]["rent"] == pytest.approx(4250 * 6.8)
    assert by_id["7001"]["rooms"] == 3             # 2 bed + 1


def test_tt_a_47k_warehouse_cannot_reach_the_median():
    stats = {}
    rows, _, _, _ = TT._parse_page_factory(TT_RATE, stats)(TT_PAGE)
    assert all(r["rent"] < 40_000 for r in rows)


def test_tt_drops_a_for_sale_mismatch():
    html = """<div class="property-item"><a href="/property/7005-tunapuna">
              Townhouse for Sale, Auzonville Heights</a>
              <span>TTD 8,500/month</span><span>3 bed</span></div>"""
    row, reason = TT.parse_card(card(html), TT_RATE)
    assert row is None and reason == "for_sale_or_mixed"


def test_tt_city_alias_matching_splits_the_regions():
    from packages._helpers import natscan as NS
    stats = {}
    rows, _, _, _ = TT._parse_page_factory(TT_RATE, stats)(TT_PAGE)
    tuna, _ = NS.rows_for_city(rows, "Tunapuna", TT.locations_dict["Tunapuna"])
    assert len(tuna) == 1 and tuna[0]["city"] == "TUNAPUNA"
    pos, _ = NS.rows_for_city(rows, "Port of Spain",
                              TT.locations_dict["Port of Spain"])
    assert len(pos) == 0            # Diego Martin is not in the PoS alias list


# ======================================================== Bahamas (BS)
# Observed: "$50,000 Monthly", "$32,000 Daily", "5 Bedrooms", "6,500 Sq. Ft.",
# island names, commercial and private-island entries, 310 listings.
BS_PAGE = """
<html><body>
<div>
  <div class="listing-item"><a href="/listing/9001-ocean-drive">Ocean Drive Lot-6</a>
    <span>Single Family Home, Old Fort Bay</span>
    <span>$45,000 Monthly</span><span>5 Bedrooms</span>
    <span>5 Full Baths</span><span>5,300 Sq. Ft.</span></div>
  <div class="listing-item"><a href="/listing/9002-ocean-club">Ocean Club Rental Home</a>
    <span>House, Ocean Club Estates</span>
    <span>$40,000 Monthly</span><span>5 Bedrooms</span>
    <span>6 Full Baths</span><span>7,500 Sq. Ft.</span></div>
  <div class="listing-item"><a href="/listing/9003-choini">Choini Cay</a>
    <span>Private Island, Exuma Cays</span>
    <span>$32,000 Daily</span><span>5 Bedrooms</span><span>6,000 Sq. Ft.</span></div>
  <div class="listing-item"><a href="/listing/9004-marathon">Mall At Marathon</a>
    <span>Commercial for rent, Paradise Island</span>
    <span>$71,392 Monthly</span><span>31,040 Sq. Ft.</span></div>
</div>
</body></html>
"""


def test_bs_drops_daily_and_commercial_keeps_monthly_homes():
    rows, seen, skipped, how = BS._parse_page(BS_PAGE)
    assert seen == 4
    # the private island is commercial-flagged; the mall is commercial
    assert skipped.get("commercial") == 2
    assert len(rows) == 2
    rents = sorted(r["rent"] for r in rows)
    assert rents == [40000.0, 45000.0]


def test_bs_a_daily_rate_is_never_multiplied_up():
    html = """<div class="listing-item"><a href="/listing/9005-cay">Beach House</a>
              <span>House, Eleuthera</span><span>$3,200 Daily</span>
              <span>4 Bedrooms</span><span>2,000 Sq. Ft.</span></div>"""
    row, reason = BS.parse_card(card(html))
    assert row is None and reason == "short_let"


def test_bs_converts_square_feet_to_square_metres():
    rows, _, _, _ = BS._parse_page(BS_PAGE)
    row = [r for r in rows if "#9001" in r["description"]][0]
    assert row["size"] == pytest.approx(5300 * 0.092903, abs=0.1)
    assert row["rooms"] == 6                       # 5 Bedrooms + 1


def test_bs_honours_the_crawl_delay_in_robots():
    assert BS.DELAY_SECONDS >= 5                   # robots.txt says Crawl-Delay: 5


def test_bs_page_url_uses_the_n_pg_suffix():
    assert BS._page_url(1).endswith("/list-view/")
    assert BS._page_url(2).endswith("/list-view/2-pg")


# ======================================================== Jamaica (JM)
# Observed: "JMD$170K p.m.", "USD$3.6K p.m.", "2 bed Apartment for Rent",
# no floor size, "33 listings found", ASP links.
JM_PAGE = """
<html><body>
<p>33 listings found</p>
<div>
  <div class="listing"><a href="/property.asp?PropertyID=51201">2 bed Apartment for Rent</a>
    <span>New Kingston, Kingston / St Andrew</span><span>JMD$170K p.m.</span></div>
  <div class="listing"><a href="/property.asp?PropertyID=51202">1 bed Apartment for Rent</a>
    <span>Kingston 6</span><span>JMD$90K p.m.</span></div>
  <div class="listing"><a href="/property.asp?PropertyID=51203">3 bed Apartment for Rent</a>
    <span>The Lofts</span><span>USD$3.6K p.m.</span></div>
  <!-- the form the live page actually uses: a four-character code, no id -->
  <div class="listing"><a href="https://www.propertyadsja.com/QPNV">2 bed Apartment for Rent</a>
    <span>Barbican, Kingston / St Andrew</span><span>JMD$132K p.m.</span></div>
</div>
</body></html>
"""
JM_RATE = 155.0


def test_jm_reads_the_k_magnitude_suffix():
    rows, seen, skipped, how = JM.parse_page(JM_PAGE, "Kingston", JM_RATE)
    assert seen == 4 and len(rows) == 4
    ids = [(re.search(r"#(\d+)", r["description"]), r) for r in rows]
    by_id = {m.group(1): r for m, r in ids if m}   # the QPNV row has no number
    # "JMD$170K" is 170,000 - not 170
    assert by_id["51201"]["rent"] == 170000.0
    assert by_id["51202"]["rent"] == 90000.0
    # "USD$3.6K p.m." is 3,600 USD -> JMD
    assert by_id["51203"]["rent"] == pytest.approx(3600 * 155.0)


def test_jm_without_the_magnitude_flag_the_price_would_be_1000x_too_low():
    from packages._helpers import structured as S
    assert S.parse_amount("JMD$170K p.m.") == 170.0           # flag off
    assert S.parse_amount("JMD$170K p.m.", magnitude=True) == 170000.0


def test_jm_finds_the_short_code_ad_links_the_live_page_uses():
    # propertyadsja.com/QPNV: no id, no slug. The generic rule in cards.py cannot
    # see it, which is why this scraper passes its own AD_HREF_RE.
    rows, seen, _, _ = JM.parse_page(JM_PAGE, "Kingston", JM_RATE)
    assert seen == 4
    assert any(r["description"].startswith("#QPNV") for r in rows)
    assert not JM.AD_HREF_RE.search("/search.asp?SearchParish=1")
    assert not JM.AD_HREF_RE.search("login.asp")


def test_jm_listing_id_comes_from_the_asp_query_string():
    rows, _, _, _ = JM.parse_page(JM_PAGE, "Kingston", JM_RATE)
    assert any(r["description"].startswith("#51201") for r in rows)


def test_jm_rooms_from_title_and_size_always_inferred():
    rows, _, _, _ = JM.parse_page(JM_PAGE, "Kingston", JM_RATE)
    row = [r for r in rows if "#51201" in r["description"]][0]
    assert row["rooms"] == 3                       # "2 bed" + 1
    assert row["size"] is None                     # the site never shows one


def test_jm_skips_a_bare_dollar_price():
    html = """<div class="listing"><a href="/property.asp?PropertyID=51300">
              2 bed Apartment for Rent</a><span>$150K p.m.</span></div>"""
    row, reason = JM.parse_card(card(html), "Kingston", JM_RATE)
    assert row is None and reason == "ambiguous_currency"


def test_jm_total_listings_and_parish_resolution():
    assert JM.total_listings(JM_PAGE) == 33
    JM.locations_dict["Kingston"] = "1"
    assert JM._parish("Kingston") == "1"
    JM.locations_dict["Kingston"] = (
        "https://www.propertyadsja.com/search.asp?SearchParish=7")
    assert JM._parish("Kingston") == "7"
    JM.locations_dict["Kingston"] = "Kingston please"
    assert JM._parish("Kingston") == "1"           # falls back
    JM.locations_dict["Kingston"] = "1"


def test_jm_page_url_keeps_rent_and_apartment_filters_fixed():
    url = JM._page_url("1", 1)
    assert "SearchListingType=2" in url            # rent, never sale
    assert "SearchPropertyType=1" in url
    assert "page=" not in url
    assert "page=2" in JM._page_url("1", 2)


# ============================================== cross-cutting invariants
ALL_SCRAPERS = [KH, PG, DO, BS, JM, TT]


@pytest.mark.parametrize("mod", ALL_SCRAPERS, ids=lambda m: m.CODE)
def test_every_scraper_has_the_fleet_shape(mod):
    assert mod.settings.extraction_pool == "disregard_bans"
    assert mod.settings.maintenance_pool == "maintenance_pool"
    assert mod.settings.prefix == mod.CODE
    assert mod.settings.tags and isinstance(mod.settings.tags, list)
    assert isinstance(mod.settings.locations, list) and mod.settings.locations
    assert set(mod.settings.locations) == set(mod.locations_dict)
    for fn in ("extract", "transform", "load"):
        assert callable(getattr(mod, fn))


@pytest.mark.parametrize("mod", ALL_SCRAPERS, ids=lambda m: m.CODE)
def test_every_scraper_paces_at_five_seconds_or_more(mod):
    assert mod.DELAY_SECONDS >= 5          # the standing etiquette rule


@pytest.mark.parametrize("mod", ALL_SCRAPERS, ids=lambda m: m.CODE)
def test_every_scraper_has_sane_rent_bounds(mod):
    assert 0 < mod.RENT_MIN < mod.RENT_MAX


@pytest.mark.parametrize("mod", ALL_SCRAPERS, ids=lambda m: m.CODE)
def test_schedules_are_staggered_and_cron(mod):
    assert re.match(r"^\d+\s+\d+\s+\S+\s+\S+\s+\S+$", mod.settings.interval)


def test_no_two_new_scrapers_share_a_schedule():
    intervals = [m.settings.interval for m in ALL_SCRAPERS]
    assert len(set(intervals)) == len(intervals)


def test_codes_are_unique_and_do_not_collide_with_the_existing_fleet():
    codes = [m.CODE for m in ALL_SCRAPERS]
    assert len(set(codes)) == len(codes)
    # AZ is deliberately absent: Azerbaijan already has a scraper and no
    # robots-allowed replacement source was found. See the thread report.
    assert "AZ" not in codes


@pytest.mark.parametrize("mod", ALL_SCRAPERS, ids=lambda m: m.CODE)
def test_load_honours_dry_run_via_the_shared_pipeline(mod):
    import inspect
    from packages._helpers import pipeline as P
    assert "SCRAPER_DRY_RUN" in inspect.getsource(P.load)
    # each scraper's load delegates to it rather than writing its own SQL
    assert "P.load" in inspect.getsource(mod.load)


@pytest.mark.parametrize("mod", ALL_SCRAPERS, ids=lambda m: m.CODE)
def test_extract_fails_loudly_on_zero_rows(mod):
    import inspect
    from packages._helpers import pipeline as P
    assert "P.save" in inspect.getsource(mod.extract)
    with pytest.raises(RuntimeError):
        P.save([], mod.CODE, "Nowhere", {}, source="test")


# ------------------------------------- what the 2026-11-29 live probe turned up
def test_do_skips_a_sale_card_that_wandered_into_the_rental_category():
    html = """<html><body>
      <div class="listing-card"><a href="/apartamento-en-venta-naco-9911">x</a>
        <span>Apartamento en Venta, Naco RD$ 15,562,000 3 habs 180 m&sup2;</span></div>
      <div class="listing-card"><a href="/alquilo-apto-gazcue-9912">y</a>
        <span>Alquilo Apartamento, Gazcue RD$ 35,000 Alquiler 1 hab 78 m&sup2;</span></div>
      </body></html>"""
    stats = {}
    rows, seen, skipped, _ = DO._parse_page_factory(DO_RATE, stats)(html)
    assert seen == 2
    assert skipped.get("for_sale") == 1
    assert len(rows) == 1 and rows[0]["rent"] == 35000.0


def test_do_keeps_a_card_that_says_both_venta_and_alquiler():
    # agencies print "Venta y Alquiler" in their own name; the rent is still real
    html = """<html><body>
      <div class="listing-card"><a href="/alquilo-apto-piantini-9913">x</a>
        <span>Inmobiliaria Venta y Alquiler RD$ 42,000 Alquiler 2 habs 90 m&sup2;</span></div>
      <div class="listing-card"><a href="/alquilo-apto-naco-9914">y</a>
        <span>Alquiler Apartamento Naco RD$ 50,000 Alquiler 2 habs 95 m&sup2;</span></div>
      </body></html>"""
    rows, _, skipped, _ = DO._parse_page_factory(DO_RATE, {})(html)
    assert "for_sale" not in skipped
    assert len(rows) == 2


def test_pg_marks_a_new_development_card_as_a_project():
    # Port Moresby's first page is mostly these: one unit type in a building the
    # developer lets, kept but labelled, because they skew a city median up
    html = """<html><body><div class="s3-results">
      <div class="s3-rcard"><a href="/new-developments/pagahill-paradise-apartments/">
          Pagahill Paradise Apartments</a>
        <span>Ready to Move In K4,000/wk 3 Bedrooms 120 m&sup2;</span></div>
      <div class="s3-rcard"><a href="/rent/port-moresby/104821-two-bed-flat/">
          Two bed flat</a>
        <span>K1,500/wk 2 Bedrooms 68 m&sup2;</span></div>
      </div></body></html>"""
    rows, seen, _, how = NL.parse_page(html, "Port Moresby", PG.CFG)
    assert seen == 2 and len(rows) == 2
    marked = [r for r in rows if r["description"].startswith("[project]")]
    assert len(marked) == 1
    assert "pagahill" in marked[0]["description"]
    # and it is still a real row: K4,000 a week is K17,333 a month
    assert marked[0]["rent"] == pytest.approx(4000 * 52 / 12, abs=1)
__TEST_SCRAPERS_EOF__

  # package markers, so "from packages.x import y" resolves
  : > "$WORK/packages/__init__.py"
  : > "$WORK/packages/_helpers/__init__.py"
  : > "$WORK/packages/cambodia/__init__.py"
  : > "$WORK/packages/papua_new_guinea/__init__.py"
  : > "$WORK/packages/dominican_republic/__init__.py"
  : > "$WORK/packages/bahamas/__init__.py"
  : > "$WORK/packages/jamaica/__init__.py"
  : > "$WORK/packages/trinidad_tobago/__init__.py"

  # sizes.py and targets.py are NOT part of this payload - they already exist
  # in the dags tree. Every extractor imports them, so copy the installed ones
  # into $WORK or any import from $WORK fails. The install phase deletes these
  # two again before it copies anything back, so the originals are never
  # overwritten.
  for h in sizes targets; do
    if [ -f "$DAGS/packages/_helpers/$h.py" ]; then
      cp "$DAGS/packages/_helpers/$h.py" "$WORK/packages/_helpers/$h.py"
    else
      note "WARNING: $DAGS/packages/_helpers/$h.py is missing; the new"
      note "extractors import it and will not load from $WORK"
    fi
  done
  note "wrote $(find "$WORK" -name '*.py' | wc -l) files to $WORK"
}

# --------------------------------------------------------------------- look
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

  say "do these six codes already exist?"
  for c in $CODES; do
    if [ -f "$DAGS/${c}_combined.py" ]; then
      note "${c}: ${c}_combined.py ALREADY PRESENT  <-- install would back it up and overwrite"
    else
      note "${c}: not installed"
    fi
  done

  say "would install overwrite any shared helper?"
  for f in structured cards pipeline natscan nextjs_listings; do
    if [ -f "$DAGS/packages/_helpers/$f.py" ]; then
      note "packages/_helpers/$f.py ALREADY EXISTS  <-- unexpected, it is a new file"
    else
      note "packages/_helpers/$f.py is new"
    fi
  done
  note "sizes.py, targets.py, stealth.py and proxy.py are NOT in this payload;"
  note "they already exist and install never touches them."
  for f in sizes targets stealth proxy; do
    [ -f "$DAGS/packages/_helpers/$f.py" ] \
      && note "  $f.py present, good" \
      || note "  $f.py MISSING  <-- the new scrapers import it; stop and check"
  done

  say "Azerbaijan: a scraper already exists, and it is suspect"
  note "AZ_combined.py + packages/azerbaijan/az_extr.py read gunlukevler.az,"
  note "a DAILY-let site, and the code does price * 30. So existing AZ rows are"
  note "short-let rates scaled to a month, not long-term rents."
  if [ -f "$DAGS/packages/azerbaijan/az_extr.py" ]; then
    grep -n '\* 30' "$DAGS/packages/azerbaijan/az_extr.py" 2>/dev/null \
      | sed 's/^/      /' || true
  fi
  note "No replacement was built: arenda.az robots.txt disallows"
  note "/filtirli-axtaris/, its only listing path, and bina.az and tap.az refused"
  note "every fetch from the build container. The 'probe' phase checks bina.az"
  note "from THIS box, which may see it differently."

  say "countries deliberately NOT built"
  note "AZ Azerbaijan - see above; the bina.az probe settles whether it is doable."
  note "XK Kosovo    - merrjep.com robots.txt states in prose that collecting"
  note "               content for 'price or listing aggregation' is prohibited,"
  note "               and bans ClaudeBot outright. That is our exact use case,"
  note "               so it was left alone. Needs Jan's explicit call."
  note "GY Guyana    - no portal exists. 592property.com carries 4 rentals,"
  note "               rentme.gy serves a JS shell with no listings in the HTML,"
  note "               the rest are single-agency sites with a dozen mixed ads."

  say "ScrapeTarget rows for the new codes"
  if [ -f "$AIRFLOW_HOME_DIR/scrape_targets.json" ]; then
    "$PY" - <<'PYEOF' 2>/dev/null || note "could not read the snapshot"
import json
snap = json.load(open("/home/ubuntu/airflow/scrape_targets.json"))
rows = snap.get("scrapers", {})
print(f"    snapshot generated {snap.get('generated_at')}")
for code in ("KH", "PG", "DO", "BS", "JM", "TT"):
    got = rows.get(code)
    if not got:
        print(f"    {code}: NO ROWS - the scraper falls back to its hardcoded "
              f"locations until you add them in the admin")
    else:
        for r in got:
            print(f"    {code}: {r['name']!r} -> {r['value']!r}")
PYEOF
  else
    note "no scrape_targets.json yet; sync_scrape_targets writes it every 5 min"
  fi
  note ""
  note "THE TARGET VALUES ARE NOT THE SAME SHAPE FOR ALL SIX:"
  note "  KH  a /rent/ slug             e.g. 'phnom-penh'"
  note "  PG  a /rent/ slug             e.g. 'port-moresby'"
  note "  JM  numeric SearchParish id   e.g. '1' (Kingston / St Andrew)"
  note "  DO  comma-separated aliases   e.g. 'Distrito Nacional, Santo Domingo Este'"
  note "  TT  comma-separated aliases   e.g. 'Tunapuna, St Augustine, Trincity'"
  note "  BS  comma-separated aliases   e.g. 'Nassau, New Providence, Cable Beach'"
  note "DO, TT and BS take alias lists because those sites have no city in the"
  note "URL: one national crawl per run, and each ad is matched to a city by the"
  note "text the site itself prints."

  say "Airflow Variables these three scrapers want"
  "$PY" - <<'PYEOF' 2>/dev/null || note "could not read Variables (needs a task context)"
from airflow.models import Variable
for name, fallback in (("do_usd_dop", 62.0), ("tt_usd_ttd", 6.8),
                       ("jm_usd_jmd", 155.0)):
    got = Variable.get(name, default_var=None)
    if got:
        print(f"    {name} = {got}")
    else:
        print(f"    {name} NOT SET - will use the hardcoded {fallback}, which drifts")
PYEOF
  note "Set them in the Airflow UI under Admin > Variables. Those three sites"
  note "mix local currency with USD, and every run prints the rate it used."

  say "existing rows for these countries (should be none)"
  "$PY" - <<'PYEOF' 2>/dev/null || note "could not query the database"
from airflow.providers.postgres.hooks.postgres import PostgresHook
conn = PostgresHook(postgres_conn_id="LW").get_conn()
with conn.cursor() as cur:
    cur.execute("""
        SELECT s.code, count(e.id), round(avg(e.rent))
        FROM housing_scraper s
        LEFT JOIN housing_scrapetarget t ON t.scraper_id = s.id
        LEFT JOIN housing_entry e ON e.city_id = t.city_id
        WHERE s.code IN ('KH','PG','DO','BS','JM','TT','AZ')
        GROUP BY s.code ORDER BY s.code""")
    for code, n, avg in cur.fetchall():
        print(f"    {code}: {n} rows, mean rent {avg}")
conn.close()
PYEOF

  say "next"
  note "1. probe     - read the six live pages, confirm the parsers work"
  note "2. test      - run the 93 offline unit tests on this box"
  note "3. install   - copy the files in, DAGs paused"
  note "4. dry-test  - SCRAPER_DRY_RUN=1, writes nothing"
  note "5. you unpause in the Airflow UI, one at a time"
}

# -------------------------------------------------------------------- probe
phase_probe() {
  say "probing the six portals from this box"
  note "this only GETs the listing path each scraper uses, one page per site"
  write_files
  mkdir -p "$PROBE_DIR"
  (cd "$WORK" && "$PY" tools/probe_new_scrapers.py --save "$PROBE_DIR") 2>&1 \
    | sed 's/^/    /'
  say "Azerbaijan sources, from this box"
  (cd "$WORK" && "$PY" tools/probe_new_scrapers.py --azerbaijan) 2>&1 \
    | sed 's/^/    /'
  say "what to look for"
  note "- 'OK: not disallowed' on every robots line. A *** DISALLOWED *** line"
  note "  means that scraper must not run, full stop."
  note "- 'rows kept' > 0 for each code. kept=0 means the parser does not"
  note "  understand the page: fix it, do not install."
  note "- the median on each page should look right for that city."
  note "- an 'anti-bot page' line means stop, not retry: the probe does a plain"
  note "  GET, while the scrapers go through the stealth browser and proxy pool,"
  note "  so re-check with dry-test before concluding the site blocks us."
  note "Pages saved to $PROBE_DIR; re-run one parser against a saved page with"
  note "  cd $WORK && $PY tools/probe_new_scrapers.py --file $PROBE_DIR/KH.html KH"
  note "If a code still reports kept=0, this says what IS on the page - the"
  note "listing JSON, the price markup, the href shapes, the climb from each"
  note "price, the real class names. Paste its output:"
  note "  cd $WORK && $PY tools/probe_new_scrapers.py --diagnose --file $PROBE_DIR/KH.html KH"
}

# ----------------------------------------------------------------- diagnose
# For when a probe says kept=0: this describes the page instead of judging it.
# Takes the codes to look at, default all six:
#     ssh ubuntu@... 'bash -s -- diagnose KH PG' < vps_9countries.sh
phase_diagnose() {
  say "describing the live pages - what IS there, not whether it worked"
  write_files
  mkdir -p "$PROBE_DIR"
  (cd "$WORK" && "$PY" tools/probe_new_scrapers.py --diagnose --save "$PROBE_DIR" \
     ${DIAG_CODES:-}) 2>&1 | sed 's/^/    /'
  note ""
  note "Paste this output back. It says where the listing data lives, whether"
  note "the price pattern matches whole elements but no single text node (the"
  note "React case), what the ad links look like, how the climb from each price"
  note "ends, and the real class names - which is what a parser fix needs."
  note "Pages are saved in $PROBE_DIR if a file is wanted instead."
}

# --------------------------------------------------------------------- test
phase_test() {
  say "offline unit tests - no network, no database"
  write_files
  # the tests import packages._helpers.sizes and .targets, which live in the
  # installed tree; write_files copies the installed pair into $WORK for every
  # phase, so $WORK is self-contained by the time we get here
  if [ ! -f "$WORK/packages/_helpers/sizes.py" ]; then
    note "sizes.py is not in $DAGS/packages/_helpers - cannot run the tests"
    return 1
  fi
  # PYTHONPATH, because the tests sit in a subdirectory: pytest would otherwise
  # put tests_9countries/ on sys.path rather than $WORK, and "import packages"
  # would fail
  (cd "$WORK" && PYTHONPATH="$WORK" "$PY" -m pytest tests_9countries -q 2>&1 \
    | tail -25) | sed 's/^/    /'
  note "98 tests expected. They prove the parsing logic against synthetic"
  note "markup, NOT that the scrapers understand the real pages - that is probe."
}

# ------------------------------------------------------------------ install
phase_install() {
  write_files

  say "backing up anything install would overwrite"
  mkdir -p "$BACKUP"
  for c in $CODES; do
    [ -f "$DAGS/${c}_combined.py" ] && cp -v "$DAGS/${c}_combined.py" "$BACKUP/"
  done
  for f in structured cards pipeline natscan nextjs_listings; do
    [ -f "$DAGS/packages/_helpers/$f.py" ] \
      && cp -v "$DAGS/packages/_helpers/$f.py" "$BACKUP/"
  done
  note "backup dir: $BACKUP (empty is fine - it means nothing was overwritten)"

  say "installing into $DAGS"
  mkdir -p "$DAGS/packages/_helpers" "$DAGS/tools"
  # never copy the tests or the pre-existing helpers into the dags tree
  rm -rf "$WORK/tests_9countries"
  rm -f "$WORK/packages/_helpers/sizes.py" "$WORK/packages/_helpers/targets.py"
  cp -v "$WORK"/*_combined.py "$DAGS/"
  cp -rv "$WORK"/packages/* "$DAGS/packages/"
  cp -v "$WORK"/tools/probe_new_scrapers.py "$DAGS/tools/"

  say "checking .airflowignore still hides packages/"
  if grep -qx 'packages/' "$DAGS/.airflowignore" 2>/dev/null; then
    note "ok, packages/ is ignored"
  else
    note "WARNING: packages/ is not in $DAGS/.airflowignore - the extractor"
    note "modules may be parsed as DAGs. Add a 'packages/' line."
  fi

  say "do the six DAG files parse?"
  for c in $CODES; do
    if (cd "$DAGS" && "$PY" -c \
        "import ast;ast.parse(open('${c}_combined.py').read())" 2>/dev/null); then
      note "${c}_combined.py parses"
    else
      note "${c}_combined.py FAILED to parse"
    fi
  done

  say "pausing the six DAGs - they must not start on their own"
  for c in $CODES; do
    (cd "$AIRFLOW_HOME_DIR" && AIRFLOW_HOME="$AIRFLOW_HOME_DIR" \
      ./bin/airflow dags pause "$c" >/dev/null 2>&1) \
      && note "$c paused" \
      || note "$c not registered yet (the scheduler needs a minute; re-run this phase)"
  done

  say "Airflow's own view"
  (cd "$AIRFLOW_HOME_DIR" && AIRFLOW_HOME="$AIRFLOW_HOME_DIR" \
    ./bin/airflow dags list 2>/dev/null | grep -E "^(KH|PG|DO|BS|JM|TT)\b") \
    | sed 's/^/    /' || note "none visible yet"
  say "import errors, if any"
  (cd "$AIRFLOW_HOME_DIR" && AIRFLOW_HOME="$AIRFLOW_HOME_DIR" \
    ./bin/airflow dags list-import-errors 2>/dev/null | head -30) | sed 's/^/    /'

  say "next"
  note "run 'dry-test'. Do not unpause until probe and dry-test both look right."
}

# ----------------------------------------------------------------- dry-test
phase_dry_test() {
  say "dry run - SCRAPER_DRY_RUN=1, every load() rolls back"
  note "this DOES fetch the live sites through the proxy pool, so it is slow"
  note "and polite (5 s a page). One city per scraper, the first active one."
  if [ ! -f "$DAGS/packages/cambodia/kh_extr.py" ]; then
    note "not installed yet - run the 'install' phase first"
    return 1
  fi
  for c in $CODES; do
    say "$c"
    (cd "$DAGS" && SCRAPER_DRY_RUN=1 AIRFLOW_HOME="$AIRFLOW_HOME_DIR" \
      timeout -k 60 2400 "$PY" - "$c" <<'PYEOF' 2>&1 | tail -40
import os, sys
sys.path.insert(0, "/home/ubuntu/airflow/dags")
os.environ["SCRAPER_DRY_RUN"] = "1"
code = sys.argv[1]
MODULES = {
    "KH": "packages.cambodia.kh_extr",
    "PG": "packages.papua_new_guinea.pg_extr",
    "DO": "packages.dominican_republic.do_extr",
    "BS": "packages.bahamas.bs_extr",
    "JM": "packages.jamaica.jm_extr",
    "TT": "packages.trinidad_tobago.tt_extr",
}
from packages._helpers.targets import apply_targets
mod = __import__(MODULES[code], fromlist=["x"])
print(f"  targets source: {apply_targets(mod, code)}")
loc = mod.settings.locations[0]
print(f"  dry-testing {code} / {loc}")


class TI:
    """Stand-in for Airflow's task instance: extract -> transform -> load."""

    def __init__(self):
        self.store = {}

    def xcom_push(self, *a, **k):
        pass

    def xcom_pull(self, task_ids):
        return self.store.get(task_ids)


ti = TI()
var = loc.replace(" ", "_")
try:
    ti.store[f"py_extract_data_{var}"] = mod.extract(loc, ti, run_id="drytest")
    ti.store[f"py_transform_{var}"] = mod.transform(loc, ti, run_id="drytest")
    mod.load(loc, ti, run_id="drytest")
    print(f"  {code} dry run finished; nothing was written")
except Exception as e:
    print(f"  {code} FAILED: {type(e).__name__}: {e}")
PYEOF
    ) | sed 's/^/    /'
  done
  say "what to check in the output above"
  note "- 'targets source: db' means it read your ScrapeTarget rows;"
  note "  'fallback' means it used the hardcoded cities instead."
  note "- 'parser paths' should not be empty and rows kept should be > 0."
  note "- the DRY RUN line gives the median rent per room count, in that"
  note "  country's own currency. Sanity-check it against what you'd expect."
  note "- 'sizes - N real' says how much is measured vs inferred."
  note "- JM will show 0 real sizes; that site never prints one."
  note "- BS medians will look like luxury rents, because that source is one"
  note "  high-end brokerage. Expected, and a reason to reconsider BS."
}

# ----------------------------------------------------------------- rollback
phase_rollback() {
  say "removing the six scrapers"
  for c in $CODES; do
    (cd "$AIRFLOW_HOME_DIR" && AIRFLOW_HOME="$AIRFLOW_HOME_DIR" \
      ./bin/airflow dags pause "$c" >/dev/null 2>&1) && note "$c paused"
    rm -fv "$DAGS/${c}_combined.py"
  done
  for d in cambodia papua_new_guinea dominican_republic bahamas jamaica \
           trinidad_tobago; do
    rm -rfv "$DAGS/packages/$d"
  done
  note ""
  note "the five NEW shared helpers are LEFT IN PLACE:"
  note "  structured.py cards.py pipeline.py natscan.py nextjs_listings.py"
  note "Nothing outside this batch imports them, so they are harmless. Delete"
  note "them by hand if you want a clean revert."
  note "sizes.py / targets.py / stealth.py / proxy.py were never touched."
  note "Backups of anything overwritten: /home/ubuntu/backups/scrapers-9countries-*"
  note "No housing_entry rows are touched by this phase."
}

case "$PHASE" in
  look)      phase_look ;;
  probe)     phase_probe ;;
  diagnose)  phase_diagnose ;;
  test)      phase_test ;;
  install)   phase_install ;;
  dry-test)  phase_dry_test ;;
  rollback)  phase_rollback ;;
  *) echo "unknown phase '$PHASE';"
     echo "use look | probe | diagnose | test | install | dry-test | rollback"
     exit 2 ;;
esac
