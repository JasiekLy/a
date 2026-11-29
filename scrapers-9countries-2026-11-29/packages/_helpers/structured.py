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
