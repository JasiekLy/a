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
