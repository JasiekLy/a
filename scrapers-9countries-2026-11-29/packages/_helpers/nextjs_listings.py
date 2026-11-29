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
