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
