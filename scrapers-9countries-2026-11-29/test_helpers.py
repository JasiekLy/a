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
