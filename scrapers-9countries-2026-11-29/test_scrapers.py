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
