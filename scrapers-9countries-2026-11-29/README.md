# Nine-country scraper batch — 2026-11-29

Thread: "Add 9 new country scrapers". Six scrapers built, three countries blocked.

Handover script: `/mnt/project-files/scripts/vps_9countries.sh`
(`look` default / `probe` / `install` / `dry-test` / `rollback`).
Research notes: `/mnt/project-files/notes/nine-countries-2026-11-29.md`.

## Read this first

These scrapers were written in a container that **cannot reach any of the six
portals** — the egress policy blocks all of them, the browser pane on Jan's
laptop was not reachable from this thread, and there is no device shell. So:

* **Verified** (read on 2026-11-29 through a text-extraction fetch): every
  `robots.txt` and whether our path is allowed, the listing counts, the field
  sets, the price and size formats, the rental periods, the paging scheme, and
  the per-district URL paths.
* **Not verified**: the markup. No CSS class name in this drop was ever seen on
  a real page.

That is why parsing goes **`__NEXT_DATA__` → JSON-LD → a structure-agnostic card
finder** rather than relying on selectors, and why `tools/probe_new_scrapers.py`
exists. **Run the `probe` phase before `install`, and do not unpause a scraper
whose probe reports `kept=0`.**

## What shipped

| Code | Country | Source | Inventory | The thing that would have broken it |
|---|---|---|---|---|
| `KH` | Cambodia | realestate.com.kh `/rent/<slug>/` | 8,680 Phnom Penh | `/rent/` mixes in "For Sale & Rent" ads whose shown price may be the **sale** price — dropped and counted |
| `PG` | Papua New Guinea | hausples.com.pg `/rent/<slug>/` | 402 Port Moresby | prices are **per week** (`K4,000/wk`) → ×52/12 |
| `DO` | Dominican Republic | corotos.com.do `/sc/inmuebles-en-alquiler/apartamentos` | 6,651 | cards mix **RD$ and US$** (~62×) |
| `TT` | Trinidad & Tobago | propsnoop.com `/action/for-rent/` | 822 | the 822 includes **warehouses and offices** at TTD 47k |
| `JM` | Jamaica | propertyadsja.com `/search.asp` | ~33 a parish | `JMD$170K p.m.` means **170,000**, not 170 |
| `BS` | Bahamas | bettermcrbahamas.com `/rentals/bhs/list-view/` | 310 | one **luxury brokerage**, mixed with daily lets — see the warning below |

### The Bahamas caveat

`BS` is the weak one, and weak in a way that biases rather than thins. It is one
brokerage's book, not a portal: 310 listings nationally, first page $12,000 to
$50,000 a month, mixed with commercial space and daily short-lets. The scraper
filters commercial and daily out and converts sq ft, so what it stores is a
monthly residential rent — but the **sample is luxury-skewed and its median is
not the Bahamian median**. The BS methodology file must say so. The better
source would be the BREA MLS (mlsbahamas.com), whose `robots.txt` could not be
read at all, so it was not used. Dropping `BS` is reasonable.

## What did not ship, and why

* **`AZ` Azerbaijan** — arenda.az's `robots.txt` disallows `/filtirli-axtaris/`,
  which is its only listing path (the Egypt `/en/search?*` trap again). bina.az
  and tap.az refused every fetch from the build container, which may be about
  that container's IP rather than about us, so **nothing was concluded about
  bina.az** — `vps_9countries.sh probe` checks it from the VPS.
  Separately: **an `AZ` scraper already exists and its data is suspect.** It
  reads gunlukevler.az, a *daily*-let site, and does `price * 30`, so existing
  Azerbaijani rows are short-let rates scaled to a month. Worth its own thread.
* **`XK` Kosovo** — merrjep.com is the right site technically (189,984 in the
  apartments category, server-rendered, `Allow: /` for `*`, listings path not
  disallowed). But its `robots.txt` preamble states in prose that collecting
  content for "building datasets, price or listing aggregation" is prohibited,
  and it bans `ClaudeBot` outright with `ai-train=no`. That is exactly this
  project's use case, and the standing rule in `vps-scripts-howto.md` is to
  check the site's terms as well as its rules. **Left alone pending Jan's
  explicit call.** njoftime.com refused every fetch.
* **`GY` Guyana** — no portal exists. 592property.com carries **4** rentals,
  rentme.gy serves a JS shell with no listings in the HTML, and
  properties.gy / century21.gy are single-agency sites with a dozen mixed ads.

## Layout

```
KH_combined.py  PG_combined.py  DO_combined.py        # Airflow DAGs, one per code
BS_combined.py  JM_combined.py  TT_combined.py
packages/cambodia/kh_extr.py                          # one package per country
packages/papua_new_guinea/pg_extr.py
packages/dominican_republic/do_extr.py
packages/bahamas/bs_extr.py
packages/jamaica/jm_extr.py
packages/trinidad_tobago/tt_extr.py
packages/_helpers/structured.py                       # NEW shared, see below
packages/_helpers/cards.py
packages/_helpers/pipeline.py
packages/_helpers/natscan.py
packages/_helpers/nextjs_listings.py
tools/probe_new_scrapers.py
test_helpers.py  test_scrapers.py                     # 109 tests, offline
```

This is one drop rather than six `scrapers-<country>-2026-11-29/` folders
because the six share five new helper modules; copying those six times is how
the fleet drifted before.

### The five new shared modules

All are **new files**. None of them edits or replaces anything that already
exists, and nothing outside this batch imports them, so they are safe to leave
behind on a rollback.

* `structured.py` — `__NEXT_DATA__` and JSON-LD extraction, `find_records`
  (locates listing arrays **by the keys they carry**, not by their path in the
  tree, because the path is exactly what could not be verified), price and area
  parsing across both decimal conventions, and `to_monthly`, which converts
  weekly/yearly rents and **refuses** to scale a daily rate.
* `cards.py` — finds listing cards without knowing class names: a card is the
  smallest block holding a price and **exactly one** ad link. The one-ad rule is
  what stops a "Rentals from $500" banner climbing to `<body>` and returning the
  whole page as a single card.
* `pipeline.py` — one copy of transform and load for all six: bounds, IQR, the
  one-month duplicate check, `resolve_city`, `record_counts`, and the
  `SCRAPER_DRY_RUN` rollback.
* `natscan.py` — the croatia/oglasnik pattern for portals with no city in the
  URL: one national crawl per run, cached in `/tmp` for 6 h, each ad matched to a
  city by its own location text. Used by `DO`, `TT` and `BS`.
* `nextjs_listings.py` — the parser shared by `KH` and `PG`, which run the same
  platform (identical `robots.txt` template, same page furniture).

**Expected to exist already** and NOT included here, to avoid overwriting them:
`packages/_helpers/sizes.py`, `targets.py`, `stealth.py`, `proxy.py`.
The tests need `sizes.py` and `targets.py` importable, so run them from a tree
that has both.

## Standing rules this batch follows

* Locations come from **ScrapeTarget rows** via `apply_targets`, with a
  hardcoded fallback — never from a dict as the only source.
* `SCRAPER_DRY_RUN` rolls back in every `load()`, through `pipeline.load`.
* A run that collects nothing **fails loudly** (`pipeline.save`) instead of
  writing an empty parquet.
* Pacing is ≥ 5 s a page everywhere; `BS` uses 6 s because its `robots.txt`
  says `Crawl-Delay: 5`.
* `rooms = bedrooms + 1`, studio = 1 — the convention 17 of the existing
  scrapers use. A card with no bedroom count is **skipped and counted**, not
  defaulted to 1 (the EG/BG bug).
* Missing sizes are **inferred** (`fill_sizes`), not dropped, and every run logs
  real vs inferred.
* Descriptions start with `#<listing id>` so the duplicate check is per ad.
* DAGs install **paused**. Unpausing is Jan's step.

### ScrapeTarget value formats — these differ per scraper

| Code | Value | Example |
|---|---|---|
| `KH` | a `/rent/` slug | `phnom-penh` |
| `PG` | a `/rent/` slug | `port-moresby` |
| `JM` | numeric `SearchParish` id | `1` (Kingston / St Andrew) |
| `DO` | **comma-separated alias list** | `Distrito Nacional, Santo Domingo Este` |
| `TT` | **comma-separated alias list** | `Tunapuna, St Augustine, Trincity` |
| `BS` | **comma-separated alias list** | `Nassau, New Providence, Cable Beach` |

`DO`, `TT` and `BS` take alias lists because those three sites have no city in
the URL, so each ad is matched to a city by the text the site prints.

## FX rates need a human

`DO`, `TT` and `JM` carry both local-currency and USD listings, and store the
local currency. The rate is **not** fetched from the Mercer API the `infocasas`
scraper uses — that code has client credentials hardcoded in the repo and they
should not spread to new files. Instead each reads an Airflow Variable, then an
env var, then a constant:

| Code | Airflow Variable | Env | Fallback constant |
|---|---|---|---|
| `DO` | `do_usd_dop` | `DO_USD_DOP` | 62.0 |
| `TT` | `tt_usd_ttd` | `TT_USD_TTD` | 6.8 |
| `JM` | `jm_usd_jmd` | `JM_USD_JMD` | 155.0 |

**Action for Jan:** set those three Variables in the Airflow UI. The constants
will drift, and every run prints the rate it used and the currency split.

## Tests

109 offline tests, no network and no database:

```
python3 -m pytest test_helpers.py test_scrapers.py -q
```

The fixtures use field values read off the live pages on 2026-11-29 in invented
markup, so they prove the **logic** — currency handling, the weekly and yearly
conversions, the sale and commercial filters, the `K` magnitude suffix, room and
size maths, the id prefix — and they do **not** prove the scrapers understand the
real DOM. Four real bugs were caught this way while writing them:

1. a banner price with no ad link climbed to `<body>` and returned the whole
   page as one card, hiding every real listing;
2. `cards.field()` crashed on a pre-compiled pattern, which is what all six
   scrapers pass;
3. `PG`'s case-insensitive price pattern matched the `k 1` inside `POA/wk 1 bed`,
   turning a price-on-application ad into a rent of 4.33 kina a month;
4. `BS` rejected "Ocean Drive Lot-6" as a land parcel — Bahamian addresses use
   "Lot" as a house number.

## What the first VPS run found, and what was fixed

Jan ran `probe` / `test` / `install` / `dry-test` on 2026-11-29. The 93 tests
passed on the box, all six DAGs installed and parsed paused, and the dry run
proved the warning at the top of this file right: **the card finder understood
neither real page it was shown.**

```
Phnom Penh: 8680 ads advertised, site says 434 pages, reading 40
[page 1] via cards:heuristic seen=0 kept=0
KH FAILED: RuntimeError: No listings collected for Phnom Penh (KH)
```

Two bugs, both now fixed, both in shared code:

1. **`find_cards` searched one text node at a time** -
   `soup.find_all(string=PRICE_RE)`. React and Next.js split a price across
   several text nodes: `{"$"}{price}` renders as `$<!-- -->1,200`, and a
   currency symbol in its own `<span>` is just as common. No single node holds a
   price, so the search found nothing on exactly the modern sites the helper
   exists for. It now matches an **element's whole text** (`_price_elements`),
   which sees `"$ 1,200"` however the markup splits it. Every fixture in this
   drop wrote prices as one string, which is why 93 passing tests could not show
   this; there are now four tests that use the split form, one of which asserts
   that a text-node search finds nothing.
2. **`PRICE_RE` read a district name as a price.** The bare `K` for kina matched
   the `K1` inside `BKK1`, a Phnom Penh district, so the finder anchored on the
   title of every Cambodian ad. It now needs a non-alphanumeric character before
   a bare `K`.

A third problem was in the handover script, not the scrapers: the `probe` phase
ran the parsers out of `$WORK` without `sizes.py` and `targets.py`, which live
in the installed tree, so it died with
`ModuleNotFoundError: No module named 'packages._helpers.sizes'` before it had
saved more than `KH.html`. `write_files` now copies that pair into `$WORK` for
every phase, and `install` still deletes them again before copying anything
back, so the originals are never touched.

`probe` also gained **`--diagnose`**, which does not judge the page but
describes it: whether the listing data is in `__NEXT_DATA__` (and the path and
keys of every listing-shaped array in it), how many single text nodes versus
whole elements match the price pattern, the shapes of every `href`, the climb
from each price up through its ancestors with the verdict at each step, the
card-ish class names in the page, and how many nodes each guessed
`CARD_SELECTORS` entry matches. That is the output to paste if a probe still
reports `kept=0` - it says what is there instead of what failed.

### Second run: DO and TT work, and the other four say why they do not

With the text-node bug fixed, `DO` returned 16 of 16 (median 74,400 DOP, every
size real) and `TT` 12 seen / 4 kept (median 6,500 TTD, skips: 2 commercial,
1 sale, 5 no bedrooms). The `--diagnose` output then named the cause for each of
the remaining four, and all four are fixed here:

* **`KH` and `PG`** - the cards were there all along, 20 of them, class
  `s3-rcard`. The finder threw every one away because the **one-ad-link rule was
  too strict**: a card on this platform links the ad, the agent's office page,
  WhatsApp, Telegram and a phone number, so it counted as five ads and read as a
  results grid. `cards.py` now excludes messaging and agent links
  (`NON_AD_HOST_RE`, `NON_AD_PATH_RE`), tolerates up to `MAX_CARD_ADS` genuine
  ad links, and treats a block as a grid only when it holds several ads **and**
  several prices. `[class*='s3-rcard']` is now the first selector for both.
* **`KH` and `PG`, second cause** - the listing JSON was being rejected too.
  `PG` carries 20 records at
  `props.pageProps.cacheData.results.data.results`, keyed `displayRent`,
  `address`, `currencySign`, `pk` - and `find_records` was told every record must
  carry `id`. This platform uses `pk`, so the one array holding the listings
  failed the test and the parser fell through to the markup. `_ALL` is now empty;
  the price keys alone are selective enough, because the other arrays in the blob
  are search-form options with nothing but `label` and `value`.
* **`JM`** - its ad links are **four-character codes**:
  `propertyadsja.com/QPNV`. No id, no slug, nothing a generic rule can tell from
  a section link, so the finder saw no ad anywhere on a page with 33 listings and
  no block ever became a card. `find_cards`, `select_cards` and `ad_href` now
  take an `ad_re` override, and `jm_extr` passes its own, which still accepts the
  `?PropertyID=51201` form in case the site goes back to printing it.
* **`BS`** - not a parser problem. A plain GET gets **2,563 bytes, status 202, an
  empty title and zero links**: a challenge or a JS shell. The probe now says so
  in those words instead of blaming the parser. The only thing that might read
  that site is the stealth browser the scrapers use, which `dry-test` exercises.
  If it fails there too, drop `BS` - its sample was the weakest in the batch
  anyway.

### Third run: five of six collect, and what the real rows showed

```
KH  cards:[class*='s3-rcard']   20 seen, 13 kept   median $2,200    12/13 sizes real
PG  cards:[class*='s3-rcard']   19 seen, 13 kept   median K16,033    4/13 sizes real
DO  cards:div[class*='listing-card'] 16 seen, 16 kept  median RD$80,600  16/16
TT  cards:heuristic             12 seen,  4 kept   median TT$6,500   0/4
JM  cards:div[class*='thumbnail'] 8 seen,  8 kept   median JMD170,000 0/8
BS  not a results page: 2,563 bytes, status 202, 0 links
```

Reading the rows rather than the counts turned up three more things, all fixed:

* **The descriptions were drifting.** A KH description came back as
  `‹ › 1/3 1 week, 3 days ago Featured Price Negotiable $1,900 Brand-New Twin
  Modern Villa`. The duplicate check in `pipeline.load` compares the
  description over a one-month window, so a relative age baked into it means the
  same ad counts as a new ad on next week's run. `cards.describe` now strips
  carousel counters, relative ages and "Featured"-style badges, and keeps
  everything that describes the property.
* **A sale price reached the DR rows.** One card came in at RD$15,562,000 - a
  sale, in `/inmuebles-en-alquiler/`. The bounds dropped it, as designed, but a
  card that says "venta" and never says "alquil-" is now skipped and counted,
  with the bounds left as the backstop.
* **Port Moresby's first page is mostly new developments** -
  `#marriott-executive-apartments-port-moresby`,
  `#pagahill-paradise-apartments`. Each is one unit type in a building the
  developer lets: a real bedroom count, a real size and a real rent, but
  serviced and priced accordingly. They are kept and the description is prefixed
  `[project]`, so the rows can be separated later instead of quietly lifting the
  median.

Two things to keep in mind about those medians, neither of them a bug: page 1 of
KH and PG is **sorted by Featured/Highlighted**, so a first-page median is not a
city median - a full run reads 40 and 21 pages. And PG's whole premise is that
its prices are **per week**; `K4,000/wk` becoming K17,333 a month is correct, but
if that site ever prints a monthly figure without saying so, every PG rent is
4.33x too high. The probe now prints 170 characters of each sample row rather
than 90, so the `/wk` is visible in the output and can be eyeballed each time.

### Azerbaijan, from the VPS

The probe settled what the build container could not. bina.az returns **403 to
the VPS too**, so it is genuinely closed rather than an artefact of our egress.
arenda.az confirmed the `/filtirli-axtaris/` disallow. But **tap.az answered
200** with only seven `Disallow` lines (`/authentications`, `/auth/`,
`/pages/rules`, `/pages/advertising`, `/bookmarks`, `/*new`), **none of which
covers a listings path** - so tap.az is a live candidate for Azerbaijan that
could not be assessed before, and its terms still need reading.

Two other things that run showed: `no proxy available (RuntimeError); going
direct` means the Webshare pool handed out nothing, and `targets source:
fallback` on all six means no ScrapeTarget rows exist for these codes yet.

## Still open

* Run `probe`, then `dry-test`, then unpause one at a time.
* Methodology files: `dashboard_backend/housing/methodology/{KH,PG,DO,BS,JM,TT}.md`
  are needed when these go live. `BS` and `JM` must state that their sizes are
  largely or wholly inferred, and `BS` that its sample is one luxury brokerage.
* Cities must exist in `housing_city` and be linked on the ScrapeTarget rows, or
  `load()` raises. No City row is created from inside a scraper.
* Jan's call on Kosovo, and on whether `BS` is worth keeping.
* The existing `AZ` scraper's daily-rate bug deserves its own thread.
