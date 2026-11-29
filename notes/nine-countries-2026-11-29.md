# Nine new countries: portal research — 2026-11-29

Thread: "Add 9 new country scrapers". Jan asked for Jamaica, Dominican Republic,
Bahamas, Papua New Guinea, Azerbaijan, Kosovo, Cambodia, Guyana and Trinidad and
Tobago. **Six shipped, three blocked.**

Code drop: `/mnt/project-files/scrapers-9countries-2026-11-29/` (see its
`README.md`). Handover script: `/mnt/project-files/scripts/vps_9countries.sh`.

## How this was researched, and the limit on it

The container could reach **none** of the candidate portals — the egress policy
refused every one with a proxy 403. The browser pane on Jan's laptop was not
available to this thread, and there was no device shell, so there was no way to
fetch raw HTML.

Everything below was read on 2026-11-29 through a text-extraction fetch, which
returns page **text** but strips `<script>` blocks. So:

* **robots.txt rules, listing counts, field sets, price formats, rental periods,
  paging schemes and per-district URL paths: read and reliable.**
* **Markup: unknown.** Whether each site ships `__NEXT_DATA__` or JSON-LD could
  not be confirmed either way — the conversion strips exactly those tags.

That shaped the build: parse `__NEXT_DATA__` → JSON-LD → a structure-agnostic
card finder, and ship `tools/probe_new_scrapers.py` so the VPS can confirm which
path actually fires before anything is unpaused.

## Verdicts

| Country | Chosen source | Verdict |
|---|---|---|
| Cambodia | realestate.com.kh | **build** — 10,167 national, 8,680 Phnom Penh |
| Dominican Rep. | corotos.com.do | **build** — 6,651 rental apartments |
| Trinidad & Tobago | propsnoop.com | **build** — 822 (includes commercial) |
| Papua New Guinea | hausples.com.pg | **build** — 466 national, 402 Port Moresby |
| Jamaica | propertyadsja.com | **build** — small, ~33 Kingston apartments |
| Bahamas | bettermcrbahamas.com | **build, but weak** — 310, one luxury broker |
| Azerbaijan | — | **blocked** — robots + unverifiable; see below |
| Kosovo | — | **blocked on the site's terms**; needs Jan's call |
| Guyana | — | **blocked** — no portal exists |

## Per country

### Cambodia — realestate.com.kh ✅
`/rent/<slug>/?page=N`, ~20 cards a page. Header "Found 8,680 residential
properties for rent in Phnom Penh", footer "Page 1 of 434". District paths exist
(`/rent/phnom-penh/`, `/rent/bkk-1/`, `/rent/chroy-changvar/`,
`/rent/chamkarmon/`). Cards: USD (`$1,900`), bedrooms (`4 bed`), size in m²
(`184m²`). Bathrooms only in the URL slug, so not collected. No period on the
card; the site's own FAQ and stats say monthly.

robots.txt (User-agent: `*`): disallows `/api/`, `/v1/`, `/dashboard/`,
`/admin/`, `/django-admin/`, `/accounts/`, `/initiate-chat/`, a listing-image
path and `/listings/*/print/`. A named-bot block (008, oodlebot, TrovitBot,
cbBot, spider, AhrefsBot, MJ12bot, BLEXBot, YakazBot, proximic, rogerbot, dotbot)
gets `Disallow: /`. No crawl-delay. **`/rent/` and `?page=N` are allowed.**

**Trap:** `/rent/` mixes pure rentals with dual-listed ads titled "For Sale &
Rent" or "For Sale/Rent", and the price shown is unlabelled — it may be the sale
price. A $45,000 sale price stored as a monthly rent would pass any sane ceiling
and poison the Phnom Penh median permanently, so those cards are dropped and
counted. A `long-term-rental` category also exists for a purer shard.

### Papua New Guinea — hausples.com.pg ✅
`/rent/<slug>/?page=N`. "Found 402 residential properties for rent in Port
Moresby", "Page 1 of 21". District paths exist (`/rent/port-moresby/`,
`/rent/boroko/`, `/rent/town/`, `/rent/ncd/`).

robots.txt is the **same template** as realestate.com.kh — same named-bot block,
same disallow list. The two sites appear to run the same platform, which is why
they share one parser. **`/rent/` allowed.**

**The thing that matters: prices are per week.** Cards read `K4,000/wk` and the
price filter is labelled "Price (per week)", so everything is ×52/12 = 4.333.
Storing the weekly figure raw would make PNG look 77% cheaper; ×4 would be 7.7%
low. `POA/wk` cards carry no number and are invisible to a price-anchored
finder — compare "seen" against the site's "Found N" to gauge how many.

Beware the site's own numbers: the homepage says "994 homes" and the rent page's
meta description claims "47,000+ listings", while the page itself shows 466. 466
matches "Page 1 of 24" at ~20 a page, so that is the real figure.

### Dominican Republic — corotos.com.do ✅
`/sc/inmuebles-en-alquiler/apartamentos`, "6.651 resultados", "Página 1 de 278".
Server-rendered. Cards: `RD$42,000` / `US$1,350`, `2 habs`, `106 m²`, `2 baños`,
municipality.

robots.txt: `User-agent: *` appears twice — `Allow: /` then a disallow list of
`/cable`, `/api`, `/admin`, `/listings/autocomplete`,
`/listings/contact_by_{whatsapp,email,phone}`, `/listings/*/show_phone`,
`/listings/*/schedule_visit_whatsapp`, `/_nuxt`, `/app_users`. **`/sc/` and
`/anuncio/` are allowed.**

**Why not supercasas.com**, the better-known portal: its rental-only search lives
under `/buscar/`, and its robots.txt disallows both `/buscador/` and `/buscar/`
for `*`. The only allowed paths (`/apartamentos/`) are unfiltered and mix sale
with rent — the same shape as the Egypt `/en/search?*` trap. Off the table unless
they give us a feed. encuentra24's DR site refused every fetch.

**Traps:** cards mix RD$ and US$ (~62×, so a mix-up is catastrophic — a bare `$`
is skipped rather than guessed), and show no period, though the category is
rentals and vacation homes have their own category.

### Trinidad and Tobago — propsnoop.com ✅
`/action/for-rent/`, "Showing 1 – 12 of 822 properties". Cards print the currency
code and the period explicitly: `TTD 6,500/month`, `USD 4,250/month`. Beds and
baths as bare numbers. Floor size usually absent on residential cards.

robots.txt: `User-agent: *` disallows only `/wp-admin/`; `AhrefsBot` gets
`Disallow: /`. **`/action/for-rent/` allowed.**

**Trap:** the 822 includes commercial — warehouses and offices at TTD 47,592/month
next to flats at TTD 3,000, and one card titled "for Sale" while tagged For Rent.
Both are filtered.

Runners-up: terracaribbean.com/Trinidad/Rent has 63 matches and cleaner labelled
fields (a good second source if propsnoop breaks); trinidadrealestate.co.tt has
~19 and is too small.

### Jamaica — propertyadsja.com ✅
propertyadsjamaica.com 302s to propertyadsja.com. Search is
`/search.asp?SearchParish=<id>&SearchListingType=2&SearchPropertyType=1`; page 2
adds `&SearchSB=5&page=2`. Parish 1 = Kingston / St Andrew, "33 listings found".
**The parish is in the URL**, so unlike DO/TT/BS this needs no national scan.

robots.txt: disallows `/cgi-bin/`, `/bin/`, `/ad-sd.asp`. **`/search.asp`
allowed.** (The `ad-sd.asp` line is written `Disallow : /ad-sd.asp` with a space
before the colon, which some parsers ignore; treated as real regardless.)

**Traps:** prices carry a magnitude suffix — `JMD$170K p.m.` is 170,000, not 170,
so without handling it every Jamaican rent would be ~1,000× too low. Both JMD$
and USD$ appear (~155×). **No floor size at all**, so every Jamaican size is
inferred and the methodology file must say so. Cards also carry unlabelled
numbers whose meaning could not be established; nothing is read from them.

Rejected: jamaica-homes.com serves a client-rendered shell (base44) with no
listings in the HTML; realtor.com.jm was unreachable.

### Bahamas — bettermcrbahamas.com ⚠️ ships, but read the caveat
`/rentals/bhs/list-view/`, page 2 is `/2-pg` (not `?page=N`). "310 Real Estate
Listings for Rent in Bahamas". Cards show the period explicitly
(`$50,000 Monthly`, `$32,000 Daily`), bedrooms, full/partial baths, `Sq. Ft.`.
BSD is pegged 1:1 to USD, so no conversion.

robots.txt: disallows only language and section patterns (`*/schools*`,
`*/reno/search*`, `*brochure*`, `*/brokersprint*`, `/fra/article/*`, `/deu*`,
`/spa*`). **`Crawl-Delay: 5`** — honoured, the scraper uses 6 s. `/rentals/`
allowed. The page also carries a meta robots `noindex, nofollow`, which governs
indexing, not crawling.

**Caveat:** it is one brokerage, not a portal. 310 listings nationally, first
page $12,000–$50,000/month, mixed with commercial space and private islands.
Commercial and daily are filtered, but the sample is luxury-skewed and **its
median is not the Bahamian median**. The better source would be the BREA MLS
(mlsbahamas.com) but its robots.txt could not be read at all, so it was not
used. coldwellbankerbahamas.com: robots.txt unreadable too.

**A trap worth remembering:** a first pass filtered the word "lot" as a land
parcel and silently dropped real houses — Bahamian addresses use "Lot" as a house
number ("Ocean Drive Lot-6"). The site's own land category reads "Lots/Acreage",
which is what the filter now matches.

### Azerbaijan ❌ blocked, and the existing scraper is suspect
* **arenda.az**: robots.txt disallows `/filtirli-axtaris/`, which is the only
  path its browsable rent listings live on. Same shape as the Egypt trap. Its
  homepage does render listings server-side, and prices carry the period in the
  title prefix (`Kirayə (günlük)` = daily, `Kirayə (aylıq)` = monthly) with daily
  and monthly ads in the same feed — but the listing index is off limits.
* **bina.az** and **tap.az**: refused every fetch (client error) from the
  research container, so **nothing was concluded** about their robots.txt. That
  may be about the container's IP, not about us. `vps_9countries.sh probe` and
  `probe_new_scrapers.py --azerbaijan` check both from the VPS. If bina.az
  answers and allows its rent path, an `AZ_BINA` scraper is worth building
  (separate code, as with `SAU_BAYUT` / `SAU_HARAJ`).
* **Separately — a real data problem that predates this thread.** An `AZ`
  scraper already exists (`packages/azerbaijan/az_extr.py`) and it reads
  **gunlukevler.az**, a *daily*-let site, with `price * 30` in `parse_listing`.
  So existing Azerbaijani rows are short-let rates scaled to a month, not
  long-term rents. This matches the "Azerbaijan multiplies a daily price by 30"
  note already in `vps-scripts-howto.md`. Deserves its own thread, including
  whether to back up and delete those rows.

### Kosovo ❌ blocked on the site's stated terms
**merrjep.com** is technically the right target: 189,984 in the "Banesa"
apartments category (123,269 under Prishtinë), server-rendered, rent ads priced
clearly as `400 EUR / muaj` (monthly, no daily section seen), and `robots.txt`
gives `User-agent: *` an `Allow: /` with the listings path `/shpallje/` not
disallowed.

**But** its robots.txt preamble states in prose that collecting content for
"building datasets, price or listing aggregation" is prohibited, sets
`Content-Signal: ai-train=no`, and gives `ClaudeBot` (along with GPTBot, CCBot
and `Scrapy`) `Disallow: /`. Price aggregation is precisely this project's
purpose, and the standing rule in `vps-scripts-howto.md` is to check the site's
terms as well as its machine rules. So **no scraper was built.** This is Jan's
call, not a technical blocker — the note is here so the decision is on the
record. njoftime.com (robots `Allow: /`, no disallows) refused every fetch, so
its inventory is unknown.

### Guyana ❌ no portal exists
* **592property.com** — 4 rental listings. GYD with `/mo` and `sqft`, clean
  fields, robots.txt has no directives at all. Just no inventory.
* **rentme.gy** — robots `Allow: /`, but `/browse` returns 4,566 bytes of
  navigation and no listing cards: a JS shell.
* **properties.gy** — Demerara Realty's own site, ~two dozen mixed sale/rent/
  commercial entries, currency shown only as `$` so GYD vs USD is undeterminable.
* **century21.gy** — agency site; its footer "Properties for Rent" link is under
  the disallowed `/busqueda`, and the allowed `/find/for_renta` returns no cards.

Nothing here is worth a DAG. Revisit if a real Guyanese portal appears.

## Lessons worth keeping

* **Check the listing path against robots.txt before anything else.** Two of nine
  (arenda.az, supercasas.com) fail exactly here, both in the same way as the
  Egypt `/en/search?*` breach: a usable site whose *search* path is off limits.
* **robots.txt can carry terms in prose.** merrjep.com allows `*` but forbids
  price aggregation in a comment. A machine-rules-only check would have missed it.
* **A named-bot `Disallow: /` must not be read as applying to `*`.** Most of
  these files have one; attributing it to `*` would have wrongly blocked four
  usable sites. The probe tool's parser is tested for this.
* **The period is the highest-risk field in the batch.** PNG is weekly, the
  Bahamas mixes daily into the same list, the DR and Azerbaijan have separate
  daily sections, Cambodia and the DR print no period at all. The shared
  `to_monthly` converts weekly and yearly and *refuses* to scale a daily rate,
  because that is the bug the existing AZ scraper shipped.
* **Mixed currency on one card list is common outside Europe** — JM, DO and TT
  all do it, at 155×, 62× and 6.8×. Guessing a bare `$` is worse than skipping
  the row.
* **A "biggest portal" can be one brokerage's book.** The Bahamas number will be
  luxury-skewed however clean the parser is. Coverage and representativeness are
  different problems.

## What the VPS added, 2026-11-29 (first real run)

The box could reach what the build container could not, and it changed three
things.

* **Azerbaijan is not entirely closed.** bina.az returns 403 to the VPS as well,
  so that block is about bina.az and not about our egress. arenda.az confirmed
  the `/filtirli-axtaris/` disallow. But **tap.az answered 200**, and its
  `robots.txt` carries only seven `Disallow` lines — `/authentications`,
  `/auth/`, `/pages/rules`, `/pages/advertising`, `/bookmarks`, `/*new` — none
  of which touches a listings path. tap.az is therefore a candidate that could
  not be assessed before. Its terms still need reading, which is the rule the
  Kosovo decision came out of.
* **A structure-agnostic finder is only as good as its anchor.** The card finder
  looked for a price **one text node at a time**, and React splits a price into
  several: `{"$"}{price}` renders as `$<!-- -->1,200`. Both Next.js sites in this
  batch came back `seen=0` while all 93 tests passed, because every fixture
  wrote the price as one string. The lesson is narrower than "selectors are
  fragile": a fixture that is tidier than real markup proves nothing about real
  markup. The finder now matches whole elements, and there are tests in the split
  form, including one that asserts a text-node search finds nothing.
* **A currency symbol that is a letter needs a word boundary.** The bare `K` for
  kina matched the `K1` inside `BKK1`, a Phnom Penh district, so the Cambodian
  finder anchored on ad titles. Any single-letter currency mark (`K`, `R`, `P`,
  `L`) wants the same lookbehind.

Also from that run, worth separate attention: the Webshare pool handed out
nothing (`no proxy available (RuntimeError); going direct`), and all six
scrapers reported `targets source: fallback`, so no ScrapeTarget rows exist for
these codes yet.
