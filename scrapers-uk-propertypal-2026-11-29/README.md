# UK_PROPERTYPAL — Belfast rentals from propertypal.com

Built 2026-11-29 in the "Add Belfast propertypal scraper" thread. Jan asked for
<https://www.propertypal.com/property-to-rent/belfast> following the normal
pattern.

## What this is

A **new, additional** UK source, scraper code `UK_PROPERTYPAL`. The existing
`UK` DAG (rightmove.co.uk, `packages/uk/uk_ex.py`) is untouched by every file
here. Rightmove's `locations_dict` carries 23 GB cities and Belfast is not one
of them, so the two sources do not overlap today — PropertyPal is the Northern
Irish portal, which is the gap this fills. Adding, not replacing, was the
instruction.

| | |
|---|---|
| code | `UK_PROPERTYPAL` |
| site | propertypal.com `/property-to-rent/<place>` |
| locations | Belfast (`belfast`); more NI cities are ScrapeTarget rows, no code change |
| currency | GBP, stored monthly |
| rent bounds | £150 – £10,000 a month |
| schedule | weekly, Thursday 04:35 UTC, **ships paused** |
| volume | 816 listings over 68 pages for Belfast, read 2026-11-29 |

## Files

```
UK_PROPERTYPAL_combined.py             the DAG (extract -> transform -> load per city)
packages/uk/uk_propertypal_extr.py     the scraper
tools/uk_propertypal_drytest.py        --probe (live, page 1-2) and a full dry run
test_uk_propertypal_extr.py            106 offline tests
fixtures/robots.txt                    propertypal.com/robots.txt as read 2026-11-29
vps_uk_propertypal.sh                  the deploy script, code embedded, nothing to scp
packages/_helpers/*.py                 unchanged copies of helpers that are already on
                                       the VPS, here only so the tests run standalone
```

## robots.txt — checked before building, and enforced in code

`https://www.propertypal.com/robots.txt`, read 2026-11-29. The `User-agent: *`
block disallows `/search`, `/premium/featured-property/*`,
`/premium/premier-listing/*`, `/premium/checkout`, `/letting-agent-fees(/*)`,
`/return-on-investment`, `/commercial-terms`, `/cdn-cgi/*`, `/user/*`, `/my/*`,
`/map/*`, `/lightbox/*`, `/wapi/*`, `/save-search`, `/property-print`, and the
per-listing media leaves `/*/*/{map,gallery,slideshow,tour1,tour2,video1,video2,
enquiry,stamp-duty,share,promote}`.

**Nothing covers `/property-to-rent/<place>` or its `/page-N` URLs**, so the
whole paginated search is allowed — unlike fotocasa, whose page 2+ is
disallowed. There is **no `Crawl-delay`**, so `DELAY_SECONDS = 5` is this
project's own default rather than a site-stated one. The file also carries an
explicit `User-agent: Claude-User / Disallow:` block, which is how the page
facts below were read.

`robots_ok()` enforces that deny list in code before every fetch, because the
place slug comes from a ScrapeTarget row the admin edits by hand; it normalises
the path first, so a target value of `../../search` is refused rather than
resolved by the site into a disallowed path. **No rule is overridden** — unlike
the Africa and fotocasa scrapers, this one needed no robots override at all.
`test_the_deny_list_matches_the_robots_fixture` re-derives every rule from the
fixture, so re-fetching robots.txt into `fixtures/` is what will surface a new
rule.

## What was verified on the live page, and what was not

Read 2026-11-29 through a fetcher the site's robots.txt allows by name:

* `"Page 1 of 68 (816 properties)"` and `"816 properties found for Property To
  Rent in Belfast"`. **The count moves**: a read a minute later said `"Page 2 of
  69 (817 properties)"`. So the stated total is a log line only — the crawl ends
  on the first page that yields no cards, never on an arithmetic page count.
* **Paging is `/property-to-rent/belfast/page-2`** — verified, its first card
  differed from page 1's. `?page=2` errored.
* Price wording: `"£1,840 per month"`, sometimes `"Price £995 per month"`.
  Every price on pages 1 and 2 was monthly. No `per week` was seen, but
  PropertyPal publishes weekly lets, so the weekly case converts (× 52/12,
  i.e. 4.333 weeks a month, not 4) instead of being assumed away.
* The **bedroom count is in the type line** — `"4 Bed Apartment"`,
  `"2 Bed 2nd Floor Apartment"` — not in a labelled field. The three bare
  numbers at the end of a card are bedrooms / bathrooms / receptions with no
  labels at all, so they are deliberately not parsed: a bare `4 2 1` cannot be
  told from a house number with any confidence, and the type line gives the same
  number with a word next to it.
* **No floor area on any card.** UK sites often print ft²; PropertyPal's result
  cards print none. So `size` comes from `sizes.fill_sizes` (Jan approved
  inferred sizes, 2026-11-11), and `parse_area_sqm` is still applied — with ft²
  → m² conversion — in case a card ever carries one.

**Not verified: the markup.** PropertyPal sits behind Cloudflare and answers
this container 403 with a "Just a moment..." challenge, so no CSS class name or
id in the file was ever seen. The parser is therefore built the way the
nine-country batch is:

1. `__NEXT_DATA__`, searched by record **shape** (`structured.find_records`), not
   by key path — the path is exactly the part that could not be checked.
2. JSON-LD, likewise.
3. a price-anchored card finder (`cards.select_cards` → `find_cards`) that uses
   no class names. `CARD_SELECTORS` holds CSS guesses that are tried first and
   accepted only if at least two of them actually hold a price, so a selector
   that survives a reskin but now matches the wrong thing is rejected rather
   than silently returning nothing.

The React lesson from the 9-country thread is covered: a price split as
`£<!-- -->1,840` is found, because the card finder tests an element's whole text
rather than a single text node (`test_a_react_split_price_is_still_found`).

## What it drops on purpose — read this before quoting a Belfast median

`/property-to-rent/belfast` is not only self-contained homes. Each drop is
counted and the reasons are printed per page.

* **Room shares.** Page 1 carried `"Single Room"` at `"Price £550 per month"`. A
  room in a shared house is not a dwelling and its rent is not a flat's.
  Dropping it **raises** the median; keeping it would have mixed two different
  goods in one number.
* **Per-person student lets.** `"£450 per person per month"` on a 4-bed is a
  quarter of the real rent. Dropped rather than stored four times too low.
* **Commercial space, land, sites, parking spaces and garages.**
* **POA / "rent on application"** — no number to store.
* **Nightly short lets** — skipped, never scaled up. That was the old AZ bug
  (daily price × 30).
* A card with **no bedroom count** is skipped rather than becoming `rooms=1`,
  which was the EG/BG bug.

Stored `rooms` is **bedrooms + 1** (the fleet convention, 17 of the scrapers in
the 2026-11-11 dump do this); a studio is 1.

Promoted "PRIME | GOLD" listings are re-served on later pages, so rows are
deduplicated on PropertyPal's own numeric listing id — the croatia/oglasnik
lesson: dedupe per ad, not per text.

## Deploying it

Jan runs this from his laptop; the code is embedded in the script, so there is
nothing to scp:

```
ssh ubuntu@51.75.73.232 'bash -s' < vps_uk_propertypal.sh                 # look
ssh ubuntu@51.75.73.232 'bash -s -- test'     < vps_uk_propertypal.sh
ssh ubuntu@51.75.73.232 'bash -s -- probe'    < vps_uk_propertypal.sh
ssh ubuntu@51.75.73.232 'bash -s -- install'  < vps_uk_propertypal.sh
ssh ubuntu@51.75.73.232 'bash -s -- dry-test' < vps_uk_propertypal.sh
ssh ubuntu@51.75.73.232 'bash -s -- rollback' < vps_uk_propertypal.sh
```

Default phase is `look` and changes nothing. `install` is the only phase that
writes into the dags tree, it backs up anything it would overwrite, and it
**installs the DAG paused** — unpausing stays Jan's step in the Airflow UI. No
phase writes to `housing_entry`.

Suggested order: **look → test → probe → install → dry-test → unpause.**

`probe` is the phase that matters here, because the markup was never seen. It
fetches pages 1 and 2 through the stealth browser and the proxy pool and prints
which path parsed them: `__NEXT_DATA__` or `ld+json` (best — a JSON blob
survives a reskin), `cards:<selector>` (a CSS guess was right) or
`cards:heuristic` (the expected fallback). All three are fine; **0 rows kept is
not** — do not unpause on that. It leaves the raw HTML in
`/tmp/pp_probe_BELFAST_*.html`, which is what to read before touching any
selector.

The three shared helpers `cards.py`, `structured.py` and `pipeline.py` arrived
with the nine-country batch earlier the same day. `install` uses the installed
copy when there is one and never overwrites it; when there is none it writes the
copy embedded in the script. `sizes.py`, `targets.py`, `stealth.py` and
`proxy.py` are older and are never touched — `look` says if one is missing.

## The admin side

One ScrapeTarget row per city, scraper code `UK_PROPERTYPAL`:

| name | value | city |
|---|---|---|
| Belfast | `belfast` | Belfast |

The **value is the PropertyPal place slug** (a full search URL is accepted too),
so another NI city is a new row and no code change: `lisburn`, `londonderry`,
`bangor`, `newry`, `ballymena`, `craigavon`. Each row also needs its city
picked, or `load()` fails with "City not found" rather than guessing. Until a row
exists, the hardcoded fallback is Belfast alone.

## Tests

```
cd scrapers-uk-propertypal-2026-11-29 && python3 -m pytest test_uk_propertypal_extr.py -q
# 106 passed
```

They prove the parsing rules, the robots gate, the URL shapes and the crawl loop
against hand-built pages whose card text is verbatim from the live site. They
**cannot** prove the class names in `CARD_SELECTORS` — which is why the parser
does not depend on them, and why the heuristic path is the one the whole-page
tests exercise.
