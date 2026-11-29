# PropertyPal (Belfast) — what was learned, 2026-11-29

Thread: "Add Belfast propertypal scraper". Scraper code `UK_PROPERTYPAL`, shipped
in `/mnt/project-files/scrapers-uk-propertypal-2026-11-29/`.

## Site facts (read 2026-11-29)

* `https://www.propertypal.com/property-to-rent/belfast` — 816 listings, 68
  pages, ~12 cards a page. **The count moves between reads** (a minute later:
  "Page 2 of 69 (817 properties)"), so never end a crawl on an arithmetic page
  count; end it on the first empty page.
* **Paging is `/page-N`**: `/property-to-rent/belfast/page-2` works and really
  serves page 2. `?page=2` errored. (Verified, not assumed.)
* Prices read `"£1,840 per month"`, sometimes `"Price £995 per month"`. All
  monthly on pages 1–2. PropertyPal does publish weekly lets, so handle `per
  week` (× 52/12).
* **Bedrooms live in the type line** — `"4 Bed Apartment"`, `"2 Bed 2nd Floor
  Apartment"`. The three bare numbers on a card are beds / baths / receptions
  with **no labels**, so they are not safely parseable; use the type line.
* **No floor area on result cards.** Despite being a UK site, PropertyPal prints
  no ft² on the list. Sizes have to be inferred (`sizes.fill_sizes`).
* The list mixes in **room shares** (`"Single Room"` at £550/month was on page 1)
  and **per-person student lets** (`"£450 per person per month"`). Both must be
  dropped or the Belfast median is wrong in opposite directions.

## robots.txt

Allows the whole paginated rental search: the `User-agent: *` disallow list
covers `/search`, `/map/*`, `/user/*`, `/my/*`, `/wapi/*`, `/lightbox/*`,
`/save-search`, `/property-print`, `/premium/...`, `/letting-agent-fees`,
`/return-on-investment`, `/commercial-terms`, `/cdn-cgi/*` and the per-listing
media leaves `/*/*/{gallery,map,slideshow,tour1,tour2,video1,video2,enquiry,
stamp-duty,share,promote}`. **No `Crawl-delay`.** Nothing touches
`/property-to-rent/...`, so **no robots override was needed** for this source.

Notable: the file has an explicit `User-agent: Claude-User / Disallow:` block —
PropertyPal allows Claude's user-initiated fetcher outright. That is how the page
facts above were read, and it is worth remembering for the next UK/IE source.

## Container access — the recurring problem

* PropertyPal is behind **Cloudflare**: the cloud container gets `403` with a
  "Just a moment..." challenge for plain curl, with or without browser headers.
* Launching the container's own Playwright/Chromium to pass the challenge was
  **denied by the sandbox**, so there is no browser path from the container.
* Jan's built-in browser pane and Claude in Chrome were both **unavailable in
  this thread** (`browser pane is not available to this thread`, zero connected
  Chrome browsers), so the page could not be inspected interactively either.
* What did work: **WebFetch via the web-fetch subagent**, which the site's
  robots.txt allows by name. It returns the page as **plain text only** —
  hrefs, `<script>` blocks, class names and pagination links are stripped — so
  it is good for counts, wording and formats, and useless for markup.

Consequence, same as the nine-country batch: parse embedded JSON first
(`__NEXT_DATA__` → JSON-LD, matched by record shape) and fall back to a
price-anchored card finder that uses no class names. The `probe` phase of the
deploy script is what actually confirms the markup, from the VPS.

## For next time

* A UK/NI source does **not** mean floor areas are available; check the cards.
* The existing `UK` scraper is rightmove with 23 GB cities and **no Belfast**, so
  NI was simply a gap; `UK_PROPERTYPAL` sits alongside it.
* ScrapeTarget value = the PropertyPal place slug, so Lisburn / Londonderry /
  Bangor / Newry / Ballymena / Craigavon are new admin rows and no code change.
