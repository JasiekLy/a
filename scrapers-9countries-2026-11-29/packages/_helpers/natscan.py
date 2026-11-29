"""One national crawl per run, shared by every active city of that country.

The croatia/oglasnik pattern of 2026-11-11, written down in
``notes/croatia-oglasnik-lessons.md`` and now implemented once instead of per
scraper. It is for portals that have no city in the URL, or a JavaScript-only
city filter: corotos.com.do, propsnoop.com and bettermcrbahamas.com are all like
that.

The shape:
  * crawl the single national rentals list once per run;
  * match each ad to a city from the ad's OWN location text;
  * cache the crawl in ``/tmp/<site_key>_scan.json`` for a few hours, so a dry run
    and the real run - and the three city tasks of one DAG - do not each re-fetch
    the whole site.

That is one polite crawl per run, however many cities are active, which is the
whole point: without the cache, a country with four ScrapeTarget rows would hit
the portal four times over.

The cache is keyed by site and by calendar day, never shared between sites, and a
corrupt or stale file is ignored rather than trusted.
"""
import json
import os
import re
import time

CACHE_DIR = "/tmp"
DEFAULT_TTL_HOURS = 6


def _cache_path(site_key):
    safe = re.sub(r"[^A-Za-z0-9_.-]", "_", str(site_key))
    return os.path.join(CACHE_DIR, f"{safe}_scan.json")


def _read_cache(site_key, ttl_hours):
    path = _cache_path(site_key)
    try:
        age = time.time() - os.path.getmtime(path)
    except OSError:
        return None
    if age > ttl_hours * 3600:
        print(f"scan cache {path} is {age / 3600:.1f} h old (ttl {ttl_hours} h) "
              f"- refetching")
        return None
    try:
        with open(path, encoding="utf-8") as f:
            payload = json.load(f)
    except Exception as e:
        print(f"scan cache {path} unusable ({type(e).__name__}) - refetching")
        return None
    rows = payload.get("rows")
    if not isinstance(rows, list) or not rows:
        return None
    print(f"scan cache {path} hit: {len(rows)} rows, {age / 60:.0f} min old, "
          f"{payload.get('pages')} pages")
    return rows


def _write_cache(site_key, rows, pages, hows):
    path = _cache_path(site_key)
    try:
        tmp = f"{path}.{os.getpid()}.part"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump({"rows": rows, "pages": pages, "hows": hows,
                       "written_at": time.time()}, f)
        os.replace(tmp, path)        # atomic, so a concurrent reader never sees half
        print(f"scan cached to {path}: {len(rows)} rows from {pages} pages")
    except Exception as e:
        print(f"could not write scan cache ({type(e).__name__}) - continuing")


def national_scan(site_key, page_urls, fetch, parse_page, delay=5,
                  ttl_hours=DEFAULT_TTL_HOURS, stop_when_empty=True,
                  page_limit_from=None):
    """Crawl the national list once (or reuse today's cache) and return all rows.

    ``page_urls`` is a callable ``page -> url`` or a finite iterable of urls.
    ``fetch`` is ``url, first -> html or None``.
    ``parse_page`` is ``html -> (rows, n_seen, skipped, how)``.
    ``page_limit_from`` is an optional ``html -> int`` read on page 1, so the crawl
    stops at the site's own last page instead of the hardcoded cap.

    Rows are returned exactly as ``parse_page`` produced them, so each must carry
    whatever location text the caller needs for ``rows_for_city``.
    """
    cached = _read_cache(site_key, ttl_hours)
    if cached is not None:
        return cached

    if callable(page_urls):
        max_pages = 10_000
        urls = None
    else:
        urls = list(page_urls)
        max_pages = len(urls)

    rows, skipped_total, hows = [], {}, {}
    pages_read, limit = 0, max_pages
    for page in range(1, max_pages + 1):
        url = page_urls(page) if urls is None else urls[page - 1]
        html = fetch(url, page == 1)
        if html is None:
            print(f"[page {page}] failed after retries - stopping scan")
            break
        if page == 1 and page_limit_from is not None:
            try:
                site_pages = page_limit_from(html)
            except Exception:
                site_pages = None
            if site_pages:
                limit = min(limit, int(site_pages))
                print(f"site reports {site_pages} pages; reading up to {limit}")

        items, seen, skipped, how = parse_page(html)
        hows[how] = hows.get(how, 0) + 1
        for k, v in (skipped or {}).items():
            skipped_total[k] = skipped_total.get(k, 0) + v
        rows.extend(items)
        pages_read = page
        print(f"[page {page}] via {how} seen={seen} kept={len(items)} "
              f"running total {len(rows)}")
        if stop_when_empty and seen == 0:
            break
        if page >= limit:
            break
        time.sleep(delay)

    print(f"national scan of {site_key}: {len(rows)} rows from {pages_read} "
          f"pages, parser paths {hows}, skipped {skipped_total}")
    if rows:
        _write_cache(site_key, rows, pages_read, hows)
    return rows


def _norm(text):
    """Fold case, accents and punctuation so 'Higüey' matches 'higuey'."""
    import unicodedata
    s = unicodedata.normalize("NFKD", str(text or ""))
    s = "".join(c for c in s if not unicodedata.combining(c))
    return re.sub(r"[^a-z0-9]+", " ", s.lower()).strip()


def rows_for_city(rows, location_ENG, aliases, location_field="_location"):
    """The rows whose own location text matches this city, with ``city`` set.

    ``aliases`` is the ScrapeTarget value: a comma-separated list of the names the
    site uses for this city, e.g. ``"Distrito Nacional, Santo Domingo"``. Matching
    is on normalised whole words, so "Santiago" does not swallow
    "Santiago Rodriguez" unless that is listed too.

    Returns ``(matched_rows, n_considered)``.
    """
    wanted = [_norm(a) for a in str(aliases or "").split(",") if _norm(a)]
    if not wanted:
        wanted = [_norm(location_ENG)]

    out = []
    for row in rows:
        hay = _norm(row.get(location_field, ""))
        if not hay:
            continue
        if any(re.search(rf"(?:^|\s){re.escape(w)}(?:\s|$)", hay) for w in wanted):
            new = dict(row)
            new["city"] = location_ENG.upper()
            new.pop(location_field, None)
            out.append(new)
    print(f"{location_ENG}: {len(out)} of {len(rows)} national rows matched "
          f"{wanted}")
    return out, len(rows)


def strip_location(rows):
    """Drop the helper field before the rows go to parquet."""
    return [{k: v for k, v in r.items() if k != "_location"} for r in rows]
