"""Scraper locations from the dashboard admin.

apply_targets(extractor, "PL") replaces the extractor's hardcoded location dict with the
active locations from the snapshot file (written every 5 minutes by sync_scrape_targets).
If the file is missing, unreadable, or has no entry for that code, the hardcoded dict is kept.
"""
import json
import logging
import os

SNAPSHOT = os.environ.get("SCRAPE_TARGETS_FILE", "/home/ubuntu/airflow/scrape_targets.json")
log = logging.getLogger(__name__)


def _snapshot():
    try:
        with open(SNAPSHOT, encoding="utf-8") as f:
            return json.load(f)
    except Exception as e:  # missing or broken file -> fall back
        log.warning("scrape targets snapshot not usable (%s); using hardcoded locations", e)
        return None


def _location_dict(extractor, settings):
    locs = settings.locations
    if isinstance(locs, dict):
        return locs
    keys = list(locs)
    for name, value in vars(extractor).items():
        if isinstance(value, dict) and "location" in name.lower() and all(k in value for k in keys):
            return value
    raise RuntimeError(f"can't find the location dict of {extractor.__name__}")


def apply_targets(extractor, code):
    """Returns 'db' if the admin's locations were applied, 'fallback' otherwise."""
    snap = _snapshot()
    rows = (snap or {}).get("scrapers", {}).get(code)
    if rows is None:
        return "fallback"
    settings = getattr(extractor, "settings", None) or getattr(extractor, "SETTINGS")
    src = _location_dict(extractor, settings)
    was_dict = isinstance(settings.locations, dict)
    src.clear()
    src.update({r["name"]: r["value"] for r in rows})
    if not was_dict:
        settings.locations = list(src.keys())
    return "db"


def resolve_city(cursor, code, location_name, city_name):
    """Like cursor.fetchone() for the city id: (id,) or None.
    Uses the city chosen for this location in the admin; falls back to the old name lookup."""
    cursor.execute(
        """SELECT t.city_id FROM housing_scrapetarget t JOIN housing_scraper s ON s.id = t.scraper_id
           WHERE s.code = %s AND t.name = %s AND t.city_id IS NOT NULL""",
        (code, location_name),
    )
    row = cursor.fetchone()
    if row:
        return row
    cursor.execute("SELECT id FROM housing_city WHERE name = %s", (city_name,))
    return cursor.fetchone()


def record_counts(cursor, code, location_name, scraped, inserted):
    """Store this run's counts on the location (shown on the scraper health page). Never fails the load."""
    try:
        cursor.execute(
            """UPDATE housing_scrapetarget t
               SET prev_scraped_count = t.last_scraped_count, last_scraped_count = %s,
                   last_row_count = %s, last_success_at = now()
               FROM housing_scraper s WHERE s.id = t.scraper_id AND s.code = %s AND t.name = %s""",
            (int(scraped), int(inserted), code, location_name),
        )
    except Exception as e:
        log.warning("could not record counts for %s/%s: %s", code, location_name, e)
