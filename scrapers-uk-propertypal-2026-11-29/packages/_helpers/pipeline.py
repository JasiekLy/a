"""Shared transform/load for the scrapers added on 2026-11-29.

Six new scrapers (KH, PG, DO, BS, JM, TT) were added in one go, and their
transform and load steps are identical - bounds, IQR, the one-month duplicate
check, ``resolve_city``, ``record_counts`` and the ``SCRAPER_DRY_RUN`` rollback.
Writing that six times is how the fleet drifted before: the EG scraper has no dry
run, the old AZ one inserted a tuple as a city id, HU scraped sale prices for
months. One copy, six callers.

Each extractor still defines its own ``extract`` / ``transform`` / ``load`` so
Airflow's PythonOperator keeps finding them by name; they just delegate here.

Imports Airflow and psycopg2 lazily, so this module is safe at DAG parse time.
"""
import os
import re
from datetime import datetime

import pandas as pd
import pytz

from packages._helpers.sizes import SIZE_MAX, SIZE_MIN
from packages._helpers.targets import record_counts, resolve_city

COLUMNS = ["city", "description", "rent", "rooms", "size", "other_cost"]
COMPARE_COLS = ["rent", "other_cost", "rooms", "description"]
WARSAW = "Europe/Warsaw"


def tmp_path(code, location_ENG, context=None, suffix=""):
    """A per-run parquet path, so two runs of one DAG never share a file."""
    run_id = re.sub(r"[^A-Za-z0-9]", "", str((context or {}).get("run_id") or "run"))[-16:]
    loc = re.sub(r"[^A-Za-z0-9_]", "", location_ENG.replace(" ", "_"))
    return f"/tmp/housing_{code}_{loc}_{run_id}{suffix}.parquet"


def unlink(path):
    try:
        if path:
            os.unlink(path)
    except OSError:
        pass


def save(rows, code, location_ENG, context, require_rows=True, source=""):
    """Write extract()'s rows to parquet, or fail loudly when there are none.

    The standing rule after the Pakistan 503 and Egypt checks: a run that
    collected nothing must fail the task, never write an empty parquet, because a
    green DAG with zero rows is invisible until a month of data is missing.
    """
    if require_rows and not rows:
        raise RuntimeError(
            f"No listings collected for {location_ENG} ({code}). Every page was "
            f"blocked, empty, or parsed to nothing{' - ' + source if source else ''}. "
            f"Check whether the site changed or is serving an anti-bot page.")
    out = tmp_path(code, location_ENG, context)
    pd.DataFrame(rows, columns=COLUMNS).to_parquet(out, index=False)
    return out


def transform(code, location_ENG, ti, context, rent_min, rent_max):
    """Coerce, bound, de-duplicate and de-outlier. Returns the clean parquet path."""
    from airflow.exceptions import AirflowSkipException

    location_var = location_ENG.replace(" ", "_")
    src = ti.xcom_pull(task_ids=f"py_extract_data_{location_var}")
    if not src:
        raise AirflowSkipException(f"No extract output for {location_ENG}")
    df = pd.read_parquet(src)

    num = ["rent", "rooms", "size", "other_cost"]
    df[num] = df[num].apply(pd.to_numeric, errors="coerce")
    df = df.dropna(subset=["rent", "rooms", "size"]).drop_duplicates()

    before = len(df)
    df = df[df["rent"].between(rent_min, rent_max)
            & df["size"].between(SIZE_MIN, SIZE_MAX)
            & (df["rooms"] >= 1)]
    print(f"{location_ENG}: dropped {before - len(df)} of {before} rows outside "
          f"rent {rent_min:,}-{rent_max:,} or size {SIZE_MIN}-{SIZE_MAX} m2")

    df = drop_iqr_outliers(df)
    if df.empty:
        raise AirflowSkipException(f"No clean rows for {location_ENG}")

    out = tmp_path(code, location_ENG, context, "_clean")
    df.to_parquet(out, index=False)
    unlink(src)
    print(f"{location_ENG}: {len(df)} clean rows -> {out}")
    return out


def drop_iqr_outliers(df):
    """Drop rent outliers per room count (1.5 x IQR), skipping thin groups.

    A group under 8 rows is left alone: with 5 listings the quartiles are noise
    and the rule would throw away real spread.
    """
    keep = pd.Series(True, index=df.index)
    for _, g in df.groupby("rooms"):
        if len(g) < 8:
            continue
        q1, q3 = g["rent"].quantile([0.25, 0.75])
        iqr = q3 - q1
        keep[g.index] = g["rent"].between(q1 - 1.5 * iqr, q3 + 1.5 * iqr)
    return df[keep]


def load(code, location_ENG, ti, context, currency=""):
    """Insert the new rows for this location, or roll back under SCRAPER_DRY_RUN.

    New rows are those whose (rent, other_cost, rooms, description) is not already
    in the last month for that city. Because every new scraper puts ``#<listing
    id>`` at the front of the description, that key is per-ad rather than per text,
    which is the croatia/oglasnik lesson.
    """
    from airflow.exceptions import AirflowSkipException
    from airflow.providers.postgres.hooks.postgres import PostgresHook
    from psycopg2.extras import execute_values

    location_var = location_ENG.replace(" ", "_")
    src = ti.xcom_pull(task_ids=f"py_transform_{location_var}")
    if not src:
        raise AirflowSkipException(f"Nothing to load for {location_ENG}")
    df = pd.read_parquet(src)
    if df.empty:
        raise AirflowSkipException(f"Nothing to load for {location_ENG}")
    df = df.astype({"rent": "float", "rooms": "float", "size": "float",
                    "other_cost": "float", "description": "string"})

    conn = PostgresHook(postgres_conn_id="LW").get_conn()
    try:
        with conn.cursor() as cur:
            city_name = location_ENG.upper().strip()
            found = resolve_city(cur, code, location_ENG, city_name)
            if found is None:
                raise ValueError(
                    f"City not found for {location_ENG}: no city on the {code} scrape "
                    f"target and no housing_city named {city_name}. Add the city in "
                    f"the admin and point the ScrapeTarget row at it.")
            city_id = found[0]

            cur.execute(
                """SELECT rent, other_cost, rooms, description FROM housing_entry
                   WHERE city_id = %s
                     AND date_of_retrieval >= CURRENT_DATE - INTERVAL '1 month'""",
                (city_id,),
            )
            old = pd.DataFrame(cur.fetchall(), columns=COMPARE_COLS)
            if not old.empty:
                old = old.astype({"rent": float, "other_cost": float,
                                  "rooms": float, "description": str})
                key_old = set(map(tuple, old.values.tolist()))
                mask = [tuple(r) not in key_old
                        for r in df[COMPARE_COLS].values.tolist()]
                new_rows = df[mask]
            else:
                new_rows = df

            now = datetime.now(pytz.timezone(WARSAW))
            values = [(r.rent, r.other_cost, r.size, r.rooms, r.description, city_id, now)
                      for r in new_rows.itertuples(index=False)]

            if os.environ.get("SCRAPER_DRY_RUN"):
                print(f"DRY RUN {city_name} ({code}): {len(df)} scraped, "
                      f"{len(values)} would be inserted; median rent "
                      f"{df['rent'].median():,.0f} {currency}")
                print(df.assign(r=df["rooms"].clip(upper=5))
                        .groupby("r")["rent"].agg(["count", "median"]))
                print(f"median size {df['size'].median():,.0f} m2")
                conn.rollback()
                return

            if values:
                execute_values(cur, """INSERT INTO housing_entry
                    (rent, other_cost, size, rooms, description, city_id,
                     date_of_retrieval) VALUES %s""", values, page_size=1000)
            record_counts(cur, code, location_ENG, len(df), len(values))
            print(f"{city_name} ({code}): {len(df)} scraped, {len(values)} new")
        conn.commit()
    finally:
        conn.close()
        unlink(src)
