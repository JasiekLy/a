"""Floor-size inference, shared by the scrapers added from 2026-11-14 on.

Jan approved inferred sizes (2026-11-11): keep a listing that has no floor size and
infer m2 from the median real size of the same city + room count in this run, else
the standard table. The caller logs how many were real, median-inferred and table-
inferred, so the dashboard can tell measured sizes from estimates.
"""

MIN_SIZE_SAMPLES = 5          # real sizes needed per room count before a median is used
SIZE_MIN, SIZE_MAX = 15, 800  # m2; anything outside is treated as a typo, not a size


def get_size(rooms):
    """Fallback size by room count (same table as the SA / Jiji / P24AF scrapers)."""
    return {0: 25, 1: 45, 2: 65, 3: 85, 4: 105, 5: 125,
            6: 145, 7: 165, 8: 185, 9: 205, 10: 225}.get(rooms, 300)


def fill_sizes(rows, label=""):
    """Fill rows["size"] where it is None. Each row needs "rooms" and "size".

    Returns (n_real, n_median, n_table) and prints the same one-line summary the
    other scrapers print.
    """
    real_by_rooms = {}
    for r in rows:
        if r.get("size") is not None and SIZE_MIN <= r["size"] <= SIZE_MAX:
            real_by_rooms.setdefault(r["rooms"], []).append(r["size"])
    medians = {k: sorted(v)[len(v) // 2]
               for k, v in real_by_rooms.items() if len(v) >= MIN_SIZE_SAMPLES}

    n_median = n_table = 0
    for r in rows:
        if r.get("size") is None:
            if r["rooms"] in medians:
                r["size"] = medians[r["rooms"]]
                n_median += 1
            else:
                r["size"] = get_size(r["rooms"])
                n_table += 1
    n_real = len(rows) - n_median - n_table
    print(f"{label}: sizes - {n_real} real, {n_median} inferred from the median real "
          f"size (rooms {sorted(medians)}), {n_table} from get_size()")
    return n_real, n_median, n_table
