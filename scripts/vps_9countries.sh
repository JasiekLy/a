#!/usr/bin/env bash
# vps_9countries.sh - the 2026-11-29 nine-country scraper batch.
#
# Six new scrapers (KH Cambodia, PG Papua New Guinea, DO Dominican Republic,
# BS Bahamas, JM Jamaica, TT Trinidad and Tobago). Azerbaijan, Kosovo and Guyana
# were NOT built - see the "blocked" section printed by the `look` phase.
#
# Run it from Jan's laptop:
#     ssh ubuntu@51.75.73.232 'bash -s' < vps_9countries.sh              # look
#     ssh ubuntu@51.75.73.232 'bash -s -- probe' < vps_9countries.sh
#     ssh ubuntu@51.75.73.232 'bash -s -- install' < vps_9countries.sh
#     ssh ubuntu@51.75.73.232 'bash -s -- dry-test' < vps_9countries.sh
#     ssh ubuntu@51.75.73.232 'bash -s -- rollback' < vps_9countries.sh
#
# Default phase is `look`, which changes nothing. `install` is the only phase
# that writes files, and it installs the DAGs PAUSED. Unpausing stays Jan's step
# in the Airflow UI, and nothing here clears or triggers a run.
#
# WHY THE PROBE PHASE MATTERS MORE THAN USUAL HERE
# The scrapers were written in a container that cannot reach any of the six
# portals, so no CSS selector in them was ever checked against real markup. They
# parse __NEXT_DATA__ and JSON-LD first and fall back to a structure-agnostic
# card finder, and their unit tests pass against synthetic pages - but only
# `probe` tells you whether they understand the real thing. Run `probe` before
# `install`, and do not unpause a scraper whose probe reported kept=0.

set -uo pipefail

PHASE="${1:-look}"
AIRFLOW_HOME_DIR="/home/ubuntu/airflow"
DAGS="$AIRFLOW_HOME_DIR/dags"
PY="$AIRFLOW_HOME_DIR/bin/python"
AIRFLOW="$AIRFLOW_HOME_DIR/bin/airflow"
CODES="KH PG DO BS JM TT"
STAMP="$(date -u +%Y%m%dT%H%M%SZ)"
BACKUP="/home/ubuntu/backups/scrapers-9countries-$STAMP"
PROBE_DIR="/tmp/probe-9countries-$STAMP"

say() { printf '\n=== %s\n' "$*"; }
note() { printf '    %s\n' "$*"; }

# --------------------------------------------------------------------- look
phase_look() {
  say "where things are"
  note "AIRFLOW_HOME=$AIRFLOW_HOME_DIR"
  for p in "$PY" "$AIRFLOW" "$DAGS"; do
    [ -e "$p" ] && note "found   $p" || note "MISSING $p   <-- stop and check"
  done

  say "scrapers repo state"
  if [ -d "$DAGS/.git" ]; then
    git -C "$DAGS" log --oneline -5 2>/dev/null | sed 's/^/    /'
    note "branch: $(git -C "$DAGS" rev-parse --abbrev-ref HEAD 2>/dev/null)"
    local dirty
    dirty="$(git -C "$DAGS" status --porcelain 2>/dev/null | wc -l)"
    note "uncommitted files: $dirty"
  else
    note "$DAGS is not a git repo"
  fi

  say "do these six codes already exist?"
  for c in $CODES; do
    if [ -f "$DAGS/${c}_combined.py" ]; then
      note "${c}: ${c}_combined.py ALREADY PRESENT  <-- install would overwrite it"
    else
      note "${c}: not installed"
    fi
  done

  say "Azerbaijan: a scraper already exists, and it is suspect"
  note "AZ_combined.py + packages/azerbaijan/az_extr.py read gunlukevler.az,"
  note "which is a DAILY-let site, and the code does price * 30. So existing AZ"
  note "rows are short-let rates scaled to a month, not long-term rents."
  if [ -f "$DAGS/AZ_combined.py" ]; then
    note "AZ_combined.py is present on this box."
    grep -n '\* 30' "$DAGS/packages/azerbaijan/az_extr.py" 2>/dev/null \
      | sed 's/^/      /' || true
  fi
  note "No replacement was built: arenda.az robots.txt disallows"
  note "/filtirli-axtaris/, its only listing path, and bina.az and tap.az"
  note "refused every fetch from the build container. Run the 'probe' phase -"
  note "it checks bina.az from THIS box, which may see it differently."

  say "countries deliberately NOT built"
  note "AZ Azerbaijan - see above; needs the bina.az probe to settle it."
  note "XK Kosovo    - merrjep.com robots.txt states in prose that collecting"
  note "               content for 'price or listing aggregation' is prohibited,"
  note "               and bans ClaudeBot outright. That is our exact use case,"
  note "               so it was left alone. Needs Jan's explicit call."
  note "GY Guyana    - no portal exists. 592property.com carries 4 rentals,"
  note "               rentme.gy serves a JS shell with no listings in the HTML,"
  note "               the rest are single-agency sites with a dozen ads."

  say "ScrapeTarget rows for the new codes"
  if [ -f "$AIRFLOW_HOME_DIR/scrape_targets.json" ]; then
    "$PY" - <<'PYEOF' 2>/dev/null || note "could not read the snapshot"
import json
snap = json.load(open("/home/ubuntu/airflow/scrape_targets.json"))
rows = snap.get("scrapers", {})
print(f"    snapshot generated {snap.get('generated_at')}")
for code in ("KH", "PG", "DO", "BS", "JM", "TT"):
    got = rows.get(code)
    if not got:
        print(f"    {code}: NO ROWS - the scraper will use its hardcoded "
              f"fallback locations until you add them in the admin")
    else:
        for r in got:
            print(f"    {code}: {r['name']!r} -> {r['value']!r}")
PYEOF
  else
    note "no scrape_targets.json yet; sync_scrape_targets writes it every 5 min"
  fi
  note ""
  note "NOTE on the target VALUES for these six:"
  note "  KH  a /rent/ slug, e.g. 'phnom-penh'"
  note "  PG  a /rent/ slug, e.g. 'port-moresby'"
  note "  JM  the numeric SearchParish id, e.g. '1' for Kingston / St Andrew"
  note "  DO/TT/BS  a COMMA-SEPARATED alias list, not a slug - those three sites"
  note "  have no city in the URL, so each ad is matched to a city by the text"
  note "  the site prints, e.g. 'Distrito Nacional, Santo Domingo Este'"

  say "existing rows for these countries (should be none)"
  "$PY" - <<'PYEOF' 2>/dev/null || note "could not query the database"
from airflow.providers.postgres.hooks.postgres import PostgresHook
conn = PostgresHook(postgres_conn_id="LW").get_conn()
with conn.cursor() as cur:
    cur.execute("""
        SELECT s.code, count(e.id), round(avg(e.rent))
        FROM housing_scraper s
        LEFT JOIN housing_scrapetarget t ON t.scraper_id = s.id
        LEFT JOIN housing_entry e ON e.city_id = t.city_id
        WHERE s.code IN ('KH','PG','DO','BS','JM','TT','AZ')
        GROUP BY s.code ORDER BY s.code""")
    for code, n, avg in cur.fetchall():
        print(f"    {code}: {n} rows, mean rent {avg}")
conn.close()
PYEOF

  say "next"
  note "1. 'probe'    - read the six live pages, confirm the parsers work"
  note "2. 'install'  - copy the files in, DAGs paused"
  note "3. 'dry-test' - SCRAPER_DRY_RUN=1, writes nothing"
  note "4. you unpause in the Airflow UI, one at a time"
}

# -------------------------------------------------------------------- probe
phase_probe() {
  say "probing the six portals from this box"
  note "this only GETs the listing path each scraper uses, one page per site"
  if [ ! -f "$DAGS/tools/probe_new_scrapers.py" ]; then
    note "tools/probe_new_scrapers.py is not installed yet."
    note "Run the 'install' phase first, or probe from the staging copy below."
    if [ -d "/tmp/9countries-staging" ]; then
      note "using /tmp/9countries-staging"
      (cd /tmp/9countries-staging && "$PY" tools/probe_new_scrapers.py \
        --save "$PROBE_DIR") || true
    fi
    return
  fi
  mkdir -p "$PROBE_DIR"
  (cd "$DAGS" && "$PY" tools/probe_new_scrapers.py --save "$PROBE_DIR") || true
  say "Azerbaijan sources, from this box"
  (cd "$DAGS" && "$PY" tools/probe_new_scrapers.py --azerbaijan) || true
  say "saved pages"
  note "$PROBE_DIR - keep these; re-run a single parser against one with"
  note "  $PY tools/probe_new_scrapers.py --file $PROBE_DIR/KH.html KH"
}

# ------------------------------------------------------------------ install
phase_install() {
  say "backing up anything install would overwrite"
  mkdir -p "$BACKUP"
  for c in $CODES; do
    [ -f "$DAGS/${c}_combined.py" ] && cp -v "$DAGS/${c}_combined.py" "$BACKUP/"
  done
  for f in packages/_helpers/structured.py packages/_helpers/cards.py \
           packages/_helpers/pipeline.py packages/_helpers/natscan.py \
           packages/_helpers/nextjs_listings.py; do
    [ -f "$DAGS/$f" ] && cp -v "$DAGS/$f" "$BACKUP/"
  done
  note "backup dir: $BACKUP (empty is fine - it means nothing was overwritten)"

  say "installing"
  if [ ! -d "/tmp/9countries-staging" ]; then
    note "ERROR: /tmp/9countries-staging not found."
    note "This script does not carry the code. Put the files there first:"
    note "  scp -r scrapers-*-2026-11-29/ ubuntu@51.75.73.232:/tmp/9countries-staging/"
    note "or clone the PR branch on this box and point the staging dir at it."
    return 1
  fi
  mkdir -p "$DAGS/packages/_helpers" "$DAGS/tools"
  cp -v /tmp/9countries-staging/*_combined.py "$DAGS/" || true
  cp -rv /tmp/9countries-staging/packages/* "$DAGS/packages/" || true
  cp -v /tmp/9countries-staging/tools/probe_new_scrapers.py "$DAGS/tools/" || true

  say "checking .airflowignore still hides packages/"
  if grep -qx 'packages/' "$DAGS/.airflowignore" 2>/dev/null; then
    note "ok, packages/ is ignored"
  else
    note "WARNING: packages/ is not in $DAGS/.airflowignore - the extractor"
    note "modules may be parsed as DAGs. Add a 'packages/' line."
  fi

  say "do the six DAGs import?"
  for c in $CODES; do
    if (cd "$DAGS" && "$PY" -c "import ast,sys; ast.parse(open('${c}_combined.py').read())" 2>/dev/null); then
      note "${c}_combined.py parses"
    else
      note "${c}_combined.py FAILED to parse"
    fi
  done

  say "pausing the six DAGs (they should install paused; make sure)"
  for c in $CODES; do
    (cd "$AIRFLOW_HOME_DIR" && AIRFLOW_HOME="$AIRFLOW_HOME_DIR" \
      ./bin/airflow dags pause "$c" 2>/dev/null) \
      && note "$c paused" || note "$c not registered yet (scheduler needs a minute)"
  done

  say "Airflow's own view"
  (cd "$AIRFLOW_HOME_DIR" && AIRFLOW_HOME="$AIRFLOW_HOME_DIR" \
    ./bin/airflow dags list 2>/dev/null | grep -E "^(KH|PG|DO|BS|JM|TT)\b") \
    | sed 's/^/    /' || note "none visible yet"
  (cd "$AIRFLOW_HOME_DIR" && AIRFLOW_HOME="$AIRFLOW_HOME_DIR" \
    ./bin/airflow dags list-import-errors 2>/dev/null | head -30) | sed 's/^/    /'

  say "next"
  note "run 'dry-test'. Do not unpause until both probe and dry-test look right."
}

# ----------------------------------------------------------------- dry-test
phase_dry_test() {
  say "dry run - SCRAPER_DRY_RUN=1, every load() rolls back"
  note "this DOES fetch the live sites, so it is slow and polite (5 s a page)"
  for c in $CODES; do
    say "$c"
    (cd "$DAGS" && SCRAPER_DRY_RUN=1 AIRFLOW_HOME="$AIRFLOW_HOME_DIR" "$PY" - <<PYEOF
import os, sys
sys.path.insert(0, "$DAGS")
os.environ["SCRAPER_DRY_RUN"] = "1"
MODULES = {
    "KH": "packages.cambodia.kh_extr",
    "PG": "packages.papua_new_guinea.pg_extr",
    "DO": "packages.dominican_republic.do_extr",
    "BS": "packages.bahamas.bs_extr",
    "JM": "packages.jamaica.jm_extr",
    "TT": "packages.trinidad_tobago.tt_extr",
}
mod = __import__(MODULES["$c"], fromlist=["x"])
loc = mod.settings.locations[0]
print(f"  dry-testing $c / {loc}")


class TI:
    """Stand-in for Airflow's task instance: extract -> transform -> load."""
    def __init__(self):
        self.store = {}

    def xcom_pull(self, task_ids):
        return self.store.get(task_ids)


ti = TI()
var = loc.replace(" ", "_")
try:
    ti.store[f"py_extract_data_{var}"] = mod.extract(loc, ti, run_id="drytest")
    ti.store[f"py_transform_{var}"] = mod.transform(loc, ti, run_id="drytest")
    mod.load(loc, ti, run_id="drytest")
    print("  $c dry run finished; nothing was written")
except Exception as e:
    print(f"  $c FAILED: {type(e).__name__}: {e}")
PYEOF
    ) 2>&1 | sed 's/^/    /'
  done
  say "what to check in the output above"
  note "- 'parser paths' should not be empty and rows kept should be > 0"
  note "- the median rent should look right for that city in its own currency"
  note "- 'sizes - N real' tells you how much is measured vs inferred"
  note "- JM will show 0 real sizes; that site never prints one"
  note "- BS medians will look like luxury rents, because that source is one"
  note "  high-end brokerage. That is expected, and a reason to reconsider BS."
}

# ----------------------------------------------------------------- rollback
phase_rollback() {
  say "removing the six scrapers"
  for c in $CODES; do
    (cd "$AIRFLOW_HOME_DIR" && AIRFLOW_HOME="$AIRFLOW_HOME_DIR" \
      ./bin/airflow dags pause "$c" 2>/dev/null) && note "$c paused"
    rm -fv "$DAGS/${c}_combined.py"
  done
  for d in cambodia papua_new_guinea dominican_republic bahamas jamaica \
           trinidad_tobago; do
    rm -rfv "$DAGS/packages/$d"
  done
  note "the five shared helpers in packages/_helpers/ are LEFT IN PLACE:"
  note "  structured.py cards.py pipeline.py natscan.py nextjs_listings.py"
  note "They are new files that nothing else imports, so they are harmless."
  note "Delete them by hand if you want a clean revert."
  note "Backups of anything overwritten: /home/ubuntu/backups/scrapers-9countries-*"
  note "No housing_entry rows are touched by this phase."
}

case "$PHASE" in
  look)      phase_look ;;
  probe)     phase_probe ;;
  install)   phase_install ;;
  dry-test)  phase_dry_test ;;
  rollback)  phase_rollback ;;
  *) echo "unknown phase '$PHASE'; use look | probe | install | dry-test | rollback"
     exit 2 ;;
esac
