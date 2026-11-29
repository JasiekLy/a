"""Shared Scrapling stealth-browser session for the scrapers that need a real browser.

Jan's call (2026-11-14): new scrapers use Scrapling's stealth browser everywhere,
through the shared Webshare pool. No Bright Data (Germany only).

Usage inside an extract task (never at DAG parse time - Scrapling and Xvfb are
heavy imports):

    from packages._helpers.stealth import StealthFetcher

    f = StealthFetcher(profile="ao_luanda", proxy_countries=["PT", "ES", "FR"],
                       locale="pt-PT", wait_selector="div.property, footer")
    try:
        html = f.get("https://casa.sapo.ao/alugar-apartamentos/luanda/")
    finally:
        f.close()

The session is opened lazily, rotated every ROTATE_EVERY pages and reopened with a
new proxy after a failure, the same way the PropertyPro scraper does it.
"""
import gc
import os
import random
import time

# titles that mean "you were blocked", not "here is the page"
BLOCK_TITLES = (
    "just a moment", "attention required", "access denied", "security checkpoint",
    "verifying you are human", "ddos-guard", "bot verification", "are you a robot",
)

ROTATE_EVERY = 8          # reopen the browser every N successful fetches
RETRIES = 3               # attempts per URL, each with a fresh session after a failure
BACKOFF = (10, 20)        # seconds slept between attempts


class StealthFetcher:
    def __init__(self, profile, proxy_countries=None, locale="en-GB",
                 wait_selector=None, timeout=90_000, solve_cloudflare=True):
        self.profile = f"/tmp/stealth_{profile}"
        self.proxy_countries = proxy_countries or []
        self.locale = locale
        self.wait_selector = wait_selector
        self.timeout = timeout
        self.solve_cloudflare = solve_cloudflare
        self._session = None
        self._display = None
        self._fetches = 0

    # ---------------------------------------------------------------- internals
    def _pick_proxy(self):
        # Airflow serves Variables to a running task only, so a plain python
        # process (the probe phase of the handover script) passes a ready-made
        # proxy URL instead. An empty value means "go direct".
        override = os.environ.get("STEALTH_PROXY_URL")
        if override is not None:
            return override or None
        from packages._helpers.proxy import random_proxy
        for countries in (self.proxy_countries, ["GB", "DE", "FR", "US"]):
            if not countries:
                continue
            try:
                return random_proxy(countries)
            except Exception:
                pass
        try:
            return random_proxy()
        except Exception as e:
            print(f"  no proxy available ({type(e).__name__}); going direct")
            return None

    @staticmethod
    def _page_setup(page):
        """Wait for the parsed DOM, not the full load event (ad-heavy listing pages)."""
        try:
            og, ow = page.goto, page.wait_for_load_state
            page.goto = lambda url, **kw: og(url, **{**kw, "wait_until": "domcontentloaded"})
            page.wait_for_load_state = lambda state=None, **kw: ow(
                "domcontentloaded" if state in (None, "load") else state, **kw)
        except Exception as e:
            print(f"  could not patch page loading ({type(e).__name__})")

    def _open(self):
        from scrapling.fetchers import StealthySession
        headed = False
        try:
            if self._display is None:
                from xvfbwrapper import Xvfb
                self._display = Xvfb(width=1920, height=1080)
                self._display.start()
            headed = True
        except Exception as e:
            print(f"  no virtual display ({type(e).__name__}) -- headless")
        s = StealthySession(
            headless=not headed, real_chrome=True, solve_cloudflare=self.solve_cloudflare,
            locale=self.locale, user_data_dir=self.profile, page_setup=self._page_setup,
            disable_resources=False, block_ads=True, block_webrtc=True, hide_canvas=True,
            allow_webgl=True, google_search=True, network_idle=False, retries=1,
            timeout=self.timeout, proxy=self._pick_proxy(),
        )
        s.__enter__()
        self._session = s
        self._fetches = 0

    def _close_session(self):
        if self._session is not None:
            try:
                self._session.__exit__(None, None, None)
            except Exception as e:
                print("  session close err:", type(e).__name__)
        self._session = None
        gc.collect()

    # ------------------------------------------------------------------- public
    def get(self, url, first=False):
        """Returns the page HTML, or None when every attempt was blocked or failed."""
        for attempt in range(1, RETRIES + 1):
            if self._session is None:
                self._open()
            elif self._fetches >= ROTATE_EVERY:
                self._close_session()
                self._open()
            try:
                r = self._session.fetch(url, google_search=first,
                                        wait_selector=self.wait_selector)
                title = (r.css("title::text").get() or "").lower() if r is not None else ""
                if r is not None and r.status == 200 and not any(b in title for b in BLOCK_TITLES):
                    self._fetches += 1
                    return r.html_content
                print(f"  {url}: attempt {attempt}/{RETRIES} status "
                      f"{getattr(r, 'status', None)}, title {title[:60]!r}")
            except Exception as e:
                # type only: proxy errors can carry the proxy URL with its credentials
                print(f"  {url}: attempt {attempt}/{RETRIES} {type(e).__name__}")
            self._close_session()
            time.sleep(random.uniform(*BACKOFF))
        return None

    def close(self):
        self._close_session()
        if self._display is not None:
            try:
                self._display.stop()
            except Exception:
                pass
            self._display = None
