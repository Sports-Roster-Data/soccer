"""BrowserFetcher against a local server (needs a Chromium install).

Set CHROMIUM_PATH to use a browser other than the one Playwright installed.
"""
import os
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer

import pytest

import soccer_scraper as ss

PAGE = b"""<html><head><title>2026 Roster</title></head><body><script>
setTimeout(() => { document.body.innerHTML =
  '<ul><li class="sidearm-roster-player">Rendered</li></ul>' }, 200)</script></body></html>"""


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        found = self.path == '/roster'
        self.send_response(200 if found else 404)
        self.end_headers()
        self.wfile.write(PAGE if found else b'missing')

    def log_message(self, *args):
        pass


@pytest.fixture
def site():
    server = HTTPServer(('127.0.0.1', 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield f'http://127.0.0.1:{server.server_port}'
    server.shutdown()


def test_waits_for_rendered_roster_and_keeps_order(site):
    try:
        fetcher = ss.build_fetcher('browser', max_concurrency=2, min_delay=0, max_delay=0,
                                   executable_path=os.environ.get('CHROMIUM_PATH'))
    except Exception as error:
        pytest.skip(f'no browser: {error}')
    try:
        found, missing = fetcher.fetch_many([f'{site}/roster', f'{site}/nope'],
                                            wait_selector=ss.ROSTER_WAIT_SELECTOR)
    finally:
        fetcher.close()
    assert (found[0], found[2]) == (200, f'{site}/roster')
    assert 'Rendered</li>' in found[1]
    assert missing[0] == 404


def test_auto_falls_back_to_requests(monkeypatch):
    def unavailable(**_):
        raise RuntimeError('no browser')
    monkeypatch.setattr(ss, 'BrowserFetcher', unavailable)
    assert isinstance(ss.build_fetcher('auto'), ss.RequestsFetcher)
    with pytest.raises(RuntimeError):
        ss.build_fetcher('browser')
