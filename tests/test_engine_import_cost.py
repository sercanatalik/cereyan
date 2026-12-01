"""An engine imports only what it needs before its first run.

Every engine imports cereyan before it can ask for work, so a heavy standard
library module imported at the top of a cereyan module is paid by every engine
start, on every module, at every recycle. `http.client` and `urllib.request`
(with the `email` parser behind them) and `asyncio` were about half of that
import; they now load when a flow first needs them. Checked in a fresh
interpreter, since this test process has long since imported all of them.
"""

import subprocess
import sys

DEFERRED = ("http.client", "urllib.request", "email.parser", "asyncio", "subprocess", "queue")


def test_an_engine_starts_without_http_client_or_asyncio():
    probe = "import sys, cereyan.engine.child; print(' '.join(m for m in %r if m in sys.modules))" % (DEFERRED,)
    out = subprocess.run([sys.executable, "-c", probe], capture_output=True, text=True, check=True).stdout.strip()
    assert out == "", f"imported at engine start: {out}"
