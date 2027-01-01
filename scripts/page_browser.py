"""Serve web/ and drive a headless Chrome over its DevTools protocol.

Used by tests/web and scripts/page_shot.py. It needs an installed Chrome, Chromium or Edge, and no
extra Python package: the `websockets` client is already a dependency of the producer.
"""

from __future__ import annotations

import base64
import functools
import http.server
import itertools
import json
import os
import shutil
import subprocess
import tempfile
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

from websockets.sync.client import ClientConnection, connect

WEB = Path(__file__).resolve().parents[1] / "web"
PREFIX = "/realtime-market-pipeline/"  # GitHub Pages serves a project page below its repo name
NAMES = ("google-chrome", "google-chrome-stable", "chromium", "chromium-browser", "chrome")
WINDOWS = (r"Google\Chrome\Application\chrome.exe", r"Microsoft\Edge\Application\msedge.exe")


def find_chrome() -> str | None:
    """Path of an installed browser; the variable CHROME wins."""
    if os.environ.get("CHROME"):
        return os.environ["CHROME"]
    for name in NAMES:
        if found := shutil.which(name):
            return found
    roots = [os.environ.get(v) for v in ("ProgramFiles", "ProgramFiles(x86)", "LOCALAPPDATA")]
    candidates = [Path(root, tail) for root in roots if root for tail in WINDOWS]
    candidates.append(Path("/Applications/Google Chrome.app/Contents/MacOS/Google Chrome"))
    return next((str(c) for c in candidates if c.is_file()), None)


class Handler(http.server.SimpleHTTPRequestHandler):
    # Windows can map .js to text/plain, and a browser refuses such a module.
    extensions_map = {  # noqa: RUF012 - same shape as the base class
        ".html": "text/html; charset=utf-8",
        ".css": "text/css",
        ".js": "text/javascript",
        ".json": "application/json",
        ".woff2": "font/woff2",
        ".ttf": "font/ttf",
        "": "application/octet-stream",
    }

    def translate_path(self, path: str) -> str:
        return super().translate_path("/" + path.removeprefix(PREFIX))

    def end_headers(self) -> None:
        self.send_header("Cache-Control", "no-store")
        super().end_headers()

    def log_message(self, *args: object) -> None:
        pass


def make_server(port: int = 0) -> http.server.ThreadingHTTPServer:
    handler = functools.partial(Handler, directory=str(WEB))
    return http.server.ThreadingHTTPServer(("127.0.0.1", port), handler)


@contextmanager
def serve() -> Iterator[str]:
    server = make_server()
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        yield f"http://127.0.0.1:{server.server_port}{PREFIX}"
    finally:
        server.shutdown()
        server.server_close()


class Page:
    """One browser tab."""

    def __init__(self, ws: ClientConnection, home: str) -> None:
        self._ws = ws
        self._ids = itertools.count(1)
        self._data: str | None = None
        self.home = home
        self.errors: list[str] = []
        self.requests: list[str] = []
        for domain in ("Page", "Runtime", "Network", "Log"):
            self.call(f"{domain}.enable")

    def call(self, method: str, **params: Any) -> dict[str, Any]:
        wanted = next(self._ids)
        self._ws.send(json.dumps({"id": wanted, "method": method, "params": params}))
        while True:
            message = json.loads(self._ws.recv(timeout=30))
            if message.get("id") == wanted:
                if "error" in message:
                    raise RuntimeError(f"{method}: {message['error']}")
                return message["result"]
            self._event(message)

    def _event(self, message: dict[str, Any]) -> None:
        params = message.get("params", {})
        match message.get("method"):
            case "Runtime.exceptionThrown":
                detail = params["exceptionDetails"]
                text = detail.get("exception", {}).get("description", detail["text"])
                self.errors.append(text)
            case "Log.entryAdded" if params["entry"]["level"] == "error":
                self.errors.append(params["entry"]["text"])
            case "Network.requestWillBeSent":
                self.requests.append(params["request"]["url"])
            case "Fetch.requestPaused":
                body = base64.b64encode((self._data or "").encode()).decode()
                reply = {"requestId": params["requestId"], "responseCode": 200, "body": body}
                # No waiting for the answer here: we may be inside another call.
                self._ws.send(
                    json.dumps(
                        {"id": next(self._ids), "method": "Fetch.fulfillRequest", "params": reply}
                    )
                )

    def js(self, expression: str) -> Any:
        result = self.call(
            "Runtime.evaluate", expression=expression, awaitPromise=True, returnByValue=True
        )
        if "exceptionDetails" in result:
            detail = result["exceptionDetails"]
            raise RuntimeError(detail.get("exception", {}).get("description", detail["text"]))
        return result["result"].get("value")

    def wait(self, expression: str, timeout: float = 10) -> None:
        end = time.monotonic() + timeout
        while not self.js(expression):
            if time.monotonic() > end:
                raise TimeoutError(f"{expression} ({self.errors})")
            time.sleep(0.02)

    def open(
        self,
        width: int = 1440,
        height: int = 900,
        data: dict[str, Any] | None = None,
        still: bool = True,
    ) -> None:
        """Load the page. `data` replaces minutes.json; `still` asks for reduced motion."""
        self.errors.clear()
        self.requests.clear()
        self._data = json.dumps(data) if data is not None else None
        if data is None:
            self.call("Fetch.disable")
        else:
            self.call("Fetch.enable", patterns=[{"urlPattern": "*minutes.json"}])
        self.size(width, height)
        motion = "reduce" if still else "no-preference"
        self.call(
            "Emulation.setEmulatedMedia",
            features=[{"name": "prefers-reduced-motion", "value": motion}],
        )
        self.call("Page.navigate", url="about:blank")
        self.call("Page.navigate", url=self.home)
        self.wait("location.protocol === 'http:' && !!document.getElementById('big')?.textContent")

    def size(self, width: int, height: int) -> None:
        self.call(
            "Emulation.setDeviceMetricsOverride",
            width=width,
            height=height,
            deviceScaleFactor=1,
            mobile=width < 600,
        )

    def fill(self, **fields: str) -> None:
        """Change fields the way a visitor does, by element id, in the given order."""
        for name, value in fields.items():
            self.js(
                f"(() => {{ const e = document.getElementById({json.dumps(name)});"
                f" const v = {json.dumps(value)};"
                " if (e.tagName === 'SELECT')"
                " e.value = [...e.options].find((o) => o.text === v || o.value === v).value;"
                " else e.value = v;"
                " e.dispatchEvent(new Event('change', { bubbles: true })); })()"
            )

    def key(self, key: str) -> None:
        codes = {"Tab": 9, "Enter": 13, "End": 35, "Home": 36, "ArrowUp": 38, "ArrowDown": 40}
        codes |= {"PageUp": 33, "PageDown": 34}
        event = {"key": key, "code": key, "windowsVirtualKeyCode": codes[key]}
        if key == "Enter":
            event["text"] = "\r"
        self.call("Input.dispatchKeyEvent", type="keyDown", **event)
        self.call("Input.dispatchKeyEvent", type="keyUp", key=key, code=key)

    def type(self, text: str) -> None:
        self.call("Input.insertText", text=text)

    def mouse(self, kind: str, x: float, y: float) -> None:
        down = kind != "mouseReleased"
        self.call(
            "Input.dispatchMouseEvent",
            type=kind,
            x=x,
            y=y,
            button="left",
            buttons=1 if down else 0,
            clickCount=1,
        )

    def text(self, name: str) -> str:
        return self.js(f"document.getElementById({json.dumps(name)}).textContent")

    def answer(self) -> tuple[str, str, str, str]:
        return tuple(self.text(name) for name in ("lead", "big", "why", "sum"))

    def shot(self, path: Path, full: bool = False) -> None:
        """PNG of the window, or of the whole page."""
        clip = {}
        if full:
            box = self.call("Page.getLayoutMetrics")["cssContentSize"]
            clip = {
                "clip": {"x": 0, "y": 0, **{k: box[k] for k in ("width", "height")}, "scale": 1}
            }
        result = self.call("Page.captureScreenshot", captureBeyondViewport=full, **clip)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(base64.b64decode(result["data"]))


@contextmanager
def browser(home: str, chrome: str | None = None) -> Iterator[Page]:
    """A headless browser with a fresh, temporary profile."""
    chrome = chrome or find_chrome()
    if not chrome:
        raise RuntimeError("no Chrome, Chromium or Edge found; set CHROME to its path")
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as profile:
        args = ["--headless=new", "--remote-debugging-port=0", f"--user-data-dir={profile}"]
        args += ["--no-first-run", "--no-default-browser-check", "--hide-scrollbars"]
        args += ["--force-color-profile=srgb", "--disable-extensions"]
        if os.environ.get("CI"):
            args.append("--no-sandbox")  # the runner's Ubuntu blocks Chrome's user namespaces
        process = subprocess.Popen(
            [chrome, *args, "about:blank"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL
        )
        try:
            port_file = Path(profile, "DevToolsActivePort")
            end = time.monotonic() + 30
            while not (port_file.is_file() and len(port_file.read_text().splitlines()) == 2):
                if time.monotonic() > end or process.poll() is not None:
                    raise RuntimeError("the browser did not start")
                time.sleep(0.05)
            port, path = port_file.read_text().splitlines()
            with connect(f"ws://127.0.0.1:{port}{path}", max_size=None) as control:
                control.send(
                    json.dumps(
                        {"id": 1, "method": "Target.createTarget", "params": {"url": "about:blank"}}
                    )
                )
                while (reply := json.loads(control.recv(timeout=30))).get("id") != 1:
                    pass
                target = reply["result"]["targetId"]
                with connect(f"ws://127.0.0.1:{port}/devtools/page/{target}", max_size=None) as ws:
                    yield Page(ws, home)
                control.send(json.dumps({"id": 2, "method": "Browser.close"}))
            process.wait(timeout=15)
        finally:
            if process.poll() is None:
                process.kill()
                process.wait(timeout=15)
