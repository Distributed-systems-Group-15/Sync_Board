"""Just enough of the Chrome DevTools protocol to click around in a headless page."""

import asyncio
import json
import os
import shutil
import subprocess
import tempfile
import time
import urllib.request

from synboard.api.websocket import connect

CANDIDATES = [
    os.environ.get("CHROME", ""),
    "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",
    "/Applications/Chromium.app/Contents/MacOS/Chromium",
    shutil.which("google-chrome") or "", shutil.which("chromium") or "", shutil.which("chromium-browser") or "",
]


def find_chrome():
    return next((path for path in CANDIDATES if path and os.path.exists(path)), None)


class Chrome:
    def __init__(self):
        self.profile = tempfile.mkdtemp(prefix="synboard-chrome-")
        self.process = subprocess.Popen(
            [find_chrome(), "--headless=new", "--remote-debugging-port=0", f"--user-data-dir={self.profile}",
             "--no-first-run", "--no-default-browser-check", "--disable-gpu", "--window-size=1200,800",
             "about:blank"],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        self.port = self._wait_for_port()

    def _wait_for_port(self):
        # chrome writes the port it picked into its profile directory
        path = os.path.join(self.profile, "DevToolsActivePort")
        deadline = time.time() + 20
        while time.time() < deadline:
            if os.path.exists(path):
                with open(path) as fh:
                    lines = fh.read().split()
                if lines:
                    return int(lines[0])
            time.sleep(0.05)
        raise RuntimeError("chrome did not start")

    async def open(self, url):
        def new_tab():
            request = urllib.request.Request(f"http://127.0.0.1:{self.port}/json/new?{url}", method="PUT")
            with urllib.request.urlopen(request, timeout=10) as response:
                return json.loads(response.read())
        target = await asyncio.get_running_loop().run_in_executor(None, new_tab)
        ws = await connect("127.0.0.1", self.port, "/devtools/page/" + target["id"])
        page = Page(ws)
        await page.call("Runtime.enable")
        await page.call("Page.enable")
        return page

    def close(self):
        self.process.terminate()
        try:
            self.process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            self.process.kill()
        shutil.rmtree(self.profile, ignore_errors=True)


class Page:
    def __init__(self, ws):
        self.ws = ws
        self.errors = []        # uncaught exceptions and console.error calls
        self._next_id = 0
        self._replies = {}
        self._reader = asyncio.get_running_loop().create_task(self._read())

    async def _read(self):
        try:
            while True:
                message = json.loads(await self.ws.recv())
                if "id" in message:
                    future = self._replies.pop(message["id"], None)
                    if future and not future.done():
                        future.set_result(message)
                elif message.get("method") == "Runtime.exceptionThrown":
                    details = message["params"]["exceptionDetails"]
                    self.errors.append(details.get("exception", {}).get("description") or details.get("text"))
                elif message.get("method") == "Runtime.consoleAPICalled" and message["params"]["type"] == "error":
                    self.errors.append(" ".join(str(a.get("value", a.get("description"))) for a in message["params"]["args"]))
        except Exception:
            pass

    async def call(self, method, **params):
        self._next_id += 1
        future = asyncio.get_running_loop().create_future()
        self._replies[self._next_id] = future
        await self.ws.send(json.dumps({"id": self._next_id, "method": method, "params": params}))
        reply = await asyncio.wait_for(future, 15)
        if "error" in reply:
            raise RuntimeError(f"{method}: {reply['error']}")
        return reply["result"]

    async def js(self, expression):
        result = await self.call("Runtime.evaluate", expression=expression, returnByValue=True, awaitPromise=True)
        if "exceptionDetails" in result:
            raise RuntimeError(result["exceptionDetails"].get("exception", {}).get("description", "js error"))
        return result["result"].get("value")

    async def text(self, element_id):
        return await self.js(f"document.getElementById({element_id!r}).textContent")

    async def wait_for(self, expression, timeout=10, what=None):
        deadline = time.monotonic() + timeout
        while True:
            value = await self.js(expression)
            if value:
                return value
            if time.monotonic() > deadline:
                raise AssertionError(f"page never reached: {what or expression}")
            await asyncio.sleep(0.05)

    async def click_element(self, selector):
        await self.js(f"document.querySelector({selector!r}).click()")

    async def canvas_origin(self):
        box = await self.js("(() => { const r = document.getElementById('board').getBoundingClientRect(); return [r.left, r.top]; })()")
        return box[0], box[1]

    async def mouse(self, kind, x, y, buttons=1, clicks=1):
        await self.call("Input.dispatchMouseEvent", type=kind, x=x, y=y, button="left",
                        buttons=buttons if kind != "mouseReleased" else 0, clickCount=clicks)

    async def drag(self, points):
        """Presses at the first canvas point, moves through the rest, releases."""
        left, top = await self.canvas_origin()
        points = [(left + x, top + y) for x, y in points]
        await self.mouse("mouseMoved", *points[0], buttons=0)
        await self.mouse("mousePressed", *points[0])
        for point in points[1:]:
            await self.mouse("mouseMoved", *point)
        await self.mouse("mouseReleased", *points[-1])

    async def click(self, x, y, clicks=1):
        left, top = await self.canvas_origin()
        await self.mouse("mouseMoved", left + x, top + y, buttons=0)
        await self.mouse("mousePressed", left + x, top + y, clicks=clicks)
        await self.mouse("mouseReleased", left + x, top + y, clicks=clicks)

    async def type(self, text):
        await self.call("Input.insertText", text=text)

    async def press(self, key, code=None, modifiers=0, key_code=0):
        for kind in ("keyDown", "keyUp"):
            await self.call("Input.dispatchKeyEvent", type=kind, key=key, code=code or key,
                            windowsVirtualKeyCode=key_code, modifiers=modifiers)

    async def ink_at(self, x, y):
        """True if the canvas has something darker than the grid around a point."""
        return await self.js(f"""(() => {{
            const c = document.getElementById('board'), d = window.devicePixelRatio || 1;
            const px = c.getContext('2d').getImageData(({x} - 3) * d, ({y} - 3) * d, 7 * d, 7 * d).data;
            let dark = 0;
            for (let i = 0; i < px.length; i += 4) if (px[i + 3] > 200 && px[i] + px[i + 1] + px[i + 2] < 600) dark++;
            return dark > 3;
        }})()""")

    async def close(self):
        self._reader.cancel()
        self.ws.abort()
