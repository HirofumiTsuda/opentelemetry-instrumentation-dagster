"""Record the README's GIF: a cursor opening a trace in Jaeger, as a few seconds of frames.

Needs a Jaeger with the trace in it, and a headless browser:

    docker compose up -d
    OTEL_SERVICE_NAME=daily_pipeline \
    OTEL_EXPORTER_OTLP_ENDPOINT=http://localhost:4317 \
    OTEL_PYTHON_ID_GENERATOR=dagster_otel \
    opentelemetry-instrument dagster job execute -f examples/daily_pipeline.py -j daily_job
    uv run --no-project --with playwright --with pillow python dev/record_trace_gif.py

Playwright needs its browser once: `uvx playwright install chromium`. The cursor is a
drawn overlay, because a headless browser renders none. The output goes to
docs/images/trace-cursor.gif.
"""

import io
import json
import pathlib
import urllib.request

from PIL import Image
from playwright.sync_api import Locator, Page, sync_playwright

JAEGER = "http://localhost:16686"
SERVICE = "daily_pipeline"
OUT = pathlib.Path(__file__).resolve().parent.parent / "docs" / "images" / "trace-cursor.gif"
VIEWPORT = {"width": 1100, "height": 640}
GIF_WIDTH = 860
COLORS = 96

# A cursor and a click ring, drawn in the page and moved by the browser's own mouse events.
CURSOR_JS = """
(() => {
  const make = () => {
    if (document.getElementById('fake-cursor')) return;
    const cursor = document.createElement('div');
    cursor.id = 'fake-cursor';
    cursor.style.cssText = 'position:fixed;left:0;top:0;width:26px;height:26px;'
      + 'z-index:2147483647;pointer-events:none;transform:translate(-100px,-100px)';
    cursor.innerHTML = '<svg width="26" height="26" viewBox="0 0 26 26"><path '
      + 'd="M3 2 L3 20 L8 15.5 L11.5 23 L15 21.5 L11.5 14 L18 14 Z" fill="white" '
      + 'stroke="black" stroke-width="1.6" stroke-linejoin="round"/></svg>';
    document.body.appendChild(cursor);
    window.addEventListener('mousemove', e => {
      cursor.style.transform = 'translate(' + e.clientX + 'px,' + e.clientY + 'px)';
    }, true);
    window.addEventListener('mousedown', e => {
      const ring = document.createElement('div');
      ring.style.cssText = 'position:fixed;z-index:2147483646;pointer-events:none;'
        + 'border:3px solid rgba(20,120,200,.9);border-radius:50%;width:34px;height:34px;'
        + 'left:' + (e.clientX - 17) + 'px;top:' + (e.clientY - 17) + 'px';
      document.body.appendChild(ring);
      setTimeout(() => ring.remove(), 380);
    }, true);
  };
  if (document.body) make(); else document.addEventListener('DOMContentLoaded', make);
})();
"""

frames: list[tuple[bytes, int]] = []  # (PNG, how long to show it in ms)


def shot(page: Page, ms: int) -> None:
    frames.append((page.screenshot(), ms))


def ease(t: float) -> float:
    return t * t * (3 - 2 * t)


def center(locator: Locator) -> tuple[float, float]:
    box = locator.bounding_box()
    assert box is not None, "the element is not on the page"
    return box["x"] + min(box["width"] / 2, 120), box["y"] + box["height"] / 2


def move_to(
    page: Page, here: tuple[float, float], there: tuple[float, float], steps: int
) -> tuple[float, float]:
    for i in range(1, steps + 1):
        t = ease(i / steps)
        page.mouse.move(here[0] + (there[0] - here[0]) * t, here[1] + (there[1] - here[1]) * t)
        shot(page, 55)
    return there


def click(page: Page) -> None:
    page.mouse.down()
    shot(page, 90)
    page.mouse.up()


def check_trace_exists() -> None:
    url = f"{JAEGER}/api/traces?service={SERVICE}&limit=1"
    with urllib.request.urlopen(url, timeout=10) as response:  # noqa: S310 -- fixed local URL
        traces = json.load(response)["data"]
    if not traces:
        raise SystemExit(f"No trace for service {SERVICE!r} in Jaeger. See this file's docstring.")


def record() -> None:
    with sync_playwright() as p:
        browser = p.chromium.launch()
        page = browser.new_page(viewport=VIEWPORT)
        page.add_init_script(CURSOR_JS)
        page.goto(f"{JAEGER}/search?service={SERVICE}", wait_until="networkidle")
        page.wait_for_timeout(400)

        here = (900.0, 120.0)
        page.mouse.move(*here)
        shot(page, 1100)  # the search result: one trace

        row = page.get_by_text(f"{SERVICE}: raw_customers").first
        here = move_to(page, here, center(row), steps=11)
        shot(page, 450)
        click(page)
        page.wait_for_load_state("networkidle")
        page.wait_for_timeout(500)
        shot(page, 1700)  # the trace as a tree

        span = page.get_by_text("daily_summary", exact=True).first
        here = move_to(page, here, center(span), steps=10)
        shot(page, 350)
        click(page)
        page.wait_for_timeout(450)
        shot(page, 1800)  # one span, with its dagster.* attributes

        references = page.get_by_text("References").first
        here = move_to(page, here, center(references), steps=8)
        shot(page, 300)
        click(page)
        page.wait_for_timeout(450)
        shot(page, 3200)  # its parent, and the link to the other upstream
        browser.close()


def save() -> None:
    images = []
    for png, _ in frames:
        image = Image.open(io.BytesIO(png)).convert("RGB")
        images.append(image.resize((GIF_WIDTH, round(image.height * GIF_WIDTH / image.width))))
    # One palette for every frame, taken from the last one, so colors do not flicker.
    reference = images[-1].quantize(
        colors=COLORS, method=Image.Quantize.MEDIANCUT, dither=Image.Dither.NONE
    )
    paletted = [image.quantize(palette=reference, dither=Image.Dither.NONE) for image in images]
    OUT.parent.mkdir(parents=True, exist_ok=True)
    paletted[0].save(
        OUT,
        save_all=True,
        append_images=paletted[1:],
        duration=[ms for _, ms in frames],
        loop=0,
        optimize=True,
        disposal=1,
    )
    print(f"{OUT}: {len(frames)} frames, {OUT.stat().st_size // 1024} KB")


if __name__ == "__main__":
    check_trace_exists()
    record()
    save()
