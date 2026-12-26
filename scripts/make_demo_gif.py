"""Record docs/demo.gif from a running stack on empty volumes.

Needs Google Chrome, and: pip install playwright pillow
(kept out of requirements.txt, since nothing else uses them).

    COMPOSE_PROJECT_NAME=meridian-demo scripts/isolated.sh docker compose up -d --build --wait
    python scripts/make_demo_gif.py --api http://127.0.0.1:8101 --ingest http://127.0.0.1:8100
"""

import argparse
import io
import re
import subprocess
import sys
import time

from PIL import Image
from playwright.sync_api import sync_playwright


# Markers are a few pixels each, so a palette built from the frame alone drops
# their colours. These get a large area when the palette is built.
MARKER_COLOURS = ["#1f77b4", "#ff7f0e", "#2ca02c", "#9467bd", "#8c564b", "#dd0000"]


def with_marker_colours(image: Image.Image) -> Image.Image:
    sample = Image.new("RGB", (image.width, image.height + 240))
    sample.paste(image, (0, 0))
    width = image.width // len(MARKER_COLOURS)
    for i, colour in enumerate(MARKER_COLOURS):
        sample.paste(colour, (i * width, image.height, (i + 1) * width, sample.height))
    palette = sample.quantize(colors=256)
    return image.quantize(palette=palette, dither=Image.Dither.NONE)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--api", default="http://127.0.0.1:8001")
    parser.add_argument("--ingest", default="http://127.0.0.1:8000")
    parser.add_argument("--python", default=".venv/bin/python")
    args = parser.parse_args()

    traffic = subprocess.Popen(
        [args.python, "-m", "simulators.fleet", "--url", args.ingest,
         "--duration", "120", "--faults", "0.02", "--mystery"],
        stdout=subprocess.DEVNULL,
    )
    frames: list[tuple[Image.Image, int]] = []

    def shot(page, milliseconds: int) -> None:
        image = Image.open(io.BytesIO(page.screenshot())).convert("RGB")
        image = image.resize((900, 590), Image.LANCZOS)
        frames.append((with_marker_colours(image), milliseconds))

    try:
        with sync_playwright() as playwright:
            browser = playwright.chromium.launch(channel="chrome")
            page = browser.new_page(viewport={"width": 1200, "height": 787})
            zone = {"name": "MG Road", "lat": 12.9757, "lon": 77.6063, "radius_m": 900}
            page.request.post(
                f"{args.api}/api/geofences", data=zone, headers={"X-Meridian": "1"}
            )
            page.goto(args.api)
            page.wait_for_selector("text=/Live: [1-9]/", timeout=30_000)
            time.sleep(12)
            for _ in range(8):
                shot(page, 700)
                time.sleep(2)

            page.click("text=Mappings")
            page.wait_for_selector("button:has-text('Propose a mapping')")
            shot(page, 2500)
            for oem in ("zephyr", "dune"):
                card = page.locator("article", has=page.locator(f"h3:text-is('{oem}')"))
                card.get_by_role("button", name="Propose a mapping").click()
                title = page.locator("h3", has_text=re.compile(rf"#\d+ {oem}"))
                proposal = page.locator("article", has=title)
                proposal.get_by_role("button", name="Approve").wait_for()
                if oem == "zephyr":
                    proposal.scroll_into_view_if_needed()
                    shot(page, 4000)
                proposal.get_by_role("button", name="Approve").click()
                proposal.locator(".tag:text('approved')").wait_for()
                if oem == "zephyr":
                    shot(page, 2000)

            page.click("text=Live map")
            page.wait_for_selector("text=/Live: (2[1-9]|[3-9][0-9])/", timeout=60_000)
            time.sleep(4)
            for _ in range(8):
                shot(page, 700)
                time.sleep(2)
            browser.close()
    finally:
        traffic.terminate()
        traffic.wait()

    first, rest = frames[0][0], [image for image, _ in frames[1:]]
    first.save(
        "docs/demo.gif", save_all=True, append_images=rest, loop=0,
        duration=[ms for _, ms in frames], optimize=True,
    )
    print(f"wrote docs/demo.gif, {len(frames)} frames", file=sys.stderr)


if __name__ == "__main__":
    main()
