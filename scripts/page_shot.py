"""Take screenshots of the web page.

    uv run python -m scripts.page_shot                 # docs/img/fair-price-page.png for the README
    uv run python -m scripts.page_shot --all DIR       # the three verdicts at three sizes

The pictures come from a headless browser that shows web/ with its stored data.
"""

from __future__ import annotations

import argparse
from pathlib import Path

from scripts.page_browser import WEB, browser, serve

README_IMAGE = WEB.parent / "docs" / "img" / "fair-price-page.png"
SIZES = ((1440, 900), (1280, 800), (390, 844))
SALES = {
    "bad": {},
    "fair": {"price": "45210"},
    "outage": {"day": "28 Dec 2026", "time": "03:39", "price": "48400"},
}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--all", type=Path, metavar="DIR", help="every verdict at every size")
    args = parser.parse_args()
    with serve() as home, browser(home) as page:
        if args.all is None:
            page.open(1440, 900)
            page.shot(README_IMAGE)
            print(README_IMAGE)
            return
        for width, height in SIZES:
            for name, sale in SALES.items():
                page.open(width, height)
                page.fill(**sale)
                path = args.all / f"{name}-{width}x{height}.png"
                page.shot(path, full=width < 600)
                print(path, *page.errors)


if __name__ == "__main__":
    main()
