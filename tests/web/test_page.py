"""The page itself, in a real browser: words, drawing, keyboard, dragging and movement.

The recorded data shows only three cases of docs/spec.md §14. The others (no trades, too few trades,
a minute that is not final) use changed copies of the data, which exist only in this file.
"""

from __future__ import annotations

import json
import random
import re
import time
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path
from urllib.parse import urlsplit

import pytest

pytestmark = pytest.mark.web

SIZES = [(1440, 900), (1280, 800), (390, 844)]
LINE = "A line needs two points, and we only have yours. "
OUTAGE = {"day": "28 Dec 2026", "time": "03:39", "price": "48400"}


def bitcoin(stored: dict, start: str = "2026-12-06T12:18:00Z") -> dict:
    return next(m for m in stored["minutes"] if m["start"] == start)["candles"]


# ---------------------------------------------------------------- what the page says
def test_bad_price(page) -> None:
    page.open()
    assert page.answer() == (
        "You lost",
        "$211.13",
        "Your price was 0.93% below the market average of $45,222.26. "
        "None of the 1,613 trades in that minute was as low.",
        "(45,222.26 \u2212 44,800.00) \u00d7 0.5 = 211.13",
    )


def test_bad_price_that_the_market_also_reached(page, stored) -> None:
    bitcoin(stored)["BTC-USD"]["low"] = "44000"
    page.open(data=stored)
    assert page.text("why").endswith("$45,222.26. We call anything over 0.25% a bad price.")


def test_fair(page) -> None:
    page.open()
    page.fill(price="45210")
    assert page.answer() == (
        "Your price was",
        "fair",
        "It was 0.03% below the market average of $45,222.26. "
        "On the whole sale that is $6.13 less. We allow up to 0.25%.",
        "(45,222.26 \u2212 45,210.00) \u00d7 0.5 = 6.13",
    )
    page.fill(price="45300")
    assert page.text("big") == "fair"
    assert "0.17% above" in page.text("why")
    assert page.text("why").endswith("$38.87 more than average.")
    assert page.text("sum") == "(45,300.00 \u2212 45,222.26) \u00d7 0.5 = 38.87"


@pytest.mark.parametrize("minute", ["03:38", "03:39", "03:40", "03:41"])
def test_feed_gap(page, minute: str) -> None:
    page.open()
    page.fill(**OUTAGE | {"time": minute})
    assert page.answer() == (
        "We",
        "can\u2019t say",
        f"{LINE}Our market feed was down from 03:38:14 to 03:41:44, so any average for {minute} "
        "would be a guess. From 03:42 we can judge again.",
        "",
    )


def rare(stored: dict, case: str) -> tuple[dict, dict[str, str], tuple[str, str, str]]:
    """(data, fields, expected words) of a case that the recorded data cannot show."""
    if case == "no_candle":
        del bitcoin(stored)["BTC-USD"]
        why = f"{LINE}We have no trades from that minute, so there is no market average."
        return stored, {}, ("We", "can\u2019t say", why)
    if case == "thin_market":
        bitcoin(stored)["BTC-USD"]["trade_count"] = 3
        why = "Only 3 trades happened in that minute. That is too few for a fair average."
        return stored, {}, ("We", "can\u2019t say", why)
    if case == "pending":
        stored["final_until"] = "2026-12-06T12:18:59Z"
        why = "That minute is not final yet. Check again in two minutes."
        return stored, {}, ("It is", "too early", why)
    if case == "no_price":
        why = "Type what you got for one Bitcoin, then check again."
        return stored, {"price": ""}, ("We still need", "the price", why)
    why = "Type how much Bitcoin you sold, then check again."
    return stored, {"amount": ""}, ("We still need", "the amount", why)


RARE = ["no_candle", "thin_market", "pending", "no_price", "no_amount"]


@pytest.mark.parametrize("size", SIZES)
@pytest.mark.parametrize("case", RARE)
def test_cases_the_recording_cannot_show(page, stored, case: str, size) -> None:
    data, fields, expected = rare(stored, case)
    page.open(*size, data=data)
    page.fill(**fields)
    assert page.answer() == (*expected, "")
    assert page.js("!document.getElementById('line')"), "no answer, so no line"
    assert layout_problems(page) == []
    assert page.errors == []


def test_a_minute_is_final_from_the_stored_second_on(page, stored) -> None:
    stored["final_until"] = "2026-12-06T12:19:00Z"
    page.open(data=stored)
    assert page.text("big") == "$211.13"


@pytest.mark.parametrize(
    ("typed", "shown"),
    [
        ("45210.5", "$45,210.50"),
        ("$45,210.50", "$45,210.50"),
        (" 45 210 ", "$45,210.00"),
        ("45.210,50", "$45,210.50"),
        ("45210,5", "$45,210.50"),
        ("45,210", "$45,210.00"),
        ("0,500", "$0.50"),
        ("45210.123456", "$45,210.123456"),
    ],
)
def test_typed_numbers(page, typed: str, shown: str) -> None:
    page.open()
    page.fill(price=typed)
    assert page.js("document.getElementById('price').value") == shown


@pytest.mark.parametrize("typed", ["abc", "-5", "1.2.3", "1e5", "0", "99999999"])
def test_numbers_that_are_refused(page, typed: str) -> None:
    page.open()
    page.fill(price=typed)
    assert page.answer()[:2] == ("We still need", "the price")
    assert page.js("document.getElementById('price').value") == typed, "keep what was typed"


def test_another_coin_keeps_the_distance_to_the_average(page) -> None:
    page.open()
    page.fill(coin="Solana")
    assert page.js("document.getElementById('price').value") == "$59.90"
    assert "0.94% below the market average of $60.47" in page.text("why")


def test_only_recorded_minutes_can_be_chosen(page) -> None:
    page.open()
    options = "[...document.getElementById('%s').options].map((o) => o.text)"
    assert page.js(options % "day") == ["6 Dec 2026", "28 Dec 2026"]
    assert page.js(options % "time") == [f"12:{i}" for i in range(10, 19)]
    page.fill(day="28 Dec 2026")
    assert page.js(options % "time") == ["03:38", "03:39", "03:40", "03:41"]


def test_every_sum_checks_by_hand(page, stored) -> None:
    """Read the sum and the percentage back from the text and calculate them again."""
    rng = random.Random(7)
    sales = []
    for minute in stored["minutes"][:9]:
        for coin, candle in minute["candles"].items():
            for _ in range(60):
                share = Decimal(rng.choice([rng.randint(-60, 300), rng.randint(240, 260)]))
                price = Decimal(candle["vwap"]) * (1 - share / 100_000)
                amount = Decimal(rng.randint(1, 10**9)).scaleb(-rng.randint(0, 8))
                sales.append(
                    {
                        "minute": minute["start"],
                        "coin": coin,
                        "price": f"{price:.2f}",
                        "amount": f"{min(amount, Decimal(9_999_999)):f}",
                    }
                )
    got = page.js(
        """(async (sales) => {
          const url = (name) => new URL(name, location.href).href;
          const [r, w] = await Promise.all([import(url('rules.js')), import(url('words.js'))]);
          const data = await (await fetch('minutes.json')).json();
          return sales.map((s) => {
            const candle = data.minutes.find((m) => m.start === s.minute).candles[s.coin];
            const sale = { minute: s.minute, price: r.dec(s.price), quantity: r.dec(s.amount) };
            const verdict = r.judge(sale, candle, data.gaps, data.limit_bps, data.min_trades);
            return { status: verdict.status, ...w.answer({ ...sale, ...s, price: sale.price,
              quantity: sale.quantity, verdict, candle, data, problem: null }) };
          });
        })(SALES)""".replace("SALES", json.dumps(sales))
    )
    assert {g["status"] for g in got} == {"fair", "bad_price"}
    for sale, g in zip(sales, got, strict=True):
        numbers = re.fullmatch(r"\((\S+) \u2212 (\S+)\) \u00d7 (\S+) = (\S+)", g["sum"])
        high, low, amount, result = (Decimal(n.replace(",", "")) for n in numbers.groups())
        assert Decimal(sale["amount"]) == amount
        assert ((high - low) * amount).quantize(result, ROUND_HALF_UP) == result, (sale, g)
        percent = re.search(r"was ([\d.]+)% below", g["why"])
        if percent:  # the visible percentage never contradicts the verdict
            over = Decimal(percent[1]) > Decimal("0.25")
            assert over == (g["status"] == "bad_price"), (sale, g)


# ---------------------------------------------------------------- the drawing
# Lists what is cut off, overlapping or crossed by the line.
LAYOUT = Path(__file__).with_name("layout.js").read_text(encoding="utf-8")


def layout_problems(page) -> list[str]:
    return page.js(LAYOUT)


@pytest.mark.parametrize("size", [*SIZES, (1100, 800), (768, 1024), (360, 740), (320, 640)])
def test_nothing_is_cut_off_or_crossed(page, size) -> None:
    """Many prices, from a large gain to a loss of almost everything, for every coin."""
    page.open(*size)
    problems = {}
    for coin in ("Bitcoin", "Ether", "Solana"):
        page.fill(price="44800", coin=coin)
        average = Decimal(
            page.js(
                "fetch('minutes.json').then((r) => r.json()).then((d) => d.minutes[8]"
                ".candles[document.getElementById('coin').value].vwap)"
            )
        )
        for share in [*range(-120, 200, 4), *range(200, 1000, 90), 5000, 9990, -900, -9000]:
            price = f"{average * (1 - Decimal(share) / 10_000):.2f}"
            page.fill(price=price)
            if found := layout_problems(page):
                problems[coin, price] = found
        page.fill(price="44800", coin="Bitcoin")
    assert problems == {}
    page.fill(**OUTAGE)
    assert layout_problems(page) == []
    assert page.errors == []


@pytest.mark.parametrize("amount", ["0.00000001", "0.0012", "37", "9999999"])
@pytest.mark.parametrize("size", SIZES)
def test_small_and_large_amounts_fit(page, size, amount: str) -> None:
    page.open(*size)
    page.fill(amount=amount)
    assert layout_problems(page) == []
    assert page.text("big") != "$0.00"


def test_the_three_points_lie_on_one_line(page) -> None:
    page.open()
    x1, y1, x3, y3, x2, y2 = page.js(
        "(() => { const r = document.getElementById('ring').style;"
        " return [...document.getElementById('line').getAttribute('d').match(/-?[\\d.]+/g),"
        " parseFloat(r.left), parseFloat(r.top)].map(Number); })()"
    )
    assert x2 - x1 == pytest.approx(x3 - x2)
    assert y2 - y1 == pytest.approx((y3 - y1) / 2, abs=0.01)
    assert y1 == round(96 + (900 - 96) * 0.4)
    # Two percent of the average reach from the level line to 40 px above the bottom.
    loss = Decimal("45222.2640165806") - 44800
    assert y3 - y1 == pytest.approx(float(loss) / (45222.264 * 0.02) * (900 - y1 - 40), abs=0.05)


# ---------------------------------------------------------------- keyboard, pointer, movement
def focused(page) -> str:
    return page.js("document.activeElement.id || document.activeElement.textContent")


def test_keyboard_alone(page) -> None:
    page.open()
    seen = []
    for _ in range(8):
        page.key("Tab")
        seen.append(focused(page))
    fields = ["amount", "coin", "price", "day", "time"]
    assert seen == [*fields, "Check this sale", "See how the check works", "ring"]
    page.js("document.getElementById('price').focus(); document.getElementById('price').select()")
    page.type("45210")
    page.key("Enter")
    assert page.text("big") == "fair"
    page.wait("document.getElementById('spoken').textContent.startsWith('Your price was fair.')")

    page.js("document.getElementById('ring').focus()")
    page.key("ArrowDown")
    assert page.js("document.getElementById('price').value") == "$45,200.00"
    page.key("PageDown")
    assert page.js("document.getElementById('price').value") == "$45,100.00"
    assert page.text("big") == "$61.13"
    assert page.js("document.getElementById('ring').ariaValueText") == "$45,100.00"
    page.wait("document.getElementById('spoken').textContent.startsWith('You lost $61.13.')")


def test_an_empty_field_gets_the_focus(page) -> None:
    page.open()
    page.js("document.getElementById('price').focus(); document.getElementById('price').select()")
    page.type(" ")
    page.key("Enter")
    assert focused(page) == "price"
    page.wait("document.getElementById('spoken').textContent.startsWith('We still need the price')")


def test_names_for_a_screen_reader(page) -> None:
    page.open()
    page.call("Accessibility.enable")
    nodes = page.call("Accessibility.getFullAXTree")["nodes"]
    page.call("Accessibility.disable")
    named = {
        (n["role"]["value"], n.get("name", {}).get("value")) for n in nodes if not n.get("ignored")
    }
    assert {
        ("heading", "Did you get a fair price?"),
        ("textbox", "Amount sold"),
        ("combobox", "Coin"),
        ("textbox", "Price you got for one coin, in US dollars"),
        ("combobox", "Date of the sale"),
        ("combobox", "Time of the sale, in UTC"),
        ("button", "Check this sale"),
        ("slider", "Your price"),
    } <= named
    assert any(role in ("image", "img") and "You lost $211.13" in name for role, name in named)


def scale_numbers(page) -> list[str]:
    return page.js("[...document.querySelectorAll('#chart > text.number')].map((t) => t.innerHTML)")


def test_dragging(page) -> None:
    page.open()
    box = page.js("document.getElementById('ring').getBoundingClientRect().toJSON()")
    x, y = box["x"] + 22, box["y"] + 22
    page.mouse("mousePressed", x, y)
    limit = "document.querySelector('#chart .zone').getAttribute('y')"
    first = page.js(limit)
    for step in range(1, 40):
        page.mouse("mouseMoved", x, y + step * 8)
    dragged = page.text("big")
    assert dragged != "$211.13"
    # The limit has not moved, so the scale was not widened while dragging.
    assert page.js(limit) == first
    assert page.text("spoken") == "", "nothing is read out during a drag"
    page.mouse("mouseReleased", x, y + 39 * 8)
    page.wait(f"document.getElementById('spoken').textContent.startsWith('You lost {dragged}')")
    assert layout_problems(page) == []


def test_dragging_without_an_average_moves_the_ring(page) -> None:
    page.open()
    page.fill(**OUTAGE)
    box = page.js("document.getElementById('ring').getBoundingClientRect().toJSON()")
    x, y = box["x"] + 22, box["y"] + 22
    page.mouse("mousePressed", x, y)
    page.mouse("mouseMoved", x, y + 60)
    page.mouse("mouseReleased", x, y + 60)
    moved = page.js("document.getElementById('ring').getBoundingClientRect().y")
    assert moved == pytest.approx(box["y"] + 60, abs=3)
    assert page.text("big") == "can\u2019t say"


END = "+document.getElementById('line').getAttribute('d').split(' ').pop()"
CLICK = "document.querySelector('form button').click()"


def test_the_line_swings_for_one_second(page) -> None:
    page.open(still=False)
    final = page.js(END)
    page.js(CLICK)
    started = time.monotonic()
    page.wait(f"{END} !== {final}")
    assert page.text("big") == "$211.13", "the number does not count up"
    page.wait(f"{END} === {final} && !document.getAnimations().length")
    time.sleep(max(0, 1.3 - (time.monotonic() - started)))
    assert page.js(END) == final


def test_reduced_motion_shows_the_answer_at_once(page) -> None:
    page.open(still=True)
    final = page.js(END)
    assert page.js(f"{CLICK}, {END}") == final


def test_everything_comes_from_the_page_itself(page) -> None:
    page.open()
    hosts = {urlsplit(url).netloc for url in page.requests if url.startswith("http")}
    assert hosts == {urlsplit(page.home).netloc}
    loaded = page.js(
        "[...document.fonts].filter((f) => f.status === 'loaded').map((f) => f.family)"
    )
    assert {name.strip("'\"") for name in loaded} == {
        "Special Gothic",
        "Special Gothic Expanded One",
        "Routed Gothic",
    }
    assert page.errors == []


def test_missing_data_is_said_openly(page) -> None:
    page.open()
    page._data = "not json"
    page.call("Fetch.enable", patterns=[{"urlPattern": "*minutes.json"}])
    page.call("Page.reload")
    page.wait("document.getElementById('big')?.textContent === 'can\u2019t load'")
