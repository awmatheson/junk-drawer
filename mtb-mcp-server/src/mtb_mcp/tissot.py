"""
Scraper for tissottiming.com — official UCI timing provider for
MTB World Championships (NOT world cups).

URL patterns observed:
  2024+:  /year/competition/event-N/phase-N/results
  2022:   /year/competition/en-us/uci/Stage/N/results
  2020:   /year/competition/en/uci/Stage/N/Results/1

Competition slugs for MTB DH:
  mtbwch      — MTB World Championships (combined disciplines, used pre-2023)
  mtbdhiwch   — MTB DH Individual World Championships (2023+)

Known events (update as new championships are held):
  2025  mtbdhiwch   event-4/phase-1  Men Elite DH
  2025  mtbdhiwch   event-2/phase-2  Women Elite DH  (approx)
  2024  mtbwch      event-14/phase-1 Men Elite DH
  2023  mtbdhiwch   (use schedule page to discover events)
  2022  mtbwch      Stage/4          Men Elite DH
  2022  mtbwch      Stage/11         Women Elite DH
  2020  mtbwch      Stage/3          Men Elite DH

Use `get_world_champs_schedule(year)` to discover event numbers for a given year,
then `get_world_champs_results(year, competition, event, phase)` for full results.
"""

import re
from dataclasses import dataclass
from typing import Optional

import httpx
from bs4 import BeautifulSoup

from mtb_mcp import cache as _cache

BASE_URL = "https://www.tissottiming.com"
SOURCE = "tissottiming"

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
    ),
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,image/apng,*/*;q=0.8",
    "Accept-Language": "en-GB,en;q=0.9",
    "Accept-Encoding": "gzip, deflate, br",
    "Connection": "keep-alive",
    "Upgrade-Insecure-Requests": "1",
    "Sec-Fetch-Dest": "document",
    "Sec-Fetch-Mode": "navigate",
    "Sec-Fetch-Site": "none",
    "Sec-Fetch-User": "?1",
    "Sec-CH-UA": '"Chromium";v="124", "Google Chrome";v="124", "Not-A.Brand";v="99"',
    "Sec-CH-UA-Mobile": "?0",
    "Sec-CH-UA-Platform": '"Linux"',
    "DNT": "1",
}

# Known competition slugs by year
COMPETITION_BY_YEAR: dict[int, str] = {
    2025: "mtbdhiwch",
    2024: "mtbwch",
    2023: "mtbdhiwch",
    2022: "mtbwch",
    2021: "mtbwch",
    2020: "mtbwch",
    2019: "mtbwch",
}


@dataclass
class ChampResult:
    position: Optional[int]
    rider_name: str
    nationality: Optional[str]
    time: Optional[str]
    gap: Optional[str]
    bib: Optional[str]
    category: str
    event_label: str  # e.g. "Men Elite Downhill"


_session: httpx.Client | None = None


def _get_session() -> httpx.Client:
    global _session
    if _session is None or _session.is_closed:
        _session = httpx.Client(headers=HEADERS, follow_redirects=True, timeout=15)
        try:
            _session.get(BASE_URL)
        except Exception:
            pass
    return _session


def _fetch(url: str) -> str:
    cached = _cache.get_cached_page(url)
    if cached is not None:
        return cached

    client = _get_session()
    resp = client.get(url, headers={"Referer": BASE_URL + "/"})
    resp.raise_for_status()
    html = resp.text

    m = re.search(r"/(\d{4})/", url)
    data_year = int(m.group(1)) if m else None
    _cache.store_page(url, html, data_year=data_year)
    return html


def _soup(url: str) -> BeautifulSoup:
    return BeautifulSoup(_fetch(url), "lxml")


def get_world_champs_schedule(year: int) -> list[dict]:
    """
    Fetch the schedule/event list for a UCI MTB World Championships year.
    Returns list of dicts with event_number, phase_number, label, results_url.
    """
    competition = COMPETITION_BY_YEAR.get(year, "mtbwch")
    url = f"{BASE_URL}/{year}/{competition}"

    entity_id = f"schedule_{year}"
    cached = _cache.get_cached_results(SOURCE, "schedule", entity_id)
    if cached is not None:
        return cached

    soup = _soup(url)
    events = []
    seen = set()

    # Look for links matching the modern results URL pattern
    for a in soup.find_all("a", href=re.compile(r"/event-\d+/phase-\d+/results")):
        href = a["href"]
        m = re.search(r"/event-(\d+)/phase-(\d+)/results", href)
        if not m:
            continue
        key = (m.group(1), m.group(2))
        if key in seen:
            continue
        seen.add(key)
        label = a.get_text(strip=True) or f"Event {m.group(1)}"
        full_url = BASE_URL + href if href.startswith("/") else href
        if "dh" in label.lower() or "downhill" in label.lower() or "dh" in href.lower():
            events.append({
                "event_number": int(m.group(1)),
                "phase_number": int(m.group(2)),
                "label": label,
                "results_url": full_url,
            })

    # Also look for legacy Stage-based URLs (2022 and earlier)
    for a in soup.find_all("a", href=re.compile(r"/Stage/\d+/[Rr]esults")):
        href = a["href"]
        m = re.search(r"/Stage/(\d+)/[Rr]esults", href)
        if not m:
            continue
        key = ("stage", m.group(1))
        if key in seen:
            continue
        seen.add(key)
        label = a.get_text(strip=True) or f"Stage {m.group(1)}"
        full_url = BASE_URL + href if href.startswith("/") else href
        if "dh" in label.lower() or "downhill" in label.lower():
            events.append({
                "event_number": int(m.group(1)),
                "phase_number": 1,
                "label": label,
                "results_url": full_url,
            })

    data_year = year if year < _cache.CURRENT_YEAR else None
    _cache.store_results(SOURCE, "schedule", entity_id, events, data_year=data_year)
    return events


def get_world_champs_results(
    year: int,
    event_number: int,
    phase_number: int = 1,
    category_filter: Optional[str] = None,
) -> list[ChampResult]:
    """
    Fetch results for a specific UCI MTB World Championship event/phase.

    Args:
        year: Championship year (e.g. 2024)
        event_number: Event number from the schedule (e.g. 14)
        phase_number: Phase number (usually 1 for finals)
        category_filter: Optional filter string (e.g. "Men", "Women", "Elite")
    """
    competition = COMPETITION_BY_YEAR.get(year, "mtbwch")
    url = f"{BASE_URL}/{year}/{competition}/event-{event_number}/phase-{phase_number}/results"

    entity_id = f"{year}_event{event_number}_phase{phase_number}"
    cached = _cache.get_cached_results(SOURCE, "champ_results", entity_id)
    if cached is not None:
        results = [ChampResult(**d) for d in cached]
        if category_filter:
            results = [r for r in results if category_filter.lower() in r.category.lower()
                       or category_filter.lower() in r.event_label.lower()]
        return results

    soup = _soup(url)
    results = _parse_champ_results(soup, year, event_number, phase_number)

    data_year = year if year < _cache.CURRENT_YEAR else None
    _cache.store_results(
        SOURCE, "champ_results", entity_id,
        [vars(r) for r in results], data_year=data_year,
    )

    if category_filter:
        results = [r for r in results if category_filter.lower() in r.category.lower()
                   or category_filter.lower() in r.event_label.lower()]
    return results


def _parse_champ_results(
    soup: BeautifulSoup,
    year: int,
    event_number: int,
    phase_number: int,
) -> list[ChampResult]:
    """Parse tissottiming.com results page into ChampResult objects."""
    results = []

    # Determine event label from page title or heading
    event_label = ""
    for tag in soup.find_all(["h1", "h2", "title"]):
        text = tag.get_text(strip=True)
        if text:
            event_label = text
            break

    # Tissottiming uses a table-based layout for results
    table = soup.find("table")
    if not table:
        # May be a JS-rendered SPA — return empty with a note
        return []

    header: Optional[list[str]] = None
    for row in table.find_all("tr"):
        cells = row.find_all(["th", "td"])
        if not cells:
            continue
        texts = [c.get_text(strip=True) for c in cells]

        # Detect header row
        lower = [t.lower() for t in texts]
        if any(k in lower for k in ("rank", "pos", "name", "athlete", "bib")):
            header = texts
            continue

        if len(texts) < 2:
            continue

        result = _parse_champ_row(texts, header, event_label)
        if result:
            results.append(result)

    return results


def _parse_champ_row(
    texts: list[str],
    header: Optional[list[str]],
    event_label: str,
) -> Optional[ChampResult]:
    position = None
    rider_name = ""
    nationality = None
    time_str = None
    gap = None
    bib = None
    category = ""

    if header:
        col_map = {h.lower(): i for i, h in enumerate(header)}
        for key in ("rank", "pos", "place", "#"):
            if key in col_map and col_map[key] < len(texts):
                position = _parse_position(texts[col_map[key]])
                break
        for key in ("name", "athlete", "rider"):
            if key in col_map and col_map[key] < len(texts):
                rider_name = texts[col_map[key]]
                break
        for key in ("nat", "country", "nationality"):
            if key in col_map and col_map[key] < len(texts):
                nationality = texts[col_map[key]] or None
                break
        for key in ("time", "result", "run time"):
            if key in col_map and col_map[key] < len(texts):
                time_str = texts[col_map[key]] or None
                break
        for key in ("gap", "+gap", "diff", "behind"):
            if key in col_map and col_map[key] < len(texts):
                gap = texts[col_map[key]] or None
                break
        for key in ("bib", "nr", "no."):
            if key in col_map and col_map[key] < len(texts):
                bib = texts[col_map[key]] or None
                break
        for key in ("category", "cat", "class"):
            if key in col_map and col_map[key] < len(texts):
                category = texts[col_map[key]]
                break
    else:
        # Positional fallback
        if len(texts) > 0:
            position = _parse_position(texts[0])
        if len(texts) > 1:
            rider_name = texts[1]
        if len(texts) > 2:
            time_str = texts[2] or None
        if len(texts) > 3:
            gap = texts[3] or None

    if not rider_name:
        return None

    return ChampResult(
        position=position,
        rider_name=rider_name,
        nationality=nationality,
        time=time_str,
        gap=gap,
        bib=bib,
        category=category,
        event_label=event_label,
    )


def _parse_position(text: str) -> Optional[int]:
    if not text:
        return None
    text = text.strip().upper()
    if text in ("DNF", "DNS", "DSQ", "OTL", "NA", "N/A", "-", ""):
        return None
    m = re.match(r"^(\d+)", text)
    return int(m.group(1)) if m else None
