"""
Scraper for rootsandrain.com - UCI DH MTB race data.

URL patterns:
  Rider results:  /rider{id}/{slug}/results/
  Event results:  /event{id}/{slug}/results/
  UCI events:     /organiser21/uci/
  Search:         /search/?q={query}
"""

import re
import time
from dataclasses import dataclass, field
from typing import Optional
from urllib.parse import quote_plus

import httpx
from bs4 import BeautifulSoup

BASE_URL = "https://www.rootsandrain.com"

# Browser-like headers to avoid 403s
HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
    ),
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.5",
    "Accept-Encoding": "gzip, deflate, br",
    "Connection": "keep-alive",
    "Upgrade-Insecure-Requests": "1",
}

# Simple time-based cache: {url: (timestamp, content)}
_cache: dict[str, tuple[float, str]] = {}
CACHE_TTL = 3600  # 1 hour


@dataclass
class RiderResult:
    event_name: str
    event_id: Optional[int]
    event_slug: Optional[str]
    date: str
    category: str  # e.g. "DH Men Elite"
    position: Optional[int]
    time: Optional[str]
    event_url: Optional[str] = None


@dataclass
class EventResult:
    position: Optional[int]
    rider_name: str
    rider_id: Optional[int]
    rider_slug: Optional[str]
    time: Optional[str]
    gap: Optional[str]
    team: Optional[str]
    country: Optional[str]
    category: str
    rider_url: Optional[str] = None


@dataclass
class RiderInfo:
    rider_id: int
    slug: str
    name: str
    nationality: Optional[str] = None
    url: str = ""

    def __post_init__(self):
        if not self.url:
            self.url = f"{BASE_URL}/rider{self.rider_id}/{self.slug}/"


@dataclass
class EventInfo:
    event_id: int
    slug: str
    name: str
    date: str
    location: Optional[str] = None
    discipline: Optional[str] = None
    url: str = ""

    def __post_init__(self):
        if not self.url:
            self.url = f"{BASE_URL}/event{self.event_id}/{self.slug}/results/"


def _fetch(url: str, use_cache: bool = True) -> str:
    """Fetch a URL with caching and rate limiting."""
    if use_cache and url in _cache:
        ts, content = _cache[url]
        if time.time() - ts < CACHE_TTL:
            return content

    with httpx.Client(headers=HEADERS, follow_redirects=True, timeout=15) as client:
        resp = client.get(url)
        resp.raise_for_status()
        content = resp.text

    _cache[url] = (time.time(), content)
    return content


def _soup(url: str) -> BeautifulSoup:
    html = _fetch(url)
    return BeautifulSoup(html, "lxml")


def search_riders(name: str) -> list[RiderInfo]:
    """Search for riders by name. Returns a list of matching RiderInfo objects."""
    url = f"{BASE_URL}/search/?q={quote_plus(name)}"
    soup = _soup(url)

    results = []

    # Roots & Rain search typically returns results in a list
    # Try common patterns for rider links
    for a in soup.find_all("a", href=re.compile(r"/rider(\d+)/([^/]+)/")):
        href = a["href"]
        m = re.match(r"/rider(\d+)/([^/]+)/", href)
        if not m:
            continue
        rider_id = int(m.group(1))
        slug = m.group(2)
        rider_name = a.get_text(strip=True) or slug.replace("-", " ").title()
        if rider_name and not any(r.rider_id == rider_id for r in results):
            results.append(
                RiderInfo(
                    rider_id=rider_id,
                    slug=slug,
                    name=rider_name,
                    url=f"{BASE_URL}/rider{rider_id}/{slug}/",
                )
            )

    return results


def get_rider_results(
    rider_id: int,
    rider_slug: str,
    year: Optional[int] = None,
    category_filter: Optional[str] = None,
) -> list[RiderResult]:
    """
    Fetch all race results for a rider.

    Args:
        rider_id: Numeric rider ID from rootsandrain URL
        rider_slug: Slug portion of the URL (e.g. "loic-bruni")
        year: Optional filter to only return results from this year
        category_filter: Optional substring to filter category (e.g. "DH")
    """
    url = f"{BASE_URL}/rider{rider_id}/{rider_slug}/results/"
    soup = _soup(url)

    results = []

    # Results are typically in a table with rows per race
    # Look for tables or result divs
    table = soup.find("table")
    if table:
        rows = table.find_all("tr")
        header = None
        for row in rows:
            cells = row.find_all(["th", "td"])
            if not cells:
                continue
            texts = [c.get_text(strip=True) for c in cells]

            # Detect header row
            if any(t.lower() in ("date", "event", "result", "time") for t in texts):
                header = texts
                continue

            if len(texts) < 2:
                continue

            result = _parse_rider_result_row(cells, texts, header)
            if result is None:
                continue

            if year and result.date and str(year) not in result.date:
                continue
            if category_filter and category_filter.lower() not in result.category.lower():
                continue

            results.append(result)
    else:
        # Fallback: look for result blocks/divs
        results = _parse_rider_results_fallback(soup, year, category_filter)

    return results


def _parse_rider_result_row(
    cells, texts: list[str], header: Optional[list[str]]
) -> Optional[RiderResult]:
    """Parse a single result row into a RiderResult."""
    # Try to find a link to the event
    event_url = None
    event_id = None
    event_slug = None
    for cell in cells:
        a = cell.find("a", href=re.compile(r"/event(\d+)/([^/]+)/"))
        if a:
            event_url = BASE_URL + a["href"] if a["href"].startswith("/") else a["href"]
            m = re.match(r"/event(\d+)/([^/]+)/", a["href"])
            if m:
                event_id = int(m.group(1))
                event_slug = m.group(2)
            break

    # Map columns by header or positional guessing
    date = ""
    event_name = ""
    category = ""
    position = None
    time_str = None

    if header:
        col_map = {h.lower(): i for i, h in enumerate(header)}
        if "date" in col_map and col_map["date"] < len(texts):
            date = texts[col_map["date"]]
        if "event" in col_map and col_map["event"] < len(texts):
            event_name = texts[col_map["event"]]
        if "category" in col_map and col_map["category"] < len(texts):
            category = texts[col_map["category"]]
        for key in ("result", "position", "pos", "place", "rank"):
            if key in col_map and col_map[key] < len(texts):
                pos_text = texts[col_map[key]]
                position = _parse_position(pos_text)
                break
        for key in ("time", "split", "gap"):
            if key in col_map and col_map[key] < len(texts):
                time_str = texts[col_map[key]] or None
                break
    else:
        # Positional fallback: date, event, category, position, time
        if len(texts) > 0:
            date = texts[0]
        if len(texts) > 1:
            event_name = texts[1]
        if len(texts) > 2:
            category = texts[2]
        if len(texts) > 3:
            position = _parse_position(texts[3])
        if len(texts) > 4:
            time_str = texts[4] or None

    if not event_name and event_url:
        # Extract from URL slug
        if event_slug:
            event_name = event_slug.replace("-", " ").title()

    return RiderResult(
        event_name=event_name,
        event_id=event_id,
        event_slug=event_slug,
        date=date,
        category=category,
        position=position,
        time=time_str,
        event_url=event_url,
    )


def _parse_rider_results_fallback(
    soup: BeautifulSoup,
    year: Optional[int],
    category_filter: Optional[str],
) -> list[RiderResult]:
    """Fallback parser for non-table layouts."""
    results = []
    # Look for any link patterns that indicate results
    for a in soup.find_all("a", href=re.compile(r"/event(\d+)/([^/]+)/results/")):
        m = re.match(r"/event(\d+)/([^/]+)/results/", a["href"])
        if not m:
            continue
        event_id = int(m.group(1))
        event_slug = m.group(2)
        event_name = a.get_text(strip=True) or event_slug.replace("-", " ").title()
        event_url = BASE_URL + a["href"]

        # Try to find surrounding context (date, position)
        parent = a.find_parent()
        context_text = parent.get_text(" ", strip=True) if parent else ""

        # Extract date (YYYY-MM-DD or similar)
        date_m = re.search(r"\d{4}[-/]\d{2}[-/]\d{2}", context_text)
        date = date_m.group(0) if date_m else ""

        if year and str(year) not in date:
            continue

        # Extract position
        pos_m = re.search(r"\b(\d+)(st|nd|rd|th)\b", context_text, re.IGNORECASE)
        position = int(pos_m.group(1)) if pos_m else None

        results.append(
            RiderResult(
                event_name=event_name,
                event_id=event_id,
                event_slug=event_slug,
                date=date,
                category="",
                position=position,
                time=None,
                event_url=event_url,
            )
        )
    return results


def get_event_results(
    event_id: int,
    event_slug: str,
    category_filter: Optional[str] = None,
) -> list[EventResult]:
    """
    Fetch full results for a specific event.

    Args:
        event_id: Numeric event ID from rootsandrain URL
        event_slug: Slug portion of the URL
        category_filter: Optional substring to filter by category (e.g. "Men Elite")
    """
    url = f"{BASE_URL}/event{event_id}/{event_slug}/results/"
    soup = _soup(url)

    results = []
    current_category = ""

    # Results may be split into category sections
    for element in soup.find_all(["h2", "h3", "h4", "table"]):
        if element.name in ("h2", "h3", "h4"):
            current_category = element.get_text(strip=True)
            continue

        if element.name == "table":
            if category_filter and category_filter.lower() not in current_category.lower():
                continue

            rows = element.find_all("tr")
            header = None
            for row in rows:
                cells = row.find_all(["th", "td"])
                if not cells:
                    continue
                texts = [c.get_text(strip=True) for c in cells]

                if any(t.lower() in ("pos", "position", "rider", "name", "time") for t in texts):
                    header = texts
                    continue

                if len(texts) < 2:
                    continue

                result = _parse_event_result_row(cells, texts, header, current_category)
                if result:
                    results.append(result)

    return results


def _parse_event_result_row(
    cells, texts: list[str], header: Optional[list[str]], category: str
) -> Optional[EventResult]:
    """Parse a single event result row."""
    rider_url = None
    rider_id = None
    rider_slug = None

    for cell in cells:
        a = cell.find("a", href=re.compile(r"/rider(\d+)/([^/]+)/"))
        if a:
            rider_url = BASE_URL + a["href"] if a["href"].startswith("/") else a["href"]
            m = re.match(r"/rider(\d+)/([^/]+)/", a["href"])
            if m:
                rider_id = int(m.group(1))
                rider_slug = m.group(2)
            break

    position = None
    rider_name = ""
    time_str = None
    gap = None
    team = None
    country = None

    if header:
        col_map = {h.lower(): i for i, h in enumerate(header)}
        for key in ("pos", "position", "place", "#"):
            if key in col_map and col_map[key] < len(texts):
                position = _parse_position(texts[col_map[key]])
                break
        for key in ("rider", "name", "athlete"):
            if key in col_map and col_map[key] < len(texts):
                rider_name = texts[col_map[key]]
                break
        for key in ("time", "result"):
            if key in col_map and col_map[key] < len(texts):
                time_str = texts[col_map[key]] or None
                break
        for key in ("gap", "+gap", "diff"):
            if key in col_map and col_map[key] < len(texts):
                gap = texts[col_map[key]] or None
                break
        for key in ("team", "club"):
            if key in col_map and col_map[key] < len(texts):
                team = texts[col_map[key]] or None
                break
        for key in ("nat", "country", "nation"):
            if key in col_map and col_map[key] < len(texts):
                country = texts[col_map[key]] or None
                break
    else:
        if len(texts) > 0:
            position = _parse_position(texts[0])
        if len(texts) > 1:
            rider_name = texts[1]
        if len(texts) > 2:
            time_str = texts[2] or None
        if len(texts) > 3:
            gap = texts[3] or None

    if not rider_name and rider_slug:
        rider_name = rider_slug.replace("-", " ").title()

    if not rider_name:
        return None

    return EventResult(
        position=position,
        rider_name=rider_name,
        rider_id=rider_id,
        rider_slug=rider_slug,
        time=time_str,
        gap=gap,
        team=team,
        country=country,
        category=category,
        rider_url=rider_url,
    )


def list_uci_dh_events(year: Optional[int] = None) -> list[EventInfo]:
    """
    List UCI DH MTB events from the Roots & Rain UCI organiser page.

    Args:
        year: Optional year filter
    """
    url = f"{BASE_URL}/organiser21/uci/"
    soup = _soup(url)

    events = []

    for a in soup.find_all("a", href=re.compile(r"/event(\d+)/([^/]+)/")):
        href = a["href"]
        m = re.match(r"/event(\d+)/([^/]+)/", href)
        if not m:
            continue

        event_id = int(m.group(1))
        slug = m.group(2)

        # Skip if we've already seen this event
        if any(e.event_id == event_id for e in events):
            continue

        event_name = a.get_text(strip=True)
        if not event_name:
            event_name = slug.replace("-", " ").title()

        # Extract date from slug (slugs often like "2024-jun-15-...")
        date = ""
        date_m = re.search(r"(\d{4})[-]([a-z]{3})[-](\d{1,2})", slug)
        if date_m:
            date = f"{date_m.group(1)}-{date_m.group(2)}-{date_m.group(3).zfill(2)}"

        if year and str(year) not in date and str(year) not in event_name:
            continue

        # Only include DH events
        if "dh" not in slug.lower() and "downhill" not in slug.lower() and "dh" not in event_name.lower():
            continue

        events.append(
            EventInfo(
                event_id=event_id,
                slug=slug,
                name=event_name,
                date=date,
                discipline="DH",
                url=f"{BASE_URL}/event{event_id}/{slug}/results/",
            )
        )

    # Sort by date descending (most recent first)
    events.sort(key=lambda e: e.date, reverse=True)
    return events


def get_rider_stats(
    rider_id: int,
    rider_slug: str,
    year: Optional[int] = None,
) -> dict:
    """
    Compute summary statistics for a rider from their result history.

    Returns dict with: wins, podiums, top10s, races, avg_position, best_result,
    worst_result, results_by_year
    """
    results = get_rider_results(rider_id, rider_slug, year)
    dh_results = [r for r in results if "dh" in r.category.lower() or not r.category]

    positions = [r.position for r in dh_results if r.position is not None]

    by_year: dict[str, list[RiderResult]] = {}
    for r in dh_results:
        yr = r.date[:4] if r.date and len(r.date) >= 4 else "unknown"
        by_year.setdefault(yr, []).append(r)

    return {
        "rider_id": rider_id,
        "rider_slug": rider_slug,
        "total_races": len(dh_results),
        "wins": sum(1 for p in positions if p == 1),
        "podiums": sum(1 for p in positions if p <= 3),
        "top10s": sum(1 for p in positions if p <= 10),
        "avg_position": round(sum(positions) / len(positions), 2) if positions else None,
        "best_result": min(positions) if positions else None,
        "worst_result": max(positions) if positions else None,
        "years_active": sorted(by_year.keys(), reverse=True),
        "results_by_year": {
            yr: {
                "races": len(rs),
                "wins": sum(1 for r in rs if r.position == 1),
                "podiums": sum(1 for r in rs if r.position is not None and r.position <= 3),
                "avg_position": round(
                    sum(r.position for r in rs if r.position is not None)
                    / max(1, sum(1 for r in rs if r.position is not None)),
                    2,
                ),
            }
            for yr, rs in by_year.items()
        },
    }


def _parse_position(text: str) -> Optional[int]:
    """Parse a position/rank string like '1', '1st', 'DNF', etc."""
    if not text:
        return None
    text = text.strip().upper()
    if text in ("DNF", "DNS", "DSQ", "OTL", "NA", "N/A", "-", ""):
        return None
    m = re.match(r"^(\d+)", text)
    return int(m.group(1)) if m else None
