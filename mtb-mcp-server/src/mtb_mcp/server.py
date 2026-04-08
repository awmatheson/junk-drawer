"""
MCP server for Roots & Rain UCI DH MTB race data.

Exposes tools for fetching rider results, event results, and statistics
to help with fantasy league predictions.

Usage:
    uv run mtb-mcp-server
    # or
    python -m mtb_mcp.server
"""

import json
from typing import Optional

from mcp.server.fastmcp import FastMCP

from mtb_mcp import cache, scraper, tissot

mcp = FastMCP(
    "Roots & Rain MTB",
    instructions=(
        "You have access to race data from rootsandrain.com covering UCI DH MTB "
        "world cup events. Use these tools to research athlete performance history "
        "for fantasy league predictions. Always search for a rider first to get "
        "their ID before fetching detailed results."
    ),
)


@mcp.tool()
def search_riders(name: str) -> str:
    """
    Search for riders by name on rootsandrain.com.

    Returns a list of matching riders with their IDs and slugs, which you'll
    need to call other tools. Always search first before fetching results.

    Args:
        name: Rider name to search for (e.g. "Loic Bruni", "Myriam Nicole")
    """
    try:
        riders = scraper.search_riders(name)
    except Exception as e:
        return json.dumps({"error": str(e)})

    if not riders:
        return json.dumps({"message": f"No riders found for '{name}'", "results": []})

    return json.dumps(
        {
            "results": [
                {
                    "rider_id": r.rider_id,
                    "slug": r.slug,
                    "name": r.name,
                    "nationality": r.nationality,
                    "url": r.url,
                }
                for r in riders
            ]
        }
    )


@mcp.tool()
def get_rider_results(
    rider_id: int,
    rider_slug: str,
    year: Optional[int] = None,
    category_filter: Optional[str] = None,
) -> str:
    """
    Get the full race result history for a specific rider.

    Args:
        rider_id: Numeric rider ID (from search_riders)
        rider_slug: URL slug for the rider (e.g. "loic-bruni")
        year: Optional — filter to a specific year (e.g. 2024)
        category_filter: Optional — filter by category substring (e.g. "DH", "Men Elite")

    Returns a list of race results with event name, date, position, and time.
    """
    try:
        results = scraper.get_rider_results(rider_id, rider_slug, year, category_filter)
    except Exception as e:
        return json.dumps({"error": str(e)})

    return json.dumps(
        {
            "rider_id": rider_id,
            "rider_slug": rider_slug,
            "year_filter": year,
            "total_results": len(results),
            "results": [
                {
                    "event_name": r.event_name,
                    "event_id": r.event_id,
                    "event_slug": r.event_slug,
                    "date": r.date,
                    "category": r.category,
                    "position": r.position,
                    "time": r.time,
                    "event_url": r.event_url,
                }
                for r in results
            ],
        }
    )


@mcp.tool()
def get_event_results(
    event_id: int,
    event_slug: str,
    category_filter: Optional[str] = None,
) -> str:
    """
    Get the full results for a specific UCI DH MTB event/race.

    Use this to see how all riders finished at a particular event — useful
    for comparing head-to-head performance at the same venue.

    Args:
        event_id: Numeric event ID (from list_uci_dh_events or get_rider_results)
        event_slug: URL slug for the event (e.g. "2024-jun-15-whoop-uci-world-cup-dh-4-val-di-sole")
        category_filter: Optional — filter by category (e.g. "Men Elite", "Women Elite")

    Returns ranked list of all finishers with times.
    """
    try:
        results = scraper.get_event_results(event_id, event_slug, category_filter)
    except Exception as e:
        return json.dumps({"error": str(e)})

    return json.dumps(
        {
            "event_id": event_id,
            "event_slug": event_slug,
            "category_filter": category_filter,
            "total_results": len(results),
            "results": [
                {
                    "position": r.position,
                    "rider_name": r.rider_name,
                    "rider_id": r.rider_id,
                    "rider_slug": r.rider_slug,
                    "time": r.time,
                    "gap": r.gap,
                    "team": r.team,
                    "country": r.country,
                    "category": r.category,
                    "rider_url": r.rider_url,
                }
                for r in results
            ],
        }
    )


@mcp.tool()
def list_uci_dh_events(year: Optional[int] = None) -> str:
    """
    List UCI DH MTB world cup and championship events from rootsandrain.com.

    Use this to discover event IDs and slugs to then fetch results, or to
    see the calendar of past races for a given season.

    Args:
        year: Optional — filter to a specific year (e.g. 2024, 2023)

    Returns list of events with IDs, dates, names, and result URLs.
    """
    try:
        events = scraper.list_uci_dh_events(year)
    except Exception as e:
        return json.dumps({"error": str(e)})

    return json.dumps(
        {
            "year_filter": year,
            "total_events": len(events),
            "events": [
                {
                    "event_id": e.event_id,
                    "slug": e.slug,
                    "name": e.name,
                    "date": e.date,
                    "location": e.location,
                    "discipline": e.discipline,
                    "results_url": e.url,
                }
                for e in events
            ],
        }
    )


@mcp.tool()
def get_rider_stats(
    rider_id: int,
    rider_slug: str,
    year: Optional[int] = None,
) -> str:
    """
    Get summary statistics for a rider — wins, podiums, top-10s, average position.

    Ideal for quickly comparing athletes for fantasy league picks without
    needing to read through every individual result.

    Args:
        rider_id: Numeric rider ID (from search_riders)
        rider_slug: URL slug for the rider (e.g. "loic-bruni")
        year: Optional — limit stats to a specific season (e.g. 2024)

    Returns aggregated stats and a year-by-year breakdown.
    """
    try:
        stats = scraper.get_rider_stats(rider_id, rider_slug, year)
    except Exception as e:
        return json.dumps({"error": str(e)})

    return json.dumps(stats)


@mcp.tool()
def compare_riders(
    rider_ids_and_slugs: list[dict],
    year: Optional[int] = None,
) -> str:
    """
    Compare statistics for multiple riders side by side.

    Perfect for fantasy league decisions — pass in 2-5 riders and get a
    comparison table of their wins, podiums, average positions, and consistency.

    Args:
        rider_ids_and_slugs: List of dicts, each with "rider_id" (int) and "slug" (str).
            Example: [{"rider_id": 1234, "slug": "loic-bruni"}, ...]
        year: Optional — compare only within a specific season

    Returns a comparison of key stats across all riders provided.
    """
    comparisons = []
    for entry in rider_ids_and_slugs:
        rider_id = entry.get("rider_id")
        slug = entry.get("slug", "")
        if not rider_id:
            continue
        try:
            stats = scraper.get_rider_stats(int(rider_id), slug, year)
            stats["name"] = slug.replace("-", " ").title()
            comparisons.append(stats)
        except Exception as e:
            comparisons.append({"rider_id": rider_id, "slug": slug, "error": str(e)})

    # Sort by avg_position ascending (lower = better), None last
    comparisons.sort(
        key=lambda x: x.get("avg_position") or 9999
    )

    return json.dumps(
        {
            "year_filter": year,
            "riders_compared": len(comparisons),
            "comparison": comparisons,
        }
    )


# ---------------------------------------------------------------------------
# World Championships (tissottiming.com)
# ---------------------------------------------------------------------------

@mcp.tool()
def get_world_champs_schedule(year: int) -> str:
    """
    Get the list of DH events for a UCI MTB World Championships year
    from tissottiming.com (the official UCI timing provider).

    World Championships are a separate, single event per year — distinct from
    the World Cup series. Call this first to discover event/phase numbers,
    then use get_world_champs_results to fetch actual results.

    Args:
        year: Championship year (e.g. 2024, 2023, 2022)
    """
    try:
        events = tissot.get_world_champs_schedule(year)
    except Exception as e:
        return json.dumps({"error": str(e)})

    return json.dumps({"year": year, "dh_events": events})


@mcp.tool()
def get_world_champs_results(
    year: int,
    event_number: int,
    phase_number: int = 1,
    category_filter: Optional[str] = None,
) -> str:
    """
    Get full results for a UCI MTB World Championship DH event from tissottiming.com.

    Args:
        year: Championship year (e.g. 2024)
        event_number: Event number from get_world_champs_schedule (e.g. 14)
        phase_number: Phase number, usually 1 for finals (default: 1)
        category_filter: Optional filter (e.g. "Men", "Women", "Elite", "Junior")

    Returns ranked finishers with times, gaps, and nationalities.
    """
    try:
        results = tissot.get_world_champs_results(
            year, event_number, phase_number, category_filter
        )
    except Exception as e:
        return json.dumps({"error": str(e)})

    return json.dumps(
        {
            "year": year,
            "event_number": event_number,
            "phase_number": phase_number,
            "total_results": len(results),
            "results": [
                {
                    "position": r.position,
                    "rider_name": r.rider_name,
                    "nationality": r.nationality,
                    "time": r.time,
                    "gap": r.gap,
                    "bib": r.bib,
                    "category": r.category,
                    "event_label": r.event_label,
                }
                for r in results
            ],
        }
    )


# ---------------------------------------------------------------------------
# Cache management
# ---------------------------------------------------------------------------

@mcp.tool()
def get_cache_stats() -> str:
    """
    Show what's currently stored in the local SQLite cache.

    Useful for understanding what data has already been fetched and won't
    require a network request. Historical (past-season) data is cached
    permanently; current-season data has a 24-hour TTL.
    """
    try:
        stats = cache.get_cache_stats()
    except Exception as e:
        return json.dumps({"error": str(e)})
    return json.dumps(stats)


@mcp.tool()
def invalidate_current_season_cache() -> str:
    """
    Clear cached data for the current season so it gets re-fetched fresh.

    Use this at the start of a race weekend or after a new result is posted.
    Historical (past-season) data is unaffected.
    """
    try:
        deleted = cache.invalidate_current_season()
    except Exception as e:
        return json.dumps({"error": str(e)})
    return json.dumps({"deleted_entries": deleted, "message": "Current season cache cleared."})


def main():
    mcp.run()


if __name__ == "__main__":
    main()
