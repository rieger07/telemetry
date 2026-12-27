#!/usr/bin/env python3
"""CLI script to summarize per-game anonymous telemetry metrics."""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import sqlite3
import statistics
import sys
from typing import Any, Sequence

DEFAULT_MILESTONES: tuple[str, ...] = (
    "session_start",
    "act_2",
    "act_3",
    "singularity",
)


def _format_duration(seconds: float) -> str:
    total = round(seconds)
    minutes, secs = divmod(total, 60)
    return f"{seconds:.1f}s ({minutes}m {secs:02d}s)"


def _parse_milestones(raw: str) -> list[str]:
    items: list[str] = []
    for part in raw.split(","):
        cleaned = part.strip()
        if cleaned and cleaned not in items:
            items.append(cleaned)
    return items


def compute_stats(
    db_path: str | Path,
    game: str | None = None,
    milestones: Sequence[str] = DEFAULT_MILESTONES,
) -> list[dict[str, Any]]:
    """Compute per-game session metrics and milestone funnel counts."""
    path = Path(db_path)
    if not path.exists():
        raise FileNotFoundError(f"Database not found: {path}")

    conn = sqlite3.connect(str(path), timeout=5.0)
    try:
        conn.execute("PRAGMA busy_timeout = 5000")
        conn.execute("PRAGMA query_only = ON")

        if game is not None:
            rows = conn.execute(
                "SELECT DISTINCT game FROM events WHERE game = ? ORDER BY game",
                (game,),
            ).fetchall()
        else:
            rows = conn.execute(
                "SELECT DISTINCT game FROM events ORDER BY game"
            ).fetchall()

        results: list[dict[str, Any]] = []
        milestone_list = list(milestones)

        for (game_name,) in rows:
            duration_rows = conn.execute(
                """
                SELECT MAX(elapsed_sec)
                FROM events
                WHERE game = ?
                GROUP BY session_id
                """,
                (game_name,),
            ).fetchall()
            durations = [float(r[0]) for r in duration_rows]
            unique_sessions = len(durations)
            avg_duration_sec = statistics.mean(durations) if durations else 0.0
            median_duration_sec = statistics.median(durations) if durations else 0.0

            funnel_counts: dict[str, int] = {m: 0 for m in milestone_list}
            if milestone_list:
                placeholders = ",".join("?" for _ in milestone_list)
                event_rows = conn.execute(
                    f"""
                    SELECT event, COUNT(DISTINCT session_id)
                    FROM events
                    WHERE game = ? AND event IN ({placeholders})
                    GROUP BY event
                    """,
                    [game_name, *milestone_list],
                ).fetchall()
                for event_name, count in event_rows:
                    funnel_counts[str(event_name)] = int(count)

            base_count = funnel_counts.get("session_start", 0)
            if base_count <= 0:
                base_count = unique_sessions

            funnel_pct: dict[str, float] = {}
            for name in milestone_list:
                if base_count > 0:
                    funnel_pct[name] = round(
                        (funnel_counts[name] / base_count) * 100.0, 1
                    )
                else:
                    funnel_pct[name] = 0.0

            results.append(
                {
                    "game": str(game_name),
                    "unique_sessions": unique_sessions,
                    "avg_duration_sec": round(avg_duration_sec, 2),
                    "median_duration_sec": round(median_duration_sec, 2),
                    "funnel": funnel_counts,
                    "funnel_pct": funnel_pct,
                }
            )

        return results
    finally:
        conn.close()


def format_report(stats: Sequence[dict[str, Any]]) -> str:
    """Format computed telemetry statistics as a human-readable report."""
    if not stats:
        return "No telemetry events found."

    lines: list[str] = []
    for index, item in enumerate(stats):
        if index > 0:
            lines.append("")
        lines.append(f"Game: {item['game']}")
        lines.append(f"  Unique sessions : {item['unique_sessions']}")
        lines.append(
            f"  Avg duration    : {_format_duration(item['avg_duration_sec'])}"
        )
        lines.append(
            f"  Median duration : {_format_duration(item['median_duration_sec'])}"
        )
        funnel: dict[str, int] = item["funnel"]
        funnel_pct: dict[str, float] = item["funnel_pct"]
        if funnel:
            lines.append("  Funnel:")
            for milestone, count in funnel.items():
                pct = funnel_pct.get(milestone, 0.0)
                lines.append(f"    {milestone:<16} {count:>6} ({pct:5.1f}%)")
    return "\n".join(lines)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Print per-game anonymous telemetry statistics."
    )
    parser.add_argument(
        "--db",
        default=os.environ.get("TELEMETRY_DB_PATH", "/data/telemetry.db"),
        help="Path to the SQLite telemetry database.",
    )
    parser.add_argument(
        "--game",
        default=None,
        help="Filter statistics to a single game name.",
    )
    parser.add_argument(
        "--milestones",
        default=",".join(DEFAULT_MILESTONES),
        help="Comma-separated ordered list of funnel event names.",
    )
    parser.add_argument(
        "--json",
        action="store_true",
        dest="as_json",
        help="Print output as JSON.",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    milestones = _parse_milestones(args.milestones)

    try:
        stats = compute_stats(args.db, game=args.game, milestones=milestones)
    except FileNotFoundError as exc:
        sys.stderr.write(f"Error: {exc}\n")
        return 1
    except sqlite3.Error as exc:
        sys.stderr.write(f"Database error: {exc}\n")
        return 1

    if args.as_json:
        print(json.dumps(stats, indent=2))
    else:
        print(format_report(stats))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
