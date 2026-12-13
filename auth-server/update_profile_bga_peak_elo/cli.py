from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path

try:
    from dotenv import load_dotenv
except ImportError:  # pragma: no cover
    def load_dotenv() -> None:
        return None

from .client import EloMaxApiClient, EloMaxApiError
from .service import ProfileBgaPeakEloService, normalize_player_ids


PROGRESS_EVENT_PREFIX = "BGA_PEAK_ELO_BATCH_EVENT "


def emit_batch_progress(event: dict) -> None:
    print(
        f"{PROGRESS_EVENT_PREFIX}{json.dumps(event, ensure_ascii=False, separators=(',', ':'))}",
        file=sys.stderr,
        flush=True,
    )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Update profiles.bga_peak_elo_2026: the best BGA Elo of 2026, "
            "taken as the maximum over Jan-Apr, May-Aug and Sep-Dec."
        )
    )
    parser.add_argument(
        "--db-path",
        default=os.getenv("DB_PATH", "./data/auth.sqlite"),
        help="Path to auth-server SQLite database.",
    )
    parser.add_argument(
        "--player-ids",
        action="append",
        default=[],
        help="Comma-separated profile (BGA) ids. Can be passed multiple times.",
    )
    parser.add_argument("--gg-rank-from", type=int, default=None, help="First GG Elo rating position.")
    parser.add_argument("--gg-rank-to", type=int, default=None, help="Last GG Elo rating position.")
    parser.add_argument("--batch-size", type=int, default=10, help="Players per progress batch.")
    parser.add_argument(
        "--stop-after-consecutive-failures",
        type=int,
        default=5,
        help="Stop after this many failed players in a row.",
    )
    parser.add_argument("--dry-run", action="store_true", help="Fetch values without writing them.")
    return parser.parse_args()


def failed_summary(message: str) -> dict:
    return {
        "ok": False,
        "mode": "peak_elo_2026",
        "batches": 0,
        "requested": 0,
        "processed": 0,
        "updated": 0,
        "unchanged": 0,
        "no_games": 0,
        "removed": 0,
        "failed": 0,
        "stopped_early": True,
        "stop_reason": message,
        "results": [],
    }


def main() -> int:
    load_dotenv()
    args = parse_args()
    db_path = str(Path(args.db_path).resolve())
    player_ids = normalize_player_ids(args.player_ids)
    by_rank = args.gg_rank_from is not None or args.gg_rank_to is not None

    if player_ids and by_rank:
        raise SystemExit("--player-ids cannot be used together with --gg-rank-from/--gg-rank-to.")
    if by_rank and (args.gg_rank_from is None or args.gg_rank_to is None):
        raise SystemExit("Both --gg-rank-from and --gg-rank-to are required.")
    if not player_ids and not by_rank:
        raise SystemExit("Pass --player-ids or --gg-rank-from/--gg-rank-to.")

    try:
        client = EloMaxApiClient.from_env()
    except EloMaxApiError as exc:
        print(json.dumps(failed_summary(str(exc)), ensure_ascii=False, indent=2))
        return 2

    service = ProfileBgaPeakEloService(db_path=db_path, client=client, dry_run=bool(args.dry_run))
    if by_rank:
        player_ids = service.select_player_ids_by_gg_rank(args.gg_rank_from, args.gg_rank_to)

    summary = service.run(
        player_ids=player_ids,
        batch_size=args.batch_size,
        stop_after_consecutive_failures=args.stop_after_consecutive_failures,
        on_batch=emit_batch_progress,
    )
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    return 0 if summary.get("ok") else 1
