from __future__ import annotations

import math
import sqlite3
import sys
from pathlib import Path
from typing import Callable, Iterable, Protocol

from .periods import PEAK_ELO_COLUMN, PEAK_ELO_UPDATED_AT_COLUMN, PERIODS_2026, EloPeriod


class EloMaxClient(Protocol):
    def fetch_max_elo(self, bga_player_id: int, start_date: int, end_date: int) -> float | None:
        ...


def round_elo(value: float) -> int:
    return int(math.floor(float(value) + 0.5))


def normalize_player_ids(values: Iterable[object]) -> list[str]:
    result: list[str] = []
    seen: set[str] = set()
    for value in values:
        for part in str(value or "").replace(";", ",").replace("\n", ",").split(","):
            player_id = part.strip()
            if player_id and player_id not in seen:
                seen.add(player_id)
                result.append(player_id)
    return result


class ProfileBgaPeakEloService:
    def __init__(
        self,
        *,
        db_path: str,
        client: EloMaxClient,
        periods: tuple[EloPeriod, ...] = PERIODS_2026,
        dry_run: bool = False,
    ) -> None:
        self.db_path = str(Path(db_path).resolve())
        self.client = client
        self.periods = tuple(periods)
        self.dry_run = bool(dry_run)
        self._ensure_schema()

    def select_player_ids_by_gg_rank(self, rank_from: int, rank_to: int) -> list[str]:
        with self._connect() as conn:
            rows = conn.execute(
                """
                SELECT trim(id) AS player_id
                FROM profiles
                WHERE deleted_at IS NULL
                  AND gg_rating_position BETWEEN ? AND ?
                ORDER BY gg_rating_position ASC, rowid ASC
                """,
                (int(rank_from), int(rank_to)),
            ).fetchall()
        return [str(row["player_id"]) for row in rows if str(row["player_id"] or "").strip()]

    def update_player(self, player_id: str) -> dict:
        player_id = str(player_id or "").strip()
        result: dict[str, object] = {
            "player_id": player_id,
            "nickname": None,
            "ok": False,
            "status": "error",
            "previous": None,
            "value": None,
            "periods": [],
            "message": None,
        }
        if not player_id.isdigit():
            result["message"] = "Player id must be a numeric BGA id"
            return result

        profile = self._load_profile(player_id)
        if profile is None:
            result["message"] = "Profile not found"
            return result
        result["nickname"] = profile["bga_nickname"]
        previous = profile[PEAK_ELO_COLUMN]
        result["previous"] = None if previous is None else int(previous)

        period_values: list[float] = []
        for period in self.periods:
            try:
                value = self.client.fetch_max_elo(int(player_id), period.start_date, period.end_date)
            except Exception as exc:  # noqa: BLE001 - every API failure is reported per player
                result["periods"].append({"label": period.label, "value": None, "error": str(exc)})
                result["message"] = f"{period.label}: {exc}"
                return result
            result["periods"].append({
                "label": period.label,
                "value": None if value is None else round_elo(value),
                "error": None,
            })
            if value is not None:
                period_values.append(float(value))

        peak = round_elo(max(period_values)) if period_values else None
        result["ok"] = True
        result["value"] = peak
        if peak is None:
            result["status"] = "no_games"
        elif peak == result["previous"]:
            result["status"] = "unchanged"
        else:
            result["status"] = "updated"

        if not self.dry_run:
            self._save_peak(player_id, peak)
        return result

    def run(
        self,
        *,
        player_ids: list[str],
        batch_size: int = 10,
        stop_after_consecutive_failures: int = 5,
        on_batch: Callable[[dict], None] | None = None,
    ) -> dict:
        target_ids = normalize_player_ids(player_ids)
        batch_limit = max(1, int(batch_size))
        failure_limit = max(1, int(stop_after_consecutive_failures))
        summary: dict[str, object] = {
            "ok": True,
            "mode": "peak_elo_2026",
            "dry_run": self.dry_run,
            "db_path": self.db_path,
            "periods": [
                {"label": p.label, "start_date": p.start_date, "end_date": p.end_date}
                for p in self.periods
            ],
            "batch_limit": batch_limit,
            "batches": 0,
            "requested": len(target_ids),
            "processed": 0,
            "updated": 0,
            "unchanged": 0,
            "no_games": 0,
            "removed": 0,
            "failed": 0,
            "stopped_early": False,
            "stop_reason": "",
            "results": [],
        }
        consecutive_failed = 0
        index = 0

        for batch_start in range(0, len(target_ids), batch_limit):
            batch_ids = target_ids[batch_start:batch_start + batch_limit]
            batch: dict[str, object] = {
                "type": "batch",
                "batch": int(summary["batches"]) + 1,
                "requested": len(batch_ids),
                "processed": 0,
                "updated": 0,
                "unchanged": 0,
                "no_games": 0,
                "removed": 0,
                "failed": 0,
                "results": [],
            }
            stop = False
            for player_id in batch_ids:
                index += 1
                try:
                    item = self.update_player(player_id)
                except Exception as exc:  # noqa: BLE001 - keep the batch going
                    item = {"player_id": player_id, "ok": False, "status": "error", "message": str(exc)}
                item = {"index": index, **item}
                batch["results"].append(item)
                batch["processed"] = int(batch["processed"]) + 1
                status = str(item.get("status") or "")
                counter = status if item.get("ok") and status in {"updated", "unchanged", "no_games"} else "failed"
                batch[counter] = int(batch[counter]) + 1

                if item.get("ok"):
                    consecutive_failed = 0
                    continue
                consecutive_failed += 1
                print(
                    f"Peak Elo update failed for profile {player_id}: {item.get('message')}",
                    file=sys.stderr,
                    flush=True,
                )
                if consecutive_failed >= failure_limit:
                    summary["stopped_early"] = True
                    summary["stop_reason"] = f"Stopped after {consecutive_failed} consecutive failed players."
                    stop = True
                    break

            summary["batches"] = int(batch["batch"])
            for key in ("processed", "updated", "unchanged", "no_games", "failed"):
                summary[key] = int(summary[key]) + int(batch[key])
            summary["results"].append(batch)
            if on_batch is not None:
                on_batch(batch)
            if stop:
                break

        summary["ok"] = int(summary["failed"]) == 0 and not summary["stopped_early"]
        print(
            (
                f"[done] processed {summary['processed']} of {summary['requested']} player(s); "
                f"updated={summary['updated']}, unchanged={summary['unchanged']}, "
                f"no_games={summary['no_games']}, failed={summary['failed']}"
            ),
            file=sys.stderr,
            flush=True,
        )
        return summary

    def _load_profile(self, player_id: str) -> sqlite3.Row | None:
        with self._connect() as conn:
            return conn.execute(
                f"""
                SELECT trim(id) AS player_id, bga_nickname, {PEAK_ELO_COLUMN}
                FROM profiles
                WHERE trim(COALESCE(id, '')) = ? AND deleted_at IS NULL
                LIMIT 1
                """,
                (player_id,),
            ).fetchone()

    def _save_peak(self, player_id: str, peak: int | None) -> None:
        with self._connect() as conn:
            conn.execute(
                f"""
                UPDATE profiles
                SET
                  {PEAK_ELO_COLUMN} = ?,
                  {PEAK_ELO_UPDATED_AT_COLUMN} = CURRENT_TIMESTAMP,
                  updated_at = CURRENT_TIMESTAMP
                WHERE trim(COALESCE(id, '')) = ? AND deleted_at IS NULL
                """,
                (peak, player_id),
            )
            conn.commit()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path, timeout=30)
        conn.row_factory = sqlite3.Row
        return conn

    def _ensure_schema(self) -> None:
        with self._connect() as conn:
            columns = {str(row["name"]) for row in conn.execute("PRAGMA table_info(profiles)").fetchall()}
            if not columns:
                raise RuntimeError(f"profiles table was not found in SQLite DB: {self.db_path}")
            if PEAK_ELO_COLUMN not in columns:
                conn.execute(f"ALTER TABLE profiles ADD COLUMN {PEAK_ELO_COLUMN} INTEGER")
            if PEAK_ELO_UPDATED_AT_COLUMN not in columns:
                conn.execute(f"ALTER TABLE profiles ADD COLUMN {PEAK_ELO_UPDATED_AT_COLUMN} TEXT")
            conn.commit()
