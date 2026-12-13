from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class EloPeriod:
    label: str
    start_date: int
    end_date: int


PEAK_ELO_YEAR = 2026
PEAK_ELO_COLUMN = "bga_peak_elo_2026"
PEAK_ELO_UPDATED_AT_COLUMN = "bga_peak_elo_2026_updated_at"

# /get-elo-max is slow on long ranges, so the year is split into 4-month periods.
# Boundaries are midnight Europe/Kyiv, as in google-sheets-scritps/getMaxElo.gs.
PERIODS_2026: tuple[EloPeriod, ...] = (
    EloPeriod("Jan-Apr", 1767218400, 1777582800),  # 2026-01-01 .. 2026-05-01
    EloPeriod("May-Aug", 1777582800, 1788210000),  # 2026-05-01 .. 2026-09-01
    EloPeriod("Sep-Dec", 1788210000, 1798754400),  # 2026-09-01 .. 2027-01-01
)
