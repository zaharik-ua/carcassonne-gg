// Starting prices of the main stage league. The formula is in fantasy-rules.js, the data before July 2026 in
// fantasy-elo-history.js; the rest comes from the database.
import { dbAll, idKey, text } from "./fantasy.js";
import { ELO_HISTORY, HISTORY_END } from "./fantasy-elo-history.js";
import { fantasyElo, priceByFantasyElo, timeOf } from "./fantasy-rules.js";

const DAY = 86400000;
const LAST_DAY = Date.parse("2026-12-27T00:00:00.000Z");

// Goes on from the history day by day until the end of the qualifiers. duels: [{ at, elo }], oldest first.
export function eloOf2026([average, days, last, ever, year], duels) {
  let sum = average * days;
  let count = days;
  let elo = last;
  let next = 0;
  // Without a duel before July the days start on the first one.
  const start = days || !duels.length ? timeOf(HISTORY_END) : Math.floor(duels[0].at / DAY) * DAY;
  for (let day = start; day <= LAST_DAY; day += DAY) {
    while (next < duels.length && duels[next].at < day + DAY) {
      elo = duels[next].elo;
      next += 1;
    }
    sum += elo;
    count += 1;
  }
  return { average: count ? sum / count : last, duels: ever + duels.length, duelsYear: year + duels.length };
}

// slot key → { elo, price } for the slots of loadLeagueSlots. A player without a history here is left out: their
// price comes from a CSV.
export async function loadStartPrices(db, slots, history = ELO_HISTORY) {
  const [rows, profiles] = await Promise.all([
    dbAll(
      db,
      `SELECT trim(player_1_id) AS p1, trim(player_2_id) AS p2, player1_elo_after AS e1, player2_elo_after AS e2, time_utc
       FROM duels
       WHERE deleted_at IS NULL AND COALESCE(ranking, 0) = 1 AND trim(COALESCE(status, '')) = 'Done'
         AND player1_elo_after IS NOT NULL AND player2_elo_after IS NOT NULL
       ORDER BY time_utc, id`
    ),
    dbAll(db, "SELECT trim(id) AS id, bga_peak_elo_2026 AS peak FROM profiles WHERE bga_peak_elo_2026 IS NOT NULL"),
  ]);
  const duels = new Map();
  for (const row of rows) {
    const at = timeOf(row.time_utc);
    if (at === null || at <= timeOf(HISTORY_END)) continue;
    for (const [id, elo] of [[row.p1, row.e1], [row.p2, row.e2]]) {
      if (!duels.has(id)) duels.set(id, []);
      duels.get(id).push({ at, elo: Number(elo) });
    }
  }
  const peaks = new Map(profiles.map((row) => [row.id, Number(row.peak)]));
  const prices = new Map();
  for (const slot of slots) {
    const id = text(slot.player_id);
    if (!Object.hasOwn(history, id) || slot.gg_elo === null) continue;
    const { average, ...counts } = eloOf2026(history[id], duels.get(id) || []);
    // Whole numbers, as in the sheet the prices were agreed in.
    const elo = fantasyElo({
      ...counts, average: Math.round(average), now: Math.round(Number(slot.gg_elo)), from: text(slot.entry_stage), bgaPeak: peaks.get(id) ?? null,
    });
    prices.set(idKey(slot.slot_id), { elo, price: priceByFantasyElo(elo) });
  }
  return prices;
}
