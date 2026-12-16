// A CCL match moved to another time after some of its games were played (e.g. 1-1 in Bo3, the last
// game is played another day). Its games get games.kept_on_reschedule = 1: the BGA updater
// (update_matches/sqlite_repository.py) and Get Results keep them and add the games of the new time.
// The admin deletes a wrong game in the result editor.
import { normalizeUtc } from "./duel-time-proposals.js";

const text = (value) => String(value ?? "").trim();

function dbGet(db, sql, params = []) {
  return new Promise((resolve, reject) => {
    db.get(sql, params, (error, row) => (error ? reject(error) : resolve(row || null)));
  });
}

function dbRun(db, sql, params = []) {
  return new Promise((resolve, reject) => {
    db.run(sql, params, (error) => (error ? reject(error) : resolve()));
  });
}

// A new time reopens a match that was played only partly or not at all. A finished match keeps its result.
export function isCclMatchReopenedByTime(match, values) {
  return Object.prototype.hasOwnProperty.call(values || {}, "time_utc")
    && normalizeUtc(values.time_utc) !== normalizeUtc(match?.time_utc)
    && ["error", "in progress"].includes(text(match?.status).toLowerCase());
}

export async function markCclGamesKept(db, duelId) {
  await dbRun(db, "UPDATE games SET kept_on_reschedule = 1 WHERE duel_id = ? AND deleted_at IS NULL", [duelId]);
}

// Games won in the saved games, or nulls when there are none. `keptOnly`: only the games of an earlier time.
export async function loadCclGamesScore(db, duelId, { keptOnly = false } = {}) {
  const row = await dbGet(
    db,
    `SELECT COUNT(*) AS total,
       SUM(CASE WHEN player_1_rank = 1 THEN 1 ELSE 0 END) AS dw1,
       SUM(CASE WHEN player_2_rank = 1 THEN 1 ELSE 0 END) AS dw2
     FROM games
     WHERE duel_id = ? AND deleted_at IS NULL${keptOnly ? " AND kept_on_reschedule = 1" : ""}`,
    [duelId]
  );
  return Number(row?.total) > 0
    ? { dw1: Number(row.dw1) || 0, dw2: Number(row.dw2) || 0 }
    : { dw1: null, dw2: null };
}

// A planned match with a score was moved after some of its games were played.
export function isCclPlannedWithGames(match) {
  return text(match?.status || "Planned").toLowerCase() === "planned"
    && [match?.dw1, match?.dw2].some((value) => value !== null && value !== undefined);
}
