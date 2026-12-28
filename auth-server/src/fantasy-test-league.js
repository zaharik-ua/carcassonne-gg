// A closed copy of the main stage Fantasy league for trying the whole season before it is played: real players and
// GG Elo, invented matches and results, rival teams, and a clock its admins can move. The matches live in
// fantasy_test_matches, so nothing outside Fantasy sees them.
import { dbAll, dbExec, dbRun, halves, idKey, inTransaction, loadLeagueSlots, NO_LATE_DEADLINE, text } from "./fantasy.js";
import { loadStartPrices } from "./fantasy-prices.js";
import { indexMatches, PRICE_MAX, PRICE_MIN, scoreTeam, timeOf } from "./fantasy-rules.js";

const TEST_SQL = `
  CREATE TABLE IF NOT EXISTS fantasy_test_matches (
    id TEXT PRIMARY KEY,
    league_id TEXT NOT NULL COLLATE NOCASE,
    stage TEXT NOT NULL,
    group_name TEXT,
    round_name TEXT NOT NULL,
    round_order INTEGER NOT NULL,
    duel_format TEXT NOT NULL,
    player_1_id TEXT NOT NULL,
    player_2_id TEXT NOT NULL,
    dw1 INTEGER NOT NULL,
    dw2 INTEGER NOT NULL,
    games TEXT NOT NULL,
    -- When the pair is drawn, when the players agree on the time, a time proposed before that, and the start.
    visible_at TEXT NOT NULL,
    agreed_at TEXT NOT NULL,
    proposed_time_utc TEXT,
    time_utc TEXT NOT NULL,
    FOREIGN KEY (league_id) REFERENCES fantasy_leagues(id) ON DELETE CASCADE
  );
`;
const HOUR = 3600000;
const DAY = 24 * HOUR;
const iso = (time) => new Date(time).toISOString();

export const ensureTestLeagueSchema = (db) => dbExec(db, TEST_SQL);

// The matches as the site would have them at `now`: no pair before the draw, no time before it is agreed,
// a result 100 minutes after the start.
export async function loadTestMatches(db, leagueId, now) {
  const rows = await dbAll(db, "SELECT * FROM fantasy_test_matches WHERE upper(trim(league_id)) = upper(trim(?)) ORDER BY time_utc, id", [leagueId]);
  return rows.filter((row) => timeOf(row.visible_at) <= now).map((row) => {
    const agreed = timeOf(row.agreed_at) <= now;
    const done = agreed && timeOf(row.time_utc) + 100 * 60000 <= now;
    return {
      ...row,
      deadline_utc: null,
      time_utc: agreed ? row.time_utc : null,
      proposed_time_utc: !agreed && row.proposed_time_utc ? row.proposed_time_utc : null,
      status: done ? "Done" : agreed && timeOf(row.time_utc) <= now ? "In progress" : "Planned",
      result_type: null,
      dw1: done ? row.dw1 : null,
      dw2: done ? row.dw2 : null,
      games: done ? JSON.parse(row.games) : [],
    };
  });
}

// The same numbers for the same seed, so a reset gives the same season.
function randomFrom(seed) {
  let state = seed;
  return () => {
    state = (Math.imul(state, 1103515245) + 12345) & 0x7fffffff;
    return state / 0x7fffffff;
  };
}

/** Invents a season. players: [{ id, elo }]. Returns rows of fantasy_test_matches without the league. */
export function inventSeason(players, rounds, seed = 20270104) {
  const random = randomFrom(seed);
  const pick = (list) => list[Math.floor(random() * list.length)];
  const shuffle = (list) => {
    const copy = [...list];
    for (let i = copy.length - 1; i > 0; i -= 1) {
      const j = Math.floor(random() * (i + 1));
      [copy[i], copy[j]] = [copy[j], copy[i]];
    }
    return copy;
  };
  const eloOf = new Map(players.map((player) => [player.id, Number(player.elo) || 1500]));
  const matches = [];
  const drawAt = timeOf(rounds[0].starts_at) - 10 * HOUR;

  const play = (round, a, b, format, visibleAt) => {
    const wins = format === "Bo5" ? 3 : 2;
    const chance = 1 / (1 + 10 ** ((eloOf.get(b) - eloOf.get(a)) / 300));
    const score = [0, 0];
    const games = [];
    while (score[0] < wins && score[1] < wins) {
      const first = random() < chance;
      score[first ? 0 : 1] += 1;
      const low = 65 + Math.floor(random() * 30);
      const high = low + 1 + Math.floor(random() * 25);
      games.push(first ? [high, low] : [low, high]);
    }
    const start = timeOf(round.starts_at);
    // Mostly spread over the week; some on Monday, some left for the week after (League Stage only).
    const kind = random();
    const late = round.stage === "Main" && round.stage_round < 5 && kind > 0.92;
    const day = late ? 7 + Math.floor(random() * 3) : kind < 0.15 ? 0 : 1 + Math.floor(random() * 6);
    const time = start + day * DAY + (day === 0 ? 2 + Math.floor(random() * 20) : 8 + Math.floor(random() * 14)) * HOUR + (random() < 0.3 ? 30 * 60000 : 0);
    const agreed = Math.max(visibleAt, time - (4 + Math.floor(random() * 60)) * HOUR);
    const proposed = random() < 0.25 && agreed - visibleAt > 6 * HOUR ? agreed - 3 * HOUR : null;
    matches.push({
      stage: round.stage, round_name: round.name, round_order: round.stage_round, duel_format: format,
      player_1_id: a, player_2_id: b, dw1: score[0], dw2: score[1], games: JSON.stringify(games),
      visible_at: iso(visibleAt), agreed_at: iso(agreed), proposed_time_utc: proposed ? iso(proposed) : null, time_utc: iso(time),
      round: round.number,
    });
    return score[0] > score[1] ? [a, b] : [b, a];
  };

  // League Stage: two halves, five rounds, nobody meets twice.
  const shuffled = shuffle(players.map((player) => player.id));
  const half = 2 * Math.ceil(shuffled.length / 4);
  const league = rounds.filter((round) => round.stage === "Main");
  for (const ids of [shuffled.slice(0, half), shuffled.slice(half)]) {
    const ring = ids.length % 2 ? [...ids, null] : [...ids];
    for (const round of league) {
      for (let i = 0; i < ring.length / 2; i += 1) {
        const [a, b] = [ring[i], ring[ring.length - 1 - i]];
        if (a && b) play(round, a, b, "Bo3", drawAt);
      }
      ring.splice(1, 0, ring.pop());
    }
  }

  // Playoffs: the best 24 by points, the first 8 start in the Round of 16.
  const done = matches.map((match, id) => ({ ...match, id: String(id), status: "Done" }));
  const index = indexMatches(done);
  const pointsOf = (id) => scoreTeam({
    stints: [{ player_id: id, from_round: 1, to_round: null, skip_rounds: [] }], cards: [], index, rounds: league, now: Infinity,
  }).total;
  const ranked = [...shuffled].sort((a, b) => pointsOf(b) - pointsOf(a) || eloOf.get(b) - eloOf.get(a));
  const [r24, r16, quarter, semi, final] = rounds.filter((round) => round.stage === "Playoffs");
  if (ranked.length >= 24 && final) {
    const seen = (round) => timeOf(round.starts_at) - HOUR / 2;
    const pairs = (ids) => ids.slice(0, ids.length / 2).map((id, i) => [id, ids[ids.length - 1 - i]]);
    const winners = (round, ids, format) => pairs(ids).map(([a, b]) => play(round, a, b, format, seen(round)));
    let left = [...ranked.slice(0, 8), ...winners(r24, ranked.slice(8, 24), "Bo3").map(([winner]) => winner)];
    left = winners(r16, left, "Bo3").map(([winner]) => winner);
    left = winners(quarter, left, "Bo5").map(([winner]) => winner);
    const [first, second] = winners(semi, left, "Bo5");
    play({ ...final, name: "Bronze Match" }, first[1], second[1], "Bo5", seen(final));
    play({ ...final, name: "Final" }, first[0], second[0], "Bo5", seen(final));
  }
  return { matches, pick, random };
}


const RIVALS = [
  "Cloister Club", "Farmers United", "City Builders", "River Runners", "Road to Glory", "Big Meeple FC", "Last Tile", "Dragon Riders",
  "Abbey Road", "Tile Whisperers",
];

// Creates the test league of `league`, or starts it again, with the settings, rounds, admins and prices the real one
// has now. rounds: the ones of the real league. The clock starts when team building opens.
export async function resetTestLeague(db, league, { now, actor, rounds, insertRounds, priceHistory }) {
  const id = `${league.id}-TEST`;
  const at = now.toISOString();
  const slots = await loadLeagueSlots(db, league);
  if (slots.length < 10) throw Object.assign(new Error("The League Stage has too few players"), { status: 409 });
  const prices = await dbAll(
    db,
    "SELECT slot_id, stage, price, effective_from FROM fantasy_prices WHERE upper(trim(league_id)) = upper(trim(?)) ORDER BY effective_from",
    [league.id]
  );
  // The starting prices of the real league; until it has them, the ones by the formula.
  const real = new Map(prices.filter((row) => row.effective_from <= league.main_deadline).map((row) => [idKey(row.slot_id), Number(row.price)]));
  const start = await loadStartPrices(db, slots, priceHistory);
  const priced = slots.map((slot) => ({ slot, price: real.get(idKey(slot.slot_id)) ?? start.get(idKey(slot.slot_id))?.price ?? PRICE_MIN }));
  // The changes at the transfer windows are invented until the real league has some.
  const later = prices.filter((row) => row.effective_from > league.main_deadline);
  const { matches, pick, random } = inventSeason(slots.map((slot) => ({ id: text(slot.player_id), elo: slot.gg_elo })), rounds);
  const insert = (table, row) => dbRun(
    db,
    `INSERT INTO ${table} (${Object.keys(row).join(", ")}) VALUES (${Object.keys(row).map(() => "?").join(", ")})`,
    Object.values(row)
  );

  await inTransaction(db, async () => {
    const admins = await dbAll(db, "SELECT user_id FROM fantasy_league_admins WHERE league_id = ? UNION SELECT user_id FROM fantasy_league_admins WHERE league_id = ?", [league.id, id]);
    // Without relying on ON DELETE CASCADE, which needs foreign keys switched on.
    for (const table of ["fantasy_stints", "fantasy_cards", "fantasy_moves", "fantasy_logos", "fantasy_team_players"]) {
      await dbRun(db, `DELETE FROM ${table} WHERE team_id IN (SELECT id FROM fantasy_teams WHERE league_id = ?)`, [id]);
    }
    for (const table of ["fantasy_teams", "fantasy_prices", "fantasy_rounds", "fantasy_test_matches", "fantasy_league_admins"]) {
      await dbRun(db, `DELETE FROM ${table} WHERE league_id = ?`, [id]);
    }
    await dbRun(db, "DELETE FROM fantasy_leagues WHERE id = ?", [id]);
    await insert("fantasy_leagues", {
      id, tournament_id: league.tournament_id, name: `${league.name} (test)`, stages: league.stages.join(","), team_size: league.team_size,
      budget: league.budget, opens_at: league.opens_at, main_deadline: league.main_deadline, late_deadline: league.late_deadline || NO_LATE_DEADLINE,
      reveal_at: league.reveal_at, is_test: 1, clock_offset_ms: timeOf(league.opens_at) + 60000 - now.getTime(), updated_by: actor,
    });
    for (const admin of admins) await insert("fantasy_league_admins", { league_id: id, user_id: admin.user_id, added_by: actor });
    await insertRounds(db, id, rounds);
    for (const [position, { round: _round, ...match }] of matches.entries()) {
      await insert("fantasy_test_matches", { id: `${id}-${position + 1}`, league_id: id, ...match });
    }
    for (const row of priced) {
      let { price } = row;
      await insert("fantasy_prices", { league_id: id, slot_id: row.slot.slot_id, stage: "Main", price, effective_from: iso(timeOf(league.opens_at) - DAY), imported_by: actor });
      for (const round of later.length ? [] : rounds.filter((item) => item.transfer_opens_at)) {
        const step = random() < 0.4 ? pick([-1, -0.5, 0.5, 1]) : 0;
        const next = Math.min(PRICE_MAX, Math.max(PRICE_MIN, price + step));
        if (next === price) continue;
        price = next;
        await insert("fantasy_prices", { league_id: id, slot_id: row.slot.slot_id, stage: "Main", price, effective_from: round.transfer_opens_at, imported_by: actor });
      }
    }
    for (const row of later) await insert("fantasy_prices", { league_id: id, ...row, imported_by: actor });
    for (const [position, name] of RIVALS.entries()) {
      const team = pickTeam(priced, league, pick);
      if (!team) continue;
      // Accounts below zero do not exist, so nobody signs in as a rival.
      const { lastID } = await insert("fantasy_teams", {
        league_id: id, user_id: -1 - position, team_name: name, entry_type: "main", claimed_bga_nickname: `test_${position + 1}`,
        logo_kind: "set", logo_index: position * 9 + 4, created_at: at, updated_at: at,
      });
      for (const { slot, price } of team) {
        await insert("fantasy_stints", {
          team_id: lastID, slot_id: slot.slot_id, player_id: text(slot.player_id), price_in: price, joined_at: league.opens_at, from_round: 1,
        });
      }
    }
  });
  return id;
}

// Five random players for almost the whole budget, or null.
function pickTeam(priced, league, pick) {
  for (let attempt = 0; attempt < 5000; attempt += 1) {
    const team = new Set();
    while (team.size < league.team_size) team.add(pick(priced));
    const cost = [...team].reduce((sum, row) => sum + halves(row.price), 0) / 2;
    if (cost <= league.budget && cost >= league.budget - 5) return [...team];
  }
  return null;
}
