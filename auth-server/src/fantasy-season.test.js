import assert from "node:assert/strict";
import test from "node:test";
import sqlite3 from "sqlite3";

import { ensureFantasySchema, registerFantasyRoutes } from "./fantasy.js";
import { ensureFantasySeasonSchema, registerFantasySeasonRoutes } from "./fantasy-season.js";

const promise = (work) => new Promise((resolve, reject) => { work((error, rows) => (error ? reject(error) : resolve(rows))); });
const exec = (db, sql) => promise((done) => db.exec(sql, done));
const all = (db, sql, params = []) => promise((done) => db.all(sql, params, done));

const LEAGUE_ID = "CCL-2027";
const USERS = {
  fan: { id: 1, name: "Fan One" },
  player: { id: 2, name: "Jan Account", player_id: "p1", bga_nickname: "P1" },
  other: { id: 3, name: "Other Fan" },
  admin: { id: 10, admin: 1 },
  leagueAdmin: { id: 11, admin: 0 },
};
const BEFORE = new Date("2026-12-28T11:59:00Z");
const OPEN = new Date("2026-12-28T12:00:00Z");
const WEEK1 = new Date("2027-01-06T12:00:00Z");
const LOCKED = new Date("2027-01-09T00:00:00Z");
const REVEALED = new Date("2027-01-10T14:00:00Z");
const WINDOW2 = new Date("2027-01-11T12:00:00Z");
const WINDOW3 = new Date("2027-01-18T12:00:00Z");

// GG Elo before July: nobody but p1, whom the price formula does not know, has played.
const HISTORY = Object.fromEntries(Array.from({ length: 59 }, (_, i) => i + 2)
  .map((n) => [`p${n}`, [n < 14 ? 1460 + n * 20 : 1450 + n * 4, 181, n < 14 ? 1460 + n * 20 : 1450 + n * 4, 0, 0]]));

// Twelve League Stage players p1–p12 in the slots s1–s12: prices 12, 11.5, … 6.5; Elo 1500, 1520, … 1720.
async function createDatabase(t) {
  const db = new sqlite3.Database(":memory:");
  t.after(() => promise((done) => db.close(done)));
  const n = Array.from({ length: 12 }, (_, i) => i + 1);
  await exec(db, `
    CREATE TABLE tournaments (id TEXT PRIMARY KEY COLLATE NOCASE, name TEXT NOT NULL, type TEXT, category TEXT, logo TEXT);
    INSERT INTO tournaments VALUES ('CCL-2027', 'Carcassonne Champions League 2027', 'Individuals', 'CCL', NULL);
    CREATE TABLE associations (association_row_id INTEGER PRIMARY KEY AUTOINCREMENT, code TEXT, name TEXT NOT NULL, flag TEXT);
    INSERT INTO associations (code, name, flag) VALUES ('POL', 'Poland', 'pl.png');
    CREATE TABLE profiles (id TEXT PRIMARY KEY, bga_nickname TEXT, name TEXT, deleted_at TEXT, avatar TEXT, bga_elo REAL, gg_elo REAL, gg_rating_position INTEGER, bga_peak_elo_2026 INTEGER);
    INSERT INTO profiles (id, bga_nickname, gg_elo) VALUES ${[...n, 13].map((i) => `('p${i}', 'P${i}', ${1480 + i * 20})`).join(", ")};
    CREATE TABLE tournament_players (
      id TEXT PRIMARY KEY COLLATE NOCASE, tournament_id TEXT NOT NULL, team_id TEXT, player_id TEXT,
      association_id TEXT, entry_stage TEXT, league_status TEXT, created_at TEXT DEFAULT CURRENT_TIMESTAMP
    );
    INSERT INTO tournament_players (id, tournament_id, player_id, association_id, entry_stage) VALUES
      ${n.map((i) => `('s${i}', 'CCL-2027', 'p${i}', 'POL', 'Main')`).join(", ")};
    CREATE TABLE ccl_stage_entries (tournament_id TEXT, stage TEXT, slot_id TEXT, seed TEXT);
    CREATE TABLE duels (
      id TEXT PRIMARY KEY, tournament_id TEXT, source_type TEXT, deleted_at TEXT, stage TEXT, group_name TEXT, round_name TEXT,
      round_order INTEGER, player_1_id TEXT, player_2_id TEXT, status TEXT, dw1 INTEGER, dw2 INTEGER, time_utc TEXT,
      is_test INTEGER NOT NULL DEFAULT 0, deadline_utc TEXT, duel_format TEXT, proposed_time_utc TEXT, proposed_time_status TEXT, result_type TEXT,
      ranking INTEGER, player1_elo_after REAL, player2_elo_after REAL
    );
    CREATE TABLE games (id TEXT PRIMARY KEY, duel_id TEXT, game_number INTEGER, player_1_score INTEGER, player_2_score INTEGER, deleted_at TEXT);
    CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT, name TEXT, bga_id TEXT, picture TEXT);
    INSERT INTO users VALUES (1, 'fan@example.com', 'Fan One', NULL, 'https://pic.example/1.png'), (2, 'jan@example.com', 'Jan Account', 'p1', NULL),
      (3, NULL, 'Other Fan', NULL, NULL), (10, 'admin@example.com', 'Admin', NULL, NULL), (11, 'matt@example.com', 'Matt', NULL, NULL);
  `);
  for (let i = 0; i < 2; i += 1) {
    await ensureFantasySchema(db);
    await ensureFantasySeasonSchema(db);
  }
  await exec(db, `
    INSERT INTO fantasy_league_admins (league_id, user_id, added_by) VALUES ('CCL-2027', 11, 'test');
    INSERT INTO fantasy_prices (league_id, slot_id, stage, price, effective_from) VALUES
      ${n.map((i) => `('CCL-2027', 's${i}', 'Main', ${12.5 - i / 2}, '2026-12-27T00:00:00.000Z')`).join(", ")};
  `);
  return db;
}

const match = (db, id, round, p1, p2, time = null, over = {}) => {
  const row = {
    id, tournament_id: LEAGUE_ID, source_type: "ccl", stage: "Main", group_name: "EARTH", round_name: `Round ${round}`, round_order: round,
    player_1_id: p1, player_2_id: p2, status: "Planned", time_utc: time, duel_format: "Bo3", ...over,
  };
  return all(db, `INSERT INTO duels (${Object.keys(row).join(", ")}) VALUES (${Object.keys(row).map(() => "?").join(", ")})`, Object.values(row));
};
const finish = (db, id, dw1, dw2) => all(db, "UPDATE duels SET status = 'Done', dw1 = ?, dw2 = ? WHERE id = ?", [dw1, dw2, id]);

// Handlers run in the order they are registered, like in Express, so passing on with next() is tested too.
function createApi(db, { now = OPEN } = {}) {
  const routes = new Map();
  const app = {};
  for (const method of ["get", "post", "put", "patch", "delete"]) {
    app[method] = (path, ...handlers) => routes.set(`${method.toUpperCase()} ${path}`, [...(routes.get(`${method.toUpperCase()} ${path}`) || []), ...handlers]);
  }
  const audit = [];
  const errors = [];
  const clock = { now };
  const options = {
    db, now: () => clock.now, logger: { error: (...args) => errors.push(args) },
    getAuditActor: (user) => ({ actor_user_id: user?.id ?? null }), logAuditEvent: (entry, done) => { audit.push(entry); done(); },
    resizeLogo: async (buffer) => buffer, priceHistory: HISTORY,
  };
  registerFantasySeasonRoutes(app, options);
  registerFantasyRoutes(app, options);
  const call = async (route, { user = null, leagueId = LEAGUE_ID, params = {}, body = {}, query = {} } = {}) => {
    const handlers = routes.get(route);
    assert.ok(handlers, `route ${route} is not registered`);
    const result = { status: 200, body: null, headers: {} };
    const req = { user, params: { leagueId, ...params }, body, query };
    const res = {
      status(code) { result.status = code; return this; }, json(value) { result.body = value; return this; },
      set(value) { result.headers = value; return this; }, send(value) { result.body = value; return this; },
    };
    const run = async (position) => { if (handlers[position]) await handlers[position](req, res, () => run(position + 1)); };
    await run(0);
    // next() is not awaited by the routes: let the last handler finish.
    for (let i = 0; i < 200 && result.body === null; i += 1) await new Promise((resolve) => setTimeout(resolve, 1));
    return result;
  };
  const as = (user) => {
    const post = (path) => (body) => call(`POST /fantasy/:leagueId/season/${path}`, { user, body });
    return {
      state: () => call("GET /public/fantasy/:leagueId/season", { user }),
      board: () => call("GET /public/fantasy/:leagueId/season/leaderboard", { user }),
      save: (ids, over = {}) => call("PUT /fantasy/:leagueId/season/team", { user, body: { team_name: "Meeples", slot_ids: ids, bga_nickname: "fan_bga", ...over } }),
      commit: (ids) => post("team/commit")({ team_name: "Late Meeples", slot_ids: ids, bga_nickname: "fan_bga" }),
      transfer: (out, entering, acknowledged = false) => post("transfer")({ out_slot_id: out, in_slot_id: entering, acknowledged }),
      wildcard: post("wildcard"),
      underdog: (duel, player, play = true) => post("underdog")({ duel_id: duel, player_id: player, play }),
      brand: (body) => call("PUT /fantasy/:leagueId/season/brand", { user, body }),
    };
  };
  return { call, as, audit, clock, errors };
}
const ok = (result, note = "") => {
  assert.equal(result.status, 200, `${note} ${JSON.stringify(result.body)}`);
  return result.body;
};
const refused = (result, status, message) => {
  assert.equal(result.status, status, JSON.stringify(result.body));
  assert.match(result.body.message, message);
};
const TEAM = ["s8", "s9", "s10", "s11", "s12"]; // 8.5 + 8 + 7.5 + 7 + 6.5 = 37.5
const roster = (body) => body.viewer.team.roster.map((row) => row.slot_id).sort();
const mine = (body) => body.viewer.team;

test("the league opens on 28 December at 12:00 UTC and starts with five empty places", async (t) => {
  const db = await createDatabase(t);
  const api = createApi(db, { now: BEFORE });
  const state = ok(await api.as(null).state());
  assert.equal(state.league.status, "upcoming");
  assert.equal(state.league.opens_at, "2026-12-28T12:00:00.000Z");
  assert.equal(state.league.reveal_at, "2027-01-10T14:00:00.000Z");
  assert.equal(state.rounds.length, 10);
  assert.equal(state.players.length, 12);
  assert.equal(state.viewer.team, null);
  refused(await api.as(USERS.fan).save(TEAM), 409, /has not started/);
  // An opening time an admin has set is left alone.
  await all(db, "UPDATE fantasy_leagues SET opens_at = '2026-12-28T00:00:00.000Z', updated_by = 'Matt' WHERE id = 'CCL-2027'");
  await ensureFantasySchema(db);
  assert.equal((await all(db, "SELECT opens_at FROM fantasy_leagues WHERE id = 'CCL-2027'"))[0].opens_at, "2026-12-28T00:00:00.000Z");
});

test("a team is saved and changed freely until the deadline, within the budget", async (t) => {
  const db = await createDatabase(t);
  const api = createApi(db);
  const fan = api.as(USERS.fan);
  let body = ok(await fan.save(TEAM.slice(0, 3)));
  assert.equal(mine(body).state, "draft");
  assert.equal(mine(body).bank, 26);
  refused(await fan.save(["s1", "s2", "s3", "s4", "s5"]), 400, /over the budget/);
  body = ok(await fan.save(TEAM));
  assert.equal(mine(body).state, "complete");
  assert.equal(mine(body).bank, 12.5);
  assert.equal(body.teams_in_game, 1);
  assert.equal(body.players.find((player) => player.slot_id === "s8").picked_by, 1);
  // A price that changes later does not touch the players already in the team.
  await all(db, "INSERT INTO fantasy_prices (league_id, slot_id, stage, price, effective_from) VALUES ('CCL-2027', 's8', 'Main', 20, '2026-12-29T00:00:00.000Z')");
  api.clock.now = new Date("2026-12-30T00:00:00Z");
  assert.equal(mine(ok(await fan.save([...TEAM.slice(0, 4), "s7"]))).bank, 10);
  assert.equal((await all(db, "SELECT COUNT(*) AS n FROM fantasy_team_players"))[0].n, 5);
  assert.equal(api.audit.at(-1).event_type, "fantasy_team.saved");
  assert.deepEqual(api.errors, []);
});

test("in round 1 a player whose match has started can neither leave nor join", async (t) => {
  const db = await createDatabase(t);
  await match(db, "m1", 1, "p8", "p1", "2027-01-05T10:00:00Z");
  await match(db, "m2", 1, "p9", "p2", "2027-01-07T10:00:00Z");
  const api = createApi(db);
  const fan = api.as(USERS.fan);
  ok(await fan.save(TEAM));
  api.clock.now = WEEK1;
  refused(await fan.save(["s7", "s9", "s10", "s11", "s12"]), 409, /P8 is locked/);
  refused(await api.as(USERS.other).save(["s8", "s9"]), 409, /P8 is locked/);
  ok(await fan.save(["s8", "s7", "s10", "s11", "s12"]));
  await finish(db, "m1", 2, 1);
  assert.equal(mine(ok(await fan.state())).total, 3);
});

test("a player replaced in the draw list before the season frees the place and the credits", async (t) => {
  const db = await createDatabase(t);
  const api = createApi(db);
  const fan = api.as(USERS.fan);
  ok(await fan.save(TEAM));
  await all(db, "UPDATE tournament_players SET player_id = 'p13' WHERE id = 's8'");
  const body = ok(await fan.state());
  assert.equal(mine(body).state, "draft");
  assert.deepEqual(mine(body).withdrawn, ["p8"]);
  assert.equal(mine(body).bank, 21);
  assert.equal(mine(ok(await fan.save(TEAM))).state, "complete");
});

test("before the reveal only names and logos of teams are seen; the old page's routes are closed", async (t) => {
  const db = await createDatabase(t);
  await match(db, "m1", 1, "p8", "p1", "2027-01-05T10:00:00Z");
  const api = createApi(db);
  ok(await api.as(USERS.fan).save(TEAM));
  ok(await api.as(USERS.player).save(["s1", "s9", "s10", "s11", "s12"], { team_name: "Second" }));
  // A draft is among the created teams, a deactivated team is not.
  ok(await api.as(USERS.other).save(["s8"], { team_name: "Draft" }));
  const early = ok(await api.call("GET /public/fantasy/:leagueId/season/leaderboard"));
  assert.deepEqual(early.created.map((row) => row.team_name), ["Meeples", "Second", "Draft"]);
  assert.equal(ok(await api.as(USERS.fan).state()).teams_in_game, 3);
  await finish(db, "m1", 2, 0);
  api.clock.now = LOCKED;
  const hidden = ok(await api.as(USERS.other).board());
  assert.equal(hidden.available, false);
  assert.deepEqual(hidden.teams, []);
  assert.deepEqual(hidden.created.map((row) => row.team_name), ["Meeples", "Second", "Draft"]);
  hidden.created.forEach((row) => assert.deepEqual(Object.keys(row).sort(), ["logo", "team_name"]));
  await all(db, "UPDATE fantasy_teams SET deactivated_at = '2027-01-09T01:00:00.000Z' WHERE team_name = 'Draft'");
  assert.deepEqual(ok(await api.as(USERS.other).board()).created.map((row) => row.team_name), ["Meeples", "Second"]);
  assert.equal(mine(ok(await api.as(USERS.fan).state())).state, "locked");
  refused(await api.call("GET /public/fantasy/:leagueId/season/teams/:teamId", { params: { teamId: "1" } }), 404, /not found/);
  assert.equal(ok(await api.call("GET /public/fantasy/:leagueId/leaderboard")).available, false);
  refused(await api.call("GET /public/fantasy/:leagueId/teams/:teamId", { params: { teamId: "1" } }), 404, /not found/);
  refused(await api.call("PUT /fantasy/:leagueId/team", { user: USERS.fan }), 409, /new page/);
  refused(await api.as(USERS.fan).save(TEAM), 409, /with a transfer/);

  api.clock.now = REVEALED;
  const board = ok(await api.as(USERS.fan).board());
  assert.deepEqual(board.teams.map((row) => [row.place, row.owner, row.points]), [[1, "fan_bga", 4], [2, "P1", 0]]);
  assert.equal(JSON.stringify(board).includes("example.com"), false);
  const team = ok(await api.call("GET /public/fantasy/:leagueId/season/teams/:teamId", { params: { teamId: "1" } })).team;
  assert.equal(team.total, 4);
});

test("the qualifiers league still goes to its own routes", async (t) => {
  const db = await createDatabase(t);
  const api = createApi(db);
  const state = ok(await api.call("GET /public/fantasy/:leagueId", { leagueId: "CCL-2027-Q" }));
  assert.equal(state.league.id, "CCL-2027-Q");
  assert.equal(ok(await api.call("GET /public/fantasy/:leagueId/leaderboard", { leagueId: "CCL-2027-Q" })).available, true);
  assert.equal((await api.call("GET /public/fantasy/:leagueId/season", { leagueId: "CCL-2027-Q" })).body, null);
});

test("a transfer in the window: today's prices, one a window, points stay with the team", async (t) => {
  const db = await createDatabase(t);
  await match(db, "r1", 1, "p8", "p1", "2027-01-05T10:00:00Z");
  await match(db, "r2a", 2, "p8", "p2", "2027-01-13T10:00:00Z");
  await match(db, "r2b", 2, "p7", "p3", "2027-01-14T10:00:00Z");
  const api = createApi(db);
  const fan = api.as(USERS.fan);
  ok(await fan.save(TEAM));
  await finish(db, "r1", 2, 0);
  await all(db, "INSERT INTO fantasy_prices (league_id, slot_id, stage, price, effective_from) VALUES ('CCL-2027', 's8', 'Main', 10, '2027-01-11T01:00:00.000Z')");
  api.clock.now = LOCKED;
  refused(await fan.transfer("s8", "s7"), 409, /window is closed/);
  api.clock.now = WINDOW2;
  refused(await fan.transfer("s8", "s9"), 400, /already in your team/);
  let body = ok(await fan.transfer("s8", "s7"));
  // 12.5 left + 10 for the leaver − 9.
  assert.equal(mine(body).bank, 13.5);
  assert.deepEqual(roster(body), ["s10", "s11", "s12", "s7", "s9"]);
  assert.equal(mine(body).total, 4);
  refused(await fan.transfer("s9", "s6"), 409, /already used the transfer/);
  await finish(db, "r2a", 2, 0);
  await finish(db, "r2b", 2, 1);
  api.clock.now = new Date("2027-01-15T00:00:00Z");
  body = ok(await fan.state());
  assert.equal(mine(body).total, 4 + 3);
  assert.equal(mine(body).moves.length, 1);
  api.clock.now = WINDOW3;
  ok(await fan.transfer("s7", "s8"));
  assert.equal(mine(ok(await fan.state())).total, 7);
});

test("a transfer of a player who has already scored needs a confirmation and starts next round", async (t) => {
  const db = await createDatabase(t);
  await match(db, "r2a", 2, "p8", "p2", "2027-01-11T10:00:00Z");
  await match(db, "r2b", 2, "p7", "p3", "2027-01-14T10:00:00Z");
  const api = createApi(db);
  const fan = api.as(USERS.fan);
  ok(await fan.save(TEAM));
  await finish(db, "r2a", 2, 0);
  api.clock.now = WINDOW2;
  refused(await fan.transfer("s8", "s7"), 409, /confirm again/);
  ok(await fan.transfer("s8", "s7", true));
  await finish(db, "r2b", 2, 0);
  assert.equal(mine(ok(await fan.state())).total, 4);
});

test("Underdog cards: current Elo, three of them, back until the start, back after a forfeit", async (t) => {
  const db = await createDatabase(t);
  await match(db, "u1", 1, "p8", "p12", "2027-01-05T10:00:00Z");
  await match(db, "u2", 1, "p9", "p1", "2027-01-05T10:00:00Z");
  await match(db, "u3", 2, "p8", "p13", "2027-01-13T10:00:00Z");
  const api = createApi(db);
  const fan = api.as(USERS.fan);
  refused(await fan.underdog("u1", "p8"), 409, /Save a full team/);
  ok(await fan.save(["s8", "s9", "s10", "s11", "s7"]));
  refused(await fan.underdog("u2", "p9"), 409, /at least 30/);
  let body = ok(await fan.underdog("u1", "p8")); // 1720 − 1640 = 80
  assert.deepEqual(mine(body).cards, [{ duel_id: "u1", player_id: "p8", multiplier: 1.5 }]);
  assert.equal(mine(body).cards_left, 2);
  body = ok(await fan.underdog("u1", "p8", false));
  assert.equal(mine(body).cards_left, 3);
  // Elo has changed meanwhile: the card takes the value of the moment it is played, and keeps it.
  await all(db, "UPDATE profiles SET gg_elo = 1890 WHERE id = 'p12'");
  ok(await fan.underdog("u1", "p8"));
  await all(db, "UPDATE profiles SET gg_elo = 1500 WHERE id = 'p12'");
  api.clock.now = WEEK1;
  refused(await fan.underdog("u1", "p8", false), 409, /already started/);
  await finish(db, "u1", 2, 1);
  body = ok(await fan.state());
  assert.equal(mine(body).cards[0].multiplier, 3);
  assert.equal(mine(body).total, 9);
  await all(db, "UPDATE duels SET result_type = 'forfeit' WHERE id = 'u1'");
  body = ok(await fan.state());
  assert.equal(mine(body).cards_left, 3);
  assert.equal(mine(body).total, 3);
});

test("a card on a match of a player who is transferred out comes back", async (t) => {
  const db = await createDatabase(t);
  await match(db, "u3", 2, "p8", "p12", "2027-01-13T10:00:00Z");
  const api = createApi(db);
  const fan = api.as(USERS.fan);
  ok(await fan.save(["s8", "s9", "s10", "s11", "s7"]));
  ok(await fan.underdog("u3", "p8"));
  api.clock.now = WINDOW2;
  const body = ok(await fan.transfer("s8", "s6"));
  assert.equal(mine(body).cards_left, 3);
  assert.equal((await all(db, "SELECT returned_at FROM fantasy_cards"))[0].returned_at, WINDOW2.toISOString());
});

test("the Wildcard rebuilds the team once; no place scores twice in the round", async (t) => {
  const db = await createDatabase(t);
  await match(db, "a", 2, "p8", "p1", "2027-01-11T10:00:00Z");
  await match(db, "b", 2, "p7", "p2", "2027-01-13T10:00:00Z");
  await match(db, "c", 2, "p6", "p3", "2027-01-13T10:00:00Z");
  const api = createApi(db);
  const fan = api.as(USERS.fan);
  ok(await fan.save(TEAM));
  await finish(db, "a", 2, 0);
  api.clock.now = WINDOW2;
  const next = ["s7", "s6", "s10", "s11", "s12"];
  refused(await fan.wildcard({ slot_ids: next.slice(1) }), 400, /Choose 5/);
  refused(await fan.wildcard({ slot_ids: next }), 409, /Choose 1 player/);
  const body = ok(await fan.wildcard({ slot_ids: next, hold_slot_ids: ["s7"] }));
  assert.equal(mine(body).wildcard_used, true);
  assert.equal(mine(body).bank, 12.5 + 8.5 + 8 - 9 - 9.5);
  await finish(db, "b", 2, 0);
  await finish(db, "c", 2, 1);
  api.clock.now = WINDOW3;
  const later = ok(await fan.state());
  // p8 4 (kept), p7 waits, p6 3.
  assert.equal(mine(later).total, 7);
  refused(await fan.wildcard({ slot_ids: TEAM }), 409, /already used/);
  ok(await fan.transfer("s7", "s8"));
});

test("a match whose time and result are entered later counts for those who had the player", async (t) => {
  const db = await createDatabase(t);
  await match(db, "r1", 1, "p8", "p1");
  const api = createApi(db);
  const fan = api.as(USERS.fan);
  ok(await fan.save(TEAM));
  api.clock.now = WINDOW2;
  ok(await fan.transfer("s8", "s7"));
  await all(db, "UPDATE duels SET time_utc = '2027-01-08T10:00:00Z' WHERE id = 'r1'");
  await finish(db, "r1", 2, 0);
  assert.equal(mine(ok(await fan.state())).total, 4);
});

test("late entry: a draft, then Commit; only matches still to play count", async (t) => {
  const db = await createDatabase(t);
  await match(db, "r1", 1, "p8", "p1", "2027-01-05T10:00:00Z");
  await match(db, "r2", 2, "p8", "p2", "2027-01-13T10:00:00Z");
  await finish(db, "r1", 2, 0);
  const api = createApi(db, { now: LOCKED });
  const fan = api.as(USERS.fan);
  assert.equal(mine(ok(await fan.save(TEAM))).state, "draft");
  refused(await fan.commit(TEAM.slice(1)), 400, /Pick 5/);
  let body = ok(await fan.commit(TEAM));
  assert.equal(mine(body).state, "committed");
  assert.equal(mine(body).cards_left, 3);
  assert.equal(mine(body).total, 0);
  await finish(db, "r2", 2, 0);
  api.clock.now = WINDOW3;
  body = ok(await fan.state());
  assert.equal(mine(body).total, 4);
  api.clock.now = new Date("2027-03-20T00:00:00Z");
  refused(await api.as(USERS.other).commit(TEAM), 409, /over/);
});

test("name and logo", async (t) => {
  const db = await createDatabase(t);
  const api = createApi(db);
  const fan = api.as(USERS.fan);
  refused(await fan.brand({ team_name: "X" }), 404, /Save your team/);
  ok(await fan.save(TEAM));
  let body = ok(await fan.brand({ team_name: "New name", logo: { kind: "set", index: 4 } }));
  assert.deepEqual([mine(body).team_name, mine(body).logo], ["New name", { kind: "set", index: 4 }]);
  body = ok(await fan.brand({ team_name: "New name", logo: { kind: "google" } }));
  assert.equal(mine(body).logo.url, "https://pic.example/1.png");
  refused(await fan.brand({ team_name: "N", logo: { kind: "upload", image: "data:image/svg+xml;base64,AAAA" } }), 400, /JPG, PNG or WebP/);
  body = ok(await fan.brand({ team_name: "N", logo: { kind: "upload", image: "data:image/png;base64,iVBORw0KGgo=" } }));
  assert.match(mine(body).logo.url, /^\/public\/fantasy\/logos\/1\.webp\?v=\d+$/);
  assert.equal((await api.call("GET /public/fantasy/logos/:file", { params: { file: "1.webp" } })).headers["Content-Type"], "image/webp");
  // One picture a team: a new one replaces it; with another kind of logo it stays, and the team can come back to it.
  const upload = { kind: "upload", image: "data:image/png;base64,iVBORw0KGgo=" };
  const pictures = async () => (await all(db, "SELECT team_id FROM fantasy_logos")).length;
  api.clock.now = new Date(api.clock.now.getTime() + 1000);
  const { url } = mine(ok(await fan.brand({ team_name: "N", logo: upload }))).logo;
  assert.notEqual(url, mine(body).logo.url);
  assert.equal(await pictures(), 1);
  ok(await fan.brand({ team_name: "Only the name" }));
  assert.equal(await pictures(), 1);
  for (const logo of [{ kind: "google" }, { kind: "set", index: 4 }]) {
    body = ok(await fan.brand({ team_name: "N", logo }));
    assert.notEqual(mine(body).logo.url, url);
    assert.equal(mine(body).uploaded_picture, url);
    body = ok(await fan.brand({ team_name: "N", logo: { kind: "upload" } }));
    assert.equal(mine(body).logo.url, url);
    assert.equal(await pictures(), 1);
  }
  refused(await api.call("POST /fantasy/:leagueId/teams/:teamId/logo-reset", { user: USERS.fan, params: { teamId: "1" } }), 403, /Forbidden/);
  ok(await api.call("POST /fantasy/:leagueId/teams/:teamId/logo-reset", { user: USERS.leagueAdmin, params: { teamId: "1" } }));
  assert.equal(mine(ok(await fan.state())).logo.kind, "set");
  assert.equal(await pictures(), 0);
  assert.equal(mine(ok(await fan.state())).uploaded_picture, null);
  refused(await fan.brand({ team_name: "N", logo: { kind: "upload" } }), 400, /Choose a picture/);
});

test("prices from a CSV: a preview first, then the import, now or from a window", async (t) => {
  const db = await createDatabase(t);
  const api = createApi(db);
  const send = (body, user = USERS.leagueAdmin) => api.call("POST /fantasy/:leagueId/prices", { user, body });
  refused(await send({ csv: "player,price\nP1,10" }, USERS.fan), 403, /Forbidden/);
  refused(await send({ csv: "name,cost\nP1,10" }), 400, /needs the columns/);
  let plan = ok(await send({ csv: "\uFEFFplayer;price\r\np1;17,5\r\nP2;11.5\r\nNobody;5\r\nP3;5.3\r\n" }));
  assert.equal(plan.applied, false);
  assert.deepEqual(plan.changes.map((row) => [row.slot_id, row.old_price, row.price]), [["s1", 12, 17.5]]);
  assert.equal(plan.unchanged, 1);
  assert.equal(plan.issues.length, 2);
  refused(await send({ csv: "player,price\nNobody,5", apply: true }), 400, /no player "Nobody"/);
  ok(await send({ csv: "player_id,player,elo,price\np1,x,1500,17.5", apply: true }));
  ok(await send({ csv: "player,price\nP1,18", from: 2, apply: true }));
  const price = async () => ok(await api.as(null).state()).players.find((player) => player.slot_id === "s1");
  assert.equal((await price()).price, 17.5);
  // Moving the window moves the prices planned for it.
  const patch = (number, body) => api.call("PATCH /fantasy/:leagueId/rounds/:number", { user: USERS.leagueAdmin, params: { number }, body });
  refused(await patch(2, { transfer_opens_at: "2027-01-10T00:00:00Z" }), 400, /inside the round/);
  ok(await patch(2, { transfer_opens_at: "2027-01-11T10:00:00Z" }));
  api.clock.now = new Date("2027-01-11T09:00:00Z");
  assert.equal((await price()).price, 17.5);
  api.clock.now = new Date("2027-01-11T10:00:00Z");
  assert.deepEqual([(await price()).price, (await price()).price_change], [18, 0.5]);
  assert.equal(ok(await api.call("GET /fantasy/:leagueId/prices", { user: USERS.leagueAdmin })).players.length, 12);
});

test("starting prices in one step, until the teams lock", async (t) => {
  const db = await createDatabase(t);
  await exec(db, "DELETE FROM fantasy_prices; UPDATE tournament_players SET entry_stage = 'Q1', league_status = 'qualified' WHERE id = 's6'; UPDATE profiles SET bga_peak_elo_2026 = 900 WHERE id = 'p7';");
  // An Elo duel of the autumn counts, a friendly one does not.
  await match(db, "elo", 1, "p12", "x", "2026-10-01T10:00:00Z", { source_type: "duel", status: "Done", ranking: 1, player1_elo_after: 1720, player2_elo_after: 1400 });
  await match(db, "friendly", 1, "p12", "x", "2026-10-02T10:00:00Z", { source_type: "duel", status: "Done", ranking: 0, player1_elo_after: 1000, player2_elo_after: 1400 });
  const api = createApi(db, { now: BEFORE });
  const send = (body) => api.call("POST /fantasy/:leagueId/prices", { user: USERS.leagueAdmin, body });
  const plan = ok(await send({ start: true }));
  assert.equal(plan.applied, false);
  assert.equal(plan.changes.length, 11);
  assert.deepEqual(plan.missing, ["P1"]);
  const elo = Object.fromEntries(plan.changes.map((row) => [row.slot_id, row.fantasy_elo]));
  // p5: 1580 now, 1560 on average. p6: +15 for Q1. p7: +100 at most for the BGA Elo. p12: +0.5 and +1.3 for one duel.
  assert.deepEqual([elo.s5, elo.s6, elo.s7, elo.s12], [1570, 1605, 1710, 1714]);
  ok(await send({ start: true, apply: true }));
  const price = async (id) => ok(await api.as(null).state()).players.find((player) => player.slot_id === id).price;
  assert.deepEqual([await price("s6"), await price("s12"), await price("s1")], [9, 14.5, null]);
  assert.equal(ok(await send({ start: true })).changes.length, 0);
  refused(await send({ start: true, from: 2 }), 400, /only start now/);
  api.clock.now = LOCKED;
  refused(await send({ start: true }), 409, /teams are locked/);
});

test("logos: a new team has one of ours, no two teams have the same", async (t) => {
  const db = await createDatabase(t);
  const api = createApi(db);
  const logos = async (user) => ok(await api.call("GET /fantasy/:leagueId/season/logos", { user })).logos;
  const offer = await logos(USERS.fan);
  assert.equal(new Set(offer).size, 12);
  assert.ok(offer.every((index) => index >= 0 && index < 100));
  let body = ok(await api.as(USERS.fan).save(TEAM, { logo: { kind: "set", index: 42 } }));
  assert.deepEqual(mine(body).logo, { kind: "set", index: 42 });
  assert.equal((await logos(USERS.fan))[0], 42);
  // Taken: neither a new team nor another one can have it.
  const taken = await api.as(USERS.other).save(TEAM, { logo: { kind: "set", index: 42 } });
  refused(taken, 409, /just taken this logo/);
  assert.equal(taken.body.logo_taken, true);
  refused(await api.as(USERS.other).save(TEAM, { logo: { kind: "set", index: 100 } }), 400, /Unknown logo/);
  // Without a choice (the page of before) a free one.
  body = ok(await api.as(USERS.other).save(TEAM));
  assert.equal(mine(body).logo.kind, "set");
  assert.notEqual(mine(body).logo.index, 42);
  refused(await api.as(USERS.other).brand({ team_name: "B", logo: { kind: "set", index: 42 } }), 409, /just taken/);
  // A Google photo gives the place back.
  ok(await api.as(USERS.fan).brand({ team_name: "A", logo: { kind: "google" } }));
  body = ok(await api.as(USERS.other).brand({ team_name: "B", logo: { kind: "set", index: 42 } }));
  assert.equal(mine(body).logo.index, 42);
  // Teams from before the rule: the first one keeps the logo, the second gets another.
  await exec(db, "DROP INDEX idx_fantasy_teams_logo; UPDATE fantasy_teams SET logo_kind = 'set', logo_index = 7;");
  await ensureFantasySeasonSchema(db);
  const rows = await all(db, "SELECT logo_index FROM fantasy_teams ORDER BY id");
  assert.equal(rows[0].logo_index, 7);
  assert.ok(rows[1].logo_index !== 7 && rows[1].logo_index !== null);
  // All 100 are taken: nothing to offer, a new team shows its letter.
  await exec(db, `DELETE FROM fantasy_teams; ${Array.from({ length: 100 }, (_, i) => `INSERT INTO fantasy_teams (league_id, user_id, team_name, entry_type, logo_kind, logo_index) VALUES ('CCL-2027', ${-1 - i}, 'T', 'main', 'set', ${i});`).join(" ")}`);
  assert.deepEqual(await logos(USERS.fan), []);
  assert.deepEqual(mine(ok(await api.as(USERS.fan).save(TEAM))).logo, { kind: "letter", letter: "M" });
});

test("league admins see the teams and can leave a round of a player out", async (t) => {
  const db = await createDatabase(t);
  await match(db, "r1", 1, "p8", "p1", "2027-01-05T10:00:00Z");
  await match(db, "lost", 9, "p8", "p1", null, { round_name: "Extra", round_order: 9 });
  const api = createApi(db);
  ok(await api.as(USERS.fan).save(TEAM));
  await finish(db, "r1", 2, 0);
  api.clock.now = LOCKED;
  const adminView = async () => ok(await api.call("GET /fantasy/:leagueId/teams", { user: USERS.leagueAdmin }));
  const teams = async () => (await adminView()).teams;
  // The players of a team, its cost and bank come only after the reveal.
  assert.equal((await adminView()).revealed, false);
  let [team] = await teams();
  assert.equal(team.points, 4);
  assert.deepEqual([team.players, team.cost, team.bank], [[], null, null]);
  api.clock.now = WINDOW2;
  assert.equal((await adminView()).revealed, true);
  [team] = await teams();
  assert.equal(team.players.length, TEAM.length);
  assert.ok(team.cost > 0);
  const { stint_id: stintId } = team.players.find((player) => player.slot_id === "s8");
  api.clock.now = LOCKED;
  ok(await api.call("POST /fantasy/:leagueId/teams/:teamId/skip", { user: USERS.leagueAdmin, params: { teamId: team.team_id }, body: { stint_id: stintId, round: 1, reason: "test" } }));
  [team] = await teams();
  assert.equal(team.points, 0);
  const rounds = ok(await api.call("GET /fantasy/:leagueId/rounds", { user: USERS.leagueAdmin }));
  assert.deepEqual(rounds.unmatched.map((row) => row.id), ["lost"]);
  assert.equal(rounds.rounds[0].matches, 1);
  // A deactivated team is out of the game and cannot be changed.
  ok(await api.call("POST /fantasy/:leagueId/teams/:teamId/deactivate", { user: USERS.leagueAdmin, params: { teamId: team.team_id }, body: { reason: "Second team" } }));
  api.clock.now = WINDOW2;
  refused(await api.as(USERS.fan).transfer("s8", "s7"), 409, /deactivated/);
  assert.equal(ok(await api.as(null).board()).teams.length, 0);
});

test("the test league: admins only, its own clock and matches, a whole season", async (t) => {
  const db = await createDatabase(t);
  // Enough players for playoffs.
  for (let i = 14; i <= 60; i += 1) {
    await all(db, "INSERT INTO profiles (id, bga_nickname, gg_elo) VALUES (?, ?, ?)", [`p${i}`, `P${i}`, 1450 + i * 4]);
    await all(db, "INSERT INTO tournament_players (id, tournament_id, player_id, association_id, entry_stage) VALUES (?, 'CCL-2027', ?, 'POL', 'Main')", [`s${i}`, `p${i}`]);
  }
  const api = createApi(db);
  const create = (user) => api.call("POST /fantasy/:leagueId/test-league", { user });
  refused(await create(USERS.leagueAdmin), 403, /site admins/);
  assert.equal(ok(await create(USERS.admin)).league_id, "CCL-2027-TEST");
  const id = "CCL-2027-TEST";
  const state = (user) => api.call("GET /public/fantasy/:leagueId/season", { user, leagueId: id });
  refused(await state(USERS.fan), 404, /not found/);
  refused(await api.call("GET /public/fantasy/:leagueId", { leagueId: id }), 404, /not found/);
  assert.equal(ok(await api.as(USERS.admin).state()).viewer.test_league, id);
  assert.equal(ok(await api.as(USERS.fan).state()).viewer.test_league, null);
  let body = ok(await state(USERS.admin));
  assert.equal(body.league.status, "open");
  assert.equal(body.matches.length, 0);
  assert.equal(body.teams_in_game, 10);
  const move = (value) => api.call("POST /fantasy/:leagueId/test-clock", { user: USERS.admin, leagueId: id, body: { at: value } });
  // The prices of the real league; a player without one there has the price by the formula.
  const priceIn = (slot) => body.players.find((player) => player.slot_id === slot).price;
  assert.deepEqual([priceIn("s1"), priceIn("s5"), priceIn("s12"), priceIn("s14")], [12, 10, 6.5, 6]);
  assert.equal(new Set((await all(db, "SELECT logo_index FROM fantasy_teams WHERE league_id = 'CCL-2027-TEST'")).map((row) => row.logo_index)).size, 10);
  body = ok(await move("2027-01-20T12:00:00Z"));
  assert.ok(!JSON.stringify(body).match(/EARTH|SPACE/));
  assert.equal(body.round, 3);
  assert.ok(body.matches.some((row) => row.state === "done"));
  const board = async () => ok(await api.call("GET /public/fantasy/:leagueId/season/leaderboard", { user: USERS.admin, leagueId: id }));
  assert.equal((await board()).teams.length, 10);
  body = ok(await move("2027-03-20T12:00:00Z"));
  assert.equal(body.league.over, true);
  assert.equal(body.matches.filter((row) => row.stage === "Playoffs").length, 8 + 8 + 4 + 2 + 2);
  assert.ok(body.matches.every((row) => row.state === "done"));
  assert.ok((await board()).teams[0].points > 0);
  // Nothing of it reaches the site: no duels, and the real league is as it was.
  assert.equal((await all(db, "SELECT COUNT(*) AS n FROM duels"))[0].n, 0);
  assert.equal(ok(await api.as(null).state()).teams_in_game, 0);
  ok(await create(USERS.admin));
  assert.equal(ok(await state(USERS.admin)).teams_in_game, 10);

  // A restart takes over what was changed in the real league: name, budget, dates, rounds and prices.
  await exec(db, `
    UPDATE fantasy_leagues SET name = 'Fantasy X', budget = 55, opens_at = '2026-12-29T17:00:00.000Z', main_deadline = '2027-01-09T06:00:00.000Z',
      late_deadline = '2027-02-01T00:00:00.000Z', reveal_at = '2027-01-10T18:00:00.000Z' WHERE id = 'CCL-2027';
    UPDATE fantasy_rounds SET transfer_opens_at = '2027-01-11T05:00:00.000Z', transfer_closes_at = '2027-01-12T09:00:00.000Z' WHERE league_id = 'CCL-2027' AND number = 2;
    INSERT INTO fantasy_prices (league_id, slot_id, stage, price, effective_from) VALUES
      ('CCL-2027', 's1', 'Main', 13, '2026-12-28T00:00:00.000Z'), ('CCL-2027', 's1', 'Main', 14, '2027-01-11T05:00:00.000Z');
  `);
  ok(await create(USERS.admin));
  const settings = "team_size, stages, budget, opens_at, main_deadline, late_deadline, reveal_at";
  const both = await all(db, `SELECT ${settings} FROM fantasy_leagues WHERE id IN ('CCL-2027', 'CCL-2027-TEST') ORDER BY id`);
  assert.deepEqual(both[1], both[0]);
  const roundsOf = (league) => all(db, "SELECT number, name, starts_at, ends_at, transfer_opens_at, transfer_closes_at FROM fantasy_rounds WHERE league_id = ? ORDER BY number", [league]);
  assert.deepEqual(await roundsOf(id), await roundsOf("CCL-2027"));
  body = ok(await state(USERS.admin));
  assert.deepEqual([body.league.name, body.league.status, priceIn("s1")], ["Fantasy X (test)", "open", 13]);
  body = ok(await move("2027-01-11T06:00:00Z"));
  assert.deepEqual([body.window, priceIn("s1"), priceIn("s2")], [2, 14, 11.5]);
});
