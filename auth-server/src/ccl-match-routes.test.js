import assert from "node:assert/strict";
import test from "node:test";
import sqlite3 from "sqlite3";

import { registerCclMatchRoutes } from "./ccl-match-routes.js";
import { ensureCclSchema } from "./ccl-schema.js";
import { ensureTournamentStructureSchema } from "./tournament-structure-schema.js";

function exec(db, sql) {
  return new Promise((resolve, reject) => {
    db.exec(sql, (error) => (error ? reject(error) : resolve()));
  });
}

function get(db, sql, params = []) {
  return new Promise((resolve, reject) => {
    db.get(sql, params, (error, row) => (error ? reject(error) : resolve(row || null)));
  });
}

function close(db) {
  return new Promise((resolve) => db.close(resolve));
}

const NOW = "2026-11-11T12:00:00.000Z";
const USERS = {
  admin: { id: 1, admin: 1, email: "admin@example.com" },
  tournamentAdmin: { id: 2, admin: 0, email: "ta@example.com" },
  olena: { id: 3, admin: 0, player_id: "olena" },
  taras: { id: 4, admin: 0, player_id: "taras" },
  juan: { id: 5, admin: 0, player_id: "juan" },
  stranger: { id: 6, admin: 0, player_id: "max" },
};

async function createDatabase(t) {
  const db = new sqlite3.Database(":memory:");
  t.after(() => close(db));
  await exec(db, `
    PRAGMA foreign_keys = ON;
    CREATE TABLE tournaments (
      id TEXT PRIMARY KEY COLLATE NOCASE,
      name TEXT NOT NULL,
      short_title TEXT,
      type TEXT,
      category TEXT,
      ranking INTEGER,
      is_test INTEGER
    );
    CREATE TABLE associations (
      association_row_id INTEGER PRIMARY KEY AUTOINCREMENT,
      code TEXT UNIQUE COLLATE NOCASE,
      name TEXT NOT NULL,
      flag TEXT
    );
    CREATE TABLE profiles (
      id TEXT PRIMARY KEY,
      bga_nickname TEXT,
      name TEXT,
      avatar TEXT,
      association TEXT,
      gg_elo REAL,
      gg_rating_position INTEGER,
      deleted_at TEXT
    );
    CREATE TABLE teams (id TEXT PRIMARY KEY, name TEXT, timezone TEXT);
    CREATE TABLE tournament_teams (
      id TEXT PRIMARY KEY,
      tournament_id TEXT NOT NULL,
      team_id TEXT NOT NULL,
      UNIQUE (tournament_id, team_id)
    );
    CREATE TABLE tournament_access_users (
      tournament_entity_type TEXT,
      tournament_id TEXT,
      user_id INTEGER,
      role TEXT
    );
    CREATE TABLE duel_formats (format TEXT PRIMARY KEY);
    CREATE TABLE duels (
      id TEXT PRIMARY KEY,
      tournament_id TEXT,
      match_id TEXT,
      duel_number INTEGER,
      duel_format TEXT,
      time_utc TEXT,
      player_1_id TEXT,
      player_2_id TEXT,
      dw1 INTEGER,
      dw2 INTEGER,
      gg_rating_full REAL,
      gg_rating INTEGER,
      ranking INTEGER NOT NULL DEFAULT 1,
      status TEXT,
      source_type TEXT,
      is_test INTEGER NOT NULL DEFAULT 0,
      stage TEXT,
      group_name TEXT,
      round_name TEXT,
      round_order INTEGER,
      deadline_utc TEXT,
      proposed_time_utc TEXT,
      proposed_time_by_player_id TEXT,
      proposed_time_status TEXT,
      group_id TEXT,
      badge_name TEXT,
      badge_color TEXT,
      main_event INTEGER NOT NULL DEFAULT 0,
      result_type TEXT,
      forfeit_player_id TEXT,
      results_last_error TEXT,
      results_checked_at TEXT,
      created_by TEXT,
      updated_by TEXT,
      deleted_by TEXT,
      deleted_at TEXT,
      created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
      updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
    );
    CREATE TABLE games (
      id TEXT PRIMARY KEY,
      duel_id TEXT NOT NULL,
      bga_table_id TEXT UNIQUE,
      game_number INTEGER NOT NULL,
      player_1_score INTEGER,
      player_2_score INTEGER,
      player_1_rank INTEGER,
      player_2_rank INTEGER,
      player_1_clock INTEGER NOT NULL DEFAULT 0,
      player_2_clock INTEGER NOT NULL DEFAULT 0,
      status TEXT,
      deleted_at TEXT,
      kept_on_reschedule INTEGER NOT NULL DEFAULT 0
    );
    INSERT INTO tournaments VALUES
      ('CCL-2027', 'Carcassonne Champions League 2027', 'CCL 2027', 'Individuals', 'CCL', 1, 0),
      ('ETCOC-2026', 'ETCOC 2026', NULL, 'Teams', 'ETCOC', 1, 0);
    INSERT INTO associations (code, name, flag) VALUES ('AR', 'Argentina', 'ar.png'), ('UA', 'Ukraine', 'ua.png');
    INSERT INTO profiles (id, bga_nickname, association, gg_elo) VALUES
      ('juan', 'Juan123', 'AR', 1810), ('olena', 'Olena', 'UA', 1755),
      ('taras', 'taras', 'UA', NULL), ('max', 'Max', 'DE', 1600);
    INSERT INTO tournament_access_users VALUES ('tournament', 'CCL-2027', 2, 'admin');
    INSERT INTO duel_formats VALUES ('Bo3'), ('Bo5');
    INSERT INTO teams VALUES ('UA', 'Ukraine', 'Europe/Kyiv'), ('AR', 'Argentina', 'America/Argentina/Buenos_Aires');
  `);
  await ensureCclSchema(db);
  await exec(db, `
    INSERT INTO tournament_players (id, tournament_id, team_id, player_id, association_id, entry_stage) VALUES
      ('s1', 'CCL-2027', NULL, 'juan', 'AR', 'Main'),
      ('s2', 'CCL-2027', NULL, 'olena', 'UA', 'Q1'),
      ('s3', 'CCL-2027', NULL, 'taras', 'UA', 'Q1');
  `);
  return db;
}

function createApi(db, { runDuelResultsUpdate = null } = {}) {
  const routes = new Map();
  const app = {};
  for (const method of ["get", "post", "patch", "delete"]) {
    app[method] = (routePath, ...handlers) => routes.set(`${method.toUpperCase()} ${routePath}`, handlers.at(-1));
  }
  const audit = [];
  registerCclMatchRoutes(app, {
    db,
    requireAuthenticated: () => {},
    getAuditActor: (user) => ({ actor_user_id: user?.id ?? null }),
    logAuditEvent: (entry, done) => {
      audit.push(entry);
      done();
    },
    logger: { error() {} },
    now: () => new Date(NOW),
    runDuelResultsUpdate,
  });
  const call = async (route, { user = null, params = {}, body = {} } = {}) => {
    const handler = routes.get(route);
    assert.ok(handler, `route ${route} is not registered`);
    const result = { status: 200, body: null };
    const res = {
      status(code) {
        result.status = code;
        return this;
      },
      json(value) {
        result.body = value;
        return this;
      },
    };
    await handler({ user, params, body, query: {} }, res);
    return result;
  };
  return { call, audit };
}

const Q1_MATCH = {
  stage: "Q1", group_name: "A", round_name: "Round 1", round_order: 1,
  player_1_id: "olena", player_2_id: "taras", duel_format: "bo3", deadline_utc: "2026-11-30T23:59:00Z",
};

async function createMatch(api, body = Q1_MATCH, user = USERS.tournamentAdmin) {
  const response = await api.call("POST /ccl/:tournamentId/matches", { user, params: { tournamentId: "ccl-2027" }, body });
  assert.equal(response.status, 201, JSON.stringify(response.body));
  return response.body.match;
}

const listMatches = (api, user) => api.call("GET /ccl/:tournamentId/matches", { user, params: { tournamentId: "CCL-2027" } });

test("tournament admins create matches between registered players", async (t) => {
  const db = await createDatabase(t);
  const api = createApi(db);

  const match = await createMatch(api);
  assert.equal(match.stage, "Q1");
  assert.equal(match.duel_format, "Bo3");
  assert.equal(match.status, "Planned");
  assert.equal(match.player_1.bga_nickname, "Olena");
  assert.equal(match.player_1.association_name, "Ukraine");
  assert.equal(match.player_1.timezone, "Europe/Kyiv");
  assert.equal(match.stage, "Q1");
  const duel = await get(db, "SELECT * FROM duels WHERE id = ?", [match.id]);
  assert.equal(duel.source_type, "ccl");
  assert.equal(duel.match_id, null);
  assert.equal(duel.tournament_id, "CCL-2027");
  assert.equal(api.audit.at(-1).event_type, "ccl.match.created");

  for (const [user, body, status] of [
    [USERS.olena, Q1_MATCH, 403],
    [USERS.admin, { ...Q1_MATCH, player_2_id: "juan" }, 400],
    [USERS.admin, { ...Q1_MATCH, duel_format: "Bo7" }, 400],
    [USERS.admin, { ...Q1_MATCH, stage: "Final" }, 400],
  ]) {
    const response = await api.call("POST /ccl/:tournamentId/matches", { user, params: { tournamentId: "CCL-2027" }, body });
    assert.equal(response.status, status, JSON.stringify(response.body));
  }
  const notCcl = await api.call("POST /ccl/:tournamentId/matches", {
    user: USERS.admin, params: { tournamentId: "ETCOC-2026" }, body: Q1_MATCH,
  });
  assert.equal(notCcl.status, 404);
});

test("players see only their own matches; admins see all with eligible players", async (t) => {
  const db = await createDatabase(t);
  const api = createApi(db);
  await createMatch(api);

  const admin = await listMatches(api, USERS.tournamentAdmin);
  assert.equal(admin.body.can_manage, true);
  assert.equal(admin.body.matches.length, 1);
  assert.deepEqual(admin.body.players.find((group) => group.stage === "Q1").players.map((player) => player.id), ["olena", "taras"]);
  assert.deepEqual(admin.body.duel_formats, ["Bo3", "Bo5"]);

  const olena = await listMatches(api, USERS.olena);
  assert.equal(olena.body.can_manage, false);
  assert.equal(olena.body.matches.length, 1);
  assert.equal(olena.body.matches[0].my_side, 1);
  assert.deepEqual(olena.body.players, []);

  assert.deepEqual(olena.body.my_registration, { stage: "Q1", start_date: null });

  const juan = await listMatches(api, USERS.juan);
  assert.equal(juan.status, 200);
  assert.equal(juan.body.matches.length, 0);
  assert.deepEqual(juan.body.my_registration, { stage: "Main", start_date: null });
  assert.equal(admin.body.my_registration, null);
  assert.equal((await listMatches(api, USERS.stranger)).status, 403);
});

test("a player without matches gets the stage they are registered for and its start date", async (t) => {
  const db = await createDatabase(t);
  await ensureTournamentStructureSchema(db);
  await exec(db, `
    INSERT INTO tournament_stages (id, tournament_id, stage_key, name, format, start_date) VALUES
      ('CCL-2027-Q1', 'CCL-2027', 'Q1', 'Q1', 'double_elimination', '2026-12-07'),
      ('CCL-2027-league', 'CCL-2027', 'league', 'League Stage', 'league', '2027-02-01');
    UPDATE tournament_players SET league_status = 'qualified' WHERE id = 's3';
  `);
  const api = createApi(db);

  assert.deepEqual((await listMatches(api, USERS.olena)).body.my_registration, { stage: "Q1", start_date: "2026-12-07" });
  assert.deepEqual((await listMatches(api, USERS.taras)).body.my_registration, { stage: "Main", start_date: "2027-02-01" });
  assert.deepEqual((await listMatches(api, USERS.juan)).body.my_registration, { stage: "Main", start_date: "2027-02-01" });
});

test("players agree on a time; the match gets it on acceptance", async (t) => {
  const db = await createDatabase(t);
  const api = createApi(db);
  const match = await createMatch(api);
  const propose = (user, time, snapshot = {}) => api.call("POST /ccl/matches/:id/time-proposal", {
    user, params: { id: match.id }, body: { proposed_time_utc: time, ...snapshot },
  });
  const accept = (user, snapshot = {}) => api.call("PATCH /ccl/matches/:id/time-proposal/accept", {
    user, params: { id: match.id }, body: snapshot,
  });

  assert.equal((await propose(USERS.juan, "2026-11-20T18:00:00Z")).status, 403);
  const first = await propose(USERS.olena, "2026-11-20T18:00:00Z");
  assert.equal(first.status, 200, JSON.stringify(first.body));
  assert.equal(first.body.match.proposed_time_status, "pending");
  assert.equal((await accept(USERS.olena)).status, 403);

  const stale = await accept(USERS.taras, {
    expected_proposed_time_utc: null, expected_proposed_time_by_player_id: null, expected_proposed_time_status: null,
  });
  assert.equal(stale.status, 409);

  // taras has no GG Elo yet: the match has no GG rating until both players are rated.
  assert.equal((await get(db, "SELECT gg_rating FROM duels WHERE id = ?", [match.id])).gg_rating, null);
  await exec(db, "UPDATE profiles SET gg_elo = 1700 WHERE id = 'taras'");

  const accepted = await accept(USERS.taras, {
    expected_proposed_time_utc: "2026-11-20T18:00:00.000Z",
    expected_proposed_time_by_player_id: "olena",
    expected_proposed_time_status: "pending",
  });
  assert.equal(accepted.status, 200, JSON.stringify(accepted.body));
  assert.equal(accepted.body.match.time_utc, "2026-11-20T18:00:00.000Z");
  assert.equal(accepted.body.match.proposed_time_status, "accepted");
  assert.equal((await get(db, "SELECT time_utc FROM duels WHERE id = ?", [match.id])).time_utc, "2026-11-20T18:00:00.000Z");
  // Acceptance sets the GG rating the same way a challenge duel gets it.
  const rated = await get(db, "SELECT gg_rating_full, gg_rating FROM duels WHERE id = ?", [match.id]);
  assert.ok(Number.isFinite(rated.gg_rating_full));
  assert.equal(rated.gg_rating, Math.round(rated.gg_rating_full));
  assert.equal(api.audit.at(-1).event_type, "duel.time_proposal.accepted");

  // The round deadline does not block scheduling.  assert.equal(api.audit.at(-1).event_type, "duel.time_proposal.accepted");

  // The round deadline does not block scheduling.
  const late = await propose(USERS.taras, "2026-12-05T18:00:00Z");
  assert.equal(late.status, 200, JSON.stringify(late.body));

  // The proposer deletes the change proposal: the agreed time stays.
  const remove = (user, snapshot) => api.call("DELETE /ccl/matches/:id/time-proposal", {
    user, params: { id: match.id }, body: snapshot,
  });
  const lateSnapshot = {
    expected_proposed_time_utc: "2026-12-05T18:00:00.000Z",
    expected_proposed_time_by_player_id: "taras",
    expected_proposed_time_status: "change_pending",
  };
  assert.equal((await remove(USERS.olena, lateSnapshot)).status, 403);
  const removed = await remove(USERS.taras, lateSnapshot);
  assert.equal(removed.status, 200, JSON.stringify(removed.body));
  assert.equal(removed.body.match.time_utc, "2026-11-20T18:00:00.000Z");
  assert.equal(removed.body.match.proposed_time_utc, null);
  assert.equal(removed.body.match.proposed_time_status, "accepted");
  assert.equal(api.audit.at(-1).event_type, "duel.time_proposal.deleted");
});

test("a global admin accepts a time proposal for the opponent; a tournament admin cannot", async (t) => {
  const db = await createDatabase(t);
  const api = createApi(db);
  const match = await createMatch(api);
  const accept = (user, body = {}) => api.call("PATCH /ccl/matches/:id/time-proposal/accept", {
    user, params: { id: match.id }, body,
  });
  const proposed = await api.call("POST /ccl/matches/:id/time-proposal", {
    user: USERS.olena, params: { id: match.id }, body: { proposed_time_utc: "2026-11-23T19:30:00Z" },
  });
  assert.equal(proposed.status, 200, JSON.stringify(proposed.body));

  assert.equal((await accept(USERS.tournamentAdmin, { as_admin: true })).status, 403);
  assert.equal((await accept(USERS.taras, { as_admin: true })).status, 403);
  // Without as_admin the global admin is not a player of the match.
  assert.equal((await accept(USERS.admin)).status, 403);
  const byAdmin = await accept(USERS.admin, {
    as_admin: true,
    expected_proposed_time_utc: "2026-11-23T19:30:00.000Z",
    expected_proposed_time_by_player_id: "olena",
    expected_proposed_time_status: "pending",
  });
  assert.equal(byAdmin.status, 200, JSON.stringify(byAdmin.body));
  assert.equal(byAdmin.body.match.time_utc, "2026-11-23T19:30:00.000Z");
  assert.equal(byAdmin.body.match.proposed_time_status, "accepted");
  assert.equal(api.audit.at(-1).event_type, "duel.time_proposal.accepted");
  assert.equal(api.audit.at(-1).metadata.accepted_by_admin, true);
  assert.equal((await accept(USERS.admin, { as_admin: true })).status, 409);

  assert.equal((await listMatches(api, USERS.admin)).body.can_accept_time_for_players, true);
  assert.equal((await listMatches(api, USERS.tournamentAdmin)).body.can_accept_time_for_players, false);
});

test("admins edit and delete matches; a direct time clears the proposal", async (t) => {
  const db = await createDatabase(t);
  const api = createApi(db);
  const match = await createMatch(api);
  await api.call("POST /ccl/matches/:id/time-proposal", {
    user: USERS.olena, params: { id: match.id }, body: { proposed_time_utc: "2026-11-20T18:00:00Z" },
  });

  const edited = await api.call("PATCH /ccl/matches/:id", {
    user: USERS.admin, params: { id: match.id }, body: { time_utc: "2026-11-25T19:00:00Z", group_name: "B" },
  });
  assert.equal(edited.status, 200, JSON.stringify(edited.body));
  assert.equal(edited.body.match.time_utc, "2026-11-25T19:00:00.000Z");
  assert.equal(edited.body.match.group_name, "B");
  assert.equal(edited.body.match.proposed_time_utc, null);
  assert.equal(edited.body.match.proposed_time_status, "accepted");

  const badPlayers = await api.call("PATCH /ccl/matches/:id", {
    user: USERS.admin, params: { id: match.id }, body: { stage: "Main" },
  });
  assert.equal(badPlayers.status, 400);
  const byPlayer = await api.call("PATCH /ccl/matches/:id", {
    user: USERS.olena, params: { id: match.id }, body: { group_name: "C" },
  });
  assert.equal(byPlayer.status, 403);

  const removed = await api.call("DELETE /ccl/matches/:id", { user: USERS.tournamentAdmin, params: { id: match.id } });
  assert.equal(removed.status, 200);
  assert.ok((await get(db, "SELECT deleted_at FROM duels WHERE id = ?", [match.id])).deleted_at);
  assert.equal((await listMatches(api, USERS.admin)).body.matches.length, 0);
});

// Bo3 at 1-1 whose time is over: the updater left it in Error.
async function createPartlyPlayedMatch(db, api) {
  const match = await createMatch(api, { ...Q1_MATCH, time_utc: "2026-11-10T18:00:00Z" });
  await exec(db, `
    UPDATE duels SET status = 'Error', dw1 = 1, dw2 = 1, results_checked_at = '2026-11-10 21:00:00' WHERE id = '${match.id}';
    INSERT INTO games (id, duel_id, bga_table_id, game_number, player_1_score, player_2_score, player_1_rank, player_2_rank, status) VALUES
      ('g1', '${match.id}', '900000001', 1, 100, 90, 1, 0, 'Finished'),
      ('g2', '${match.id}', '900000002', 2, 80, 95, 0, 1, 'Finished');
  `);
  return match;
}

const gameIds = (db, duelId) => new Promise((resolve, reject) => {
  db.all("SELECT id FROM games WHERE duel_id = ? ORDER BY game_number", [duelId], (error, rows) => (
    error ? reject(error) : resolve(rows.map((row) => row.id))
  ));
});

test("a new time for a partly played match keeps its games and score and makes it planned", async (t) => {
  const db = await createDatabase(t);
  const api = createApi(db);
  const match = await createPartlyPlayedMatch(db, api);
  const patch = (body) => api.call("PATCH /ccl/matches/:id", { user: USERS.admin, params: { id: match.id }, body });

  // Other fields and the same time change nothing about the result.
  assert.equal((await patch({ badge_name: "Final", time_utc: "2026-11-10T18:00:00Z" })).body.match.status, "Error");

  const moved = await patch({ time_utc: "2026-11-25T19:00:00Z" });
  assert.equal(moved.status, 200, JSON.stringify(moved.body));
  assert.deepEqual(
    [moved.body.match.status, moved.body.match.dw1, moved.body.match.dw2, moved.body.match.time_utc],
    ["Planned", 1, 1, "2026-11-25T19:00:00.000Z"]
  );
  assert.deepEqual(await gameIds(db, match.id), ["g1", "g2"]);
  assert.equal((await get(db, "SELECT SUM(kept_on_reschedule) AS kept FROM games")).kept, 2);
  assert.equal((await get(db, "SELECT results_checked_at FROM duels WHERE id = ?", [match.id])).results_checked_at, null);

  // The admin still sees and edits the games; the players of the match stay.
  const listed = (await listMatches(api, USERS.admin)).body.matches[0];
  assert.deepEqual([listed.games.length, listed.can_edit_result], [2, true]);
  assert.equal((await patch({ player_2_id: "juan" })).status, 409);
});

test("a match without games becomes planned with no score; a finished match keeps its result", async (t) => {
  const db = await createDatabase(t);
  const api = createApi(db);
  const match = await createMatch(api, { ...Q1_MATCH, time_utc: "2026-11-10T18:00:00Z" });
  const move = (time) => api.call("PATCH /ccl/matches/:id", { user: USERS.admin, params: { id: match.id }, body: { time_utc: time } });

  await exec(db, "UPDATE duels SET status = 'Error', dw1 = 0, dw2 = 0");
  const empty = (await move("2026-11-25T19:00:00Z")).body.match;
  assert.deepEqual([empty.status, empty.dw1, empty.dw2], ["Planned", null, null]);

  await exec(db, "UPDATE duels SET status = 'Done', dw1 = 2, dw2 = 0");
  const done = (await move("2026-11-26T19:00:00Z")).body.match;
  assert.deepEqual([done.status, done.dw1, done.dw2], ["Done", 2, 0]);
});

test("Get Results keeps the games of the earlier match time", async (t) => {
  const db = await createDatabase(t);
  let duringUpdate = null;
  const api = createApi(db, {
    runDuelResultsUpdate: async (duelId) => {
      duringUpdate = {
        ids: await gameIds(db, duelId),
        duel: await get(db, "SELECT status, dw1, dw2 FROM duels WHERE id = ?", [duelId]),
      };
    },
  });
  const match = await createPartlyPlayedMatch(db, api);
  await api.call("PATCH /ccl/matches/:id", { user: USERS.admin, params: { id: match.id }, body: { time_utc: "2026-11-11T09:00:00Z" } });
  await exec(db, `INSERT INTO games (id, duel_id, bga_table_id, game_number, player_1_rank, player_2_rank) VALUES ('g3', '${match.id}', '900000003', 3, 1, 0)`);

  const response = await api.call("POST /ccl/matches/:id/get-results", { user: USERS.admin, params: { id: match.id } });
  assert.equal(response.status, 200, JSON.stringify(response.body));
  assert.deepEqual(duringUpdate, { ids: ["g1", "g2"], duel: { status: "Planned", dw1: 1, dw2: 1 } });
});
