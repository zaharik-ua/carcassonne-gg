import assert from "node:assert/strict";
import test from "node:test";
import sqlite3 from "sqlite3";

import { loadFinishedStreamTargets, parseSearchTokens, registerStreamTargetRoutes } from "./stream-targets.js";

const NOW = new Date("2026-12-17T12:00:00.000Z");
const TODAY = "2026-12-17T00:00:00.000Z";

const exec = (db, sql) => new Promise((resolve, reject) => db.exec(sql, (error) => (error ? reject(error) : resolve())));

async function createDatabase(t) {
  const db = new sqlite3.Database(":memory:");
  t.after(() => new Promise((resolve) => db.close(resolve)));
  await exec(db, `
    CREATE TABLE tournaments (id TEXT, name TEXT, short_title TEXT, logo TEXT, is_test INTEGER);
    CREATE TABLE challenge_periods (id TEXT, name TEXT, short_name TEXT, logo TEXT);
    CREATE TABLE teams (id TEXT, name TEXT, flag TEXT, logo TEXT);
    CREATE TABLE associations (code TEXT, name TEXT, flag TEXT);
    CREATE TABLE profiles (id TEXT, bga_nickname TEXT, name TEXT, avatar TEXT, association TEXT);
    CREATE TABLE matches (id TEXT, tournament_id TEXT, time_utc TEXT, team_1 TEXT, team_2 TEXT, status TEXT,
      stage TEXT, round_name TEXT, dw1 INTEGER, dw2 INTEGER, is_test INTEGER, deleted_at TEXT);
    CREATE TABLE duels (id TEXT, tournament_id TEXT, challenge_period_id TEXT, match_id TEXT, source_type TEXT,
      time_utc TEXT, player_1_id TEXT, player_2_id TEXT, duel_format TEXT, status TEXT, stage TEXT, round_name TEXT,
      dw1 INTEGER, dw2 INTEGER, is_test INTEGER, deleted_at TEXT);
    CREATE TABLE streams (id INTEGER, entity_type TEXT, entity_id TEXT, streamer_id INTEGER, deleted_at TEXT);

    INSERT INTO tournaments VALUES
      ('WTCOC-2024', 'World Team Championship', 'WTCOC', 'wtcoc.png', 0),
      ('CCL-2026', 'Champions League', 'CCL', 'ccl.png', 0);
    INSERT INTO challenge_periods VALUES ('week-1', 'Challenge week 1', 'W1', 'w1.png');
    INSERT INTO teams VALUES ('UA', 'Ukraine', 'ua.png', NULL), ('PL', 'Poland', 'pl.png', NULL), ('DE', 'Germany', 'de.png', NULL);
    INSERT INTO associations VALUES ('FR', 'France', 'fr.png');
    INSERT INTO profiles VALUES ('1', 'under_score', 'Ann', 'a1', 'UA'), ('2', 'underXscore', 'Bob', 'a2', 'FR');
    INSERT INTO matches VALUES
      ('old', ' wtcoc-2024 ', '2024-05-01T18:00:00Z', 'ua', 'PL', 'Done', 'Stage 1', 'Round 3', 3, 2, 0, NULL),
      ('newer', 'WTCOC-2024', '2024-06-01T18:00:00Z', 'DE', 'UA', 'Done', NULL, 'Final', 4, 1, 0, NULL),
      ('undated', 'WTCOC-2024', '', 'DE', 'PL', 'Done', NULL, NULL, 1, 4, 0, NULL),
      ('undated-planned', 'WTCOC-2024', NULL, 'DE', 'PL', 'Planned', NULL, NULL, NULL, NULL, 0, NULL),
      ('today', 'WTCOC-2024', '2026-12-17T08:00:00Z', 'UA', 'PL', 'Done', NULL, NULL, 3, 2, 0, NULL),
      ('test', 'WTCOC-2024', '2024-05-01T18:00:00Z', 'UA', 'PL', 'Done', NULL, NULL, 3, 2, 1, NULL),
      ('deleted', 'WTCOC-2024', '2024-05-01T18:00:00Z', 'UA', 'PL', 'Done', NULL, NULL, 3, 2, 0, '2024-05-02');
    INSERT INTO duels VALUES
      ('ch', NULL, 'week-1', NULL, 'challenge', '2026-01-01T18:00:00Z', '1', '2', 'Bo3', 'Done', NULL, NULL, 2, 1, 0, NULL),
      ('ch-cancelled', NULL, 'week-1', NULL, 'challenge', '2026-01-01T18:00:00Z', '1', '2', 'Bo3', 'Cancelled', NULL, NULL, NULL, NULL, 0, NULL),
      ('ccl', 'CCL-2026', NULL, NULL, 'ccl', '2026-02-01T18:00:00Z', '1', '2', 'Bo5', 'Done', NULL, 'QF', 3, 0, 0, NULL),
      ('team-duel', 'WTCOC-2024', NULL, 'old', NULL, '2024-05-01T18:00:00Z', '1', '2', 'Bo3', 'Done', NULL, NULL, 2, 0, 0, NULL);
    INSERT INTO streams VALUES
      (1, 'match', 'old', 7, NULL), (2, 'match', 'old', 8, NULL), (3, 'match', 'old', 9, '2024-05-02'), (4, 'duel', 'old', 10, NULL);
  `);
  return (query = {}) => loadFinishedStreamTargets(db, { today_start: TODAY, ...query }, NOW);
}

const ids = (payload) => payload.targets.map((row) => row.id);

test("long finished matches are listed newest first, undated Done ones last", async (t) => {
  const load = await createDatabase(t);
  const payload = await load({ include_contests: "1" });
  assert.deepEqual(ids(payload), ["newer", "old", "undated"]);
  assert.deepEqual(payload.contests, [{ id: "WTCOC-2024", name: "World Team Championship", total: 3 }]);
  const old = payload.targets[1];
  assert.equal(old.entity_type, "match");
  assert.equal(old.contest_name, "WTCOC");
  assert.equal(old.tournament_logo, "wtcoc.png");
  assert.deepEqual(old.streamer_ids.sort(), [7, 8], "deleted streams and duel streams are ignored");
  assert.deepEqual(payload.targets[0].streamer_ids, []);
});

test("every search word has to match", async (t) => {
  const load = await createDatabase(t);
  assert.deepEqual(ids(await load({ q: "ukraine" })), ["newer", "old"]);
  assert.deepEqual(ids(await load({ q: "Poland vs Ukraine" })), ["old"]);
  assert.deepEqual(ids(await load({ q: "wtcoc final" })), ["newer"]);
  assert.deepEqual(ids(await load({ q: "undated" })), ["undated"]);
  assert.deepEqual(ids(await load({ q: "%" })), [], "wildcards are literal");
  assert.deepEqual(ids(await load({ contest_id: "other" })), []);
  assert.deepEqual(parseSearchTokens("  UA  -  PL "), ["UA", "PL"]);
});

test("challenge and CCL duels are separate types with player names", async (t) => {
  const load = await createDatabase(t);
  const challenge = await load({ type: "challenge", include_contests: "1" });
  assert.deepEqual(ids(challenge), ["ch"]);
  assert.equal(challenge.targets[0].entity_type, "duel");
  assert.equal(challenge.targets[0].player_1_name, "under_score");
  assert.equal(challenge.targets[0].player_1_association_flag, "ua.png");
  assert.equal(challenge.targets[0].player_2_association_flag, "fr.png");
  assert.equal(challenge.contests[0].id, "WEEK-1");
  assert.deepEqual(ids(await load({ type: "challenge", contest_id: "WEEK-1", q: "under_score bob" })), ["ch"]);
  assert.deepEqual(ids(await load({ type: "ccl", q: "ann league" })), ["ccl"]);
  assert.equal(await load({ type: "toString" }), null);
});

test("pages are clamped to the last one", async (t) => {
  const load = await createDatabase(t);
  const payload = await load({ page: "99" });
  assert.deepEqual(payload.pagination, { page: 1, page_size: 20, total: 3, total_pages: 1 });
});

test("the route is behind the global admin check", () => {
  const requireAdmin = () => {};
  const routes = [];
  registerStreamTargetRoutes({ get: (...args) => routes.push(args) }, { db: {}, requireAdmin });
  assert.equal(routes.length, 1);
  assert.equal(routes[0][0], "/streams/finished-targets");
  assert.equal(routes[0][1], requireAdmin);
});
