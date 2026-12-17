import assert from "node:assert/strict";
import fsp from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import test from "node:test";
import zlib from "node:zlib";
import express from "express";
import sqlite3 from "sqlite3";

import { ensureGameReplaysSchema } from "./bga-replay-schema.js";
import {
  PUBLIC_API_PREFIX,
  createQueryGate,
  createRateLimiter,
  ensurePublicApiSchema,
  hashApiKey,
  normalizeApiKeyInput,
  registerPublicDataApiRoutes,
} from "./public-data-api.js";

const silentLogger = { info() {}, error() {} };

function exec(db, sql) {
  return new Promise((resolve, reject) => {
    db.exec(sql, (error) => (error ? reject(error) : resolve()));
  });
}

function get(db, sql, params = []) {
  return new Promise((resolve, reject) => {
    db.get(sql, params, (error, row) => (error ? reject(error) : resolve(row)));
  });
}

const EVENTS_P2_FIRST = JSON.stringify([
  { seq: 1, type: "cantPlay", player_id: "2002", tile_type: 5 },
  { seq: 2, type: "playTile", player_id: "2002", tile_type: 3, x: 0, y: 1, rotation: 0 },
  { seq: 3, type: "playTile", player_id: "1001", tile_type: 4, x: 1, y: 1, rotation: 1 },
]);

async function seed(db) {
  await exec(db, `
    CREATE TABLE tournaments (
      id TEXT PRIMARY KEY, name TEXT, short_title TEXT, type TEXT, category TEXT,
      is_test INTEGER NOT NULL DEFAULT 0, created_at TEXT, updated_at TEXT
    );
    CREATE TABLE teams (id TEXT PRIMARY KEY, name TEXT);
    CREATE TABLE profiles (
      id TEXT PRIMARY KEY, name TEXT, bga_nickname TEXT, contact_email TEXT, telegram TEXT,
      email TEXT, association TEXT, status TEXT, gg_elo REAL, gg_rating_position INTEGER,
      gg_elo_period_delta REAL, gg_elo_updated_at TEXT, bga_elo INTEGER, bga_elo_updated_at TEXT,
      created_by TEXT, deleted_at TEXT
    );
    CREATE TABLE matches (
      id TEXT PRIMARY KEY, tournament_id TEXT, time_utc TEXT, team_1 TEXT, team_2 TEXT,
      status TEXT, dw1 INTEGER, dw2 INTEGER, stage TEXT, "group" TEXT,
      lineup_type TEXT, lineups_published_at TEXT, is_test INTEGER NOT NULL DEFAULT 0,
      created_by TEXT, deleted_at TEXT, created_at TEXT, updated_at TEXT
    );
    CREATE TABLE duels (
      id TEXT PRIMARY KEY, tournament_id TEXT, match_id TEXT, duel_number INTEGER,
      duel_format TEXT, player_1_id TEXT, player_2_id TEXT, dw1 INTEGER, dw2 INTEGER,
      status TEXT, stage TEXT, source_type TEXT, is_test INTEGER NOT NULL DEFAULT 0,
      created_by TEXT, results_last_error TEXT, cancellation_reason TEXT,
      deleted_at TEXT, created_at TEXT, updated_at TEXT
    );
    CREATE TABLE games (
      id TEXT PRIMARY KEY, duel_id TEXT NOT NULL, bga_table_id TEXT, game_number INTEGER NOT NULL,
      player_1_score INTEGER, player_2_score INTEGER, player_1_rank INTEGER, player_2_rank INTEGER,
      player_1_clock INTEGER NOT NULL DEFAULT 0, player_2_clock INTEGER NOT NULL DEFAULT 0,
      status TEXT, deleted_at TEXT
    );
  `);
  await ensureGameReplaysSchema(db);
  await ensurePublicApiSchema(db);
  await exec(db, `
    INSERT INTO tournaments (id, name, is_test, updated_at) VALUES
      ('t-ccl', 'CCL 2026', 0, '2026-12-01 10:00:00'),
      ('t-test', 'Test cup', 1, '2026-12-01 10:00:00');
    INSERT INTO teams (id, name) VALUES ('UKR', 'Ukraine'), ('POL', 'Poland');
    INSERT INTO profiles (id, name, bga_nickname, contact_email, telegram) VALUES
      ('1001', 'Anna', 'anna_bga', 'anna@example.com', '@anna'),
      ('2002', 'Boris', 'boris_bga', 'boris@example.com', '@boris'),
      ('3003', 'Deleted', 'deleted_bga', 'deleted@example.com', NULL);
    UPDATE profiles SET association = 'UKR', status = 'Active', gg_elo = 1612.35, gg_rating_position = 1,
      gg_elo_period_delta = 12.5, gg_elo_updated_at = '2026-12-10 10:00:00', bga_elo = 720,
      bga_elo_updated_at = '2026-12-10 01:00:00', email = 'login@example.com', created_by = 'admin@example.com'
      WHERE id = '1001';
    UPDATE profiles SET association = 'POL', status = 'Inactive', gg_elo = 1500 WHERE id = '2002';
    UPDATE profiles SET deleted_at = '2026-12-03' WHERE id = '3003';
    INSERT INTO matches (id, tournament_id, team_1, team_2, status, stage, "group", lineup_type, lineups_published_at, is_test, created_by, deleted_at, updated_at) VALUES
      ('m-open', 't-ccl', 'UKR', 'POL', 'Done', 'Q1', 'A', NULL, NULL, 0, 'admin@example.com', NULL, '2026-12-02 10:00:00'),
      ('m-blind', 't-ccl', 'UKR', 'POL', 'Planned', 'Q1', 'A', 'Blind', NULL, 0, NULL, NULL, '2026-12-02 10:00:00'),
      ('m-test-tournament', 't-test', 'UKR', 'POL', 'Done', NULL, NULL, NULL, NULL, 0, NULL, NULL, '2026-12-02 10:00:00'),
      ('m-deleted', 't-ccl', 'UKR', 'POL', 'Done', NULL, NULL, NULL, NULL, 0, NULL, '2026-12-03', '2026-12-02 10:00:00');
    INSERT INTO duels (id, tournament_id, match_id, duel_number, player_1_id, player_2_id, dw1, dw2, status, stage, source_type, is_test, created_by, results_last_error, cancellation_reason, deleted_at, updated_at) VALUES
      ('d-1', 't-ccl', 'm-open', 1, '1001', '2002', 2, 1, 'Done', 'Q1', NULL, 0, 'admin@example.com', 'boom', 'private', NULL, '2026-12-02 11:00:00'),
      ('d-2', 't-ccl', 'm-blind', 1, '1001', '2002', NULL, NULL, 'Planned', 'Q1', NULL, 0, NULL, NULL, NULL, NULL, '2026-12-02 11:00:00'),
      ('d-3', 't-test', 'm-test-tournament', 1, '1001', '2002', 2, 0, 'Done', NULL, NULL, 0, NULL, NULL, NULL, NULL, '2026-12-02 11:00:00'),
      ('d-4', NULL, NULL, NULL, '2002', '1001', 0, 2, 'Done', NULL, 'challenge', 0, NULL, NULL, NULL, NULL, '2026-11-01 11:00:00'),
      ('d-5', 't-ccl', 'm-open', 2, '1001', '2002', 0, 0, 'Done', 'Q1', NULL, 0, NULL, NULL, NULL, '2026-12-03', '2026-12-02 11:00:00'),
      ('d-6', 't-ccl', 'm-open', 3, '1001', '2002', 0, 0, 'Done', 'Q1', NULL, 1, NULL, NULL, NULL, NULL, '2026-12-02 11:00:00');
    INSERT INTO games (id, duel_id, bga_table_id, game_number, player_1_score, player_2_score, status, deleted_at) VALUES
      ('g-1', 'd-1', '701', 1, 120, 100, 'Done', NULL),
      ('g-2', 'd-1', '702', 2, 90, 110, 'Done', NULL),
      ('g-3', 'd-2', '703', 1, 80, 70, 'Done', NULL),
      ('g-4', 'd-1', '704', 3, 99, 98, 'Done', '2026-12-03');
    INSERT INTO game_replays (game_id, bga_table_id, status, events_json, players_json, carcassonne_lab_url, scoring_json, updated_at) VALUES
      ('g-1', '701', 'ready', '${EVENTS_P2_FIRST}', '[{"player_id":"1001"},{"player_id":"2002"}]', 'https://lab/?players=boris_bga,anna_bga', '{"total":220}', '2026-12-05 10:00:00'),
      ('g-2', '702', 'pending', '${EVENTS_P2_FIRST}', NULL, NULL, NULL, '2026-12-05 10:00:00');
  `);
}

async function startApi(t, { env = {} } = {}) {
  const db = new sqlite3.Database(":memory:");
  await seed(db);
  const snapshotDir = await fsp.mkdtemp(path.join(os.tmpdir(), "public-api-test-"));
  const app = express();
  app.use(express.json());
  const requireAdmin = (req, _res, next) => {
    req.user = { id: 1, admin: 1, email: "admin@example.com" };
    next();
  };
  const api = registerPublicDataApiRoutes(app, {
    db,
    requireAdmin,
    getAuditActor: (user) => ({ actor_email: user?.email }),
    snapshotDir,
    env: { PUBLIC_API_SNAPSHOT_BATCH_PAUSE_MS: "0", ...env },
    logger: silentLogger,
  });
  const server = await new Promise((resolve) => {
    const listener = app.listen(0, "127.0.0.1", () => resolve(listener));
  });
  t.after(async () => {
    api.stop();
    await new Promise((resolve) => server.close(resolve));
    await new Promise((resolve) => db.close(resolve));
    await fsp.rm(snapshotDir, { recursive: true, force: true });
  });
  const base = `http://127.0.0.1:${server.address().port}`;
  const call = async (urlPath, { key, method = "GET", body } = {}) => {
    const headers = {};
    if (key) headers.Authorization = `Bearer ${key}`;
    if (body !== undefined) headers["Content-Type"] = "application/json";
    const response = await fetch(`${base}${urlPath}`, {
      method,
      headers,
      body: body === undefined ? undefined : JSON.stringify(body),
    });
    const isJson = (response.headers.get("content-type") || "").includes("json");
    return { status: response.status, headers: response.headers, body: isJson ? await response.json() : Buffer.from(await response.arrayBuffer()) };
  };
  const createKey = async (payload = { name: "Analyst" }) => {
    const created = await call("/admin/api-keys", { method: "POST", body: payload });
    assert.equal(created.status, 201);
    return created.body.api_key;
  };
  return { db, api, call, createKey, snapshotDir };
}

test("API key input is validated", () => {
  assert.equal(normalizeApiKeyInput({}).error, "name is required");
  assert.match(normalizeApiKeyInput({ name: "x", rate_limit_per_minute: 0 }).error, /rate_limit_per_minute/);
  assert.deepEqual(normalizeApiKeyInput({ name: " Bot ", contact: "" }).value, {
    name: "Bot",
    contact: null,
    rate_limit_per_minute: 60,
  });
});

test("rate limiter opens a new window after the old one ends", () => {
  let clock = 0;
  const limiter = createRateLimiter({ now: () => clock });
  assert.equal(limiter.hit("k", 2, 1000).allowed, true);
  assert.equal(limiter.hit("k", 2, 1000).allowed, true);
  const blocked = limiter.hit("k", 2, 1000);
  assert.equal(blocked.allowed, false);
  assert.equal(blocked.remaining, 0);
  clock = 1000;
  assert.equal(limiter.hit("k", 2, 1000).allowed, true);
});

test("query gate runs at most N tasks at once and rejects past the queue", async () => {
  const gate = createQueryGate(1, 1);
  let release;
  const first = gate.run(() => new Promise((resolve) => { release = resolve; }));
  const second = gate.run(async () => "second");
  await assert.rejects(gate.run(async () => "third"), (error) => error.status === 503);
  release("first");
  assert.equal(await first, "first");
  assert.equal(await second, "second");
});

test("data endpoints require a valid key", async (t) => {
  const { call } = await startApi(t);
  assert.equal((await call(`${PUBLIC_API_PREFIX}/duels`)).status, 401);
  assert.equal((await call(`${PUBLIC_API_PREFIX}/duels`, { key: "cgg_wrong" })).status, 401);
  const index = await call(PUBLIC_API_PREFIX);
  assert.equal(index.status, 200);
});

test("keys are stored hashed and listed without the hash", async (t) => {
  const { call, createKey, db } = await startApi(t);
  const key = await createKey({ name: "Analyst", contact: "@analyst" });
  assert.match(key, /^cgg_/);
  const row = await get(db, "SELECT key_hash, created_by FROM api_keys");
  assert.equal(row.key_hash, hashApiKey(key));
  assert.equal(row.created_by, "admin@example.com");
  const list = await call("/admin/api-keys");
  assert.equal(list.body.keys.length, 1);
  assert.equal(list.body.keys[0].key_hash, undefined);
  assert.equal(list.body.keys[0].contact, "@analyst");
});

test("only public rows are returned: no test, deleted or unpublished Blind lineups", async (t) => {
  const { call, createKey } = await startApi(t);
  const key = await createKey();

  const matches = await call(`${PUBLIC_API_PREFIX}/matches`, { key });
  assert.deepEqual(matches.body.data.map((row) => row.id), ["m-blind", "m-open"]);
  const open = matches.body.data.find((row) => row.id === "m-open");
  assert.equal(open.team_1_name, "Ukraine");
  assert.equal(open.group_name, "A");
  assert.equal(open.created_by, undefined);

  const duels = await call(`${PUBLIC_API_PREFIX}/duels`, { key });
  assert.deepEqual(duels.body.data.map((row) => row.id), ["d-1", "d-4"]);
  const duel = duels.body.data[0];
  assert.equal(duel.player_1_name, "Anna");
  assert.equal(duel.player_2_bga_nickname, "boris_bga");
  assert.equal(duel.tournament_name, "CCL 2026");
  for (const hidden of ["created_by", "results_last_error", "cancellation_reason", "player_1_contact_email"]) {
    assert.equal(duel[hidden], undefined, hidden);
  }
  assert.ok(!JSON.stringify(duels.body).includes("example.com"));

  const games = await call(`${PUBLIC_API_PREFIX}/games`, { key });
  assert.deepEqual(games.body.data.map((row) => row.id), ["g-1", "g-2"]);
});

test("players carry ratings without contacts or admin fields", async (t) => {
  const { call, createKey } = await startApi(t);
  const key = await createKey();
  assert.equal((await call(`${PUBLIC_API_PREFIX}/players`)).status, 401);

  const players = await call(`${PUBLIC_API_PREFIX}/players`, { key });
  assert.equal(players.status, 200);
  assert.deepEqual(players.body.data.map((row) => row.id), ["1001", "2002"]);
  // Exact match: a new profile column must not become public by accident.
  assert.deepEqual(players.body.data[0], {
    id: "1001",
    bga_nickname: "anna_bga",
    name: "Anna",
    association: "UKR",
    status: "Active",
    gg_elo: 1612.35,
    gg_rating_position: 1,
    gg_elo_period_delta: 12.5,
    gg_elo_updated_at: "2026-12-10 10:00:00",
    bga_elo: 720,
    bga_elo_updated_at: "2026-12-10 01:00:00",
  });
});

test("players can be filtered and paged", async (t) => {
  const { call, createKey } = await startApi(t);
  const key = await createKey();
  const ids = async (query) => {
    const result = await call(`${PUBLIC_API_PREFIX}/players?${query}`, { key });
    assert.equal(result.status, 200);
    return result.body.data.map((row) => row.id);
  };
  assert.deepEqual(await ids("player_id=2002"), ["2002"]);
  assert.deepEqual(await ids("player_id=3003"), []);
  assert.deepEqual(await ids("association=ukr"), ["1001"]);
  assert.deepEqual(await ids("status=inactive"), ["2002"]);

  const first = await call(`${PUBLIC_API_PREFIX}/players?limit=1`, { key });
  assert.equal(first.body.has_more, true);
  assert.deepEqual(await ids(`limit=1&cursor=${first.body.next_cursor}`), ["2002"]);
});

test("games carry the starting player from the replay", async (t) => {
  const { call, createKey } = await startApi(t);
  const key = await createKey();
  const games = await call(`${PUBLIC_API_PREFIX}/games?duel_id=d-1`, { key });
  const [first, second] = games.body.data;
  assert.equal(first.starting_player_id, "2002");
  assert.equal(first.starting_player_slot, 2);
  assert.equal(first.replay_available, true);
  assert.deepEqual(first.scoring, { total: 220 });
  assert.equal(first.events, undefined);
  // A replay that is not ready yet is not exposed.
  assert.equal(second.replay_available, false);
  assert.equal(second.starting_player_id, null);
  assert.equal(second.carcassonne_lab_url, null);
});

test("include=events adds raw events and caps the page size", async (t) => {
  const { call, createKey } = await startApi(t);
  const key = await createKey();
  const withEvents = await call(`${PUBLIC_API_PREFIX}/games?include=events&duel_id=d-1`, { key });
  assert.equal(withEvents.status, 200);
  assert.equal(withEvents.body.data[0].events.length, 3);
  assert.equal(withEvents.body.data[0].players.length, 2);
  const tooBig = await call(`${PUBLIC_API_PREFIX}/games?include=events&limit=51`, { key });
  assert.equal(tooBig.status, 400);
});

test("cursor pagination walks every row once", async (t) => {
  const { call, createKey } = await startApi(t);
  const key = await createKey();
  const first = await call(`${PUBLIC_API_PREFIX}/duels?limit=1`, { key });
  assert.equal(first.body.has_more, true);
  assert.deepEqual(first.body.data.map((row) => row.id), ["d-1"]);
  const second = await call(`${PUBLIC_API_PREFIX}/duels?limit=1&cursor=${first.body.next_cursor}`, { key });
  assert.deepEqual(second.body.data.map((row) => row.id), ["d-4"]);
  assert.equal(second.body.has_more, false);
  assert.equal(second.body.next_cursor, null);
  assert.equal((await call(`${PUBLIC_API_PREFIX}/duels?cursor=%%%`, { key })).status, 400);
});

test("filters narrow the result", async (t) => {
  const { call, createKey } = await startApi(t);
  const key = await createKey();
  const byTournament = await call(`${PUBLIC_API_PREFIX}/duels?tournament_id=t-ccl&stage=q1`, { key });
  assert.deepEqual(byTournament.body.data.map((row) => row.id), ["d-1"]);
  const since = await call(`${PUBLIC_API_PREFIX}/duels?updated_since=2026-12-01`, { key });
  assert.deepEqual(since.body.data.map((row) => row.id), ["d-1"]);
  const byPlayer = await call(`${PUBLIC_API_PREFIX}/games?player_id=2002`, { key });
  assert.equal(byPlayer.body.data.length, 2);
  assert.equal((await call(`${PUBLIC_API_PREFIX}/duels?updated_since=yesterday`, { key })).status, 400);
});

test("rate limit per key returns 429 with Retry-After", async (t) => {
  const { call, createKey } = await startApi(t);
  const key = await createKey({ name: "Slow", rate_limit_per_minute: 2 });
  assert.equal((await call(`${PUBLIC_API_PREFIX}/tournaments`, { key })).status, 200);
  const second = await call(`${PUBLIC_API_PREFIX}/tournaments`, { key });
  assert.equal(second.headers.get("x-ratelimit-remaining"), "0");
  const third = await call(`${PUBLIC_API_PREFIX}/tournaments`, { key });
  assert.equal(third.status, 429);
  assert.ok(Number(third.headers.get("retry-after")) >= 1);
});

test("a revoked key stops working at once and usage is recorded", async (t) => {
  const { call, createKey, api, db } = await startApi(t);
  const key = await createKey();
  assert.equal((await call(`${PUBLIC_API_PREFIX}/matches`, { key })).status, 200);
  await api.flushUsage();
  const used = await get(db, "SELECT id, request_count, last_used_at FROM api_keys");
  assert.equal(used.request_count, 1);
  assert.ok(used.last_used_at);
  const revoked = await call(`/admin/api-keys/${used.id}/revoke`, { method: "POST", body: {} });
  assert.equal(revoked.status, 200);
  assert.equal((await call(`${PUBLIC_API_PREFIX}/matches`, { key })).status, 401);
});

test("snapshots are built as gzip NDJSON and served to key holders", async (t) => {
  const { call, createKey, api } = await startApi(t);
  const key = await createKey();
  assert.equal((await call(`${PUBLIC_API_PREFIX}/snapshots`, { key })).status, 503);

  const manifest = await api.buildSnapshots({ includeEvents: true });
  assert.equal(manifest.files.duels.rows, 2);
  assert.equal(manifest.files.players.rows, 2);
  assert.equal(manifest.files["games-with-events"].rows, 1);

  const listing = await call(`${PUBLIC_API_PREFIX}/snapshots`, { key });
  assert.equal(listing.status, 200);
  const duelsFile = listing.body.files.find((file) => file.name === "duels");
  const download = await call(duelsFile.url, { key });
  assert.equal(download.status, 200);
  const lines = zlib.gunzipSync(download.body).toString("utf8").trim().split("\n").map((line) => JSON.parse(line));
  assert.deepEqual(lines.map((row) => row.id), ["d-1", "d-4"]);

  const eventsFile = listing.body.files.find((file) => file.name === "games-with-events");
  const events = zlib.gunzipSync((await call(eventsFile.url, { key })).body).toString("utf8").trim().split("\n");
  assert.equal(JSON.parse(events[0]).events.length, 3);

  assert.equal((await call(`${PUBLIC_API_PREFIX}/snapshots/manifest.json`, { key })).status, 404);
  assert.equal((await call(`${PUBLIC_API_PREFIX}/snapshots/..%2Fsecret`, { key })).status, 404);
});
