import assert from "node:assert/strict";
import test from "node:test";
import sqlite3 from "sqlite3";

import {
  ensureGoldenMeepleSchema,
  getGoldenMeepleVotingStatus,
  normalizeBallotPlayers,
  registerGoldenMeepleRoutes,
} from "./golden-meeple.js";

const exec = (db, sql) => new Promise((resolve, reject) => {
  db.exec(sql, (error) => (error ? reject(error) : resolve()));
});
const all = (db, sql, params = []) => new Promise((resolve, reject) => {
  db.all(sql, params, (error, rows) => (error ? reject(error) : resolve(rows || [])));
});

const OPEN = new Date("2026-12-20T12:00:00Z");
const CLOSED = new Date("2027-01-03T00:00:00Z");

// Profiles keep the association as a code or as a name.
const USERS = {
  captainUa: { id: 1, player_id: "ua1", association: "UKR", team_captain: 1 },
  captainUa2: { id: 2, player_id: "ua2", association: "Ukraine", team_captain: 1 },
  captainPl: { id: 3, player_id: "pl1", association: "Poland", team_captain: 1 },
  streamer: { id: 4, player_id: "es1", association: "ESP", team_captain: 0 },
  player: { id: 5, player_id: "es2", association: "ESP", team_captain: 0 },
  unlinked: { id: 6, player_id: null },
  admin: { id: 10, player_id: "lv1", association: "LVA", team_captain: 0, admin: 1 },
};
const BALLOT = ["jp1", "jp2", "lv1", "es1", "es2"];

async function createApi(t, now = OPEN) {
  const db = new sqlite3.Database(":memory:");
  t.after(() => new Promise((resolve) => db.close(resolve)));
  await exec(db, `
    CREATE TABLE associations (code TEXT, name TEXT, flag TEXT);
    INSERT INTO associations VALUES
      ('UKR', 'Ukraine', 'ua.png'), ('POL', 'Poland', 'pl.png'), ('ESP', 'Spain', 'es.png'),
      ('LVA', 'Latvia', 'lv.png'), ('JPN', 'Japan', 'jp.png');
    CREATE TABLE icons (id INTEGER PRIMARY KEY, name TEXT, icon_link TEXT);
    INSERT INTO icons (name, icon_link) VALUES ('Twitch', '/uploads/twitch.webp'), ('YouTube', '/uploads/youtube.webp');
    CREATE TABLE profiles (id TEXT, bga_nickname TEXT, name TEXT, association TEXT, team_captain INTEGER, deleted_at TEXT, email TEXT);
    INSERT INTO profiles (id, bga_nickname, name, association, team_captain, deleted_at) VALUES
      ('ua1', 'Taras', NULL, 'UKR', 1, NULL), ('ua2', 'Olha', NULL, 'Ukraine', 1, NULL),
      ('pl1', 'Jan', NULL, 'Poland', 1, NULL), ('es1', 'Ana', NULL, 'ESP', 0, NULL),
      ('es2', 'Luis', NULL, 'Spain', 0, NULL), ('lv1', 'Janis', NULL, 'LVA', 0, NULL),
      ('jp1', 'Sato', NULL, 'JPN', 0, NULL), ('jp2', NULL, 'Ken Ito', 'JPN', 0, NULL),
      ('gone', 'Gone', NULL, 'JPN', 0, '2026-01-01');
  `);
  await ensureGoldenMeepleSchema(db);
  await ensureGoldenMeepleSchema(db);

  const routes = new Map();
  const app = {};
  for (const method of ["get", "post", "put", "patch", "delete"]) {
    app[method] = (path, ...handlers) => routes.set(`${method.toUpperCase()} ${path}`, handlers);
  }
  const audit = [];
  const clock = { now };
  registerGoldenMeepleRoutes(app, {
    db,
    requireAuthenticated: (req, res, next) => (req.user ? next() : res.status(401).json({ ok: false })),
    requireAdmin: (req, res, next) => (Number(req.user?.admin) === 1 ? next() : res.status(403).json({ ok: false })),
    requireTrustedJsonRequest: (_req, _res, next) => next(),
    logAuditEvent: (entry) => audit.push(entry),
    logger: { error() {} },
    now: () => clock.now,
  });

  const call = async (route, user = null, { year = "2026", id, body = {} } = {}) => {
    const result = { status: 200, body: null };
    const res = {
      status(code) { result.status = code; return this; },
      json(value) { result.body = value; return this; },
    };
    const req = { user, params: { year, id }, body };
    for (const handler of routes.get(route)) {
      let passed = false;
      await handler(req, res, () => { passed = true; });
      if (!passed) break;
    }
    return result;
  };
  const vote = (user, playerIds, extra = {}) => call("PUT /golden-meeple/:year/vote", user, { body: { player_ids: playerIds }, ...extra });
  const view = async (user) => (await call("GET /public/golden-meeple/:year", user)).body.viewer;
  const addVoter = (playerId, extra = {}) => call("POST /golden-meeple/:year/voters", USERS.admin, {
    body: { player_id: playerId, role: "streamer", details: "Twitch", ...extra },
  });
  return { db, call, vote, view, addVoter, audit, clock };
}

test("voting status follows the season", () => {
  const season = { opensAt: "2026-12-01T00:00:00Z", closesAt: "2026-12-31T23:59:59Z" };
  assert.equal(getGoldenMeepleVotingStatus(season, new Date("2026-11-30T00:00:00Z")), "upcoming");
  assert.equal(getGoldenMeepleVotingStatus(season, new Date("2026-12-31T23:59:59Z")), "open");
  assert.equal(getGoldenMeepleVotingStatus(season, new Date("2027-01-01T00:00:00Z")), "closed");
  assert.equal(getGoldenMeepleVotingStatus({ ...season, opensAt: null }, new Date("2026-01-01T00:00:00Z")), "open");
});

test("a ballot has five different players", () => {
  assert.deepEqual(normalizeBallotPlayers([" a ", "b", "c", "d", 5]).value, ["a", "b", "c", "d", "5"]);
  for (const value of [null, ["a"], ["a", "b", "c", "d", ""], ["a", "b", "c", "d", "a"], ["a", "b", "c", "d", "e", "f"]]) {
    assert.ok(normalizeBallotPlayers(value).error, JSON.stringify(value));
  }
});

test("only voters have a ballot", async (t) => {
  const { view, vote, call } = await createApi(t);
  assert.equal((await view(null)).ballot, null);
  assert.equal((await view(USERS.unlinked)).ballot, null);
  assert.equal((await view(USERS.player)).ballot, null);
  assert.equal((await view(USERS.admin)).admin, true);
  assert.equal((await vote(null, BALLOT)).status, 401);
  assert.equal((await vote(USERS.player, ["jp1", "jp2", "lv1", "ua1", "pl1"])).status, 403);
  assert.equal((await vote(USERS.admin, ["jp1", "jp2", "es1", "ua1", "pl1"])).status, 403);
  assert.equal((await call("GET /public/golden-meeple/:year", null, { year: "2025" })).status, 404);
  assert.equal((await call("GET /public/golden-meeple/:year", null, { year: "toString" })).status, 404);
});

test("captains of one association share one ballot", async (t) => {
  const { db, vote, view, audit } = await createApi(t);
  assert.equal((await vote(USERS.captainUa, BALLOT)).status, 200);
  let seen = (await view(USERS.captainUa2)).ballot;
  assert.equal(seen.type, "association");
  assert.equal(seen.association.id, "UKR");
  assert.deepEqual(seen.vote.player_ids, BALLOT);
  assert.equal(seen.vote.updated_by, "Taras");

  const changed = ["jp2", "jp1", "es2", "pl1", "lv1"];
  assert.equal((await vote(USERS.captainUa2, changed)).status, 200);
  seen = (await view(USERS.captainUa)).ballot;
  assert.deepEqual(seen.vote.player_ids, changed);
  assert.equal(seen.vote.updated_by, "Olha");

  const rows = await all(db, "SELECT * FROM golden_meeple_votes");
  assert.equal(rows.length, 1);
  assert.equal(rows[0].award_year, 2026);
  assert.equal(rows[0].created_by_player_id, "ua1");
  assert.equal((await view(USERS.captainPl)).ballot.vote, null);
  assert.deepEqual(audit.map((entry) => entry.action), ["create", "update"]);
  assert.deepEqual(audit[1].changes.player_ids, { old: BALLOT, new: changed });
});

test("everyone sees who has voted, from the earliest vote, but not the choice", async (t) => {
  const { db, call, vote, addVoter } = await createApi(t);
  const voted = async () => (await call("GET /public/golden-meeple/:year", null)).body.voted;
  assert.deepEqual(await voted(), []);

  await addVoter("es1", { details: "Twitch, CCL", icon: "/uploads/twitch.webp" });
  await vote(USERS.streamer, ["jp1", "jp2", "lv1", "ua1", "pl1"]);
  await vote(USERS.captainUa, BALLOT);
  await vote(USERS.captainPl, BALLOT);
  await exec(db, `
    UPDATE golden_meeple_votes SET created_at = '2026-12-19 10:00:00' WHERE association_id = 'POL';
    UPDATE golden_meeple_votes SET created_at = '2026-12-20 10:00:00' WHERE voter_id IS NOT NULL;
    UPDATE golden_meeple_votes SET created_at = '2026-12-21 10:00:00' WHERE association_id = 'UKR';
  `);
  // A changed vote keeps its place.
  await vote(USERS.captainPl, ["jp2", "jp1", "lv1", "es1", "es2"]);

  assert.deepEqual(await voted(), [
    { type: "association", role: "captain", details: null, icon: null, association: { id: "POL", name: "Poland", flag: "pl.png" }, players: ["Jan"], voted_at: "2026-12-19 10:00:00" },
    { type: "personal", role: "streamer", details: "Twitch, CCL", icon: "/uploads/twitch.webp", association: { id: "ESP", name: "Spain", flag: "es.png" }, players: ["Ana"], voted_at: "2026-12-20 10:00:00" },
    { type: "association", role: "captain", details: null, icon: null, association: { id: "UKR", name: "Ukraine", flag: "ua.png" }, players: ["Olha", "Taras"], voted_at: "2026-12-21 10:00:00" },
  ]);

  // A captain who gets a role of their own no longer votes for the association.
  await addVoter("ua1", { role: "organizer" });
  assert.deepEqual((await voted())[2].players, ["Olha"]);
});

test("own association, unknown and deleted players are refused", async (t) => {
  const { vote, db } = await createApi(t);
  const own = await vote(USERS.captainUa, ["ua2", "jp1", "jp2", "es1", "es2"]);
  assert.equal(own.status, 400);
  assert.match(own.body.message, /Olha.*own association/);
  assert.equal((await vote(USERS.captainPl, ["pl1", "jp1", "jp2", "es1", "es2"])).status, 400);
  assert.equal((await vote(USERS.captainUa, ["nobody", "jp1", "jp2", "es1", "es2"])).status, 400);
  assert.equal((await vote(USERS.captainUa, ["gone", "jp1", "jp2", "es1", "es2"])).status, 400);
  assert.equal((await all(db, "SELECT * FROM golden_meeple_votes")).length, 0);
});

test("the admin adds, edits and removes voters", async (t) => {
  const { db, call, vote, view, addVoter, audit } = await createApi(t);
  assert.equal((await call("GET /golden-meeple/:year/voters", USERS.player)).status, 403);
  assert.equal((await call("POST /golden-meeple/:year/voters", USERS.player, { body: { player_id: "es1", role: "streamer" } })).status, 403);
  assert.equal((await addVoter("es1", { role: "captain" })).status, 400);
  assert.equal((await addVoter("nobody")).status, 400);

  const added = await addVoter("es1");
  assert.equal(added.status, 201);
  assert.equal(added.body.voters[0].name, "Ana");
  assert.equal(added.body.voters[0].association.flag, "es.png");
  assert.equal(added.body.voters[0].has_voted, false);
  assert.equal((await addVoter("es1")).status, 409);

  assert.equal((await view(USERS.streamer)).ballot.type, "personal");
  assert.equal((await vote(USERS.streamer, ["es2", "jp1", "jp2", "ua1", "pl1"])).status, 400);
  assert.equal((await vote(USERS.streamer, ["lv1", "jp1", "jp2", "ua1", "pl1"])).status, 200);
  assert.equal((await vote(USERS.streamer, ["ua1", "jp1", "jp2", "lv1", "pl1"])).status, 200);
  assert.equal((await all(db, "SELECT * FROM golden_meeple_votes")).length, 1);

  const id = String(added.body.voters[0].id);
  const edited = await call("PATCH /golden-meeple/:year/voters/:id", USERS.admin, { id, body: { role: "developer", details: " A   site " } });
  assert.equal(edited.body.voters[0].role, "developer");
  assert.equal(edited.body.voters[0].details, "A site");
  assert.equal(edited.body.voters[0].has_voted, true);
  // The list never shows the choice.
  assert.ok(!JSON.stringify(edited.body).includes("jp1"));

  const removed = await call("DELETE /golden-meeple/:year/voters/:id", USERS.admin, { id });
  assert.deepEqual(removed.body.voters, []);
  assert.equal((await all(db, "SELECT * FROM golden_meeple_votes")).length, 0);
  assert.equal((await view(USERS.streamer)).ballot, null);
  assert.deepEqual(audit.at(-1).metadata.deleted_vote, ["ua1", "jp1", "jp2", "lv1", "pl1"]);
  assert.equal((await call("DELETE /golden-meeple/:year/voters/:id", USERS.admin, { id })).status, 404);
});

test("a voter has an icon from the catalog", async (t) => {
  const { db, call, addVoter } = await createApi(t);
  assert.equal((await addVoter("es1", { icon: "https://example.com/other.png" })).status, 400);
  const added = (await addVoter("es1", { icon: " /uploads/twitch.webp " })).body.voters[0];
  assert.equal(added.icon, "/uploads/twitch.webp");

  const edit = async (body) => call("PATCH /golden-meeple/:year/voters/:id", USERS.admin, { id: String(added.id), body: { role: "streamer", ...body } });
  assert.equal((await edit({})).body.voters[0].icon, "/uploads/twitch.webp");
  // The saved icon stays after it is deleted from the catalog.
  await exec(db, "DELETE FROM icons WHERE name = 'Twitch'");
  assert.equal((await edit({ icon: "/uploads/twitch.webp" })).body.voters[0].icon, "/uploads/twitch.webp");
  assert.equal((await edit({ icon: "/uploads/none.webp" })).status, 400);
  assert.equal((await edit({ icon: "/uploads/youtube.webp" })).body.voters[0].icon, "/uploads/youtube.webp");
  assert.equal((await edit({ icon: "" })).body.voters[0].icon, null);
  assert.equal((await addVoter("es2")).body.voters.find((row) => row.player_id === "es2").icon, null);
});

test("a voters table without icons gets the column and keeps its rows", async (t) => {
  const { db } = await createApi(t);
  await exec(db, `
    INSERT INTO golden_meeple_voters (award_year, player_id, role, details) VALUES (2026, 'es1', 'streamer', 'Twitch');
    ALTER TABLE golden_meeple_voters DROP COLUMN icon;
  `);
  await ensureGoldenMeepleSchema(db);
  const rows = await all(db, "SELECT player_id, details, icon FROM golden_meeple_voters");
  assert.deepEqual(rows, [{ player_id: "es1", details: "Twitch", icon: null }]);
});

test("a captain with another role votes personally, another captain votes for the association", async (t) => {
  const { db, addVoter, view, vote, call } = await createApi(t);
  const added = await addVoter("ua1");
  assert.equal(added.status, 201);
  assert.equal(added.body.voters[0].is_captain, true);
  assert.equal(added.body.voters[0].association_needs_captain, false);

  const ballot = (await view(USERS.captainUa)).ballot;
  assert.equal(ballot.type, "personal");
  assert.equal(ballot.role, "streamer");
  assert.equal(ballot.is_captain, true);
  assert.equal((await view(USERS.captainUa2)).ballot.type, "association");

  assert.equal((await vote(USERS.captainUa, ["ua2", "jp1", "jp2", "es1", "es2"])).status, 400);
  assert.equal((await vote(USERS.captainUa, BALLOT)).status, 200);
  assert.equal((await view(USERS.captainUa2)).ballot.vote, null);
  assert.equal((await vote(USERS.captainUa2, ["jp2", "jp1", "lv1", "es1", "es2"])).status, 200);
  assert.deepEqual((await view(USERS.captainUa)).ballot.vote.player_ids, BALLOT);
  assert.equal((await all(db, "SELECT * FROM golden_meeple_votes")).length, 2);

  // The only captain of Poland gets a role: the admin has to mark another captain.
  const polish = (await addVoter("pl1", { role: "organizer" })).body.voters.find((row) => row.player_id === "pl1");
  assert.equal(polish.association_needs_captain, true);
  await exec(db, "INSERT INTO profiles (id, bga_nickname, association, team_captain) VALUES ('pl2', 'Ola', 'POL', 1)");
  const { body } = await call("GET /golden-meeple/:year/voters", USERS.admin);
  assert.equal(body.voters.find((row) => row.player_id === "pl1").association_needs_captain, false);

  // Without the role the captain shares the association's ballot again.
  await call("DELETE /golden-meeple/:year/voters/:id", USERS.admin, { id: String(added.body.voters[0].id) });
  assert.equal((await view(USERS.captainUa)).ballot.type, "association");
});

test("the admin gets the Login Emails of everyone who has not voted", async (t) => {
  const { db, call, vote, addVoter } = await createApi(t);
  await exec(db, `
    UPDATE profiles SET email = id || '@example.com' WHERE id <> 'es2';
    INSERT INTO profiles (id, bga_nickname, association, team_captain, email) VALUES ('no1', 'Nobody', NULL, 1, 'no1@example.com');
  `);
  const notVoted = async () => (await call("GET /golden-meeple/:year/voters", USERS.admin)).body.not_voted
    .map((row) => [row.name, row.role, row.association?.id, row.login_email]);
  assert.equal((await call("GET /golden-meeple/:year/voters", USERS.captainUa)).status, 403);

  await addVoter("es1");
  await addVoter("es2", { role: "organizer" });
  const added = await addVoter("ua1", { role: "developer" });
  // A captain with a role of their own is listed once; a captain without an association cannot vote.
  assert.deepEqual(await notVoted(), [
    ["Jan", "captain", "POL", "pl1@example.com"],
    ["Olha", "captain", "UKR", "ua2@example.com"],
    ["Taras", "developer", "UKR", "ua1@example.com"],
    ["Luis", "organizer", "ESP", null],
    ["Ana", "streamer", "ESP", "es1@example.com"],
  ]);
  assert.equal(added.body.not_voted.length, 5);

  await vote(USERS.streamer, ["jp1", "jp2", "lv1", "ua1", "pl1"]);
  await vote(USERS.captainPl, BALLOT);
  assert.deepEqual((await notVoted()).map((row) => row[0]), ["Olha", "Taras", "Luis"]);

  // One vote is enough for all captains of the association.
  await call("DELETE /golden-meeple/:year/voters/:id", USERS.admin, { id: String(added.body.voters.find((row) => row.player_id === "ua1").id) });
  assert.deepEqual((await notVoted()).map((row) => row[0]), ["Olha", "Taras", "Luis"]);
  await vote(USERS.captainUa, BALLOT);
  assert.deepEqual((await notVoted()).map((row) => row[0]), ["Luis"]);
  assert.ok(!JSON.stringify((await call("GET /public/golden-meeple/:year", null)).body).includes("@example.com"));
});

test("after the deadline the ballot is read-only", async (t) => {
  const { vote, view, clock } = await createApi(t);
  await vote(USERS.captainUa, BALLOT);
  clock.now = CLOSED;
  assert.equal((await vote(USERS.captainUa, ["jp2", "jp1", "lv1", "es1", "es2"])).status, 409);
  assert.deepEqual((await view(USERS.captainUa)).ballot.vote.player_ids, BALLOT);
});

test("the player list is public and leaves out deleted profiles", async (t) => {
  const { call } = await createApi(t);
  const { body } = await call("GET /public/golden-meeple/:year/players");
  assert.ok(!body.players.some((player) => player.id === "gone"));
  assert.deepEqual(body.players.find((player) => player.id === "jp2"), { id: "jp2", name: "Ken Ito", association_id: "JPN" });
  assert.equal(body.players.find((player) => player.id === "es2").association_id, "ESP");
});

test("the tables refuse a broken vote", async (t) => {
  const { db } = await createApi(t);
  const insert = (columns, values) => exec(db, `
    INSERT INTO golden_meeple_votes (award_year, ${columns}, place_1_player_id, place_2_player_id, place_3_player_id, place_4_player_id, place_5_player_id)
    VALUES (2026, ${values})
  `);
  await assert.rejects(insert("association_id", "'UKR', 'a', 'b', 'c', 'd', 'a'"));
  await assert.rejects(insert("association_id, voter_id", "'UKR', 1, 'a', 'b', 'c', 'd', 'e'"));
  await assert.rejects(insert("association_id", "NULL, 'a', 'b', 'c', 'd', 'e'"));
  await insert("association_id", "'UKR', 'a', 'b', 'c', 'd', 'e'");
  await assert.rejects(insert("association_id", "'ukr', 'a', 'b', 'c', 'd', 'e'"));
  // The same tables serve the next years.
  await exec(db, `
    INSERT INTO golden_meeple_votes (award_year, association_id, place_1_player_id, place_2_player_id, place_3_player_id, place_4_player_id, place_5_player_id)
    VALUES (2027, 'UKR', 'a', 'b', 'c', 'd', 'e')
  `);
});
