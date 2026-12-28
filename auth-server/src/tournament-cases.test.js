import assert from "node:assert/strict";
import test from "node:test";
import sqlite3 from "sqlite3";
import {
  MATCH_CASE_CHOICES,
  NON_MATCH_CASE_CHOICES,
  caseAuditEntry,
  caseChangesAfterComment,
  createOrAppendTournamentCase,
  ensureTournamentCasesSchema,
  loadActiveMatchCases,
  normalizeCaseChoice,
  normalizeCaseDetails,
  createCaseCommentAdapter,
  registerTournamentCaseRoutes,
} from "./tournament-cases.js";
import { ensureCommentsSchema, registerCommentRoutes } from "./comments.js";

function exec(db, sql) {
  return new Promise((resolve, reject) => {
    db.exec(sql, (error) => (error ? reject(error) : resolve()));
  });
}

function run(db, sql, params = []) {
  return new Promise((resolve, reject) => {
    db.run(sql, params, function onRun(error) {
      if (error) reject(error);
      else resolve(this);
    });
  });
}

function all(db, sql, params = []) {
  return new Promise((resolve, reject) => {
    db.all(sql, params, (error, rows) => (error ? reject(error) : resolve(rows || [])));
  });
}

const BASE_TABLES_SQL = `
  PRAGMA foreign_keys = ON;
  CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT);
  CREATE TABLE profiles (id TEXT PRIMARY KEY, bga_nickname TEXT, name TEXT, avatar TEXT);
  CREATE TABLE matches (id TEXT PRIMARY KEY);
  CREATE TABLE duels (id TEXT PRIMARY KEY, match_id TEXT, status TEXT, time_utc TEXT, player_1_id TEXT, player_2_id TEXT);
  CREATE TABLE tournaments (id TEXT PRIMARY KEY, name TEXT, short_title TEXT);
  CREATE TABLE challenge_periods (id TEXT PRIMARY KEY, name TEXT, short_name TEXT);
  INSERT INTO users (id) VALUES (1);
  INSERT INTO profiles (id) VALUES ('reporter'), ('other');
  INSERT INTO duels (id) VALUES ('duel-1');
  INSERT INTO tournaments (id) VALUES ('CCL-2027');
`;

async function openDatabase(t) {
  const db = new sqlite3.Database(":memory:");
  t.after(() => new Promise((resolve) => db.close(resolve)));
  await exec(db, BASE_TABLES_SQL);
  return db;
}

async function createDatabase(t) {
  const db = await openDatabase(t);
  await ensureTournamentCasesSchema(db);
  await ensureCommentsSchema(db);
  return db;
}

const columnNames = async (db) => new Set((await all(db, "PRAGMA table_info(cases)")).map((column) => column.name));

test("creates cases with details and reported_player_id, without subject", async (t) => {
  const db = await createDatabase(t);
  const names = await columnNames(db);
  [
    "case_type", "category", "status", "priority", "details",
    "submitted_by_user_id", "submitted_by_player_id", "responsible_user_id", "reported_player_id",
    "match_id", "duel_id", "tournament_id", "challenge_period_id",
    "related_entity_type", "related_entity_id", "resolution", "resolved_at", "deleted_at",
  ].forEach((name) => assert.equal(names.has(name), true, `missing ${name}`));
  assert.equal(names.has("subject"), false);

  [
    "waiting_on", "waiting_since", "resolution_code", "resolved_by_user_id", "first_response_at", "closed_at", "reopened_count",
  ].forEach((name) => assert.equal(names.has(name), true, `missing ${name}`));

  await run(db, "INSERT INTO cases (case_type, details, submitted_by_player_id) VALUES ('feedback', 'Nice', 'reporter')");
  await run(db, "INSERT INTO cases (case_type, status, waiting_on, submitted_by_player_id) VALUES ('problem', 'waiting', 'reporter', 'reporter')");
  // Waiting says whom it waits for; no other status does.
  await assert.rejects(
    run(db, "INSERT INTO cases (case_type, status, submitted_by_player_id) VALUES ('problem', 'waiting', 'reporter')"),
    /CHECK constraint failed/
  );
  await assert.rejects(
    run(db, "INSERT INTO cases (case_type, status, waiting_on, submitted_by_player_id) VALUES ('problem', 'open', 'reporter', 'reporter')"),
    /CHECK constraint failed/
  );
  await assert.rejects(
    run(db, "INSERT INTO cases (case_type, status, resolution_code, submitted_by_player_id) VALUES ('problem', 'closed', 'lost', 'reporter')"),
    /CHECK constraint failed/
  );
  await assert.rejects(
    run(db, "INSERT INTO cases (case_type, submitted_by_player_id) VALUES ('praise', 'reporter')"),
    /CHECK constraint failed/
  );
});

test("rebuilds the first version of the table, dropping subject and keeping reported_player_id", async (t) => {
  const db = await openDatabase(t);
  await exec(db, `
    CREATE TABLE tournament_cases (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      case_type TEXT NOT NULL DEFAULT 'problem',
      category TEXT,
      status TEXT NOT NULL DEFAULT 'open',
      priority TEXT NOT NULL DEFAULT 'normal',
      subject TEXT NOT NULL,
      details TEXT NOT NULL DEFAULT '',
      submitted_by_user_id INTEGER,
      submitted_by_player_id TEXT NOT NULL,
      responsible_user_id INTEGER,
      reported_player_id TEXT,
      match_id TEXT,
      duel_id TEXT,
      tournament_id TEXT,
      challenge_period_id TEXT,
      related_entity_type TEXT,
      related_entity_id TEXT,
      resolution TEXT,
      resolved_at TEXT,
      deleted_at TEXT,
      created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
      updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
      FOREIGN KEY (reported_player_id) REFERENCES profiles(id) ON DELETE SET NULL,
      CHECK (case_type IN ('complaint', 'problem', 'request', 'other'))
    );
    INSERT INTO tournament_cases (id, case_type, category, subject, details, submitted_by_player_id, reported_player_id, duel_id, created_at)
      VALUES (7, 'complaint', 'no_show', 'No-show report: other vs reporter', 'Did not show up', 'reporter', 'other', 'duel-1', '2026-11-01 10:00:00');
    CREATE TRIGGER trg_matches_sync_references_after_id_update AFTER UPDATE OF id ON matches
    BEGIN UPDATE tournament_cases SET match_id = NEW.id WHERE match_id = OLD.id; END;
  `);

  await ensureTournamentCasesSchema(db);
  await ensureTournamentCasesSchema(db); // a second start changes nothing

  const names = await columnNames(db);
  assert.equal(names.has("subject"), false);
  const rows = await all(db, "SELECT * FROM cases");
  assert.equal(rows.length, 1);
  assert.equal(rows[0].id, 7);
  assert.equal(rows[0].reported_player_id, "other");
  assert.equal(rows[0].details, "Did not show up");
  assert.equal(rows[0].duel_id, "duel-1");
  assert.equal(rows[0].created_at, "2026-11-01 10:00:00");
  // The match id sync trigger is re-created by ensureMatchIdReferenceSync after the schema.
  assert.deepEqual(await all(db, "SELECT name FROM sqlite_master WHERE type = 'trigger'"), []);
  const indexes = (await all(db, "PRAGMA index_list(cases)")).map((index) => index.name);
  assert.ok(indexes.includes("idx_cases_duel"));
  // New ids continue after the copied ones.
  const insert = await run(db, "INSERT INTO cases (case_type, submitted_by_player_id) VALUES ('feedback', 'reporter')");
  assert.equal(insert.lastID, 8);
});

test("adds reported_player_id back to a table that was rebuilt without it", async (t) => {
  const db = await openDatabase(t);
  await exec(db, `
    CREATE TABLE tournament_cases (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      case_type TEXT NOT NULL DEFAULT 'problem',
      category TEXT,
      status TEXT NOT NULL DEFAULT 'open',
      priority TEXT NOT NULL DEFAULT 'normal',
      details TEXT NOT NULL DEFAULT '',
      submitted_by_user_id INTEGER,
      submitted_by_player_id TEXT NOT NULL,
      responsible_user_id INTEGER,
      match_id TEXT,
      duel_id TEXT,
      tournament_id TEXT,
      challenge_period_id TEXT,
      related_entity_type TEXT,
      related_entity_id TEXT,
      resolution TEXT,
      resolved_at TEXT,
      deleted_at TEXT,
      created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
      updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
      CHECK (case_type IN ('problem', 'complaint', 'request', 'feedback', 'other'))
    );
    INSERT INTO tournament_cases (id, case_type, category, details, submitted_by_player_id)
      VALUES (3, 'problem', 'not_played', 'Player other did not show up', 'reporter');
  `);
  await ensureTournamentCasesSchema(db);
  assert.equal((await columnNames(db)).has("reported_player_id"), true);
  const [row] = await all(db, "SELECT * FROM cases");
  assert.equal(row.id, 3);
  assert.equal(row.reported_player_id, null);
  assert.equal(row.details, "Player other did not show up");
});

test("lets submitted_by_player_id be empty in a table that required it, keeping the rows", async (t) => {
  const db = await createDatabase(t);
  const [{ sql }] = await all(db, "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = 'cases'");
  const required = sql.replace("submitted_by_player_id TEXT,", "submitted_by_player_id TEXT NOT NULL,");
  assert.notEqual(required, sql);
  await exec(db, `
    DROP TABLE cases;
    ${required};
    INSERT INTO cases (id, case_type, status, details, submitted_by_player_id, resolution_code, reopened_count)
      VALUES (12, 'feedback', 'closed', 'Kept', 'reporter', 'answered', 2);
  `);
  await ensureTournamentCasesSchema(db);
  await ensureTournamentCasesSchema(db); // a second start changes nothing
  const column = (await all(db, "PRAGMA table_info(cases)")).find((entry) => entry.name === "submitted_by_player_id");
  assert.equal(column.notnull, 0);
  assert.deepEqual(
    await all(db, "SELECT id, status, details, submitted_by_player_id, resolution_code, reopened_count FROM cases"),
    [{ id: 12, status: "closed", details: "Kept", submitted_by_player_id: "reporter", resolution_code: "answered", reopened_count: 2 }]
  );
  const insert = await run(db, "INSERT INTO cases (case_type, submitted_by_user_id) VALUES ('feedback', 1)");
  assert.equal(insert.lastID, 13);
});

test("a player's open case on a duel takes new details of the same category as a comment", async (t) => {
  const db = await createDatabase(t);
  const base = {
    case_type: "problem", category: "scheduling", submitted_by_user_id: 1,
    submitted_by_player_id: "reporter", duel_id: "duel-1", tournament_id: "CCL-2027",
  };
  const first = await createOrAppendTournamentCase(db, { ...base, details: "No answer" });
  assert.equal(first.appended, false);
  assert.equal(first.case.status, "open");

  const second = await createOrAppendTournamentCase(db, { ...base, details: "Still no answer" });
  assert.equal(second.appended, true);
  assert.equal(second.case.id, first.case.id);
  assert.equal(second.case.details, "No answer");
  assert.equal(second.comment.body, "Still no answer");
  assert.deepEqual(
    await all(db, "SELECT visibility, author_role, author_user_id, author_player_id, body FROM comments WHERE entity_id = ?", [String(first.case.id)]),
    [{ visibility: "public", author_role: "reporter", author_user_id: 1, author_player_id: "reporter", body: "Still no answer" }]
  );
  const entry = caseAuditEntry(second);
  assert.equal(entry.event_type, "tournament_case.updated");
  assert.deepEqual(entry.changes.comment, { old: null, new: "Still no answer" });
  assert.equal(entry.metadata.comment_id, second.comment.id);

  // A case that waited for the reporter goes back to the admins.
  await run(db, "UPDATE cases SET status = 'waiting', waiting_on = 'reporter', waiting_since = '2026-12-01 10:00:00' WHERE id = ?", [first.case.id]);
  const answered = await createOrAppendTournamentCase(db, { ...base, details: "Here is my answer" });
  assert.equal(answered.case.status, "in_progress");
  assert.equal(answered.case.waiting_on, null);
  assert.deepEqual(caseAuditEntry(answered).changes.status, { old: "waiting", new: "in_progress" });

  // Another category, or a closed case, starts a new case.
  const other = await createOrAppendTournamentCase(db, { ...base, category: "result_dispute", details: "Wrong" });
  assert.notEqual(other.case.id, first.case.id);
  await run(db, "UPDATE cases SET status = 'resolved' WHERE id = ?", [first.case.id]);
  const third = await createOrAppendTournamentCase(db, { ...base, details: "Again" });
  assert.equal(third.appended, false);

  // Cases without a duel are never merged.
  const rules = { case_type: "request", category: "general", submitted_by_player_id: "reporter", tournament_id: "CCL-2027" };
  const a = await createOrAppendTournamentCase(db, { ...rules, details: "Q1" });
  const b = await createOrAppendTournamentCase(db, { ...rules, details: "Q2" });
  assert.notEqual(a.case.id, b.case.id);
});

test("case choices and details are validated", () => {
  assert.deepEqual(normalizeCaseChoice({ case_type: "Feedback" }, NON_MATCH_CASE_CHOICES), { case_type: "feedback", category: null });
  assert.deepEqual(
    normalizeCaseChoice({ case_type: "complaint", category: "conduct" }, NON_MATCH_CASE_CHOICES),
    { case_type: "complaint", category: "conduct" }
  );
  assert.ok(normalizeCaseChoice({ case_type: "problem", category: "scheduling" }, NON_MATCH_CASE_CHOICES).error);
  assert.ok(normalizeCaseChoice({ case_type: "problem", category: "scheduling" }, MATCH_CASE_CHOICES).case_type);
  assert.ok(normalizeCaseChoice({ case_type: "complaint", category: "no_show" }, MATCH_CASE_CHOICES).error);
  assert.ok(normalizeCaseChoice({}, NON_MATCH_CASE_CHOICES).error);
  assert.equal(normalizeCaseDetails("  text ").value, "text");
  assert.ok(normalizeCaseDetails(" ").error);
  assert.ok(normalizeCaseDetails("x".repeat(5001)).error);
});

function createApi(db, { now = () => new Date() } = {}) {
  const routes = new Map();
  const app = {
    get: (routePath, ...handlers) => routes.set(`GET ${routePath}`, handlers.at(-1)),
    post: (routePath, ...handlers) => routes.set(`POST ${routePath}`, handlers.at(-1)),
    patch: (routePath, ...handlers) => routes.set(`PATCH ${routePath}`, handlers.at(-1)),
    delete: (routePath, ...handlers) => routes.set(`DELETE ${routePath}`, handlers.at(-1)),
  };
  const audit = [];
  const logAuditEvent = (entry, done) => {
    audit.push(entry);
    done();
  };
  registerTournamentCaseRoutes(app, { db, requireAuthenticated: () => {}, logAuditEvent, logger: { error() {} }, now });
  registerCommentRoutes(app, {
    db,
    adapters: { tournament_case: createCaseCommentAdapter({ now }) },
    requireAuthenticated: () => {},
    logAuditEvent,
    logger: { error() {} },
    now,
  });
  const call = async (route, { user = null, params = {}, body = {}, query = {} } = {}) => {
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
    await routes.get(route)({ user, params, body, query }, res);
    return result;
  };
  return { call, audit };
}

test("POST /tournaments/:tournamentId/cases sends a case from the Rules page", async (t) => {
  const db = await createDatabase(t);
  const api = createApi(db);
  const user = { id: 1, player_id: "reporter" };
  const route = "POST /tournaments/:tournamentId/cases";

  const sent = await api.call(route, {
    user,
    params: { tournamentId: "ccl-2027" },
    body: { case_type: "request", category: "general", details: "When is the draw?" },
  });
  assert.equal(sent.status, 201, JSON.stringify(sent.body));
  assert.equal(sent.body.case.tournament_id, "CCL-2027");
  assert.equal(sent.body.case.duel_id, null);
  assert.equal(sent.body.case.type_label, "Request");
  assert.equal(api.audit.at(-1).event_type, "tournament_case.created");
  const [row] = await all(db, "SELECT * FROM cases");
  assert.equal(row.submitted_by_user_id, 1);
  assert.equal(row.details, "When is the draw?");

  const feedback = await api.call(route, { user, params: { tournamentId: "CCL-2027" }, body: { case_type: "feedback", details: "Great" } });
  assert.equal(feedback.status, 201);
  assert.equal(feedback.body.case.category, null);

  const matchCategory = await api.call(route, {
    user, params: { tournamentId: "CCL-2027" }, body: { case_type: "problem", category: "scheduling", details: "x" },
  });
  assert.equal(matchCategory.status, 400);
  const empty = await api.call(route, { user, params: { tournamentId: "CCL-2027" }, body: { case_type: "feedback", details: " " } });
  assert.equal(empty.status, 400);
  const missing = await api.call(route, { user, params: { tournamentId: "NOPE" }, body: { case_type: "feedback", details: "x" } });
  assert.equal(missing.status, 404);
  const noProfile = await api.call(route, { user: { id: 1 }, params: { tournamentId: "CCL-2027" }, body: { case_type: "feedback", details: "x" } });
  assert.equal(noProfile.status, 403);
});

test("global admins close cases with a code; admins soft-delete cases of their tournaments", async (t) => {
  const db = await createDatabase(t);
  await exec(db, `
    CREATE TABLE tournament_access_users (tournament_entity_type TEXT, tournament_id TEXT, user_id INTEGER, role TEXT);
    INSERT INTO users (id) VALUES (2), (3);
    INSERT INTO tournaments (id) VALUES ('OTHER');
    INSERT INTO tournament_access_users VALUES ('tournament', 'ccl-2027', 2, 'Admin');
    INSERT INTO cases (case_type, category, details, submitted_by_player_id, tournament_id)
      VALUES ('request', 'general', 'a', 'reporter', 'CCL-2027'),
             ('request', 'general', 'b', 'reporter', 'OTHER'),
             ('feedback', NULL, 'c', 'reporter', NULL);
  `);
  const api = createApi(db);
  const tournamentAdmin = { id: 2 };
  const globalAdmin = { id: 3, admin: 1 };
  const close = "POST /tournament-cases/:caseId/close";
  const remove = "DELETE /tournament-cases/:caseId";

  assert.equal((await api.call(close, { user: { id: 1, player_id: "reporter" }, params: { caseId: "1" } })).status, 403);
  assert.equal((await api.call(close, { user: tournamentAdmin, params: { caseId: "2" } })).status, 403);
  assert.equal((await api.call(remove, { user: tournamentAdmin, params: { caseId: "3" } })).status, 403);
  assert.equal((await api.call(close, { user: tournamentAdmin, params: { caseId: "x" } })).status, 400);
  // Close is for global admins, with the reason as a code.
  assert.equal((await api.call(close, { user: tournamentAdmin, params: { caseId: "1" }, body: { resolution_code: "duplicate" } })).status, 403);
  assert.equal((await api.call(close, { user: globalAdmin, params: { caseId: "1" } })).status, 400);
  assert.equal((await api.call(close, { user: globalAdmin, params: { caseId: "1" }, body: { resolution_code: "fixed" } })).status, 400);

  const closed = await api.call(close, { user: globalAdmin, params: { caseId: "1" }, body: { resolution_code: "duplicate" } });
  assert.equal(closed.status, 200, JSON.stringify(closed.body));
  assert.equal(closed.body.case.status, "closed");
  assert.equal(closed.body.case.resolution_code, "duplicate");
  assert.equal(closed.body.case.resolution_code_label, "Duplicate");
  assert.equal(closed.body.case.resolved_by, "agent");
  assert.ok(closed.body.case.closed_at);
  assert.equal(api.audit.at(-1).event_type, "tournament_case.updated");
  assert.deepEqual(api.audit.at(-1).changes.status, { old: "open", new: "closed" });

  const deleted = await api.call(remove, { user: globalAdmin, params: { caseId: "3" } });
  assert.equal(deleted.status, 200);
  assert.equal(api.audit.at(-1).event_type, "tournament_case.deleted");
  const [row] = await all(db, "SELECT deleted_at FROM cases WHERE id = 3");
  assert.ok(row.deleted_at);
  assert.equal((await api.call(remove, { user: globalAdmin, params: { caseId: "3" } })).status, 404);
  assert.equal((await api.call(close, { user: globalAdmin, params: { caseId: "3" } })).status, 404);
});

test("POST /fantasy/:leagueId/cases sends feedback about a Fantasy league; its admins manage it", async (t) => {
  const db = await createDatabase(t);
  await exec(db, `
    CREATE TABLE fantasy_leagues (id TEXT PRIMARY KEY COLLATE NOCASE, tournament_id TEXT, name TEXT);
    CREATE TABLE fantasy_league_admins (league_id TEXT, user_id INTEGER);
    CREATE TABLE tournament_access_users (tournament_entity_type TEXT, tournament_id TEXT, user_id INTEGER, role TEXT);
    INSERT INTO users (id) VALUES (2), (3);
    INSERT INTO fantasy_leagues VALUES ('CCL-2027-Q', 'CCL-2027', 'Fantasy CCL 2027'), ('OTHER-F', 'CCL-2027', 'Other');
    INSERT INTO fantasy_league_admins VALUES ('ccl-2027-q', 2);
    INSERT INTO tournament_access_users VALUES ('tournament', 'CCL-2027', 3, 'admin');
  `);
  const api = createApi(db);
  const user = { id: 1, player_id: "reporter" };
  const route = "POST /fantasy/:leagueId/cases";

  const sent = await api.call(route, { user, params: { leagueId: "ccl-2027-q" }, body: { details: "Show the price history" } });
  assert.equal(sent.status, 201, JSON.stringify(sent.body));
  assert.equal(sent.body.case.case_type, "feedback");
  assert.equal(sent.body.case.category, null);
  assert.equal(sent.body.case.tournament_id, null);
  assert.equal(sent.body.case.related_entity_type, "fantasy_league");
  assert.equal(sent.body.case.related_entity_id, "CCL-2027-Q");
  assert.equal(api.audit.at(-1).metadata.fantasy_league_id, "CCL-2027-Q");

  const complaint = await api.call(route, {
    user, params: { leagueId: "CCL-2027-Q" }, body: { case_type: "complaint", category: "conduct", details: "x" },
  });
  assert.equal(complaint.status, 400);
  assert.equal((await api.call(route, { user, params: { leagueId: "CCL-2027-Q" }, body: { details: " " } })).status, 400);
  assert.equal((await api.call(route, { user, params: { leagueId: "NOPE" }, body: { details: "x" } })).status, 404);

  // A user without a linked BGA profile sends feedback too: admins see the name of their account, and they
  // open the case themselves.
  await run(db, "INSERT INTO users (id, name) VALUES (7, 'Google Name')");
  const unlinked = await api.call(route, { user: { id: 7 }, params: { leagueId: "CCL-2027-Q" }, body: { details: "No BGA profile" } });
  assert.equal(unlinked.status, 201, JSON.stringify(unlinked.body));
  const [stored] = await all(db, "SELECT submitted_by_user_id, submitted_by_player_id FROM cases WHERE id = ?", [unlinked.body.case.id]);
  assert.deepEqual(stored, { submitted_by_user_id: 7, submitted_by_player_id: null });
  const view = "GET /tournament-cases/:caseId";
  const asAdmin = await api.call(view, { user: { id: 2 }, params: { caseId: String(unlinked.body.case.id) } });
  assert.deepEqual(asAdmin.body.case.submitted_by, { id: null, name: "Google Name" });
  const asReporter = await api.call(view, { user: { id: 7 }, params: { caseId: String(unlinked.body.case.id) } });
  assert.equal(asReporter.body.viewer_role, "reporter");
  assert.equal((await api.call(view, { user: { id: 8 }, params: { caseId: String(unlinked.body.case.id) } })).status, 404);

  const other = await api.call(route, { user, params: { leagueId: "OTHER-F" }, body: { details: "Other league" } });
  const close = "POST /tournament-cases/:caseId/close";
  const caseParams = (result) => ({ caseId: String(result.body.case.id) });
  // The admins of the league's CCL tournament and of another league do not manage it.
  assert.equal((await api.call(close, { user: { id: 3 }, params: caseParams(sent) })).status, 403);
  assert.equal((await api.call(close, { user: { id: 2 }, params: caseParams(other) })).status, 403);
  // Its league admin manages it (Take), but only a global admin closes it.
  assert.equal((await api.call(close, { user: { id: 2 }, params: caseParams(sent), body: { resolution_code: "no_action" } })).status, 403);
  const taken = await api.call("PATCH /tournament-cases/:caseId", { user: { id: 2 }, params: caseParams(sent), body: { status: "in_progress" } });
  assert.equal(taken.status, 200, JSON.stringify(taken.body));
  assert.equal(taken.body.case.status, "in_progress");
  assert.equal(api.audit.at(-1).metadata.fantasy_league_id, "CCL-2027-Q");

  // Only a global admin deletes a Fantasy league case.
  const remove = "DELETE /tournament-cases/:caseId";
  assert.equal((await api.call(remove, { user: { id: 2 }, params: caseParams(sent) })).status, 403);
  assert.equal((await api.call(remove, { user: { id: 9, admin: 1 }, params: caseParams(sent) })).status, 200);
});

test("renames tournament_cases to cases, keeping ids and the id counter", async (t) => {
  const db = await openDatabase(t);
  await exec(db, `
    CREATE TABLE tournament_cases (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      case_type TEXT NOT NULL DEFAULT 'problem',
      category TEXT,
      status TEXT NOT NULL DEFAULT 'open',
      priority TEXT NOT NULL DEFAULT 'normal',
      details TEXT NOT NULL DEFAULT '',
      submitted_by_user_id INTEGER,
      submitted_by_player_id TEXT NOT NULL,
      responsible_user_id INTEGER,
      reported_player_id TEXT,
      match_id TEXT,
      duel_id TEXT,
      tournament_id TEXT,
      challenge_period_id TEXT,
      related_entity_type TEXT,
      related_entity_id TEXT,
      resolution TEXT,
      resolved_at TEXT,
      deleted_at TEXT,
      created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
      updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
      CHECK (case_type IN ('problem', 'complaint', 'request', 'feedback', 'other'))
    );
    CREATE INDEX idx_tournament_cases_duel ON tournament_cases(duel_id, created_at DESC);
    INSERT INTO tournament_cases (id, case_type, details, submitted_by_player_id) VALUES (4, 'feedback', 'a', 'reporter'), (5, 'feedback', 'b', 'reporter');
    DELETE FROM tournament_cases WHERE id = 5;
    CREATE TRIGGER trg_matches_sync_references_after_id_update AFTER UPDATE OF id ON matches
    BEGIN UPDATE tournament_cases SET match_id = NEW.id WHERE match_id = OLD.id; END;
  `);
  await ensureTournamentCasesSchema(db);
  await ensureTournamentCasesSchema(db); // a second start changes nothing

  const tables = (await all(db, "SELECT name FROM sqlite_master WHERE type = 'table' AND name LIKE '%cases%'")).map((row) => row.name);
  assert.deepEqual(tables, ["cases"]);
  assert.deepEqual(await all(db, "SELECT id, details FROM cases"), [{ id: 4, details: "a" }]);
  const indexes = (await all(db, "PRAGMA index_list(cases)")).map((index) => index.name);
  assert.ok(indexes.includes("idx_cases_duel"));
  assert.ok(!indexes.includes("idx_tournament_cases_duel"));
  // The trigger is re-created by ensureMatchIdReferenceSync with the new table name.
  assert.deepEqual(await all(db, "SELECT name FROM sqlite_master WHERE type = 'trigger'"), []);
  // The AUTOINCREMENT counter moved with the table: a deleted id is not reused.
  const insert = await run(db, "INSERT INTO cases (case_type, submitted_by_player_id) VALUES ('feedback', 'reporter')");
  assert.equal(insert.lastID, 6);
});

test("does not rename when both tournament_cases and cases exist", async (t) => {
  const db = await openDatabase(t);
  await exec(db, `
    CREATE TABLE tournament_cases (id INTEGER PRIMARY KEY);
    CREATE TABLE cases (id INTEGER PRIMARY KEY);
  `);
  await assert.rejects(ensureTournamentCasesSchema(db), /Both tournament_cases and cases exist/);
});

const NOW = new Date("2026-12-08T12:00:00.000Z");
const REPORTER = { id: 1, player_id: "reporter" };
const OPPONENT = { id: 4, player_id: "other" };
const ADMIN = { id: 2, name: "Admin" };
const GLOBAL_ADMIN = { id: 3, admin: 1 };
const STRANGER = { id: 5, player_id: "stranger" };

// A CCL-like case: the reporter's problem about duel-1 against "other"; user 2 administers CCL-2027.
async function createCaseDatabase(t) {
  const db = await createDatabase(t);
  await exec(db, `
    CREATE TABLE tournament_access_users (tournament_entity_type TEXT, tournament_id TEXT, user_id INTEGER, role TEXT);
    INSERT INTO users (id, name) VALUES (2, 'Admin Anna'), (3, 'Global'), (4, NULL), (5, NULL);
    INSERT INTO profiles (id, bga_nickname) VALUES ('stranger', 'Stranger');
    UPDATE profiles SET bga_nickname = 'Reporter' WHERE id = 'reporter';
    UPDATE profiles SET bga_nickname = 'Other' WHERE id = 'other';
    UPDATE tournaments SET name = 'CCL 2027' WHERE id = 'CCL-2027';
    UPDATE duels SET player_1_id = 'reporter', player_2_id = 'other', status = 'Error' WHERE id = 'duel-1';
    INSERT INTO tournament_access_users VALUES ('tournament', 'CCL-2027', 2, 'admin');
    INSERT INTO cases (id, case_type, category, details, submitted_by_user_id, submitted_by_player_id, duel_id, tournament_id, created_at, updated_at)
      VALUES (1, 'problem', 'not_played', 'Opponent did not answer', 1, 'reporter', 'duel-1', 'CCL-2027', '2026-12-01 10:00:00', '2026-12-01 10:00:00');
  `);
  return db;
}

const versionOf = async (db, id = 1) => (await all(db, "SELECT updated_at FROM cases WHERE id = ?", [id]))[0].updated_at;

test("GET /tournament-cases/:caseId shows the case to its reporter and admins only", async (t) => {
  const db = await createCaseDatabase(t);
  const api = createApi(db, { now: () => NOW });
  const route = "GET /tournament-cases/:caseId";
  const params = { caseId: "1" };

  const reporter = await api.call(route, { user: REPORTER, params });
  assert.equal(reporter.status, 200, JSON.stringify(reporter.body));
  assert.equal(reporter.body.viewer_role, "reporter");
  assert.equal(reporter.body.case.details, "Opponent did not answer");
  assert.equal(reporter.body.case.category_label, "Match was not played");
  assert.equal(reporter.body.case.tournament.name, "CCL 2027");
  assert.equal(reporter.body.case.submitted_by, null);
  assert.equal(reporter.body.case.counterparty_player_id, null);
  assert.equal(reporter.body.case.context_link, "/player-hub/tournaments?id=CCL-2027");
  assert.equal(reporter.body.case.page_link, "/player-hub/cases?id=1");
  assert.deepEqual(reporter.body.permissions, {
    can_manage: false, can_close: false, close_needs_code: false, can_delete: false, can_comment: true,
    comment_visibilities: ["public"], can_wait: false, waiting_options: [], resolve_codes: [], close_codes: [],
    can_mark_solved: false, can_accept_resolution: false, can_withdraw: true, can_reopen: false, reopen_until: null,
  });
  assert.equal(reporter.body.case.reopened_count, 0);
  assert.equal(reporter.body.case.waiting_on, null);
  assert.equal(reporter.body.case.first_response_at, null);

  const admin = await api.call(route, { user: ADMIN, params });
  assert.equal(admin.body.viewer_role, "agent");
  assert.equal(admin.body.case.submitted_by.name, "Reporter");
  assert.equal(admin.body.case.counterparty_player_id, "other");
  assert.deepEqual(admin.body.permissions.comment_visibilities, ["public", "counterparty", "internal"]);
  assert.equal(admin.body.permissions.can_manage, true);
  assert.equal(admin.body.permissions.can_wait, true);
  assert.deepEqual(admin.body.permissions.waiting_options, ["reporter", "counterparty", "external"]);
  assert.deepEqual(admin.body.permissions.resolve_codes.map((option) => option.code), ["fixed", "answered", "no_action", "rejected", "out_of_scope"]);
  assert.deepEqual(admin.body.permissions.close_codes, []);
  // Close and Delete on the case are for global admins only.
  assert.equal(admin.body.permissions.can_delete, false);
  assert.equal(admin.body.permissions.can_close, false);
  const globalView = await api.call(route, { user: GLOBAL_ADMIN, params });
  assert.equal(globalView.body.permissions.can_delete, true);
  assert.equal(globalView.body.permissions.can_close, true);
  assert.equal(globalView.body.permissions.close_needs_code, true);
  assert.deepEqual(globalView.body.permissions.close_codes.map((option) => option.code), ["duplicate", "no_action", "out_of_scope"]);
  assert.equal((await api.call(route, { user: GLOBAL_ADMIN, params })).body.viewer_role, "agent");

  // The opponent, before an admin asked them, and anyone else: as if the case did not exist.
  assert.equal((await api.call(route, { user: OPPONENT, params })).status, 404);
  assert.equal((await api.call(route, { user: STRANGER, params })).status, 404);
  assert.equal((await api.call(route, { user: REPORTER, params: { caseId: "99" } })).status, 404);
  assert.equal((await api.call(route, { user: REPORTER, params: { caseId: "x" } })).status, 400);
  await run(db, "UPDATE cases SET deleted_at = '2026-12-02' WHERE id = 1");
  assert.equal((await api.call(route, { user: ADMIN, params })).status, 404);
});

test("PATCH /tournament-cases/:caseId: Take, Resolve with a code, Close and Reopen by an admin", async (t) => {
  const db = await createCaseDatabase(t);
  const api = createApi(db, { now: () => NOW });
  const route = "PATCH /tournament-cases/:caseId";
  const params = { caseId: "1" };
  const patch = async (body, user = ADMIN) => api.call(route, { user, params, body: { expected_updated_at: await versionOf(db), ...body } });

  assert.equal((await patch({ status: "in_progress" }, REPORTER)).status, 403);
  assert.equal((await patch({ status: "waiting" })).status, 400);

  const taken = await patch({ status: "in_progress" });
  assert.equal(taken.status, 200, JSON.stringify(taken.body));
  assert.equal(taken.body.case.status, "in_progress");
  assert.equal(taken.body.case.responsible, "Admin Anna");
  assert.equal(api.audit.at(-1).event_type, "tournament_case.updated");
  assert.deepEqual(api.audit.at(-1).changes.responsible_user_id, { old: null, new: 2 });

  // A stale version is refused, and so is a resolution without text.
  const stale = await api.call(route, { user: ADMIN, params, body: { status: "resolved", resolution: "x", expected_updated_at: "2026-12-01 10:00:00" } });
  assert.equal(stale.status, 409);
  assert.equal(stale.body.code, "case_changed");
  assert.equal((await patch({ status: "resolved", resolution: "  ", resolution_code: "fixed" })).status, 400);
  assert.equal((await patch({ status: "open" })).status, 409);
  // Resolve needs one of the resolve codes; a closing code or none is refused.
  assert.equal((await patch({ status: "resolved", resolution: "Technical win" })).status, 400);
  assert.equal((await patch({ status: "resolved", resolution: "Technical win", resolution_code: "duplicate" })).status, 400);
  assert.equal((await patch({ resolution_code: "fixed" })).status, 400);
  // A tournament admin does not close.
  assert.equal((await patch({ status: "closed", resolution_code: "no_action" })).status, 403);

  const resolved = await patch({ status: "resolved", resolution: "Technical win to Reporter", resolution_code: "fixed" });
  assert.equal(resolved.status, 200, JSON.stringify(resolved.body));
  assert.equal(resolved.body.case.status, "resolved");
  assert.equal(resolved.body.case.resolution, "Technical win to Reporter");
  assert.equal(resolved.body.case.resolution_code, "fixed");
  assert.equal(resolved.body.case.resolution_code_label, "Resolved — action taken");
  assert.equal(resolved.body.case.resolved_by, "agent");
  assert.equal(resolved.body.case.resolved_at, "2026-12-08T12:00:00.000Z");
  assert.equal((await all(db, "SELECT resolved_by_user_id FROM cases WHERE id = 1"))[0].resolved_by_user_id, 2);

  // Another admin closing does not take the case over; a resolved case keeps its code.
  const globalView = await api.call("GET /tournament-cases/:caseId", { user: GLOBAL_ADMIN, params });
  assert.equal(globalView.body.permissions.close_needs_code, false);
  const closed = await patch({ status: "closed" }, GLOBAL_ADMIN);
  assert.equal(closed.status, 200, JSON.stringify(closed.body));
  assert.equal(closed.body.case.status, "closed");
  assert.equal(closed.body.case.resolution_code, "fixed");
  assert.equal(closed.body.case.resolved_at, "2026-12-08T12:00:00.000Z");
  assert.equal(closed.body.case.closed_at, "2026-12-08T12:00:00.000Z");
  assert.equal(closed.body.case.responsible, "Admin Anna");

  const reopened = await patch({ status: "in_progress" });
  assert.equal(reopened.body.case.status, "in_progress");
  assert.equal(reopened.body.case.resolved_at, null);
  assert.equal(reopened.body.case.closed_at, null);
  assert.equal(reopened.body.case.resolution_code, null);
  assert.equal(reopened.body.case.reopened_count, 1);
  assert.equal(reopened.body.case.resolution, "Technical win to Reporter");
});

test("the reporter withdraws an active case and reopens a resolved one within 7 days", async (t) => {
  const db = await createCaseDatabase(t);
  let now = NOW;
  const api = createApi(db, { now: () => now });
  const params = { caseId: "1" };
  const action = async (name, body, user = REPORTER) => api.call(`POST /tournament-cases/:caseId/${name}`, {
    user, params, body: { expected_updated_at: await versionOf(db), ...body },
  });
  const publicComments = async () => (await api.call("GET /comments", {
    user: REPORTER, query: { entity_type: "tournament_case", entity_id: "1" },
  })).body.comments.map((comment) => [comment.author.role, comment.body]);

  assert.equal((await action("withdraw", {}, ADMIN)).status, 403);
  assert.equal((await action("withdraw", {}, STRANGER)).status, 404);
  assert.equal((await action("reopen", { explanation: "Why" })).status, 409);

  const withdrawn = await action("withdraw", { reason: "We played" });
  assert.equal(withdrawn.status, 200, JSON.stringify(withdrawn.body));
  assert.equal(withdrawn.body.case.status, "closed");
  assert.equal(withdrawn.body.case.resolution_code, "withdrawn");
  assert.equal(withdrawn.body.case.resolved_by, "reporter");
  assert.equal(withdrawn.body.case.closed_at, "2026-12-08T12:00:00.000Z");
  assert.equal(withdrawn.body.permissions.can_withdraw, false);
  assert.equal(withdrawn.body.permissions.can_comment, false);
  assert.equal(api.audit.at(-1).event_type, "tournament_case.withdrawn");
  assert.deepEqual(await publicComments(), [["system", "Withdrawn by reporter.\n\nReason: We played"]]);
  assert.equal((await action("withdraw", {})).status, 409);

  // An admin reopens and resolves it; the reporter may reopen it until resolved_at + 7 days.
  await api.call("PATCH /tournament-cases/:caseId", { user: ADMIN, params, body: { status: "in_progress" } });
  await api.call("PATCH /tournament-cases/:caseId", {
    user: ADMIN, params, body: { status: "resolved", resolution: "Replay", resolution_code: "fixed" },
  });
  const view = await api.call("GET /tournament-cases/:caseId", { user: REPORTER, params });
  assert.equal(view.body.case.reopened_count, 1);
  assert.equal(view.body.permissions.can_reopen, true);
  assert.equal(view.body.permissions.can_accept_resolution, true);
  assert.equal(view.body.permissions.reopen_until, "2026-12-15T12:00:00.000Z");

  assert.equal((await action("reopen", { explanation: " " })).status, 400);
  now = new Date("2026-12-15T12:00:01.000Z");
  const late = await action("reopen", { explanation: "Not fair" });
  assert.equal(late.status, 403);
  assert.equal(late.body.code, "reopen_period_ended");

  now = new Date("2026-12-15T11:00:00.000Z");
  const reopened = await action("reopen", { explanation: "The replay never happened" });
  assert.equal(reopened.status, 200, JSON.stringify(reopened.body));
  assert.equal(reopened.body.case.status, "in_progress");
  assert.equal(reopened.body.case.resolved_at, null);
  assert.equal(reopened.body.case.resolution_code, null);
  assert.equal(reopened.body.case.reopened_count, 2);
  assert.equal(reopened.body.case.responsible, "Admin Anna");
  assert.equal(api.audit.at(-1).event_type, "tournament_case.reopened");
  assert.deepEqual((await publicComments()).at(-1), ["reporter", "The replay never happened"]);
});

test("case comments: the reporter and admins write public ones, the other side only its thread", async (t) => {
  const db = await createCaseDatabase(t);
  const api = createApi(db, { now: () => NOW });
  const entity = { entity_type: "tournament_case", entity_id: "1" };
  const post = (user, body, visibility) => api.call("POST /comments", { user, body: { ...entity, body, visibility } });
  const list = (user) => api.call("GET /comments", { user, query: entity });
  const caseView = (user) => api.call("GET /tournament-cases/:caseId", { user, params: { caseId: "1" } });

  const before = await versionOf(db);
  const reporterComment = await post(REPORTER, "Here is the screenshot link");
  assert.equal(reporterComment.status, 201, JSON.stringify(reporterComment.body));
  assert.equal(reporterComment.body.comment.author.role, "reporter");
  assert.equal(reporterComment.body.comment.author.name, "Reporter");
  assert.notEqual(await versionOf(db), before, "a comment changes the case version");
  assert.equal(api.audit.at(-1).event_type, "comment.created");
  assert.equal(api.audit.at(-1).metadata.case_id, 1);

  // Admins write internal notes, which only admins read; the reporter cannot write there or in the
  // thread with the other side. A note does not take the case.
  assert.equal((await post(ADMIN, "Note", "internal")).status, 201);
  assert.equal((await caseView(ADMIN)).body.case.status, "open");
  assert.equal((await post(REPORTER, "Psst", "internal")).status, 403);
  assert.equal((await post(REPORTER, "Psst", "counterparty")).status, 403);
  assert.equal((await post(OPPONENT, "Hi", "counterparty")).status, 404);
  assert.equal((await post(STRANGER, "Hi")).status, 404);
  assert.equal((await post(REPORTER, " ")).status, 400);

  // The first public answer of an admin takes the case.
  assert.equal((await post(ADMIN, "We are checking the games")).body.comment.author.role, "agent");
  const taken = (await caseView(ADMIN)).body.case;
  assert.equal(taken.status, "in_progress");
  assert.equal(taken.responsible, "Admin Anna");
  assert.ok(taken.first_response_at);
  assert.equal(api.audit.at(-2).event_type, "tournament_case.updated");
  assert.deepEqual(api.audit.at(-2).changes.status, { old: "open", new: "in_progress" });
  const asked = await post(ADMIN, "Did you play this match?", "counterparty");
  assert.equal(asked.status, 201);

  // Now the other side opens the case: no reporter text, no reporter comments, only their thread.
  const opponentView = await caseView(OPPONENT);
  assert.equal(opponentView.status, 200);
  assert.equal(opponentView.body.viewer_role, "counterparty");
  assert.equal(opponentView.body.case.details, null);
  // The match is shown to the other side: they play in it.
  assert.deepEqual(opponentView.body.case.duel.player_1, { id: "reporter", name: "Reporter" });
  assert.deepEqual(opponentView.body.case.duel.player_2, { id: "other", name: "Other" });
  assert.deepEqual(opponentView.body.permissions.comment_visibilities, ["counterparty"]);
  const reply = await post(OPPONENT, "Yes, we played on BGA", "counterparty");
  assert.equal(reply.status, 201);
  assert.equal(reply.body.comment.author.role, "counterparty");
  assert.equal((await post(OPPONENT, "Public?", "public")).status, 403);

  const opponentComments = (await list(OPPONENT)).body.comments.map((comment) => comment.body);
  assert.deepEqual(opponentComments, ["Did you play this match?", "Yes, we played on BGA"]);
  const reporterComments = (await list(REPORTER)).body.comments.map((comment) => comment.body);
  assert.deepEqual(reporterComments, ["Here is the screenshot link", "We are checking the games"]);
  assert.equal((await list(ADMIN)).body.comments.length, 5);
  assert.equal((await list(STRANGER)).status, 404);

  // A closed case takes no more comments from the reporter or the other side.
  await api.call("PATCH /tournament-cases/:caseId", {
    user: GLOBAL_ADMIN, params: { caseId: "1" }, body: { status: "closed", resolution_code: "no_action" },
  });
  assert.equal((await post(REPORTER, "One more thing")).status, 403);
  assert.equal((await post(OPPONENT, "And me", "counterparty")).status, 403);
  assert.equal((await post(ADMIN, "Closing note")).status, 201);
});

test("the other side of a reported player opens the case once it has a resolution", async (t) => {
  const db = await createCaseDatabase(t);
  await exec(db, `
    INSERT INTO cases (id, case_type, category, details, submitted_by_player_id, reported_player_id, tournament_id)
      VALUES (2, 'complaint', 'conduct', 'Rude in chat', 'reporter', 'stranger', 'CCL-2027');
  `);
  const api = createApi(db, { now: () => NOW });
  const view = (user) => api.call("GET /tournament-cases/:caseId", { user, params: { caseId: "2" } });
  assert.equal((await view(STRANGER)).status, 404);
  await api.call("PATCH /tournament-cases/:caseId", {
    user: ADMIN, params: { caseId: "2" }, body: { status: "resolved", resolution: "Warning issued", resolution_code: "fixed" },
  });
  const opened = await view(STRANGER);
  assert.equal(opened.status, 200);
  assert.equal(opened.body.case.resolution, "Warning issued");
  assert.equal(opened.body.case.resolution_code, "fixed");
  assert.equal(opened.body.case.details, null);
  assert.equal(opened.body.permissions.can_comment, false);
  // The duel opponent of case 1 is not the other side of case 2.
  assert.equal((await view(OPPONENT)).status, 404);
});

test("GET /tournament-cases lists the cases the user may open, newest first", async (t) => {
  const db = await createCaseDatabase(t);
  await exec(db, `
    INSERT INTO tournaments (id, name) VALUES ('OTHER', 'Other cup');
    INSERT INTO cases (id, case_type, category, status, details, submitted_by_player_id, tournament_id)
      VALUES (2, 'request', 'general', 'resolved', 'Question', 'reporter', 'OTHER'),
             (3, 'feedback', NULL, 'open', 'Other player feedback', 'stranger', 'OTHER'),
             (4, 'feedback', NULL, 'open', 'Deleted', 'reporter', 'CCL-2027');
    UPDATE cases SET deleted_at = '2026-12-02' WHERE id = 4;
  `);
  const api = createApi(db, { now: () => NOW });
  const ids = async (user) => (await api.call("GET /tournament-cases", { user })).body.cases.map((item) => [item.id, item.viewer_role]);

  // The reporter: their cases in every tournament and status.
  assert.deepEqual(await ids(REPORTER), [[2, "reporter"], [1, "reporter"]]);
  // The tournament admin: the cases of CCL-2027 only.
  assert.deepEqual(await ids(ADMIN), [[1, "agent"]]);
  // A global admin: all of them.
  assert.deepEqual(await ids(GLOBAL_ADMIN), [[3, "agent"], [2, "agent"], [1, "agent"]]);
  // The other side, before an admin asked them: nothing; anyone else: their own only.
  assert.deepEqual(await ids(OPPONENT), []);
  assert.deepEqual(await ids(STRANGER), [[3, "reporter"]]);
  await api.call("POST /comments", {
    user: ADMIN, body: { entity_type: "tournament_case", entity_id: "1", body: "Your version?", visibility: "counterparty" },
  });
  assert.deepEqual(await ids(OPPONENT), [[1, "counterparty"]]);

  const [item] = (await api.call("GET /tournament-cases", { user: ADMIN })).body.cases;
  assert.equal(item.category_label, "Match was not played");
  assert.equal(item.tournament.name, "CCL 2027");
  assert.equal(item.link, "/player-hub/cases?id=1");
});

test("phase 2 rebuild: codes of withdrawn cases, first answers, closing times, details parts as comments", async (t) => {
  const db = await openDatabase(t);
  await ensureCommentsSchema(db);
  await exec(db, `
    INSERT INTO users (id) VALUES (2);
    CREATE TABLE audit_trail (event_type TEXT, record_id TEXT);
    CREATE TABLE cases (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      case_type TEXT NOT NULL DEFAULT 'problem',
      category TEXT,
      status TEXT NOT NULL DEFAULT 'open',
      priority TEXT NOT NULL DEFAULT 'normal',
      details TEXT NOT NULL DEFAULT '',
      submitted_by_user_id INTEGER,
      submitted_by_player_id TEXT NOT NULL,
      responsible_user_id INTEGER,
      reported_player_id TEXT,
      match_id TEXT,
      duel_id TEXT,
      tournament_id TEXT,
      challenge_period_id TEXT,
      related_entity_type TEXT,
      related_entity_id TEXT,
      resolution TEXT,
      resolved_at TEXT,
      deleted_at TEXT,
      created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
      updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
      CHECK (case_type IN ('problem', 'complaint', 'request', 'feedback', 'other')),
      CHECK (status IN ('open', 'in_progress', 'resolved', 'closed'))
    );
    INSERT INTO cases (id, status, details, submitted_by_user_id, submitted_by_player_id, resolved_at, created_at) VALUES
      (1, 'closed', 'Withdrawn by comment', 1, 'reporter', '2026-11-02 10:00:00', '2026-11-01 10:00:00'),
      (2, 'closed', 'Withdrawn by audit', 1, 'reporter', '2026-11-03 10:00:00', '2026-11-01 10:00:00'),
      (3, 'closed', 'Closed by an admin', 1, 'reporter', '2026-11-04 10:00:00', '2026-11-01 10:00:00'),
      (4, 'in_progress', 'First\n--\nSecond\n--\nThird', 1, 'reporter', NULL, '2026-11-05 10:00:00');
    INSERT INTO comments (entity_type, entity_id, visibility, body, author_role, author_user_id, created_at) VALUES
      ('tournament_case', '1', 'public', 'Withdrawn by reporter.', 'system', NULL, '2026-11-02 10:00:00'),
      ('tournament_case', '4', 'internal', 'Note', 'agent', 2, '2026-11-05 11:00:00'),
      ('tournament_case', '4', 'public', 'First answer', 'agent', 2, '2026-11-05 12:00:00'),
      ('tournament_case', '4', 'public', 'Second answer', 'agent', 2, '2026-11-05 13:00:00');
    INSERT INTO audit_trail VALUES ('tournament_case.withdrawn', '2');
  `);
  await ensureTournamentCasesSchema(db);
  await ensureTournamentCasesSchema(db); // a second start changes nothing

  const rows = await all(db, "SELECT id, status, details, resolution_code, first_response_at, closed_at, reopened_count FROM cases ORDER BY id");
  assert.deepEqual(rows, [
    { id: 1, status: "closed", details: "Withdrawn by comment", resolution_code: "withdrawn", first_response_at: null, closed_at: "2026-11-02 10:00:00", reopened_count: 0 },
    { id: 2, status: "closed", details: "Withdrawn by audit", resolution_code: "withdrawn", first_response_at: null, closed_at: "2026-11-03 10:00:00", reopened_count: 0 },
    { id: 3, status: "closed", details: "Closed by an admin", resolution_code: null, first_response_at: null, closed_at: "2026-11-04 10:00:00", reopened_count: 0 },
    { id: 4, status: "in_progress", details: "First", resolution_code: null, first_response_at: "2026-11-05 12:00:00", closed_at: null, reopened_count: 0 },
  ]);
  const parts = await all(db, "SELECT body, author_role, author_player_id, created_at FROM comments WHERE entity_id = '4' AND author_role = 'reporter' ORDER BY id");
  assert.deepEqual(parts, [
    { body: "Second", author_role: "reporter", author_player_id: "reporter", created_at: "2026-11-05 10:00:00" },
    { body: "Third", author_role: "reporter", author_player_id: "reporter", created_at: "2026-11-05 10:00:00" },
  ]);
});

test("caseChangesAfterComment: who takes the case, who answers a waiting one, Reply & wait", () => {
  const nowText = "2026-12-08 12:00:00";
  const comment = (author_role, visibility = "public") => ({ author_role, visibility, created_at: "2026-12-08 11:00:00" });
  const open = { status: "open", responsible_user_id: null, first_response_at: null };
  assert.deepEqual(caseChangesAfterComment(open, comment("reporter"), { nowText }), {});
  assert.deepEqual(caseChangesAfterComment(open, comment("agent", "internal"), { userId: 2, nowText }), {});
  assert.deepEqual(caseChangesAfterComment(open, comment("agent"), { userId: 2, nowText }), {
    first_response_at: "2026-12-08 11:00:00", status: "in_progress", waiting_on: null, waiting_since: null, responsible_user_id: 2,
  });
  const waiting = { status: "waiting", waiting_on: "counterparty", responsible_user_id: 2, first_response_at: "x" };
  assert.deepEqual(caseChangesAfterComment(waiting, comment("reporter"), { nowText }), {});
  assert.deepEqual(caseChangesAfterComment(waiting, comment("counterparty", "counterparty"), { nowText }), {
    status: "in_progress", waiting_on: null, waiting_since: null,
  });
  const taken = { status: "in_progress", responsible_user_id: 2, first_response_at: "x" };
  assert.deepEqual(caseChangesAfterComment(taken, comment("agent", "counterparty"), { then: "wait", userId: 2, nowText }), {
    waiting_on: "counterparty", waiting_since: nowText, status: "waiting",
  });
});

test("Reply & wait: the case waits for the reporter or the other side until they answer", async (t) => {
  const db = await createCaseDatabase(t);
  const api = createApi(db, { now: () => NOW });
  const entity = { entity_type: "tournament_case", entity_id: "1" };
  const post = (user, body, extra = {}) => api.call("POST /comments", { user, body: { ...entity, body, ...extra } });
  const view = (user = ADMIN) => api.call("GET /tournament-cases/:caseId", { user, params: { caseId: "1" } });

  assert.equal((await post(REPORTER, "Hello", { then: "wait" })).status, 403);
  assert.equal((await post(ADMIN, "Hello", { then: "resolve" })).status, 400);
  assert.equal((await post(ADMIN, "Note", { visibility: "internal", then: "wait" })).status, 400);

  const asked = await post(ADMIN, "Send the BGA table link", { then: "wait" });
  assert.equal(asked.status, 201, JSON.stringify(asked.body));
  let item = (await view()).body.case;
  assert.equal(item.status, "waiting");
  assert.equal(item.waiting_on, "reporter");
  assert.equal(item.waiting_since, "2026-12-08T12:00:00.000Z");
  assert.equal(item.responsible, "Admin Anna");
  assert.equal(api.audit.at(-1).metadata.then, "wait");
  assert.deepEqual(api.audit.at(-2).changes.status, { old: "open", new: "waiting" });
  const reporterView = await view(REPORTER);
  assert.equal(reporterView.body.case.waiting_on, "reporter");
  assert.equal(reporterView.body.permissions.can_withdraw, true);

  // The reporter's answer brings the case back to the admins.
  assert.equal((await post(REPORTER, "https://boardgamearena.com/table?table=1")).status, 201);
  item = (await view()).body.case;
  assert.equal(item.status, "in_progress");
  assert.equal(item.waiting_on, null);

  // Ask the other side and wait for them: the reporter's comment does not end that wait.
  assert.equal((await post(ADMIN, "Did you play?", { visibility: "counterparty", then: "wait" })).status, 201);
  assert.equal((await view()).body.case.waiting_on, "counterparty");
  assert.equal((await post(REPORTER, "Any news?")).status, 201);
  assert.equal((await view()).body.case.status, "waiting");
  assert.equal((await post(OPPONENT, "Yes we did", { visibility: "counterparty" })).status, 201);
  assert.equal((await view()).body.case.status, "in_progress");
});

test("Waiting set in the status: for the reporter without a comment, On hold with an optional internal note", async (t) => {
  const db = await createCaseDatabase(t);
  const api = createApi(db, { now: () => NOW });
  const params = { caseId: "1" };
  const patch = async (body) => api.call("PATCH /tournament-cases/:caseId", { user: ADMIN, params, body: { expected_updated_at: await versionOf(db), ...body } });

  assert.equal((await patch({ status: "waiting" })).status, 400);
  assert.equal((await patch({ status: "waiting", waiting_on: "nobody" })).status, 400);
  // After a plain Reply the admin sets the case waiting for the reporter; no comment is added.
  const forReporter = await patch({ status: "waiting", waiting_on: "reporter" });
  assert.equal(forReporter.status, 200, JSON.stringify(forReporter.body));
  assert.equal(forReporter.body.case.waiting_on, "reporter");
  assert.deepEqual(await all(db, "SELECT id FROM comments WHERE entity_id = '1'"), []);
  // On hold without a note, then with one.
  const bare = await patch({ status: "waiting", waiting_on: "external" });
  assert.equal(bare.status, 200, JSON.stringify(bare.body));
  assert.equal(bare.body.case.waiting_on, "external");
  assert.equal((await patch({ status: "in_progress" })).status, 200);
  const held = await patch({ status: "waiting", waiting_on: "external", note: "Waiting for BGA support" });
  assert.equal(held.status, 200, JSON.stringify(held.body));
  assert.equal(held.body.case.status, "waiting");
  assert.equal(held.body.case.waiting_on, "external");
  const notes = await all(db, "SELECT visibility, author_role, body FROM comments WHERE entity_id = '1'");
  assert.deepEqual(notes, [{ visibility: "internal", author_role: "agent", body: "Waiting for BGA support" }]);
  // The reporter does not read the note.
  const reporterComments = await api.call("GET /comments", { user: REPORTER, query: { entity_type: "tournament_case", entity_id: "1" } });
  assert.deepEqual(reporterComments.body.comments, []);

  const back = await patch({ status: "in_progress" });
  assert.equal(back.body.case.status, "in_progress");
  assert.equal(back.body.case.waiting_on, null);
  assert.equal(back.body.case.waiting_since, null);

  // The reporter withdraws a case that waits for them.
  assert.equal((await patch({ status: "waiting", waiting_on: "reporter" })).status, 200);
  const withdrawn = await api.call("POST /tournament-cases/:caseId/withdraw", {
    user: REPORTER, params, body: { reason: "We played", expected_updated_at: await versionOf(db) },
  });
  assert.equal(withdrawn.status, 200, JSON.stringify(withdrawn.body));
  assert.equal(withdrawn.body.case.status, "closed");
  assert.equal(withdrawn.body.case.resolution_code, "withdrawn");
  assert.equal(withdrawn.body.case.waiting_on, null);
});

test("Issue solved: the reporter accepts the resolution of a resolved case and it is closed", async (t) => {
  const db = await createCaseDatabase(t);
  const api = createApi(db, { now: () => NOW });
  const params = { caseId: "1" };
  const accept = async (user = REPORTER) => api.call("POST /tournament-cases/:caseId/accept", {
    user, params, body: { expected_updated_at: await versionOf(db) },
  });

  // Only a resolved case, only by its reporter.
  assert.equal((await accept()).status, 409);
  await api.call("PATCH /tournament-cases/:caseId", { user: ADMIN, params, body: { status: "in_progress" } });
  await api.call("PATCH /tournament-cases/:caseId", {
    user: ADMIN, params, body: { status: "resolved", resolution: "Replay on Friday", resolution_code: "fixed" },
  });
  assert.equal((await accept(ADMIN)).status, 403);
  assert.equal((await accept(STRANGER)).status, 404);
  const stale = await api.call("POST /tournament-cases/:caseId/accept", { user: REPORTER, params, body: { expected_updated_at: "2026-01-01 00:00:00" } });
  assert.equal(stale.status, 409);

  const accepted = await accept();
  assert.equal(accepted.status, 200, JSON.stringify(accepted.body));
  assert.equal(accepted.body.case.status, "closed");
  assert.equal(accepted.body.case.resolution, "Replay on Friday");
  assert.equal(accepted.body.case.resolution_code, "fixed");
  assert.equal(accepted.body.case.resolved_by, "agent");
  assert.equal(accepted.body.case.resolved_at, "2026-12-08T12:00:00.000Z");
  assert.equal(accepted.body.case.closed_at, "2026-12-08T12:00:00.000Z");
  assert.equal(accepted.body.permissions.can_accept_resolution, false);
  assert.equal(accepted.body.permissions.can_reopen, false);
  assert.equal(accepted.body.permissions.can_comment, false);
  assert.equal(api.audit.at(-1).event_type, "tournament_case.accepted");
  const [last] = (await all(db, "SELECT author_role, body FROM comments WHERE entity_id = '1' ORDER BY id DESC LIMIT 1"));
  assert.deepEqual(last, { author_role: "system", body: "The reporter confirmed that the issue is solved." });
  assert.equal((await accept()).status, 409);
});

test("Mark as solved: the reporter accepts the admin's latest answer as the resolution and the case is closed", async (t) => {
  const db = await createCaseDatabase(t);
  await exec(db, `
    INSERT INTO cases (id, case_type, category, status, details, submitted_by_user_id, submitted_by_player_id, tournament_id)
      VALUES (2, 'complaint', 'conduct', 'in_progress', 'Rude in chat', 1, 'reporter', 'CCL-2027');
    INSERT INTO comments (entity_type, entity_id, visibility, body, author_role, author_user_id)
      VALUES ('tournament_case', '2', 'public', 'We are looking', 'agent', 2);
  `);
  const api = createApi(db, { now: () => NOW });
  const params = { caseId: "1" };
  const solve = async (user = REPORTER, caseId = "1") => api.call("POST /tournament-cases/:caseId/solve", {
    user, params: { caseId }, body: { expected_updated_at: await versionOf(db, Number(caseId)) },
  });
  const post = (user, body) => api.call("POST /comments", { user, body: { entity_type: "tournament_case", entity_id: "1", body } });

  // Not before an admin answered, not for an open case, not for a complaint, only by the reporter.
  assert.equal((await solve()).status, 403);
  await api.call("PATCH /tournament-cases/:caseId", { user: ADMIN, params, body: { status: "in_progress" } });
  assert.equal((await solve()).status, 403);
  assert.equal((await solve(REPORTER, "2")).status, 403);
  assert.equal((await api.call("GET /tournament-cases/:caseId", { user: REPORTER, params: { caseId: "2" } })).body.permissions.can_mark_solved, false);

  await post(ADMIN, "Old advice");
  await post(ADMIN, "Clear the browser cache and reload the table");
  assert.equal((await solve(ADMIN)).status, 403);
  const stale = await api.call("POST /tournament-cases/:caseId/solve", { user: REPORTER, params, body: { expected_updated_at: "2026-01-01 00:00:00" } });
  assert.equal(stale.status, 409);
  const before = await api.call("GET /tournament-cases/:caseId", { user: REPORTER, params });
  assert.equal(before.body.permissions.can_mark_solved, true);

  const solved = await solve();
  assert.equal(solved.status, 200, JSON.stringify(solved.body));
  assert.equal(solved.body.case.status, "closed");
  assert.equal(solved.body.case.closed_at, "2026-12-08T12:00:00.000Z");
  assert.equal(solved.body.case.resolution, "Clear the browser cache and reload the table");
  assert.equal(solved.body.case.resolution_code, "answered");
  assert.equal(solved.body.case.resolved_by, "reporter");
  assert.equal(solved.body.case.resolved_at, "2026-12-08T12:00:00.000Z");
  assert.equal(solved.body.permissions.can_mark_solved, false);
  assert.equal(solved.body.permissions.can_accept_resolution, false);
  assert.equal(solved.body.permissions.can_reopen, false);
  assert.equal(api.audit.at(-1).event_type, "tournament_case.solved");
  const [last] = (await all(db, "SELECT author_role, body FROM comments WHERE entity_id = '1' ORDER BY id DESC LIMIT 1"));
  assert.deepEqual(last, { author_role: "system", body: "Marked as solved by the reporter." });
  // The admins see who solved it.
  const adminView = await api.call("GET /tournament-cases/:caseId", { user: ADMIN, params });
  assert.equal(adminView.body.case.resolved_by, "reporter");
  const listed = (await api.call("GET /tournament-cases", { user: ADMIN })).body.cases.find((entry) => entry.id === 1);
  assert.equal(listed.resolved_by, "reporter");
  assert.equal(listed.resolution_code, "answered");
  assert.equal((await solve()).status, 403);
});

test("the author edits and deletes their comment for 7 days", async (t) => {
  const db = await createCaseDatabase(t);
  let now = NOW;
  const api = createApi(db, { now: () => now });
  const entity = { entity_type: "tournament_case", entity_id: "1" };
  const list = async (user) => (await api.call("GET /comments", { user, query: entity })).body.comments;
  await run(db, "UPDATE cases SET status = 'in_progress' WHERE id = 1");
  await run(db, `
    INSERT INTO comments (id, entity_type, entity_id, visibility, body, author_role, author_user_id, author_player_id, created_at)
    VALUES (10, 'tournament_case', '1', 'public', 'Typo here', 'reporter', 1, 'reporter', '2026-12-08 10:00:00'),
           (11, 'tournament_case', '1', 'public', 'Admin text', 'agent', 2, NULL, '2026-12-08 10:00:00'),
           (12, 'tournament_case', '1', 'public', 'System', 'system', NULL, NULL, '2026-12-08 10:00:00')
  `);
  const edit = (user, id, body) => api.call("PATCH /comments/:commentId", { user, params: { commentId: String(id) }, body: { body } });
  const remove = (user, id) => api.call("DELETE /comments/:commentId", { user, params: { commentId: String(id) } });

  const mine = (await list(REPORTER)).find((comment) => comment.id === 10);
  assert.equal(mine.can_edit, true);
  assert.equal(mine.editable_until, "2026-12-15T10:00:00.000Z");
  assert.equal((await list(REPORTER)).find((comment) => comment.id === 11).can_edit, false);

  assert.equal((await edit(REPORTER, 11, "Hacked")).status, 403);
  assert.equal((await edit(ADMIN, 12, "Hacked")).status, 403);
  assert.equal((await edit(STRANGER, 10, "Hacked")).status, 404);
  assert.equal((await edit(REPORTER, 10, " ")).status, 400);
  const edited = await edit(REPORTER, 10, "Fixed text");
  assert.equal(edited.status, 200, JSON.stringify(edited.body));
  assert.equal(edited.body.comment.body, "Fixed text");
  assert.equal(edited.body.comment.edited_at, "2026-12-08 12:00:00");
  assert.equal(api.audit.at(-1).event_type, "comment.edited");
  assert.deepEqual(api.audit.at(-1).changes.body, { old: "Typo here", new: "Fixed text" });

  now = new Date("2026-12-15T10:00:01.000Z");
  const late = await edit(REPORTER, 10, "Too late");
  assert.equal(late.status, 403);
  assert.equal(late.body.code, "edit_period_ended");
  assert.equal((await remove(REPORTER, 10)).status, 403);

  now = NOW;
  assert.equal((await remove(ADMIN, 10)).status, 403);
  const deleted = await remove(REPORTER, 10);
  assert.equal(deleted.status, 200);
  assert.equal(api.audit.at(-1).event_type, "comment.deleted");
  assert.deepEqual((await list(REPORTER)).map((comment) => comment.id), [11, 12]);
  assert.equal((await remove(REPORTER, 10)).status, 404);
});

test("the match badge: a player gets the active cases they sent, an admin the cases of the match they manage", async (t) => {
  const db = await createCaseDatabase(t);
  await exec(db, `
    INSERT INTO matches (id) VALUES ('M-1');
    UPDATE duels SET match_id = 'M-1' WHERE id = 'duel-1';
    INSERT INTO cases (id, case_type, category, status, waiting_on, details, submitted_by_player_id, duel_id, tournament_id)
      VALUES (2, 'problem', 'result_dispute', 'waiting', 'reporter', 'Wrong score', 'other', 'duel-1', 'CCL-2027'),
             (3, 'problem', 'scheduling', 'resolved', NULL, 'Old', 'reporter', 'duel-1', 'CCL-2027');
  `);
  const ids = (items) => items.map((item) => item.id);
  assert.deepEqual(ids(await loadActiveMatchCases(db, { duelIds: ["duel-1"], playerId: "reporter" })), [1]);
  assert.deepEqual(ids(await loadActiveMatchCases(db, { duelIds: ["duel-1"] })), [1, 2]);
  assert.deepEqual(ids(await loadActiveMatchCases(db, { matchId: "M-1" })), [1, 2]);
  assert.equal((await loadActiveMatchCases(db, { duelIds: ["duel-1"] }))[0].link, "/player-hub/cases?id=1");
  assert.deepEqual(await loadActiveMatchCases(db, {}), []);

  const api = createApi(db, { now: () => NOW });
  const route = "GET /tournament-cases/match-cases";
  assert.deepEqual(ids((await api.call(route, { user: ADMIN, query: { match_id: "M-1" } })).body.cases), [1, 2]);
  assert.deepEqual((await api.call(route, { user: REPORTER, query: { match_id: "M-1" } })).body.cases, []);
  assert.equal((await api.call(route, { user: ADMIN, query: {} })).status, 400);
});
