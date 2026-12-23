import assert from "node:assert/strict";
import test from "node:test";
import sqlite3 from "sqlite3";
import { ensureCommentsSchema } from "./comments.js";
import { buildCaseContextLink } from "./tournament-cases.js";

import {
  buildCaseLink,
  buildDashboard,
  buildDuelLink,
  getPlanningStatus,
  getPlayerDuelAction,
  loadUnplannedDuels,
  loadMyChallengeRequests,
  matchesProposedTimeWindow,
  parseDaysBeforeDeadline,
  parsePage,
  parsePlanningStatusFilter,
  parsePageSize,
  parseProposedTimeFilter,
  registerDashboardRoutes,
} from "./dashboard.js";

const NOW = new Date("2026-11-20T12:00:00.000Z");
const USERS = {
  globalAdmin: { id: 1, admin: 1, player_id: "p-admin" },
  tournamentAdmin: { id: 2, admin: 0, player_id: "" },
  player: { id: 3, admin: 0, player_id: "p1" },
  nobody: { id: 4, admin: 0, player_id: "" },
};

const exec = (db, sql) => new Promise((resolve, reject) => db.exec(sql, (error) => (error ? reject(error) : resolve())));
const run = (db, sql, params = []) => new Promise((resolve, reject) => db.run(sql, params, (error) => (error ? reject(error) : resolve())));

async function createDatabase(t) {
  const db = new sqlite3.Database(":memory:");
  t.after(() => new Promise((resolve) => db.close(resolve)));
  await exec(db, `
    CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT, bga_id TEXT, admin INTEGER, created_at TEXT);
    CREATE TABLE profiles (id TEXT PRIMARY KEY, bga_nickname TEXT, name TEXT, association TEXT, bga_elo INTEGER,
      gg_elo REAL, gg_rating_position INTEGER, avatar TEXT, telegram TEXT, whatsapp TEXT, discord TEXT, contact_email TEXT, deleted_at TEXT);
    CREATE TABLE associations (code TEXT, name TEXT, flag TEXT);
    INSERT INTO associations VALUES ('UA', 'Ukraine', 'ua.png'), ('PL', 'Poland', NULL), ('DE', 'Germany', 'de.png'), ('FR', 'France', 'fr.png');
    CREATE TABLE tournament_players (id INTEGER PRIMARY KEY, tournament_id TEXT, player_id TEXT, association_id TEXT,
      entry_stage TEXT, league_status TEXT, created_at TEXT);
    CREATE TABLE teams (id TEXT, name TEXT, timezone TEXT);
    CREATE TABLE games (id TEXT PRIMARY KEY, duel_id TEXT, bga_table_id TEXT, game_number INTEGER,
      player_1_score INTEGER, player_2_score INTEGER, player_1_rank INTEGER, player_2_rank INTEGER,
      player_1_clock INTEGER, player_2_clock INTEGER, status TEXT, deleted_at TEXT);
    INSERT INTO tournament_players (tournament_id, player_id, association_id) VALUES ('CCL-2027', 'p3', 'FR');
    CREATE TABLE tournaments (id TEXT PRIMARY KEY, name TEXT, short_title TEXT, is_test INTEGER DEFAULT 0, logo TEXT);
    CREATE TABLE tournament_access_users (tournament_entity_type TEXT, tournament_id TEXT, user_id INTEGER, role TEXT);
    CREATE TABLE matches (id TEXT PRIMARY KEY, time_utc TEXT, deleted_at TEXT);
    CREATE TABLE cases (id INTEGER PRIMARY KEY, case_type TEXT, category TEXT, status TEXT, priority TEXT,
      details TEXT, submitted_by_user_id INTEGER, submitted_by_player_id TEXT, resolution TEXT, resolved_at TEXT,
      responsible_user_id INTEGER, reported_player_id TEXT, match_id TEXT,
      duel_id TEXT, tournament_id TEXT, challenge_period_id TEXT, related_entity_type TEXT, related_entity_id TEXT,
      waiting_on TEXT, waiting_since TEXT, resolution_code TEXT, resolved_by_user_id INTEGER,
      created_at TEXT, deleted_at TEXT);
    INSERT INTO cases (id, case_type, category, status, priority, details, submitted_by_player_id,
      responsible_user_id, duel_id, tournament_id, challenge_period_id, created_at, deleted_at) VALUES
      (1, 'complaint', 'no_show', 'open', 'normal', 'Player two did not show up', 'p1', NULL, 'error', 'WTCOC', NULL, '2026-11-10 10:00:00', NULL),
      (2, 'problem', NULL, 'in_progress', 'urgent', 'Wrong result', 'p2', 1, NULL, 'OTHER', NULL, '2026-11-18 10:00:00', NULL),
      (3, 'complaint', 'no_show', 'open', 'normal', 'Challenge no-show', 'p3', NULL, NULL, NULL, 'cp1', '2026-11-12 10:00:00', NULL),
      (4, 'request', NULL, 'resolved', 'high', 'Resolved', 'p1', NULL, NULL, 'WTCOC', NULL, '2026-11-01 10:00:00', NULL),
      (5, 'other', NULL, 'open', 'high', 'Deleted', 'p1', NULL, NULL, 'WTCOC', NULL, '2026-11-01 10:00:00', '2026-11-02');
    UPDATE cases SET resolution = 'Fixed', resolved_at = '2026-11-03 10:00:00' WHERE id = 4;
    UPDATE cases SET reported_player_id = 'p2' WHERE id = 1;
    CREATE TABLE news (id INTEGER PRIMARY KEY, title TEXT, status TEXT, is_proposal INTEGER, tournament_id TEXT,
      created_by TEXT, created_at TEXT, deleted_at TEXT);
    CREATE TABLE duels (id TEXT PRIMARY KEY, tournament_id TEXT, match_id TEXT, challenge_period_id TEXT, group_id TEXT,
      bracket_no INTEGER, stage TEXT, group_name TEXT, round_name TEXT, duel_format TEXT, status TEXT, time_utc TEXT,
      deadline_utc TEXT, proposed_time_status TEXT, proposed_time_utc TEXT, proposed_time_by_player_id TEXT,
      player_1_id TEXT, player_2_id TEXT, results_last_error TEXT, results_checked_at TEXT, is_test INTEGER DEFAULT 0,
      source_type TEXT, dw1 INTEGER, dw2 INTEGER, round_order INTEGER, badge_name TEXT, badge_color TEXT,
      main_event INTEGER, result_type TEXT, forfeit_player_id TEXT, deleted_at TEXT, updated_at TEXT);

    CREATE TABLE challenge_periods (id TEXT PRIMARY KEY, name TEXT, short_name TEXT, status TEXT, logo TEXT);
    CREATE TABLE challenge_requests (id TEXT PRIMARY KEY, period_id TEXT, player_1_id TEXT, player_2_id TEXT,
      created_by_player_id TEXT, awaiting_player_id TEXT, status TEXT, time_option_1_utc TEXT, time_option_2_utc TEXT,
      time_option_3_utc TEXT, allows_bo3 INTEGER, allows_bo5 INTEGER, comment TEXT, hidden_by_creator_at TEXT,
      created_at TEXT, updated_at TEXT);
    CREATE TABLE audit_trail (id INTEGER PRIMARY KEY, entity_type TEXT, event_type TEXT, record_id TEXT);

    INSERT INTO users VALUES
      (1, 'Admin', 'p-admin', 1, '2026-01-01 10:00:00'),
      (2, 'TA', NULL, 0, '2026-11-01 10:00:00'),
      (3, 'Player One', 'p1', 0, '2026-11-15 10:00:00'),
      (4, 'No profile', NULL, 0, '2026-11-18 10:00:00'),
      (5, 'Old', 'p2', 0, '2026-09-01 10:00:00'),
      (6, 'Two weeks ago', 'p3', 0, '2026-11-06 10:00:00');
    INSERT INTO profiles (id, bga_nickname, name, association, bga_elo, telegram) VALUES
      ('p-admin', 'admin', 'Admin', 'UA', 300, NULL),
      ('p1', 'one', 'Player One', 'UA', 250, '@one'),
      ('p2', 'two', 'Player Two', 'PL', 260, NULL),
      ('p3', 'three', 'Player Three', 'DE', 240, NULL);
    INSERT INTO tournaments (id, name, short_title, is_test, logo) VALUES
      ('CCL-2027', 'CCL 2027', 'CCL', 0, 'ccl.png'), ('WTCOC', 'WTCOC 2026', NULL, 0, NULL), ('OTHER', 'Other', NULL, 0, NULL);
    INSERT INTO tournament_access_users VALUES
      ('tournament', 'ccl-2027', 2, 'admin'),
      ('tournament', 'WTCOC', 2, 'admin'),
      ('tournament', 'OTHER', 2, 'captain'),
      ('tournament', 'CCL-2027', 1, 'admin');
    INSERT INTO matches VALUES ('M1', NULL, NULL), ('M2', '2026-11-25T18:00:00.000Z', NULL);
    INSERT INTO news (id, title, status, is_proposal, created_by, created_at, deleted_at) VALUES
      (1, 'Proposal', 'Draft', 1, 'p1', '2026-11-10 10:00:00', NULL),
      (2, 'Editor draft', 'Draft', 0, 'p-admin', '2026-11-10 10:00:00', NULL),
      (3, 'Published proposal', 'Published', 1, 'p1', '2026-11-10 10:00:00', NULL),
      (4, 'Deleted proposal', 'Draft', 1, 'p1', '2026-11-10 10:00:00', '2026-11-11');
  `);
  const duel = (values) => run(
    db,
    `INSERT INTO duels (id, tournament_id, match_id, group_id, bracket_no, round_name, status, time_utc, deadline_utc,
      proposed_time_status, proposed_time_utc, proposed_time_by_player_id, player_1_id, player_2_id, results_last_error,
      is_test, deleted_at)
     VALUES ($id, $tournament_id, $match_id, $group_id, $bracket_no, $round_name, $status, $time_utc, $deadline_utc,
      $proposed_time_status, $proposed_time_utc, $proposed_by, $p1, $p2, $error, $is_test, $deleted_at)`,
    {
      $id: values.id, $tournament_id: values.tournament_id ?? "CCL-2027", $match_id: values.match_id ?? null,
      $group_id: values.group_id === undefined ? "CCL-2027|Q3|X" : values.group_id, $bracket_no: values.bracket_no ?? 1,
      $round_name: values.round_name ?? "Round 1", $status: values.status ?? "Draft", $time_utc: values.time_utc ?? null,
      $deadline_utc: values.deadline_utc === undefined ? "2026-11-22T23:59:00.000Z" : values.deadline_utc,
      $proposed_time_status: values.proposed_time_status ?? null, $proposed_time_utc: values.proposed_time_utc ?? null,
      $proposed_by: values.proposed_by ?? null,
      $p1: values.p1 === undefined ? "p1" : values.p1, $p2: values.p2 === undefined ? "p2" : values.p2,
      $error: values.error ?? null, $is_test: values.is_test ?? 0, $deleted_at: values.deleted_at ?? null,
    }
  );
  await duel({ id: "no-proposal", bracket_no: 1 });
  await duel({ id: "pending", bracket_no: 2, proposed_time_status: "pending", proposed_time_utc: "2026-11-20T15:00:00.000Z", proposed_by: "p3", p2: "p3" });
  await duel({ id: "change", bracket_no: 3, time_utc: "2026-11-21T18:00:00.000Z", proposed_time_status: "change_pending",
    proposed_time_utc: "2026-11-20T10:00:00.000Z", proposed_by: "p1" });
  await duel({ id: "passed", deadline_utc: "2026-11-15T23:59:00.000Z" });
  await duel({ id: "planned", time_utc: "2026-11-21T18:00:00.000Z", status: "Planned", proposed_time_status: "accepted" });
  await duel({ id: "far", deadline_utc: "2026-12-06T23:59:00.000Z" });
  await duel({ id: "no-opponent", p2: null });
  await duel({ id: "done", status: "Done" });
  await duel({ id: "test", is_test: 1 });
  await duel({ id: "deleted", deleted_at: "2026-11-19" });
  await duel({ id: "team-duel", tournament_id: "WTCOC", match_id: "M1", group_id: null, deadline_utc: null, status: "Planned" });
  await duel({ id: "team-duel-timed", tournament_id: "WTCOC", match_id: "M2", group_id: null, deadline_utc: null, status: "Planned", p1: "p3" });
  await duel({ id: "error", tournament_id: "WTCOC", match_id: "M1", group_id: null, deadline_utc: null, status: "Error", error: "BGA table not found", p1: "p3", p2: "p2" });
  await duel({ id: "error-other", tournament_id: "OTHER", group_id: null, deadline_utc: null, status: "Error", p1: "p3", p2: "p2" });
  return db;
}

test("days before deadline defaults to 7 and is clamped", () => {
  assert.equal(parseDaysBeforeDeadline(undefined), 7);
  assert.equal(parseDaysBeforeDeadline("10"), 10);
  assert.equal(parseDaysBeforeDeadline("-1"), 7);
  assert.equal(parseDaysBeforeDeadline("abc"), 7);
  assert.equal(parseDaysBeforeDeadline("1000"), 60);
});

test("planning status of an open duel", () => {
  const now = NOW.toISOString();
  assert.equal(getPlanningStatus({ deadline_utc: "2026-11-19T23:59:00.000Z" }, now), "deadline_passed");
  assert.equal(getPlanningStatus({ deadline_utc: "2026-11-22T23:59:00.000Z", proposed_time_status: "pending" }, now), "time_proposed");
  assert.equal(getPlanningStatus({ deadline_utc: "2026-11-22T23:59:00.000Z", proposed_time_status: "change_pending", time_utc: "x" }, now), "change_pending");
  assert.equal(getPlanningStatus({ deadline_utc: "2026-11-22T23:59:00.000Z" }, now), "no_proposal");
  assert.equal(getPlanningStatus({ deadline_utc: "2026-11-22T23:59:00.000Z", time_utc: "2026-11-21T18:00:00Z" }, now), null);
});

test("player action of a duel", () => {
  const now = NOW.toISOString();
  assert.equal(getPlayerDuelAction({ proposed_time_status: "pending", proposed_time_by_player_id: "p2" }, "p1", now), "accept_time");
  assert.equal(getPlayerDuelAction({ proposed_time_status: "pending", proposed_time_by_player_id: "p1" }, "p1", now), "waiting_opponent");
  assert.equal(getPlayerDuelAction({}, "p1", now), "propose_time");
  assert.equal(getPlayerDuelAction({ deadline_utc: "2026-11-01T00:00:00Z" }, "p1", now), "deadline_passed");
  assert.equal(getPlayerDuelAction({ status: "Error" }, "p1", now), "result_error");
  assert.equal(getPlayerDuelAction({ status: "Done" }, "p1", now), "done");
  assert.equal(getPlayerDuelAction({ match_id: "M1" }, "p1", now), "time_not_set");
  assert.equal(getPlayerDuelAction({ match_id: "M2", match_time_utc: "2026-11-25T18:00:00Z" }, "p1", now), "planned");
});

test("duel links open the place where the duel is managed", () => {
  assert.equal(buildDuelLink({ tournament_id: "CCL-2027" }), "/player-hub/tournaments?id=CCL-2027");
  assert.equal(buildDuelLink({ id: "D1", tournament_id: "CCL-2027", group_id: "G1" }), "/player-hub/tournaments?id=CCL-2027");
  assert.equal(buildDuelLink({ id: "D1", tournament_id: "CCL-2027", group_id: "G1" }, { adminPage: true }), "/player-hub/tournaments?id=CCL-2027&edit=1&match_id=D1");
  assert.equal(buildDuelLink({ tournament_id: "WTCOC", match_id: "M1" }), "/player-hub/tournaments?id=WTCOC&edit=1&match_id=M1");
  assert.equal(buildDuelLink({ tournament_id: "RIVALS", challenge_period_id: "cp1" }), "/player-hub/challenges");
  assert.equal(buildDuelLink({}), null);
});

test("global admin sees global blocks and only the tournaments they were added to", async (t) => {
  const db = await createDatabase(t);
  const dashboard = await buildDashboard(db, USERS.globalAdmin, { now: NOW });
  assert.deepEqual(dashboard.roles, { global_admin: true, tournament_admin: true, fantasy_admin: false, player: true });
  assert.deepEqual(dashboard.tournaments.map((item) => item.id), ["CCL-2027"]);
  assert.deepEqual(dashboard.blocks.news_drafts.items.map((item) => item.title), ["Proposal"]);
  assert.equal(dashboard.blocks.news_drafts.items[0].author.name, "one");
  assert.equal(dashboard.blocks.news_drafts.items[0].days_waiting, 10);
  assert.equal(dashboard.blocks.news_drafts.items[0].link, "/player-hub/news?edit=1&news_id=1");
  // Users with a linked profile created in the last 7 days, newest first.
  assert.deepEqual(dashboard.blocks.new_users.items.map((item) => item.bga_nickname), ["one"]);
  assert.equal(dashboard.blocks.new_users.days, 7);
  assert.equal(dashboard.blocks.new_users.items[0].association_flag, "ua.png");
  assert.equal(dashboard.blocks.new_users.page, 1);
  assert.equal(dashboard.blocks.new_users.total_pages, 1);
  // Open cases of every tournament, not only the ones the admin was added to: most urgent, then oldest.
  const cases = dashboard.blocks.cases;
  assert.deepEqual(cases.items.map((item) => item.id), [2, 1, 3]);
  assert.equal(cases.count, 3);
  assert.equal(cases.items[0].responsible, "Admin");
  assert.equal(cases.items[1].submitted_by.name, "one");
  // The player who did not show up, for admins.
  assert.equal(cases.items[1].reported_player.id, "p2");
  assert.equal(cases.items[0].reported_player, null);
  assert.equal(cases.items[1].details, "Player two did not show up");
  assert.equal(cases.items[1].days_open, 10);
  assert.equal(cases.items[1].link, "/player-hub/cases?id=1");
  assert.equal(cases.items[1].context_link, "/player-hub/tournaments?id=WTCOC&edit=1&match_id=M1");
  assert.equal(cases.items[2].context_link, "/player-hub/challenges");
  // No comments table yet: no comments.
  assert.equal(cases.items[1].comments_count, 0);
  assert.equal(cases.items[1].last_agent_reply_at, null);
  assert.deepEqual(dashboard.blocks.error_duels.items, []);
});

test("Open cases: the reporter's flag, the context, paging and the Closed filter", async (t) => {
  const db = await createDatabase(t);
  await exec(db, `
    INSERT INTO challenge_periods (id, name, short_name, status) VALUES ('cp1', 'Challenge November', 'Nov', 'active');
    UPDATE tournaments SET logo = 'wtcoc.png' WHERE id = 'WTCOC';
    INSERT INTO users VALUES (8, 'Google Name', NULL, 0, '2026-11-01 10:00:00');
    INSERT INTO cases (id, case_type, category, status, priority, details, submitted_by_player_id, submitted_by_user_id,
      tournament_id, created_at, resolved_at) VALUES
      (10, 'request', NULL, 'open', 'low', 'No BGA profile', NULL, 8, 'WTCOC', '2026-11-19 10:00:00', NULL),
      (11, 'problem', NULL, 'closed', 'normal', 'Closed later', 'p2', NULL, 'OTHER', '2026-11-02 10:00:00', '2026-11-05 10:00:00');
  `);
  const dashboard = await buildDashboard(db, USERS.globalAdmin, { now: NOW });
  const cases = dashboard.blocks.cases;
  assert.equal(cases.state, "open");
  assert.equal(cases.count, 4);
  assert.equal(cases.open_count, 4);
  assert.equal(cases.closed_count, 2);
  assert.deepEqual(cases.items.map((item) => item.id), [2, 1, 3, 10]);
  const fromOne = cases.items.find((item) => item.id === 1);
  assert.deepEqual(fromOne.submitted_by, { id: "p1", name: "one", association_flag: "ua.png" });
  assert.deepEqual(fromOne.tournament, { id: "WTCOC", name: "WTCOC 2026", logo: "wtcoc.png" });
  assert.deepEqual(cases.items.find((item) => item.id === 3).challenge_period, { id: "cp1", name: "Nov" });
  // A user without a BGA profile: the name of their Google account.
  assert.deepEqual(cases.items.find((item) => item.id === 10).submitted_by, { id: null, name: "Google Name", association_flag: null });

  const paged = await buildDashboard(db, USERS.globalAdmin, { now: NOW, query: { cases_page: "9", cases_page_size: "10" } });
  assert.equal(paged.blocks.cases.page, 1);
  assert.equal(paged.blocks.cases.total_pages, 1);

  // Closed: resolved and closed cases, the latest first; the open count stays for the tile.
  const closed = await buildDashboard(db, USERS.globalAdmin, { now: NOW, query: { cases_state: "closed" } });
  assert.equal(closed.filters.cases_state, "closed");
  assert.equal(closed.blocks.cases.state, "closed");
  assert.deepEqual(closed.blocks.cases.items.map((item) => item.id), [11, 4]);
  assert.equal(closed.blocks.cases.count, 2);
  assert.equal(closed.blocks.cases.open_count, 4);
  assert.equal(closed.blocks.cases.items[0].resolved_at, "2026-11-05T10:00:00.000Z");
});

test("global admin cases follow the tournament filter, even for tournaments they do not administer", async (t) => {
  const db = await createDatabase(t);
  const other = await buildDashboard(db, USERS.globalAdmin, { now: NOW, query: { tournament_id: "other" } });
  assert.deepEqual(other.blocks.cases.items.map((item) => item.id), [2]);
});

test("case links: the case page, and where an admin opens the record it is about", () => {
  assert.equal(buildCaseLink({ id: 5, tournament_id: "WTCOC" }), "/player-hub/cases?id=5");
  const manage = { manage: true };
  assert.equal(buildCaseContextLink({ tournament_id: "WTCOC", match_id: "M1" }, manage), "/player-hub/tournaments?id=WTCOC&edit=1&match_id=M1");
  assert.equal(buildCaseContextLink({ tournament_id: "CCL-2027" }, manage), "/player-hub/tournaments?id=CCL-2027");
  assert.equal(buildCaseContextLink({ challenge_period_id: "cp1", tournament_id: "RIVALS" }, manage), "/player-hub/challenges");
  assert.equal(buildCaseContextLink({}, manage), null);
  assert.equal(buildCaseContextLink({ related_entity_type: "fantasy_league", related_entity_id: "CCL-2027-Q" }, manage), "/player-hub/fantasy");
});

// Feedback from the Fantasy page: a case with related_entity_type = fantasy_league and no tournament.
async function addFantasyCases(db) {
  await exec(db, `
    CREATE TABLE fantasy_leagues (id TEXT PRIMARY KEY COLLATE NOCASE, name TEXT);
    CREATE TABLE fantasy_league_admins (league_id TEXT, user_id INTEGER);
    INSERT INTO fantasy_leagues VALUES ('CCL-2027-Q', 'Fantasy CCL 2027'), ('OTHER-F', 'Other Fantasy');
    INSERT INTO users VALUES (7, 'League admin', NULL, 0, '2026-01-01 10:00:00');
    INSERT INTO fantasy_league_admins VALUES ('ccl-2027-q', 7), ('CCL-2027-Q', 2);
    INSERT INTO cases (id, case_type, category, status, priority, details, submitted_by_player_id,
      related_entity_type, related_entity_id, created_at) VALUES
      (6, 'feedback', NULL, 'open', 'normal', 'Show prices history', 'p1', 'fantasy_league', 'CCL-2027-Q', '2026-11-19 10:00:00'),
      (7, 'feedback', NULL, 'open', 'normal', 'Other league', 'p1', 'fantasy_league', 'OTHER-F', '2026-11-19 11:00:00');
  `);
}

test("Fantasy league admins see the open cases of their leagues", async (t) => {
  const db = await createDatabase(t);
  await addFantasyCases(db);
  const dashboard = await buildDashboard(db, { id: 7, admin: 0, player_id: "" }, { now: NOW });
  assert.deepEqual(dashboard.roles, { global_admin: false, tournament_admin: false, fantasy_admin: true, player: false });
  assert.deepEqual(dashboard.blocks.cases.items.map((item) => item.id), [6]);
  const [item] = dashboard.blocks.cases.items;
  assert.equal(item.tournament, null);
  assert.deepEqual(item.fantasy_league, { id: "CCL-2027-Q", name: "Fantasy CCL 2027" });
  assert.equal(item.link, "/player-hub/cases?id=6");
  assert.equal(item.context_link, "/player-hub/fantasy");
  assert.equal(dashboard.blocks.unplanned_duels, undefined);

  // A tournament admin who also administers a league: cases of both, but the tournament filter shows only that tournament.
  const both = await buildDashboard(db, USERS.tournamentAdmin, { now: NOW });
  assert.deepEqual(both.blocks.cases.items.map((item) => item.id), [1, 6]);
  const filtered = await buildDashboard(db, USERS.tournamentAdmin, { now: NOW, query: { tournament_id: "WTCOC" } });
  assert.deepEqual(filtered.blocks.cases.items.map((item) => item.id), [1]);

  // Global admins see every league; the player sees their feedback with the league name.
  const global = await buildDashboard(db, USERS.globalAdmin, { now: NOW });
  assert.deepEqual(global.blocks.cases.items.map((item) => item.id), [2, 1, 3, 6, 7]);
  const player = await buildDashboard(db, USERS.player, { now: NOW });
  const feedback = player.blocks.my_cases.items.find((entry) => entry.id === 6);
  assert.equal(feedback.fantasy_league.name, "Fantasy CCL 2027");
  assert.equal(feedback.link, "/player-hub/cases?id=6");
  assert.equal(feedback.context_link, null);
});

test("tournament admin: unplanned duels with a deadline and error duels of their tournaments", async (t) => {
  const db = await createDatabase(t);
  const dashboard = await buildDashboard(db, USERS.tournamentAdmin, { now: NOW });
  assert.deepEqual(dashboard.roles, { global_admin: false, tournament_admin: true, fantasy_admin: false, player: false });
  assert.equal(dashboard.blocks.news_drafts, undefined);
  // Open cases of their tournaments only (WTCOC, CCL-2027): not OTHER, not resolved or deleted ones.
  assert.deepEqual(dashboard.blocks.cases.items.map((item) => item.id), [1]);
  assert.equal(dashboard.blocks.my_duels, undefined);
  assert.deepEqual(dashboard.tournaments.map((item) => item.id).sort(), ["WTCOC", "ccl-2027"]);

  const unplanned = dashboard.blocks.unplanned_duels;
  assert.deepEqual(
    unplanned.items.map((item) => [item.id, item.planning_status]),
    [["passed", "deadline_passed"], ["no-proposal", "no_proposal"], ["pending", "time_proposed"], ["change", "change_pending"]]
  );
  assert.equal(unplanned.count, 4);
  const pending = unplanned.items.find((item) => item.id === "pending");
  assert.equal(pending.proposed_by_player_id, "p3");
  assert.equal(pending.days_to_deadline, 2);
  assert.equal(pending.tournament.name, "CCL");
  assert.equal(pending.tournament.logo, "ccl.png");
  assert.deepEqual(pending.player_1_contacts, { telegram: "@one" });
  assert.equal(pending.link, "/player-hub/tournaments?id=CCL-2027&edit=1&match_id=pending");
  assert.equal(pending.player_1.association_flag, "ua.png");
  assert.equal(pending.player_1.has_user, true);
  // The slot association (FR) wins over the profile association (DE).
  assert.equal(pending.player_2.association_flag, "fr.png");
  assert.equal(unplanned.items.find((item) => item.id === "no-proposal").player_2.association_flag, null);
  assert.deepEqual(unplanned.status_counts, { deadline_passed: 1, no_proposal: 1, time_proposed: 1, change_pending: 1 });
  // "change" has a proposed time (10:00) before NOW (12:00).
  assert.deepEqual(unplanned.metrics, { total: 4, deadline_passed: 1, no_proposal: 1, time_proposed: 1, proposed_time_passed: 1 });
  // p2 without a site user.
  await run(db, "UPDATE users SET bga_id = NULL WHERE bga_id = 'p2'");
  const withoutUser = await buildDashboard(db, USERS.tournamentAdmin, { now: NOW });
  const noProposal = withoutUser.blocks.unplanned_duels.items.find((item) => item.id === "no-proposal");
  assert.equal(noProposal.player_1.has_user, true);
  assert.equal(noProposal.player_2.has_user, false);

  assert.deepEqual(dashboard.blocks.error_duels.items.map((item) => item.id), ["error"]);
  assert.equal(dashboard.blocks.error_duels.items[0].error, "BGA table not found");
  assert.equal(dashboard.blocks.error_duels.items[0].link, "/player-hub/tournaments?id=WTCOC&edit=1&match_id=M1");
});

test("unplanned duel filters: planning status and proposed time", () => {
  assert.equal(parsePlanningStatusFilter("time_proposed"), "time_proposed");
  assert.equal(parsePlanningStatusFilter("planned"), null);
  assert.equal(parseProposedTimeFilter("12H"), "12h");
  assert.equal(parseProposedTimeFilter("2h"), null);
  const now = NOW.toISOString();
  const proposal = (time) => ({ proposed_time_status: "pending", proposed_time_utc: time });
  assert.equal(matchesProposedTimeWindow({}, null, now), true);
  assert.equal(matchesProposedTimeWindow({}, "4h", now), false);
  assert.equal(matchesProposedTimeWindow(proposal("2026-11-20T15:00:00.000Z"), "4h", now), true);
  assert.equal(matchesProposedTimeWindow(proposal("2026-11-20T17:00:00.000Z"), "4h", now), false);
  assert.equal(matchesProposedTimeWindow(proposal("2026-11-20T17:00:00.000Z"), "12h", now), true);
  assert.equal(matchesProposedTimeWindow(proposal("2026-11-21T11:00:00.000Z"), "1d", now), true);
  assert.equal(matchesProposedTimeWindow(proposal("2026-11-20T10:00:00.000Z"), "passed", now), true);
  assert.equal(matchesProposedTimeWindow(proposal("2026-11-20T10:00:00.000Z"), "1d", now), false);
  assert.equal(matchesProposedTimeWindow({ proposed_time_status: "accepted", proposed_time_utc: "2026-11-20T10:00:00.000Z" }, "passed", now), false);
});

test("unplanned duels filtered by planning status and proposed time", async (t) => {
  const db = await createDatabase(t);
  const byStatus = await buildDashboard(db, USERS.tournamentAdmin, { now: NOW, query: { planning_status: "no_proposal" } });
  assert.deepEqual(byStatus.blocks.unplanned_duels.items.map((item) => item.id), ["no-proposal"]);
  assert.equal(byStatus.blocks.unplanned_duels.count, 1);
  assert.equal(byStatus.blocks.unplanned_duels.status_counts.time_proposed, 1);
  assert.equal(byStatus.filters.planning_status, "no_proposal");

  const soon = await buildDashboard(db, USERS.tournamentAdmin, { now: NOW, query: { proposed_time: "4h" } });
  assert.deepEqual(soon.blocks.unplanned_duels.items.map((item) => item.id), ["pending"]);
  assert.deepEqual(soon.blocks.unplanned_duels.status_counts, { deadline_passed: 0, no_proposal: 0, time_proposed: 1, change_pending: 0 });
  assert.equal(soon.filters.proposed_time, "4h");

  const passed = await buildDashboard(db, USERS.tournamentAdmin, { now: NOW, query: { proposed_time: "passed", planning_status: "time_proposed" } });
  assert.equal(passed.blocks.unplanned_duels.count, 0);
  assert.equal(passed.blocks.unplanned_duels.status_counts.change_pending, 1);
});

test("unplanned duels are paged", async (t) => {
  assert.equal(parsePageSize("20"), 20);
  assert.equal(parsePageSize("15"), 10);
  assert.equal(parsePage("3"), 3);
  assert.equal(parsePage("0"), 1);
  assert.equal(parsePage("x"), 1);

  const db = await createDatabase(t);
  const first = await buildDashboard(db, USERS.tournamentAdmin, { now: NOW });
  assert.equal(first.blocks.unplanned_duels.page, 1);
  assert.equal(first.blocks.unplanned_duels.page_size, 10);
  assert.equal(first.blocks.unplanned_duels.total_pages, 1);

  const second = await loadUnplannedDuels(db, { tournamentIds: ["CCL-2027"], nowIso: NOW.toISOString(), days: 3, page: 2, pageSize: 2 });
  assert.deepEqual(second.items.map((item) => item.id), ["pending", "change"]);
  assert.equal(second.count, 4);
  assert.equal(second.total_pages, 2);

  // Page 9 of a one-page list shows that page.
  const past = await buildDashboard(db, USERS.tournamentAdmin, { now: NOW, query: { unplanned_page: "9", unplanned_page_size: "50" } });
  assert.equal(past.blocks.unplanned_duels.page, 1);
  assert.equal(past.blocks.unplanned_duels.page_size, 50);
  assert.equal(past.blocks.unplanned_duels.items.length, 4);
});

test("days and tournament filters", async (t) => {
  const db = await createDatabase(t);
  const wide = await buildDashboard(db, USERS.tournamentAdmin, { now: NOW, query: { days_before_deadline: "30" } });
  assert.ok(wide.blocks.unplanned_duels.items.some((item) => item.id === "far"));
  assert.equal(wide.filters.days_before_deadline, 30);

  const onlyWtcoc = await buildDashboard(db, USERS.tournamentAdmin, { now: NOW, query: { tournament_id: "wtcoc" } });
  assert.equal(onlyWtcoc.filters.tournament_id, "WTCOC");
  assert.equal(onlyWtcoc.blocks.unplanned_duels.count, 0);
  assert.equal(onlyWtcoc.blocks.error_duels.count, 1);

  // A tournament the user does not administer shows nothing.
  const foreign = await buildDashboard(db, USERS.tournamentAdmin, { now: NOW, query: { tournament_id: "OTHER" } });
  assert.equal(foreign.blocks.error_duels.count, 0);
  assert.equal(foreign.blocks.cases.count, 0);
  assert.equal(foreign.filters.tournament_id, null);
});

test("player sees their own active duels, actions first", async (t) => {
  const db = await createDatabase(t);
  const dashboard = await buildDashboard(db, USERS.player, { now: NOW });
  assert.deepEqual(dashboard.roles, { global_admin: false, tournament_admin: false, fantasy_admin: false, player: true });
  const myDuels = dashboard.blocks.my_duels;
  assert.deepEqual(
    myDuels.items.map((item) => [item.id, item.action]),
    [
      ["pending", "accept_time"],
      ["no-proposal", "propose_time"],
      ["far", "propose_time"],
      ["passed", "deadline_passed"],
      ["change", "waiting_opponent"],
      ["team-duel", "time_not_set"],
      ["planned", "planned"],
    ]
  );
  assert.equal(myDuels.action_count, 4);
  assert.equal(myDuels.items[0].opponent.name, "three");
});

test("My matches: CCL matches carry what the tournament page needs for the player's buttons", async (t) => {
  const db = await createDatabase(t);
  await exec(db, `
    INSERT INTO teams VALUES ('UA', 'Ukraine', 'Europe/Kyiv'), ('FR', 'France', 'Europe/Paris');
    UPDATE tournament_players SET entry_stage = 'Q3' WHERE player_id = 'p3';
    UPDATE duels SET source_type = 'ccl', status = 'Planned' WHERE id IN ('pending', 'no-proposal', 'planned');
    INSERT INTO duels (id, tournament_id, source_type, status, time_utc, dw1, dw2, player_1_id, player_2_id) VALUES
      ('done-today', 'CCL-2027', 'ccl', 'Done', '2026-11-20T08:00:00.000Z', 2, 0, 'p1', 'p3'),
      ('done-earlier', 'CCL-2027', 'ccl', 'Done', '2026-11-18T08:00:00.000Z', 2, 0, 'p1', 'p3'),
      ('ccl-error', 'CCL-2027', 'ccl', 'Error', '2026-11-19T08:00:00.000Z', 1, 1, 'p1', 'p3'),
      ('error-week', 'CCL-2027', 'ccl', 'Error', '2026-11-13T13:00:00.000Z', 0, 0, 'p1', 'p3'),
      ('error-old', 'CCL-2027', 'ccl', 'Error', '2026-11-13T11:00:00.000Z', 0, 0, 'p1', 'p3');
    INSERT INTO games (id, duel_id, game_number, player_1_score, player_2_score, player_1_rank, player_2_rank) VALUES
      ('g1', 'ccl-error', 1, 100, 90, 1, 0);
  `);
  const { items } = (await buildDashboard(db, USERS.player, { now: NOW })).blocks.my_duels;
  const byId = new Map(items.map((item) => [item.id, item]));

  const pending = byId.get("pending");
  assert.equal(pending.player_2.association_flag, "fr.png");
  assert.equal(pending.proposed_by_player_id, "p3");
  assert.equal(pending.proposed_time_status, "pending");
  assert.equal(pending.ccl.my_side, 1);
  assert.equal(pending.ccl.case_scenario, "scheduling");
  assert.equal(pending.ccl.player_1.timezone, "Europe/Kyiv");
  assert.equal(pending.ccl.player_2.timezone, "Europe/Paris");
  assert.deepEqual(pending.ccl.cases, []);
  assert.equal(byId.get("planned").ccl.case_scenario, null);

  // Error with a played game; a Done match only while its result may be edited (24 hours after the start).
  assert.equal(byId.get("ccl-error").ccl.case_scenario, "incomplete");
  assert.equal(byId.get("ccl-error").ccl.games.length, 1);
  assert.equal(byId.get("done-today").action, "done");
  assert.equal(byId.get("done-today").ccl.can_edit_result, true);
  assert.equal(byId.has("done-earlier"), false);
  // A match in Error stays for a week after it was played.
  assert.equal(byId.get("error-week").action, "result_error");
  assert.equal(byId.has("error-old"), false);
  // A team match duel has no buttons.
  assert.equal(byId.get("team-duel").ccl, null);
});

test("My matches: a Challenge match has the logo of its period, or the common Challenge logo", async (t) => {
  const db = await createDatabase(t);
  await exec(db, `
    INSERT INTO challenge_periods (id, name, short_name, status, logo) VALUES
      ('cp1', 'Challenge November', 'Nov', 'active', 'nov.png'), ('cp2', 'Challenge December', NULL, 'active', NULL);
    INSERT INTO duels (id, challenge_period_id, status, time_utc, player_1_id, player_2_id) VALUES
      ('challenge-1', 'cp1', 'Planned', '2026-11-25T18:00:00.000Z', 'p1', 'p2'),
      ('challenge-2', 'cp2', 'Planned', '2026-11-26T18:00:00.000Z', 'p1', 'p2');
  `);
  const { items } = (await buildDashboard(db, USERS.player, { now: NOW })).blocks.my_duels;
  const byId = new Map(items.map((item) => [item.id, item]));
  assert.equal(byId.get("challenge-1").tournament.logo, "nov.png");
  assert.equal(byId.get("challenge-1").tournament.name, "Nov");
  assert.equal(byId.get("challenge-2").tournament.logo, "https://carcassonne.gg/gallery/challenges.png");
  assert.equal(byId.get("challenge-2").tournament.name, "Challenge December");
});

test("My matches lists every active match, without paging", async (t) => {
  const db = await createDatabase(t);
  for (let i = 0; i < 12; i += 1) {
    await run(db, "INSERT INTO duels (id, tournament_id, status, player_1_id, player_2_id) VALUES (?, 'CCL-2027', 'Planned', 'p1', 'p2')", [`extra-${i}`]);
  }
  const block = (await buildDashboard(db, USERS.player, { now: NOW })).blocks.my_duels;
  assert.equal(block.count, 19);
  assert.equal(block.items.length, 19);
});

test("player sees the cases they submitted in every tournament, active first", async (t) => {
  const db = await createDatabase(t);
  const dashboard = await buildDashboard(db, USERS.player, { now: NOW });
  const myCases = dashboard.blocks.my_cases;
  // Case 3 was filed by p3, case 5 is deleted; the open and resolved ones by default (by priority: case 4 is high).
  assert.deepEqual(myCases.items.map((item) => [item.id, item.status]), [[4, "resolved"], [1, "open"]]);
  assert.equal(myCases.state, "open");
  assert.equal(myCases.count, 2);
  assert.equal(myCases.active_count, 2);
  assert.equal(myCases.closed_count, 0);
  // A resolved case shows its resolution in the open list.
  assert.equal(myCases.items[0].resolution, "Fixed");
  assert.equal(myCases.items[0].resolved_at, "2026-11-03T10:00:00.000Z");
  assert.equal(myCases.page, 1);
  assert.equal(myCases.total_pages, 1);
  const [, one] = myCases.items;
  assert.equal(one.details, "Player two did not show up");
  assert.equal(one.link, "/player-hub/cases?id=1");
  assert.equal(one.context_link, "/player-hub/tournaments?id=WTCOC");
  assert.equal(one.tournament.name, "WTCOC 2026");
  // Case 4 was resolved more than 7 days ago.
  assert.deepEqual(myCases.recently_resolved, []);

  // The Closed filter: closed ones only; a resolved case moves there once the reporter confirms it.
  const noClosed = (await buildDashboard(db, USERS.player, { now: NOW, query: { my_cases_state: "closed" } })).blocks.my_cases;
  assert.deepEqual(noClosed.items, []);
  await exec(db, "UPDATE cases SET status = 'closed', resolution_code = 'fixed' WHERE id = 4");
  const closed = (await buildDashboard(db, USERS.player, { now: NOW, query: { my_cases_state: "closed" } })).blocks.my_cases;
  assert.deepEqual(closed.items.map((item) => [item.id, item.status]), [[4, "closed"]]);
  assert.equal(closed.count, 1);
  assert.equal(closed.active_count, 1);
  assert.equal(closed.items[0].resolution, "Fixed");
  assert.equal(closed.items[0].resolution_code_label, "Resolved — action taken");
  await exec(db, "UPDATE cases SET status = 'resolved' WHERE id = 4");
  await exec(db, "UPDATE cases SET resolved_at = '2026-11-18 10:00:00' WHERE id = 4");
  const fresh = (await buildDashboard(db, USERS.player, { now: NOW })).blocks.my_cases;
  assert.deepEqual(fresh.recently_resolved, [{ id: 4, resolved_at: "2026-11-18T10:00:00.000Z" }]);
});

test("player sees their open Challenge requests, sent and received", async (t) => {
  const db = await createDatabase(t);
  await exec(db, `
    UPDATE profiles SET gg_elo = 1510.6, gg_rating_position = 12 WHERE id = 'p2';
    INSERT INTO challenge_periods (id, name, short_name, status) VALUES
      ('cp1', 'Challenge November', 'Nov', 'active'), ('cp-old', 'Challenge October', NULL, 'archived');
    INSERT INTO challenge_requests (id, period_id, player_1_id, player_2_id, created_by_player_id, awaiting_player_id,
      status, time_option_1_utc, time_option_2_utc, allows_bo3, allows_bo5, comment, hidden_by_creator_at, created_at, updated_at) VALUES
      ('sent', 'cp1', 'p1', 'p2', 'p1', 'p2', 'pending', '2026-11-22 18:00:00', NULL, 1, 0, 'Evening?', NULL, '2026-11-19 10:00:00', '2026-11-19 10:00:00'),
      ('received', 'cp1', 'p3', 'p1', 'p3', 'p1', 'pending', '2026-11-23 18:00:00', '2026-11-24 19:00:00', 1, 1, NULL, NULL, '2026-11-18 10:00:00', '2026-11-18 10:00:00'),
      ('countered', 'cp1', 'p1', 'p-admin', 'p1', 'p1', 'pending', '2026-11-25 18:00:00', NULL, 0, 1, NULL, NULL, '2026-11-17 10:00:00', '2026-11-17 10:00:00'),
      ('accepted', 'cp1', 'p1', 'p3', 'p1', 'p3', 'accepted', '2026-11-25 18:00:00', NULL, 1, 0, NULL, NULL, '2026-11-17 10:00:00', '2026-11-17 10:00:00'),
      ('removed', 'cp1', 'p1', 'p3', 'p1', 'p3', 'pending', '2026-11-25 18:00:00', NULL, 1, 0, NULL, '2026-11-18', '2026-11-17 10:00:00', '2026-11-17 10:00:00'),
      ('old-period', 'cp-old', 'p1', 'p2', 'p2', 'p1', 'pending', '2026-10-25 18:00:00', NULL, 1, 0, NULL, NULL, '2026-10-17 10:00:00', '2026-10-17 10:00:00'),
      ('other-players', 'cp1', 'p2', 'p3', 'p2', 'p3', 'pending', '2026-11-25 18:00:00', NULL, 1, 0, NULL, NULL, '2026-11-17 10:00:00', '2026-11-17 10:00:00');
    INSERT INTO audit_trail (entity_type, event_type, record_id) VALUES ('challenge_request', 'challenge_request.countered', 'countered');
  `);
  const dashboard = await buildDashboard(db, USERS.player, { now: NOW });
  const requests = dashboard.blocks.my_challenge_requests;
  // Requests that wait for the player first, then the newest.
  assert.deepEqual(requests.items.map((item) => [item.id, item.kind, item.status]), [
    ["received", "received", "pending"],
    ["countered", "sent", "new_time_requested"],
    ["sent", "sent", "pending"],
  ]);
  assert.equal(requests.count, 3);
  assert.equal(requests.sent_count, 2);
  assert.equal(requests.received_count, 1);
  const sent = requests.items.find((item) => item.id === "sent");
  assert.deepEqual(sent.opponent, { id: "p2", name: "two", association_flag: null, gg_elo: 1510.6, bga_elo: 260, gg_rank: 12 });
  assert.deepEqual(sent.period, { id: "cp1", name: "Nov" });
  assert.deepEqual(sent.time_options_utc, ["2026-11-22T18:00:00.000Z"]);
  assert.deepEqual(sent.formats, ["Bo3"]);
  assert.equal(sent.comment, "Evening?");
  assert.equal(sent.link, "https://carcassonne.gg/player-hub/challenges/");
  const received = requests.items.find((item) => item.id === "received");
  assert.equal(received.opponent.association_flag, "de.png");
  assert.equal(received.awaiting_me, true);
  assert.deepEqual(received.formats, ["Bo3", "Bo5"]);

  assert.deepEqual(await loadMyChallengeRequests(db, { playerId: "" }), { count: 0, sent_count: 0, received_count: 0, items: [] });
  // Admins without a player profile get no Challenge requests block.
  const admin = await buildDashboard(db, USERS.tournamentAdmin, { now: NOW });
  assert.equal(admin.blocks.my_challenge_requests, undefined);
});

test("an admin's own case is in My cases only, and their own comment is marked", async (t) => {
  const db = await createDatabase(t);
  await ensureCommentsSchema(db);
  await exec(db, `
    INSERT INTO cases (id, case_type, category, status, priority, details, submitted_by_player_id,
      submitted_by_user_id, tournament_id, created_at) VALUES
      (8, 'problem', NULL, 'open', 'normal', 'My own problem', 'p-admin', 1, 'WTCOC', '2026-11-19 10:00:00'),
      (9, 'problem', NULL, 'open', 'normal', 'Sent before the profile was linked', NULL, 1, 'WTCOC', '2026-11-19 11:00:00');
    INSERT INTO comments (entity_type, entity_id, visibility, body, author_role, author_user_id, created_at) VALUES
      ('tournament_case', '8', 'public', 'More details', 'agent', 1, '2026-11-19 12:00:00');
  `);
  const admin = await buildDashboard(db, USERS.globalAdmin, { now: NOW });
  const openIds = admin.blocks.cases.items.map((item) => item.id);
  assert.equal(openIds.includes(8), false);
  assert.equal(openIds.includes(9), false);
  const own = admin.blocks.my_cases.items.find((item) => item.id === 8);
  assert.equal(own.last_comment.by_me, true);
  // Another admin still handles it in Open cases.
  const other = await buildDashboard(db, { id: 5, admin: 1, player_id: "" }, { now: NOW });
  assert.equal(other.blocks.cases.items.some((item) => item.id === 8), true);
});

test("player case context links never open the admin edit mode", () => {
  assert.equal(buildCaseContextLink({ tournament_id: "WTCOC", match_id: "M1" }), "/player-hub/tournaments?id=WTCOC");
  assert.equal(buildCaseContextLink({ related_entity_type: "fantasy_league", related_entity_id: "CCL-2027-Q" }), null);
  assert.equal(buildCaseContextLink({ challenge_period_id: "cp1" }), "/player-hub/challenges");
  assert.equal(buildCaseContextLink({}), null);
});

test("case comments on the Dashboard, and the cases about the other side", async (t) => {
  const db = await createDatabase(t);
  await ensureCommentsSchema(db);
  // Case 1: p1 reported p2 (the other side); the duel is p3 vs p2.
  await exec(db, `
    INSERT INTO comments (entity_type, entity_id, visibility, body, author_role, created_at) VALUES
      ('tournament_case', '1', 'public', 'We are checking', 'agent', '2026-11-15 10:00:00'),
      ('tournament_case', '1', 'public', 'Thanks', 'reporter', '2026-11-15 11:00:00'),
      ('tournament_case', '1', 'counterparty', 'Did you play?', 'agent', '2026-11-16 10:00:00'),
      ('tournament_case', '4', 'public', 'Deleted', 'agent', '2026-11-16 10:00:00');
    UPDATE comments SET deleted_at = '2026-11-17' WHERE body = 'Deleted';
  `);
  const reporter = await buildDashboard(db, USERS.player, { now: NOW });
  const mine = reporter.blocks.my_cases.items.find((item) => item.id === 1);
  // The reporter counts only public comments: the thread with the other side is not theirs.
  assert.equal(mine.comments_count, 2);
  assert.equal(mine.last_agent_reply_at, "2026-11-15T10:00:00.000Z");
  // The latest comment the viewer reads: the reporter wrote last, so nothing waits for them.
  assert.deepEqual(mine.last_comment, { id: 2, author_role: "reporter", created_at: "2026-11-15T11:00:00.000Z", by_me: false });
  // Case 4 is resolved, so it is in the open list; its only comment was deleted.
  const resolvedMine = reporter.blocks.my_cases.items.find((item) => item.id === 4);
  assert.equal(resolvedMine.comments_count, 0);
  assert.equal(resolvedMine.last_comment, null);
  assert.equal(resolvedMine.last_agent_message, null);
  // An active case gets no admin message: My cases shows it under the resolution only.
  assert.equal(mine.last_agent_message, null);
  assert.equal(reporter.blocks.my_cases.resolved_count, 1);
  assert.equal(reporter.blocks.cases_about_me, undefined);

  // The admin answers in the conversation and resolves: the latest public admin comment comes with the case.
  await exec(db, `
    INSERT INTO comments (entity_type, entity_id, visibility, body, author_role, created_at) VALUES
      ('tournament_case', '4', 'internal', 'Note for admins', 'agent', '2026-11-18 09:00:00'),
      ('tournament_case', '4', 'public', 'Your result is fixed', 'agent', '2026-11-18 09:30:00'),
      ('tournament_case', '4', 'internal', 'Later note', 'agent', '2026-11-18 09:40:00');
  `);
  const answered = (await buildDashboard(db, USERS.player, { now: NOW })).blocks.my_cases.items.find((item) => item.id === 4);
  assert.deepEqual(answered.last_agent_message, { body: "Your result is fixed", created_at: "2026-11-18T09:30:00.000Z" });

  const admin = await buildDashboard(db, USERS.globalAdmin, { now: NOW });
  const adminCase = admin.blocks.cases.items.find((item) => item.id === 1);
  assert.equal(adminCase.comments_count, 3);
  assert.equal(adminCase.last_agent_reply_at, "2026-11-16T10:00:00.000Z");
  assert.deepEqual(adminCase.last_comment, { id: 3, author_role: "agent", created_at: "2026-11-16T10:00:00.000Z", by_me: false });

  const otherSide = await buildDashboard(db, { id: 9, admin: 0, player_id: "p2" }, { now: NOW });
  const aboutMe = otherSide.blocks.cases_about_me;
  assert.deepEqual(aboutMe.items.map((item) => item.id), [1]);
  assert.equal(aboutMe.active_count, 1);
  assert.equal(aboutMe.items[0].last_agent_request_at, "2026-11-16T10:00:00.000Z");
  assert.equal(aboutMe.items[0].resolution, null);
  // The other side's own thread: the admin's question is the latest comment there.
  assert.equal(aboutMe.items[0].last_comment.id, 3);
  assert.equal(aboutMe.items[0].last_comment.author_role, "agent");
  assert.equal(aboutMe.items[0].link, "/player-hub/cases?id=1");
  assert.equal(aboutMe.items[0].details, undefined);
  // The row shows the match: both players with their flags (Poland has none).
  assert.deepEqual(aboutMe.items[0].duel, {
    id: "error",
    player_1: { id: "p3", name: "three", association_flag: "de.png" },
    player_2: { id: "p2", name: "two", association_flag: null },
  });
  assert.deepEqual(mine.duel, aboutMe.items[0].duel);
  // Paged like My cases: the case is open, so the Closed filter lists nothing.
  assert.equal(aboutMe.total_count, 1);
  assert.equal(aboutMe.closed_count, 0);
  const aboutMeClosed = (await buildDashboard(db, { id: 9, admin: 0, player_id: "p2" }, {
    now: NOW, query: { about_me_state: "closed" },
  })).blocks.cases_about_me;
  assert.equal(aboutMeClosed.state, "closed");
  assert.deepEqual(aboutMeClosed.items, []);
  // p3 plays the duel, but the case names p2 as the player it is about.
  const duelPlayer = await buildDashboard(db, { id: 10, admin: 0, player_id: "p3" }, { now: NOW });
  assert.equal(duelPlayer.blocks.cases_about_me, undefined);
});

test("player without a profile and without admin rights gets no blocks", async (t) => {
  const db = await createDatabase(t);
  const dashboard = await buildDashboard(db, USERS.nobody, { now: NOW });
  assert.deepEqual(dashboard.blocks, {});
});

test("GET /dashboard is registered behind requireAuthenticated", async (t) => {
  const db = await createDatabase(t);
  const routes = new Map();
  const requireAuthenticated = () => {};
  registerDashboardRoutes(
    { get: (path, ...handlers) => routes.set(path, handlers) },
    { db, requireAuthenticated, now: () => NOW, logger: { error() {} } }
  );
  const handlers = routes.get("/dashboard");
  assert.equal(handlers[0], requireAuthenticated);
  const result = {};
  await handlers.at(-1)(
    { user: USERS.player, query: {} },
    { set() {}, status(code) { result.status = code; return this; }, json(body) { result.body = body; return this; } }
  );
  assert.equal(result.status, undefined);
  assert.equal(result.body.ok, true);
  assert.ok(result.body.blocks.my_duels);
});

test("case lists say whom a waiting case waits for, for how long, and who solved a case", async (t) => {
  const db = await createDatabase(t);
  await exec(db, `
    UPDATE cases SET status = 'waiting', waiting_on = 'reporter', waiting_since = '2026-11-17 10:00:00' WHERE id = 1;
    UPDATE cases SET submitted_by_user_id = 3, resolution_code = 'answered', resolved_by_user_id = 3 WHERE id = 4;
  `);
  // The waiting case stays among the open ones.
  const admin = (await buildDashboard(db, USERS.globalAdmin, { now: NOW })).blocks.cases;
  const waiting = admin.items.find((item) => item.id === 1);
  assert.equal(waiting.status, "waiting");
  assert.equal(waiting.waiting_on, "reporter");
  assert.equal(waiting.days_waiting, 3);
  assert.equal(waiting.resolved_by, null);
  const closed = (await buildDashboard(db, USERS.globalAdmin, { now: NOW, query: { cases_state: "closed" } })).blocks.cases;
  const solved = closed.items.find((item) => item.id === 4);
  assert.equal(solved.resolved_by, "reporter");
  assert.equal(solved.resolution_code, "answered");
  assert.equal(solved.waiting_on, null);

  const mine = (await buildDashboard(db, USERS.player, { now: NOW })).blocks.my_cases;
  // The resolved case stays in the reporter's open list until they confirm it.
  assert.deepEqual(mine.items.map((item) => [item.id, item.status, item.waiting_on]), [[4, "resolved", null], [1, "waiting", "reporter"]]);
  assert.equal(mine.active_count, 2);
  assert.equal(mine.items[0].resolution_code_label, "Answered");
});
