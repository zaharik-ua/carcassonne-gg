// Player Hub dashboard: GET /dashboard returns the blocks the current user may see.
// - Global admins (users.admin = 1): open cases of all tournaments, news proposals in Draft,
//   new users with a linked BGA profile.
// - Tournament admins: only tournaments where the user has role = admin in tournament_access_users
//   (global admins too): open cases of those tournaments (global admins see all), unplanned duels
//   with a structured deadline (tournament_stages, CCL for now) and duels in Error.
// - Fantasy league admins (fantasy_league_admins): open cases of their leagues (Feedback from the Fantasy page).
// - Players with a linked profile: their own active duels, the cases they submitted (all tournaments)
//   and their open Challenge requests, sent and received.
//   My matches lists all of them (no paging); a CCL match carries `ccl`, the match as the tournament page
//   gets it, so that the player can act on it from the Dashboard. A Done CCL match stays in the list while
//   its players may still edit the result.
// - The other side of a case (cases_about_me): cases about the player that an admin asked them about
//   or that have a resolution; paged with the Closed filter, like My cases.
// My cases and Cases about me keep a resolved case in the open list, with its resolution, until the reporter
// confirms it (Issue solved) and it is closed; Open cases of the admins list it under Closed.
// The rows of My cases and Cases about me carry the duel's players with their flags (`duel`).
// Blocks list records with a link; a case opens on its case page (/player-hub/cases?id=N), where global
// admins can also close or delete it (tournament-cases.js).

import { loadCclPlayerMatches } from "./ccl-match-routes.js";
import { CCL_MATCH_SOURCE_TYPE } from "./ccl-matches.js";
import { CCL_RESULT_EDIT_HOURS } from "./ccl-result-edit.js";
import {
  CASE_COMMENT_ENTITY,
  CASE_RESOLUTION_CODE_LABELS,
  OPEN_TOURNAMENT_CASE_STATUSES,
  TOURNAMENT_CASE_STATUSES,
  buildCaseContextLink,
  caseResolvedBy,
  buildCasePageLink,
} from "./tournament-cases.js";

export const DASHBOARD_BLOCK_LIMIT = 10;
export const DEFAULT_DAYS_BEFORE_DEADLINE = 7;
export const MAX_DAYS_BEFORE_DEADLINE = 60;
export const NEW_USERS_DAYS = 7;
// The unplanned duels, error duels, new users and the case lists (Open cases, My cases) are paged; the other
// blocks show their first DASHBOARD_BLOCK_LIMIT records.
export const PAGE_SIZES = [10, 20, 50];
export const PLANNING_STATUSES = ["deadline_passed", "no_proposal", "time_proposed", "change_pending"];
// Unplanned duels with an active time proposal, by when the proposed time is: within N hours, or already passed.
export const PROPOSED_TIME_WINDOWS = { "4h": 4, "12h": 12, "1d": 24, passed: 0 };

const DAY_MS = 24 * 60 * 60 * 1000;
const OPEN_DUEL_STATUSES = ["draft", "planned", "in progress", "requested new time"];
const PLAYER_DUEL_STATUSES = [...OPEN_DUEL_STATUSES, "error"];

const text = (value) => String(value ?? "").trim();
const sqlList = (values) => values.map((value) => `'${value}'`).join(", ");

function dbAll(db, sql, params = []) {
  return new Promise((resolve, reject) => {
    db.all(sql, params, (error, rows) => (error ? reject(error) : resolve(rows || [])));
  });
}

export function parseDaysBeforeDeadline(value) {
  const raw = text(value);
  if (!raw) return DEFAULT_DAYS_BEFORE_DEADLINE;
  const days = Number(raw);
  if (!Number.isInteger(days) || days < 0) return DEFAULT_DAYS_BEFORE_DEADLINE;
  return Math.min(days, MAX_DAYS_BEFORE_DEADLINE);
}

export function parsePlanningStatusFilter(value) {
  const raw = text(value).toLowerCase();
  return PLANNING_STATUSES.includes(raw) ? raw : null;
}

export function parsePageSize(value) {
  const size = Number(text(value));
  return PAGE_SIZES.includes(size) ? size : PAGE_SIZES[0];
}

// One page of `items`; a page past the end (e.g. after a filter narrowed the list) shows the last page.
export function paginate(items, page, pageSize) {
  const totalPages = Math.max(1, Math.ceil(items.length / pageSize));
  const currentPage = Math.min(page, totalPages);
  return {
    items: items.slice((currentPage - 1) * pageSize, currentPage * pageSize),
    page: currentPage,
    page_size: pageSize,
    total_pages: totalPages,
  };
}

export function parsePage(value) {
  const page = Number(text(value));
  return Number.isInteger(page) && page > 0 ? page : 1;
}

export function parseProposedTimeFilter(value) {
  const raw = text(value).toLowerCase();
  return Object.prototype.hasOwnProperty.call(PROPOSED_TIME_WINDOWS, raw) ? raw : null;
}

function toIso(value) {
  const raw = text(value);
  if (!raw) return null;
  const withZone = /[zZ]|[+-]\d{2}:?\d{2}$/.test(raw) ? raw : `${raw.replace(" ", "T")}Z`;
  const ts = Date.parse(withZone);
  return Number.isFinite(ts) ? new Date(ts).toISOString() : null;
}

function daysBetween(fromIso, toIsoValue) {
  const from = Date.parse(fromIso || "");
  const to = Date.parse(toIsoValue || "");
  if (!Number.isFinite(from) || !Number.isFinite(to)) return null;
  return Math.floor((to - from) / DAY_MS);
}

// `flagOf(row, playerId, profileAssociation)`: the association flag of the player, when the block shows flags.
function playerOf(row, prefix, flagOf = null) {
  const id = text(row[`${prefix}_id`]);
  if (!id) return null;
  const association = text(row[`${prefix}_association`]) || null;
  return {
    id,
    name: text(row[`${prefix}_nickname`]) || text(row[`${prefix}_name`]) || id,
    association,
    ...(flagOf ? { association_flag: flagOf(row, id, association) } : {}),
  };
}

// Association id as the CCL slots store it (ccl-routes.js ASSOCIATION_ID_SQL): the code, else ASSOCIATION_<rowid>.
const ASSOCIATION_ID_SQL = "COALESCE(NULLIF(trim(a.code), ''), printf('ASSOCIATION_%s', a.rowid))";

// Flags of the unplanned duels' players, as the tournament page shows them: the association of the
// player's slot in that tournament (tournament_players), else the association of the profile.
async function loadAssociationFlags(db) {
  const rows = await dbAll(db, `SELECT ${ASSOCIATION_ID_SQL} AS id, a.flag FROM associations a`);
  return new Map(rows.filter((row) => text(row.flag)).map((row) => [text(row.id).toUpperCase(), text(row.flag)]));
}

async function loadFlagResolver(db, tournamentIds) {
  const [flags, slots] = await Promise.all([
    loadAssociationFlags(db),
    dbAll(
      db,
      `
        SELECT upper(trim(tournament_id)) AS tournament_id, trim(player_id) AS player_id, association_id
        FROM tournament_players
        WHERE upper(trim(tournament_id)) IN (${tournamentIds.map(() => "?").join(", ")})
          AND trim(COALESCE(player_id, '')) <> ''
          AND trim(COALESCE(association_id, '')) <> ''
      `,
      tournamentIds.map((id) => id.toUpperCase())
    ),
  ]);
  const slotAssociations = new Map(slots.map((row) => [`${row.tournament_id}|${row.player_id}`, text(row.association_id)]));
  return (row, playerId, profileAssociation) => {
    const slotAssociation = slotAssociations.get(`${text(row.tournament_id).toUpperCase()}|${playerId}`);
    return flags.get(text(slotAssociation || profileAssociation).toUpperCase()) || null;
  };
}

function contactsOf(row, prefix) {
  const contacts = {};
  for (const field of ["telegram", "whatsapp", "discord", "contact_email"]) {
    const value = text(row[`${prefix}_${field}`]);
    if (value) contacts[field] = value;
  }
  return contacts;
}

const CHALLENGE_LOGO = "https://carcassonne.gg/gallery/challenges.png";

// A Challenge match shows the logo of its period (the common Challenge logo without one), and the period's
// name when it has no tournament.
function tournamentOf(row) {
  const id = text(row.tournament_id);
  const isChallenge = Boolean(text(row.challenge_period_id));
  return {
    id,
    name: text(row.tournament_short_title) || text(row.tournament_name)
      || text(row.challenge_period_short_name) || text(row.challenge_period_name) || id,
    logo: (isChallenge ? text(row.challenge_period_logo) || CHALLENGE_LOGO : text(row.tournament_logo)) || null,
  };
}

// Where an admin or a player opens the duel in Player Hub. `adminPage`: a duel of a structured
// tournament (CCL) opens its own match page, which only tournament admins have.
export function buildDuelLink(row, { adminPage = false } = {}) {
  const tournamentId = text(row.tournament_id);
  if (text(row.challenge_period_id)) return "/player-hub/challenges";
  if (!tournamentId) return null;
  const params = new URLSearchParams({ id: tournamentId });
  const matchId = text(row.match_id) || (adminPage && text(row.group_id) ? text(row.id) : "");
  if (matchId) {
    params.set("edit", "1");
    params.set("match_id", matchId);
  }
  return `/player-hub/tournaments?${params.toString()}`;
}

// Planning state of an open duel that has a deadline, in the order of the dashboard table.
export function getPlanningStatus(row, nowIso) {
  const deadline = toIso(row.deadline_utc);
  if (deadline && deadline < nowIso) return "deadline_passed";
  const proposal = text(row.proposed_time_status).toLowerCase();
  if (proposal === "pending") return "time_proposed";
  if (proposal === "change_pending") return "change_pending";
  if (!text(row.time_utc)) return "no_proposal";
  return null;
}

// `contacts`: also the player's contacts and whether the player has a site user (users.bga_id = profiles.id).
const PLAYER_COLUMNS = (alias, prefix, { contacts = false } = {}) => [
  `${alias}.id AS ${prefix}_id`,
  ...(contacts ? [`EXISTS (SELECT 1 FROM users u WHERE trim(u.bga_id) = ${alias}.id) AS ${prefix}_has_user`] : []),
  `${alias}.bga_nickname AS ${prefix}_nickname`,
  `${alias}.name AS ${prefix}_name`,
  `${alias}.association AS ${prefix}_association`,
  ...(contacts ? ["telegram", "whatsapp", "discord", "contact_email"].map((field) => `${alias}.${field} AS ${prefix}_${field}`) : []),
].join(", ");

const DUEL_BASE_SQL = (options = {}) => `
  SELECT
    d.id, d.tournament_id, d.match_id, d.challenge_period_id, d.group_id, d.status, d.time_utc, d.deadline_utc,
    d.proposed_time_status, d.proposed_time_utc, d.proposed_time_by_player_id,
    d.round_name, d.group_name, d.stage, d.duel_format, d.results_last_error, d.results_checked_at,
    t.name AS tournament_name, t.short_title AS tournament_short_title, t.logo AS tournament_logo,
    cp.name AS challenge_period_name, cp.short_name AS challenge_period_short_name, cp.logo AS challenge_period_logo,
    m.time_utc AS match_time_utc,
    ${PLAYER_COLUMNS("p1", "player_1", options)},
    ${PLAYER_COLUMNS("p2", "player_2", options)}
  FROM duels d
  LEFT JOIN tournaments t ON upper(trim(t.id)) = upper(trim(d.tournament_id))
  LEFT JOIN challenge_periods cp ON cp.id = d.challenge_period_id
  LEFT JOIN matches m ON m.id = d.match_id AND m.deleted_at IS NULL
  LEFT JOIN profiles p1 ON p1.id = d.player_1_id AND p1.deleted_at IS NULL
  LEFT JOIN profiles p2 ON p2.id = d.player_2_id AND p2.deleted_at IS NULL
`;

const LIVE_DUEL_SQL = `
  d.deleted_at IS NULL
  AND COALESCE(d.is_test, 0) = 0
  AND COALESCE(t.is_test, 0) = 0
`;

function duelSummary(row, flagOf = null) {
  return {
    id: row.id,
    tournament: tournamentOf(row),
    stage: text(row.stage) || null,
    group: text(row.group_name) || null,
    round: text(row.round_name) || null,
    status: text(row.status) || null,
    time_utc: toIso(row.time_utc) || toIso(row.match_time_utc),
    deadline_utc: toIso(row.deadline_utc),
    player_1: playerOf(row, "player_1", flagOf),
    player_2: playerOf(row, "player_2", flagOf),
    link: buildDuelLink(row),
  };
}

export async function loadAdminTournaments(db, userId) {
  if (!userId) return [];
  const rows = await dbAll(
    db,
    `
      SELECT DISTINCT trim(tau.tournament_id) AS id, t.name, t.short_title
      FROM tournament_access_users tau
      LEFT JOIN tournaments t ON upper(trim(t.id)) = upper(trim(tau.tournament_id))
      WHERE tau.tournament_entity_type = 'tournament'
        AND tau.user_id = ?
        AND lower(trim(tau.role)) = 'admin'
        AND trim(COALESCE(tau.tournament_id, '')) <> ''
      ORDER BY COALESCE(t.short_title, t.name, tau.tournament_id) COLLATE NOCASE
    `,
    [userId]
  );
  return rows.map((row) => ({ id: row.id, name: text(row.short_title) || text(row.name) || row.id }));
}

const placeholders = (values) => values.map(() => "?").join(", ");

// related_entity_type of a case about a Fantasy league (tournament-cases.js FANTASY_LEAGUE_ENTITY).
const FANTASY_LEAGUE_ENTITY = "fantasy_league";
// Where a league admin manages Fantasy leagues.
export const FANTASY_ADMIN_URL = "/player-hub/fantasy";

async function tableExists(db, name) {
  const rows = await dbAll(db, "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ? LIMIT 1", [name]);
  return rows.length > 0;
}

// Fantasy leagues where the user is a league admin; [] before the fantasy schema exists.
export async function loadFantasyAdminLeagues(db, userId) {
  if (!userId || !(await tableExists(db, "fantasy_league_admins")) || !(await tableExists(db, "fantasy_leagues"))) return [];
  const rows = await dbAll(
    db,
    `
      SELECT l.id, l.name
      FROM fantasy_league_admins a
      JOIN fantasy_leagues l ON upper(trim(l.id)) = upper(trim(a.league_id))
      WHERE a.user_id = ?
      ORDER BY l.name COLLATE NOCASE, l.id
    `,
    [userId]
  );
  return rows.map((row) => ({ id: row.id, name: text(row.name) || row.id }));
}

// The Fantasy league columns of a case query: the league name, when the fantasy schema exists.
async function fantasyLeagueSql(db) {
  return (await tableExists(db, "fantasy_leagues"))
    ? {
      columns: "fl.id AS fantasy_league_id, fl.name AS fantasy_league_name",
      join: `LEFT JOIN fantasy_leagues fl ON c.related_entity_type = '${FANTASY_LEAGUE_ENTITY}' AND upper(trim(fl.id)) = upper(trim(c.related_entity_id))`,
    }
    : { columns: "NULL AS fantasy_league_id, NULL AS fantasy_league_name", join: "" };
}

function fantasyLeagueOf(row) {
  if (text(row.related_entity_type) !== FANTASY_LEAGUE_ENTITY) return null;
  const id = text(row.fantasy_league_id) || text(row.related_entity_id);
  return id ? { id, name: text(row.fantasy_league_name) || id } : null;
}

// The proposed time of an unplanned duel with an active proposal is within the window (or already passed).
export function matchesProposedTimeWindow(item, window, nowIso) {
  if (!window) return true;
  const hasProposal = item.proposed_time_status === "pending" || item.proposed_time_status === "change_pending";
  const proposedTs = Date.parse(item.proposed_time_utc || "");
  if (!hasProposal || !Number.isFinite(proposedTs)) return false;
  const nowTs = Date.parse(nowIso);
  if (window === "passed") return proposedTs < nowTs;
  return proposedTs >= nowTs && proposedTs <= nowTs + PROPOSED_TIME_WINDOWS[window] * 60 * 60 * 1000;
}

const emptyStatusCounts = () => Object.fromEntries(PLANNING_STATUSES.map((status) => [status, 0]));
// The counter tiles: unplanned duels within the days window, whatever the Status and Proposed time filters.
const emptyUnplannedMetrics = () => ({ total: 0, deadline_passed: 0, no_proposal: 0, time_proposed: 0, proposed_time_passed: 0 });

export async function loadUnplannedDuels(db, {
  tournamentIds, nowIso, days, planningStatus = null, proposedTime = null, page = 1, pageSize = PAGE_SIZES[0],
}) {
  if (!tournamentIds.length) {
    return {
      count: 0, items: [], status_counts: emptyStatusCounts(), metrics: emptyUnplannedMetrics(),
      page: 1, page_size: pageSize, total_pages: 1,
    };
  }
  const limitIso = new Date(Date.parse(nowIso) + days * DAY_MS).toISOString();
  const rows = await dbAll(
    db,
    `
      ${DUEL_BASE_SQL({ contacts: true })}
      WHERE ${LIVE_DUEL_SQL}
        AND upper(trim(d.tournament_id)) IN (${placeholders(tournamentIds)})
        AND d.group_id IS NOT NULL
        AND trim(COALESCE(d.deadline_utc, '')) <> ''
        AND julianday(d.deadline_utc) <= julianday(?)
        AND trim(COALESCE(d.player_1_id, '')) <> ''
        AND trim(COALESCE(d.player_2_id, '')) <> ''
        AND lower(trim(COALESCE(d.status, ''))) IN (${sqlList(OPEN_DUEL_STATUSES)})
      ORDER BY julianday(d.deadline_utc) ASC, d.tournament_id, d.group_name, d.bracket_no
    `,
    [...tournamentIds.map((id) => id.toUpperCase()), limitIso]
  );
  const flagOf = rows.length ? await loadFlagResolver(db, tournamentIds) : null;
  const items = [];
  // Counts by status follow the proposed time filter, so each status option shows what it would list.
  const statusCounts = emptyStatusCounts();
  const metrics = emptyUnplannedMetrics();
  for (const row of rows) {
    const status = getPlanningStatus(row, nowIso);
    if (!status) continue;
    const deadline = toIso(row.deadline_utc);
    const proposedBy = text(row.proposed_time_by_player_id);
    const summary = duelSummary(row, flagOf);
    const item = {
      ...summary,
      player_1: summary.player_1 && { ...summary.player_1, has_user: !!row.player_1_has_user },
      player_2: summary.player_2 && { ...summary.player_2, has_user: !!row.player_2_has_user },
      link: buildDuelLink(row, { adminPage: true }),
      duel_format: text(row.duel_format) || null,
      planning_status: status,
      days_to_deadline: daysBetween(nowIso, deadline),
      proposed_time_status: text(row.proposed_time_status).toLowerCase() || null,
      proposed_time_utc: toIso(row.proposed_time_utc),
      proposed_by_player_id: proposedBy || null,
      player_1_contacts: contactsOf(row, "player_1"),
      player_2_contacts: contactsOf(row, "player_2"),
    };
    metrics.total += 1;
    if (status === "deadline_passed") metrics.deadline_passed += 1;
    if (status === "no_proposal") metrics.no_proposal += 1;
    if (status === "time_proposed") metrics.time_proposed += 1;
    if (matchesProposedTimeWindow(item, "passed", nowIso)) metrics.proposed_time_passed += 1;
    if (!matchesProposedTimeWindow(item, proposedTime, nowIso)) continue;
    statusCounts[status] += 1;
    if (planningStatus && status !== planningStatus) continue;
    items.push(item);
  }
  return { count: items.length, status_counts: statusCounts, metrics, ...paginate(items, page, pageSize) };
}

export async function loadErrorDuels(db, { tournamentIds, page = 1, pageSize = PAGE_SIZES[0] }) {
  if (!tournamentIds.length) return { count: 0, items: [], page: 1, page_size: pageSize, total_pages: 1 };
  const rows = await dbAll(
    db,
    `
      ${DUEL_BASE_SQL()}
      WHERE ${LIVE_DUEL_SQL}
        AND upper(trim(d.tournament_id)) IN (${placeholders(tournamentIds)})
        AND lower(trim(COALESCE(d.status, ''))) = 'error'
      ORDER BY julianday(COALESCE(d.results_checked_at, d.updated_at)) DESC, d.id
    `,
    tournamentIds.map((id) => id.toUpperCase())
  );
  const flagOf = rows.length ? await loadFlagResolver(db, tournamentIds) : null;
  const items = rows.map((row) => ({
    ...duelSummary(row, flagOf),
    error: text(row.results_last_error) || null,
    checked_at: toIso(row.results_checked_at),
  }));
  return { count: items.length, ...paginate(items, page, pageSize) };
}

export async function loadNewsDrafts(db, { nowIso }) {
  const rows = await dbAll(
    db,
    `
      SELECT n.id, n.title, n.created_at, n.tournament_id, n.created_by,
        p.bga_nickname AS author_nickname, p.name AS author_name,
        t.name AS tournament_name, t.short_title AS tournament_short_title
      FROM news n
      LEFT JOIN profiles p ON p.id = n.created_by AND p.deleted_at IS NULL
      LEFT JOIN tournaments t ON upper(trim(t.id)) = upper(trim(n.tournament_id))
      WHERE n.deleted_at IS NULL
        AND COALESCE(n.is_proposal, 0) = 1
        AND lower(trim(COALESCE(n.status, ''))) = 'draft'
      ORDER BY julianday(n.created_at) ASC, n.id ASC
    `
  );
  return {
    count: rows.length,
    items: rows.slice(0, DASHBOARD_BLOCK_LIMIT).map((row) => {
      const createdAt = toIso(row.created_at);
      return {
        id: row.id,
        title: text(row.title),
        author: text(row.created_by)
          ? { id: text(row.created_by), name: text(row.author_nickname) || text(row.author_name) || text(row.created_by) }
          : null,
        tournament: text(row.tournament_id) ? tournamentOf(row) : null,
        created_at: createdAt,
        days_waiting: daysBetween(createdAt, nowIso),
        link: `/player-hub/news?edit=1&news_id=${encodeURIComponent(row.id)}`,
      };
    }),
  };
}

export async function loadNewUsers(db, { nowIso, page = 1, pageSize = PAGE_SIZES[0] }) {
  const sinceIso = new Date(Date.parse(nowIso) - NEW_USERS_DAYS * DAY_MS).toISOString();
  const rows = await dbAll(
    db,
    `
      SELECT u.id AS user_id, u.name AS user_name, u.created_at,
        p.id AS profile_id, p.bga_nickname, p.name AS profile_name, p.association, p.bga_elo
      FROM users u
      JOIN profiles p ON p.id = u.bga_id AND p.deleted_at IS NULL
      WHERE julianday(u.created_at) >= julianday(?)
      ORDER BY julianday(u.created_at) DESC, u.id DESC
    `,
    [sinceIso]
  );
  const flags = rows.length ? await loadAssociationFlags(db) : new Map();
  const items = rows.map((row) => ({
    user_id: row.user_id,
    name: text(row.profile_name) || text(row.user_name) || null,
    bga_nickname: text(row.bga_nickname) || null,
    association: text(row.association) || null,
    association_flag: flags.get(text(row.association).toUpperCase()) || null,
    bga_elo: row.bga_elo ?? null,
    created_at: toIso(row.created_at),
    link: `https://carcassonne.gg/player/?id=${encodeURIComponent(row.profile_id)}`,
  }));
  return { count: items.length, days: NEW_USERS_DAYS, ...paginate(items, page, pageSize) };
}

const OPEN_CASE_STATUSES = OPEN_TOURNAMENT_CASE_STATUSES;
const CASE_PRIORITY_ORDER = ["urgent", "high", "normal", "low"];

// Every case opens on its case page; the record it is about is its context_link.
export const buildCaseLink = buildCasePageLink;

// Comments of each case: how many the viewer's visibilities hold, when an admin last wrote
// (in `agentVisibilities`) and the latest of them (`last_comment`: id, author role, time, `by_me` when
// `viewerUserId` wrote it), from which the Dashboard tells whose turn it is to answer. An empty map before
// the comments schema exists.
async function loadCaseCommentStats(db, caseIds, { visibilities, agentVisibilities = visibilities, viewerUserId = null }) {
  if (!caseIds.length || !(await tableExists(db, "comments"))) return new Map();
  const rows = await dbAll(
    db,
    `
      SELECT entity_id,
        SUM(CASE WHEN visibility IN (${sqlList(visibilities)}) THEN 1 ELSE 0 END) AS comments_count,
        MAX(CASE WHEN author_role = 'agent' AND visibility IN (${sqlList(agentVisibilities)}) THEN created_at END) AS last_agent_reply_at
      FROM comments
      WHERE entity_type = ? AND deleted_at IS NULL AND entity_id IN (${placeholders(caseIds)})
      GROUP BY entity_id
    `,
    [CASE_COMMENT_ENTITY, ...caseIds.map(String)]
  );
  const latest = await dbAll(
    db,
    `
      SELECT cm.entity_id, cm.id, cm.author_role, cm.author_user_id, cm.created_at
      FROM comments cm
      WHERE cm.id IN (
        SELECT MAX(id) FROM comments
        WHERE entity_type = ? AND deleted_at IS NULL AND visibility IN (${sqlList(visibilities)})
          AND entity_id IN (${placeholders(caseIds)})
        GROUP BY entity_id
      )
    `,
    [CASE_COMMENT_ENTITY, ...caseIds.map(String)]
  );
  const lastComments = new Map(latest.map((row) => [String(row.entity_id), {
    id: row.id,
    author_role: text(row.author_role),
    created_at: toIso(row.created_at),
    by_me: viewerUserId !== null && Number(row.author_user_id) === Number(viewerUserId),
  }]));
  return new Map(rows.map((row) => [String(row.entity_id), {
    comments_count: Number(row.comments_count || 0),
    last_agent_reply_at: toIso(row.last_agent_reply_at),
    last_comment: lastComments.get(String(row.entity_id)) || null,
  }]));
}

const commentStatsOf = (stats, id) => stats.get(String(id))
  || { comments_count: 0, last_agent_reply_at: null, last_comment: null };

// The latest public admin comment of each case (body, time): My cases shows it under the resolution of a
// resolved or closed case, since an admin often answers in the conversation and then resolves the case.
// An empty map before the comments schema exists.
async function loadLastAgentMessages(db, caseIds) {
  if (!caseIds.length || !(await tableExists(db, "comments"))) return new Map();
  const rows = await dbAll(
    db,
    `
      SELECT cm.entity_id, cm.body, cm.created_at
      FROM comments cm
      WHERE cm.id IN (
        SELECT MAX(id) FROM comments
        WHERE entity_type = ? AND deleted_at IS NULL AND visibility = 'public' AND author_role = 'agent'
          AND entity_id IN (${placeholders(caseIds)})
        GROUP BY entity_id
      )
    `,
    [CASE_COMMENT_ENTITY, ...caseIds.map(String)]
  );
  return new Map(rows
    .filter((row) => text(row.body))
    .map((row) => [String(row.entity_id), { body: text(row.body), created_at: toIso(row.created_at) }]));
}

// The case lists of the Dashboard show the open cases (open, in progress, waiting), or with the Closed filter
// the resolved and closed ones; both lists are paged. The lists of a player (My cases, Cases about me) pass
// `resolvedOpen`: a resolved case stays in their open list until the reporter confirms it and it is closed.
export const CASE_LIST_STATES = ["open", "closed"];
const CLOSED_CASE_STATUSES = ["resolved", "closed"];

export function parseCaseListState(value) {
  return text(value).toLowerCase() === "closed" ? "closed" : "open";
}

const isOpenCase = (row) => OPEN_CASE_STATUSES.includes(text(row.status));
const isClosedCase = (row) => CLOSED_CASE_STATUSES.includes(text(row.status));
const priorityRank = (row) => {
  const index = CASE_PRIORITY_ORDER.indexOf(text(row.priority) || "normal");
  return index < 0 ? 9 : index;
};
const caseTs = (value) => Date.parse(toIso(value) || "") || 0;

// Open cases: most urgent, then oldest. Closed cases: the latest resolved (or closed) first.
function sortCaseRows(rows, state) {
  return [...rows].sort((a, b) => (state === "closed"
    ? caseTs(b.resolved_at || b.created_at) - caseTs(a.resolved_at || a.created_at) || b.id - a.id
    : priorityRank(a) - priorityRank(b) || caseTs(a.created_at) - caseTs(b.created_at) || a.id - b.id));
}

// The rows of one state, paged, with the counts of both states.
function pageCaseRows(rows, { state, page, pageSize, resolvedOpen = false }) {
  const inOpenList = (row) => isOpenCase(row) || (resolvedOpen && text(row.status) === "resolved");
  const open = rows.filter(inOpenList);
  const closed = rows.filter((row) => isClosedCase(row) && !inOpenList(row));
  const listed = sortCaseRows(state === "closed" ? closed : open, state);
  const paged = paginate(listed, page, pageSize);
  return {
    rows: paged.items,
    meta: {
      count: listed.length, open_count: open.length, closed_count: closed.length, state,
      page: paged.page, page_size: paged.page_size, total_pages: paged.total_pages,
    },
  };
}

const emptyCaseList = (state, pageSize) => ({
  count: 0, open_count: 0, closed_count: 0, state, items: [], page: 1, page_size: pageSize, total_pages: 1,
});

// What a case is about, for its row: the tournament (with its logo), the Rivals period or the Fantasy league.
const CASE_CONTEXT_COLUMNS = `t.name AS tournament_name, t.short_title AS tournament_short_title, t.logo AS tournament_logo,
        cp.name AS period_name, cp.short_name AS period_short_name`;
const CASE_CONTEXT_JOINS = `LEFT JOIN tournaments t ON upper(trim(t.id)) = upper(trim(c.tournament_id))
      LEFT JOIN challenge_periods cp ON cp.id = c.challenge_period_id`;

// The match of a case about a duel, for its row: "[flag] player 1 – player 2 [flag]". Both players are
// known to the reporter and to the other side alike.
const CASE_DUEL_COLUMNS = `d.player_1_id AS duel_player_1_id, dp1.bga_nickname AS duel_player_1_nickname,
        dp1.name AS duel_player_1_name, dp1.association AS duel_player_1_association,
        d.player_2_id AS duel_player_2_id, dp2.bga_nickname AS duel_player_2_nickname,
        dp2.name AS duel_player_2_name, dp2.association AS duel_player_2_association`;
const CASE_DUEL_PLAYER_JOINS = `LEFT JOIN profiles dp1 ON dp1.id = d.player_1_id
      LEFT JOIN profiles dp2 ON dp2.id = d.player_2_id`;

// row → { id, player_1, player_2 } (a player: id, name, association_flag) or null without a duel.
async function caseDuelResolver(db, rows) {
  const associated = rows.some((row) => text(row.duel_player_1_association) || text(row.duel_player_2_association));
  const flags = associated ? await loadAssociationFlags(db) : new Map();
  const player = (row, n) => {
    const id = text(row[`duel_player_${n}_id`]);
    if (!id) return null;
    return {
      id,
      name: text(row[`duel_player_${n}_nickname`]) || text(row[`duel_player_${n}_name`]) || id,
      association_flag: flags.get(text(row[`duel_player_${n}_association`]).toUpperCase()) || null,
    };
  };
  return (row) => (text(row.duel_id) ? { id: text(row.duel_id), player_1: player(row, 1), player_2: player(row, 2) } : null);
}

function caseContextOf(row) {
  return {
    tournament: text(row.tournament_id) ? tournamentOf(row) : null,
    challenge_period: text(row.challenge_period_id)
      ? { id: text(row.challenge_period_id), name: text(row.period_short_name) || text(row.period_name) || text(row.challenge_period_id) }
      : null,
    fantasy_league: fantasyLeagueOf(row),
  };
}

// Open cases (open, in progress; or with `state` = "closed" resolved and closed ones) of every tournament
// and Fantasy league (global admins, `tournamentIds` = null), or only of `tournamentIds` (tournament admins)
// and `fantasyLeagueIds` (league admins); `tournamentId` narrows to one tournament. The viewer's own cases
// (`playerId`, `userId`) are left out: they are in My cases, where the viewer is the reporter.
export async function loadManagedCases(db, {
  nowIso, tournamentId = "", tournamentIds = null, fantasyLeagueIds = [], playerId = "", userId = null,
  state = "open", page = 1, pageSize = PAGE_SIZES[0],
}) {
  const scoped = Array.isArray(tournamentIds);
  const leagueIds = scoped ? (fantasyLeagueIds || []) : [];
  if (scoped && !tournamentIds.length && !leagueIds.length) return emptyCaseList(state, pageSize);
  const filters = [];
  const params = [];
  if (tournamentId) {
    filters.push("AND upper(trim(COALESCE(c.tournament_id, ''))) = upper(trim(?))");
    params.push(tournamentId);
  }
  if (text(playerId)) {
    filters.push("AND COALESCE(c.submitted_by_player_id, '') <> ?");
    params.push(text(playerId));
  }
  if (userId !== null && userId !== undefined) {
    filters.push("AND COALESCE(c.submitted_by_user_id, -1) <> ?");
    params.push(Number(userId));
  }
  if (scoped) {
    const scopes = [];
    if (tournamentIds.length) {
      scopes.push(`upper(trim(COALESCE(c.tournament_id, ''))) IN (${placeholders(tournamentIds)})`);
      params.push(...tournamentIds.map((id) => text(id).toUpperCase()));
    }
    if (leagueIds.length) {
      scopes.push(`(c.related_entity_type = '${FANTASY_LEAGUE_ENTITY}' AND upper(trim(COALESCE(c.related_entity_id, ''))) IN (${placeholders(leagueIds)}))`);
      params.push(...leagueIds.map((id) => text(id).toUpperCase()));
    }
    filters.push(`AND (${scopes.join(" OR ")})`);
  }
  const fantasy = await fantasyLeagueSql(db);
  // The reporter: their profile (sent with the case, else the one linked to their user later), or for a
  // user without a BGA profile the name of their Google account.
  const rows = await dbAll(
    db,
    `
      SELECT c.id, c.case_type, c.category, c.status, c.priority, c.details, c.created_at, c.resolved_at,
        c.waiting_on, c.waiting_since, c.resolution_code, c.resolved_by_user_id,
        c.tournament_id, c.match_id, c.duel_id, c.challenge_period_id,
        c.related_entity_type, c.related_entity_id, ${fantasy.columns},
        c.submitted_by_user_id, su.name AS submitted_user_name,
        sp.id AS submitted_profile_id, sp.bga_nickname AS submitted_nickname, sp.name AS submitted_name,
        sp.association AS submitted_association,
        c.reported_player_id, rp.bga_nickname AS reported_nickname, rp.name AS reported_name,
        ru.name AS responsible_name, d.match_id AS duel_match_id,
        ${CASE_CONTEXT_COLUMNS}
      FROM cases c
      LEFT JOIN users su ON su.id = c.submitted_by_user_id
      LEFT JOIN profiles sp ON sp.id = COALESCE(NULLIF(trim(COALESCE(c.submitted_by_player_id, '')), ''), su.bga_id)
      LEFT JOIN profiles rp ON rp.id = c.reported_player_id
      LEFT JOIN users ru ON ru.id = c.responsible_user_id
      LEFT JOIN duels d ON d.id = c.duel_id
      ${CASE_CONTEXT_JOINS}
      ${fantasy.join}
      WHERE c.deleted_at IS NULL
        ${filters.join("\n        ")}
    `,
    params
  );
  const { rows: shown, meta } = pageCaseRows(rows, { state, page, pageSize });
  const flags = shown.some((row) => text(row.submitted_association)) ? await loadAssociationFlags(db) : new Map();
  const reporter = (row) => {
    const id = text(row.submitted_profile_id) || text(row.submitted_by_player_id);
    if (id) {
      return {
        id,
        name: text(row.submitted_nickname) || text(row.submitted_name) || id,
        association_flag: flags.get(text(row.submitted_association).toUpperCase()) || null,
      };
    }
    const name = text(row.submitted_user_name);
    return name ? { id: null, name, association_flag: null } : null;
  };
  const person = (row, idField, prefix) => {
    const id = text(row[idField]);
    if (!id) return null;
    return { id, name: text(row[`${prefix}_nickname`]) || text(row[`${prefix}_name`]) || id };
  };
  const stats = await loadCaseCommentStats(db, shown.map((row) => row.id), {
    visibilities: ["public", "counterparty"], viewerUserId: userId,
  });
  return {
    ...meta,
    items: shown.map((row) => {
      const createdAt = toIso(row.created_at);
      return {
        id: row.id,
        type: text(row.case_type) || null,
        category: text(row.category) || null,
        status: text(row.status),
        priority: text(row.priority) || "normal",
        details: text(row.details),
        // A profile (id, nickname, flag), or { id: null, name } for a user without a BGA profile.
        submitted_by: reporter(row),
        // The player a complaint is about (a no-show); admins only, players never see it.
        reported_player: person(row, "reported_player_id", "reported"),
        responsible: text(row.responsible_name) || null,
        ...caseContextOf(row),
        duel_id: text(row.duel_id) || null,
        created_at: createdAt,
        resolved_at: toIso(row.resolved_at),
        days_open: daysBetween(createdAt, nowIso),
        ...lifecycleOf(row, nowIso),
        ...commentStatsOf(stats, row.id),
        link: buildCaseLink(row),
        context_link: buildCaseContextLink(row, { manage: true }),
      };
    }),
  };
}

const ALL_CASE_STATUSES = [...TOURNAMENT_CASE_STATUSES];

// Whom a waiting case waits for and since how many days; how a resolved or closed case ended
// (resolution_code and its label, resolved_by: agent, reporter or system).
function lifecycleOf(row, nowIso) {
  const waiting = text(row.status) === "waiting";
  const ended = ["resolved", "closed"].includes(text(row.status));
  return {
    waiting_on: waiting ? text(row.waiting_on) || null : null,
    days_waiting: waiting && row.waiting_since ? daysBetween(toIso(row.waiting_since), nowIso) : null,
    resolution_code: ended ? text(row.resolution_code) || null : null,
    resolution_code_label: ended ? CASE_RESOLUTION_CODE_LABELS[text(row.resolution_code)] || null : null,
    resolved_by: caseResolvedBy(row),
  };
}
// My cases lists the cases resolved within these days in `recently_resolved` (id, resolved_at), whatever the
// Closed filter: the Dashboard marks a resolution the player has not opened yet (CASE_RESOLVED_FRESH_DAYS).
export const RECENTLY_RESOLVED_DAYS = 7;

// Cases the player submitted, in every tournament: the open and resolved ones (most urgent, oldest first), or
// with `state` = "closed" the closed ones (newest first). `active_count`: the open and resolved ones.
// `resolved_count`: the resolved ones, which wait for the reporter's Issue solved.
// `recently_resolved`: see RECENTLY_RESOLVED_DAYS. `last_agent_message` of a resolved or closed case: its
// latest public admin comment (loadLastAgentMessages).
export async function loadMyCases(db, {
  playerId, userId = null, nowIso, state = "open", page = 1, pageSize = PAGE_SIZES[0],
}) {
  if (!playerId && !userId) return { ...emptyCaseList(state, pageSize), active_count: 0, resolved_count: 0, recently_resolved: [] };
  const fantasy = await fantasyLeagueSql(db);
  const rows = await dbAll(
    db,
    `
      SELECT c.id, c.case_type, c.category, c.status, c.priority, c.details, c.created_at,
        c.resolution, c.resolved_at, c.tournament_id, c.match_id, c.duel_id, c.challenge_period_id,
        c.waiting_on, c.waiting_since, c.resolution_code, c.resolved_by_user_id, c.submitted_by_user_id,
        c.related_entity_type, c.related_entity_id, ${fantasy.columns},
        ru.name AS responsible_name,
        ${CASE_CONTEXT_COLUMNS},
        ${CASE_DUEL_COLUMNS}
      FROM cases c
      LEFT JOIN users ru ON ru.id = c.responsible_user_id
      LEFT JOIN duels d ON d.id = c.duel_id
      ${CASE_DUEL_PLAYER_JOINS}
      ${CASE_CONTEXT_JOINS}
      ${fantasy.join}
      WHERE c.deleted_at IS NULL
        AND (c.submitted_by_player_id = ? OR (? IS NOT NULL AND c.submitted_by_user_id = ?))
    `,
    [playerId || "", userId, userId]
  );
  const { rows: shown, meta } = pageCaseRows(rows, { state, page, pageSize, resolvedOpen: true });
  // The reporter reads public comments only; the thread with the other side is hidden from them.
  const stats = await loadCaseCommentStats(db, shown.map((row) => row.id), { visibilities: ["public"], viewerUserId: userId });
  const duelOf = await caseDuelResolver(db, shown);
  const lastAgentMessages = await loadLastAgentMessages(db, shown.filter(isClosedCase).map((row) => row.id));
  const resolvedSince = Date.parse(nowIso) - RECENTLY_RESOLVED_DAYS * DAY_MS;
  const recentlyResolved = rows
    .filter((row) => text(row.status) === "resolved" && caseTs(row.resolved_at) >= resolvedSince)
    .map((row) => ({ id: row.id, resolved_at: toIso(row.resolved_at) }));
  return {
    ...meta,
    active_count: meta.open_count,
    resolved_count: rows.filter((row) => text(row.status) === "resolved").length,
    recently_resolved: recentlyResolved,
    items: shown.map((row) => {
      const createdAt = toIso(row.created_at);
      return {
        id: row.id,
        type: text(row.case_type) || null,
        category: text(row.category) || null,
        status: ALL_CASE_STATUSES.includes(text(row.status)) ? text(row.status) : "open",
        priority: text(row.priority) || "normal",
        details: text(row.details),
        responsible: text(row.responsible_name) || null,
        resolution: text(row.resolution) || null,
        resolved_at: toIso(row.resolved_at),
        ...caseContextOf(row),
        duel: duelOf(row),
        created_at: createdAt,
        days_open: daysBetween(createdAt, nowIso),
        ...lifecycleOf(row, nowIso),
        ...commentStatsOf(stats, row.id),
        last_agent_message: lastAgentMessages.get(String(row.id)) || null,
        link: buildCaseLink(row),
        context_link: buildCaseContextLink(row, { manage: false }),
      };
    }),
  };
}

// Cases where the player is the other side (tournament-cases.js caseCounterpartyPlayerId: the reported
// player, else the duel player who did not submit the case) and that they may open
// (caseViewerRole: an admin wrote to them in the counterparty thread, or the case has a resolution).
// Paged like My cases: the open and resolved ones (most urgent, oldest first), or with `state` = "closed" the
// closed ones (newest first). `active_count`: the open and resolved ones; `total_count`: both states.
export async function loadCasesAboutMe(db, {
  playerId, userId = null, nowIso, state = "open", page = 1, pageSize = PAGE_SIZES[0],
}) {
  if (!playerId || !(await tableExists(db, "comments"))) {
    return { ...emptyCaseList(state, pageSize), active_count: 0, total_count: 0 };
  }
  const fantasy = await fantasyLeagueSql(db);
  const rows = await dbAll(
    db,
    `
      SELECT c.id, c.case_type, c.category, c.status, c.priority, c.created_at, c.resolution, c.resolved_at,
        c.waiting_on, c.waiting_since, c.resolution_code, c.resolved_by_user_id, c.submitted_by_user_id,
        c.tournament_id, c.match_id, c.duel_id, c.challenge_period_id, c.related_entity_type, c.related_entity_id,
        ${fantasy.columns},
        ${CASE_CONTEXT_COLUMNS},
        ${CASE_DUEL_COLUMNS},
        (
          SELECT MAX(cm.created_at) FROM comments cm
          WHERE cm.entity_type = ? AND cm.entity_id = CAST(c.id AS TEXT) AND cm.visibility = 'counterparty'
            AND cm.author_role = 'agent' AND cm.deleted_at IS NULL
        ) AS last_agent_request_at
      FROM cases c
      LEFT JOIN duels d ON d.id = c.duel_id
      ${CASE_DUEL_PLAYER_JOINS}
      ${CASE_CONTEXT_JOINS}
      ${fantasy.join}
      WHERE c.deleted_at IS NULL
        AND c.submitted_by_player_id <> ?
        AND (
          c.reported_player_id = ?
          OR (trim(COALESCE(c.reported_player_id, '')) = '' AND ? IN (d.player_1_id, d.player_2_id))
        )
    `,
    [CASE_COMMENT_ENTITY, playerId, playerId, playerId]
  );
  const involved = rows.filter((row) => row.last_agent_request_at
    || (CLOSED_CASE_STATUSES.includes(text(row.status)) && text(row.resolution)));
  const { rows: shown, meta } = pageCaseRows(involved, { state, page, pageSize, resolvedOpen: true });
  // The other side reads only their thread with the admins.
  const stats = await loadCaseCommentStats(db, shown.map((row) => row.id), { visibilities: ["counterparty"], viewerUserId: userId });
  const duelOf = await caseDuelResolver(db, shown);
  return {
    ...meta,
    active_count: meta.open_count,
    total_count: involved.length,
    items: shown.map((row) => {
      const createdAt = toIso(row.created_at);
      const active = isOpenCase(row);
      return {
        id: row.id,
        type: text(row.case_type) || null,
        category: text(row.category) || null,
        status: ALL_CASE_STATUSES.includes(text(row.status)) ? text(row.status) : "open",
        resolution: !active ? text(row.resolution) || null : null,
        resolved_at: toIso(row.resolved_at),
        ...lifecycleOf(row, nowIso),
        last_agent_request_at: toIso(row.last_agent_request_at),
        last_comment: commentStatsOf(stats, row.id).last_comment,
        ...caseContextOf(row),
        duel: duelOf(row),
        created_at: createdAt,
        days_open: daysBetween(createdAt, nowIso),
        link: buildCaseLink(row),
      };
    }),
  };
}

// What the player has to do about one of their duels.
export function getPlayerDuelAction(row, playerId, nowIso) {
  if (text(row.status).toLowerCase() === "error") return "result_error";
  if (text(row.status).toLowerCase() === "done") return "done";
  // Team match duels take the match time, which the captains agree on.
  if (text(row.match_id)) return text(row.time_utc) || text(row.match_time_utc) ? "planned" : "time_not_set";
  const proposal = text(row.proposed_time_status).toLowerCase();
  if (proposal === "pending" || proposal === "change_pending") {
    return text(row.proposed_time_by_player_id) === playerId ? "waiting_opponent" : "accept_time";
  }
  const deadline = toIso(row.deadline_utc);
  if (!text(row.time_utc)) {
    if (deadline && deadline < nowIso) return "deadline_passed";
    return "propose_time";
  }
  return "planned";
}

const PLAYER_ACTION_ORDER = [
  "accept_time", "propose_time", "deadline_passed", "result_error", "waiting_opponent", "time_not_set", "planned", "done",
];

// My matches drops a match in Error played more than this many days ago.
export const MY_DUEL_ERROR_MAX_AGE_DAYS = 7;

// A duel in Error whose time (its own, or the team match's) is more than MY_DUEL_ERROR_MAX_AGE_DAYS ago.
function isStaleErrorDuel(row, nowIso) {
  if (text(row.status).toLowerCase() !== "error") return false;
  const playedAt = Date.parse(toIso(row.time_utc) || toIso(row.match_time_utc) || "");
  return Number.isFinite(playedAt) && playedAt < Date.parse(nowIso) - MY_DUEL_ERROR_MAX_AGE_DAYS * DAY_MS;
}

export async function loadMyDuels(db, { playerId, nowIso }) {
  if (!playerId) return { count: 0, action_count: 0, items: [] };
  const allRows = await dbAll(
    db,
    `
      ${DUEL_BASE_SQL()}
      WHERE ${LIVE_DUEL_SQL}
        AND (d.player_1_id = ? OR d.player_2_id = ?)
        AND trim(COALESCE(d.player_1_id, '')) <> ''
        AND trim(COALESCE(d.player_2_id, '')) <> ''
        AND (
          lower(trim(COALESCE(d.status, ''))) IN (${sqlList(PLAYER_DUEL_STATUSES)})
          OR (
            d.source_type = '${CCL_MATCH_SOURCE_TYPE}'
            AND lower(trim(COALESCE(d.status, ''))) = 'done'
            AND julianday(d.time_utc) > julianday(?)
          )
        )
    `,
    [playerId, playerId, new Date(Date.parse(nowIso) - CCL_RESULT_EDIT_HOURS * 60 * 60 * 1000).toISOString()]
  );
  const rows = allRows.filter((row) => !isStaleErrorDuel(row, nowIso));
  const [flagOf, cclMatches] = rows.length
    ? await Promise.all([
      loadFlagResolver(db, [...new Set(rows.map((row) => text(row.tournament_id)).filter(Boolean))]),
      loadCclPlayerMatches(db, { duelIds: rows.map((row) => row.id), playerId, now: new Date(nowIso) }),
    ])
    : [null, new Map()];
  const items = rows.map((row) => {
    const opponentPrefix = text(row.player_1_id) === playerId ? "player_2" : "player_1";
    const summary = duelSummary(row, flagOf);
    return {
      ...summary,
      duel_format: text(row.duel_format) || null,
      ccl: cclMatches.get(String(row.id)) || null,
      opponent: playerOf(row, opponentPrefix),
      action: getPlayerDuelAction(row, playerId, nowIso),
      proposed_time_status: text(row.proposed_time_status).toLowerCase() || null,
      proposed_time_utc: toIso(row.proposed_time_utc),
      proposed_by_player_id: text(row.proposed_time_by_player_id) || null,
    };
  });
  const sortKey = (item) => item.time_utc || item.deadline_utc || "9999";
  items.sort((a, b) => (
    PLAYER_ACTION_ORDER.indexOf(a.action) - PLAYER_ACTION_ORDER.indexOf(b.action)
    || sortKey(a).localeCompare(sortKey(b))
  ));
  const needsAction = new Set(["accept_time", "propose_time", "deadline_passed", "result_error"]);
  return {
    count: items.length,
    action_count: items.filter((item) => needsAction.has(item.action)).length,
    items,
  };
}

// Open Challenge requests: pending ones of a period that takes requests, not removed by their creator.
const CHALLENGE_REQUEST_PERIOD_STATUSES = ["planning_open", "active"];
export const CHALLENGE_REQUESTS_URL = "https://carcassonne.gg/player-hub/challenges/";

// The player's open Challenge requests, sent (created by the player) and received: requests that wait
// for the player first, then the newest.
export async function loadMyChallengeRequests(db, { playerId }) {
  const empty = { count: 0, sent_count: 0, received_count: 0, items: [] };
  if (!playerId) return empty;
  const rows = await dbAll(
    db,
    `
      SELECT cr.id, cr.period_id, cr.player_1_id, cr.player_2_id, cr.created_by_player_id, cr.awaiting_player_id,
        cr.status, cr.time_option_1_utc, cr.time_option_2_utc, cr.time_option_3_utc, cr.allows_bo3, cr.allows_bo5,
        cr.comment, cr.created_at, cr.updated_at,
        EXISTS (
          SELECT 1 FROM audit_trail audit
          WHERE audit.entity_type = 'challenge_request'
            AND audit.event_type IN ('challenge_request.countered', 'challenge_request.reschedule_requested')
            AND audit.record_id = cr.id
        ) AS has_counter_offer,
        cp.name AS period_name, cp.short_name AS period_short_name,
        op.id AS opponent_id, op.bga_nickname AS opponent_nickname, op.name AS opponent_name,
        op.association AS opponent_association, op.bga_elo AS opponent_bga_elo, op.gg_elo AS opponent_gg_elo,
        op.gg_rating_position AS opponent_gg_rank,
        (
          SELECT a.flag FROM associations a
          WHERE trim(COALESCE(a.flag, '')) <> ''
            AND (upper(trim(COALESCE(a.code, ''))) = upper(trim(COALESCE(op.association, '')))
              OR lower(trim(COALESCE(a.name, ''))) = lower(trim(COALESCE(op.association, ''))))
          LIMIT 1
        ) AS opponent_flag
      FROM challenge_requests cr
      JOIN challenge_periods cp ON cp.id = cr.period_id
      LEFT JOIN profiles op
        ON op.id = CASE WHEN cr.player_1_id = ? THEN cr.player_2_id ELSE cr.player_1_id END
       AND op.deleted_at IS NULL
      WHERE (cr.player_1_id = ? OR cr.player_2_id = ?)
        AND cr.status = 'pending'
        AND cr.hidden_by_creator_at IS NULL
        AND cp.status IN (${sqlList(CHALLENGE_REQUEST_PERIOD_STATUSES)})
      ORDER BY CASE WHEN cr.awaiting_player_id = ? THEN 0 ELSE 1 END,
        julianday(COALESCE(cr.updated_at, cr.created_at)) DESC, cr.id ASC
    `,
    [playerId, playerId, playerId, playerId]
  );
  const items = rows.map((row) => {
    const opponentId = text(row.opponent_id) || (text(row.player_1_id) === playerId ? text(row.player_2_id) : text(row.player_1_id));
    const number = (value) => (value === null || value === undefined || value === "" || !Number.isFinite(Number(value)) ? null : Number(value));
    return {
      id: row.id,
      kind: text(row.created_by_player_id) === playerId ? "sent" : "received",
      awaiting_me: text(row.awaiting_player_id) === playerId,
      status: Number(row.has_counter_offer) === 1 ? "new_time_requested" : "pending",
      period: { id: text(row.period_id), name: text(row.period_short_name) || text(row.period_name) || text(row.period_id) },
      opponent: {
        id: opponentId,
        name: text(row.opponent_nickname) || text(row.opponent_name) || opponentId,
        association_flag: text(row.opponent_flag) || null,
        gg_elo: number(row.opponent_gg_elo),
        bga_elo: number(row.opponent_bga_elo),
        gg_rank: number(row.opponent_gg_rank),
      },
      time_options_utc: [row.time_option_1_utc, row.time_option_2_utc, row.time_option_3_utc].map(toIso).filter(Boolean),
      formats: [row.allows_bo3 ? "Bo3" : "", row.allows_bo5 ? "Bo5" : ""].filter(Boolean),
      comment: text(row.comment) || null,
      created_at: toIso(row.created_at),
      link: CHALLENGE_REQUESTS_URL,
    };
  });
  return {
    count: items.length,
    sent_count: items.filter((item) => item.kind === "sent").length,
    received_count: items.filter((item) => item.kind === "received").length,
    items,
  };
}

export async function buildDashboard(db, user, { query = {}, now = new Date() } = {}) {
  const nowIso = now.toISOString();
  const isGlobalAdmin = Number(user?.admin) === 1;
  const userId = Number.isInteger(Number(user?.id)) ? Number(user.id) : null;
  const playerId = text(user?.player_id);
  const days = parseDaysBeforeDeadline(query.days_before_deadline);
  const planningStatus = parsePlanningStatusFilter(query.planning_status);
  const proposedTime = parseProposedTimeFilter(query.proposed_time);
  const unplannedPage = parsePage(query.unplanned_page);
  const unplannedPageSize = parsePageSize(query.unplanned_page_size);
  const casesState = parseCaseListState(query.cases_state);
  const casesPaging = { state: casesState, page: parsePage(query.cases_page), pageSize: parsePageSize(query.cases_page_size) };
  const myCasesState = parseCaseListState(query.my_cases_state);
  const aboutMeState = parseCaseListState(query.about_me_state);

  const adminTournaments = await loadAdminTournaments(db, userId);
  // Global admins see the cases of every league anyway.
  const fantasyLeagues = isGlobalAdmin ? [] : await loadFantasyAdminLeagues(db, userId);
  const requestedTournamentId = text(query.tournament_id);
  const selected = requestedTournamentId
    ? adminTournaments.filter((tournament) => tournament.id.toUpperCase() === requestedTournamentId.toUpperCase())
    : adminTournaments;
  const tournamentIds = selected.map((tournament) => tournament.id);

  const blocks = {};
  if (isGlobalAdmin) {
    blocks.cases = await loadManagedCases(db, { nowIso, tournamentId: requestedTournamentId, playerId, userId, ...casesPaging });
  } else if (adminTournaments.length || fantasyLeagues.length) {
    // The tournament filter narrows the block to that tournament: no Fantasy cases then.
    const fantasyLeagueIds = requestedTournamentId ? [] : fantasyLeagues.map((league) => league.id);
    blocks.cases = await loadManagedCases(db, { nowIso, tournamentIds, fantasyLeagueIds, playerId, userId, ...casesPaging });
  }
  if (isGlobalAdmin) {
    blocks.news_drafts = await loadNewsDrafts(db, { nowIso });
    blocks.new_users = await loadNewUsers(db, {
      nowIso, page: parsePage(query.new_users_page), pageSize: parsePageSize(query.new_users_page_size),
    });
  }
  if (adminTournaments.length) {
    blocks.unplanned_duels = await loadUnplannedDuels(db, {
      tournamentIds, nowIso, days, planningStatus, proposedTime, page: unplannedPage, pageSize: unplannedPageSize,
    });
    blocks.error_duels = await loadErrorDuels(db, {
      tournamentIds, page: parsePage(query.error_page), pageSize: parsePageSize(query.error_page_size),
    });
  }
  if (playerId) {
    blocks.my_duels = await loadMyDuels(db, { playerId, nowIso });
    blocks.my_cases = await loadMyCases(db, {
      playerId, userId, nowIso, state: myCasesState,
      page: parsePage(query.my_cases_page), pageSize: parsePageSize(query.my_cases_page_size),
    });
    const casesAboutMe = await loadCasesAboutMe(db, {
      playerId, userId, nowIso, state: aboutMeState,
      page: parsePage(query.about_me_page), pageSize: parsePageSize(query.about_me_page_size),
    });
    // Shown only to the players some case is about.
    if (casesAboutMe.total_count) blocks.cases_about_me = casesAboutMe;
    blocks.my_challenge_requests = await loadMyChallengeRequests(db, { playerId });
  }

  return {
    ok: true,
    generated_at: nowIso,
    roles: {
      global_admin: isGlobalAdmin,
      tournament_admin: adminTournaments.length > 0,
      fantasy_admin: fantasyLeagues.length > 0,
      player: !!playerId,
    },
    filters: {
      tournament_id: requestedTournamentId ? (selected[0]?.id || null) : null,
      days_before_deadline: days,
      planning_status: planningStatus,
      proposed_time: proposedTime,
      cases_state: casesState,
      my_cases_state: myCasesState,
      about_me_state: aboutMeState,
    },
    tournaments: adminTournaments,
    blocks,
  };
}

export function registerDashboardRoutes(app, { db, requireAuthenticated, logger = console, now = () => new Date() }) {
  if (!app || !db || !requireAuthenticated) throw new Error("app, db and requireAuthenticated are required");
  app.get("/dashboard", requireAuthenticated, async (req, res) => {
    try {
      res.set?.("Cache-Control", "no-store");
      return res.json(await buildDashboard(db, req.user, { query: req.query || {}, now: now() }));
    } catch (error) {
      logger.error?.("Failed to build dashboard", error);
      return res.status(500).json({ ok: false, message: "Failed to load dashboard" });
    }
  });
}
