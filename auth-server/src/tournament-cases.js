// cases (formerly tournament_cases): problems, complaints, requests and feedback players send to the
// admins of a tournament, a Rivals period or a Fantasy league. The type says what the case is, the
// category what it is about; the UI shows only their labels.
// The API paths (/tournament-cases/...), audit events (tournament_case.*) and the comment entity type
// (tournament_case) keep the old name, so that clients and the audit history stay valid.

import { insertComment } from "./comments.js";

export const TOURNAMENT_CASE_TYPES = new Set(["problem", "complaint", "request", "feedback", "other"]);
export const TOURNAMENT_CASE_STATUSES = new Set(["open", "in_progress", "resolved", "closed"]);
export const TOURNAMENT_CASE_PRIORITIES = new Set(["low", "normal", "high", "urgent"]);
export const OPEN_TOURNAMENT_CASE_STATUSES = ["open", "in_progress"];
export const CASE_DETAILS_MAX_LENGTH = 5000;
// Between the texts of repeated submissions of one case; the dashboard shows them as separate parts.
export const CASE_DETAILS_SEPARATOR = "\n--\n";

// Categories of each type. A type without categories stores category = NULL.
// complaint/no_show is a no-show report (Rivals and CCL); reported_player_id holds the player who did not show up.
export const TOURNAMENT_CASE_CATEGORIES = {
  problem: ["scheduling", "not_played", "incomplete", "result_dispute"],
  complaint: ["conduct", "no_show"],
  request: ["general"],
  feedback: [],
  other: [],
};

export const TOURNAMENT_CASE_TYPE_LABELS = {
  problem: "Match problem",
  complaint: "Complaint",
  request: "Request",
  feedback: "Feedback",
  other: "Other",
};

export const TOURNAMENT_CASE_CATEGORY_LABELS = {
  scheduling: "Scheduling the match time",
  not_played: "Match was not played",
  incomplete: "Match not finished",
  result_dispute: "Wrong match result",
  conduct: "Rule violation or opponent's behaviour",
  no_show: "No-show",
  general: "Other question for admins",
};

// What a player may choose in a case without a match (the tournament Rules page).
export const NON_MATCH_CASE_CHOICES = [
  { case_type: "request", category: "general" },
  { case_type: "complaint", category: "conduct" },
  { case_type: "feedback", category: null },
];

// What a player may send about a Fantasy league (the Feedback button of the Fantasy page).
export const FANTASY_CASE_CHOICES = [{ case_type: "feedback", category: null }];

// related_entity_type of a case about a Fantasy league; related_entity_id holds fantasy_leagues.id.
// Such a case has no tournament_id: the league admins (fantasy_league_admins) handle it, not the admins
// of the league's CCL tournament.
export const FANTASY_LEAGUE_ENTITY = "fantasy_league";

// Case types and categories about a match (GET /tournament-cases/choices).
export const MATCH_CASE_CHOICES = [
  ...TOURNAMENT_CASE_CATEGORIES.problem.map((category) => ({ case_type: "problem", category })),
  { case_type: "complaint", category: "conduct" },
  { case_type: "request", category: "general" },
  { case_type: "feedback", category: null },
];

const text = (value) => String(value ?? "").trim();

const toIso = (value) => {
  const raw = text(value);
  if (!raw) return null;
  const withZone = /[zZ]|[+-]\d{2}:?\d{2}$/.test(raw) ? raw : `${raw.replace(" ", "T")}Z`;
  const ts = Date.parse(withZone);
  return Number.isFinite(ts) ? new Date(ts).toISOString() : null;
};

export const CASES_TABLE = "cases";
const LEGACY_TABLE = "tournament_cases";
const LEGACY_INDEXES = [
  "idx_tournament_cases_status_priority", "idx_tournament_cases_submitted_by", "idx_tournament_cases_responsible",
  "idx_tournament_cases_duel", "idx_tournament_cases_match", "idx_tournament_cases_tournament",
  "idx_tournament_cases_challenge_period", "idx_tournament_cases_related_entity",
];
// The comment entity type of a case (comments.js), and the "id" comments are stored under.
export const CASE_COMMENT_ENTITY = "tournament_case";
// The reporter may reopen a resolved case within this many days of resolved_at.
export const CASE_REOPEN_DAYS = 7;
const DAY_MS = 24 * 60 * 60 * 1000;
// updated_at of a case changed by this module, with milliseconds: the version an admin's edit is checked against.
const NOW_SQL = "strftime('%Y-%m-%d %H:%M:%f', 'now')";
const RESOLVED_STATUSES = ["resolved", "closed"];

function dbGet(db, sql, params = []) {
  return new Promise((resolve, reject) => {
    db.get(sql, params, (error, row) => (error ? reject(error) : resolve(row || null)));
  });
}

function dbAll(db, sql, params = []) {
  return new Promise((resolve, reject) => {
    db.all(sql, params, (error, rows) => (error ? reject(error) : resolve(rows || [])));
  });
}

function dbRun(db, sql, params = []) {
  return new Promise((resolve, reject) => {
    db.run(sql, params, function onRun(error) {
      if (error) reject(error);
      else resolve(this);
    });
  });
}

function dbExec(db, sql) {
  return new Promise((resolve, reject) => {
    db.exec(sql, (error) => (error ? reject(error) : resolve()));
  });
}

async function tableExists(db, name) {
  return !!(await dbGet(db, "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ? LIMIT 1", [name]));
}

const TABLE_SQL = (name) => `
  CREATE TABLE IF NOT EXISTS ${name} (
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
    FOREIGN KEY (submitted_by_user_id) REFERENCES users(id) ON DELETE SET NULL,
    FOREIGN KEY (submitted_by_player_id) REFERENCES profiles(id) ON DELETE RESTRICT,
    FOREIGN KEY (responsible_user_id) REFERENCES users(id) ON DELETE SET NULL,
    FOREIGN KEY (reported_player_id) REFERENCES profiles(id) ON DELETE SET NULL,
    FOREIGN KEY (match_id) REFERENCES matches(id) ON DELETE SET NULL,
    FOREIGN KEY (duel_id) REFERENCES duels(id) ON DELETE SET NULL,
    FOREIGN KEY (tournament_id) REFERENCES tournaments(id) ON DELETE SET NULL,
    FOREIGN KEY (challenge_period_id) REFERENCES challenge_periods(id) ON DELETE SET NULL,
    CHECK (case_type IN ('problem', 'complaint', 'request', 'feedback', 'other')),
    CHECK (status IN ('open', 'in_progress', 'resolved', 'closed')),
    CHECK (priority IN ('low', 'normal', 'high', 'urgent'))
  )
`;

const INDEXES_SQL = `
  CREATE INDEX IF NOT EXISTS idx_cases_status_priority ON cases(status, priority, created_at DESC);
  CREATE INDEX IF NOT EXISTS idx_cases_submitted_by ON cases(submitted_by_player_id, created_at DESC);
  CREATE INDEX IF NOT EXISTS idx_cases_responsible ON cases(responsible_user_id, status, created_at DESC);
  CREATE INDEX IF NOT EXISTS idx_cases_reported_player ON cases(reported_player_id, created_at DESC);
  CREATE INDEX IF NOT EXISTS idx_cases_duel ON cases(duel_id, created_at DESC);
  CREATE INDEX IF NOT EXISTS idx_cases_match ON cases(match_id, created_at DESC);
  CREATE INDEX IF NOT EXISTS idx_cases_tournament ON cases(tournament_id, created_at DESC);
  CREATE INDEX IF NOT EXISTS idx_cases_challenge_period ON cases(challenge_period_id, created_at DESC);
  CREATE INDEX IF NOT EXISTS idx_cases_related_entity ON cases(related_entity_type, related_entity_id, created_at DESC);
`;

const KEPT_COLUMNS = [
  "id", "case_type", "category", "status", "priority", "details",
  "submitted_by_user_id", "submitted_by_player_id", "responsible_user_id", "reported_player_id",
  "match_id", "duel_id", "tournament_id", "challenge_period_id",
  "related_entity_type", "related_entity_id",
  "resolution", "resolved_at", "deleted_at", "created_at", "updated_at",
];

// tournament_cases → cases, keeping the rows, their ids and the AUTOINCREMENT counter. The match id
// sync trigger names the table; it is dropped here and ensureMatchIdReferenceSync re-creates it
// with the new name after the schema. The old indexes are dropped; INDEXES_SQL creates the new ones.
async function renameLegacyTable(db) {
  if (!(await tableExists(db, LEGACY_TABLE))) return;
  if (await tableExists(db, CASES_TABLE)) {
    throw new Error("Both tournament_cases and cases exist: move the rows of tournament_cases to cases by hand");
  }
  await dbExec(db, "BEGIN IMMEDIATE TRANSACTION");
  try {
    await dbExec(db, `
      DROP TRIGGER IF EXISTS trg_matches_sync_references_after_id_update;
      ALTER TABLE ${LEGACY_TABLE} RENAME TO ${CASES_TABLE};
      ${LEGACY_INDEXES.map((name) => `DROP INDEX IF EXISTS ${name};`).join("\n      ")}
    `);
    await dbExec(db, "COMMIT");
  } catch (error) {
    await dbExec(db, "ROLLBACK").catch(() => {});
    throw error;
  }
}

// The first version had subject and no 'feedback' type; an interim version also dropped
// reported_player_id. SQLite cannot drop a column or change a CHECK in place, so the table is rebuilt:
// subject is dropped without moving its data (details already holds the text), reported_player_id is
// kept, or added back empty.
async function needsRebuild(db) {
  const table = await dbGet(db, "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = ?", [CASES_TABLE]);
  if (!table) return false;
  const columns = new Set((await dbAll(db, `PRAGMA table_info(${CASES_TABLE})`)).map((column) => column.name));
  return columns.has("subject") || !columns.has("reported_player_id") || !String(table.sql || "").includes("'feedback'");
}

async function rebuildTable(db) {
  const columns = new Set((await dbAll(db, `PRAGMA table_info(${CASES_TABLE})`)).map((column) => column.name));
  const copied = KEPT_COLUMNS.filter((column) => columns.has(column)).join(", ");
  await dbExec(db, "BEGIN IMMEDIATE TRANSACTION");
  try {
    // The match id sync trigger updates this table; ensureMatchIdReferenceSync re-creates it after the schema.
    await dbExec(db, `
      DROP TRIGGER IF EXISTS trg_matches_sync_references_after_id_update;
      DROP TABLE IF EXISTS cases__rebuilt;
      ${TABLE_SQL("cases__rebuilt")};
      INSERT INTO cases__rebuilt (${copied}) SELECT ${copied} FROM ${CASES_TABLE};
      DROP TABLE ${CASES_TABLE};
      ALTER TABLE cases__rebuilt RENAME TO ${CASES_TABLE};
    `);
    await dbExec(db, "COMMIT");
  } catch (error) {
    await dbExec(db, "ROLLBACK").catch(() => {});
    throw error;
  }
}

export async function ensureTournamentCasesSchema(db) {
  await renameLegacyTable(db);
  if (await needsRebuild(db)) await rebuildTable(db);
  await dbExec(db, `${TABLE_SQL(CASES_TABLE)};\n${INDEXES_SQL}`);
}

// { case_type, category } when the pair is one of `choices`, else { error }.
export function normalizeCaseChoice(input, choices) {
  const caseType = text(input?.case_type).toLowerCase();
  const category = text(input?.category).toLowerCase() || null;
  const choice = choices.find((entry) => entry.case_type === caseType && (entry.category || null) === category);
  if (!choice) return { error: caseType ? "Choose a valid case category" : "Choose a case type" };
  return { case_type: choice.case_type, category: choice.category || null };
}

// Trimmed details, or { error } when empty or too long.
export function normalizeCaseDetails(value) {
  const details = text(value);
  if (!details) return { error: "Details are required" };
  if (details.length > CASE_DETAILS_MAX_LENGTH) {
    return { error: `Details must be ${CASE_DETAILS_MAX_LENGTH.toLocaleString("en-US")} characters or fewer` };
  }
  return { value: details };
}

// A resolution or another free text of a case: trimmed, null when empty, { error } when too long.
function normalizeOptionalText(value, label) {
  const result = String(value ?? "").replace(/\r\n?/g, "\n").trim();
  if (result.length > CASE_DETAILS_MAX_LENGTH) {
    return { error: `${label} must be ${CASE_DETAILS_MAX_LENGTH.toLocaleString("en-US")} characters or fewer` };
  }
  return { value: result || null };
}

export async function loadTournamentCase(db, id) {
  return dbGet(db, "SELECT * FROM cases WHERE id = ? LIMIT 1", [id]);
}

// Creates a case. For a case about a duel, the player's open case of the same category on that
// duel takes the new details instead (one open case per duel, player and category).
// Returns { case, appended, before }; call it inside the caller's transaction.
export async function createOrAppendTournamentCase(db, fields) {
  const duelId = text(fields.duel_id) || null;
  const category = fields.category || null;
  const playerId = text(fields.submitted_by_player_id);
  if (duelId) {
    const existing = await dbGet(
      db,
      `
        SELECT * FROM cases
        WHERE deleted_at IS NULL
          AND duel_id = ?
          AND submitted_by_player_id = ?
          AND COALESCE(category, '') = COALESCE(?, '')
          AND status IN (${OPEN_TOURNAMENT_CASE_STATUSES.map(() => "?").join(", ")})
        ORDER BY id DESC
        LIMIT 1
      `,
      [duelId, playerId, category, ...OPEN_TOURNAMENT_CASE_STATUSES]
    );
    if (existing) {
      const joined = [text(existing.details), fields.details].filter(Boolean).join(CASE_DETAILS_SEPARATOR);
      await dbRun(
        db,
        `UPDATE cases SET details = ?, updated_at = ${NOW_SQL} WHERE id = ?`,
        [joined, existing.id]
      );
      return { case: await loadTournamentCase(db, existing.id), appended: true, before: existing };
    }
  }
  const result = await dbRun(
    db,
    `
      INSERT INTO cases (
        case_type, category, status, priority, details,
        submitted_by_user_id, submitted_by_player_id, reported_player_id,
        match_id, duel_id, tournament_id, challenge_period_id,
        related_entity_type, related_entity_id,
        created_at, updated_at
      )
      VALUES (?, ?, 'open', 'normal', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
    `,
    [
      fields.case_type, category, fields.details,
      fields.submitted_by_user_id ?? null, playerId, text(fields.reported_player_id) || null,
      text(fields.match_id) || null, duelId, text(fields.tournament_id) || null,
      text(fields.challenge_period_id) || null,
      text(fields.related_entity_type) || null, text(fields.related_entity_id) || null,
    ]
  );
  return { case: await loadTournamentCase(db, result.lastID), appended: false, before: null };
}

// What the API returns about a case the player just sent.
export function formatSubmittedCase(row) {
  if (!row) return null;
  return {
    id: row.id,
    case_type: row.case_type,
    category: row.category || null,
    type_label: TOURNAMENT_CASE_TYPE_LABELS[row.case_type] || row.case_type,
    category_label: row.category ? TOURNAMENT_CASE_CATEGORY_LABELS[row.category] || row.category : null,
    status: row.status,
    details: row.details,
    reported_player_id: row.reported_player_id || null,
    tournament_id: row.tournament_id || null,
    duel_id: row.duel_id || null,
    related_entity_type: row.related_entity_type || null,
    related_entity_id: row.related_entity_id || null,
    created_at: row.created_at,
    updated_at: row.updated_at,
  };
}

export function caseAuditEntry(caseResult, metadata = {}) {
  return {
    event_type: caseResult.appended ? "tournament_case.updated" : "tournament_case.created",
    entity_type: "tournament_case",
    action: caseResult.appended ? "update" : "create",
    record_id: String(caseResult.case?.id ?? ""),
    changes: caseResult.appended
      ? { details: { old: caseResult.before?.details ?? null, new: caseResult.case?.details ?? null } }
      : Object.fromEntries(Object.entries(caseResult.case || {}).map(([key, value]) => [key, { old: null, new: value }])),
    metadata,
  };
}

const actorPlayerId = (user) => text(user?.player_id ?? user?.bga_id);
const actorUserId = (user) => (Number.isInteger(Number(user?.id)) && Number(user?.id) > 0 ? Number(user.id) : null);

// Global admins manage every case; tournament admins (role = admin in tournament_access_users)
// manage the cases of their tournaments, league admins (fantasy_league_admins) the cases of their
// Fantasy leagues. Other cases without a tournament (Rivals) are for global admins.
export async function canManageTournamentCase(db, user, row) {
  if (!row) return false;
  if (Number(user?.admin) === 1) return true;
  const userId = actorUserId(user);
  if (text(row.related_entity_type) === FANTASY_LEAGUE_ENTITY) {
    const leagueId = text(row.related_entity_id);
    if (!userId || !leagueId) return false;
    const access = await dbGet(
      db,
      "SELECT 1 FROM fantasy_league_admins WHERE user_id = ? AND upper(trim(league_id)) = upper(trim(?)) LIMIT 1",
      [userId, leagueId]
    );
    return !!access;
  }
  const tournamentId = text(row.tournament_id);
  if (!userId || !tournamentId) return false;
  const access = await dbGet(
    db,
    `
      SELECT 1 FROM tournament_access_users
      WHERE tournament_entity_type = 'tournament'
        AND user_id = ?
        AND lower(trim(role)) = 'admin'
        AND upper(trim(tournament_id)) = upper(trim(?))
      LIMIT 1
    `,
    [userId, tournamentId]
  );
  return !!access;
}

const isReporter = (user, row) => {
  const playerId = actorPlayerId(user);
  const userId = actorUserId(user);
  return (!!playerId && playerId === text(row.submitted_by_player_id))
    || (!!userId && Number(row.submitted_by_user_id) === userId);
};

// The other side of a case: the player it is about (reported_player_id), else the duel player who
// did not submit it; null for a case without either.
export async function caseCounterpartyPlayerId(db, row) {
  const reported = text(row?.reported_player_id);
  if (reported) return reported;
  const duelId = text(row?.duel_id);
  if (!duelId) return null;
  const duel = await dbGet(db, "SELECT player_1_id, player_2_id FROM duels WHERE id = ? LIMIT 1", [duelId]);
  const submitter = text(row.submitted_by_player_id);
  const other = [text(duel?.player_1_id), text(duel?.player_2_id)].filter((id) => id && id !== submitter);
  return other.length === 1 ? other[0] : null;
}

// The other side opens a case once an admin wrote to them in it, or once it has a resolution.
async function isCounterpartyInvolved(db, row) {
  if (RESOLVED_STATUSES.includes(row.status) && text(row.resolution)) return true;
  if (!(await tableExists(db, "comments"))) return false;
  const asked = await dbGet(
    db,
    `
      SELECT 1 FROM comments
      WHERE entity_type = ? AND entity_id = ? AND visibility = 'counterparty' AND author_role = 'agent' AND deleted_at IS NULL
      LIMIT 1
    `,
    [CASE_COMMENT_ENTITY, String(row.id)]
  );
  return !!asked;
}

// The viewer's role in a case: agent (manages it), reporter, counterparty (only once involved), or null.
export async function caseViewerRole(db, user, row) {
  if (!row || row.deleted_at || !user) return null;
  if (await canManageTournamentCase(db, user, row)) return "agent";
  if (isReporter(user, row)) return "reporter";
  const playerId = actorPlayerId(user);
  if (playerId && playerId === (await caseCounterpartyPlayerId(db, row)) && (await isCounterpartyInvolved(db, row))) {
    return "counterparty";
  }
  return null;
}

const isActive = (row) => OPEN_TOURNAMENT_CASE_STATUSES.includes(row.status);

// When the reporter's Reopen ends (ISO), or null for a case they cannot reopen.
export function reopenUntil(row) {
  if (row?.status !== "resolved") return null;
  const resolvedAt = Date.parse(toIso(row.resolved_at) || "");
  return Number.isFinite(resolvedAt) ? new Date(resolvedAt + CASE_REOPEN_DAYS * DAY_MS).toISOString() : null;
}

// Comment visibilities a role reads and writes in a case. Internal notes come in phase 2.
export function caseCommentAccess(role, row, { hasCounterparty = false } = {}) {
  if (role === "agent") {
    const visibilities = hasCounterparty ? ["public", "counterparty"] : ["public"];
    return { read: ["public", "counterparty"], write: visibilities };
  }
  if (role === "reporter") return { read: ["public"], write: row.status === "closed" ? [] : ["public"] };
  if (role === "counterparty") return { read: ["counterparty"], write: isActive(row) ? ["counterparty"] : [] };
  return { read: [], write: [] };
}

// Where the record a case is about opens: for an admin the match in the tournament's edit mode,
// for a player the read-only tournament page. A Fantasy league case opens the Fantasy admin page for
// an admin and nothing for a player (the Fantasy page is embedded in the tournament site).
export function buildCaseContextLink(row, { manage = false } = {}) {
  if (text(row.related_entity_type) === FANTASY_LEAGUE_ENTITY) return manage ? "/player-hub/fantasy" : null;
  if (text(row.challenge_period_id)) return "/player-hub/challenges";
  const tournamentId = text(row.tournament_id);
  if (!tournamentId) return null;
  const params = new URLSearchParams({ id: tournamentId });
  const matchId = text(row.match_id) || text(row.duel_match_id);
  if (manage && matchId) {
    params.set("edit", "1");
    params.set("match_id", matchId);
  }
  return `/player-hub/tournaments?${params.toString()}`;
}

// The case page of the site.
export const buildCasePageLink = (row) => `/player-hub/cases?id=${encodeURIComponent(String(row.id))}`;

// The cases page list: every case the user may open, in all statuses, newest first. A global admin
// gets all of them; anyone else the ones they sent, the ones of the tournaments and Fantasy leagues
// they administer, and the ones about them that they may open already (caseViewerRole decides).
export async function listViewerCases(db, user) {
  const playerId = actorPlayerId(user);
  const userId = actorUserId(user);
  const global = Number(user?.admin) === 1;
  const fantasy = await tableExists(db, "fantasy_leagues");
  const scopes = [];
  const params = [];
  if (!global) {
    if (playerId) {
      scopes.push("c.submitted_by_player_id = ?", "c.reported_player_id = ?", "d.player_1_id = ?", "d.player_2_id = ?");
      params.push(playerId, playerId, playerId, playerId);
    }
    if (userId) {
      scopes.push("c.submitted_by_user_id = ?");
      params.push(userId);
      if (await tableExists(db, "tournament_access_users")) {
        scopes.push(`EXISTS (
          SELECT 1 FROM tournament_access_users a
          WHERE a.tournament_entity_type = 'tournament' AND a.user_id = ? AND lower(trim(a.role)) = 'admin'
            AND upper(trim(a.tournament_id)) = upper(trim(c.tournament_id))
        )`);
        params.push(userId);
      }
      if (await tableExists(db, "fantasy_league_admins")) {
        scopes.push(`(c.related_entity_type = '${FANTASY_LEAGUE_ENTITY}' AND EXISTS (
          SELECT 1 FROM fantasy_league_admins fa
          WHERE fa.user_id = ? AND upper(trim(fa.league_id)) = upper(trim(c.related_entity_id))
        ))`);
        params.push(userId);
      }
    }
    if (!scopes.length) return [];
  }
  const rows = await dbAll(
    db,
    `
      SELECT c.*, t.name AS tournament_name, t.short_title AS tournament_short_title,
        cp.name AS period_name, cp.short_name AS period_short_name,
        ${fantasy ? "fl.name" : "NULL"} AS fantasy_league_name, ru.name AS responsible_name
      FROM cases c
      LEFT JOIN duels d ON d.id = c.duel_id
      LEFT JOIN tournaments t ON upper(trim(t.id)) = upper(trim(c.tournament_id))
      LEFT JOIN challenge_periods cp ON cp.id = c.challenge_period_id
      ${fantasy ? `LEFT JOIN fantasy_leagues fl ON c.related_entity_type = '${FANTASY_LEAGUE_ENTITY}' AND upper(trim(fl.id)) = upper(trim(c.related_entity_id))` : ""}
      LEFT JOIN users ru ON ru.id = c.responsible_user_id
      WHERE c.deleted_at IS NULL ${scopes.length ? `AND (${scopes.join(" OR ")})` : ""}
      ORDER BY c.id DESC
    `,
    params
  );
  const items = [];
  for (const row of rows) {
    const role = global ? "agent" : await caseViewerRole(db, user, row);
    if (!role) continue;
    const tournamentId = text(row.tournament_id);
    const fantasyLeagueId = text(row.related_entity_type) === FANTASY_LEAGUE_ENTITY ? text(row.related_entity_id) : "";
    items.push({
      id: row.id,
      case_type: row.case_type,
      category: row.category || null,
      type_label: TOURNAMENT_CASE_TYPE_LABELS[row.case_type] || row.case_type,
      category_label: row.category ? TOURNAMENT_CASE_CATEGORY_LABELS[row.category] || row.category : null,
      status: row.status,
      viewer_role: role,
      tournament: tournamentId
        ? { id: tournamentId, name: text(row.tournament_short_title) || text(row.tournament_name) || tournamentId }
        : null,
      challenge_period: text(row.challenge_period_id)
        ? { id: row.challenge_period_id, name: text(row.period_short_name) || text(row.period_name) || row.challenge_period_id }
        : null,
      fantasy_league: fantasyLeagueId ? { id: fantasyLeagueId, name: text(row.fantasy_league_name) || fantasyLeagueId } : null,
      responsible: text(row.responsible_name) || null,
      created_at: toIso(row.created_at),
      resolved_at: toIso(row.resolved_at),
      link: buildCasePageLink(row),
    });
  }
  return items;
}

const person = (id, nickname, name) => {
  const value = text(id);
  return value ? { id: value, name: text(nickname) || text(name) || value } : null;
};

// The case as the viewer may see it: the reporter's text and name and the player the case is about
// are hidden from the other side; the reported player only admins see.
// `globalAdmin`: the viewer is a global admin (users.admin = 1); only they get Close and Delete on the case.
export async function loadCaseView(db, row, role, { now = new Date(), globalAdmin = false } = {}) {
  const fantasy = await tableExists(db, "fantasy_leagues");
  const context = await dbGet(
    db,
    `
      SELECT t.name AS tournament_name, t.short_title AS tournament_short_title,
        cp.name AS period_name, cp.short_name AS period_short_name,
        ${fantasy ? "fl.name" : "NULL"} AS fantasy_league_name,
        ru.name AS responsible_name,
        sp.bga_nickname AS submitted_nickname, sp.name AS submitted_name,
        rp.bga_nickname AS reported_nickname, rp.name AS reported_name,
        d.match_id AS duel_match_id, d.status AS duel_status, d.time_utc AS duel_time_utc,
        d.player_1_id, p1.bga_nickname AS player_1_nickname, p1.name AS player_1_name,
        d.player_2_id, p2.bga_nickname AS player_2_nickname, p2.name AS player_2_name
      FROM cases c
      LEFT JOIN tournaments t ON upper(trim(t.id)) = upper(trim(c.tournament_id))
      LEFT JOIN challenge_periods cp ON cp.id = c.challenge_period_id
      ${fantasy ? `LEFT JOIN fantasy_leagues fl ON c.related_entity_type = '${FANTASY_LEAGUE_ENTITY}' AND upper(trim(fl.id)) = upper(trim(c.related_entity_id))` : ""}
      LEFT JOIN users ru ON ru.id = c.responsible_user_id
      LEFT JOIN profiles sp ON sp.id = c.submitted_by_player_id
      LEFT JOIN profiles rp ON rp.id = c.reported_player_id
      LEFT JOIN duels d ON d.id = c.duel_id
      LEFT JOIN profiles p1 ON p1.id = d.player_1_id
      LEFT JOIN profiles p2 ON p2.id = d.player_2_id
      WHERE c.id = ?
    `,
    [row.id]
  ) || {};
  const agent = role === "agent";
  const counterparty = role === "counterparty";
  const counterpartyId = await caseCounterpartyPlayerId(db, row);
  const resolutionVisible = !counterparty || RESOLVED_STATUSES.includes(row.status);
  const tournamentId = text(row.tournament_id);
  const fantasyLeagueId = text(row.related_entity_type) === FANTASY_LEAGUE_ENTITY ? text(row.related_entity_id) : "";
  const duel = text(row.duel_id)
    ? {
      id: row.duel_id,
      status: text(context.duel_status) || null,
      time_utc: toIso(context.duel_time_utc),
      // The other side sees the match, not who reported it.
      player_1: counterparty ? null : person(context.player_1_id, context.player_1_nickname, context.player_1_name),
      player_2: counterparty ? null : person(context.player_2_id, context.player_2_nickname, context.player_2_name),
    }
    : null;
  const until = role === "reporter" ? reopenUntil(row) : null;
  const access = caseCommentAccess(role, row, { hasCounterparty: !!counterpartyId });
  return {
    case: {
      id: row.id,
      case_type: row.case_type,
      category: row.category || null,
      type_label: TOURNAMENT_CASE_TYPE_LABELS[row.case_type] || row.case_type,
      category_label: row.category ? TOURNAMENT_CASE_CATEGORY_LABELS[row.category] || row.category : null,
      status: row.status,
      priority: row.priority,
      details: counterparty ? null : row.details,
      resolution: resolutionVisible ? row.resolution || null : null,
      responsible: text(context.responsible_name) || (row.responsible_user_id ? `Admin #${row.responsible_user_id}` : null),
      created_at: toIso(row.created_at),
      resolved_at: toIso(row.resolved_at),
      // The version an edit (PATCH, withdraw, reopen) sends back as expected_updated_at.
      updated_at: row.updated_at,
      tournament: tournamentId
        ? { id: tournamentId, name: text(context.tournament_short_title) || text(context.tournament_name) || tournamentId }
        : null,
      challenge_period: text(row.challenge_period_id)
        ? { id: row.challenge_period_id, name: text(context.period_short_name) || text(context.period_name) || row.challenge_period_id }
        : null,
      fantasy_league: fantasyLeagueId ? { id: fantasyLeagueId, name: text(context.fantasy_league_name) || fantasyLeagueId } : null,
      duel,
      submitted_by: agent ? person(row.submitted_by_player_id, context.submitted_nickname, context.submitted_name) : null,
      reported_player: agent ? person(row.reported_player_id, context.reported_nickname, context.reported_name) : null,
      counterparty_player_id: agent ? counterpartyId : null,
      context_link: buildCaseContextLink({ ...row, duel_match_id: context.duel_match_id }, { manage: agent }),
      page_link: buildCasePageLink(row),
    },
    viewer_role: role,
    permissions: {
      can_manage: agent,
      can_close: agent && globalAdmin && row.status !== "closed",
      can_delete: agent && globalAdmin,
      can_comment: access.write.length > 0,
      comment_visibilities: access.write,
      can_withdraw: role === "reporter" && isActive(row),
      can_reopen: !!until && Date.parse(until) >= now.getTime(),
      reopen_until: until,
    },
  };
}

function caseChangeAuditEntry(before, after, action, eventType = null) {
  const changes = {};
  Object.keys(after || {}).forEach((key) => {
    if ((before?.[key] ?? null) !== (after?.[key] ?? null)) changes[key] = { old: before?.[key] ?? null, new: after[key] ?? null };
  });
  return {
    event_type: eventType || `tournament_case.${action === "delete" ? "deleted" : "updated"}`,
    entity_type: "tournament_case",
    action,
    record_id: String(after?.id ?? before?.id ?? ""),
    changes,
    metadata: {
      tournament_id: before?.tournament_id || null,
      ...(before?.related_entity_type === FANTASY_LEAGUE_ENTITY ? { fantasy_league_id: before.related_entity_id || null } : {}),
    },
  };
}

// Status changes an admin makes (PATCH): Take, Resolve, Close, Reopen.
const AGENT_TRANSITIONS = {
  open: ["in_progress", "resolved", "closed"],
  in_progress: ["resolved", "closed"],
  resolved: ["closed", "in_progress"],
  closed: ["in_progress"],
};

// The comments.js adapter of a case: the reporter and admins write public comments; admins and the
// other side write in the counterparty thread, which the reporter does not see.
export function createCaseCommentAdapter() {
  return {
    async load(db, entityId) {
      const id = Number(entityId);
      if (!Number.isInteger(id) || id <= 0) return null;
      const row = await loadTournamentCase(db, id);
      return row && !row.deleted_at ? row : null;
    },
    canonicalId: (row) => String(row.id),
    async access(db, user, row) {
      const role = await caseViewerRole(db, user, row);
      const counterpartyId = role === "agent" ? await caseCounterpartyPlayerId(db, row) : null;
      return caseCommentAccess(role, row, { hasCounterparty: !!counterpartyId });
    },
    async authorRole(db, user, row) {
      const role = await caseViewerRole(db, user, row);
      return role || "user";
    },
    // A comment changes the case: an admin editing it sees "The case has changed" and reloads.
    async afterCreate(db, { entity }) {
      await dbRun(db, `UPDATE cases SET updated_at = ${NOW_SQL} WHERE id = ?`, [entity.id]);
    },
    auditMetadata: (row) => ({
      case_id: row.id,
      tournament_id: row.tournament_id || null,
      ...(row.related_entity_type === FANTASY_LEAGUE_ENTITY ? { fantasy_league_id: row.related_entity_id || null } : {}),
    }),
  };
}

// POST /tournaments/:tournamentId/cases — a case without a match, from the tournament Rules page.
// POST /fantasy/:leagueId/cases — feedback about a Fantasy league, from the Fantasy page.
// GET /tournament-cases — the cases page list (listViewerCases).
// GET /tournament-cases/:caseId — the case page: the case as the viewer may see it and their permissions.
// PATCH /tournament-cases/:caseId — an admin changes the status (Take, Resolve, Close, Reopen) and the resolution.
// POST /tournament-cases/:caseId/withdraw — the reporter withdraws an active case.
// POST /tournament-cases/:caseId/reopen — the reporter reopens a resolved case within CASE_REOPEN_DAYS.
// POST /tournament-cases/:caseId/close — an admin closes a case (status = closed).
// DELETE /tournament-cases/:caseId — an admin soft-deletes a case (deleted_at is set); a Fantasy league
// case only a global admin, its league admins cannot.
export function registerTournamentCaseRoutes(app, {
  db,
  requireAuthenticated,
  requireTrustedJsonRequest = (_req, _res, next) => next(),
  getAuditActor = () => ({}),
  logAuditEvent = null,
  logger = console,
  now = () => new Date(),
}) {
  if (!app || !db || typeof requireAuthenticated !== "function") {
    throw new Error("app, db and requireAuthenticated are required");
  }

  app.get("/tournament-cases/choices", (_req, res) => {
    const label = (choice) => ({
      ...choice,
      type_label: TOURNAMENT_CASE_TYPE_LABELS[choice.case_type],
      category_label: choice.category ? TOURNAMENT_CASE_CATEGORY_LABELS[choice.category] : null,
    });
    res.json({ ok: true, non_match: NON_MATCH_CASE_CHOICES.map(label), match: MATCH_CASE_CHOICES.map(label) });
  });

  app.post("/tournaments/:tournamentId/cases", requireAuthenticated, requireTrustedJsonRequest, async (req, res) => {
    try {
      const playerId = actorPlayerId(req.user);
      if (!playerId) {
        return res.status(403).json({ ok: false, code: "profile_required", message: "Link your BGA profile to contact the admins" });
      }
      const tournament = await dbGet(
        db,
        "SELECT id FROM tournaments WHERE upper(trim(id)) = upper(trim(?)) LIMIT 1",
        [text(req.params.tournamentId)]
      );
      if (!tournament) return res.status(404).json({ ok: false, message: "Tournament not found" });
      const choice = normalizeCaseChoice(req.body, NON_MATCH_CASE_CHOICES);
      if (choice.error) return res.status(400).json({ ok: false, message: choice.error });
      const details = normalizeCaseDetails(req.body?.details);
      if (details.error) return res.status(400).json({ ok: false, message: details.error });

      const created = await createOrAppendTournamentCase(db, {
        ...choice,
        details: details.value,
        submitted_by_user_id: actorUserId(req.user),
        submitted_by_player_id: playerId,
        tournament_id: tournament.id,
      });
      if (typeof logAuditEvent === "function") {
        logAuditEvent({ ...getAuditActor(req.user), ...caseAuditEntry(created, { tournament_id: tournament.id }) }, () => {});
      }
      return res.status(201).json({ ok: true, case: formatSubmittedCase(created.case), appended: created.appended });
    } catch (error) {
      logger.error?.("Failed to create tournament case", error);
      return res.status(500).json({ ok: false, message: "Failed to send the case" });
    }
  });

  app.post("/fantasy/:leagueId/cases", requireAuthenticated, requireTrustedJsonRequest, async (req, res) => {
    try {
      const playerId = actorPlayerId(req.user);
      if (!playerId) {
        return res.status(403).json({ ok: false, code: "profile_required", message: "Link your BGA profile to send feedback" });
      }
      const league = await dbGet(
        db,
        "SELECT id FROM fantasy_leagues WHERE upper(trim(id)) = upper(trim(?)) LIMIT 1",
        [text(req.params.leagueId)]
      );
      if (!league) return res.status(404).json({ ok: false, message: "Fantasy league not found" });
      // Feedback only for now: the body may leave case_type out.
      const choice = normalizeCaseChoice({ case_type: "feedback", ...req.body }, FANTASY_CASE_CHOICES);
      if (choice.error) return res.status(400).json({ ok: false, message: choice.error });
      const details = normalizeCaseDetails(req.body?.details);
      if (details.error) return res.status(400).json({ ok: false, message: details.error });

      const created = await createOrAppendTournamentCase(db, {
        ...choice,
        details: details.value,
        submitted_by_user_id: actorUserId(req.user),
        submitted_by_player_id: playerId,
        related_entity_type: FANTASY_LEAGUE_ENTITY,
        related_entity_id: league.id,
      });
      if (typeof logAuditEvent === "function") {
        logAuditEvent({ ...getAuditActor(req.user), ...caseAuditEntry(created, { fantasy_league_id: league.id }) }, () => {});
      }
      return res.status(201).json({ ok: true, case: formatSubmittedCase(created.case), appended: created.appended });
    } catch (error) {
      logger.error?.("Failed to create Fantasy league case", error);
      return res.status(500).json({ ok: false, message: "Failed to send the feedback" });
    }
  });

  // The case and the viewer's role, or null after sending the error response. A case the user may
  // not see is 404, as a missing one, so that its existence is not revealed.
  async function loadViewedCase(req, res) {
    const caseId = Number(req.params?.caseId);
    if (!Number.isInteger(caseId) || caseId <= 0) {
      res.status(400).json({ ok: false, message: "Invalid case id" });
      return null;
    }
    const row = await loadTournamentCase(db, caseId);
    const role = row && !row.deleted_at ? await caseViewerRole(db, req.user, row) : null;
    if (!role) {
      res.status(404).json({ ok: false, message: "Case not found" });
      return null;
    }
    return { row, role };
  }

  // The case an admin may change, or null after sending the error response.
  async function loadManagedCase(req, res) {
    const caseId = Number(req.params?.caseId);
    if (!Number.isInteger(caseId) || caseId <= 0) {
      res.status(400).json({ ok: false, message: "Invalid case id" });
      return null;
    }
    const row = await loadTournamentCase(db, caseId);
    if (!row || row.deleted_at) {
      res.status(404).json({ ok: false, message: "Case not found" });
      return null;
    }
    if (!(await canManageTournamentCase(db, req.user, row))) {
      res.status(403).json({ ok: false, message: "Only admins of this tournament can change the case" });
      return null;
    }
    return row;
  }

  const logChange = (req, before, after, action, eventType = null) => {
    if (typeof logAuditEvent === "function") {
      logAuditEvent({ ...getAuditActor(req.user), ...caseChangeAuditEntry(before, after, action, eventType) }, () => {});
    }
  };

  const changedMessage = "The case has changed. Reload the page";
  // Now as CURRENT_TIMESTAMP writes it (UTC, seconds).
  const nowSqlText = () => new Date(now()).toISOString().replace("T", " ").slice(0, 19);
  const isStale = (req, row) => {
    const expected = req.body?.expected_updated_at;
    return expected !== undefined && expected !== null && String(expected) !== String(row.updated_at);
  };

  // Writes `fields` when the case is still at the version that was read; false when it changed meanwhile.
  async function updateCase(before, fields) {
    const keys = Object.keys(fields);
    const result = await dbRun(
      db,
      `
        UPDATE cases
        SET ${keys.map((key) => `${key} = ?`).join(", ")}, updated_at = ${NOW_SQL}
        WHERE id = ? AND updated_at = ? AND deleted_at IS NULL
      `,
      [...keys.map((key) => fields[key]), before.id, before.updated_at]
    );
    return result.changes > 0;
  }

  const sendView = async (req, res, row, role, status = 200) => res.status(status).json({
    ok: true, ...(await loadCaseView(db, row, role, { now: now(), globalAdmin: Number(req.user?.admin) === 1 })),
  });

  app.get("/tournament-cases", requireAuthenticated, async (req, res) => {
    try {
      res.set?.("Cache-Control", "no-store");
      return res.json({ ok: true, cases: await listViewerCases(db, req.user) });
    } catch (error) {
      logger.error?.("Failed to list tournament cases", error);
      return res.status(500).json({ ok: false, message: "Failed to load cases" });
    }
  });

  app.get("/tournament-cases/:caseId", requireAuthenticated, async (req, res) => {
    try {
      res.set?.("Cache-Control", "no-store");
      const viewed = await loadViewedCase(req, res);
      if (!viewed) return undefined;
      return sendView(req, res, viewed.row, viewed.role);
    } catch (error) {
      logger.error?.("Failed to load tournament case", error);
      return res.status(500).json({ ok: false, message: "Failed to load the case" });
    }
  });

  app.patch("/tournament-cases/:caseId", requireAuthenticated, requireTrustedJsonRequest, async (req, res) => {
    try {
      const before = await loadManagedCase(req, res);
      if (!before) return undefined;
      if (isStale(req, before)) return res.status(409).json({ ok: false, code: "case_changed", message: changedMessage });

      const body = req.body || {};
      const status = body.status === undefined ? before.status : text(body.status).toLowerCase();
      if (!TOURNAMENT_CASE_STATUSES.has(status)) return res.status(400).json({ ok: false, message: "Choose a valid status" });
      let resolution = before.resolution ?? null;
      if (Object.prototype.hasOwnProperty.call(body, "resolution")) {
        const normalized = normalizeOptionalText(body.resolution, "The resolution");
        if (normalized.error) return res.status(400).json({ ok: false, message: normalized.error });
        resolution = normalized.value;
      }
      if (status !== before.status && !(AGENT_TRANSITIONS[before.status] || []).includes(status)) {
        return res.status(409).json({ ok: false, message: `A ${before.status.replace("_", " ")} case cannot become ${status.replace("_", " ")}` });
      }
      if (status === "resolved" && !resolution) {
        return res.status(400).json({ ok: false, message: "Write the resolution for the player" });
      }

      const fields = {};
      if (status !== before.status) {
        fields.status = status;
        if (status === "resolved") fields.resolved_at = nowSqlText();
        else if (status === "closed") fields.resolved_at = before.resolved_at || nowSqlText();
        else fields.resolved_at = null;
        // The admin who takes or resolves an unassigned case becomes responsible for it.
        if (!before.responsible_user_id && (status === "in_progress" || status === "resolved")) {
          fields.responsible_user_id = actorUserId(req.user);
        }
      }
      if ((resolution ?? null) !== (before.resolution ?? null)) fields.resolution = resolution;
      if (!Object.keys(fields).length) return sendView(req, res, before, "agent");

      if (!(await updateCase(before, fields))) {
        return res.status(409).json({ ok: false, code: "case_changed", message: changedMessage });
      }
      const after = await loadTournamentCase(db, before.id);
      logChange(req, before, after, "update");
      return sendView(req, res, after, "agent");
    } catch (error) {
      logger.error?.("Failed to update tournament case", error);
      return res.status(500).json({ ok: false, message: "Failed to update the case" });
    }
  });

  // Withdraw and Reopen of the reporter: the case and the version check, or null after the error response.
  async function loadReporterCase(req, res) {
    const viewed = await loadViewedCase(req, res);
    if (!viewed) return null;
    if (!isReporter(req.user, viewed.row)) {
      res.status(403).json({ ok: false, message: "Only the player who sent the case can do this" });
      return null;
    }
    if (isStale(req, viewed.row)) {
      res.status(409).json({ ok: false, code: "case_changed", message: changedMessage });
      return null;
    }
    return viewed;
  }

  app.post("/tournament-cases/:caseId/withdraw", requireAuthenticated, requireTrustedJsonRequest, async (req, res) => {
    try {
      const viewed = await loadReporterCase(req, res);
      if (!viewed) return undefined;
      const { row: before, role } = viewed;
      if (!isActive(before)) return res.status(409).json({ ok: false, message: "Only an open case can be withdrawn" });
      const reason = normalizeOptionalText(req.body?.reason, "The reason");
      if (reason.error) return res.status(400).json({ ok: false, message: reason.error });

      await dbExec(db, "BEGIN IMMEDIATE TRANSACTION");
      try {
        if (!(await updateCase(before, { status: "closed", resolved_at: nowSqlText() }))) {
          await dbExec(db, "ROLLBACK");
          return res.status(409).json({ ok: false, code: "case_changed", message: changedMessage });
        }
        await insertComment(db, {
          entityType: CASE_COMMENT_ENTITY,
          entityId: before.id,
          visibility: "public",
          body: reason.value ? `Withdrawn by reporter.\n\nReason: ${reason.value}` : "Withdrawn by reporter.",
          authorRole: "system",
        });
        await dbExec(db, "COMMIT");
      } catch (error) {
        await dbExec(db, "ROLLBACK").catch(() => {});
        throw error;
      }
      const after = await loadTournamentCase(db, before.id);
      logChange(req, before, after, "update", "tournament_case.withdrawn");
      return sendView(req, res, after, role);
    } catch (error) {
      logger.error?.("Failed to withdraw tournament case", error);
      return res.status(500).json({ ok: false, message: "Failed to withdraw the case" });
    }
  });

  app.post("/tournament-cases/:caseId/reopen", requireAuthenticated, requireTrustedJsonRequest, async (req, res) => {
    try {
      const viewed = await loadReporterCase(req, res);
      if (!viewed) return undefined;
      const { row: before, role } = viewed;
      if (before.status !== "resolved") return res.status(409).json({ ok: false, message: "Only a resolved case can be reopened" });
      const until = reopenUntil(before);
      if (!until || Date.parse(until) < now().getTime()) {
        return res.status(403).json({ ok: false, code: "reopen_period_ended", message: "The reopen period has ended" });
      }
      const explanation = normalizeOptionalText(req.body?.explanation, "The explanation");
      if (explanation.error) return res.status(400).json({ ok: false, message: explanation.error });
      if (!explanation.value) return res.status(400).json({ ok: false, message: "Explain why the case should be reopened" });

      await dbExec(db, "BEGIN IMMEDIATE TRANSACTION");
      try {
        if (!(await updateCase(before, { status: "in_progress", resolved_at: null }))) {
          await dbExec(db, "ROLLBACK");
          return res.status(409).json({ ok: false, code: "case_changed", message: changedMessage });
        }
        await insertComment(db, {
          entityType: CASE_COMMENT_ENTITY,
          entityId: before.id,
          visibility: "public",
          body: explanation.value,
          authorRole: "reporter",
          authorUserId: actorUserId(req.user),
          authorPlayerId: actorPlayerId(req.user) || null,
        });
        await dbExec(db, "COMMIT");
      } catch (error) {
        await dbExec(db, "ROLLBACK").catch(() => {});
        throw error;
      }
      const after = await loadTournamentCase(db, before.id);
      logChange(req, before, after, "update", "tournament_case.reopened");
      return sendView(req, res, after, role);
    } catch (error) {
      logger.error?.("Failed to reopen tournament case", error);
      return res.status(500).json({ ok: false, message: "Failed to reopen the case" });
    }
  });

  app.post("/tournament-cases/:caseId/close", requireAuthenticated, requireTrustedJsonRequest, async (req, res) => {
    try {
      const before = await loadManagedCase(req, res);
      if (!before) return undefined;
      if (before.status === "closed") return res.json({ ok: true, case: formatSubmittedCase(before) });
      await dbRun(
        db,
        `
          UPDATE cases
          SET status = 'closed', resolved_at = COALESCE(resolved_at, CURRENT_TIMESTAMP), updated_at = ${NOW_SQL}
          WHERE id = ? AND deleted_at IS NULL
        `,
        [before.id]
      );
      const after = await loadTournamentCase(db, before.id);
      logChange(req, before, after, "update");
      return res.json({ ok: true, case: formatSubmittedCase(after) });
    } catch (error) {
      logger.error?.("Failed to close tournament case", error);
      return res.status(500).json({ ok: false, message: "Failed to close the case" });
    }
  });

  app.delete("/tournament-cases/:caseId", requireAuthenticated, requireTrustedJsonRequest, async (req, res) => {
    try {
      const before = await loadManagedCase(req, res);
      if (!before) return undefined;
      if (text(before.related_entity_type) === FANTASY_LEAGUE_ENTITY && Number(req.user?.admin) !== 1) {
        return res.status(403).json({ ok: false, message: "Only global admins can delete Fantasy league cases" });
      }
      await dbRun(
        db,
        `UPDATE cases SET deleted_at = CURRENT_TIMESTAMP, updated_at = ${NOW_SQL} WHERE id = ? AND deleted_at IS NULL`,
        [before.id]
      );
      const after = await loadTournamentCase(db, before.id);
      logChange(req, before, after, "delete");
      return res.json({ ok: true, id: before.id });
    } catch (error) {
      logger.error?.("Failed to delete tournament case", error);
      return res.status(500).json({ ok: false, message: "Failed to delete the case" });
    }
  });
}
