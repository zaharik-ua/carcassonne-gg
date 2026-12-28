// cases (formerly tournament_cases): problems, complaints, requests and feedback players send to the
// admins of a tournament, a Rivals period or a Fantasy league. The type says what the case is, the
// category what it is about; the UI shows only their labels.
// The API paths (/tournament-cases/...), audit events (tournament_case.*) and the comment entity type
// (tournament_case) keep the old name, so that clients and the audit history stay valid.

import { ensureCommentsSchema, insertComment } from "./comments.js";

export const TOURNAMENT_CASE_TYPES = new Set(["problem", "complaint", "request", "feedback", "other"]);
export const TOURNAMENT_CASE_STATUSES = new Set(["open", "in_progress", "waiting", "resolved", "closed"]);
export const TOURNAMENT_CASE_PRIORITIES = new Set(["low", "normal", "high", "urgent"]);
// Active cases: an admin still has to act on them (waiting: the admin waits for someone's answer).
export const OPEN_TOURNAMENT_CASE_STATUSES = ["open", "in_progress", "waiting"];
export const CASE_DETAILS_MAX_LENGTH = 5000;
// Phase 1 joined the texts of repeated submissions of one case with this separator; phase 2 moves the
// later parts to comments (migrateDetailsToComments) and adds a repeated submission as a comment.
export const CASE_DETAILS_SEPARATOR = "\n--\n";

// Who a waiting case waits for: the reporter, the other side, or something outside the case (on hold).
export const CASE_WAITING_ON = ["reporter", "counterparty", "external"];

// Why a case was resolved or closed. Admins choose CASE_RESOLVE_CODES when they resolve a case and
// CASE_CLOSE_CODES when a global admin closes one without a resolution; answered also comes from the
// reporter's Mark as solved, withdrawn from Withdraw, no_response is for the later timed transitions.
// The reporter ends a case: Mark as solved closes an active one, Issue solved (accept) a resolved one; a
// resolved case keeps its code when it is closed.
export const CASE_RESOLUTION_CODES = [
  "fixed", "answered", "no_action", "rejected", "duplicate", "withdrawn", "no_response", "out_of_scope",
];
export const CASE_RESOLVE_CODES = ["fixed", "answered", "no_action", "rejected", "out_of_scope"];
export const CASE_CLOSE_CODES = ["duplicate", "no_action", "out_of_scope"];
export const CASE_RESOLUTION_CODE_LABELS = {
  fixed: "Resolved — action taken",
  answered: "Answered",
  no_action: "No action needed",
  rejected: "Rejected",
  duplicate: "Duplicate",
  withdrawn: "Withdrawn by the reporter",
  no_response: "Closed — no reply",
  out_of_scope: "Not handled on carcassonne.gg",
};
// Cases of these types the reporter cannot mark as solved: the admins decide on a sanction.
const NO_MARK_SOLVED_TYPES = ["complaint"];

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
    submitted_by_player_id TEXT,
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
    waiting_on TEXT,
    waiting_since TEXT,
    resolution_code TEXT,
    resolved_by_user_id INTEGER,
    first_response_at TEXT,
    closed_at TEXT,
    reopened_count INTEGER NOT NULL DEFAULT 0,
    deleted_at TEXT,
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    FOREIGN KEY (submitted_by_user_id) REFERENCES users(id) ON DELETE SET NULL,
    FOREIGN KEY (submitted_by_player_id) REFERENCES profiles(id) ON DELETE RESTRICT,
    FOREIGN KEY (responsible_user_id) REFERENCES users(id) ON DELETE SET NULL,
    FOREIGN KEY (resolved_by_user_id) REFERENCES users(id) ON DELETE SET NULL,
    FOREIGN KEY (reported_player_id) REFERENCES profiles(id) ON DELETE SET NULL,
    FOREIGN KEY (match_id) REFERENCES matches(id) ON DELETE SET NULL,
    FOREIGN KEY (duel_id) REFERENCES duels(id) ON DELETE SET NULL,
    FOREIGN KEY (tournament_id) REFERENCES tournaments(id) ON DELETE SET NULL,
    FOREIGN KEY (challenge_period_id) REFERENCES challenge_periods(id) ON DELETE SET NULL,
    CHECK (case_type IN ('problem', 'complaint', 'request', 'feedback', 'other')),
    CHECK (status IN ('open', 'in_progress', 'waiting', 'resolved', 'closed')),
    CHECK (priority IN ('low', 'normal', 'high', 'urgent')),
    CHECK ((status = 'waiting' AND waiting_on IS NOT NULL AND waiting_on IN (${CASE_WAITING_ON.map((value) => `'${value}'`).join(", ")}))
      OR (status <> 'waiting' AND waiting_on IS NULL)),
    CHECK (resolution_code IS NULL OR resolution_code IN (${CASE_RESOLUTION_CODES.map((value) => `'${value}'`).join(", ")}))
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
  "waiting_on", "waiting_since", "resolution_code", "resolved_by_user_id", "first_response_at", "closed_at",
  "reopened_count",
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
// reported_player_id; phase 2 adds the waiting status and the columns of the case lifecycle. SQLite
// cannot drop a column or change a CHECK in place, so the table is rebuilt: subject is dropped without
// moving its data (details already holds the text), reported_player_id is kept, or added back empty.
// submitted_by_player_id was NOT NULL before Fantasy feedback from users without a BGA profile.
async function needsRebuild(db) {
  const table = await dbGet(db, "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = ?", [CASES_TABLE]);
  if (!table) return false;
  const info = await dbAll(db, `PRAGMA table_info(${CASES_TABLE})`);
  const columns = new Set(info.map((column) => column.name));
  const sql = String(table.sql || "");
  return columns.has("subject") || !columns.has("reported_player_id") || !sql.includes("'feedback'")
    || !sql.includes("'waiting'") || !columns.has("resolution_code")
    || info.some((column) => column.name === "submitted_by_player_id" && Number(column.notnull) === 1);
}

// Phase 2 columns of the cases that existed before them: withdrawn cases get their code, the first public
// answer of an admin and the time a case was closed are taken from what is known. Runs once, in the
// rebuild that adds the columns.
async function backfillLifecycle(db) {
  const comments = await tableExists(db, "comments");
  const audit = await tableExists(db, "audit_trail");
  const withdrawnBy = [];
  if (comments) {
    withdrawnBy.push(`EXISTS (
      SELECT 1 FROM comments cm
      WHERE cm.entity_type = '${CASE_COMMENT_ENTITY}' AND cm.entity_id = CAST(cases.id AS TEXT)
        AND cm.author_role = 'system' AND cm.body LIKE 'Withdrawn by reporter.%'
    )`);
  }
  if (audit) {
    withdrawnBy.push(`EXISTS (
      SELECT 1 FROM audit_trail a
      WHERE a.event_type = 'tournament_case.withdrawn' AND a.record_id = CAST(cases.id AS TEXT)
    )`);
  }
  if (withdrawnBy.length) {
    await dbRun(db, `
      UPDATE cases SET resolution_code = 'withdrawn'
      WHERE status = 'closed' AND resolution_code IS NULL AND (${withdrawnBy.join(" OR ")})
    `);
  }
  if (comments) {
    await dbRun(db, `
      UPDATE cases SET first_response_at = (
        SELECT MIN(cm.created_at) FROM comments cm
        WHERE cm.entity_type = '${CASE_COMMENT_ENTITY}' AND cm.entity_id = CAST(cases.id AS TEXT)
          AND cm.visibility = 'public' AND cm.author_role = 'agent' AND cm.deleted_at IS NULL
      )
      WHERE first_response_at IS NULL
    `);
  }
  await dbRun(db, "UPDATE cases SET closed_at = resolved_at WHERE status = 'closed' AND closed_at IS NULL");
}

// Phase 1 kept repeated submissions in details, joined with CASE_DETAILS_SEPARATOR. The first part stays
// the description; each later part becomes a public comment of the reporter, at the time the case was
// sent (when each part came is not known). Runs once, in the rebuild that adds the phase 2 columns.
async function migrateDetailsToComments(db) {
  const rows = await dbAll(
    db,
    "SELECT id, details, created_at, submitted_by_user_id, submitted_by_player_id FROM cases WHERE instr(details, ?) > 0",
    [CASE_DETAILS_SEPARATOR]
  );
  for (const row of rows) {
    const parts = String(row.details).split(CASE_DETAILS_SEPARATOR).map((part) => part.trim()).filter(Boolean);
    if (parts.length < 2) continue;
    await dbRun(db, "UPDATE cases SET details = ? WHERE id = ?", [parts[0], row.id]);
    for (const part of parts.slice(1)) {
      await dbRun(
        db,
        `
          INSERT INTO comments (entity_type, entity_id, visibility, body, author_user_id, author_player_id,
            author_role, created_at, updated_at)
          VALUES (?, ?, 'public', ?, ?, ?, 'reporter', ?, ?)
        `,
        [CASE_COMMENT_ENTITY, String(row.id), part, row.submitted_by_user_id ?? null,
          text(row.submitted_by_player_id) || null, row.created_at, row.created_at]
      );
    }
  }
}

// Keeps the rows, their ids and the AUTOINCREMENT counter, so the id of a removed case is not used again.
async function rebuildTable(db) {
  const columns = new Set((await dbAll(db, `PRAGMA table_info(${CASES_TABLE})`)).map((column) => column.name));
  const copied = KEPT_COLUMNS.filter((column) => columns.has(column)).join(", ");
  const addsLifecycle = !columns.has("resolution_code");
  await dbExec(db, "BEGIN IMMEDIATE TRANSACTION");
  try {
    // The match id sync trigger updates this table; ensureMatchIdReferenceSync re-creates it after the schema.
    await dbExec(db, `
      DROP TRIGGER IF EXISTS trg_matches_sync_references_after_id_update;
      DROP TABLE IF EXISTS cases__rebuilt;
      ${TABLE_SQL("cases__rebuilt")};
      INSERT INTO cases__rebuilt (${copied}) SELECT ${copied} FROM ${CASES_TABLE};
      DELETE FROM sqlite_sequence WHERE name = 'cases__rebuilt';
      INSERT INTO sqlite_sequence (name, seq) SELECT 'cases__rebuilt', seq FROM sqlite_sequence WHERE name = '${CASES_TABLE}';
      DROP TABLE ${CASES_TABLE};
      ALTER TABLE cases__rebuilt RENAME TO ${CASES_TABLE};
    `);
    if (addsLifecycle) {
      await backfillLifecycle(db);
      await migrateDetailsToComments(db);
    }
    await dbExec(db, "COMMIT");
  } catch (error) {
    await dbExec(db, "ROLLBACK").catch(() => {});
    throw error;
  }
}

// Cases write comments (a repeated submission, Withdraw, Mark as solved), so their table comes first.
export async function ensureTournamentCasesSchema(db) {
  await ensureCommentsSchema(db);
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

// Creates a case. For a case about a duel, the player's active case of the same category on that
// duel takes the new details instead (one active case per duel, player and category): they become a
// public comment of the reporter, and a case that waited for the reporter goes back to in progress.
// Returns { case, appended, before, comment }; call it inside the caller's transaction.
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
      const comment = await insertComment(db, {
        entityType: CASE_COMMENT_ENTITY,
        entityId: existing.id,
        visibility: "public",
        body: fields.details,
        authorRole: "reporter",
        authorUserId: fields.submitted_by_user_id ?? null,
        authorPlayerId: playerId || null,
      });
      const answered = existing.status === "waiting" && existing.waiting_on === "reporter";
      await dbRun(
        db,
        `
          UPDATE cases
          SET ${answered ? "status = 'in_progress', waiting_on = NULL, waiting_since = NULL, " : ""}updated_at = ${NOW_SQL}
          WHERE id = ?
        `,
        [existing.id]
      );
      return { case: await loadTournamentCase(db, existing.id), appended: true, before: existing, comment };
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
      fields.submitted_by_user_id ?? null, playerId || null, text(fields.reported_player_id) || null,
      text(fields.match_id) || null, duelId, text(fields.tournament_id) || null,
      text(fields.challenge_period_id) || null,
      text(fields.related_entity_type) || null, text(fields.related_entity_id) || null,
    ]
  );
  return { case: await loadTournamentCase(db, result.lastID), appended: false, before: null, comment: null };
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

// A repeated submission: the comment it added and the fields of the case it changed (status, updated_at).
function appendedChanges(caseResult) {
  const changes = {};
  ["status", "waiting_on", "waiting_since", "updated_at"].forEach((key) => {
    const old = caseResult.before?.[key] ?? null;
    const value = caseResult.case?.[key] ?? null;
    if (old !== value) changes[key] = { old, new: value };
  });
  if (caseResult.comment) changes.comment = { old: null, new: caseResult.comment.body };
  return changes;
}

export function caseAuditEntry(caseResult, metadata = {}) {
  return {
    event_type: caseResult.appended ? "tournament_case.updated" : "tournament_case.created",
    entity_type: "tournament_case",
    action: caseResult.appended ? "update" : "create",
    record_id: String(caseResult.case?.id ?? ""),
    changes: caseResult.appended
      ? appendedChanges(caseResult)
      : Object.fromEntries(Object.entries(caseResult.case || {}).map(([key, value]) => [key, { old: null, new: value }])),
    metadata: caseResult.comment ? { ...metadata, comment_id: caseResult.comment.id } : metadata,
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

// Comment visibilities a role reads and writes in a case. Internal notes are for admins only.
export function caseCommentAccess(role, row, { hasCounterparty = false } = {}) {
  if (role === "agent") {
    const visibilities = hasCounterparty ? ["public", "counterparty", "internal"] : ["public", "internal"];
    return { read: ["public", "counterparty", "internal"], write: visibilities };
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

// The match badge ("Case #N · In review"): the active cases of these duels, or of the team match
// `matchId` (its own cases and those of its duels). `playerId`: only the cases this player sent (a
// player sees their own); without it every case (admins). Oldest first.
export async function loadActiveMatchCases(db, { duelIds = [], matchId = null, playerId = null } = {}) {
  const ids = [...new Set((duelIds || []).map(text).filter(Boolean))];
  const match = text(matchId);
  if ((!ids.length && !match) || !(await tableExists(db, CASES_TABLE))) return [];
  const scopes = [];
  const params = [];
  if (ids.length) {
    scopes.push(`c.duel_id IN (${ids.map(() => "?").join(", ")})`);
    params.push(...ids);
  }
  if (match) {
    scopes.push("c.match_id = ?", "d.match_id = ?");
    params.push(match, match);
  }
  const player = text(playerId);
  if (player) params.push(player);
  const rows = await dbAll(
    db,
    `
      SELECT c.id, c.status, c.case_type, c.category, c.duel_id, COALESCE(c.match_id, d.match_id) AS match_id,
        c.tournament_id, c.related_entity_type, c.related_entity_id, c.created_at
      FROM cases c
      LEFT JOIN duels d ON d.id = c.duel_id
      WHERE c.deleted_at IS NULL
        AND c.status IN (${OPEN_TOURNAMENT_CASE_STATUSES.map((status) => `'${status}'`).join(", ")})
        AND (${scopes.join(" OR ")})
        ${player ? "AND c.submitted_by_player_id = ?" : ""}
      ORDER BY c.id ASC
    `,
    params
  );
  return rows.map((row) => ({
    id: row.id,
    status: row.status,
    type_label: TOURNAMENT_CASE_TYPE_LABELS[row.case_type] || row.case_type,
    category_label: row.category ? TOURNAMENT_CASE_CATEGORY_LABELS[row.category] || row.category : null,
    duel_id: text(row.duel_id) || null,
    match_id: text(row.match_id) || null,
    tournament_id: text(row.tournament_id) || null,
    link: buildCasePageLink(row),
  }));
}

// loadActiveMatchCases grouped by duel id, for the match lists.
export async function loadActiveCasesByDuel(db, duelIds, { playerId = null } = {}) {
  const byDuel = new Map();
  (await loadActiveMatchCases(db, { duelIds, playerId })).forEach((item) => {
    if (!byDuel.has(item.duel_id)) byDuel.set(item.duel_id, []);
    byDuel.get(item.duel_id).push(item);
  });
  return byDuel;
}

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
      waiting_on: row.status === "waiting" ? row.waiting_on || null : null,
      resolution_code: RESOLVED_STATUSES.includes(row.status) ? row.resolution_code || null : null,
      resolved_by: caseResolvedBy(row),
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

// Who resolved the case: the reporter (Mark as solved), an admin, or the system (a code without a user,
// such as no_response); null for an active case or one resolved before phase 2.
export function caseResolvedBy(row) {
  if (!RESOLVED_STATUSES.includes(row?.status)) return null;
  const userId = Number(row.resolved_by_user_id);
  if (Number.isInteger(userId) && userId > 0) {
    return Number(row.submitted_by_user_id) === userId ? "reporter" : "agent";
  }
  return row.resolution_code === "no_response" ? "system" : null;
}

// The latest public comment an admin wrote in the case, or null: Mark as solved needs one and makes
// its text the resolution.
export async function lastAgentPublicReply(db, caseId) {
  if (!(await tableExists(db, "comments"))) return null;
  return dbGet(
    db,
    `
      SELECT * FROM comments
      WHERE entity_type = ? AND entity_id = ? AND visibility = 'public' AND author_role = 'agent' AND deleted_at IS NULL
      ORDER BY julianday(created_at) DESC, id DESC
      LIMIT 1
    `,
    [CASE_COMMENT_ENTITY, String(caseId)]
  );
}

const codeOption = (code) => ({ code, label: CASE_RESOLUTION_CODE_LABELS[code] });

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
        ru.name AS responsible_name, su.name AS submitted_user_name,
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
      LEFT JOIN users su ON su.id = c.submitted_by_user_id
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
  // A user without a BGA profile (Fantasy feedback) is shown by the name of their Google account.
  const submittedUserName = text(context.submitted_user_name);
  const submittedBy = person(row.submitted_by_player_id, context.submitted_nickname, context.submitted_name)
    || (submittedUserName ? { id: null, name: submittedUserName } : null);
  const counterpartyId = await caseCounterpartyPlayerId(db, row);
  const resolutionVisible = !counterparty || RESOLVED_STATUSES.includes(row.status);
  const tournamentId = text(row.tournament_id);
  const fantasyLeagueId = text(row.related_entity_type) === FANTASY_LEAGUE_ENTITY ? text(row.related_entity_id) : "";
  const duel = text(row.duel_id)
    ? {
      id: row.duel_id,
      status: text(context.duel_status) || null,
      time_utc: toIso(context.duel_time_utc),
      // The other side sees the match too: they are one of its players.
      player_1: person(context.player_1_id, context.player_1_nickname, context.player_1_name),
      player_2: person(context.player_2_id, context.player_2_nickname, context.player_2_name),
    }
    : null;
  const until = role === "reporter" ? reopenUntil(row) : null;
  const access = caseCommentAccess(role, row, { hasCounterparty: !!counterpartyId });
  const resolved = RESOLVED_STATUSES.includes(row.status);
  const codeVisible = resolved && (resolutionVisible || row.resolution_code === "no_response");
  const canMarkSolved = role === "reporter" && ["in_progress", "waiting"].includes(row.status)
    && !NO_MARK_SOLVED_TYPES.includes(row.case_type) && !!(await lastAgentPublicReply(db, row.id));
  const canClose = agent && globalAdmin && row.status !== "closed";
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
      resolution_code: codeVisible ? row.resolution_code || null : null,
      resolution_code_label: codeVisible && row.resolution_code ? CASE_RESOLUTION_CODE_LABELS[row.resolution_code] || null : null,
      resolved_by: codeVisible ? caseResolvedBy(row) : null,
      waiting_on: row.status === "waiting" ? row.waiting_on || null : null,
      waiting_since: row.status === "waiting" ? toIso(row.waiting_since) : null,
      reopened_count: Number(row.reopened_count || 0),
      first_response_at: agent ? toIso(row.first_response_at) : null,
      responsible: text(context.responsible_name) || (row.responsible_user_id ? `Admin #${row.responsible_user_id}` : null),
      created_at: toIso(row.created_at),
      resolved_at: toIso(row.resolved_at),
      closed_at: toIso(row.closed_at),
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
      submitted_by: agent ? submittedBy : null,
      reported_player: agent ? person(row.reported_player_id, context.reported_nickname, context.reported_name) : null,
      counterparty_player_id: agent ? counterpartyId : null,
      context_link: buildCaseContextLink({ ...row, duel_match_id: context.duel_match_id }, { manage: agent }),
      page_link: buildCasePageLink(row),
    },
    viewer_role: role,
    permissions: {
      can_manage: agent,
      can_close: canClose,
      // Closing needs a code, unless it closes a resolved case that has one.
      close_needs_code: canClose && !(row.status === "resolved" && row.resolution_code),
      can_delete: agent && globalAdmin,
      can_comment: access.write.length > 0,
      comment_visibilities: access.write,
      // Reply & wait (POST /comments { then: "wait" }).
      can_wait: agent && isActive(row),
      waiting_options: agent ? CASE_WAITING_ON.filter((value) => value !== "counterparty" || !!counterpartyId) : [],
      resolve_codes: agent ? CASE_RESOLVE_CODES.map(codeOption) : [],
      close_codes: canClose ? CASE_CLOSE_CODES.map(codeOption) : [],
      can_mark_solved: canMarkSolved,
      // Issue solved: the reporter accepts the resolution and the case is closed (POST /accept).
      can_accept_resolution: role === "reporter" && row.status === "resolved",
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

// Status changes an admin makes (PATCH): Take, Wait (On hold), Resolve, Close, Reopen.
const AGENT_TRANSITIONS = {
  open: ["in_progress", "waiting", "resolved", "closed"],
  in_progress: ["waiting", "resolved", "closed"],
  waiting: ["in_progress", "resolved", "closed"],
  resolved: ["closed", "in_progress"],
  closed: ["in_progress"],
};

// The comment actions that also change the case (POST /comments { then }): an admin's Reply & wait.
// A comment never resolves a case: resolving is its own PATCH { status: "resolved", resolution, resolution_code }.
export const CASE_COMMENT_THEN = ["wait"];

// The case fields a comment changes, or {} (see afterCreate of the adapter). `nowText` as CURRENT_TIMESTAMP.
export function caseChangesAfterComment(row, comment, { then = null, userId = null, nowText } = {}) {
  const fields = {};
  const role = comment.author_role;
  const visibility = comment.visibility;
  if (role === "agent" && visibility === "public" && !row.first_response_at) fields.first_response_at = comment.created_at;
  let status = row.status;
  // The first answer of an admin takes the case.
  if (role === "agent" && visibility !== "internal" && status === "open") status = "in_progress";
  // The answer of the party the case waits for brings it back to the admins.
  if (status === "waiting" && ((row.waiting_on === "reporter" && role === "reporter")
    || (row.waiting_on === "counterparty" && role === "counterparty"))) {
    status = "in_progress";
  }
  if (then === "wait" && role === "agent") {
    const waitingOn = visibility === "counterparty" ? "counterparty" : "reporter";
    if (row.status !== "waiting" || row.waiting_on !== waitingOn) {
      fields.waiting_on = waitingOn;
      fields.waiting_since = nowText;
    }
    status = "waiting";
  }
  if (status !== row.status) {
    fields.status = status;
    if (status !== "waiting") {
      fields.waiting_on = null;
      fields.waiting_since = null;
    }
  }
  if (status !== row.status && role === "agent" && !row.responsible_user_id && userId) fields.responsible_user_id = userId;
  return fields;
}

// The comments.js adapter of a case: the reporter and admins write public comments; admins and the
// other side write in the counterparty thread, which the reporter does not see; admins write internal
// notes, which only admins see.
export function createCaseCommentAdapter({ now = () => new Date() } = {}) {
  const nowText = () => new Date(now()).toISOString().replace("T", " ").slice(0, 19);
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
    // { error, status } when the comment may not carry `then`, else null.
    async validateThen(db, user, entity, then, { visibility } = {}) {
      if (!CASE_COMMENT_THEN.includes(then)) return { status: 400, error: "Unknown action" };
      if ((await caseViewerRole(db, user, entity)) !== "agent") return { status: 403, error: "Only admins can wait for an answer" };
      if (!isActive(entity)) return { status: 409, error: "Only an active case can wait for an answer" };
      if (visibility === "internal") return { status: 400, error: "An internal note cannot wait for an answer" };
      return null;
    },
    // A comment changes the case (caseChangesAfterComment); at least updated_at, so that an admin
    // editing it sees "The case has changed" and reloads. Runs in the transaction of the comment.
    // Returns the audit entries of the change.
    async afterCreate(db, { user, entity, comment, then = null }) {
      const before = await loadTournamentCase(db, entity.id);
      if (!before) return [];
      const fields = caseChangesAfterComment(before, comment, { then, userId: actorUserId(user), nowText: nowText() });
      const keys = Object.keys(fields);
      await dbRun(
        db,
        `UPDATE cases SET ${keys.map((key) => `${key} = ?, `).join("")}updated_at = ${NOW_SQL} WHERE id = ?`,
        [...keys.map((key) => fields[key]), entity.id]
      );
      if (!keys.some((key) => key !== "first_response_at")) return [];
      const after = await loadTournamentCase(db, entity.id);
      const entry = caseChangeAuditEntry(before, after, "update");
      delete entry.changes.updated_at;
      entry.metadata.comment_id = comment.id;
      return [entry];
    },
    // An edited or deleted comment changes the case too (the latest answer of an admin, for one).
    async afterChange(db, { entity }) {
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
// POST /fantasy/:leagueId/cases — feedback about a Fantasy league, from the Fantasy page; any signed-in user,
// a linked BGA profile is not needed.
// GET /tournament-cases — the cases page list (listViewerCases).
// GET /tournament-cases/:caseId — the case page: the case as the viewer may see it and their permissions.
// PATCH /tournament-cases/:caseId — an admin changes the status (Take, On hold, Resolve, Close, Reopen),
// the resolution and its code; `note` adds an internal note (required for On hold). Close is for global admins.
// POST /tournament-cases/:caseId/withdraw — the reporter withdraws an active case (code withdrawn).
// POST /tournament-cases/:caseId/reopen — the reporter reopens a resolved case within CASE_REOPEN_DAYS.
// POST /tournament-cases/:caseId/solve — the reporter marks a case in progress as solved (Mark as solved):
// the case is closed with the admin's latest public answer as the resolution (code answered).
// POST /tournament-cases/:caseId/accept — the reporter accepts the resolution of a resolved case (Issue solved):
// the case is closed and keeps its resolution and code.
// POST /tournament-cases/:caseId/close — a global admin closes a case, as PATCH { status: "closed" }.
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
        submitted_by_player_id: actorPlayerId(req.user) || null,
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
        SET ${keys.map((key) => `${key} = ?, `).join("")}updated_at = ${NOW_SQL}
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

  // The admin match editor's badge: the active cases of a team match (and its duels) that the user manages.
  app.get("/tournament-cases/match-cases", requireAuthenticated, async (req, res) => {
    try {
      res.set?.("Cache-Control", "no-store");
      const matchId = text(req.query?.match_id);
      if (!matchId) return res.status(400).json({ ok: false, message: "Invalid match id" });
      const items = [];
      for (const item of await loadActiveMatchCases(db, { matchId })) {
        if (await canManageTournamentCase(db, req.user, item)) items.push(item);
      }
      return res.json({ ok: true, cases: items });
    } catch (error) {
      logger.error?.("Failed to load match cases", error);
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

  // Writes `fields` and the comment (when given) in one transaction; false when the case changed meanwhile.
  async function updateCaseWithComment(before, fields, comment) {
    if (!comment) return updateCase(before, fields);
    await dbExec(db, "BEGIN IMMEDIATE TRANSACTION");
    try {
      if (!(await updateCase(before, fields))) {
        await dbExec(db, "ROLLBACK");
        return false;
      }
      await insertComment(db, { entityType: CASE_COMMENT_ENTITY, entityId: before.id, visibility: "public", ...comment });
      await dbExec(db, "COMMIT");
      return true;
    } catch (error) {
      await dbExec(db, "ROLLBACK").catch(() => {});
      throw error;
    }
  }

  const bad = (status, message, code = undefined) => ({ status, message, code });

  // The fields an admin's change of the case writes, and the internal note it adds, or { error }.
  // body: { status, resolution, resolution_code, waiting_on, note }.
  async function agentChange(req, before, body) {
    const status = body.status === undefined ? before.status : text(body.status).toLowerCase();
    if (!TOURNAMENT_CASE_STATUSES.has(status)) return { error: bad(400, "Choose a valid status") };
    if (status !== before.status && !(AGENT_TRANSITIONS[before.status] || []).includes(status)) {
      return { error: bad(409, `A ${before.status.replace("_", " ")} case cannot become ${status.replace("_", " ")}`) };
    }
    const globalAdmin = Number(req.user?.admin) === 1;
    if (status === "closed" && before.status !== "closed" && !globalAdmin) {
      return { error: bad(403, "Only global admins can close a case") };
    }
    let resolution = before.resolution ?? null;
    if (Object.prototype.hasOwnProperty.call(body, "resolution")) {
      const normalized = normalizeOptionalText(body.resolution, "The resolution");
      if (normalized.error) return { error: bad(400, normalized.error) };
      resolution = normalized.value;
    }
    const note = normalizeOptionalText(body.note, "The note");
    if (note.error) return { error: bad(400, note.error) };
    const askedCode = text(body.resolution_code).toLowerCase() || null;
    const userId = actorUserId(req.user);
    const nowText = nowSqlText();
    const fields = {};

    if (status === "waiting") {
      const waitingOn = text(body.waiting_on).toLowerCase() || (before.status === "waiting" ? before.waiting_on : "");
      if (!CASE_WAITING_ON.includes(waitingOn)) return { error: bad(400, "Choose whom the case waits for") };
      if (waitingOn === "counterparty" && !(await caseCounterpartyPlayerId(db, before))) {
        return { error: bad(400, "This case has no other side") };
      }
      if (before.status !== "waiting" || before.waiting_on !== waitingOn) {
        fields.waiting_on = waitingOn;
        fields.waiting_since = nowText;
      }
    }

    let code = before.resolution_code ?? null;
    if (status === "resolved") {
      if (askedCode || before.status !== "resolved") {
        if (!CASE_RESOLVE_CODES.includes(askedCode || "")) return { error: bad(400, "Choose the resolution code") };
        code = askedCode;
      }
      if (!resolution) return { error: bad(400, "Write the resolution for the player") };
    } else if (status === "closed") {
      if (askedCode) {
        if (!CASE_CLOSE_CODES.includes(askedCode) && !(before.status === "closed" && askedCode === before.resolution_code)) {
          return { error: bad(400, "Choose why the case is closed") };
        }
        code = askedCode;
      } else if (!(before.status === "resolved" && before.resolution_code) && before.status !== "closed") {
        return { error: bad(400, "Choose why the case is closed") };
      }
    } else if (askedCode) {
      return { error: bad(400, "Only a resolved or closed case has a resolution code") };
    }
    if (code !== (before.resolution_code ?? null)) fields.resolution_code = code;

    if (status !== before.status) {
      fields.status = status;
      if (before.status === "waiting") {
        fields.waiting_on = null;
        fields.waiting_since = null;
      }
      if (status === "resolved") {
        fields.resolved_at = nowText;
        fields.resolved_by_user_id = userId;
        fields.closed_at = null;
      } else if (status === "closed") {
        fields.resolved_at = before.resolved_at || nowText;
        fields.resolved_by_user_id = before.resolved_by_user_id ?? userId;
        fields.closed_at = nowText;
      } else {
        // Active again: Take, On hold or Reopen.
        Object.assign(fields, { resolved_at: null, closed_at: null, resolution_code: null, resolved_by_user_id: null });
        if (RESOLVED_STATUSES.includes(before.status)) fields.reopened_count = Number(before.reopened_count || 0) + 1;
      }
      // The admin who takes, holds or resolves an unassigned case becomes responsible for it.
      if (!before.responsible_user_id && status !== "closed") fields.responsible_user_id = userId;
    }
    if ((resolution ?? null) !== (before.resolution ?? null)) fields.resolution = resolution;
    Object.keys(fields).forEach((key) => {
      if ((fields[key] ?? null) === (before[key] ?? null)) delete fields[key];
    });
    const comment = note.value
      ? { visibility: "internal", body: note.value, authorRole: "agent", authorUserId: userId, authorPlayerId: actorPlayerId(req.user) || null }
      : null;
    return { fields, comment };
  }

  const sendError = (res, error) => res.status(error.status).json({ ok: false, ...(error.code ? { code: error.code } : {}), message: error.message });

  // An admin's change: PATCH, and POST /close as PATCH { status: "closed" }.
  async function applyAgentChange(req, res, body) {
    const before = await loadManagedCase(req, res);
    if (!before) return undefined;
    if (isStale(req, before)) return res.status(409).json({ ok: false, code: "case_changed", message: changedMessage });
    const change = await agentChange(req, before, body);
    if (change.error) return sendError(res, change.error);
    if (!Object.keys(change.fields).length && !change.comment) return sendView(req, res, before, "agent");
    if (!(await updateCaseWithComment(before, change.fields, change.comment))) {
      return res.status(409).json({ ok: false, code: "case_changed", message: changedMessage });
    }
    const after = await loadTournamentCase(db, before.id);
    logChange(req, before, after, "update");
    return sendView(req, res, after, "agent");
  }

  app.patch("/tournament-cases/:caseId", requireAuthenticated, requireTrustedJsonRequest, async (req, res) => {
    try {
      return await applyAgentChange(req, res, req.body || {});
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

      const nowText = nowSqlText();
      const userId = actorUserId(req.user);
      const withdrawn = await updateCaseWithComment(before, {
        status: "closed",
        resolution_code: "withdrawn",
        resolved_at: nowText,
        closed_at: nowText,
        resolved_by_user_id: userId,
        submitted_by_user_id: before.submitted_by_user_id ?? userId,
        waiting_on: null,
        waiting_since: null,
      }, {
        body: reason.value ? `Withdrawn by reporter.\n\nReason: ${reason.value}` : "Withdrawn by reporter.",
        authorRole: "system",
      });
      if (!withdrawn) return res.status(409).json({ ok: false, code: "case_changed", message: changedMessage });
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

      const reopened = await updateCaseWithComment(before, {
        status: "in_progress",
        resolved_at: null,
        closed_at: null,
        resolution_code: null,
        resolved_by_user_id: null,
        reopened_count: Number(before.reopened_count || 0) + 1,
      }, {
        body: explanation.value,
        authorRole: "reporter",
        authorUserId: actorUserId(req.user),
        authorPlayerId: actorPlayerId(req.user) || null,
      });
      if (!reopened) return res.status(409).json({ ok: false, code: "case_changed", message: changedMessage });
      const after = await loadTournamentCase(db, before.id);
      logChange(req, before, after, "update", "tournament_case.reopened");
      return sendView(req, res, after, role);
    } catch (error) {
      logger.error?.("Failed to reopen tournament case", error);
      return res.status(500).json({ ok: false, message: "Failed to reopen the case" });
    }
  });

  // Mark as solved: the reporter accepts the latest public answer of an admin as the resolution, and the
  // case is closed: the reporter has confirmed it, so there is nothing left to confirm or reopen.
  app.post("/tournament-cases/:caseId/solve", requireAuthenticated, requireTrustedJsonRequest, async (req, res) => {
    try {
      const viewed = await loadReporterCase(req, res);
      if (!viewed) return undefined;
      const { row: before, role } = viewed;
      if (NO_MARK_SOLVED_TYPES.includes(before.case_type)) {
        return res.status(403).json({ ok: false, message: "An admin decides on a complaint" });
      }
      if (!["in_progress", "waiting"].includes(before.status)) {
        return res.status(403).json({ ok: false, message: "Only a case in progress can be marked as solved" });
      }
      const reply = await lastAgentPublicReply(db, before.id);
      if (!reply) return res.status(403).json({ ok: false, message: "The admins have not answered yet" });
      const nowText = nowSqlText();
      const userId = actorUserId(req.user);
      const solved = await updateCaseWithComment(before, {
        status: "closed",
        resolution: reply.body,
        resolution_code: "answered",
        resolved_at: nowText,
        resolved_by_user_id: userId,
        submitted_by_user_id: before.submitted_by_user_id ?? userId,
        closed_at: nowText,
        waiting_on: null,
        waiting_since: null,
      }, { body: "Marked as solved by the reporter.", authorRole: "system" });
      if (!solved) return res.status(409).json({ ok: false, code: "case_changed", message: changedMessage });
      const after = await loadTournamentCase(db, before.id);
      logChange(req, before, after, "update", "tournament_case.solved");
      return sendView(req, res, after, role);
    } catch (error) {
      logger.error?.("Failed to mark tournament case as solved", error);
      return res.status(500).json({ ok: false, message: "Failed to mark the case as solved" });
    }
  });

  // Issue solved: the reporter accepts the resolution of a resolved case; the case is closed with the same
  // resolution, code and resolved_by, and leaves the open lists of the Dashboard.
  app.post("/tournament-cases/:caseId/accept", requireAuthenticated, requireTrustedJsonRequest, async (req, res) => {
    try {
      const viewed = await loadReporterCase(req, res);
      if (!viewed) return undefined;
      const { row: before, role } = viewed;
      if (before.status !== "resolved") {
        return res.status(409).json({ ok: false, message: "Only a resolved case can be marked as solved" });
      }
      const accepted = await updateCaseWithComment(before, {
        status: "closed",
        closed_at: nowSqlText(),
      }, { body: "The reporter confirmed that the issue is solved.", authorRole: "system" });
      if (!accepted) return res.status(409).json({ ok: false, code: "case_changed", message: changedMessage });
      const after = await loadTournamentCase(db, before.id);
      logChange(req, before, after, "update", "tournament_case.accepted");
      return sendView(req, res, after, role);
    } catch (error) {
      logger.error?.("Failed to accept the resolution of a tournament case", error);
      return res.status(500).json({ ok: false, message: "Failed to close the case" });
    }
  });

  // POST /close { resolution_code, resolution?, expected_updated_at? } = PATCH { status: "closed", … }.
  app.post("/tournament-cases/:caseId/close", requireAuthenticated, requireTrustedJsonRequest, async (req, res) => {
    try {
      return await applyAgentChange(req, res, { ...(req.body || {}), status: "closed" });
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
