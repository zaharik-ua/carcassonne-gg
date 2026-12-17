// Public read-only data API: players, tournaments, matches, duels and games for API-key holders.
//
// Load protection, in order of the request path:
//   1. API key (hashed in api_keys; looked up through a short in-memory cache),
//   2. per-key rate limit (requests per minute, set per key in the admin page),
//   3. a short response cache for identical queries (not for pages with raw replay events),
//   4. a cap on concurrent SQLite queries, so API traffic cannot crowd out the site.
// Full exports are prebuilt gzip NDJSON snapshots on disk, so bulk consumers never page
// through the live tables.
import { createHash, randomBytes, randomUUID } from "node:crypto";
import fs from "node:fs";
import fsp from "node:fs/promises";
import path from "node:path";
import { pipeline } from "node:stream/promises";
import zlib from "node:zlib";

export const PUBLIC_API_PREFIX = "/public/api/v1";
export const API_KEY_PREFIX = "cgg_";
export const DEFAULT_RATE_LIMIT_PER_MINUTE = 60;
export const MAX_RATE_LIMIT_PER_MINUTE = 600;
export const DEFAULT_PAGE_SIZE = 100;
export const MAX_PAGE_SIZE = 500;
export const MAX_EVENTS_PAGE_SIZE = 50;
export const PUBLIC_DATASETS = Object.freeze(["players", "tournaments", "matches", "duels", "games"]);

const KEY_CACHE_TTL_MS = 60 * 1000;
const RESPONSE_CACHE_TTL_MS = 30 * 1000;
const RESPONSE_CACHE_MAX_ENTRIES = 200;
const USAGE_FLUSH_INTERVAL_MS = 60 * 1000;
const RATE_WINDOW_MS = 60 * 1000;
const SNAPSHOT_WINDOW_MS = 60 * 60 * 1000;
const MAX_QUEUED_QUERIES = 50;
const SNAPSHOT_BATCH_SIZE = 1000;
const SNAPSHOT_EVENTS_BATCH_SIZE = 200;
const SNAPSHOT_BATCH_PAUSE_MS = 20;
const SNAPSHOT_STARTUP_DELAY_MS = 2 * 60 * 1000;
const MAX_KEY_NAME_LENGTH = 100;
const MAX_KEY_CONTACT_LENGTH = 200;
const BLIND_LINEUP_TYPES_SQL = "('blind', 'secret', 'closed')";

// Snapshot files: dataset -> file name. games-with-events holds only games with a ready replay.
const SNAPSHOT_FILES = Object.freeze({
  players: "players.ndjson.gz",
  tournaments: "tournaments.ndjson.gz",
  matches: "matches.ndjson.gz",
  duels: "duels.ndjson.gz",
  games: "games.ndjson.gz",
  "games-with-events": "games-with-events.ndjson.gz",
});
const MANIFEST_FILE = "manifest.json";

const text = (value) => String(value ?? "").trim();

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

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

function positiveInt(value, fallback) {
  const parsed = Number.parseInt(String(value ?? "").trim(), 10);
  return Number.isInteger(parsed) && parsed > 0 ? parsed : fallback;
}

function nonNegativeNumber(value, fallback) {
  const raw = String(value ?? "").trim();
  if (!raw) return fallback;
  const parsed = Number(raw);
  return Number.isFinite(parsed) && parsed >= 0 ? parsed : fallback;
}

// ---------------------------------------------------------------------------
// Schema and keys

export async function ensurePublicApiSchema(db) {
  await dbExec(db, `
    CREATE TABLE IF NOT EXISTS api_keys (
      id TEXT PRIMARY KEY,
      name TEXT NOT NULL,
      contact TEXT,
      key_prefix TEXT NOT NULL,
      key_hash TEXT NOT NULL UNIQUE,
      rate_limit_per_minute INTEGER NOT NULL DEFAULT ${DEFAULT_RATE_LIMIT_PER_MINUTE},
      request_count INTEGER NOT NULL DEFAULT 0,
      last_used_at TEXT,
      created_by TEXT,
      created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
      revoked_at TEXT,
      revoked_by TEXT
    );
  `);
}

export function hashApiKey(rawKey) {
  return createHash("sha256").update(String(rawKey || ""), "utf8").digest("hex");
}

export function generateApiKey() {
  return `${API_KEY_PREFIX}${randomBytes(24).toString("base64url")}`;
}

export function readApiKeyFromRequest(req) {
  const authorization = text(req.get?.("authorization"));
  const bearer = /^Bearer\s+(.+)$/i.exec(authorization);
  if (bearer) return text(bearer[1]);
  return text(req.get?.("x-api-key"));
}

export function normalizeApiKeyInput(body) {
  const input = body && typeof body === "object" ? body : {};
  const name = text(input.name);
  if (!name) return { error: "name is required" };
  if (name.length > MAX_KEY_NAME_LENGTH) {
    return { error: `name must be at most ${MAX_KEY_NAME_LENGTH} characters` };
  }
  const contact = text(input.contact) || null;
  if (contact && contact.length > MAX_KEY_CONTACT_LENGTH) {
    return { error: `contact must be at most ${MAX_KEY_CONTACT_LENGTH} characters` };
  }
  const rawLimit = input.rate_limit_per_minute;
  let rateLimit = DEFAULT_RATE_LIMIT_PER_MINUTE;
  if (rawLimit !== undefined && rawLimit !== null && text(rawLimit) !== "") {
    rateLimit = Number(rawLimit);
    if (!Number.isInteger(rateLimit) || rateLimit < 1 || rateLimit > MAX_RATE_LIMIT_PER_MINUTE) {
      return { error: `rate_limit_per_minute must be an integer from 1 to ${MAX_RATE_LIMIT_PER_MINUTE}` };
    }
  }
  return { value: { name, contact, rate_limit_per_minute: rateLimit } };
}

// ---------------------------------------------------------------------------
// Small in-memory helpers

// Fixed-window counter per key. Single process, so memory is the source of truth.
export function createRateLimiter({ now = () => Date.now() } = {}) {
  const windows = new Map();
  return {
    hit(key, limit, windowMs) {
      const at = now();
      let entry = windows.get(key);
      if (!entry || at - entry.start >= windowMs) {
        entry = { start: at, count: 0 };
        windows.set(key, entry);
      }
      entry.count += 1;
      if (windows.size > 10000) {
        for (const [entryKey, value] of windows) {
          if (at - value.start >= windowMs) windows.delete(entryKey);
        }
      }
      const resetMs = Math.max(0, entry.start + windowMs - at);
      return {
        allowed: entry.count <= limit,
        limit,
        remaining: Math.max(0, limit - entry.count),
        resetSeconds: Math.ceil(resetMs / 1000),
      };
    },
  };
}

// Caps how many API queries hit SQLite at once; the rest wait in a short queue.
export function createQueryGate(maxConcurrent, maxQueued = MAX_QUEUED_QUERIES) {
  let active = 0;
  const waiting = [];
  const release = () => {
    active -= 1;
    const next = waiting.shift();
    if (next) {
      active += 1;
      next();
    }
  };
  return {
    async run(task) {
      if (active >= maxConcurrent) {
        if (waiting.length >= maxQueued) {
          const error = new Error("The API is busy, retry shortly");
          error.status = 503;
          throw error;
        }
        await new Promise((resolve) => waiting.push(resolve));
      } else {
        active += 1;
      }
      try {
        return await task();
      } finally {
        release();
      }
    },
  };
}

function createResponseCache({ now = () => Date.now(), ttlMs = RESPONSE_CACHE_TTL_MS } = {}) {
  const entries = new Map();
  return {
    get(key) {
      const entry = entries.get(key);
      if (!entry) return null;
      if (now() - entry.at > ttlMs) {
        entries.delete(key);
        return null;
      }
      return entry.value;
    },
    set(key, value) {
      entries.delete(key);
      entries.set(key, { at: now(), value });
      while (entries.size > RESPONSE_CACHE_MAX_ENTRIES) {
        entries.delete(entries.keys().next().value);
      }
    },
    clear() {
      entries.clear();
    },
  };
}

// ---------------------------------------------------------------------------
// Queries

async function loadColumns(db) {
  const tables = ["tournaments", "matches", "duels", "games", "game_replays", "teams", "profiles"];
  const result = {};
  for (const table of tables) {
    const rows = await dbAll(db, `PRAGMA table_info(${table})`);
    result[table] = new Set(rows.map((row) => text(row?.name)).filter(Boolean));
  }
  return result;
}

function createSqlHelper(columns) {
  const has = (table, column) => !!columns[table]?.has(column);
  return {
    hasTable: (table) => (columns[table]?.size || 0) > 0,
    has,
    // A column expression, or a fallback when this database does not have the column.
    col(alias, table, column, fallback = "NULL") {
      return has(table, column) ? `${alias}."${column}"` : fallback;
    },
    flagOff(alias, table, column) {
      return has(table, column) ? `COALESCE(${alias}."${column}", 0) = 0` : "1 = 1";
    },
  };
}

function selectList(items) {
  return items.map(([expression, name]) => `${expression} AS ${name}`).join(",\n        ");
}

// Matches visible to the public: not deleted, not test, not in a test tournament.
function visibleMatchSql(h, alias = "m", tournamentAlias = "t") {
  return [
    `${alias}.deleted_at IS NULL`,
    h.flagOff(alias, "matches", "is_test"),
    h.flagOff(tournamentAlias, "tournaments", "is_test"),
  ].join(" AND ");
}

// Duels visible to the public. A duel of a Blind-lineup match stays hidden until the
// lineups are published, so the API cannot leak a secret lineup.
function visibleDuelSql(h) {
  const blindUnpublished = h.has("matches", "lineup_type") && h.has("matches", "lineups_published_at")
    ? `(lower(trim(COALESCE(m.lineup_type, ''))) IN ${BLIND_LINEUP_TYPES_SQL} AND m.lineups_published_at IS NULL)`
    : "0";
  return [
    "d.deleted_at IS NULL",
    h.flagOff("d", "duels", "is_test"),
    h.flagOff("t", "tournaments", "is_test"),
    `(
      trim(COALESCE(d.match_id, '')) = ''
      OR (
        m.id IS NOT NULL
        AND m.deleted_at IS NULL
        AND ${h.flagOff("m", "matches", "is_test")}
        AND NOT ${blindUnpublished}
      )
    )`,
  ].join("\n        AND ");
}

const DUEL_JOINS = `
      LEFT JOIN matches m
        ON m.id = trim(d.match_id)
      LEFT JOIN tournaments t
        ON t.id = COALESCE(NULLIF(trim(d.tournament_id), ''), m.tournament_id)`;

function duelTournamentIdSql() {
  return "COALESCE(NULLIF(trim(d.tournament_id), ''), m.tournament_id)";
}

function encodeCursor(id) {
  return Buffer.from(String(id), "utf8").toString("base64url");
}

function decodeCursor(cursor) {
  const raw = text(cursor);
  if (!raw) return null;
  if (!/^[A-Za-z0-9_-]+$/.test(raw)) throw requestError(400, "cursor is invalid");
  const decoded = Buffer.from(raw, "base64url").toString("utf8");
  if (!decoded) throw requestError(400, "cursor is invalid");
  return decoded;
}

function requestError(status, message) {
  const error = new Error(message);
  error.status = status;
  return error;
}

function normalizeUpdatedSince(value) {
  const raw = text(value);
  if (!raw) return null;
  const ms = Date.parse(raw);
  if (!Number.isFinite(ms)) throw requestError(400, "updated_since must be an ISO date or date-time");
  return new Date(ms).toISOString().replace("T", " ").slice(0, 19);
}

// Query parameters shared by the live endpoints and the snapshot builder.
export function normalizeListQuery(dataset, query = {}) {
  const includeEvents = dataset === "games"
    && text(query.include).split(",").map((part) => part.trim().toLowerCase()).includes("events");
  const maxLimit = includeEvents ? MAX_EVENTS_PAGE_SIZE : MAX_PAGE_SIZE;
  const rawLimit = text(query.limit);
  let limit = includeEvents ? Math.min(DEFAULT_PAGE_SIZE, MAX_EVENTS_PAGE_SIZE) : DEFAULT_PAGE_SIZE;
  if (rawLimit) {
    const parsed = Number(rawLimit);
    if (!Number.isInteger(parsed) || parsed < 1 || parsed > maxLimit) {
      throw requestError(400, `limit must be an integer from 1 to ${maxLimit}`);
    }
    limit = parsed;
  }
  return {
    limit,
    includeEvents,
    cursor: decodeCursor(query.cursor),
    filters: {
      tournament_id: text(query.tournament_id) || null,
      match_id: text(query.match_id) || null,
      duel_id: text(query.duel_id) || null,
      player_id: text(query.player_id) || null,
      association: text(query.association) || null,
      stage: text(query.stage) || null,
      status: text(query.status) || null,
      source_type: text(query.source_type) || null,
      updated_since: normalizeUpdatedSince(query.updated_since),
      only_with_replay: false,
    },
  };
}

// Player profiles with ratings. Contacts, email and admin fields stay out: list columns
// explicitly and never select p.*.
function buildPlayersQuery(h, { filters, cursor, limit }) {
  const statusSql = `COALESCE(NULLIF(trim(${h.col("p", "profiles", "status")}), ''), 'Active')`;
  const where = ["trim(COALESCE(p.id, '')) <> ''"];
  const params = [];
  if (h.has("profiles", "deleted_at")) where.push("p.deleted_at IS NULL");
  if (filters.player_id) {
    where.push("p.id = ?");
    params.push(filters.player_id);
  }
  if (filters.association && h.has("profiles", "association")) {
    where.push("upper(trim(COALESCE(p.association, ''))) = upper(?)");
    params.push(filters.association);
  }
  if (filters.status) {
    where.push(`lower(${statusSql}) = lower(?)`);
    params.push(filters.status);
  }
  if (cursor !== null) {
    where.push("p.id > ?");
    params.push(cursor);
  }
  params.push(limit + 1);
  const columns = [
    ["p.id", "id"],
    [h.col("p", "profiles", "bga_nickname"), "bga_nickname"],
    [h.col("p", "profiles", "name"), "name"],
    [h.col("p", "profiles", "association"), "association"],
    [statusSql, "status"],
    ...["gg_elo", "gg_rating_position", "gg_elo_period_delta", "gg_elo_updated_at", "bga_elo", "bga_elo_updated_at"]
      .map((column) => [h.col("p", "profiles", column), column]),
  ];
  return {
    sql: `
      SELECT
        ${selectList(columns)}
      FROM profiles p
      WHERE ${where.join("\n        AND ")}
      ORDER BY p.id
      LIMIT ?
    `,
    params,
  };
}

function buildTournamentsQuery(h, { filters, cursor, limit }) {
  const where = [h.flagOff("t", "tournaments", "is_test")];
  const params = [];
  if (filters.tournament_id) {
    where.push("upper(t.id) = upper(?)");
    params.push(filters.tournament_id);
  }
  if (filters.updated_since && h.has("tournaments", "updated_at")) {
    where.push("datetime(t.updated_at) >= ?");
    params.push(filters.updated_since);
  }
  if (cursor !== null) {
    where.push("t.id > ?");
    params.push(cursor);
  }
  params.push(limit + 1);
  const columns = [
    ["t.id", "id"],
    ...["name", "short_title", "type", "category", "format_key", "tournament_format", "link", "created_at", "updated_at"]
      .map((column) => [h.col("t", "tournaments", column), column]),
  ];
  return {
    sql: `
      SELECT
        ${selectList(columns)}
      FROM tournaments t
      WHERE ${where.join("\n        AND ")}
      ORDER BY t.id
      LIMIT ?
    `,
    params,
  };
}

function buildMatchesQuery(h, { filters, cursor, limit }) {
  const where = [visibleMatchSql(h)];
  const params = [];
  if (filters.tournament_id) {
    where.push("upper(trim(m.tournament_id)) = upper(?)");
    params.push(filters.tournament_id);
  }
  if (filters.match_id) {
    where.push("m.id = ?");
    params.push(filters.match_id);
  }
  if (filters.stage && h.has("matches", "stage")) {
    where.push("lower(trim(COALESCE(m.stage, ''))) = lower(?)");
    params.push(filters.stage);
  }
  if (filters.status) {
    where.push("lower(trim(COALESCE(m.status, ''))) = lower(?)");
    params.push(filters.status);
  }
  if (filters.updated_since) {
    where.push("datetime(m.updated_at) >= ?");
    params.push(filters.updated_since);
  }
  if (cursor !== null) {
    where.push("m.id > ?");
    params.push(cursor);
  }
  params.push(limit + 1);

  const teamsJoin = h.hasTable("teams")
    ? `
      LEFT JOIN teams team1
        ON upper(team1.id) = upper(trim(m.team_1))
      LEFT JOIN teams team2
        ON upper(team2.id) = upper(trim(m.team_2))`
    : "";
  const columns = [
    ["m.id", "id"],
    ["m.tournament_id", "tournament_id"],
    [h.col("t", "tournaments", "name"), "tournament_name"],
    [h.col("m", "matches", "stage"), "stage"],
    [h.col("m", "matches", "group"), "group_name"],
    [h.col("m", "matches", "round_name"), "round_name"],
    [h.col("m", "matches", "round_order"), "round_order"],
    [h.col("m", "matches", "round_short_name"), "round_short_name"],
    [h.col("m", "matches", "match_short_name"), "match_short_name"],
    [h.col("m", "matches", "time_utc"), "time_utc"],
    [h.col("m", "matches", "status"), "status"],
    [h.col("m", "matches", "lineup_type"), "lineup_type"],
    [h.col("m", "matches", "number_of_duels"), "number_of_duels"],
    ["m.team_1", "team_1_id"],
    [h.hasTable("teams") ? "team1.name" : "NULL", "team_1_name"],
    ["m.team_2", "team_2_id"],
    [h.hasTable("teams") ? "team2.name" : "NULL", "team_2_name"],
    [h.col("m", "matches", "dw1"), "dw1"],
    [h.col("m", "matches", "dw2"), "dw2"],
    [h.col("m", "matches", "gw1"), "gw1"],
    [h.col("m", "matches", "gw2"), "gw2"],
    [h.col("m", "matches", "rating"), "rating"],
    [h.col("m", "matches", "gg_rating"), "gg_rating"],
    [h.col("m", "matches", "main_event"), "main_event"],
    [h.col("m", "matches", "third_place_match"), "third_place_match"],
    [h.col("m", "matches", "created_at"), "created_at"],
    [h.col("m", "matches", "updated_at"), "updated_at"],
  ];
  return {
    sql: `
      SELECT
        ${selectList(columns)}
      FROM matches m
      LEFT JOIN tournaments t
        ON t.id = m.tournament_id${teamsJoin}
      WHERE ${where.join("\n        AND ")}
      ORDER BY m.id
      LIMIT ?
    `,
    params,
  };
}

// Filters shared by duels and games; both read the duel through alias d.
function pushDuelFilters(h, filters, where, params) {
  if (filters.tournament_id) {
    where.push(`upper(trim(${duelTournamentIdSql()})) = upper(?)`);
    params.push(filters.tournament_id);
  }
  if (filters.match_id) {
    where.push("trim(d.match_id) = ?");
    params.push(filters.match_id);
  }
  if (filters.duel_id) {
    where.push("d.id = ?");
    params.push(filters.duel_id);
  }
  if (filters.player_id) {
    where.push("(trim(d.player_1_id) = ? OR trim(d.player_2_id) = ?)");
    params.push(filters.player_id, filters.player_id);
  }
  if (filters.stage && h.has("duels", "stage")) {
    where.push("lower(trim(COALESCE(d.stage, ''))) = lower(?)");
    params.push(filters.stage);
  }
  if (filters.source_type && h.has("duels", "source_type")) {
    where.push("lower(trim(COALESCE(d.source_type, ''))) = lower(?)");
    params.push(filters.source_type);
  }
}

function playerColumns(h, slot) {
  const alias = `p${slot}`;
  return [
    [`trim(d.player_${slot}_id)`, `player_${slot}_id`],
    [h.hasTable("profiles") ? h.col(alias, "profiles", "name") : "NULL", `player_${slot}_name`],
    [h.hasTable("profiles") ? h.col(alias, "profiles", "bga_nickname") : "NULL", `player_${slot}_bga_nickname`],
  ];
}

function profileJoins(h) {
  if (!h.hasTable("profiles")) return "";
  return `
      LEFT JOIN profiles p1
        ON p1.id = trim(d.player_1_id)
      LEFT JOIN profiles p2
        ON p2.id = trim(d.player_2_id)`;
}

function buildDuelsQuery(h, { filters, cursor, limit }) {
  const where = [visibleDuelSql(h)];
  const params = [];
  pushDuelFilters(h, filters, where, params);
  if (filters.status) {
    where.push("lower(trim(COALESCE(d.status, ''))) = lower(?)");
    params.push(filters.status);
  }
  if (filters.updated_since) {
    where.push("datetime(d.updated_at) >= ?");
    params.push(filters.updated_since);
  }
  if (cursor !== null) {
    where.push("d.id > ?");
    params.push(cursor);
  }
  params.push(limit + 1);
  const duelColumn = (column, name = column) => [h.col("d", "duels", column), name];
  const columns = [
    ["d.id", "id"],
    [duelTournamentIdSql(), "tournament_id"],
    [h.col("t", "tournaments", "name"), "tournament_name"],
    ["NULLIF(trim(d.match_id), '')", "match_id"],
    duelColumn("duel_number"),
    duelColumn("duel_format"),
    duelColumn("source_type"),
    duelColumn("challenge_period_id"),
    duelColumn("stage"),
    duelColumn("group_name"),
    duelColumn("round_name"),
    duelColumn("round_order"),
    duelColumn("bracket_no"),
    duelColumn("bracket_side"),
    duelColumn("bracket_label"),
    duelColumn("time_utc"),
    duelColumn("status"),
    duelColumn("result_type"),
    duelColumn("forfeit_player_id"),
    ...playerColumns(h, 1),
    ...playerColumns(h, 2),
    duelColumn("dw1"),
    duelColumn("dw2"),
    duelColumn("rating"),
    duelColumn("gg_rating"),
    duelColumn("player1_elo_before", "player_1_elo_before"),
    duelColumn("player1_elo_after", "player_1_elo_after"),
    duelColumn("player2_elo_before", "player_2_elo_before"),
    duelColumn("player2_elo_after", "player_2_elo_after"),
    duelColumn("cancelled_at"),
    duelColumn("created_at"),
    duelColumn("updated_at"),
  ];
  return {
    sql: `
      SELECT
        ${selectList(columns)}
      FROM duels d${DUEL_JOINS}${profileJoins(h)}
      WHERE ${where.join("\n        AND ")}
      ORDER BY d.id
      LIMIT ?
    `,
    params,
  };
}

// The first tile placed in the replay belongs to the starting player.
const STARTING_PLAYER_SQL = `
        CASE WHEN json_valid(gr.events_json) THEN (
          SELECT CAST(json_extract(ev.value, '$.player_id') AS TEXT)
          FROM json_each(gr.events_json) ev
          WHERE json_extract(ev.value, '$.type') = 'playTile'
          ORDER BY CAST(ev.key AS INTEGER)
          LIMIT 1
        ) END`;

function buildGamesQuery(h, { filters, cursor, limit, includeEvents }) {
  const hasReplays = h.hasTable("game_replays");
  const where = ["g.deleted_at IS NULL", visibleDuelSql(h)];
  const params = [];
  pushDuelFilters(h, filters, where, params);
  if (filters.status) {
    where.push("lower(trim(COALESCE(g.status, ''))) = lower(?)");
    params.push(filters.status);
  }
  if (filters.updated_since && hasReplays) {
    // games has no updated_at; a replay refresh is the change worth syncing.
    where.push("datetime(gr.updated_at) >= ?");
    params.push(filters.updated_since);
  }
  if (filters.only_with_replay) {
    where.push(hasReplays ? "gr.game_id IS NOT NULL" : "0");
  }
  if (cursor !== null) {
    where.push("g.id > ?");
    params.push(cursor);
  }
  params.push(limit + 1);
  const replay = (column, name) => [hasReplays ? h.col("gr", "game_replays", column) : "NULL", name];
  const columns = [
    ["g.id", "id"],
    ["g.duel_id", "duel_id"],
    ["NULLIF(trim(d.match_id), '')", "match_id"],
    [duelTournamentIdSql(), "tournament_id"],
    [h.col("d", "duels", "stage"), "stage"],
    [h.col("g", "games", "game_number"), "game_number"],
    [h.col("g", "games", "bga_table_id"), "bga_table_id"],
    [h.col("g", "games", "status"), "status"],
    ...playerColumns(h, 1),
    ...playerColumns(h, 2),
    ...["player_1_score", "player_2_score", "player_1_rank", "player_2_rank", "player_1_clock", "player_2_clock"]
      .map((column) => [h.col("g", "games", column), column]),
    [hasReplays ? "CASE WHEN gr.game_id IS NULL THEN 0 ELSE 1 END" : "0", "replay_available"],
    [hasReplays && h.has("game_replays", "events_json") ? STARTING_PLAYER_SQL : "NULL", "starting_player_id"],
    replay("carcassonne_lab_url", "carcassonne_lab_url"),
    replay("board_stats_json", "board_stats_json"),
    replay("meeple_stats_json", "meeple_stats_json"),
    replay("scoring_json", "scoring_json"),
    replay("player_time_json", "player_time_json"),
    replay("fetched_at", "replay_fetched_at"),
    replay("updated_at", "replay_updated_at"),
  ];
  if (includeEvents) {
    columns.push(replay("players_json", "players_json"), replay("events_json", "events_json"));
  }
  const replayJoin = hasReplays
    ? `
      LEFT JOIN game_replays gr
        ON gr.game_id = g.id
       AND gr.status = 'ready'`
    : "";
  return {
    sql: `
      SELECT
        ${selectList(columns)}
      FROM games g
      JOIN duels d
        ON d.id = g.duel_id${DUEL_JOINS}${profileJoins(h)}${replayJoin}
      WHERE ${where.join("\n        AND ")}
      ORDER BY g.id
      LIMIT ?
    `,
    params,
  };
}

const QUERY_BUILDERS = {
  players: buildPlayersQuery,
  tournaments: buildTournamentsQuery,
  matches: buildMatchesQuery,
  duels: buildDuelsQuery,
  games: buildGamesQuery,
};

function parseJsonColumn(value) {
  if (value === null || value === undefined || value === "") return null;
  try {
    return JSON.parse(value);
  } catch {
    return null;
  }
}

const JSON_COLUMNS = {
  board_stats_json: "board_stats",
  meeple_stats_json: "meeple_stats",
  scoring_json: "scoring",
  player_time_json: "player_time",
  players_json: "players",
  events_json: "events",
};

const BOOLEAN_COLUMNS = new Set(["replay_available", "main_event", "third_place_match"]);

function mapRow(dataset, row) {
  const out = {};
  for (const [key, value] of Object.entries(row)) {
    if (JSON_COLUMNS[key]) {
      out[JSON_COLUMNS[key]] = parseJsonColumn(value);
    } else if (BOOLEAN_COLUMNS.has(key)) {
      out[key] = value === null || value === undefined ? null : Number(value) === 1;
    } else {
      out[key] = value;
    }
  }
  if (dataset === "games") {
    const starter = text(out.starting_player_id);
    out.starting_player_id = starter || null;
    out.starting_player_slot = !starter
      ? null
      : starter === text(out.player_1_id) ? 1 : starter === text(out.player_2_id) ? 2 : null;
  }
  return out;
}

// ---------------------------------------------------------------------------
// Data access object used by routes and snapshots

export function createPublicDataStore(db) {
  let columnsPromise = null;
  const helper = async () => {
    if (!columnsPromise) {
      columnsPromise = loadColumns(db).catch((error) => {
        columnsPromise = null;
        throw error;
      });
    }
    return createSqlHelper(await columnsPromise);
  };
  return {
    async listPage(dataset, options) {
      const build = QUERY_BUILDERS[dataset];
      if (!build) throw requestError(404, "Unknown dataset");
      const h = await helper();
      const { sql, params } = build(h, options);
      const rows = await dbAll(db, sql, params);
      const hasMore = rows.length > options.limit;
      const pageRows = hasMore ? rows.slice(0, options.limit) : rows;
      const lastId = pageRows.length ? pageRows[pageRows.length - 1].id : null;
      return {
        data: pageRows.map((row) => mapRow(dataset, row)),
        has_more: hasMore,
        last_id: lastId,
        next_cursor: hasMore && lastId !== null ? encodeCursor(lastId) : null,
      };
    },
    resetColumns() {
      columnsPromise = null;
    },
  };
}

// ---------------------------------------------------------------------------
// Snapshots

async function readManifest(dir) {
  try {
    const raw = await fsp.readFile(path.join(dir, MANIFEST_FILE), "utf8");
    const parsed = JSON.parse(raw);
    return parsed && typeof parsed === "object" ? parsed : null;
  } catch {
    return null;
  }
}

async function writeFileAtomic(filePath, content) {
  const tmp = `${filePath}.tmp-${process.pid}-${randomUUID()}`;
  await fsp.writeFile(tmp, content);
  await fsp.rename(tmp, filePath);
}

async function writeDatasetSnapshot({ store, gate, dir, name, dataset, baseOptions, batchPauseMs }) {
  const fileName = SNAPSHOT_FILES[name];
  const finalPath = path.join(dir, fileName);
  const tmpPath = `${finalPath}.tmp-${process.pid}-${randomUUID()}`;
  const gzip = zlib.createGzip({ level: 6 });
  const done = pipeline(gzip, fs.createWriteStream(tmpPath));
  // A write failure (disk full) must not surface as an unhandled rejection mid-loop.
  let writeError = null;
  done.catch((error) => {
    writeError = error;
  });
  const waitForDrain = () => new Promise((resolve, reject) => {
    gzip.once("drain", resolve);
    done.catch(reject);
  });
  let rows = 0;
  try {
    let cursor = null;
    for (;;) {
      const page = await gate.run(() => store.listPage(dataset, { ...baseOptions, cursor }));
      for (const row of page.data) {
        if (writeError) throw writeError;
        if (!gzip.write(`${JSON.stringify(row)}\n`)) await waitForDrain();
      }
      rows += page.data.length;
      if (!page.has_more) break;
      cursor = page.last_id;
      if (batchPauseMs > 0) await sleep(batchPauseMs);
    }
    gzip.end();
    await done;
    await fsp.rename(tmpPath, finalPath);
  } catch (error) {
    gzip.destroy();
    await done.catch(() => {});
    await fsp.rm(tmpPath, { force: true }).catch(() => {});
    throw error;
  }
  const stat = await fsp.stat(finalPath);
  return { file: fileName, rows, bytes: stat.size };
}

function emptyFilters() {
  return normalizeListQuery("tournaments", {}).filters;
}

// ---------------------------------------------------------------------------
// Routes

export function registerPublicDataApiRoutes(app, {
  db,
  requireAdmin,
  requireTrustedJsonRequest = (_req, _res, next) => next(),
  getAuditActor = () => ({}),
  logAuditEvent = null,
  snapshotDir,
  env = process.env,
  now = () => Date.now(),
  logger = console,
} = {}) {
  if (!db) throw new Error("db is required");
  if (typeof requireAdmin !== "function") throw new Error("requireAdmin is required");

  const store = createPublicDataStore(db);
  const gate = createQueryGate(positiveInt(env.PUBLIC_API_MAX_CONCURRENT_QUERIES, 4));
  const limiter = createRateLimiter({ now });
  const responseCache = createResponseCache({ now });
  const keyCache = new Map();
  const pendingUsage = new Map();
  const snapshotDownloadsPerHour = positiveInt(env.PUBLIC_API_SNAPSHOT_DOWNLOADS_PER_HOUR, 30);
  const snapshotIntervalMinutes = nonNegativeNumber(env.PUBLIC_API_SNAPSHOT_INTERVAL_MINUTES, 60);
  const eventsIntervalHours = nonNegativeNumber(env.PUBLIC_API_EVENTS_SNAPSHOT_INTERVAL_HOURS, 24);
  const snapshotBatchPauseMs = nonNegativeNumber(env.PUBLIC_API_SNAPSHOT_BATCH_PAUSE_MS, SNAPSHOT_BATCH_PAUSE_MS);
  let manifest = null;
  let manifestLoaded = false;
  let snapshotRun = null;
  const timers = [];

  const isoNow = () => new Date(now()).toISOString();

  const audit = (entry) => {
    if (typeof logAuditEvent !== "function") return;
    logAuditEvent(entry, () => {});
  };

  const actorLabel = (user) => {
    const actor = getAuditActor(user) || {};
    return text(actor.actor_email) || text(actor.actor_player_id) || text(user?.email) || null;
  };

  async function findKey(rawKey) {
    const hash = hashApiKey(rawKey);
    const cached = keyCache.get(hash);
    if (cached && now() - cached.at < KEY_CACHE_TTL_MS) return cached.row;
    const row = await dbGet(
      db,
      `SELECT id, name, rate_limit_per_minute, revoked_at FROM api_keys WHERE key_hash = ? LIMIT 1`,
      [hash]
    );
    keyCache.set(hash, { at: now(), row });
    if (keyCache.size > 5000) keyCache.clear();
    return row;
  }

  function recordUsage(keyId) {
    const entry = pendingUsage.get(keyId) || { count: 0, lastUsedAt: null };
    entry.count += 1;
    entry.lastUsedAt = isoNow();
    pendingUsage.set(keyId, entry);
  }

  async function flushUsage() {
    if (!pendingUsage.size) return;
    const entries = Array.from(pendingUsage.entries());
    pendingUsage.clear();
    for (const [keyId, entry] of entries) {
      try {
        await dbRun(
          db,
          `UPDATE api_keys SET request_count = request_count + ?, last_used_at = ? WHERE id = ?`,
          [entry.count, entry.lastUsedAt, keyId]
        );
      } catch (error) {
        logger.error?.("Failed to record API key usage", error);
      }
    }
  }

  function applyLimit(res, result) {
    res.set("X-RateLimit-Limit", String(result.limit));
    res.set("X-RateLimit-Remaining", String(result.remaining));
    res.set("X-RateLimit-Reset", String(result.resetSeconds));
    if (result.allowed) return true;
    res.set("Retry-After", String(Math.max(1, result.resetSeconds)));
    res.status(429).json({ ok: false, message: "Rate limit exceeded, retry later" });
    return false;
  }

  async function requireApiKey(req, res, next) {
    try {
      const rawKey = readApiKeyFromRequest(req);
      if (!rawKey) {
        return res.status(401).json({
          ok: false,
          message: "API key required: send it as 'Authorization: Bearer <key>' or 'X-API-Key: <key>'",
        });
      }
      const key = await findKey(rawKey);
      if (!key || key.revoked_at) {
        return res.status(401).json({ ok: false, message: "Invalid or revoked API key" });
      }
      const limit = positiveInt(key.rate_limit_per_minute, DEFAULT_RATE_LIMIT_PER_MINUTE);
      if (!applyLimit(res, limiter.hit(`api:${key.id}`, limit, RATE_WINDOW_MS))) return undefined;
      recordUsage(key.id);
      req.apiKey = key;
      return next();
    } catch (error) {
      return sendError(res, error);
    }
  }

  function sendError(res, error) {
    const status = Number(error?.status) || 500;
    if (status >= 500 && status !== 503) logger.error?.("Public data API request failed", error);
    if (status === 503) res.set("Retry-After", "5");
    return res.status(status).json({
      ok: false,
      message: status >= 500 && status !== 503 ? "Failed to load data" : error.message,
    });
  }

  async function loadManifest() {
    if (!manifestLoaded && snapshotDir) {
      manifest = await readManifest(snapshotDir);
      manifestLoaded = true;
    }
    return manifest;
  }

  app.get(PUBLIC_API_PREFIX, (_req, res) => {
    res.json({
      ok: true,
      version: "v1",
      auth: "Send your key as 'Authorization: Bearer <key>' or 'X-API-Key: <key>'.",
      endpoints: [
        ...PUBLIC_DATASETS.map((dataset) => `${PUBLIC_API_PREFIX}/${dataset}`),
        `${PUBLIC_API_PREFIX}/snapshots`,
      ],
      pagination: `limit (default ${DEFAULT_PAGE_SIZE}, max ${MAX_PAGE_SIZE}; max ${MAX_EVENTS_PAGE_SIZE} with include=events) and cursor=next_cursor`,
    });
  });

  for (const dataset of PUBLIC_DATASETS) {
    app.get(`${PUBLIC_API_PREFIX}/${dataset}`, requireApiKey, async (req, res) => {
      try {
        const options = normalizeListQuery(dataset, req.query || {});
        const cacheKey = options.includeEvents ? null : `${dataset}?${new URLSearchParams(req.query || {}).toString()}`;
        const cached = cacheKey ? responseCache.get(cacheKey) : null;
        if (cached) return res.json(cached);
        const page = await gate.run(() => store.listPage(dataset, options));
        const payload = {
          ok: true,
          dataset,
          count: page.data.length,
          has_more: page.has_more,
          next_cursor: page.next_cursor,
          data: page.data,
        };
        if (cacheKey) responseCache.set(cacheKey, payload);
        return res.json(payload);
      } catch (error) {
        return sendError(res, error);
      }
    });
  }

  app.get(`${PUBLIC_API_PREFIX}/snapshots`, requireApiKey, async (_req, res) => {
    try {
      const current = await loadManifest();
      if (!current) {
        return res.status(503).json({ ok: false, message: "Snapshots are not built yet, retry later" });
      }
      const files = Object.entries(current.files || {}).map(([name, file]) => ({
        name,
        ...file,
        url: `${PUBLIC_API_PREFIX}/snapshots/${file.file}`,
      }));
      return res.json({ ok: true, generated_at: current.generated_at || null, format: "gzip NDJSON", files });
    } catch (error) {
      return sendError(res, error);
    }
  });

  app.get(`${PUBLIC_API_PREFIX}/snapshots/:file`, requireApiKey, async (req, res) => {
    try {
      const fileName = text(req.params.file);
      const current = await loadManifest();
      const known = Object.values(current?.files || {}).some((file) => file?.file === fileName);
      if (!known || !Object.values(SNAPSHOT_FILES).includes(fileName)) {
        return res.status(404).json({ ok: false, message: "Snapshot not found" });
      }
      const result = limiter.hit(`snapshot:${req.apiKey.id}`, snapshotDownloadsPerHour, SNAPSHOT_WINDOW_MS);
      if (!result.allowed) {
        res.set("Retry-After", String(Math.max(1, result.resetSeconds)));
        return res.status(429).json({ ok: false, message: "Snapshot download limit exceeded, retry later" });
      }
      res.set("Cache-Control", "no-store");
      return res.sendFile(path.join(snapshotDir, fileName), {
        headers: { "Content-Type": "application/gzip" },
      }, (error) => {
        if (error && !res.headersSent) sendError(res, error);
      });
    } catch (error) {
      return sendError(res, error);
    }
  });

  // --- Admin: keys

  app.get("/admin/api-keys", requireAdmin, async (_req, res) => {
    try {
      const rows = await dbAll(
        db,
        `
          SELECT id, name, contact, key_prefix, rate_limit_per_minute, request_count,
                 last_used_at, created_by, created_at, revoked_at, revoked_by
          FROM api_keys
          ORDER BY revoked_at IS NOT NULL, created_at DESC
        `
      );
      const keys = rows.map((row) => {
        const pending = pendingUsage.get(row.id);
        return pending
          ? { ...row, request_count: Number(row.request_count || 0) + pending.count, last_used_at: pending.lastUsedAt }
          : row;
      });
      return res.json({ ok: true, keys, snapshots: await loadManifest() });
    } catch (error) {
      return sendError(res, error);
    }
  });

  app.post("/admin/api-keys", requireAdmin, requireTrustedJsonRequest, async (req, res) => {
    try {
      const { value, error } = normalizeApiKeyInput(req.body);
      if (error) return res.status(400).json({ ok: false, message: error });
      const id = randomUUID();
      const rawKey = generateApiKey();
      const createdBy = actorLabel(req.user);
      await dbRun(
        db,
        `
          INSERT INTO api_keys (id, name, contact, key_prefix, key_hash, rate_limit_per_minute, created_by, created_at)
          VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        `,
        [id, value.name, value.contact, rawKey.slice(0, API_KEY_PREFIX.length + 6), hashApiKey(rawKey),
          value.rate_limit_per_minute, createdBy, isoNow()]
      );
      audit({
        ...getAuditActor(req.user),
        event_type: "api_key.created",
        entity_type: "api_key",
        action: "create",
        record_id: id,
        changes: { name: { old: null, new: value.name } },
        metadata: { rate_limit_per_minute: value.rate_limit_per_minute },
      });
      const key = await dbGet(
        db,
        `SELECT id, name, contact, key_prefix, rate_limit_per_minute, request_count, last_used_at,
                created_by, created_at, revoked_at, revoked_by
         FROM api_keys WHERE id = ?`,
        [id]
      );
      // The only time the full key leaves the server: it is stored hashed.
      return res.status(201).json({ ok: true, api_key: rawKey, key });
    } catch (error) {
      return sendError(res, error);
    }
  });

  app.post("/admin/api-keys/:id/revoke", requireAdmin, requireTrustedJsonRequest, async (req, res) => {
    try {
      const id = text(req.params.id);
      const revokedBy = actorLabel(req.user);
      const result = await dbRun(
        db,
        `UPDATE api_keys SET revoked_at = ?, revoked_by = ? WHERE id = ? AND revoked_at IS NULL`,
        [isoNow(), revokedBy, id]
      );
      if (!result.changes) {
        return res.status(404).json({ ok: false, message: "Active API key not found" });
      }
      keyCache.clear();
      audit({
        ...getAuditActor(req.user),
        event_type: "api_key.revoked",
        entity_type: "api_key",
        action: "update",
        record_id: id,
        changes: { revoked: { old: false, new: true } },
      });
      return res.json({ ok: true });
    } catch (error) {
      return sendError(res, error);
    }
  });

  app.post("/admin/api-keys/snapshots/rebuild", requireAdmin, requireTrustedJsonRequest, async (_req, res) => {
    if (!snapshotDir) return res.status(400).json({ ok: false, message: "Snapshots are disabled" });
    if (snapshotRun) return res.status(409).json({ ok: false, message: "Snapshots are already being built" });
    buildSnapshots({ includeEvents: true }).catch((error) => logger.error?.("Snapshot rebuild failed", error));
    return res.status(202).json({ ok: true, message: "Snapshot rebuild started" });
  });

  // --- Snapshot builder

  async function buildSnapshots({ includeEvents = false } = {}) {
    if (!snapshotDir) throw new Error("snapshotDir is not set");
    if (snapshotRun) return snapshotRun;
    snapshotRun = (async () => {
      await fsp.mkdir(snapshotDir, { recursive: true });
      const previous = (await loadManifest()) || { files: {} };
      const files = { ...(previous.files || {}) };
      const base = { filters: emptyFilters(), includeEvents: false, limit: SNAPSHOT_BATCH_SIZE };
      for (const dataset of PUBLIC_DATASETS) {
        const result = await writeDatasetSnapshot({
          store, gate, dir: snapshotDir, name: dataset, dataset, baseOptions: base, batchPauseMs: snapshotBatchPauseMs,
        });
        files[dataset] = { ...result, generated_at: isoNow() };
      }
      if (includeEvents) {
        const result = await writeDatasetSnapshot({
          store,
          gate,
          dir: snapshotDir,
          name: "games-with-events",
          dataset: "games",
          baseOptions: {
            filters: { ...emptyFilters(), only_with_replay: true },
            includeEvents: true,
            limit: SNAPSHOT_EVENTS_BATCH_SIZE,
          },
          batchPauseMs: snapshotBatchPauseMs,
        });
        files["games-with-events"] = { ...result, generated_at: isoNow() };
      }
      const next = { generated_at: isoNow(), files };
      await writeFileAtomic(path.join(snapshotDir, MANIFEST_FILE), JSON.stringify(next, null, 2));
      manifest = next;
      manifestLoaded = true;
      return next;
    })();
    try {
      return await snapshotRun;
    } finally {
      snapshotRun = null;
    }
  }

  function eventsSnapshotDue(current) {
    const generatedAt = Date.parse(current?.files?.["games-with-events"]?.generated_at || "");
    if (!Number.isFinite(generatedAt)) return true;
    return now() - generatedAt >= eventsIntervalHours * 60 * 60 * 1000;
  }

  async function runScheduledSnapshots() {
    try {
      const current = await loadManifest();
      const includeEvents = eventsIntervalHours > 0 && eventsSnapshotDue(current);
      await buildSnapshots({ includeEvents });
    } catch (error) {
      logger.error?.("Failed to build public API snapshots", error);
    }
  }

  function startBackgroundJobs({ startupDelayMs = SNAPSHOT_STARTUP_DELAY_MS } = {}) {
    const usageTimer = setInterval(() => {
      flushUsage().catch(() => {});
    }, USAGE_FLUSH_INTERVAL_MS);
    usageTimer.unref?.();
    timers.push(usageTimer);
    if (!snapshotDir || snapshotIntervalMinutes <= 0) return;
    const startTimer = setTimeout(async () => {
      const current = await loadManifest();
      const generatedAt = Date.parse(current?.generated_at || "");
      const stale = !Number.isFinite(generatedAt)
        || now() - generatedAt >= snapshotIntervalMinutes * 60 * 1000;
      if (stale) await runScheduledSnapshots();
      const intervalTimer = setInterval(runScheduledSnapshots, snapshotIntervalMinutes * 60 * 1000);
      intervalTimer.unref?.();
      timers.push(intervalTimer);
    }, startupDelayMs);
    startTimer.unref?.();
    timers.push(startTimer);
  }

  return {
    buildSnapshots,
    flushUsage,
    startBackgroundJobs,
    stop() {
      for (const timer of timers) clearTimeout(timer);
      timers.length = 0;
    },
  };
}
