// Finished matches and duels an admin can attach a stream to after the fact.
// The public main-page feed only goes back 7 days, so the Streams form needs its own search.

export const STREAM_TARGET_PAGE_SIZE = 20;
const MAX_SEARCH_TOKENS = 6;
const IGNORED_SEARCH_TOKENS = new Set(["vs", "vs.", "v", "-", "–", "—", ":"]);

const all = (db, sql, params = []) => new Promise((resolve, reject) => {
  db.all(sql, params, (error, rows) => (error ? reject(error) : resolve(rows || [])));
});

const likeSql = (column) => `${column} LIKE ? ESCAPE '\\'`;
const toLikePattern = (token) => `%${token.replace(/[\\%_]/g, "\\$&")}%`;

// Undated rows count as finished only when they are Done: the upcoming list hides undated rows too.
const finishedSql = (alias) => `(
  datetime(${alias}.time_utc) < datetime(?)
  OR (datetime(${alias}.time_utc) IS NULL AND ${alias}.status = 'Done')
)`;

// Every token has to match something, so "ukraine poland" finds the matches between the two.
const matchTokenSql = `(
  lower(trim(m.id)) = lower(?)
  OR ${likeSql("m.round_name")}
  OR ${likeSql("m.stage")}
  OR upper(trim(COALESCE(m.team_1, ''))) IN (
    SELECT upper(trim(id)) FROM teams WHERE lower(trim(id)) = lower(?) OR ${likeSql("name")}
  )
  OR upper(trim(COALESCE(m.team_2, ''))) IN (
    SELECT upper(trim(id)) FROM teams WHERE lower(trim(id)) = lower(?) OR ${likeSql("name")}
  )
  OR upper(trim(COALESCE(m.tournament_id, ''))) IN (
    SELECT upper(trim(id)) FROM tournaments
    WHERE ${likeSql("id")} OR ${likeSql("name")} OR ${likeSql("short_title")}
  )
)`;
const matchTokenParams = (token) => {
  const like = toLikePattern(token);
  return [token, like, like, token, like, token, like, like, like, like];
};

const playerTokenSql = (column) => `trim(COALESCE(${column}, '')) IN (
  SELECT trim(id) FROM profiles
  WHERE trim(id) = ? OR ${likeSql("bga_nickname")} OR ${likeSql("name")}
)`;
const duelTokenSql = (contestSql) => `(
  lower(trim(d.id)) = lower(?)
  OR ${playerTokenSql("d.player_1_id")}
  OR ${playerTokenSql("d.player_2_id")}
  OR ${contestSql}
)`;
const duelTokenParams = (token) => {
  const like = toLikePattern(token);
  return [token, token, like, like, token, like, like, like, like, like];
};

// Same duels the upcoming list offers: standalone, not test, not cancelled.
const standaloneDuelSql = `
  d.deleted_at IS NULL
  AND COALESCE(d.is_test, 0) = 0
  AND trim(COALESCE(d.match_id, '')) = ''
  AND d.status IN ('Planned', 'In progress', 'Done', 'Error')
`;

const TARGET_TYPES = {
  match: {
    entityType: "match",
    table: "matches",
    alias: "m",
    contestTable: "tournaments",
    contestShortName: "short_title",
    contestKeySql: "upper(trim(COALESCE(m.tournament_id, '')))",
    baseSql: "m.deleted_at IS NULL AND COALESCE(m.is_test, 0) = 0",
    tokenSql: matchTokenSql,
    tokenParams: matchTokenParams,
  },
  challenge: {
    entityType: "duel",
    table: "duels",
    alias: "d",
    contestTable: "challenge_periods",
    contestShortName: "short_name",
    contestKeySql: "upper(trim(COALESCE(d.challenge_period_id, '')))",
    baseSql: `${standaloneDuelSql}
      AND d.source_type = 'challenge'
      AND trim(COALESCE(d.challenge_period_id, '')) IN (SELECT trim(id) FROM challenge_periods)`,
    tokenSql: duelTokenSql(`trim(COALESCE(d.challenge_period_id, '')) IN (
      SELECT trim(id) FROM challenge_periods
      WHERE ${likeSql("id")} OR ${likeSql("name")} OR ${likeSql("short_name")}
    )`),
    tokenParams: duelTokenParams,
  },
  ccl: {
    entityType: "duel",
    table: "duels",
    alias: "d",
    contestTable: "tournaments",
    contestShortName: "short_title",
    contestKeySql: "upper(trim(COALESCE(d.tournament_id, '')))",
    baseSql: `${standaloneDuelSql}
      AND d.source_type = 'ccl'
      AND trim(COALESCE(d.player_1_id, '')) <> ''
      AND trim(COALESCE(d.player_2_id, '')) <> ''
      AND upper(trim(COALESCE(d.tournament_id, ''))) IN (
        SELECT upper(trim(id)) FROM tournaments WHERE COALESCE(is_test, 0) = 0
      )`,
    tokenSql: duelTokenSql(`upper(trim(COALESCE(d.tournament_id, ''))) IN (
      SELECT upper(trim(id)) FROM tournaments
      WHERE ${likeSql("id")} OR ${likeSql("name")} OR ${likeSql("short_title")}
    )`),
    tokenParams: duelTokenParams,
  },
};

const contestColumnSql = (config, column) => `(
  SELECT c.${column} FROM ${config.contestTable} c
  WHERE upper(trim(c.id)) = ${config.contestKeySql}
  LIMIT 1
)`;

const playerColumnsSql = (number) => {
  const profileSql = (column) => `(
    SELECT ${column} FROM profiles p WHERE trim(p.id) = trim(d.player_${number}_id) LIMIT 1
  )`;
  const association = profileSql("trim(p.association)");
  const flagSql = (table, codeColumn, flagColumn) => `(
    SELECT NULLIF(trim(f.${flagColumn}), '') FROM ${table} f
    WHERE upper(trim(f.${codeColumn})) = upper(${association})
       OR lower(trim(f.name)) = lower(${association})
    LIMIT 1
  )`;
  return `
    d.player_${number}_id,
    COALESCE(${profileSql("NULLIF(trim(p.bga_nickname), '')")}, trim(d.player_${number}_id)) AS player_${number}_name,
    ${profileSql("p.avatar")} AS player_${number}_avatar,
    COALESCE(
      ${flagSql("teams", "id", "flag")},
      ${flagSql("teams", "id", "logo")},
      ${flagSql("associations", "code", "flag")}
    ) AS player_${number}_association_flag
  `;
};

function selectColumnsSql(config) {
  const { alias, entityType } = config;
  const shared = `
    ${alias}.id,
    '${entityType}' AS entity_type,
    ${alias}.id AS entity_id,
    ${alias}.tournament_id,
    ${alias}.time_utc,
    ${alias}.status,
    ${alias}.stage,
    ${alias}.round_name,
    ${alias}.dw1,
    ${alias}.dw2,
    COALESCE(
      ${contestColumnSql(config, `${config.contestShortName}`)},
      ${contestColumnSql(config, "name")}
    ) AS contest_name,
    ${contestColumnSql(config, "logo")} AS tournament_logo,
    (
      SELECT group_concat(DISTINCT s.streamer_id) FROM streams s
      WHERE s.entity_type = '${entityType}' AND s.entity_id = ${alias}.id AND s.deleted_at IS NULL
    ) AS streamer_ids
  `;
  if (entityType === "match") return `${shared}, m.team_1, m.team_2`;
  return `${shared}, d.challenge_period_id, d.duel_format, ${playerColumnsSql(1)}, ${playerColumnsSql(2)}`;
}

export function parseSearchTokens(value) {
  return String(value || "")
    .trim()
    .split(/\s+/)
    .filter((token) => token && !IGNORED_SEARCH_TOKENS.has(token.toLowerCase()))
    .slice(0, MAX_SEARCH_TOKENS);
}

function parseTodayStart(value, now) {
  const timestamp = Date.parse(String(value || "").trim());
  if (Number.isFinite(timestamp)) return new Date(timestamp).toISOString();
  return new Date(now.getFullYear(), now.getMonth(), now.getDate()).toISOString();
}

export async function loadFinishedStreamTargets(db, query = {}, now = new Date()) {
  const type = String(query.type || "match").trim().toLowerCase();
  const config = Object.hasOwn(TARGET_TYPES, type) ? TARGET_TYPES[type] : null;
  if (!config) return null;

  const { table, alias } = config;
  const todayStart = parseTodayStart(query.today_start, now);
  const baseSql = `${config.baseSql} AND ${finishedSql(alias)}`;

  const where = [baseSql];
  const params = [todayStart];
  const contestId = String(query.contest_id || "").trim();
  if (contestId) {
    where.push(`${config.contestKeySql} = upper(?)`);
    params.push(contestId);
  }
  parseSearchTokens(query.q).forEach((token) => {
    where.push(config.tokenSql);
    params.push(...config.tokenParams(token));
  });
  const whereSql = where.join("\n AND ");

  const [countRow] = await all(db, `SELECT COUNT(*) AS total FROM ${table} ${alias} WHERE ${whereSql}`, params);
  const total = Number(countRow?.total) || 0;
  const totalPages = Math.max(1, Math.ceil(total / STREAM_TARGET_PAGE_SIZE));
  const requestedPage = Number.parseInt(String(query.page || ""), 10);
  const page = Math.min(Math.max(1, Number.isInteger(requestedPage) ? requestedPage : 1), totalPages);

  // Narrow to one page first, so names and logos are looked up for those rows only.
  const rows = await all(db, `
    SELECT ${selectColumnsSql(config)}
    FROM ${table} ${alias}
    WHERE ${alias}.id IN (
      SELECT ${alias}.id FROM ${table} ${alias}
      WHERE ${whereSql}
      ORDER BY datetime(${alias}.time_utc) DESC, ${alias}.id ASC
      LIMIT ? OFFSET ?
    )
    ORDER BY datetime(${alias}.time_utc) DESC, ${alias}.id ASC
  `, [...params, STREAM_TARGET_PAGE_SIZE, (page - 1) * STREAM_TARGET_PAGE_SIZE]);

  const payload = {
    ok: true,
    targets: rows.map((row) => ({
      ...row,
      streamer_ids: String(row.streamer_ids ?? "").split(",").map(Number).filter((id) => id > 0),
    })),
    pagination: { page, page_size: STREAM_TARGET_PAGE_SIZE, total, total_pages: totalPages },
  };

  if (String(query.include_contests || "") === "1") {
    payload.contests = await all(db, `
      SELECT g.contest_id AS id, COALESCE(NULLIF(trim(c.name), ''), g.contest_id) AS name, g.total
      FROM (
        SELECT ${config.contestKeySql} AS contest_id, COUNT(*) AS total, MAX(datetime(${alias}.time_utc)) AS last_time
        FROM ${table} ${alias}
        WHERE ${baseSql}
        GROUP BY 1
      ) g
      LEFT JOIN ${config.contestTable} c ON upper(trim(c.id)) = g.contest_id
      WHERE g.contest_id <> ''
      ORDER BY g.last_time DESC, name COLLATE NOCASE ASC
    `, [todayStart]);
  }
  return payload;
}

export function registerStreamTargetRoutes(app, { db, requireAdmin, logger = console, now = () => new Date() }) {
  if (!app || !db || !requireAdmin) throw new Error("app, db and requireAdmin are required");
  app.get("/streams/finished-targets", requireAdmin, async (req, res) => {
    try {
      res.set?.("Cache-Control", "no-store");
      const payload = await loadFinishedStreamTargets(db, req.query || {}, now());
      if (!payload) {
        return res.status(400).json({ ok: false, message: "type must be match, challenge or ccl" });
      }
      return res.json(payload);
    } catch (error) {
      logger.error?.("Failed to load finished stream targets", error);
      return res.status(500).json({ ok: false, message: "Failed to load finished matches" });
    }
  });
}
