// comments: the discussion attached to a record of the site — a case today, news and others later.
// A comment belongs to one entity (entity_type + entity_id). Each entity type registers an adapter
// that loads the entity and says which visibilities a user reads and writes; this module knows
// nothing about cases or news.
//
// Adapter: {
//   load(db, entityId) → entity or null (a deleted entity is null);
//   access(db, user, entity) → { read: [visibility…], write: [visibility…] }; read = [] hides the entity (404);
//   authorRole(db, user, entity, visibility) → one of COMMENT_AUTHOR_ROLES;
//   afterCreate(db, { user, entity, comment }) → side effects (optional);
//   auditMetadata(entity) → extra audit metadata (optional);
//   canonicalId(entity) → the id comments are stored under (optional, default String(entityId)).
// }

export const COMMENT_VISIBILITIES = ["public", "counterparty", "internal"];
export const COMMENT_AUTHOR_ROLES = ["reporter", "agent", "counterparty", "user", "system"];
export const COMMENT_BODY_MAX_LENGTH = 5000;
export const COMMENTS_PER_HOUR_LIMIT = 30;

const text = (value) => String(value ?? "").trim();
const sqlList = (values) => values.map((value) => `'${value}'`).join(", ");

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

// internal is in the CHECK already, so that phase 2 (internal notes) needs no table rebuild;
// no adapter lets anyone write it yet.
export async function ensureCommentsSchema(db) {
  await dbExec(db, `
    CREATE TABLE IF NOT EXISTS comments (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      entity_type TEXT NOT NULL,
      entity_id TEXT NOT NULL,
      parent_comment_id INTEGER,
      visibility TEXT NOT NULL DEFAULT 'public',
      body TEXT NOT NULL,
      author_user_id INTEGER,
      author_player_id TEXT,
      author_role TEXT NOT NULL,
      created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
      updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
      edited_at TEXT,
      deleted_at TEXT,
      hidden_by_user_id INTEGER,
      FOREIGN KEY (parent_comment_id) REFERENCES comments(id) ON DELETE SET NULL,
      FOREIGN KEY (author_user_id) REFERENCES users(id) ON DELETE SET NULL,
      FOREIGN KEY (author_player_id) REFERENCES profiles(id) ON DELETE SET NULL,
      FOREIGN KEY (hidden_by_user_id) REFERENCES users(id) ON DELETE SET NULL,
      CHECK (visibility IN (${sqlList(COMMENT_VISIBILITIES)})),
      CHECK (author_role IN (${sqlList(COMMENT_AUTHOR_ROLES)}))
    );
    CREATE INDEX IF NOT EXISTS idx_comments_entity ON comments(entity_type, entity_id, created_at);
    CREATE INDEX IF NOT EXISTS idx_comments_author ON comments(author_user_id, created_at);
  `);
}

// Trimmed body, or { error } when empty or too long.
export function normalizeCommentBody(value) {
  const body = String(value ?? "").replace(/\r\n?/g, "\n").trim();
  if (!body) return { error: "Write a comment" };
  if (body.length > COMMENT_BODY_MAX_LENGTH) {
    return { error: `A comment must be ${COMMENT_BODY_MAX_LENGTH.toLocaleString("en-US")} characters or fewer` };
  }
  return { value: body };
}

const actorUserId = (user) => (Number.isInteger(Number(user?.id)) && Number(user?.id) > 0 ? Number(user.id) : null);
const actorPlayerId = (user) => text(user?.player_id ?? user?.bga_id) || null;

// Writes a comment without access checks: for the entity's own module (a system note, a text the
// user sent with an action). Returns the stored row.
export async function insertComment(db, {
  entityType, entityId, visibility = "public", body, authorRole,
  authorUserId = null, authorPlayerId = null, parentCommentId = null,
}) {
  const result = await dbRun(
    db,
    `
      INSERT INTO comments (
        entity_type, entity_id, parent_comment_id, visibility, body,
        author_user_id, author_player_id, author_role, created_at, updated_at
      )
      VALUES (?, ?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
    `,
    [entityType, String(entityId), parentCommentId, visibility, body, authorUserId, authorPlayerId || null, authorRole]
  );
  return dbGet(db, "SELECT * FROM comments WHERE id = ?", [result.lastID]);
}

// Comments of one entity in the given visibilities, oldest first, with the author's name.
export async function listComments(db, { entityType, entityId, visibilities }) {
  if (!visibilities.length) return [];
  const rows = await dbAll(
    db,
    `
      SELECT c.*, p.bga_nickname AS author_nickname, p.name AS author_profile_name, p.avatar AS author_avatar,
        u.name AS author_user_name
      FROM comments c
      LEFT JOIN profiles p ON p.id = c.author_player_id
      LEFT JOIN users u ON u.id = c.author_user_id
      WHERE c.entity_type = ? AND c.entity_id = ? AND c.deleted_at IS NULL
        AND c.visibility IN (${visibilities.map(() => "?").join(", ")})
      ORDER BY julianday(c.created_at) ASC, c.id ASC
    `,
    [entityType, String(entityId), ...visibilities]
  );
  return rows.map(formatComment);
}

export function formatComment(row) {
  if (!row) return null;
  const name = text(row.author_nickname) || text(row.author_profile_name) || text(row.author_user_name)
    || (row.author_role === "system" ? "System" : "Unknown user");
  return {
    id: row.id,
    parent_comment_id: row.parent_comment_id ?? null,
    visibility: row.visibility,
    body: row.body,
    author: {
      role: row.author_role,
      name,
      player_id: row.author_player_id || null,
      avatar: text(row.author_avatar) || null,
    },
    created_at: row.created_at,
    edited_at: row.edited_at || null,
  };
}

// GET /comments?entity_type=&entity_id= — the comments the user may read, oldest first.
// POST /comments — { entity_type, entity_id, body, visibility = "public", parent_comment_id? }.
export function registerCommentRoutes(app, {
  db,
  adapters,
  requireAuthenticated,
  requireTrustedJsonRequest = (_req, _res, next) => next(),
  getAuditActor = () => ({}),
  logAuditEvent = null,
  logger = console,
  perHourLimit = COMMENTS_PER_HOUR_LIMIT,
}) {
  if (!app || !db || !adapters || typeof requireAuthenticated !== "function") {
    throw new Error("app, db, adapters and requireAuthenticated are required");
  }

  // { adapter, entity, access } of the request, or null after sending the error response.
  // A user who reads nothing gets 404: the entity's existence is not revealed.
  async function loadTarget(req, res, source) {
    const entityType = text(source?.entity_type);
    const entityId = text(source?.entity_id);
    const adapter = Object.prototype.hasOwnProperty.call(adapters, entityType) ? adapters[entityType] : null;
    if (!adapter || !entityId) {
      res.status(400).json({ ok: false, message: "Unknown entity" });
      return null;
    }
    const entity = await adapter.load(db, entityId);
    const access = entity ? await adapter.access(db, req.user || null, entity) : null;
    if (!entity || !access?.read?.length) {
      res.status(404).json({ ok: false, message: "Not found" });
      return null;
    }
    const storedId = typeof adapter.canonicalId === "function" ? String(adapter.canonicalId(entity)) : entityId;
    return { adapter, entity, access, entityType, entityId: storedId };
  }

  app.get("/comments", async (req, res) => {
    try {
      res.set?.("Cache-Control", "no-store");
      const target = await loadTarget(req, res, req.query);
      if (!target) return undefined;
      const comments = await listComments(db, {
        entityType: target.entityType, entityId: target.entityId, visibilities: target.access.read,
      });
      return res.json({
        ok: true,
        comments,
        permissions: { read: target.access.read, write: target.access.write || [] },
      });
    } catch (error) {
      logger.error?.("Failed to load comments", error);
      return res.status(500).json({ ok: false, message: "Failed to load comments" });
    }
  });

  app.post("/comments", requireAuthenticated, requireTrustedJsonRequest, async (req, res) => {
    try {
      const userId = actorUserId(req.user);
      if (!userId) return res.status(401).json({ ok: false, message: "Sign in to comment" });
      const target = await loadTarget(req, res, req.body);
      if (!target) return undefined;
      const visibility = text(req.body?.visibility).toLowerCase() || "public";
      if (!COMMENT_VISIBILITIES.includes(visibility) || !(target.access.write || []).includes(visibility)) {
        return res.status(403).json({ ok: false, message: "You cannot write here" });
      }
      const body = normalizeCommentBody(req.body?.body);
      if (body.error) return res.status(400).json({ ok: false, message: body.error });
      let parentCommentId = null;
      if (req.body?.parent_comment_id !== undefined && req.body?.parent_comment_id !== null && req.body?.parent_comment_id !== "") {
        parentCommentId = Number(req.body.parent_comment_id);
        const parent = Number.isInteger(parentCommentId)
          ? await dbGet(db, "SELECT * FROM comments WHERE id = ? AND deleted_at IS NULL", [parentCommentId])
          : null;
        if (!parent || parent.entity_type !== target.entityType || parent.entity_id !== target.entityId
          || !target.access.read.includes(parent.visibility)) {
          return res.status(400).json({ ok: false, message: "The comment you reply to was not found" });
        }
      }
      const recent = await dbGet(
        db,
        "SELECT COUNT(*) AS count FROM comments WHERE author_user_id = ? AND julianday(created_at) >= julianday('now', '-1 hour')",
        [userId]
      );
      if (Number(recent?.count || 0) >= perHourLimit) {
        return res.status(429).json({ ok: false, message: "Too many comments. Try again later" });
      }

      const row = await insertComment(db, {
        entityType: target.entityType,
        entityId: target.entityId,
        visibility,
        body: body.value,
        authorRole: await target.adapter.authorRole(db, req.user, target.entity, visibility),
        authorUserId: userId,
        authorPlayerId: actorPlayerId(req.user),
        parentCommentId,
      });
      if (typeof target.adapter.afterCreate === "function") {
        await target.adapter.afterCreate(db, { user: req.user, entity: target.entity, comment: row });
      }
      if (typeof logAuditEvent === "function") {
        logAuditEvent({
          ...getAuditActor(req.user),
          event_type: "comment.created",
          entity_type: "comment",
          action: "create",
          record_id: String(row.id),
          changes: Object.fromEntries(
            ["entity_type", "entity_id", "parent_comment_id", "visibility", "body", "author_role"]
              .map((key) => [key, { old: null, new: row[key] ?? null }])
          ),
          metadata: {
            entity_type: target.entityType,
            entity_id: target.entityId,
            ...(typeof target.adapter.auditMetadata === "function" ? target.adapter.auditMetadata(target.entity) : {}),
          },
        }, () => {});
      }
      const [created] = (await listComments(db, {
        entityType: target.entityType, entityId: target.entityId, visibilities: [row.visibility],
      })).filter((comment) => comment.id === row.id);
      return res.status(201).json({ ok: true, comment: created || formatComment(row) });
    } catch (error) {
      logger.error?.("Failed to save the comment", error);
      return res.status(500).json({ ok: false, message: "Failed to save the comment" });
    }
  });
}
