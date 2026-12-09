import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import test from "node:test";
import sqlite3 from "sqlite3";
import { ensureCommentsSchema, normalizeCommentBody, registerCommentRoutes } from "./comments.js";

const exec = (db, sql) => new Promise((resolve, reject) => db.exec(sql, (error) => (error ? reject(error) : resolve())));
const all = (db, sql, params = []) => new Promise((resolve, reject) => db.all(sql, params, (error, rows) => (error ? reject(error) : resolve(rows || []))));

async function createDatabase(t) {
  const db = new sqlite3.Database(":memory:");
  t.after(() => new Promise((resolve) => db.close(resolve)));
  await exec(db, `
    PRAGMA foreign_keys = ON;
    CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT);
    CREATE TABLE profiles (id TEXT PRIMARY KEY, bga_nickname TEXT, name TEXT, avatar TEXT);
    CREATE TABLE posts (id INTEGER PRIMARY KEY, title TEXT, deleted_at TEXT);
    INSERT INTO users (id, name) VALUES (1, 'Reader'), (2, 'Writer');
    INSERT INTO profiles (id, bga_nickname, avatar) VALUES ('writer', 'Writer BGA', 'w.png');
    INSERT INTO posts (id, title) VALUES (1, 'News'), (2, 'Removed');
    UPDATE posts SET deleted_at = '2026-12-01' WHERE id = 2;
  `);
  await ensureCommentsSchema(db);
  await ensureCommentsSchema(db); // a second start changes nothing
  return db;
}

// A news-like entity: anyone reads public comments, a signed-in user writes them.
const postAdapter = {
  load: async (db, id) => (await all(db, "SELECT * FROM posts WHERE id = ? AND deleted_at IS NULL", [Number(id)]))[0] || null,
  access: async (_db, user) => ({ read: ["public"], write: user ? ["public"] : [] }),
  authorRole: async () => "user",
};

function createApi(db, { perHourLimit, adapters = { post: postAdapter }, now = () => new Date() } = {}) {
  const routes = new Map();
  const app = {
    get: (routePath, ...handlers) => routes.set(`GET ${routePath}`, handlers.at(-1)),
    post: (routePath, ...handlers) => routes.set(`POST ${routePath}`, handlers.at(-1)),
    patch: (routePath, ...handlers) => routes.set(`PATCH ${routePath}`, handlers.at(-1)),
    delete: (routePath, ...handlers) => routes.set(`DELETE ${routePath}`, handlers.at(-1)),
  };
  const audit = [];
  registerCommentRoutes(app, {
    db,
    adapters,
    now,
    requireAuthenticated: () => {},
    logAuditEvent: (entry, done) => {
      audit.push(entry);
      done();
    },
    logger: { error() {} },
    ...(perHourLimit ? { perHourLimit } : {}),
  });
  const call = async (route, { user = null, body = {}, query = {}, params = {} } = {}) => {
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
    await routes.get(route)({ user, body, query, params }, res);
    return result;
  };
  return { call, audit };
}

const WRITER = { id: 2, player_id: "writer" };

test("comments are written and read through the entity's adapter", async (t) => {
  const db = await createDatabase(t);
  const api = createApi(db);
  const post = (body, extra = {}) => api.call("POST /comments", { user: WRITER, body: { entity_type: "post", entity_id: "1", body, ...extra } });

  const created = await post("  First!\r\nSecond line  ");
  assert.equal(created.status, 201, JSON.stringify(created.body));
  assert.equal(created.body.comment.body, "First!\nSecond line");
  assert.deepEqual(created.body.comment.author, { role: "user", name: "Writer BGA", player_id: "writer", avatar: "w.png" });
  assert.equal(created.body.comment.visibility, "public");
  assert.equal(api.audit.at(-1).event_type, "comment.created");
  assert.deepEqual(api.audit.at(-1).metadata, { entity_type: "post", entity_id: "1" });

  const reply = await post("Reply", { parent_comment_id: created.body.comment.id });
  assert.equal(reply.status, 201);
  assert.equal(reply.body.comment.parent_comment_id, created.body.comment.id);

  // Anyone reads; the list is oldest first.
  const listed = await api.call("GET /comments", { query: { entity_type: "post", entity_id: "1" } });
  assert.equal(listed.status, 200);
  assert.deepEqual(listed.body.comments.map((comment) => comment.body), ["First!\nSecond line", "Reply"]);
  assert.deepEqual(listed.body.permissions, { read: ["public"], write: [] });
});

test("comments are refused for unknown or hidden entities, wrong visibilities and bad bodies", async (t) => {
  const db = await createDatabase(t);
  const api = createApi(db, { perHourLimit: 2 });
  const post = (body) => api.call("POST /comments", { user: WRITER, body: { entity_type: "post", entity_id: "1", ...body } });

  assert.equal((await api.call("POST /comments", { user: null, body: { entity_type: "post", entity_id: "1", body: "x" } })).status, 401);
  assert.equal((await post({ entity_type: "news", body: "x" })).status, 400);
  assert.equal((await post({ entity_type: "__proto__", body: "x" })).status, 400);
  assert.equal((await post({ entity_id: "2", body: "x" })).status, 404);
  assert.equal((await post({ visibility: "internal", body: "x" })).status, 403);
  assert.equal((await post({ visibility: "secret", body: "x" })).status, 403);
  assert.equal((await post({ body: " " })).status, 400);
  assert.equal((await post({ body: "x".repeat(5001) })).status, 400);
  assert.equal((await post({ body: "x", parent_comment_id: 999 })).status, 400);

  assert.equal((await post({ body: "one" })).status, 201);
  assert.equal((await post({ body: "two" })).status, 201);
  assert.equal((await post({ body: "three" })).status, 429);
  assert.equal((await all(db, "SELECT COUNT(*) AS count FROM comments"))[0].count, 2);
});

test("the comments table only takes known visibilities and author roles", async (t) => {
  const db = await createDatabase(t);
  await exec(db, "INSERT INTO comments (entity_type, entity_id, visibility, body, author_role) VALUES ('post', '1', 'internal', 'x', 'agent')");
  await assert.rejects(
    exec(db, "INSERT INTO comments (entity_type, entity_id, visibility, body, author_role) VALUES ('post', '1', 'private', 'x', 'agent')"),
    /CHECK constraint failed/
  );
  await assert.rejects(
    exec(db, "INSERT INTO comments (entity_type, entity_id, visibility, body, author_role) VALUES ('post', '1', 'public', 'x', 'admin')"),
    /CHECK constraint failed/
  );
  assert.deepEqual(normalizeCommentBody(" a "), { value: "a" });
});

test("comments.js knows nothing about cases", async () => {
  const source = await readFile(new URL("./comments.js", import.meta.url), "utf8");
  const imports = source.split("\n").filter((line) => /^import\b/.test(line));
  assert.deepEqual(imports, []);
});

test("`then`: the adapter validates it, and the comment and its effect are written together", async (t) => {
  const db = await createDatabase(t);
  const effects = [];
  const adapter = {
    ...postAdapter,
    validateThen: async (_db, _user, _entity, then) => (then === "pin" ? null : { status: 400, error: "Unknown action" }),
    afterCreate: async (_db, { comment, then }) => {
      if (comment.body === "boom") throw new Error("boom");
      effects.push(then);
      return then ? [{ event_type: "post.pinned", record_id: "1" }] : [];
    },
  };
  const api = createApi(db, { adapters: { post: adapter, plain: postAdapter } });
  const post = (body, extra = {}) => api.call("POST /comments", { user: WRITER, body: { entity_type: "post", entity_id: "1", body, ...extra } });

  assert.equal((await post("x", { then: "explode" })).status, 400);
  assert.equal((await api.call("POST /comments", { user: WRITER, body: { entity_type: "plain", entity_id: "1", body: "x", then: "pin" } })).status, 400);
  const pinned = await post("Pin it", { then: "pin" });
  assert.equal(pinned.status, 201);
  assert.deepEqual(effects, ["pin"]);
  assert.deepEqual(api.audit.map((entry) => entry.event_type), ["post.pinned", "comment.created"]);
  assert.equal(api.audit.at(-1).metadata.then, "pin");

  // An effect that fails takes the comment back.
  assert.equal((await post("boom")).status, 500);
  assert.deepEqual((await all(db, "SELECT body FROM comments")).map((row) => row.body), ["Pin it"]);
});

test("the author edits and deletes their own comment within COMMENT_EDIT_DAYS", async (t) => {
  const db = await createDatabase(t);
  let now = new Date("2026-12-08T12:00:00.000Z");
  const changed = [];
  const api = createApi(db, {
    now: () => now,
    adapters: { post: { ...postAdapter, afterChange: async (_db, { action }) => changed.push(action) } },
  });
  await exec(db, `
    INSERT INTO comments (id, entity_type, entity_id, visibility, body, author_role, author_user_id, created_at)
      VALUES (1, 'post', '1', 'public', 'Mine', 'user', 2, '2026-12-08 11:00:00'),
             (2, 'post', '1', 'public', 'Theirs', 'user', 1, '2026-12-08 11:00:00');
  `);
  const listed = (await api.call("GET /comments", { user: WRITER, query: { entity_type: "post", entity_id: "1" } })).body.comments;
  assert.deepEqual(listed.map((comment) => [comment.id, comment.can_edit, comment.editable_until]), [
    [1, true, "2026-12-15T11:00:00.000Z"],
    [2, false, null],
  ]);
  const edit = (id, body, user = WRITER) => api.call("PATCH /comments/:commentId", { user, params: { commentId: String(id) }, body: { body } });

  assert.equal((await edit(2, "Mine now")).status, 403);
  assert.equal((await edit(1, "x", null)).status, 401);
  assert.equal((await edit("abc", "x")).status, 404);
  const edited = await edit(1, "Mine, fixed");
  assert.equal(edited.status, 200);
  assert.equal(edited.body.comment.body, "Mine, fixed");
  assert.equal(edited.body.comment.edited_at, "2026-12-08 12:00:00");
  assert.equal(api.audit.at(-1).event_type, "comment.edited");
  // The same text is no edit.
  assert.equal((await edit(1, "Mine, fixed")).status, 200);
  assert.equal(api.audit.filter((entry) => entry.event_type === "comment.edited").length, 1);

  now = new Date("2026-12-16T00:00:00.000Z");
  assert.equal((await edit(1, "Later")).body.code, "edit_period_ended");
  now = new Date("2026-12-09T00:00:00.000Z");
  const deleted = await api.call("DELETE /comments/:commentId", { user: WRITER, params: { commentId: "1" } });
  assert.equal(deleted.status, 200);
  assert.equal(api.audit.at(-1).event_type, "comment.deleted");
  assert.deepEqual(changed, ["update", "delete"]);
  const left = (await api.call("GET /comments", { query: { entity_type: "post", entity_id: "1" } })).body.comments;
  assert.deepEqual(left.map((comment) => comment.id), [2]);
});
