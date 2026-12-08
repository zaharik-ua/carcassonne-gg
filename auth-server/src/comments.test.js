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

function createApi(db, { perHourLimit } = {}) {
  const routes = new Map();
  const app = {
    get: (routePath, ...handlers) => routes.set(`GET ${routePath}`, handlers.at(-1)),
    post: (routePath, ...handlers) => routes.set(`POST ${routePath}`, handlers.at(-1)),
  };
  const audit = [];
  registerCommentRoutes(app, {
    db,
    adapters: { post: postAdapter },
    requireAuthenticated: () => {},
    logAuditEvent: (entry, done) => {
      audit.push(entry);
      done();
    },
    logger: { error() {} },
    ...(perHourLimit ? { perHourLimit } : {}),
  });
  const call = async (route, { user = null, body = {}, query = {} } = {}) => {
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
    await routes.get(route)({ user, body, query }, res);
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
