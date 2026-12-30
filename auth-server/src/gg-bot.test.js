import assert from "node:assert/strict";
import test from "node:test";
import sqlite3 from "sqlite3";
import {
  GG_BOT_ACTOR_ID,
  GG_BOT_GOOGLE_ID,
  ensureGgBotUser,
  getActorPlayerId,
  isGgBotUser,
  withPublicNewsAuthor,
} from "./gg-bot.js";

const call = (db, method, sql, params = []) => new Promise((resolve, reject) => {
  db[method](sql, params, (error, result) => (error ? reject(error) : resolve(result)));
});
const ensure = (db) => new Promise((resolve, reject) => {
  ensureGgBotUser(db, (error) => (error ? reject(error) : resolve()));
});

test("GG Bot is created once as a global admin and later edits are kept", async (t) => {
  const db = new sqlite3.Database(":memory:");
  t.after(() => db.close());
  await call(db, "run", `
    CREATE TABLE users (
      id INTEGER PRIMARY KEY AUTOINCREMENT, google_id TEXT NOT NULL UNIQUE, email TEXT, name TEXT, picture TEXT,
      bga_id TEXT, admin INTEGER NOT NULL DEFAULT 0
    )
  `);

  await ensure(db);
  const [bot] = await call(db, "all", "SELECT * FROM users");
  assert.equal(bot.name, "GG Bot");
  assert.equal(bot.admin, 1);
  assert.equal(bot.email, null);
  assert.equal(bot.bga_id, GG_BOT_ACTOR_ID);
  assert.equal(isGgBotUser(bot), true);

  await call(db, "run", "UPDATE users SET picture = 'https://example.com/bot.png'");
  await ensure(db);
  const rows = await call(db, "all", "SELECT id, picture FROM users");
  assert.deepEqual(rows, [{ id: bot.id, picture: "https://example.com/bot.png" }]);
});

test("the author id is the player id for people and the bot id for GG Bot", () => {
  assert.equal(getActorPlayerId({ google_id: GG_BOT_GOOGLE_ID, bga_id: GG_BOT_ACTOR_ID, player_id: null }), GG_BOT_ACTOR_ID);
  assert.equal(getActorPlayerId({ google_id: "123", player_id: " 84511111 " }), "84511111");
  // An account whose profile was deleted keeps bga_id but is not an author.
  assert.equal(getActorPlayerId({ google_id: "123", bga_id: "84511111", player_id: null }), null);
  assert.equal(getActorPlayerId(null), null);
});

test("public news shows the bot by name, without an id that would link to a player page", () => {
  assert.deepEqual(withPublicNewsAuthor({ id: 1, created_by: GG_BOT_ACTOR_ID }), {
    id: 1,
    created_by: null,
    created_by_name: "GG Bot",
  });
  const byPlayer = { id: 2, created_by: "84511111" };
  assert.equal(withPublicNewsAuthor(byPlayer), byPlayer);
});
