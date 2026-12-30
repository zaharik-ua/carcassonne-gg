// GG Bot: the technical site account. Global admins act as it through "Log in as this user" in Admin → Users,
// and scripts use it as the author of the data they create.
//
// It has no player profile, so it never shows up among players. Authorship columns (created_by, updated_by,
// deleted_by) hold a player id for people and GG_BOT_ACTOR_ID for the bot.

export const GG_BOT_ACTOR_ID = "GG Bot";
export const GG_BOT_NAME = "GG Bot";
// Google ids are numeric, so nobody can sign in as the bot through Google.
export const GG_BOT_GOOGLE_ID = "system:gg-bot";
const GG_BOT_PICTURE = "https://carcassonne.gg/gallery/GG-logo.svg";

// Creates the account once, as a global admin; later changes to the row are kept.
export function ensureGgBotUser(db, done = () => {}) {
  db.run(
    `
      INSERT INTO users (google_id, name, picture, bga_id, admin)
      VALUES (?, ?, ?, ?, 1)
      ON CONFLICT(google_id) DO NOTHING
    `,
    [GG_BOT_GOOGLE_ID, GG_BOT_NAME, GG_BOT_PICTURE, GG_BOT_ACTOR_ID],
    (error) => done(error || null)
  );
}

export function isGgBotUser(user) {
  return user?.google_id === GG_BOT_GOOGLE_ID;
}

// The value for created_by / updated_by / deleted_by.
export function getActorPlayerId(user) {
  if (isGgBotUser(user)) return GG_BOT_ACTOR_ID;
  return String(user?.player_id || "").trim() || null;
}

// Public pages link created_by to a player page. The bot has none: they get its name without an id.
export function withPublicNewsAuthor(row) {
  if (row?.created_by !== GG_BOT_ACTOR_ID) return row;
  return { ...row, created_by: null, created_by_name: GG_BOT_NAME };
}
