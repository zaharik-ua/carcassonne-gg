// The main stage Fantasy league (CCL League Stage and Playoffs): data and routes. The rules are in fantasy-rules.js.
//
// registerFantasySeasonRoutes must run before registerFantasyRoutes: it answers for the main stage leagues and
// passes the qualifiers league on, so the trial works exactly as before. Teams, prices, league admins and
// deactivation are shared with fantasy.js.
//
// - fantasy_rounds: the rounds with their transfer windows; an admin can move a window.
// - fantasy_stints: who was in a team in which rounds. Before the main deadline a team is rewritten on every save.
// - fantasy_cards: played Underdog cards; the multiplier is fixed when the card is played, from the current GG Elo.
// - fantasy_moves: transfers and the Wildcard.
// - fantasy_teams.bank: the balance after the first move; until then it is the budget minus the prices paid.
//
// A test league (fantasy_leagues.is_test) plays invented matches on its own clock (fantasy-test-league.js) and is
// visible to its admins only.
import {
  actorLabel, claimedNicknameFor, dbAll, dbExec, dbGet, dbRun, DEACTIVATED_MESSAGE, getFantasyStatus, halves,
  hasFantasyLeagueAccess, hasLinkedBga, idKey, inTransaction, isGlobalAdmin, isMainStageLeague, isUniqueViolation,
  leagueView, loadLeague, loadLeagueSlots, loadMainStageLabels, loadTeam, normalizeTeamInput, ownerName, requestError,
  TEAM_NAME_MAX, text, userId,
} from "./fantasy.js";
import { readFile } from "node:fs/promises";
import { loadAssociationsById } from "./ccl-routes.js";
import { parseCsv } from "./fantasy-import.js";
import { loadStartPrices } from "./fantasy-prices.js";
import {
  covers, currentRound, defaultRounds, hasStarted, indexMatches, inRounds, isOpen, lateStint, liveCards, matchOf,
  matchState, nextWindow, openWindow, planTransfer, planWildcard, rankSeasonTeams, roundOfMatch, scoreTeam, timeOf,
  UNDERDOG_CARDS, underdogMultiplier, underdogProblem,
} from "./fantasy-rules.js";
import { ensureTestLeagueSchema, loadTestMatches, resetTestLeague } from "./fantasy-test-league.js";

const SEASON_SQL = `
  CREATE TABLE IF NOT EXISTS fantasy_rounds (
    league_id TEXT NOT NULL COLLATE NOCASE,
    number INTEGER NOT NULL,
    -- The CCL stage (Main, Playoffs) and the round inside it.
    stage TEXT NOT NULL,
    stage_round INTEGER NOT NULL,
    name TEXT NOT NULL,
    short TEXT NOT NULL,
    starts_at TEXT NOT NULL,
    ends_at TEXT NOT NULL,
    transfer_opens_at TEXT,
    transfer_closes_at TEXT,
    PRIMARY KEY (league_id, number),
    FOREIGN KEY (league_id) REFERENCES fantasy_leagues(id) ON DELETE CASCADE
  );
  CREATE TABLE IF NOT EXISTS fantasy_stints (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    team_id INTEGER NOT NULL,
    slot_id TEXT NOT NULL COLLATE NOCASE,
    -- The player of the slot when picked: points follow the player, even if the slot later gets another one.
    player_id TEXT NOT NULL,
    price_in REAL NOT NULL,
    price_out REAL,
    joined_at TEXT NOT NULL,
    left_at TEXT,
    from_round INTEGER NOT NULL,
    -- NULL while the player is in the team.
    to_round INTEGER,
    -- JSON list of rounds in between that do not count.
    skip_rounds TEXT NOT NULL DEFAULT '[]',
    FOREIGN KEY (team_id) REFERENCES fantasy_teams(id) ON DELETE CASCADE
  );
  CREATE UNIQUE INDEX IF NOT EXISTS idx_fantasy_stints_open ON fantasy_stints(team_id, player_id) WHERE to_round IS NULL;
  CREATE INDEX IF NOT EXISTS idx_fantasy_stints_team ON fantasy_stints(team_id);
  CREATE TABLE IF NOT EXISTS fantasy_cards (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    team_id INTEGER NOT NULL,
    duel_id TEXT NOT NULL,
    player_id TEXT NOT NULL,
    elo_gap REAL NOT NULL,
    multiplier REAL NOT NULL,
    played_at TEXT NOT NULL,
    returned_at TEXT,
    FOREIGN KEY (team_id) REFERENCES fantasy_teams(id) ON DELETE CASCADE
  );
  CREATE UNIQUE INDEX IF NOT EXISTS idx_fantasy_cards_active ON fantasy_cards(team_id, duel_id, player_id) WHERE returned_at IS NULL;
  CREATE TABLE IF NOT EXISTS fantasy_moves (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    team_id INTEGER NOT NULL,
    round INTEGER NOT NULL,
    kind TEXT NOT NULL CHECK (kind IN ('transfer', 'wildcard')),
    -- JSON lists of { player_id, price }.
    players_out TEXT NOT NULL,
    players_in TEXT NOT NULL,
    made_at TEXT NOT NULL,
    FOREIGN KEY (team_id) REFERENCES fantasy_teams(id) ON DELETE CASCADE
  );
  CREATE INDEX IF NOT EXISTS idx_fantasy_moves_team ON fantasy_moves(team_id);
  -- One Wildcard a season and one transfer a window, also when two requests arrive at once.
  CREATE UNIQUE INDEX IF NOT EXISTS idx_fantasy_moves_wildcard ON fantasy_moves(team_id) WHERE kind = 'wildcard';
  CREATE UNIQUE INDEX IF NOT EXISTS idx_fantasy_moves_transfer ON fantasy_moves(team_id, round) WHERE kind = 'transfer';
  CREATE TABLE IF NOT EXISTS fantasy_logos (
    team_id INTEGER PRIMARY KEY,
    image BLOB NOT NULL,
    updated_at TEXT NOT NULL,
    FOREIGN KEY (team_id) REFERENCES fantasy_teams(id) ON DELETE CASCADE
  );
`;

const DEFAULT_REVEAL = "2027-01-10T14:00:00.000Z";
// Our logos: fantasy-logos/00.svg … 99.svg. A team holds its own; nobody else in the league can take it.
const LOGO_COUNT = 100;
const LOGO_CHOICE = 12;
const LOGO_SIZE = 256;
const LOGO_MAX_BYTES = 90000;
const PRICE_LIMIT = 100;

const parseList = (value) => {
  try {
    const list = JSON.parse(value || "[]");
    return Array.isArray(list) ? list : [];
  } catch (_error) {
    return [];
  }
};

export async function insertRounds(db, leagueId, rounds) {
  for (const round of rounds) {
    await dbRun(
      db,
      `INSERT OR IGNORE INTO fantasy_rounds (
         league_id, number, stage, stage_round, name, short, starts_at, ends_at, transfer_opens_at, transfer_closes_at
       ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
      [
        leagueId, round.number, round.stage, round.stage_round, round.name, round.short, round.starts_at, round.ends_at,
        round.transfer_opens_at, round.transfer_closes_at,
      ]
    );
  }
}

// After ensureFantasySchema, which creates the shared tables.
export async function ensureFantasySeasonSchema(db) {
  await dbExec(db, SEASON_SQL);
  await ensureTestLeagueSchema(db);
  const addColumns = async (table, columns) => {
    const known = new Set((await dbAll(db, `PRAGMA table_info(${table})`)).map((column) => column.name));
    for (const [name, definition] of columns) {
      if (!known.has(name)) await dbRun(db, `ALTER TABLE ${table} ADD COLUMN ${name} ${definition}`);
    }
  };
  await addColumns("fantasy_leagues", [
    ["reveal_at", "TEXT"], ["is_test", "INTEGER NOT NULL DEFAULT 0"], ["clock_offset_ms", "INTEGER NOT NULL DEFAULT 0"],
  ]);
  await addColumns("fantasy_teams", [["bank", "REAL"], ["logo_kind", "TEXT"], ["logo_index", "INTEGER"]]);
  await dbRun(db, "UPDATE fantasy_leagues SET reveal_at = ? WHERE id = 'CCL-2027' AND reveal_at IS NULL", [DEFAULT_REVEAL]);
  if (await dbGet(db, "SELECT 1 AS found FROM fantasy_leagues WHERE id = 'CCL-2027'")) {
    await insertRounds(db, "CCL-2027", defaultRounds());
  }
  await shareOutLogos(db);
}

const isSetLogo = (index) => Number.isInteger(index) && index >= 0 && index < LOGO_COUNT;

// The numbers of our logos that no team has, in random order. teams: rows of fantasy_teams of one league.
function freeLogos(teams) {
  const taken = new Set(teams.filter((team) => (team.logo_kind || "set") === "set").map((team) => team.logo_index));
  const free = Array.from({ length: LOGO_COUNT }, (_, index) => index).filter((index) => !taken.has(index));
  for (let i = free.length - 1; i > 0; i -= 1) {
    const j = Math.floor(Math.random() * (i + 1));
    [free[i], free[j]] = [free[j], free[i]];
  }
  return free;
}

// Teams from before the logos were unique: the first one keeps a logo, the others get a free one.
async function shareOutLogos(db) {
  for (const league of (await dbAll(db, "SELECT id, stages FROM fantasy_leagues")).filter((row) => text(row.stages).split(",").includes("Main"))) {
    const teams = await dbAll(db, "SELECT id, logo_kind, logo_index FROM fantasy_teams WHERE upper(trim(league_id)) = upper(trim(?)) ORDER BY id", [league.id]);
    const free = freeLogos(teams);
    const taken = new Set();
    for (const team of teams) {
      const own = (team.logo_kind || "set") === "set";
      if (own && isSetLogo(team.logo_index) && !taken.has(team.logo_index)) {
        taken.add(team.logo_index);
        continue;
      }
      const index = own ? free.pop() ?? null : null;
      await dbRun(db, "UPDATE fantasy_teams SET logo_kind = ?, logo_index = ? WHERE id = ?", [own ? "set" : team.logo_kind, index, team.id]);
    }
  }
  await dbRun(db, "CREATE UNIQUE INDEX IF NOT EXISTS idx_fantasy_teams_logo ON fantasy_teams(league_id, logo_index) WHERE logo_kind = 'set' AND logo_index IS NOT NULL");
}

// ---- Loading

const activeProposal = (row) => (
  ["pending", "change_pending"].includes(text(row.proposed_time_status).toLowerCase()) ? row.proposed_time_utc : null
);

// Matches of the league stages. Draft (a draw not published yet) and cancelled matches are left out.
async function loadMatches(db, league, nowMs) {
  if (league.is_test) return loadTestMatches(db, league.id, nowMs);
  const rows = await dbAll(
    db,
    `
      SELECT id, stage, group_name, round_name, round_order, duel_format, time_utc, deadline_utc,
             proposed_time_utc, proposed_time_status, COALESCE(NULLIF(trim(status), ''), 'Planned') AS status, result_type,
             trim(player_1_id) AS player_1_id, trim(player_2_id) AS player_2_id, dw1, dw2
      FROM duels
      WHERE source_type = 'ccl'
        AND upper(trim(tournament_id)) = upper(trim(?))
        AND stage IN (${league.stages.map(() => "?").join(", ")})
        AND deleted_at IS NULL
        AND COALESCE(is_test, 0) = 0
        AND lower(COALESCE(trim(status), '')) NOT IN ('draft', 'cancelled')
      ORDER BY time_utc IS NULL, time_utc, id
    `,
    [league.tournament_id, ...league.stages]
  );
  const games = rows.length
    ? await dbAll(
      db,
      `SELECT duel_id, player_1_score, player_2_score FROM games
       WHERE deleted_at IS NULL AND player_1_score IS NOT NULL AND player_2_score IS NOT NULL
         AND duel_id IN (SELECT id FROM duels WHERE source_type = 'ccl' AND upper(trim(tournament_id)) = upper(trim(?)))
       ORDER BY duel_id, game_number`,
      [league.tournament_id]
    )
    : [];
  const gamesOf = new Map();
  for (const game of games) {
    if (!gamesOf.has(game.duel_id)) gamesOf.set(game.duel_id, []);
    gamesOf.get(game.duel_id).push([Number(game.player_1_score), Number(game.player_2_score)]);
  }
  return rows.map(({ proposed_time_status: _status, ...row }) => ({
    ...row,
    proposed_time_utc: activeProposal({ proposed_time_utc: row.proposed_time_utc, proposed_time_status: _status }),
    games: gamesOf.get(row.id) || [],
  }));
}

// slot key → { price, previous }: today's price and the one before it.
async function loadPrices(db, leagueId, at) {
  const rows = await dbAll(
    db,
    `SELECT slot_id, price, effective_from FROM fantasy_prices
     WHERE upper(trim(league_id)) = upper(trim(?)) AND effective_from <= ? ORDER BY effective_from`,
    [leagueId, at]
  );
  const prices = new Map();
  for (const row of rows) {
    const key = idKey(row.slot_id);
    prices.set(key, { price: Number(row.price), previous: prices.get(key)?.price ?? null, since: row.effective_from });
  }
  return prices;
}

export const loadRounds = (db, leagueId) => dbAll(
  db,
  "SELECT * FROM fantasy_rounds WHERE upper(trim(league_id)) = upper(trim(?)) ORDER BY number",
  [leagueId]
);

// Everything the routes need, loaded once. Teams come with their stints, cards, moves, state and points.
export async function loadSeason(db, league, now) {
  const nowMs = now.getTime();
  const [rounds, slots, rawMatches, prices, associations, labels, teams, stints, cards, moves] = await Promise.all([
    loadRounds(db, league.id),
    loadLeagueSlots(db, league),
    loadMatches(db, league, nowMs),
    loadPrices(db, league.id, now.toISOString()),
    loadAssociationsById(db),
    league.is_test ? new Map() : loadMainStageLabels(db, league.tournament_id),
    dbAll(
      db,
      `SELECT t.*, p.bga_nickname, u.picture, l.updated_at AS logo_updated_at
       FROM fantasy_teams t
       LEFT JOIN users u ON u.id = t.user_id
       LEFT JOIN profiles p ON p.id = u.bga_id AND p.deleted_at IS NULL
       LEFT JOIN fantasy_logos l ON l.team_id = t.id
       WHERE upper(trim(t.league_id)) = upper(trim(?)) ORDER BY t.id`,
      [league.id]
    ),
    ...["fantasy_stints", "fantasy_cards", "fantasy_moves"].map((table) => dbAll(
      db,
      `SELECT x.* FROM ${table} x JOIN fantasy_teams t ON t.id = x.team_id
       WHERE upper(trim(t.league_id)) = upper(trim(?)) ORDER BY x.id`,
      [league.id]
    )),
  ]);
  const matches = rawMatches.map((match) => ({ ...match, round: roundOfMatch(match, rounds) }));
  const index = indexMatches(matches);
  const status = getFantasyStatus(league, now);
  const over = rounds.length > 0 && nowMs >= timeOf(rounds.at(-1).ends_at);
  const season = {
    league, now: nowMs, status, over, rounds, slots, matches, index, prices, associations, labels,
    round: currentRound(rounds, nowMs),
    window: over ? null : openWindow(rounds, nowMs),
    // Before the main deadline teams are built; after it they change by transfers only.
    building: status === "open" || status === "upcoming",
    revealed: status !== "upcoming" && nowMs >= timeOf(league.reveal_at || league.main_deadline),
    slotByKey: new Map(slots.map((slot) => [idKey(slot.slot_id), slot])),
    slotByPlayer: new Map(slots.map((slot) => [text(slot.player_id), slot])),
  };
  const group = (rows) => {
    const map = new Map();
    for (const row of rows) map.set(row.team_id, [...(map.get(row.team_id) || []), row]);
    return map;
  };
  const stintsOf = group(stints.map((stint) => ({ ...stint, skip_rounds: parseList(stint.skip_rounds) })));
  const cardsOf = group(cards);
  const movesOf = group(moves);
  season.teams = teams.map((team) => describeTeam(season, team, {
    stints: stintsOf.get(team.id) || [], cards: cardsOf.get(team.id) || [], moves: movesOf.get(team.id) || [],
  }));
  return season;
}

// - complete / draft: before the main deadline, or a late team before Commit;
// - locked: a full team from before the deadline; committed: a late team after Commit. Only these two score.
function describeTeam(season, team, { stints, cards, moves }) {
  // Before the main deadline a player replaced in the CCL draw list leaves the team, and the credits come back.
  // Once the player has a round 1 match behind them, only a transfer can replace them.
  const gone = season.building
    ? stints.filter((stint) => text(season.slotByKey.get(idKey(stint.slot_id))?.player_id) !== text(stint.player_id)
      && !hasStarted(matchOf(season.index, stint.player_id, 1), season.now))
    : [];
  const own = stints.filter((stint) => !gone.includes(stint));
  const roster = own.filter(isOpen).sort((a, b) => b.price_in - a.price_in || a.id - b.id);
  const full = roster.length === season.league.team_size;
  let state = "draft";
  if (team.deactivated_at) state = "deactivated";
  else if (team.entry_type === "late" && team.locked_at) state = "committed";
  else if (team.entry_type === "main" && full) state = season.building ? "complete" : "locked";
  else if (season.over) state = "not_entered";
  const plays = state === "locked" || state === "committed";
  const active = liveCards(cards, own, season.matches);
  const score = plays || state === "complete"
    ? scoreTeam({ stints: own, cards: active, index: season.index, rounds: season.rounds, now: season.now })
    : null;
  const paid = roster.reduce((sum, stint) => sum + halves(stint.price_in), 0) / 2;
  return {
    team,
    state,
    plays,
    stints: own,
    withdrawn: gone,
    roster,
    cards: active,
    all_cards: cards,
    moves,
    score,
    bank: team.bank === null || team.bank === undefined ? season.league.budget - paid : Number(team.bank),
    wildcard_used: moves.some((move) => move.kind === "wildcard"),
  };
}

const priceOf = (season, stint) => season.prices.get(idKey(stint.slot_id))?.price ?? Number(stint.price_in);
const sumHalves = (values) => values.reduce((sum, value) => sum + halves(value), 0) / 2;

// ---- Views

const pictureUrl = (team) => (team.logo_updated_at ? `/public/fantasy/logos/${team.id}.webp?v=${Date.parse(team.logo_updated_at) || 0}` : null);

function logoView(team) {
  if (team.logo_kind === "google" && team.picture) return { kind: "image", url: team.picture };
  if (team.logo_kind === "upload" && team.logo_updated_at) return { kind: "image", url: pictureUrl(team) };
  if (team.logo_kind !== "google" && team.logo_kind !== "upload" && isSetLogo(team.logo_index)) return { kind: "set", index: team.logo_index };
  // All our logos are taken, or the Google photo is gone.
  return { kind: "letter", letter: [...text(team.team_name)][0]?.toUpperCase() || "?" };
}

const stintView = (row) => ({
  slot_id: row.stint.slot_id,
  player_id: row.stint.player_id,
  price_in: Number(row.stint.price_in),
  from_round: row.stint.from_round,
  to_round: row.stint.to_round,
  skip_rounds: row.stint.skip_rounds,
  cells: row.cells,
  total: row.total,
});

const cardView = (card) => ({ duel_id: card.duel_id, player_id: card.player_id, multiplier: Number(card.multiplier) });

function teamView(season, entry) {
  const { team, moves } = entry;
  const rows = entry.score?.rows || entry.stints.map((stint) => ({ stint, cells: {}, total: 0 }));
  const usedWindow = season.window && moves.some((move) => move.round === season.window.number);
  return {
    id: team.id,
    team_name: team.team_name,
    state: entry.state,
    entry_type: team.entry_type,
    committed_at: team.locked_at || null,
    claimed_bga_nickname: team.claimed_bga_nickname || null,
    deactivation_reason: team.deactivated_at ? team.deactivation_reason || null : null,
    logo: logoView(team),
    logo_kind: team.logo_kind || "set",
    // The uploaded picture, also while the team has another logo.
    uploaded_picture: pictureUrl(team),
    bank: entry.bank,
    roster: entry.roster.map((stint) => ({ slot_id: stint.slot_id, player_id: stint.player_id, price_in: Number(stint.price_in) })),
    withdrawn: entry.withdrawn.map((stint) => stint.player_id),
    stints: rows.map(stintView),
    by_round: entry.score?.by_round || {},
    total: entry.score?.total || 0,
    cards: entry.cards.map(cardView),
    cards_left: UNDERDOG_CARDS - entry.cards.length,
    wildcard_used: entry.wildcard_used,
    transfer_used: Boolean(usedWindow),
    moves: moves.map((move) => ({
      kind: move.kind, round: move.round, made_at: move.made_at, out: parseList(move.players_out), in: parseList(move.players_in),
    })),
  };
}

// The owner in public answers: BGA nicknames only, never account names or emails.
const publicOwner = (team) => ({
  owner: text(team.bga_nickname) || text(team.claimed_bga_nickname) || null,
  owner_verified: Boolean(text(team.bga_nickname)),
});

// Out of the playoffs: lost there with nothing left to play, or not among the players of the Round of 16 (which
// starts with the players who had a bye).
function eliminatedPlayers(season) {
  const playoffs = season.matches.filter((match) => match.stage === "Playoffs");
  const out = new Set();
  if (!playoffs.length) return out;
  const ids = (match) => [text(match.player_1_id), text(match.player_2_id)].filter(Boolean);
  const inPlayoffs = new Set(playoffs.flatMap(ids));
  const toPlay = new Set(playoffs.filter((match) => matchState(match, season.now) !== "done").flatMap(ids));
  const lost = new Set(playoffs.filter((match) => matchState(match, season.now) === "done")
    .map((match) => text(Number(match.dw1) < Number(match.dw2) ? match.player_1_id : match.player_2_id)));
  const names = playoffs.filter((match) => season.rounds.find((round) => round.number === match.round)?.stage_round === 2);
  const complete = new Set(names.flatMap(ids)).size >= 8;
  for (const slot of season.slots) {
    const id = text(slot.player_id);
    if (toPlay.has(id)) continue;
    if (lost.has(id) || (complete && !inPlayoffs.has(id))) out.add(id);
  }
  return out;
}

async function playersView(db, season) {
  const out = eliminatedPlayers(season);
  const totals = new Map();
  for (const slot of season.slots) {
    const { total } = scoreTeam({
      stints: [{ player_id: slot.player_id, from_round: 1, to_round: null, skip_rounds: [] }],
      cards: [], index: season.index, rounds: season.rounds, now: season.now,
    });
    totals.set(idKey(slot.slot_id), total);
  }
  const picked = new Map();
  for (const entry of season.teams.filter((item) => (season.building ? item.state !== "deactivated" : item.plays))) {
    for (const stint of entry.roster) picked.set(text(stint.player_id), (picked.get(text(stint.player_id)) || 0) + 1);
  }
  const elo = (value) => (value === null || value === undefined ? null : Math.round(Number(value)));
  const players = season.slots.map((slot) => {
    const association = season.associations.get(idKey(slot.association_id)) || null;
    const price = season.prices.get(idKey(slot.slot_id));
    return {
      slot_id: slot.slot_id,
      player_id: text(slot.player_id),
      nickname: slot.bga_nickname || slot.profile_name || slot.player_id,
      stage: season.labels.get(text(slot.player_id)) || null,
      country: association?.name || null,
      flag: association?.flag || null,
      elo: elo(slot.gg_elo),
      price: price?.price ?? null,
      // The change since the price before, once the season is on.
      price_change: price && price.previous !== null && price.since > season.league.main_deadline
        ? (halves(price.price) - halves(price.previous)) / 2 : 0,
      points: totals.get(idKey(slot.slot_id)) || 0,
      picked_by: picked.get(text(slot.player_id)) || 0,
      out: out.has(text(slot.player_id)),
    };
  });
  // Players of matches or teams who are not in the list any more: only their names are needed.
  const known = new Set(players.map((player) => player.player_id));
  const missing = [...new Set([
    ...season.matches.flatMap((match) => [match.player_1_id, match.player_2_id]),
    ...season.teams.flatMap((entry) => [...entry.stints, ...entry.withdrawn].map((stint) => stint.player_id)),
  ].map(text))].filter((id) => id && !known.has(id));
  for (const id of missing) {
    const profile = await dbGet(db, "SELECT bga_nickname, name, gg_elo FROM profiles WHERE trim(id) = ?", [id]);
    players.push({
      slot_id: null, player_id: id, nickname: profile?.bga_nickname || profile?.name || id, stage: null, country: null,
      flag: null, elo: elo(profile?.gg_elo), price: null, price_change: 0, points: 0, picked_by: 0, out: true, former: true,
    });
  }
  return players;
}

const matchView = (season) => (match) => ({
  id: match.id,
  round: match.round,
  stage: match.stage,
  name: text(match.round_name) || null,
  format: text(match.duel_format) || "Bo3",
  p1: text(match.player_1_id),
  p2: text(match.player_2_id),
  time_utc: match.time_utc || null,
  proposed_time_utc: match.time_utc ? null : match.proposed_time_utc || null,
  state: matchState(match, season.now),
  ...(matchState(match, season.now) === "done"
    ? { dw1: Number(match.dw1), dw2: Number(match.dw2), games: match.games || [], forfeit: match.result_type === "forfeit" }
    : {}),
});

const roundView = ({ league_id: _league, ...round }) => round;

// Every team that was created, drafts too, from the first to the last (loadSeason orders them by id).
const createdTeams = (season) => season.teams.filter((entry) => entry.state !== "deactivated");

function leaderboardRows(season) {
  return rankSeasonTeams(season.teams.filter((entry) => entry.plays).map((entry) => ({
    team_id: entry.team.id,
    team_name: entry.team.team_name,
    ...publicOwner(entry.team),
    logo: logoView(entry.team),
    late: entry.team.entry_type === "late",
    points: entry.score.total,
    round_points: entry.score.by_round[season.round] || 0,
    players: entry.roster.map((stint) => stint.player_id),
    cards_left: UNDERDOG_CARDS - entry.cards.length,
    wildcard_used: entry.wildcard_used,
  })));
}

// ---- Routes

export function registerFantasySeasonRoutes(app, {
  db,
  requireAuthenticated = (req, res, next) => (
    req.user ? next() : res.status(401).json({ ok: false, message: "Unauthorized" })
  ),
  requireTrustedJsonRequest = (_req, _res, next) => next(),
  getAuditActor = () => ({}),
  logAuditEvent = null,
  logger = console,
  now = () => new Date(),
  // GG Elo before July 2026 for the starting prices; replaced in tests.
  priceHistory = undefined,
  // The uploaded logo as a square WebP; replaced in tests.
  resizeLogo = async (buffer) => {
    const { default: sharp } = await import("sharp");
    return sharp(buffer, { limitInputPixels: 4000000 }).resize(LOGO_SIZE, LOGO_SIZE, { fit: "cover" }).webp({ quality: 82 }).toBuffer();
  },
}) {
  if (!app || !db) throw new Error("app and db are required");

  const clockOf = (league) => new Date(now().getTime() + (league.is_test ? Number(league.clock_offset_ms) || 0 : 0));

  const fail = (res, error, failureMessage) => {
    const status = Number(error?.status) || 500;
    if (status >= 500) logger.error?.(failureMessage, error);
    return res.status(status).json({ ok: false, message: status >= 500 ? failureMessage : error.message, ...(error?.extra || {}) });
  };

  // Runs the handler for a main stage league; any other league goes on to fantasy.js. A test league does not
  // exist for anyone but its admins.
  const forSeason = (failureMessage, handler) => async (req, res, next) => {
    try {
      const league = await loadLeague(db, req.params.leagueId);
      if (!league || !isMainStageLeague(league)) {
        if (typeof next === "function") return next();
        throw requestError(404, "Fantasy league not found");
      }
      if (league.is_test && !(await hasFantasyLeagueAccess(db, req.user, league.id))) {
        throw requestError(404, "Fantasy league not found");
      }
      return await handler(req, res, league);
    } catch (error) {
      return fail(res, error, failureMessage);
    }
  };
  const admin = (handler) => async (req, res, league) => {
    if (!(await hasFantasyLeagueAccess(db, req.user, league.id))) throw requestError(403, "Forbidden");
    return handler(req, res, league);
  };

  const audit = (req, entry) => {
    if (typeof logAuditEvent === "function") logAuditEvent({ ...getAuditActor(req.user), ...entry }, () => {});
  };
  const auditTeam = (req, league, teamId, event, changes) => audit(req, {
    event_type: `fantasy_team.${event}`,
    entity_type: "fantasy_team",
    action: "update",
    record_id: String(teamId),
    changes,
    metadata: { league_id: league.id },
  });

  // Moves run one after another: the server has one database connection, and a transaction must not meet another.
  let queue = Promise.resolve();
  const serial = (work) => {
    const result = queue.then(work, work);
    queue = result.catch(() => {});
    return result;
  };

  // Runs a change of the viewer's team on fresh data. work checks the rules and returns a function with the writes:
  // only the writes run in a transaction, because a refusal inside one would also roll back whatever other
  // requests wrote on the same connection meanwhile.
  const change = (req, league, work) => serial(async () => {
    const accountId = userId(req.user);
    if (accountId === null) throw requestError(401, "Unauthorized");
    const season = await loadSeason(db, league, clockOf(league));
    const mine = season.teams.find((entry) => Number(entry.team.user_id) === accountId) || null;
    if (mine?.state === "deactivated") throw requestError(409, DEACTIVATED_MESSAGE);
    const write = await work({ season, mine, accountId, at: new Date(season.now).toISOString() });
    await inTransaction(db, write);
  });

  const stateBody = async (req, league) => {
    const season = await loadSeason(db, league, clockOf(league));
    const accountId = userId(req.user);
    const mine = accountId === null ? null : season.teams.find((entry) => Number(entry.team.user_id) === accountId) || null;
    const board = season.revealed && mine?.plays ? leaderboardRows(season) : null;
    const next = nextWindow(season.rounds, season.now);
    const minPrice = Math.min(...season.slots.map((slot) => season.prices.get(idKey(slot.slot_id))?.price ?? Infinity));
    return {
      ok: true,
      server_now: new Date(season.now).toISOString(),
      league: {
        ...leagueView(league, season.status),
        building: season.building, over: season.over, revealed: season.revealed, is_test: Boolean(league.is_test),
      },
      rounds: season.rounds.map(roundView),
      round: season.round,
      window: season.window?.number ?? null,
      next_window: season.over ? null : next?.number ?? null,
      // Only for pages opened before 28 Dec 2026: now the page itself counts what to keep back.
      min_price: Number.isFinite(minPrice) ? minPrice : 0,
      players: await playersView(db, season),
      matches: season.matches.filter((match) => match.round && match.player_1_id && match.player_2_id).map(matchView(season)),
      // Shown until the reveal, above the created teams.
      teams_in_game: createdTeams(season).length,
      viewer: {
        authenticated: Boolean(req.user),
        name: req.user ? ownerName(req.user) : null,
        bga_linked: req.user ? hasLinkedBga(req.user) : false,
        picture: accountId === null ? null
          : text((await dbGet(db, "SELECT picture FROM users WHERE id = ?", [accountId]))?.picture) || null,
        admin: await hasFantasyLeagueAccess(db, req.user, league.id),
        test_league: await testLeagueFor(req.user, league),
        team: mine ? teamView(season, mine) : null,
        place: board?.find((row) => Number(row.team_id) === Number(mine.team.id))?.place ?? null,
        teams: board?.length ?? null,
      },
    };
  };
  const testLeagueFor = async (user, league) => {
    if (league.is_test || !user) return null;
    const row = await dbGet(db, "SELECT id FROM fantasy_leagues WHERE is_test = 1 AND tournament_id = ? ORDER BY id LIMIT 1", [league.tournament_id]);
    return row && (await hasFantasyLeagueAccess(db, user, row.id)) ? row.id : null;
  };
  const answer = async (req, res, league) => res.json(await stateBody(req, league));

  // ---- Public

  app.get("/public/fantasy/:leagueId/season", forSeason("Failed to load Fantasy", answer));

  app.get("/public/fantasy/:leagueId/season/leaderboard", forSeason("Failed to load the leaderboard", async (req, res, league) => {
    const season = await loadSeason(db, league, clockOf(league));
    if (!season.revealed) {
      // Until the reveal only the names and logos of the teams, drafts too: nothing about the players, the owner
      // or the points.
      const created = createdTeams(season).map(({ team }) => ({ team_name: team.team_name, logo: logoView(team) }));
      return res.json({ ok: true, available: false, reveal_at: league.reveal_at, created, teams: [] });
    }
    const accountId = userId(req.user);
    const mine = accountId === null ? null : season.teams.find((entry) => entry.plays && Number(entry.team.user_id) === accountId);
    return res.json({ ok: true, available: true, round: season.round, my_team_id: mine?.team.id ?? null, teams: leaderboardRows(season) });
  }));

  // A team opened in the leaderboard. Before the reveal it cannot be opened: only its name and logo are known.
  app.get("/public/fantasy/:leagueId/season/teams/:teamId", forSeason("Failed to load the team", async (req, res, league) => {
    const season = await loadSeason(db, league, clockOf(league));
    const entry = season.revealed ? season.teams.find((item) => item.plays && Number(item.team.id) === Number(req.params.teamId)) : null;
    if (!entry) throw requestError(404, "Team not found");
    // Rounds ahead stay private: a rival's cards on later matches are not shown.
    const rows = entry.score.rows.map(stintView).map((row) => ({
      ...row,
      cells: Object.fromEntries(Object.entries(row.cells).filter(([number]) => Number(number) <= season.round)),
    }));
    return res.json({ ok: true, team: { id: entry.team.id, team_name: entry.team.team_name, stints: rows, by_round: entry.score.by_round, total: entry.score.total } });
  }));

  app.get("/public/fantasy/logos/:file", async (req, res) => {
    try {
      const row = await dbGet(db, "SELECT image FROM fantasy_logos WHERE team_id = ?", [Number.parseInt(req.params.file, 10) || 0]);
      if (!row) return res.status(404).json({ ok: false, message: "Logo not found" });
      res.set({ "Content-Type": "image/webp", "Cache-Control": "public, max-age=31536000, immutable", "X-Content-Type-Options": "nosniff" });
      return res.send(row.image);
    } catch (error) {
      return fail(res, error, "Failed to load the logo");
    }
  });

  // Our logos, the same for every league. Browsers keep them for a week; the page adds a version to the address.
  app.get("/public/fantasy/logo-set/:file", async (req, res) => {
    const [, number] = /^(\d{2})\.svg$/.exec(req.params.file) || [];
    if (!number) return res.status(404).json({ ok: false, message: "Logo not found" });
    try {
      const image = await readFile(new URL(`./fantasy-logos/${number}.svg`, import.meta.url));
      res.set({ "Content-Type": "image/svg+xml", "Cache-Control": "public, max-age=604800", "X-Content-Type-Options": "nosniff" });
      return res.send(image);
    } catch (error) {
      return fail(res, error, "Failed to load the logo");
    }
  });

  // ---- The old page knows only the trial rules: for a main stage league it can read the players, nothing else.
  app.get("/public/fantasy/:leagueId", async (req, res, next) => {
    try {
      const league = await loadLeague(db, req.params.leagueId);
      if (!league?.is_test) return next();
      throw requestError(404, "Fantasy league not found");
    } catch (error) {
      return fail(res, error, "Failed to load Fantasy");
    }
  });
  app.get("/public/fantasy/:leagueId/leaderboard", forSeason("Failed to load the leaderboard", async (_req, res, league) => res.json({
    ok: true, league: leagueView(league, getFantasyStatus(league, clockOf(league))), available: false, opens_at: league.reveal_at, teams: [],
  })));
  app.get("/public/fantasy/:leagueId/teams/:teamId", forSeason("Failed to load the team", async () => {
    throw requestError(404, "Team not found");
  }));
  const moved = forSeason("Failed to save the team", async () => {
    throw requestError(409, "This league has a new page. Reload it to manage your team");
  });
  app.put("/fantasy/:leagueId/team", requireAuthenticated, moved);
  app.delete("/fantasy/:leagueId/team", requireAuthenticated, moved);
  app.post("/fantasy/:leagueId/team/commit", requireAuthenticated, moved);
  app.patch("/fantasy/:leagueId/team/name", requireAuthenticated, moved);

  // ---- Building a team

  const insertStint = (teamId, stint) => dbRun(
    db,
    `INSERT INTO fantasy_stints (team_id, slot_id, player_id, price_in, joined_at, from_round, skip_rounds)
     VALUES (?, ?, ?, ?, ?, ?, ?)`,
    [teamId, stint.slot_id, text(stint.player_id), stint.price, stint.at, stint.from_round, JSON.stringify(stint.skip_rounds)]
  );
  // The shared table keeps the players in the team now.
  const syncRoster = async (teamId) => {
    await dbRun(db, "DELETE FROM fantasy_team_players WHERE team_id = ?", [teamId]);
    await dbRun(
      db,
      `INSERT INTO fantasy_team_players (team_id, slot_id, price_at_pick, picked_at)
       SELECT team_id, slot_id, price_in, joined_at FROM fantasy_stints WHERE team_id = ? AND to_round IS NULL`,
      [teamId]
    );
  };
  const returnCards = async (cards, at) => {
    for (const card of cards) await dbRun(db, "UPDATE fantasy_cards SET returned_at = ? WHERE id = ?", [at, card.id]);
  };
  const poolSlot = (season, slotId) => {
    const slot = season.slotByKey.get(idKey(slotId));
    const price = season.prices.get(idKey(slotId))?.price ?? null;
    if (!slot || price === null) throw requestError(400, `Player not available: ${slot?.bga_nickname || slotId}`);
    return { slot, price };
  };

  // ---- Logos

  const readPicture = async (value) => {
    const match = /^data:image\/(png|jpeg|webp);base64,([A-Za-z0-9+/=]+)$/.exec(String(value || ""));
    const buffer = match ? Buffer.from(match[2], "base64") : null;
    if (!buffer?.length) throw requestError(400, "Choose a JPG, PNG or WebP picture");
    if (buffer.length > LOGO_MAX_BYTES) throw requestError(400, "The picture is too large");
    try {
      return await resizeLogo(buffer);
    } catch (_error) {
      throw requestError(400, "This picture could not be opened. Choose another one");
    }
  };

  // body.logo: { kind: "set", index }, { kind: "google" } or { kind: "upload", image }; without image the picture
  // uploaded before stays. Returns null when there is none.
  const readLogo = async (body) => {
    const logo = body?.logo && typeof body.logo === "object" ? body.logo : null;
    if (!logo) return null;
    if (!["set", "google", "upload"].includes(logo.kind)) throw requestError(400, "Unknown logo");
    const index = logo.kind === "set" ? Number(logo.index ?? -1) : null;
    if (logo.kind === "set" && !isSetLogo(index)) throw requestError(400, "Unknown logo");
    return { kind: logo.kind, index, image: logo.kind === "upload" && logo.image ? await readPicture(logo.image) : null };
  };
  const checkLogo = (logo, season, mine) => {
    if (logo?.kind === "upload" && !logo.image && !mine?.team.logo_updated_at) throw requestError(400, "Choose a picture");
    const holder = logo?.kind === "set" && season.teams.find(({ team }) => (team.logo_kind || "set") === "set" && team.logo_index === logo.index);
    if (holder && holder !== mine) throw requestError(409, "Another team has just taken this logo. Choose another one", { logo_taken: true });
  };
  // With a Google photo or an own picture the team gives its place in our set back. A team has one uploaded picture
  // at most: a new one replaces it; with another kind of logo it stays, so the team can come back to it.
  const writeLogo = async (teamId, logo) => {
    await dbRun(db, "UPDATE fantasy_teams SET logo_kind = ?, logo_index = ? WHERE id = ?", [logo.kind, logo.index, teamId]);
    if (!logo.image) return;
    // The wall clock, not the league's: it makes the address of the picture new.
    await dbRun(
      db,
      `INSERT INTO fantasy_logos (team_id, image, updated_at) VALUES (?, ?, ?)
       ON CONFLICT (team_id) DO UPDATE SET image = excluded.image, updated_at = excluded.updated_at`,
      [teamId, logo.image, now().toISOString()]
    );
  };
  const randomLogo = (season) => ({ kind: "set", index: freeLogos(season.teams.map(({ team }) => team))[0] ?? null });

  // Before the main deadline: Save, as often as wanted; a player whose first match has started can neither leave
  // nor join. After it: Save keeps a late draft, Commit puts it in the game for good.
  const saveTeam = (req, league, { commit, sentLogo }) => change(req, league, async ({ season, mine, accountId, at }) => {
    if (season.over) throw requestError(409, "The season is over");
    if (commit && season.building) throw requestError(409, "Until the main deadline a full team enters the game by itself");
    if (mine?.plays) throw requestError(409, "Your team is in the game: change it with a transfer");
    const input = normalizeTeamInput(req.body, league);
    if (input.error) throw requestError(400, input.error);
    const { team_name: teamName, slot_ids: slotIds, bga_nickname: sentNickname } = input.value;
    if (season.status === "upcoming" && slotIds.length) throw requestError(409, "Team building has not started yet");
    if (commit && slotIds.length !== league.team_size) throw requestError(400, `Pick ${league.team_size} players before you confirm the team`);
    const nickname = claimedNicknameFor(req.user, sentNickname, mine?.team);

    const roster = mine?.roster || [];
    const kept = new Map(season.building ? roster.map((stint) => [idKey(stint.slot_id), stint]) : []);
    const picks = slotIds.map((slotId) => {
      const { slot, price } = poolSlot(season, slotId);
      const old = kept.get(idKey(slotId));
      return { slot_id: slot.slot_id, player_id: text(slot.player_id), price: old ? Number(old.price_in) : price, at: old?.joined_at || at };
    });
    if (season.building) {
      const wanted = new Set(picks.map((pick) => pick.player_id));
      const had = new Set(roster.map((stint) => text(stint.player_id)));
      const locked = [...new Set([...wanted, ...had])]
        .filter((id) => wanted.has(id) !== had.has(id))
        .find((id) => hasStarted(matchOf(season.index, id, 1), season.now));
      if (locked) {
        const name = season.slotByPlayer.get(locked)?.bga_nickname || locked;
        throw requestError(409, `${name} is locked: the round 1 match has started`, { reload: true });
      }
    }
    const cost = sumHalves(picks.map((pick) => pick.price));
    if (halves(cost) > halves(league.budget)) throw requestError(400, `The team costs ${cost}, over the budget of ${league.budget}`);

    // A new team without a chosen logo gets a free one.
    const logo = mine ? null : sentLogo || randomLogo(season);
    checkLogo(logo, season, mine);

    const entryType = season.building ? "main" : "late";
    const lockedAt = commit ? at : null;
    return async () => {
      let teamId = mine?.team.id;
      if (mine) {
        await dbRun(
          db,
          `UPDATE fantasy_teams SET team_name = ?, entry_type = ?, locked_at = ?, scoring_from = ?, claimed_bga_nickname = ?,
             bank = NULL, updated_at = ? WHERE id = ?`,
          [teamName, entryType, lockedAt, lockedAt, nickname, at, teamId]
        );
        await dbRun(db, "DELETE FROM fantasy_stints WHERE team_id = ?", [teamId]);
      } else {
        try {
          teamId = (await dbRun(
            db,
            `INSERT INTO fantasy_teams (league_id, user_id, team_name, entry_type, locked_at, scoring_from, claimed_bga_nickname, created_at, updated_at)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
            [league.id, accountId, teamName, entryType, lockedAt, lockedAt, nickname, at, at]
          )).lastID;
        } catch (error) {
          if (isUniqueViolation(error)) throw requestError(409, "You already have a team; reload the page");
          throw error;
        }
        await writeLogo(teamId, logo);
      }
      for (const pick of picks) {
        const rounds = season.building ? { from_round: 1, skip_rounds: [] } : lateStint(pick.player_id, season);
        await insertStint(teamId, { ...pick, ...rounds });
      }
      await syncRoster(teamId);
      // Cards of players who left come back; a team that did not make the deadline starts with all three.
      const stay = new Set(picks.map((pick) => pick.player_id));
      await returnCards((mine?.all_cards || []).filter((card) => !card.returned_at && (!season.building || !stay.has(text(card.player_id)))), at);
      auditTeam(req, league, teamId, commit ? "committed" : "saved", {
        team_name: { new: teamName }, slot_ids: { new: picks.map((pick) => pick.slot_id) },
      });
    };
  });

  app.put("/fantasy/:leagueId/season/team", requireAuthenticated, requireTrustedJsonRequest, forSeason("Failed to save the team", async (req, res, league) => {
    await saveTeam(req, league, { commit: false, sentLogo: await readLogo(req.body) });
    return answer(req, res, league);
  }));
  app.post("/fantasy/:leagueId/season/team/commit", requireAuthenticated, requireTrustedJsonRequest, forSeason("Failed to confirm the team", async (req, res, league) => {
    await saveTeam(req, league, { commit: true, sentLogo: await readLogo(req.body) });
    return answer(req, res, league);
  }));

  // ---- Name and logo, at any time

  app.put("/fantasy/:leagueId/season/brand", requireAuthenticated, requireTrustedJsonRequest, forSeason("Failed to save the name and logo", async (req, res, league) => {
    const name = text(req.body?.team_name);
    if (!name) throw requestError(400, "Enter a team name");
    if (name.length > TEAM_NAME_MAX) throw requestError(400, `Team name must be at most ${TEAM_NAME_MAX} characters`);
    const logo = await readLogo(req.body);
    await change(req, league, async ({ season, mine }) => {
      if (!mine) throw requestError(404, "Save your team first");
      const { id } = mine.team;
      checkLogo(logo, season, mine);
      return async () => {
        await dbRun(db, "UPDATE fantasy_teams SET team_name = ? WHERE id = ?", [name, id]);
        if (logo) await writeLogo(id, logo);
        auditTeam(req, league, id, "branded", { team_name: { old: mine.team.team_name, new: name }, ...(logo ? { logo: { new: logo.kind } } : {}) });
      };
    });
    return answer(req, res, league);
  }));

  // What the page offers: 12 random logos nobody has, the team's own one first.
  app.get("/fantasy/:leagueId/season/logos", requireAuthenticated, forSeason("Failed to load the logos", async (req, res, league) => {
    const teams = await dbAll(db, "SELECT user_id, logo_kind, logo_index FROM fantasy_teams WHERE upper(trim(league_id)) = upper(trim(?))", [league.id]);
    const mine = teams.find((team) => Number(team.user_id) === userId(req.user));
    const own = mine && (mine.logo_kind || "set") === "set" && isSetLogo(mine.logo_index) ? [mine.logo_index] : [];
    return res.json({ ok: true, logos: [...own, ...freeLogos(teams)].slice(0, LOGO_CHOICE) });
  }));

  // ---- Transfers and the Wildcard

  const requireWindow = (season, mine) => {
    if (!mine?.plays) throw requestError(409, "Your team is not in the game yet");
    if (!season.window) throw requestError(409, "The transfer window is closed", { reload: true });
  };
  const closeStint = async (stint, toRound, price, at) => {
    // A player who never got a round in the team leaves no trace.
    if (toRound < stint.from_round) await dbRun(db, "DELETE FROM fantasy_stints WHERE id = ?", [stint.id]);
    else await dbRun(db, "UPDATE fantasy_stints SET to_round = ?, left_at = ?, price_out = ? WHERE id = ?", [toRound, at, price, stint.id]);
  };
  // Cards on matches still to play that will not count for the team any more.
  const cardsLosing = (season, mine, playerId, fromRound) => mine.cards.filter((card) => {
    const match = season.matches.find((item) => item.id === card.duel_id);
    return text(card.player_id) === text(playerId) && match.round >= fromRound && !hasStarted(match, season.now);
  });
  const recordMove = async (teamId, round, kind, out, entering, bank, at) => {
    try {
      await dbRun(
        db,
        "INSERT INTO fantasy_moves (team_id, round, kind, players_out, players_in, made_at) VALUES (?, ?, ?, ?, ?, ?)",
        [teamId, round, kind, JSON.stringify(out), JSON.stringify(entering), at]
      );
    } catch (error) {
      if (isUniqueViolation(error)) throw requestError(409, kind === "wildcard" ? "Your Wildcard is already used" : "You have already used the transfer of this window");
      throw error;
    }
    await dbRun(db, "UPDATE fantasy_teams SET bank = ?, updated_at = ? WHERE id = ?", [bank, at, teamId]);
    await syncRoster(teamId);
  };
  const NEEDS_ACK = "Something changed while you were choosing. Check the warnings and confirm again";

  app.post("/fantasy/:leagueId/season/transfer", requireAuthenticated, requireTrustedJsonRequest, forSeason("Failed to make the transfer", async (req, res, league) => {
    await change(req, league, async ({ season, mine, at }) => {
      requireWindow(season, mine);
      const round = season.window.number;
      if (mine.moves.some((move) => move.round === round)) throw requestError(409, "You have already used the transfer of this window");
      const out = mine.roster.find((stint) => idKey(stint.slot_id) === idKey(req.body?.out_slot_id));
      if (!out) throw requestError(400, "Choose a player of your team to replace");
      const { slot, price } = poolSlot(season, req.body?.in_slot_id);
      const inId = text(slot.player_id);
      if (mine.roster.some((stint) => text(stint.player_id) === inId)) throw requestError(400, "This player is already in your team");
      const priceOut = priceOf(season, out);
      const bankHalves = halves(mine.bank) + halves(priceOut) - halves(price);
      if (bankHalves < 0) throw requestError(400, `You can pay up to ${(halves(mine.bank) + halves(priceOut)) / 2}`);
      const plan = planTransfer({ stints: mine.stints, outId: out.player_id, inId, index: season.index, round, now: season.now });
      if (plan.needs_ack && req.body?.acknowledged !== true) throw requestError(409, NEEDS_ACK, { reload: true });

      return async () => {
        await returnCards(cardsLosing(season, mine, out.player_id, plan.out.to_round + 1), at);
        await closeStint(out, plan.out.to_round, priceOut, at);
        await insertStint(mine.team.id, { slot_id: slot.slot_id, player_id: inId, price, at, ...plan.in });
        await recordMove(
          mine.team.id, round, "transfer", [{ player_id: out.player_id, price: priceOut }], [{ player_id: inId, price }], bankHalves / 2, at
        );
        auditTeam(req, league, mine.team.id, "transfer", { player_id: { old: out.player_id, new: inId }, bank: { old: mine.bank, new: bankHalves / 2 } });
      };
    });
    return answer(req, res, league);
  }));

  app.post("/fantasy/:leagueId/season/wildcard", requireAuthenticated, requireTrustedJsonRequest, forSeason("Failed to play the Wildcard", async (req, res, league) => {
    await change(req, league, async ({ season, mine, at }) => {
      requireWindow(season, mine);
      if (mine.wildcard_used) throw requestError(409, "Your Wildcard is already used");
      const slotIds = Array.isArray(req.body?.slot_ids) ? req.body.slot_ids : [];
      if (new Set(slotIds.map(idKey)).size !== league.team_size || slotIds.length !== league.team_size) {
        throw requestError(400, `Choose ${league.team_size} players`);
      }
      const round = season.window.number;
      const picks = slotIds.map((slotId) => {
        // A slot given to another player in the draw list stands for the new one.
        const old = mine.roster.find((stint) => (
          idKey(stint.slot_id) === idKey(slotId) && text(season.slotByKey.get(idKey(slotId))?.player_id) === text(stint.player_id)
        ));
        if (old) return { slot_id: old.slot_id, player_id: text(old.player_id), price: priceOf(season, old) };
        const { slot, price } = poolSlot(season, slotId);
        return { slot_id: slot.slot_id, player_id: text(slot.player_id), price };
      });
      const worth = halves(mine.bank) + mine.roster.reduce((sum, stint) => sum + halves(priceOf(season, stint)), 0);
      const bankHalves = worth - picks.reduce((sum, pick) => sum + halves(pick.price), 0);
      if (bankHalves < 0) throw requestError(400, `The team is over your budget of ${worth / 2}`);
      const hold = (Array.isArray(req.body?.hold_slot_ids) ? req.body.hold_slot_ids : [])
        .map((slotId) => picks.find((pick) => idKey(pick.slot_id) === idKey(slotId))?.player_id || text(slotId));
      const plan = planWildcard({ stints: mine.stints, newIds: picks.map((pick) => pick.player_id), hold, index: season.index, round, now: season.now });
      if (plan.error) throw requestError(409, plan.error, { reload: true });
      if (plan.needs_ack && req.body?.acknowledged !== true) throw requestError(409, NEEDS_ACK, { reload: true });

      return async () => {
        for (const { stint, to_round: toRound } of plan.leaving) {
          await returnCards(cardsLosing(season, mine, stint.player_id, toRound + 1), at);
          await closeStint(stint, toRound, priceOf(season, stint), at);
        }
        for (const stint of plan.keep_skips) {
          await returnCards(cardsLosing(season, mine, stint.player_id, round).filter((card) => (
            season.matches.find((match) => match.id === card.duel_id).round === round
          )), at);
          await dbRun(db, "UPDATE fantasy_stints SET skip_rounds = ? WHERE id = ?", [JSON.stringify([...stint.skip_rounds, round]), stint.id]);
        }
        for (const entry of plan.entering) {
          await insertStint(mine.team.id, { ...picks.find((pick) => pick.player_id === entry.player_id), at, ...entry });
        }
        await recordMove(
          mine.team.id, round, "wildcard",
          plan.leaving.map(({ stint }) => ({ player_id: stint.player_id, price: priceOf(season, stint) })),
          plan.entering.map((entry) => ({ player_id: entry.player_id, price: picks.find((pick) => pick.player_id === entry.player_id).price })),
          bankHalves / 2, at
        );
        auditTeam(req, league, mine.team.id, "wildcard", {
          slot_ids: { old: mine.roster.map((stint) => stint.slot_id), new: picks.map((pick) => pick.slot_id) },
          no_points: { new: plan.waits }, bank: { old: mine.bank, new: bankHalves / 2 },
        });
      };
    });
    return answer(req, res, league);
  }));

  // ---- Underdog: { duel_id, player_id, play: true | false }

  app.post("/fantasy/:leagueId/season/underdog", requireAuthenticated, requireTrustedJsonRequest, forSeason("Failed to play the card", async (req, res, league) => {
    await change(req, league, async ({ season, mine, at }) => {
      if (!mine || !["complete", "locked", "committed"].includes(mine.state)) throw requestError(409, "Save a full team first");
      const match = season.matches.find((item) => item.id === text(req.body?.duel_id)) || null;
      const playerId = text(req.body?.player_id);
      if (!match || ![match.player_1_id, match.player_2_id].map(text).includes(playerId)) throw requestError(400, "Match not found");
      const card = mine.cards.find((item) => item.duel_id === match.id && text(item.player_id) === playerId);
      if (req.body?.play === false) {
        if (!card) throw requestError(409, "There is no card on this match", { reload: true });
        if (hasStarted(match, season.now)) throw requestError(409, "The match has already started: the card stays", { reload: true });
        return async () => {
          await returnCards([card], at);
          auditTeam(req, league, mine.team.id, "underdog_returned", { duel_id: { old: match.id } });
        };
      }
      if (card) throw requestError(409, "There is already a card on this match", { reload: true });
      if (mine.cards.length >= UNDERDOG_CARDS) throw requestError(409, "No Underdog cards left");
      const opponentId = text(match.player_1_id) === playerId ? match.player_2_id : match.player_1_id;
      // GG Elo as it is now; the page shows it rounded, so the gap is counted from the rounded values too.
      const eloOf = async (id) => {
        const value = (await dbGet(db, "SELECT gg_elo FROM profiles WHERE trim(id) = ?", [text(id)]))?.gg_elo;
        return value === null || value === undefined ? NaN : Math.round(Number(value));
      };
      const gap = (await eloOf(opponentId)) - (await eloOf(playerId));
      const problem = underdogProblem({ match, playerId, stints: mine.stints, gap, now: season.now });
      if (problem) throw requestError(409, problem, { reload: true });
      const multiplier = underdogMultiplier(gap);
      return async () => {
        // A card freed by a cancelled or forfeited match may still be stored as active on it.
        await returnCards(mine.all_cards.filter((item) => !item.returned_at && !mine.cards.includes(item)), at);
        await dbRun(
          db,
          "INSERT INTO fantasy_cards (team_id, duel_id, player_id, elo_gap, multiplier, played_at) VALUES (?, ?, ?, ?, ?, ?)",
          [mine.team.id, match.id, playerId, gap, multiplier, at]
        );
        auditTeam(req, league, mine.team.id, "underdog_played", { duel_id: { new: match.id }, player_id: { new: playerId }, multiplier: { new: multiplier } });
      };
    });
    return answer(req, res, league);
  }));

  // ---- League admins

  // The Teams section of the admin page, in the shape of fantasy.js, with former players too.
  // Until the reveal the admins do not get the players of a team either, nor its cost and bank.
  app.get("/fantasy/:leagueId/teams", requireAuthenticated, forSeason("Failed to load Fantasy teams", admin(async (_req, res, league) => {
    const season = await loadSeason(db, league, clockOf(league));
    const accounts = new Map((await dbAll(
      db,
      "SELECT u.id, u.name, u.email FROM users u JOIN fantasy_teams t ON t.user_id = u.id WHERE upper(trim(t.league_id)) = upper(trim(?))",
      [league.id]
    )).map((row) => [Number(row.id), row]));
    const names = new Map((await playersView(db, season)).map((player) => [player.player_id, player.nickname]));
    const counts = { total: season.teams.length, complete: 0, drafts: 0, late: 0, committed: 0, deactivated: 0 };
    const teams = season.teams.map((entry) => {
      const { team, state } = entry;
      if (entry.roster.length === league.team_size) counts.complete += 1;
      else counts.drafts += 1;
      if (team.entry_type === "late") counts.late += 1;
      if (state === "committed") counts.committed += 1;
      if (state === "deactivated") counts.deactivated += 1;
      const account = accounts.get(Number(team.user_id));
      const rows = entry.score?.rows || entry.stints.map((stint) => ({ stint, cells: {}, total: null }));
      return {
        team_id: team.id,
        team_name: team.team_name,
        user_id: team.user_id,
        owner: text(team.bga_nickname) || text(account?.name) || null,
        bga_nickname: team.bga_nickname || null,
        account_name: text(account?.name) || null,
        claimed_bga_nickname: team.bga_nickname ? null : text(team.claimed_bga_nickname) || null,
        email: text(account?.email) || null,
        entry_type: team.entry_type,
        state,
        deactivated_at: team.deactivated_at || null,
        deactivation_reason: team.deactivated_at ? team.deactivation_reason || null : null,
        deactivated_by: team.deactivated_at ? team.deactivated_by || null : null,
        saved_at: team.updated_at,
        locked_at: team.locked_at || (state === "locked" ? league.main_deadline : null),
        scoring_from: team.scoring_from || null,
        cost: season.revealed ? sumHalves(entry.roster.map((stint) => stint.price_in)) : null,
        bank: season.revealed ? entry.bank : null,
        cards_left: UNDERDOG_CARDS - entry.cards.length,
        wildcard_used: entry.wildcard_used,
        logo_kind: team.logo_kind || "set",
        points: entry.plays ? entry.score.total : null,
        players: !season.revealed ? [] : rows.map((row) => ({
          stint_id: row.stint.id,
          slot_id: row.stint.slot_id,
          player: names.get(text(row.stint.player_id)) || row.stint.player_id,
          stage: "Main",
          record_id: null,
          price_at_pick: Number(row.stint.price_in),
          points: entry.plays ? row.total : null,
          from_round: row.stint.from_round,
          to_round: row.stint.to_round,
          skip_rounds: row.stint.skip_rounds,
        })),
      };
    });
    return res.json({ ok: true, league: leagueView(league, season.status), revealed: season.revealed, counts, teams });
  })));

  // Difficult cases are decided by hand: a round of a player in a team counts or does not count.
  app.post("/fantasy/:leagueId/teams/:teamId/skip", requireAuthenticated, requireTrustedJsonRequest, forSeason("Failed to save", admin(async (req, res, league) => {
    const round = Number(req.body?.round);
    const reason = text(req.body?.reason);
    await serial(async () => {
      const row = await dbGet(
        db,
        `SELECT s.* FROM fantasy_stints s JOIN fantasy_teams t ON t.id = s.team_id
         WHERE s.id = ? AND t.id = ? AND upper(trim(t.league_id)) = upper(trim(?))`,
        [Number(req.body?.stint_id), Number(req.params.teamId), league.id]
      );
      if (!row) throw requestError(404, "Player not found in this team");
      const stint = { ...row, skip_rounds: parseList(row.skip_rounds) };
      if (!Number.isInteger(round) || !inRounds(stint, round)) throw requestError(400, "The player is not in the team in this round");
      const skip = req.body?.skip !== false;
      if (skip === !covers(stint, round)) throw requestError(409, "Nothing to change");
      const list = skip ? [...stint.skip_rounds, round] : stint.skip_rounds.filter((number) => number !== round);
      await dbRun(db, "UPDATE fantasy_stints SET skip_rounds = ? WHERE id = ?", [JSON.stringify(list), stint.id]);
      auditTeam(req, league, req.params.teamId, "round_skip", {
        skip_rounds: { old: stint.skip_rounds, new: list }, player_id: { new: stint.player_id }, reason: { new: reason || null },
      });
    });
    return res.json({ ok: true });
  })));

  app.post("/fantasy/:leagueId/teams/:teamId/logo-reset", requireAuthenticated, requireTrustedJsonRequest, forSeason("Failed to remove the logo", admin(async (req, res, league) => {
    const id = Number(req.params.teamId);
    await serial(async () => {
      const teams = await dbAll(db, "SELECT id, logo_kind, logo_index FROM fantasy_teams WHERE upper(trim(league_id)) = upper(trim(?))", [league.id]);
      const team = teams.find((row) => row.id === id);
      if (!team) throw requestError(404, "Team not found");
      if ((team.logo_kind || "set") === "set") return;
      await inTransaction(db, async () => {
        await writeLogo(id, { kind: "set", index: freeLogos(teams)[0] ?? null });
        await dbRun(db, "DELETE FROM fantasy_logos WHERE team_id = ?", [id]);
      });
    });
    auditTeam(req, league, id, "logo_reset", { logo: { new: "set" } });
    return res.json({ ok: true });
  })));

  app.get("/fantasy/:leagueId/rounds", requireAuthenticated, forSeason("Failed to load the rounds", admin(async (_req, res, league) => {
    const season = await loadSeason(db, league, clockOf(league));
    const lost = season.matches.filter((match) => !match.round);
    return res.json({
      ok: true,
      now: new Date(season.now).toISOString(),
      rounds: season.rounds.map((round) => ({ ...roundView(round), matches: season.matches.filter((match) => match.round === round.number).length })),
      // Matches whose round is not recognised score nothing until their round name or order is fixed.
      unmatched: lost.map((match) => ({ id: match.id, stage: match.stage, round_name: match.round_name || null })),
    });
  })));

  // Moves a round or its transfer window. The next round starts when this one ends, so ends_at follows by itself.
  app.patch("/fantasy/:leagueId/rounds/:number", requireAuthenticated, requireTrustedJsonRequest, forSeason("Failed to save the round", admin(async (req, res, league) => {
    const rounds = await loadRounds(db, league.id);
    const position = rounds.findIndex((round) => round.number === Number(req.params.number));
    if (position < 0) throw requestError(404, "Round not found");
    const old = rounds[position];
    const next = { ...old };
    for (const field of ["starts_at", "transfer_opens_at", "transfer_closes_at"]) {
      if (!Object.prototype.hasOwnProperty.call(req.body || {}, field)) continue;
      const time = timeOf(req.body[field]);
      if (time === null) throw requestError(400, `${field} must be a date and time in UTC`);
      next[field] = new Date(time).toISOString();
    }
    if (position === rounds.length - 1 && timeOf(req.body?.ends_at) !== null) next.ends_at = new Date(timeOf(req.body.ends_at)).toISOString();
    rounds[position] = next;
    rounds.forEach((round, index) => {
      if (rounds[index + 1]) round.ends_at = rounds[index + 1].starts_at;
      if (round.ends_at <= round.starts_at) throw requestError(400, "Rounds must go in order");
      if (!round.transfer_opens_at) return;
      if (round.transfer_closes_at <= round.transfer_opens_at) throw requestError(400, "The transfer window must close after it opens");
      if (round.transfer_opens_at < round.starts_at || round.transfer_closes_at > round.ends_at) {
        throw requestError(400, `The transfer window of ${round.name} must be inside the round`);
      }
    });
    for (const round of rounds) {
      await dbRun(
        db,
        "UPDATE fantasy_rounds SET starts_at = ?, ends_at = ?, transfer_opens_at = ?, transfer_closes_at = ? WHERE league_id = ? AND number = ?",
        [round.starts_at, round.ends_at, round.transfer_opens_at, round.transfer_closes_at, round.league_id, round.number]
      );
    }
    // Prices already imported for the old opening of this window move with it.
    if (old.transfer_opens_at && old.transfer_opens_at !== next.transfer_opens_at && timeOf(old.transfer_opens_at) > clockOf(league).getTime()) {
      await dbRun(
        db,
        "UPDATE OR REPLACE fantasy_prices SET effective_from = ? WHERE upper(trim(league_id)) = upper(trim(?)) AND effective_from = ?",
        [next.transfer_opens_at, league.id, old.transfer_opens_at]
      );
    }
    audit(req, {
      event_type: "fantasy_round.updated", entity_type: "fantasy_league", action: "update", record_id: league.id,
      changes: Object.fromEntries(["starts_at", "ends_at", "transfer_opens_at", "transfer_closes_at"]
        .filter((field) => old[field] !== next[field]).map((field) => [field, { old: old[field], new: next[field] }])),
      metadata: { league_id: league.id, round: old.number },
    });
    return res.json({ ok: true, rounds: (await loadRounds(db, league.id)).map(roundView) });
  })));

  // ---- Prices from a CSV with the columns player (BGA nickname) or player_id, and price

  // "Now" or the opening of a coming transfer window.
  const priceTime = async (league, value) => {
    const at = clockOf(league);
    if (text(value) === "now" || !text(value)) return at.toISOString();
    const round = (await loadRounds(db, league.id)).find((item) => item.number === Number(value));
    if (!round?.transfer_opens_at) throw requestError(400, "Choose when the prices start");
    if (timeOf(round.transfer_opens_at) <= at.getTime()) throw requestError(400, "This transfer window has already opened: import the prices from now");
    return round.transfer_opens_at;
  };

  app.get("/fantasy/:leagueId/prices", requireAuthenticated, forSeason("Failed to load the prices", admin(async (_req, res, league) => {
    const season = await loadSeason(db, league, clockOf(league));
    const at = new Date(season.now).toISOString();
    const planned = await dbAll(
      db,
      `SELECT effective_from, COUNT(*) AS prices FROM fantasy_prices
       WHERE upper(trim(league_id)) = upper(trim(?)) AND effective_from > ? GROUP BY effective_from ORDER BY effective_from`,
      [league.id, at]
    );
    const players = (await playersView(db, season)).filter((player) => player.slot_id)
      .map(({ player_id, nickname, country, elo, price }) => ({ player_id, nickname, country, elo, price }))
      .sort((a, b) => (b.elo ?? 0) - (a.elo ?? 0));
    return res.json({
      ok: true, players, planned,
      windows: season.rounds.filter((round) => timeOf(round.transfer_opens_at) > season.now)
        .map(({ number, name, transfer_opens_at }) => ({ number, name, transfer_opens_at })),
    });
  })));

  // What an import changes. list: [{ slot_id, stage, player, price, old_price }].
  const pricePlan = ({ slots, current, effective, issues, list }) => {
    const priced = new Set(list.map((row) => row.slot_id));
    return {
      effective_from: effective,
      issues,
      changes: list.filter((row) => row.price !== row.old_price),
      unchanged: list.filter((row) => row.price === row.old_price).length,
      missing: slots.filter((slot) => !priced.has(slot.slot_id) && !current.has(idKey(slot.slot_id))).map((slot) => slot.bga_nickname || slot.player_id),
    };
  };

  // The starting prices by Fantasy Elo (fantasy-prices.js). A player it does not know keeps the price they have.
  // How prices change before a transfer window is not decided yet, so this works only until the teams lock.
  const startPrices = async (league, body) => {
    if (text(body?.from) && text(body.from) !== "now") throw requestError(400, "Starting prices can only start now. For a transfer window upload a CSV");
    if (!["upcoming", "open"].includes(getFantasyStatus(league, clockOf(league)))) throw requestError(409, "The teams are locked: upload a CSV to change prices");
    const slots = await loadLeagueSlots(db, league);
    const known = await loadStartPrices(db, slots, priceHistory);
    const effective = await priceTime(league, "now");
    const current = await loadPrices(db, league.id, effective);
    const list = slots.filter((slot) => known.has(idKey(slot.slot_id))).map((slot) => {
      const { elo, price } = known.get(idKey(slot.slot_id));
      return {
        slot_id: slot.slot_id, stage: "Main", player: slot.bga_nickname || slot.player_id, elo: Math.round(slot.gg_elo),
        fantasy_elo: Math.round(elo), price, old_price: current.get(idKey(slot.slot_id))?.price ?? null,
      };
    });
    return pricePlan({ slots, current, effective, issues: [], list });
  };

  const readPrices = async (league, body) => {
    const source = String(body?.csv || "").replace(/^\uFEFF/, "");
    const header = source.split(/\r?\n/, 1)[0];
    // Excel with Ukrainian settings saves "17,5" and separates columns with semicolons.
    const delimiter = [";", "\t", ","].find((sign) => header.includes(sign)) || ",";
    let rows;
    try {
      rows = parseCsv(source, { required: [], delimiter });
    } catch (error) {
      throw requestError(400, error.message);
    }
    if (!rows.length) throw requestError(400, "The CSV has no rows");
    const column = (row, names) => Object.entries(row).find(([key]) => names.includes(key.toLowerCase()))?.[1];
    if (column(rows[0], ["price"]) === undefined || column(rows[0], ["player", "nickname", "player_id"]) === undefined) {
      throw requestError(400, "The CSV needs the columns player (or player_id) and price");
    }
    const slots = await loadLeagueSlots(db, league);
    const effective = await priceTime(league, body?.from);
    const current = await loadPrices(db, league.id, effective);
    const issues = [];
    const prices = new Map();
    rows.forEach((row, position) => {
      const line = position + 2;
      const id = text(column(row, ["player_id"]));
      const name = text(column(row, ["player", "nickname"]));
      const raw = text(column(row, ["price"])).replace(",", ".");
      const found = slots.filter((slot) => (id ? text(slot.player_id) === id : text(slot.bga_nickname).toLowerCase() === name.toLowerCase()));
      const price = Number(raw);
      if (found.length !== 1) issues.push(`Line ${line}: no player "${name || id}" in the League Stage`);
      else if (!raw) return;
      else if (!(price > 0 && price <= PRICE_LIMIT && Number.isInteger(price * 2))) issues.push(`Line ${line}: "${raw}" is not a price in steps of 0.5 (${name || id})`);
      else if (prices.has(found[0].slot_id)) issues.push(`Line ${line}: ${name || id} is in the file twice`);
      else {
        const old = current.get(idKey(found[0].slot_id))?.price ?? null;
        prices.set(found[0].slot_id, { slot_id: found[0].slot_id, stage: "Main", player: found[0].bga_nickname, price, old_price: old });
      }
    });
    return pricePlan({ slots, current, effective, issues, list: [...prices.values()] });
  };

  // { csv, from: "now" | round number, apply } or { start: true, apply } for the starting prices. Without apply: only what would change.
  app.post("/fantasy/:leagueId/prices", requireAuthenticated, requireTrustedJsonRequest, forSeason("Failed to import the prices", admin(async (req, res, league) => {
    const plan = req.body?.start === true ? await startPrices(league, req.body) : await readPrices(league, req.body);
    if (req.body?.apply !== true) return res.json({ ok: true, applied: false, ...plan });
    if (plan.issues.length) throw requestError(400, plan.issues.join(". "));
    await serial(() => inTransaction(db, async () => {
      for (const row of plan.changes) {
        await dbRun(
          db,
          `INSERT INTO fantasy_prices (league_id, slot_id, stage, price, effective_from, imported_by) VALUES (?, ?, ?, ?, ?, ?)
           ON CONFLICT (league_id, slot_id, effective_from) DO UPDATE SET price = excluded.price, imported_by = excluded.imported_by`,
          [league.id, row.slot_id, row.stage, row.price, plan.effective_from, actorLabel(req.user)]
        );
      }
    }));
    audit(req, {
      event_type: "fantasy_prices.imported", entity_type: "fantasy_price", action: "create", record_id: league.id,
      changes: { prices: { new: plan.changes.length } }, metadata: { league_id: league.id, effective_from: plan.effective_from },
    });
    return res.json({ ok: true, applied: true, ...plan });
  })));

  // ---- Test league (site admins): invented matches on a clock that can be moved

  app.post("/fantasy/:leagueId/test-league", requireAuthenticated, requireTrustedJsonRequest, forSeason("Failed to create the test league", async (req, res, league) => {
    if (!isGlobalAdmin(req.user)) throw requestError(403, "Only site admins can do this");
    if (league.is_test) throw requestError(400, "Reset the test league from the real one");
    const created = await serial(async () => resetTestLeague(db, league, {
      now: now(), actor: actorLabel(req.user), rounds: await loadRounds(db, league.id), insertRounds, priceHistory,
    }));
    return res.json({ ok: true, league_id: created });
  }));

  app.post("/fantasy/:leagueId/test-clock", requireAuthenticated, requireTrustedJsonRequest, forSeason("Failed to move the clock", admin(async (req, res, league) => {
    const at = timeOf(req.body?.at);
    if (!league.is_test) throw requestError(400, "Only a test league has its own clock");
    if (at === null) throw requestError(400, "at must be a date and time in UTC");
    await dbRun(db, "UPDATE fantasy_leagues SET clock_offset_ms = ? WHERE id = ?", [at - now().getTime(), league.id]);
    return answer(req, res, await loadLeague(db, league.id));
  })));
}
