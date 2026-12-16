import { randomUUID } from "node:crypto";

import {
  CCL_MATCH_SOURCE_TYPE,
  CCL_MATCH_STAGES,
  compareCclMatches,
  getCclEligiblePlayerIds,
  getCclMatchPlayersError,
  normalizeCclMatchInput,
} from "./ccl-matches.js";
import { loadAssociationsById, loadCclTournament, loadProfilesById, loadSlots } from "./ccl-routes.js";
import {
  DUEL_TIME_PROPOSAL_STATUSES,
  getDuelSide,
  isDuelProposalSnapshotCurrent,
  isPlannedDuel,
  planDuelTimeAcceptance,
  planDuelTimeProposal,
  planDuelTimeProposalDeletion,
} from "./duel-time-proposals.js";
import { calculateGgDuelRating, loadGgRatingContext } from "./gg-ratings.js";
import { getCclResultEditAccess, isCclForfeit, isCclResultEditableStatus } from "./ccl-result-edit.js";
import {
  isCclMatchReopenedByTime,
  isCclPlannedWithGames,
  loadCclGamesScore,
  markCclGamesKept,
} from "./ccl-reschedule.js";
import { getCclCaseScenario, restoreDuelResult, snapshotDuelResult } from "./ccl-cases.js";
import { loadActiveCasesByDuel } from "./tournament-cases.js";
import { canManageTournamentAccessUsers, hasTournamentAdminAccess } from "./tournament-admin-access.js";

// A CCL match is one duels row; stage, round and proposal live in the generic duels columns.
const MATCH_SELECT_SQL = `
  SELECT
    id,
    tournament_id,
    duel_format,
    time_utc,
    COALESCE(NULLIF(trim(status), ''), 'Planned') AS status,
    dw1,
    dw2,
    player_1_id,
    player_2_id,
    stage,
    group_name,
    round_name,
    round_order,
    deadline_utc,
    proposed_time_utc,
    proposed_time_by_player_id,
    proposed_time_status,
    group_id,
    badge_name,
    badge_color,
    COALESCE(main_event, 0) AS main_event,
    result_type,
    forfeit_player_id
  FROM duels
  WHERE deleted_at IS NULL
    AND source_type = '${CCL_MATCH_SOURCE_TYPE}'
`;
const EDITABLE_FIELDS = [
  "stage", "group_name", "round_name", "round_order", "deadline_utc",
  "player_1_id", "player_2_id", "duel_format", "time_utc",
  "badge_name", "badge_color", "main_event",
];
const PROPOSAL_FIELDS = ["proposed_time_utc", "proposed_time_by_player_id", "proposed_time_status"];
// A generated bracket match takes its place and players from the bracket (ccl-bracket.js).
const BRACKET_FIELDS = ["stage", "group_name", "round_name", "round_order", "player_1_id", "player_2_id"];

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

async function inTransaction(db, work) {
  await dbRun(db, "BEGIN IMMEDIATE TRANSACTION");
  try {
    const result = await work();
    await dbRun(db, "COMMIT");
    return result;
  } catch (error) {
    await dbRun(db, "ROLLBACK").catch(() => {});
    throw error;
  }
}

function requestError(status, message) {
  return Object.assign(new Error(message), { status });
}

const actorPlayerId = (user) => text(user?.player_id ?? user?.bga_id);

function changedFields(before, after, fields) {
  const changes = {};
  fields.forEach((field) => {
    const oldValue = before?.[field] ?? null;
    const newValue = after?.[field] ?? null;
    if (oldValue !== newValue) changes[field] = { old: oldValue, new: newValue };
  });
  return changes;
}

async function loadMatch(db, duelId) {
  return dbGet(db, `${MATCH_SELECT_SQL} AND upper(trim(id)) = upper(trim(?)) LIMIT 1`, [text(duelId)]);
}

async function updateMatch(db, duelId, values, actorId) {
  const fields = Object.keys(values);
  await dbRun(
    db,
    `UPDATE duels SET ${fields.map((field) => `${field} = ?`).join(", ")}, updated_by = ?, updated_at = CURRENT_TIMESTAMP
     WHERE id = ? AND deleted_at IS NULL`,
    [...fields.map((field) => values[field]), actorId, duelId]
  );
}

// Same GG rating as a challenge duel: from both players' GG Elo; empty while a player is missing.
async function refreshMatchGgRating(db, duelId) {
  const row = await dbGet(db, "SELECT player_1_id, player_2_id, ranking FROM duels WHERE id = ?", [duelId]);
  if (!row) return;
  const { ggRatingFull, ggRating } = calculateGgDuelRating(
    await loadGgRatingContext(db), row.player_1_id, row.player_2_id, row.ranking ?? 1
  );
  await dbRun(db, "UPDATE duels SET gg_rating_full = ?, gg_rating = ? WHERE id = ?", [ggRatingFull, ggRating, duelId]);
}

// Tournament admin, or a player who holds a filled slot of the tournament.
// A global admin (users.admin) is a tournament admin everywhere and may also act for a player.
async function resolveActor(db, user, tournament, slots) {
  const playerId = actorPlayerId(user);
  const isAdmin = await hasTournamentAdminAccess(db, user, tournament.id);
  const isGlobalAdmin = canManageTournamentAccessUsers(user);
  const isParticipant = !!playerId && slots.some((slot) => text(slot.player_id) === playerId);
  return { isAdmin, isGlobalAdmin, isParticipant, playerId: playerId || null };
}

// The stage a player waits for and its start date: League Stage once qualified, else the entry stage.
async function loadMyRegistration(db, tournamentId, slots, playerId) {
  const slot = playerId ? slots.find((entry) => text(entry.player_id) === playerId) : null;
  if (!slot) return null;
  const entryStage = text(slot.entry_stage);
  const stage = entryStage === "Main" || text(slot.league_status) === "qualified" ? "Main" : entryStage;
  const stageKey = stage === "Main" ? "league" : stage;
  const row = await dbGet(
    db,
    `SELECT start_date FROM tournament_stages
     WHERE upper(trim(tournament_id)) = upper(trim(?)) AND upper(trim(stage_key)) = upper(trim(?))
     LIMIT 1`,
    [tournamentId, stageKey]
  ).catch(() => null);
  return { stage, start_date: row?.start_date || null };
}

async function loadMatchContext(db, user, duelId) {
  const match = await loadMatch(db, duelId);
  if (!match) throw requestError(404, "Match not found");
  const tournament = await loadCclTournament(db, match.tournament_id);
  if (!tournament) throw requestError(404, "Match not found");
  const slots = await loadSlots(db, tournament.id);
  const actor = await resolveActor(db, user, tournament, slots);
  if (!actor.isAdmin && !getDuelSide(match, actor.playerId)) throw requestError(403, "Forbidden");
  return { match, tournament, slots, actor };
}

async function assertDuelFormat(db, format) {
  const row = await dbGet(db, "SELECT format FROM duel_formats WHERE lower(trim(format)) = lower(trim(?)) LIMIT 1", [format]);
  if (!row) throw requestError(400, `Unknown duel_format: ${format}`);
  return text(row.format);
}

// Players have no timezone of their own; like challenges, use the team of their association.
async function loadTeamTimezones(db) {
  const rows = await dbAll(db, "SELECT id, name, timezone FROM teams WHERE trim(COALESCE(timezone, '')) <> ''");
  const byKey = new Map();
  rows.forEach((row) => {
    byKey.set(`id:${text(row.id).toUpperCase()}`, text(row.timezone));
    if (text(row.name)) byKey.set(`name:${text(row.name).toLowerCase()}`, text(row.timezone));
  });
  return byKey;
}

function findTimezone(timezones, ...keys) {
  for (const key of keys.map(text).filter(Boolean)) {
    const timezone = timezones.get(`id:${key.toUpperCase()}`) || timezones.get(`name:${key.toLowerCase()}`);
    if (timezone) return timezone;
  }
  return null;
}

function formatPlayer(playerId, { slotsByPlayer, profilesById, associationsById, timezones }) {
  const id = text(playerId);
  if (!id) return null;
  const profile = profilesById.get(id) || null;
  const slot = slotsByPlayer.get(id) || null;
  const association = associationsById.get(text(slot?.association_id || profile?.association).toUpperCase()) || null;
  return {
    id,
    bga_nickname: profile?.bga_nickname || null,
    name: profile?.name || null,
    avatar: profile?.avatar || null,
    gg_elo: profile?.gg_elo ?? null,
    entry_stage: slot?.entry_stage || null,
    league_status: slot?.league_status || null,
    association_id: slot?.association_id || null,
    association_name: association?.name || null,
    association_flag: association?.flag || null,
    timezone: findTimezone(timezones, slot?.association_id, association?.name, profile?.association),
  };
}

const hasEditableGames = (match) => isCclResultEditableStatus(match.status) || isCclPlannedWithGames(match);

// Games of completed matches and of matches moved with their games kept, for the result editor; keyed by duel id.
async function loadGamesByDuel(db, rows) {
  const ids = rows.filter(hasEditableGames).map((row) => row.id);
  const byDuel = new Map();
  if (!ids.length) return byDuel;
  const games = await dbAll(
    db,
    `SELECT id, duel_id, bga_table_id, game_number, player_1_score, player_2_score,
       player_1_rank, player_2_rank, player_1_clock, player_2_clock, status
     FROM games
     WHERE deleted_at IS NULL AND duel_id IN (${ids.map(() => "?").join(", ")})
     ORDER BY game_number`,
    ids
  );
  games.forEach((game) => {
    if (!byDuel.has(game.duel_id)) byDuel.set(game.duel_id, []);
    byDuel.get(game.duel_id).push(game);
  });
  return byDuel;
}

function formatMatch(match, context, viewerPlayerId, { isAdmin = false, games = null, now = new Date() } = {}) {
  const resultAccess = getCclResultEditAccess({ duel: match, playerId: viewerPlayerId, isAdmin, now });
  return {
    id: match.id,
    tournament_id: match.tournament_id,
    stage: match.stage,
    group_name: match.group_name || null,
    round_name: match.round_name || null,
    round_order: match.round_order ?? null,
    is_bracket: !!text(match.group_id),
    deadline_utc: match.deadline_utc || null,
    duel_format: match.duel_format || null,
    time_utc: match.time_utc || null,
    badge_name: match.badge_name || null,
    badge_color: match.badge_color || null,
    main_event: Number(match.main_event) === 1,
    status: match.status,
    dw1: match.dw1 ?? null,
    dw2: match.dw2 ?? null,
    // 'forfeit': Forfeit Win, forfeit_player_id conceded (ccl-bracket.js, POST /ccl/matches/:id/result).
    result_type: match.result_type || null,
    forfeit_player_id: match.forfeit_player_id || null,
    player_1: formatPlayer(match.player_1_id, context),
    player_2: formatPlayer(match.player_2_id, context),
    proposed_time_utc: match.proposed_time_utc || null,
    proposed_time_by_player_id: match.proposed_time_by_player_id || null,
    proposed_time_status: match.proposed_time_status || null,
    my_side: getDuelSide(match, viewerPlayerId),
    can_edit_result: resultAccess.allowed,
    // End of the players' editing window; admins may edit after it.
    result_edit_until: isCclResultEditableStatus(match.status) ? resultAccess.until : null,
    // The case the viewer may send now (ccl-cases.js); Error needs the games to tell the cases apart.
    case_scenario: games || text(match.status).toLowerCase() !== "error"
      ? getCclCaseScenario({ match, games: games || [], playerId: viewerPlayerId, now })
      : null,
    ...(games ? { games } : {}),
  };
}

async function buildFormatContext(db, slots, playerIds) {
  const [profilesById, associationsById, timezones] = await Promise.all([
    loadProfilesById(db, playerIds),
    loadAssociationsById(db),
    loadTeamTimezones(db),
  ]);
  const slotsByPlayer = new Map(slots.filter((slot) => text(slot.player_id)).map((slot) => [text(slot.player_id), slot]));
  return { slotsByPlayer, profilesById, associationsById, timezones };
}

async function formatOne(db, match, slots, viewerPlayerId) {
  const context = await buildFormatContext(db, slots, [match.player_1_id, match.player_2_id]);
  return formatMatch(match, context, viewerPlayerId);
}

// The given duels that are CCL matches, as the tournament page shows them to this player (formatMatch and the
// player's active cases), by duel id: the Dashboard's My matches (dashboard.js).
export async function loadCclPlayerMatches(db, { duelIds, playerId, now = new Date() }) {
  const ids = [...new Set((duelIds || []).map(text).filter(Boolean))];
  const matches = new Map();
  if (!ids.length) return matches;
  const rows = await dbAll(db, `${MATCH_SELECT_SQL} AND id IN (${ids.map(() => "?").join(", ")})`, ids);
  const gamesByDuel = await loadGamesByDuel(db, rows);
  const casesByDuel = await loadActiveCasesByDuel(db, rows.map((row) => row.id), { playerId });
  const rowsByTournament = new Map();
  rows.forEach((row) => {
    const key = text(row.tournament_id).toUpperCase();
    rowsByTournament.set(key, [...(rowsByTournament.get(key) || []), row]);
  });
  for (const [tournamentId, tournamentRows] of rowsByTournament) {
    const context = await buildFormatContext(
      db,
      await loadSlots(db, tournamentId),
      tournamentRows.flatMap((row) => [row.player_1_id, row.player_2_id])
    );
    tournamentRows.forEach((row) => matches.set(String(row.id), {
      ...formatMatch(row, context, playerId, { games: hasEditableGames(row) ? gamesByDuel.get(row.id) || [] : null, now }),
      cases: casesByDuel.get(String(row.id)) || [],
    }));
  }
  return matches;
}

export function registerCclMatchRoutes(app, {
  db,
  requireAuthenticated,
  getAuditActor = () => ({}),
  logAuditEvent = null,
  logger = console,
  now = () => new Date(),
  // Runs the BGA results updater for one duel (run_update_matches.py --duel-id).
  runDuelResultsUpdate = null,
}) {
  if (!app || !db || typeof requireAuthenticated !== "function") {
    throw new Error("app, db and requireAuthenticated are required");
  }

  const audit = (req, entry) => {
    if (typeof logAuditEvent === "function") logAuditEvent({ ...getAuditActor(req.user), ...entry }, () => {});
  };

  const handle = (failureMessage, handler) => async (req, res) => {
    try {
      return await handler(req, res);
    } catch (error) {
      const status = Number(error?.status) || 500;
      if (status >= 500) logger.error?.(failureMessage, error);
      return res.status(status).json({ ok: false, message: status >= 500 ? failureMessage : error.message });
    }
  };

  // Admins get every match and the players they can pair; players get their own matches.
  app.get("/ccl/:tournamentId/matches", requireAuthenticated, handle("Failed to load CCL matches", async (req, res) => {
    const tournament = await loadCclTournament(db, req.params.tournamentId);
    if (!tournament) throw requestError(404, "CCL tournament not found");
    const slots = await loadSlots(db, tournament.id);
    const actor = await resolveActor(db, req.user, tournament, slots);
    if (!actor.isAdmin && !actor.isParticipant) throw requestError(403, "Forbidden");

    const rows = await dbAll(
      db,
      `${MATCH_SELECT_SQL} AND upper(trim(tournament_id)) = upper(trim(?))
        ${actor.isAdmin ? "" : "AND (trim(player_1_id) = ? OR trim(player_2_id) = ?)"}`,
      actor.isAdmin ? [tournament.id] : [tournament.id, actor.playerId, actor.playerId]
    );
    const playerIds = actor.isAdmin
      ? slots.map((slot) => slot.player_id)
      : rows.flatMap((row) => [row.player_1_id, row.player_2_id]);
    const context = await buildFormatContext(db, slots, playerIds);
    const gamesByDuel = await loadGamesByDuel(db, rows);
    // The match badge: a player sees the active cases they sent, an admin every active case of the match.
    const casesByDuel = await loadActiveCasesByDuel(db, rows.map((row) => row.id), {
      playerId: actor.isAdmin ? null : actor.playerId,
    });
    const formats = actor.isAdmin
      ? (await dbAll(db, "SELECT format FROM duel_formats ORDER BY format")).map((row) => text(row.format))
      : [];

    return res.json({
      ok: true,
      tournament: { id: tournament.id, name: tournament.name, short_title: tournament.short_title || null },
      can_manage: actor.isAdmin,
      // Global admins accept a player's pending time proposal for the opponent (as_admin).
      can_accept_time_for_players: actor.isGlobalAdmin,
      my_player_id: actor.playerId,
      my_registration: await loadMyRegistration(db, tournament.id, slots, actor.playerId),
      stages: CCL_MATCH_STAGES,
      duel_formats: formats,
      players: actor.isAdmin
        ? CCL_MATCH_STAGES.map((stage) => ({
          stage,
          players: getCclEligiblePlayerIds(slots, stage).map((id) => formatPlayer(id, context)),
        }))
        : [],
      matches: rows.sort(compareCclMatches).map((row) => ({
        ...formatMatch(row, context, actor.playerId, {
          isAdmin: actor.isAdmin,
          games: hasEditableGames(row) ? gamesByDuel.get(row.id) || [] : null,
          now: now(),
        }),
        cases: casesByDuel.get(String(row.id)) || [],
      })),
    });
  }));

  app.post("/ccl/:tournamentId/matches", requireAuthenticated, handle("Failed to create CCL match", async (req, res) => {
    const tournament = await loadCclTournament(db, req.params.tournamentId);
    if (!tournament) throw requestError(404, "CCL tournament not found");
    if (!await hasTournamentAdminAccess(db, req.user, tournament.id)) throw requestError(403, "Forbidden");
    const input = normalizeCclMatchInput(req.body || {});
    if (input.error) throw requestError(400, input.error);
    const values = input.value;
    values.duel_format = await assertDuelFormat(db, values.duel_format);

    const actorId = actorPlayerId(req.user) || null;
    const duelId = `${tournament.id}-${randomUUID().slice(0, 8)}`;
    const created = await inTransaction(db, async () => {
      const slots = await loadSlots(db, tournament.id);
      const playersError = getCclMatchPlayersError({
        stage: values.stage, player1Id: values.player_1_id, player2Id: values.player_2_id, slots,
      });
      if (playersError) throw requestError(400, playersError);
      await dbRun(
        db,
        `
          INSERT INTO duels (
            id, tournament_id, match_id, duel_number, duel_format, time_utc,
            player_1_id, player_2_id, ranking, status, source_type, is_test,
            stage, group_name, round_name, round_order, deadline_utc, proposed_time_status,
            badge_name, badge_color, main_event, created_by, updated_by
          )
          VALUES (?, ?, NULL, 1, ?, ?, ?, ?, ?, 'Planned', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        `,
        [
          duelId, tournament.id, values.duel_format, values.time_utc,
          values.player_1_id, values.player_2_id, Number(tournament.ranking ?? 1),
          CCL_MATCH_SOURCE_TYPE, Number(tournament.is_test) === 1 ? 1 : 0,
          values.stage, values.group_name, values.round_name, values.round_order, values.deadline_utc,
          values.time_utc ? DUEL_TIME_PROPOSAL_STATUSES.ACCEPTED : null,
          values.badge_name, values.badge_color, values.main_event,
          actorId, actorId,
        ]
      );
      await refreshMatchGgRating(db, duelId);
      return { match: await loadMatch(db, duelId), slots };
    });

    audit(req, {
      event_type: "ccl.match.created",
      entity_type: "duel",
      action: "create",
      record_id: duelId,
      changes: changedFields({}, created.match, EDITABLE_FIELDS),
      metadata: { tournament_id: tournament.id },
    });
    return res.status(201).json({ ok: true, match: await formatOne(db, created.match, created.slots, actorPlayerId(req.user)) });
  }));

  // Admin edit. Setting the time or the players directly replaces any pending proposal.
  // A new time for a partly played match keeps its games and score and makes it planned again,
  // so the updater gets the remaining games at the new time (ccl-reschedule.js).
  app.patch("/ccl/matches/:id", requireAuthenticated, handle("Failed to update CCL match", async (req, res) => {
    const { match, tournament, slots, actor } = await loadMatchContext(db, req.user, req.params.id);
    if (!actor.isAdmin) throw requestError(403, "Forbidden");
    const input = normalizeCclMatchInput(req.body || {}, { partial: true });
    if (input.error) throw requestError(400, input.error);
    const values = input.value;
    if (!Object.keys(values).length) throw requestError(400, "Nothing to update");
    if (text(match.group_id)) {
      const locked = BRACKET_FIELDS.filter((field) => field in values && text(values[field]) !== text(match[field]));
      if (locked.length) throw requestError(409, `A bracket match keeps its ${locked.join(", ")}; the bracket sets them`);
    }
    if (values.duel_format) values.duel_format = await assertDuelFormat(db, values.duel_format);

    const next = { ...match, ...values };
    if (["stage", "player_1_id", "player_2_id"].some((field) => field in values)) {
      if (!isPlannedDuel(match)) throw requestError(409, "Players can be changed only for a planned match");
      if (isCclPlannedWithGames(match)) throw requestError(409, "The match already has games; its players cannot be changed");
      const playersError = getCclMatchPlayersError({
        stage: next.stage, player1Id: next.player_1_id, player2Id: next.player_2_id, slots,
      });
      if (playersError) throw requestError(400, playersError);
    }
    if (["time_utc", "player_1_id", "player_2_id"].some((field) => field in values)) {
      Object.assign(values, {
        proposed_time_utc: null,
        proposed_time_by_player_id: null,
        proposed_time_status: next.time_utc ? DUEL_TIME_PROPOSAL_STATUSES.ACCEPTED : null,
      });
    }

    const reopened = isCclMatchReopenedByTime(match, values);
    const updated = await inTransaction(db, async () => {
      if (reopened) {
        await markCclGamesKept(db, match.id);
        Object.assign(values, await loadCclGamesScore(db, match.id), {
          status: "Planned", results_last_error: null, results_checked_at: null,
        });
      }
      await updateMatch(db, match.id, values, actorPlayerId(req.user) || null);
      if (["time_utc", "player_1_id", "player_2_id"].some((field) => field in values)) {
        await refreshMatchGgRating(db, match.id);
      }
      return loadMatch(db, match.id);
    });
    audit(req, {
      event_type: "ccl.match.updated",
      entity_type: "duel",
      action: "update",
      record_id: match.id,
      changes: changedFields(match, updated, [...EDITABLE_FIELDS, ...PROPOSAL_FIELDS, "status", "dw1", "dw2"]),
      metadata: { tournament_id: tournament.id },
    });
    return res.json({ ok: true, match: await formatOne(db, updated, slots, actor.playerId) });
  }));

  app.delete("/ccl/matches/:id", requireAuthenticated, handle("Failed to delete CCL match", async (req, res) => {
    const { match, tournament, actor } = await loadMatchContext(db, req.user, req.params.id);
    if (!actor.isAdmin) throw requestError(403, "Forbidden");
    if (text(match.group_id)) throw requestError(409, "A bracket match cannot be deleted; regenerate the structure instead");
    await dbRun(
      db,
      "UPDATE duels SET deleted_at = CURRENT_TIMESTAMP, deleted_by = ?, updated_at = CURRENT_TIMESTAMP WHERE id = ? AND deleted_at IS NULL",
      [actorPlayerId(req.user) || null, match.id]
    );
    audit(req, {
      event_type: "ccl.match.deleted",
      entity_type: "duel",
      action: "delete",
      record_id: match.id,
      changes: {},
      metadata: { tournament_id: tournament.id },
    });
    return res.json({ ok: true });
  }));

  // Admin Get Results, as /matches/:id/get-results for a team match: clears the result and the games,
  // then gets the games from BGA again. Games kept from an earlier match time stay. A failed updater run puts the old result back.
  const refreshingDuels = new Set();
  app.post("/ccl/matches/:id/get-results", requireAuthenticated, handle("Failed to get the match results", async (req, res) => {
    if (typeof runDuelResultsUpdate !== "function") throw requestError(503, "Getting results is not available now");
    const { match, tournament, actor } = await loadMatchContext(db, req.user, req.params.id);
    if (!actor.isAdmin) throw requestError(403, "Forbidden");
    if (!text(match.time_utc)) throw requestError(409, "Set the match time first");
    if (isCclForfeit(match)) throw requestError(409, "The match ended with a Forfeit Win; remove it first");
    if (refreshingDuels.has(match.id)) throw requestError(409, "Results of this match are being checked. Try again in a minute");

    refreshingDuels.add(match.id);
    try {
      const snapshot = await snapshotDuelResult(db, match.id);
      const actorId = actorPlayerId(req.user) || null;
      await inTransaction(db, async () => {
        const kept = await loadCclGamesScore(db, match.id, { keptOnly: true });
        await dbRun(
          db,
          `UPDATE duels
           SET dw1 = ?, dw2 = ?, status = 'Planned', results_last_error = NULL, results_checked_at = NULL,
             updated_by = ?, updated_at = CURRENT_TIMESTAMP
           WHERE id = ? AND deleted_at IS NULL`,
          [kept.dw1, kept.dw2, actorId, match.id]
        );
        await dbRun(
          db,
          "DELETE FROM games WHERE duel_id = ? AND (kept_on_reschedule = 0 OR deleted_at IS NOT NULL)",
          [match.id]
        );
      });
      try {
        await runDuelResultsUpdate(match.id);
      } catch (error) {
        logger.error?.(`Failed to get results of CCL match ${match.id}`, error);
        await restoreDuelResult(db, match.id, snapshot);
        throw requestError(502, "Could not get the results from BGA. Nothing was changed.");
      }
      const after = await dbGet(db, "SELECT status, dw1, dw2, results_last_error FROM duels WHERE id = ?", [match.id]);
      const games = await dbGet(db, "SELECT COUNT(*) AS total FROM games WHERE duel_id = ? AND deleted_at IS NULL", [match.id]);
      audit(req, {
        event_type: "ccl.match.results_refetched",
        entity_type: "duel",
        action: "refresh_results",
        record_id: match.id,
        changes: changedFields({ ...snapshot.duel }, after, ["status", "dw1", "dw2"]),
        metadata: { tournament_id: tournament.id },
      });
      return res.json({
        ok: true,
        summary: {
          status: after?.status ?? null,
          dw1: after?.dw1 ?? null,
          dw2: after?.dw2 ?? null,
          games_total: Number(games?.total) || 0,
          error: after?.results_last_error || null,
        },
      });
    } finally {
      refreshingDuels.delete(match.id);
    }
  }));

  app.post("/ccl/matches/:id/time-proposal", requireAuthenticated, handle("Failed to save time proposal", async (req, res) => {
    const payload = req.body || {};
    const result = await inTransaction(db, async () => {
      const { match, slots, actor } = await loadMatchContext(db, req.user, req.params.id);
      if (!isDuelProposalSnapshotCurrent(match, payload)) {
        throw requestError(409, "The time proposal has changed. Reload the match and try again");
      }
      const plan = planDuelTimeProposal({
        duel: match, actorPlayerId: actor.playerId, proposedTimeUtc: payload.proposed_time_utc,
      });
      if (plan.error) throw requestError(plan.status, plan.error);
      await updateMatch(db, match.id, plan.value, actor.playerId);
      return { before: match, after: await loadMatch(db, match.id), slots, actor, event: plan.event };
    });

    audit(req, {
      event_type: result.event,
      entity_type: "duel",
      action: "update",
      record_id: result.after.id,
      changes: changedFields(result.before, result.after, PROPOSAL_FIELDS),
      metadata: { tournament_id: result.after.tournament_id },
    });
    return res.json({ ok: true, match: await formatOne(db, result.after, result.slots, result.actor.playerId) });
  }));

  app.delete("/ccl/matches/:id/time-proposal", requireAuthenticated, handle("Failed to delete time proposal", async (req, res) => {
    const payload = req.body || {};
    const asAdmin = payload.as_admin === true;
    const result = await inTransaction(db, async () => {
      const { match, slots, actor } = await loadMatchContext(db, req.user, req.params.id);
      if (!isDuelProposalSnapshotCurrent(match, payload)) {
        throw requestError(409, "The time proposal has changed. Reload the match and try again");
      }
      // `as_admin: true`: a tournament admin cancels the proposal (e.g. the match was played meanwhile).
      if (asAdmin && !actor.isAdmin) throw requestError(403, "Only a tournament admin can cancel this proposal");
      const plan = planDuelTimeProposalDeletion({ duel: match, actorPlayerId: actor.playerId, asAdmin });
      if (plan.error) throw requestError(plan.status, plan.error);
      await updateMatch(db, match.id, plan.value, actor.playerId);
      return { before: match, after: await loadMatch(db, match.id), slots, actor };
    });

    audit(req, {
      event_type: "duel.time_proposal.deleted",
      entity_type: "duel",
      action: "update",
      record_id: result.after.id,
      changes: changedFields(result.before, result.after, PROPOSAL_FIELDS),
      metadata: {
        tournament_id: result.after.tournament_id,
        proposed_time_by_player_id: result.before.proposed_time_by_player_id,
        ...(asAdmin ? { deleted_by_admin: true } : {}),
      },
    });
    return res.json({ ok: true, match: await formatOne(db, result.after, result.slots, result.actor.playerId) });
  }));

  // `as_admin: true`: a global admin accepts for the player the proposal waits for
  // (e.g. that player cannot create an account on the site).
  app.patch("/ccl/matches/:id/time-proposal/accept", requireAuthenticated, handle("Failed to accept time proposal", async (req, res) => {
    const payload = req.body || {};
    const asAdmin = payload.as_admin === true;
    const result = await inTransaction(db, async () => {
      const { match, slots, actor } = await loadMatchContext(db, req.user, req.params.id);
      if (asAdmin && !actor.isGlobalAdmin) throw requestError(403, "Only a global admin can accept a time for a player");
      if (!isDuelProposalSnapshotCurrent(match, payload)) {
        throw requestError(409, "The time proposal has changed. Reload the match and review it again");
      }
      const plan = planDuelTimeAcceptance({ duel: match, actorPlayerId: actor.playerId, onBehalfOfOpponent: asAdmin });
      if (plan.error) throw requestError(plan.status, plan.error);
      await updateMatch(db, match.id, plan.value, actor.playerId);
      // Like a challenge duel, the rating is set when the two players agree on the time.
      await refreshMatchGgRating(db, match.id);
      return { before: match, after: await loadMatch(db, match.id), slots, actor };
    });

    audit(req, {
      event_type: "duel.time_proposal.accepted",
      entity_type: "duel",
      action: "update",
      record_id: result.after.id,
      changes: changedFields(result.before, result.after, ["time_utc", "proposed_time_status"]),
      metadata: {
        tournament_id: result.after.tournament_id,
        proposed_time_by_player_id: result.before.proposed_time_by_player_id,
        ...(asAdmin ? { accepted_by_admin: true } : {}),
      },
    });
    return res.json({ ok: true, match: await formatOne(db, result.after, result.slots, result.actor.playerId) });
  }));
}
