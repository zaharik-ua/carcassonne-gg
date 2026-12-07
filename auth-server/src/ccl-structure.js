// CCL tournament structure: stages, groups and placeholder matches generated from the season format.
// Generated matches are duels rows (source_type 'ccl', status 'Draft', no players yet);
// the draw (Round 1) and the results (later rounds) fill their players.

import { randomUUID } from "node:crypto";

import { getCclFormat } from "./ccl-formats.js";
import { CCL_MATCH_SOURCE_TYPE } from "./ccl-matches.js";
import { loadCclTournament, loadProfilesById } from "./ccl-routes.js";
import { buildBracketLinks, buildDoubleEliminationGroup, describeSlotSource } from "./double-elimination.js";
import { hasTournamentAdminAccess } from "./tournament-admin-access.js";

const DAY_MS = 86400000;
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

function requestError(status, message, data = undefined) {
  return Object.assign(new Error(message), { status, data });
}

// "2026-11-16" → the same string when it is a valid Monday; null when empty; an error otherwise.
export function normalizeStageStartDate(value) {
  const raw = text(value);
  if (!raw) return { value: null };
  const parsed = /^\d{4}-\d{2}-\d{2}$/.test(raw) ? Date.parse(`${raw}T00:00:00Z`) : NaN;
  if (!Number.isFinite(parsed) || new Date(parsed).toISOString().slice(0, 10) !== raw) {
    return { error: "start_date must be a date in YYYY-MM-DD format" };
  }
  if (new Date(parsed).getUTCDay() !== 1) return { error: "start_date must be a Monday" };
  return { value: raw };
}

// Sunday 23:59 UTC of the given week of a path that starts on startDate (a Monday).
export function weekDeadlineUtc(startDate, week) {
  if (!startDate || !Number.isInteger(Number(week))) return null;
  const monday = Date.parse(`${startDate}T00:00:00Z`) + (Number(week) - 1) * 7 * DAY_MS;
  return new Date(monday + 6 * DAY_MS + (23 * 60 + 59) * 60000).toISOString();
}

const stageId = (tournamentId, stageKey) => `${tournamentId}|${stageKey}`;
const groupId = (tournamentId, stageKey, groupKey) => `${tournamentId}|${stageKey}|${groupKey}`;

// Label of the matches whose winner leaves the group, e.g. "Winner" for match 11 of Q1.
function advanceLabels(settings) {
  const labels = new Map();
  for (const { source, label } of settings.advance || []) {
    const match = /^winner:([\d|]+)$/.exec(text(source));
    if (match) match[1].split("|").forEach((no) => labels.set(Number(no), label));
  }
  return labels;
}

// Badge of a generated match on matches.html: "A: Lower Semifinal" — the group and the round name by
// the path's grand final mode. The color tells the path and the side of the bracket: every upper
// match of a path (Round 1, upper rounds and the Group Final) has one color, every lower match a
// lighter one (Q1 red, Q2 green, Q3 violet); the badge text is white.
const CCL_BADGE_ROUNDS = Object.freeze({
  none: Object.freeze({
    "Round 1": "Round 1",
    "Upper Semifinals": "Upper Semifinal",
    "Upper Final": "GROUP FINAL",
    "Lower Round 1": "Lower Round 1",
    "Lower Semifinals": "Lower Semifinal",
    "Lower Final": "Lower Final",
    "Consolidated Final": "GROUP 2nd PLACE",
  }),
  reset: Object.freeze({
    "Round 1": "Round 1",
    "Upper Semifinals": "Upper Semifinal",
    "Upper Final": "Upper Final",
    "Group Final": "GROUP FINAL",
    "Group Final Reset": "GROUP FINAL 2",
    "Lower Round 1": "Lower Round 1",
    "Lower Semifinals": "Lower Semifinal",
    "Lower Final": "Lower Final",
    "Consolidated Final": "Cons. Final",
  }),
});

const CCL_PATH_BADGE_COLORS = Object.freeze({
  Q1: Object.freeze({ upper: "#863c3c", lower: "#b9625c" }),
  Q2: Object.freeze({ upper: "#2f6e45", lower: "#41905d" }),
  Q3: Object.freeze({ upper: "#57508f", lower: "#7b74b4" }),
});
const CCL_DEFAULT_BADGE_COLOR = "#4f5b66";

// Earlier releases colored the badge by group, then by path and bracket side.
const groupColors = (colors, defaultColor) => ({ group }) => colors[group] || defaultColor;
const sideColors = (colors, defaultColor) => ({ stage, side }) => {
  const path = colors[stage];
  if (!path) return defaultColor;
  return side === "lower" ? path.lower : path.upper;
};

// Badges of earlier releases. A match that still carries exactly one of them was never edited by an
// admin, so the backfill replaces it with the current badge.
const LEGACY_BADGE_STYLES = Object.freeze([
  // First release: "Q1 (A) - R1", short round names, saturated colors.
  Object.freeze({
    rounds: Object.freeze({
      none: Object.freeze({
        "Round 1": "R1", "Upper Semifinals": "U. SF", "Upper Final": "GROUP FINAL", "Lower Round 1": "L. R1",
        "Lower Semifinals": "L. SF", "Lower Final": "L. Final", "Consolidated Final": "GROUP 2nd PLACE",
      }),
      reset: Object.freeze({
        "Round 1": "R1", "Upper Semifinals": "U. SF", "Upper Final": "U. Final", "Group Final": "GROUP FINAL",
        "Group Final Reset": "GROUP FINAL 2", "Lower Round 1": "L. R1", "Lower Semifinals": "L. SF",
        "Lower Final": "L. Final", "Consolidated Final": "Cons. Final",
      }),
    }),
    name: "prefixed",
    colorOf: groupColors({
      A: "#1e4f8c", B: "#8b1e3f", C: "#1f6b3a", D: "#6a2c91", E: "#a14a0b", F: "#0f6466",
      G: "#7a1f1f", H: "#2e3a87", I: "#6b5310", X: "#9c1d5b", Y: "#24577a", Z: "#3d5a1e",
    }, "#37474f"),
  }),
  // Second release: "Q1 (A) - Upper Semifinal"; Q1 blue, Q2 green, Q3 plum.
  Object.freeze({
    rounds: CCL_BADGE_ROUNDS,
    name: "prefixed",
    colorOf: groupColors({
      A: "#3f6896", B: "#2f6a85", C: "#51619c", D: "#3a7a8c", E: "#5a7399", F: "#3d7558",
      G: "#55703f", H: "#2f716a", I: "#6a6e3a", X: "#8a4a6b", Y: "#6c5790", Z: "#8b4f86",
    }, "#4f5b66"),
  }),
  // Third release: "Q1 (A) - Upper Semifinal"; Q1 red, Q2 green, Q3 blue.
  Object.freeze({
    rounds: CCL_BADGE_ROUNDS,
    name: "prefixed",
    colorOf: groupColors({
      A: "#a24a4a", B: "#97485f", C: "#a0533c", D: "#8a3f45", E: "#a25a68", F: "#3d7558",
      G: "#55703f", H: "#2f716a", I: "#6a6e3a", X: "#3f6896", Y: "#2f6a85", Z: "#51619c",
    }, "#4f5b66"),
  }),
  // Fourth release: "Upper Semifinal"; Q1 red, Q2 green, Q3 violet.
  Object.freeze({
    rounds: CCL_BADGE_ROUNDS,
    name: "plain",
    colorOf: groupColors({
      A: "#a24a4a", B: "#97485f", C: "#a0533c", D: "#8a3f45", E: "#a25a68", F: "#3b7a4c",
      G: "#567a36", H: "#2f6e45", I: "#6a7a34", X: "#6b55a5", Y: "#82509e", Z: "#57508f",
    }, "#4f5b66"),
  }),
  // Fifth release: "Upper Semifinal"; groups of a path from dark to light.
  Object.freeze({
    rounds: CCL_BADGE_ROUNDS,
    name: "plain",
    colorOf: groupColors({
      A: "#6a2f2f", B: "#863c3c", C: "#a24a4a", D: "#b9625c", E: "#cc8a82", F: "#224f31",
      G: "#2f6e45", H: "#41905d", I: "#5dac79", X: "#3f396a", Y: "#57508f", Z: "#7b74b4",
    }, "#4f5b66"),
  }),
  // Sixth release: "A: Upper Semifinal"; Q2 lower side #5dac79.
  Object.freeze({
    rounds: CCL_BADGE_ROUNDS,
    name: "group",
    colorOf: sideColors({
      Q1: { upper: "#863c3c", lower: "#b9625c" },
      Q2: { upper: "#2f6e45", lower: "#5dac79" },
      Q3: { upper: "#57508f", lower: "#7b74b4" },
    }, "#4f5b66"),
  }),
]);

const CURRENT_BADGE_STYLE = Object.freeze({
  rounds: CCL_BADGE_ROUNDS,
  name: "group",
  // The Group Final and its reset belong to the upper side.
  colorOf: sideColors(CCL_PATH_BADGE_COLORS, CCL_DEFAULT_BADGE_COLOR),
});

const BADGE_NAME_FORMATS = Object.freeze({
  group: ({ group, name }) => `${group}: ${name}`,
  plain: ({ name }) => name,
  prefixed: ({ stage, group, name }) => `${stage} (${group}) - ${name}`,
});

function buildBadge({ stageKey, groupKey, roundName, bracketSide, grandFinal }, style) {
  const stage = text(stageKey).toUpperCase();
  const group = text(groupKey).toUpperCase();
  const side = text(bracketSide).toLowerCase();
  const round = text(roundName);
  const name = style.rounds[grandFinal === "reset" ? "reset" : "none"][round] || round;
  if (!stage || !group || !name) return { badge_name: null, badge_color: null };
  return {
    badge_name: BADGE_NAME_FORMATS[style.name]({ stage, group, name }),
    badge_color: style.colorOf({ stage, group, side }),
  };
}

// Q1, group A, lower "Lower Semifinals" → { badge_name: "A: Lower Semifinal", badge_color: "#b9625c" }
export function cclMatchBadge(match) {
  return buildBadge(match, CURRENT_BADGE_STYLE);
}

function legacyCclMatchBadges(match) {
  return LEGACY_BADGE_STYLES.map((style) => buildBadge(match, style));
}

// Pure: every stage, group and placeholder match the format defines for this tournament.
export function buildCclStructurePlan({ tournamentId, format, startDates = {} }) {
  const stages = [];
  const groups = [];
  const matches = [];
  const addStage = (definition, parentId, sortOrder) => {
    const id = stageId(tournamentId, definition.key);
    const isPath = Array.isArray(definition.groups);
    const startDate = isPath ? startDates[definition.key] ?? null : null;
    stages.push({
      id,
      parent_id: parentId,
      stage_key: definition.key,
      name: definition.name,
      sort_order: sortOrder,
      format: definition.format ?? null,
      settings: definition.settings ?? null,
      start_date: startDate,
      is_path: isPath,
    });
    (definition.children || []).forEach((child, index) => addStage(child, id, index + 1));
    if (!isPath) return;
    if (definition.format !== "double_elimination") throw new Error(`Unsupported stage format: ${definition.format}`);
    const templates = buildDoubleEliminationGroup({
      groupSize: definition.settings.group_size,
      grandFinal: definition.settings.grand_final,
    });
    const labels = advanceLabels(definition.settings);
    definition.groups.forEach((groupKey, index) => {
      const gid = groupId(tournamentId, definition.key, groupKey);
      groups.push({ id: gid, stage_id: id, stage_key: definition.key, group_key: groupKey, name: `Group ${groupKey}`, sort_order: index + 1 });
      for (const template of templates) {
        matches.push({
          group_id: gid,
          stage_key: definition.key,
          group_key: groupKey,
          bracket_no: template.bracket_no,
          bracket_side: template.bracket_side,
          round_name: template.round_name,
          round_order: template.week,
          p1_source: template.p1_source,
          p2_source: template.p2_source,
          bracket_label: labels.get(template.bracket_no) || null,
          is_conditional: template.is_conditional,
          duel_format: definition.settings.duel_format,
          deadline_utc: weekDeadlineUtc(startDate, template.week),
          ...cclMatchBadge({
            stageKey: definition.key,
            groupKey,
            roundName: template.round_name,
            bracketSide: template.bracket_side,
            grandFinal: definition.settings.grand_final,
          }),
        });
      }
    });
  };
  (format.stages || []).forEach((definition, index) => addStage(definition, null, index + 1));
  return { stages, groups, matches };
}

async function loadStages(db, tournamentId) {
  return dbAll(
    db,
    "SELECT * FROM tournament_stages WHERE upper(trim(tournament_id)) = upper(trim(?)) ORDER BY sort_order, stage_key",
    [tournamentId]
  );
}

async function upsertStage(db, tournamentId, stage, actorId) {
  await dbRun(
    db,
    `
      INSERT INTO tournament_stages (
        id, tournament_id, parent_id, stage_key, name, sort_order, format, settings_json, start_date,
        created_by, updated_by
      )
      VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
      ON CONFLICT(id) DO UPDATE SET
        parent_id = excluded.parent_id,
        name = excluded.name,
        sort_order = excluded.sort_order,
        format = excluded.format,
        settings_json = excluded.settings_json,
        start_date = excluded.start_date,
        updated_by = excluded.updated_by,
        updated_at = CURRENT_TIMESTAMP
    `,
    [
      stage.id, tournamentId, stage.parent_id, stage.stage_key, stage.name, stage.sort_order, stage.format,
      stage.settings ? JSON.stringify(stage.settings) : null, stage.start_date, actorId, actorId,
    ]
  );
}

// A path can be regenerated while its draw has not been made: every match is still an empty Draft.
async function findPathBlockers(db, stageRowId) {
  return dbAll(
    db,
    `
      SELECT d.id, d.group_name, d.bracket_no
      FROM duels d
      JOIN tournament_groups g ON upper(trim(g.id)) = upper(trim(d.group_id))
      WHERE upper(trim(g.stage_id)) = upper(trim(?))
        AND d.deleted_at IS NULL
        AND (
          COALESCE(trim(d.player_1_id), '') <> '' OR COALESCE(trim(d.player_2_id), '') <> ''
          OR COALESCE(trim(d.time_utc), '') <> '' OR COALESCE(trim(d.status), '') NOT IN ('', 'Draft')
        )
      ORDER BY d.group_name, d.bracket_no
    `,
    [stageRowId]
  );
}

async function replacePathContent(db, tournament, stage, plan, actorId) {
  await dbRun(
    db,
    `DELETE FROM duels WHERE upper(trim(group_id)) IN (
       SELECT upper(trim(id)) FROM tournament_groups WHERE upper(trim(stage_id)) = upper(trim(?))
     )`,
    [stage.id]
  );
  await dbRun(db, "DELETE FROM tournament_groups WHERE upper(trim(stage_id)) = upper(trim(?))", [stage.id]);
  for (const group of plan.groups.filter((item) => item.stage_id === stage.id)) {
    await dbRun(
      db,
      "INSERT INTO tournament_groups (id, stage_id, group_key, name, sort_order) VALUES (?, ?, ?, ?, ?)",
      [group.id, group.stage_id, group.group_key, group.name, group.sort_order]
    );
  }
  const isTest = Number(tournament.is_test) === 1 ? 1 : 0;
  const ranking = Number(tournament.ranking ?? 1) === 0 ? 0 : 1;
  for (const match of plan.matches.filter((item) => item.stage_key === stage.stage_key)) {
    await dbRun(
      db,
      `
        INSERT INTO duels (
          id, tournament_id, match_id, duel_number, duel_format, player_1_id, player_2_id, ranking, status,
          source_type, is_test, stage, group_name, round_name, round_order, deadline_utc,
          group_id, bracket_no, bracket_side, p1_source, p2_source, bracket_label, is_conditional,
          badge_name, badge_color, created_by, updated_by
        )
        VALUES (?, ?, NULL, 1, ?, NULL, NULL, ?, 'Draft', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
      `,
      [
        `${tournament.id}-${randomUUID().slice(0, 8)}`, tournament.id, match.duel_format, ranking,
        CCL_MATCH_SOURCE_TYPE, isTest, match.stage_key, match.group_key, match.round_name, match.round_order,
        match.deadline_utc, match.group_id, match.bracket_no, match.bracket_side, match.p1_source, match.p2_source,
        match.bracket_label, match.is_conditional ? 1 : 0, match.badge_name, match.badge_color, actorId, actorId,
      ]
    );
  }
}

// Brings the badges of generated CCL matches up to date: fills empty ones (structures generated
// before badges existed) and replaces first-release badges nobody edited. A badge the admin has set
// is kept. Repeatable; returns the number of matches updated.
export async function backfillCclMatchBadges(db) {
  const rows = await dbAll(
    db,
    `
      SELECT d.id, d.round_name, d.bracket_side, d.badge_name, d.badge_color, g.group_key, s.stage_key, s.settings_json
      FROM duels d
      JOIN tournament_groups g ON upper(trim(g.id)) = upper(trim(d.group_id))
      JOIN tournament_stages s ON upper(trim(s.id)) = upper(trim(g.stage_id))
      WHERE d.source_type = ?
        AND d.deleted_at IS NULL
    `,
    [CCL_MATCH_SOURCE_TYPE]
  );
  let updated = 0;
  for (const row of rows) {
    const match = {
      stageKey: row.stage_key,
      groupKey: row.group_key,
      roundName: row.round_name,
      bracketSide: row.bracket_side,
      grandFinal: parseSettings(row.settings_json)?.grand_final,
    };
    const badge = cclMatchBadge(match);
    if (!badge.badge_name) continue;
    const name = text(row.badge_name);
    const color = text(row.badge_color).toLowerCase();
    if (name === badge.badge_name && color === badge.badge_color) continue;
    const isEmpty = !name && !color;
    const isLegacy = legacyCclMatchBadges(match).some((legacy) => name === legacy.badge_name && color === legacy.badge_color);
    if (!isEmpty && !isLegacy) continue;
    await dbRun(db, "UPDATE duels SET badge_name = ?, badge_color = ? WHERE id = ?", [badge.badge_name, badge.badge_color, row.id]);
    updated += 1;
  }
  return updated;
}

// Creates the structure, or regenerates the paths that have not been drawn yet.
// startDates: { Q1: "2026-11-23", ... }; a path without a new date keeps its saved one.
export async function generateCclStructure(db, { tournament, startDates = {}, actorId = null }) {
  const format = getCclFormat(tournament.format_key);
  if (!format) throw requestError(400, "Choose the CCL format of the tournament first");
  if (!format.available || !format.stages) throw requestError(400, `${format.name} format is not available yet`);

  const dates = {};
  for (const [key, value] of Object.entries(startDates || {})) {
    const normalized = normalizeStageStartDate(value);
    if (normalized.error) throw requestError(400, `${key}: ${normalized.error}`);
    dates[key] = normalized.value;
  }

  return inTransaction(db, async () => {
    const existing = new Map((await loadStages(db, tournament.id)).map((row) => [text(row.stage_key).toUpperCase(), row]));
    const keepDates = {};
    existing.forEach((row) => { keepDates[row.stage_key] = row.start_date || null; });
    const plan = buildCclStructurePlan({ tournamentId: tournament.id, format, startDates: { ...keepDates, ...dates } });
    const unknown = Object.keys(dates).filter((key) => !plan.stages.some((stage) => stage.is_path && stage.stage_key === key));
    if (unknown.length) throw requestError(400, `Unknown stage in start_dates: ${unknown.join(", ")}`);

    const generated = [];
    const skipped = [];
    for (const stage of plan.stages) {
      const saved = existing.get(stage.stage_key.toUpperCase());
      if (!stage.is_path) {
        await upsertStage(db, tournament.id, stage, actorId);
        continue;
      }
      if (saved && text(saved.status) !== "structure") {
        skipped.push({ stage: stage.stage_key, status: saved.status });
        continue;
      }
      if (saved) {
        const blockers = await findPathBlockers(db, saved.id);
        if (blockers.length) {
          throw requestError(409, `${stage.stage_key} already has players, times or results in its matches`, { blockers });
        }
      }
      await upsertStage(db, tournament.id, stage, actorId);
      await replacePathContent(db, tournament, stage, plan, actorId);
      generated.push(stage.stage_key);
    }
    if (!generated.length) throw requestError(409, "Every stage is already drawn; nothing to regenerate", { skipped });
    return { format_key: format.key, generated, skipped };
  });
}

// New start date of a path: moves the deadlines of all its matches (drawn or not).
export async function updateCclStageStartDate(db, { tournament, stageKey, startDate, actorId = null }) {
  const normalized = normalizeStageStartDate(startDate);
  if (normalized.error) throw requestError(400, normalized.error);
  return inTransaction(db, async () => {
    const stage = (await loadStages(db, tournament.id)).find((row) => text(row.stage_key).toUpperCase() === text(stageKey).toUpperCase());
    if (!stage || !stage.format) throw requestError(404, "Stage not found");
    await dbRun(
      db,
      "UPDATE tournament_stages SET start_date = ?, updated_by = ?, updated_at = CURRENT_TIMESTAMP WHERE id = ?",
      [normalized.value, actorId, stage.id]
    );
    const duels = await dbAll(
      db,
      `SELECT d.id, d.round_order FROM duels d
       JOIN tournament_groups g ON upper(trim(g.id)) = upper(trim(d.group_id))
       WHERE upper(trim(g.stage_id)) = upper(trim(?)) AND d.deleted_at IS NULL`,
      [stage.id]
    );
    for (const duel of duels) {
      await dbRun(
        db,
        "UPDATE duels SET deadline_utc = ?, updated_by = ?, updated_at = CURRENT_TIMESTAMP WHERE id = ?",
        [weekDeadlineUtc(normalized.value, duel.round_order), actorId, duel.id]
      );
    }
    return { stage: stage.stage_key, start_date: normalized.value, matches_updated: duels.length };
  });
}

function parseSettings(value) {
  try {
    return value ? JSON.parse(value) : null;
  } catch (_error) {
    return null;
  }
}

// The whole structure as a tree: stages → child stages → groups → matches with placeholders.
export async function loadCclStructure(db, tournamentId) {
  const stages = await loadStages(db, tournamentId);
  const groups = await dbAll(
    db,
    `SELECT g.* FROM tournament_groups g
     JOIN tournament_stages s ON upper(trim(s.id)) = upper(trim(g.stage_id))
     WHERE upper(trim(s.tournament_id)) = upper(trim(?))
     ORDER BY g.sort_order, g.group_key`,
    [tournamentId]
  );
  const duels = await dbAll(
    db,
    `SELECT id, group_id, bracket_no, bracket_side, round_name, round_order, deadline_utc, duel_format, time_utc,
            COALESCE(NULLIF(trim(status), ''), 'Draft') AS status, dw1, dw2, player_1_id, player_2_id,
            p1_source, p2_source, bracket_label, is_conditional
     FROM duels
     WHERE upper(trim(tournament_id)) = upper(trim(?)) AND group_id IS NOT NULL AND deleted_at IS NULL
     ORDER BY bracket_no`,
    [tournamentId]
  );
  const profiles = await loadProfilesById(db, duels.flatMap((duel) => [duel.player_1_id, duel.player_2_id]));
  const player = (id, source) => {
    const profile = profiles.get(text(id));
    return {
      id: text(id) || null,
      bga_nickname: profile?.bga_nickname || null,
      placeholder: describeSlotSource(source),
      source,
    };
  };

  const groupNode = (group) => {
    const rows = duels.filter((duel) => text(duel.group_id).toUpperCase() === text(group.id).toUpperCase());
    // The only conditional match is a Group Final Reset, which follows the Group Final right before it.
    const links = buildBracketLinks(rows.map((row) => ({
      ...row,
      is_conditional: Number(row.is_conditional) === 1,
      depends_on: row.bracket_no - 1,
    })));
    return {
      id: group.id,
      group_key: group.group_key,
      name: group.name,
      matches: rows.map((row) => ({
        id: row.id,
        bracket_no: row.bracket_no,
        bracket_side: row.bracket_side,
        round_name: row.round_name,
        round_order: row.round_order,
        deadline_utc: row.deadline_utc || null,
        duel_format: row.duel_format || null,
        time_utc: row.time_utc || null,
        status: row.status,
        dw1: row.dw1 ?? null,
        dw2: row.dw2 ?? null,
        bracket_label: row.bracket_label || null,
        is_conditional: Number(row.is_conditional) === 1,
        player_1: player(row.player_1_id, row.p1_source),
        player_2: player(row.player_2_id, row.p2_source),
        next_win: links.get(row.bracket_no)?.next_win ?? null,
        next_lose: links.get(row.bracket_no)?.next_lose ?? null,
      })),
    };
  };
  const stageNode = (stage) => ({
    id: stage.id,
    stage_key: stage.stage_key,
    name: stage.name,
    format: stage.format || null,
    status: stage.status,
    start_date: stage.start_date || null,
    settings: parseSettings(stage.settings_json),
    children: stages.filter((child) => text(child.parent_id).toUpperCase() === text(stage.id).toUpperCase()).map(stageNode),
    groups: groups.filter((group) => text(group.stage_id).toUpperCase() === text(stage.id).toUpperCase()).map(groupNode),
  });
  return stages.filter((stage) => !text(stage.parent_id)).map(stageNode);
}

export function registerCclStructureRoutes(app, {
  db,
  requireAuthenticated,
  getAuditActor = () => ({}),
  logAuditEvent = null,
  logger = console,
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
      return res.status(status).json({
        ok: false,
        message: status >= 500 ? failureMessage : error.message,
        ...(status < 500 && error.data ? error.data : {}),
      });
    }
  };
  const loadAdminTournament = async (req) => {
    const tournament = await loadCclTournament(db, req.params.tournamentId);
    if (!tournament) throw requestError(404, "CCL tournament not found");
    if (!await hasTournamentAdminAccess(db, req.user, tournament.id)) throw requestError(403, "Forbidden");
    return tournament;
  };
  const actorId = (user) => text(user?.player_id ?? user?.bga_id) || null;

  app.get("/ccl/:tournamentId/structure", requireAuthenticated, handle("Failed to load CCL structure", async (req, res) => {
    const tournament = await loadAdminTournament(req);
    return res.json({
      ok: true,
      tournament: { id: tournament.id, name: tournament.name, format_key: tournament.format_key || null },
      stages: await loadCclStructure(db, tournament.id),
    });
  }));

  app.post("/ccl/:tournamentId/structure", requireAuthenticated, handle("Failed to generate CCL structure", async (req, res) => {
    const tournament = await loadAdminTournament(req);
    const result = await generateCclStructure(db, {
      tournament,
      startDates: req.body?.start_dates || {},
      actorId: actorId(req.user),
    });
    audit(req, {
      event_type: "ccl.structure.generated",
      entity_type: "tournament",
      action: "update",
      record_id: tournament.id,
      changes: {},
      metadata: { tournament_id: tournament.id, ...result },
    });
    return res.json({ ok: true, ...result, stages: await loadCclStructure(db, tournament.id) });
  }));

  app.patch("/ccl/:tournamentId/stages/:stageKey", requireAuthenticated, handle("Failed to update CCL stage", async (req, res) => {
    const tournament = await loadAdminTournament(req);
    if (!Object.prototype.hasOwnProperty.call(req.body || {}, "start_date")) throw requestError(400, "start_date is required");
    const result = await updateCclStageStartDate(db, {
      tournament,
      stageKey: req.params.stageKey,
      startDate: req.body.start_date,
      actorId: actorId(req.user),
    });
    audit(req, {
      event_type: "ccl.stage.start_date_updated",
      entity_type: "tournament",
      action: "update",
      record_id: tournament.id,
      changes: {},
      metadata: { tournament_id: tournament.id, ...result },
    });
    return res.json({ ok: true, ...result });
  }));
}

// Whether the tournament already has a generated structure (its format can no longer change).
export async function hasCclStructure(db, tournamentId) {
  const row = await dbGet(
    db,
    "SELECT 1 AS found FROM tournament_stages WHERE upper(trim(tournament_id)) = upper(trim(?)) LIMIT 1",
    [tournamentId]
  );
  return !!row;
}

// A path stage (Q1, Q2, Q3: a stage with groups) of the tournament, by key.
export async function loadCclPathStage(db, tournamentId, stageKey) {
  return dbGet(
    db,
    `SELECT * FROM tournament_stages
     WHERE upper(trim(tournament_id)) = upper(trim(?)) AND upper(trim(stage_key)) = upper(trim(?))
       AND format = 'double_elimination'
     LIMIT 1`,
    [tournamentId, text(stageKey)]
  );
}
