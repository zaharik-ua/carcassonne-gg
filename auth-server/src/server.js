import {
  calculateGgDuelRating,
  loadGgRatingContext as loadGgRatingContextFromDb,
  updateMatchGgRating,
} from "./gg-ratings.js";
import path from "node:path";
import { execFile, spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { fileURLToPath } from "node:url";
import express from "express";
import cors from "cors";
import dotenv from "dotenv";
import session from "express-session";
import sqlite3 from "sqlite3";
import passport from "passport";
import { Strategy as GoogleStrategy } from "passport-google-oauth20";
import connectSqlite3 from "connect-sqlite3";
import { ensureImagesSchema, registerImageRoutes } from "./images.js";
import {
  attachImpersonationAuthContext,
  createImpersonationState,
  getImpersonationAuthContext,
  getImpersonationUserSummary,
  normalizeImpersonationState,
} from "./impersonation.js";
import { ensureGgBotUser, getActorPlayerId, isGgBotUser, withPublicNewsAuthor } from "./gg-bot.js";
import {
  SECRET_LINEUP_SIZE,
  calculateLineupDeadlineUtc,
  ensureSecretLineupsSchema,
  isBlindLineupType,
  publishSecretLineupMatchInTransaction,
  softDeleteMatchLineupDataInTransaction,
} from "./secret-lineups.js";
import {
  CHALLENGE_MATCH_SLOT_DUEL_STATUSES,
  CHALLENGE_PERIOD_PENDING_EXPIRING_STATUSES,
  CHALLENGE_PERIOD_STATUSES,
  CHALLENGE_PLAYER_PERIOD_STATUSES,
  CHALLENGE_RIVALS_PAIR_DUEL_STATUSES,
  buildChallengeMatchCapacity,
  buildChallengeMatchProgress,
  buildChallengeTournamentDuelsSql,
  buildChallengeTournamentProgress,
  closeChallengePendingRequestsAfterAccept,
  didChallengeDuelTransitionToDone,
  ensureChallengePeriodConfigurationSchema,
  ensureChallengePeriodPlayersSchema,
  getChallengeAutoClosedComment,
  isChallengeMatchSlotStatus,
  isChallengePendingRequestLimitReached,
  isChallengePlayerRequestEligibleStatus,
  isChallengeRivalsPairDuelStatus,
  loadChallengeBlockingRivalsPairDuel,
  loadChallengeMatchCapacities,
  loadChallengeScheduleConflict,
  loadChallengeTournamentProgress,
  loadChallengeTournamentRecords,
  resolveMaxMatchesPerPlayer,
  resolveMaxPendingRequestsPerPlayer,
  shouldCloseChallengeRequestsForPlayerStatus,
} from "./challenges.js";
import {
  createCaseCommentAdapter,
  CASE_COMMENT_ENTITY,
  ensureTournamentCasesSchema,
  loadActiveCasesByDuel,
  registerTournamentCaseRoutes,
} from "./tournament-cases.js";
import { ensureCommentsSchema, registerCommentRoutes } from "./comments.js";
import { ensureEventsSchema, registerEventRoutes } from "./events.js";
import { registerCclCaseRoutes, restoreDuelResult, snapshotDuelResult } from "./ccl-cases.js";
import { registerDuelGameBgaResultRoutes } from "./duel-game-bga-result.js";
import { registerBgaPlayerAvatarRoutes } from "./bga-player-avatar.js";
import { registerMonobankJarRoutes } from "./monobank-jar.js";
import { ensureInPersonSchema } from "./in-person/schema.js";
import { createRequireInPersonTournamentAdmin } from "./in-person/access.js";
import { registerInPersonRoutes } from "./in-person/routes.js";
import {
  isNewsProposalSubmitter,
  isOwnEditableNewsProposal,
} from "./news-proposals.js";
import {
  calculateAdjustedTpr,
  calculateBounty,
  calculateBountyPoints,
  calculateSmoothedWinRate,
  calculateTpr,
  calculateTprConfidence,
  calculateTournamentBountySnapshot,
  percentileInclusive as calculatePercentileInclusive,
} from "./bounty-tpr.js";
import { buildUsersListFilter } from "./users-list-filters.js";
import {
  buildProfileBgaDataScriptArgs,
  normalizeProfileBgaDataOptions,
  parseProfileBgaDataProgressLine,
} from "./profile-bga-data-admin.js";
import {
  PROFILE_BGA_PEAK_ELO_MAX_PLAYERS,
  buildProfileBgaPeakEloCandidatesQuery,
  createProfileBgaPeakEloJobRunner,
  normalizeProfileBgaPeakEloOptions,
  resolveProfileBgaPeakEloCandidates,
} from "./profile-bga-peak-elo-admin.js";
import { createAdminScriptRunStore } from "./admin-script-run-store.js";
import {
  didRankedDuelTransitionToDone,
  isCompletedRankedDuel,
} from "./profile-gg-elo-trigger.js";
import { normalizeTournamentLineupType, resolveTournamentTextPatch } from "./tournament-update.js";
import { normalizeTournamentRankColors, resolveTournamentRankColorsPatch } from "./tournament-rank-colors.js";
import { getTournamentRosterUpdateError } from "./tournament-roster.js";
import {
  canManageTournamentAccessUsers,
  createRequireTournamentAdmin,
} from "./tournament-admin-access.js";
import { ensureGameReplaysSchema as ensureGameReplaysSchemaForDb } from "./bga-replay-schema.js";
import { ensureCclSchema } from "./ccl-schema.js";
import { ensureDuelBracketColumns, ensureTournamentStructureSchema } from "./tournament-structure-schema.js";
import { backfillCclMatchBadges, hasCclStructure, registerCclStructureRoutes } from "./ccl-structure.js";
import { registerCclDrawRoutes } from "./ccl-draw.js";
import { registerCclBracketRoutes, startCclBracketSync } from "./ccl-bracket.js";
import { registerCclPublicBracketRoutes } from "./ccl-public-brackets.js";
import { registerDashboardRoutes } from "./dashboard.js";
import { registerStreamTargetRoutes } from "./stream-targets.js";
import { registerCclRoutes } from "./ccl-routes.js";
import { registerCclMatchRoutes } from "./ccl-match-routes.js";
import { CCL_MATCH_SOURCE_TYPE } from "./ccl-matches.js";
import { checkCclResultEditAccess } from "./ccl-result-edit.js";
import { markCclGamesKept } from "./ccl-reschedule.js";
import { CCL_DEADLINE_FIELDS, isCclTournament } from "./ccl-slots.js";
import { resolveTournamentFormatKeyInput } from "./ccl-formats.js";
import {
  ensureTournamentRegistrationsSchema,
  registerTournamentRegistrationRoutes,
} from "./tournament-registrations.js";
import { ensureCclFansChoiceSchema, registerCclFansChoiceRoutes } from "./ccl-fans-choice.js";
import { ensureFantasySchema, registerFantasyRoutes } from "./fantasy.js";
import { ensureFantasySeasonSchema, registerFantasySeasonRoutes } from "./fantasy-season.js";
import { ensureGoldenMeepleSchema, registerGoldenMeepleRoutes } from "./golden-meeple.js";
import { registerBgaReplayAdminRoutes } from "./bga-replay-admin.js";
import { loadPublicGamesByDuelIds } from "./bga-replay-public.js";
import { ensurePublicApiSchema, registerPublicDataApiRoutes } from "./public-data-api.js";
import { ensureMatchIdReferenceSync } from "./match-id-sync.js";
import { ensureCategoriesSchema, isSystemTournamentCategory, serializeCategory } from "./categories.js";
import {
  getTournamentAccessType,
  getTournamentType,
  resolveTournamentClassificationInput,
  tournamentAccessTypeSql,
  tournamentCategorySql,
  tournamentTeamTypeSql,
  tournamentTypeSql,
} from "./tournament-classification.js";

dotenv.config();

const requiredEnv = [
  "SESSION_SECRET",
  "GOOGLE_CLIENT_ID",
  "GOOGLE_CLIENT_SECRET",
  "GOOGLE_CALLBACK_URL",
];

for (const envName of requiredEnv) {
  if (!process.env[envName]) {
    throw new Error(`Missing required env var: ${envName}`);
  }
}

const PORT = Number(process.env.PORT || 3100);
const DEFAULT_FRONTEND_ORIGINS = [
  "http://localhost:8080",
  "http://127.0.0.1:8080",
  "http://localhost:5500",
  "http://127.0.0.1:5500",
  "http://192.168.0.113:5500",
  "https://carcassonne.gg",
  "https://www.carcassonne.gg",
  "https://carcassonne.com.ua",
  "https://www.carcassonne.com.ua",
  "https://carcassonnebelgium.weebly.com",
];
const FRONTEND_ORIGINS = Array.from(
  new Set(
    (process.env.FRONTEND_ORIGIN || "")
      .split(",")
      .map((origin) => origin.trim())
      .filter(Boolean)
      .concat(DEFAULT_FRONTEND_ORIGINS)
  )
);
const PRIMARY_FRONTEND_ORIGIN = FRONTEND_ORIGINS[0];
const DB_PATH = process.env.DB_PATH || "./data/auth.sqlite";
const UPLOADS_DIR = process.env.UPLOADS_DIR || "./uploads";
const isProd = process.env.NODE_ENV === "production";
const SITE_BASE_URL = process.env.SITE_BASE_URL || "https://carcassonne.gg";
const cookieSameSite = process.env.COOKIE_SAME_SITE || (isProd ? "none" : "lax");
const cookieSecure = process.env.COOKIE_SECURE
  ? process.env.COOKIE_SECURE === "true"
  : isProd;
const NEWS_IMAGEABLE_TYPES = {
  NEWS: "news",
};

if (cookieSameSite === "none" && !cookieSecure) {
  throw new Error("COOKIE_SAME_SITE=none requires COOKIE_SECURE=true");
}

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);
const dbFullPath = path.resolve(__dirname, "..", DB_PATH);
const uploadsRootDir = path.isAbsolute(UPLOADS_DIR)
  ? UPLOADS_DIR
  : path.resolve(__dirname, "..", UPLOADS_DIR);

const db = new sqlite3.Database(dbFullPath);
db.configure("busyTimeout", 5000);
const adminScriptRunStore = createAdminScriptRunStore(db);
const profileBgaPeakEloJobs = createProfileBgaPeakEloJobRunner({
  store: adminScriptRunStore,
  spawnProcess: spawn,
  runnerScriptPath: path.resolve(__dirname, "..", "scripts", "run_update_profile_bga_peak_elo.sh"),
  cwd: path.resolve(__dirname, ".."),
  env: { ...process.env, PYTHON_BIN: String(process.env.PYTHON_BIN || "python3").trim() || "python3" },
  dbPath: dbFullPath,
  createId: randomUUID,
  log: (text) => logUpdaterOutput("admin-script:profile-bga-peak-elo", text),
});

let resolveInPersonSchemaReady;
let rejectInPersonSchemaReady;
let inPersonSchemaScheduled = false;
const inPersonSchemaReady = new Promise((resolve, reject) => {
  resolveInPersonSchemaReady = resolve;
  rejectInPersonSchemaReady = reject;
});

function scheduleInPersonSchema() {
  if (inPersonSchemaScheduled) return;
  inPersonSchemaScheduled = true;
  ensureInPersonSchema(db)
    .then(resolveInPersonSchemaReady)
    .catch(rejectInPersonSchemaReady);
}

function failInPersonSchema(error) {
  if (inPersonSchemaScheduled) return;
  inPersonSchemaScheduled = true;
  rejectInPersonSchemaReady(error);
}

function logUpdaterOutput(context, output) {
  const label = String(context || "").trim() || "runUpdater";
  const text = String(output || "").trim();
  if (!text) {
    console.info(`[${label}] No updater output`);
    return;
  }

  console.info(`[${label}] Updater output start`);
  text.split(/\r?\n/).forEach((line) => {
    console.info(`[${label}] ${line}`);
  });
  console.info(`[${label}] Updater output end`);
}

const DEFAULT_TEAM_TIMEZONES = {
  ARG: "America/Argentina/Buenos_Aires",
  AUS: "Australia/Sydney",
  AUT: "Europe/Vienna",
  BEL: "Europe/Brussels",
  BRA: "America/Sao_Paulo",
  BGR: "Europe/Sofia",
  CAN: "America/Toronto",
  CAT: "Europe/Madrid",
  CHL: "America/Santiago",
  CHN: "Asia/Shanghai",
  COL: "America/Bogota",
  CRI: "America/Costa_Rica",
  CUB: "America/Havana",
  CZE: "Europe/Prague",
  DEU: "Europe/Berlin",
  DNK: "Europe/Copenhagen",
  EGY: "Africa/Cairo",
  ESP: "Europe/Madrid",
  EST: "Europe/Tallinn",
  FIN: "Europe/Helsinki",
  FRA: "Europe/Paris",
  GBR: "Europe/London",
  GRC: "Europe/Athens",
  GTM: "America/Guatemala",
  HKG: "Asia/Hong_Kong",
  HRV: "Europe/Zagreb",
  HUN: "Europe/Budapest",
  IDN: "Asia/Jakarta",
  IND: "Asia/Kolkata",
  ISL: "Atlantic/Reykjavik",
  ISR: "Asia/Jerusalem",
  ITA: "Europe/Rome",
  JPN: "Asia/Tokyo",
  KAZ: "Asia/Almaty",
  KOR: "Asia/Seoul",
  LTU: "Europe/Vilnius",
  LUX: "Europe/Luxembourg",
  LVA: "Europe/Riga",
  MDA: "Europe/Chisinau",
  MEX: "America/Mexico_City",
  MYS: "Asia/Kuala_Lumpur",
  NLD: "Europe/Amsterdam",
  NOR: "Europe/Oslo",
  PER: "America/Lima",
  POL: "Europe/Warsaw",
  PRT: "Europe/Lisbon",
  RCP: "Europe/Moscow",
  ROU: "Europe/Bucharest",
  SGP: "Asia/Singapore",
  SRB: "Europe/Belgrade",
  SVK: "Europe/Bratislava",
  SWE: "Europe/Stockholm",
  THA: "Asia/Bangkok",
  TUR: "Europe/Istanbul",
  TUT: "Europe/Minsk",
  TWN: "Asia/Taipei",
  UKR: "Europe/Kyiv",
  URY: "America/Montevideo",
  USA: "America/New_York",
  VNM: "Asia/Ho_Chi_Minh",
};
const PROFILE_AUDIT_FIELDS = [
  "id",
  "bga_nickname",
  "avatar",
  "name",
  "association",
  "status",
  "email",
  "master_title",
  "master_title_date",
  "team_captain",
  "telegram",
  "whatsapp",
  "discord",
  "instagram",
  "contact_email",
];
const NEWS_EDITOR_AUDIT_FIELDS = [
  "id",
  "profile_id",
  "access_type",
  "tournament_id",
  "country_id",
  "local_website_id",
  "streamer_id",
  "is_captain",
  "is_streamer",
];
const NEWS_AUDIT_FIELDS = [
  "id",
  "is_proposal",
  "status",
  "significance",
  "media_type",
  "category",
  "association_id",
  "tournament_id",
  "match_id",
  "local_website_id",
  "streamer_id",
  "youtube_video_id",
  "associations",
  "time_utc",
  "image",
  "title",
  "short_title",
  "short_description",
  "description",
  "deleted_at",
  "deleted_by",
];
const MOBILE_MENU_ITEM_AUDIT_FIELDS = [
  "id",
  "parent_id",
  "menu_area",
  "item_type",
  "label",
  "url",
  "open_in_new_tab",
  "sort_order",
  "is_visible",
];
const ICON_AUDIT_FIELDS = [
  "id",
  "name",
  "icon_link",
  "category",
  "association_id",
  "local_website_id",
  "streamer_id",
];
const MATCH_AUDIT_FIELDS = [
  "id",
  "tournament_id",
  "is_test",
  "time_utc",
  "proposed_time_utc",
  "proposed_time_by_team_id",
  "proposed_time_status",
  "lineup_type",
  "lineup_deadline_h",
  "lineup_deadline_utc",
  "lineups_published_at",
  "team_1_lineup_added",
  "team_2_lineup_added",
  "number_of_duels",
  "team_1",
  "team_2",
  "team_1_hint",
  "team_2_hint",
  "status",
  "dw1",
  "dw2",
  "gw1",
  "gw2",
  "stage",
  "group",
  "round_name",
  "round_order",
  "round_dates",
  "round_short_name",
  "match_short_name",
  "third_place_match",
  "main_event",
  "knockout_id",
  "next_game_win",
  "next_game_lose",
  "multiple_elimination_stage",
  "badge_name",
  "badge_color",
];
const FRIENDLY_FIND_AUDIT_FIELDS = [
  "id",
  "team",
  "dates",
  "time_1",
  "time_2",
  "number_of_players",
];
const LINEUP_AUDIT_FIELDS = [
  "id",
  "tournament_id",
  "match_id",
  "duel_number",
  "duel_format",
  "time_utc",
  "custom_time",
  "player_1_id",
  "player_2_id",
  "dw1",
  "dw2",
  "status",
  "ranking",
];
const TOURNAMENT_ACCESS_TYPES = {
  FRIENDLY: "Friendly",
  OFFICIAL: "Official",
};
const TOURNAMENT_TYPES = {
  INDIVIDUALS: "Individuals",
  TEAMS: "Teams",
  CLUBS: "Clubs",
  NATIONAL: "National",
};
const STANDINGS_SCORING = {
  STANDARD: "standard",
  BOUNTY_TPR: "bounty_tpr",
};
const TEAM_TYPES = {
  NATIONAL: "National",
  CLUB: "Club",
};
const TOURNAMENT_ACCESS_ROLES = {
  ADMIN: "admin",
  CAPTAIN: "captain",
};
const MATCH_TIME_PROPOSAL_STATUSES = {
  PENDING: "pending",
  ACCEPTED: "accepted",
  CHANGE_PENDING: "change_pending",
};
const TOURNAMENT_PLAYER_HUB_VISIBILITY = {
  VISIBLE: "Visible",
  HIDDEN: "Hidden",
};
const NEWS_EDITOR_ACCESS_TYPES = {
  LOCAL: "local",
  LOCAL_WEBSITE: "local_website",
  TOURNAMENT: "tournament",
  GLOBAL: "global",
  YOUTUBE: "youtube",
};
const MOBILE_MENU_AREAS = {
  TOP: "top",
  DRAWER: "drawer",
};
const MOBILE_MENU_ITEM_TYPES = {
  LINK: "link",
  GROUP: "group",
};
const TOURNAMENT_LINEUP_SIZE_TYPES = {
  FIXED: 1,
  FLEXIBLE: 2,
};
const DEFAULT_TOURNAMENT_TEAM_SIZE = 10;
const TOURNAMENT_FORMATS = ["Free Play", "1 Stage", "2 Stages", "3 Stages", "Leagues"];
const TOURNAMENT_STAGE_FORMATS = [
  "Round-robin",
  "Swiss",
  "Single Elimination",
  "Double Elimination",
];
const STANDINGS_STAGES = ["Stage 1", "Stage 2"];
const SYSTEM_SETTING_DEFINITIONS = [
  {
    key: "gg_rating_base_date",
    label: "GG rating base date",
    description: "Date from which current GG rating recalculation starts.",
    value_type: "date",
    default_value: null,
    sort_order: 10,
  },
  {
    key: "gg_rating_delta_start_date",
    label: "GG rating delta start date",
    description: "Date from which GG rating period delta is calculated.",
    value_type: "date",
    default_value: null,
    sort_order: 20,
  },
  {
    key: "gg_rating_last_update_date",
    label: "GG rating last update date",
    description: "Date when GG ratings were last recalculated. Can also be set manually.",
    value_type: "date",
    default_value: null,
    sort_order: 30,
  },
  {
    key: "bga_replay_archive_retry_minutes",
    label: "BGA replay archive retry delay",
    description: "Minutes to wait before checking a BGA replay archive after requesting it.",
    value_type: "integer",
    default_value: "2",
    min_value: 1,
    max_value: 60,
    sort_order: 40,
  },
];
const SYSTEM_SETTING_KEYS = new Set(SYSTEM_SETTING_DEFINITIONS.map((setting) => setting.key));

function serializeSystemSetting(row) {
  if (!row) return null;
  const definition = SYSTEM_SETTING_DEFINITIONS.find(
    (setting) => setting.key === row.setting_key
  );
  return {
    ...row,
    min_value: definition?.min_value ?? null,
    max_value: definition?.max_value ?? null,
  };
}
const PROFILE_GG_ELO_SCRIPT_ID = "profile-gg-elo";
let profileGgEloScriptRunning = false;
let profileGgEloAutoRunQueued = false;
let profileGgEloAutoRunPromise = null;
const PROFILE_BGA_DATA_SCRIPT_ID = "profile-bga-data";
let profileBgaDataJob = null;
let profileBgaDataProcess = null;
let profileBgaDataJobStarting = false;
let profileBgaDataStoreReadyPromise = null;
let profileBgaDataPersistenceQueue = Promise.resolve();

function ensureProfileBgaDataStoreReady() {
  if (profileBgaDataStoreReadyPromise) return profileBgaDataStoreReadyPromise;
  profileBgaDataStoreReadyPromise = adminScriptRunStore.ensureSchema()
    .then(() => adminScriptRunStore.interruptRunningRuns(
      PROFILE_BGA_DATA_SCRIPT_ID,
      "The auth server restarted before the BGA profile data update finished."
    ))
    .catch((error) => {
      profileBgaDataStoreReadyPromise = null;
      throw error;
    });
  return profileBgaDataStoreReadyPromise;
}

function enqueueProfileBgaDataPersistence(operation) {
  const execute = () => Promise.resolve().then(operation);
  const task = profileBgaDataPersistenceQueue.then(execute, execute);
  profileBgaDataPersistenceQueue = task.catch((error) => {
    console.error("Failed to persist profile BGA data job progress", error);
  });
  return task;
}

function quoteSqlIdentifier(identifier) {
  return `"${String(identifier || "").replaceAll('"', '""')}"`;
}

function addColumnIfMissing(columns, tableName, columnName, sqlDefinition) {
  if (columns.some((col) => col.name === columnName)) return;

  db.run(`ALTER TABLE ${quoteSqlIdentifier(tableName)} ADD COLUMN ${quoteSqlIdentifier(columnName)} ${sqlDefinition}`, (alterErr) => {
    if (alterErr) {
      console.error(`Failed to add ${columnName} column to ${tableName}`, alterErr);
    }
  });
}

function normalizeEntityId(value) {
  return String(value || "")
    .trim()
    .toUpperCase()
    .replace(/[^A-Z0-9]+/g, "_")
    .replace(/^_+|_+$/g, "");
}

function buildAssociationCode(name, usedCodes, fallbackIndex) {
  const base = normalizeEntityId(name) || `ASSOCIATION_${fallbackIndex}`;
  let candidate = base;
  let suffix = 2;
  while (usedCodes.has(candidate)) {
    candidate = `${base}_${suffix}`;
    suffix += 1;
  }
  usedCodes.add(candidate);
  return candidate;
}

function normalizeNullableText(value) {
  const normalized = String(value || "").trim();
  return normalized || null;
}

function normalizeDateOnly(value) {
  const normalized = normalizeNullableText(value);
  if (!normalized) return null;
  if (!/^\d{4}-\d{2}-\d{2}$/.test(normalized)) return null;
  const date = new Date(`${normalized}T00:00:00.000Z`);
  if (Number.isNaN(date.getTime())) return null;
  return date.toISOString().slice(0, 10) === normalized ? normalized : null;
}

function normalizeYouTubeVideoId(value) {
  const raw = String(value || "").trim();
  if (!raw) return null;

  const getCandidateId = (candidate) => {
    const text = String(candidate || "").trim();
    const match = text.match(/^([A-Za-z0-9_-]{11})(?:[^A-Za-z0-9_-]|$)/);
    return match ? match[1] : null;
  };

  const directId = getCandidateId(raw);
  if (directId && raw === directId) return directId;

  const parseUrl = (valueToParse) => {
    const input = String(valueToParse || "").trim();
    if (!input) return null;
    const urlSource = /^https?:\/\//i.test(input) ? input : `https://${input}`;
    let url = null;
    try {
      url = new URL(urlSource);
    } catch (_error) {
      return null;
    }

    const host = String(url.hostname || "").toLowerCase().replace(/^www\./, "").replace(/^m\./, "");
    const isShortHost = host === "youtu.be";
    const isYouTubeHost = host === "youtube.com"
      || host.endsWith(".youtube.com")
      || host === "youtube-nocookie.com"
      || host.endsWith(".youtube-nocookie.com");
    if (!isShortHost && !isYouTubeHost) return null;

    const queryVideoId = getCandidateId(url.searchParams.get("v"))
      || getCandidateId(url.searchParams.get("vi"));
    if (queryVideoId) return queryVideoId;

    const nestedUrl = url.searchParams.get("u") || url.searchParams.get("url");
    if (nestedUrl) {
      const nestedVideoId = normalizeYouTubeVideoId(nestedUrl)
        || (String(nestedUrl).startsWith("/") ? normalizeYouTubeVideoId(`https://youtube.com${nestedUrl}`) : null);
      if (nestedVideoId) return nestedVideoId;
    }

    const pathParts = url.pathname.split("/").filter(Boolean);
    if (isShortHost) return getCandidateId(pathParts[0]);

    const videoPathKeys = new Set(["embed", "live", "shorts", "v", "video"]);
    for (let index = 0; index < pathParts.length; index += 1) {
      if (videoPathKeys.has(String(pathParts[index] || "").toLowerCase())) {
        const pathVideoId = getCandidateId(pathParts[index + 1]);
        if (pathVideoId) return pathVideoId;
      }
    }
    return null;
  };

  const urlVideoId = parseUrl(raw);
  if (urlVideoId) return urlVideoId;

  const fallbackMatch = raw.match(/(?:youtu\.be\/|youtube(?:-nocookie)?\.com\/(?:watch\?[^#\s]*v=|embed\/|live\/|shorts\/|v\/|video\/))([A-Za-z0-9_-]{11})(?:[^A-Za-z0-9_-]|$)/i);
  return fallbackMatch ? fallbackMatch[1] : null;
}

function normalizePositiveInteger(value) {
  const normalized = Number.parseInt(String(value ?? "").trim(), 10);
  return Number.isInteger(normalized) && normalized > 0 ? normalized : null;
}

function normalizeIntegerOrNull(value) {
  const raw = String(value ?? "").trim();
  if (!raw) return null;
  const normalized = Number.parseInt(raw, 10);
  return Number.isInteger(normalized) ? normalized : null;
}

function normalizeNumberOrNull(value) {
  const raw = String(value ?? "").trim();
  if (!raw) return null;
  const normalized = Number(raw);
  return Number.isFinite(normalized) ? normalized : null;
}

function normalizeChallengePeriodStatus(value) {
  const normalized = String(value || "").trim().toLowerCase();
  return CHALLENGE_PERIOD_STATUSES.has(normalized) ? normalized : "draft";
}

function challengePeriodStatusExpiresPendingRequests(status) {
  return CHALLENGE_PERIOD_PENDING_EXPIRING_STATUSES.has(String(status || "").trim().toLowerCase());
}

function normalizeUtcTimestamp(value) {
  const raw = String(value || "").trim();
  if (!raw) return null;
  const normalized = /^\d{4}-\d{2}-\d{2} \d{2}:\d{2}(:\d{2})?$/.test(raw)
    ? raw.replace(" ", "T") + (raw.endsWith("Z") ? "" : "Z")
    : raw;
  const date = new Date(normalized);
  if (Number.isNaN(date.getTime())) return null;
  return date.toISOString();
}

function buildChallengePeriodId(name, playStartsAt) {
  const namePart = normalizeEntityId(name).toLowerCase() || "challenge_period";
  const datePart = String(playStartsAt || "")
    .slice(0, 10)
    .replace(/[^0-9]/g, "");
  return `${namePart}${datePart ? `_${datePart}` : ""}_${Date.now().toString(36)}`;
}

function normalizeNewsEditorAccessType(value) {
  const normalized = String(value || "").trim().toLowerCase();
  if (normalized === NEWS_EDITOR_ACCESS_TYPES.LOCAL) return NEWS_EDITOR_ACCESS_TYPES.LOCAL;
  if (
    normalized === NEWS_EDITOR_ACCESS_TYPES.LOCAL_WEBSITE
    || normalized === "local website"
    || normalized === "local-website"
  ) {
    return NEWS_EDITOR_ACCESS_TYPES.LOCAL_WEBSITE;
  }
  if (normalized === NEWS_EDITOR_ACCESS_TYPES.TOURNAMENT) return NEWS_EDITOR_ACCESS_TYPES.TOURNAMENT;
  if (normalized === NEWS_EDITOR_ACCESS_TYPES.GLOBAL) return NEWS_EDITOR_ACCESS_TYPES.GLOBAL;
  if (normalized === NEWS_EDITOR_ACCESS_TYPES.YOUTUBE) return NEWS_EDITOR_ACCESS_TYPES.YOUTUBE;
  return null;
}

async function resolveAssociationId(value) {
  const raw = String(value || "").trim();
  if (!raw) return null;
  const normalizedCode = normalizeEntityId(raw);
  const row = await dbGetAsync(
    `
      SELECT COALESCE(NULLIF(trim(code), ''), printf('ASSOCIATION_%s', rowid)) AS id
      FROM associations
      WHERE upper(trim(COALESCE(code, ''))) = upper(?)
         OR lower(trim(COALESCE(name, ''))) = lower(?)
      LIMIT 1
    `,
    [normalizedCode, raw]
  );
  return String(row?.id || "").trim() || null;
}

function normalizeLocalWebsiteName(value) {
  const raw = String(value || "").trim().replace(/\s+/g, " ");
  return raw || null;
}

async function loadLocalWebsiteById(localWebsiteId) {
  const normalizedId = normalizePositiveInteger(localWebsiteId);
  if (!normalizedId) return null;
  return dbGetAsync(
    `
      SELECT
        lw.id,
        COALESCE(NULLIF(trim(lw.name), ''), NULLIF(trim(lw.url), '')) AS name,
        COALESCE(NULLIF(trim(lw.name), ''), NULLIF(trim(lw.url), '')) AS url,
        lw.country_id,
        lw.created_by,
        lw.updated_by,
        lw.created_at,
        lw.updated_at,
        a.name AS country_name,
        a.flag AS country_flag
      FROM local_websites lw
      LEFT JOIN associations a
        ON upper(trim(COALESCE(a.code, ''))) = upper(trim(COALESCE(lw.country_id, '')))
      WHERE lw.id = ?
      LIMIT 1
    `,
    [normalizedId]
  );
}

async function loadNewsEditorById(newsEditorId) {
  const normalizedId = Number(newsEditorId);
  if (!Number.isInteger(normalizedId) || normalizedId <= 0) return null;
  return dbGetAsync(
    `
      SELECT
        ne.id,
        ne.profile_id,
        ne.access_type,
        ne.tournament_id,
        ne.country_id,
        ne.local_website_id,
        ne.streamer_id,
        COALESCE(ne.is_captain, 0) AS is_captain,
        COALESCE(ne.is_streamer, 0) AS is_streamer,
        ne.created_by,
        ne.updated_by,
        ne.created_at,
        ne.updated_at,
        p.bga_nickname AS profile_bga_nickname,
        p.name AS profile_name,
        p.avatar AS profile_avatar,
        a.name AS country_name,
        a.flag AS country_flag,
        COALESCE(t.short_title, t.name) AS tournament_name,
        COALESCE(NULLIF(trim(lw.name), ''), NULLIF(trim(lw.url), '')) AS local_website_name,
        COALESCE(NULLIF(trim(lw.name), ''), NULLIF(trim(lw.url), '')) AS local_website_url,
        lw.country_id AS local_website_country_id,
        lwa.name AS local_website_country_name,
        lwa.flag AS local_website_country_flag,
        s.name AS streamer_name
      FROM news_editors ne
      LEFT JOIN profiles p
        ON trim(COALESCE(p.id, '')) = trim(COALESCE(ne.profile_id, ''))
       AND p.deleted_at IS NULL
      LEFT JOIN associations a
        ON upper(trim(COALESCE(a.code, ''))) = upper(trim(COALESCE(ne.country_id, '')))
      LEFT JOIN tournaments t
        ON upper(trim(COALESCE(t.id, ''))) = upper(trim(COALESCE(ne.tournament_id, '')))
      LEFT JOIN local_websites lw
        ON lw.id = ne.local_website_id
      LEFT JOIN associations lwa
        ON upper(trim(COALESCE(lwa.code, ''))) = upper(trim(COALESCE(lw.country_id, '')))
      LEFT JOIN streamers s
        ON s.id = ne.streamer_id
       AND s.deleted_at IS NULL
      WHERE ne.id = ?
      LIMIT 1
    `,
    [normalizedId]
  );
}

async function getNewsEditorAccessForUser(user) {
  const isAdmin = Number(user?.admin) === 1;
  const profileId = String(user?.player_id || "").trim();
  if (isAdmin) {
    return {
      isAdmin,
      isNewsEditor: true,
      profileId,
      entries: [],
      hasGlobalAccess: true,
      localCountryIds: [],
      localWebsiteIds: [],
      tournamentIds: [],
      tournamentCategories: [],
      youtubeStreamerIds: [],
    };
  }
  if (!profileId) {
    return {
      isAdmin,
      isNewsEditor: false,
      profileId,
      entries: [],
      hasGlobalAccess: false,
      localCountryIds: [],
      localWebsiteIds: [],
      tournamentIds: [],
      tournamentCategories: [],
      youtubeStreamerIds: [],
    };
  }

  const rows = await dbAllAsync(
    `
      SELECT
        ne.id,
        ne.access_type,
        ne.tournament_id,
        ne.country_id,
        ne.local_website_id,
        ne.streamer_id,
        NULLIF(trim(t.category), '') AS tournament_category
      FROM news_editors ne
      LEFT JOIN tournaments t
        ON upper(trim(COALESCE(t.id, ''))) = upper(trim(COALESCE(ne.tournament_id, '')))
      WHERE trim(COALESCE(ne.profile_id, '')) = trim(?)
    `,
    [profileId]
  );
  const entries = (rows || [])
    .map((row) => ({
      id: row?.id,
      access_type: normalizeNewsEditorAccessType(row?.access_type),
      tournament_id: normalizeNullableText(row?.tournament_id),
      country_id: normalizeNullableText(row?.country_id),
      local_website_id: normalizePositiveInteger(row?.local_website_id),
      streamer_id: normalizePositiveInteger(row?.streamer_id),
      tournament_category: normalizeCategoryName(row?.tournament_category),
    }))
    .filter((entry) => entry.access_type);
  const editableEntries = entries.filter((entry) => entry.access_type !== NEWS_EDITOR_ACCESS_TYPES.YOUTUBE);
  const hasGlobalAccess = editableEntries.some((entry) => entry.access_type === NEWS_EDITOR_ACCESS_TYPES.GLOBAL);
  const localCountryIds = Array.from(new Set(editableEntries
    .filter((entry) => entry.access_type === NEWS_EDITOR_ACCESS_TYPES.LOCAL)
    .map((entry) => String(entry.country_id || "").trim().toUpperCase())
    .filter(Boolean)));
  const localWebsiteIds = Array.from(new Set(editableEntries
    .filter((entry) => entry.access_type === NEWS_EDITOR_ACCESS_TYPES.LOCAL_WEBSITE)
    .map((entry) => normalizePositiveInteger(entry.local_website_id))
    .filter(Boolean)));
  const tournamentIds = Array.from(new Set(editableEntries
    .filter((entry) => entry.access_type === NEWS_EDITOR_ACCESS_TYPES.TOURNAMENT)
    .map((entry) => String(entry.tournament_id || "").trim())
    .filter(Boolean)));
  const tournamentCategories = Array.from(new Set(editableEntries
    .filter((entry) => entry.access_type === NEWS_EDITOR_ACCESS_TYPES.TOURNAMENT)
    .map((entry) => normalizeCategoryName(entry.tournament_category))
    .filter(Boolean)));
  const youtubeStreamerIds = Array.from(new Set(entries
    .filter((entry) => entry.access_type === NEWS_EDITOR_ACCESS_TYPES.YOUTUBE)
    .map((entry) => normalizePositiveInteger(entry.streamer_id))
    .filter(Boolean)));
  return {
    isAdmin,
    isNewsEditor: entries.length > 0,
    profileId,
    entries,
    hasGlobalAccess,
    localCountryIds,
    localWebsiteIds,
    tournamentIds,
    tournamentCategories,
    youtubeStreamerIds,
  };
}

async function canManageNewsItem(access, newsItem) {
  if (access?.isAdmin) return true;
  if (!access?.isNewsEditor || !String(access?.profileId || "").trim()) return false;
  const accessError = await validateNewsPayloadAccess(access, {
    significance: newsItem?.significance,
    category: newsItem?.category,
    association_id: newsItem?.association_id,
    local_website_id: newsItem?.local_website_id,
    tournament_id: newsItem?.tournament_id,
    streamer_id: newsItem?.streamer_id,
  });
  return !accessError;
}

function sendNewsEditorAccessDenied(res) {
  return res.status(403).json({
    ok: false,
    message: "This section is available only to users added to news editors.",
  });
}

function newsAccessListIncludes(values, value) {
  const normalizedValue = String(value || "").trim().toLowerCase();
  if (!normalizedValue) return false;
  return (Array.isArray(values) ? values : []).some((entry) => (
    String(entry || "").trim().toLowerCase() === normalizedValue
  ));
}

async function getNewsCategoryKind(categoryName) {
  const name = normalizeCategoryName(categoryName);
  if (!name) return "none";
  if (name.toLowerCase() === "local") return "local";
  if (name.toLowerCase() === "local website") return "local_website";
  if (name.toLowerCase() === "youtube") return "youtube";

  const row = await dbGetAsync(
    `
      SELECT
        COALESCE((
          SELECT COALESCE(is_tournament, 0)
          FROM categories
          WHERE lower(trim(COALESCE(name, ''))) = lower(trim(?))
          LIMIT 1
        ), 0) AS is_tournament,
        EXISTS (
          SELECT 1
          FROM tournaments
          WHERE lower(trim(COALESCE(category, ''))) = lower(trim(?))
          LIMIT 1
        ) AS has_tournaments
    `,
    [name, name]
  );
  return Number(row?.is_tournament) === 1 || Number(row?.has_tournaments) === 1
    ? "tournament"
    : "other";
}

async function loadNewsTournamentMeta(tournamentId) {
  const normalizedTournamentId = normalizeNullableText(tournamentId);
  if (!normalizedTournamentId) return null;
  return dbGetAsync(
    `
      SELECT
        id,
        NULLIF(trim(category), '') AS category
      FROM tournaments
      WHERE upper(trim(COALESCE(id, ''))) = upper(trim(?))
      LIMIT 1
    `,
    [normalizedTournamentId]
  );
}

async function loadNewsMatchMeta(matchId) {
  const normalizedMatchId = normalizeNullableText(matchId);
  if (!normalizedMatchId) return null;
  return dbGetAsync(
    `
      SELECT
        id,
        tournament_id
      FROM matches
      WHERE trim(COALESCE(id, '')) = trim(?)
        AND deleted_at IS NULL
      LIMIT 1
    `,
    [normalizedMatchId]
  );
}

async function loadActiveStreamerById(streamerId) {
  const normalizedStreamerId = normalizePositiveInteger(streamerId);
  if (!normalizedStreamerId) return null;
  return dbGetAsync(
    `
      SELECT
        s.id,
        s.name,
        COALESCE(NULLIF(trim(s.short_name), ''), s.name) AS short_name,
        s.avatar,
        s.profile_id
      FROM streamers s
      WHERE s.id = ?
        AND s.deleted_at IS NULL
      LIMIT 1
    `,
    [normalizedStreamerId]
  );
}

async function validateNewsPayloadAccess(access, payload) {
  if (!access || access.isAdmin) return null;

  const significance = normalizeNewsSignificance(payload?.significance);
  const category = normalizeCategoryName(payload?.category);
  const associationId = normalizeNullableText(payload?.association_id);
  const localWebsiteId = normalizePositiveInteger(payload?.local_website_id ?? payload?.localWebsiteId);
  const tournamentId = normalizeNullableText(payload?.tournament_id);
  const streamerId = normalizePositiveInteger(payload?.streamer_id ?? payload?.streamerId);

  if (significance === "Major" && !access.hasGlobalAccess) {
    return "Major news requires global news editor access.";
  }
  if (!category) {
    return "category is required for your news editor access.";
  }

  const categoryKind = await getNewsCategoryKind(category);
  if (categoryKind === "youtube") {
    if (significance !== "Regular") {
      return "YouTube news requires Regular significance.";
    }
    if (!streamerId) return "streamer_id is required for YouTube news.";
    if (!newsAccessListIncludes(access.youtubeStreamerIds, String(streamerId))) {
      return "streamer_id is not allowed for your news editor access.";
    }
    return null;
  }

  if (access.hasGlobalAccess) {
    if (categoryKind === "local" && !associationId) {
      return "association_id is required for local news.";
    }
    if (categoryKind === "local_website" && !localWebsiteId) {
      return "local_website_id is required for Local Website news.";
    }
    if (categoryKind === "tournament" && tournamentId) {
      const tournament = await loadNewsTournamentMeta(tournamentId);
      if (!tournament) return "tournament_id must reference an existing tournament.";
      if (!newsAccessListIncludes([tournament.category], category)) {
        return "tournament_id must match the selected news category.";
      }
    }
    return null;
  }

  if (categoryKind === "local") {
    if (!associationId) return "association_id is required for local news.";
    if (!newsAccessListIncludes(access.localCountryIds, associationId)) {
      return "association_id is not allowed for your news editor access.";
    }
    return null;
  }

  if (categoryKind === "local_website") {
    if (!localWebsiteId) return "local_website_id is required for Local Website news.";
    if (!newsAccessListIncludes(access.localWebsiteIds, String(localWebsiteId))) {
      return "local_website_id is not allowed for your news editor access.";
    }
    return null;
  }

  if (categoryKind === "tournament") {
    if (!tournamentId) return "tournament_id is required for tournament news.";
    if (!newsAccessListIncludes(access.tournamentIds, tournamentId)) {
      return "tournament_id is not allowed for your news editor access.";
    }
    const tournament = await loadNewsTournamentMeta(tournamentId);
    if (!tournament) return "tournament_id must reference an existing tournament.";
    if (!newsAccessListIncludes([tournament.category], category)) {
      return "tournament_id must match the selected news category.";
    }
    return null;
  }

  return "category is not allowed for your news editor access.";
}

function normalizeNewsSignificance(value) {
  const raw = String(value || "").trim().toLowerCase();
  if (raw === "important") return "Important";
  if (raw === "major") return "Major";
  return "Regular";
}

function normalizeNewsStatus(value) {
  const raw = String(value || "").trim().toLowerCase();
  return raw === "published" ? "Published" : "Draft";
}

function normalizeNewsMediaType(value, significance = "Regular") {
  const normalizedSignificance = normalizeNewsSignificance(significance);
  if (normalizedSignificance === "Major") return "image";
  if (normalizedSignificance === "Regular") return "icon";
  const raw = String(value || "").trim().toLowerCase();
  return raw === "image" ? "image" : "icon";
}

function normalizeCategoryName(value) {
  const raw = String(value || "").trim();
  if (!raw) return null;
  return raw.replace(/\s+/g, " ");
}

async function resolveCategoryName(value) {
  const raw = normalizeCategoryName(value);
  if (!raw) return null;
  const row = await dbGetAsync(
    `
      SELECT name
      FROM categories
      WHERE lower(trim(COALESCE(name, ''))) = lower(trim(?))
      LIMIT 1
    `,
    [raw]
  );
  return normalizeCategoryName(row?.name);
}

async function resolveTournamentCategoryName(value) {
  const raw = normalizeCategoryName(value);
  if (!raw) return null;
  const row = await dbGetAsync(
    `
      SELECT name
      FROM categories
      WHERE lower(trim(COALESCE(name, ''))) = lower(trim(?))
        AND COALESCE(is_tournament, 0) = 1
      LIMIT 1
    `,
    [raw]
  );
  return normalizeCategoryName(row?.name);
}

async function resolveNewsCategory(value) {
  return resolveCategoryName(value);
}

async function resolveIconCategory(value) {
  return resolveCategoryName(value);
}

function normalizeNewsAssociations(value) {
  const rawItems = Array.isArray(value)
    ? value
    : parseJsonOrNull(value);
  if (!Array.isArray(rawItems)) return [];
  return Array.from(new Set(
    rawItems
      .map((item) => normalizeEntityId(item?.id ?? item?.code ?? item))
      .filter(Boolean)
  ));
}

async function resolveNewsAssociations(values) {
  const normalized = normalizeNewsAssociations(values);
  if (!normalized.length) return [];
  const resolved = [];
  for (const value of normalized) {
    const resolvedId = await resolveAssociationId(value);
    if (resolvedId && !resolved.includes(resolvedId)) {
      resolved.push(resolvedId);
    }
  }
  return resolved;
}

async function resolveNewsAssociationValue(value) {
  const raw = String(value || "").trim();
  if (!raw) return null;
  return resolveAssociationId(raw);
}

function extractUploadedImageKeys(value) {
  const raw = String(value || "");
  if (!raw) return [];
  const keys = [];
  const pattern = /(?:^|[/"'(=\s])uploads\/images\/\d{4}\/\d{2}\/([^/?#"'()<>\s]+)\//gi;
  let match = pattern.exec(raw);
  while (match) {
    const key = String(match[1] || "").trim();
    if (key) {
      try {
        keys.push(decodeURIComponent(key));
      } catch (_error) {
        keys.push(key);
      }
    }
    match = pattern.exec(raw);
  }
  return keys;
}

function normalizeNewsGalleryImageRefs(value) {
  if (!Array.isArray(value)) return [];
  return value
    .map((item) => {
      if (typeof item === "string" || typeof item === "number") {
        return { value: String(item || "").trim(), imageId: normalizePositiveInteger(item), imageKey: null };
      }
      if (!item || typeof item !== "object") return null;
      const imageId = normalizePositiveInteger(item.image_id ?? item.imageId ?? item.id);
      const imageKey = normalizeNullableText(item.image_key ?? item.imageKey);
      const valueRef = normalizeNullableText(
        item.url
          ?? item.src
          ?? item.image
          ?? item.image_url
          ?? item.imageUrl
          ?? item.public_url
          ?? item.publicUrl
          ?? item.storage_path
          ?? item.storagePath
      );
      return { value: valueRef, imageId, imageKey };
    })
    .filter(Boolean);
}

async function resolveNewsImageReference(ref) {
  const imageId = normalizePositiveInteger(ref?.imageId);
  if (imageId) {
    const row = await dbGetAsync(
      "SELECT id FROM images WHERE id = ? AND deleted_at IS NULL LIMIT 1",
      [imageId]
    );
    if (row?.id) return row.id;
  }

  const imageKey = normalizeNullableText(ref?.imageKey)
    || extractUploadedImageKeys(ref?.value)[0]
    || null;
  if (!imageKey) return null;
  const row = await dbGetAsync(
    "SELECT id FROM images WHERE image_key = ? AND deleted_at IS NULL LIMIT 1",
    [imageKey]
  );
  return row?.id || null;
}

async function syncNewsImageables(newsId, payload) {
  const normalizedNewsId = normalizePositiveInteger(newsId);
  if (!normalizedNewsId) return;

  const refs = [];
  const coverKeys = extractUploadedImageKeys(payload?.image);
  coverKeys.slice(0, 1).forEach((imageKey) => {
    refs.push({
      imageKey,
      type: NEWS_IMAGEABLE_TYPES.NEWS,
      role: "cover",
      sortOrder: 0,
    });
  });

  extractUploadedImageKeys(payload?.description).forEach((imageKey, index) => {
    refs.push({
      imageKey,
      type: NEWS_IMAGEABLE_TYPES.NEWS,
      role: "body",
      sortOrder: index,
    });
  });

  const galleryRefs = normalizeNewsGalleryImageRefs(
    payload?.gallery_images
      ?? payload?.galleryImages
      ?? payload?.gallery
  );
  galleryRefs.forEach((ref, index) => {
    refs.push({
      ...ref,
      type: NEWS_IMAGEABLE_TYPES.NEWS,
      role: "gallery",
      sortOrder: index,
    });
  });

  await dbRunAsync(
    `
      DELETE FROM imageables
      WHERE imageable_type = ?
        AND imageable_id = ?
    `,
    [NEWS_IMAGEABLE_TYPES.NEWS, String(normalizedNewsId)]
  );

  for (const ref of refs) {
    const imageId = await resolveNewsImageReference(ref);
    if (!imageId) continue;
    await dbRunAsync(
      `
        INSERT INTO imageables (
          image_id,
          imageable_type,
          imageable_id,
          role,
          sort_order,
          created_at,
          updated_at
        )
        VALUES (?, ?, ?, ?, ?, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
      `,
      [
        imageId,
        ref.type,
        String(normalizedNewsId),
        ref.role,
        normalizeIntegerOrNull(ref.sortOrder) ?? 0,
      ]
    );
  }
}

async function loadNewsById(newsId) {
  const normalizedId = Number(newsId);
  if (!Number.isInteger(normalizedId) || normalizedId <= 0) return null;
  const row = await dbGetAsync(
    `
      SELECT
        n.id,
        COALESCE(n.is_proposal, 0) AS is_proposal,
        n.status,
        n.significance,
        n.media_type,
        n.category,
        n.association_id,
        n.tournament_id,
        n.match_id,
        n.local_website_id,
        n.streamer_id,
        n.youtube_video_id,
        n.associations,
        n.time_utc,
        n.image,
        n.title,
        n.short_title,
        n.short_description,
        n.description,
        n.created_by,
        n.updated_by,
        n.deleted_by,
        n.created_at,
        n.updated_at,
        n.deleted_at,
        a.name AS association_name,
        a.flag AS association_flag,
        COALESCE(t.short_title, t.name) AS tournament_name,
        t.logo AS tournament_logo,
        m.round_name AS match_round_name,
        m.team_1 AS match_team_1,
        m.team_2 AS match_team_2,
        m.time_utc AS match_time_utc,
        m.status AS match_status,
        a1.flag AS match_team_1_flag,
        a2.flag AS match_team_2_flag,
        COALESCE(NULLIF(trim(lw.name), ''), NULLIF(trim(lw.url), '')) AS local_website_name,
        COALESCE(NULLIF(trim(lw.name), ''), NULLIF(trim(lw.url), '')) AS local_website_url,
        lw.country_id AS local_website_country_id,
        lwa.name AS local_website_country_name,
        lwa.flag AS local_website_country_flag,
        s.name AS streamer_name,
        COALESCE(NULLIF(trim(s.short_name), ''), s.name) AS streamer_short_name,
        s.avatar AS streamer_avatar
      FROM news n
      LEFT JOIN associations a
        ON upper(trim(COALESCE(NULLIF(a.code, ''), printf('ASSOCIATION_%s', a.rowid)))) = upper(trim(COALESCE(n.association_id, '')))
      LEFT JOIN tournaments t
        ON upper(trim(COALESCE(t.id, ''))) = upper(trim(COALESCE(n.tournament_id, '')))
      LEFT JOIN matches m
        ON trim(COALESCE(m.id, '')) = trim(COALESCE(n.match_id, ''))
       AND m.deleted_at IS NULL
      LEFT JOIN associations a1
        ON upper(trim(COALESCE(a1.code, ''))) = upper(trim(COALESCE(m.team_1, '')))
      LEFT JOIN associations a2
        ON upper(trim(COALESCE(a2.code, ''))) = upper(trim(COALESCE(m.team_2, '')))
      LEFT JOIN local_websites lw
        ON lw.id = n.local_website_id
      LEFT JOIN associations lwa
        ON upper(trim(COALESCE(lwa.code, ''))) = upper(trim(COALESCE(lw.country_id, '')))
      LEFT JOIN streamers s
        ON s.id = n.streamer_id
       AND s.deleted_at IS NULL
      WHERE n.id = ?
        AND n.deleted_at IS NULL
      LIMIT 1
    `,
    [normalizedId]
  );
  if (!row) return null;
  const associationIds = normalizeNewsAssociations(row.associations);
  let associations = [];
  if (associationIds.length) {
    const placeholders = associationIds.map(() => "?").join(", ");
    const associationRows = await dbAllAsync(
      `
        SELECT
          COALESCE(NULLIF(trim(code), ''), printf('ASSOCIATION_%s', rowid)) AS id,
          name,
          flag
        FROM associations
        WHERE upper(trim(COALESCE(NULLIF(code, ''), printf('ASSOCIATION_%s', rowid)))) IN (${placeholders})
        ORDER BY lower(COALESCE(name, '')) ASC
      `,
      associationIds
    );
    const byId = new Map(
      (associationRows || []).map((item) => [String(item?.id || "").trim().toUpperCase(), item])
    );
    associations = associationIds.map((id) => {
      const meta = byId.get(String(id || "").trim().toUpperCase()) || null;
      return {
        id,
        name: String(meta?.name || id).trim(),
        flag: String(meta?.flag || "").trim(),
      };
    });
  }
  return {
    ...row,
    associations,
  };
}

async function loadIconById(iconId) {
  const normalizedId = Number(iconId);
  if (!Number.isInteger(normalizedId) || normalizedId <= 0) return null;
  return dbGetAsync(
    `
      SELECT
        i.id,
        i.name,
        i.icon_link,
        i.category,
        i.association_id,
        i.local_website_id,
        i.streamer_id,
        i.created_by,
        i.updated_by,
        i.created_at,
        i.updated_at,
        a.name AS association_name,
        a.flag AS association_flag,
        COALESCE(NULLIF(trim(lw.name), ''), NULLIF(trim(lw.url), '')) AS local_website_name,
        lw.country_id AS local_website_country_id,
        lwa.name AS local_website_country_name,
        lwa.flag AS local_website_country_flag,
        s.name AS streamer_name,
        s.avatar AS streamer_avatar
      FROM icons i
      LEFT JOIN associations a
        ON upper(trim(COALESCE(NULLIF(a.code, ''), printf('ASSOCIATION_%s', a.rowid)))) = upper(trim(COALESCE(i.association_id, '')))
      LEFT JOIN local_websites lw
        ON lw.id = i.local_website_id
      LEFT JOIN associations lwa
        ON upper(trim(COALESCE(lwa.code, ''))) = upper(trim(COALESCE(lw.country_id, '')))
      LEFT JOIN streamers s
        ON s.id = i.streamer_id
       AND s.deleted_at IS NULL
      WHERE i.id = ?
      LIMIT 1
    `,
    [normalizedId]
  );
}

async function loadCategoryById(categoryId) {
  const normalizedId = normalizePositiveInteger(categoryId);
  if (!normalizedId) return null;
  const row = await dbGetAsync(
    `
      SELECT
        id,
        name,
        sort_order,
        COALESCE(is_tournament, 0) AS is_tournament,
        created_at,
        updated_at
      FROM categories
      WHERE id = ?
      LIMIT 1
    `,
    [normalizedId]
  );
  return serializeCategory(row);
}

async function countCategoryReferences(categoryName) {
  const name = normalizeCategoryName(categoryName);
  if (!name) return { icons: 0, news: 0, tournaments: 0, total: 0 };
  const row = await dbGetAsync(
    `
      SELECT
        (SELECT COUNT(*) FROM icons WHERE lower(trim(COALESCE(category, ''))) = lower(trim(?))) AS icons,
        (SELECT COUNT(*) FROM news WHERE lower(trim(COALESCE(category, ''))) = lower(trim(?)) AND deleted_at IS NULL) AS news,
        (SELECT COUNT(*) FROM tournaments WHERE lower(trim(COALESCE(category, ''))) = lower(trim(?))) AS tournaments
    `,
    [name, name, name]
  );
  const icons = Number(row?.icons) || 0;
  const news = Number(row?.news) || 0;
  const tournaments = Number(row?.tournaments) || 0;
  return {
    icons,
    news,
    tournaments,
    total: icons + news + tournaments,
  };
}

async function countLocalWebsiteReferences(localWebsiteId) {
  const normalizedId = normalizePositiveInteger(localWebsiteId);
  if (!normalizedId) return { icons: 0, news: 0, news_editors: 0, total: 0 };
  const row = await dbGetAsync(
    `
      SELECT
        (SELECT COUNT(*) FROM icons WHERE local_website_id = ?) AS icons,
        (SELECT COUNT(*) FROM news WHERE local_website_id = ? AND deleted_at IS NULL) AS news,
        (SELECT COUNT(*) FROM news_editors WHERE local_website_id = ?) AS news_editors
    `,
    [normalizedId, normalizedId, normalizedId]
  );
  const icons = Number(row?.icons) || 0;
  const news = Number(row?.news) || 0;
  const newsEditors = Number(row?.news_editors) || 0;
  return {
    icons,
    news,
    news_editors: newsEditors,
    total: icons + news + newsEditors,
  };
}

async function deleteNewsEditorsForProfile(profileId) {
  const normalizedProfileId = String(profileId || "").trim();
  if (!normalizedProfileId) return;
  await dbRunAsync(
    `
      DELETE FROM news_editors
      WHERE trim(COALESCE(profile_id, '')) = trim(?)
    `,
    [normalizedProfileId]
  );
}

async function syncCaptainNewsEditorForProfile(profileId, actorPlayerId = null) {
  const normalizedProfileId = String(profileId || "").trim();
  if (!normalizedProfileId) return;

  const profileRow = await dbGetAsync(
    `
      SELECT
        id,
        association,
        COALESCE(team_captain, 0) AS team_captain,
        deleted_at
      FROM profiles
      WHERE trim(COALESCE(id, '')) = trim(?)
      LIMIT 1
    `,
    [normalizedProfileId]
  );

  const shouldHaveCaptainEditor = !!profileRow
    && !String(profileRow.deleted_at || "").trim()
    && Number(profileRow.team_captain) === 1;
  const countryId = shouldHaveCaptainEditor
    ? await resolveAssociationId(profileRow.association)
    : null;

  if (!shouldHaveCaptainEditor || !countryId) {
    await dbRunAsync(
      `
        DELETE FROM news_editors
        WHERE trim(COALESCE(profile_id, '')) = trim(?)
          AND COALESCE(is_captain, 0) = 1
      `,
      [normalizedProfileId]
    );
    return;
  }

  await dbRunAsync(
    `
      DELETE FROM news_editors
      WHERE trim(COALESCE(profile_id, '')) = trim(?)
        AND COALESCE(is_captain, 0) = 1
        AND (
          access_type <> ?
          OR trim(COALESCE(country_id, '')) <> trim(?)
          OR trim(COALESCE(tournament_id, '')) <> ''
          OR local_website_id IS NOT NULL
        )
    `,
    [normalizedProfileId, NEWS_EDITOR_ACCESS_TYPES.LOCAL, countryId]
  );

  const existingRow = await dbGetAsync(
    `
      SELECT id
      FROM news_editors
      WHERE trim(COALESCE(profile_id, '')) = trim(?)
        AND access_type = ?
        AND trim(COALESCE(country_id, '')) = trim(?)
        AND trim(COALESCE(tournament_id, '')) = ''
        AND COALESCE(is_captain, 0) = 1
      LIMIT 1
    `,
    [normalizedProfileId, NEWS_EDITOR_ACCESS_TYPES.LOCAL, countryId]
  );

  if (existingRow) {
    await dbRunAsync(
      `
        UPDATE news_editors
        SET
          updated_by = COALESCE(?, updated_by),
          updated_at = CURRENT_TIMESTAMP
        WHERE id = ?
      `,
      [actorPlayerId, existingRow.id]
    );
    return;
  }

  await dbRunAsync(
    `
      INSERT INTO news_editors (
        profile_id,
        access_type,
        tournament_id,
        country_id,
        is_captain,
        created_by,
        updated_by,
        created_at,
        updated_at
      )
      VALUES (?, ?, NULL, ?, 1, ?, ?, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
    `,
    [normalizedProfileId, NEWS_EDITOR_ACCESS_TYPES.LOCAL, countryId, actorPlayerId, actorPlayerId]
  );
}

async function syncCaptainNewsEditorsFromProfiles() {
  const captainProfiles = await dbAllAsync(
    `
      SELECT
        id,
        association,
        COALESCE(team_captain, 0) AS team_captain
      FROM profiles
      WHERE deleted_at IS NULL
        AND COALESCE(team_captain, 0) = 1
        AND trim(COALESCE(id, '')) <> ''
    `
  );

  const expected = new Map();
  for (const profileRow of captainProfiles) {
    const profileId = String(profileRow?.id || "").trim();
    if (!profileId) continue;
    const countryId = await resolveAssociationId(profileRow?.association);
    if (!countryId) continue;
    expected.set(profileId, countryId);
    await syncCaptainNewsEditorForProfile(profileId, null);
  }

  const captainEditors = await dbAllAsync(
    `
      SELECT id, profile_id, access_type, tournament_id, country_id, local_website_id
      FROM news_editors
      WHERE COALESCE(is_captain, 0) = 1
    `
  );

  for (const row of captainEditors) {
    const profileId = String(row?.profile_id || "").trim();
    const expectedCountryId = expected.get(profileId);
    const hasUnexpectedShape = String(row?.access_type || "").trim().toLowerCase() !== NEWS_EDITOR_ACCESS_TYPES.LOCAL
      || String(row?.tournament_id || "").trim() !== ""
      || normalizePositiveInteger(row?.local_website_id);
    const hasUnexpectedCountry = String(row?.country_id || "").trim() !== String(expectedCountryId || "").trim();
    if (!expectedCountryId || hasUnexpectedShape || hasUnexpectedCountry) {
      await dbRunAsync("DELETE FROM news_editors WHERE id = ?", [row.id]);
    }
  }
}

async function deleteStreamerNewsEditorsForStreamer(streamerId) {
  const normalizedStreamerId = normalizePositiveInteger(streamerId);
  if (!normalizedStreamerId) return;

  await dbRunAsync(
    `
      DELETE FROM news_editors
      WHERE streamer_id = ?
        AND access_type = ?
        AND COALESCE(is_streamer, 0) = 1
    `,
    [normalizedStreamerId, NEWS_EDITOR_ACCESS_TYPES.YOUTUBE]
  );
}

async function syncStreamerNewsEditorForStreamer(streamerId, actorPlayerId = null) {
  const normalizedStreamerId = normalizePositiveInteger(streamerId);
  if (!normalizedStreamerId) return;

  const streamerRow = await dbGetAsync(
    `
      SELECT
        s.id,
        s.profile_id,
        s.deleted_at,
        p.id AS profile_active_id
      FROM streamers s
      LEFT JOIN profiles p
        ON trim(COALESCE(p.id, '')) = trim(COALESCE(s.profile_id, ''))
       AND p.deleted_at IS NULL
      WHERE s.id = ?
      LIMIT 1
    `,
    [normalizedStreamerId]
  );

  const profileId = String(streamerRow?.profile_id || "").trim();
  const shouldHaveStreamerEditor = !!streamerRow
    && !String(streamerRow.deleted_at || "").trim()
    && !!String(streamerRow.profile_active_id || "").trim()
    && !!profileId;

  if (!shouldHaveStreamerEditor) {
    await deleteStreamerNewsEditorsForStreamer(normalizedStreamerId);
    return;
  }

  const existingRow = await dbGetAsync(
    `
      SELECT id
      FROM news_editors
      WHERE streamer_id = ?
        AND access_type = ?
      ORDER BY COALESCE(is_streamer, 0) DESC, id ASC
      LIMIT 1
    `,
    [normalizedStreamerId, NEWS_EDITOR_ACCESS_TYPES.YOUTUBE]
  );

  if (existingRow) {
    await dbRunAsync(
      `
        UPDATE news_editors
        SET
          profile_id = ?,
          access_type = ?,
          tournament_id = NULL,
          country_id = NULL,
          local_website_id = NULL,
          streamer_id = ?,
          is_captain = 0,
          is_streamer = 1,
          updated_by = COALESCE(?, updated_by),
          updated_at = CURRENT_TIMESTAMP
        WHERE id = ?
      `,
      [profileId, NEWS_EDITOR_ACCESS_TYPES.YOUTUBE, normalizedStreamerId, actorPlayerId, existingRow.id]
    );

    await dbRunAsync(
      `
        DELETE FROM news_editors
        WHERE streamer_id = ?
          AND access_type = ?
          AND COALESCE(is_streamer, 0) = 1
          AND id <> ?
      `,
      [normalizedStreamerId, NEWS_EDITOR_ACCESS_TYPES.YOUTUBE, existingRow.id]
    );
    return;
  }

  await dbRunAsync(
    `
      INSERT INTO news_editors (
        profile_id,
        access_type,
        tournament_id,
        country_id,
        streamer_id,
        is_captain,
        is_streamer,
        created_by,
        updated_by,
        created_at,
        updated_at
      )
      VALUES (?, ?, NULL, NULL, ?, 0, 1, ?, ?, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
    `,
    [profileId, NEWS_EDITOR_ACCESS_TYPES.YOUTUBE, normalizedStreamerId, actorPlayerId, actorPlayerId]
  );
}

async function syncStreamerNewsEditorsFromStreamers() {
  const streamerRows = await dbAllAsync(
    `
      SELECT s.id
      FROM streamers s
      INNER JOIN profiles p
        ON trim(COALESCE(p.id, '')) = trim(COALESCE(s.profile_id, ''))
       AND p.deleted_at IS NULL
      WHERE s.deleted_at IS NULL
        AND trim(COALESCE(s.profile_id, '')) <> ''
    `
  );

  const expectedStreamerIds = new Set();
  for (const streamerRow of streamerRows || []) {
    const streamerId = normalizePositiveInteger(streamerRow?.id);
    if (!streamerId) continue;
    expectedStreamerIds.add(streamerId);
    await syncStreamerNewsEditorForStreamer(streamerId, null);
  }

  const autoRows = await dbAllAsync(
    `
      SELECT id, access_type, streamer_id
      FROM news_editors
      WHERE COALESCE(is_streamer, 0) = 1
    `
  );

  for (const row of autoRows || []) {
    const streamerId = normalizePositiveInteger(row?.streamer_id);
    if (String(row?.access_type || "").trim().toLowerCase() !== NEWS_EDITOR_ACCESS_TYPES.YOUTUBE
      || !streamerId
      || !expectedStreamerIds.has(streamerId)) {
      await dbRunAsync("DELETE FROM news_editors WHERE id = ?", [row.id]);
    }
  }
}

function loadDuelsByMatchId(matchId, callback) {
  return db.all(
    `
      SELECT
        id,
        tournament_id,
        match_id,
        is_test,
        duel_number,
        duel_format,
        time_utc,
        custom_time,
        player_1_id,
        player_2_id,
        dw1,
        dw2,
        rating_full,
        rating,
        gg_rating_full,
        gg_rating,
        ranking,
        status,
        results_last_error,
        results_checked_at
      FROM duels
      WHERE match_id = ?
        AND deleted_at IS NULL
      ORDER BY
        CASE WHEN duel_number IS NULL THEN 1 ELSE 0 END ASC,
        duel_number ASC,
        id ASC
    `,
    [matchId],
    (err, rows) => {
      if (err) {
        callback(err);
        return;
      }
      const duels = Array.isArray(rows) ? rows : [];
      const duelIds = duels
        .map((row) => String(row?.id || "").trim())
        .filter(Boolean);
      if (!duelIds.length) {
        callback(null, duels);
        return;
      }
      loadGamesByDuelIds(duelIds, (gamesErr, gameRows) => {
        if (gamesErr) {
          callback(gamesErr);
          return;
        }
        const gamesByDuelId = new Map();
        (Array.isArray(gameRows) ? gameRows : []).forEach((game) => {
          const duelId = String(game?.duel_id || "").trim();
          if (!duelId) return;
          if (!gamesByDuelId.has(duelId)) gamesByDuelId.set(duelId, []);
          gamesByDuelId.get(duelId).push(game);
        });
        callback(null, duels.map((duel) => ({
          ...duel,
          games: gamesByDuelId.get(String(duel?.id || "").trim()) || [],
        })));
      });
    }
  );
}

function loadDuelsByIds(duelIds, callback) {
  const normalizedIds = Array.from(new Set((Array.isArray(duelIds) ? duelIds : [])
    .map((value) => String(value || "").trim())
    .filter(Boolean)));
  if (!normalizedIds.length) {
    callback(null, []);
    return;
  }
  const placeholders = normalizedIds.map(() => "?").join(", ");
  return db.all(
    `
      SELECT
        id,
        tournament_id,
        match_id,
        is_test,
        duel_number,
        duel_format,
        time_utc,
        custom_time,
        player_1_id,
        player_2_id,
        dw1,
        dw2,
        rating_full,
        rating,
        gg_rating_full,
        gg_rating,
        ranking,
        status,
        results_last_error,
        results_checked_at
      FROM duels
      WHERE id IN (${placeholders})
        AND deleted_at IS NULL
      ORDER BY
        CASE WHEN duel_number IS NULL THEN 1 ELSE 0 END ASC,
        duel_number ASC,
        id ASC
    `,
    normalizedIds,
    (err, rows) => {
      if (err) {
        callback(err);
        return;
      }
      const duels = Array.isArray(rows) ? rows : [];
      if (!duels.length) {
        callback(null, duels);
        return;
      }
      loadGamesByDuelIds(normalizedIds, (gamesErr, gameRows) => {
        if (gamesErr) {
          callback(gamesErr);
          return;
        }
        const gamesByDuelId = new Map();
        (Array.isArray(gameRows) ? gameRows : []).forEach((game) => {
          const duelId = String(game?.duel_id || "").trim();
          if (!duelId) return;
          if (!gamesByDuelId.has(duelId)) gamesByDuelId.set(duelId, []);
          gamesByDuelId.get(duelId).push(game);
        });
        callback(null, duels.map((duel) => ({
          ...duel,
          games: gamesByDuelId.get(String(duel?.id || "").trim()) || [],
        })));
      });
    }
  );
}

function loadGamesByDuelIds(duelIds, callback) {
  return loadPublicGamesByDuelIds(db, duelIds, callback);
}

function dbGetAsync(sql, params = []) {
  return new Promise((resolve, reject) => {
    db.get(sql, params, (err, row) => {
      if (err) {
        reject(err);
        return;
      }
      resolve(row || null);
    });
  });
}

function dbAllAsync(sql, params = []) {
  return new Promise((resolve, reject) => {
    db.all(sql, params, (err, rows) => {
      if (err) {
        reject(err);
        return;
      }
      resolve(rows || []);
    });
  });
}

async function ensureProfileAvatarColumn() {
  const columns = await dbAllAsync("PRAGMA table_info(profiles)");
  const hasAvatarColumn = Array.isArray(columns) && columns.some((column) => String(column?.name || "").trim() === "avatar");
  if (hasAvatarColumn) return;
  await dbRunAsync("ALTER TABLE profiles ADD COLUMN avatar TEXT");
}

function dbRunAsync(sql, params = []) {
  return new Promise((resolve, reject) => {
    db.run(sql, params, function onRun(err) {
      if (err) {
        reject(err);
        return;
      }
      resolve(this);
    });
  });
}

let challengeAcceptQueue = Promise.resolve();

async function acquireChallengeAcceptLock() {
  const previous = challengeAcceptQueue;
  let releaseLock = null;
  challengeAcceptQueue = new Promise((resolve) => {
    releaseLock = resolve;
  });
  await previous;
  return releaseLock;
}

async function syncMatchLineupAddedFlags(matchId, actorPlayerId = null) {
  const normalizedMatchId = String(matchId || "").trim();
  if (!normalizedMatchId) return;
  await dbRunAsync(
    `
      UPDATE matches
      SET
        team_1_lineup_added = CASE
          WHEN lower(trim(COALESCE(lineup_type, ''))) IN ('blind', 'secret', 'closed') THEN CASE WHEN EXISTS (
            SELECT 1
            FROM match_lineup_submissions s
            WHERE trim(COALESCE(s.match_id, '')) = trim(COALESCE(matches.id, ''))
              AND upper(trim(COALESCE(s.team_id, ''))) = upper(trim(COALESCE(matches.team_1, '')))
              AND s.deleted_at IS NULL
          ) THEN 1 ELSE 0 END
          ELSE CASE WHEN EXISTS (
            SELECT 1
            FROM duels d
            WHERE trim(COALESCE(d.match_id, '')) = trim(COALESCE(matches.id, ''))
              AND d.deleted_at IS NULL
              AND trim(COALESCE(d.player_1_id, '')) <> ''
          ) THEN 1 ELSE 0 END
        END,
        team_2_lineup_added = CASE
          WHEN lower(trim(COALESCE(lineup_type, ''))) IN ('blind', 'secret', 'closed') THEN CASE WHEN EXISTS (
            SELECT 1
            FROM match_lineup_submissions s
            WHERE trim(COALESCE(s.match_id, '')) = trim(COALESCE(matches.id, ''))
              AND upper(trim(COALESCE(s.team_id, ''))) = upper(trim(COALESCE(matches.team_2, '')))
              AND s.deleted_at IS NULL
          ) THEN 1 ELSE 0 END
          ELSE CASE WHEN EXISTS (
            SELECT 1
            FROM duels d
            WHERE trim(COALESCE(d.match_id, '')) = trim(COALESCE(matches.id, ''))
              AND d.deleted_at IS NULL
              AND trim(COALESCE(d.player_2_id, '')) <> ''
          ) THEN 1 ELSE 0 END
        END,
        updated_by = COALESCE(?, updated_by),
        updated_at = CURRENT_TIMESTAMP
      WHERE trim(COALESCE(id, '')) = trim(?)
        AND deleted_at IS NULL
    `,
    [actorPlayerId, normalizedMatchId]
  );
}

function normalizeStatusText(status) {
  return String(status || "").trim().toLowerCase();
}

function normalizePlannedDuelScores(status, dw1, dw2) {
  if (normalizeStatusText(status) === "planned") {
    return { dw1: null, dw2: null };
  }
  return { dw1, dw2 };
}

function isResolvedDuelStatus(status) {
  const normalized = normalizeStatusText(status);
  return normalized === "done" || normalized === "no show";
}

function normalizePlannedMatchScores(status, dw1, dw2, gw1, gw2) {
  if (normalizeStatusText(status) === "planned") {
    return {
      dw1: null,
      dw2: null,
      gw1: null,
      gw2: null,
    };
  }
  return { dw1, dw2, gw1, gw2 };
}

function ratingValueToIntOrNull(value) {
  if (value === null || value === undefined) return null;
  const raw = String(value).trim();
  if (!raw || raw === "?") return null;
  const number = Number(raw);
  if (!Number.isFinite(number)) return null;
  return Math.trunc(number);
}

function calculateDuelRatingFull(elo1, elo2) {
  if (!Number.isInteger(elo1) || !Number.isInteger(elo2)) {
    return null;
  }

  const powValue = 1.5;
  const maxRating = 5.49;
  const maxElo = 700;
  const minElo = 300;
  const avg = (elo1 + elo2) / 2;
  const normalizedAverage = Math.min(Math.max((avg - minElo) / (maxElo - minElo), 0), 1);
  const delta = Math.abs(elo1 - elo2) / 175;
  const score = Math.min(
    maxRating,
    (normalizedAverage ** powValue) * maxRating
      + normalizedAverage * ((1 - Math.min(1, delta)) ** powValue)
  );
  if (elo1 >= 700 && elo2 >= 700) {
    return 6.0;
  }
  return score;
}

function calculateDuelRating(ratingFull) {
  if (typeof ratingFull !== "number" || !Number.isFinite(ratingFull)) {
    return null;
  }
  return Math.round(ratingFull);
}

async function loadGgRatingContext() {
  return loadGgRatingContextFromDb(db);
}

function calculateMatchRating(duelRatingFullValues) {
  const rawRatings = Array.isArray(duelRatingFullValues) ? duelRatingFullValues : [];
  const ratings = rawRatings.filter((value) => typeof value === "number" && Number.isFinite(value));
  if (!ratings.length || ratings.length !== rawRatings.length) {
    return null;
  }
  const meanSquare = ratings.reduce((sum, value) => sum + value * value, 0) / ratings.length;
  return Math.round(Math.sqrt(meanSquare));
}

async function recomputeDuelRatingsForMatch(matchId) {
  const normalizedMatchId = String(matchId || "").trim();
  if (!normalizedMatchId) {
    return { matchRating: null };
  }

  const duelRows = await dbAllAsync(
    `
      SELECT
        d.id,
        p1.bga_elo AS elo1,
        p2.bga_elo AS elo2
      FROM duels d
      LEFT JOIN profiles p1
        ON trim(COALESCE(p1.id, '')) = trim(COALESCE(d.player_1_id, ''))
      LEFT JOIN profiles p2
        ON trim(COALESCE(p2.id, '')) = trim(COALESCE(d.player_2_id, ''))
      WHERE trim(COALESCE(d.match_id, '')) = trim(?)
        AND d.deleted_at IS NULL
      ORDER BY
        CASE WHEN d.duel_number IS NULL THEN 1 ELSE 0 END ASC,
        d.duel_number ASC,
        d.id ASC
    `,
    [normalizedMatchId]
  );

  const ratingRows = duelRows.map((row) => {
    const ratingFull = calculateDuelRatingFull(
      ratingValueToIntOrNull(row?.elo1),
      ratingValueToIntOrNull(row?.elo2)
    );
    return {
      id: String(row?.id || "").trim(),
      ratingFull,
      rating: calculateDuelRating(ratingFull),
    };
  });

  for (const row of ratingRows) {
    if (!row.id) continue;
    await dbRunAsync(
      `
        UPDATE duels
        SET
          rating_full = ?,
          rating = ?,
          updated_at = CURRENT_TIMESTAMP
        WHERE trim(COALESCE(id, '')) = trim(?)
          AND deleted_at IS NULL
      `,
      [row.ratingFull, row.rating, row.id]
    );
  }

  return {
    matchRating: calculateMatchRating(ratingRows.map((row) => row.ratingFull)),
  };
}

async function recomputeMatchAggregates(matchId, actorPlayerId = null) {
  const normalizedMatchId = String(matchId || "").trim();
  if (!normalizedMatchId) return;
  const previousMatch = await dbGetAsync(
    `
      SELECT tournament_id, status
      FROM matches
      WHERE id = ?
        AND deleted_at IS NULL
      LIMIT 1
    `,
    [normalizedMatchId]
  );
  const { matchRating } = await recomputeDuelRatingsForMatch(normalizedMatchId);
  await updateMatchGgRating(db, normalizedMatchId);

  const aggregateRow = await dbGetAsync(
    `
      SELECT
        COALESCE(SUM(COALESCE(l.dw1, 0)), 0) AS gw1,
        COALESCE(SUM(COALESCE(l.dw2, 0)), 0) AS gw2,
        COALESCE(SUM(CASE
          WHEN COALESCE(l.status, 'Planned') IN ('Done', 'No Show') AND COALESCE(l.dw1, 0) > COALESCE(l.dw2, 0)
          THEN 1 ELSE 0 END), 0) AS dw1,
        COALESCE(SUM(CASE
          WHEN COALESCE(l.status, 'Planned') IN ('Done', 'No Show') AND COALESCE(l.dw2, 0) > COALESCE(l.dw1, 0)
          THEN 1 ELSE 0 END), 0) AS dw2,
        COUNT(*) AS total_duels,
        COALESCE(SUM(CASE WHEN COALESCE(l.status, 'Planned') IN ('Done', 'No Show') THEN 1 ELSE 0 END), 0) AS done_duels,
        COALESCE(SUM(CASE WHEN COALESCE(l.status, 'Planned') = 'Error' THEN 1 ELSE 0 END), 0) AS error_duels,
        MIN(CASE
          WHEN datetime(l.time_utc) IS NOT NULL THEN unixepoch(l.time_utc)
          ELSE NULL
        END) AS start_ts,
        MAX(CASE
          WHEN datetime(l.time_utc) IS NOT NULL
          THEN unixepoch(l.time_utc) + (COALESCE(df.minutes_to_play, 60) * 60)
          ELSE NULL
        END) AS end_ts
      FROM duels l
      LEFT JOIN duel_formats df
        ON lower(trim(df.format)) = lower(trim(l.duel_format))
      WHERE trim(COALESCE(l.match_id, '')) = trim(?)
        AND l.deleted_at IS NULL
    `,
    [normalizedMatchId]
  );

  const totalDuels = Number(aggregateRow?.total_duels || 0);
  const doneDuels = Number(aggregateRow?.done_duels || 0);
  const errorDuels = Number(aggregateRow?.error_duels || 0);
  const startTs = aggregateRow?.start_ts === null || aggregateRow?.start_ts === undefined
    ? null
    : Number(aggregateRow.start_ts);
  const endTs = aggregateRow?.end_ts === null || aggregateRow?.end_ts === undefined
    ? null
    : Number(aggregateRow.end_ts);
  const nowTs = Math.floor(Date.now() / 1000);

  let nextStatus = "Planned";
  if (errorDuels > 0) {
    nextStatus = "Error";
  } else if (totalDuels > 0 && doneDuels === totalDuels) {
    nextStatus = "Done";
  } else if (startTs !== null && endTs !== null && startTs <= nowTs && nowTs < endTs) {
    nextStatus = "In progress";
  }

  const normalizedMatchScores = normalizePlannedMatchScores(
    nextStatus,
    Number(aggregateRow?.dw1 || 0),
    Number(aggregateRow?.dw2 || 0),
    Number(aggregateRow?.gw1 || 0),
    Number(aggregateRow?.gw2 || 0)
  );

  await dbRunAsync(
    `
      UPDATE matches
      SET
        dw1 = ?,
        dw2 = ?,
        gw1 = ?,
        gw2 = ?,
        rating = ?,
        status = ?,
        updated_by = COALESCE(?, updated_by),
        updated_at = CURRENT_TIMESTAMP
      WHERE id = ?
        AND deleted_at IS NULL
    `,
    [
      normalizedMatchScores.dw1,
      normalizedMatchScores.dw2,
      normalizedMatchScores.gw1,
      normalizedMatchScores.gw2,
      matchRating,
      nextStatus,
      actorPlayerId,
      normalizedMatchId,
    ]
  );

  // Rebuild for completed result edits and when a completed match is reopened.
  const affectsStandings = String(previousMatch?.status || "").trim().toLowerCase() === "done"
    || nextStatus === "Done";
  if (affectsStandings && previousMatch?.tournament_id) {
    await recalculateTournamentStandings(previousMatch.tournament_id);
  }
}

function isCompletedMatchStatus(status) {
  const normalized = String(status || "").trim().toLowerCase();
  return normalized === "done" || normalized === "error";
}

function hasStartedMoreThanHoursAgo(timeUtc, hours) {
  const startedAt = Date.parse(String(timeUtc || "").trim());
  const hoursNumber = Number(hours);
  if (!Number.isFinite(startedAt) || !Number.isFinite(hoursNumber) || hoursNumber <= 0) {
    return false;
  }
  return (Date.now() - startedAt) > hoursNumber * 60 * 60 * 1000;
}

function canUserEditMatchResults({ tournament, user, matchRow }) {
  if (!user || !tournament || !matchRow) {
    return { allowed: false, expired: false };
  }

  const isAdmin = Number(user.admin) === 1;
  if (isAdmin) {
    return { allowed: true, expired: false };
  }

  const isTeamCaptain = Number(user.team_captain) === 1;
  const userAssociation = String(user.association || "").trim().toUpperCase();
  const team1 = String(matchRow.team_1 || "").trim().toUpperCase();
  const team2 = String(matchRow.team_2 || "").trim().toUpperCase();
  const isOwnMatch = !!userAssociation && (userAssociation === team1 || userAssociation === team2);
  const isClosedTournament = getTournamentAccessType(tournament) === TOURNAMENT_ACCESS_TYPES.OFFICIAL;
  const isClosedAdmin = tournament.has_access && tournament.access_role === TOURNAMENT_ACCESS_ROLES.ADMIN;
  if (isClosedAdmin) {
    return { allowed: true, expired: false };
  }

  if (isClosedTournament) {
    const isClosedCaptain = tournament.has_access
      && tournament.access_role === TOURNAMENT_ACCESS_ROLES.CAPTAIN
      && canClosedTournamentCaptainAccessMatch(tournament, userAssociation, team1, team2);
    if (!isClosedCaptain) {
      return { allowed: false, expired: false };
    }
    const expired = hasStartedMoreThanHoursAgo(matchRow.time_utc, 24);
    return {
      allowed: !expired,
      expired,
    };
  }

  if (isTeamCaptain && isOwnMatch) {
    return { allowed: true, expired: false };
  }

  return { allowed: false, expired: false };
}

async function recomputeDuelAggregates(duelId, actorPlayerId = null) {
  const normalizedDuelId = String(duelId || "").trim();
  if (!normalizedDuelId) return null;

  const aggregateRow = await dbGetAsync(
    `
      SELECT
        d.id,
        d.match_id,
        d.time_utc,
        lower(trim(COALESCE(d.source_type, ''))) AS source_type,
        COUNT(g.id) AS games_total,
        COALESCE(df.games_to_win, 1) AS games_to_win,
        COALESCE(df.minutes_to_play, 60) AS minutes_to_play,
        COALESCE(SUM(CASE WHEN COALESCE(g.player_1_rank, 0) = 1 THEN 1 ELSE 0 END), 0) AS dw1,
        COALESCE(SUM(CASE WHEN COALESCE(g.player_2_rank, 0) = 1 THEN 1 ELSE 0 END), 0) AS dw2
      FROM duels d
      LEFT JOIN duel_formats df
        ON lower(trim(df.format)) = lower(trim(d.duel_format))
      LEFT JOIN games g
        ON trim(COALESCE(g.duel_id, '')) = trim(COALESCE(d.id, ''))
       AND g.deleted_at IS NULL
      WHERE trim(COALESCE(d.id, '')) = trim(?)
        AND d.deleted_at IS NULL
      GROUP BY
        d.id,
        d.match_id,
        d.time_utc,
        d.source_type,
        df.games_to_win,
        df.minutes_to_play
      LIMIT 1
    `,
    [normalizedDuelId]
  );

  if (!aggregateRow) return null;

  const dw1 = Number(aggregateRow.dw1 || 0);
  const dw2 = Number(aggregateRow.dw2 || 0);
  const gamesToWin = Math.max(1, Number(aggregateRow.games_to_win || 1));
  const minutesToPlay = Math.max(1, Number(aggregateRow.minutes_to_play || 60));
  const startTs = Date.parse(String(aggregateRow.time_utc || "").trim());
  const endTs = Number.isFinite(startTs) ? startTs + minutesToPlay * 60 * 1000 : null;
  const nowTs = Date.now();

  let status = "Planned";
  if ((dw1 === gamesToWin && dw2 < gamesToWin) || (dw2 === gamesToWin && dw1 < gamesToWin)) {
    status = "Done";
  } else if (Number.isFinite(startTs) && endTs !== null && startTs <= nowTs && nowTs < endTs) {
    status = "In progress";
  } else if (Number.isFinite(startTs) && endTs !== null && nowTs >= endTs) {
    status = "Error";
  }

  // A CCL match moved to another time keeps the score of the games already played (ccl-reschedule.js).
  const keepsPlannedScore = aggregateRow.source_type === CCL_MATCH_SOURCE_TYPE && Number(aggregateRow.games_total) > 0;
  const normalizedDuelScores = keepsPlannedScore ? { dw1, dw2 } : normalizePlannedDuelScores(status, dw1, dw2);

  await dbRunAsync(
    `
      UPDATE duels
      SET
        dw1 = ?,
        dw2 = ?,
        status = ?,
        updated_by = COALESCE(?, updated_by),
        updated_at = CURRENT_TIMESTAMP
      WHERE id = ?
        AND deleted_at IS NULL
    `,
    [normalizedDuelScores.dw1, normalizedDuelScores.dw2, status, actorPlayerId, normalizedDuelId]
  );

  return {
    duelId: normalizedDuelId,
    matchId: String(aggregateRow.match_id || "").trim(),
    dw1: normalizedDuelScores.dw1,
    dw2: normalizedDuelScores.dw2,
    status,
  };
}

function execFileAsync(file, args = [], options = {}) {
  return new Promise((resolve, reject) => {
    execFile(file, args, options, (error, stdout, stderr) => {
      if (error) {
        error.stdout = stdout;
        error.stderr = stderr;
        reject(error);
        return;
      }
      resolve({ stdout, stderr });
    });
  });
}

function parseScriptJsonOutput(output) {
  const text = String(output || "").trim();
  if (!text) return null;
  try {
    const payload = JSON.parse(text);
    return payload && typeof payload === "object" ? payload : null;
  } catch (_error) {
    return null;
  }
}

async function retryBgaReplayError(gameId, { force = false } = {}) {
  const authServerRoot = path.resolve(__dirname, "..");
  const replayScriptPath = path.resolve(authServerRoot, "get_game_replay.py");
  const pythonBin = String(process.env.PYTHON_BIN || "python3").trim() || "python3";

  try {
    const { stdout, stderr } = await execFileAsync(
      pythonBin,
      [
        replayScriptPath,
        String(gameId),
        "--db-path",
        dbFullPath,
        ...(force ? ["--force"] : []),
      ],
      {
        cwd: authServerRoot,
        env: process.env,
        timeout: 5 * 60 * 1000,
        maxBuffer: 1024 * 1024 * 10,
      }
    );
    logUpdaterOutput(
      `admin:bga-replay-retry:${gameId}`,
      [stdout, stderr].map((part) => String(part || "").trim()).filter(Boolean).join("\n")
    );
    const payload = parseScriptJsonOutput(stdout);
    if (!payload || payload.status !== "ready") {
      throw new Error(payload?.error || "Replay retry returned an invalid response");
    }
    return payload;
  } catch (error) {
    const payload = parseScriptJsonOutput(error?.stdout);
    const errorMessage = String(payload?.error || "").trim();
    if (errorMessage.startsWith("temporary_error:")) {
      return {
        status: "deferred",
        error: errorMessage,
      };
    }
    const retryError = new Error(errorMessage || "Failed to retry BGA replay");
    retryError.cause = error;
    throw retryError;
  }
}

async function runProfileGgEloScript({ dryRun }) {
  const authServerRoot = path.resolve(__dirname, "..");
  const updateScriptPath = path.resolve(authServerRoot, "run_update_profile_gg_elo.py");
  const pythonBin = String(process.env.PYTHON_BIN || "python3").trim() || "python3";

  try {
    const { stdout, stderr } = await execFileAsync(
      pythonBin,
      [
        updateScriptPath,
        "--db-path",
        dbFullPath,
        ...(dryRun ? ["--dry-run"] : []),
      ],
      {
        cwd: authServerRoot,
        env: process.env,
        timeout: 10 * 60 * 1000,
        maxBuffer: 1024 * 1024 * 10,
      }
    );
    logUpdaterOutput(
      `admin-script:${PROFILE_GG_ELO_SCRIPT_ID}:${dryRun ? "check" : "run"}`,
      [stdout, stderr].map((part) => String(part || "").trim()).filter(Boolean).join("\n")
    );
    const payload = parseScriptJsonOutput(stdout);
    if (!payload || payload.ok !== true) {
      throw new Error("GG Elo script returned an invalid response");
    }
    return payload;
  } catch (error) {
    console.error("Profile GG Elo admin script failed", {
      dryRun: !!dryRun,
      pythonBin,
      script: updateScriptPath,
      code: error?.code ?? null,
      signal: error?.signal ?? null,
      stdout: String(error?.stdout || "").trim(),
      stderr: String(error?.stderr || "").trim(),
      message: error?.message || null,
    });
    const payload = parseScriptJsonOutput(error?.stdout);
    const scriptError = new Error(payload?.message || "Failed to execute the GG Elo script");
    scriptError.cause = error;
    throw scriptError;
  }
}

function drainProfileGgEloAutoRuns() {
  if (profileGgEloScriptRunning || profileGgEloAutoRunPromise || !profileGgEloAutoRunQueued) {
    return profileGgEloAutoRunPromise;
  }

  profileGgEloAutoRunPromise = (async () => {
    while (profileGgEloAutoRunQueued) {
      profileGgEloAutoRunQueued = false;
      profileGgEloScriptRunning = true;
      try {
        await runProfileGgEloScript({ dryRun: false });
      } catch (error) {
        console.error("Automatic Profile GG Elo recalculation failed", error);
      } finally {
        profileGgEloScriptRunning = false;
      }
    }
  })().finally(() => {
    profileGgEloAutoRunPromise = null;
    if (profileGgEloAutoRunQueued && !profileGgEloScriptRunning) {
      void drainProfileGgEloAutoRuns();
    }
  });

  return profileGgEloAutoRunPromise;
}

function scheduleProfileGgEloAutoRecalculation() {
  profileGgEloAutoRunQueued = true;
  void drainProfileGgEloAutoRuns();
}

async function countEligibleProfileBgaDataProfiles({
  include_removed: includeRemoved,
  bga_data_updated_before: bgaDataUpdatedBefore,
}) {
  const whereParts = [
    "deleted_at IS NULL",
    "trim(COALESCE(id, '')) <> ''",
    "trim(COALESCE(bga_nickname, '')) <> ''",
    "trim(COALESCE(id, '')) GLOB '[0-9]*'",
  ];
  if (!includeRemoved) {
    whereParts.push("COALESCE(NULLIF(trim(status), ''), 'Active') <> 'Removed'");
  }
  const params = [];
  if (bgaDataUpdatedBefore) {
    whereParts.push(`(
      NULLIF(trim(COALESCE(bga_data_updated_at, '')), '') IS NULL
      OR datetime(bga_data_updated_at) IS NULL
      OR datetime(bga_data_updated_at) < datetime(?)
    )`);
    params.push(bgaDataUpdatedBefore);
  }

  const row = await dbGetAsync(
    `SELECT COUNT(*) AS total FROM profiles WHERE ${whereParts.join(" AND ")}`,
    params
  );
  return Math.max(0, Number(row?.total) || 0);
}

function sanitizeProfileBgaDataBatchEvent(event) {
  const results = Array.isArray(event?.results)
    ? event.results.map((item) => ({
      index: Number(item?.index) || null,
      player_id: String(item?.player_id || "").trim(),
      ok: item?.ok === true,
      status: String(item?.status || "").trim() || null,
      updated: item?.updated === true,
      message: String(item?.message || "").trim() || null,
    })).filter((item) => item.ok !== true)
    : [];
  return {
    type: "batch",
    batch: Math.max(1, Number(event?.batch) || 1),
    requested: Math.max(0, Number(event?.requested) || 0),
    processed: Math.max(0, Number(event?.processed) || 0),
    updated: Math.max(0, Number(event?.updated) || 0),
    removed: Math.max(0, Number(event?.removed) || 0),
    unchanged: Math.max(0, Number(event?.unchanged) || 0),
    failed: Math.max(0, Number(event?.failed) || 0),
    results,
  };
}

function sanitizeProfileBgaDataSummary(summary) {
  if (!summary || typeof summary !== "object") return null;
  return {
    ok: summary.ok === true,
    mode: String(summary.mode || "all"),
    batch_limit: Math.max(1, Number(summary.batch_limit) || 1),
    batches: Math.max(0, Number(summary.batches) || 0),
    requested: Math.max(0, Number(summary.requested) || 0),
    processed: Math.max(0, Number(summary.processed) || 0),
    updated: Math.max(0, Number(summary.updated) || 0),
    removed: Math.max(0, Number(summary.removed) || 0),
    unchanged: Math.max(0, Number(summary.unchanged) || 0),
    failed: Math.max(0, Number(summary.failed) || 0),
    stopped_early: summary.stopped_early === true,
    stop_reason: String(summary.stop_reason || ""),
    skipped_failed_player_ids: Array.isArray(summary.skipped_failed_player_ids)
      ? summary.skipped_failed_player_ids.map((value) => String(value || "").trim()).filter(Boolean)
      : [],
  };
}

function getProfileBgaDataJobSnapshot() {
  if (!profileBgaDataJob) return null;
  return {
    id: profileBgaDataJob.id,
    script_id: PROFILE_BGA_DATA_SCRIPT_ID,
    status: profileBgaDataJob.status,
    started_at: profileBgaDataJob.started_at,
    finished_at: profileBgaDataJob.finished_at,
    options: profileBgaDataJob.options,
    candidate_count: profileBgaDataJob.candidate_count,
    batches: profileBgaDataJob.batches,
    processed: profileBgaDataJob.processed,
    summary: profileBgaDataJob.summary,
    error: profileBgaDataJob.error,
    requested_by_user_id: profileBgaDataJob.requested_by_user_id,
  };
}

async function loadLatestProfileBgaDataJobSnapshot() {
  if (profileBgaDataJob) return getProfileBgaDataJobSnapshot();
  await ensureProfileBgaDataStoreReady();
  return adminScriptRunStore.loadLatestRun(PROFILE_BGA_DATA_SCRIPT_ID);
}

function appendProfileBgaDataStderrLine(job, line) {
  const text = String(line || "").trim();
  if (!text) return;
  const progress = parseProfileBgaDataProgressLine(text);
  if (progress) {
    const batch = sanitizeProfileBgaDataBatchEvent(progress);
    const existingIndex = job.batches.findIndex((item) => Number(item?.batch) === batch.batch);
    if (existingIndex >= 0) job.batches.splice(existingIndex, 1, batch);
    else job.batches.push(batch);
    job.batches.sort((left, right) => Number(left.batch) - Number(right.batch));
    job.processed = job.batches.reduce((total, item) => total + (Number(item?.processed) || 0), 0);
    enqueueProfileBgaDataPersistence(async () => {
      await adminScriptRunStore.saveBatch(job.id, batch);
      await adminScriptRunStore.saveRun(job);
    });
    return;
  }
  logUpdaterOutput(`admin-script:${PROFILE_BGA_DATA_SCRIPT_ID}`, text);
}

async function startProfileBgaDataJob(options, candidateCount, requestedByUserId = null) {
  const authServerRoot = path.resolve(__dirname, "..");
  const runnerScriptPath = path.resolve(authServerRoot, "scripts", "run_update_profile_bga_data_batch.sh");
  const pythonBin = String(process.env.PYTHON_BIN || "python3").trim() || "python3";
  const job = {
    id: randomUUID(),
    script_id: PROFILE_BGA_DATA_SCRIPT_ID,
    status: candidateCount > 0 ? "running" : "completed",
    started_at: new Date().toISOString(),
    finished_at: candidateCount > 0 ? null : new Date().toISOString(),
    options,
    candidate_count: candidateCount,
    batches: [],
    processed: 0,
    summary: candidateCount > 0 ? null : {
      ok: true,
      mode: "all",
      batch_limit: options.batch_size,
      batches: 0,
      requested: 0,
      processed: 0,
      updated: 0,
      removed: 0,
      unchanged: 0,
      failed: 0,
      stopped_early: false,
      stop_reason: "",
      results: [],
    },
    error: null,
    requested_by_user_id: Number.isInteger(Number(requestedByUserId)) && Number(requestedByUserId) > 0
      ? Number(requestedByUserId)
      : null,
  };
  profileBgaDataJob = job;

  try {
    await ensureProfileBgaDataStoreReady();
    await adminScriptRunStore.createRun(job);
  } catch (error) {
    if (profileBgaDataJob === job) profileBgaDataJob = null;
    throw error;
  }

  if (candidateCount === 0) return job;

  const child = spawn(
    "/bin/bash",
    [runnerScriptPath, ...buildProfileBgaDataScriptArgs(dbFullPath, options)],
    {
      cwd: authServerRoot,
      env: { ...process.env, PYTHON_BIN: pythonBin },
      stdio: ["ignore", "pipe", "pipe"],
    }
  );
  profileBgaDataProcess = child;

  let stdout = "";
  let stderrBuffer = "";
  let finalized = false;

  const finalize = ({ code = null, signal = null, processError = null } = {}) => {
    if (finalized) return;
    finalized = true;
    if (stderrBuffer.trim()) appendProfileBgaDataStderrLine(job, stderrBuffer);
    stderrBuffer = "";

    const rawSummary = parseScriptJsonOutput(stdout);
    const summary = sanitizeProfileBgaDataSummary(rawSummary);
    if (Array.isArray(rawSummary?.results)) {
      rawSummary.results.forEach((event) => {
        if (!event || typeof event !== "object" || !event.batch) return;
        const batch = sanitizeProfileBgaDataBatchEvent(event);
        if (!job.batches.some((item) => Number(item?.batch) === batch.batch)) {
          job.batches.push(batch);
        }
      });
      job.batches.sort((left, right) => Number(left.batch) - Number(right.batch));
    }
    job.finished_at = new Date().toISOString();
    job.summary = summary;
    if (summary) {
      job.processed = Math.max(job.processed, Number(summary.processed) || 0);
      const failed = Math.max(0, Number(summary.failed) || 0);
      job.status = failed > 0 || summary.stopped_early ? "completed_with_errors" : "completed";
      job.error = summary.stopped_early
        ? String(summary.stop_reason || "The BGA profile data job stopped early.")
        : failed > 0
          ? `${failed} player update${failed === 1 ? "" : "s"} failed.`
          : null;
    } else {
      job.status = "failed";
      job.error = processError?.message
        || (code === 0
          ? "BGA profile data script did not start; another batch update may already hold the lock."
          : `BGA profile data script exited without a valid summary${code === null ? "" : ` (code ${code})`}${signal ? `, signal ${signal}` : ""}.`);
    }
    if (profileBgaDataProcess === child) profileBgaDataProcess = null;
    enqueueProfileBgaDataPersistence(async () => {
      for (const batch of job.batches) {
        await adminScriptRunStore.saveBatch(job.id, batch);
      }
      await adminScriptRunStore.saveRun(job);
    });
  };

  child.stdout.setEncoding("utf8");
  child.stdout.on("data", (chunk) => {
    stdout += String(chunk || "");
  });

  child.stderr.setEncoding("utf8");
  child.stderr.on("data", (chunk) => {
    stderrBuffer += String(chunk || "");
    const lines = stderrBuffer.split(/\r?\n/);
    stderrBuffer = lines.pop() || "";
    lines.forEach((line) => appendProfileBgaDataStderrLine(job, line));
  });

  child.on("error", (error) => {
    console.error("Failed to start profile BGA data admin script", error);
    finalize({ processError: error });
  });
  child.on("close", (code, signal) => {
    finalize({ code, signal });
  });

  return job;
}

function hasNonEmptyValue(value) {
  return String(value ?? "").trim() !== "";
}

function normalizeTournamentAccessType(value) {
  const raw = String(value ?? "").trim();
  const normalized = raw.toLowerCase();
  if (
    raw === "2"
    || normalized === "closed"
    || normalized === "official"
  ) {
    return TOURNAMENT_ACCESS_TYPES.OFFICIAL;
  }
  return TOURNAMENT_ACCESS_TYPES.FRIENDLY;
}

function normalizeTournamentAccessUserIds(value) {
  if (!Array.isArray(value)) return [];
  const unique = new Set();
  value.forEach((entry) => {
    const normalized = Number.parseInt(String(entry ?? "").trim(), 10);
    if (Number.isInteger(normalized) && normalized > 0) unique.add(normalized);
  });
  return Array.from(unique);
}

function normalizeTournamentType(value) {
  const raw = String(value ?? "").trim();
  const normalized = raw.toLowerCase();
  if (normalized === "individual" || normalized === "individuals") {
    return TOURNAMENT_TYPES.INDIVIDUALS;
  }
  if (normalized === "team" || normalized === "teams") {
    return TOURNAMENT_TYPES.TEAMS;
  }
  if (normalized === "club" || normalized === "clubs") {
    return TOURNAMENT_TYPES.CLUBS;
  }
  if (normalized === "national" || normalized === "nationals") {
    return TOURNAMENT_TYPES.NATIONAL;
  }
  return TOURNAMENT_TYPES.TEAMS;
}

function normalizeTeamType(value) {
  return String(value ?? "").trim().toLowerCase() === "club"
    ? TEAM_TYPES.CLUB
    : TEAM_TYPES.NATIONAL;
}

function isValidTeamType(value) {
  const normalized = String(value ?? "").trim().toLowerCase();
  return normalized === "national" || normalized === "club";
}

function normalizeStandingsScoring(value) {
  return String(value ?? "").trim().toLowerCase() === STANDINGS_SCORING.BOUNTY_TPR
    ? STANDINGS_SCORING.BOUNTY_TPR
    : STANDINGS_SCORING.STANDARD;
}

function normalizeTournamentPlayerHubVisibility(value) {
  const normalized = String(value ?? "").trim().toLowerCase();
  return normalized === "hidden"
    ? TOURNAMENT_PLAYER_HUB_VISIBILITY.HIDDEN
    : TOURNAMENT_PLAYER_HUB_VISIBILITY.VISIBLE;
}

function normalizeTournamentCategory(typeValue, categoryValue) {
  const tournamentType = normalizeTournamentType(typeValue);
  if (tournamentType !== TOURNAMENT_TYPES.INDIVIDUALS && tournamentType !== TOURNAMENT_TYPES.TEAMS) {
    return null;
  }
  return normalizeCategoryName(categoryValue);
}

async function resolveTournamentCategory(typeValue, categoryValue) {
  const tournamentType = normalizeTournamentType(typeValue);
  if (tournamentType !== TOURNAMENT_TYPES.INDIVIDUALS && tournamentType !== TOURNAMENT_TYPES.TEAMS) {
    return null;
  }
  return resolveTournamentCategoryName(categoryValue);
}

function normalizeTournamentAccessRole(value) {
  const normalized = String(value || "").trim().toLowerCase();
  return normalized === TOURNAMENT_ACCESS_ROLES.ADMIN
    ? TOURNAMENT_ACCESS_ROLES.ADMIN
    : TOURNAMENT_ACCESS_ROLES.CAPTAIN;
}

function normalizeTournamentAccessUsers(value, fallbackUserIds) {
  const byUserId = new Map();

  const pushUser = (userIdValue, roleValue) => {
    const userId = Number.parseInt(String(userIdValue ?? "").trim(), 10);
    if (!Number.isInteger(userId) || userId <= 0) return;
    byUserId.set(userId, {
      user_id: userId,
      role: normalizeTournamentAccessRole(roleValue),
    });
  };

  if (Array.isArray(value)) {
    value.forEach((entry) => {
      if (entry && typeof entry === "object" && !Array.isArray(entry)) {
        pushUser(entry.user_id ?? entry.userId ?? entry.id, entry.role);
      } else {
        pushUser(entry, TOURNAMENT_ACCESS_ROLES.CAPTAIN);
      }
    });
  } else if (Array.isArray(fallbackUserIds)) {
    fallbackUserIds.forEach((entry) => {
      pushUser(entry, TOURNAMENT_ACCESS_ROLES.CAPTAIN);
    });
  }

  return Array.from(byUserId.values()).sort((a, b) => a.user_id - b.user_id);
}

function normalizeTournamentLineupSizeType(value) {
  const normalized = Number.parseInt(String(value ?? "").trim(), 10);
  return normalized === TOURNAMENT_LINEUP_SIZE_TYPES.FIXED
    ? TOURNAMENT_LINEUP_SIZE_TYPES.FIXED
    : TOURNAMENT_LINEUP_SIZE_TYPES.FLEXIBLE;
}

function normalizeTournamentLineupSize(value) {
  const normalized = Number.parseInt(String(value ?? "").trim(), 10);
  return Number.isInteger(normalized) && normalized > 0 ? normalized : null;
}

function isValidTournamentTeamSize(value) {
  const normalized = Number(value);
  return Number.isInteger(normalized) && normalized > 0;
}

function normalizeTournamentTeamSize(value, fallback = DEFAULT_TOURNAMENT_TEAM_SIZE) {
  if (isValidTournamentTeamSize(value)) return Number(value);
  return isValidTournamentTeamSize(fallback) ? Number(fallback) : DEFAULT_TOURNAMENT_TEAM_SIZE;
}

// Display priority on the main matches page: 1, 2, 3 or empty (null).
function normalizeDisplayPriority(value) {
  const normalized = Number.parseInt(String(value ?? "").trim(), 10);
  return [1, 2, 3].includes(normalized) ? normalized : null;
}

function normalizeTournamentFormat(value) {
  const normalized = String(value ?? "").trim().toLowerCase();
  return TOURNAMENT_FORMATS.find((format) => format.toLowerCase() === normalized)
    || TOURNAMENT_FORMATS[0];
}

function normalizeTournamentStageFormat(value) {
  const normalized = String(value ?? "").trim().toLowerCase();
  if (!normalized) return "";
  return TOURNAMENT_STAGE_FORMATS.find((format) => format.toLowerCase() === normalized)
    || TOURNAMENT_STAGE_FORMATS[0];
}

function normalizeTournamentStageSettings(payload = {}, fallback = {}) {
  const source = (key) => (
    Object.prototype.hasOwnProperty.call(payload || {}, key)
      ? payload[key]
      : fallback?.[key]
  );
  const tournamentFormat = normalizeTournamentFormat(source("tournament_format"));
  const isFreePlay = tournamentFormat === "Free Play";
  const hasStage2 = !isFreePlay && tournamentFormat !== "1 Stage";

  return {
    tournamentFormat,
    stage1Groups: isFreePlay ? 0 : normalizeBooleanInt(source("stage1_groups")),
    stage1Format: isFreePlay
      ? ""
      : normalizeTournamentStageFormat(source("stage1_format")) || TOURNAMENT_STAGE_FORMATS[0],
    stage2Format: hasStage2
      ? normalizeTournamentStageFormat(source("stage2_format")) || TOURNAMENT_STAGE_FORMATS[0]
      : "",
  };
}

function normalizeStandingsStage(value) {
  const normalized = String(value ?? "").trim().toLowerCase();
  return STANDINGS_STAGES.find((stage) => stage.toLowerCase() === normalized)
    || STANDINGS_STAGES[0];
}

function isValidStandingsStage(value) {
  const normalized = String(value ?? "").trim().toLowerCase();
  return STANDINGS_STAGES.some((stage) => stage.toLowerCase() === normalized);
}

function getTournamentLookupVariants(value) {
  const raw = normalizeNullableText(value);
  if (!raw) return [];
  const normalized = normalizeEntityId(raw);
  return Array.from(new Set([raw, normalized].filter(Boolean)));
}

function buildTournamentLookupWhereClause(columnName) {
  return `
    (
      upper(trim(${columnName})) = upper(trim(?))
      OR upper(trim(${columnName})) = upper(trim(?))
    )
  `;
}

function getTournamentAccessUserId(user) {
  const userId = Number(user?.id);
  return Number.isInteger(userId) && userId > 0 ? userId : 0;
}

function getTournamentAccessProfileId(user) {
  return String(user?.player_id || "").trim() || String(user?.bga_id || "").trim();
}

function loadTournamentAccessForUser(tournamentId, user, done) {
  resolveCclCaptainAssociationId(user)
    .then((cclCaptainAssociationId) => (
      loadTournamentAccessForUserWithCcl(tournamentId, user, cclCaptainAssociationId, done)
    ))
    .catch((error) => done(error));
}

function loadTournamentAccessForUserWithCcl(tournamentId, user, cclCaptainAssociationId, done) {
  const [rawTournamentId, normalizedTournamentId] = getTournamentLookupVariants(tournamentId);
  if (!rawTournamentId) {
    done(null, null);
    return;
  }

  const isAdmin = Number(user?.admin) === 1;
  const userId = getTournamentAccessUserId(user);
  const profileId = getTournamentAccessProfileId(user);

  db.get(
    `
      SELECT
        t.id,
        t.name,
        t.short_title,
        t.logo,
        t.link,
        COALESCE(t.ranking, 1) AS ranking,
        t.registration_ends_at,
        COALESCE(t.is_test, 0) AS is_test,
        t.about,
        t.rules,
        t.rank_colors,
        COALESCE(${tournamentAccessTypeSql("t")}, ?) AS access_type,
        COALESCE(${tournamentAccessTypeSql("t")}, ?) AS subtype,
        COALESCE(${tournamentTypeSql("t")}, ?) AS tournament_type,
        ${tournamentTeamTypeSql("t")} AS team_type,
        ${tournamentCategorySql("t")} AS category,
        COALESCE(NULLIF(trim(t.player_hub_visibility), ''), ?) AS player_hub_visibility,
        t.lineup_type,
        COALESCE(t.lineup_size_type, ?) AS lineup_size_type,
        t.lineup_size,
        COALESCE(t.team_size, 10) AS team_size,
        t.tournament_format,
        COALESCE(t.stage1_groups, 0) AS stage1_groups,
        t.stage1_format,
        t.stage2_format,
        COALESCE(NULLIF(lower(trim(t.standings_scoring)), ''), 'standard') AS standings_scoring,
        COALESCE(t.tpr_target_games, 10) AS tpr_target_games,
        COALESCE(t.tpr_smoothing, 0.5) AS tpr_smoothing,
        COALESCE(t.tpr_benchmark_percentile, 0.75) AS tpr_benchmark_percentile,
        t.current_tpr_benchmark,
        t.tpr_calculated_at,
        t.priority,
        t.ccl_main_registration_ends_at,
        t.ccl_q12_registration_ends_at,
        t.ccl_q3_registration_ends_at,
        t.format_key,
        CASE
          WHEN ? = 1 THEN ?
          WHEN ? > 0 AND EXISTS (
            SELECT 1
            FROM tournament_access_users tau_access
            WHERE tau_access.tournament_entity_type = 'tournament'
              AND upper(trim(tau_access.tournament_id)) = upper(trim(t.id))
              AND tau_access.user_id = ?
          ) THEN (
            SELECT COALESCE(NULLIF(lower(trim(tau.role)), ''), ?)
            FROM tournament_access_users tau
            WHERE tau.tournament_entity_type = 'tournament'
              AND upper(trim(tau.tournament_id)) = upper(trim(t.id))
              AND tau.user_id = ?
            LIMIT 1
          )
          WHEN trim(?) <> '' AND EXISTS (
            SELECT 1
            FROM tournament_teams tt
            WHERE upper(trim(tt.tournament_id)) = upper(trim(t.id))
              AND trim(tt.captain_id) = trim(?)
          ) THEN ?
          WHEN ${cclCaptainSlotSql("t")} THEN ?
          ELSE NULL
        END AS access_role,
        CASE
          WHEN ? = 1 THEN 1
          WHEN COALESCE(${tournamentAccessTypeSql("t")}, ?) = ? AND NOT ${cclTournamentSql("t")} THEN 1
          WHEN ? > 0 AND EXISTS (
            SELECT 1
            FROM tournament_access_users tau
            WHERE tau.tournament_entity_type = 'tournament'
              AND upper(trim(tau.tournament_id)) = upper(trim(t.id))
              AND tau.user_id = ?
          ) THEN 1
          WHEN trim(?) <> '' AND EXISTS (
            SELECT 1
            FROM tournament_teams tt
            WHERE upper(trim(tt.tournament_id)) = upper(trim(t.id))
              AND trim(tt.captain_id) = trim(?)
          ) THEN 1
          WHEN ${cclCaptainSlotSql("t")} THEN 1
          WHEN ${cclParticipantSql("t")} THEN 1
          ELSE 0
        END AS has_access,
        CASE
          WHEN ? > 0 AND EXISTS (
            SELECT 1
            FROM tournament_access_users tau
            WHERE tau.tournament_entity_type = 'tournament'
              AND upper(trim(tau.tournament_id)) = upper(trim(t.id))
              AND tau.user_id = ?
          ) THEN 1
          ELSE 0
        END AS access_via_access_users,
        (
          SELECT GROUP_CONCAT(tt.team_id, '|')
          FROM tournament_teams tt
          WHERE upper(trim(tt.tournament_id)) = upper(trim(t.id))
            AND trim(tt.captain_id) = trim(?)
        ) AS captain_team_ids_csv,
        CASE WHEN ${cclCaptainSlotSql("t")} THEN upper(trim(?)) END AS ccl_captain_association_id,
        CASE WHEN ${cclParticipantSql("t")} THEN 1 ELSE 0 END AS ccl_participant
      FROM tournaments t
      WHERE ${buildTournamentLookupWhereClause("t.id")}
      LIMIT 1
    `,
    [
      TOURNAMENT_ACCESS_TYPES.FRIENDLY,
      TOURNAMENT_ACCESS_TYPES.FRIENDLY,
      TOURNAMENT_TYPES.TEAMS,
      TOURNAMENT_PLAYER_HUB_VISIBILITY.VISIBLE,
      TOURNAMENT_LINEUP_SIZE_TYPES.FLEXIBLE,
      isAdmin ? 1 : 0,
      TOURNAMENT_ACCESS_ROLES.ADMIN,
      userId,
      userId,
      TOURNAMENT_ACCESS_ROLES.CAPTAIN,
      userId,
      profileId,
      profileId,
      TOURNAMENT_ACCESS_ROLES.CAPTAIN,
      cclCaptainAssociationId,
      cclCaptainAssociationId,
      TOURNAMENT_ACCESS_ROLES.CAPTAIN,
      isAdmin ? 1 : 0,
      TOURNAMENT_ACCESS_TYPES.FRIENDLY,
      TOURNAMENT_ACCESS_TYPES.FRIENDLY,
      userId,
      userId,
      profileId,
      profileId,
      cclCaptainAssociationId,
      cclCaptainAssociationId,
      profileId,
      profileId,
      userId,
      userId,
      profileId,
      cclCaptainAssociationId,
      cclCaptainAssociationId,
      cclCaptainAssociationId,
      profileId,
      profileId,
      rawTournamentId,
      normalizedTournamentId || rawTournamentId,
    ],
    (err, row) => {
      if (err) {
        done(err);
        return;
      }
      if (!row) {
        done(null, null);
        return;
      }

      done(null, {
        id: row.id,
        name: row.name,
        short_title: row.short_title,
        logo: row.logo,
        link: row.link,
        ranking: normalizeBooleanInt(row.ranking) === 1,
        registration_ends_at: row.registration_ends_at || null,
        is_test: normalizeBooleanInt(row.is_test) === 1,
        about: row.about,
        rules: row.rules,
        access_type: normalizeTournamentAccessType(row.access_type),
        subtype: normalizeTournamentAccessType(row.subtype),
        type: normalizeTournamentType(row.tournament_type),
        tournament_type: normalizeTournamentType(row.tournament_type),
        team_type: normalizeTeamType(row.team_type),
        category: normalizeTournamentCategory(row.tournament_type, row.category),
        player_hub_visibility: normalizeTournamentPlayerHubVisibility(row.player_hub_visibility),
        lineup_type: normalizeTournamentLineupType(row.tournament_type, row.lineup_type),
        lineup_size_type: normalizeTournamentLineupSizeType(row.lineup_size_type),
        lineup_size: normalizeTournamentLineupSize(row.lineup_size),
        team_size: normalizeTournamentTeamSize(row.team_size),
        tournament_format: normalizeTournamentFormat(row.tournament_format),
        stage1_groups: normalizeBooleanInt(row.stage1_groups) === 1,
        stage1_format: normalizeTournamentStageFormat(row.stage1_format),
        stage2_format: normalizeTournamentStageFormat(row.stage2_format),
        standings_scoring: normalizeStandingsScoring(row.standings_scoring),
        tpr_target_games: Math.max(1, Number.parseInt(row.tpr_target_games, 10) || 10),
        tpr_smoothing: Math.max(0, bountyTprNumber(row.tpr_smoothing, 0.5)),
        tpr_benchmark_percentile: Math.min(1, Math.max(0, bountyTprNumber(row.tpr_benchmark_percentile, 0.75))),
        current_tpr_benchmark: bountyTprNumber(row.current_tpr_benchmark),
        priority: normalizeDisplayPriority(row.priority),
        tpr_calculated_at: row.tpr_calculated_at || null,
        ...pickCclDeadlines(row),
        format_key: row.format_key || null,
        access_role: row.access_role ? normalizeTournamentAccessRole(row.access_role) : null,
        has_access: Number(row.has_access) === 1,
        access_via_access_users: Number(row.access_via_access_users) === 1,
        ccl_participant: Number(row.ccl_participant) === 1,
        captain_team_ids: normalizeTournamentCaptainTeamIds(
          `${row.captain_team_ids_csv || ""}|${row.ccl_captain_association_id || ""}`
        ),
      });
    }
  );
}

// CCL captains: team captains whose association has a slot in the tournament (CCL design 3.1).
async function resolveCclCaptainAssociationId(user) {
  if (Number(user?.team_captain) !== 1) return "";
  return (await resolveAssociationId(user?.association)) || "";
}

// Two parameters: the captain's canonical association id, twice.
function cclCaptainSlotSql(tournamentAlias) {
  return `
    (trim(?) <> '' AND EXISTS (
      SELECT 1
      FROM tournament_players tp_ccl
      WHERE upper(trim(tp_ccl.tournament_id)) = upper(trim(${tournamentAlias}.id))
        AND tp_ccl.entry_stage IS NOT NULL
        AND upper(trim(COALESCE(tp_ccl.association_id, ''))) = upper(trim(?))
    ))
  `;
}

// No parameters. CCL tournaments are not open to everyone like other Friendly ones.
function cclTournamentSql(tournamentAlias) {
  return `(${tournamentTypeSql(tournamentAlias)} = 'Individuals' AND ${tournamentCategorySql(tournamentAlias)} = 'CCL')`;
}

// Two parameters: the user's profile id, twice. True when the player holds a slot.
function cclParticipantSql(tournamentAlias) {
  return `
    (trim(?) <> '' AND EXISTS (
      SELECT 1
      FROM tournament_players tp_part
      WHERE upper(trim(tp_part.tournament_id)) = upper(trim(${tournamentAlias}.id))
        AND tp_part.entry_stage IS NOT NULL
        AND trim(COALESCE(tp_part.player_id, '')) = trim(?)
    ))
  `;
}

// Access users (tournament admins and captains) exist for official team events and for CCL.
function supportsTournamentAccessUsers(subtype, type, category) {
  return subtype === TOURNAMENT_ACCESS_TYPES.OFFICIAL || isCclTournament({ type, category });
}

function pickCclDeadlines(row) {
  return Object.fromEntries(CCL_DEADLINE_FIELDS.map((field) => [field, row?.[field] || null]));
}

// Tournament form: CCL stage deadlines; a PATCH keeps the fields it omits.
function resolveCclDeadlinesInput(body, currentRow = null) {
  const values = {};
  for (const field of CCL_DEADLINE_FIELDS) {
    if (!Object.prototype.hasOwnProperty.call(body || {}, field)) {
      values[field] = currentRow?.[field] || null;
      continue;
    }
    const value = normalizeUtcTimestamp(body[field]);
    if (normalizeNullableText(body[field]) && !value) {
      return { error: `${field} must be a valid date and time` };
    }
    values[field] = value;
  }
  return { values };
}

function normalizeTournamentCaptainTeamIds(value) {
  const entries = Array.isArray(value)
    ? value
    : String(value || "").split("|");
  return Array.from(new Set(
    entries
      .map((teamId) => String(teamId || "").trim().toUpperCase())
      .filter(Boolean)
  ));
}

function canClosedTournamentCaptainAccessMatch(tournament, userAssociation, team1, team2) {
  if (getTournamentAccessType(tournament) !== TOURNAMENT_ACCESS_TYPES.OFFICIAL) return false;
  if (tournament?.access_role !== TOURNAMENT_ACCESS_ROLES.CAPTAIN) return false;
  const normalizedTeam1 = String(team1 || "").trim().toUpperCase();
  const normalizedTeam2 = String(team2 || "").trim().toUpperCase();
  const captainTeamIds = normalizeTournamentCaptainTeamIds(tournament?.captain_team_ids);
  if (captainTeamIds.some((teamId) => teamId === normalizedTeam1 || teamId === normalizedTeam2)) {
    return true;
  }
  if (tournament?.access_via_access_users !== true) return false;
  const association = String(userAssociation || "").trim().toUpperCase();
  return !!association && (association === normalizedTeam1 || association === normalizedTeam2);
}

function validateTournamentAccessUserIds(userIds, done) {
  const normalizedUsers = normalizeTournamentAccessUsers(userIds);
  if (!normalizedUsers.length) {
    done(null, []);
    return;
  }

  const normalizedIds = normalizedUsers.map((entry) => entry.user_id);
  const placeholders = normalizedIds.map(() => "?").join(", ");
  db.all(
    `
      SELECT id
      FROM users
      WHERE id IN (${placeholders})
    `,
    normalizedIds,
    (err, rows) => {
      if (err) {
        done(err);
        return;
      }
      const existingIds = new Set((rows || []).map((row) => Number(row?.id)).filter((id) => Number.isInteger(id) && id > 0));
      const invalidIds = normalizedIds.filter((id) => !existingIds.has(id));
      if (invalidIds.length) {
        done(new Error(`Unknown user ids: ${invalidIds.join(", ")}`));
        return;
      }
      done(null, normalizedUsers);
    }
  );
}

function replaceTournamentAccessUsers(tournamentId, userIds, done) {
  const normalizedTournamentId = normalizeNullableText(tournamentId);
  const normalizedUsers = normalizeTournamentAccessUsers(userIds);
  if (!normalizedTournamentId) {
    done(new Error("Tournament id is required"));
    return;
  }

  db.run(
    `
      DELETE FROM tournament_access_users
      WHERE tournament_entity_type = 'tournament'
        AND upper(trim(tournament_id)) = upper(trim(?))
    `,
    [normalizedTournamentId],
    (deleteErr) => {
      if (deleteErr) {
        done(deleteErr);
        return;
      }

      if (!normalizedUsers.length) {
        done(null);
        return;
      }

      const stmt = db.prepare(`
        INSERT INTO tournament_access_users (
          tournament_entity_type,
          tournament_id,
          user_id,
          role,
          created_at,
          updated_at
        )
        VALUES ('tournament', ?, ?, ?, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
      `);

      let pending = normalizedUsers.length;
      let finished = false;
      const finish = (err) => {
        if (finished) return;
        finished = true;
        stmt.finalize(() => done(err || null));
      };

      normalizedUsers.forEach((entry) => {
        stmt.run([normalizedTournamentId, entry.user_id, entry.role], (insertErr) => {
          if (insertErr) {
            finish(insertErr);
            return;
          }
          pending -= 1;
          if (pending === 0) finish(null);
        });
      });
    }
  );
}

function loadTournamentRowById(tournamentId, includeAccessUsers, done) {
  const [rawTournamentId, normalizedTournamentId] = getTournamentLookupVariants(tournamentId);
  if (!rawTournamentId) {
    done(null, null);
    return;
  }

  db.get(
    `
      SELECT
        id,
        name,
        short_title,
        logo,
        link,
        COALESCE(ranking, 1) AS ranking,
        registration_ends_at,
        COALESCE(is_test, 0) AS is_test,
        about,
        rules,
        rank_colors,
        COALESCE(${tournamentAccessTypeSql()}, ?) AS access_type,
        COALESCE(${tournamentAccessTypeSql()}, ?) AS subtype,
        COALESCE(${tournamentTypeSql()}, ?) AS tournament_type,
        ${tournamentTeamTypeSql()} AS team_type,
        ${tournamentCategorySql()} AS category,
        COALESCE(NULLIF(trim(player_hub_visibility), ''), ?) AS player_hub_visibility,
        lineup_type,
        COALESCE(lineup_size_type, ?) AS lineup_size_type,
        lineup_size,
        COALESCE(team_size, 10) AS team_size,
        tournament_format,
        COALESCE(stage1_groups, 0) AS stage1_groups,
        stage1_format,
        stage2_format,
        COALESCE(NULLIF(lower(trim(standings_scoring)), ''), 'standard') AS standings_scoring,
        COALESCE(tpr_target_games, 10) AS tpr_target_games,
        COALESCE(tpr_smoothing, 0.5) AS tpr_smoothing,
        COALESCE(tpr_benchmark_percentile, 0.75) AS tpr_benchmark_percentile,
        current_tpr_benchmark,
        tpr_calculated_at,
        ccl_main_registration_ends_at,
        ccl_q12_registration_ends_at,
        ccl_q3_registration_ends_at,
        format_key,
        priority
      FROM tournaments
      WHERE ${buildTournamentLookupWhereClause("id")}
      LIMIT 1
    `,
    [
      TOURNAMENT_ACCESS_TYPES.FRIENDLY,
      TOURNAMENT_ACCESS_TYPES.FRIENDLY,
      TOURNAMENT_TYPES.TEAMS,
      TOURNAMENT_PLAYER_HUB_VISIBILITY.VISIBLE,
      TOURNAMENT_LINEUP_SIZE_TYPES.FLEXIBLE,
      rawTournamentId,
      normalizedTournamentId || rawTournamentId,
    ],
    (err, row) => {
      if (err) {
        done(err);
        return;
      }
      if (!row) {
        done(null, null);
        return;
      }

      const tournament = {
        ...row,
        ranking: normalizeBooleanInt(row.ranking) === 1,
        registration_ends_at: row.registration_ends_at || null,
        is_test: normalizeBooleanInt(row.is_test) === 1,
        access_type: normalizeTournamentAccessType(row.access_type),
        subtype: normalizeTournamentAccessType(row.subtype),
        type: normalizeTournamentType(row.tournament_type),
        tournament_type: normalizeTournamentType(row.tournament_type),
        team_type: normalizeTeamType(row.team_type),
        category: normalizeTournamentCategory(row.tournament_type, row.category),
        player_hub_visibility: normalizeTournamentPlayerHubVisibility(row.player_hub_visibility),
        lineup_type: normalizeTournamentLineupType(row.tournament_type, row.lineup_type),
        lineup_size_type: normalizeTournamentLineupSizeType(row.lineup_size_type),
        lineup_size: normalizeTournamentLineupSize(row.lineup_size),
        team_size: normalizeTournamentTeamSize(row.team_size),
        tournament_format: normalizeTournamentFormat(row.tournament_format),
        stage1_groups: normalizeBooleanInt(row.stage1_groups) === 1,
        stage1_format: normalizeTournamentStageFormat(row.stage1_format),
        stage2_format: normalizeTournamentStageFormat(row.stage2_format),
        standings_scoring: normalizeStandingsScoring(row.standings_scoring),
        priority: normalizeDisplayPriority(row.priority),
      };
      if (!includeAccessUsers) {
        done(null, tournament);
        return;
      }

      db.all(
        `
          SELECT
            user_id,
            COALESCE(NULLIF(lower(trim(role)), ''), ?) AS role
          FROM tournament_access_users
          WHERE tournament_entity_type = 'tournament'
            AND upper(trim(tournament_id)) = upper(trim(?))
          ORDER BY user_id ASC
        `,
        [TOURNAMENT_ACCESS_ROLES.CAPTAIN, row.id],
        (accessErr, rows) => {
          if (accessErr) {
            done(accessErr);
            return;
          }
          tournament.access_users = (rows || [])
            .map((entry) => ({
              user_id: Number(entry?.user_id),
              role: normalizeTournamentAccessRole(entry?.role),
            }))
            .filter((entry) => Number.isInteger(entry.user_id) && entry.user_id > 0);
          tournament.access_user_ids = tournament.access_users.map((entry) => entry.user_id);
          done(null, tournament);
        }
      );
    }
  );
}

async function loadTournamentRanking(tournamentId) {
  const [rawTournamentId, normalizedTournamentId] = getTournamentLookupVariants(tournamentId);
  if (!rawTournamentId) return 1;
  const row = await dbGetAsync(
    `
      SELECT COALESCE(ranking, 1) AS ranking
      FROM tournaments
      WHERE ${buildTournamentLookupWhereClause("id")}
      LIMIT 1
    `,
    [rawTournamentId, normalizedTournamentId || rawTournamentId]
  );
  return row ? normalizeBooleanInt(row.ranking) : 1;
}

function buildTournamentTeamRecordId(tournamentId, teamId) {
  return `${String(tournamentId || "").trim()}-${String(teamId || "").trim()}`;
}

function buildTournamentPlayerRecordId(tournamentId, teamId, playerId) {
  return `${buildTournamentTeamRecordId(tournamentId, teamId)}-${String(playerId || "").trim()}`;
}

function createTournamentTeamRequestError(status, message) {
  const error = new Error(message);
  error.status = status;
  return error;
}

async function loadTournamentTeamById(recordId) {
  const normalizedId = normalizeNullableText(recordId);
  if (!normalizedId) return null;
  return dbGetAsync(
    `
      SELECT
        tt.id,
        tt.tournament_id,
        tt.team_id,
        tt.captain_id,
        tm.name AS team_name,
        tm.short_name AS team_short_name,
        COALESCE(NULLIF(trim(tm.flag), ''), NULLIF(trim(tm.logo), '')) AS team_flag,
        p.bga_nickname AS captain_bga_nickname,
        p.name AS captain_name,
        p.avatar AS captain_avatar,
        tt.created_at,
        tt.updated_at
      FROM tournament_teams tt
      LEFT JOIN teams tm
        ON upper(trim(tm.id)) = upper(trim(tt.team_id))
      LEFT JOIN profiles p
        ON trim(p.id) = trim(tt.captain_id)
       AND p.deleted_at IS NULL
      WHERE upper(trim(tt.id)) = upper(trim(?))
      LIMIT 1
    `,
    [normalizedId]
  );
}

async function loadTournamentTeams(tournamentId = null) {
  const normalizedTournamentId = normalizeNullableText(tournamentId);
  const params = [];
  const whereSql = normalizedTournamentId
    ? "WHERE upper(trim(tt.tournament_id)) = upper(trim(?))"
    : "";
  if (normalizedTournamentId) params.push(normalizedTournamentId);
  return dbAllAsync(
    `
      SELECT
        tt.id,
        tt.tournament_id,
        tt.team_id,
        tt.captain_id,
        tm.name AS team_name,
        tm.short_name AS team_short_name,
        COALESCE(NULLIF(trim(tm.flag), ''), NULLIF(trim(tm.logo), '')) AS team_flag,
        p.bga_nickname AS captain_bga_nickname,
        p.name AS captain_name,
        p.avatar AS captain_avatar,
        tt.created_at,
        tt.updated_at
      FROM tournament_teams tt
      LEFT JOIN teams tm
        ON upper(trim(tm.id)) = upper(trim(tt.team_id))
      LEFT JOIN profiles p
        ON trim(p.id) = trim(tt.captain_id)
       AND p.deleted_at IS NULL
      ${whereSql}
      ORDER BY tt.tournament_id COLLATE NOCASE ASC, tm.name COLLATE NOCASE ASC, tt.team_id COLLATE NOCASE ASC
    `,
    params
  );
}

async function loadStandings(tournamentId, stage = null) {
  const normalizedTournamentId = normalizeNullableText(tournamentId);
  if (!normalizedTournamentId) return [];
  const normalizedStage = stage ? normalizeStandingsStage(stage) : null;
  const params = [normalizedTournamentId];
  const stageSql = normalizedStage ? "AND lower(trim(s.stage)) = lower(trim(?))" : "";
  if (normalizedStage) params.push(normalizedStage);
  return dbAllAsync(
    `
      SELECT
        s.id,
        s.tournament_id,
        s.stage,
        s."group" AS "group",
        s.team_id,
        s.player_id,
        COALESCE(NULLIF(trim(p.bga_nickname), ''), trim(s.player_id)) AS player_name,
        p.name AS player_real_name,
        p.avatar AS player_avatar,
        COALESCE(NULLIF(trim(pt.flag), ''), NULLIF(trim(pt.logo), ''), NULLIF(trim(a.flag), '')) AS association_flag,
        COALESCE(NULLIF(trim(a.name), ''), NULLIF(trim(pt.name), ''), NULLIF(trim(p.association), '')) AS association_name,
        s.mp,
        s.mw,
        s.ml,
        s.dw,
        s.dl,
        s.gw,
        s.gl,
        s.mdif,
        s.ddif,
        s.gdif,
        s.starting_elo,
        s.elo_used,
        s.smoothed_win_rate,
        s.tpr,
        s.tpr_confidence,
        s.adjusted_tpr,
        s.bounty,
        s.opponents_bounty_points,
        s.points,
        s.performance_calculated_at,
        s.standing_icon,
        s.position,
        s.position_override,
        s.created_at,
        s.updated_at
      FROM standings s
      LEFT JOIN profiles p
        ON trim(COALESCE(p.id, '')) = trim(COALESCE(s.player_id, ''))
       AND p.deleted_at IS NULL
      LEFT JOIN associations a
        ON upper(trim(COALESCE(a.code, ''))) = upper(trim(COALESCE(p.association, '')))
        OR lower(trim(COALESCE(a.name, ''))) = lower(trim(COALESCE(p.association, '')))
      LEFT JOIN teams pt
        ON upper(trim(COALESCE(pt.id, ''))) = upper(trim(COALESCE(p.association, '')))
        OR lower(trim(COALESCE(pt.name, ''))) = lower(trim(COALESCE(p.association, '')))
      WHERE upper(trim(s.tournament_id)) = upper(trim(?))
        ${stageSql}
      ORDER BY
        CASE WHEN s.position_override IS NULL THEN 1 ELSE 0 END ASC,
        s.position_override ASC,
        CASE WHEN s.position IS NULL THEN 1 ELSE 0 END ASC,
        s.position ASC,
        s.id ASC
    `,
    params
  );
}

function normalizeStandingsResultStage(value) {
  return String(value || "").trim().toLowerCase() === "stage 2" ? "Stage 2" : "Stage 1";
}

function standingsScoreValue(value) {
  const parsed = Number(value);
  return Number.isFinite(parsed) ? Math.max(0, Math.trunc(parsed)) : 0;
}

function createEmptyStandingsStats(includeDuels) {
  return {
    mp: 0,
    mw: 0,
    ml: 0,
    dw: includeDuels ? 0 : null,
    dl: includeDuels ? 0 : null,
    gw: 0,
    gl: 0,
    mdif: 0,
    ddif: includeDuels ? 0 : null,
    gdif: 0,
    position: null,
  };
}

function applyStandingsResult(stats, scoreFor, scoreAgainst, gameScoreFor = undefined, gameScoreAgainst = undefined) {
  if (!stats) return;
  const ownScore = standingsScoreValue(scoreFor);
  const opponentScore = standingsScoreValue(scoreAgainst);
  const ownGameScore = gameScoreFor === undefined ? ownScore : standingsScoreValue(gameScoreFor);
  const opponentGameScore = gameScoreAgainst === undefined ? opponentScore : standingsScoreValue(gameScoreAgainst);
  stats.mp += 1;
  if (ownScore > opponentScore) stats.mw += 1;
  if (ownScore < opponentScore) stats.ml += 1;
  stats.gw += ownGameScore;
  stats.gl += opponentGameScore;
  if (stats.dw !== null && stats.dl !== null) {
    stats.dw += ownScore;
    stats.dl += opponentScore;
  }
}

function compareCalculatedStandings(left, right, type) {
  const leftStats = left.stats;
  const rightStats = right.stats;
  const metrics = type === "team"
    ? ["mw", "ddif", "gdif", "gw"]
    : ["mw", "gdif", "gw"];
  for (const metric of metrics) {
    const difference = Number(rightStats[metric] || 0) - Number(leftStats[metric] || 0);
    if (difference !== 0) return difference;
  }
  return String(left.participantId || "").localeCompare(String(right.participantId || ""), undefined, {
    numeric: true,
    sensitivity: "base",
  });
}

function bountyTprNumber(value, fallback = null) {
  if (value === null || value === undefined || String(value).trim() === "") return fallback;
  const numeric = Number(value);
  return Number.isFinite(numeric) ? numeric : fallback;
}

function roundBountyTprValue(value, digits = 8) {
  const numeric = bountyTprNumber(value);
  if (numeric === null) return null;
  const multiplier = 10 ** digits;
  return Math.round((numeric + Number.EPSILON) * multiplier) / multiplier;
}

async function calculatePotentialBountiesForWins(tournamentId, winnerId, opponentIds) {
  const normalizedTournamentId = normalizeNullableText(tournamentId);
  const normalizedWinnerId = normalizeNullableText(winnerId);
  const normalizedOpponentIds = Array.from(new Set(
    (Array.isArray(opponentIds) ? opponentIds : [])
      .map(normalizeNullableText)
      .filter((opponentId) => opponentId && opponentId !== normalizedWinnerId)
  ));
  const result = new Map();
  if (!normalizedTournamentId || !normalizedWinnerId || !normalizedOpponentIds.length) return result;

  const tournament = await dbGetAsync(
    `
      SELECT
        COALESCE(NULLIF(lower(trim(standings_scoring)), ''), 'standard') AS standings_scoring,
        COALESCE(tpr_target_games, 10) AS tpr_target_games,
        COALESCE(tpr_smoothing, 0.5) AS tpr_smoothing,
        COALESCE(tpr_benchmark_percentile, 0.75) AS tpr_benchmark_percentile
      FROM tournaments
      WHERE upper(trim(id)) = upper(trim(?))
      LIMIT 1
    `,
    [normalizedTournamentId]
  );
  if (normalizeStandingsScoring(tournament?.standings_scoring) !== STANDINGS_SCORING.BOUNTY_TPR) {
    return result;
  }

  const completedDuels = await dbAllAsync(
    `
      SELECT
        d.player_1_id,
        d.player_2_id,
        d.dw1,
        d.dw2,
        d.player1_elo_before,
        d.player2_elo_before
      FROM duels d
      LEFT JOIN matches m
        ON trim(COALESCE(m.id, '')) = trim(COALESCE(d.match_id, ''))
       AND m.deleted_at IS NULL
      WHERE upper(trim(COALESCE(NULLIF(trim(d.tournament_id), ''), m.tournament_id, ''))) = upper(trim(?))
        AND lower(trim(COALESCE(d.status, ''))) = 'done'
        AND d.deleted_at IS NULL
        AND trim(COALESCE(d.player_1_id, '')) <> ''
        AND trim(COALESCE(d.player_2_id, '')) <> ''
        AND trim(d.player_1_id) <> trim(d.player_2_id)
        AND d.dw1 IS NOT NULL
        AND d.dw2 IS NOT NULL
    `,
    [normalizedTournamentId]
  );
  const completedPlayerIds = new Set(
    completedDuels.flatMap((duel) => [duel.player_1_id, duel.player_2_id])
      .map((playerId) => String(playerId || "").trim())
      .filter(Boolean)
  );
  const allRelevantPlayerIds = Array.from(new Set([
    ...completedPlayerIds,
    normalizedWinnerId,
    ...normalizedOpponentIds,
  ]));
  const profileRows = await dbAllAsync(
    `
      SELECT trim(id) AS player_id, gg_elo
      FROM profiles
      WHERE deleted_at IS NULL
        AND trim(COALESCE(id, '')) IN (${allRelevantPlayerIds.map(() => "?").join(", ")})
    `,
    allRelevantPlayerIds
  );
  const eloByPlayerId = new Map(
    profileRows.map((row) => [String(row.player_id || "").trim(), bountyTprNumber(row.gg_elo)])
  );
  const baseStateByPlayerId = new Map(Array.from(completedPlayerIds).map((playerId) => [playerId, {
    playerId,
    games: 0,
    wins: 0,
    opponentIds: [],
    firstEloBefore: null,
  }]));
  for (const duel of completedDuels) {
    const player1Id = String(duel.player_1_id || "").trim();
    const player2Id = String(duel.player_2_id || "").trim();
    const player1 = baseStateByPlayerId.get(player1Id);
    const player2 = baseStateByPlayerId.get(player2Id);
    if (!player1 || !player2) continue;
    if (player1.firstEloBefore === null) {
      player1.firstEloBefore = bountyTprNumber(duel.player1_elo_before);
    }
    if (player2.firstEloBefore === null) {
      player2.firstEloBefore = bountyTprNumber(duel.player2_elo_before);
    }
    const player1Score = Math.max(0, bountyTprNumber(duel.dw1, 0));
    const player2Score = Math.max(0, bountyTprNumber(duel.dw2, 0));
    player1.games += 1;
    player2.games += 1;
    player1.opponentIds.push(player2Id);
    player2.opponentIds.push(player1Id);
    if (player1Score > player2Score) player1.wins += 1;
    if (player2Score > player1Score) player2.wins += 1;
  }

  const snapshotOptions = {
    targetGames: Math.max(1, Math.trunc(bountyTprNumber(tournament.tpr_target_games, 10))),
    smoothing: Math.max(0, bountyTprNumber(tournament.tpr_smoothing, 0.5)),
    benchmarkPercentile: Math.min(
      1,
      Math.max(0, bountyTprNumber(tournament.tpr_benchmark_percentile, 0.75))
    ),
  };
  for (const opponentId of normalizedOpponentIds) {
    const scenarioPlayerIds = new Set([...completedPlayerIds, normalizedWinnerId, opponentId]);
    const scenarioStates = Array.from(scenarioPlayerIds).map((playerId) => {
      const base = baseStateByPlayerId.get(playerId);
      const state = {
        playerId,
        elo: eloByPlayerId.get(playerId) ?? base?.firstEloBefore ?? 1500,
        games: base?.games || 0,
        wins: base?.wins || 0,
        opponentIds: base ? [...base.opponentIds] : [],
      };
      if (playerId === normalizedWinnerId) {
        state.games += 1;
        state.wins += 1;
        state.opponentIds.push(opponentId);
      } else if (playerId === opponentId) {
        state.games += 1;
        state.opponentIds.push(normalizedWinnerId);
      }
      return state;
    });
    const snapshot = calculateTournamentBountySnapshot(scenarioStates, snapshotOptions);
    const opponentBounty = snapshot.statesByPlayerId.get(opponentId)?.bounty;
    if (Number.isFinite(opponentBounty)) {
      result.set(opponentId, roundBountyTprValue(opponentBounty));
    }
  }
  return result;
}

async function recalculateBountyTprStandings(tournamentId, settings) {
  const completedDuels = await dbAllAsync(
    `
      SELECT
        d.id,
        d.time_utc,
        d.player_1_id,
        d.player_2_id,
        d.dw1,
        d.dw2,
        d.player1_elo_before,
        d.player2_elo_before
      FROM duels d
      LEFT JOIN matches m
        ON trim(COALESCE(m.id, '')) = trim(COALESCE(d.match_id, ''))
       AND m.deleted_at IS NULL
      WHERE upper(trim(COALESCE(NULLIF(trim(d.tournament_id), ''), m.tournament_id, ''))) = upper(trim(?))
        AND lower(trim(COALESCE(d.status, ''))) = 'done'
        AND d.deleted_at IS NULL
        AND trim(COALESCE(d.player_1_id, '')) <> ''
        AND trim(COALESCE(d.player_2_id, '')) <> ''
        AND trim(d.player_1_id) <> trim(d.player_2_id)
        AND d.dw1 IS NOT NULL
        AND d.dw2 IS NOT NULL
      ORDER BY
        CASE WHEN datetime(d.time_utc) IS NULL THEN 1 ELSE 0 END ASC,
        datetime(d.time_utc) ASC,
        d.id COLLATE NOCASE ASC
    `,
    [tournamentId]
  );

  const playerIds = Array.from(new Set(
    completedDuels.flatMap((duel) => [duel.player_1_id, duel.player_2_id])
      .map((playerId) => String(playerId || "").trim())
      .filter(Boolean)
  ));

  if (!playerIds.length) {
    await dbRunAsync(
      `
        UPDATE tournaments
        SET current_tpr_benchmark = NULL,
            tpr_calculated_at = CURRENT_TIMESTAMP,
            updated_at = CURRENT_TIMESTAMP
        WHERE upper(trim(id)) = upper(trim(?))
      `,
      [tournamentId]
    );
    return {
      tournament_id: tournamentId,
      scoring: STANDINGS_SCORING.BOUNTY_TPR,
      completed_duels: 0,
      created_rows: 0,
      updated_rows: 0,
      benchmark_tpr: null,
    };
  }

  const profileRows = await dbAllAsync(
    `
      SELECT trim(id) AS player_id, gg_elo
      FROM profiles
      WHERE deleted_at IS NULL
        AND trim(COALESCE(id, '')) IN (${playerIds.map(() => "?").join(", ")})
    `,
    playerIds
  );
  const currentEloByPlayerId = new Map(
    profileRows.map((row) => [String(row.player_id || "").trim(), bountyTprNumber(row.gg_elo)])
  );
  const stateByPlayerId = new Map(playerIds.map((playerId) => [playerId, {
    playerId,
    games: 0,
    wins: 0,
    losses: 0,
    gameWins: 0,
    gameLosses: 0,
    firstEloBefore: null,
    opponents: [],
    defeatedOpponentIds: [],
  }]));

  for (const duel of completedDuels) {
    const player1Id = String(duel.player_1_id || "").trim();
    const player2Id = String(duel.player_2_id || "").trim();
    const player1 = stateByPlayerId.get(player1Id);
    const player2 = stateByPlayerId.get(player2Id);
    if (!player1 || !player2) continue;

    if (player1.firstEloBefore === null) {
      player1.firstEloBefore = bountyTprNumber(duel.player1_elo_before);
    }
    if (player2.firstEloBefore === null) {
      player2.firstEloBefore = bountyTprNumber(duel.player2_elo_before);
    }

    const player1Score = Math.max(0, bountyTprNumber(duel.dw1, 0));
    const player2Score = Math.max(0, bountyTprNumber(duel.dw2, 0));
    player1.games += 1;
    player2.games += 1;
    player1.gameWins += player1Score;
    player1.gameLosses += player2Score;
    player2.gameWins += player2Score;
    player2.gameLosses += player1Score;
    player1.opponents.push(player2Id);
    player2.opponents.push(player1Id);

    if (player1Score > player2Score) {
      player1.wins += 1;
      player2.losses += 1;
      player1.defeatedOpponentIds.push(player2Id);
    } else if (player2Score > player1Score) {
      player2.wins += 1;
      player1.losses += 1;
      player2.defeatedOpponentIds.push(player1Id);
    }
  }

  let createdRows = 0;
  for (const state of stateByPlayerId.values()) {
    const fallbackElo = currentEloByPlayerId.get(state.playerId) ?? 1500;
    const startingElo = state.firstEloBefore ?? fallbackElo;
    const insertResult = await dbRunAsync(
      `
        INSERT OR IGNORE INTO standings (
          tournament_id,
          stage,
          player_id,
          starting_elo,
          created_at,
          updated_at
        )
        VALUES (?, 'Stage 1', ?, ?, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
      `,
      [tournamentId, state.playerId, startingElo]
    );
    createdRows += Number(insertResult?.changes || 0);
    await dbRunAsync(
      `
        UPDATE standings
        SET starting_elo = COALESCE(starting_elo, ?),
            updated_at = CURRENT_TIMESTAMP
        WHERE upper(trim(tournament_id)) = upper(trim(?))
          AND lower(trim(stage)) = lower('Stage 1')
          AND trim(player_id) = trim(?)
          AND team_id IS NULL
      `,
      [startingElo, tournamentId, state.playerId]
    );
    state.startingElo = startingElo;
    state.eloUsed = currentEloByPlayerId.get(state.playerId) ?? startingElo;
  }

  const targetGames = Math.max(1, Math.trunc(bountyTprNumber(settings?.tpr_target_games, 10)));
  const smoothing = Math.max(0, bountyTprNumber(settings?.tpr_smoothing, 0.5));
  const benchmarkPercentile = Math.min(
    1,
    Math.max(0, bountyTprNumber(settings?.tpr_benchmark_percentile, 0.75))
  );

  for (const state of stateByPlayerId.values()) {
    const opponentRatings = state.opponents.map((opponentId) => {
      const opponent = stateByPlayerId.get(opponentId);
      return currentEloByPlayerId.get(opponentId) ?? opponent?.startingElo ?? 1500;
    });
    state.smoothedWinRate = calculateSmoothedWinRate(state.wins, state.games, smoothing);
    state.tpr = calculateTpr(opponentRatings, state.smoothedWinRate);
    state.confidence = calculateTprConfidence(state.games, targetGames);
    state.adjustedTpr = calculateAdjustedTpr(state.eloUsed, state.tpr, state.confidence);
  }

  const benchmarkTpr = calculatePercentileInclusive(
    Array.from(stateByPlayerId.values()).map((state) => state.adjustedTpr),
    benchmarkPercentile
  );
  for (const state of stateByPlayerId.values()) {
    state.bounty = calculateBounty(state.adjustedTpr, benchmarkTpr);
  }
  for (const state of stateByPlayerId.values()) {
    const calculatedPoints = calculateBountyPoints(
      state.bounty,
      state.defeatedOpponentIds.map((opponentId) => stateByPlayerId.get(opponentId)?.bounty)
    );
    state.opponentsBountyPoints = calculatedPoints.opponentsPoints;
    state.points = calculatedPoints.points;
  }

  const positionedStates = Array.from(stateByPlayerId.values()).sort((left, right) => (
    right.points - left.points
    || right.wins - left.wins
    || right.adjustedTpr - left.adjustedTpr
  ));
  positionedStates.forEach((state, index) => {
    state.position = index + 1;
  });

  for (const state of positionedStates) {
    await dbRunAsync(
      `
        UPDATE standings
        SET
          mp = ?, mw = ?, ml = ?,
          gw = ?, gl = ?, mdif = ?, gdif = ?,
          elo_used = ?, smoothed_win_rate = ?, tpr = ?, tpr_confidence = ?,
          adjusted_tpr = ?, bounty = ?, opponents_bounty_points = ?, points = ?,
          position = ?, performance_calculated_at = CURRENT_TIMESTAMP,
          updated_at = CURRENT_TIMESTAMP
        WHERE upper(trim(tournament_id)) = upper(trim(?))
          AND lower(trim(stage)) = lower('Stage 1')
          AND trim(player_id) = trim(?)
          AND team_id IS NULL
      `,
      [
        state.games,
        state.wins,
        state.losses,
        state.gameWins,
        state.gameLosses,
        state.wins - state.losses,
        state.gameWins - state.gameLosses,
        roundBountyTprValue(state.eloUsed, 2),
        roundBountyTprValue(state.smoothedWinRate),
        roundBountyTprValue(state.tpr, 2),
        roundBountyTprValue(state.confidence),
        roundBountyTprValue(state.adjustedTpr, 2),
        roundBountyTprValue(state.bounty),
        roundBountyTprValue(state.opponentsBountyPoints),
        roundBountyTprValue(state.points),
        state.position,
        tournamentId,
        state.playerId,
      ]
    );
  }

  await dbRunAsync(
    `
      UPDATE tournaments
      SET current_tpr_benchmark = ?,
          tpr_calculated_at = CURRENT_TIMESTAMP,
          updated_at = CURRENT_TIMESTAMP
      WHERE upper(trim(id)) = upper(trim(?))
    `,
    [roundBountyTprValue(benchmarkTpr, 2), tournamentId]
  );

  return {
    tournament_id: tournamentId,
    scoring: STANDINGS_SCORING.BOUNTY_TPR,
    completed_duels: completedDuels.length,
    created_rows: createdRows,
    updated_rows: positionedStates.length,
    benchmark_tpr: roundBountyTprValue(benchmarkTpr, 2),
  };
}

async function recalculateTournamentStandings(tournamentId) {
  const normalizedTournamentId = normalizeNullableText(tournamentId);
  if (!normalizedTournamentId) {
    throw createTournamentTeamRequestError(400, "tournament_id is required");
  }

  const tournamentSettings = await dbGetAsync(
    `
      SELECT
        id,
        COALESCE(NULLIF(lower(trim(standings_scoring)), ''), 'standard') AS standings_scoring,
        COALESCE(tpr_target_games, 10) AS tpr_target_games,
        COALESCE(tpr_smoothing, 0.5) AS tpr_smoothing,
        COALESCE(tpr_benchmark_percentile, 0.75) AS tpr_benchmark_percentile
      FROM tournaments
      WHERE upper(trim(id)) = upper(trim(?))
      LIMIT 1
    `,
    [normalizedTournamentId]
  );
  if (!tournamentSettings) {
    throw createTournamentTeamRequestError(404, "Tournament not found");
  }
  if (normalizeStandingsScoring(tournamentSettings.standings_scoring) === STANDINGS_SCORING.BOUNTY_TPR) {
    return recalculateBountyTprStandings(tournamentSettings.id, tournamentSettings);
  }

  const standingsRows = await dbAllAsync(
    `
      SELECT id, tournament_id, stage, "group" AS "group", team_id, player_id
      FROM standings
      WHERE upper(trim(tournament_id)) = upper(trim(?))
        AND (
          (team_id IS NOT NULL AND trim(team_id) <> '')
          OR (player_id IS NOT NULL AND trim(player_id) <> '')
        )
      ORDER BY id ASC
    `,
    [normalizedTournamentId]
  );

  const teamRows = [];
  const playerRows = [];
  const teamStatsByKey = new Map();
  const playerStatsByKey = new Map();
  const makeStatsKey = (stage, participantId, caseInsensitive = false) => {
    const normalizedParticipantId = String(participantId || "").trim();
    return `${normalizeStandingsResultStage(stage)}\u0000${caseInsensitive ? normalizedParticipantId.toUpperCase() : normalizedParticipantId}`;
  };

  for (const row of standingsRows) {
    const stage = normalizeStandingsResultStage(row.stage);
    const teamId = normalizeNullableText(row.team_id);
    const playerId = normalizeNullableText(row.player_id);
    if (teamId) {
      const stats = createEmptyStandingsStats(true);
      const entry = { ...row, stage, participantId: teamId, stats, type: "team" };
      teamRows.push(entry);
      teamStatsByKey.set(makeStatsKey(stage, teamId, true), stats);
    } else if (playerId) {
      const stats = createEmptyStandingsStats(false);
      const entry = { ...row, stage, participantId: playerId, stats, type: "player" };
      playerRows.push(entry);
      playerStatsByKey.set(makeStatsKey(stage, playerId), stats);
    }
  }

  if (teamRows.length) {
    const matches = await dbAllAsync(
      `
        SELECT stage, team_1, team_2, dw1, dw2, gw1, gw2
        FROM matches
        WHERE upper(trim(tournament_id)) = upper(trim(?))
          AND lower(trim(COALESCE(status, ''))) = 'done'
          AND deleted_at IS NULL
          AND trim(COALESCE(team_1, '')) <> ''
          AND trim(COALESCE(team_2, '')) <> ''
      `,
      [normalizedTournamentId]
    );

    for (const match of matches) {
      const stage = normalizeStandingsResultStage(match.stage);
      const team1Stats = teamStatsByKey.get(makeStatsKey(stage, match.team_1, true));
      const team2Stats = teamStatsByKey.get(makeStatsKey(stage, match.team_2, true));
      applyStandingsResult(team1Stats, match.dw1, match.dw2, match.gw1, match.gw2);
      applyStandingsResult(team2Stats, match.dw2, match.dw1, match.gw2, match.gw1);
    }
  }

  if (playerRows.length) {
    const duels = await dbAllAsync(
      `
        SELECT
          COALESCE(NULLIF(trim(m.stage), ''), 'Stage 1') AS stage,
          d.player_1_id,
          d.player_2_id,
          d.dw1,
          d.dw2
        FROM duels d
        LEFT JOIN matches m
          ON trim(COALESCE(m.id, '')) = trim(COALESCE(d.match_id, ''))
         AND m.deleted_at IS NULL
        WHERE upper(trim(COALESCE(NULLIF(trim(d.tournament_id), ''), m.tournament_id, ''))) = upper(trim(?))
          AND lower(trim(COALESCE(d.status, ''))) IN ('done', 'no show')
          AND (
            trim(COALESCE(d.match_id, '')) = ''
            OR lower(trim(COALESCE(m.status, ''))) = 'done'
          )
          AND d.deleted_at IS NULL
          AND trim(COALESCE(d.player_1_id, '')) <> ''
          AND trim(COALESCE(d.player_2_id, '')) <> ''
      `,
      [normalizedTournamentId]
    );

    for (const duel of duels) {
      const stage = normalizeStandingsResultStage(duel.stage);
      const player1Stats = playerStatsByKey.get(makeStatsKey(stage, duel.player_1_id));
      const player2Stats = playerStatsByKey.get(makeStatsKey(stage, duel.player_2_id));
      applyStandingsResult(player1Stats, duel.dw1, duel.dw2);
      applyStandingsResult(player2Stats, duel.dw2, duel.dw1);
    }
  }

  const calculatedRows = [...teamRows, ...playerRows];
  for (const row of calculatedRows) {
    row.stats.mdif = row.stats.mw - row.stats.ml;
    row.stats.gdif = row.stats.gw - row.stats.gl;
    if (row.type === "team") row.stats.ddif = row.stats.dw - row.stats.dl;
  }

  const positionBuckets = new Map();
  for (const row of calculatedRows) {
    const groupKey = String(row.group || "").trim().toLowerCase();
    const bucketKey = `${row.stage}\u0000${groupKey}\u0000${row.type}`;
    if (!positionBuckets.has(bucketKey)) positionBuckets.set(bucketKey, []);
    positionBuckets.get(bucketKey).push(row);
  }
  for (const rows of positionBuckets.values()) {
    rows.sort((left, right) => compareCalculatedStandings(left, right, left.type));
    rows.forEach((row, index) => {
      row.stats.position = index + 1;
    });
  }

  for (const row of teamRows) {
    await dbRunAsync(
      `
        UPDATE standings
        SET
          mp = ?, mw = ?, ml = ?, dw = ?, dl = ?, gw = ?, gl = ?,
          mdif = ?, ddif = ?, gdif = ?, position = ?, updated_at = CURRENT_TIMESTAMP
        WHERE id = ?
      `,
      [
        row.stats.mp,
        row.stats.mw,
        row.stats.ml,
        row.stats.dw,
        row.stats.dl,
        row.stats.gw,
        row.stats.gl,
        row.stats.mdif,
        row.stats.ddif,
        row.stats.gdif,
        row.stats.position,
        row.id,
      ]
    );
  }

  for (const row of playerRows) {
    await dbRunAsync(
      `
        UPDATE standings
        SET
          mp = ?, mw = ?, ml = ?, gw = ?, gl = ?,
          mdif = ?, gdif = ?, position = ?, updated_at = CURRENT_TIMESTAMP
        WHERE id = ?
      `,
      [
        row.stats.mp,
        row.stats.mw,
        row.stats.ml,
        row.stats.gw,
        row.stats.gl,
        row.stats.mdif,
        row.stats.gdif,
        row.stats.position,
        row.id,
      ]
    );
  }

  return {
    tournament_id: normalizedTournamentId,
    updated_rows: calculatedRows.length,
    team_rows: teamRows.length,
    player_rows: playerRows.length,
  };
}

function loadTournamentAccessForUserAsync(tournamentId, user) {
  return new Promise((resolve, reject) => {
    loadTournamentAccessForUser(tournamentId, user, (error, tournament) => {
      if (error) {
        reject(error);
        return;
      }
      resolve(tournament || null);
    });
  });
}

async function resolveTournamentPlayersAccess(tournamentId, user) {
  const normalizedTournamentId = normalizeNullableText(tournamentId);
  if (!normalizedTournamentId) {
    throw createTournamentTeamRequestError(400, "tournament_id is required");
  }

  const tournament = await loadTournamentAccessForUserAsync(normalizedTournamentId, user);
  if (!tournament) {
    throw createTournamentTeamRequestError(404, "Tournament not found");
  }

  const isGlobalAdmin = Number(user?.admin) === 1;
  const isTournamentAdmin = tournament?.has_access === true
    && tournament?.access_role === TOURNAMENT_ACCESS_ROLES.ADMIN;
  const captainTeamIds = normalizeTournamentCaptainTeamIds(tournament?.captain_team_ids);
  if (!isGlobalAdmin && !isTournamentAdmin && !captainTeamIds.length) {
    throw createTournamentTeamRequestError(403, "Forbidden");
  }

  return {
    tournament,
    canAccessAllTeams: isGlobalAdmin || isTournamentAdmin,
    captainTeamIds,
  };
}

async function loadTournamentPlayersForAccess(access) {
  const tournamentId = String(access?.tournament?.id || "").trim();
  const allowedTeamIds = access?.canAccessAllTeams
    ? null
    : normalizeTournamentCaptainTeamIds(access?.captainTeamIds);
  const teamParams = [tournamentId];
  let teamFilterSql = "";
  if (Array.isArray(allowedTeamIds)) {
    if (!allowedTeamIds.length) return [];
    teamFilterSql = `AND upper(trim(tt.team_id)) IN (${allowedTeamIds.map(() => "?").join(", ")})`;
    teamParams.push(...allowedTeamIds);
  }

  const tournamentTeams = await dbAllAsync(
    `
      SELECT
        tt.id,
        tt.tournament_id,
        tt.team_id,
        tt.captain_id,
        tm.name AS team_name,
        tm.short_name AS team_short_name,
        COALESCE(NULLIF(trim(tm.flag), ''), NULLIF(trim(tm.logo), '')) AS team_flag,
        p.bga_nickname AS captain_bga_nickname,
        p.name AS captain_name,
        p.avatar AS captain_avatar
      FROM tournament_teams tt
      LEFT JOIN teams tm
        ON upper(trim(tm.id)) = upper(trim(tt.team_id))
      LEFT JOIN profiles p
        ON trim(p.id) = trim(tt.captain_id)
       AND p.deleted_at IS NULL
      WHERE upper(trim(tt.tournament_id)) = upper(trim(?))
        ${teamFilterSql}
      ORDER BY tm.name COLLATE NOCASE ASC, tt.team_id COLLATE NOCASE ASC
    `,
    teamParams
  );
  if (!tournamentTeams.length) return [];

  const visibleTeamIds = tournamentTeams.map((team) => String(team.team_id || "").trim().toUpperCase());
  const tournamentPlayers = await dbAllAsync(
    `
      SELECT
        tp.id,
        tp.tournament_id,
        tp.team_id,
        tp.player_id,
        COALESCE(tp.captain, 0) AS captain,
        p.bga_nickname,
        p.avatar,
        p.name,
        p.association,
        COALESCE(NULLIF(trim(p.status), ''), 'Active') AS status,
        COALESCE(p.master_title, 0) AS master_title,
        p.master_title_date
      FROM tournament_players tp
      INNER JOIN profiles p
        ON trim(p.id) = trim(tp.player_id)
       AND p.deleted_at IS NULL
      WHERE upper(trim(tp.tournament_id)) = upper(trim(?))
        AND upper(trim(tp.team_id)) IN (${visibleTeamIds.map(() => "?").join(", ")})
      ORDER BY
        upper(trim(tp.team_id)) ASC,
        COALESCE(tp.captain, 0) DESC,
        p.bga_nickname COLLATE NOCASE ASC,
        p.name COLLATE NOCASE ASC,
        p.id ASC
    `,
    [tournamentId, ...visibleTeamIds]
  );
  const playersByTeam = new Map();
  tournamentPlayers.forEach((player) => {
    const teamId = String(player.team_id || "").trim().toUpperCase();
    if (!playersByTeam.has(teamId)) playersByTeam.set(teamId, []);
    playersByTeam.get(teamId).push(player);
  });

  return tournamentTeams.map((team) => ({
    ...team,
    players: playersByTeam.get(String(team.team_id || "").trim().toUpperCase()) || [],
  }));
}

async function resolveTournamentTeamReferences(tournamentId, teamId, captainId, options = {}) {
  const normalizedTournamentId = normalizeNullableText(tournamentId);
  const normalizedTeamId = normalizeNullableText(teamId);
  const normalizedCaptainId = normalizeNullableText(captainId);

  if (!normalizedTournamentId) {
    throw createTournamentTeamRequestError(400, "tournament_id is required");
  }
  if (!normalizedTeamId) {
    throw createTournamentTeamRequestError(400, "team_id is required");
  }

  const [tournament, team, captain] = await Promise.all([
    dbGetAsync(
      `
        SELECT id, ${tournamentTypeSql()} AS tournament_type, ${tournamentTeamTypeSql()} AS team_type
        FROM tournaments
        WHERE upper(trim(id)) = upper(trim(?))
        LIMIT 1
      `,
      [normalizedTournamentId]
    ),
    dbGetAsync(
      `
        SELECT id, type
        FROM teams
        WHERE upper(trim(id)) = upper(trim(?))
        LIMIT 1
      `,
      [normalizedTeamId]
    ),
    normalizedCaptainId
      ? dbGetAsync(
          `
            SELECT id, association
            FROM profiles
            WHERE trim(id) = trim(?)
              AND deleted_at IS NULL
            LIMIT 1
          `,
          [normalizedCaptainId]
        )
      : Promise.resolve(null),
  ]);

  if (!tournament) {
    throw createTournamentTeamRequestError(404, "Tournament not found");
  }
  if (!options.allowNonTeamTournament && normalizeTournamentType(tournament.tournament_type) !== TOURNAMENT_TYPES.TEAMS) {
    throw createTournamentTeamRequestError(400, "Tournament teams can be configured only for Teams tournaments");
  }
  if (!team) {
    throw createTournamentTeamRequestError(400, "team_id must reference a team");
  }
  if (normalizedCaptainId && !captain) {
    throw createTournamentTeamRequestError(400, "captain_id must reference an active profile");
  }
  const tournamentTeamType = normalizeTeamType(tournament.team_type);
  const selectedTeamType = normalizeTeamType(team.type);
  if (selectedTeamType !== tournamentTeamType) {
    throw createTournamentTeamRequestError(
      400,
      `team_id must reference a ${tournamentTeamType} team`
    );
  }
  if (
    captain
    && tournamentTeamType === TEAM_TYPES.NATIONAL
    && String(captain.association || "").trim().toUpperCase() !== String(team.id || "").trim().toUpperCase()
  ) {
    throw createTournamentTeamRequestError(
      400,
      "For National tournaments, captain association must match team_id"
    );
  }

  return {
    tournament_id: String(tournament.id).trim(),
    team_id: String(team.id).trim(),
    captain_id: captain ? String(captain.id).trim() : null,
  };
}

async function syncTournamentTeamCaptainPlayer(tournamentId, teamId, captainId) {
  await dbRunAsync(
    `
      UPDATE tournament_players
      SET captain = 0,
          updated_at = CURRENT_TIMESTAMP
      WHERE upper(trim(tournament_id)) = upper(trim(?))
        AND upper(trim(team_id)) = upper(trim(?))
        AND captain <> 0
    `,
    [tournamentId, teamId]
  );
  if (!captainId) return;
  const playerRecordId = buildTournamentPlayerRecordId(tournamentId, teamId, captainId);
  await dbRunAsync(
    `
      INSERT INTO tournament_players (
        id,
        tournament_id,
        team_id,
        player_id,
        captain,
        created_at,
        updated_at
      )
      VALUES (?, ?, ?, ?, 1, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
      ON CONFLICT(tournament_id, team_id, player_id)
      DO UPDATE SET
        id = excluded.id,
        captain = 1,
        updated_at = CURRENT_TIMESTAMP
    `,
    [playerRecordId, tournamentId, teamId, captainId]
  );
}

async function upsertTournamentTeamRecord(entry) {
  const recordId = buildTournamentTeamRecordId(entry.tournament_id, entry.team_id);
  await dbRunAsync(
    `
      INSERT INTO tournament_teams (
        id,
        tournament_id,
        team_id,
        captain_id,
        created_at,
        updated_at
      )
      VALUES (?, ?, ?, ?, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
      ON CONFLICT(tournament_id, team_id)
      DO UPDATE SET
        id = excluded.id,
        captain_id = excluded.captain_id,
        updated_at = CURRENT_TIMESTAMP
    `,
    [recordId, entry.tournament_id, entry.team_id, entry.captain_id]
  );
  await syncTournamentTeamCaptainPlayer(entry.tournament_id, entry.team_id, entry.captain_id);
  return recordId;
}

function syncUserBgaIdFromEmail(userId, email, options, done) {
  const callback = typeof done === "function"
    ? done
    : typeof options === "function"
      ? options
      : () => {};
  const config = options && typeof options === "object" ? options : {};
  const normalizedEmail = normalizeNullableText(email);
  const normalizedUserId = Number(userId);

  if (!Number.isInteger(normalizedUserId) || normalizedUserId <= 0 || !normalizedEmail) {
    callback(null, null);
    return;
  }

  db.get(
    `
      SELECT p.id
      FROM profiles p
      WHERE lower(COALESCE(p.email, '')) = lower(?)
        AND trim(COALESCE(p.id, '')) <> ''
        AND p.deleted_at IS NULL
      ORDER BY p.updated_at DESC, p.id ASC
      LIMIT 1
    `,
    [normalizedEmail],
    (selectErr, profileRow) => {
      if (selectErr) {
        callback(selectErr);
        return;
      }

      const profileId = normalizeNullableText(profileRow?.id);
      if (!profileId) {
        callback(null, null);
        return;
      }

      db.run(
        `
          UPDATE users
          SET
            bga_id = NULL,
            updated_at = CURRENT_TIMESTAMP
          WHERE bga_id = ?
            AND id <> ?
        `,
        [profileId, normalizedUserId],
        (clearErr) => {
          if (clearErr) {
            callback(clearErr);
            return;
          }

          loadAuditUserProfileInfo(normalizedUserId, (loadErr, currentUserRow) => {
            if (loadErr) {
              callback(loadErr);
              return;
            }

            const oldBgaId = normalizeNullableText(currentUserRow?.bga_id);
            if (oldBgaId) {
              callback(null, profileId);
              return;
            }

            db.run(
              `
                UPDATE users
                SET
                  bga_id = ?,
                  updated_at = CURRENT_TIMESTAMP
                WHERE id = ?
                  AND trim(COALESCE(bga_id, '')) = ''
              `,
              [profileId, normalizedUserId],
              (updateErr) => {
                if (updateErr) {
                  callback(updateErr);
                  return;
                }

                return logUserBgaLinkAudit(
                  {
                    actor: config.actor || getAuditActor(currentUserRow),
                    userId: normalizedUserId,
                    oldBgaId,
                    source: config.source || "login",
                  },
                  () => callback(null, profileId)
                );
              }
            );
          });
        }
      );
    }
  );
}

// Links the site account with the profile's Login Email to a profile that was just created or restored,
// as an edit of the Login Email does. Without it the account stays unlinked until its next Google sign-in.
// A failed link does not fail the request: the next sign-in links the account.
function linkUsersToProfile(profileId, email, actorUser, source) {
  return new Promise((resolve) => {
    syncUsersBgaIdForProfile(profileId, email, { actor: getAuditActor(actorUser), source }, (error) => {
      if (error) console.error(`Failed to link the site account to profile ${profileId}`, error);
      resolve();
    });
  });
}

function syncUsersBgaIdForProfile(profileId, email, options, done) {
  const callback = typeof done === "function"
    ? done
    : typeof options === "function"
      ? options
      : () => {};
  const config = options && typeof options === "object" ? options : {};
  const normalizedProfileId = normalizeNullableText(profileId);
  const normalizedEmail = normalizeNullableText(email);

  if (!normalizedProfileId) {
    callback(null, null);
    return;
  }

  const clearExistingBindings = (targetUserId, callback) => {
    const params = targetUserId
      ? [normalizedProfileId, Number(targetUserId)]
      : [normalizedProfileId];
    const sql = targetUserId
      ? `
          UPDATE users
          SET
            bga_id = NULL,
            updated_at = CURRENT_TIMESTAMP
          WHERE bga_id = ?
            AND id <> ?
        `
      : `
          UPDATE users
          SET
            bga_id = NULL,
            updated_at = CURRENT_TIMESTAMP
          WHERE bga_id = ?
        `;

    db.run(sql, params, callback);
  };

  if (!normalizedEmail) {
    clearExistingBindings(null, (clearErr) => callback(clearErr || null, null));
    return;
  }

  db.get(
    `
      SELECT u.id
        ,u.bga_id
      FROM users u
      WHERE lower(COALESCE(u.email, '')) = lower(?)
      ORDER BY datetime(COALESCE(u.last_login, u.updated_at, u.created_at)) DESC, u.id ASC
      LIMIT 1
    `,
    [normalizedEmail],
    (selectErr, userRow) => {
      if (selectErr) {
        callback(selectErr);
        return;
      }

      const targetUserId = Number(userRow?.id);
      const oldBgaId = normalizeNullableText(userRow?.bga_id);
      if (!Number.isInteger(targetUserId) || targetUserId <= 0) {
        clearExistingBindings(null, (clearErr) => callback(clearErr || null, null));
        return;
      }

      clearExistingBindings(targetUserId, (clearErr) => {
        if (clearErr) {
          callback(clearErr);
          return;
        }

        if (oldBgaId === normalizedProfileId) {
          callback(null, targetUserId);
          return;
        }

        db.run(
          `
            UPDATE users
            SET
              bga_id = ?,
              updated_at = CURRENT_TIMESTAMP
            WHERE id = ?
          `,
          [normalizedProfileId, targetUserId],
          (updateErr) => {
            if (updateErr) {
              callback(updateErr);
              return;
            }

            return logUserBgaLinkAudit(
              {
                actor: config.actor || null,
                userId: targetUserId,
                oldBgaId,
                source: config.source || "profile_email_change",
              },
              () => callback(null, targetUserId)
            );
          }
        );
      });
    }
  );
}

function ensureUsersSchema() {
  db.all("PRAGMA table_info(users)", (pragmaErr, columns) => {
    if (pragmaErr) {
      console.error("Failed to inspect users schema", pragmaErr);
      return;
    }
    if (!Array.isArray(columns) || columns.length === 0) return;
    addColumnIfMissing(columns, "users", "email", "TEXT");
    addColumnIfMissing(columns, "users", "name", "TEXT");
    addColumnIfMissing(columns, "users", "picture", "TEXT");
    addColumnIfMissing(columns, "users", "bga_id", "TEXT");
    addColumnIfMissing(columns, "users", "admin", "INTEGER NOT NULL DEFAULT 0");
    addColumnIfMissing(columns, "users", "created_at", "TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP");
    addColumnIfMissing(columns, "users", "updated_at", "TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP");
    addColumnIfMissing(columns, "users", "last_login", "TEXT");
    db.run(
      "UPDATE users SET bga_id = NULL WHERE trim(COALESCE(bga_id, '')) = ''",
      (normalizeErr) => {
        if (normalizeErr) {
          console.error("Failed to normalize users.bga_id", normalizeErr);
        }
      }
    );
    db.run(
      `
        CREATE UNIQUE INDEX IF NOT EXISTS idx_users_bga_id
        ON users(bga_id)
        WHERE bga_id IS NOT NULL AND trim(bga_id) <> ''
      `,
      (indexErr) => {
        if (indexErr) {
          console.error("Failed to ensure unique index for users.bga_id", indexErr);
        }
        ensureGgBotUser(db, (botErr) => {
          if (botErr) console.error("Failed to ensure the GG Bot user", botErr);
        });
      }
    );
  });
}

function ensureAssociationsSchema() {
  db.run(`
    CREATE TABLE IF NOT EXISTS associations (
      association_row_id INTEGER PRIMARY KEY AUTOINCREMENT,
      code TEXT UNIQUE COLLATE NOCASE,
      name TEXT NOT NULL UNIQUE COLLATE NOCASE,
      flag TEXT,
      created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
      updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
    )
  `, (createErr) => {
    if (createErr) {
      console.error("Failed to ensure associations schema", createErr);
      return;
    }
    db.all("PRAGMA table_info(associations)", (pragmaErr, columns) => {
      if (pragmaErr) {
        console.error("Failed to inspect associations schema", pragmaErr);
        return;
      }
      if (!Array.isArray(columns) || columns.length === 0) return;
      addColumnIfMissing(columns, "associations", "code", "TEXT");
      addColumnIfMissing(columns, "associations", "flag", "TEXT");
      addColumnIfMissing(columns, "associations", "created_at", "TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP");
      addColumnIfMissing(columns, "associations", "updated_at", "TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP");
      db.run(
        "CREATE UNIQUE INDEX IF NOT EXISTS idx_associations_code ON associations(code COLLATE NOCASE)",
        (indexErr) => {
          if (indexErr) {
            console.error("Failed to ensure unique index for associations.code", indexErr);
          }
        }
      );
      db.run(
        `
          UPDATE associations
          SET flag = NULLIF(trim(flag), '')
          WHERE flag IS NOT NULL
        `,
        (normalizeErr) => {
          if (normalizeErr) {
            console.error("Failed to normalize associations.flag", normalizeErr);
          }
        }
      );
      db.all(
        `
          SELECT rowid AS row_id, code, name
          FROM associations
          ORDER BY rowid ASC
        `,
        (rowsErr, rows) => {
          if (rowsErr) {
            console.error("Failed to backfill association codes", rowsErr);
            return;
          }
          const usedCodes = new Set();
          (rows || []).forEach((row) => {
            const existingCode = normalizeEntityId(row?.code);
            if (existingCode) usedCodes.add(existingCode);
          });
          const rowsToBackfill = (rows || []).filter((row) => !normalizeEntityId(row?.code));
          if (!rowsToBackfill.length) return;
          const stmt = db.prepare("UPDATE associations SET code = ?, updated_at = CURRENT_TIMESTAMP WHERE rowid = ?");
          rowsToBackfill.forEach((row, index) => {
            const code = buildAssociationCode(row?.name, usedCodes, index + 1);
            stmt.run([code, row.row_id], (updateErr) => {
              if (updateErr) {
                console.error(`Failed to backfill association code for row ${row.row_id}`, updateErr);
              }
            });
          });
          stmt.finalize();
        }
      );
    });
  });
}

function rebuildProfilesTableWithoutAdminColumn(done = () => {}) {
  db.exec(
    `
      BEGIN TRANSACTION;
      DROP INDEX IF EXISTS idx_profiles_id;
      ALTER TABLE profiles RENAME TO profiles_admin_legacy;
      CREATE TABLE profiles (
        email TEXT NOT NULL UNIQUE COLLATE NOCASE,
        bga_nickname TEXT,
        name TEXT,
        association TEXT,
        status TEXT NOT NULL DEFAULT 'Active',
        master_title INTEGER NOT NULL DEFAULT 0,
        master_title_date DATE,
        team_captain INTEGER NOT NULL DEFAULT 0,
        telegram TEXT,
        whatsapp TEXT,
        discord TEXT,
        instagram TEXT,
        contact_email TEXT,
        avatar TEXT,
        bga_data_updated_at TEXT,
        bga_elo INTEGER,
        bga_elo_updated_at TEXT,
        gg_elo REAL,
        gg_base_elo REAL,
        gg_elo_period_delta REAL,
        gg_elo_updated_at TEXT,
        gg_rating_position INTEGER,
        id TEXT,
        created_by TEXT,
        updated_by TEXT,
        deleted_by TEXT,
        deleted_at TEXT,
        created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
        updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
      );
      INSERT INTO profiles (
        email,
        bga_nickname,
        name,
        association,
        status,
        master_title,
        master_title_date,
        team_captain,
        telegram,
        whatsapp,
        discord,
        instagram,
        contact_email,
        avatar,
        bga_data_updated_at,
        bga_elo,
        bga_elo_updated_at,
        gg_elo,
        gg_base_elo,
        gg_elo_period_delta,
        gg_elo_updated_at,
        gg_rating_position,
        id,
        created_by,
        updated_by,
        deleted_by,
        deleted_at,
        created_at,
        updated_at
      )
      SELECT
        email,
        bga_nickname,
        name,
        association,
        status,
        master_title,
        master_title_date,
        team_captain,
        telegram,
        whatsapp,
        discord,
        instagram,
        contact_email,
        avatar,
        NULL,
        bga_elo,
        bga_elo_updated_at,
        gg_elo,
        gg_elo,
        NULL,
        gg_elo_updated_at,
        gg_rating_position,
        id,
        created_by,
        updated_by,
        deleted_by,
        deleted_at,
        created_at,
        updated_at
      FROM profiles_admin_legacy;
      CREATE UNIQUE INDEX IF NOT EXISTS idx_profiles_id ON profiles(id);
      DROP TABLE profiles_admin_legacy;
      COMMIT;
    `,
    (err) => {
      if (err) {
        db.exec("ROLLBACK", () => {
          console.error("Failed to rebuild profiles table without admin column", err);
          done(err);
        });
        return;
      }
      done(null);
    }
  );
}

function migrateAdminFlagToUsers() {
  const adminEmail = "z0675006213@gmail.com";

  db.all("PRAGMA table_info(users)", (usersErr, userColumns) => {
    if (usersErr) {
      console.error("Failed to inspect users schema for admin migration", usersErr);
      return;
    }

    const continueWithUsersAdmin = () => {
      db.all("PRAGMA table_info(profiles)", (profilesErr, profileColumns) => {
        if (profilesErr) {
          console.error("Failed to inspect profiles schema for admin migration", profilesErr);
          return;
        }

        const hasProfilesAdmin = Array.isArray(profileColumns) && profileColumns.some((col) => col.name === "admin");
        const setExplicitAdminUser = () => db.run(
          `
            UPDATE users
            SET admin = 1,
                updated_at = CURRENT_TIMESTAMP
            WHERE lower(trim(COALESCE(email, ''))) = lower(?)
          `,
          [adminEmail],
          (setAdminErr) => {
            if (setAdminErr) {
              console.error(`Failed to set admin for ${adminEmail}`, setAdminErr);
            }
          }
        );

        if (!hasProfilesAdmin) {
          setExplicitAdminUser();
          return;
        }

        return db.run(
          `
            UPDATE users
            SET admin = 1,
                updated_at = CURRENT_TIMESTAMP
            WHERE EXISTS (
              SELECT 1
              FROM profiles p
              WHERE trim(COALESCE(p.id, '')) = trim(COALESCE(users.bga_id, ''))
                AND p.deleted_at IS NULL
                AND COALESCE(p.admin, 0) = 1
            )
          `,
          (copyErr) => {
            if (copyErr) {
              console.error("Failed to migrate profiles.admin to users.admin", copyErr);
              setExplicitAdminUser();
              return;
            }

            rebuildProfilesTableWithoutAdminColumn((rebuildErr) => {
              if (rebuildErr) {
                setExplicitAdminUser();
                return;
              }
              setExplicitAdminUser();
            });
          }
        );
      });
    };

    if (Array.isArray(userColumns) && userColumns.some((col) => col.name === "admin")) {
      continueWithUsersAdmin();
      return;
    }

    db.run(
      "ALTER TABLE users ADD COLUMN admin INTEGER NOT NULL DEFAULT 0",
      (alterErr) => {
        if (alterErr && !String(alterErr.message || "").includes("duplicate column name")) {
          console.error("Failed to add admin column to users", alterErr);
          return;
        }
        continueWithUsersAdmin();
      }
    );
  });
}

function ensureProfilesSchema() {
  db.all("PRAGMA table_info(profiles)", (pragmaErr, columns) => {
    if (pragmaErr) {
      console.error("Failed to inspect profiles schema", pragmaErr);
      return;
    }

    const addOrBackfillProfilesColumns = (currentColumns) => {
      addColumnIfMissing(currentColumns, "profiles", "id", "TEXT");
      addColumnIfMissing(currentColumns, "profiles", "bga_nickname", "TEXT");
      addColumnIfMissing(currentColumns, "profiles", "name", "TEXT");
      addColumnIfMissing(currentColumns, "profiles", "association", "TEXT");
      addColumnIfMissing(currentColumns, "profiles", "status", "TEXT NOT NULL DEFAULT 'Active'");
      addColumnIfMissing(currentColumns, "profiles", "master_title", "INTEGER NOT NULL DEFAULT 0");
      addColumnIfMissing(currentColumns, "profiles", "master_title_date", "DATE");
      addColumnIfMissing(currentColumns, "profiles", "team_captain", "INTEGER NOT NULL DEFAULT 0");
      addColumnIfMissing(currentColumns, "profiles", "telegram", "TEXT");
      addColumnIfMissing(currentColumns, "profiles", "whatsapp", "TEXT");
      addColumnIfMissing(currentColumns, "profiles", "discord", "TEXT");
      addColumnIfMissing(currentColumns, "profiles", "instagram", "TEXT");
      addColumnIfMissing(currentColumns, "profiles", "contact_email", "TEXT");
      addColumnIfMissing(currentColumns, "profiles", "avatar", "TEXT");
      addColumnIfMissing(currentColumns, "profiles", "bga_data_updated_at", "TEXT");
      addColumnIfMissing(currentColumns, "profiles", "bga_elo", "INTEGER");
      addColumnIfMissing(currentColumns, "profiles", "bga_elo_updated_at", "TEXT");
      addColumnIfMissing(currentColumns, "profiles", "bga_peak_elo_2026", "INTEGER");
      addColumnIfMissing(currentColumns, "profiles", "bga_peak_elo_2026_updated_at", "TEXT");
      addColumnIfMissing(currentColumns, "profiles", "gg_elo", "REAL");
      addColumnIfMissing(currentColumns, "profiles", "gg_base_elo", "REAL");
      addColumnIfMissing(currentColumns, "profiles", "gg_elo_period_delta", "REAL");
      addColumnIfMissing(currentColumns, "profiles", "gg_elo_updated_at", "TEXT");
      addColumnIfMissing(currentColumns, "profiles", "gg_rating_position", "INTEGER");
      addColumnIfMissing(currentColumns, "profiles", "created_by", "TEXT");
      addColumnIfMissing(currentColumns, "profiles", "updated_by", "TEXT");
      addColumnIfMissing(currentColumns, "profiles", "deleted_by", "TEXT");
      addColumnIfMissing(currentColumns, "profiles", "deleted_at", "TEXT");
      addColumnIfMissing(currentColumns, "profiles", "created_at", "TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP");
      addColumnIfMissing(currentColumns, "profiles", "updated_at", "TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP");
      db.run(
        `
          UPDATE profiles
          SET gg_base_elo = gg_elo
          WHERE gg_base_elo IS NULL
            AND gg_elo IS NOT NULL
            AND trim(CAST(gg_elo AS TEXT)) <> ''
        `,
        (backfillErr) => {
          if (backfillErr) {
            console.error("Failed to backfill profiles.gg_base_elo", backfillErr);
          }
        }
      );
      db.run(
        "CREATE UNIQUE INDEX IF NOT EXISTS idx_profiles_id ON profiles(id)",
        (indexErr) => {
          if (indexErr) {
            console.error("Failed to ensure unique index for profiles.id", indexErr);
          }
        }
      );
      db.run(
        "UPDATE profiles SET status = 'Active' WHERE status IS NULL OR trim(status) = ''",
        (backfillErr) => {
          if (backfillErr) {
            console.error("Failed to backfill profiles.status", backfillErr);
          }
        }
      );
      migrateAdminFlagToUsers();
    };

    const hasLegacyPlayerId = columns.some((col) => col.name === "player_id");
    const hasIdColumn = columns.some((col) => col.name === "id");
    const idColumn = columns.find((col) => col.name === "id");
    const idIsPrimaryKey = Number(idColumn?.pk || 0) === 1;

    if (!hasLegacyPlayerId) {
      addOrBackfillProfilesColumns(columns);
      return;
    }

    const renameLegacyPlayerId = () => {
      db.run("ALTER TABLE profiles RENAME COLUMN player_id TO id", (renamePlayerIdErr) => {
        if (renamePlayerIdErr) {
          console.error("Failed to rename profiles.player_id to profiles.id", renamePlayerIdErr);
          addOrBackfillProfilesColumns(columns);
          return;
        }
        db.all("PRAGMA table_info(profiles)", (refreshErr, refreshedColumns) => {
          if (refreshErr) {
            console.error("Failed to refresh profiles schema after rename", refreshErr);
            return;
          }
          addOrBackfillProfilesColumns(refreshedColumns || []);
        });
      });
    };

    if (hasIdColumn && idIsPrimaryKey) {
      console.error("Legacy profiles schema uses id as primary key while player_id still exists; skipping auto-migration to avoid corrupting profiles.id");
      addOrBackfillProfilesColumns(columns);
      return;
    }

    if (!hasIdColumn) {
      renameLegacyPlayerId();
      return;
    }

    console.error("profiles table already has id column, cannot auto-rename player_id -> id safely");
    addOrBackfillProfilesColumns(columns);
  });
}

function ensureMatchesSchema() {
  db.all("PRAGMA table_info(matches)", (pragmaErr, columns) => {
    if (pragmaErr) {
      console.error("Failed to inspect matches schema", pragmaErr);
      return;
    }
    if (!Array.isArray(columns) || columns.length === 0) return;

    const addOrBackfillMatchesColumns = (currentColumns) => {
      addColumnIfMissing(currentColumns, "matches", "is_test", "BOOLEAN NOT NULL DEFAULT 0 CHECK (is_test IN (0, 1))");
      addColumnIfMissing(currentColumns, "matches", "lineup_deadline_h", "INTEGER");
      addColumnIfMissing(currentColumns, "matches", "lineup_deadline_utc", "TEXT");
      addColumnIfMissing(currentColumns, "matches", "team_1_lineup_added", "INTEGER NOT NULL DEFAULT 0 CHECK (team_1_lineup_added IN (0, 1))");
      addColumnIfMissing(currentColumns, "matches", "team_2_lineup_added", "INTEGER NOT NULL DEFAULT 0 CHECK (team_2_lineup_added IN (0, 1))");
      addColumnIfMissing(currentColumns, "matches", "proposed_time_utc", "TEXT");
      addColumnIfMissing(currentColumns, "matches", "proposed_time_by_team_id", "TEXT");
      addColumnIfMissing(
        currentColumns,
        "matches",
        "proposed_time_status",
        "TEXT CHECK (proposed_time_status IS NULL OR proposed_time_status IN ('pending', 'accepted', 'change_pending'))"
      );
      addColumnIfMissing(currentColumns, "matches", "deleted_at", "TEXT");
      addColumnIfMissing(currentColumns, "matches", "created_by", "TEXT");
      addColumnIfMissing(currentColumns, "matches", "updated_by", "TEXT");
      addColumnIfMissing(currentColumns, "matches", "deleted_by", "TEXT");
      addColumnIfMissing(currentColumns, "matches", "created_at", "TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP");
      addColumnIfMissing(currentColumns, "matches", "updated_at", "TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP");
      addColumnIfMissing(currentColumns, "matches", "rating", "INTEGER");
      addColumnIfMissing(currentColumns, "matches", "gg_rating", "INTEGER");
      addColumnIfMissing(currentColumns, "matches", "dw1_import", "INTEGER");
      addColumnIfMissing(currentColumns, "matches", "dw2_import", "INTEGER");
      addColumnIfMissing(currentColumns, "matches", "gw1_import", "INTEGER");
      addColumnIfMissing(currentColumns, "matches", "gw2_import", "INTEGER");
      addColumnIfMissing(currentColumns, "matches", "stage", "TEXT");
      addColumnIfMissing(currentColumns, "matches", "group", "TEXT");
      addColumnIfMissing(currentColumns, "matches", "round_name", "TEXT");
      addColumnIfMissing(currentColumns, "matches", "round_order", "INTEGER");
      addColumnIfMissing(currentColumns, "matches", "round_dates", "TEXT");
      addColumnIfMissing(currentColumns, "matches", "round_short_name", "TEXT");
      addColumnIfMissing(currentColumns, "matches", "match_short_name", "TEXT");
      addColumnIfMissing(currentColumns, "matches", "third_place_match", "INTEGER");
      addColumnIfMissing(currentColumns, "matches", "main_event", "INTEGER NOT NULL DEFAULT 0 CHECK (main_event IN (0, 1))");
      addColumnIfMissing(currentColumns, "matches", "knockout_id", "INTEGER");
      addColumnIfMissing(currentColumns, "matches", "next_game_win", "INTEGER");
      addColumnIfMissing(currentColumns, "matches", "next_game_lose", "INTEGER");
      addColumnIfMissing(currentColumns, "matches", "multiple_elimination_stage", "TEXT");
      addColumnIfMissing(currentColumns, "matches", "badge_name", "TEXT");
      addColumnIfMissing(currentColumns, "matches", "badge_color", "TEXT");
      addColumnIfMissing(currentColumns, "matches", "metadata", "TEXT");
      addColumnIfMissing(currentColumns, "matches", "team_1_hint", "TEXT");
      addColumnIfMissing(currentColumns, "matches", "team_2_hint", "TEXT");
    };

    const timeUtcColumn = columns.find((col) => col.name === "time_utc");
    const timeUtcIsRequired = Number(timeUtcColumn?.notnull || 0) === 1;
    if (!timeUtcIsRequired) {
      addOrBackfillMatchesColumns(columns);
      return;
    }

    const columnNames = new Set(columns.map((col) => String(col?.name || "").trim()));
    const selectExpr = (name, fallback = "NULL") => (columnNames.has(name) ? quoteSqlIdentifier(name) : fallback);
    db.exec(
      `
        BEGIN TRANSACTION;
        ALTER TABLE matches RENAME TO matches_time_utc_legacy;
        CREATE TABLE matches (
          id TEXT PRIMARY KEY,
          tournament_id TEXT,
          time_utc TEXT,
          proposed_time_utc TEXT,
          proposed_time_by_team_id TEXT,
          proposed_time_status TEXT CHECK (proposed_time_status IS NULL OR proposed_time_status IN ('pending', 'accepted', 'change_pending')),
          lineup_type TEXT,
          lineup_deadline_h INTEGER,
          lineup_deadline_utc TEXT,
          lineups_published_at TEXT,
          team_1_lineup_added INTEGER NOT NULL DEFAULT 0 CHECK (team_1_lineup_added IN (0, 1)),
          team_2_lineup_added INTEGER NOT NULL DEFAULT 0 CHECK (team_2_lineup_added IN (0, 1)),
          number_of_duels INTEGER,
          team_1 TEXT,
          team_2 TEXT,
          team_1_hint TEXT,
          team_2_hint TEXT,
          status TEXT,
          dw1 INTEGER,
          dw2 INTEGER,
          gw1 INTEGER,
          gw2 INTEGER,
          dw1_import INTEGER,
          dw2_import INTEGER,
          gw1_import INTEGER,
          gw2_import INTEGER,
          created_by TEXT,
          updated_by TEXT,
          deleted_by TEXT,
          deleted_at TEXT,
          created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
          updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
          rating INTEGER,
          gg_rating INTEGER,
          stage TEXT,
          "group" TEXT,
          round_name TEXT,
          round_order INTEGER,
          round_dates TEXT,
          round_short_name TEXT,
          match_short_name TEXT,
          third_place_match INTEGER,
          main_event INTEGER NOT NULL DEFAULT 0 CHECK (main_event IN (0, 1)),
          knockout_id INTEGER,
          next_game_win INTEGER,
          next_game_lose INTEGER,
          multiple_elimination_stage TEXT,
          badge_name TEXT,
          badge_color TEXT,
          is_test BOOLEAN NOT NULL DEFAULT 0 CHECK (is_test IN (0, 1)),
          metadata TEXT
        );
        INSERT INTO matches (
          id,
          tournament_id,
          time_utc,
          proposed_time_utc,
          proposed_time_by_team_id,
          proposed_time_status,
          lineup_type,
          lineup_deadline_h,
          lineup_deadline_utc,
          lineups_published_at,
          team_1_lineup_added,
          team_2_lineup_added,
          number_of_duels,
          team_1,
          team_2,
          team_1_hint,
          team_2_hint,
          status,
          dw1,
          dw2,
          gw1,
          gw2,
          dw1_import,
          dw2_import,
          gw1_import,
          gw2_import,
          created_by,
          updated_by,
          deleted_by,
          deleted_at,
          created_at,
          updated_at,
          rating,
          gg_rating,
          stage,
          "group",
          round_name,
          round_order,
          round_dates,
          round_short_name,
          match_short_name,
          third_place_match,
          main_event,
          knockout_id,
          next_game_win,
          next_game_lose,
          multiple_elimination_stage,
          badge_name,
          badge_color,
          is_test,
          metadata
        )
        SELECT
          ${selectExpr("id")},
          ${selectExpr("tournament_id")},
          ${selectExpr("time_utc")},
          ${selectExpr("proposed_time_utc")},
          ${selectExpr("proposed_time_by_team_id")},
          ${selectExpr("proposed_time_status")},
          ${selectExpr("lineup_type")},
          ${selectExpr("lineup_deadline_h")},
          ${selectExpr("lineup_deadline_utc")},
          ${selectExpr("lineups_published_at")},
          ${selectExpr("team_1_lineup_added", "0")},
          ${selectExpr("team_2_lineup_added", "0")},
          ${selectExpr("number_of_duels")},
          ${selectExpr("team_1")},
          ${selectExpr("team_2")},
          ${selectExpr("team_1_hint")},
          ${selectExpr("team_2_hint")},
          ${selectExpr("status")},
          ${selectExpr("dw1")},
          ${selectExpr("dw2")},
          ${selectExpr("gw1")},
          ${selectExpr("gw2")},
          ${selectExpr("dw1_import")},
          ${selectExpr("dw2_import")},
          ${selectExpr("gw1_import")},
          ${selectExpr("gw2_import")},
          ${selectExpr("created_by")},
          ${selectExpr("updated_by")},
          ${selectExpr("deleted_by")},
          ${selectExpr("deleted_at")},
          ${selectExpr("created_at", "CURRENT_TIMESTAMP")},
          ${selectExpr("updated_at", "CURRENT_TIMESTAMP")},
          ${selectExpr("rating")},
          ${selectExpr("gg_rating")},
          ${selectExpr("stage")},
          ${selectExpr("group")},
          ${selectExpr("round_name")},
          ${selectExpr("round_order")},
          ${selectExpr("round_dates")},
          ${selectExpr("round_short_name")},
          ${selectExpr("match_short_name")},
          ${selectExpr("third_place_match")},
          ${selectExpr("main_event", "0")},
          ${selectExpr("knockout_id")},
          ${selectExpr("next_game_win")},
          ${selectExpr("next_game_lose")},
          ${selectExpr("multiple_elimination_stage")},
          ${selectExpr("badge_name")},
          ${selectExpr("badge_color")},
          ${selectExpr("is_test", "0")},
          ${selectExpr("metadata")}
        FROM matches_time_utc_legacy;
        DROP TABLE matches_time_utc_legacy;
        COMMIT;
      `,
      (rebuildErr) => {
        if (rebuildErr) {
          db.exec("ROLLBACK", () => {
            console.error("Failed to rebuild matches schema with nullable time_utc", rebuildErr);
          });
          return;
        }
        db.all("PRAGMA table_info(matches)", (refreshErr, refreshedColumns) => {
          if (refreshErr) {
            console.error("Failed to inspect matches schema after time_utc rebuild", refreshErr);
            return;
          }
          addOrBackfillMatchesColumns(refreshedColumns || []);
        });
      }
    );
  });
}

function buildGeneratedMatchId(timeUtc, team1, team2, fallbackDateIso = "") {
  const normalizedTeam1 = String(team1 || "").trim().toUpperCase();
  const normalizedTeam2 = String(team2 || "").trim().toUpperCase();
  if (!normalizedTeam1 || !normalizedTeam2) return "";

  const rawIso = String(timeUtc || "").trim() || String(fallbackDateIso || "").trim();
  const datePart = rawIso.slice(0, 10).replaceAll("-", "");
  if (!/^\d{8}$/.test(datePart)) return `${normalizedTeam1}${normalizedTeam2}`;
  return `${datePart}${normalizedTeam1}${normalizedTeam2}`;
}

function ensureDuelsSchema() {
  db.all(
    "SELECT name FROM sqlite_master WHERE type = 'table' AND name IN ('duels', 'lineups')",
    (tablesErr, tables) => {
      if (tablesErr) {
        console.error("Failed to inspect duels/lineups tables", tablesErr);
        return;
      }

      const tableNames = new Set((tables || []).map((row) => String(row?.name || "").trim().toLowerCase()));
      const finalizeDuelsSchema = () => db.run(`
    CREATE TABLE IF NOT EXISTS duels (
      id TEXT PRIMARY KEY,
      tournament_id TEXT,
      match_id TEXT,
      duel_number INTEGER,
      duel_format TEXT,
      time_utc TEXT,
      custom_time TEXT,
      player_1_id TEXT,
      player_2_id TEXT,
      dw1 INTEGER,
      dw2 INTEGER,
      dw1_import INTEGER,
      dw2_import INTEGER,
      rating_full REAL,
      rating INTEGER,
      gg_rating_full REAL,
      gg_rating INTEGER,
      ranking INTEGER NOT NULL DEFAULT 1,
      status TEXT,
      results_last_error TEXT,
      results_checked_at TEXT,
      created_by TEXT,
      updated_by TEXT,
      deleted_by TEXT,
      deleted_at TEXT,
      challenge_period_id TEXT,
      challenge_request_id TEXT,
      source_type TEXT,
      is_test BOOLEAN NOT NULL DEFAULT 0 CHECK (is_test IN (0, 1)),
      cancelled_by_player_id TEXT,
      cancellation_reason TEXT,
      cancelled_at TEXT,
      created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
      updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
      CHECK (
        source_type IS NULL
        OR source_type <> 'challenge'
        OR (
          challenge_period_id IS NOT NULL
          AND player_1_id IS NOT NULL
          AND player_2_id IS NOT NULL
          AND player_1_id <> player_2_id
          AND match_id IS NULL
          AND status IN ('Draft', 'Requested new time', 'Planned', 'In progress', 'Done', 'Error', 'Cancelled')
        )
      )
    )
  `, (createErr) => {
    if (createErr) {
      console.error("Failed to ensure duels schema", createErr);
      return;
    }
    db.all("PRAGMA table_info(duels)", (pragmaErr, columns) => {
      if (pragmaErr) {
        console.error("Failed to inspect duels schema", pragmaErr);
        return;
      }
      if (!Array.isArray(columns) || columns.length === 0) return;
      db.serialize(() => {
        addColumnIfMissing(columns, "duels", "duel_number", "INTEGER");
        addColumnIfMissing(columns, "duels", "results_last_error", "TEXT");
        addColumnIfMissing(columns, "duels", "results_checked_at", "TEXT");
        addColumnIfMissing(columns, "duels", "rating_full", "REAL");
        addColumnIfMissing(columns, "duels", "rating", "INTEGER");
        addColumnIfMissing(columns, "duels", "gg_rating_full", "REAL");
        addColumnIfMissing(columns, "duels", "gg_rating", "INTEGER");
        addColumnIfMissing(columns, "duels", "ranking", "INTEGER NOT NULL DEFAULT 1");
        addColumnIfMissing(columns, "duels", "player1_elo_before", "REAL");
        addColumnIfMissing(columns, "duels", "player1_elo_after", "REAL");
        addColumnIfMissing(columns, "duels", "player2_elo_before", "REAL");
        addColumnIfMissing(columns, "duels", "player2_elo_after", "REAL");
        addColumnIfMissing(columns, "duels", "dw1_import", "INTEGER");
        addColumnIfMissing(columns, "duels", "dw2_import", "INTEGER");
        addColumnIfMissing(columns, "duels", "created_by", "TEXT");
        addColumnIfMissing(columns, "duels", "updated_by", "TEXT");
        addColumnIfMissing(columns, "duels", "deleted_by", "TEXT");
        addColumnIfMissing(columns, "duels", "deleted_at", "TEXT");
        addColumnIfMissing(columns, "duels", "challenge_period_id", "TEXT");
        addColumnIfMissing(columns, "duels", "challenge_request_id", "TEXT");
        addColumnIfMissing(columns, "duels", "source_type", "TEXT");
        addColumnIfMissing(columns, "duels", "is_test", "BOOLEAN NOT NULL DEFAULT 0 CHECK (is_test IN (0, 1))");
        addColumnIfMissing(columns, "duels", "cancelled_by_player_id", "TEXT");
        addColumnIfMissing(columns, "duels", "cancellation_reason", "TEXT");
        addColumnIfMissing(columns, "duels", "cancelled_at", "TEXT");
        // CCL matches (source_type = 'ccl'): stage, round and the time the two players agree on.
        addColumnIfMissing(columns, "duels", "stage", "TEXT");
        addColumnIfMissing(columns, "duels", "group_name", "TEXT");
        addColumnIfMissing(columns, "duels", "round_name", "TEXT");
        addColumnIfMissing(columns, "duels", "round_order", "INTEGER");
        addColumnIfMissing(columns, "duels", "deadline_utc", "TEXT");
        addColumnIfMissing(columns, "duels", "proposed_time_utc", "TEXT");
        addColumnIfMissing(columns, "duels", "proposed_time_by_player_id", "TEXT");
        addColumnIfMissing(
          columns,
          "duels",
          "proposed_time_status",
          "TEXT CHECK (proposed_time_status IS NULL OR proposed_time_status IN ('pending', 'accepted', 'change_pending'))"
        );
        // A badge and the Main Event card on matches.html, as for team matches.
        addColumnIfMissing(columns, "duels", "badge_name", "TEXT");
        addColumnIfMissing(columns, "duels", "badge_color", "TEXT");
        addColumnIfMissing(columns, "duels", "main_event", "INTEGER NOT NULL DEFAULT 0 CHECK (main_event IN (0, 1))");
        // How a Done result came about: NULL = played; 'forfeit' = a player conceded before any game
        // (forfeit_player_id), the opponent wins games_to_win:0. The result counts like a played one.
        addColumnIfMissing(columns, "duels", "result_type", "TEXT CHECK (result_type IS NULL OR result_type IN ('forfeit'))");
        addColumnIfMissing(columns, "duels", "forfeit_player_id", "TEXT");
        db.run(
          "UPDATE duels SET ranking = 1 WHERE ranking IS NULL",
          (normalizeErr) => {
            if (normalizeErr) {
              console.error("Failed to backfill duels.ranking", normalizeErr);
            }
          }
        );
        db.run(
          "CREATE UNIQUE INDEX IF NOT EXISTS idx_duels_challenge_request_id ON duels(challenge_request_id) WHERE challenge_request_id IS NOT NULL",
          (indexErr) => {
            if (indexErr) {
              console.error("Failed to ensure duels challenge_request_id index", indexErr);
            }
          }
        );
        db.run(
          "CREATE INDEX IF NOT EXISTS idx_duels_challenge_period_status ON duels(challenge_period_id, status)",
          (indexErr) => {
            if (indexErr) {
              console.error("Failed to ensure duels challenge_period_id/status index", indexErr);
            }
          }
        );
        db.run(
          "CREATE INDEX IF NOT EXISTS idx_duels_challenge_period_player_1_status ON duels(challenge_period_id, player_1_id, status)",
          (indexErr) => {
            if (indexErr) {
              console.error("Failed to ensure duels Challenge period/player 1/status index", indexErr);
            }
          }
        );
        db.run(
          "CREATE INDEX IF NOT EXISTS idx_duels_challenge_period_player_2_status ON duels(challenge_period_id, player_2_id, status)",
          (indexErr) => {
            if (indexErr) {
              console.error("Failed to ensure duels Challenge period/player 2/status index", indexErr);
            }
          }
        );
        db.run(
          "CREATE INDEX IF NOT EXISTS idx_duels_source_players ON duels(source_type, player_1_id, player_2_id)",
          (indexErr) => {
            if (indexErr) {
              console.error("Failed to ensure duels source/player index", indexErr);
            }
          }
        );
        db.run(
          `
            CREATE INDEX IF NOT EXISTS idx_duels_challenge_pair_status
            ON duels(source_type, player_1_id, player_2_id, status, challenge_period_id)
            WHERE deleted_at IS NULL
          `,
          (indexErr) => {
            if (indexErr) {
              console.error("Failed to ensure duels Challenge pair/status index", indexErr);
            }
          }
        );
        db.run(
          `
            CREATE INDEX IF NOT EXISTS idx_duels_tournament_status
            ON duels(tournament_id COLLATE NOCASE, status COLLATE NOCASE)
            WHERE deleted_at IS NULL
          `,
          (indexErr) => {
            if (indexErr) {
              console.error("Failed to ensure duels tournament/status index", indexErr);
            }
          }
        );
        // Bracket columns of generated tournament structures (group, match number, slot sources).
        ensureDuelBracketColumns(db).catch((bracketErr) => {
          console.error("Failed to ensure duels bracket columns", bracketErr);
        });
      });
    });
  });
      if (tableNames.has("lineups") && !tableNames.has("duels")) {
        db.run("ALTER TABLE lineups RENAME TO duels", (renameErr) => {
          if (renameErr) {
            console.error("Failed to rename lineups table to duels", renameErr);
            return;
          }
          finalizeDuelsSchema();
        });
        return;
      }

      finalizeDuelsSchema();
    }
  );
}

function ensureDuelFormatsSchema() {
  db.run(`
    CREATE TABLE IF NOT EXISTS duel_formats (
      format TEXT PRIMARY KEY,
      games_to_win INTEGER NOT NULL,
      minutes_to_play INTEGER NOT NULL
    )
  `, (createErr) => {
    if (createErr) {
      console.error("Failed to ensure duel_formats schema", createErr);
      return;
    }
    db.all("PRAGMA table_info(duel_formats)", (pragmaErr, columns) => {
      if (pragmaErr) {
        console.error("Failed to inspect duel_formats schema", pragmaErr);
        return;
      }
      if (!Array.isArray(columns) || columns.length === 0) return;
      addColumnIfMissing(columns, "duel_formats", "games_to_win", "INTEGER NOT NULL DEFAULT 1");
      addColumnIfMissing(columns, "duel_formats", "minutes_to_play", "INTEGER NOT NULL DEFAULT 60");
    });
  });
}

function ensureSystemSettingsSchema() {
  db.run(`
    CREATE TABLE IF NOT EXISTS system_settings (
      setting_key TEXT PRIMARY KEY,
      setting_value TEXT,
      label TEXT NOT NULL,
      description TEXT,
      value_type TEXT NOT NULL DEFAULT 'text',
      sort_order INTEGER NOT NULL DEFAULT 0,
      created_by TEXT,
      updated_by TEXT,
      created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
      updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
    )
  `, (createErr) => {
    if (createErr) {
      console.error("Failed to ensure system_settings schema", createErr);
      return;
    }
    db.all("PRAGMA table_info(system_settings)", (pragmaErr, columns) => {
      if (pragmaErr) {
        console.error("Failed to inspect system_settings schema", pragmaErr);
        return;
      }
      if (!Array.isArray(columns) || columns.length === 0) return;
      addColumnIfMissing(columns, "system_settings", "setting_value", "TEXT");
      addColumnIfMissing(columns, "system_settings", "label", "TEXT NOT NULL DEFAULT ''");
      addColumnIfMissing(columns, "system_settings", "description", "TEXT");
      addColumnIfMissing(columns, "system_settings", "value_type", "TEXT NOT NULL DEFAULT 'text'");
      addColumnIfMissing(columns, "system_settings", "sort_order", "INTEGER NOT NULL DEFAULT 0");
      addColumnIfMissing(columns, "system_settings", "created_by", "TEXT");
      addColumnIfMissing(columns, "system_settings", "updated_by", "TEXT");
      addColumnIfMissing(columns, "system_settings", "created_at", "TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP");
      addColumnIfMissing(columns, "system_settings", "updated_at", "TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP");

      const stmt = db.prepare(`
        INSERT INTO system_settings (
          setting_key,
          setting_value,
          label,
          description,
          value_type,
          sort_order,
          created_at,
          updated_at
        )
        VALUES (?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
        ON CONFLICT(setting_key) DO UPDATE SET
          label = excluded.label,
          description = excluded.description,
          value_type = excluded.value_type,
          sort_order = excluded.sort_order
      `);
      SYSTEM_SETTING_DEFINITIONS.forEach((setting) => {
        stmt.run(
          [
            setting.key,
            setting.default_value,
            setting.label,
            setting.description,
            setting.value_type,
            setting.sort_order,
          ],
          (seedErr) => {
            if (seedErr) {
              console.error(`Failed to seed system setting ${setting.key}`, seedErr);
            }
          }
        );
      });
      stmt.finalize();
    });
  });
}

function ensureGamesSchema() {
  db.run(`
    CREATE TABLE IF NOT EXISTS games (
      id TEXT PRIMARY KEY,
      duel_id TEXT NOT NULL,
      bga_table_id TEXT,
      game_number INTEGER NOT NULL,
      player_1_score INTEGER,
      player_2_score INTEGER,
      player_1_rank INTEGER,
      player_2_rank INTEGER,
      player_1_clock INTEGER NOT NULL DEFAULT 0,
      player_2_clock INTEGER NOT NULL DEFAULT 0,
      status TEXT,
      deleted_at TEXT,
      kept_on_reschedule INTEGER NOT NULL DEFAULT 0
    )
  `, (createErr) => {
    if (createErr) {
      console.error("Failed to ensure games schema", createErr);
      return;
    }
    db.all("PRAGMA table_info(games)", (pragmaErr, columns) => {
      if (pragmaErr) {
        console.error("Failed to inspect games schema", pragmaErr);
        return;
      }
      if (!Array.isArray(columns) || columns.length === 0) return;
      if (columns.some((column) => column.name === "lineup_id") && !columns.some((column) => column.name === "duel_id")) {
        db.run("ALTER TABLE games RENAME COLUMN lineup_id TO duel_id", (renameErr) => {
          if (renameErr) {
            console.error("Failed to rename games.lineup_id to games.duel_id", renameErr);
          }
        });
      }
      addColumnIfMissing(columns, "games", "bga_table_id", "TEXT");
      addColumnIfMissing(columns, "games", "game_number", "INTEGER NOT NULL DEFAULT 1");
      addColumnIfMissing(columns, "games", "player_1_score", "INTEGER");
      addColumnIfMissing(columns, "games", "player_2_score", "INTEGER");
      addColumnIfMissing(columns, "games", "player_1_rank", "INTEGER");
      addColumnIfMissing(columns, "games", "player_2_rank", "INTEGER");
      addColumnIfMissing(columns, "games", "player_1_clock", "INTEGER NOT NULL DEFAULT 0");
      addColumnIfMissing(columns, "games", "player_2_clock", "INTEGER NOT NULL DEFAULT 0");
      addColumnIfMissing(columns, "games", "status", "TEXT");
      addColumnIfMissing(columns, "games", "deleted_at", "TEXT");
      // 1: played before the CCL match was moved to another time (ccl-reschedule.js).
      addColumnIfMissing(columns, "games", "kept_on_reschedule", "INTEGER NOT NULL DEFAULT 0");
      if (columns.some((column) => column.name === "bga_flags")) {
        db.run("ALTER TABLE games DROP COLUMN bga_flags", (dropErr) => {
          if (dropErr) {
            console.error("Failed to drop games.bga_flags", dropErr);
          }
        });
      }
    });

    db.run(
      "CREATE INDEX IF NOT EXISTS idx_games_duel_id ON games(duel_id)",
      (indexErr) => {
        if (indexErr) console.error("Failed to ensure idx_games_duel_id", indexErr);
      }
    );
    db.run("DROP INDEX IF EXISTS idx_games_lineup_id");
    db.run(
      "CREATE UNIQUE INDEX IF NOT EXISTS idx_games_bga_table_id ON games(bga_table_id)",
      (indexErr) => {
        if (indexErr) console.error("Failed to ensure idx_games_bga_table_id", indexErr);
      }
    );
  });
}

function ensureGameReplaysSchema() {
  ensureGameReplaysSchemaForDb(db).catch((error) => {
    console.error("Failed to ensure game_replays schema", error);
  });
}

function expirePendingChallengeRequestsForClosedPeriods() {
  const expiringStatuses = Array.from(CHALLENGE_PERIOD_PENDING_EXPIRING_STATUSES);
  db.run(
    `
      UPDATE challenge_requests
      SET
        status = 'expired',
        comment = ?,
        updated_at = CURRENT_TIMESTAMP
      WHERE status = 'pending'
        AND period_id IN (
          SELECT id
          FROM challenge_periods
          WHERE status IN (${expiringStatuses.map(() => "?").join(", ")})
        )
    `,
    [getChallengeAutoClosedComment("period_closed"), ...expiringStatuses],
    function onExpireClosedPeriodRequests(expireErr) {
      if (expireErr) {
        console.error("Failed to expire pending Challenge requests for closed periods", expireErr);
        return;
      }
      if (this.changes) {
        console.info(`Expired ${this.changes} pending Challenge request(s) for closed periods`);
      }
    }
  );
}

function ensureChallengesSchema() {
  db.run(`
    CREATE TABLE IF NOT EXISTS challenge_periods (
      id TEXT PRIMARY KEY,
      name TEXT NOT NULL,
      short_name TEXT,
      description TEXT,
      logo TEXT,
      rivals_tournament_id TEXT,
      priority INTEGER CHECK (priority IS NULL OR priority IN (1, 2, 3)),
      max_matches_per_player INTEGER NOT NULL DEFAULT 1,
      max_pending_requests_per_player INTEGER NOT NULL DEFAULT 3,
      status TEXT NOT NULL DEFAULT 'draft',
      planning_starts_at TEXT NOT NULL,
      play_starts_at TEXT NOT NULL,
      play_ends_at TEXT NOT NULL,
      result_review_ends_at TEXT NOT NULL,
      created_by TEXT,
      updated_by TEXT,
      created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
      updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
      FOREIGN KEY (rivals_tournament_id) REFERENCES tournaments(id) ON DELETE SET NULL,
      CHECK (max_matches_per_player >= 1),
      CHECK (max_pending_requests_per_player >= 1),
      CHECK (status IN ('draft', 'planning_open', 'active', 'result_review', 'archived', 'cancelled')),
      CHECK (
        planning_starts_at <= play_starts_at
        AND play_starts_at < play_ends_at
        AND play_ends_at <= result_review_ends_at
      )
    )
  `, (createErr) => {
    if (createErr) {
      console.error("Failed to ensure challenge_periods schema", createErr);
      return;
    }
    ensureChallengePeriodConfigurationSchema(db).catch((configurationError) => {
      console.error("Failed to ensure Challenge period configuration schema", configurationError);
    });
    db.all("PRAGMA table_info(challenge_periods)", (pragmaErr, columns) => {
      if (pragmaErr) {
        console.error("Failed to inspect challenge_periods schema", pragmaErr);
        return;
      }
      db.serialize(() => {
        addColumnIfMissing(columns || [], "challenge_periods", "logo", "TEXT");
        addColumnIfMissing(columns || [], "challenge_periods", "short_name", "TEXT");
        addColumnIfMissing(columns || [], "challenge_periods", "rivals_tournament_id", "TEXT");
        addColumnIfMissing(
          columns || [],
          "challenge_periods",
          "priority",
          "INTEGER CHECK (priority IS NULL OR priority IN (1, 2, 3))"
        );
        addColumnIfMissing(
          columns || [],
          "challenge_periods",
          "max_matches_per_player",
          "INTEGER NOT NULL DEFAULT 1 CHECK (max_matches_per_player >= 1)"
        );
        db.run(
          "CREATE INDEX IF NOT EXISTS idx_challenge_periods_rivals_tournament ON challenge_periods(rivals_tournament_id)",
          (indexErr) => {
            if (indexErr) {
              console.error("Failed to ensure challenge_periods Rivals tournament index", indexErr);
            }
          }
        );
      });
    });
    db.run(
      "CREATE INDEX IF NOT EXISTS idx_challenge_periods_status_dates ON challenge_periods(status, planning_starts_at, play_ends_at, result_review_ends_at)",
      (indexErr) => {
        if (indexErr) {
          console.error("Failed to ensure challenge_periods status/dates index", indexErr);
        }
      }
    );
  });

  db.run(`
    CREATE TABLE IF NOT EXISTS challenge_period_players (
      period_id TEXT NOT NULL,
      player_id TEXT NOT NULL,
      status TEXT NOT NULL DEFAULT 'not_selected',
      availability_start_1_utc TEXT,
      availability_end_1_utc TEXT,
      availability_start_2_utc TEXT,
      availability_end_2_utc TEXT,
      availability_start_3_utc TEXT,
      availability_end_3_utc TEXT,
      created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
      status_updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
      updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
      PRIMARY KEY (period_id, player_id),
      FOREIGN KEY (period_id) REFERENCES challenge_periods(id) ON DELETE CASCADE,
      FOREIGN KEY (player_id) REFERENCES profiles(id),
      CHECK (status IN ('not_selected', 'available', 'unavailable'))
    )
  `, (createErr) => {
    if (createErr) {
      console.error("Failed to ensure challenge_period_players schema", createErr);
      return;
    }
    ensureChallengePeriodPlayersSchema(db).catch((migrationError) => {
      console.error("Failed to migrate challenge_period_players schema", migrationError);
    });
  });

  db.run(`
    CREATE TABLE IF NOT EXISTS challenge_requests (
      id TEXT PRIMARY KEY,
      period_id TEXT NOT NULL,
      player_1_id TEXT NOT NULL,
      player_2_id TEXT NOT NULL,
      created_by_player_id TEXT NOT NULL,
      awaiting_player_id TEXT NOT NULL,
      status TEXT NOT NULL DEFAULT 'pending',
      time_option_1_utc TEXT NOT NULL,
      time_option_2_utc TEXT,
      time_option_3_utc TEXT,
      allows_bo3 INTEGER NOT NULL DEFAULT 0,
      allows_bo5 INTEGER NOT NULL DEFAULT 0,
      comment TEXT,
      accepted_time_utc TEXT,
      accepted_format TEXT,
      hidden_by_creator_at TEXT,
      created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
      updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
      FOREIGN KEY (period_id) REFERENCES challenge_periods(id) ON DELETE CASCADE,
      FOREIGN KEY (player_1_id) REFERENCES profiles(id),
      FOREIGN KEY (player_2_id) REFERENCES profiles(id),
      FOREIGN KEY (created_by_player_id) REFERENCES profiles(id),
      FOREIGN KEY (awaiting_player_id) REFERENCES profiles(id),
      CHECK (player_1_id <> player_2_id),
      CHECK (created_by_player_id IN (player_1_id, player_2_id)),
      CHECK (awaiting_player_id IN (player_1_id, player_2_id)),
      CHECK (status IN ('pending', 'accepted', 'declined', 'cancelled_by_sender', 'auto_cancelled', 'expired')),
      CHECK (allows_bo3 IN (0, 1)),
      CHECK (allows_bo5 IN (0, 1)),
      CHECK (allows_bo3 = 1 OR allows_bo5 = 1),
      CHECK (accepted_format IS NULL OR accepted_format IN ('Bo3', 'Bo5')),
      CHECK (time_option_3_utc IS NULL OR time_option_2_utc IS NOT NULL),
      CHECK (time_option_2_utc IS NULL OR time_option_2_utc <> time_option_1_utc),
      CHECK (
        time_option_3_utc IS NULL
        OR (
          time_option_3_utc <> time_option_1_utc
          AND time_option_3_utc <> time_option_2_utc
        )
      ),
      CHECK (
        accepted_time_utc IS NULL
        OR accepted_time_utc = time_option_1_utc
        OR (
          time_option_2_utc IS NOT NULL
          AND accepted_time_utc = time_option_2_utc
        )
        OR (
          time_option_3_utc IS NOT NULL
          AND accepted_time_utc = time_option_3_utc
        )
      ),
      CHECK (
        status <> 'accepted'
        OR (
          accepted_time_utc IS NOT NULL
          AND accepted_format IS NOT NULL
        )
      )
    )
  `, (createErr) => {
    if (createErr) {
      console.error("Failed to ensure challenge_requests schema", createErr);
      return;
    }
    db.all("PRAGMA table_info(challenge_requests)", (pragmaErr, columns) => {
      if (pragmaErr) {
        console.error("Failed to inspect challenge_requests schema", pragmaErr);
        return;
      }
      addColumnIfMissing(columns || [], "challenge_requests", "hidden_by_creator_at", "TEXT");
      addColumnIfMissing(columns || [], "challenge_requests", "comment", "TEXT");
    });
    db.run(
      `
        CREATE UNIQUE INDEX IF NOT EXISTS idx_challenge_requests_pending_pair
        ON challenge_requests(
          period_id,
          CASE WHEN player_1_id < player_2_id THEN player_1_id ELSE player_2_id END,
          CASE WHEN player_1_id < player_2_id THEN player_2_id ELSE player_1_id END
        )
        WHERE status = 'pending'
      `,
      (indexErr) => {
        if (indexErr) {
          console.error("Failed to ensure challenge_requests pending pair index", indexErr);
        }
      }
    );
    db.run(
      "CREATE INDEX IF NOT EXISTS idx_challenge_requests_awaiting_status ON challenge_requests(awaiting_player_id, status)",
      (indexErr) => {
        if (indexErr) {
          console.error("Failed to ensure challenge_requests awaiting/status index", indexErr);
        }
      }
    );
    db.run(
      "CREATE INDEX IF NOT EXISTS idx_challenge_requests_creator_status ON challenge_requests(created_by_player_id, status)",
      (indexErr) => {
        if (indexErr) {
          console.error("Failed to ensure challenge_requests creator/status index", indexErr);
        }
      }
    );
    db.run(
      "CREATE INDEX IF NOT EXISTS idx_challenge_requests_period_status ON challenge_requests(period_id, status)",
      (indexErr) => {
        if (indexErr) {
          console.error("Failed to ensure challenge_requests period/status index", indexErr);
        }
      }
    );
    expirePendingChallengeRequestsForClosedPeriods();
  });
}

function seedTeamTimezones() {
  const entries = Object.entries(DEFAULT_TEAM_TIMEZONES);
  if (!entries.length) return;
  const stmt = db.prepare(`
    UPDATE teams
    SET timezone = ?
    WHERE upper(id) = ?
      AND (timezone IS NULL OR trim(timezone) = '')
  `);
  entries.forEach(([teamId, timezone]) => {
    stmt.run([timezone, teamId], (err) => {
      if (err) {
        console.error(`Failed to backfill timezone for team ${teamId}`, err);
      }
    });
  });
  stmt.finalize();
}

function ensureTeamsSchema() {
  db.run(`
    CREATE TABLE IF NOT EXISTS teams (
      id TEXT PRIMARY KEY,
      name TEXT NOT NULL UNIQUE COLLATE NOCASE,
      short_name TEXT,
      logo TEXT,
      flag TEXT,
      type TEXT,
      timezone TEXT,
      created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
      updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
    )
  `, (createErr) => {
    if (createErr) {
      console.error("Failed to ensure teams schema", createErr);
      return;
    }
    db.all("PRAGMA table_info(teams)", (pragmaErr, columns) => {
      if (pragmaErr) {
        console.error("Failed to inspect teams schema", pragmaErr);
        return;
      }
      if (!Array.isArray(columns) || columns.length === 0) return;
      addColumnIfMissing(columns, "teams", "name", "TEXT");
      addColumnIfMissing(columns, "teams", "short_name", "TEXT");
      addColumnIfMissing(columns, "teams", "logo", "TEXT");
      addColumnIfMissing(columns, "teams", "flag", "TEXT");
      addColumnIfMissing(columns, "teams", "type", "TEXT");
      addColumnIfMissing(columns, "teams", "timezone", "TEXT");
      addColumnIfMissing(columns, "teams", "created_at", "TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP");
      addColumnIfMissing(columns, "teams", "updated_at", "TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP");
      db.run(
        `
          UPDATE teams
          SET flag = logo
          WHERE (flag IS NULL OR trim(flag) = '')
            AND trim(COALESCE(logo, '')) <> ''
        `,
        (backfillErr) => {
          if (backfillErr) {
            console.error("Failed to backfill teams.flag from teams.logo", backfillErr);
          }
        }
      );
      seedTeamTimezones();
    });
  });
}

function ensureTournamentFlagPropagationSchema() {
  db.exec(
    `
      UPDATE matches
      SET is_test = COALESCE((
        SELECT COALESCE(t.is_test, 0)
        FROM tournaments t
        WHERE upper(trim(COALESCE(t.id, ''))) = upper(trim(COALESCE(matches.tournament_id, '')))
        LIMIT 1
      ), 0);

      UPDATE duels
      SET is_test = COALESCE(
        (
          SELECT COALESCE(m.is_test, 0)
          FROM matches m
          WHERE trim(COALESCE(m.id, '')) = trim(COALESCE(duels.match_id, ''))
          LIMIT 1
        ),
        (
          SELECT COALESCE(t.is_test, 0)
          FROM tournaments t
          WHERE upper(trim(COALESCE(t.id, ''))) = upper(trim(COALESCE(duels.tournament_id, '')))
          LIMIT 1
        ),
        0
      );

      CREATE TRIGGER IF NOT EXISTS trg_matches_inherit_test_after_insert
      AFTER INSERT ON matches
      BEGIN
        UPDATE matches
        SET is_test = COALESCE((
          SELECT COALESCE(t.is_test, 0)
          FROM tournaments t
          WHERE upper(trim(COALESCE(t.id, ''))) = upper(trim(COALESCE(NEW.tournament_id, '')))
          LIMIT 1
        ), 0)
        WHERE rowid = NEW.rowid;
      END;

      CREATE TRIGGER IF NOT EXISTS trg_matches_inherit_test_after_tournament_update
      AFTER UPDATE OF tournament_id ON matches
      BEGIN
        UPDATE matches
        SET is_test = COALESCE((
          SELECT COALESCE(t.is_test, 0)
          FROM tournaments t
          WHERE upper(trim(COALESCE(t.id, ''))) = upper(trim(COALESCE(NEW.tournament_id, '')))
          LIMIT 1
        ), 0)
        WHERE rowid = NEW.rowid;
      END;

      CREATE TRIGGER IF NOT EXISTS trg_duels_inherit_test_after_insert
      AFTER INSERT ON duels
      BEGIN
        UPDATE duels
        SET is_test = COALESCE(
          (
            SELECT COALESCE(m.is_test, 0)
            FROM matches m
            WHERE trim(COALESCE(m.id, '')) = trim(COALESCE(NEW.match_id, ''))
            LIMIT 1
          ),
          (
            SELECT COALESCE(t.is_test, 0)
            FROM tournaments t
            WHERE upper(trim(COALESCE(t.id, ''))) = upper(trim(COALESCE(NEW.tournament_id, '')))
            LIMIT 1
          ),
          0
        )
        WHERE rowid = NEW.rowid;
      END;

      CREATE TRIGGER IF NOT EXISTS trg_duels_inherit_test_after_parent_update
      AFTER UPDATE OF tournament_id, match_id ON duels
      BEGIN
        UPDATE duels
        SET is_test = COALESCE(
          (
            SELECT COALESCE(m.is_test, 0)
            FROM matches m
            WHERE trim(COALESCE(m.id, '')) = trim(COALESCE(NEW.match_id, ''))
            LIMIT 1
          ),
          (
            SELECT COALESCE(t.is_test, 0)
            FROM tournaments t
            WHERE upper(trim(COALESCE(t.id, ''))) = upper(trim(COALESCE(NEW.tournament_id, '')))
            LIMIT 1
          ),
          0
        )
        WHERE rowid = NEW.rowid;
      END;

      CREATE TRIGGER IF NOT EXISTS trg_duels_inherit_tournament_ranking_after_insert
      AFTER INSERT ON duels
      BEGIN
        UPDATE duels
        SET ranking = COALESCE(
          (
            SELECT COALESCE(t.ranking, 1)
            FROM matches m
            JOIN tournaments t
              ON upper(trim(COALESCE(t.id, ''))) = upper(trim(COALESCE(m.tournament_id, '')))
            WHERE trim(COALESCE(m.id, '')) = trim(COALESCE(NEW.match_id, ''))
            LIMIT 1
          ),
          (
            SELECT COALESCE(t.ranking, 1)
            FROM tournaments t
            WHERE upper(trim(COALESCE(t.id, ''))) = upper(trim(COALESCE(NEW.tournament_id, '')))
            LIMIT 1
          ),
          1
        )
        WHERE rowid = NEW.rowid;
      END;

      CREATE TRIGGER IF NOT EXISTS trg_duels_inherit_tournament_ranking_after_parent_update
      AFTER UPDATE OF tournament_id, match_id ON duels
      BEGIN
        UPDATE duels
        SET ranking = COALESCE(
          (
            SELECT COALESCE(t.ranking, 1)
            FROM matches m
            JOIN tournaments t
              ON upper(trim(COALESCE(t.id, ''))) = upper(trim(COALESCE(m.tournament_id, '')))
            WHERE trim(COALESCE(m.id, '')) = trim(COALESCE(NEW.match_id, ''))
            LIMIT 1
          ),
          (
            SELECT COALESCE(t.ranking, 1)
            FROM tournaments t
            WHERE upper(trim(COALESCE(t.id, ''))) = upper(trim(COALESCE(NEW.tournament_id, '')))
            LIMIT 1
          ),
          1
        )
        WHERE rowid = NEW.rowid;
      END;

      CREATE TRIGGER IF NOT EXISTS trg_duels_sync_after_match_test_update
      AFTER UPDATE OF is_test ON matches
      BEGIN
        UPDATE duels
        SET is_test = NEW.is_test
        WHERE trim(COALESCE(match_id, '')) = trim(COALESCE(NEW.id, ''));
      END;

      CREATE TRIGGER IF NOT EXISTS trg_tournament_test_update_children
      AFTER UPDATE OF is_test ON tournaments
      BEGIN
        UPDATE matches
        SET is_test = NEW.is_test
        WHERE upper(trim(COALESCE(tournament_id, ''))) = upper(trim(COALESCE(NEW.id, '')));

        UPDATE duels
        SET is_test = NEW.is_test
        WHERE upper(trim(COALESCE(tournament_id, ''))) = upper(trim(COALESCE(NEW.id, '')))
          OR EXISTS (
            SELECT 1
            FROM matches m
            WHERE trim(COALESCE(m.id, '')) = trim(COALESCE(duels.match_id, ''))
              AND upper(trim(COALESCE(m.tournament_id, ''))) = upper(trim(COALESCE(NEW.id, '')))
          );
      END;
    `,
    (error) => {
      if (error) {
        console.error("Failed to ensure tournament flag propagation", error);
      }
    }
  );
}

function ensureTournamentsSchema() {
  db.run(`
    CREATE TABLE IF NOT EXISTS tournaments (
      id TEXT PRIMARY KEY,
      name TEXT NOT NULL,
      short_title TEXT,
      logo TEXT,
      link TEXT,
      ranking BOOLEAN NOT NULL DEFAULT 1 CHECK (ranking IN (0, 1)),
      registration_ends_at TEXT,
      is_test BOOLEAN NOT NULL DEFAULT 0 CHECK (is_test IN (0, 1)),
      about TEXT,
      rules TEXT,
      rank_colors TEXT,
      type TEXT CHECK (type IN ('Teams', 'Individuals')),
      category TEXT,
      player_hub_visibility TEXT NOT NULL DEFAULT 'Visible',
      lineup_type TEXT NOT NULL DEFAULT 'Open' CHECK (lineup_type IN ('Open', 'Blind')),
      lineup_size_type INTEGER NOT NULL DEFAULT 2,
      lineup_size INTEGER,
      team_size INTEGER NOT NULL DEFAULT 10 CHECK (team_size > 0),
      tournament_format TEXT NOT NULL DEFAULT 'Free Play',
      stage1_groups BOOLEAN NOT NULL DEFAULT 0 CHECK (stage1_groups IN (0, 1)),
      stage1_format TEXT NOT NULL DEFAULT '',
      stage2_format TEXT NOT NULL DEFAULT '',
      standings_scoring TEXT NOT NULL DEFAULT 'standard' CHECK (standings_scoring IN ('standard', 'bounty_tpr')),
      tpr_target_games INTEGER NOT NULL DEFAULT 10 CHECK (tpr_target_games > 0),
      tpr_smoothing REAL NOT NULL DEFAULT 0.5 CHECK (tpr_smoothing >= 0),
      tpr_benchmark_percentile REAL NOT NULL DEFAULT 0.75 CHECK (tpr_benchmark_percentile >= 0 AND tpr_benchmark_percentile <= 1),
      current_tpr_benchmark REAL,
      tpr_calculated_at TEXT,
      ccl_main_registration_ends_at TEXT,
      ccl_q12_registration_ends_at TEXT,
      ccl_q3_registration_ends_at TEXT,
      format_key TEXT,
      priority INTEGER CHECK (priority IS NULL OR priority IN (1, 2, 3)),
      created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
      updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
    )
  `, (createErr) => {
    if (createErr) {
      console.error("Failed to ensure tournaments schema", createErr);
      return;
    }
    db.all("PRAGMA table_info(tournaments)", (pragmaErr, columns) => {
      if (pragmaErr) {
        console.error("Failed to inspect tournaments schema", pragmaErr);
        return;
      }
      if (!Array.isArray(columns) || columns.length === 0) return;
      addColumnIfMissing(columns, "tournaments", "name", "TEXT");
      addColumnIfMissing(columns, "tournaments", "short_title", "TEXT");
      addColumnIfMissing(columns, "tournaments", "logo", "TEXT");
      addColumnIfMissing(columns, "tournaments", "link", "TEXT");
      addColumnIfMissing(columns, "tournaments", "ranking", "BOOLEAN NOT NULL DEFAULT 1 CHECK (ranking IN (0, 1))");
      addColumnIfMissing(columns, "tournaments", "registration_ends_at", "TEXT");
      addColumnIfMissing(columns, "tournaments", "is_test", "BOOLEAN NOT NULL DEFAULT 0 CHECK (is_test IN (0, 1))");
      addColumnIfMissing(columns, "tournaments", "about", "TEXT");
      addColumnIfMissing(columns, "tournaments", "rules", "TEXT");
      addColumnIfMissing(columns, "tournaments", "rank_colors", "TEXT");
      addColumnIfMissing(columns, "tournaments", "type", "TEXT CHECK (type IN ('Teams', 'Individuals'))");
      addColumnIfMissing(columns, "tournaments", "category", "TEXT");
      addColumnIfMissing(columns, "tournaments", "player_hub_visibility", "TEXT NOT NULL DEFAULT 'Visible'");
      addColumnIfMissing(columns, "tournaments", "lineup_type", "TEXT NOT NULL DEFAULT 'Open' CHECK (lineup_type IN ('Open', 'Blind'))");
      addColumnIfMissing(columns, "tournaments", "lineup_size_type", "INTEGER NOT NULL DEFAULT 2");
      addColumnIfMissing(columns, "tournaments", "lineup_size", "INTEGER");
      addColumnIfMissing(columns, "tournaments", "team_size", "INTEGER NOT NULL DEFAULT 10 CHECK (team_size > 0)");
      addColumnIfMissing(columns, "tournaments", "tournament_format", "TEXT NOT NULL DEFAULT 'Free Play'");
      addColumnIfMissing(columns, "tournaments", "stage1_groups", "BOOLEAN NOT NULL DEFAULT 0");
      addColumnIfMissing(columns, "tournaments", "stage1_format", "TEXT NOT NULL DEFAULT ''");
      addColumnIfMissing(columns, "tournaments", "stage2_format", "TEXT NOT NULL DEFAULT ''");
      addColumnIfMissing(columns, "tournaments", "standings_scoring", "TEXT NOT NULL DEFAULT 'standard'");
      addColumnIfMissing(columns, "tournaments", "tpr_target_games", "INTEGER NOT NULL DEFAULT 10");
      addColumnIfMissing(columns, "tournaments", "tpr_smoothing", "REAL NOT NULL DEFAULT 0.5");
      addColumnIfMissing(columns, "tournaments", "tpr_benchmark_percentile", "REAL NOT NULL DEFAULT 0.75");
      addColumnIfMissing(columns, "tournaments", "current_tpr_benchmark", "REAL");
      addColumnIfMissing(columns, "tournaments", "tpr_calculated_at", "TEXT");
      addColumnIfMissing(columns, "tournaments", "ccl_main_registration_ends_at", "TEXT");
      addColumnIfMissing(columns, "tournaments", "ccl_q12_registration_ends_at", "TEXT");
      addColumnIfMissing(columns, "tournaments", "ccl_q3_registration_ends_at", "TEXT");
      // CCL season format (ccl-formats.js); NULL for every other category.
      addColumnIfMissing(columns, "tournaments", "format_key", "TEXT");
      addColumnIfMissing(columns, "tournaments", "priority", "INTEGER CHECK (priority IS NULL OR priority IN (1, 2, 3))");
      addColumnIfMissing(columns, "tournaments", "created_at", "TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP");
      addColumnIfMissing(columns, "tournaments", "updated_at", "TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP");
      // Classification is managed only by explicit migrations and type/category API writes.
      db.run(
        `
          UPDATE tournaments
          SET
            ranking = CASE
              WHEN lower(trim(COALESCE(ranking, ''))) IN ('1', 'true', 'yes', 'on') THEN 1
              ELSE 0
            END,
            is_test = CASE
              WHEN lower(trim(COALESCE(is_test, ''))) IN ('1', 'true', 'yes', 'on') THEN 1
              ELSE 0
            END,
            player_hub_visibility = CASE
              WHEN lower(trim(COALESCE(player_hub_visibility, ''))) = 'hidden' THEN 'Hidden'
              ELSE 'Visible'
            END,
            team_size = CASE
              WHEN CAST(COALESCE(team_size, 0) AS INTEGER) > 0 THEN CAST(team_size AS INTEGER)
              ELSE 10
            END,
            tournament_format = CASE lower(trim(COALESCE(tournament_format, '')))
              WHEN 'free play' THEN 'Free Play'
              WHEN '2 stages' THEN '2 Stages'
              WHEN '3 stages' THEN '3 Stages'
              WHEN 'leagues' THEN 'Leagues'
              ELSE '1 Stage'
            END,
            stage1_groups = CASE
              WHEN lower(trim(COALESCE(tournament_format, ''))) = 'free play' THEN 0
              WHEN lower(trim(COALESCE(stage1_groups, ''))) IN ('1', 'true', 'yes', 'on', 'groups') THEN 1
              ELSE 0
            END,
            stage1_format = CASE
              WHEN lower(trim(COALESCE(tournament_format, ''))) = 'free play' THEN ''
              ELSE CASE lower(trim(COALESCE(stage1_format, '')))
                WHEN 'swiss' THEN 'Swiss'
                WHEN 'single elimination' THEN 'Single Elimination'
                WHEN 'double elimination' THEN 'Double Elimination'
                ELSE 'Round-robin'
              END
            END,
            stage2_format = CASE
              WHEN lower(trim(COALESCE(tournament_format, ''))) NOT IN ('2 stages', '3 stages', 'leagues') THEN ''
              ELSE CASE lower(trim(COALESCE(stage2_format, '')))
                WHEN 'swiss' THEN 'Swiss'
                WHEN 'single elimination' THEN 'Single Elimination'
                WHEN 'double elimination' THEN 'Double Elimination'
                ELSE 'Round-robin'
              END
            END,
            standings_scoring = CASE
              WHEN lower(trim(COALESCE(standings_scoring, ''))) = 'bounty_tpr' THEN 'bounty_tpr'
              ELSE 'standard'
            END,
            tpr_target_games = CASE
              WHEN CAST(tpr_target_games AS INTEGER) > 0 THEN CAST(tpr_target_games AS INTEGER)
              ELSE 10
            END,
            tpr_smoothing = CASE
              WHEN CAST(tpr_smoothing AS REAL) >= 0 THEN CAST(tpr_smoothing AS REAL)
              ELSE 0.5
            END,
            tpr_benchmark_percentile = CASE
              WHEN CAST(tpr_benchmark_percentile AS REAL) BETWEEN 0 AND 1
              THEN CAST(tpr_benchmark_percentile AS REAL)
              ELSE 0.75
            END
        `,
        (backfillErr) => {
          if (backfillErr) {
            console.error("Failed to backfill tournaments type settings and visibility", backfillErr);
          }
          ensureTournamentFlagPropagationSchema();
        }
      );
    });
  });
}

function ensureTournamentTeamIndexes() {
  db.run(
    "CREATE UNIQUE INDEX IF NOT EXISTS idx_tournament_teams_tournament_team ON tournament_teams(tournament_id COLLATE NOCASE, team_id COLLATE NOCASE)",
    (indexErr) => {
      if (indexErr) {
        console.error("Failed to ensure tournament_teams tournament/team index", indexErr);
      }
    }
  );
  db.run(
    "CREATE INDEX IF NOT EXISTS idx_tournament_teams_captain_id ON tournament_teams(captain_id)",
    (indexErr) => {
      if (indexErr) {
        console.error("Failed to ensure tournament_teams captain index", indexErr);
      }
    }
  );
}

function migrateTournamentTeamsCaptainIdToNullable() {
  db.get("PRAGMA foreign_keys", (pragmaErr, pragmaRow) => {
    if (pragmaErr) {
      console.error("Failed to inspect SQLite foreign key mode before tournament_teams migration", pragmaErr);
      return;
    }
    const foreignKeysWereEnabled = Number(pragmaRow?.foreign_keys) === 1;
    const runMigration = () => {
      db.exec(
        `
          BEGIN IMMEDIATE TRANSACTION;
          DROP TABLE IF EXISTS tournament_teams_nullable_migration;
          CREATE TABLE tournament_teams_nullable_migration (
            id TEXT PRIMARY KEY COLLATE NOCASE,
            tournament_id TEXT NOT NULL COLLATE NOCASE,
            team_id TEXT NOT NULL COLLATE NOCASE,
            captain_id TEXT,
            created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
            updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
            UNIQUE (tournament_id, team_id),
            FOREIGN KEY (tournament_id) REFERENCES tournaments(id) ON DELETE CASCADE,
            FOREIGN KEY (team_id) REFERENCES teams(id),
            FOREIGN KEY (captain_id) REFERENCES profiles(id)
          );
          INSERT INTO tournament_teams_nullable_migration (
            id,
            tournament_id,
            team_id,
            captain_id,
            created_at,
            updated_at
          )
          SELECT
            id,
            tournament_id,
            team_id,
            captain_id,
            created_at,
            updated_at
          FROM tournament_teams;
          DROP TABLE tournament_teams;
          ALTER TABLE tournament_teams_nullable_migration RENAME TO tournament_teams;
          COMMIT;
        `,
        (migrationErr) => {
          if (migrationErr) {
            db.run("ROLLBACK", () => {
              const reportFailure = () => {
                console.error("Failed to make tournament_teams.captain_id nullable", migrationErr);
              };
              if (foreignKeysWereEnabled) {
                db.run("PRAGMA foreign_keys = ON", reportFailure);
              } else {
                reportFailure();
              }
            });
            return;
          }
          const finish = () => {
            ensureTournamentTeamIndexes();
          };
          if (foreignKeysWereEnabled) {
            db.run("PRAGMA foreign_keys = ON", finish);
          } else {
            finish();
          }
        }
      );
    };
    if (foreignKeysWereEnabled) {
      db.run("PRAGMA foreign_keys = OFF", runMigration);
    } else {
      runMigration();
    }
  });
}

function ensureTournamentTeamsSchema() {
  db.run(`
    CREATE TABLE IF NOT EXISTS tournament_teams (
      id TEXT PRIMARY KEY COLLATE NOCASE,
      tournament_id TEXT NOT NULL COLLATE NOCASE,
      team_id TEXT NOT NULL COLLATE NOCASE,
      captain_id TEXT,
      created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
      updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
      UNIQUE (tournament_id, team_id),
      FOREIGN KEY (tournament_id) REFERENCES tournaments(id) ON DELETE CASCADE,
      FOREIGN KEY (team_id) REFERENCES teams(id),
      FOREIGN KEY (captain_id) REFERENCES profiles(id)
    )
  `, (createErr) => {
    if (createErr) {
      console.error("Failed to ensure tournament_teams schema", createErr);
      return;
    }
    db.all("PRAGMA table_info(tournament_teams)", (pragmaErr, columns) => {
      if (pragmaErr) {
        console.error("Failed to inspect tournament_teams schema", pragmaErr);
        return;
      }
      if (!Array.isArray(columns) || columns.length === 0) return;
      addColumnIfMissing(columns, "tournament_teams", "tournament_id", "TEXT");
      addColumnIfMissing(columns, "tournament_teams", "team_id", "TEXT");
      addColumnIfMissing(columns, "tournament_teams", "captain_id", "TEXT");
      addColumnIfMissing(columns, "tournament_teams", "created_at", "TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP");
      addColumnIfMissing(columns, "tournament_teams", "updated_at", "TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP");
      const captainIdColumn = columns.find((column) => column.name === "captain_id");
      if (Number(captainIdColumn?.notnull) === 1) {
        migrateTournamentTeamsCaptainIdToNullable();
        return;
      }
      ensureTournamentTeamIndexes();
    });
  });
}

function ensureTournamentPlayersSchema() {
  // The CCL module owns tournament_players: it creates the table or upgrades it for CCL slots.
  ensureCclSchema(db).catch((error) => {
    console.error("Failed to ensure tournament_players / CCL schema", error);
  });
  ensureTournamentStructureSchema(db).catch((error) => {
    console.error("Failed to ensure tournament_stages / tournament_groups schema", error);
  });
  ensureTournamentRegistrationsSchema(db).catch((error) => {
    console.error("Failed to ensure tournament_registrations schema", error);
  });
  ensureCclFansChoiceSchema(db).catch((error) => {
    console.error("Failed to ensure ccl_fans_choice_votes schema", error);
  });
  ensureFantasySchema(db).then(() => ensureFantasySeasonSchema(db)).catch((error) => {
    console.error("Failed to ensure fantasy schema", error);
  });
  ensureGoldenMeepleSchema(db).catch((error) => {
    console.error("Failed to ensure golden_meeple schema", error);
  });
}

function ensureStandingsSchema() {
  db.run(`
    CREATE TABLE IF NOT EXISTS standings (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      tournament_id TEXT NOT NULL COLLATE NOCASE,
      stage TEXT NOT NULL DEFAULT 'Stage 1' CHECK (stage IN ('Stage 1', 'Stage 2')),
      "group" TEXT,
      team_id TEXT COLLATE NOCASE,
      player_id TEXT,
      mp INTEGER NOT NULL DEFAULT 0,
      mw INTEGER NOT NULL DEFAULT 0,
      ml INTEGER NOT NULL DEFAULT 0,
      dw INTEGER NOT NULL DEFAULT 0,
      dl INTEGER NOT NULL DEFAULT 0,
      gw INTEGER NOT NULL DEFAULT 0,
      gl INTEGER NOT NULL DEFAULT 0,
      mdif INTEGER NOT NULL DEFAULT 0,
      ddif INTEGER NOT NULL DEFAULT 0,
      gdif INTEGER NOT NULL DEFAULT 0,
      starting_elo REAL,
      elo_used REAL,
      smoothed_win_rate REAL,
      tpr REAL,
      tpr_confidence REAL,
      adjusted_tpr REAL,
      bounty REAL,
      opponents_bounty_points REAL,
      points REAL,
      performance_calculated_at TEXT,
      standing_icon TEXT,
      position INTEGER,
      position_override INTEGER,
      created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
      updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
      FOREIGN KEY (tournament_id) REFERENCES tournaments(id) ON DELETE CASCADE,
      FOREIGN KEY (team_id) REFERENCES teams(id),
      FOREIGN KEY (player_id) REFERENCES profiles(id),
      FOREIGN KEY (tournament_id, team_id)
        REFERENCES tournament_teams(tournament_id, team_id)
        ON DELETE CASCADE
    )
  `, (createErr) => {
    if (createErr) {
      console.error("Failed to ensure standings schema", createErr);
      return;
    }
    db.all("PRAGMA table_info(standings)", (pragmaErr, columns) => {
      if (pragmaErr) {
        console.error("Failed to inspect standings schema", pragmaErr);
        return;
      }
      if (!Array.isArray(columns) || columns.length === 0) return;
      addColumnIfMissing(columns, "standings", "tournament_id", "TEXT");
      addColumnIfMissing(columns, "standings", "stage", "TEXT NOT NULL DEFAULT 'Stage 1'");
      addColumnIfMissing(columns, "standings", "group", "TEXT");
      addColumnIfMissing(columns, "standings", "team_id", "TEXT");
      addColumnIfMissing(columns, "standings", "player_id", "TEXT");
      addColumnIfMissing(columns, "standings", "mp", "INTEGER NOT NULL DEFAULT 0");
      addColumnIfMissing(columns, "standings", "mw", "INTEGER NOT NULL DEFAULT 0");
      addColumnIfMissing(columns, "standings", "ml", "INTEGER NOT NULL DEFAULT 0");
      addColumnIfMissing(columns, "standings", "dw", "INTEGER NOT NULL DEFAULT 0");
      addColumnIfMissing(columns, "standings", "dl", "INTEGER NOT NULL DEFAULT 0");
      addColumnIfMissing(columns, "standings", "gw", "INTEGER NOT NULL DEFAULT 0");
      addColumnIfMissing(columns, "standings", "gl", "INTEGER NOT NULL DEFAULT 0");
      addColumnIfMissing(columns, "standings", "mdif", "INTEGER NOT NULL DEFAULT 0");
      addColumnIfMissing(columns, "standings", "ddif", "INTEGER NOT NULL DEFAULT 0");
      addColumnIfMissing(columns, "standings", "gdif", "INTEGER NOT NULL DEFAULT 0");
      addColumnIfMissing(columns, "standings", "starting_elo", "REAL");
      addColumnIfMissing(columns, "standings", "elo_used", "REAL");
      addColumnIfMissing(columns, "standings", "smoothed_win_rate", "REAL");
      addColumnIfMissing(columns, "standings", "tpr", "REAL");
      addColumnIfMissing(columns, "standings", "tpr_confidence", "REAL");
      addColumnIfMissing(columns, "standings", "adjusted_tpr", "REAL");
      addColumnIfMissing(columns, "standings", "bounty", "REAL");
      addColumnIfMissing(columns, "standings", "opponents_bounty_points", "REAL");
      addColumnIfMissing(columns, "standings", "points", "REAL");
      addColumnIfMissing(columns, "standings", "performance_calculated_at", "TEXT");
      addColumnIfMissing(columns, "standings", "standing_icon", "TEXT");
      addColumnIfMissing(columns, "standings", "position", "INTEGER");
      addColumnIfMissing(columns, "standings", "position_override", "INTEGER");
      addColumnIfMissing(columns, "standings", "created_at", "TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP");
      addColumnIfMissing(columns, "standings", "updated_at", "TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP");
      db.run(
        `CREATE UNIQUE INDEX IF NOT EXISTS idx_standings_tournament_stage_team
         ON standings(tournament_id COLLATE NOCASE, stage COLLATE NOCASE, team_id COLLATE NOCASE)
         WHERE team_id IS NOT NULL AND trim(team_id) <> '' AND player_id IS NULL`,
        (indexErr) => {
          if (indexErr) console.error("Failed to ensure standings team index", indexErr);
        }
      );
      db.run(
        `CREATE UNIQUE INDEX IF NOT EXISTS idx_standings_tournament_stage_player
         ON standings(tournament_id COLLATE NOCASE, stage COLLATE NOCASE, player_id)
         WHERE player_id IS NOT NULL AND trim(player_id) <> '' AND team_id IS NULL`,
        (indexErr) => {
          if (indexErr) console.error("Failed to ensure standings player index", indexErr);
        }
      );
    });
  });
}

function ensureFriendlyFindSchema() {
  db.run(`
    CREATE TABLE IF NOT EXISTS friendly_find (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      team TEXT,
      dates TEXT,
      time_1 TEXT,
      time_2 TEXT,
      number_of_players INTEGER
    )
  `, (createErr) => {
    if (createErr) {
      console.error("Failed to ensure friendly_find schema", createErr);
      return;
    }
    db.all("PRAGMA table_info(friendly_find)", (pragmaErr, columns) => {
      if (pragmaErr) {
        console.error("Failed to inspect friendly_find schema", pragmaErr);
        return;
      }
      if (!Array.isArray(columns) || columns.length === 0) return;
      addColumnIfMissing(columns, "friendly_find", "team", "TEXT");
      addColumnIfMissing(columns, "friendly_find", "dates", "TEXT");
      addColumnIfMissing(columns, "friendly_find", "time_1", "TEXT");
      addColumnIfMissing(columns, "friendly_find", "time_2", "TEXT");
      addColumnIfMissing(columns, "friendly_find", "number_of_players", "INTEGER");
    });
  });
}

function ensureStreamersSchema() {
  db.run(`
    CREATE TABLE IF NOT EXISTS streamers (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      name TEXT NOT NULL,
      short_name TEXT,
      avatar TEXT,
      scoreboard_style TEXT NOT NULL DEFAULT 'Default',
      profile_id TEXT NOT NULL,
      created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
      updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
      deleted_by TEXT,
      deleted_at TEXT
    )
  `, (createErr) => {
    if (createErr) {
      console.error("Failed to ensure streamers schema", createErr);
      return;
    }
    db.all("PRAGMA table_info(streamers)", (pragmaErr, columns) => {
      if (pragmaErr) {
        console.error("Failed to inspect streamers schema", pragmaErr);
        return;
      }
      if (!Array.isArray(columns) || columns.length === 0) return;
      const columnNames = new Set(columns.map((column) => column.name));
      const addStreamerColumnIfMissing = (columnName, sqlDefinition) => {
        if (columnNames.has(columnName)) return;
        db.run(
          `ALTER TABLE streamers ADD COLUMN ${quoteSqlIdentifier(columnName)} ${sqlDefinition}`,
          (alterErr) => {
            if (alterErr) {
              console.error(`Failed to add ${columnName} column to streamers`, alterErr);
            }
          }
        );
      };

      db.serialize(() => {
        addStreamerColumnIfMissing("name", "TEXT");
        addStreamerColumnIfMissing("short_name", "TEXT");
        addStreamerColumnIfMissing("avatar", "TEXT");
        addStreamerColumnIfMissing("scoreboard_style", "TEXT NOT NULL DEFAULT 'Default'");
        addStreamerColumnIfMissing("profile_id", "TEXT");
        addStreamerColumnIfMissing("created_at", "TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP");
        addStreamerColumnIfMissing("updated_at", "TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP");
        addStreamerColumnIfMissing("deleted_by", "TEXT");
        addStreamerColumnIfMissing("deleted_at", "TEXT");
        db.run(
          `
            UPDATE streamers
            SET short_name = name
            WHERE trim(COALESCE(short_name, '')) = ''
              AND trim(COALESCE(name, '')) <> ''
          `,
          (backfillErr) => {
            if (backfillErr) {
              console.error("Failed to backfill streamers.short_name", backfillErr);
            }
          }
        );
        db.run("DROP INDEX IF EXISTS idx_streamers_profile_id", (dropErr) => {
          if (dropErr) {
            console.error("Failed to drop old streamers.profile_id index", dropErr);
          }
        });
        db.run(
          `
            CREATE UNIQUE INDEX IF NOT EXISTS idx_streamers_profile_id_active
            ON streamers(profile_id)
            WHERE deleted_at IS NULL
          `,
          (indexErr) => {
            if (indexErr) {
              console.error("Failed to ensure active unique index for streamers.profile_id", indexErr);
            }
          }
        );
      });
    });
  });
}

function ensureLocalWebsitesSchema() {
  db.run(`
    CREATE TABLE IF NOT EXISTS local_websites (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      name TEXT NOT NULL,
      url TEXT,
      country_id TEXT NOT NULL,
      created_by TEXT,
      updated_by TEXT,
      created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
      updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
    )
  `, (createErr) => {
    if (createErr) {
      console.error("Failed to ensure local_websites schema", createErr);
      return;
    }

    db.all("PRAGMA table_info(local_websites)", (pragmaErr, columns) => {
      if (pragmaErr) {
        console.error("Failed to inspect local_websites schema", pragmaErr);
        return;
      }
      if (!Array.isArray(columns) || columns.length === 0) return;

      db.serialize(() => {
        addColumnIfMissing(columns, "local_websites", "name", "TEXT");
        addColumnIfMissing(columns, "local_websites", "url", "TEXT");
        addColumnIfMissing(columns, "local_websites", "country_id", "TEXT");
        addColumnIfMissing(columns, "local_websites", "created_by", "TEXT");
        addColumnIfMissing(columns, "local_websites", "updated_by", "TEXT");
        addColumnIfMissing(columns, "local_websites", "created_at", "TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP");
        addColumnIfMissing(columns, "local_websites", "updated_at", "TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP");

        db.run(
          `
            UPDATE local_websites
            SET
              name = COALESCE(NULLIF(trim(name), ''), NULLIF(trim(url), '')),
              url = COALESCE(NULLIF(trim(url), ''), NULLIF(trim(name), '')),
              country_id = upper(NULLIF(trim(country_id), ''))
          `,
          (normalizeErr) => {
            if (normalizeErr) {
              console.error("Failed to normalize local_websites data", normalizeErr);
            }
          }
        );

        db.run("DROP INDEX IF EXISTS idx_local_websites_url_unique", (dropErr) => {
          if (dropErr) {
            console.error("Failed to drop old unique index for local_websites.url", dropErr);
          }
        });
        db.run(
          "CREATE UNIQUE INDEX IF NOT EXISTS idx_local_websites_name_unique ON local_websites(lower(trim(name)))",
          (indexErr) => {
            if (indexErr) {
              console.error("Failed to ensure unique index for local_websites.name", indexErr);
            }
          }
        );
        db.run(
          "CREATE INDEX IF NOT EXISTS idx_local_websites_country_id ON local_websites(country_id COLLATE NOCASE)",
          (indexErr) => {
            if (indexErr) {
              console.error("Failed to ensure index for local_websites.country_id", indexErr);
            }
          }
        );
      });
    });
  });
}

function ensureNewsEditorsSchema() {
  db.run(`
    CREATE TABLE IF NOT EXISTS news_editors (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      profile_id TEXT NOT NULL,
      access_type TEXT NOT NULL,
      tournament_id TEXT,
      country_id TEXT,
      local_website_id INTEGER,
      streamer_id INTEGER,
      is_captain INTEGER NOT NULL DEFAULT 0,
      is_streamer INTEGER NOT NULL DEFAULT 0,
      created_by TEXT,
      updated_by TEXT,
      created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
      updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
    )
  `, (createErr) => {
    if (createErr) {
      console.error("Failed to ensure news_editors schema", createErr);
      return;
    }

    db.all("PRAGMA table_info(news_editors)", (pragmaErr, columns) => {
      if (pragmaErr) {
        console.error("Failed to inspect news_editors schema", pragmaErr);
        return;
      }
      if (!Array.isArray(columns) || columns.length === 0) return;

      db.serialize(() => {
        addColumnIfMissing(columns, "news_editors", "tournament_id", "TEXT");
        addColumnIfMissing(columns, "news_editors", "country_id", "TEXT");
        addColumnIfMissing(columns, "news_editors", "local_website_id", "INTEGER");
        addColumnIfMissing(columns, "news_editors", "streamer_id", "INTEGER");
        addColumnIfMissing(columns, "news_editors", "is_captain", "INTEGER NOT NULL DEFAULT 0");
        addColumnIfMissing(columns, "news_editors", "is_streamer", "INTEGER NOT NULL DEFAULT 0");
        addColumnIfMissing(columns, "news_editors", "created_by", "TEXT");
        addColumnIfMissing(columns, "news_editors", "updated_by", "TEXT");
        addColumnIfMissing(columns, "news_editors", "created_at", "TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP");
        addColumnIfMissing(columns, "news_editors", "updated_at", "TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP");

        db.run("DROP INDEX IF EXISTS idx_news_editors_unique", (dropErr) => {
          if (dropErr) {
            console.error("Failed to drop old unique index for news_editors", dropErr);
          }
        });

        db.run(
          `
            CREATE UNIQUE INDEX IF NOT EXISTS idx_news_editors_unique
            ON news_editors (
              profile_id,
              access_type,
              COALESCE(tournament_id, ''),
              COALESCE(country_id, ''),
              COALESCE(local_website_id, 0),
              COALESCE(streamer_id, 0),
              COALESCE(is_captain, 0),
              COALESCE(is_streamer, 0)
            )
          `,
          (indexErr) => {
            if (indexErr) {
              console.error("Failed to ensure unique index for news_editors", indexErr);
            }
          }
        );

        db.run(
          "CREATE INDEX IF NOT EXISTS idx_news_editors_streamer_id ON news_editors(streamer_id)",
          (indexErr) => {
            if (indexErr) {
              console.error("Failed to ensure streamer index for news_editors", indexErr);
            }
          }
        );

        db.run(
          "CREATE INDEX IF NOT EXISTS idx_news_editors_local_website_id ON news_editors(local_website_id)",
          (indexErr) => {
            if (indexErr) {
              console.error("Failed to ensure local website index for news_editors", indexErr);
            }
          }
        );

        Promise.resolve()
          .then(() => syncCaptainNewsEditorsFromProfiles())
          .then(() => syncStreamerNewsEditorsFromStreamers())
          .catch((syncErr) => {
            console.error("Failed to sync automatic news editors", syncErr);
          });
      });
    });
  });
}

function ensureNewsSchema() {
  db.run(`
    CREATE TABLE IF NOT EXISTS news (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      is_proposal INTEGER NOT NULL DEFAULT 0,
      status TEXT NOT NULL DEFAULT 'Draft',
      significance TEXT NOT NULL DEFAULT 'Regular',
      media_type TEXT NOT NULL DEFAULT 'icon',
      category TEXT,
      association_id TEXT,
      tournament_id TEXT,
      match_id TEXT,
      local_website_id INTEGER,
      streamer_id INTEGER,
      youtube_video_id TEXT,
      associations TEXT NOT NULL DEFAULT '[]',
      time_utc TEXT,
      image TEXT,
      title TEXT NOT NULL,
      short_title TEXT,
      short_description TEXT,
      description TEXT,
      created_by TEXT,
      updated_by TEXT,
      deleted_by TEXT,
      created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
      updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
      deleted_at TEXT
    )
  `, (createErr) => {
    if (createErr) {
      console.error("Failed to ensure news schema", createErr);
      return;
    }

    db.all("PRAGMA table_info(news)", (pragmaErr, columns) => {
      if (pragmaErr) {
        console.error("Failed to inspect news schema", pragmaErr);
        return;
      }
      if (!Array.isArray(columns) || columns.length === 0) return;
      addColumnIfMissing(columns, "news", "is_proposal", "INTEGER NOT NULL DEFAULT 0");
      addColumnIfMissing(columns, "news", "status", "TEXT");
      addColumnIfMissing(columns, "news", "significance", "TEXT NOT NULL DEFAULT 'Regular'");
      addColumnIfMissing(columns, "news", "media_type", "TEXT NOT NULL DEFAULT 'icon'");
      addColumnIfMissing(columns, "news", "category", "TEXT");
      addColumnIfMissing(columns, "news", "association_id", "TEXT");
      addColumnIfMissing(columns, "news", "tournament_id", "TEXT");
      addColumnIfMissing(columns, "news", "match_id", "TEXT");
      addColumnIfMissing(columns, "news", "local_website_id", "INTEGER");
      addColumnIfMissing(columns, "news", "streamer_id", "INTEGER");
      addColumnIfMissing(columns, "news", "youtube_video_id", "TEXT");
      addColumnIfMissing(columns, "news", "associations", "TEXT NOT NULL DEFAULT '[]'");
      addColumnIfMissing(columns, "news", "time_utc", "TEXT");
      const hasIconColumn = columns.some((col) => col.name === "icon");
      const hasImageColumn = columns.some((col) => col.name === "image");
      if (hasIconColumn && !hasImageColumn) {
        db.run("ALTER TABLE news RENAME COLUMN icon TO image", (renameErr) => {
          if (renameErr) {
            console.error("Failed to rename news.icon to news.image", renameErr);
          }
        });
      } else {
        addColumnIfMissing(columns, "news", "image", "TEXT");
        if (hasIconColumn && hasImageColumn) {
          db.run(
            "UPDATE news SET image = COALESCE(NULLIF(trim(image), ''), NULLIF(trim(icon), ''))",
            (copyErr) => {
              if (copyErr) {
                console.error("Failed to copy news.icon to news.image", copyErr);
              }
            }
          );
        }
      }
      addColumnIfMissing(columns, "news", "title", "TEXT");
      addColumnIfMissing(columns, "news", "short_title", "TEXT");
      addColumnIfMissing(columns, "news", "short_description", "TEXT");
      addColumnIfMissing(columns, "news", "description", "TEXT");
      addColumnIfMissing(columns, "news", "created_by", "TEXT");
      addColumnIfMissing(columns, "news", "updated_by", "TEXT");
      addColumnIfMissing(columns, "news", "deleted_by", "TEXT");
      addColumnIfMissing(columns, "news", "created_at", "TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP");
      addColumnIfMissing(columns, "news", "updated_at", "TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP");
      addColumnIfMissing(columns, "news", "deleted_at", "TEXT");

      db.run(
        `
          UPDATE news
          SET
            is_proposal = CASE WHEN COALESCE(is_proposal, 0) = 1 THEN 1 ELSE 0 END,
            significance = CASE
              WHEN lower(trim(COALESCE(significance, ''))) = 'important' THEN 'Important'
              WHEN lower(trim(COALESCE(significance, ''))) = 'major' THEN 'Major'
              ELSE 'Regular'
            END,
            media_type = CASE
              WHEN lower(trim(COALESCE(significance, ''))) = 'major' THEN 'image'
              WHEN lower(trim(COALESCE(significance, ''))) = 'regular' THEN 'icon'
              WHEN lower(trim(COALESCE(media_type, ''))) = 'image' THEN 'image'
              ELSE 'icon'
            END,
            category = NULLIF(trim(category), ''),
            association_id = NULLIF(trim(association_id), ''),
            tournament_id = NULLIF(trim(tournament_id), ''),
            match_id = CASE
              WHEN lower(trim(COALESCE(category, ''))) <> 'youtube'
                AND NULLIF(trim(tournament_id), '') IS NOT NULL THEN NULLIF(trim(match_id), '')
              ELSE NULL
            END,
            local_website_id = CASE
              WHEN lower(trim(COALESCE(category, ''))) = 'local website'
                AND local_website_id IS NOT NULL
                AND trim(CAST(local_website_id AS TEXT)) <> '' THEN local_website_id
              ELSE NULL
            END,
            streamer_id = CASE
              WHEN lower(trim(COALESCE(category, ''))) = 'youtube'
                AND streamer_id IS NOT NULL
                AND trim(CAST(streamer_id AS TEXT)) <> '' THEN streamer_id
              ELSE NULL
            END,
            associations = CASE
              WHEN trim(COALESCE(associations, '')) = '' THEN '[]'
              ELSE associations
            END,
            image = NULLIF(trim(image), ''),
            short_title = NULLIF(trim(short_title), ''),
            short_description = NULLIF(trim(short_description), ''),
            description = NULLIF(description, '')
        `,
        (normalizeErr) => {
          if (normalizeErr) {
            console.error("Failed to normalize news schema data", normalizeErr);
          }
        }
      );

      db.run(
        "CREATE INDEX IF NOT EXISTS idx_news_deleted_time_utc ON news(deleted_at, time_utc DESC, id DESC)",
        (indexErr) => {
          if (indexErr) {
            console.error("Failed to ensure index for news.time_utc", indexErr);
          }
        }
      );
      db.run(
        "CREATE INDEX IF NOT EXISTS idx_news_streamer_id ON news(streamer_id)",
        (indexErr) => {
          if (indexErr) {
            console.error("Failed to ensure index for news.streamer_id", indexErr);
          }
        }
      );
      db.run(
        "CREATE INDEX IF NOT EXISTS idx_news_local_website_id ON news(local_website_id)",
        (indexErr) => {
          if (indexErr) {
            console.error("Failed to ensure index for news.local_website_id", indexErr);
          }
        }
      );
    });
  });
}

function ensureIconsSchema() {
  db.run(`
    CREATE TABLE IF NOT EXISTS icons (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      name TEXT NOT NULL,
      icon_link TEXT NOT NULL,
      category TEXT,
      association_id TEXT,
      local_website_id INTEGER,
      streamer_id INTEGER,
      created_by TEXT,
      updated_by TEXT,
      created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
      updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
    )
  `, (createErr) => {
    if (createErr) {
      console.error("Failed to ensure icons schema", createErr);
      return;
    }

    db.all("PRAGMA table_info(icons)", (pragmaErr, columns) => {
      if (pragmaErr) {
        console.error("Failed to inspect icons schema", pragmaErr);
        return;
      }
      if (!Array.isArray(columns) || columns.length === 0) return;
      addColumnIfMissing(columns, "icons", "name", "TEXT");
      addColumnIfMissing(columns, "icons", "icon_link", "TEXT");
      addColumnIfMissing(columns, "icons", "category", "TEXT");
      addColumnIfMissing(columns, "icons", "association_id", "TEXT");
      addColumnIfMissing(columns, "icons", "local_website_id", "INTEGER");
      addColumnIfMissing(columns, "icons", "streamer_id", "INTEGER");
      addColumnIfMissing(columns, "icons", "created_by", "TEXT");
      addColumnIfMissing(columns, "icons", "updated_by", "TEXT");
      addColumnIfMissing(columns, "icons", "created_at", "TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP");
      addColumnIfMissing(columns, "icons", "updated_at", "TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP");

      db.run(
        `
          UPDATE icons
          SET
            category = NULLIF(trim(category), ''),
            association_id = CASE
              WHEN trim(COALESCE(category, '')) = 'Local' THEN NULLIF(trim(association_id), '')
              ELSE NULL
            END,
            local_website_id = CASE
              WHEN lower(trim(COALESCE(category, ''))) = 'local website'
                AND local_website_id IS NOT NULL
                AND trim(CAST(local_website_id AS TEXT)) <> '' THEN local_website_id
              ELSE NULL
            END,
            streamer_id = CASE
              WHEN trim(COALESCE(category, '')) <> 'YouTube'
                OR streamer_id IS NULL
                OR trim(CAST(streamer_id AS TEXT)) = '' THEN NULL
              ELSE streamer_id
            END
        `,
        (normalizeErr) => {
          if (normalizeErr) {
            console.error("Failed to normalize icons schema data", normalizeErr);
          }
        }
      );

      db.run(
        "CREATE INDEX IF NOT EXISTS idx_icons_category ON icons(category COLLATE NOCASE, name COLLATE NOCASE)",
        (indexErr) => {
          if (indexErr) {
            console.error("Failed to ensure index for icons.category", indexErr);
          }
        }
      );
      db.run(
        "CREATE INDEX IF NOT EXISTS idx_icons_association_id ON icons(association_id COLLATE NOCASE)",
        (indexErr) => {
          if (indexErr) {
            console.error("Failed to ensure index for icons.association_id", indexErr);
          }
        }
      );
      db.run(
        "CREATE INDEX IF NOT EXISTS idx_icons_local_website_id ON icons(local_website_id)",
        (indexErr) => {
          if (indexErr) {
            console.error("Failed to ensure index for icons.local_website_id", indexErr);
          }
        }
      );
      db.run(
        "CREATE INDEX IF NOT EXISTS idx_icons_streamer_id ON icons(streamer_id)",
        (indexErr) => {
          if (indexErr) {
            console.error("Failed to ensure index for icons.streamer_id", indexErr);
          }
        }
      );
    });
  });
}

function ensureStreamsSchema() {
  db.run(`
    CREATE TABLE IF NOT EXISTS streams (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      entity_type TEXT NOT NULL CHECK (entity_type IN ('match', 'duel')),
      entity_id TEXT NOT NULL,
      streamer_id INTEGER NOT NULL,
      link TEXT NOT NULL,
      deleted_at TEXT,
      created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
      updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
    )
  `, (createErr) => {
    if (createErr) {
      console.error("Failed to ensure streams schema", createErr);
      return;
    }
    db.all("PRAGMA table_info(streams)", (pragmaErr, columns) => {
      if (pragmaErr) {
        console.error("Failed to inspect streams schema", pragmaErr);
        return;
      }
      if (!Array.isArray(columns) || columns.length === 0) return;
      addColumnIfMissing(columns, "streams", "entity_type", "TEXT");
      addColumnIfMissing(columns, "streams", "entity_id", "TEXT");
      addColumnIfMissing(columns, "streams", "streamer_id", "INTEGER");
      addColumnIfMissing(columns, "streams", "link", "TEXT");
      addColumnIfMissing(columns, "streams", "deleted_at", "TEXT");
      addColumnIfMissing(columns, "streams", "created_at", "TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP");
      addColumnIfMissing(columns, "streams", "updated_at", "TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP");
    });

    db.run(
      "CREATE INDEX IF NOT EXISTS idx_streams_entity ON streams(entity_type, entity_id)",
      (indexErr) => {
        if (indexErr) {
          console.error("Failed to ensure idx_streams_entity", indexErr);
        }
      }
    );
    db.run(
      "CREATE INDEX IF NOT EXISTS idx_streams_streamer_id ON streams(streamer_id)",
      (indexErr) => {
        if (indexErr) {
          console.error("Failed to ensure idx_streams_streamer_id", indexErr);
        }
      }
    );
  });
}

const DEFAULT_MOBILE_MENU_ITEMS = [
  { key: "top-main", menu_area: "top", item_type: "link", label: "Main", url: "https://carcassonne.gg", open_in_new_tab: 0, sort_order: 10 },
  { key: "top-events", menu_area: "top", item_type: "group", label: "Events", sort_order: 20 },
  { parent_key: "top-events", menu_area: "top", item_type: "link", label: "Individual Tournaments", url: "https://carcassonne.gg/individual-events/", open_in_new_tab: 0, sort_order: 10 },
  { parent_key: "top-events", menu_area: "top", item_type: "link", label: "Team Tournaments", url: "https://carcassonne.gg/team-events/", open_in_new_tab: 0, sort_order: 20 },
  { key: "top-nationals", menu_area: "top", item_type: "link", label: "Nationals", url: "https://carcassonne.gg/nationals/", open_in_new_tab: 0, sort_order: 30 },
  { key: "top-players", menu_area: "top", item_type: "link", label: "Players", url: "https://carcassonne.gg/players/", open_in_new_tab: 0, sort_order: 40 },

  { key: "drawer-main", menu_area: "drawer", item_type: "link", label: "Main", url: "https://carcassonne.gg", open_in_new_tab: 0, sort_order: 10 },
  { key: "drawer-individual", menu_area: "drawer", item_type: "group", label: "Individual Events", sort_order: 20 },
  { parent_key: "drawer-individual", menu_area: "drawer", item_type: "link", label: "Nationals", url: "https://carcassonne.gg/nationals/", open_in_new_tab: 0, sort_order: 10 },
  { parent_key: "drawer-individual", menu_area: "drawer", item_type: "link", label: "CCL", url: "https://carcassonne.gg/CCL-2026/", open_in_new_tab: 0, sort_order: 20 },
  { parent_key: "drawer-individual", menu_area: "drawer", item_type: "link", label: "MSO", url: "https://carcassonne.gg/MSO-2026/", open_in_new_tab: 0, sort_order: 30 },
  { parent_key: "drawer-individual", menu_area: "drawer", item_type: "link", label: "King of Carcassonne", url: "https://carcassonne.gg/King-of-Carcassonne/", open_in_new_tab: 0, sort_order: 40 },
  { parent_key: "drawer-individual", menu_area: "drawer", item_type: "link", label: "World Championship", url: "https://carcassonne.gg/WC-2025/", open_in_new_tab: 0, sort_order: 50 },
  { key: "drawer-team", menu_area: "drawer", item_type: "group", label: "Team Events", sort_order: 30 },
  { parent_key: "drawer-team", menu_area: "drawer", item_type: "link", label: "WTCOC", url: "https://www.carcassonne.cat/wtcoc/", open_in_new_tab: 1, sort_order: 10 },
  { parent_key: "drawer-team", menu_area: "drawer", item_type: "link", label: "ETCOC", url: "https://www.carcassonne.cat/etcoc2025/", open_in_new_tab: 1, sort_order: 20 },
  { parent_key: "drawer-team", menu_area: "drawer", item_type: "link", label: "Copa America", url: "https://carcassonnecolombia.com/copa-america2026/", open_in_new_tab: 0, sort_order: 30 },
  { parent_key: "drawer-team", menu_area: "drawer", item_type: "link", label: "Asian Cup", url: "#", open_in_new_tab: 1, sort_order: 40 },
  { parent_key: "drawer-team", menu_area: "drawer", item_type: "link", label: "Friendly Matches", url: "https://carcassonne.gg/friendly-matches/", open_in_new_tab: 0, sort_order: 50 },
  { key: "drawer-players", menu_area: "drawer", item_type: "link", label: "Players", url: "https://carcassonne.gg/players/", open_in_new_tab: 0, sort_order: 40 },
  { key: "drawer-golden-meeple", menu_area: "drawer", item_type: "link", label: "Golden Meeple", url: "https://carcassonne.gg/Golden-Meeple-2025/", open_in_new_tab: 0, sort_order: 50 },
  { key: "drawer-rankings", menu_area: "drawer", item_type: "group", label: "Rankings", sort_order: 60 },
  { parent_key: "drawer-rankings", menu_area: "drawer", item_type: "link", label: "Association Ranking", url: "https://carcassonne.gg/Association-Ranking-2025/", open_in_new_tab: 0, sort_order: 10 },
  { parent_key: "drawer-rankings", menu_area: "drawer", item_type: "link", label: "National Teams Ranking", url: "https://carcassonne.gg/National-Teams-Ranking/", open_in_new_tab: 0, sort_order: 20 },
  { key: "drawer-links", menu_area: "drawer", item_type: "link", label: "Links", url: "https://carcassonne.gg/Links/", open_in_new_tab: 0, sort_order: 70 },
];

async function seedDefaultMobileMenuItemsIfEmpty() {
  const existing = await dbGetAsync("SELECT COUNT(*) AS count FROM mobile_menu_items");
  if (Number(existing?.count) > 0) return;

  const keyToId = new Map();
  await dbRunAsync("BEGIN TRANSACTION");
  try {
    for (const item of DEFAULT_MOBILE_MENU_ITEMS) {
      const parentId = item.parent_key ? keyToId.get(item.parent_key) || null : null;
      const result = await dbRunAsync(
        `
          INSERT INTO mobile_menu_items (
            parent_id,
            menu_area,
            item_type,
            label,
            url,
            open_in_new_tab,
            sort_order,
            is_visible
          )
          VALUES (?, ?, ?, ?, ?, ?, ?, 1)
        `,
        [
          parentId,
          item.menu_area,
          item.item_type,
          item.label,
          item.item_type === "link" ? normalizeNullableText(item.url) : null,
          item.item_type === "link" ? Number(item.open_in_new_tab) || 0 : 0,
          Number(item.sort_order) || 0,
        ]
      );
      if (item.key) keyToId.set(item.key, result.lastID);
    }
    await dbRunAsync("COMMIT");
  } catch (error) {
    await dbRunAsync("ROLLBACK").catch(() => {});
    throw error;
  }
}

function ensureMobileMenuItemsSchema() {
  db.run(`
    CREATE TABLE IF NOT EXISTS mobile_menu_items (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      parent_id INTEGER,
      menu_area TEXT NOT NULL DEFAULT 'drawer',
      item_type TEXT NOT NULL DEFAULT 'link',
      label TEXT NOT NULL,
      url TEXT,
      open_in_new_tab INTEGER NOT NULL DEFAULT 0,
      sort_order INTEGER NOT NULL DEFAULT 0,
      is_visible INTEGER NOT NULL DEFAULT 1,
      created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
      updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
    )
  `, (createErr) => {
    if (createErr) {
      console.error("Failed to ensure mobile_menu_items schema", createErr);
      return;
    }

    db.all("PRAGMA table_info(mobile_menu_items)", (pragmaErr, columns) => {
      if (pragmaErr) {
        console.error("Failed to inspect mobile_menu_items schema", pragmaErr);
        return;
      }
      if (!Array.isArray(columns) || columns.length === 0) return;
      addColumnIfMissing(columns, "mobile_menu_items", "parent_id", "INTEGER");
      addColumnIfMissing(columns, "mobile_menu_items", "menu_area", "TEXT NOT NULL DEFAULT 'drawer'");
      addColumnIfMissing(columns, "mobile_menu_items", "item_type", "TEXT NOT NULL DEFAULT 'link'");
      addColumnIfMissing(columns, "mobile_menu_items", "label", "TEXT");
      addColumnIfMissing(columns, "mobile_menu_items", "url", "TEXT");
      addColumnIfMissing(columns, "mobile_menu_items", "open_in_new_tab", "INTEGER NOT NULL DEFAULT 0");
      addColumnIfMissing(columns, "mobile_menu_items", "sort_order", "INTEGER NOT NULL DEFAULT 0");
      addColumnIfMissing(columns, "mobile_menu_items", "is_visible", "INTEGER NOT NULL DEFAULT 1");
      addColumnIfMissing(columns, "mobile_menu_items", "created_at", "TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP");
      addColumnIfMissing(columns, "mobile_menu_items", "updated_at", "TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP");
    });

    db.run(
      "CREATE INDEX IF NOT EXISTS idx_mobile_menu_items_parent ON mobile_menu_items(parent_id)",
      (indexErr) => {
        if (indexErr) console.error("Failed to ensure mobile menu parent index", indexErr);
      }
    );
    db.run(
      "CREATE INDEX IF NOT EXISTS idx_mobile_menu_items_area_order ON mobile_menu_items(menu_area, parent_id, sort_order, id)",
      (indexErr) => {
        if (indexErr) console.error("Failed to ensure mobile menu order index", indexErr);
      }
    );
    seedDefaultMobileMenuItemsIfEmpty().catch((seedErr) => {
      console.error("Failed to seed default mobile menu items", seedErr);
    });
  });
}

function ensureAuditTrailSchema() {
  db.run(`
    CREATE TABLE IF NOT EXISTS audit_trail (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      event_type TEXT NOT NULL,
      entity_type TEXT NOT NULL,
      action TEXT NOT NULL,
      record_id TEXT NOT NULL,
      actor_user_id INTEGER,
      actor_player_id TEXT,
      actor_bga_id TEXT,
      actor_bga_nickname TEXT,
      actor_email TEXT,
      effective_user_id INTEGER,
      effective_player_id TEXT,
      effective_bga_nickname TEXT,
      effective_email TEXT,
      impersonation_id TEXT,
      idempotency_key TEXT,
      changes TEXT,
      metadata TEXT,
      created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
    )
  `, (createErr) => {
    if (createErr) {
      console.error("Failed to ensure audit_trail schema", createErr);
      return;
    }
    db.all("PRAGMA table_info(audit_trail)", (pragmaErr, columns) => {
      if (pragmaErr) {
        console.error("Failed to inspect audit_trail schema", pragmaErr);
        return;
      }
      if (!Array.isArray(columns) || columns.length === 0) return;
      db.serialize(() => {
        addColumnIfMissing(columns, "audit_trail", "actor_player_id", "TEXT");
        addColumnIfMissing(columns, "audit_trail", "effective_user_id", "INTEGER");
        addColumnIfMissing(columns, "audit_trail", "effective_player_id", "TEXT");
        addColumnIfMissing(columns, "audit_trail", "effective_bga_nickname", "TEXT");
        addColumnIfMissing(columns, "audit_trail", "effective_email", "TEXT");
        addColumnIfMissing(columns, "audit_trail", "impersonation_id", "TEXT");
        addColumnIfMissing(columns, "audit_trail", "idempotency_key", "TEXT");
        db.run(
          "CREATE UNIQUE INDEX IF NOT EXISTS idx_audit_trail_idempotency_key ON audit_trail(idempotency_key) WHERE idempotency_key IS NOT NULL",
          (indexErr) => {
            if (indexErr) {
              console.error("Failed to ensure audit trail idempotency_key index", indexErr);
            }
          }
        );
        db.run(
          "CREATE INDEX IF NOT EXISTS idx_audit_trail_effective_user ON audit_trail(effective_user_id, created_at DESC, id DESC)",
          (indexErr) => {
            if (indexErr) {
              console.error("Failed to ensure audit trail effective user index", indexErr);
            }
          }
        );
        db.run(
          "CREATE INDEX IF NOT EXISTS idx_audit_trail_impersonation ON audit_trail(impersonation_id, created_at ASC, id ASC)",
          (indexErr) => {
            if (indexErr) {
              console.error("Failed to ensure audit trail impersonation index", indexErr);
            }
          }
        );
      });
    });
    db.run(
      "CREATE INDEX IF NOT EXISTS idx_audit_trail_created_at ON audit_trail(created_at DESC, id DESC)",
      (indexErr) => {
        if (indexErr) {
          console.error("Failed to ensure audit trail created_at index", indexErr);
        }
      }
    );
  });
}

function safeStringifyJson(value) {
  if (value === undefined) return null;
  try {
    return JSON.stringify(value);
  } catch (_error) {
    return JSON.stringify({ error: "Failed to serialize value" });
  }
}

function parseJsonOrNull(value) {
  const raw = String(value || "").trim();
  if (!raw) return null;
  try {
    return JSON.parse(raw);
  } catch (_error) {
    return raw;
  }
}

function normalizeAuditValue(value) {
  if (value === undefined) return null;
  if (value === null) return null;
  if (Array.isArray(value)) return value.map((entry) => normalizeAuditValue(entry));
  if (value && typeof value === "object") {
    const result = {};
    Object.keys(value).sort().forEach((key) => {
      result[key] = normalizeAuditValue(value[key]);
    });
    return result;
  }
  return value;
}

function auditValuesEqual(left, right) {
  return JSON.stringify(normalizeAuditValue(left)) === JSON.stringify(normalizeAuditValue(right));
}

function buildAuditChanges(before, after, fields) {
  const result = {};
  const keys = Array.isArray(fields) && fields.length
    ? fields
    : Array.from(new Set([
      ...Object.keys(before || {}),
      ...Object.keys(after || {}),
    ]));

  keys.forEach((key) => {
    const previousValue = before ? before[key] : null;
    const nextValue = after ? after[key] : null;
    if (!auditValuesEqual(previousValue, nextValue)) {
      result[key] = {
        old: previousValue ?? null,
        new: nextValue ?? null,
      };
    }
  });

  return result;
}

function buildAuditCreationChanges(after, fields) {
  return buildAuditChanges(null, after || {}, fields);
}

function buildAuditDeletionChanges(before, fields) {
  return buildAuditChanges(before || {}, null, fields);
}

function normalizeLineupAuditRecord(lineup) {
  if (!lineup || typeof lineup !== "object") return {};

  const normalizeInteger = (value) => {
    if (value === null || value === undefined || String(value).trim() === "") return null;
    const parsed = Number(value);
    if (!Number.isFinite(parsed)) return value;
    return Math.trunc(parsed);
  };

  return {
    id: normalizeNullableText(lineup.id),
    tournament_id: normalizeNullableText(lineup.tournament_id),
    match_id: normalizeNullableText(lineup.match_id),
    duel_number: normalizeInteger(lineup.duel_number),
    duel_format: normalizeNullableText(lineup.duel_format),
    time_utc: normalizeNullableText(lineup.time_utc),
    custom_time: normalizeInteger(lineup.custom_time),
    player_1_id: normalizeNullableText(lineup.player_1_id),
    player_2_id: normalizeNullableText(lineup.player_2_id),
    dw1: normalizeInteger(lineup.dw1),
    dw2: normalizeInteger(lineup.dw2),
    status: normalizeNullableText(lineup.status),
    ranking: normalizeInteger(lineup.ranking),
  };
}

function buildLineupsAuditChanges(previousLineups, nextLineups) {
  const beforeMap = new Map();
  const afterMap = new Map();

  (Array.isArray(previousLineups) ? previousLineups : []).forEach((lineup) => {
    const normalizedLineup = normalizeLineupAuditRecord(lineup);
    const lineupId = normalizeNullableText(normalizedLineup.id);
    if (lineupId) beforeMap.set(lineupId, normalizedLineup);
  });

  (Array.isArray(nextLineups) ? nextLineups : []).forEach((lineup) => {
    const normalizedLineup = normalizeLineupAuditRecord(lineup);
    const lineupId = normalizeNullableText(normalizedLineup.id);
    if (lineupId) afterMap.set(lineupId, normalizedLineup);
  });

  const lineupIds = Array.from(new Set([
    ...beforeMap.keys(),
    ...afterMap.keys(),
  ])).sort();

  const result = {};
  lineupIds.forEach((lineupId) => {
    const beforeLineup = beforeMap.get(lineupId) || null;
    const afterLineup = afterMap.get(lineupId) || null;
    const lineupChanges = {};

    if (!beforeLineup || !afterLineup) {
      const changedFields = buildAuditChanges(beforeLineup || {}, afterLineup || {});
      Object.keys(changedFields).forEach((field) => {
        if (field === "id") return;
        lineupChanges[field] = {
          old: changedFields[field].old,
          new: changedFields[field].new,
        };
      });
      if (Object.keys(lineupChanges).length) {
        result[lineupId] = lineupChanges;
      }
      return;
    }

    const changedFields = buildAuditChanges(beforeLineup, afterLineup);
    Object.keys(changedFields).forEach((field) => {
      if (field === "id") return;
      lineupChanges[field] = {
        old: changedFields[field].old,
        new: changedFields[field].new,
      };
    });

    if (Object.keys(lineupChanges).length) {
      result[lineupId] = lineupChanges;
    }
  });

  return result;
}

function getAuditActor(user) {
  const authContext = getImpersonationAuthContext(user);
  const actorUser = authContext?.actorUser || user;
  const effectiveUser = authContext?.impersonation ? user : null;
  return {
    actor_user_id: Number.isInteger(Number(actorUser?.id)) ? Number(actorUser.id) : null,
    actor_player_id: normalizeNullableText(actorUser?.player_id ?? actorUser?.bga_id),
    actor_bga_id: normalizeNullableText(actorUser?.player_id ?? actorUser?.bga_id),
    actor_bga_nickname: normalizeNullableText(actorUser?.bga_nickname),
    actor_email: normalizeNullableText(actorUser?.email),
    effective_user_id: Number.isInteger(Number(effectiveUser?.id)) ? Number(effectiveUser.id) : null,
    effective_player_id: normalizeNullableText(effectiveUser?.player_id ?? effectiveUser?.bga_id),
    effective_bga_nickname: normalizeNullableText(
      isGgBotUser(effectiveUser) ? effectiveUser.name : effectiveUser?.bga_nickname
    ),
    effective_email: normalizeNullableText(effectiveUser?.email),
    impersonation_id: normalizeNullableText(authContext?.impersonation?.id),
  };
}

function logAuditEvent(entry, done = () => {}) {
  const actor = entry && typeof entry === "object" ? entry : {};
  db.run(
    `
      INSERT INTO audit_trail (
        event_type,
        entity_type,
        action,
        record_id,
        actor_user_id,
        actor_player_id,
        actor_bga_id,
        actor_bga_nickname,
        actor_email,
        effective_user_id,
        effective_player_id,
        effective_bga_nickname,
        effective_email,
        impersonation_id,
        idempotency_key,
        changes,
        metadata
      )
      VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    `,
    [
      normalizeNullableText(actor.event_type) || "unknown",
      normalizeNullableText(actor.entity_type) || "unknown",
      normalizeNullableText(actor.action) || "unknown",
      String(actor.record_id ?? ""),
      Number.isInteger(Number(actor.actor_user_id)) ? Number(actor.actor_user_id) : null,
      normalizeNullableText(actor.actor_player_id),
      normalizeNullableText(actor.actor_bga_id),
      normalizeNullableText(actor.actor_bga_nickname),
      normalizeNullableText(actor.actor_email),
      Number.isInteger(Number(actor.effective_user_id)) ? Number(actor.effective_user_id) : null,
      normalizeNullableText(actor.effective_player_id),
      normalizeNullableText(actor.effective_bga_nickname),
      normalizeNullableText(actor.effective_email),
      normalizeNullableText(actor.impersonation_id),
      normalizeNullableText(actor.idempotency_key),
      safeStringifyJson(actor.changes ?? null),
      safeStringifyJson(actor.metadata ?? null),
    ],
    (err) => {
      if (err) {
        console.error("Failed to write audit trail entry", err);
      }
      done(err || null);
    }
  );
}

function loadAuditUserProfileInfo(userId, done) {
  const normalizedUserId = Number(userId);
  if (!Number.isInteger(normalizedUserId) || normalizedUserId <= 0) {
    done(null, null);
    return;
  }

  db.get(
    `
      SELECT
        u.id,
        u.google_id,
        u.email,
        u.name,
        u.bga_id,
        p.bga_nickname
      FROM users u
      LEFT JOIN profiles p
        ON p.id = u.bga_id
       AND p.deleted_at IS NULL
      WHERE u.id = ?
      LIMIT 1
    `,
    [normalizedUserId],
    (err, row) => done(err || null, row || null)
  );
}

function logUserBgaLinkAudit({ actor, userId, oldBgaId, source }, done = () => {}) {
  loadAuditUserProfileInfo(userId, (loadErr, userRow) => {
    const previousBgaId = normalizeNullableText(oldBgaId);
    const linkedBgaId = normalizeNullableText(userRow?.bga_id);
    if (loadErr || !userRow || !linkedBgaId || previousBgaId === linkedBgaId) {
      done(loadErr || null);
      return;
    }

    const changes = buildAuditChanges(
      { bga_id: previousBgaId },
      { bga_id: linkedBgaId, bga_nickname: userRow.bga_nickname || null },
      ["bga_id", "bga_nickname"]
    );

    if (!Object.keys(changes).length) {
      done(null);
      return;
    }

    logAuditEvent(
      {
        ...(actor || {}),
        event_type: "user.bga_linked",
        entity_type: "user",
        action: "link",
        record_id: String(userRow.id),
        changes,
        metadata: {
          source: source || "unknown",
          google_id: userRow.google_id || null,
          user_email: userRow.email || null,
        },
      },
      done
    );
  });
}

function scheduleApplicationSchemas() {
  ensureProfileBgaDataStoreReady().catch((error) => {
    console.error("Failed to ensure admin script run schema", error);
  });
  profileBgaPeakEloJobs.ensureReady().catch((error) => {
    console.error("Failed to prepare peak BGA Elo admin script runs", error);
  });
  ensureProfilesSchema();
  ensureAssociationsSchema();
  ensureMatchesSchema();
  ensureDuelsSchema();
  const secretLineupsSchemaReady = ensureSecretLineupsSchema(db).catch((error) => {
    console.error("Failed to ensure secret lineups schema", error);
    throw error;
  });
  ensureDuelFormatsSchema();
  ensureSystemSettingsSchema();
  ensureGamesSchema();
  ensureGameReplaysSchema();
  ensureChallengesSchema();
  ensureTeamsSchema();
  ensureTournamentsSchema();
  ensureTournamentTeamsSchema();
  ensureTournamentPlayersSchema();
  ensureStandingsSchema();
  ensureFriendlyFindSchema();
  ensureStreamersSchema();
  ensureLocalWebsitesSchema();
  ensureNewsEditorsSchema();
  ensureNewsSchema();
  ensureIconsSchema();
  ensureImagesSchema({ db, addColumnIfMissing });
  ensureStreamsSchema();
  ensureMobileMenuItemsSchema();
  ensureAuditTrailSchema();
  ensureEventsSchema(db).catch((error) => {
    console.error("Failed to ensure events schema", error);
  });
  ensurePublicApiSchema(db).catch((error) => {
    console.error("Failed to ensure public API schema", error);
  });
  const tournamentCasesSchemaReady = ensureTournamentCasesSchema(db).catch((error) => {
    console.error("Failed to ensure cases schema", error);
    throw error;
  });
  ensureCommentsSchema(db).catch((error) => {
    console.error("Failed to ensure comments schema", error);
  });
  Promise.all([secretLineupsSchemaReady, tournamentCasesSchemaReady])
    .then(() => ensureMatchIdReferenceSync(db))
    .then(() => scheduleInPersonSchema())
    .catch((error) => {
      console.error("Failed to initialize required match schemas", error);
      failInPersonSchema(error);
    });
}

db.serialize(() => {
  db.run(`
    CREATE TABLE IF NOT EXISTS users (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      google_id TEXT NOT NULL UNIQUE,
      email TEXT,
      name TEXT,
      picture TEXT,
      bga_id TEXT,
      admin INTEGER NOT NULL DEFAULT 0,
      last_login TEXT,
      created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
      updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
    )
  `);
  ensureUsersSchema();

  db.get(
    "SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'profiles'",
    (profilesCheckErr, profilesTable) => {
      if (profilesCheckErr) {
        console.error("Failed to check profiles table", profilesCheckErr);
        failInPersonSchema(profilesCheckErr);
        return;
      }

      db.get(
        "SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'user_player_links'",
        (linksCheckErr, legacyTable) => {
          if (linksCheckErr) {
            console.error("Failed to check user_player_links table", linksCheckErr);
            failInPersonSchema(linksCheckErr);
            return;
          }

          const shouldRenameLegacyTable = !profilesTable && legacyTable;

          if (shouldRenameLegacyTable) {
            db.run("ALTER TABLE user_player_links RENAME TO profiles", (renameErr) => {
              if (renameErr) {
                console.error("Failed to rename user_player_links to profiles", renameErr);
                failInPersonSchema(renameErr);
                return;
              }
              scheduleApplicationSchemas();
            });
            return;
          }

          db.run(`
            CREATE TABLE IF NOT EXISTS profiles (
              email TEXT NOT NULL UNIQUE COLLATE NOCASE,
              bga_nickname TEXT,
              name TEXT,
              association TEXT,
              status TEXT NOT NULL DEFAULT 'Active',
              master_title INTEGER NOT NULL DEFAULT 0,
              master_title_date DATE,
              team_captain INTEGER NOT NULL DEFAULT 0,
              telegram TEXT,
              whatsapp TEXT,
              discord TEXT,
              instagram TEXT,
              contact_email TEXT,
              avatar TEXT,
              bga_data_updated_at TEXT,
              bga_elo INTEGER,
              bga_elo_updated_at TEXT,
              bga_peak_elo_2026 INTEGER,
              bga_peak_elo_2026_updated_at TEXT,
              gg_elo REAL,
              gg_base_elo REAL,
              gg_elo_period_delta REAL,
              gg_elo_updated_at TEXT,
              gg_rating_position INTEGER,
              id TEXT,
              created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
              updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
            )
          `);

          scheduleApplicationSchemas();
        }
      );
    }
  );
});

passport.serializeUser((user, done) => {
  done(null, user.id);
});

function loadAuthUserById(id, done) {
  db.get(
    `
      SELECT
        u.id,
        u.google_id,
        u.email,
        u.name,
        u.picture,
        u.last_login,
        u.bga_id,
        COALESCE(u.admin, 0) AS admin,
        p.id AS player_id,
        p.bga_nickname,
        p.association,
        COALESCE(p.master_title, 0) AS master_title,
        p.master_title_date,
        COALESCE(p.team_captain, 0) AS team_captain,
        p.name AS profile_name,
        p.email AS profile_email
      FROM users u
      LEFT JOIN profiles p
        ON p.id = u.bga_id
       AND p.deleted_at IS NULL
      WHERE u.id = ?
    `,
    [id],
    (err, row) => {
      if (err) return done(err);
      return done(null, row || null);
    }
  );
}

passport.deserializeUser((id, done) => {
  loadAuthUserById(id, (err, user) => {
    if (err) return done(err);
    return done(null, user || false);
  });
});

passport.use(
  new GoogleStrategy(
    {
      clientID: process.env.GOOGLE_CLIENT_ID,
      clientSecret: process.env.GOOGLE_CLIENT_SECRET,
      callbackURL: process.env.GOOGLE_CALLBACK_URL,
    },
    (accessToken, refreshToken, profile, done) => {
      const googleId = profile.id;
      const email = profile.emails?.[0]?.value || null;
      const name = profile.displayName || null;
      const picture = profile.photos?.[0]?.value || null;
      const isSeedAdminEmail = String(email || "").trim().toLowerCase() === "z0675006213@gmail.com";

      db.get(
        "SELECT id, bga_id FROM users WHERE google_id = ? LIMIT 1",
        [googleId],
        (lookupErr, existingUserRow) => {
          if (lookupErr) return done(lookupErr);

          db.run(
            `
              INSERT INTO users (google_id, email, name, picture, admin, last_login)
              VALUES (?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
              ON CONFLICT(google_id)
              DO UPDATE SET
                email = excluded.email,
                name = excluded.name,
                picture = excluded.picture,
                admin = CASE
                  WHEN excluded.admin = 1 THEN 1
                  ELSE COALESCE(users.admin, 0)
                END,
                last_login = CURRENT_TIMESTAMP,
                updated_at = CURRENT_TIMESTAMP
            `,
            [googleId, email, name, picture, isSeedAdminEmail ? 1 : 0],
            (insertErr) => {
              if (insertErr) return done(insertErr);

              db.get(
                "SELECT id, google_id, email, name, picture, bga_id, last_login FROM users WHERE google_id = ?",
                [googleId],
                (selectErr, row) => {
                  if (selectErr) return done(selectErr);
                  if (!row) return done(null, false);

                  const finishWithPotentialLink = (callback) => {
                    if (normalizeNullableText(row.bga_id)) {
                      return loadAuditUserProfileInfo(row.id, (_loadErr, enrichedRow) => {
                        callback(enrichedRow || row);
                      });
                    }

                    return syncUserBgaIdFromEmail(
                      row.id,
                      email,
                      {
                        actor: getAuditActor(row),
                        source: "login",
                      },
                      (syncErr) => {
                        if (syncErr) return done(syncErr);
                        return loadAuditUserProfileInfo(row.id, (_loadErr, enrichedRow) => {
                          callback(enrichedRow || row);
                        });
                      }
                    );
                  };

                  if (existingUserRow) {
                    return finishWithPotentialLink(() => done(null, row));
                  }

                  return finishWithPotentialLink((auditUserRow) => {
                    return logAuditEvent(
                      {
                        ...getAuditActor(auditUserRow),
                        event_type: "user.created",
                        entity_type: "user",
                        action: "create",
                        record_id: String(row.id),
                        metadata: {
                          google_id: row.google_id || null,
                          email: row.email || null,
                          name: row.name || null,
                        },
                      },
                      () => done(null, row)
                    );
                  });
                }
              );
            }
          );
        }
      );
    }
  )
);

const app = express();
const SQLiteStore = connectSqlite3(session);

app.set("trust proxy", 1);
app.use(express.json());
app.use(
  cors({
    origin: (origin, callback) => {
      if (!origin || FRONTEND_ORIGINS.includes(origin)) {
        return callback(null, true);
      }
      return callback(new Error(`CORS blocked for origin: ${origin}`));
    },
    credentials: true,
  })
);

app.use(
  session({
    store: new SQLiteStore({ db: "sessions.sqlite", dir: path.dirname(dbFullPath) }),
    secret: process.env.SESSION_SECRET,
    resave: false,
    saveUninitialized: false,
    cookie: {
      httpOnly: true,
      secure: cookieSecure,
      sameSite: cookieSameSite,
      maxAge: 1000 * 60 * 60 * 24 * 30,
    },
  })
);

app.use(passport.initialize());
app.use(passport.session());
app.use((req, _res, next) => {
  const actorUser = req.user || null;
  const impersonation = normalizeImpersonationState(req.session?.impersonation);

  req.actorUser = actorUser;
  req.effectiveUser = actorUser;
  req.impersonation = impersonation
    ? { active: true, ...impersonation }
    : { active: false };

  if (!actorUser || !impersonation) {
    next();
    return;
  }

  loadAuthUserById(impersonation.targetUserId, (loadErr, targetUser) => {
    if (loadErr) return next(loadErr);
    if (!targetUser) {
      req.user = null;
      req.effectiveUser = null;
      next();
      return;
    }

    attachImpersonationAuthContext(targetUser, actorUser, impersonation);
    req.user = targetUser;
    req.effectiveUser = targetUser;
    next();
  });
});
app.use((req, _res, next) => {
  const userId = Number(req.actorUser?.id);
  if (!Number.isInteger(userId) || userId <= 0) {
    next();
    return;
  }
  db.run(
    `
      UPDATE users
      SET
        last_login = CURRENT_TIMESTAMP,
        updated_at = CURRENT_TIMESTAMP
      WHERE id = ?
        AND (
          last_login IS NULL
          OR datetime(last_login) < datetime('now', '-5 minutes')
        )
    `,
    [userId],
    () => next()
  );
});

function requireAdmin(req, res, next) {
  if (!req.user) {
    return res.status(401).json({ ok: false, message: "Unauthorized" });
  }
  if (Number(req.user.admin) !== 1) {
    return res.status(403).json({ ok: false, message: "Forbidden" });
  }
  return next();
}

const requireInPersonTournamentAdmin = createRequireInPersonTournamentAdmin({ db });
const requireTournamentAdmin = createRequireTournamentAdmin({ db });

registerInPersonRoutes(app, {
  db,
  requireAdmin,
  requireAuthenticated,
  requireInPersonTournamentAdmin,
});

registerBgaReplayAdminRoutes(app, {
  db,
  requireAdmin,
  getAuditActor,
  logAuditEvent,
  retryReplayError: retryBgaReplayError,
});

registerCclRoutes(app, {
  db,
  requireAuthenticated,
  getAuditActor,
  logAuditEvent,
});

// The same BGA updater as /duels/:id/refetch-results, for one CCL duel; `label` names it in the log.
async function runCclDuelResultsUpdate(duelId, label) {
  const authServerRoot = path.resolve(__dirname, "..");
  const pythonBin = String(process.env.PYTHON_BIN || "python3").trim() || "python3";
  try {
    const { stdout, stderr } = await execFileAsync(
      pythonBin,
      [path.resolve(authServerRoot, "run_update_matches.py"), "--db-path", dbFullPath, "--duel-id", duelId],
      { cwd: authServerRoot, env: process.env, timeout: 5 * 60 * 1000, maxBuffer: 1024 * 1024 * 10 }
    );
    logUpdaterOutput(`${label}:${duelId}`, [stdout, stderr].map((part) => String(part || "").trim()).filter(Boolean).join("\n"));
  } catch (error) {
    logUpdaterOutput(`${label}:${duelId}`, [error?.stdout, error?.stderr, error?.message].map((part) => String(part || "").trim()).filter(Boolean).join("\n"));
    throw error;
  }
}

registerCclMatchRoutes(app, {
  db,
  requireAuthenticated,
  getAuditActor,
  logAuditEvent,
  // Admin Get Results on the CCL match page.
  runDuelResultsUpdate: (duelId) => runCclDuelResultsUpdate(duelId, "ccl-get-results"),
});

registerCclCaseRoutes(app, {
  db,
  requireAuthenticated,
  requireTrustedJsonRequest,
  getAuditActor,
  logAuditEvent,
  // Resolve → Adjust the match time.
  runDuelResultsUpdate: (duelId) => runCclDuelResultsUpdate(duelId, "ccl-adjust-time"),
});

registerTournamentCaseRoutes(app, {
  db,
  requireAuthenticated,
  requireTrustedJsonRequest,
  getAuditActor,
  logAuditEvent,
});

// Comments of any record; each entity type brings its adapter (who reads and writes what).
registerCommentRoutes(app, {
  db,
  adapters: { [CASE_COMMENT_ENTITY]: createCaseCommentAdapter() },
  requireAuthenticated,
  requireTrustedJsonRequest,
  getAuditActor,
  logAuditEvent,
});

registerEventRoutes(app, {
  db,
  requireAuthenticated,
  requireTrustedJsonRequest,
  getAuditActor,
  logAuditEvent,
});

registerCclStructureRoutes(app, {
  db,
  requireAuthenticated,
  getAuditActor,
  logAuditEvent,
});

registerCclDrawRoutes(app, {
  db,
  requireAuthenticated,
  getAuditActor,
  logAuditEvent,
});

registerCclBracketRoutes(app, {
  db,
  requireAuthenticated,
  getAuditActor,
  logAuditEvent,
  // An admin result or a Forfeit Win changes the players' GG Elo.
  onResultChanged: () => scheduleProfileGgEloAutoRecalculation(),
});

registerCclPublicBracketRoutes(app, { db });
registerDashboardRoutes(app, { db, requireAuthenticated });
registerStreamTargetRoutes(app, { db, requireAdmin });

registerTournamentRegistrationRoutes(app, {
  db,
  requireAuthenticated,
  requireTrustedJsonRequest,
  getAuditActor,
  logAuditEvent,
});

// BGA player by ID or nickname (any case): { ok, player_id, bga_nickname, avatar } or { ok: false, not_found }.
async function runBgaPlayerLookup(player) {
  const authServerRoot = path.resolve(__dirname, "..");
  const { stdout, stderr } = await execFileAsync(
    String(process.env.PYTHON_BIN || "python3").trim() || "python3",
    // "--player=<value>": a nickname such as "-2toplay" would otherwise be read as an option.
    [path.join(authServerRoot, "get_bga_player_avatar.py"), `--player=${player}`],
    { cwd: authServerRoot, env: process.env, timeout: 25000, maxBuffer: 1024 * 1024 }
  );
  const result = JSON.parse(stdout);
  // The script answers with a generic message; the cause is only in its stderr.
  if (!result?.ok && !result?.not_found) console.error("BGA player lookup failed", { player, stderr: String(stderr || "").trim() });
  return result;
}

registerCclFansChoiceRoutes(app, {
  db,
  requireAuthenticated,
  requireTrustedJsonRequest,
  getAuditActor,
  logAuditEvent,
  lookupBgaPlayer: runBgaPlayerLookup,
});

// Before registerFantasyRoutes: answers for the main stage league and passes the qualifiers league on.
registerFantasySeasonRoutes(app, {
  db,
  requireAuthenticated,
  requireTrustedJsonRequest,
  getAuditActor,
  logAuditEvent,
});

registerFantasyRoutes(app, {
  db,
  requireAuthenticated,
  requireTrustedJsonRequest,
  getAuditActor,
  logAuditEvent,
});

registerGoldenMeepleRoutes(app, {
  db,
  requireAuthenticated,
  requireAdmin,
  requireTrustedJsonRequest,
  getAuditActor,
  logAuditEvent,
});

registerDuelGameBgaResultRoutes(app, {
  dbGetAsync,
  checkCclResultEditAccess: (user, duel) => checkCclResultEditAccess(db, user, duel),
  loadTournamentAccessForUser,
  canUserEditMatchResults,
  isCompletedMatchStatus,
  async fetchBgaGameResult(tableId, player1Id, player2Id) {
    const authServerRoot = path.resolve(__dirname, "..");
    const { stdout } = await execFileAsync(
      String(process.env.PYTHON_BIN || "python3").trim() || "python3",
      [path.join(authServerRoot, "get_bga_game_result.py"), "--table-id", String(tableId),
        "--player-1-id", String(player1Id), "--player-2-id", String(player2Id)],
      { cwd: authServerRoot, env: process.env, timeout: 120000, maxBuffer: 1024 * 1024 }
    );
    return JSON.parse(stdout);
  },
});

registerBgaPlayerAvatarRoutes(app, {
  fetchBgaPlayerAvatar: runBgaPlayerLookup,
});

registerMonobankJarRoutes(app, {
  token: process.env.MONOBANK_TOKEN,
  sendId: process.env.MONOBANK_JAR_SEND_ID,
});

const publicDataApi = registerPublicDataApiRoutes(app, {
  db,
  requireAdmin,
  requireTrustedJsonRequest,
  getAuditActor,
  logAuditEvent,
  snapshotDir: process.env.PUBLIC_API_SNAPSHOT_DIR
    ? path.resolve(process.env.PUBLIC_API_SNAPSHOT_DIR)
    : path.join(path.dirname(dbFullPath), "public-api-snapshots"),
});

function requireActorAuthenticated(req, res, next) {
  if (!req.actorUser) {
    return res.status(401).json({ ok: false, message: "Unauthorized" });
  }
  return next();
}

function requireActorAdmin(req, res, next) {
  if (!req.actorUser) {
    return res.status(401).json({ ok: false, message: "Unauthorized" });
  }
  if (Number(req.actorUser.admin) !== 1) {
    return res.status(403).json({ ok: false, message: "Global admin role required" });
  }
  return next();
}

function requireTrustedJsonRequest(req, res, next) {
  if (!req.is("application/json")) {
    return res.status(415).json({ ok: false, message: "Content-Type application/json is required" });
  }
  const origin = String(req.get("origin") || "").trim();
  if (origin && !FRONTEND_ORIGINS.includes(origin)) {
    return res.status(403).json({ ok: false, message: "Origin is not allowed" });
  }
  return next();
}

function requireAuthenticated(req, res, next) {
  if (!req.user) {
    return res.status(401).json({ ok: false, message: "Unauthorized" });
  }
  return next();
}

function normalizeStreamEntityType(value) {
  const raw = String(value || "").trim().toLowerCase();
  if (raw === "match" || raw === "matches") return "match";
  if (raw === "duel" || raw === "duels") return "duel";
  return null;
}

function getUserStreamerByProfileId(profileId, done) {
  const normalizedProfileId = String(profileId || "").trim();
  if (!normalizedProfileId) {
    done(null, null);
    return;
  }
  db.get(
    `
      SELECT
        s.id,
        s.name,
        COALESCE(NULLIF(trim(s.short_name), ''), s.name) AS short_name,
        s.avatar,
        s.scoreboard_style,
        s.profile_id
      FROM streamers s
      WHERE trim(COALESCE(s.profile_id, '')) = trim(?)
        AND s.deleted_at IS NULL
      LIMIT 1
    `,
    [normalizedProfileId],
    done
  );
}

function getStreamById(streamId, done) {
  db.get(
    `
      SELECT
        s.id,
        s.entity_type,
        s.entity_id,
        s.streamer_id,
        s.link,
        s.created_at,
        s.updated_at,
        sr.name AS streamer_name,
        COALESCE(NULLIF(trim(sr.short_name), ''), sr.name) AS streamer_short_name,
        sr.avatar AS streamer_avatar,
        sr.scoreboard_style AS streamer_scoreboard_style,
        sr.profile_id AS streamer_profile_id,
        m.id AS match_id,
        m.tournament_id,
        m.time_utc,
        m.team_1,
        m.team_2,
        m.status AS match_status
      FROM streams s
      INNER JOIN streamers sr
        ON sr.id = s.streamer_id
       AND sr.deleted_at IS NULL
      LEFT JOIN matches m
        ON s.entity_type = 'match'
       AND m.id = s.entity_id
       AND m.deleted_at IS NULL
      WHERE s.id = ?
        AND s.deleted_at IS NULL
      LIMIT 1
    `,
    [streamId],
    done
  );
}

function canManageStreamRow(row, user) {
  if (!row || !user) return false;
  if (Number(user.admin) === 1) return true;
  const linkedPlayerId = String(user.player_id || "").trim();
  return !!linkedPlayerId && linkedPlayerId === String(row.streamer_profile_id || "").trim();
}

function validateStreamMatchEntity(entityType, entityId, done) {
  const tableName = entityType === "match" ? "matches" : entityType === "duel" ? "duels" : "";
  if (!tableName) return done(null, false);
  db.get(
    `
      SELECT id
      FROM ${tableName}
      WHERE id = ?
        AND deleted_at IS NULL
      LIMIT 1
    `,
    [entityId],
    (err, row) => done(err, !!row)
  );
}

function loadStreamsByMatchIds(matchIds, done) {
  const normalizedMatchIds = Array.from(new Set(
    (Array.isArray(matchIds) ? matchIds : [])
      .map((value) => String(value || "").trim())
      .filter(Boolean)
  ));

  if (!normalizedMatchIds.length) {
    done(null, []);
    return;
  }

  const placeholders = normalizedMatchIds.map(() => "?").join(", ");
  db.all(
    `
      SELECT
        s.id,
        s.entity_type,
        s.entity_id,
        s.link,
        s.created_at,
        s.updated_at,
        sr.name AS streamer_name,
        COALESCE(NULLIF(trim(sr.short_name), ''), sr.name) AS streamer_short_name,
        sr.avatar AS streamer_avatar,
        sr.scoreboard_style AS streamer_scoreboard_style,
        sr.profile_id AS streamer_profile_id
      FROM streams s
      INNER JOIN streamers sr
        ON sr.id = s.streamer_id
       AND sr.deleted_at IS NULL
      WHERE s.deleted_at IS NULL
        AND s.entity_type = 'match'
        AND trim(COALESCE(s.entity_id, '')) IN (${placeholders})
      ORDER BY
        datetime(COALESCE(s.updated_at, s.created_at, '1970-01-01 00:00:00')) ASC,
        s.id ASC
    `,
    normalizedMatchIds,
    done
  );
}

function loadStreamsByDuelIds(duelIds, done) {
  const normalizedDuelIds = Array.from(new Set(
    (Array.isArray(duelIds) ? duelIds : [])
      .map((value) => String(value || "").trim())
      .filter(Boolean)
  ));

  if (!normalizedDuelIds.length) {
    done(null, []);
    return;
  }

  const placeholders = normalizedDuelIds.map(() => "?").join(", ");
  db.all(
    `
      SELECT
        s.id,
        s.entity_type,
        s.entity_id,
        s.link,
        s.created_at,
        s.updated_at,
        sr.name AS streamer_name,
        COALESCE(NULLIF(trim(sr.short_name), ''), sr.name) AS streamer_short_name,
        sr.avatar AS streamer_avatar,
        sr.scoreboard_style AS streamer_scoreboard_style,
        sr.profile_id AS streamer_profile_id
      FROM streams s
      INNER JOIN streamers sr
        ON sr.id = s.streamer_id
       AND sr.deleted_at IS NULL
      WHERE s.deleted_at IS NULL
        AND s.entity_type = 'duel'
        AND trim(COALESCE(s.entity_id, '')) IN (${placeholders})
      ORDER BY
        datetime(COALESCE(s.updated_at, s.created_at, '1970-01-01 00:00:00')) ASC,
        s.id ASC
    `,
    normalizedDuelIds,
    done
  );
}

app.get("/health", (_req, res) => {
  res.json({ ok: true });
});

app.get(
  "/auth/google",
  passport.authenticate("google", {
    scope: ["profile", "email"],
    prompt: "select_account",
  })
);

app.get(
  "/auth/google/callback",
  passport.authenticate("google", {
    failureRedirect: "/auth/failure",
    session: true,
  }),
  (req, res, next) => {
    delete req.session.impersonation;
    req.session.save((saveErr) => {
      if (saveErr) return next(saveErr);
      return res.type("html").send(`<!doctype html>
<html>
<head><meta charset="utf-8"><title>Auth complete</title></head>
<body>
<script>
  if (window.opener) {
    window.opener.postMessage({ type: "google-auth-success" }, "*");
    window.close();
  } else {
    window.location.href = "${PRIMARY_FRONTEND_ORIGIN}";
  }
</script>
</body>
</html>`);
    });
  }
);

app.get("/auth/failure", (_req, res) => {
  res.status(401).json({ ok: false, message: "Google auth failed" });
});

app.post(
  "/auth/impersonation/start",
  requireTrustedJsonRequest,
  requireActorAdmin,
  (req, res, next) => {
    if (req.impersonation?.active) {
      return res.status(409).json({ ok: false, message: "User view is already active" });
    }

    const targetUserId = Number(req.body?.targetUserId ?? req.body?.target_user_id);
    if (!Number.isInteger(targetUserId) || targetUserId <= 0) {
      return res.status(400).json({ ok: false, message: "Valid targetUserId is required" });
    }
    if (targetUserId === Number(req.actorUser.id)) {
      return res.status(400).json({ ok: false, message: "Cannot enter your own user view" });
    }

    return loadAuthUserById(targetUserId, (loadErr, targetUser) => {
      if (loadErr) return next(loadErr);
      if (!targetUser) {
        return res.status(404).json({ ok: false, message: "Target user not found" });
      }

      const impersonation = createImpersonationState(targetUserId);
      if (!impersonation) {
        return res.status(400).json({ ok: false, message: "Invalid target user" });
      }

      req.session.impersonation = impersonation;
      return req.session.save((saveErr) => {
        if (saveErr) return next(saveErr);
        attachImpersonationAuthContext(targetUser, req.actorUser, impersonation);
        return logAuditEvent(
          {
            ...getAuditActor(targetUser),
            event_type: "impersonation.started",
            entity_type: "impersonation",
            action: "start",
            record_id: impersonation.id,
            metadata: {
              target_user_id: targetUserId,
            },
          },
          () => res.status(201).json({
            ok: true,
            impersonation: {
              active: true,
              id: impersonation.id,
              startedAt: impersonation.startedAt,
              actor: getImpersonationUserSummary(req.actorUser),
              target: getImpersonationUserSummary(targetUser),
            },
            redirectUrl: `${SITE_BASE_URL}/player-hub/`,
          })
        );
      });
    });
  }
);

app.post(
  "/auth/impersonation/stop",
  requireTrustedJsonRequest,
  requireActorAuthenticated,
  (req, res, next) => {
    const impersonation = normalizeImpersonationState(req.session?.impersonation);
    if (!impersonation) {
      return res.json({ ok: true, impersonation: { active: false }, redirectUrl: `${SITE_BASE_URL}/admin` });
    }

    const auditActor = req.user
      ? getAuditActor(req.user)
      : {
          ...getAuditActor(req.actorUser),
          effective_user_id: impersonation.targetUserId,
          impersonation_id: impersonation.id,
        };
    delete req.session.impersonation;
    return req.session.save((saveErr) => {
      if (saveErr) return next(saveErr);
      return logAuditEvent(
        {
          ...auditActor,
          event_type: "impersonation.stopped",
          entity_type: "impersonation",
          action: "stop",
          record_id: impersonation.id,
          metadata: {
            target_user_id: impersonation.targetUserId,
          },
        },
        () => res.json({
          ok: true,
          impersonation: { active: false },
          redirectUrl: `${SITE_BASE_URL}/admin`,
        })
      );
    });
  }
);

app.get("/profiles/public", (_req, res, next) => {
  db.all(
    `
      SELECT
        p.id,
        p.bga_nickname,
        p.avatar,
        p.bga_data_updated_at,
        p.bga_elo,
        p.bga_elo_updated_at,
        p.bga_peak_elo_2026,
        p.bga_peak_elo_2026_updated_at,
        p.gg_elo,
        p.gg_base_elo,
        p.gg_elo_period_delta,
        p.gg_elo_updated_at,
        p.gg_rating_position,
        p.name,
        p.association,
        COALESCE(NULLIF(trim(p.status), ''), 'Active') AS status,
        p.created_by,
        COALESCE(p.master_title, 0) AS master_title,
        p.master_title_date,
        COALESCE(p.team_captain, 0) AS team_captain,
        COALESCE(pp.photo_count, 0) AS photo_count
      FROM profiles p
      LEFT JOIN (
        SELECT
          ia.imageable_id,
          COUNT(*) AS photo_count
        FROM imageables ia
        INNER JOIN images i
          ON i.id = ia.image_id
        WHERE ia.imageable_type = 'player'
          AND COALESCE(ia.role, '') = 'photo'
          AND i.deleted_at IS NULL
          AND i.status = 'ready'
          AND i.visibility = 'public'
        GROUP BY ia.imageable_id
      ) pp
        ON pp.imageable_id = p.id
      WHERE trim(COALESCE(p.id, '')) <> ''
        AND p.deleted_at IS NULL
    `,
    (err, rows) => {
      if (err) return next(err);
      return db.get(
        `
          SELECT setting_value
          FROM system_settings
          WHERE setting_key = 'gg_rating_last_update_date'
          LIMIT 1
        `,
        (settingErr, settingRow) => {
          if (settingErr) return next(settingErr);
          return res.json({
            ok: true,
            gg_rating_last_update_date: normalizeDateOnly(settingRow?.setting_value),
            profiles: rows || [],
          });
        }
      );
    }
  );
});

app.post("/profiles", (req, res) => {
  if (!req.user) {
    return res.status(401).json({ ok: false, message: "Unauthorized" });
  }

  const isAdmin = Number(req.user.admin) === 1;
  const isTeamCaptain = Number(req.user.team_captain) === 1;
  const userAssociation = String(req.user.association || "").trim().toUpperCase();
  const actorPlayerId = getActorPlayerId(req.user);
  const payload = req.body && typeof req.body === "object" ? req.body : {};
  const hasNameInPayload = Object.prototype.hasOwnProperty.call(payload, "name");
  const hasTeamCaptainInPayload = Object.prototype.hasOwnProperty.call(payload, "team_captain");

  const playerId = String(payload.id ?? payload.player_id ?? "").trim();
  const bgaNickname = String(payload.bga_nickname || "").trim();
  const association = String(payload.association || "").trim().toUpperCase();
  const name = String(payload.name || "").trim() || null;

  const normalizeText = (value) => {
    const v = String(value ?? "").trim();
    return v === "" ? null : v;
  };

  const normalizeBool = (value) => {
    if (typeof value === "boolean") return value;
    if (typeof value === "number") return value === 1;
    const raw = String(value ?? "").trim().toLowerCase();
    return raw === "1" || raw === "true" || raw === "yes" || raw === "on";
  };

  const profilePatch = {
    name,
    status: normalizeText(payload.status) || "Active",
    master_title: normalizeBool(payload.master_title) ? 1 : 0,
    master_title_date: normalizeText(payload.master_title_date),
    email: normalizeText(payload.email),
    association,
    team_captain: hasTeamCaptainInPayload ? (normalizeBool(payload.team_captain) ? 1 : 0) : 0,
    telegram: normalizeText(payload.telegram),
    whatsapp: normalizeText(payload.whatsapp),
    discord: normalizeText(payload.discord),
    instagram: normalizeText(payload.instagram),
    contact_email: normalizeText(payload.contact_email),
  };

  if (!/^\d{6,9}$/.test(playerId)) {
    return res.status(400).json({ ok: false, message: "id must be 6-9 digits" });
  }
  if (!bgaNickname) {
    return res.status(400).json({ ok: false, message: "bga_nickname is required" });
  }
  if (!association) {
    return res.status(400).json({ ok: false, message: "association is required" });
  }
  if (profilePatch.master_title === 1 && !profilePatch.master_title_date) {
    return res.status(400).json({
      ok: false,
      message: "master_title_date is required when master_title is enabled",
    });
  }
  if (profilePatch.master_title === 0) {
    profilePatch.master_title_date = null;
  }
  if (profilePatch.status !== "Active" && profilePatch.status !== "Inactive" && profilePatch.status !== "Removed") {
    return res.status(400).json({ ok: false, message: "status must be Active, Inactive or Removed" });
  }
  const requestedTournamentId = normalizeText(payload.tournament_id);

  const continueWithProfileCreate = () => db.get(
    `
      SELECT id, bga_nickname, deleted_at
      FROM profiles
      WHERE id = ? OR lower(COALESCE(bga_nickname, '')) = lower(?)
      LIMIT 1
    `,
    [playerId, bgaNickname],
    (dupErr, dupRow) => {
      if (dupErr) {
        return res.status(500).json({ ok: false, message: "Failed to validate profile uniqueness" });
      }
      if (dupRow) {
        const deletedAt = String(dupRow.deleted_at || "").trim();
        if (!deletedAt) {
          return res.status(409).json({ ok: false, message: "Profile with this id or bga_nickname already exists" });
        }

        const restorePatch = isAdmin
          ? profilePatch
          : {
              ...profilePatch,
              association,
              team_captain: 0,
            };

        return db.run(
          `
            UPDATE profiles
            SET
              id = ?,
              bga_nickname = ?,
              name = CASE WHEN ? THEN ? ELSE name END,
              association = ?,
              status = ?,
              email = ?,
              master_title = ?,
              master_title_date = ?,
              team_captain = ?,
              telegram = ?,
              whatsapp = ?,
              discord = ?,
              instagram = ?,
              contact_email = ?,
              deleted_at = NULL,
              deleted_by = NULL,
              updated_by = ?,
              updated_at = CURRENT_TIMESTAMP
            WHERE id = ?
          `,
          [
            playerId,
            bgaNickname,
            hasNameInPayload ? 1 : 0,
            restorePatch.name,
            association,
            restorePatch.status,
            restorePatch.email,
            restorePatch.master_title,
            restorePatch.master_title_date,
            restorePatch.team_captain,
            restorePatch.telegram,
            restorePatch.whatsapp,
            restorePatch.discord,
            restorePatch.instagram,
            restorePatch.contact_email,
            actorPlayerId,
            String(dupRow.id || "").trim(),
          ],
          function onRestore(restoreErr) {
            if (restoreErr) {
              return res.status(500).json({ ok: false, message: "Failed to restore profile" });
            }
            if (!this || this.changes === 0) {
              return res.status(404).json({ ok: false, message: "Profile not found" });
            }
            return db.get(
              `
                SELECT
                  id,
                  bga_nickname,
                  name,
                  association,
                  COALESCE(NULLIF(trim(status), ''), 'Active') AS status,
                  email,
                  COALESCE(master_title, 0) AS master_title,
                  master_title_date,
                  COALESCE(team_captain, 0) AS team_captain,
                  created_by,
                  telegram,
                  whatsapp,
                  discord,
                  instagram,
                  contact_email
                FROM profiles
                WHERE id = ?
                  AND deleted_at IS NULL
                LIMIT 1
              `,
              [playerId],
              (selectErr, row) => {
                if (selectErr) {
                  return res.status(500).json({ ok: false, message: "Failed to load restored profile" });
                }
                return linkUsersToProfile(playerId, row?.email, req.user, "profile_restore")
                  .then(() => syncCaptainNewsEditorForProfile(playerId, actorPlayerId))
                  .then(() => logAuditEvent(
                    {
                      ...getAuditActor(req.user),
                      event_type: "profile.created",
                      entity_type: "profile",
                      action: "create",
                      record_id: playerId,
                      changes: buildAuditCreationChanges(row || {}, PROFILE_AUDIT_FIELDS),
                      metadata: { restored: true },
                    },
                    () => res.status(200).json({ ok: true, restored: true, profile: row || null })
                  ))
                  .catch((syncErr) => {
                    console.error("Failed to sync news editor after profile restore", syncErr);
                    return res.status(500).json({ ok: false, message: "Profile restored, but failed to sync news editor access" });
                  });
              }
            );
          }
        );
      }

      return db.run(
        `
          INSERT INTO profiles (
            id,
            bga_nickname,
            name,
            association,
            status,
            email,
            master_title,
            master_title_date,
            team_captain,
            admin,
            telegram,
            whatsapp,
            discord,
            instagram,
            contact_email,
            created_by,
            updated_by,
            created_at,
            updated_at
          )
          VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
        `,
        [
          playerId,
          bgaNickname,
          profilePatch.name,
          association,
          profilePatch.status,
          profilePatch.email,
          profilePatch.master_title,
          profilePatch.master_title_date,
          isAdmin ? profilePatch.team_captain : 0,
          profilePatch.telegram,
          profilePatch.whatsapp,
          profilePatch.discord,
          profilePatch.instagram,
          profilePatch.contact_email,
          actorPlayerId,
          actorPlayerId,
        ],
        function onInsert(insertErr) {
          if (insertErr) {
            return res.status(500).json({ ok: false, message: "Failed to create profile" });
          }
          return db.get(
            `
              SELECT
                id,
                bga_nickname,
                name,
                association,
                COALESCE(NULLIF(trim(status), ''), 'Active') AS status,
                email,
                COALESCE(master_title, 0) AS master_title,
                master_title_date,
                COALESCE(team_captain, 0) AS team_captain,
                created_by,
                telegram,
                whatsapp,
                discord,
                instagram,
                contact_email
              FROM profiles
              WHERE id = ?
                AND deleted_at IS NULL
              LIMIT 1
            `,
            [playerId],
            (selectErr, row) => {
              if (selectErr) {
                return res.status(500).json({ ok: false, message: "Failed to load created profile" });
              }
              return linkUsersToProfile(playerId, row?.email, req.user, "profile_create")
                .then(() => syncCaptainNewsEditorForProfile(playerId, actorPlayerId))
                .then(() => logAuditEvent(
                  {
                    ...getAuditActor(req.user),
                    event_type: "profile.created",
                    entity_type: "profile",
                    action: "create",
                    record_id: playerId,
                    changes: buildAuditCreationChanges(row || {}, PROFILE_AUDIT_FIELDS),
                  },
                  () => res.status(201).json({ ok: true, profile: row || null })
                ))
                .catch((syncErr) => {
                  console.error("Failed to sync news editor after profile create", syncErr);
                  return res.status(500).json({ ok: false, message: "Profile created, but failed to sync news editor access" });
                });
            }
          );
        }
      );
    }
  );

  if (isAdmin) {
    return continueWithProfileCreate();
  }

  if (isTeamCaptain && userAssociation && association === userAssociation) {
    return continueWithProfileCreate();
  }

  if (!requestedTournamentId) {
    if (!isTeamCaptain || !userAssociation) {
      return res.status(403).json({ ok: false, message: "Forbidden" });
    }
    return res.status(403).json({ ok: false, message: "Captain can create profiles only in own association" });
  }

  return loadTournamentAccessForUser(requestedTournamentId, req.user, (tournamentErr, tournament) => {
    if (tournamentErr) {
      return res.status(500).json({ ok: false, message: "Failed to validate tournament access" });
    }
    if (
      tournament?.has_access
      && tournament?.access_role === TOURNAMENT_ACCESS_ROLES.ADMIN
    ) {
      return continueWithProfileCreate();
    }
    const captainTeamIds = normalizeTournamentCaptainTeamIds(tournament?.captain_team_ids);
    if (tournament?.has_access && captainTeamIds.includes(association)) {
      return continueWithProfileCreate();
    }
    if (!isTeamCaptain || !userAssociation) {
      return res.status(403).json({ ok: false, message: "Forbidden" });
    }
    return res.status(403).json({ ok: false, message: "Captain can create profiles only in own association" });
  });
});

app.get("/profiles/contacts/:playerId", (req, res) => {
  const requestedPlayerId = String(req.params.playerId || "").trim();
  if (!requestedPlayerId) {
    return res.status(400).json({ ok: false, message: "playerId is required" });
  }

  if (!req.user) {
    return res.status(401).json({ ok: false, message: "Unauthorized" });
  }

  const linkedPlayerId = String(req.user.player_id || "").trim();
  if (!linkedPlayerId) {
    return res.status(403).json({ ok: false, message: "BGA profile is not linked" });
  }

  return db.get(
    `
      SELECT
        email,
        telegram,
        whatsapp,
        discord,
        instagram,
        contact_email
      FROM profiles
      WHERE id = ?
        AND deleted_at IS NULL
      LIMIT 1
    `,
    [requestedPlayerId],
    (err, row) => {
      if (err) {
        return res.status(500).json({ ok: false, message: "Failed to load contacts" });
      }
      if (!row) {
        return res.status(404).json({ ok: false, message: "Profile not found" });
      }
      return res.json({
        ok: true,
        contacts: {
          email: row.email || null,
          telegram: row.telegram || null,
          whatsapp: row.whatsapp || null,
          discord: row.discord || null,
          instagram: row.instagram || null,
          contact_email: row.contact_email || null,
        },
      });
    }
  );
});

app.get("/associations", (_req, res, next) => {
  db.all(
    `
      SELECT
        COALESCE(NULLIF(trim(code), ''), printf('ASSOCIATION_%s', rowid)) AS id,
        name,
        flag,
        created_at,
        updated_at
      FROM associations
      WHERE trim(COALESCE(name, '')) <> ''
      ORDER BY name COLLATE NOCASE ASC
    `,
    (err, rows) => {
      if (err) return next(err);
      return res.json({ ok: true, associations: rows || [] });
    }
  );
});

app.post("/associations", requireAdmin, (req, res) => {
  const id = normalizeEntityId(req.body?.id);
  const name = String(req.body?.name || "").trim();
  const flag = String(req.body?.flag || "").trim() || null;
  if (!id) {
    return res.status(400).json({ ok: false, message: "id is required" });
  }
  if (!name) {
    return res.status(400).json({ ok: false, message: "name is required" });
  }

  return db.get(
    `
      SELECT rowid
      FROM associations
      WHERE upper(trim(COALESCE(code, ''))) = upper(?)
         OR lower(trim(COALESCE(name, ''))) = lower(?)
      LIMIT 1
    `,
    [id, name],
    (dupErr, dupRow) => {
      if (dupErr) {
        return res.status(500).json({ ok: false, message: "Failed to validate association uniqueness" });
      }
      if (dupRow) {
        return res.status(409).json({ ok: false, message: "Association with this id or name already exists" });
      }

      return db.run(
        `
          INSERT INTO associations (code, name, flag, created_at, updated_at)
          VALUES (?, ?, ?, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
        `,
        [id, name, flag],
        function onInsert(err) {
          if (err) {
            if (String(err.message || "").includes("UNIQUE")) {
              return res.status(409).json({ ok: false, message: "Association with this id or name already exists" });
            }
            return res.status(500).json({ ok: false, message: "Failed to create association" });
          }

          return db.get(
            `
              SELECT
                COALESCE(NULLIF(trim(code), ''), printf('ASSOCIATION_%s', rowid)) AS id,
                name,
                flag,
                created_at,
                updated_at
              FROM associations
              WHERE rowid = ?
              LIMIT 1
            `,
            [this.lastID],
            (selectErr, row) => {
              if (selectErr) {
                return res.status(500).json({ ok: false, message: "Failed to load association" });
              }
              return res.json({ ok: true, association: row || null });
            }
          );
        }
      );
    }
  );
});

app.patch("/associations/:id", requireAdmin, (req, res) => {
  const associationId = normalizeEntityId(req.params.id);
  const payloadId = normalizeEntityId(req.body?.id);
  const name = String(req.body?.name || "").trim();
  const flag = String(req.body?.flag || "").trim() || null;
  if (!associationId) {
    return res.status(400).json({ ok: false, message: "Invalid association id" });
  }
  if (payloadId && payloadId !== associationId) {
    return res.status(400).json({ ok: false, message: "Association id cannot be changed" });
  }
  if (!name) {
    return res.status(400).json({ ok: false, message: "name is required" });
  }

  return db.get(
    `
      SELECT rowid
      FROM associations
      WHERE upper(trim(COALESCE(code, ''))) = upper(?)
         OR CAST(rowid AS TEXT) = ?
      LIMIT 1
    `,
    [associationId, req.params.id],
    (rowErr, currentRow) => {
      if (rowErr) {
        return res.status(500).json({ ok: false, message: "Failed to load association" });
      }
      if (!currentRow) {
        return res.status(404).json({ ok: false, message: "Association not found" });
      }

      return db.get(
        `
          SELECT rowid
          FROM associations
          WHERE (
            upper(trim(COALESCE(code, ''))) = upper(?)
            OR lower(trim(COALESCE(name, ''))) = lower(?)
          )
            AND rowid <> ?
          LIMIT 1
        `,
        [associationId, name, currentRow.rowid],
        (dupErr, dupRow) => {
          if (dupErr) {
            return res.status(500).json({ ok: false, message: "Failed to validate association uniqueness" });
          }
          if (dupRow) {
            return res.status(409).json({ ok: false, message: "Association with this id or name already exists" });
          }

          return db.run(
            `
              UPDATE associations
              SET
                code = ?,
                name = ?,
                flag = ?,
                updated_at = CURRENT_TIMESTAMP
              WHERE rowid = ?
            `,
            [associationId, name, flag, currentRow.rowid],
            function onUpdate(err) {
              if (err) {
                if (String(err.message || "").includes("UNIQUE")) {
                  return res.status(409).json({ ok: false, message: "Association with this id or name already exists" });
                }
                return res.status(500).json({ ok: false, message: "Failed to update association" });
              }
              if (!this || this.changes === 0) {
                return res.status(404).json({ ok: false, message: "Association not found" });
              }

              return db.get(
                `
                  SELECT
                    COALESCE(NULLIF(trim(code), ''), printf('ASSOCIATION_%s', rowid)) AS id,
                    name,
                    flag,
                    created_at,
                    updated_at
                  FROM associations
                  WHERE rowid = ?
                  LIMIT 1
                `,
                [currentRow.rowid],
                (selectErr, row) => {
                  if (selectErr) {
                    return res.status(500).json({ ok: false, message: "Failed to load association" });
                  }
                  return res.json({ ok: true, association: row || null });
                }
              );
            }
          );
        }
      );
    }
  );
});

app.delete("/associations/:id", requireAdmin, (req, res) => {
  const associationId = normalizeEntityId(req.params.id);
  if (!associationId) {
    return res.status(400).json({ ok: false, message: "Invalid association id" });
  }

  return db.run(
    `
      DELETE FROM associations
      WHERE upper(trim(COALESCE(code, ''))) = upper(?)
         OR CAST(rowid AS TEXT) = ?
    `,
    [associationId, req.params.id],
    function onDelete(err) {
      if (err) {
        return res.status(500).json({ ok: false, message: "Failed to delete association" });
      }
      if (!this || this.changes === 0) {
        return res.status(404).json({ ok: false, message: "Association not found" });
      }
      return res.json({ ok: true });
    }
  );
});

app.get("/categories", (_req, res, next) => {
  db.all(
    `
      SELECT
        id,
        name,
        sort_order,
        COALESCE(is_tournament, 0) AS is_tournament,
        created_at,
        updated_at
      FROM categories
      WHERE trim(COALESCE(name, '')) <> ''
      ORDER BY sort_order ASC, name COLLATE NOCASE ASC, id ASC
    `,
    (err, rows) => {
      if (err) return next(err);
      return res.json({ ok: true, categories: (rows || []).map(serializeCategory) });
    }
  );
});

app.post("/categories", requireAdmin, async (req, res) => {
  try {
    const name = normalizeCategoryName(req.body?.name ?? req.body?.category);
    const sortOrder = normalizeIntegerOrNull(req.body?.sort_order) ?? 0;
    const isTournament = Number(req.body?.is_tournament ?? req.body?.isTournament ?? req.body?.tournament) === 1 ? 1 : 0;
    if (!name) {
      return res.status(400).json({ ok: false, message: "name is required" });
    }
    if (isSystemTournamentCategory(name)) {
      return res.status(409).json({ ok: false, code: "SYSTEM_CATEGORY_RESERVED", message: "This name is reserved for a system tournament category" });
    }

    const insertResult = await dbRunAsync(
      `
        INSERT INTO categories (name, sort_order, is_tournament, created_at, updated_at)
        VALUES (?, ?, ?, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
      `,
      [name, sortOrder, isTournament]
    );
    const createdRow = await loadCategoryById(insertResult?.lastID);
    return res.status(201).json({ ok: true, category: createdRow || null });
  } catch (error) {
    if (String(error?.message || "").includes("UNIQUE")) {
      return res.status(409).json({ ok: false, message: "Category with this name already exists" });
    }
    console.error("Failed to create category", error);
    return res.status(500).json({ ok: false, message: "Failed to create category" });
  }
});

app.patch("/categories/:id", requireAdmin, async (req, res) => {
  const categoryId = normalizePositiveInteger(req.params.id);
  const payloadId = normalizePositiveInteger(req.body?.id);
  const name = normalizeCategoryName(req.body?.name ?? req.body?.category);
  const sortOrder = normalizeIntegerOrNull(req.body?.sort_order) ?? 0;
  const isTournament = Number(req.body?.is_tournament ?? req.body?.isTournament ?? req.body?.tournament) === 1 ? 1 : 0;

  if (!categoryId) {
    return res.status(400).json({ ok: false, message: "Invalid category id" });
  }
  if (payloadId && payloadId !== categoryId) {
    return res.status(400).json({ ok: false, message: "Category id cannot be changed" });
  }
  if (!name) {
    return res.status(400).json({ ok: false, message: "name is required" });
  }

  try {
    const beforeRow = await loadCategoryById(categoryId);
    if (!beforeRow) {
      return res.status(404).json({ ok: false, message: "Category not found" });
    }
    if (isSystemTournamentCategory(beforeRow.name)) {
      return res.status(403).json({ ok: false, code: "SYSTEM_CATEGORY_READ_ONLY", message: "System tournament categories are read-only, including for global admins" });
    }
    if (isSystemTournamentCategory(name)) {
      return res.status(409).json({ ok: false, code: "SYSTEM_CATEGORY_RESERVED", message: "This name is reserved for a system tournament category" });
    }

    await dbRunAsync("BEGIN IMMEDIATE TRANSACTION");
    try {
      await dbRunAsync(
        `
          UPDATE categories
          SET name = ?, sort_order = ?, is_tournament = ?, updated_at = CURRENT_TIMESTAMP
          WHERE id = ?
        `,
        [name, sortOrder, isTournament, categoryId]
      );
      await dbRunAsync(
        "UPDATE icons SET category = ?, updated_at = CURRENT_TIMESTAMP WHERE lower(trim(COALESCE(category, ''))) = lower(trim(?))",
        [name, beforeRow.name]
      );
      await dbRunAsync(
        "UPDATE news SET category = ?, updated_at = CURRENT_TIMESTAMP WHERE lower(trim(COALESCE(category, ''))) = lower(trim(?))",
        [name, beforeRow.name]
      );
      await dbRunAsync(
        "UPDATE tournaments SET category = ?, updated_at = CURRENT_TIMESTAMP WHERE lower(trim(COALESCE(category, ''))) = lower(trim(?))",
        [name, beforeRow.name]
      );
      await dbRunAsync("COMMIT");
    } catch (txError) {
      await dbRunAsync("ROLLBACK").catch(() => {});
      throw txError;
    }

    const updatedRow = await loadCategoryById(categoryId);
    return res.json({ ok: true, category: updatedRow || null });
  } catch (error) {
    if (String(error?.message || "").includes("UNIQUE")) {
      return res.status(409).json({ ok: false, message: "Category with this name already exists" });
    }
    console.error("Failed to update category", error);
    return res.status(500).json({ ok: false, message: "Failed to update category" });
  }
});

app.delete("/categories/:id", requireAdmin, async (req, res) => {
  const categoryId = normalizePositiveInteger(req.params.id);
  if (!categoryId) {
    return res.status(400).json({ ok: false, message: "Invalid category id" });
  }

  try {
    const category = await loadCategoryById(categoryId);
    if (!category) {
      return res.status(404).json({ ok: false, message: "Category not found" });
    }
    if (isSystemTournamentCategory(category.name)) {
      return res.status(403).json({ ok: false, code: "SYSTEM_CATEGORY_READ_ONLY", message: "System tournament categories are read-only, including for global admins" });
    }
    const usage = await countCategoryReferences(category.name);
    if (usage.total > 0) {
      return res.status(409).json({
        ok: false,
        message: `Category is used by ${usage.total} record(s). Remove or reassign it before deleting.`,
        usage,
      });
    }

    await dbRunAsync("DELETE FROM categories WHERE id = ?", [categoryId]);
    return res.json({ ok: true });
  } catch (error) {
    console.error("Failed to delete category", error);
    return res.status(500).json({ ok: false, message: "Failed to delete category" });
  }
});

app.get("/local-websites", (_req, res, next) => {
  db.all(
    `
      SELECT
        lw.id,
        COALESCE(NULLIF(trim(lw.name), ''), NULLIF(trim(lw.url), '')) AS name,
        COALESCE(NULLIF(trim(lw.name), ''), NULLIF(trim(lw.url), '')) AS url,
        lw.country_id,
        lw.created_by,
        lw.updated_by,
        lw.created_at,
        lw.updated_at,
        a.name AS country_name,
        a.flag AS country_flag
      FROM local_websites lw
      LEFT JOIN associations a
        ON upper(trim(COALESCE(a.code, ''))) = upper(trim(COALESCE(lw.country_id, '')))
      WHERE trim(COALESCE(lw.name, lw.url, '')) <> ''
      ORDER BY lower(COALESCE(a.name, lw.country_id, '')) ASC, lower(COALESCE(lw.name, lw.url, '')) ASC, lw.id ASC
    `,
    (err, rows) => {
      if (err) return next(err);
      return res.json({ ok: true, local_websites: rows || [] });
    }
  );
});

app.post("/local-websites", requireAdmin, async (req, res) => {
  try {
    const actorPlayerId = getActorPlayerId(req.user);
    const name = normalizeLocalWebsiteName(req.body?.name ?? req.body?.url);
    const countryId = await resolveAssociationId(req.body?.country_id ?? req.body?.countryId ?? req.body?.country);

    if (!name) {
      return res.status(400).json({ ok: false, message: "name is required" });
    }
    if (!countryId) {
      return res.status(400).json({ ok: false, message: "country_id must reference an existing association" });
    }

    const insertResult = await dbRunAsync(
      `
        INSERT INTO local_websites (name, url, country_id, created_by, updated_by, created_at, updated_at)
        VALUES (?, ?, ?, ?, ?, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
      `,
      [name, name, countryId, actorPlayerId, actorPlayerId]
    );
    const createdRow = await loadLocalWebsiteById(insertResult?.lastID);
    return res.status(201).json({ ok: true, local_website: createdRow || null });
  } catch (error) {
    if (String(error?.message || "").includes("UNIQUE")) {
      return res.status(409).json({ ok: false, message: "Local website with this name already exists" });
    }
    console.error("Failed to create local website", error);
    return res.status(500).json({ ok: false, message: "Failed to create local website" });
  }
});

app.patch("/local-websites/:id", requireAdmin, async (req, res) => {
  try {
    const localWebsiteId = normalizePositiveInteger(req.params.id);
    const payloadId = normalizePositiveInteger(req.body?.id);
    const actorPlayerId = getActorPlayerId(req.user);
    const name = normalizeLocalWebsiteName(req.body?.name ?? req.body?.url);
    const countryId = await resolveAssociationId(req.body?.country_id ?? req.body?.countryId ?? req.body?.country);

    if (!localWebsiteId) {
      return res.status(400).json({ ok: false, message: "Invalid local website id" });
    }
    if (payloadId && payloadId !== localWebsiteId) {
      return res.status(400).json({ ok: false, message: "Local website id cannot be changed" });
    }
    if (!name) {
      return res.status(400).json({ ok: false, message: "name is required" });
    }
    if (!countryId) {
      return res.status(400).json({ ok: false, message: "country_id must reference an existing association" });
    }

    const beforeRow = await loadLocalWebsiteById(localWebsiteId);
    if (!beforeRow) {
      return res.status(404).json({ ok: false, message: "Local website not found" });
    }

    await dbRunAsync(
      `
        UPDATE local_websites
        SET
          name = ?,
          url = ?,
          country_id = ?,
          updated_by = ?,
          updated_at = CURRENT_TIMESTAMP
        WHERE id = ?
      `,
      [name, name, countryId, actorPlayerId, localWebsiteId]
    );
    const updatedRow = await loadLocalWebsiteById(localWebsiteId);
    return res.json({ ok: true, local_website: updatedRow || null });
  } catch (error) {
    if (String(error?.message || "").includes("UNIQUE")) {
      return res.status(409).json({ ok: false, message: "Local website with this name already exists" });
    }
    console.error("Failed to update local website", error);
    return res.status(500).json({ ok: false, message: "Failed to update local website" });
  }
});

app.delete("/local-websites/:id", requireAdmin, async (req, res) => {
  try {
    const localWebsiteId = normalizePositiveInteger(req.params.id);
    if (!localWebsiteId) {
      return res.status(400).json({ ok: false, message: "Invalid local website id" });
    }

    const localWebsite = await loadLocalWebsiteById(localWebsiteId);
    if (!localWebsite) {
      return res.status(404).json({ ok: false, message: "Local website not found" });
    }
    const usage = await countLocalWebsiteReferences(localWebsiteId);
    if (usage.total > 0) {
      return res.status(409).json({
        ok: false,
        message: `Local website is used by ${usage.total} record(s). Remove or reassign it before deleting.`,
        usage,
      });
    }

    await dbRunAsync("DELETE FROM local_websites WHERE id = ?", [localWebsiteId]);
    return res.json({ ok: true });
  } catch (error) {
    console.error("Failed to delete local website", error);
    return res.status(500).json({ ok: false, message: "Failed to delete local website" });
  }
});

async function loadChallengePeriodById(periodId) {
  const id = normalizeNullableText(periodId);
  if (!id) return null;
  return dbGetAsync(
    `
      SELECT
        id,
        name,
        short_name,
        description,
        logo,
        rivals_tournament_id,
        (
          SELECT COALESCE(
            NULLIF(trim(rivals_tournament.short_title), ''),
            NULLIF(trim(rivals_tournament.name), ''),
            rivals_tournament.id
          )
          FROM tournaments rivals_tournament
          WHERE upper(trim(COALESCE(rivals_tournament.id, '')))
            = upper(trim(COALESCE(challenge_periods.rivals_tournament_id, '')))
          LIMIT 1
        ) AS rivals_tournament_short_title,
        priority,
        max_matches_per_player,
        max_pending_requests_per_player,
        status,
        planning_starts_at,
        play_starts_at,
        play_ends_at,
        result_review_ends_at,
        created_by,
        updated_by,
        created_at,
        updated_at
      FROM challenge_periods
      WHERE id = ?
      LIMIT 1
    `,
    [id]
  );
}

function normalizeChallengePeriodPayload(payload) {
  const name = normalizeNullableText(payload?.name);
  const shortName = normalizeNullableText(payload?.short_name ?? payload?.shortName);
  const description = normalizeNullableText(payload?.description);
  const logo = normalizeNullableText(payload?.logo);
  const rivalsTournamentId = normalizeNullableText(
    payload?.rivals_tournament_id ?? payload?.rivalsTournamentId ?? payload?.rivals
  );
  const rawMaxMatchesPerPlayer = payload?.max_matches_per_player ?? payload?.maxMatchesPerPlayer;
  const rawMaxPendingRequestsPerPlayer = payload?.max_pending_requests_per_player
    ?? payload?.maxPendingRequestsPerPlayer;
  const maxMatchesPerPlayer = resolveMaxMatchesPerPlayer(rawMaxMatchesPerPlayer);
  const maxPendingRequestsPerPlayer = resolveMaxPendingRequestsPerPlayer(rawMaxPendingRequestsPerPlayer);
  const status = normalizeChallengePeriodStatus(payload?.status);
  const planningStartsAt = normalizeUtcTimestamp(payload?.planning_starts_at ?? payload?.planningStartsAt);
  const playStartsAt = normalizeUtcTimestamp(payload?.play_starts_at ?? payload?.playStartsAt);
  const playEndsAt = normalizeUtcTimestamp(payload?.play_ends_at ?? payload?.playEndsAt);
  const resultReviewEndsAt = normalizeUtcTimestamp(payload?.result_review_ends_at ?? payload?.resultReviewEndsAt);
  const priority = normalizeDisplayPriority(payload?.priority);

  return {
    name,
    short_name: shortName,
    description,
    logo,
    rivals_tournament_id: rivalsTournamentId,
    priority,
    max_matches_per_player: maxMatchesPerPlayer,
    max_pending_requests_per_player: maxPendingRequestsPerPlayer,
    status,
    planning_starts_at: planningStartsAt,
    play_starts_at: playStartsAt,
    play_ends_at: playEndsAt,
    result_review_ends_at: resultReviewEndsAt,
  };
}

async function resolveChallengePeriodRivalsTournamentId(value) {
  const requestedId = normalizeNullableText(value);
  if (!requestedId) return { id: null, error: "" };

  const tournament = await dbGetAsync(
    `
      SELECT id, ${tournamentTypeSql()} AS type, ${tournamentCategorySql()} AS category
      FROM tournaments
      WHERE upper(trim(COALESCE(id, ''))) = upper(trim(?))
      LIMIT 1
    `,
    [requestedId]
  );
  if (!tournament) {
    return { id: null, error: "Selected Rivals tournament was not found" };
  }
  if (tournament.type !== "Individuals" || tournament.category !== "Rivals") {
    return { id: null, error: "Selected tournament must have the Rivals category" };
  }
  return { id: normalizeNullableText(tournament.id), error: "" };
}

function normalizeChallengePlayerPeriodStatus(value) {
  const normalized = String(value || "").trim().toLowerCase();
  return CHALLENGE_PLAYER_PERIOD_STATUSES.has(normalized) ? normalized : "not_selected";
}

function normalizeChallengeRequestTimeOptions(payload) {
  const rawValues = [
    payload?.time_option_1_utc ?? payload?.timeOption1Utc,
    payload?.time_option_2_utc ?? payload?.timeOption2Utc,
    payload?.time_option_3_utc ?? payload?.timeOption3Utc,
  ];
  const values = rawValues.map((value) => normalizeUtcTimestamp(value));
  const invalidIndex = rawValues.findIndex((value, index) => String(value || "").trim() && !values[index]);
  if (invalidIndex >= 0) {
    return { options: values, error: `Time option ${invalidIndex + 1} is invalid` };
  }
  if (!values[0]) {
    return { options: [], error: "First time option is required" };
  }
  if (values[2] && !values[1]) {
    return { options: values, error: "Second time option is required before adding a third option" };
  }
  const filled = values.filter(Boolean);
  if (new Set(filled).size !== filled.length) {
    return { options: values, error: "Time options must be unique" };
  }
  return { options: values, error: "" };
}

function normalizeChallengeRequestFormatPayload(payload) {
  const allowsBo3 = payload?.allows_bo3 ?? payload?.allowsBo3;
  const allowsBo5 = payload?.allows_bo5 ?? payload?.allowsBo5;
  const normalizedBo3 = allowsBo3 === true || allowsBo3 === 1 || allowsBo3 === "1" || String(allowsBo3).toLowerCase() === "true";
  const normalizedBo5 = allowsBo5 === true || allowsBo5 === 1 || allowsBo5 === "1" || String(allowsBo5).toLowerCase() === "true";
  return {
    allows_bo3: normalizedBo3 ? 1 : 0,
    allows_bo5: normalizedBo5 ? 1 : 0,
  };
}

function buildChallengeRequestId(periodId, player1Id, player2Id) {
  const periodPart = normalizeEntityId(periodId).toLowerCase() || "period";
  const p1Part = normalizeEntityId(player1Id).toLowerCase() || "p1";
  const p2Part = normalizeEntityId(player2Id).toLowerCase() || "p2";
  return `challenge_request_${periodPart}_${p1Part}_${p2Part}_${Date.now().toString(36)}`;
}

function buildChallengeDuelId(periodId, requestId) {
  const periodPart = normalizeEntityId(periodId).toLowerCase() || "period";
  const requestPart = normalizeEntityId(requestId).toLowerCase() || "request";
  return `challenge_duel_${periodPart}_${requestPart}_${Date.now().toString(36)}`;
}

function isChallengeTimeWithinPeriod(timeUtc, period) {
  const time = Date.parse(String(timeUtc || ""));
  const start = Date.parse(String(period?.play_starts_at || ""));
  const end = Date.parse(String(period?.play_ends_at || ""));
  return Number.isFinite(time)
    && Number.isFinite(start)
    && Number.isFinite(end)
    && time >= start
    && time <= end;
}

function normalizeChallengeAssociationKey(value) {
  return normalizeEntityId(value);
}

function challengeAssociationsMatch(leftValue, rightValue) {
  const leftKey = normalizeChallengeAssociationKey(leftValue);
  const rightKey = normalizeChallengeAssociationKey(rightValue);
  return !!leftKey && !!rightKey && leftKey === rightKey;
}

function mapChallengeOpponent(row) {
  const associationId = normalizeNullableText(row?.association_id);
  const associationName = normalizeNullableText(row?.association_name);
  const capacity = buildChallengeMatchCapacity(row?.matches_count, row?.matches_limit);
  const tournamentProgress = buildChallengeTournamentProgress(
    row?.tournament_matches_played_count,
    row?.tpr_target_games,
    row?.tpr_target_games !== null && row?.tpr_target_games !== undefined,
    row?.tournament_matches_scheduled_count
  );
  return {
    player_id: normalizeNullableText(row?.player_id),
    bga_nickname: normalizeNullableText(row?.bga_nickname),
    name: normalizeNullableText(row?.name),
    avatar: normalizeNullableText(row?.avatar),
    profile_status: normalizeNullableText(row?.profile_status),
    bga_elo: normalizeIntegerOrNull(row?.bga_elo),
    gg_elo: normalizeNumberOrNull(row?.gg_elo),
    gg_rank: normalizeIntegerOrNull(row?.gg_rating_position),
    period_status: normalizeChallengePlayerPeriodStatus(row?.period_player_status),
    period_status_updated_at: normalizeNullableText(row?.period_status_updated_at),
    availability: mapChallengeAvailability(row),
    association: {
      id: associationId,
      name: associationName,
      flag: normalizeNullableText(row?.association_flag),
      timezone: normalizeNullableText(row?.team_timezone)
        || DEFAULT_TEAM_TIMEZONES[normalizeEntityId(associationId)]
        || "UTC",
    },
    pending_request_id: normalizeNullableText(row?.pending_request_id),
    is_current_player: Number(row?.is_current_player) === 1,
    is_same_association: Number(row?.is_same_association) === 1,
    has_rivals_match: Number(row?.has_rivals_match) === 1,
    can_invite: Number(row?.can_invite) === 1,
    tournament_wins: Math.max(0, Math.trunc(Number(row?.tournament_wins) || 0)),
    tournament_losses: Math.max(0, Math.trunc(Number(row?.tournament_losses) || 0)),
    ...capacity,
    ...tournamentProgress,
  };
}

function mapChallengeAvailability(row) {
  return [1, 2, 3]
    .map((index) => {
      const startUtc = normalizeNullableText(row?.[`availability_start_${index}_utc`]);
      const endUtc = normalizeNullableText(row?.[`availability_end_${index}_utc`]);
      return startUtc && endUtc ? { start_utc: startUtc, end_utc: endUtc } : null;
    })
    .filter(Boolean);
}

function isChallengeWholeHourInTimezone(timestamp, timezone) {
  const date = new Date(timestamp);
  if (Number.isNaN(date.getTime()) || date.getUTCMilliseconds() !== 0) return false;
  try {
    const parts = new Intl.DateTimeFormat("en-GB", {
      timeZone: timezone || "UTC",
      minute: "2-digit",
      second: "2-digit",
      hour12: false,
    }).formatToParts(date);
    const part = (type) => parts.find((item) => item.type === type)?.value || "";
    return part("minute") === "00" && part("second") === "00";
  } catch (_error) {
    return false;
  }
}

function normalizeChallengeAvailability(value, period, timezone) {
  if (!Array.isArray(value)) {
    return { error: "Availability must be an array" };
  }
  if (value.length > 3) {
    return { error: "You can select up to 3 playing periods" };
  }

  const periodStart = Date.parse(String(period?.play_starts_at || ""));
  const periodEnd = Date.parse(String(period?.play_ends_at || ""));
  const ranges = [];
  for (const item of value) {
    const startRaw = item?.start_utc ?? item?.startUtc;
    const endRaw = item?.end_utc ?? item?.endUtc;
    const start = Date.parse(String(startRaw || ""));
    const end = Date.parse(String(endRaw || ""));
    if (!Number.isFinite(start) || !Number.isFinite(end)) {
      return { error: "Each playing period must have a valid start and end time" };
    }
    if (start < periodStart || end > periodEnd || start >= end) {
      return { error: "Playing periods must be within the Challenge playing window" };
    }
    if ((end - start) % (60 * 60 * 1000) !== 0) {
      return { error: "Playing periods must use whole-hour durations" };
    }
    if (!isChallengeWholeHourInTimezone(start, timezone) || !isChallengeWholeHourInTimezone(end, timezone)) {
      return { error: "Playing periods must start and end on a whole hour" };
    }
    ranges.push({
      start_utc: new Date(start).toISOString(),
      end_utc: new Date(end).toISOString(),
      start,
      end,
    });
  }

  ranges.sort((left, right) => left.start - right.start || left.end - right.end);
  for (let index = 1; index < ranges.length; index += 1) {
    if (ranges[index].start < ranges[index - 1].end) {
      return { error: "Playing periods cannot overlap" };
    }
  }
  return {
    availability: ranges.map(({ start_utc, end_utc }) => ({ start_utc, end_utc })),
  };
}

function getManualChallengePlayerPeriodStatus(value) {
  const status = String(value || "").trim().toLowerCase();
  return CHALLENGE_PLAYER_PERIOD_STATUSES.has(status) ? status : null;
}

function validateChallengePeriodPayload(period) {
  if (!period.name) return "name is required";
  if (!period.max_matches_per_player) return "max_matches_per_player must be a positive integer";
  if (!period.max_pending_requests_per_player) {
    return "max_pending_requests_per_player must be a positive integer";
  }
  if (!period.planning_starts_at) return "planning_starts_at is required";
  if (!period.play_starts_at) return "play_starts_at is required";
  if (!period.play_ends_at) return "play_ends_at is required";
  if (!period.result_review_ends_at) return "result_review_ends_at is required";
  if (
    period.planning_starts_at > period.play_starts_at
    || period.play_starts_at >= period.play_ends_at
    || period.play_ends_at > period.result_review_ends_at
  ) {
    return "Dates must satisfy planning_starts_at <= play_starts_at < play_ends_at <= result_review_ends_at";
  }
  return "";
}

async function loadChallengePeriodPlayerStatus(periodId, playerId) {
  const normalizedPeriodId = normalizeNullableText(periodId);
  const normalizedPlayerId = normalizeNullableText(playerId);
  if (!normalizedPeriodId || !normalizedPlayerId) return null;
  return dbGetAsync(
    `
      SELECT
        period_id,
        player_id,
        status,
        availability_start_1_utc,
        availability_end_1_utc,
        availability_start_2_utc,
        availability_end_2_utc,
        availability_start_3_utc,
        availability_end_3_utc,
        created_at,
        status_updated_at,
        updated_at
      FROM challenge_period_players
      WHERE period_id = ?
        AND player_id = ?
      LIMIT 1
    `,
    [normalizedPeriodId, normalizedPlayerId]
  );
}

async function loadChallengeMatchProgressForPlayer(periodId, playerId, options = {}) {
  const normalizedPeriodId = normalizeNullableText(periodId);
  const normalizedPlayerId = normalizeNullableText(playerId);
  const excludedDuelId = normalizeNullableText(options.excludeDuelId);
  if (!normalizedPeriodId || !normalizedPlayerId) {
    return { matches_count: 0, matches_played_count: 0 };
  }
  const slotStatuses = Array.from(CHALLENGE_MATCH_SLOT_DUEL_STATUSES);
  const row = await dbGetAsync(
    `
      SELECT
        COUNT(*) AS matches_count,
        COALESCE(SUM(CASE WHEN status = 'Done' THEN 1 ELSE 0 END), 0) AS matches_played_count
      FROM duels
      WHERE challenge_period_id = ?
        AND source_type = 'challenge'
        AND deleted_at IS NULL
        AND status IN (${slotStatuses.map(() => "?").join(", ")})
        AND (player_1_id = ? OR player_2_id = ?)
        AND (? IS NULL OR id <> ?)
    `,
    [
      normalizedPeriodId,
      ...slotStatuses,
      normalizedPlayerId,
      normalizedPlayerId,
      excludedDuelId,
      excludedDuelId,
    ]
  );
  return {
    matches_count: Math.max(0, Number(row?.matches_count) || 0),
    matches_played_count: Math.max(0, Number(row?.matches_played_count) || 0),
  };
}

async function loadChallengeMatchCapacityForPlayer(period, playerId, options = {}) {
  const normalizedPlayerId = normalizeNullableText(playerId);
  const capacities = await loadChallengeMatchCapacities(db, {
    periodId: period?.id,
    playerIds: normalizedPlayerId ? [normalizedPlayerId] : [],
    maxMatchesPerPlayer: period?.max_matches_per_player,
    excludeDuelId: options.excludeDuelId,
  });
  return capacities[normalizedPlayerId]
    || buildChallengeMatchCapacity(0, period?.max_matches_per_player);
}

async function loadChallengeTournamentProgressForPlayer(period, playerId) {
  const tournamentId = normalizeNullableText(period?.rivals_tournament_id);
  const normalizedPlayerId = normalizeNullableText(playerId);
  return loadChallengeTournamentProgress(db, {
    rivalsTournamentId: tournamentId,
    playerId: normalizedPlayerId,
  });
}

function createChallengeTprTargetReachedError(progress, subject = "You") {
  const targetGames = Math.max(1, Number.parseInt(progress?.tpr_target_games, 10) || 10);
  const error = new Error(
    `${subject} ${subject === "You" ? "have" : "has"} already played or scheduled ${targetGames} `
      + `${targetGames === 1 ? "match" : "matches"} in this tournament and reached its TPR target`
  );
  error.httpStatus = 409;
  error.code = "challenge_tpr_target_reached";
  return error;
}

function getChallengePairBlockedMessage(period, subject = "These players") {
  const scope = normalizeNullableText(period?.rivals_tournament_id)
    ? "in the linked Rivals tournament"
    : "in this Challenge period";
  return subject === "You"
    ? `You already have a Challenge match with this opponent ${scope}`
    : `${subject} already have a Challenge match ${scope}`;
}

async function loadChallengeBlockingRivalsDuel(period, player1Id, player2Id, options = {}) {
  return loadChallengeBlockingRivalsPairDuel(db, {
    periodId: period?.id,
    rivalsTournamentId: period?.rivals_tournament_id,
    player1Id,
    player2Id,
    excludeDuelId: options.excludeDuelId,
  });
}

async function loadChallengeRequestById(periodId, requestId) {
  const normalizedPeriodId = normalizeNullableText(periodId);
  const normalizedRequestId = normalizeNullableText(requestId);
  if (!normalizedPeriodId || !normalizedRequestId) return null;
  return dbGetAsync(
    `
      SELECT *
      FROM challenge_requests
      WHERE period_id = ?
        AND id = ?
      LIMIT 1
    `,
    [normalizedPeriodId, normalizedRequestId]
  );
}

async function loadChallengeDuelByRequest(periodId, requestId) {
  const normalizedPeriodId = normalizeNullableText(periodId);
  const normalizedRequestId = normalizeNullableText(requestId);
  if (!normalizedPeriodId || !normalizedRequestId) return null;
  return dbGetAsync(
    `
      SELECT *
      FROM duels
      WHERE challenge_period_id = ?
        AND challenge_request_id = ?
        AND source_type = 'challenge'
        AND deleted_at IS NULL
      LIMIT 1
    `,
    [normalizedPeriodId, normalizedRequestId]
  );
}

async function loadChallengeDuelById(periodId, duelId, options = {}) {
  const normalizedPeriodId = normalizeNullableText(periodId);
  const normalizedDuelId = normalizeNullableText(duelId);
  if (!normalizedPeriodId || !normalizedDuelId) return null;
  return dbGetAsync(
    `
      SELECT *
      FROM duels
      WHERE challenge_period_id = ?
        AND id = ?
        AND source_type = 'challenge'
        ${options.includeDeleted ? "" : "AND deleted_at IS NULL"}
      LIMIT 1
    `,
    [normalizedPeriodId, normalizedDuelId]
  );
}

async function resolveChallengeDuelCancelledByPlayerId(duel) {
  const explicitPlayerId = normalizeNullableText(duel?.cancelled_by_player_id);
  if (explicitPlayerId) return explicitPlayerId;
  if (duel?.status !== "Cancelled" || duel?.cancellation_reason !== "another_match_accepted") return null;

  const periodId = normalizeNullableText(duel?.challenge_period_id);
  const duelId = normalizeNullableText(duel?.id);
  const participantIds = [duel?.player_1_id, duel?.player_2_id]
    .map(normalizeNullableText)
    .filter(Boolean);
  if (!periodId || !duelId || participantIds.length !== 2) return null;

  const slotStatuses = Array.from(CHALLENGE_MATCH_SLOT_DUEL_STATUSES);
  const rows = await dbAllAsync(
    `
      SELECT player_1_id, player_2_id
      FROM duels
      WHERE challenge_period_id = ?
        AND id <> ?
        AND source_type = 'challenge'
        AND deleted_at IS NULL
        AND status IN (${slotStatuses.map(() => "?").join(", ")})
        AND (
          player_1_id IN (?, ?)
          OR player_2_id IN (?, ?)
        )
    `,
    [
      periodId,
      duelId,
      ...slotStatuses,
      participantIds[0],
      participantIds[1],
      participantIds[0],
      participantIds[1],
    ]
  );
  const matchedPlayerIds = participantIds.filter((playerId) => (
    (rows || []).some((row) => (
      normalizeNullableText(row?.player_1_id) === playerId
      || normalizeNullableText(row?.player_2_id) === playerId
    ))
  ));
  if (matchedPlayerIds.length === 1) return matchedPlayerIds[0];

  const updatedByPlayerId = normalizeNullableText(duel?.updated_by);
  return participantIds.includes(updatedByPlayerId) ? updatedByPlayerId : null;
}

function mapChallengeRequest(row) {
  if (!row) return null;
  return {
    id: row.id,
    period_id: row.period_id,
    player_1_id: row.player_1_id,
    player_2_id: row.player_2_id,
    created_by_player_id: row.created_by_player_id,
    awaiting_player_id: row.awaiting_player_id,
    status: row.status,
    time_option_1_utc: row.time_option_1_utc,
    time_option_2_utc: row.time_option_2_utc,
    time_option_3_utc: row.time_option_3_utc,
    allows_bo3: Number(row.allows_bo3) === 1,
    allows_bo5: Number(row.allows_bo5) === 1,
    comment: row.comment || null,
    accepted_time_utc: row.accepted_time_utc || null,
    accepted_format: row.accepted_format || null,
    hidden_by_creator_at: row.hidden_by_creator_at || null,
    has_counter_offer: Number(row.has_counter_offer) === 1,
    created_at: row.created_at,
    updated_at: row.updated_at,
  };
}

function mapChallengeRequestPlayer(row, prefix) {
  if (!row) return null;
  const playerId = normalizeNullableText(row[`${prefix}_player_id`]);
  if (!playerId) return null;
  const associationId = normalizeNullableText(row[`${prefix}_association_id`]);
  const associationName = normalizeNullableText(row[`${prefix}_association_name`]);
  return {
    player_id: playerId,
    bga_nickname: normalizeNullableText(row[`${prefix}_bga_nickname`]),
    name: normalizeNullableText(row[`${prefix}_name`]),
    avatar: normalizeNullableText(row[`${prefix}_avatar`]),
    bga_elo: normalizeIntegerOrNull(row[`${prefix}_bga_elo`]),
    gg_elo: normalizeNumberOrNull(row[`${prefix}_gg_elo`]),
    gg_rank: normalizeIntegerOrNull(row[`${prefix}_gg_rating_position`]),
    association: {
      id: associationId,
      name: associationName,
      flag: normalizeNullableText(row[`${prefix}_association_flag`]),
      timezone: normalizeNullableText(row[`${prefix}_team_timezone`])
        || DEFAULT_TEAM_TIMEZONES[normalizeEntityId(associationId)]
        || "UTC",
    },
  };
}

function mapChallengeRequestWithPlayers(row) {
  const request = mapChallengeRequest(row);
  if (!request) return null;
  return {
    ...request,
    player_1: mapChallengeRequestPlayer(row, "p1"),
    player_2: mapChallengeRequestPlayer(row, "p2"),
    duel: row?.duel_id ? {
      id: row.duel_id,
      status: row.duel_status,
      time_utc: row.duel_time_utc,
      duel_format: row.duel_format,
      rating: row.duel_rating,
      dw1: normalizeIntegerOrNull(row.duel_dw1),
      dw2: normalizeIntegerOrNull(row.duel_dw2),
      cancelled_by_player_id: row.duel_cancelled_by_player_id || null,
      cancellation_reason: row.duel_cancellation_reason || null,
      cancelled_at: row.duel_cancelled_at || null,
      deleted_at: row.duel_deleted_at || null,
    } : null,
  };
}

async function attachGamesToChallengeRequests(requests) {
  const normalizedRequests = Array.isArray(requests) ? requests.filter(Boolean) : [];
  const duelIds = Array.from(new Set(
    normalizedRequests
      .map((request) => normalizeNullableText(request?.duel?.id))
      .filter(Boolean)
  ));
  if (!duelIds.length) return normalizedRequests;

  const gameRows = await new Promise((resolve, reject) => {
    loadGamesByDuelIds(duelIds, (gamesErr, rows) => {
      if (gamesErr) {
        reject(gamesErr);
        return;
      }
      resolve(rows || []);
    });
  });
  const gamesByDuelId = new Map();
  (Array.isArray(gameRows) ? gameRows : []).forEach((game) => {
    const duelId = normalizeNullableText(game?.duel_id);
    if (!duelId) return;
    if (!gamesByDuelId.has(duelId)) gamesByDuelId.set(duelId, []);
    gamesByDuelId.get(duelId).push(game);
  });
  normalizedRequests.forEach((request) => {
    const duelId = normalizeNullableText(request?.duel?.id);
    if (!duelId || !request.duel) return;
    request.duel.games = gamesByDuelId.get(duelId) || [];
  });
  return normalizedRequests;
}

async function loadChallengePlayerProfileContext(playerId) {
  const normalizedPlayerId = normalizeNullableText(playerId);
  if (!normalizedPlayerId) return null;
  return dbGetAsync(
    `
      SELECT
        p.id AS player_id,
        p.bga_nickname,
        p.name,
        p.avatar,
        p.status AS profile_status,
        p.bga_elo,
        p.gg_elo,
        p.gg_rating_position,
        COALESCE(NULLIF(trim(t.id), ''), NULLIF(trim(a.code), ''), NULLIF(trim(p.association), '')) AS association_id,
        COALESCE(NULLIF(trim(t.name), ''), NULLIF(trim(a.name), ''), NULLIF(trim(p.association), '')) AS association_name,
        COALESCE(NULLIF(trim(t.flag), ''), NULLIF(trim(t.logo), ''), NULLIF(trim(a.flag), '')) AS association_flag,
        NULLIF(trim(t.timezone), '') AS team_timezone
      FROM profiles p
      LEFT JOIN associations a
        ON upper(trim(COALESCE(a.code, ''))) = upper(trim(COALESCE(p.association, '')))
        OR lower(trim(COALESCE(a.name, ''))) = lower(trim(COALESCE(p.association, '')))
      LEFT JOIN teams t
        ON upper(trim(COALESCE(t.id, ''))) = upper(trim(COALESCE(p.association, '')))
        OR lower(trim(COALESCE(t.name, ''))) = lower(trim(COALESCE(p.association, '')))
        OR upper(trim(COALESCE(t.id, ''))) = upper(trim(COALESCE(a.code, '')))
        OR lower(trim(COALESCE(t.name, ''))) = lower(trim(COALESCE(a.name, '')))
      WHERE trim(COALESCE(p.id, '')) = trim(?)
        AND p.deleted_at IS NULL
      LIMIT 1
    `,
    [normalizedPlayerId]
  );
}

function mapChallengePeriodForPlayer(row) {
  const playerStatus = normalizeChallengePlayerPeriodStatus(row?.player_status);
  const progress = buildChallengeMatchProgress(
    row?.matches_count,
    row?.matches_played_count,
    row?.max_matches_per_player
  );
  const tournamentProgress = buildChallengeTournamentProgress(
    row?.tournament_matches_played_count,
    row?.tpr_target_games,
    !!normalizeNullableText(row?.rivals_tournament_id)
      && row?.tpr_target_games !== null
      && row?.tpr_target_games !== undefined,
    row?.tournament_matches_scheduled_count
  );

  return {
    id: row.id,
    name: row.name,
    short_name: row.short_name,
    description: row.description,
    logo: row.logo,
    rivals_tournament_id: row.rivals_tournament_id || null,
    rivals_tournament_short_title: normalizeNullableText(row?.rivals_tournament_short_title),
    max_matches_per_player: normalizePositiveInteger(row.max_matches_per_player) || 1,
    max_pending_requests_per_player: normalizePositiveInteger(row.max_pending_requests_per_player) || 3,
    status: row.status,
    planning_starts_at: row.planning_starts_at,
    play_starts_at: row.play_starts_at,
    play_ends_at: row.play_ends_at,
    result_review_ends_at: row.result_review_ends_at,
    player_status: playerStatus,
    ...progress,
    ...tournamentProgress,
    has_sent_request: Number(row.has_sent_request) === 1,
    availability: mapChallengeAvailability(row),
  };
}

async function loadChallengePlayerTimeContext(playerId) {
  const normalizedPlayerId = normalizeNullableText(playerId);
  if (!normalizedPlayerId) {
    return {
      association_id: null,
      association_name: null,
      association_flag: null,
      timezone: "UTC",
    };
  }

  const row = await dbGetAsync(
    `
      SELECT
        COALESCE(NULLIF(trim(t.id), ''), NULLIF(trim(a.code), ''), NULLIF(trim(p.association), '')) AS association_id,
        COALESCE(NULLIF(trim(t.name), ''), NULLIF(trim(a.name), ''), NULLIF(trim(p.association), '')) AS association_name,
        COALESCE(NULLIF(trim(t.flag), ''), NULLIF(trim(t.logo), ''), NULLIF(trim(a.flag), '')) AS association_flag,
        NULLIF(trim(t.timezone), '') AS team_timezone
      FROM profiles p
      LEFT JOIN associations a
        ON upper(trim(COALESCE(a.code, ''))) = upper(trim(COALESCE(p.association, '')))
        OR lower(trim(COALESCE(a.name, ''))) = lower(trim(COALESCE(p.association, '')))
      LEFT JOIN teams t
        ON upper(trim(COALESCE(t.id, ''))) = upper(trim(COALESCE(p.association, '')))
        OR lower(trim(COALESCE(t.name, ''))) = lower(trim(COALESCE(p.association, '')))
        OR upper(trim(COALESCE(t.id, ''))) = upper(trim(COALESCE(a.code, '')))
        OR lower(trim(COALESCE(t.name, ''))) = lower(trim(COALESCE(a.name, '')))
      WHERE trim(COALESCE(p.id, '')) = trim(?)
        AND p.deleted_at IS NULL
      LIMIT 1
    `,
    [normalizedPlayerId]
  );
  const associationId = normalizeNullableText(row?.association_id);
  const associationName = normalizeNullableText(row?.association_name);
  return {
    association_id: associationId,
    association_name: associationName,
    association_flag: normalizeNullableText(row?.association_flag),
    timezone: normalizeNullableText(row?.team_timezone) || DEFAULT_TEAM_TIMEZONES[normalizeEntityId(associationId)] || "UTC",
  };
}

async function loadChallengePlayerActivity(playerId) {
  const normalizedPlayerId = normalizeNullableText(playerId);
  const empty = { has_sent_request: false, has_challenge_match: false, has_rivals_match: false, has_activity: false };
  if (!normalizedPlayerId) return empty;

  const row = await dbGetAsync(
    `
      SELECT
        EXISTS (
          SELECT 1
          FROM challenge_requests cr
          WHERE trim(COALESCE(cr.created_by_player_id, '')) = trim(?)
          LIMIT 1
        ) AS has_sent_request,
        EXISTS (
          SELECT 1
          FROM duels challenge_duel
          WHERE challenge_duel.deleted_at IS NULL
            AND (
              challenge_duel.source_type = 'challenge'
              OR trim(COALESCE(challenge_duel.challenge_period_id, '')) <> ''
            )
            AND lower(trim(COALESCE(challenge_duel.status, ''))) IN ('planned', 'in progress', 'done')
            AND (
              trim(COALESCE(challenge_duel.player_1_id, '')) = trim(?)
              OR trim(COALESCE(challenge_duel.player_2_id, '')) = trim(?)
            )
          LIMIT 1
        ) AS has_challenge_match,
        EXISTS (
          SELECT 1
          FROM challenge_periods cp
          WHERE trim(COALESCE(cp.rivals_tournament_id, '')) <> ''
            AND EXISTS (
              SELECT 1
              ${buildChallengeTournamentDuelsSql("cp.rivals_tournament_id", "played")}
                AND (
                  trim(COALESCE(tournament_duel.player_1_id, '')) = trim(?)
                  OR trim(COALESCE(tournament_duel.player_2_id, '')) = trim(?)
                )
              LIMIT 1
            )
          LIMIT 1
        ) AS has_rivals_match
    `,
    [normalizedPlayerId, normalizedPlayerId, normalizedPlayerId, normalizedPlayerId, normalizedPlayerId]
  );

  const result = {
    has_sent_request: Number(row?.has_sent_request) === 1,
    has_challenge_match: Number(row?.has_challenge_match) === 1,
    has_rivals_match: Number(row?.has_rivals_match) === 1,
  };
  result.has_activity = result.has_sent_request || result.has_challenge_match || result.has_rivals_match;
  return result;
}

app.get("/challenge-periods/player", async (req, res) => {
  const playerId = normalizeNullableText(req.user?.player_id);
  const includeHistory = req.query.include_history === "1";
  const slotStatuses = Array.from(CHALLENGE_MATCH_SLOT_DUEL_STATUSES);

  try {
    const timeContext = await loadChallengePlayerTimeContext(playerId);
    const rows = await dbAllAsync(
      `
        SELECT
          cp.id,
          cp.name,
          cp.short_name,
          cp.description,
          cp.logo,
          cp.rivals_tournament_id,
          COALESCE(
            NULLIF(trim(rivals_tournament.short_title), ''),
            NULLIF(trim(rivals_tournament.name), ''),
            rivals_tournament.id
          ) AS rivals_tournament_short_title,
          cp.max_matches_per_player,
          cp.max_pending_requests_per_player,
          cp.status,
          cp.planning_starts_at,
          cp.play_starts_at,
          cp.play_ends_at,
          cp.result_review_ends_at,
          CASE
            WHEN rivals_tournament.id IS NULL THEN NULL
            ELSE COALESCE(rivals_tournament.tpr_target_games, 10)
          END AS tpr_target_games,
          COALESCE(cpp.status, 'not_selected') AS player_status,
          EXISTS (
            SELECT 1
            FROM challenge_requests cr
            WHERE cr.period_id = cp.id
              AND cr.created_by_player_id = ?
            LIMIT 1
          ) AS has_sent_request,
          (
            SELECT COUNT(*)
            FROM duels player_duel
            WHERE player_duel.challenge_period_id = cp.id
              AND player_duel.source_type = 'challenge'
              AND player_duel.deleted_at IS NULL
              AND player_duel.status IN (${slotStatuses.map(() => "?").join(", ")})
              AND (player_duel.player_1_id = ? OR player_duel.player_2_id = ?)
          ) AS matches_count,
          (
            SELECT COUNT(*)
            FROM duels played_duel
            WHERE played_duel.challenge_period_id = cp.id
              AND played_duel.source_type = 'challenge'
              AND played_duel.deleted_at IS NULL
              AND played_duel.status = 'Done'
              AND (played_duel.player_1_id = ? OR played_duel.player_2_id = ?)
          ) AS matches_played_count,
          (
            SELECT COUNT(*)
            ${buildChallengeTournamentDuelsSql("rivals_tournament.id", "played")}
              AND (tournament_duel.player_1_id = ? OR tournament_duel.player_2_id = ?)
          ) AS tournament_matches_played_count,
          (
            SELECT COUNT(*)
            ${buildChallengeTournamentDuelsSql("rivals_tournament.id", "scheduled")}
              AND (tournament_duel.player_1_id = ? OR tournament_duel.player_2_id = ?)
          ) AS tournament_matches_scheduled_count,
          cpp.availability_start_1_utc,
          cpp.availability_end_1_utc,
          cpp.availability_start_2_utc,
          cpp.availability_end_2_utc,
          cpp.availability_start_3_utc,
          cpp.availability_end_3_utc
        FROM challenge_periods cp
        LEFT JOIN challenge_period_players cpp
          ON cpp.period_id = cp.id
         AND cpp.player_id = ?
        LEFT JOIN tournaments rivals_tournament
          ON upper(trim(COALESCE(rivals_tournament.id, ''))) = upper(trim(COALESCE(cp.rivals_tournament_id, '')))
        WHERE (? = 1 OR cp.status IN ('draft', 'planning_open', 'active', 'result_review'))
        ORDER BY datetime(cp.planning_starts_at) DESC, datetime(cp.play_starts_at) DESC, cp.id ASC
      `,
      [
        playerId,
        ...slotStatuses,
        playerId,
        playerId,
        playerId,
        playerId,
        playerId,
        playerId,
        playerId,
        playerId,
        playerId,
        includeHistory ? 1 : 0,
      ]
    );
    const playerActivity = await loadChallengePlayerActivity(playerId);
    return res.json({
      ok: true,
      player_id: playerId,
      player_time_context: timeContext,
      player_challenge_activity: playerActivity,
      challenge_periods: (rows || []).map(mapChallengePeriodForPlayer),
    });
  } catch (error) {
    console.error("Failed to load player challenge periods", error);
    return res.status(500).json({ ok: false, message: "Failed to load Challenge periods" });
  }
});

app.get("/challenge-periods/:id/eligible-opponents", async (req, res) => {
  const periodId = normalizeNullableText(req.params.id);
  const playerId = normalizeNullableText(req.user?.player_id);

  if (!periodId) {
    return res.status(400).json({ ok: false, message: "Invalid Challenge period id" });
  }

  try {
    const [period, currentProfile, currentPeriodStatus, currentMatchProgress] = await Promise.all([
      loadChallengePeriodById(periodId),
      loadChallengePlayerProfileContext(playerId),
      loadChallengePeriodPlayerStatus(periodId, playerId),
      loadChallengeMatchProgressForPlayer(periodId, playerId),
    ]);

    if (!period || !["planning_open", "active", "result_review"].includes(period.status)) {
      return res.status(404).json({ ok: false, message: "Open Challenge period not found" });
    }
    const currentStatus = normalizeChallengePlayerPeriodStatus(currentPeriodStatus?.status);
    const currentMatchesCount = currentMatchProgress.matches_count;
    const currentCapacity = buildChallengeMatchCapacity(currentMatchesCount, period.max_matches_per_player);
    const currentTournamentProgress = await loadChallengeTournamentProgressForPlayer(period, playerId);
    const canCreateRequests = ["planning_open", "active"].includes(period.status)
      && !!currentProfile
      && isChallengePlayerRequestEligibleStatus(currentStatus)
      && !currentCapacity.is_match_limit_reached
      && !currentTournamentProgress.is_tpr_target_reached;
    const canListOpponents = ["planning_open", "active"].includes(period.status);
    const eligibilityReasons = [];
    if (!["planning_open", "active"].includes(period.status)) eligibilityReasons.push("period_closed");
    if (playerId && !currentProfile) eligibilityReasons.push("profile_required");
    if (currentProfile && !isChallengePlayerRequestEligibleStatus(currentStatus)) {
      eligibilityReasons.push("current_player_unavailable");
    }
    if (currentCapacity.is_match_limit_reached) eligibilityReasons.push("current_player_match_limit");
    if (currentTournamentProgress.is_tpr_target_reached) {
      eligibilityReasons.push("current_player_tpr_target_reached");
    }

    const slotStatuses = Array.from(CHALLENGE_MATCH_SLOT_DUEL_STATUSES);
    const pairStatuses = Array.from(CHALLENGE_RIVALS_PAIR_DUEL_STATUSES);
    const pairScopeSql = normalizeNullableText(period.rivals_tournament_id)
      ? "upper(trim(COALESCE(pair_period.rivals_tournament_id, ''))) = upper(trim(?))"
      : "pair_duel.challenge_period_id = ?";
    const pairScopeValue = normalizeNullableText(period.rivals_tournament_id) || periodId;
    const [rows, pairRows, pendingRows, tournamentProgressRows] = await Promise.all([
      dbAllAsync(
      `
        SELECT
          p.id AS player_id,
          p.bga_nickname,
          p.name,
          p.avatar,
          p.status AS profile_status,
          p.bga_elo,
          p.gg_elo,
          p.gg_rating_position,
          COALESCE(cpp.status, 'not_selected') AS period_player_status,
          cpp.status_updated_at AS period_status_updated_at,
          cpp.availability_start_1_utc,
          cpp.availability_end_1_utc,
          cpp.availability_start_2_utc,
          cpp.availability_end_2_utc,
          cpp.availability_start_3_utc,
          cpp.availability_end_3_utc,
          COALESCE(NULLIF(trim(t.id), ''), NULLIF(trim(a.code), ''), NULLIF(trim(p.association), '')) AS association_id,
          COALESCE(NULLIF(trim(t.name), ''), NULLIF(trim(a.name), ''), NULLIF(trim(p.association), '')) AS association_name,
          COALESCE(NULLIF(trim(t.flag), ''), NULLIF(trim(t.logo), ''), NULLIF(trim(a.flag), '')) AS association_flag,
          NULLIF(trim(t.timezone), '') AS team_timezone,
          (
            SELECT COUNT(*)
            FROM duels player_duel
            WHERE player_duel.challenge_period_id = ?
              AND player_duel.source_type = 'challenge'
              AND player_duel.deleted_at IS NULL
              AND player_duel.status IN (${slotStatuses.map(() => "?").join(", ")})
              AND (player_duel.player_1_id = p.id OR player_duel.player_2_id = p.id)
          ) AS matches_count
        FROM profiles p
        LEFT JOIN challenge_period_players cpp
          ON trim(COALESCE(cpp.player_id, '')) = trim(COALESCE(p.id, ''))
         AND cpp.period_id = ?
        LEFT JOIN associations a
          ON upper(trim(COALESCE(a.code, ''))) = upper(trim(COALESCE(p.association, '')))
          OR lower(trim(COALESCE(a.name, ''))) = lower(trim(COALESCE(p.association, '')))
        LEFT JOIN teams t
          ON upper(trim(COALESCE(t.id, ''))) = upper(trim(COALESCE(p.association, '')))
          OR lower(trim(COALESCE(t.name, ''))) = lower(trim(COALESCE(p.association, '')))
          OR upper(trim(COALESCE(t.id, ''))) = upper(trim(COALESCE(a.code, '')))
          OR lower(trim(COALESCE(t.name, ''))) = lower(trim(COALESCE(a.name, '')))
        WHERE p.deleted_at IS NULL
          AND COALESCE(cpp.status, 'not_selected') IN ('available', 'not_selected')
        ORDER BY
          CASE WHEN COALESCE(cpp.status, 'not_selected') = 'available' THEN 0 ELSE 1 END,
          cpp.status_updated_at ASC,
          p.bga_nickname COLLATE NOCASE ASC,
          p.id COLLATE NOCASE ASC
      `,
        [periodId, ...slotStatuses, periodId]
      ),
      playerId ? dbAllAsync(
        `
          SELECT
            pair_duel.player_1_id,
            pair_duel.player_2_id
          FROM duels pair_duel
          INNER JOIN challenge_periods pair_period
            ON pair_period.id = pair_duel.challenge_period_id
          WHERE pair_duel.source_type = 'challenge'
            AND pair_duel.deleted_at IS NULL
            AND pair_duel.status IN (${pairStatuses.map(() => "?").join(", ")})
            AND ${pairScopeSql}
            AND (pair_duel.player_1_id = ? OR pair_duel.player_2_id = ?)
        `,
        [...pairStatuses, pairScopeValue, playerId, playerId]
      ) : Promise.resolve([]),
      playerId ? dbAllAsync(
        `
          SELECT id, player_1_id, player_2_id
          FROM challenge_requests
          WHERE period_id = ?
            AND status = 'pending'
            AND (player_1_id = ? OR player_2_id = ?)
        `,
        [periodId, playerId, playerId]
      ) : Promise.resolve([]),
      period.rivals_tournament_id ? loadChallengeTournamentRecords(db, {
        tournamentId: period.rivals_tournament_id,
      }) : Promise.resolve([]),
    ]);

    const pairOpponentIds = new Set();
    (pairRows || []).forEach((row) => {
      const player1 = normalizeNullableText(row?.player_1_id);
      const player2 = normalizeNullableText(row?.player_2_id);
      const opponentId = player1 === playerId ? player2 : player2 === playerId ? player1 : null;
      if (opponentId) pairOpponentIds.add(opponentId);
    });
    const pendingRequestByOpponentId = new Map();
    (pendingRows || []).forEach((row) => {
      const player1 = normalizeNullableText(row?.player_1_id);
      const player2 = normalizeNullableText(row?.player_2_id);
      const opponentId = player1 === playerId ? player2 : player2 === playerId ? player1 : null;
      if (opponentId && !pendingRequestByOpponentId.has(opponentId)) {
        pendingRequestByOpponentId.set(opponentId, normalizeNullableText(row?.id));
      }
    });
    const tournamentResultsByPlayerId = new Map(
      (tournamentProgressRows || []).map((row) => [
        normalizeNullableText(row?.player_id),
        {
          tournament_matches_played_count: Math.max(0, Number(row?.tournament_matches_played_count) || 0),
          tournament_matches_scheduled_count: Math.max(0, Number(row?.tournament_matches_scheduled_count) || 0),
          tournament_wins: Math.max(0, Number(row?.tournament_wins) || 0),
          tournament_losses: Math.max(0, Number(row?.tournament_losses) || 0),
        },
      ])
    );

    const blockedCounts = {
      same_association: 0,
      match_limit: 0,
      tpr_target_reached: 0,
      rivals_match: 0,
      pending_request: 0,
      current_player_ineligible: canCreateRequests ? 0 : 1,
    };
    const currentAssociation = currentProfile?.association_id || currentProfile?.association_name || null;
    const allPlayers = [];
    const availableOpponents = [];
    const requestCandidates = [];
    const seenOpponentIds = new Set();

    for (const row of rows || []) {
      const opponentId = normalizeNullableText(row?.player_id);
      if (!opponentId || seenOpponentIds.has(opponentId)) continue;
      seenOpponentIds.add(opponentId);
      const opponentAssociation = row?.association_id || row?.association_name;
      const isCurrentPlayer = opponentId === playerId;
      const isSameAssociation = !isCurrentPlayer && challengeAssociationsMatch(currentAssociation, opponentAssociation);
      const hasRivalsMatch = pairOpponentIds.has(opponentId);
      const pendingRequestId = pendingRequestByOpponentId.get(opponentId) || null;
      const capacity = buildChallengeMatchCapacity(row?.matches_count, period.max_matches_per_player);
      const tournamentResult = tournamentResultsByPlayerId.get(opponentId) || {
        tournament_matches_played_count: 0,
        tournament_matches_scheduled_count: 0,
        tournament_wins: 0,
        tournament_losses: 0,
      };
      const tournamentProgress = buildChallengeTournamentProgress(
        tournamentResult.tournament_matches_played_count,
        currentTournamentProgress.tpr_target_games,
        currentTournamentProgress.tpr_target_games !== null,
        tournamentResult.tournament_matches_scheduled_count
      );
      const periodStatus = normalizeChallengePlayerPeriodStatus(row?.period_player_status);
      const opponentCanBeRequested = isChallengePlayerRequestEligibleStatus(periodStatus)
        && !capacity.is_match_limit_reached
        && !tournamentProgress.is_tpr_target_reached;
      const canInvite = canCreateRequests
        && opponentCanBeRequested
        && !isCurrentPlayer
        && !isSameAssociation
        && !hasRivalsMatch
        && !pendingRequestId;
      const mappedOpponent = mapChallengeOpponent({
        ...row,
        ...tournamentProgress,
        ...tournamentResult,
        matches_limit: period.max_matches_per_player,
        pending_request_id: pendingRequestId,
        is_current_player: isCurrentPlayer ? 1 : 0,
        is_same_association: isSameAssociation ? 1 : 0,
        has_rivals_match: hasRivalsMatch ? 1 : 0,
        can_invite: canInvite ? 1 : 0,
      });

      if (periodStatus === "available") {
        if (isSameAssociation) blockedCounts.same_association += 1;
        if (capacity.is_match_limit_reached) blockedCounts.match_limit += 1;
        if (tournamentProgress.is_tpr_target_reached) blockedCounts.tpr_target_reached += 1;
        if (hasRivalsMatch) blockedCounts.rivals_match += 1;
        if (pendingRequestId) blockedCounts.pending_request += 1;
        if (canListOpponents && !capacity.is_match_limit_reached) {
          if (isCurrentPlayer) {
            allPlayers.unshift(mappedOpponent);
            if (!tournamentProgress.is_tpr_target_reached) availableOpponents.unshift(mappedOpponent);
          } else {
            allPlayers.push(mappedOpponent);
            if (
              !tournamentProgress.is_tpr_target_reached
              && (!playerId || (!isSameAssociation && !hasRivalsMatch && !pendingRequestId))
            ) {
              availableOpponents.push(mappedOpponent);
            }
          }
        }
      }

      if (canInvite) requestCandidates.push(mappedOpponent);
    }

    return res.json({
      ok: true,
      period: mapChallengePeriodForPlayer({
        ...period,
        player_status: currentStatus,
        matches_count: currentMatchesCount,
        matches_played_count: currentMatchProgress.matches_played_count,
        ...currentTournamentProgress,
      }),
      current_player: currentProfile ? mapChallengeOpponent({
        ...currentProfile,
        ...currentTournamentProgress,
        ...(tournamentResultsByPlayerId.get(playerId) || {
          tournament_wins: 0,
          tournament_losses: 0,
        }),
        period_player_status: currentStatus,
        matches_count: currentMatchesCount,
        matches_limit: period.max_matches_per_player,
        pending_request_id: null,
        is_current_player: 1,
      }) : null,
      eligibility: {
        can_use_challenges: true,
        can_create_requests: canCreateRequests,
        reasons: eligibilityReasons,
      },
      available_opponents: availableOpponents,
      all_players: allPlayers,
      request_candidates: requestCandidates,
      blocked_counts: blockedCounts,
    });
  } catch (error) {
    console.error("Failed to load Challenge eligible opponents", error);
    return res.status(500).json({ ok: false, message: "Failed to load available opponents" });
  }
});

app.post("/challenge-periods/:id/potential-bounties", async (req, res) => {
  res.set("Cache-Control", "private, no-store");
  const periodId = normalizeNullableText(req.params.id);
  const playerId = normalizeNullableText(req.user?.player_id);
  const rawOpponentIds = req.body?.opponent_ids ?? req.body?.opponentIds;
  const requestedOpponentIds = (Array.isArray(rawOpponentIds) ? rawOpponentIds : [rawOpponentIds])
    .map(normalizeNullableText)
    .filter(Boolean);
  const opponentIds = Array.from(new Set(requestedOpponentIds)).slice(0, 500);

  if (!periodId) {
    return res.status(400).json({ ok: false, message: "Invalid Challenge period id" });
  }
  if (!playerId) {
    return res.status(403).json({ ok: false, message: "Linked player profile is required" });
  }

  try {
    const [period, currentProfile] = await Promise.all([
      loadChallengePeriodById(periodId),
      loadChallengePlayerProfileContext(playerId),
    ]);
    if (!period || !["planning_open", "active", "result_review"].includes(period.status)) {
      return res.status(404).json({ ok: false, message: "Open Challenge period not found" });
    }
    if (!currentProfile) {
      return res.status(403).json({ ok: false, message: "Linked player profile is required" });
    }
    const potentialBounties = await calculatePotentialBountiesForWins(
      period.rivals_tournament_id,
      playerId,
      opponentIds
    );
    return res.json({
      ok: true,
      period_id: period.id,
      tournament_id: period.rivals_tournament_id || null,
      potential_bounties: opponentIds
        .filter((opponentId) => potentialBounties.has(opponentId))
        .map((opponentId) => ({
          player_id: opponentId,
          bounty: potentialBounties.get(opponentId),
        })),
    });
  } catch (error) {
    console.error("Failed to calculate potential Challenge bounties", error);
    return res.status(500).json({ ok: false, message: "Failed to calculate potential bounties" });
  }
});

app.post("/challenge-periods/:id/requests", requireAuthenticated, async (req, res) => {
  const periodId = normalizeNullableText(req.params.id);
  const player1Id = normalizeNullableText(req.user?.player_id);
  const player2Id = normalizeNullableText(req.body?.player_2_id ?? req.body?.player2Id);
  const requestedId = normalizeNullableText(req.body?.id);
  const { options: timeOptions, error: timeOptionsError } = normalizeChallengeRequestTimeOptions(req.body || {});
  const formatPayload = normalizeChallengeRequestFormatPayload(req.body || {});
  const comment = normalizeNullableText(req.body?.comment);

  if (!player1Id) {
    return res.status(403).json({
      ok: false,
      code: "profile_required",
      message: "Linked player profile is required",
    });
  }
  if (!periodId) {
    return res.status(400).json({ ok: false, message: "Invalid Challenge period id" });
  }
  if (!player2Id) {
    return res.status(400).json({ ok: false, message: "Opponent is required" });
  }
  if (player1Id === player2Id) {
    return res.status(400).json({ ok: false, message: "Choose a different opponent" });
  }
  if (timeOptionsError) {
    return res.status(400).json({ ok: false, message: timeOptionsError });
  }
  if (!formatPayload.allows_bo3 && !formatPayload.allows_bo5) {
    return res.status(400).json({ ok: false, message: "Choose at least one match format" });
  }

  try {
    const [period, currentProfile, opponentProfile] = await Promise.all([
      loadChallengePeriodById(periodId),
      loadChallengePlayerProfileContext(player1Id),
      loadChallengePlayerProfileContext(player2Id),
    ]);

    if (!period || !["planning_open", "active"].includes(period.status)) {
      return res.status(404).json({ ok: false, message: "Editable Challenge period not found" });
    }
    if (!currentProfile) {
      return res.status(403).json({
        ok: false,
        code: "profile_required",
        message: "Linked player profile is required",
      });
    }
    if (!opponentProfile) {
      return res.status(404).json({ ok: false, message: "Opponent profile not found" });
    }

    const currentAssociation = currentProfile.association_id || currentProfile.association_name;
    const opponentAssociation = opponentProfile.association_id || opponentProfile.association_name;
    if (challengeAssociationsMatch(currentAssociation, opponentAssociation)) {
      return res.status(409).json({ ok: false, message: "Players from the same association cannot play a Challenge match" });
    }

    const outOfRangeOption = timeOptions.find((timeOption) => timeOption && !isChallengeTimeWithinPeriod(timeOption, period));
    if (outOfRangeOption) {
      return res.status(400).json({ ok: false, message: "Time options must be within the Challenge playing window" });
    }

    const requestId = requestedId || buildChallengeRequestId(periodId, player1Id, player2Id);

    await dbRunAsync("BEGIN IMMEDIATE TRANSACTION");
    let insertedRow = null;
    try {
      const lockedPeriod = await loadChallengePeriodById(periodId);
      if (!lockedPeriod || !["planning_open", "active"].includes(lockedPeriod.status)) {
        const error = new Error("Editable Challenge period not found");
        error.httpStatus = 404;
        throw error;
      }

      const [
        currentPeriodStatus,
        opponentPeriodStatus,
        currentCapacity,
        opponentCapacity,
        currentTournamentProgress,
        opponentTournamentProgress,
        blockingPairDuel,
        pendingCreatedCount,
      ] = await Promise.all([
        loadChallengePeriodPlayerStatus(periodId, player1Id),
        loadChallengePeriodPlayerStatus(periodId, player2Id),
        loadChallengeMatchCapacityForPlayer(lockedPeriod, player1Id),
        loadChallengeMatchCapacityForPlayer(lockedPeriod, player2Id),
        loadChallengeTournamentProgressForPlayer(lockedPeriod, player1Id),
        loadChallengeTournamentProgressForPlayer(lockedPeriod, player2Id),
        loadChallengeBlockingRivalsDuel(lockedPeriod, player1Id, player2Id),
        dbGetAsync(
          `
            SELECT COUNT(*) AS count
            FROM challenge_requests
            WHERE created_by_player_id = ?
              AND period_id = ?
              AND status = 'pending'
          `,
          [player1Id, periodId]
        ),
      ]);

      const currentStatus = normalizeChallengePlayerPeriodStatus(currentPeriodStatus?.status);
      const opponentStatus = normalizeChallengePlayerPeriodStatus(opponentPeriodStatus?.status);
      if (!isChallengePlayerRequestEligibleStatus(currentStatus)) {
        const error = new Error("You are not playing in this Challenge period");
        error.httpStatus = 409;
        throw error;
      }
      if (currentCapacity.is_match_limit_reached) {
        const error = new Error("You have reached the Challenge match limit for this period");
        error.httpStatus = 409;
        throw error;
      }
      if (currentTournamentProgress.is_tpr_target_reached) {
        throw createChallengeTprTargetReachedError(currentTournamentProgress);
      }
      if (!isChallengePlayerRequestEligibleStatus(opponentStatus)) {
        const error = new Error("Opponent is not playing in this Challenge period");
        error.httpStatus = 409;
        throw error;
      }
      if (opponentCapacity.is_match_limit_reached) {
        const error = new Error("Opponent has reached the Challenge match limit for this period");
        error.httpStatus = 409;
        throw error;
      }
      if (opponentTournamentProgress.is_tpr_target_reached) {
        throw createChallengeTprTargetReachedError(opponentTournamentProgress, "Opponent");
      }
      if (blockingPairDuel) {
        const error = new Error(getChallengePairBlockedMessage(lockedPeriod, "You"));
        error.httpStatus = 409;
        throw error;
      }
      const maxPendingRequestsPerPlayer = resolveMaxPendingRequestsPerPlayer(
        lockedPeriod.max_pending_requests_per_player
      );
      if (isChallengePendingRequestLimitReached(pendingCreatedCount?.count, maxPendingRequestsPerPlayer)) {
        const error = new Error(
          `You can have no more than ${maxPendingRequestsPerPlayer} pending Challenge requests in this period`
        );
        error.httpStatus = 409;
        throw error;
      }

      await dbRunAsync(
        `
          INSERT INTO challenge_requests (
            id,
            period_id,
            player_1_id,
            player_2_id,
            created_by_player_id,
            awaiting_player_id,
            status,
            time_option_1_utc,
            time_option_2_utc,
            time_option_3_utc,
            allows_bo3,
            allows_bo5,
            comment,
            created_at,
            updated_at
          )
          VALUES (?, ?, ?, ?, ?, ?, 'pending', ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
        `,
        [
          requestId,
          periodId,
          player1Id,
          player2Id,
          player1Id,
          player2Id,
          timeOptions[0],
          timeOptions[1] || null,
          timeOptions[2] || null,
          formatPayload.allows_bo3,
          formatPayload.allows_bo5,
          comment,
        ]
      );
      insertedRow = await dbGetAsync("SELECT * FROM challenge_requests WHERE id = ? LIMIT 1", [requestId]);
      await dbRunAsync("COMMIT");
    } catch (error) {
      await dbRunAsync("ROLLBACK").catch(() => {});
      throw error;
    }

    logAuditEvent({
      ...getAuditActor(req.user),
      event_type: "challenge_request.created",
      entity_type: "challenge_request",
      action: "create",
      record_id: requestId,
      changes: buildAuditChanges(null, insertedRow),
      metadata: { period_id: periodId, request_id: requestId, player_1_id: player1Id, player_2_id: player2Id },
    });

    return res.status(201).json({
      ok: true,
      challenge_request: mapChallengeRequest(insertedRow),
    });
  } catch (error) {
    if (error?.code === "SQLITE_CONSTRAINT") {
      return res.status(409).json({ ok: false, message: "A pending Challenge request already exists for this pair" });
    }
    if (error?.httpStatus) {
      return res.status(error.httpStatus).json({
        ok: false,
        ...(error.code ? { code: error.code } : {}),
        message: error.message || "Failed to create Challenge request",
      });
    }
    console.error("Failed to create Challenge request", error);
    return res.status(500).json({ ok: false, message: "Failed to create Challenge request" });
  }
});

app.get("/challenge-periods/:id/requests", requireAuthenticated, async (req, res) => {
  const periodId = normalizeNullableText(req.params.id);
  const playerId = normalizeNullableText(req.user?.player_id);
  const requestedAdminMode = String(req.query?.admin_mode || "").trim() === "1";
  const requestedRemovedItems = String(req.query?.include_removed || "").trim() === "1";
  const isGlobalAdmin = Number(req.user?.admin) === 1;
  const adminMode = requestedAdminMode && isGlobalAdmin;
  const includeRemoved = adminMode && requestedRemovedItems;

  if (!playerId) {
    return res.status(403).json({
      ok: false,
      code: "profile_required",
      message: "Linked player profile is required",
    });
  }
  if (!periodId) {
    return res.status(400).json({ ok: false, message: "Invalid Challenge period id" });
  }
  if ((requestedAdminMode || requestedRemovedItems) && !isGlobalAdmin) {
    return res.status(403).json({ ok: false, message: "Global admin role required" });
  }

  try {
    const [period, currentMatchProgress] = await Promise.all([
      loadChallengePeriodById(periodId),
      loadChallengeMatchProgressForPlayer(periodId, playerId),
    ]);
    if (!period || !["planning_open", "active", "result_review"].includes(period.status)) {
      return res.status(404).json({ ok: false, message: "Open Challenge period not found" });
    }
    const tournamentProgress = await loadChallengeTournamentProgressForPlayer(period, playerId);
    const periodWithCapacity = {
      ...period,
      ...buildChallengeMatchProgress(
        currentMatchProgress.matches_count,
        currentMatchProgress.matches_played_count,
        period.max_matches_per_player
      ),
      ...tournamentProgress,
    };

    const rows = await dbAllAsync(
      `
        SELECT
          cr.*,
          EXISTS (
            SELECT 1
            FROM audit_trail audit
            WHERE audit.entity_type = 'challenge_request'
              AND audit.event_type IN ('challenge_request.countered', 'challenge_request.reschedule_requested')
              AND audit.record_id = cr.id
            LIMIT 1
          ) AS has_counter_offer,
          p1.id AS p1_player_id,
          p1.bga_nickname AS p1_bga_nickname,
          p1.name AS p1_name,
          p1.avatar AS p1_avatar,
          p1.bga_elo AS p1_bga_elo,
          p1.gg_elo AS p1_gg_elo,
          p1.gg_rating_position AS p1_gg_rating_position,
          COALESCE(NULLIF(trim(t1.id), ''), NULLIF(trim(a1.code), ''), NULLIF(trim(p1.association), '')) AS p1_association_id,
          COALESCE(NULLIF(trim(t1.name), ''), NULLIF(trim(a1.name), ''), NULLIF(trim(p1.association), '')) AS p1_association_name,
          COALESCE(NULLIF(trim(t1.flag), ''), NULLIF(trim(t1.logo), ''), NULLIF(trim(a1.flag), '')) AS p1_association_flag,
          NULLIF(trim(t1.timezone), '') AS p1_team_timezone,
          p2.id AS p2_player_id,
          p2.bga_nickname AS p2_bga_nickname,
          p2.name AS p2_name,
          p2.avatar AS p2_avatar,
          p2.bga_elo AS p2_bga_elo,
          p2.gg_elo AS p2_gg_elo,
          p2.gg_rating_position AS p2_gg_rating_position,
          COALESCE(NULLIF(trim(t2.id), ''), NULLIF(trim(a2.code), ''), NULLIF(trim(p2.association), '')) AS p2_association_id,
          COALESCE(NULLIF(trim(t2.name), ''), NULLIF(trim(a2.name), ''), NULLIF(trim(p2.association), '')) AS p2_association_name,
          COALESCE(NULLIF(trim(t2.flag), ''), NULLIF(trim(t2.logo), ''), NULLIF(trim(a2.flag), '')) AS p2_association_flag,
          NULLIF(trim(t2.timezone), '') AS p2_team_timezone,
          d.id AS duel_id,
          d.status AS duel_status,
          d.time_utc AS duel_time_utc,
          d.duel_format,
          d.rating AS duel_rating,
          d.dw1 AS duel_dw1,
          d.dw2 AS duel_dw2,
          d.cancelled_by_player_id AS duel_cancelled_by_player_id,
          d.updated_by AS duel_updated_by,
          d.cancellation_reason AS duel_cancellation_reason,
          d.cancelled_at AS duel_cancelled_at,
          d.deleted_at AS duel_deleted_at
        FROM challenge_requests cr
        LEFT JOIN profiles p1
          ON trim(COALESCE(p1.id, '')) = trim(COALESCE(cr.player_1_id, ''))
         AND p1.deleted_at IS NULL
        LEFT JOIN associations a1
          ON upper(trim(COALESCE(a1.code, ''))) = upper(trim(COALESCE(p1.association, '')))
          OR lower(trim(COALESCE(a1.name, ''))) = lower(trim(COALESCE(p1.association, '')))
        LEFT JOIN teams t1
          ON upper(trim(COALESCE(t1.id, ''))) = upper(trim(COALESCE(p1.association, '')))
          OR lower(trim(COALESCE(t1.name, ''))) = lower(trim(COALESCE(p1.association, '')))
          OR upper(trim(COALESCE(t1.id, ''))) = upper(trim(COALESCE(a1.code, '')))
          OR lower(trim(COALESCE(t1.name, ''))) = lower(trim(COALESCE(a1.name, '')))
        LEFT JOIN profiles p2
          ON trim(COALESCE(p2.id, '')) = trim(COALESCE(cr.player_2_id, ''))
         AND p2.deleted_at IS NULL
        LEFT JOIN associations a2
          ON upper(trim(COALESCE(a2.code, ''))) = upper(trim(COALESCE(p2.association, '')))
          OR lower(trim(COALESCE(a2.name, ''))) = lower(trim(COALESCE(p2.association, '')))
        LEFT JOIN teams t2
          ON upper(trim(COALESCE(t2.id, ''))) = upper(trim(COALESCE(p2.association, '')))
          OR lower(trim(COALESCE(t2.name, ''))) = lower(trim(COALESCE(p2.association, '')))
          OR upper(trim(COALESCE(t2.id, ''))) = upper(trim(COALESCE(a2.code, '')))
          OR lower(trim(COALESCE(t2.name, ''))) = lower(trim(COALESCE(a2.name, '')))
        LEFT JOIN duels d
          ON d.challenge_request_id = cr.id
         ${includeRemoved ? "" : "AND d.deleted_at IS NULL"}
        WHERE cr.period_id = ?
          ${adminMode ? "" : "AND (cr.player_1_id = ? OR cr.player_2_id = ?)"}
          ${includeRemoved ? "" : "AND cr.hidden_by_creator_at IS NULL"}
        ORDER BY
          CASE WHEN cr.status = 'pending' THEN 0 ELSE 1 END ASC,
          datetime(cr.updated_at) DESC,
          cr.id ASC
      `,
      adminMode ? [periodId] : [periodId, playerId, playerId]
    );
    const requestRowsById = new Map((rows || []).map((row) => [String(row?.id || ""), row]));
    const requests = await attachGamesToChallengeRequests((rows || []).map(mapChallengeRequestWithPlayers).filter(Boolean));
    await Promise.all(requests.map(async (request) => {
      if (!request?.duel || request.duel.cancelled_by_player_id) return;
      const requestRow = requestRowsById.get(String(request.id || ""));
      request.duel.cancelled_by_player_id = await resolveChallengeDuelCancelledByPlayerId({
        ...request.duel,
        challenge_period_id: request.period_id,
        player_1_id: request.player_1_id,
        player_2_id: request.player_2_id,
        updated_by: requestRow?.duel_updated_by,
      });
    }));
    const matchRows = await dbAllAsync(
      `
        SELECT
          cr.id,
          COALESCE(cr.period_id, d.challenge_period_id) AS period_id,
          COALESCE(cr.player_1_id, d.player_1_id) AS player_1_id,
          COALESCE(cr.player_2_id, d.player_2_id) AS player_2_id,
          cr.created_by_player_id,
          cr.awaiting_player_id,
          cr.status,
          cr.time_option_1_utc,
          cr.time_option_2_utc,
          cr.time_option_3_utc,
          cr.allows_bo3,
          cr.allows_bo5,
          cr.comment,
          cr.accepted_time_utc,
          cr.accepted_format,
          cr.hidden_by_creator_at,
          cr.created_at,
          cr.updated_at,
          d.player_1_id AS p1_player_id,
          p1.bga_nickname AS p1_bga_nickname,
          p1.name AS p1_name,
          p1.avatar AS p1_avatar,
          p1.bga_elo AS p1_bga_elo,
          p1.gg_elo AS p1_gg_elo,
          p1.gg_rating_position AS p1_gg_rating_position,
          COALESCE(NULLIF(trim(t1.id), ''), NULLIF(trim(a1.code), ''), NULLIF(trim(p1.association), '')) AS p1_association_id,
          COALESCE(NULLIF(trim(t1.name), ''), NULLIF(trim(a1.name), ''), NULLIF(trim(p1.association), '')) AS p1_association_name,
          COALESCE(NULLIF(trim(t1.flag), ''), NULLIF(trim(t1.logo), ''), NULLIF(trim(a1.flag), '')) AS p1_association_flag,
          NULLIF(trim(t1.timezone), '') AS p1_team_timezone,
          d.player_2_id AS p2_player_id,
          p2.bga_nickname AS p2_bga_nickname,
          p2.name AS p2_name,
          p2.avatar AS p2_avatar,
          p2.bga_elo AS p2_bga_elo,
          p2.gg_elo AS p2_gg_elo,
          p2.gg_rating_position AS p2_gg_rating_position,
          COALESCE(NULLIF(trim(t2.id), ''), NULLIF(trim(a2.code), ''), NULLIF(trim(p2.association), '')) AS p2_association_id,
          COALESCE(NULLIF(trim(t2.name), ''), NULLIF(trim(a2.name), ''), NULLIF(trim(p2.association), '')) AS p2_association_name,
          COALESCE(NULLIF(trim(t2.flag), ''), NULLIF(trim(t2.logo), ''), NULLIF(trim(a2.flag), '')) AS p2_association_flag,
          NULLIF(trim(t2.timezone), '') AS p2_team_timezone,
          d.id AS duel_id,
          d.status AS duel_status,
          d.time_utc AS duel_time_utc,
          d.duel_format,
          d.rating AS duel_rating,
          d.dw1 AS duel_dw1,
          d.dw2 AS duel_dw2,
          d.cancelled_by_player_id AS duel_cancelled_by_player_id,
          d.updated_by AS duel_updated_by,
          d.cancellation_reason AS duel_cancellation_reason,
          d.cancelled_at AS duel_cancelled_at,
          d.deleted_at AS duel_deleted_at
        FROM duels d
        LEFT JOIN challenge_requests cr
          ON cr.id = d.challenge_request_id
        LEFT JOIN profiles p1
          ON trim(COALESCE(p1.id, '')) = trim(COALESCE(d.player_1_id, ''))
        LEFT JOIN associations a1
          ON upper(trim(COALESCE(a1.code, ''))) = upper(trim(COALESCE(p1.association, '')))
          OR lower(trim(COALESCE(a1.name, ''))) = lower(trim(COALESCE(p1.association, '')))
        LEFT JOIN teams t1
          ON upper(trim(COALESCE(t1.id, ''))) = upper(trim(COALESCE(p1.association, '')))
          OR lower(trim(COALESCE(t1.name, ''))) = lower(trim(COALESCE(p1.association, '')))
          OR upper(trim(COALESCE(t1.id, ''))) = upper(trim(COALESCE(a1.code, '')))
          OR lower(trim(COALESCE(t1.name, ''))) = lower(trim(COALESCE(a1.name, '')))
        LEFT JOIN profiles p2
          ON trim(COALESCE(p2.id, '')) = trim(COALESCE(d.player_2_id, ''))
        LEFT JOIN associations a2
          ON upper(trim(COALESCE(a2.code, ''))) = upper(trim(COALESCE(p2.association, '')))
          OR lower(trim(COALESCE(a2.name, ''))) = lower(trim(COALESCE(p2.association, '')))
        LEFT JOIN teams t2
          ON upper(trim(COALESCE(t2.id, ''))) = upper(trim(COALESCE(p2.association, '')))
          OR lower(trim(COALESCE(t2.name, ''))) = lower(trim(COALESCE(p2.association, '')))
          OR upper(trim(COALESCE(t2.id, ''))) = upper(trim(COALESCE(a2.code, '')))
          OR lower(trim(COALESCE(t2.name, ''))) = lower(trim(COALESCE(a2.name, '')))
        WHERE d.challenge_period_id = ?
          AND d.source_type = 'challenge'
          ${includeRemoved ? "" : "AND d.deleted_at IS NULL"}
          ${adminMode ? "" : "AND (d.player_1_id = ? OR d.player_2_id = ?)"}
        ORDER BY datetime(d.time_utc) DESC, d.id ASC
      `,
      adminMode ? [periodId] : [periodId, playerId, playerId]
    );
    const matchRowsByDuelId = new Map((matchRows || []).map((row) => [String(row?.duel_id || ""), row]));
    const matches = await attachGamesToChallengeRequests((matchRows || []).map(mapChallengeRequestWithPlayers).filter(Boolean));
    await Promise.all(matches.map(async (match) => {
      if (!match?.duel || match.duel.cancelled_by_player_id) return;
      const matchRow = matchRowsByDuelId.get(String(match.duel.id || ""));
      match.duel.cancelled_by_player_id = await resolveChallengeDuelCancelledByPlayerId({
        ...match.duel,
        challenge_period_id: match.period_id,
        player_1_id: match.player_1_id,
        player_2_id: match.player_2_id,
        updated_by: matchRow?.duel_updated_by,
      });
    }));
    // The match badge: a player sees the active cases they sent, an admin every active case of the match.
    const casesByDuel = await loadActiveCasesByDuel(
      db,
      [...requests, ...matches].map((item) => item?.duel?.id).filter(Boolean),
      { playerId: adminMode ? null : playerId }
    );
    [...requests, ...matches].forEach((item) => {
      if (item) item.cases = item.duel?.id ? casesByDuel.get(String(item.duel.id)) || [] : [];
    });
    if (adminMode) {
      return res.json({
        ok: true,
        admin_mode: true,
        include_removed: includeRemoved,
        player_id: playerId,
        period: periodWithCapacity,
        all_requests: requests,
        matches,
      });
    }
    return res.json({
      ok: true,
      player_id: playerId,
      period: periodWithCapacity,
      incoming_requests: requests.filter((request) => request.created_by_player_id !== playerId),
      sent_requests: requests.filter((request) => request.created_by_player_id === playerId),
      matches,
    });
  } catch (error) {
    console.error("Failed to load Challenge requests", error);
    return res.status(500).json({ ok: false, message: "Failed to load Challenge requests" });
  }
});

const ADMIN_CHALLENGE_DUEL_STATUSES = new Set([
  "Draft",
  "Requested new time",
  "Planned",
  "In progress",
  "Done",
  "Error",
  "Cancelled",
]);

function getChallengeRequestStatusForDuelStatus(status) {
  if (["Draft", "Requested new time"].includes(status)) return "pending";
  if (status === "Cancelled") return "auto_cancelled";
  return "accepted";
}

const CHALLENGE_ISSUE_RESOLUTIONS = new Set(["mutual_cancellation", "player_no_show"]);

async function challengeDuelHasRecordedResult(duel) {
  if ([duel?.dw1, duel?.dw2].some((value) => Number(value || 0) > 0)) return true;
  const resultGame = await dbGetAsync(
    `
      SELECT id
      FROM games
      WHERE trim(COALESCE(duel_id, '')) = trim(?)
        AND deleted_at IS NULL
        AND (
          player_1_score IS NOT NULL
          OR player_2_score IS NOT NULL
          OR player_1_rank IS NOT NULL
          OR player_2_rank IS NOT NULL
          OR lower(trim(COALESCE(status, ''))) = 'no show'
        )
      LIMIT 1
    `,
    [duel?.id]
  );
  return !!resultGame;
}

app.patch("/challenge-periods/:id/matches/:duelId/resolve-issue", requireAuthenticated, async (req, res) => {
  const periodId = normalizeNullableText(req.params.id);
  const duelId = normalizeNullableText(req.params.duelId);
  const actorPlayerId = normalizeNullableText(req.user?.player_id);
  const actorUserId = normalizePositiveInteger(req.user?.id);
  const resolution = String(req.body?.resolution || "").trim().toLowerCase();
  const reportedPlayerId = normalizeNullableText(req.body?.reported_player_id ?? req.body?.reportedPlayerId);
  const submittedDetails = normalizeNullableText(req.body?.details);

  if (!actorPlayerId) {
    return res.status(403).json({ ok: false, code: "profile_required", message: "Linked player profile is required" });
  }
  if (!periodId || !duelId) {
    return res.status(400).json({ ok: false, message: "Invalid Challenge match id" });
  }
  if (!CHALLENGE_ISSUE_RESOLUTIONS.has(resolution)) {
    return res.status(400).json({ ok: false, message: "Choose a valid match outcome" });
  }
  if (resolution === "player_no_show" && !reportedPlayerId) {
    return res.status(400).json({ ok: false, message: "Choose the player who did not show up" });
  }
  if (resolution === "player_no_show" && !submittedDetails) {
    return res.status(400).json({ ok: false, message: "Details are required for a no-show report" });
  }
  if (String(submittedDetails || "").length > 5000) {
    return res.status(400).json({ ok: false, message: "Details must be 5,000 characters or fewer" });
  }

  let beforeDuel = null;
  let afterDuel = null;
  let beforeRequest = null;
  let afterRequest = null;
  let createdCase = null;

  try {
    await dbRunAsync("BEGIN IMMEDIATE TRANSACTION");
    try {
      const [period, lockedDuel] = await Promise.all([
        loadChallengePeriodById(periodId),
        loadChallengeDuelById(periodId, duelId),
      ]);
      if (!period) {
        const error = new Error("Challenge period not found");
        error.httpStatus = 404;
        throw error;
      }
      if (!lockedDuel) {
        const error = new Error("Challenge match not found");
        error.httpStatus = 404;
        throw error;
      }

      const participantIds = [lockedDuel.player_1_id, lockedDuel.player_2_id]
        .map(normalizeNullableText)
        .filter(Boolean);
      if (participantIds.length !== 2 || participantIds[0] === participantIds[1]) {
        const error = new Error("Challenge match participants are invalid");
        error.httpStatus = 409;
        throw error;
      }
      if (!participantIds.includes(actorPlayerId)) {
        const error = new Error("Only match participants can resolve this issue");
        error.httpStatus = 403;
        throw error;
      }
      if (lockedDuel.status !== "Error") {
        const error = new Error("Only Error matches can be resolved here");
        error.httpStatus = 409;
        throw error;
      }
      if (await challengeDuelHasRecordedResult(lockedDuel)) {
        const error = new Error("This match already has recorded results");
        error.httpStatus = 409;
        throw error;
      }
      if (resolution === "player_no_show" && !participantIds.includes(reportedPlayerId)) {
        const error = new Error("The no-show player must be a match participant");
        error.httpStatus = 400;
        throw error;
      }

      const requestId = normalizeNullableText(lockedDuel.challenge_request_id);
      beforeDuel = lockedDuel;
      beforeRequest = requestId ? await loadChallengeRequestById(periodId, requestId) : null;
      const cancellationReason = resolution === "mutual_cancellation"
        ? "Match cancelled by mutual agreement of both players."
        : submittedDetails;

      const updateResult = await dbRunAsync(
        `
          UPDATE duels
          SET
            status = 'Cancelled',
            cancelled_by_player_id = ?,
            cancellation_reason = ?,
            cancelled_at = CURRENT_TIMESTAMP,
            updated_by = ?,
            updated_at = CURRENT_TIMESTAMP
          WHERE id = ?
            AND challenge_period_id = ?
            AND source_type = 'challenge'
            AND status = 'Error'
            AND deleted_at IS NULL
        `,
        [actorPlayerId, cancellationReason, actorPlayerId, duelId, periodId]
      );
      if (!Number(updateResult?.changes || 0)) {
        const error = new Error("Challenge match is no longer available for resolution");
        error.httpStatus = 409;
        throw error;
      }

      if (requestId) {
        await dbRunAsync(
          `
            UPDATE challenge_requests
            SET
              status = 'auto_cancelled',
              comment = ?,
              updated_at = CURRENT_TIMESTAMP
            WHERE period_id = ?
              AND id = ?
              AND status = 'accepted'
          `,
          [getChallengeAutoClosedComment("match_cancelled"), periodId, requestId]
        );
      }
      if (resolution === "player_no_show") {
        // The Details the player confirmed already name the no-show player and the opponent.
        const insertResult = await dbRunAsync(
          `
            INSERT INTO cases (
              case_type,
              category,
              status,
              priority,
              details,
              submitted_by_user_id,
              submitted_by_player_id,
              reported_player_id,
              duel_id,
              tournament_id,
              challenge_period_id,
              created_at,
              updated_at
            )
            VALUES ('complaint', 'no_show', 'open', 'normal', ?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
          `,
          [
            submittedDetails,
            actorUserId,
            actorPlayerId,
            reportedPlayerId,
            duelId,
            normalizeNullableText(period.rivals_tournament_id),
            periodId,
          ]
        );
        createdCase = await dbGetAsync(
          "SELECT * FROM cases WHERE id = ? LIMIT 1",
          [insertResult?.lastID]
        );
      }

      afterDuel = await loadChallengeDuelById(periodId, duelId);
      afterRequest = beforeRequest ? await loadChallengeRequestById(periodId, beforeRequest.id) : null;
      await dbRunAsync("COMMIT");
    } catch (error) {
      await dbRunAsync("ROLLBACK").catch(() => {});
      throw error;
    }

    logAuditEvent({
      ...getAuditActor(req.user),
      event_type: "challenge_duel.issue_resolved",
      entity_type: "duel",
      action: "update",
      record_id: duelId,
      changes: buildAuditChanges(beforeDuel, afterDuel),
      metadata: { period_id: periodId, request_id: beforeRequest?.id || null, duel_id: duelId, resolution },
    });
    if (beforeRequest) {
      logAuditEvent({
        ...getAuditActor(req.user),
        event_type: "challenge_request.issue_resolved",
        entity_type: "challenge_request",
        action: "update",
        record_id: beforeRequest.id,
        changes: buildAuditChanges(beforeRequest, afterRequest),
        metadata: { period_id: periodId, request_id: beforeRequest.id, duel_id: duelId, resolution },
      });
    }
    if (createdCase) {
      logAuditEvent({
        ...getAuditActor(req.user),
        event_type: "tournament_case.created",
        entity_type: "tournament_case",
        action: "create",
        record_id: String(createdCase.id),
        changes: buildAuditChanges(null, createdCase),
        metadata: { period_id: periodId, duel_id: duelId, category: "no_show" },
      });
    }

    return res.json({
      ok: true,
      duel: afterDuel,
      challenge_request: mapChallengeRequest(afterRequest),
      tournament_case: createdCase,
    });
  } catch (error) {
    if (error?.httpStatus) {
      return res.status(error.httpStatus).json({ ok: false, message: error.message || "Failed to resolve Challenge match" });
    }
    console.error("Failed to resolve Challenge match issue", error);
    return res.status(500).json({ ok: false, message: "Failed to resolve Challenge match" });
  }
});

app.patch("/challenge-periods/:id/matches/:duelId", requireAdmin, async (req, res) => {
  const periodId = normalizeNullableText(req.params.id);
  const duelId = normalizeNullableText(req.params.duelId);
  const player1Id = normalizeNullableText(req.body?.player_1_id ?? req.body?.player1Id);
  const player2Id = normalizeNullableText(req.body?.player_2_id ?? req.body?.player2Id);
  const timeUtc = normalizeUtcTimestamp(req.body?.time_utc ?? req.body?.timeUtc);
  const rawFormat = normalizeNullableText(req.body?.duel_format ?? req.body?.duelFormat);
  const formatKey = String(rawFormat || "").toLowerCase();
  const duelFormat = formatKey === "bo3" ? "Bo3" : formatKey === "bo5" ? "Bo5" : "";
  const status = normalizeNullableText(req.body?.status);
  const actorPlayerId = normalizeNullableText(req.user?.player_id ?? req.user?.bga_id);

  if (!periodId || !duelId) return res.status(400).json({ ok: false, message: "Invalid Challenge match id" });
  if (!player1Id || !player2Id || player1Id === player2Id) {
    return res.status(400).json({ ok: false, message: "Choose two different players" });
  }
  if (!timeUtc) return res.status(400).json({ ok: false, message: "Choose a valid match time" });
  if (!duelFormat) return res.status(400).json({ ok: false, message: "Choose Bo3 or Bo5" });
  if (!ADMIN_CHALLENGE_DUEL_STATUSES.has(status)) {
    return res.status(400).json({ ok: false, message: "Choose a valid match status" });
  }

  try {
    const [period, beforeDuel, playerRows] = await Promise.all([
      loadChallengePeriodById(periodId),
      loadChallengeDuelById(periodId, duelId, { includeDeleted: true }),
      dbAllAsync("SELECT id FROM profiles WHERE id IN (?, ?) AND deleted_at IS NULL", [player1Id, player2Id]),
    ]);
    if (!period) return res.status(404).json({ ok: false, message: "Challenge period not found" });
    if (!beforeDuel) return res.status(404).json({ ok: false, message: "Challenge match not found" });
    if ((playerRows || []).length !== 2) {
      return res.status(400).json({ ok: false, message: "One of the selected players is unavailable" });
    }

    const requestId = normalizeNullableText(beforeDuel.challenge_request_id);
    const beforeRequest = requestId ? await loadChallengeRequestById(periodId, requestId) : null;
    if (!beforeRequest) {
      return res.status(409).json({ ok: false, message: "The Challenge request linked to this match was not found" });
    }

    if (isChallengeMatchSlotStatus(status)) {
      const [player1Capacity, player2Capacity] = await Promise.all([
        loadChallengeMatchCapacityForPlayer(period, player1Id, { excludeDuelId: duelId }),
        loadChallengeMatchCapacityForPlayer(period, player2Id, { excludeDuelId: duelId }),
      ]);
      if (player1Capacity.is_match_limit_reached || player2Capacity.is_match_limit_reached) {
        return res.status(409).json({
          ok: false,
          message: "One of the players has reached the Challenge match limit for this period",
        });
      }
    }

    if (isChallengeRivalsPairDuelStatus(status)) {
      const blockingPairDuel = await loadChallengeBlockingRivalsDuel(
        period,
        player1Id,
        player2Id,
        { excludeDuelId: duelId }
      );
      if (blockingPairDuel) {
        return res.status(409).json({
          ok: false,
          message: getChallengePairBlockedMessage(period),
        });
      }
    }

    const requestStatus = getChallengeRequestStatusForDuelStatus(status);
    let afterDuel = null;
    let afterRequest = null;

    await dbRunAsync("BEGIN IMMEDIATE TRANSACTION");
    try {
      await dbRunAsync(
        `
          UPDATE challenge_requests
          SET
            player_1_id = ?,
            player_2_id = ?,
            created_by_player_id = ?,
            awaiting_player_id = ?,
            status = ?,
            time_option_1_utc = ?,
            time_option_2_utc = NULL,
            time_option_3_utc = NULL,
            allows_bo3 = ?,
            allows_bo5 = ?,
            accepted_time_utc = ?,
            accepted_format = ?,
            comment = CASE
              WHEN ? = 'auto_cancelled' THEN ?
              WHEN comment = ? THEN NULL
              ELSE comment
            END,
            updated_at = CURRENT_TIMESTAMP
          WHERE period_id = ? AND id = ?
        `,
        [
          player1Id,
          player2Id,
          player1Id,
          player2Id,
          requestStatus,
          timeUtc,
          duelFormat === "Bo3" ? 1 : 0,
          duelFormat === "Bo5" ? 1 : 0,
          requestStatus === "accepted" ? timeUtc : null,
          requestStatus === "accepted" ? duelFormat : null,
          requestStatus,
          getChallengeAutoClosedComment("match_cancelled"),
          getChallengeAutoClosedComment("match_cancelled"),
          periodId,
          requestId,
        ]
      );
      await dbRunAsync(
        `
          UPDATE duels
          SET
            player_1_id = ?,
            player_2_id = ?,
            time_utc = ?,
            duel_format = ?,
            status = ?,
            cancelled_by_player_id = CASE WHEN ? = 'Cancelled' THEN cancelled_by_player_id ELSE NULL END,
            cancellation_reason = CASE WHEN ? = 'Cancelled' THEN COALESCE(cancellation_reason, 'cancelled_by_admin') ELSE NULL END,
            cancelled_at = CASE WHEN ? = 'Cancelled' THEN COALESCE(cancelled_at, CURRENT_TIMESTAMP) ELSE NULL END,
            updated_by = ?,
            updated_at = CURRENT_TIMESTAMP
          WHERE challenge_period_id = ? AND id = ? AND source_type = 'challenge'
        `,
        [player1Id, player2Id, timeUtc, duelFormat, status, status, status, status, actorPlayerId, periodId, duelId]
      );

      afterDuel = await loadChallengeDuelById(periodId, duelId, { includeDeleted: true });
      afterRequest = await loadChallengeRequestById(periodId, requestId);
      const transitionedToDone = didChallengeDuelTransitionToDone(
        beforeDuel.status,
        afterDuel?.status
      );
      const rivalsTournamentId = normalizeNullableText(
        period.rivals_tournament_id || afterDuel?.tournament_id || beforeDuel.tournament_id
      );
      if (transitionedToDone && rivalsTournamentId) {
        await recalculateTournamentStandings(rivalsTournamentId);
      }
      await dbRunAsync("COMMIT");
    } catch (error) {
      await dbRunAsync("ROLLBACK").catch(() => {});
      throw error;
    }

    if (didRankedDuelTransitionToDone(beforeDuel.status, afterDuel?.status, afterDuel?.ranking)) {
      scheduleProfileGgEloAutoRecalculation();
    }

    logAuditEvent({
      ...getAuditActor(req.user),
      event_type: "challenge_duel.updated_by_admin",
      entity_type: "duel",
      action: "update",
      record_id: duelId,
      changes: buildAuditChanges(beforeDuel, afterDuel),
      metadata: { period_id: periodId, request_id: requestId, duel_id: duelId },
    });
    logAuditEvent({
      ...getAuditActor(req.user),
      event_type: "challenge_request.match_updated_by_admin",
      entity_type: "challenge_request",
      action: "update",
      record_id: requestId,
      changes: buildAuditChanges(beforeRequest, afterRequest),
      metadata: { period_id: periodId, request_id: requestId, duel_id: duelId },
    });
    return res.json({ ok: true, duel: afterDuel, challenge_request: mapChallengeRequest(afterRequest) });
  } catch (error) {
    if (error?.code === "SQLITE_CONSTRAINT") {
      return res.status(409).json({ ok: false, message: "These match changes conflict with existing Challenge data" });
    }
    console.error("Failed to update Challenge match as admin", error);
    return res.status(500).json({ ok: false, message: "Failed to update Challenge match" });
  }
});

app.delete("/challenge-periods/:id/matches/:duelId", requireAdmin, async (req, res) => {
  const periodId = normalizeNullableText(req.params.id);
  const duelId = normalizeNullableText(req.params.duelId);
  const actorPlayerId = normalizeNullableText(req.user?.player_id ?? req.user?.bga_id);
  if (!periodId || !duelId) return res.status(400).json({ ok: false, message: "Invalid Challenge match id" });

  try {
    const beforeDuel = await loadChallengeDuelById(periodId, duelId, { includeDeleted: true });
    if (!beforeDuel) return res.status(404).json({ ok: false, message: "Challenge match not found" });
    if (beforeDuel.deleted_at) return res.json({ ok: true, duel: beforeDuel });
    const requestId = normalizeNullableText(beforeDuel.challenge_request_id);
    const beforeRequest = requestId ? await loadChallengeRequestById(periodId, requestId) : null;

    await dbRunAsync("BEGIN IMMEDIATE TRANSACTION");
    try {
      await dbRunAsync(
        `
          UPDATE duels
          SET deleted_by = ?, deleted_at = CURRENT_TIMESTAMP, updated_by = ?, updated_at = CURRENT_TIMESTAMP
          WHERE challenge_period_id = ? AND id = ? AND source_type = 'challenge' AND deleted_at IS NULL
        `,
        [actorPlayerId, actorPlayerId, periodId, duelId]
      );
      if (requestId) {
        await dbRunAsync(
          `
            UPDATE challenge_requests
            SET
              status = 'auto_cancelled',
              comment = ?,
              hidden_by_creator_at = COALESCE(hidden_by_creator_at, CURRENT_TIMESTAMP),
              updated_at = CURRENT_TIMESTAMP
            WHERE period_id = ? AND id = ?
          `,
          [getChallengeAutoClosedComment("match_removed"), periodId, requestId]
        );
      }
      await dbRunAsync("COMMIT");
    } catch (error) {
      await dbRunAsync("ROLLBACK").catch(() => {});
      throw error;
    }

    const afterDuel = await loadChallengeDuelById(periodId, duelId, { includeDeleted: true });
    const afterRequest = requestId ? await loadChallengeRequestById(periodId, requestId) : null;
    logAuditEvent({
      ...getAuditActor(req.user),
      event_type: "challenge_duel.removed_by_admin",
      entity_type: "duel",
      action: "delete",
      record_id: duelId,
      changes: buildAuditChanges(beforeDuel, afterDuel),
      metadata: { period_id: periodId, request_id: requestId, duel_id: duelId, soft_delete: true },
    });
    if (beforeRequest && afterRequest) {
      logAuditEvent({
        ...getAuditActor(req.user),
        event_type: "challenge_request.match_removed_by_admin",
        entity_type: "challenge_request",
        action: "update",
        record_id: requestId,
        changes: buildAuditChanges(beforeRequest, afterRequest),
        metadata: { period_id: periodId, request_id: requestId, duel_id: duelId, soft_delete: true },
      });
    }
    return res.json({ ok: true, duel: afterDuel });
  } catch (error) {
    console.error("Failed to remove Challenge match as admin", error);
    return res.status(500).json({ ok: false, message: "Failed to remove Challenge match" });
  }
});

app.patch("/challenge-periods/:id/requests/:requestId/cancel", requireAuthenticated, async (req, res) => {
  const periodId = normalizeNullableText(req.params.id);
  const requestId = normalizeNullableText(req.params.requestId);
  const playerId = normalizeNullableText(req.user?.player_id);

  if (!playerId) return res.status(403).json({ ok: false, code: "profile_required", message: "Linked player profile is required" });
  if (!periodId || !requestId) return res.status(400).json({ ok: false, message: "Invalid Challenge request id" });

  try {
    const [beforeRow, beforeDuel] = await Promise.all([
      loadChallengeRequestById(periodId, requestId),
      loadChallengeDuelByRequest(periodId, requestId),
    ]);
    if (!beforeRow || ![beforeRow.player_1_id, beforeRow.player_2_id].includes(playerId)) {
      return res.status(404).json({ ok: false, message: "Challenge request not found" });
    }
    if (beforeRow.status !== "pending") {
      return res.status(409).json({ ok: false, message: "Only pending requests can be cancelled" });
    }
    const canCancelRequest = beforeRow.created_by_player_id === playerId || beforeRow.awaiting_player_id !== playerId;
    if (!canCancelRequest) {
      return res.status(403).json({ ok: false, message: "Only the player waiting for a response can cancel this request" });
    }

    await dbRunAsync("BEGIN IMMEDIATE TRANSACTION");
    try {
      const lockedRequest = await loadChallengeRequestById(periodId, requestId);
      if (!lockedRequest || lockedRequest.status !== "pending") {
        const error = new Error("Challenge request is no longer pending");
        error.httpStatus = 409;
        throw error;
      }
      const lockedCanCancelRequest = lockedRequest.created_by_player_id === playerId
        || lockedRequest.awaiting_player_id !== playerId;
      if (!lockedCanCancelRequest) {
        const error = new Error("Only the player waiting for a response can cancel this request");
        error.httpStatus = 403;
        throw error;
      }

      await dbRunAsync(
        `
          UPDATE challenge_requests
          SET status = 'cancelled_by_sender', updated_at = CURRENT_TIMESTAMP
          WHERE period_id = ?
            AND id = ?
            AND status = 'pending'
        `,
        [periodId, requestId]
      );
      await dbRunAsync(
        `
          UPDATE duels
          SET
            status = 'Cancelled',
            cancelled_by_player_id = ?,
            cancellation_reason = 'time_change_cancelled',
            cancelled_at = CURRENT_TIMESTAMP,
            updated_by = ?,
            updated_at = CURRENT_TIMESTAMP
          WHERE challenge_period_id = ?
            AND challenge_request_id = ?
            AND status IN ('Draft', 'Requested new time', 'Planned')
            AND source_type = 'challenge'
            AND deleted_at IS NULL
        `,
        [playerId, playerId, periodId, requestId]
      );
      await dbRunAsync("COMMIT");
    } catch (error) {
      await dbRunAsync("ROLLBACK").catch(() => {});
      throw error;
    }
    const afterRow = await loadChallengeRequestById(periodId, requestId);
    const afterDuel = beforeDuel?.id
      ? await dbGetAsync("SELECT * FROM duels WHERE id = ? LIMIT 1", [beforeDuel.id])
      : null;
    logAuditEvent({
      ...getAuditActor(req.user),
      event_type: "challenge_request.cancelled_by_sender",
      entity_type: "challenge_request",
      action: "update",
      record_id: requestId,
      changes: buildAuditChanges(beforeRow, afterRow),
      metadata: { period_id: periodId, request_id: requestId },
    });
    if (beforeDuel && afterDuel?.status === "Cancelled" && beforeDuel.status !== "Cancelled") {
      logAuditEvent({
        ...getAuditActor(req.user),
        event_type: "challenge_duel.time_change_cancelled",
        entity_type: "duel",
        action: "update",
        record_id: beforeDuel.id,
        changes: buildAuditChanges(beforeDuel, afterDuel),
        metadata: { period_id: periodId, request_id: requestId, duel_id: beforeDuel.id },
      });
    }
    return res.json({
      ok: true,
      challenge_request: mapChallengeRequest(afterRow),
      duel: afterDuel,
    });
  } catch (error) {
    if (error?.httpStatus) {
      return res.status(error.httpStatus).json({ ok: false, message: error.message || "Failed to cancel Challenge request" });
    }
    console.error("Failed to cancel Challenge request", error);
    return res.status(500).json({ ok: false, message: "Failed to cancel Challenge request" });
  }
});

app.patch("/challenge-periods/:id/requests/:requestId/decline", requireAuthenticated, async (req, res) => {
  const periodId = normalizeNullableText(req.params.id);
  const requestId = normalizeNullableText(req.params.requestId);
  const playerId = normalizeNullableText(req.user?.player_id);
  const comment = normalizeNullableText(req.body?.comment);

  if (!playerId) return res.status(403).json({ ok: false, code: "profile_required", message: "Linked player profile is required" });
  if (!periodId || !requestId) return res.status(400).json({ ok: false, message: "Invalid Challenge request id" });

  try {
    const [beforeRow, beforeDuel] = await Promise.all([
      loadChallengeRequestById(periodId, requestId),
      loadChallengeDuelByRequest(periodId, requestId),
    ]);
    if (!beforeRow || ![beforeRow.player_1_id, beforeRow.player_2_id].includes(playerId)) {
      return res.status(404).json({ ok: false, message: "Challenge request not found" });
    }
    if (beforeRow.awaiting_player_id !== playerId) {
      return res.status(403).json({ ok: false, message: "Only the awaiting player can decline this request" });
    }
    if (beforeRow.status !== "pending") {
      return res.status(409).json({ ok: false, message: "Only pending requests can be declined" });
    }

    await dbRunAsync("BEGIN IMMEDIATE TRANSACTION");
    try {
      await dbRunAsync(
        `
          UPDATE challenge_requests
          SET status = 'declined', comment = ?, updated_at = CURRENT_TIMESTAMP
          WHERE period_id = ?
            AND id = ?
            AND status = 'pending'
        `,
        [comment, periodId, requestId]
      );
      if (["Draft", "Requested new time"].includes(beforeDuel?.status)) {
        await dbRunAsync(
          `
            UPDATE duels
            SET
              status = 'Cancelled',
              cancelled_by_player_id = ?,
              cancellation_reason = 'time_change_declined',
              cancelled_at = CURRENT_TIMESTAMP,
              updated_by = ?,
              updated_at = CURRENT_TIMESTAMP
            WHERE id = ?
              AND challenge_period_id = ?
              AND challenge_request_id = ?
              AND status IN ('Draft', 'Requested new time')
              AND source_type = 'challenge'
              AND deleted_at IS NULL
          `,
          [playerId, playerId, beforeDuel.id, periodId, requestId]
        );
      }
      await dbRunAsync("COMMIT");
    } catch (error) {
      await dbRunAsync("ROLLBACK").catch(() => {});
      throw error;
    }
    const afterRow = await loadChallengeRequestById(periodId, requestId);
    const afterDuel = beforeDuel?.id
      ? await dbGetAsync("SELECT * FROM duels WHERE id = ? LIMIT 1", [beforeDuel.id])
      : null;
    logAuditEvent({
      ...getAuditActor(req.user),
      event_type: "challenge_request.declined",
      entity_type: "challenge_request",
      action: "update",
      record_id: requestId,
      changes: buildAuditChanges(beforeRow, afterRow),
      metadata: { period_id: periodId, request_id: requestId },
    });
    if (["Draft", "Requested new time"].includes(beforeDuel?.status) && afterDuel?.status === "Cancelled") {
      logAuditEvent({
        ...getAuditActor(req.user),
        event_type: "challenge_duel.time_change_declined",
        entity_type: "duel",
        action: "update",
        record_id: beforeDuel.id,
        changes: buildAuditChanges(beforeDuel, afterDuel),
        metadata: { period_id: periodId, request_id: requestId, duel_id: beforeDuel.id },
      });
    }
    return res.json({
      ok: true,
      challenge_request: mapChallengeRequest(afterRow),
      duel: afterDuel,
    });
  } catch (error) {
    console.error("Failed to decline Challenge request", error);
    return res.status(500).json({ ok: false, message: "Failed to decline Challenge request" });
  }
});

app.patch("/challenge-periods/:id/requests/:requestId/remove", requireAuthenticated, async (req, res) => {
  const periodId = normalizeNullableText(req.params.id);
  const requestId = normalizeNullableText(req.params.requestId);
  const playerId = normalizeNullableText(req.user?.player_id);

  if (!playerId) return res.status(403).json({ ok: false, code: "profile_required", message: "Linked player profile is required" });
  if (!periodId || !requestId) return res.status(400).json({ ok: false, message: "Invalid Challenge request id" });

  try {
    const beforeRow = await loadChallengeRequestById(periodId, requestId);
    if (!beforeRow || ![beforeRow.player_1_id, beforeRow.player_2_id].includes(playerId)) {
      return res.status(404).json({ ok: false, message: "Challenge request not found" });
    }
    const beforeDuel = await loadChallengeDuelByRequest(periodId, requestId);
    const isParticipant = [beforeRow.player_1_id, beforeRow.player_2_id].includes(playerId);
    const cancelledByPlayerId = await resolveChallengeDuelCancelledByPlayerId(beforeDuel);
    const canRemoveCancelledMatch = ["cancelled_by_sender", "auto_cancelled"].includes(beforeRow.status)
      && isParticipant
      && beforeDuel?.status === "Cancelled"
      && cancelledByPlayerId
      && cancelledByPlayerId !== playerId;
    const canRemoveDeclinedTimeChangeMatch = beforeRow.status === "declined"
      && beforeRow.created_by_player_id === playerId
      && beforeDuel?.status === "Cancelled"
      && beforeDuel.cancellation_reason === "time_change_declined";
    const canRemoveRegularClosedRequest = beforeRow.created_by_player_id === playerId
      && beforeDuel?.status !== "Cancelled";
    if (!canRemoveRegularClosedRequest && !canRemoveCancelledMatch && !canRemoveDeclinedTimeChangeMatch) {
      return res.status(403).json({ ok: false, message: "You cannot remove this request" });
    }
    if (!["declined", "cancelled_by_sender", "auto_cancelled", "expired"].includes(String(beforeRow.status || ""))) {
      return res.status(409).json({ ok: false, message: "Only closed requests can be removed" });
    }
    if (beforeRow.hidden_by_creator_at) {
      return res.json({ ok: true, challenge_request: mapChallengeRequest(beforeRow) });
    }

    await dbRunAsync("BEGIN IMMEDIATE TRANSACTION");
    try {
      await dbRunAsync(
        `
          UPDATE challenge_requests
          SET hidden_by_creator_at = CURRENT_TIMESTAMP,
              updated_at = CURRENT_TIMESTAMP
          WHERE period_id = ?
            AND id = ?
            AND status IN ('declined', 'cancelled_by_sender', 'auto_cancelled', 'expired')
            AND hidden_by_creator_at IS NULL
        `,
        [periodId, requestId]
      );
      if ((canRemoveCancelledMatch || canRemoveDeclinedTimeChangeMatch) && beforeDuel?.id) {
        await dbRunAsync(
          `
            UPDATE duels
            SET
              deleted_by = ?,
              deleted_at = CURRENT_TIMESTAMP,
              updated_by = ?,
              updated_at = CURRENT_TIMESTAMP
            WHERE id = ?
              AND challenge_period_id = ?
              AND challenge_request_id = ?
              AND status = 'Cancelled'
              AND source_type = 'challenge'
              AND deleted_at IS NULL
          `,
          [playerId, playerId, beforeDuel.id, periodId, requestId]
        );
      }
      await dbRunAsync("COMMIT");
    } catch (error) {
      await dbRunAsync("ROLLBACK").catch(() => {});
      throw error;
    }
    const afterRow = await loadChallengeRequestById(periodId, requestId);
    const afterDuel = beforeDuel?.id ? await dbGetAsync("SELECT * FROM duels WHERE id = ? LIMIT 1", [beforeDuel.id]) : null;
    logAuditEvent({
      ...getAuditActor(req.user),
      event_type: canRemoveCancelledMatch || canRemoveDeclinedTimeChangeMatch
        ? "challenge_request.cancelled_match_removed"
        : "challenge_request.removed_by_creator",
      entity_type: "challenge_request",
      action: "update",
      record_id: requestId,
      changes: buildAuditChanges(beforeRow, afterRow),
      metadata: { period_id: periodId, request_id: requestId, duel_id: beforeDuel?.id || null, soft_delete: true },
    });
    if ((canRemoveCancelledMatch || canRemoveDeclinedTimeChangeMatch) && beforeDuel?.id) {
      logAuditEvent({
        ...getAuditActor(req.user),
        event_type: "challenge_duel.cancelled_match_removed",
        entity_type: "duel",
        action: "update",
        record_id: beforeDuel.id,
        changes: buildAuditChanges(beforeDuel, afterDuel),
        metadata: { period_id: periodId, request_id: requestId, duel_id: beforeDuel.id, soft_delete: true },
      });
    }
    return res.json({ ok: true, challenge_request: mapChallengeRequest(afterRow) });
  } catch (error) {
    console.error("Failed to remove Challenge request", error);
    return res.status(500).json({ ok: false, message: "Failed to remove Challenge request" });
  }
});

app.patch("/challenge-periods/:id/requests/:requestId/counter", requireAuthenticated, async (req, res) => {
  const periodId = normalizeNullableText(req.params.id);
  const requestId = normalizeNullableText(req.params.requestId);
  const playerId = normalizeNullableText(req.user?.player_id);
  const { options: timeOptions, error: timeOptionsError } = normalizeChallengeRequestTimeOptions(req.body || {});
  const formatPayload = normalizeChallengeRequestFormatPayload(req.body || {});
  const comment = normalizeNullableText(req.body?.comment);

  if (!playerId) return res.status(403).json({ ok: false, code: "profile_required", message: "Linked player profile is required" });
  if (!periodId || !requestId) return res.status(400).json({ ok: false, message: "Invalid Challenge request id" });
  if (timeOptionsError) return res.status(400).json({ ok: false, message: timeOptionsError });
  if (!formatPayload.allows_bo3 && !formatPayload.allows_bo5) {
    return res.status(400).json({ ok: false, message: "Choose at least one match format" });
  }

  try {
    const [period, beforeRow] = await Promise.all([
      loadChallengePeriodById(periodId),
      loadChallengeRequestById(periodId, requestId),
    ]);
    if (!period || !["planning_open", "active"].includes(period.status)) {
      return res.status(404).json({ ok: false, message: "Editable Challenge period not found" });
    }
    if (!beforeRow || ![beforeRow.player_1_id, beforeRow.player_2_id].includes(playerId)) {
      return res.status(404).json({ ok: false, message: "Challenge request not found" });
    }
    if (beforeRow.awaiting_player_id !== playerId) {
      return res.status(403).json({ ok: false, message: "Only the awaiting player can propose another time" });
    }
    if (beforeRow.status !== "pending") {
      return res.status(409).json({ ok: false, message: "Only pending requests can be changed" });
    }
    const otherPlayerId = beforeRow.player_1_id === playerId
      ? beforeRow.player_2_id
      : beforeRow.player_1_id;
    const [currentTournamentProgress, opponentTournamentProgress] = await Promise.all([
      loadChallengeTournamentProgressForPlayer(period, playerId),
      loadChallengeTournamentProgressForPlayer(period, otherPlayerId),
    ]);
    if (currentTournamentProgress.is_tpr_target_reached) {
      throw createChallengeTprTargetReachedError(currentTournamentProgress);
    }
    if (opponentTournamentProgress.is_tpr_target_reached) {
      throw createChallengeTprTargetReachedError(opponentTournamentProgress, "Opponent");
    }
    const outOfRangeOption = timeOptions.find((timeOption) => timeOption && !isChallengeTimeWithinPeriod(timeOption, period));
    if (outOfRangeOption) {
      return res.status(400).json({ ok: false, message: "Time options must be within the Challenge playing window" });
    }
    const nextAwaitingPlayerId = beforeRow.player_1_id === playerId ? beforeRow.player_2_id : beforeRow.player_1_id;

    await dbRunAsync(
      `
        UPDATE challenge_requests
        SET
          awaiting_player_id = ?,
          time_option_1_utc = ?,
          time_option_2_utc = ?,
          time_option_3_utc = ?,
          allows_bo3 = ?,
          allows_bo5 = ?,
          comment = ?,
          accepted_time_utc = NULL,
          accepted_format = NULL,
          updated_at = CURRENT_TIMESTAMP
        WHERE period_id = ?
          AND id = ?
          AND status = 'pending'
      `,
      [
        nextAwaitingPlayerId,
        timeOptions[0],
        timeOptions[1] || null,
        timeOptions[2] || null,
        formatPayload.allows_bo3,
        formatPayload.allows_bo5,
        comment,
        periodId,
        requestId,
      ]
    );
    const afterRow = await loadChallengeRequestById(periodId, requestId);
    logAuditEvent({
      ...getAuditActor(req.user),
      event_type: "challenge_request.countered",
      entity_type: "challenge_request",
      action: "update",
      record_id: requestId,
      changes: buildAuditChanges(beforeRow, afterRow),
      metadata: { period_id: periodId, request_id: requestId },
    });
    return res.json({ ok: true, challenge_request: mapChallengeRequest(afterRow) });
  } catch (error) {
    if (error?.httpStatus) {
      return res.status(error.httpStatus).json({
        ok: false,
        ...(error.code ? { code: error.code } : {}),
        message: error.message || "Failed to update Challenge request",
      });
    }
    console.error("Failed to update Challenge request", error);
    return res.status(500).json({ ok: false, message: "Failed to update Challenge request" });
  }
});

const EDITABLE_CHALLENGE_DUEL_STATUSES = new Set(["Planned", "In progress", "Error"]);

app.patch("/challenge-periods/:id/requests/:requestId/reschedule", requireAuthenticated, async (req, res) => {
  const periodId = normalizeNullableText(req.params.id);
  const requestId = normalizeNullableText(req.params.requestId);
  const playerId = normalizeNullableText(req.user?.player_id);
  const { options: timeOptions, error: timeOptionsError } = normalizeChallengeRequestTimeOptions(req.body || {});
  const formatPayload = normalizeChallengeRequestFormatPayload(req.body || {});

  if (!playerId) return res.status(403).json({ ok: false, code: "profile_required", message: "Linked player profile is required" });
  if (!periodId || !requestId) return res.status(400).json({ ok: false, message: "Invalid Challenge request id" });
  if (timeOptionsError) return res.status(400).json({ ok: false, message: timeOptionsError });
  if (!formatPayload.allows_bo3 && !formatPayload.allows_bo5) {
    return res.status(400).json({ ok: false, message: "Choose at least one match format" });
  }

  try {
    const [period, beforeRow, beforeDuel] = await Promise.all([
      loadChallengePeriodById(periodId),
      loadChallengeRequestById(periodId, requestId),
      loadChallengeDuelByRequest(periodId, requestId),
    ]);
    if (!period || !["planning_open", "active"].includes(period.status)) {
      return res.status(404).json({ ok: false, message: "Editable Challenge period not found" });
    }
    if (!beforeRow || ![beforeRow.player_1_id, beforeRow.player_2_id].includes(playerId)) {
      return res.status(404).json({ ok: false, message: "Challenge request not found" });
    }
    if (beforeRow.status !== "accepted") {
      return res.status(409).json({ ok: false, message: "Only accepted Challenge matches can request a new time" });
    }
    if (!beforeDuel || !EDITABLE_CHALLENGE_DUEL_STATUSES.has(beforeDuel.status)) {
      return res.status(409).json({ ok: false, message: "Done Challenge matches cannot request a new time" });
    }
    const outOfRangeOption = timeOptions.find((timeOption) => timeOption && !isChallengeTimeWithinPeriod(timeOption, period));
    if (outOfRangeOption) {
      return res.status(400).json({ ok: false, message: "Time options must be within the Challenge playing window" });
    }
    const nextAwaitingPlayerId = beforeRow.player_1_id === playerId ? beforeRow.player_2_id : beforeRow.player_1_id;
    let afterRow = null;
    let afterDuel = null;

    await dbRunAsync("BEGIN IMMEDIATE TRANSACTION");
    try {
      const lockedRequest = await loadChallengeRequestById(periodId, requestId);
      const lockedDuel = await loadChallengeDuelByRequest(periodId, requestId);
      if (!lockedRequest || lockedRequest.status !== "accepted" || ![lockedRequest.player_1_id, lockedRequest.player_2_id].includes(playerId)) {
        const error = new Error("Challenge request is no longer accepted");
        error.httpStatus = 409;
        throw error;
      }
      if (!lockedDuel || !EDITABLE_CHALLENGE_DUEL_STATUSES.has(lockedDuel.status)) {
        const error = new Error("Challenge match can no longer request a new time");
        error.httpStatus = 409;
        throw error;
      }

      await dbRunAsync(
        `
          UPDATE challenge_requests
          SET
            status = 'pending',
            awaiting_player_id = ?,
            time_option_1_utc = ?,
            time_option_2_utc = ?,
            time_option_3_utc = ?,
            allows_bo3 = ?,
            allows_bo5 = ?,
            accepted_time_utc = NULL,
            accepted_format = NULL,
            updated_at = CURRENT_TIMESTAMP
          WHERE period_id = ?
            AND id = ?
            AND status = 'accepted'
        `,
        [
          nextAwaitingPlayerId,
          timeOptions[0],
          timeOptions[1] || null,
          timeOptions[2] || null,
          formatPayload.allows_bo3,
          formatPayload.allows_bo5,
          periodId,
          requestId,
        ]
      );
      await dbRunAsync(
        `
          UPDATE duels
          SET
            status = 'Requested new time',
            time_utc = NULL,
            duel_format = NULL,
            dw1 = NULL,
            dw2 = NULL,
            updated_by = ?,
            updated_at = CURRENT_TIMESTAMP
          WHERE id = ?
            AND challenge_period_id = ?
            AND challenge_request_id = ?
            AND status IN ('Planned', 'In progress', 'Error')
            AND source_type = 'challenge'
            AND deleted_at IS NULL
        `,
        [playerId, lockedDuel.id, periodId, requestId]
      );
      afterRow = await loadChallengeRequestById(periodId, requestId);
      afterDuel = await loadChallengeDuelByRequest(periodId, requestId);
      await dbRunAsync("COMMIT");
    } catch (error) {
      await dbRunAsync("ROLLBACK").catch(() => {});
      throw error;
    }

    logAuditEvent({
      ...getAuditActor(req.user),
      event_type: "challenge_request.reschedule_requested",
      entity_type: "challenge_request",
      action: "update",
      record_id: requestId,
      changes: buildAuditChanges(beforeRow, afterRow),
      metadata: { period_id: periodId, request_id: requestId, duel_id: beforeDuel.id },
    });
    logAuditEvent({
      ...getAuditActor(req.user),
      event_type: "challenge_duel.reschedule_requested",
      entity_type: "duel",
      action: "update",
      record_id: beforeDuel.id,
      changes: buildAuditChanges(beforeDuel, afterDuel),
      metadata: { period_id: periodId, request_id: requestId, duel_id: beforeDuel.id },
    });
    return res.json({
      ok: true,
      challenge_request: mapChallengeRequest(afterRow),
      duel: afterDuel || null,
    });
  } catch (error) {
    if (error?.httpStatus) return res.status(error.httpStatus).json({ ok: false, message: error.message || "Failed to request time change" });
    console.error("Failed to request Challenge match time change", error);
    return res.status(500).json({ ok: false, message: "Failed to request time change" });
  }
});

app.patch("/challenge-periods/:id/requests/:requestId/cancel-match", requireAuthenticated, async (req, res) => {
  const periodId = normalizeNullableText(req.params.id);
  const requestId = normalizeNullableText(req.params.requestId);
  const playerId = normalizeNullableText(req.user?.player_id);

  if (!playerId) return res.status(403).json({ ok: false, code: "profile_required", message: "Linked player profile is required" });
  if (!periodId || !requestId) return res.status(400).json({ ok: false, message: "Invalid Challenge request id" });

  try {
    const [beforeRow, beforeDuel] = await Promise.all([
      loadChallengeRequestById(periodId, requestId),
      loadChallengeDuelByRequest(periodId, requestId),
    ]);
    if (!beforeRow || ![beforeRow.player_1_id, beforeRow.player_2_id].includes(playerId)) {
      return res.status(404).json({ ok: false, message: "Challenge request not found" });
    }
    if (beforeRow.status !== "accepted") {
      return res.status(409).json({ ok: false, message: "Only accepted Challenge matches can be cancelled" });
    }
    if (!beforeDuel || !EDITABLE_CHALLENGE_DUEL_STATUSES.has(beforeDuel.status)) {
      return res.status(409).json({ ok: false, message: "Done Challenge matches cannot be cancelled" });
    }
    let afterRow = null;
    let afterDuel = null;

    await dbRunAsync("BEGIN IMMEDIATE TRANSACTION");
    try {
      const lockedRequest = await loadChallengeRequestById(periodId, requestId);
      const lockedDuel = await loadChallengeDuelByRequest(periodId, requestId);
      if (!lockedRequest || lockedRequest.status !== "accepted" || ![lockedRequest.player_1_id, lockedRequest.player_2_id].includes(playerId)) {
        const error = new Error("Challenge request is no longer accepted");
        error.httpStatus = 409;
        throw error;
      }
      if (!lockedDuel || !EDITABLE_CHALLENGE_DUEL_STATUSES.has(lockedDuel.status)) {
        const error = new Error("Challenge match can no longer be cancelled");
        error.httpStatus = 409;
        throw error;
      }

      await dbRunAsync(
        `
          UPDATE duels
          SET
            status = 'Cancelled',
            cancelled_by_player_id = ?,
            cancellation_reason = 'cancelled_by_player',
            cancelled_at = CURRENT_TIMESTAMP,
            updated_by = ?,
            updated_at = CURRENT_TIMESTAMP
          WHERE id = ?
            AND challenge_period_id = ?
            AND challenge_request_id = ?
            AND status IN ('Planned', 'In progress', 'Error')
            AND source_type = 'challenge'
            AND deleted_at IS NULL
        `,
        [playerId, playerId, lockedDuel.id, periodId, requestId]
      );
      await dbRunAsync(
        `
          UPDATE challenge_requests
          SET
            status = 'cancelled_by_sender',
            updated_at = CURRENT_TIMESTAMP
          WHERE period_id = ?
            AND id = ?
            AND status = 'accepted'
        `,
        [periodId, requestId]
      );
      afterRow = await loadChallengeRequestById(periodId, requestId);
      afterDuel = await loadChallengeDuelByRequest(periodId, requestId);
      await dbRunAsync("COMMIT");
    } catch (error) {
      await dbRunAsync("ROLLBACK").catch(() => {});
      throw error;
    }

    logAuditEvent({
      ...getAuditActor(req.user),
      event_type: "challenge_request.match_cancelled",
      entity_type: "challenge_request",
      action: "update",
      record_id: requestId,
      changes: buildAuditChanges(beforeRow, afterRow),
      metadata: { period_id: periodId, request_id: requestId, duel_id: beforeDuel.id },
    });
    logAuditEvent({
      ...getAuditActor(req.user),
      event_type: "challenge_duel.cancelled_by_player",
      entity_type: "duel",
      action: "update",
      record_id: beforeDuel.id,
      changes: buildAuditChanges(beforeDuel, afterDuel),
      metadata: { period_id: periodId, request_id: requestId, duel_id: beforeDuel.id },
    });
    return res.json({
      ok: true,
      challenge_request: mapChallengeRequest(afterRow),
      duel: afterDuel || null,
    });
  } catch (error) {
    if (error?.httpStatus) return res.status(error.httpStatus).json({ ok: false, message: error.message || "Failed to cancel Challenge match" });
    console.error("Failed to cancel Challenge match", error);
    return res.status(500).json({ ok: false, message: "Failed to cancel Challenge match" });
  }
});

app.patch("/challenge-periods/:id/requests/:requestId/accept", requireAuthenticated, async (req, res) => {
  const periodId = normalizeNullableText(req.params.id);
  const requestId = normalizeNullableText(req.params.requestId);
  const playerId = normalizeNullableText(req.user?.player_id);
  const acceptedTimeUtc = normalizeUtcTimestamp(req.body?.accepted_time_utc ?? req.body?.acceptedTimeUtc);
  const acceptedFormat = normalizeNullableText(req.body?.accepted_format ?? req.body?.acceptedFormat);
  const acceptedFormatKey = String(acceptedFormat || "").toLowerCase();
  const canonicalFormat = acceptedFormatKey === "bo3" ? "Bo3" : acceptedFormatKey === "bo5" ? "Bo5" : "";

  if (!playerId) return res.status(403).json({ ok: false, code: "profile_required", message: "Linked player profile is required" });
  if (!periodId || !requestId) return res.status(400).json({ ok: false, message: "Invalid Challenge request id" });
  if (!acceptedTimeUtc) return res.status(400).json({ ok: false, message: "Choose a time option" });
  if (!canonicalFormat) return res.status(400).json({ ok: false, message: "Choose a match format" });

  try {
    const [period, beforeRow] = await Promise.all([
      loadChallengePeriodById(periodId),
      loadChallengeRequestById(periodId, requestId),
    ]);
    if (!period || !["planning_open", "active"].includes(period.status)) {
      return res.status(404).json({ ok: false, message: "Editable Challenge period not found" });
    }
    if (!beforeRow || ![beforeRow.player_1_id, beforeRow.player_2_id].includes(playerId)) {
      return res.status(404).json({ ok: false, message: "Challenge request not found" });
    }
    if (beforeRow.awaiting_player_id !== playerId) {
      return res.status(403).json({ ok: false, message: "Only the awaiting player can accept this request" });
    }
    if (beforeRow.status !== "pending") {
      return res.status(409).json({ ok: false, message: "Only pending requests can be accepted" });
    }
    const requestTimes = [beforeRow.time_option_1_utc, beforeRow.time_option_2_utc, beforeRow.time_option_3_utc]
      .map(normalizeUtcTimestamp)
      .filter(Boolean);
    if (!requestTimes.includes(acceptedTimeUtc)) {
      return res.status(400).json({ ok: false, message: "Choose one of the proposed time options" });
    }
    if ((canonicalFormat === "Bo3" && Number(beforeRow.allows_bo3) !== 1) || (canonicalFormat === "Bo5" && Number(beforeRow.allows_bo5) !== 1)) {
      return res.status(400).json({ ok: false, message: "Choose an allowed match format" });
    }
    if (!isChallengeTimeWithinPeriod(acceptedTimeUtc, period)) {
      return res.status(400).json({ ok: false, message: "Accepted time must be within the Challenge playing window" });
    }
    let duelId = buildChallengeDuelId(periodId, requestId);
    let afterRow = null;
    let duelRow = null;
    let playerMatchCapacities = [];
    let autoCancellationResult = {
      auto_cancelled_request_ids: [],
      auto_cancelled_request_count: 0,
      cancelled_duel_count: 0,
    };
    const releaseChallengeAcceptLock = await acquireChallengeAcceptLock();
    try {
      await dbRunAsync("BEGIN IMMEDIATE TRANSACTION");
    } catch (error) {
      releaseChallengeAcceptLock();
      throw error;
    }
    try {
      const [lockedPeriod, lockedRequest] = await Promise.all([
        loadChallengePeriodById(periodId),
        loadChallengeRequestById(periodId, requestId),
      ]);
      if (!lockedPeriod || !["planning_open", "active"].includes(lockedPeriod.status)) {
        const error = new Error("Editable Challenge period not found");
        error.httpStatus = 404;
        throw error;
      }
      const lockedDuelTournamentId = normalizeNullableText(lockedPeriod.rivals_tournament_id);
      const lockedDuelRanking = await loadTournamentRanking(lockedDuelTournamentId);
      if (!lockedRequest || lockedRequest.status !== "pending" || lockedRequest.awaiting_player_id !== playerId) {
        const error = new Error("Challenge request is no longer pending");
        error.httpStatus = 409;
        throw error;
      }
      const lockedRequestTimes = [lockedRequest.time_option_1_utc, lockedRequest.time_option_2_utc, lockedRequest.time_option_3_utc]
        .map(normalizeUtcTimestamp)
        .filter(Boolean);
      if (!lockedRequestTimes.includes(acceptedTimeUtc)) {
        const error = new Error("Choose one of the proposed time options");
        error.httpStatus = 400;
        throw error;
      }
      if ((canonicalFormat === "Bo3" && Number(lockedRequest.allows_bo3) !== 1) || (canonicalFormat === "Bo5" && Number(lockedRequest.allows_bo5) !== 1)) {
        const error = new Error("Choose an allowed match format");
        error.httpStatus = 400;
        throw error;
      }
      if (!isChallengeTimeWithinPeriod(acceptedTimeUtc, lockedPeriod)) {
        const error = new Error("Accepted time must be within the Challenge playing window");
        error.httpStatus = 400;
        throw error;
      }
      const existingRescheduleDuel = await loadChallengeDuelByRequest(periodId, requestId);
      if (existingRescheduleDuel && !["Draft", "Requested new time"].includes(existingRescheduleDuel.status)) {
        const error = new Error("Challenge match already exists for this request");
        error.httpStatus = 409;
        throw error;
      }
      if (existingRescheduleDuel) {
        duelId = existingRescheduleDuel.id;
      }
      const [
        player1PeriodStatus,
        player2PeriodStatus,
        player1Capacity,
        player2Capacity,
        player1TournamentProgress,
        player2TournamentProgress,
        blockingPairDuel,
        scheduleConflict,
      ] = await Promise.all([
        loadChallengePeriodPlayerStatus(periodId, lockedRequest.player_1_id),
        loadChallengePeriodPlayerStatus(periodId, lockedRequest.player_2_id),
        loadChallengeMatchCapacityForPlayer(lockedPeriod, lockedRequest.player_1_id),
        loadChallengeMatchCapacityForPlayer(lockedPeriod, lockedRequest.player_2_id),
        loadChallengeTournamentProgressForPlayer(lockedPeriod, lockedRequest.player_1_id),
        loadChallengeTournamentProgressForPlayer(lockedPeriod, lockedRequest.player_2_id),
        loadChallengeBlockingRivalsDuel(
          lockedPeriod,
          lockedRequest.player_1_id,
          lockedRequest.player_2_id,
          { excludeDuelId: existingRescheduleDuel?.id }
        ),
        loadChallengeScheduleConflict(db, {
          periodId,
          playerIds: [lockedRequest.player_1_id, lockedRequest.player_2_id],
          timeUtc: acceptedTimeUtc,
          format: canonicalFormat,
          excludeDuelId: existingRescheduleDuel?.id,
        }),
      ]);
      const player1Status = normalizeChallengePlayerPeriodStatus(player1PeriodStatus?.status);
      const player2Status = normalizeChallengePlayerPeriodStatus(player2PeriodStatus?.status);
      if (
        !isChallengePlayerRequestEligibleStatus(player1Status)
        || !isChallengePlayerRequestEligibleStatus(player2Status)
      ) {
        const error = new Error("One of the players is not playing in this Challenge period");
        error.httpStatus = 409;
        throw error;
      }
      if (player1Capacity.is_match_limit_reached || player2Capacity.is_match_limit_reached) {
        const error = new Error("One of the players has reached the Challenge match limit for this period");
        error.httpStatus = 409;
        throw error;
      }
      if (player1TournamentProgress.is_tpr_target_reached) {
        throw createChallengeTprTargetReachedError(
          player1TournamentProgress,
          lockedRequest.player_1_id === playerId ? "You" : "Opponent"
        );
      }
      if (player2TournamentProgress.is_tpr_target_reached) {
        throw createChallengeTprTargetReachedError(
          player2TournamentProgress,
          lockedRequest.player_2_id === playerId ? "You" : "Opponent"
        );
      }
      if (blockingPairDuel) {
        const error = new Error(getChallengePairBlockedMessage(lockedPeriod));
        error.httpStatus = 409;
        throw error;
      }
      if (scheduleConflict) {
        const error = new Error(
          `Selected time conflicts with another Challenge match. Keep at least ${scheduleConflict.required_gap_minutes} minutes between match starts.`
        );
        error.httpStatus = 409;
        error.code = "challenge_schedule_conflict";
        error.conflictingDuel = scheduleConflict.duel;
        error.scheduleConflict = {
          conflicting_player_ids: scheduleConflict.conflicting_player_ids,
          required_gap_minutes: scheduleConflict.required_gap_minutes,
          start_difference_minutes: scheduleConflict.start_difference_minutes,
        };
        throw error;
      }

      await dbRunAsync(
        `
          UPDATE challenge_requests
          SET
            status = 'accepted',
            accepted_time_utc = ?,
            accepted_format = ?,
            updated_at = CURRENT_TIMESTAMP
          WHERE period_id = ?
            AND id = ?
            AND status = 'pending'
        `,
        [acceptedTimeUtc, canonicalFormat, periodId, requestId]
      );
      if (existingRescheduleDuel) {
        await dbRunAsync(
          `
            UPDATE duels
            SET
              tournament_id = COALESCE(?, tournament_id),
              ranking = ?,
              duel_format = ?,
              time_utc = ?,
              player_1_id = ?,
              player_2_id = ?,
              status = 'Planned',
              cancelled_by_player_id = NULL,
              cancellation_reason = NULL,
              cancelled_at = NULL,
              updated_by = ?,
              updated_at = CURRENT_TIMESTAMP
            WHERE id = ?
              AND challenge_period_id = ?
              AND challenge_request_id = ?
              AND status IN ('Draft', 'Requested new time')
              AND source_type = 'challenge'
              AND deleted_at IS NULL
          `,
          [
            lockedDuelTournamentId,
            lockedDuelRanking,
            canonicalFormat,
            acceptedTimeUtc,
            lockedRequest.player_1_id,
            lockedRequest.player_2_id,
            playerId,
            duelId,
            periodId,
            requestId,
          ]
        );
      } else {
        const ggRatingContext = await loadGgRatingContext();
        const { ggRatingFull, ggRating } = calculateGgDuelRating(
          ggRatingContext,
          lockedRequest.player_1_id,
          lockedRequest.player_2_id,
          lockedDuelRanking
        );
        await dbRunAsync(
          `
            INSERT INTO duels (
              id,
              tournament_id,
              match_id,
              duel_number,
              duel_format,
              time_utc,
              custom_time,
              player_1_id,
              player_2_id,
              dw1,
              dw2,
              gg_rating_full,
              gg_rating,
              ranking,
              status,
              created_by,
              updated_by,
              deleted_by,
              deleted_at,
              challenge_period_id,
              challenge_request_id,
              source_type,
              created_at,
              updated_at
            )
            VALUES (?, ?, NULL, NULL, ?, ?, NULL, ?, ?, NULL, NULL, ?, ?, ?, 'Planned', ?, ?, NULL, NULL, ?, ?, 'challenge', CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
          `,
          [
            duelId,
            lockedDuelTournamentId,
            canonicalFormat,
            acceptedTimeUtc,
            lockedRequest.player_1_id,
            lockedRequest.player_2_id,
            ggRatingFull,
            ggRating,
            lockedDuelRanking,
            playerId,
            playerId,
            periodId,
            requestId,
          ]
        );
      }
      const acceptedPlayerIds = [lockedRequest.player_1_id, lockedRequest.player_2_id];
      const postAcceptCapacities = await loadChallengeMatchCapacities(db, {
        periodId,
        playerIds: acceptedPlayerIds,
        maxMatchesPerPlayer: lockedPeriod.max_matches_per_player,
      });
      playerMatchCapacities = acceptedPlayerIds.map((acceptedPlayerId) => ({
        player_id: acceptedPlayerId,
        ...(postAcceptCapacities[acceptedPlayerId]
          || buildChallengeMatchCapacity(0, lockedPeriod.max_matches_per_player)),
      }));
      const saturatedPlayerIds = playerMatchCapacities
        .filter((capacity) => capacity.is_match_limit_reached)
        .map((capacity) => capacity.player_id);
      const postAcceptTournamentProgress = await Promise.all(
        acceptedPlayerIds.map((acceptedPlayerId) => (
          loadChallengeTournamentProgressForPlayer(lockedPeriod, acceptedPlayerId)
        ))
      );
      const tprTargetReachedPlayerIds = acceptedPlayerIds
        .filter((_acceptedPlayerId, index) => postAcceptTournamentProgress[index].is_tpr_target_reached);
      autoCancellationResult = await closeChallengePendingRequestsAfterAccept(db, {
        periodId,
        rivalsTournamentId: lockedPeriod.rivals_tournament_id,
        acceptedRequestId: requestId,
        player1Id: lockedRequest.player_1_id,
        player2Id: lockedRequest.player_2_id,
        saturatedPlayerIds,
        tprTargetReachedPlayerIds,
        actorPlayerId: playerId,
      });

      afterRow = await loadChallengeRequestById(periodId, requestId);
      duelRow = await dbGetAsync("SELECT id, status, time_utc, duel_format FROM duels WHERE id = ? LIMIT 1", [duelId]);
      await dbRunAsync("COMMIT");
    } catch (error) {
      await dbRunAsync("ROLLBACK").catch(() => {});
      throw error;
    } finally {
      releaseChallengeAcceptLock();
    }

    logAuditEvent({
      ...getAuditActor(req.user),
      event_type: "challenge_request.accepted",
      entity_type: "challenge_request",
      action: "update",
      record_id: requestId,
      changes: buildAuditChanges(beforeRow, afterRow),
      metadata: {
        period_id: periodId,
        request_id: requestId,
        duel_id: duelId,
        auto_cancelled_request_count: autoCancellationResult.auto_cancelled_request_count,
        cancelled_duel_count: autoCancellationResult.cancelled_duel_count,
      },
    });
    return res.json({
      ok: true,
      challenge_request: mapChallengeRequest(afterRow),
      duel: duelRow || null,
      player_match_capacities: playerMatchCapacities,
      auto_cancelled_request_count: autoCancellationResult.auto_cancelled_request_count,
    });
  } catch (error) {
    if (error?.httpStatus) {
      return res.status(error.httpStatus).json({
        ok: false,
        ...(error.code ? { code: error.code } : {}),
        message: error.message || "Failed to accept Challenge request",
        ...(error.conflictingDuel ? { conflicting_duel: error.conflictingDuel } : {}),
        ...(error.scheduleConflict ? { conflict: error.scheduleConflict } : {}),
      });
    }
    if (error?.code === "SQLITE_CONSTRAINT") {
      return res.status(409).json({ ok: false, message: "Challenge match already exists for this request" });
    }
    console.error("Failed to accept Challenge request", error);
    return res.status(500).json({ ok: false, message: "Failed to accept Challenge request" });
  }
});

app.patch("/challenge-periods/:id/player-availability", requireAuthenticated, async (req, res) => {
  const periodId = normalizeNullableText(req.params.id);
  const playerId = normalizeNullableText(req.user?.player_id);

  if (!playerId) {
    return res.status(403).json({
      ok: false,
      code: "profile_required",
      message: "Linked player profile is required",
    });
  }
  if (!periodId) {
    return res.status(400).json({ ok: false, message: "Invalid Challenge period id" });
  }

  try {
    const [period, beforeRow, timeContext] = await Promise.all([
      loadChallengePeriodById(periodId),
      loadChallengePeriodPlayerStatus(periodId, playerId),
      loadChallengePlayerTimeContext(playerId),
    ]);
    if (!period || !["planning_open", "active"].includes(period.status)) {
      return res.status(404).json({ ok: false, message: "Editable Challenge period not found" });
    }
    const tournamentProgress = await loadChallengeTournamentProgressForPlayer(period, playerId);
    if (tournamentProgress.is_tpr_target_reached) {
      throw createChallengeTprTargetReachedError(tournamentProgress);
    }
    if (normalizeChallengePlayerPeriodStatus(beforeRow?.status) !== "available") {
      return res.status(409).json({ ok: false, message: "Set your period status to Open to match first" });
    }

    const normalized = normalizeChallengeAvailability(req.body?.availability, period, timeContext?.timezone || "UTC");
    if (normalized.error) {
      return res.status(400).json({ ok: false, message: normalized.error });
    }

    const values = [];
    for (let index = 0; index < 3; index += 1) {
      values.push(
        normalized.availability[index]?.start_utc || null,
        normalized.availability[index]?.end_utc || null
      );
    }
    const updateResult = await dbRunAsync(
      `
        UPDATE challenge_period_players
        SET
          availability_start_1_utc = ?,
          availability_end_1_utc = ?,
          availability_start_2_utc = ?,
          availability_end_2_utc = ?,
          availability_start_3_utc = ?,
          availability_end_3_utc = ?,
          updated_at = CURRENT_TIMESTAMP
        WHERE period_id = ?
          AND player_id = ?
          AND status = 'available'
      `,
      [...values, periodId, playerId]
    );
    if (!Number(updateResult?.changes)) {
      return res.status(409).json({ ok: false, message: "Your period status is no longer Open to match" });
    }

    const afterRow = await loadChallengePeriodPlayerStatus(periodId, playerId);
    logAuditEvent({
      ...getAuditActor(req.user),
      event_type: "challenge_period_player.availability_updated",
      entity_type: "challenge_period_player",
      action: "update",
      record_id: `${periodId}:${playerId}`,
      changes: buildAuditChanges(beforeRow, afterRow),
      metadata: { period_id: periodId, player_id: playerId },
    });
    return res.json({
      ok: true,
      period_player: {
        ...afterRow,
        availability: mapChallengeAvailability(afterRow),
      },
    });
  } catch (error) {
    if (error?.httpStatus) {
      return res.status(error.httpStatus).json({
        ok: false,
        ...(error.code ? { code: error.code } : {}),
        message: error.message || "Failed to update playing periods",
      });
    }
    console.error("Failed to update Challenge player availability", error);
    return res.status(500).json({ ok: false, message: "Failed to update playing periods" });
  }
});

app.patch("/challenge-periods/:id/player-status", requireAuthenticated, async (req, res) => {
  const periodId = normalizeNullableText(req.params.id);
  const playerId = normalizeNullableText(req.user?.player_id);
  const nextStatus = getManualChallengePlayerPeriodStatus(req.body?.status);

  if (!playerId) {
    return res.status(403).json({
      ok: false,
      code: "profile_required",
      message: "Linked player profile is required",
    });
  }
  if (!periodId) {
    return res.status(400).json({ ok: false, message: "Invalid Challenge period id" });
  }
  if (!nextStatus) {
    return res.status(400).json({ ok: false, message: "Status must be not_selected, available, or unavailable" });
  }

  try {
    const period = await loadChallengePeriodById(periodId);
    if (!period || !["planning_open", "active"].includes(period.status)) {
      return res.status(404).json({ ok: false, message: "Editable Challenge period not found" });
    }
    const tournamentProgress = await loadChallengeTournamentProgressForPlayer(period, playerId);
    if (tournamentProgress.is_tpr_target_reached) {
      throw createChallengeTprTargetReachedError(tournamentProgress);
    }

    const beforeRow = await loadChallengePeriodPlayerStatus(periodId, playerId);

    await dbRunAsync("BEGIN IMMEDIATE TRANSACTION");
    try {
      if (shouldCloseChallengeRequestsForPlayerStatus(nextStatus)) {
        await dbRunAsync(
          `
            UPDATE duels
            SET
              status = 'Cancelled',
              cancelled_by_player_id = ?,
              cancellation_reason = 'player_closed_to_requests',
              cancelled_at = CURRENT_TIMESTAMP,
              updated_by = ?,
              updated_at = CURRENT_TIMESTAMP
            WHERE challenge_period_id = ?
              AND source_type = 'challenge'
              AND deleted_at IS NULL
              AND status IN ('Draft', 'Requested new time')
              AND challenge_request_id IN (
                SELECT id
                FROM challenge_requests
                WHERE period_id = ?
                  AND status = 'pending'
                  AND (player_1_id = ? OR player_2_id = ?)
              )
          `,
          [playerId, playerId, periodId, periodId, playerId, playerId]
        );
        await dbRunAsync(
          `
            UPDATE challenge_requests
            SET
              status = 'auto_cancelled',
              comment = ?,
              updated_at = CURRENT_TIMESTAMP
            WHERE period_id = ?
              AND status = 'pending'
              AND (player_1_id = ? OR player_2_id = ?)
          `,
          [getChallengeAutoClosedComment("player_unavailable"), periodId, playerId, playerId]
        );
      }

      await dbRunAsync(
        `
          INSERT INTO challenge_period_players (
            period_id,
            player_id,
            status,
            created_at,
            status_updated_at,
            updated_at
          )
          VALUES (?, ?, ?, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
          ON CONFLICT(period_id, player_id) DO UPDATE SET
            status = excluded.status,
            status_updated_at = CASE
              WHEN challenge_period_players.status <> excluded.status THEN CURRENT_TIMESTAMP
              ELSE challenge_period_players.status_updated_at
            END,
            updated_at = CURRENT_TIMESTAMP
        `,
        [periodId, playerId, nextStatus]
      );
      await dbRunAsync("COMMIT");
    } catch (error) {
      await dbRunAsync("ROLLBACK").catch(() => {});
      throw error;
    }

    const afterRow = await loadChallengePeriodPlayerStatus(periodId, playerId);
    logAuditEvent({
      ...getAuditActor(req.user),
      event_type: "challenge_period_player.status_updated",
      entity_type: "challenge_period_player",
      action: "update",
      record_id: `${periodId}:${playerId}`,
      changes: buildAuditChanges(beforeRow, afterRow),
      metadata: { period_id: periodId, player_id: playerId },
    });

    return res.json({
      ok: true,
      period_player: afterRow || {
        period_id: periodId,
        player_id: playerId,
        status: nextStatus,
      },
    });
  } catch (error) {
    if (error?.httpStatus) {
      return res.status(error.httpStatus).json({
        ok: false,
        ...(error.code ? { code: error.code } : {}),
        message: error.message || "Failed to update Challenge status",
      });
    }
    console.error("Failed to update Challenge player period status", error);
    return res.status(500).json({ ok: false, message: "Failed to update Challenge status" });
  }
});

app.get("/challenge-periods", requireAdmin, async (_req, res) => {
  try {
    const rows = await dbAllAsync(`
      SELECT
        id,
        name,
        short_name,
        description,
        logo,
        rivals_tournament_id,
        priority,
        max_matches_per_player,
        max_pending_requests_per_player,
        status,
        planning_starts_at,
        play_starts_at,
        play_ends_at,
        result_review_ends_at,
        created_by,
        updated_by,
        created_at,
        updated_at
      FROM challenge_periods
      ORDER BY datetime(planning_starts_at) DESC, datetime(play_starts_at) DESC, id ASC
    `);
    return res.json({ ok: true, challenge_periods: rows || [] });
  } catch (error) {
    console.error("Failed to load challenge periods", error);
    return res.status(500).json({ ok: false, message: "Failed to load challenge periods" });
  }
});

app.post("/challenge-periods", requireAdmin, async (req, res) => {
  const actorPlayerId = normalizeNullableText(req.user?.player_id ?? req.user?.bga_id);
  const period = normalizeChallengePeriodPayload(req.body);
  const validationError = validateChallengePeriodPayload(period);
  if (validationError) {
    return res.status(400).json({ ok: false, message: validationError });
  }

  const requestedId = normalizeNullableText(req.body?.id);
  const periodId = requestedId || buildChallengePeriodId(period.name, period.play_starts_at);

  try {
    const rivalsTournament = await resolveChallengePeriodRivalsTournamentId(period.rivals_tournament_id);
    if (rivalsTournament.error) {
      return res.status(400).json({ ok: false, message: rivalsTournament.error });
    }
    period.rivals_tournament_id = rivalsTournament.id;

    await dbRunAsync(
      `
        INSERT INTO challenge_periods (
          id,
          name,
          short_name,
          description,
          logo,
          rivals_tournament_id,
          priority,
          max_matches_per_player,
          max_pending_requests_per_player,
          status,
          planning_starts_at,
          play_starts_at,
          play_ends_at,
          result_review_ends_at,
          created_by,
          updated_by,
          created_at,
          updated_at
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
      `,
      [
        periodId,
        period.name,
        period.short_name,
        period.description,
        period.logo,
        period.rivals_tournament_id,
        period.priority,
        period.max_matches_per_player,
        period.max_pending_requests_per_player,
        period.status,
        period.planning_starts_at,
        period.play_starts_at,
        period.play_ends_at,
        period.result_review_ends_at,
        actorPlayerId,
        actorPlayerId,
      ]
    );
    const createdRow = await loadChallengePeriodById(periodId);
    logAuditEvent({
      ...getAuditActor(req.user),
      event_type: "challenge_period.created",
      entity_type: "challenge_period",
      action: "create",
      record_id: periodId,
      changes: { before: null, after: createdRow },
      metadata: { period_id: periodId },
    });
    return res.status(201).json({ ok: true, challenge_period: createdRow || null });
  } catch (error) {
    if (String(error?.message || "").includes("UNIQUE")) {
      return res.status(409).json({ ok: false, message: "Challenge period with this id already exists" });
    }
    console.error("Failed to create challenge period", error);
    return res.status(500).json({ ok: false, message: "Failed to create challenge period" });
  }
});

app.patch("/challenge-periods/:id", requireAdmin, async (req, res) => {
  const periodId = normalizeNullableText(req.params.id);
  const payloadId = normalizeNullableText(req.body?.id);
  const actorPlayerId = normalizeNullableText(req.user?.player_id ?? req.user?.bga_id);
  const period = normalizeChallengePeriodPayload(req.body);
  const validationError = validateChallengePeriodPayload(period);

  if (!periodId) {
    return res.status(400).json({ ok: false, message: "Invalid challenge period id" });
  }
  if (payloadId && payloadId !== periodId) {
    return res.status(400).json({ ok: false, message: "Challenge period id cannot be changed" });
  }
  if (validationError) {
    return res.status(400).json({ ok: false, message: validationError });
  }

  try {
    const beforeRow = await loadChallengePeriodById(periodId);
    if (!beforeRow) {
      return res.status(404).json({ ok: false, message: "Challenge period not found" });
    }

    const rivalsTournament = await resolveChallengePeriodRivalsTournamentId(period.rivals_tournament_id);
    if (rivalsTournament.error) {
      return res.status(400).json({ ok: false, message: rivalsTournament.error });
    }
    period.rivals_tournament_id = rivalsTournament.id;

    let updatedRow = null;
    let expiredRequestAudits = [];
    await dbRunAsync("BEGIN IMMEDIATE TRANSACTION");
    try {
      const requestsToExpire = challengePeriodStatusExpiresPendingRequests(period.status)
        ? await dbAllAsync(
          `
            SELECT *
            FROM challenge_requests
            WHERE period_id = ?
              AND status = 'pending'
          `,
          [periodId]
        )
        : [];

      await dbRunAsync(
        `
          UPDATE challenge_periods
          SET
            name = ?,
            short_name = ?,
            description = ?,
            logo = ?,
            rivals_tournament_id = ?,
            priority = ?,
            max_matches_per_player = ?,
            max_pending_requests_per_player = ?,
            status = ?,
            planning_starts_at = ?,
            play_starts_at = ?,
            play_ends_at = ?,
            result_review_ends_at = ?,
            updated_by = ?,
            updated_at = CURRENT_TIMESTAMP
          WHERE id = ?
        `,
        [
          period.name,
          period.short_name,
          period.description,
          period.logo,
          period.rivals_tournament_id,
          period.priority,
          period.max_matches_per_player,
          period.max_pending_requests_per_player,
          period.status,
          period.planning_starts_at,
          period.play_starts_at,
          period.play_ends_at,
          period.result_review_ends_at,
          actorPlayerId,
          periodId,
        ]
      );

      if (requestsToExpire.length) {
        const requestIds = requestsToExpire.map((request) => request.id);
        await dbRunAsync(
          `
            UPDATE challenge_requests
            SET
              status = 'expired',
              comment = ?,
              updated_at = CURRENT_TIMESTAMP
            WHERE period_id = ?
              AND status = 'pending'
              AND id IN (${requestIds.map(() => "?").join(", ")})
          `,
          [getChallengeAutoClosedComment("period_closed"), periodId, ...requestIds]
        );
        const afterExpiredRequests = await dbAllAsync(
          `
            SELECT *
            FROM challenge_requests
            WHERE period_id = ?
              AND id IN (${requestIds.map(() => "?").join(", ")})
          `,
          [periodId, ...requestIds]
        );
        const afterExpiredRequestsById = new Map((afterExpiredRequests || []).map((request) => [request.id, request]));
        expiredRequestAudits = requestsToExpire
          .map((beforeRequest) => ({
            before: beforeRequest,
            after: afterExpiredRequestsById.get(beforeRequest.id) || null,
          }))
          .filter((entry) => entry.after);
      }

      updatedRow = await loadChallengePeriodById(periodId);
      await dbRunAsync("COMMIT");
    } catch (error) {
      await dbRunAsync("ROLLBACK").catch(() => {});
      throw error;
    }

    logAuditEvent({
      ...getAuditActor(req.user),
      event_type: "challenge_period.updated",
      entity_type: "challenge_period",
      action: "update",
      record_id: periodId,
      changes: buildAuditChanges(beforeRow, updatedRow),
      metadata: {
        period_id: periodId,
        expired_pending_request_count: expiredRequestAudits.length,
      },
    });
    expiredRequestAudits.forEach(({ before, after }) => {
      logAuditEvent({
        ...getAuditActor(req.user),
        event_type: "challenge_request.expired",
        entity_type: "challenge_request",
        action: "update",
        record_id: before.id,
        changes: buildAuditChanges(before, after),
        metadata: {
          period_id: periodId,
          request_id: before.id,
          reason: "period_status_changed",
          period_status: period.status,
        },
      });
    });
    return res.json({ ok: true, challenge_period: updatedRow || null });
  } catch (error) {
    console.error("Failed to update challenge period", error);
    return res.status(500).json({ ok: false, message: "Failed to update challenge period" });
  }
});

app.get("/duel-formats", requireAdmin, (_req, res, next) => {
  db.all(
    `
      SELECT
        format,
        games_to_win,
        minutes_to_play
      FROM duel_formats
      ORDER BY format COLLATE NOCASE ASC
    `,
    (err, rows) => {
      if (err) return next(err);
      return res.json({ ok: true, duel_formats: rows || [] });
    }
  );
});

app.post("/duel-formats", requireAdmin, (req, res) => {
  const format = normalizeNullableText(req.body?.format);
  const gamesToWin = normalizePositiveInteger(req.body?.games_to_win);
  const minutesToPlay = normalizePositiveInteger(req.body?.minutes_to_play);

  if (!format) {
    return res.status(400).json({ ok: false, message: "format is required" });
  }
  if (!gamesToWin) {
    return res.status(400).json({ ok: false, message: "games_to_win must be a positive integer" });
  }
  if (!minutesToPlay) {
    return res.status(400).json({ ok: false, message: "minutes_to_play must be a positive integer" });
  }

  return db.get(
    "SELECT format FROM duel_formats WHERE upper(trim(format)) = upper(?) LIMIT 1",
    [format],
    (dupErr, dupRow) => {
      if (dupErr) {
        return res.status(500).json({ ok: false, message: "Failed to validate duel format uniqueness" });
      }
      if (dupRow) {
        return res.status(409).json({ ok: false, message: "Duel format already exists" });
      }

      return db.run(
        `
          INSERT INTO duel_formats (format, games_to_win, minutes_to_play)
          VALUES (?, ?, ?)
        `,
        [format, gamesToWin, minutesToPlay],
        (insertErr) => {
          if (insertErr) {
            if (String(insertErr.message || "").includes("UNIQUE")) {
              return res.status(409).json({ ok: false, message: "Duel format already exists" });
            }
            return res.status(500).json({ ok: false, message: "Failed to create duel format" });
          }

          return db.get(
            `
              SELECT format, games_to_win, minutes_to_play
              FROM duel_formats
              WHERE upper(trim(format)) = upper(?)
              LIMIT 1
            `,
            [format],
            (selectErr, row) => {
              if (selectErr) {
                return res.status(500).json({ ok: false, message: "Failed to load duel format" });
              }
              return res.json({ ok: true, duel_format: row || null });
            }
          );
        }
      );
    }
  );
});

app.patch("/duel-formats/:format", requireAdmin, (req, res) => {
  const format = normalizeNullableText(req.params.format);
  const payloadFormat = normalizeNullableText(req.body?.format);
  const gamesToWin = normalizePositiveInteger(req.body?.games_to_win);
  const minutesToPlay = normalizePositiveInteger(req.body?.minutes_to_play);

  if (!format) {
    return res.status(400).json({ ok: false, message: "Invalid duel format" });
  }
  if (payloadFormat && payloadFormat.toLowerCase() !== format.toLowerCase()) {
    return res.status(400).json({ ok: false, message: "format cannot be changed" });
  }
  if (!gamesToWin) {
    return res.status(400).json({ ok: false, message: "games_to_win must be a positive integer" });
  }
  if (!minutesToPlay) {
    return res.status(400).json({ ok: false, message: "minutes_to_play must be a positive integer" });
  }

  return db.run(
    `
      UPDATE duel_formats
      SET
        games_to_win = ?,
        minutes_to_play = ?
      WHERE upper(trim(format)) = upper(?)
    `,
    [gamesToWin, minutesToPlay, format],
    function onUpdate(err) {
      if (err) {
        return res.status(500).json({ ok: false, message: "Failed to update duel format" });
      }
      if (!this || this.changes === 0) {
        return res.status(404).json({ ok: false, message: "Duel format not found" });
      }

      return db.get(
        `
          SELECT format, games_to_win, minutes_to_play
          FROM duel_formats
          WHERE upper(trim(format)) = upper(?)
          LIMIT 1
        `,
        [format],
        (selectErr, row) => {
          if (selectErr) {
            return res.status(500).json({ ok: false, message: "Failed to load duel format" });
          }
          return res.json({ ok: true, duel_format: row || null });
        }
      );
    }
  );
});

app.get("/system-settings", requireAdmin, async (_req, res) => {
  try {
    const rows = await dbAllAsync(
      `
        SELECT
          setting_key,
          setting_value,
          label,
          description,
          value_type,
          sort_order,
          updated_at
        FROM system_settings
        WHERE setting_key IN (${SYSTEM_SETTING_DEFINITIONS.map(() => "?").join(", ")})
        ORDER BY sort_order ASC, setting_key ASC
      `,
      SYSTEM_SETTING_DEFINITIONS.map((setting) => setting.key)
    );
    return res.json({
      ok: true,
      system_settings: (rows || []).map(serializeSystemSetting),
    });
  } catch (error) {
    console.error("Failed to load system settings", error);
    return res.status(500).json({ ok: false, message: "Failed to load system settings" });
  }
});

app.patch("/system-settings/:key", requireAdmin, async (req, res) => {
  const settingKey = normalizeNullableText(req.params.key);
  if (!settingKey || !SYSTEM_SETTING_KEYS.has(settingKey)) {
    return res.status(404).json({ ok: false, message: "System setting not found" });
  }

  const definition = SYSTEM_SETTING_DEFINITIONS.find((setting) => setting.key === settingKey);
  const rawValue = req.body?.setting_value ?? req.body?.value;
  const valueWasProvided = rawValue !== undefined && rawValue !== null && String(rawValue).trim() !== "";
  let settingValue = definition?.value_type === "date"
    ? normalizeDateOnly(rawValue)
    : normalizeNullableText(rawValue);

  if (definition?.value_type === "date" && valueWasProvided && !settingValue) {
    return res.status(400).json({ ok: false, message: "Date must use YYYY-MM-DD format" });
  }
  if (definition?.value_type === "integer") {
    const normalizedInteger = normalizeNullableText(rawValue);
    if (!normalizedInteger || !/^\d+$/.test(normalizedInteger)) {
      return res.status(400).json({ ok: false, message: "Value must be a whole number" });
    }
    const integerValue = Number.parseInt(normalizedInteger, 10);
    const minimum = definition.min_value == null ? null : Number(definition.min_value);
    const maximum = definition.max_value == null ? null : Number(definition.max_value);
    if (
      (minimum !== null && Number.isFinite(minimum) && integerValue < minimum)
      || (maximum !== null && Number.isFinite(maximum) && integerValue > maximum)
    ) {
      return res.status(400).json({
        ok: false,
        message: minimum !== null && maximum !== null
          ? `Value must be between ${minimum} and ${maximum}`
          : "Value is outside the allowed range",
      });
    }
    settingValue = String(integerValue);
  }

  try {
    const beforeRow = await dbGetAsync(
      "SELECT * FROM system_settings WHERE setting_key = ? LIMIT 1",
      [settingKey]
    );
    if (!beforeRow) return res.status(404).json({ ok: false, message: "System setting not found" });

    await dbRunAsync(
      `
        UPDATE system_settings
        SET
          setting_value = ?,
          updated_by = ?,
          updated_at = CURRENT_TIMESTAMP
        WHERE setting_key = ?
      `,
      [settingValue, normalizeNullableText(req.user?.player_id ?? req.user?.bga_id), settingKey]
    );
    const updatedRow = await dbGetAsync(
      `
        SELECT
          setting_key,
          setting_value,
          label,
          description,
          value_type,
          sort_order,
          updated_at
        FROM system_settings
        WHERE setting_key = ?
        LIMIT 1
      `,
      [settingKey]
    );
    logAuditEvent({
      ...getAuditActor(req.user),
      event_type: "system_setting.updated",
      entity_type: "system_setting",
      action: "update",
      record_id: settingKey,
      changes: buildAuditChanges(beforeRow, updatedRow),
      metadata: { setting_key: settingKey },
    });
    return res.json({
      ok: true,
      system_setting: serializeSystemSetting(updatedRow),
    });
  } catch (error) {
    console.error("Failed to update system setting", error);
    return res.status(500).json({ ok: false, message: "Failed to update system setting" });
  }
});

app.post("/admin-scripts/profile-bga-data/preview", requireAdmin, async (req, res) => {
  let options;
  try {
    options = normalizeProfileBgaDataOptions(req.body || {});
  } catch (error) {
    return res.status(400).json({ ok: false, message: error?.message || "Invalid BGA profile data settings" });
  }

  try {
    const candidateCount = await countEligibleProfileBgaDataProfiles(options);
    const latestJob = await loadLatestProfileBgaDataJobSnapshot();
    return res.json({
      ok: true,
      preview: {
        candidate_count: candidateCount,
        estimated_batches: candidateCount > 0 ? Math.ceil(candidateCount / options.batch_size) : 0,
        options,
      },
      job: latestJob,
    });
  } catch (error) {
    console.error("Failed to preview profile BGA data candidates", error);
    return res.status(500).json({ ok: false, message: "Failed to count eligible BGA profiles" });
  }
});

app.get("/admin-scripts/profile-bga-data/status", requireAdmin, async (_req, res) => {
  try {
    const job = await loadLatestProfileBgaDataJobSnapshot();
    return res.json({ ok: true, job });
  } catch (error) {
    console.error("Failed to load profile BGA data admin script status", error);
    return res.status(500).json({ ok: false, message: "Failed to load BGA profile data job status" });
  }
});

app.post("/admin-scripts/profile-bga-data/run", requireAdmin, async (req, res) => {
  let options;
  try {
    options = normalizeProfileBgaDataOptions(req.body || {});
  } catch (error) {
    return res.status(400).json({ ok: false, message: error?.message || "Invalid BGA profile data settings" });
  }

  let activeJob = null;
  try {
    activeJob = await loadLatestProfileBgaDataJobSnapshot();
  } catch (error) {
    console.error("Failed to check existing profile BGA data admin script", error);
    return res.status(500).json({ ok: false, message: "Failed to check the BGA profile data job status" });
  }

  if (profileBgaDataJobStarting || activeJob?.status === "running") {
    return res.status(409).json({
      ok: false,
      message: "The BGA profile data script is already running",
      job: activeJob,
    });
  }

  profileBgaDataJobStarting = true;
  try {
    const candidateCount = await countEligibleProfileBgaDataProfiles(options);
    await startProfileBgaDataJob(options, candidateCount, req.user?.id);
    return res.status(candidateCount > 0 ? 202 : 200).json({
      ok: true,
      message: candidateCount > 0
        ? `BGA profile data update started for ${candidateCount} player(s).`
        : "No eligible BGA profiles found.",
      job: getProfileBgaDataJobSnapshot(),
    });
  } catch (error) {
    console.error("Failed to start profile BGA data admin script", error);
    return res.status(500).json({
      ok: false,
      message: error?.message || "Failed to start the BGA profile data script",
    });
  } finally {
    profileBgaDataJobStarting = false;
  }
});

async function loadProfileBgaPeakEloCandidates(options) {
  const { sql, params } = buildProfileBgaPeakEloCandidatesQuery(options);
  const rows = await dbAllAsync(sql, params);
  return resolveProfileBgaPeakEloCandidates(options, rows);
}

app.post("/admin-scripts/profile-bga-peak-elo/preview", requireAdmin, async (req, res) => {
  let options;
  try {
    options = normalizeProfileBgaPeakEloOptions(req.body || {});
  } catch (error) {
    return res.status(400).json({ ok: false, message: error?.message || "Invalid peak BGA Elo settings" });
  }

  try {
    const { candidates, missing_ids: missingIds } = await loadProfileBgaPeakEloCandidates(options);
    const job = await profileBgaPeakEloJobs.loadLatest();
    return res.json({
      ok: true,
      preview: {
        candidate_count: candidates.length,
        estimated_batches: candidates.length ? Math.ceil(candidates.length / options.batch_size) : 0,
        max_players: PROFILE_BGA_PEAK_ELO_MAX_PLAYERS,
        candidates,
        missing_ids: missingIds,
        options,
      },
      job,
    });
  } catch (error) {
    console.error("Failed to preview peak BGA Elo candidates", error);
    return res.status(500).json({ ok: false, message: "Failed to load players for the peak BGA Elo update" });
  }
});

app.get("/admin-scripts/profile-bga-peak-elo/status", requireAdmin, async (_req, res) => {
  try {
    const job = await profileBgaPeakEloJobs.loadLatest();
    return res.json({ ok: true, job });
  } catch (error) {
    console.error("Failed to load peak BGA Elo admin script status", error);
    return res.status(500).json({ ok: false, message: "Failed to load peak BGA Elo job status" });
  }
});

app.post("/admin-scripts/profile-bga-peak-elo/run", requireAdmin, async (req, res) => {
  let options;
  try {
    options = normalizeProfileBgaPeakEloOptions(req.body || {});
  } catch (error) {
    return res.status(400).json({ ok: false, message: error?.message || "Invalid peak BGA Elo settings" });
  }

  try {
    const result = await profileBgaPeakEloJobs.start({
      options,
      resolveCandidates: () => loadProfileBgaPeakEloCandidates(options),
      requestedByUserId: req.user?.id,
    });
    if (result.conflict) {
      return res.status(409).json({
        ok: false,
        message: "The peak BGA Elo script is already running",
        job: result.job,
      });
    }
    const count = result.candidates.length;
    return res.status(count > 0 ? 202 : 200).json({
      ok: true,
      message: count > 0
        ? `Peak BGA Elo update started for ${count} player(s).`
        : "No matching players found.",
      missing_ids: result.missing_ids,
      job: result.job,
    });
  } catch (error) {
    console.error("Failed to start peak BGA Elo admin script", error);
    return res.status(500).json({
      ok: false,
      message: error?.message || "Failed to start the peak BGA Elo script",
    });
  }
});

app.post("/admin-scripts/profile-gg-elo/check", requireAdmin, async (req, res) => {
  const deltaStartDate = normalizeDateOnly(req.body?.gg_rating_delta_start_date);
  if (!deltaStartDate) {
    return res.status(400).json({
      ok: false,
      message: "gg_rating_delta_start_date must use YYYY-MM-DD format",
    });
  }
  if (profileGgEloScriptRunning) {
    return res.status(409).json({ ok: false, message: "The GG Elo script is already running" });
  }

  profileGgEloScriptRunning = true;
  try {
    const settingRows = await dbAllAsync(
      `
        SELECT *
        FROM system_settings
        WHERE setting_key IN ('gg_rating_base_date', 'gg_rating_delta_start_date')
      `
    );
    const settingsByKey = new Map(
      settingRows.map((row) => [String(row?.setting_key || "").trim(), row])
    );
    const baseSetting = settingsByKey.get("gg_rating_base_date");
    const deltaSetting = settingsByKey.get("gg_rating_delta_start_date");
    const baseDate = normalizeDateOnly(baseSetting?.setting_value);
    if (!baseDate) {
      return res.status(400).json({
        ok: false,
        message: "Set gg_rating_base_date in System Settings before checking duels",
      });
    }
    if (!deltaSetting) {
      return res.status(404).json({ ok: false, message: "GG rating delta start date setting not found" });
    }

    await dbRunAsync(
      `
        UPDATE system_settings
        SET
          setting_value = ?,
          updated_by = ?,
          updated_at = CURRENT_TIMESTAMP
        WHERE setting_key = 'gg_rating_delta_start_date'
      `,
      [deltaStartDate, normalizeNullableText(req.user?.player_id ?? req.user?.bga_id)]
    );

    const summary = await runProfileGgEloScript({ dryRun: true });
    return res.json({
      ok: true,
      settings: {
        gg_rating_base_date: baseDate,
        gg_rating_delta_start_date: deltaStartDate,
      },
      summary,
    });
  } catch (error) {
    console.error("Failed to check GG Elo duels", error);
    return res.status(500).json({ ok: false, message: error?.message || "Failed to check GG Elo duels" });
  } finally {
    profileGgEloScriptRunning = false;
    void drainProfileGgEloAutoRuns();
  }
});

app.post("/admin-scripts/profile-gg-elo/run", requireAdmin, async (req, res) => {
  const confirmedBaseDate = normalizeDateOnly(req.body?.gg_rating_base_date);
  const confirmedDeltaStartDate = normalizeDateOnly(req.body?.gg_rating_delta_start_date);
  if (!confirmedBaseDate || !confirmedDeltaStartDate) {
    return res.status(400).json({ ok: false, message: "Check duels before running the GG Elo recalculation" });
  }
  if (profileGgEloScriptRunning) {
    return res.status(409).json({ ok: false, message: "The GG Elo script is already running" });
  }

  profileGgEloScriptRunning = true;
  try {
    const rows = await dbAllAsync(
      `
        SELECT setting_key, setting_value
        FROM system_settings
        WHERE setting_key IN ('gg_rating_base_date', 'gg_rating_delta_start_date')
      `
    );
    const values = new Map(
      rows.map((row) => [String(row?.setting_key || "").trim(), normalizeDateOnly(row?.setting_value)])
    );
    if (
      values.get("gg_rating_base_date") !== confirmedBaseDate
      || values.get("gg_rating_delta_start_date") !== confirmedDeltaStartDate
    ) {
      return res.status(409).json({
        ok: false,
        message: "GG rating dates changed after the duel check. Check duels again before running.",
      });
    }

    const summary = await runProfileGgEloScript({ dryRun: false });
    return res.json({ ok: true, summary });
  } catch (error) {
    console.error("Failed to recalculate profile GG Elo", error);
    return res.status(500).json({
      ok: false,
      message: error?.message || "Failed to recalculate profile GG Elo",
    });
  } finally {
    profileGgEloScriptRunning = false;
    void drainProfileGgEloAutoRuns();
  }
});

app.get("/public/tournaments/:id", (req, res, next) => {
  const tournamentId = normalizeNullableText(req.params?.id);
  if (!tournamentId) {
    return res.status(400).json({ ok: false, message: "Invalid tournament id" });
  }
  const [rawTournamentId, normalizedTournamentId] = getTournamentLookupVariants(tournamentId);

  return db.get(
    `
      SELECT
        id,
        short_title,
        logo,
        COALESCE(ranking, 1) AS ranking,
        registration_ends_at,
        COALESCE(is_test, 0) AS is_test,
        about,
        rules,
        rank_colors
      FROM tournaments
      WHERE ${buildTournamentLookupWhereClause("id")}
      LIMIT 1
    `,
    [rawTournamentId, normalizedTournamentId || rawTournamentId],
    (error, tournament) => {
      if (error) return next(error);
      if (!tournament) {
        return res.status(404).json({ ok: false, message: "Tournament not found" });
      }
      return res.json({
        ok: true,
        tournament: {
          ...tournament,
          ranking: normalizeBooleanInt(tournament.ranking) === 1,
          is_test: normalizeBooleanInt(tournament.is_test) === 1,
        },
      });
    }
  );
});

app.get("/tournaments", (req, res, next) => {
  resolveCclCaptainAssociationId(req.user)
    .then((cclCaptainAssociationId) => listTournamentsForRequest(req, res, next, cclCaptainAssociationId))
    .catch(next);
});

function listTournamentsForRequest(req, res, next, cclCaptainAssociationId) {
  const includeAccessUsers = Number(req.user?.admin) === 1;
  const userId = getTournamentAccessUserId(req.user);
  const currentProfileId = getTournamentAccessProfileId(req.user);
  const requestedScope = String(req.query?.scope || "").trim().toLowerCase();
  const includeMyTournamentsScope = !includeAccessUsers && requestedScope === "my-tournaments";
  const includeNewsEditorScope = !includeAccessUsers
    && requestedScope === "news"
    && !!currentProfileId;
  const visibilitySql = includeAccessUsers
    ? ""
    : includeMyTournamentsScope
      ? `
        WHERE (
          ? > 0
          AND EXISTS (
            SELECT 1
            FROM tournament_access_users tau_filter
            WHERE tau_filter.tournament_entity_type = 'tournament'
              AND upper(trim(tau_filter.tournament_id)) = upper(trim(t.id))
              AND tau_filter.user_id = ?
              AND COALESCE(NULLIF(lower(trim(tau_filter.role)), ''), ?) = ?
          )
        )
        OR ${cclCaptainSlotSql("t")}
      `
    : `
      WHERE
        (
          COALESCE(NULLIF(trim(t.player_hub_visibility), ''), ?) = ?
          AND (
            (COALESCE(${tournamentAccessTypeSql("t")}, ?) = ? AND NOT ${cclTournamentSql("t")})
          OR (? > 0 AND EXISTS (
            SELECT 1
            FROM tournament_access_users tau_filter
            WHERE tau_filter.tournament_entity_type = 'tournament'
              AND upper(trim(tau_filter.tournament_id)) = upper(trim(t.id))
              AND tau_filter.user_id = ?
          ))
          OR (trim(?) <> '' AND EXISTS (
            SELECT 1
            FROM tournament_teams tt_filter
            WHERE upper(trim(tt_filter.tournament_id)) = upper(trim(t.id))
              AND trim(tt_filter.captain_id) = trim(?)
          ))
          OR ${cclParticipantSql("t")}
          )
        )
        ${includeNewsEditorScope ? `
          OR EXISTS (
            SELECT 1
            FROM news_editors ne_filter
            WHERE trim(COALESCE(ne_filter.profile_id, '')) = trim(?)
              AND (
                lower(trim(COALESCE(ne_filter.access_type, ''))) = ?
                OR (
                  lower(trim(COALESCE(ne_filter.access_type, ''))) = ?
                  AND upper(trim(COALESCE(ne_filter.tournament_id, ''))) = upper(trim(COALESCE(t.id, '')))
                )
              )
          )
        ` : ""}
    `;
  db.all(
    `
      SELECT
        t.id,
        t.name,
        t.short_title,
        t.logo,
        t.link,
        COALESCE(t.ranking, 1) AS ranking,
        t.registration_ends_at,
        COALESCE(t.is_test, 0) AS is_test,
        t.about,
        t.rules,
        t.rank_colors,
        COALESCE(${tournamentAccessTypeSql("t")}, ?) AS access_type,
        COALESCE(${tournamentAccessTypeSql("t")}, ?) AS subtype,
        COALESCE(${tournamentTypeSql("t")}, ?) AS tournament_type,
        ${tournamentTeamTypeSql("t")} AS team_type,
        ${tournamentCategorySql("t")} AS category,
        COALESCE(NULLIF(trim(t.player_hub_visibility), ''), ?) AS player_hub_visibility,
        t.lineup_type,
        COALESCE(t.lineup_size_type, ?) AS lineup_size_type,
        t.lineup_size,
        COALESCE(t.team_size, 10) AS team_size,
        t.tournament_format,
        COALESCE(t.stage1_groups, 0) AS stage1_groups,
        t.stage1_format,
        t.stage2_format,
        COALESCE(NULLIF(lower(trim(t.standings_scoring)), ''), 'standard') AS standings_scoring,
        COALESCE(t.tpr_target_games, 10) AS tpr_target_games,
        COALESCE(t.tpr_smoothing, 0.5) AS tpr_smoothing,
        COALESCE(t.tpr_benchmark_percentile, 0.75) AS tpr_benchmark_percentile,
        t.current_tpr_benchmark,
        t.tpr_calculated_at,
        t.priority,
        t.ccl_main_registration_ends_at,
        t.ccl_q12_registration_ends_at,
        t.ccl_q3_registration_ends_at,
        t.format_key,
        CASE
          WHEN ? = 1 THEN ?
          WHEN ? > 0 AND EXISTS (
            SELECT 1
            FROM tournament_access_users tau_access
            WHERE tau_access.tournament_entity_type = 'tournament'
              AND upper(trim(tau_access.tournament_id)) = upper(trim(t.id))
              AND tau_access.user_id = ?
          ) THEN (
            SELECT COALESCE(NULLIF(lower(trim(tau_role.role)), ''), ?)
            FROM tournament_access_users tau_role
            WHERE tau_role.tournament_entity_type = 'tournament'
              AND upper(trim(tau_role.tournament_id)) = upper(trim(t.id))
              AND tau_role.user_id = ?
            LIMIT 1
          )
          WHEN trim(?) <> '' AND EXISTS (
            SELECT 1
            FROM tournament_teams tt_role
            WHERE upper(trim(tt_role.tournament_id)) = upper(trim(t.id))
              AND trim(tt_role.captain_id) = trim(?)
          ) THEN ?
          WHEN ${cclCaptainSlotSql("t")} THEN ?
          ELSE NULL
        END AS access_role,
        (
          SELECT GROUP_CONCAT(tau.user_id)
          FROM tournament_access_users tau
          WHERE tau.tournament_entity_type = 'tournament'
            AND upper(trim(tau.tournament_id)) = upper(trim(t.id))
        ) AS access_user_ids_csv,
        (
          SELECT GROUP_CONCAT(
            CAST(tau.user_id AS TEXT) || ':' || COALESCE(NULLIF(lower(trim(tau.role)), ''), 'captain'),
            '|'
          )
          FROM tournament_access_users tau
          WHERE tau.tournament_entity_type = 'tournament'
            AND upper(trim(tau.tournament_id)) = upper(trim(t.id))
        ) AS access_users_csv,
        CASE
          WHEN ? > 0 AND EXISTS (
            SELECT 1
            FROM tournament_access_users tau_current
            WHERE tau_current.tournament_entity_type = 'tournament'
              AND upper(trim(tau_current.tournament_id)) = upper(trim(t.id))
              AND tau_current.user_id = ?
          ) THEN 1
          ELSE 0
        END AS access_via_access_users,
        (
          SELECT GROUP_CONCAT(tt_current.team_id, '|')
          FROM tournament_teams tt_current
          WHERE upper(trim(tt_current.tournament_id)) = upper(trim(t.id))
            AND trim(tt_current.captain_id) = trim(?)
        ) AS captain_team_ids_csv,
        CASE WHEN ${cclCaptainSlotSql("t")} THEN upper(trim(?)) END AS ccl_captain_association_id,
        CASE WHEN ${cclParticipantSql("t")} THEN 1 ELSE 0 END AS ccl_participant
      FROM tournaments t
      ${visibilitySql}
      ORDER BY t.id COLLATE NOCASE ASC
    `,
    includeAccessUsers
      ? [
          TOURNAMENT_ACCESS_TYPES.FRIENDLY,
          TOURNAMENT_ACCESS_TYPES.FRIENDLY,
          TOURNAMENT_TYPES.TEAMS,
          TOURNAMENT_PLAYER_HUB_VISIBILITY.VISIBLE,
          TOURNAMENT_LINEUP_SIZE_TYPES.FLEXIBLE,
          1,
          TOURNAMENT_ACCESS_ROLES.ADMIN,
          userId,
          userId,
          TOURNAMENT_ACCESS_ROLES.CAPTAIN,
          userId,
          currentProfileId,
          currentProfileId,
          TOURNAMENT_ACCESS_ROLES.CAPTAIN,
          cclCaptainAssociationId,
          cclCaptainAssociationId,
          TOURNAMENT_ACCESS_ROLES.CAPTAIN,
          userId,
          userId,
          currentProfileId,
          cclCaptainAssociationId,
          cclCaptainAssociationId,
          cclCaptainAssociationId,
          currentProfileId,
          currentProfileId,
        ]
      : [
          TOURNAMENT_ACCESS_TYPES.FRIENDLY,
          TOURNAMENT_ACCESS_TYPES.FRIENDLY,
          TOURNAMENT_TYPES.TEAMS,
          TOURNAMENT_PLAYER_HUB_VISIBILITY.VISIBLE,
          TOURNAMENT_LINEUP_SIZE_TYPES.FLEXIBLE,
          0,
          TOURNAMENT_ACCESS_ROLES.ADMIN,
          userId,
          userId,
          TOURNAMENT_ACCESS_ROLES.CAPTAIN,
          userId,
          currentProfileId,
          currentProfileId,
          TOURNAMENT_ACCESS_ROLES.CAPTAIN,
          cclCaptainAssociationId,
          cclCaptainAssociationId,
          TOURNAMENT_ACCESS_ROLES.CAPTAIN,
          userId,
          userId,
          currentProfileId,
          cclCaptainAssociationId,
          cclCaptainAssociationId,
          cclCaptainAssociationId,
          currentProfileId,
          currentProfileId,
        ].concat(
          includeMyTournamentsScope
            ? [
                userId,
                userId,
                TOURNAMENT_ACCESS_ROLES.CAPTAIN,
                TOURNAMENT_ACCESS_ROLES.ADMIN,
                cclCaptainAssociationId,
                cclCaptainAssociationId,
              ]
            : [
                TOURNAMENT_PLAYER_HUB_VISIBILITY.VISIBLE,
                TOURNAMENT_PLAYER_HUB_VISIBILITY.VISIBLE,
                TOURNAMENT_ACCESS_TYPES.FRIENDLY,
                TOURNAMENT_ACCESS_TYPES.FRIENDLY,
                userId,
                userId,
                currentProfileId,
                currentProfileId,
                currentProfileId,
                currentProfileId,
              ].concat(includeNewsEditorScope
                ? [currentProfileId, NEWS_EDITOR_ACCESS_TYPES.GLOBAL, NEWS_EDITOR_ACCESS_TYPES.TOURNAMENT]
                : [])
        ),
    (err, rows) => {
      if (err) return next(err);
      return db.all(
        `
          SELECT
            id,
            name,
            logo,
            status,
            play_starts_at,
            play_ends_at,
            rivals_tournament_id
          FROM challenge_periods
          WHERE trim(COALESCE(rivals_tournament_id, '')) <> ''
          ORDER BY datetime(play_starts_at) DESC, id COLLATE NOCASE ASC
        `,
        (periodErr, periodRows) => {
          if (periodErr) return next(periodErr);

          const challengePeriodsByTournamentId = new Map();
          (periodRows || []).forEach((period) => {
            const tournamentKey = String(period?.rivals_tournament_id || "").trim().toUpperCase();
            if (!tournamentKey) return;
            if (!challengePeriodsByTournamentId.has(tournamentKey)) {
              challengePeriodsByTournamentId.set(tournamentKey, []);
            }
            challengePeriodsByTournamentId.get(tournamentKey).push({
              id: period.id,
              name: period.name,
              logo: period.logo,
              status: period.status,
              play_starts_at: period.play_starts_at,
              play_ends_at: period.play_ends_at,
            });
          });

          return res.json({
            ok: true,
            tournaments: (rows || []).map((row) => {
              const tournament = {
                id: row.id,
                name: row.name,
                short_title: row.short_title,
                logo: row.logo,
                link: row.link,
                ranking: normalizeBooleanInt(row.ranking) === 1,
                registration_ends_at: row.registration_ends_at || null,
                is_test: normalizeBooleanInt(row.is_test) === 1,
                about: row.about,
                rules: row.rules,
                rank_colors: row.rank_colors,
                access_type: normalizeTournamentAccessType(row.access_type),
                subtype: row.subtype ? normalizeTournamentAccessType(row.subtype) : null,
                type: normalizeTournamentType(row.tournament_type),
                tournament_type: normalizeTournamentType(row.tournament_type),
                team_type: normalizeTeamType(row.team_type),
                category: normalizeTournamentCategory(row.tournament_type, row.category),
                player_hub_visibility: normalizeTournamentPlayerHubVisibility(row.player_hub_visibility),
                lineup_type: normalizeTournamentLineupType(row.tournament_type, row.lineup_type),
                lineup_size_type: normalizeTournamentLineupSizeType(row.lineup_size_type),
                lineup_size: normalizeTournamentLineupSize(row.lineup_size),
                team_size: normalizeTournamentTeamSize(row.team_size),
                tournament_format: normalizeTournamentFormat(row.tournament_format),
                stage1_groups: normalizeBooleanInt(row.stage1_groups) === 1,
                stage1_format: normalizeTournamentStageFormat(row.stage1_format),
                stage2_format: normalizeTournamentStageFormat(row.stage2_format),
                standings_scoring: normalizeStandingsScoring(row.standings_scoring),
                tpr_target_games: Math.max(1, Number.parseInt(row.tpr_target_games, 10) || 10),
                tpr_smoothing: Math.max(0, bountyTprNumber(row.tpr_smoothing, 0.5)),
                tpr_benchmark_percentile: Math.min(1, Math.max(0, bountyTprNumber(row.tpr_benchmark_percentile, 0.75))),
                current_tpr_benchmark: bountyTprNumber(row.current_tpr_benchmark),
                priority: normalizeDisplayPriority(row.priority),
                tpr_calculated_at: row.tpr_calculated_at || null,
                ...pickCclDeadlines(row),
                format_key: row.format_key || null,
                access_role: row.access_role ? normalizeTournamentAccessRole(row.access_role) : null,
                access_via_access_users: Number(row.access_via_access_users) === 1,
                ccl_participant: Number(row.ccl_participant) === 1,
                captain_team_ids: normalizeTournamentCaptainTeamIds(
                  `${row.captain_team_ids_csv || ""}|${row.ccl_captain_association_id || ""}`
                ),
                challenge_periods: challengePeriodsByTournamentId.get(String(row.id || "").trim().toUpperCase()) || [],
              };
              if (includeAccessUsers) {
                tournament.access_user_ids = String(row.access_user_ids_csv || "")
                  .split(",")
                  .map((value) => Number.parseInt(value, 10))
                  .filter((value) => Number.isInteger(value) && value > 0);
                tournament.access_users = String(row.access_users_csv || "")
                  .split("|")
                  .map((entry) => {
                    const [userIdRaw, roleRaw] = String(entry || "").split(":");
                    const userId = Number.parseInt(String(userIdRaw || "").trim(), 10);
                    if (!Number.isInteger(userId) || userId <= 0) return null;
                    return {
                      user_id: userId,
                      role: normalizeTournamentAccessRole(roleRaw),
                    };
                  })
                  .filter(Boolean);
              }
              return tournament;
            }),
          });
        }
      );
    }
  );
}

app.post("/tournaments", requireAdmin, async (req, res) => {
  const id = normalizeNullableText(req.body?.id);
  const name = String(req.body?.name || "").trim();
  const shortTitle = String(req.body?.short_title || "").trim() || null;
  const logo = String(req.body?.logo || "").trim() || null;
  const link = String(req.body?.link || "").trim() || null;
  const ranking = req.body?.ranking === undefined ? 1 : normalizeBooleanInt(req.body.ranking);
  const registrationEndsAt = normalizeUtcTimestamp(req.body?.registration_ends_at);
  if (normalizeNullableText(req.body?.registration_ends_at) && !registrationEndsAt) {
    return res.status(400).json({ ok: false, message: "registration_ends_at must be a valid date and time" });
  }
  const cclDeadlines = resolveCclDeadlinesInput(req.body);
  if (cclDeadlines.error) {
    return res.status(400).json({ ok: false, message: cclDeadlines.error });
  }
  const isTest = normalizeBooleanInt(req.body?.is_test);
  const about = String(req.body?.about || "").trim() || null;
  const rules = String(req.body?.rules || "").trim() || null;
  let rankColors;
  try {
    rankColors = normalizeTournamentRankColors(req.body?.rank_colors);
  } catch (error) {
    return res.status(400).json({ ok: false, message: error.message });
  }
  const standingsScoring = normalizeStandingsScoring(req.body?.standings_scoring);
  const tprTargetGames = Math.max(1, Number.parseInt(req.body?.tpr_target_games, 10) || 10);
  const tprSmoothing = Math.max(0, bountyTprNumber(req.body?.tpr_smoothing, 0.5));
  const tprBenchmarkPercentile = Math.min(
    1,
    Math.max(0, bountyTprNumber(req.body?.tpr_benchmark_percentile, 0.75))
  );
  const priority = normalizeDisplayPriority(req.body?.priority);
  let classification;
  try {
    classification = resolveTournamentClassificationInput(req.body);
  } catch (error) {
    return res.status(error.httpStatus || 400).json({ ok: false, code: error.code, message: error.message });
  }
  const { type: tournamentType, subtype } = classification;
  const lineupType = normalizeTournamentLineupType(tournamentType, req.body?.lineup_type);
  const requestedCategory = classification.category;
  const playerHubVisibility = normalizeTournamentPlayerHubVisibility(req.body?.player_hub_visibility);
  const lineupSizeType = normalizeTournamentLineupSizeType(req.body?.lineup_size_type);
  const lineupSize = lineupSizeType === TOURNAMENT_LINEUP_SIZE_TYPES.FIXED
    ? normalizeTournamentLineupSize(req.body?.lineup_size)
    : null;
  const hasTeamSize = Object.prototype.hasOwnProperty.call(req.body || {}, "team_size");
  const teamSize = normalizeTournamentTeamSize(req.body?.team_size);
  const {
    tournamentFormat,
    stage1Groups,
    stage1Format,
    stage2Format,
  } = normalizeTournamentStageSettings(req.body);
  const requestedAccessUsers = normalizeTournamentAccessUsers(req.body?.access_users, req.body?.access_user_ids);
  let category = null;

  try {
    category = await resolveTournamentCategory(tournamentType, requestedCategory);
  } catch (error) {
    console.error("Failed to resolve tournament category", error);
    return res.status(500).json({ ok: false, message: "Failed to validate category" });
  }

  if (!id) {
    return res.status(400).json({ ok: false, message: "id is required" });
  }
  if (!name) {
    return res.status(400).json({ ok: false, message: "name is required" });
  }
  if (lineupSizeType === TOURNAMENT_LINEUP_SIZE_TYPES.FIXED && !lineupSize) {
    return res.status(400).json({ ok: false, message: "lineup_size is required for fixed lineup size" });
  }
  if (hasTeamSize && !isValidTournamentTeamSize(req.body?.team_size)) {
    return res.status(400).json({ ok: false, message: "team_size must be a positive integer" });
  }
  if (
    requestedCategory
    && (tournamentType === TOURNAMENT_TYPES.INDIVIDUALS || tournamentType === TOURNAMENT_TYPES.TEAMS)
    && !category
  ) {
    return res.status(400).json({ ok: false, message: "category must reference a tournament category" });
  }
  const formatKey = resolveTournamentFormatKeyInput(req.body, null, {
    isCcl: isCclTournament({ type: tournamentType, category }),
  });
  if (formatKey.error) {
    return res.status(400).json({ ok: false, message: formatKey.error });
  }

  return db.get(
    `
      SELECT id
      FROM tournaments
      WHERE upper(trim(COALESCE(id, ''))) = upper(?)
      LIMIT 1
    `,
    [id],
    (dupErr, dupRow) => {
      if (dupErr) {
        return res.status(500).json({ ok: false, message: "Failed to validate tournament uniqueness" });
      }
      if (dupRow) {
        return res.status(409).json({ ok: false, message: "Tournament with this id already exists" });
      }

      return validateTournamentAccessUserIds(
        supportsTournamentAccessUsers(subtype, tournamentType, category) ? requestedAccessUsers : [],
        (validateErr, accessUsers) => {
          if (validateErr) {
            return res.status(400).json({ ok: false, message: validateErr.message || "Invalid tournament access users" });
          }

          return db.serialize(() => {
            db.run("BEGIN IMMEDIATE TRANSACTION");
            db.run(
              `
                INSERT INTO tournaments (
                  id,
                  name,
                  short_title,
                  logo,
                  link,
                  ranking,
                  registration_ends_at,
                  is_test,
                  about,
                  rules,
                  rank_colors,
                  type,
                  category,
                  player_hub_visibility,
                  lineup_type,
                  lineup_size_type,
                  lineup_size,
                  team_size,
                  tournament_format,
                  stage1_groups,
                  stage1_format,
                  stage2_format,
                  standings_scoring,
                  tpr_target_games,
                  tpr_smoothing,
                  tpr_benchmark_percentile,
                  ccl_main_registration_ends_at,
                  ccl_q12_registration_ends_at,
                  ccl_q3_registration_ends_at,
                  format_key,
                  priority,
                  created_at,
                  updated_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
              `,
              [
                id,
                name,
                shortTitle,
                logo,
                link,
                ranking,
                registrationEndsAt,
                isTest,
                about,
                rules,
                rankColors,
                tournamentType,
                category,
                playerHubVisibility,
                lineupType,
                lineupSizeType,
                lineupSize,
                teamSize,
                tournamentFormat,
                stage1Groups,
                stage1Format,
                stage2Format,
                standingsScoring,
                tprTargetGames,
                tprSmoothing,
                tprBenchmarkPercentile,
                ...CCL_DEADLINE_FIELDS.map((field) => cclDeadlines.values[field]),
                formatKey.value,
                priority,
              ],
              (insertErr) => {
                if (insertErr) {
                  db.run("ROLLBACK");
                  if (String(insertErr.message || "").includes("UNIQUE")) {
                    return res.status(409).json({ ok: false, message: "Tournament with this id already exists" });
                  }
                  return res.status(500).json({ ok: false, message: "Failed to create tournament" });
                }

                return replaceTournamentAccessUsers(id, accessUsers, (accessErr) => {
                  if (accessErr) {
                    db.run("ROLLBACK");
                    return res.status(500).json({ ok: false, message: "Failed to save tournament access users" });
                  }

                  return db.run("COMMIT", (commitErr) => {
                    if (commitErr) {
                      db.run("ROLLBACK");
                      return res.status(500).json({ ok: false, message: "Failed to create tournament" });
                    }

                    return loadTournamentRowById(id, true, (selectErr, row) => {
                      if (selectErr) {
                        return res.status(500).json({ ok: false, message: "Failed to load tournament" });
                      }
                      return res.json({ ok: true, tournament: row || null });
                    });
                  });
                });
              }
            );
          });
        }
      );
    }
  );
});

app.patch("/tournaments/:id", requireTournamentAdmin, async (req, res) => {
  const tournamentId = normalizeNullableText(req.params.id);
  const payloadId = normalizeNullableText(req.body?.id);
  const requestedRanking = req.body?.ranking;
  const hasRegistrationEndsAtUpdate = Object.prototype.hasOwnProperty.call(req.body || {}, "registration_ends_at");
  const requestedRegistrationEndsAt = normalizeUtcTimestamp(req.body?.registration_ends_at);
  if (normalizeNullableText(req.body?.registration_ends_at) && !requestedRegistrationEndsAt) {
    return res.status(400).json({ ok: false, message: "registration_ends_at must be a valid date and time" });
  }
  const hasTeamSizeUpdate = Object.prototype.hasOwnProperty.call(req.body || {}, "team_size");
  const canManageAccessUsers = canManageTournamentAccessUsers(req.user);
  const includesAccessUsersUpdate = Object.prototype.hasOwnProperty.call(req.body || {}, "access_users")
    || Object.prototype.hasOwnProperty.call(req.body || {}, "access_user_ids");
  const requestedAccessUsers = canManageAccessUsers
    ? normalizeTournamentAccessUsers(req.body?.access_users, req.body?.access_user_ids)
    : [];

  if (!canManageAccessUsers && includesAccessUsersUpdate) {
    return res.status(403).json({
      ok: false,
      message: "Only global admins can edit tournament access users",
    });
  }

  if (!tournamentId) {
    return res.status(400).json({ ok: false, message: "Invalid tournament id" });
  }
  if (payloadId && payloadId !== tournamentId) {
    return res.status(400).json({ ok: false, message: "Tournament id cannot be changed" });
  }
  if (hasTeamSizeUpdate && !isValidTournamentTeamSize(req.body?.team_size)) {
    return res.status(400).json({ ok: false, message: "team_size must be a positive integer" });
  }
  // The CCL format is fixed once its stages, groups and matches have been generated.
  let hasGeneratedStructure = false;
  try {
    hasGeneratedStructure = await hasCclStructure(db, tournamentId);
  } catch (error) {
    console.error("Failed to check tournament structure", error);
    return res.status(500).json({ ok: false, message: "Failed to load tournament" });
  }
  const [rawTournamentId, normalizedTournamentId] = getTournamentLookupVariants(tournamentId);

  return db.get(
    `
      SELECT *
      FROM tournaments
      WHERE ${buildTournamentLookupWhereClause("id")}
      LIMIT 1
    `,
    [rawTournamentId, normalizedTournamentId || rawTournamentId],
    (rowErr, currentRow) => {
      if (rowErr) {
        return res.status(500).json({ ok: false, message: "Failed to load tournament" });
      }
      if (!currentRow) {
        return res.status(404).json({ ok: false, message: "Tournament not found" });
      }
      let classification;
      try {
        classification = resolveTournamentClassificationInput(req.body, currentRow);
      } catch (error) {
        return res.status(error.httpStatus || 400).json({ ok: false, code: error.code, message: error.message });
      }
      const { type: tournamentType, category, subtype } = classification;
      const name = resolveTournamentTextPatch(req.body, currentRow, "name");
      if (!name) return res.status(400).json({ ok: false, message: "name is required" });
      const shortTitle = resolveTournamentTextPatch(req.body, currentRow, "short_title");
      const logo = resolveTournamentTextPatch(req.body, currentRow, "logo");
      const link = resolveTournamentTextPatch(req.body, currentRow, "link");
      const isTest = normalizeBooleanInt(req.body?.is_test ?? currentRow.is_test);
      const playerHubVisibility = normalizeTournamentPlayerHubVisibility(req.body?.player_hub_visibility ?? currentRow.player_hub_visibility);
      const lineupSizeType = normalizeTournamentLineupSizeType(req.body?.lineup_size_type ?? currentRow.lineup_size_type);
      const lineupSize = lineupSizeType === TOURNAMENT_LINEUP_SIZE_TYPES.FIXED
        ? normalizeTournamentLineupSize(req.body?.lineup_size ?? currentRow.lineup_size) : null;
      if (lineupSizeType === TOURNAMENT_LINEUP_SIZE_TYPES.FIXED && !lineupSize) {
        return res.status(400).json({ ok: false, message: "lineup_size is required for fixed lineup size" });
      }
      const lineupType = normalizeTournamentLineupType(
        tournamentType,
        req.body?.lineup_type ?? currentRow.lineup_type
      );
      const cclDeadlines = resolveCclDeadlinesInput(req.body, currentRow);
      if (cclDeadlines.error) {
        return res.status(400).json({ ok: false, message: cclDeadlines.error });
      }
      const formatKey = resolveTournamentFormatKeyInput(req.body, currentRow, {
        isCcl: isCclTournament({ type: tournamentType, category }),
      });
      if (formatKey.error) {
        return res.status(400).json({ ok: false, message: formatKey.error });
      }
      if (hasGeneratedStructure && formatKey.value !== (normalizeNullableText(currentRow.format_key) || null)) {
        return res.status(409).json({
          ok: false,
          message: "The tournament structure is already generated; its format and category can no longer change",
        });
      }
      const registrationEndsAt = hasRegistrationEndsAtUpdate
        ? requestedRegistrationEndsAt
        : currentRow.registration_ends_at;
      const ranking = requestedRanking === undefined
        ? normalizeBooleanInt(currentRow.ranking)
        : normalizeBooleanInt(requestedRanking);
      // The compact admin editor does not send the rich-text fields managed in My Tournaments.
      const about = resolveTournamentTextPatch(req.body, currentRow, "about");
      const rules = resolveTournamentTextPatch(req.body, currentRow, "rules");
      let rankColors;
      try {
        rankColors = resolveTournamentRankColorsPatch(req.body, currentRow);
      } catch (error) {
        return res.status(400).json({ ok: false, message: error.message });
      }
      const teamSize = normalizeTournamentTeamSize(
        hasTeamSizeUpdate ? req.body.team_size : currentRow.team_size
      );
      const standingsScoring = normalizeStandingsScoring(
        req.body?.standings_scoring ?? currentRow.standings_scoring
      );
      const tprTargetGames = Math.max(
        1,
        Number.parseInt(req.body?.tpr_target_games ?? currentRow.tpr_target_games, 10) || 10
      );
      const tprSmoothing = Math.max(
        0,
        bountyTprNumber(req.body?.tpr_smoothing ?? currentRow.tpr_smoothing, 0.5)
      );
      const tprBenchmarkPercentile = Math.min(
        1,
        Math.max(
          0,
          bountyTprNumber(
            req.body?.tpr_benchmark_percentile ?? currentRow.tpr_benchmark_percentile,
            0.75
          )
        )
      );
      const priority = normalizeDisplayPriority(
        Object.prototype.hasOwnProperty.call(req.body || {}, "priority") ? req.body.priority : currentRow.priority
      );
      const {
        tournamentFormat,
        stage1Groups,
        stage1Format,
        stage2Format,
      } = normalizeTournamentStageSettings(req.body, currentRow);

      return validateTournamentAccessUserIds(
        supportsTournamentAccessUsers(subtype, tournamentType, category) ? requestedAccessUsers : [],
        (validateErr, accessUsers) => {
          if (validateErr) {
            return res.status(400).json({ ok: false, message: validateErr.message || "Invalid tournament access users" });
          }

          return db.serialize(() => {
            db.run("BEGIN IMMEDIATE TRANSACTION");
            db.run(
              `
                UPDATE tournaments
                SET
                  id = ?,
                  name = ?,
                  short_title = ?,
                  logo = ?,
                  link = ?,
                  ranking = ?,
                  registration_ends_at = ?,
                  is_test = ?,
                  about = ?,
                  rules = ?,
                  rank_colors = ?,
                  type = ?,
                  category = ?,
                  player_hub_visibility = ?,
                  lineup_type = ?,
                  lineup_size_type = ?,
                  lineup_size = ?,
                  team_size = ?,
                  tournament_format = ?,
                  stage1_groups = ?,
                  stage1_format = ?,
                  stage2_format = ?,
                  standings_scoring = ?,
                  tpr_target_games = ?,
                  tpr_smoothing = ?,
                  tpr_benchmark_percentile = ?,
                  ccl_main_registration_ends_at = ?,
                  ccl_q12_registration_ends_at = ?,
                  ccl_q3_registration_ends_at = ?,
                  format_key = ?,
                  priority = ?,
                  updated_at = CURRENT_TIMESTAMP
                WHERE ${buildTournamentLookupWhereClause("id")}
              `,
              [
                currentRow.id,
                name,
                shortTitle,
                logo,
                link,
                ranking,
                registrationEndsAt,
                isTest,
                about,
                rules,
                rankColors,
                tournamentType,
                category,
                playerHubVisibility,
                lineupType,
                lineupSizeType,
                lineupSize,
                teamSize,
                tournamentFormat,
                stage1Groups,
                stage1Format,
                stage2Format,
                standingsScoring,
                tprTargetGames,
                tprSmoothing,
                tprBenchmarkPercentile,
                ...CCL_DEADLINE_FIELDS.map((field) => cclDeadlines.values[field]),
                formatKey.value,
                priority,
                rawTournamentId,
                normalizedTournamentId || rawTournamentId,
              ],
              function onUpdate(err) {
                if (err) {
                  db.run("ROLLBACK");
                  if (String(err.message || "").includes("UNIQUE")) {
                    return res.status(409).json({ ok: false, message: "Tournament with this id already exists" });
                  }
                  return res.status(500).json({ ok: false, message: "Failed to update tournament" });
                }
                if (!this || this.changes === 0) {
                  db.run("ROLLBACK");
                  return res.status(404).json({ ok: false, message: "Tournament not found" });
                }

                const commitTournamentUpdate = () => db.run("COMMIT", (commitErr) => {
                  if (commitErr) {
                    db.run("ROLLBACK");
                    return res.status(500).json({ ok: false, message: "Failed to update tournament" });
                  }

                  return loadTournamentRowById(currentRow.id, canManageAccessUsers, (selectErr, row) => {
                    if (selectErr) {
                      return res.status(500).json({ ok: false, message: "Failed to load tournament" });
                    }
                    return res.json({ ok: true, tournament: row || null });
                  });
                });

                if (!canManageAccessUsers || !includesAccessUsersUpdate) {
                  return commitTournamentUpdate();
                }

                return replaceTournamentAccessUsers(currentRow.id, accessUsers, (accessErr) => {
                  if (accessErr) {
                    db.run("ROLLBACK");
                    return res.status(500).json({ ok: false, message: "Failed to save tournament access users" });
                  }
                  return commitTournamentUpdate();
                });
              }
            );
          });
        }
      );
    }
  );
});

app.get("/tournament-teams", requireTournamentAdmin, async (req, res) => {
  try {
    const tournamentId = normalizeNullableText(req.query?.tournament_id);
    const tournamentTeams = await loadTournamentTeams(tournamentId);
    return res.json({ ok: true, tournament_teams: tournamentTeams });
  } catch (error) {
    console.error("Failed to load tournament teams", error);
    return res.status(500).json({ ok: false, message: "Failed to load tournament teams" });
  }
});

app.get("/standings", async (req, res) => {
  res.set("Cache-Control", "no-store");
  const tournamentId = normalizeNullableText(req.query?.tournament_id);
  const requestedStage = normalizeNullableText(req.query?.stage);
  if (!tournamentId) {
    return res.status(400).json({ ok: false, message: "tournament_id is required" });
  }
  if (requestedStage && !isValidStandingsStage(requestedStage)) {
    return res.status(400).json({ ok: false, message: "stage must be Stage 1 or Stage 2" });
  }

  try {
    const tournament = await dbGetAsync(
      `
        SELECT
          id,
          COALESCE(NULLIF(lower(trim(standings_scoring)), ''), 'standard') AS standings_scoring,
          COALESCE(tpr_target_games, 10) AS tpr_target_games,
          COALESCE(tpr_smoothing, 0.5) AS tpr_smoothing,
          COALESCE(tpr_benchmark_percentile, 0.75) AS tpr_benchmark_percentile,
          current_tpr_benchmark,
          tpr_calculated_at
        FROM tournaments
        WHERE upper(trim(id)) = upper(trim(?))
        LIMIT 1
      `,
      [tournamentId]
    );
    if (!tournament) {
      return res.status(404).json({ ok: false, message: "Tournament not found" });
    }
    const standings = await loadStandings(tournament.id, requestedStage || null);
    return res.json({
      ok: true,
      standings,
      standings_scoring: normalizeStandingsScoring(tournament.standings_scoring),
      tpr_target_games: Math.max(1, Math.trunc(bountyTprNumber(tournament.tpr_target_games, 10))),
      tpr_smoothing: Math.max(0, bountyTprNumber(tournament.tpr_smoothing, 0.5)),
      tpr_benchmark_percentile: Math.min(
        1,
        Math.max(0, bountyTprNumber(tournament.tpr_benchmark_percentile, 0.75))
      ),
      current_tpr_benchmark: bountyTprNumber(tournament.current_tpr_benchmark),
      tpr_calculated_at: tournament.tpr_calculated_at || null,
    });
  } catch (error) {
    console.error("Failed to load standings", error);
    return res.status(500).json({ ok: false, message: "Failed to load standings" });
  }
});

app.post("/standings/recalculate", requireTournamentAdmin, async (req, res) => {
  const tournamentId = normalizeNullableText(req.body?.tournament_id);
  if (!tournamentId) {
    return res.status(400).json({ ok: false, message: "tournament_id is required" });
  }

  let transactionOpen = false;
  try {
    const tournament = await dbGetAsync(
      "SELECT id FROM tournaments WHERE upper(trim(id)) = upper(trim(?)) LIMIT 1",
      [tournamentId]
    );
    if (!tournament) {
      return res.status(404).json({ ok: false, message: "Tournament not found" });
    }

    await dbRunAsync("BEGIN IMMEDIATE TRANSACTION");
    transactionOpen = true;
    const summary = await recalculateTournamentStandings(tournament.id);
    await dbRunAsync("COMMIT");
    transactionOpen = false;

    logAuditEvent({
      ...getAuditActor(req.user),
      event_type: "standings.recalculated",
      entity_type: "standings",
      action: "update",
      record_id: tournament.id,
      metadata: summary,
    });
    return res.json({ ok: true, summary });
  } catch (error) {
    if (transactionOpen) await dbRunAsync("ROLLBACK").catch(() => {});
    const status = Number(error?.status) || 500;
    if (status >= 500) console.error("Failed to recalculate standings", error);
    return res.status(status).json({
      ok: false,
      message: status >= 500 ? "Failed to recalculate standings" : error.message,
    });
  }
});

app.put("/standings", requireTournamentAdmin, async (req, res) => {
  const tournamentId = normalizeNullableText(req.body?.tournament_id);
  const requestedStage = normalizeNullableText(req.body?.stage) || STANDINGS_STAGES[0];
  const requestedStandings = Array.isArray(req.body?.standings) ? req.body.standings : null;

  if (!tournamentId) {
    return res.status(400).json({ ok: false, message: "tournament_id is required" });
  }
  if (!isValidStandingsStage(requestedStage)) {
    return res.status(400).json({ ok: false, message: "stage must be Stage 1 or Stage 2" });
  }
  if (!requestedStandings) {
    return res.status(400).json({ ok: false, message: "standings must be an array" });
  }

  const stage = normalizeStandingsStage(requestedStage);
  try {
    const tournament = await dbGetAsync(
      "SELECT id FROM tournaments WHERE upper(trim(id)) = upper(trim(?)) LIMIT 1",
      [tournamentId]
    );
    if (!tournament) {
      return res.status(404).json({ ok: false, message: "Tournament not found" });
    }

    const tournamentTeams = await dbAllAsync(
      `
        SELECT team_id
        FROM tournament_teams
        WHERE upper(trim(tournament_id)) = upper(trim(?))
      `,
      [tournament.id]
    );
    const canonicalTeamIds = new Map(
      tournamentTeams.map((entry) => [
        String(entry.team_id || "").trim().toUpperCase(),
        String(entry.team_id || "").trim(),
      ])
    );
    const entries = [];
    const seenTeamIds = new Set();
    const seenIds = new Set();
    for (const requestedEntry of requestedStandings) {
      const teamIdKey = normalizeNullableText(requestedEntry?.team_id ?? requestedEntry?.teamId)?.toUpperCase();
      if (teamIdKey && !canonicalTeamIds.has(teamIdKey)) {
        return res.status(400).json({
          ok: false,
          message: `team_id must reference a tournament team: ${teamIdKey}`,
        });
      }
      if (teamIdKey && seenTeamIds.has(teamIdKey)) {
        return res.status(400).json({ ok: false, message: `Duplicate team_id: ${canonicalTeamIds.get(teamIdKey)}` });
      }
      if (teamIdKey) seenTeamIds.add(teamIdKey);
      const parsedId = Number.parseInt(String(requestedEntry?.id ?? "").trim(), 10);
      const id = Number.isInteger(parsedId) && parsedId > 0 ? parsedId : null;
      if (id && seenIds.has(id)) {
        return res.status(400).json({ ok: false, message: `Duplicate standings id: ${id}` });
      }
      if (id) seenIds.add(id);
      entries.push({
        id,
        team_id: teamIdKey ? canonicalTeamIds.get(teamIdKey) : null,
        group: normalizeNullableText(requestedEntry?.group),
      });
    }

    const existingRows = await dbAllAsync(
      `
        SELECT id, team_id
        FROM standings
        WHERE upper(trim(tournament_id)) = upper(trim(?))
          AND lower(trim(stage)) = lower(trim(?))
          AND player_id IS NULL
      `,
      [tournament.id, stage]
    );
    const existingById = new Map(existingRows.map((row) => [Number(row.id), row]));
    const existingByTeamId = new Map(existingRows.filter((row) => row.team_id).map((row) => [
      String(row.team_id || "").trim().toUpperCase(),
      row,
    ]));
    const invalidRequestedId = entries.find((entry) => entry.id && !existingById.has(entry.id));
    if (invalidRequestedId) {
      return res.status(400).json({
        ok: false,
        message: `standings id does not belong to this tournament stage: ${invalidRequestedId.id}`,
      });
    }

    await dbRunAsync("BEGIN IMMEDIATE TRANSACTION");
    try {
      if (existingRows.length) {
        await dbRunAsync(
          `UPDATE standings SET team_id = NULL, updated_at = CURRENT_TIMESTAMP
           WHERE id IN (${existingRows.map(() => "?").join(", ")})`,
          existingRows.map((row) => row.id)
        );
      }
      const retainedIds = new Set();
      for (const entry of entries) {
        const matchedRow = entry.id
          ? existingById.get(entry.id)
          : entry.team_id ? existingByTeamId.get(entry.team_id.trim().toUpperCase()) : null;
        if (matchedRow && !retainedIds.has(Number(matchedRow.id))) {
          retainedIds.add(Number(matchedRow.id));
          await dbRunAsync(
            `
              UPDATE standings
              SET team_id = ?, "group" = ?, updated_at = CURRENT_TIMESTAMP
              WHERE id = ?
            `,
            [entry.team_id, entry.group, matchedRow.id]
          );
        } else {
          const insertResult = await dbRunAsync(
            `
              INSERT INTO standings (
                tournament_id,
                stage,
                "group",
                team_id,
                created_at,
                updated_at
              )
              VALUES (?, ?, ?, ?, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
            `,
            [tournament.id, stage, entry.group, entry.team_id]
          );
          retainedIds.add(Number(insertResult.lastID));
        }
      }
      const removedIds = existingRows
        .map((row) => Number(row.id))
        .filter((id) => !retainedIds.has(id));
      if (removedIds.length) {
        await dbRunAsync(
          `DELETE FROM standings WHERE id IN (${removedIds.map(() => "?").join(", ")})`,
          removedIds
        );
      }
      await dbRunAsync("COMMIT");
    } catch (transactionError) {
      await dbRunAsync("ROLLBACK").catch(() => {});
      throw transactionError;
    }

    const standings = await loadStandings(tournament.id, stage);
    return res.json({ ok: true, standings });
  } catch (error) {
    const status = Number(error?.status) || 500;
    if (status >= 500) console.error("Failed to replace standings", error);
    return res.status(status).json({
      ok: false,
      message: status >= 500 ? "Failed to save standings" : error.message,
    });
  }
});

app.get("/public/tournament-teams", async (req, res) => {
  const tournamentId = normalizeNullableText(req.query?.tournament_id);
  if (!tournamentId) {
    return res.status(400).json({ ok: false, message: "tournament_id is required" });
  }

  try {
    const tournamentTeams = await loadTournamentPlayersForAccess({
      tournament: { id: tournamentId },
      canAccessAllTeams: true,
      captainTeamIds: [],
    });
    return res.json({
      ok: true,
      tournament_id: tournamentId,
      tournament_teams: tournamentTeams.map((team) => ({
        id: team.id,
        tournament_id: team.tournament_id,
        team_id: team.team_id,
        team_name: team.team_name,
        team_short_name: team.team_short_name,
        team_flag: team.team_flag,
        players: (team.players || []).map((player) => ({
          id: player.id,
          tournament_id: player.tournament_id,
          team_id: player.team_id,
          player_id: player.player_id,
          captain: Number(player.captain) === 1,
          bga_nickname: player.bga_nickname,
          avatar: player.avatar,
        })),
      })),
    });
  } catch (error) {
    console.error("Failed to load public tournament teams", error);
    return res.status(500).json({ ok: false, message: "Failed to load tournament teams" });
  }
});

app.post("/tournament-teams", requireAdmin, async (req, res) => {
  try {
    const entry = await resolveTournamentTeamReferences(
      req.body?.tournament_id,
      req.body?.team_id,
      req.body?.captain_id
    );
    const expectedId = buildTournamentTeamRecordId(entry.tournament_id, entry.team_id);
    const payloadId = normalizeNullableText(req.body?.id);
    if (payloadId && payloadId.toUpperCase() !== expectedId.toUpperCase()) {
      return res.status(400).json({ ok: false, message: `id must be ${expectedId}` });
    }

    const duplicate = await dbGetAsync(
      `
        SELECT id
        FROM tournament_teams
        WHERE upper(trim(tournament_id)) = upper(trim(?))
          AND upper(trim(team_id)) = upper(trim(?))
        LIMIT 1
      `,
      [entry.tournament_id, entry.team_id]
    );
    if (duplicate) {
      return res.status(409).json({ ok: false, message: "This team is already added to the tournament" });
    }

    await dbRunAsync("BEGIN IMMEDIATE TRANSACTION");
    try {
      const recordId = await upsertTournamentTeamRecord(entry);
      await dbRunAsync("COMMIT");
      const tournamentTeam = await loadTournamentTeamById(recordId);
      return res.status(201).json({ ok: true, tournament_team: tournamentTeam });
    } catch (txError) {
      await dbRunAsync("ROLLBACK").catch(() => {});
      throw txError;
    }
  } catch (error) {
    const status = Number(error?.status) || 500;
    if (status >= 500) console.error("Failed to create tournament team", error);
    return res.status(status).json({
      ok: false,
      message: status >= 500 ? "Failed to create tournament team" : error.message,
    });
  }
});

app.patch("/tournament-teams/:id", requireAdmin, async (req, res) => {
  const recordId = normalizeNullableText(req.params.id);
  if (!recordId) {
    return res.status(400).json({ ok: false, message: "Invalid tournament team id" });
  }

  try {
    const current = await loadTournamentTeamById(recordId);
    if (!current) {
      return res.status(404).json({ ok: false, message: "Tournament team not found" });
    }

    const payloadId = normalizeNullableText(req.body?.id);
    if (payloadId && payloadId.toUpperCase() !== String(current.id).toUpperCase()) {
      return res.status(400).json({ ok: false, message: "Tournament team id cannot be changed" });
    }
    const requestedTournamentId = normalizeNullableText(req.body?.tournament_id);
    if (requestedTournamentId && requestedTournamentId.toUpperCase() !== String(current.tournament_id).toUpperCase()) {
      return res.status(400).json({ ok: false, message: "tournament_id cannot be changed" });
    }
    const requestedTeamId = normalizeNullableText(req.body?.team_id);
    if (requestedTeamId && requestedTeamId.toUpperCase() !== String(current.team_id).toUpperCase()) {
      return res.status(400).json({ ok: false, message: "team_id cannot be changed" });
    }

    const entry = await resolveTournamentTeamReferences(
      current.tournament_id,
      current.team_id,
      Object.prototype.hasOwnProperty.call(req.body || {}, "captain_id")
        ? req.body.captain_id
        : current.captain_id
    );

    await dbRunAsync("BEGIN IMMEDIATE TRANSACTION");
    try {
      const updatedId = await upsertTournamentTeamRecord(entry);
      await dbRunAsync("COMMIT");
      const tournamentTeam = await loadTournamentTeamById(updatedId);
      return res.json({ ok: true, tournament_team: tournamentTeam });
    } catch (txError) {
      await dbRunAsync("ROLLBACK").catch(() => {});
      throw txError;
    }
  } catch (error) {
    const status = Number(error?.status) || 500;
    if (status >= 500) console.error("Failed to update tournament team", error);
    return res.status(status).json({
      ok: false,
      message: status >= 500 ? "Failed to update tournament team" : error.message,
    });
  }
});

app.put("/tournament-teams", requireTournamentAdmin, async (req, res) => {
  const tournamentId = normalizeNullableText(req.body?.tournament_id);
  const requestedTeams = Array.isArray(req.body?.teams)
    ? req.body.teams
    : Array.isArray(req.body?.tournament_teams)
      ? req.body.tournament_teams
      : null;

  if (!tournamentId) {
    return res.status(400).json({ ok: false, message: "tournament_id is required" });
  }
  if (!requestedTeams) {
    return res.status(400).json({ ok: false, message: "teams must be an array" });
  }

  try {
    const tournament = await dbGetAsync(
      `
        SELECT id, ${tournamentTypeSql()} AS tournament_type
        FROM tournaments
        WHERE upper(trim(id)) = upper(trim(?))
        LIMIT 1
      `,
      [tournamentId]
    );
    if (!tournament) {
      return res.status(404).json({ ok: false, message: "Tournament not found" });
    }
    if (requestedTeams.length && normalizeTournamentType(tournament.tournament_type) !== TOURNAMENT_TYPES.TEAMS) {
      return res.status(400).json({
        ok: false,
        message: "Tournament teams can be configured only for Teams tournaments",
      });
    }

    const entries = [];
    const seenTeamIds = new Set();
    for (const requestedEntry of requestedTeams) {
      const entry = await resolveTournamentTeamReferences(
        tournament.id,
        requestedEntry?.team_id ?? requestedEntry?.teamId,
        requestedEntry?.captain_id ?? requestedEntry?.captainId,
        { allowNonTeamTournament: requestedTeams.length === 0 }
      );
      const key = entry.team_id.toUpperCase();
      if (seenTeamIds.has(key)) {
        return res.status(400).json({ ok: false, message: `Duplicate team_id: ${entry.team_id}` });
      }
      seenTeamIds.add(key);
      entries.push(entry);
    }

    await dbRunAsync("BEGIN IMMEDIATE TRANSACTION");
    try {
      const existingTeams = await dbAllAsync(
        `
          SELECT id, team_id
          FROM tournament_teams
          WHERE upper(trim(tournament_id)) = upper(trim(?))
        `,
        [tournament.id]
      );
      const removedTeams = existingTeams.filter((entry) => !seenTeamIds.has(String(entry.team_id || "").trim().toUpperCase()));
      for (const removed of removedTeams) {
        await dbRunAsync(
          `
            DELETE FROM standings
            WHERE upper(trim(tournament_id)) = upper(trim(?))
              AND upper(trim(team_id)) = upper(trim(?))
          `,
          [tournament.id, removed.team_id]
        );
        await dbRunAsync(
          `
            DELETE FROM tournament_players
            WHERE upper(trim(tournament_id)) = upper(trim(?))
              AND upper(trim(team_id)) = upper(trim(?))
          `,
          [tournament.id, removed.team_id]
        );
        await dbRunAsync("DELETE FROM tournament_teams WHERE upper(trim(id)) = upper(trim(?))", [removed.id]);
      }
      for (const entry of entries) {
        await upsertTournamentTeamRecord(entry);
      }
      await dbRunAsync("COMMIT");
    } catch (txError) {
      await dbRunAsync("ROLLBACK").catch(() => {});
      throw txError;
    }

    const tournamentTeams = await loadTournamentTeams(tournament.id);
    return res.json({ ok: true, tournament_teams: tournamentTeams });
  } catch (error) {
    const status = Number(error?.status) || 500;
    if (status >= 500) console.error("Failed to replace tournament teams", error);
    return res.status(status).json({
      ok: false,
      message: status >= 500 ? "Failed to save tournament teams" : error.message,
    });
  }
});

app.delete("/tournament-teams/:id", requireAdmin, async (req, res) => {
  const recordId = normalizeNullableText(req.params.id);
  if (!recordId) {
    return res.status(400).json({ ok: false, message: "Invalid tournament team id" });
  }

  try {
    const current = await loadTournamentTeamById(recordId);
    if (!current) {
      return res.status(404).json({ ok: false, message: "Tournament team not found" });
    }

    await dbRunAsync("BEGIN IMMEDIATE TRANSACTION");
    try {
      await dbRunAsync(
        `
          DELETE FROM standings
          WHERE upper(trim(tournament_id)) = upper(trim(?))
            AND upper(trim(team_id)) = upper(trim(?))
        `,
        [current.tournament_id, current.team_id]
      );
      await dbRunAsync(
        `
          DELETE FROM tournament_players
          WHERE upper(trim(tournament_id)) = upper(trim(?))
            AND upper(trim(team_id)) = upper(trim(?))
        `,
        [current.tournament_id, current.team_id]
      );
      await dbRunAsync("DELETE FROM tournament_teams WHERE upper(trim(id)) = upper(trim(?))", [current.id]);
      await dbRunAsync("COMMIT");
    } catch (txError) {
      await dbRunAsync("ROLLBACK").catch(() => {});
      throw txError;
    }

    return res.json({ ok: true });
  } catch (error) {
    console.error("Failed to delete tournament team", error);
    return res.status(500).json({ ok: false, message: "Failed to delete tournament team" });
  }
});

app.get("/tournament-players", requireAuthenticated, async (req, res) => {
  try {
    const access = await resolveTournamentPlayersAccess(req.query?.tournament_id, req.user);
    const tournamentTeams = await loadTournamentPlayersForAccess(access);
    return res.json({
      ok: true,
      tournament_id: access.tournament.id,
      can_access_all_teams: access.canAccessAllTeams,
      tournament_teams: tournamentTeams,
      tournament_players: tournamentTeams.flatMap((team) => team.players || []),
    });
  } catch (error) {
    const status = Number(error?.status) || 500;
    if (status >= 500) console.error("Failed to load tournament players", error);
    return res.status(status).json({
      ok: false,
      message: status >= 500 ? "Failed to load tournament players" : error.message,
    });
  }
});

app.put("/tournament-players", requireAuthenticated, async (req, res) => {
  const requestedTournamentId = normalizeNullableText(req.body?.tournament_id);
  const requestedTeamId = normalizeNullableText(req.body?.team_id);
  const requestedPlayerIds = Array.isArray(req.body?.player_ids)
    ? req.body.player_ids
    : Array.isArray(req.body?.players)
      ? req.body.players.map((player) => player?.player_id ?? player?.id ?? player)
      : null;

  if (!requestedTournamentId) {
    return res.status(400).json({ ok: false, message: "tournament_id is required" });
  }
  if (!requestedTeamId) {
    return res.status(400).json({ ok: false, message: "team_id is required" });
  }
  if (!requestedPlayerIds) {
    return res.status(400).json({ ok: false, message: "player_ids must be an array" });
  }

  try {
    const access = await resolveTournamentPlayersAccess(requestedTournamentId, req.user);
    const normalizedTeamId = requestedTeamId.toUpperCase();
    if (
      !access.canAccessAllTeams
      && !access.captainTeamIds.some((teamId) => teamId === normalizedTeamId)
    ) {
      return res.status(403).json({ ok: false, message: "Forbidden" });
    }

    const tournamentTeam = await dbGetAsync(
      `
        SELECT tt.tournament_id, tt.team_id, tt.captain_id
        FROM tournament_teams tt
        WHERE upper(trim(tt.tournament_id)) = upper(trim(?))
          AND upper(trim(tt.team_id)) = upper(trim(?))
        LIMIT 1
      `,
      [access.tournament.id, requestedTeamId]
    );
    if (!tournamentTeam) {
      return res.status(404).json({ ok: false, message: "Tournament team not found" });
    }

    const normalizedRequestedIds = requestedPlayerIds
      .map((playerId) => String(playerId || "").trim())
      .filter(Boolean);
    if (new Set(normalizedRequestedIds).size !== normalizedRequestedIds.length) {
      return res.status(400).json({ ok: false, message: "A player cannot be selected more than once" });
    }

    const captainId = String(tournamentTeam.captain_id || "").trim();
    const playerIds = [
      ...(captainId ? [captainId] : []),
      ...normalizedRequestedIds.filter((playerId) => playerId !== captainId),
    ];
    const teamSize = normalizeTournamentTeamSize(access.tournament?.team_size);
    if (playerIds.length > teamSize) {
      return res.status(400).json({
        ok: false,
        message: `A team can have at most ${teamSize} players`,
      });
    }

    if (playerIds.length) {
      const profiles = await dbAllAsync(
        `
          SELECT id, association
          FROM profiles
          WHERE id IN (${playerIds.map(() => "?").join(", ")})
            AND deleted_at IS NULL
        `,
        playerIds
      );
      const profilesById = new Map(
        profiles.map((profile) => [String(profile.id || "").trim(), profile])
      );
      const missingPlayerId = playerIds.find((playerId) => !profilesById.has(playerId));
      if (missingPlayerId) {
        return res.status(400).json({
          ok: false,
          message: `Player not found: ${missingPlayerId}`,
        });
      }
      const wrongAssociationPlayerId = playerIds.find((playerId) => (
        playerId !== captainId
        && String(profilesById.get(playerId)?.association || "").trim().toUpperCase() !== normalizedTeamId
      ));
      if (wrongAssociationPlayerId) {
        return res.status(400).json({
          ok: false,
          message: `Player ${wrongAssociationPlayerId} does not belong to team ${tournamentTeam.team_id}`,
        });
      }
    }

    await dbRunAsync("BEGIN IMMEDIATE TRANSACTION");
    try {
      const existingPlayers = await dbAllAsync(
        `
          SELECT player_id
          FROM tournament_players
          WHERE upper(trim(tournament_id)) = upper(trim(?))
            AND upper(trim(team_id)) = upper(trim(?))
        `,
        [tournamentTeam.tournament_id, tournamentTeam.team_id]
      );
      const rosterError = getTournamentRosterUpdateError({
        registrationEndsAt: access.tournament.registration_ends_at,
        isAdmin: access.canAccessAllTeams,
        existingPlayerIds: existingPlayers.map((player) => player.player_id),
        playerIds,
      });
      if (rosterError) throw createTournamentTeamRequestError(403, rosterError);

      await dbRunAsync(
        `
          DELETE FROM tournament_players
          WHERE upper(trim(tournament_id)) = upper(trim(?))
            AND upper(trim(team_id)) = upper(trim(?))
        `,
        [tournamentTeam.tournament_id, tournamentTeam.team_id]
      );
      for (const playerId of playerIds) {
        await dbRunAsync(
          `
            INSERT INTO tournament_players (
              id,
              tournament_id,
              team_id,
              player_id,
              captain,
              created_at,
              updated_at
            )
            VALUES (?, ?, ?, ?, ?, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
          `,
          [
            buildTournamentPlayerRecordId(
              tournamentTeam.tournament_id,
              tournamentTeam.team_id,
              playerId
            ),
            tournamentTeam.tournament_id,
            tournamentTeam.team_id,
            playerId,
            playerId === captainId ? 1 : 0,
          ]
        );
      }
      await dbRunAsync("COMMIT");
    } catch (txError) {
      await dbRunAsync("ROLLBACK").catch(() => {});
      throw txError;
    }

    const tournamentTeams = await loadTournamentPlayersForAccess(access);
    const savedTeam = tournamentTeams.find((team) => (
      String(team.team_id || "").trim().toUpperCase() === normalizedTeamId
    )) || null;
    return res.json({
      ok: true,
      tournament_id: access.tournament.id,
      tournament_team: savedTeam,
      tournament_players: savedTeam?.players || [],
    });
  } catch (error) {
    const status = Number(error?.status) || 500;
    if (status >= 500) console.error("Failed to save tournament players", error);
    return res.status(status).json({
      ok: false,
      message: status >= 500 ? "Failed to save tournament players" : error.message,
    });
  }
});

app.get("/teams", (_req, res, next) => {
  db.all(
    `
      SELECT
        id,
        name,
        short_name,
        COALESCE(NULLIF(trim(flag), ''), NULLIF(trim(logo), '')) AS logo,
        COALESCE(NULLIF(trim(flag), ''), NULLIF(trim(logo), '')) AS flag,
        type,
        timezone
      FROM teams
      ORDER BY name COLLATE NOCASE ASC
    `,
    (err, rows) => {
      if (err) return next(err);
      return res.json({ ok: true, teams: rows || [] });
    }
  );
});

app.post("/teams", requireAdmin, (req, res) => {
  const id = normalizeEntityId(req.body?.id);
  const name = String(req.body?.name || "").trim();
  const shortName = String(req.body?.short_name || "").trim() || null;
  const flag = String(req.body?.flag || "").trim() || null;
  const type = String(req.body?.type || "").trim() || "National";
  const timezone = String(req.body?.timezone || "").trim() || null;
  const allowedTypes = new Set(["National", "Club"]);

  if (!id) {
    return res.status(400).json({ ok: false, message: "id is required" });
  }
  if (!name) {
    return res.status(400).json({ ok: false, message: "name is required" });
  }
  if (!allowedTypes.has(type)) {
    return res.status(400).json({ ok: false, message: "type must be National or Club" });
  }

  return db.get(
    `
      SELECT id
      FROM teams
      WHERE upper(trim(COALESCE(id, ''))) = upper(?)
         OR lower(trim(COALESCE(name, ''))) = lower(?)
      LIMIT 1
    `,
    [id, name],
    (dupErr, dupRow) => {
      if (dupErr) {
        return res.status(500).json({ ok: false, message: "Failed to validate team uniqueness" });
      }
      if (dupRow) {
        return res.status(409).json({ ok: false, message: "Team with this id or name already exists" });
      }

      return db.run(
        `
          INSERT INTO teams (id, name, short_name, logo, flag, type, timezone, created_at, updated_at)
          VALUES (?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
        `,
        [id, name, shortName, flag, flag, type, timezone],
        (insertErr) => {
          if (insertErr) {
            if (String(insertErr.message || "").includes("UNIQUE")) {
              return res.status(409).json({ ok: false, message: "Team with this id or name already exists" });
            }
            return res.status(500).json({ ok: false, message: "Failed to create team" });
          }

          return db.get(
            `
              SELECT
                id,
                name,
                short_name,
                COALESCE(NULLIF(trim(flag), ''), NULLIF(trim(logo), '')) AS logo,
                COALESCE(NULLIF(trim(flag), ''), NULLIF(trim(logo), '')) AS flag,
                type,
                timezone
              FROM teams
              WHERE upper(trim(id)) = upper(?)
              LIMIT 1
            `,
            [id],
            (selectErr, row) => {
              if (selectErr) {
                return res.status(500).json({ ok: false, message: "Failed to load team" });
              }
              return res.json({ ok: true, team: row || null });
            }
          );
        }
      );
    }
  );
});

app.patch("/teams/:id", requireAdmin, (req, res) => {
  const teamId = normalizeEntityId(req.params.id);
  const payloadId = normalizeEntityId(req.body?.id);
  const name = String(req.body?.name || "").trim();
  const shortName = String(req.body?.short_name || "").trim() || null;
  const flag = String(req.body?.flag || "").trim() || null;
  const type = String(req.body?.type || "").trim() || "National";
  const timezone = String(req.body?.timezone || "").trim() || null;
  const allowedTypes = new Set(["National", "Club"]);

  if (!teamId) {
    return res.status(400).json({ ok: false, message: "Invalid team id" });
  }
  if (payloadId && payloadId !== teamId) {
    return res.status(400).json({ ok: false, message: "Team id cannot be changed" });
  }
  if (!name) {
    return res.status(400).json({ ok: false, message: "name is required" });
  }
  if (!allowedTypes.has(type)) {
    return res.status(400).json({ ok: false, message: "type must be National or Club" });
  }

  return db.get(
    "SELECT id, short_name FROM teams WHERE upper(trim(id)) = upper(?) LIMIT 1",
    [teamId],
    (rowErr, currentRow) => {
      if (rowErr) {
        return res.status(500).json({ ok: false, message: "Failed to load team" });
      }
      if (!currentRow) {
        return res.status(404).json({ ok: false, message: "Team not found" });
      }

      return db.get(
        `
          SELECT id
          FROM teams
          WHERE (
            upper(trim(COALESCE(id, ''))) = upper(?)
            OR lower(trim(COALESCE(name, ''))) = lower(?)
          )
            AND upper(trim(id)) <> upper(?)
          LIMIT 1
        `,
        [teamId, name, teamId],
        (dupErr, dupRow) => {
          if (dupErr) {
            return res.status(500).json({ ok: false, message: "Failed to validate team uniqueness" });
          }
          if (dupRow) {
            return res.status(409).json({ ok: false, message: "Team with this id or name already exists" });
          }

          return db.run(
            `
              UPDATE teams
              SET
                id = ?,
                name = ?,
                short_name = ?,
                logo = ?,
                flag = ?,
                type = ?,
                timezone = ?,
                updated_at = CURRENT_TIMESTAMP
              WHERE upper(trim(id)) = upper(?)
            `,
            [teamId, name, req.body?.short_name === undefined ? currentRow.short_name : shortName, flag, flag, type, timezone, teamId],
            function onUpdate(err) {
              if (err) {
                if (String(err.message || "").includes("UNIQUE")) {
                  return res.status(409).json({ ok: false, message: "Team with this id or name already exists" });
                }
                return res.status(500).json({ ok: false, message: "Failed to update team" });
              }
              if (!this || this.changes === 0) {
                return res.status(404).json({ ok: false, message: "Team not found" });
              }

              return db.get(
                `
                  SELECT
                    id,
                    name,
                    short_name,
                    COALESCE(NULLIF(trim(flag), ''), NULLIF(trim(logo), '')) AS logo,
                    COALESCE(NULLIF(trim(flag), ''), NULLIF(trim(logo), '')) AS flag,
                    type,
                    timezone
                  FROM teams
                  WHERE upper(trim(id)) = upper(?)
                  LIMIT 1
                `,
                [teamId],
                (selectErr, row) => {
                  if (selectErr) {
                    return res.status(500).json({ ok: false, message: "Failed to load team" });
                  }
                  return res.json({ ok: true, team: row || null });
                }
              );
            }
          );
        }
      );
    }
  );
});

app.get("/streamers", (req, res, next) => {
  if (!req.user) {
    return res.status(401).json({ ok: false, message: "Unauthorized" });
  }
  db.all(
    `
      SELECT
        s.id,
        s.name,
        COALESCE(NULLIF(trim(s.short_name), ''), s.name) AS short_name,
        s.avatar,
        s.scoreboard_style,
        s.profile_id,
        p.bga_nickname AS profile_bga_nickname,
        p.name AS profile_name
      FROM streamers s
      LEFT JOIN profiles p
        ON trim(COALESCE(p.id, '')) = trim(COALESCE(s.profile_id, ''))
       AND p.deleted_at IS NULL
      WHERE s.deleted_at IS NULL
      ORDER BY s.name COLLATE NOCASE ASC, s.id ASC
    `,
    (err, rows) => {
      if (err) return next(err);
      return res.json({ ok: true, streamers: rows || [] });
    }
  );
});

app.post("/streamers", requireAdmin, (req, res) => {
  const actorPlayerId = getActorPlayerId(req.user);
  const name = String(req.body?.name || "").trim();
  const shortName = String(req.body?.short_name || "").trim() || name;
  const avatar = String(req.body?.avatar || "").trim() || null;
  const scoreboardStyle = String(req.body?.scoreboard_style || "Default").trim() || "Default";
  const profileId = String(req.body?.profile_id || "").trim();
  const allowedScoreboardStyles = new Set(["Default", "Nallerheim"]);

  if (!name) {
    return res.status(400).json({ ok: false, message: "name is required" });
  }
  if (!allowedScoreboardStyles.has(scoreboardStyle)) {
    return res.status(400).json({ ok: false, message: "scoreboard_style must be Default or Nallerheim" });
  }
  if (!profileId) {
    return res.status(400).json({ ok: false, message: "profile_id is required" });
  }

  return db.get(
    `
      SELECT id, deleted_at
      FROM profiles
      WHERE trim(COALESCE(id, '')) = trim(?)
      LIMIT 1
    `,
    [profileId],
    (profileErr, profileRow) => {
      if (profileErr) {
        return res.status(500).json({ ok: false, message: "Failed to validate profile" });
      }
      if (!profileRow || profileRow.deleted_at) {
        return res.status(400).json({ ok: false, message: "profile_id must reference an existing active profile" });
      }

      return db.get(
        "SELECT id FROM streamers WHERE trim(COALESCE(profile_id, '')) = trim(?) AND deleted_at IS NULL LIMIT 1",
        [profileId],
        (dupErr, dupRow) => {
          if (dupErr) {
            return res.status(500).json({ ok: false, message: "Failed to validate streamer uniqueness" });
          }
          if (dupRow) {
            return res.status(409).json({ ok: false, message: "Streamer for this profile already exists" });
          }

          return db.run(
            `
              INSERT INTO streamers (name, short_name, avatar, scoreboard_style, profile_id, created_at, updated_at)
              VALUES (?, ?, ?, ?, ?, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
            `,
            [name, shortName, avatar, scoreboardStyle, profileId],
            function onInsert(insertErr) {
              if (insertErr) {
                if (String(insertErr.message || "").includes("UNIQUE")) {
                  return res.status(409).json({ ok: false, message: "Streamer for this profile already exists" });
                }
                return res.status(500).json({ ok: false, message: "Failed to create streamer" });
              }

              const createdStreamerId = this?.lastID;
              return syncStreamerNewsEditorForStreamer(createdStreamerId, actorPlayerId)
                .then(() => db.get(
                  `
                    SELECT
                      s.id,
                      s.name,
                      COALESCE(NULLIF(trim(s.short_name), ''), s.name) AS short_name,
                      s.avatar,
                      s.scoreboard_style,
                      s.profile_id,
                      p.bga_nickname AS profile_bga_nickname,
                      p.name AS profile_name
                    FROM streamers s
                    LEFT JOIN profiles p
                      ON trim(COALESCE(p.id, '')) = trim(COALESCE(s.profile_id, ''))
                     AND p.deleted_at IS NULL
                    WHERE s.id = ?
                    LIMIT 1
                  `,
                  [createdStreamerId],
                  (selectErr, row) => {
                    if (selectErr) {
                      return res.status(500).json({ ok: false, message: "Failed to load streamer" });
                    }
                    return res.json({ ok: true, streamer: row || null });
                  }
                ))
                .catch((syncErr) => {
                  console.error("Failed to sync streamer news editor", syncErr);
                  return res.status(500).json({ ok: false, message: "Failed to sync streamer news editor access" });
                });

            }
          );
        }
      );
    }
  );
});

app.patch("/streamers/:id", requireAdmin, (req, res) => {
  const actorPlayerId = getActorPlayerId(req.user);
  const streamerId = normalizePositiveInteger(req.params.id);
  const payloadId = normalizePositiveInteger(req.body?.id);
  const name = String(req.body?.name || "").trim();
  const shortName = String(req.body?.short_name || "").trim() || name;
  const avatar = String(req.body?.avatar || "").trim() || null;
  const scoreboardStyle = String(req.body?.scoreboard_style || "Default").trim() || "Default";
  const profileId = String(req.body?.profile_id || "").trim();
  const allowedScoreboardStyles = new Set(["Default", "Nallerheim"]);

  if (!streamerId) {
    return res.status(400).json({ ok: false, message: "Invalid streamer id" });
  }
  if (payloadId && payloadId !== streamerId) {
    return res.status(400).json({ ok: false, message: "Streamer id cannot be changed" });
  }
  if (!name) {
    return res.status(400).json({ ok: false, message: "name is required" });
  }
  if (!allowedScoreboardStyles.has(scoreboardStyle)) {
    return res.status(400).json({ ok: false, message: "scoreboard_style must be Default or Nallerheim" });
  }
  if (!profileId) {
    return res.status(400).json({ ok: false, message: "profile_id is required" });
  }

  return db.get(
    "SELECT id FROM streamers WHERE id = ? AND deleted_at IS NULL LIMIT 1",
    [streamerId],
    (streamerErr, currentRow) => {
      if (streamerErr) {
        return res.status(500).json({ ok: false, message: "Failed to load streamer" });
      }
      if (!currentRow) {
        return res.status(404).json({ ok: false, message: "Streamer not found" });
      }

      return db.get(
        `
          SELECT id, deleted_at
          FROM profiles
          WHERE trim(COALESCE(id, '')) = trim(?)
          LIMIT 1
        `,
        [profileId],
        (profileErr, profileRow) => {
          if (profileErr) {
            return res.status(500).json({ ok: false, message: "Failed to validate profile" });
          }
          if (!profileRow || profileRow.deleted_at) {
            return res.status(400).json({ ok: false, message: "profile_id must reference an existing active profile" });
          }

          return db.get(
            "SELECT id FROM streamers WHERE trim(COALESCE(profile_id, '')) = trim(?) AND id <> ? AND deleted_at IS NULL LIMIT 1",
            [profileId, streamerId],
            (dupErr, dupRow) => {
              if (dupErr) {
                return res.status(500).json({ ok: false, message: "Failed to validate streamer uniqueness" });
              }
              if (dupRow) {
                return res.status(409).json({ ok: false, message: "Streamer for this profile already exists" });
              }

              return db.run(
                `
                  UPDATE streamers
                  SET
                    name = ?,
                    short_name = ?,
                    avatar = ?,
                    scoreboard_style = ?,
                    profile_id = ?,
                    updated_at = CURRENT_TIMESTAMP
                  WHERE id = ?
                    AND deleted_at IS NULL
                `,
                [name, shortName, avatar, scoreboardStyle, profileId, streamerId],
                function onUpdate(err) {
                  if (err) {
                    if (String(err.message || "").includes("UNIQUE")) {
                      return res.status(409).json({ ok: false, message: "Streamer for this profile already exists" });
                    }
                    return res.status(500).json({ ok: false, message: "Failed to update streamer" });
                  }
                  if (!this || this.changes === 0) {
                    return res.status(404).json({ ok: false, message: "Streamer not found" });
                  }

                  return syncStreamerNewsEditorForStreamer(streamerId, actorPlayerId)
                    .then(() => db.get(
                      `
                        SELECT
                          s.id,
                          s.name,
                          COALESCE(NULLIF(trim(s.short_name), ''), s.name) AS short_name,
                          s.avatar,
                          s.scoreboard_style,
                          s.profile_id,
                          p.bga_nickname AS profile_bga_nickname,
                          p.name AS profile_name
                        FROM streamers s
                        LEFT JOIN profiles p
                          ON trim(COALESCE(p.id, '')) = trim(COALESCE(s.profile_id, ''))
                         AND p.deleted_at IS NULL
                        WHERE s.id = ?
                          AND s.deleted_at IS NULL
                        LIMIT 1
                      `,
                      [streamerId],
                      (selectErr, row) => {
                        if (selectErr) {
                          return res.status(500).json({ ok: false, message: "Failed to load streamer" });
                        }
                        return res.json({ ok: true, streamer: row || null });
                      }
                    ))
                    .catch((syncErr) => {
                      console.error("Failed to sync streamer news editor", syncErr);
                      return res.status(500).json({ ok: false, message: "Failed to sync streamer news editor access" });
                    });
                }
              );
            }
          );
        }
      );
    }
  );
});

app.delete("/streamers/:id", requireAdmin, (req, res) => {
  const streamerId = normalizePositiveInteger(req.params.id);
  if (!streamerId) {
    return res.status(400).json({ ok: false, message: "Invalid streamer id" });
  }

  const actorPlayerId = getActorPlayerId(req.user);
  return db.run(
    `
      UPDATE streamers
      SET
        deleted_at = CURRENT_TIMESTAMP,
        deleted_by = ?,
        updated_at = CURRENT_TIMESTAMP
      WHERE id = ?
        AND deleted_at IS NULL
    `,
    [actorPlayerId, streamerId],
    function onDelete(err) {
      if (err) {
        return res.status(500).json({ ok: false, message: "Failed to delete streamer" });
      }
      if (!this || this.changes === 0) {
        return res.status(404).json({ ok: false, message: "Streamer not found" });
      }
      return deleteStreamerNewsEditorsForStreamer(streamerId)
        .then(() => res.json({ ok: true }))
        .catch((syncErr) => {
          console.error("Failed to delete streamer news editor", syncErr);
          return res.status(500).json({ ok: false, message: "Failed to delete streamer news editor access" });
        });
    }
  );
});

registerImageRoutes(app, {
  db,
  dbAllAsync,
  dbGetAsync,
  dbRunAsync,
  normalizeIntegerOrNull,
  normalizeNullableText,
  normalizePositiveInteger,
  parseJsonOrNull,
  safeStringifyJson,
  buildAuditChanges,
  buildAuditCreationChanges,
  buildAuditDeletionChanges,
  getAuditActor,
  logAuditEvent,
  uploadsRootDir,
});

app.get("/icons", (req, res, next) => {
  if (!req.user) {
    return res.status(401).json({ ok: false, message: "Unauthorized" });
  }
  db.all(
    `
      SELECT
        i.id,
        i.name,
        i.icon_link,
        i.category,
        i.association_id,
        i.local_website_id,
        i.streamer_id,
        i.created_by,
        i.updated_by,
        i.created_at,
        i.updated_at,
        a.name AS association_name,
        a.flag AS association_flag,
        COALESCE(NULLIF(trim(lw.name), ''), NULLIF(trim(lw.url), '')) AS local_website_name,
        lw.country_id AS local_website_country_id,
        lwa.name AS local_website_country_name,
        lwa.flag AS local_website_country_flag,
        s.name AS streamer_name,
        s.avatar AS streamer_avatar
      FROM icons i
      LEFT JOIN associations a
        ON upper(trim(COALESCE(NULLIF(a.code, ''), printf('ASSOCIATION_%s', a.rowid)))) = upper(trim(COALESCE(i.association_id, '')))
      LEFT JOIN local_websites lw
        ON lw.id = i.local_website_id
      LEFT JOIN associations lwa
        ON upper(trim(COALESCE(lwa.code, ''))) = upper(trim(COALESCE(lw.country_id, '')))
      LEFT JOIN streamers s
        ON s.id = i.streamer_id
       AND s.deleted_at IS NULL
      ORDER BY COALESCE(i.category, '') COLLATE NOCASE ASC, i.name COLLATE NOCASE ASC, i.id ASC
    `,
    (err, rows) => {
      if (err) return next(err);
      return res.json({ ok: true, icons: rows || [] });
    }
  );
});

app.post("/icons", requireAdmin, async (req, res) => {
  try {
    const name = normalizeNullableText(req.body?.name);
    const iconLink = normalizeNullableText(req.body?.icon_link ?? req.body?.iconLink);
    const category = await resolveIconCategory(req.body?.category);
    const rawAssociationId = normalizeNullableText(req.body?.association_id ?? req.body?.associationId);
    const localWebsiteId = category === "Local Website"
      ? normalizePositiveInteger(req.body?.local_website_id ?? req.body?.localWebsiteId)
      : null;
    const streamerId = normalizePositiveInteger(req.body?.streamer_id ?? req.body?.streamerId);
    const actorPlayerId = normalizeNullableText(req.user?.player_id ?? req.user?.bga_id);

    if (!name) {
      return res.status(400).json({ ok: false, message: "name is required" });
    }
    if (!iconLink) {
      return res.status(400).json({ ok: false, message: "icon_link is required" });
    }
    if (!category) {
      return res.status(400).json({ ok: false, message: "category must reference an existing category" });
    }

    const associationId = category === "Local" && rawAssociationId
      ? await resolveAssociationId(rawAssociationId)
      : null;
    if (category === "Local" && rawAssociationId && !associationId) {
      return res.status(400).json({ ok: false, message: "association_id must reference an existing association" });
    }

    if (category === "Local Website") {
      if (!localWebsiteId) {
        return res.status(400).json({ ok: false, message: "local_website_id is required for Local Website icon" });
      }
      const localWebsiteRow = await loadLocalWebsiteById(localWebsiteId);
      if (!localWebsiteRow) {
        return res.status(400).json({ ok: false, message: "local_website_id must reference an existing local website" });
      }
    }

    const normalizedStreamerId = category === "YouTube" ? streamerId : null;
    if (normalizedStreamerId) {
      const streamerRow = await dbGetAsync("SELECT id FROM streamers WHERE id = ? AND deleted_at IS NULL LIMIT 1", [streamerId]);
      if (!streamerRow) {
        return res.status(400).json({ ok: false, message: "streamer_id must reference an existing streamer" });
      }
    }

    const insertResult = await dbRunAsync(
      `
        INSERT INTO icons (
          name,
          icon_link,
          category,
          association_id,
          local_website_id,
          streamer_id,
          created_by,
          updated_by,
          created_at,
          updated_at
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
      `,
      [name, iconLink, category, associationId, localWebsiteId, normalizedStreamerId || null, actorPlayerId, actorPlayerId]
    );
    const createdRow = await loadIconById(insertResult?.lastID);
    const auditActor = getAuditActor(req.user);
    return logAuditEvent(
      {
        ...auditActor,
        event_type: "icon.created",
        entity_type: "icon",
        action: "create",
        record_id: String(createdRow?.id || insertResult?.lastID || ""),
        changes: buildAuditCreationChanges(createdRow, ICON_AUDIT_FIELDS),
      },
      () => res.status(201).json({ ok: true, icon: createdRow || null })
    );
  } catch (error) {
    console.error("Failed to create icon", error);
    return res.status(500).json({ ok: false, message: "Failed to create icon" });
  }
});

app.patch("/icons/:id", requireAdmin, async (req, res) => {
  try {
    const iconId = normalizePositiveInteger(req.params.id);
    const payloadId = normalizePositiveInteger(req.body?.id);
    const name = normalizeNullableText(req.body?.name);
    const iconLink = normalizeNullableText(req.body?.icon_link ?? req.body?.iconLink);
    const category = await resolveIconCategory(req.body?.category);
    const rawAssociationId = normalizeNullableText(req.body?.association_id ?? req.body?.associationId);
    const localWebsiteId = category === "Local Website"
      ? normalizePositiveInteger(req.body?.local_website_id ?? req.body?.localWebsiteId)
      : null;
    const streamerId = normalizePositiveInteger(req.body?.streamer_id ?? req.body?.streamerId);
    const actorPlayerId = normalizeNullableText(req.user?.player_id ?? req.user?.bga_id);

    if (!iconId) {
      return res.status(400).json({ ok: false, message: "Invalid icon id" });
    }
    if (payloadId && payloadId !== iconId) {
      return res.status(400).json({ ok: false, message: "Icon id cannot be changed" });
    }
    if (!name) {
      return res.status(400).json({ ok: false, message: "name is required" });
    }
    if (!iconLink) {
      return res.status(400).json({ ok: false, message: "icon_link is required" });
    }
    if (!category) {
      return res.status(400).json({ ok: false, message: "category must reference an existing category" });
    }

    const beforeRow = await loadIconById(iconId);
    if (!beforeRow) {
      return res.status(404).json({ ok: false, message: "Icon not found" });
    }

    const associationId = category === "Local" && rawAssociationId
      ? await resolveAssociationId(rawAssociationId)
      : null;
    if (category === "Local" && rawAssociationId && !associationId) {
      return res.status(400).json({ ok: false, message: "association_id must reference an existing association" });
    }

    if (category === "Local Website") {
      if (!localWebsiteId) {
        return res.status(400).json({ ok: false, message: "local_website_id is required for Local Website icon" });
      }
      const localWebsiteRow = await loadLocalWebsiteById(localWebsiteId);
      if (!localWebsiteRow) {
        return res.status(400).json({ ok: false, message: "local_website_id must reference an existing local website" });
      }
    }

    const normalizedStreamerId = category === "YouTube" ? streamerId : null;
    if (normalizedStreamerId) {
      const streamerRow = await dbGetAsync("SELECT id FROM streamers WHERE id = ? AND deleted_at IS NULL LIMIT 1", [streamerId]);
      if (!streamerRow) {
        return res.status(400).json({ ok: false, message: "streamer_id must reference an existing streamer" });
      }
    }

    await dbRunAsync(
      `
        UPDATE icons
        SET
          name = ?,
          icon_link = ?,
          category = ?,
          association_id = ?,
          local_website_id = ?,
          streamer_id = ?,
          updated_by = ?,
          updated_at = CURRENT_TIMESTAMP
        WHERE id = ?
      `,
      [name, iconLink, category, associationId, localWebsiteId, normalizedStreamerId || null, actorPlayerId, iconId]
    );
    const updatedRow = await loadIconById(iconId);
    const changes = buildAuditChanges(beforeRow, updatedRow, ICON_AUDIT_FIELDS);
    if (!Object.keys(changes).length) {
      return res.json({ ok: true, icon: updatedRow || null });
    }
    return logAuditEvent(
      {
        ...getAuditActor(req.user),
        event_type: "icon.updated",
        entity_type: "icon",
        action: "update",
        record_id: String(iconId),
        changes,
      },
      () => res.json({ ok: true, icon: updatedRow || null })
    );
  } catch (error) {
    console.error("Failed to update icon", error);
    return res.status(500).json({ ok: false, message: "Failed to update icon" });
  }
});

app.delete("/icons/:id", requireAdmin, async (req, res) => {
  try {
    const iconId = normalizePositiveInteger(req.params.id);
    if (!iconId) {
      return res.status(400).json({ ok: false, message: "Invalid icon id" });
    }

    const beforeRow = await loadIconById(iconId);
    if (!beforeRow) {
      return res.status(404).json({ ok: false, message: "Icon not found" });
    }

    await dbRunAsync("DELETE FROM icons WHERE id = ?", [iconId]);
    return logAuditEvent(
      {
        ...getAuditActor(req.user),
        event_type: "icon.deleted",
        entity_type: "icon",
        action: "delete",
        record_id: String(iconId),
        changes: buildAuditDeletionChanges(beforeRow, ICON_AUDIT_FIELDS),
      },
      () => res.json({ ok: true })
    );
  } catch (error) {
    console.error("Failed to delete icon", error);
    return res.status(500).json({ ok: false, message: "Failed to delete icon" });
  }
});

app.get("/news-editors", (req, res, next) => {
  if (!req.user) {
    return res.status(401).json({ ok: false, message: "Unauthorized" });
  }

  const isAdmin = Number(req.user.admin) === 1;
  const currentProfileId = String(req.user.player_id || "").trim();
  if (!isAdmin && !currentProfileId) {
    return res.json({ ok: true, news_editors: [] });
  }

  const params = [];
  const whereClause = isAdmin
    ? ""
    : `
      WHERE trim(COALESCE(ne.profile_id, '')) = trim(?)
    `;
  if (!isAdmin) {
    params.push(currentProfileId);
  }

  db.all(
    `
      SELECT
        ne.id,
        ne.profile_id,
        ne.access_type,
        ne.tournament_id,
        ne.country_id,
        ne.local_website_id,
        ne.streamer_id,
        COALESCE(ne.is_captain, 0) AS is_captain,
        COALESCE(ne.is_streamer, 0) AS is_streamer,
        ne.created_by,
        ne.updated_by,
        ne.created_at,
        ne.updated_at,
        p.bga_nickname AS profile_bga_nickname,
        p.name AS profile_name,
        p.avatar AS profile_avatar,
        a.name AS country_name,
        a.flag AS country_flag,
        COALESCE(t.short_title, t.name) AS tournament_name,
        COALESCE(NULLIF(trim(lw.name), ''), NULLIF(trim(lw.url), '')) AS local_website_name,
        COALESCE(NULLIF(trim(lw.name), ''), NULLIF(trim(lw.url), '')) AS local_website_url,
        lw.country_id AS local_website_country_id,
        lwa.name AS local_website_country_name,
        lwa.flag AS local_website_country_flag,
        s.name AS streamer_name
      FROM news_editors ne
      LEFT JOIN profiles p
        ON trim(COALESCE(p.id, '')) = trim(COALESCE(ne.profile_id, ''))
       AND p.deleted_at IS NULL
      LEFT JOIN associations a
        ON upper(trim(COALESCE(a.code, ''))) = upper(trim(COALESCE(ne.country_id, '')))
      LEFT JOIN tournaments t
        ON upper(trim(COALESCE(t.id, ''))) = upper(trim(COALESCE(ne.tournament_id, '')))
      LEFT JOIN local_websites lw
        ON lw.id = ne.local_website_id
      LEFT JOIN associations lwa
        ON upper(trim(COALESCE(lwa.code, ''))) = upper(trim(COALESCE(lw.country_id, '')))
      LEFT JOIN streamers s
        ON s.id = ne.streamer_id
       AND s.deleted_at IS NULL
      ${whereClause}
      ORDER BY
        COALESCE(ne.is_captain, 0) DESC,
        COALESCE(ne.is_streamer, 0) DESC,
        lower(COALESCE(ne.access_type, '')) ASC,
        lower(COALESCE(a.name, ne.country_id, '')) ASC,
        lower(COALESCE(t.short_title, t.name, ne.tournament_id, '')) ASC,
        lower(COALESCE(lw.name, lw.url, CAST(ne.local_website_id AS TEXT), '')) ASC,
        lower(COALESCE(s.name, CAST(ne.streamer_id AS TEXT), '')) ASC,
        lower(COALESCE(p.bga_nickname, p.name, ne.profile_id, '')) ASC,
        ne.id ASC
    `,
    params,
    (err, rows) => {
      if (err) return next(err);
      return res.json({ ok: true, news_editors: rows || [] });
    }
  );
});

app.get("/public/news", async (req, res) => {
  try {
    const matchFilter = normalizeNullableText(req.query?.match ?? req.query?.match_id);
    const matchWhereSql = matchFilter
      ? "AND trim(COALESCE(n.match_id, '')) = trim(?)"
      : "";
    const params = matchFilter ? [matchFilter] : [];

    const rows = await dbAllAsync(
      `
        SELECT
          n.id,
          n.status,
          n.significance,
          n.media_type,
          n.category,
          n.association_id,
          n.tournament_id,
          n.local_website_id,
          n.streamer_id,
          n.youtube_video_id,
          n.associations,
          n.time_utc,
          n.image,
          n.title,
          n.short_title,
          n.short_description,
          n.description,
          n.created_by,
          n.updated_by,
          n.deleted_by,
          n.created_at,
          n.updated_at,
          n.deleted_at,
          COALESCE(NULLIF(trim(lw.name), ''), NULLIF(trim(lw.url), '')) AS local_website_name,
          COALESCE(NULLIF(trim(lw.name), ''), NULLIF(trim(lw.url), '')) AS local_website_url,
          lw.country_id AS local_website_country_id,
          lwa.name AS local_website_country_name,
          lwa.flag AS local_website_country_flag,
          s.name AS streamer_name,
          COALESCE(NULLIF(trim(s.short_name), ''), s.name) AS streamer_short_name,
          s.avatar AS streamer_avatar
        FROM news n
        LEFT JOIN local_websites lw
          ON lw.id = n.local_website_id
        LEFT JOIN associations lwa
          ON upper(trim(COALESCE(lwa.code, ''))) = upper(trim(COALESCE(lw.country_id, '')))
        LEFT JOIN streamers s
          ON s.id = n.streamer_id
         AND s.deleted_at IS NULL
        WHERE trim(COALESCE(n.title, '')) <> ''
          AND lower(trim(COALESCE(n.status, ''))) = 'published'
          AND n.deleted_at IS NULL
          ${matchWhereSql}
        ORDER BY
          CASE
            WHEN n.time_utc IS NULL OR trim(n.time_utc) = '' THEN 1
            ELSE 0
          END ASC,
          datetime(n.time_utc) DESC,
          n.id DESC
      `,
      params
    );

    return res.json({ ok: true, news: (rows || []).map(withPublicNewsAuthor) });
  } catch (error) {
    console.error("Failed to load public news", error);
    return res.status(500).json({ ok: false, message: "Failed to load news" });
  }
});

app.get("/public/news/:id", async (req, res) => {
  try {
    const row = await loadNewsById(req.params.id);
    if (!row || !String(row?.title || "").trim()) {
      return res.status(404).json({ ok: false, message: "News not found" });
    }

    const {
      match_id: _matchId,
      match_round_name: _matchRoundName,
      match_team_1: _matchTeam1,
      match_team_2: _matchTeam2,
      match_time_utc: _matchTimeUtc,
      match_status: _matchStatus,
      match_team_1_flag: _matchTeam1Flag,
      match_team_2_flag: _matchTeam2Flag,
      ...publicRow
    } = row;

    return res.json({ ok: true, news: withPublicNewsAuthor(publicRow) });
  } catch (error) {
    console.error("Failed to load public news item", error);
    return res.status(500).json({ ok: false, message: "Failed to load news" });
  }
});

app.get("/news-tournament-options", async (req, res) => {
  if (!req.user) {
    return res.status(401).json({ ok: false, message: "Unauthorized" });
  }
  if (!String(req.user?.player_id || "").trim() && Number(req.user?.admin) !== 1) {
    return res.status(403).json({ ok: false, message: "Current user is not linked to a profile." });
  }

  try {
    const rows = await dbAllAsync(
      `
        SELECT
          id,
          name,
          short_title,
          logo,
          NULLIF(trim(category), '') AS category
        FROM tournaments
        WHERE trim(COALESCE(id, '')) <> ''
        ORDER BY id COLLATE NOCASE ASC
      `
    );
    return res.json({ ok: true, tournaments: rows || [] });
  } catch (error) {
    console.error("Failed to load news tournament options", error);
    return res.status(500).json({ ok: false, message: "Failed to load tournament options" });
  }
});

app.get("/news-match-options", async (req, res) => {
  if (!req.user) {
    return res.status(401).json({ ok: false, message: "Unauthorized" });
  }

  try {
    const access = await getNewsEditorAccessForUser(req.user);
    if (!access.isAdmin && !access.profileId) {
      return res.status(403).json({ ok: false, message: "Current user is not linked to a profile." });
    }

    const requestedTournamentId = normalizeNullableText(req.query?.tournament_id ?? req.query?.tournament);
    const whereClauses = ["m.deleted_at IS NULL"];
    const params = [];

    if (requestedTournamentId) {
      whereClauses.push("upper(trim(COALESCE(m.tournament_id, ''))) = upper(trim(?))");
      params.push(requestedTournamentId);
    }

    if (!access.isAdmin && access.isNewsEditor && !access.hasGlobalAccess) {
      const tournamentIds = (Array.isArray(access.tournamentIds) ? access.tournamentIds : [])
        .map((item) => String(item || "").trim())
        .filter(Boolean);
      if (!tournamentIds.length) {
        return res.json({ ok: true, matches: [] });
      }
      const placeholders = tournamentIds.map(() => "?").join(", ");
      whereClauses.push(`lower(trim(COALESCE(m.tournament_id, ''))) IN (${placeholders})`);
      params.push(...tournamentIds.map((item) => item.toLowerCase()));
    }

    const rows = await dbAllAsync(
      `
        SELECT
          m.id,
          m.tournament_id,
          m.time_utc,
          m.round_name,
          m.round_short_name,
          m.match_short_name,
          m.stage,
          m."group" AS group_name,
          m.team_1,
          m.team_2,
          a1.flag AS team_1_flag,
          a2.flag AS team_2_flag
        FROM matches m
        LEFT JOIN associations a1
          ON upper(trim(COALESCE(a1.code, ''))) = upper(trim(COALESCE(m.team_1, '')))
        LEFT JOIN associations a2
          ON upper(trim(COALESCE(a2.code, ''))) = upper(trim(COALESCE(m.team_2, '')))
        WHERE ${whereClauses.join("\n          AND ")}
        ORDER BY
          CASE
            WHEN m.time_utc IS NULL OR trim(m.time_utc) = '' OR datetime(m.time_utc) IS NULL THEN 1
            ELSE 0
          END ASC,
          datetime(m.time_utc) DESC,
          m.id ASC
      `,
      params
    );

    return res.json({ ok: true, matches: rows || [] });
  } catch (error) {
    console.error("Failed to load news match options", error);
    return res.status(500).json({ ok: false, message: "Failed to load match options" });
  }
});

app.get("/news", async (req, res) => {
  if (!req.user) {
    return res.status(401).json({ ok: false, message: "Unauthorized" });
  }

  try {
    const access = await getNewsEditorAccessForUser(req.user);
    if (!access.isAdmin && !access.profileId) {
      return res.status(403).json({ ok: false, message: "Current user is not linked to a profile." });
    }
    const isProposalSubmitter = isNewsProposalSubmitter(access);

    const rows = await dbAllAsync(
      `
        SELECT
          n.id,
          COALESCE(n.is_proposal, 0) AS is_proposal,
          n.status,
          n.significance,
          n.media_type,
          n.category,
          n.association_id,
          n.tournament_id,
          n.match_id,
          n.associations,
          n.time_utc,
          n.image,
          n.title,
          n.short_title,
          n.short_description,
          n.description,
          n.created_by,
          n.updated_by,
          n.deleted_by,
          n.created_at,
          n.updated_at,
          n.deleted_at,
          a.name AS association_name,
          a.flag AS association_flag,
          COALESCE(t.short_title, t.name) AS tournament_name,
          t.logo AS tournament_logo
        FROM news n
        LEFT JOIN associations a
          ON upper(trim(COALESCE(NULLIF(a.code, ''), printf('ASSOCIATION_%s', a.rowid)))) = upper(trim(COALESCE(n.association_id, '')))
        LEFT JOIN tournaments t
          ON upper(trim(COALESCE(t.id, ''))) = upper(trim(COALESCE(n.tournament_id, '')))
        WHERE n.deleted_at IS NULL
        ORDER BY
          CASE
            WHEN n.time_utc IS NULL OR trim(n.time_utc) = '' THEN 1
            ELSE 0
          END ASC,
          datetime(n.time_utc) DESC,
          n.id DESC
      `
    );
    const newsItems = [];
    for (const row of rows || []) {
      const fullRow = await loadNewsById(row?.id);
      const isOwnEditableProposal = isOwnEditableNewsProposal(access, fullRow);
      if (fullRow && (isOwnEditableProposal || (!isProposalSubmitter && (await canManageNewsItem(access, fullRow))))) {
        newsItems.push(fullRow);
      }
    }
    return res.json({ ok: true, news: newsItems });
  } catch (error) {
    console.error("Failed to load news", error);
    return res.status(500).json({ ok: false, message: "Failed to load news" });
  }
});

app.post("/news", async (req, res) => {
  if (!req.user) {
    return res.status(401).json({ ok: false, message: "Unauthorized" });
  }

  try {
    const access = await getNewsEditorAccessForUser(req.user);
    if (!access.isAdmin && !access.profileId) {
      return res.status(403).json({ ok: false, message: "Current user is not linked to a profile." });
    }
    const isProposalSubmission = isNewsProposalSubmitter(access);

    const actorPlayerId = getActorPlayerId(req.user);
    const status = isProposalSubmission ? "Draft" : normalizeNewsStatus(req.body?.status);
    const requestedCategory = normalizeCategoryName(req.body?.category);
    const category = await resolveNewsCategory(requestedCategory);
    const categoryKind = await getNewsCategoryKind(category);
    let significance = isProposalSubmission ? "Regular" : normalizeNewsSignificance(req.body?.significance);
    if (categoryKind === "youtube") significance = "Regular";
    const mediaType = normalizeNewsMediaType(req.body?.media_type ?? req.body?.mediaType, significance);
    const associationId = categoryKind === "local"
      ? await resolveNewsAssociationValue(req.body?.association_id)
      : null;
    const localWebsiteId = categoryKind === "local_website"
      ? normalizePositiveInteger(req.body?.local_website_id ?? req.body?.localWebsiteId)
      : null;
    const tournamentId = categoryKind === "tournament"
      ? normalizeNullableText(req.body?.tournament_id)
      : null;
    const matchId = categoryKind === "tournament"
      ? normalizeNullableText(req.body?.match_id ?? req.body?.matchId)
      : null;
    const streamerValue = normalizeNullableText(req.body?.streamer_id ?? req.body?.streamerId);
    const streamerId = categoryKind === "youtube"
      ? normalizePositiveInteger(streamerValue)
      : null;
    const youtubeVideoValue = normalizeNullableText(req.body?.youtube_video_id ?? req.body?.youtubeVideoId);
    const youtubeVideoId = categoryKind === "youtube"
      ? normalizeYouTubeVideoId(youtubeVideoValue)
      : null;
    const associations = await resolveNewsAssociations(req.body?.associations);
    const timeUtc = normalizeNullableText(req.body?.time_utc);
    const image = normalizeNullableText(req.body?.image);
    const title = String(req.body?.title || "").trim();
    const shortTitle = String(req.body?.short_title || "").trim();
    const shortDescription = String(req.body?.short_description || "").trim();
    const description = String(req.body?.description || "").trim();

    if (!title) {
      return res.status(400).json({ ok: false, message: "title is required" });
    }
    if (title.length > 100) {
      return res.status(400).json({ ok: false, message: "title must be 100 characters or fewer" });
    }
    if (shortTitle.length > 40) {
      return res.status(400).json({ ok: false, message: "short_title must be 40 characters or fewer" });
    }
    if (shortDescription.length > 200) {
      return res.status(400).json({ ok: false, message: "short_description must be 200 characters or fewer" });
    }
    if (requestedCategory && !category) {
      return res.status(400).json({ ok: false, message: "category must reference an existing category" });
    }
    if (categoryKind === "local" && req.body?.association_id && !associationId) {
      return res.status(400).json({ ok: false, message: "association_id must reference an existing association" });
    }
    if (categoryKind === "local_website") {
      if (!localWebsiteId) {
        return res.status(400).json({ ok: false, message: "local_website_id is required for Local Website news" });
      }
      const localWebsiteRow = await loadLocalWebsiteById(localWebsiteId);
      if (!localWebsiteRow) {
        return res.status(400).json({ ok: false, message: "local_website_id must reference an existing local website" });
      }
    }
    if (categoryKind === "tournament" && tournamentId) {
      const tournamentRow = await dbGetAsync(
        `
          SELECT id
          FROM tournaments
          WHERE upper(trim(COALESCE(id, ''))) = upper(trim(?))
          LIMIT 1
        `,
        [tournamentId]
      );
      if (!tournamentRow) {
        return res.status(400).json({ ok: false, message: "tournament_id must reference an existing tournament" });
      }
    }
    if (categoryKind === "tournament" && matchId) {
      if (!tournamentId) {
        return res.status(400).json({ ok: false, message: "tournament_id is required when match_id is set" });
      }
      const matchRow = await loadNewsMatchMeta(matchId);
      if (!matchRow) {
        return res.status(400).json({ ok: false, message: "match_id must reference an existing match" });
      }
      if (String(matchRow.tournament_id || "").trim().toLowerCase() !== String(tournamentId || "").trim().toLowerCase()) {
        return res.status(400).json({ ok: false, message: "match_id must belong to the selected tournament" });
      }
    }
    if (categoryKind === "youtube") {
      if (streamerValue && !streamerId) {
        return res.status(400).json({ ok: false, message: "streamer_id must reference an existing active streamer" });
      }
      if (streamerId) {
        const streamerRow = await loadActiveStreamerById(streamerId);
        if (!streamerRow) {
          return res.status(400).json({ ok: false, message: "streamer_id must reference an existing active streamer" });
        }
      }
      if (!youtubeVideoValue) {
        return res.status(400).json({ ok: false, message: "youtube_video_id is required for YouTube news" });
      }
      if (!youtubeVideoId) {
        return res.status(400).json({ ok: false, message: "youtube_video_id must be a valid YouTube URL or video ID" });
      }
    }
    if (!isProposalSubmission) {
      const accessError = await validateNewsPayloadAccess(access, {
        significance,
        category,
        association_id: associationId,
        local_website_id: localWebsiteId,
        tournament_id: tournamentId,
        streamer_id: streamerId,
      });
      if (accessError) {
        return res.status(403).json({ ok: false, message: accessError });
      }
    }

    await dbRunAsync("BEGIN IMMEDIATE TRANSACTION");
    let insertResult = null;
    try {
      insertResult = await dbRunAsync(
        `
          INSERT INTO news (
            is_proposal,
            status,
            significance,
            media_type,
            category,
            association_id,
            tournament_id,
            match_id,
            local_website_id,
            streamer_id,
            youtube_video_id,
            associations,
            time_utc,
            image,
            title,
            short_title,
            short_description,
            description,
            created_by,
            updated_by,
            created_at,
            updated_at
          )
          VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
        `,
        [
          isProposalSubmission ? 1 : 0,
          status,
          significance,
          mediaType,
          category,
          associationId,
          tournamentId,
          matchId,
          localWebsiteId,
          streamerId,
          youtubeVideoId,
          JSON.stringify(associations),
          timeUtc,
          image,
          title,
          shortTitle || null,
          shortDescription || null,
          description || null,
          actorPlayerId,
          actorPlayerId,
        ]
      );
      await syncNewsImageables(insertResult?.lastID, {
        image,
        description,
        gallery_images: req.body?.gallery_images ?? req.body?.galleryImages ?? req.body?.gallery,
      });
      await dbRunAsync("COMMIT");
    } catch (dbError) {
      await dbRunAsync("ROLLBACK").catch(() => {});
      throw dbError;
    }

    const createdRow = await loadNewsById(insertResult?.lastID);
    return logAuditEvent(
      {
        ...getAuditActor(req.user),
        event_type: "news.created",
        entity_type: "news",
        action: "create",
        record_id: String(insertResult?.lastID || ""),
        changes: buildAuditCreationChanges(createdRow || {}, NEWS_AUDIT_FIELDS),
      },
      () => res.status(201).json({ ok: true, news: createdRow || null })
    );
  } catch (error) {
    console.error("Failed to create news", error);
    return res.status(500).json({ ok: false, message: "Failed to create news" });
  }
});

app.patch("/news/:id", async (req, res) => {
  if (!req.user) {
    return res.status(401).json({ ok: false, message: "Unauthorized" });
  }

  try {
    const access = await getNewsEditorAccessForUser(req.user);
    if (!access.isAdmin && !access.profileId) {
      return res.status(403).json({ ok: false, message: "Current user is not linked to a profile." });
    }
    const isProposalSubmitter = isNewsProposalSubmitter(access);

    const newsId = normalizePositiveInteger(req.params.id);
    const payloadId = normalizePositiveInteger(req.body?.id);
    const actorPlayerId = getActorPlayerId(req.user);
    if (!newsId) {
      return res.status(400).json({ ok: false, message: "Invalid news id" });
    }
    if (payloadId && payloadId !== newsId) {
      return res.status(400).json({ ok: false, message: "News id cannot be changed" });
    }

    const beforeRow = await loadNewsById(newsId);
    if (!beforeRow) {
      return res.status(404).json({ ok: false, message: "News not found" });
    }
    const isOwnEditableProposal = isOwnEditableNewsProposal(access, beforeRow);
    if (!isOwnEditableProposal && !(await canManageNewsItem(access, beforeRow))) {
      return res.status(403).json({
        ok: false,
        message: isProposalSubmitter
          ? "You can edit only your own draft news proposal."
          : "You can edit only news within your news editor access.",
      });
    }

    const status = isOwnEditableProposal ? "Draft" : normalizeNewsStatus(req.body?.status);
    const requestedCategory = normalizeCategoryName(req.body?.category);
    const category = await resolveNewsCategory(requestedCategory);
    const categoryKind = await getNewsCategoryKind(category);
    let significance = isOwnEditableProposal ? "Regular" : normalizeNewsSignificance(req.body?.significance);
    if (categoryKind === "youtube") significance = "Regular";
    const mediaType = normalizeNewsMediaType(req.body?.media_type ?? req.body?.mediaType, significance);
    const associationId = categoryKind === "local"
      ? await resolveNewsAssociationValue(req.body?.association_id)
      : null;
    const localWebsiteId = categoryKind === "local_website"
      ? normalizePositiveInteger(req.body?.local_website_id ?? req.body?.localWebsiteId)
      : null;
    const tournamentId = categoryKind === "tournament"
      ? normalizeNullableText(req.body?.tournament_id)
      : null;
    const matchId = categoryKind === "tournament"
      ? normalizeNullableText(req.body?.match_id ?? req.body?.matchId)
      : null;
    const streamerValue = normalizeNullableText(req.body?.streamer_id ?? req.body?.streamerId);
    const streamerId = categoryKind === "youtube"
      ? normalizePositiveInteger(streamerValue)
      : null;
    const youtubeVideoValue = normalizeNullableText(req.body?.youtube_video_id ?? req.body?.youtubeVideoId);
    const youtubeVideoId = categoryKind === "youtube"
      ? normalizeYouTubeVideoId(youtubeVideoValue)
      : null;
    const associations = await resolveNewsAssociations(req.body?.associations);
    const timeUtc = normalizeNullableText(req.body?.time_utc);
    const image = normalizeNullableText(req.body?.image);
    const title = String(req.body?.title || "").trim();
    const shortTitle = String(req.body?.short_title || "").trim();
    const shortDescription = String(req.body?.short_description || "").trim();
    const description = String(req.body?.description || "").trim();

    if (!title) {
      return res.status(400).json({ ok: false, message: "title is required" });
    }
    if (title.length > 100) {
      return res.status(400).json({ ok: false, message: "title must be 100 characters or fewer" });
    }
    if (shortTitle.length > 40) {
      return res.status(400).json({ ok: false, message: "short_title must be 40 characters or fewer" });
    }
    if (shortDescription.length > 200) {
      return res.status(400).json({ ok: false, message: "short_description must be 200 characters or fewer" });
    }
    if (requestedCategory && !category) {
      return res.status(400).json({ ok: false, message: "category must reference an existing category" });
    }
    if (categoryKind === "local" && req.body?.association_id && !associationId) {
      return res.status(400).json({ ok: false, message: "association_id must reference an existing association" });
    }
    if (categoryKind === "local_website") {
      if (!localWebsiteId) {
        return res.status(400).json({ ok: false, message: "local_website_id is required for Local Website news" });
      }
      const localWebsiteRow = await loadLocalWebsiteById(localWebsiteId);
      if (!localWebsiteRow) {
        return res.status(400).json({ ok: false, message: "local_website_id must reference an existing local website" });
      }
    }
    if (categoryKind === "tournament" && tournamentId) {
      const tournamentRow = await dbGetAsync(
        `
          SELECT id
          FROM tournaments
          WHERE upper(trim(COALESCE(id, ''))) = upper(trim(?))
          LIMIT 1
        `,
        [tournamentId]
      );
      if (!tournamentRow) {
        return res.status(400).json({ ok: false, message: "tournament_id must reference an existing tournament" });
      }
    }
    if (categoryKind === "tournament" && matchId) {
      if (!tournamentId) {
        return res.status(400).json({ ok: false, message: "tournament_id is required when match_id is set" });
      }
      const matchRow = await loadNewsMatchMeta(matchId);
      if (!matchRow) {
        return res.status(400).json({ ok: false, message: "match_id must reference an existing match" });
      }
      if (String(matchRow.tournament_id || "").trim().toLowerCase() !== String(tournamentId || "").trim().toLowerCase()) {
        return res.status(400).json({ ok: false, message: "match_id must belong to the selected tournament" });
      }
    }
    if (categoryKind === "youtube") {
      if (streamerValue && !streamerId) {
        return res.status(400).json({ ok: false, message: "streamer_id must reference an existing active streamer" });
      }
      if (streamerId) {
        const streamerRow = await loadActiveStreamerById(streamerId);
        if (!streamerRow) {
          return res.status(400).json({ ok: false, message: "streamer_id must reference an existing active streamer" });
        }
      }
      if (!youtubeVideoValue) {
        return res.status(400).json({ ok: false, message: "youtube_video_id is required for YouTube news" });
      }
      if (!youtubeVideoId) {
        return res.status(400).json({ ok: false, message: "youtube_video_id must be a valid YouTube URL or video ID" });
      }
    }
    if (!isOwnEditableProposal) {
      const accessError = await validateNewsPayloadAccess(access, {
        significance,
        category,
        association_id: associationId,
        local_website_id: localWebsiteId,
        tournament_id: tournamentId,
        streamer_id: streamerId,
      });
      if (accessError) {
        return res.status(403).json({ ok: false, message: accessError });
      }
    }

    await dbRunAsync("BEGIN IMMEDIATE TRANSACTION");
    try {
      await dbRunAsync(
        `
          UPDATE news
          SET
            status = ?,
            significance = ?,
            media_type = ?,
            category = ?,
            association_id = ?,
            tournament_id = ?,
            match_id = ?,
            local_website_id = ?,
            streamer_id = ?,
            youtube_video_id = ?,
            associations = ?,
            time_utc = ?,
            image = ?,
            title = ?,
            short_title = ?,
            short_description = ?,
            description = ?,
            updated_by = ?,
            updated_at = CURRENT_TIMESTAMP
          WHERE id = ?
        `,
        [
          status,
          significance,
          mediaType,
          category,
          associationId,
          tournamentId,
          matchId,
          localWebsiteId,
          streamerId,
          youtubeVideoId,
          JSON.stringify(associations),
          timeUtc,
          image,
          title,
          shortTitle || null,
          shortDescription || null,
          description || null,
          actorPlayerId,
          newsId,
        ]
      );
      await syncNewsImageables(newsId, {
        image,
        description,
        gallery_images: req.body?.gallery_images ?? req.body?.galleryImages ?? req.body?.gallery,
      });
      await dbRunAsync("COMMIT");
    } catch (dbError) {
      await dbRunAsync("ROLLBACK").catch(() => {});
      throw dbError;
    }

    const updatedRow = await loadNewsById(newsId);
    const changes = buildAuditChanges(beforeRow || {}, updatedRow || {}, NEWS_AUDIT_FIELDS);
    if (!Object.keys(changes).length) {
      return res.json({ ok: true, news: updatedRow || null });
    }

    return logAuditEvent(
      {
        ...getAuditActor(req.user),
        event_type: "news.updated",
        entity_type: "news",
        action: "update",
        record_id: String(newsId),
        changes,
      },
      () => res.json({ ok: true, news: updatedRow || null })
    );
  } catch (error) {
    console.error("Failed to update news", error);
    return res.status(500).json({ ok: false, message: "Failed to update news" });
  }
});

app.delete("/news/:id", async (req, res) => {
  if (!req.user) {
    return res.status(401).json({ ok: false, message: "Unauthorized" });
  }

  try {
    const access = await getNewsEditorAccessForUser(req.user);
    const isProposalSubmitter = isNewsProposalSubmitter(access);
    if (!access.isAdmin && !access.isNewsEditor && !isProposalSubmitter) {
      return sendNewsEditorAccessDenied(res);
    }

    const newsId = normalizePositiveInteger(req.params.id);
    if (!newsId) {
      return res.status(400).json({ ok: false, message: "Invalid news id" });
    }

    const beforeRow = await loadNewsById(newsId);
    if (!beforeRow) {
      return res.status(404).json({ ok: false, message: "News not found" });
    }
    const canClearOwnProposal = isOwnEditableNewsProposal(access, beforeRow);
    const canDeleteManagedNews = !isProposalSubmitter && await canManageNewsItem(access, beforeRow);
    if (!canClearOwnProposal && !canDeleteManagedNews) {
      return res.status(403).json({
        ok: false,
        message: isProposalSubmitter
          ? "You can clear only your own draft proposal."
          : "You can delete only news within your news editor access.",
      });
    }

    const actorPlayerId = getActorPlayerId(req.user);
    const updateResult = await dbRunAsync(
      `
        UPDATE news
        SET
          deleted_at = CURRENT_TIMESTAMP,
          deleted_by = ?,
          updated_by = ?,
          updated_at = CURRENT_TIMESTAMP
        WHERE id = ?
          AND deleted_at IS NULL
      `,
      [actorPlayerId, actorPlayerId, newsId]
    );
    if (!updateResult || updateResult.changes === 0) {
      return res.status(404).json({ ok: false, message: "News not found" });
    }

    return logAuditEvent(
      {
        ...getAuditActor(req.user),
        event_type: "news.deleted",
        entity_type: "news",
        action: "delete",
        record_id: String(newsId),
        changes: buildAuditDeletionChanges(beforeRow || {}, NEWS_AUDIT_FIELDS),
        metadata: { soft_delete: true },
      },
      () => res.json({ ok: true })
    );
  } catch (error) {
    console.error("Failed to delete news", error);
    return res.status(500).json({ ok: false, message: "Failed to delete news" });
  }
});

app.post("/news-editors", requireAdmin, async (req, res) => {
  try {
    const actorPlayerId = getActorPlayerId(req.user);
    const profileId = String(req.body?.profile_id || "").trim();
    const accessType = normalizeNewsEditorAccessType(req.body?.access_type);
    const tournamentIdRaw = String(req.body?.tournament_id || "").trim();
    const countryIdRaw = String(req.body?.country_id || "").trim();
    let localWebsiteId = normalizePositiveInteger(req.body?.local_website_id ?? req.body?.localWebsiteId);
    let streamerId = normalizePositiveInteger(req.body?.streamer_id ?? req.body?.streamerId);

    if (!profileId) {
      return res.status(400).json({ ok: false, message: "profile_id is required" });
    }
    if (!accessType) {
      return res.status(400).json({ ok: false, message: "access_type must be local, local_website, tournament, global or youtube" });
    }

    const profileRow = await dbGetAsync(
      `
        SELECT id
        FROM profiles
        WHERE trim(COALESCE(id, '')) = trim(?)
          AND deleted_at IS NULL
        LIMIT 1
      `,
      [profileId]
    );
    if (!profileRow) {
      return res.status(400).json({ ok: false, message: "profile_id must reference an existing active profile" });
    }

    let tournamentId = null;
    let countryId = null;
    if (accessType === NEWS_EDITOR_ACCESS_TYPES.LOCAL) {
      localWebsiteId = null;
      streamerId = null;
      countryId = await resolveAssociationId(countryIdRaw);
      if (!countryId) {
        return res.status(400).json({ ok: false, message: "country_id is required for local access" });
      }
    } else if (accessType === NEWS_EDITOR_ACCESS_TYPES.LOCAL_WEBSITE) {
      streamerId = null;
      if (!localWebsiteId) {
        return res.status(400).json({ ok: false, message: "local_website_id is required for Local Website access" });
      }
      const localWebsiteRow = await loadLocalWebsiteById(localWebsiteId);
      if (!localWebsiteRow) {
        return res.status(400).json({ ok: false, message: "local_website_id must reference an existing local website" });
      }
    } else if (accessType === NEWS_EDITOR_ACCESS_TYPES.TOURNAMENT) {
      localWebsiteId = null;
      streamerId = null;
      tournamentId = normalizeNullableText(tournamentIdRaw);
      if (!tournamentId) {
        return res.status(400).json({ ok: false, message: "tournament_id is required for tournament access" });
      }
      const tournamentRow = await dbGetAsync(
        `
          SELECT id
          FROM tournaments
          WHERE upper(trim(COALESCE(id, ''))) = upper(trim(?))
          LIMIT 1
        `,
        [tournamentId]
      );
      if (!tournamentRow) {
        return res.status(400).json({ ok: false, message: "tournament_id must reference an existing tournament" });
      }
    } else if (accessType === NEWS_EDITOR_ACCESS_TYPES.YOUTUBE) {
      localWebsiteId = null;
      if (!streamerId) {
        return res.status(400).json({ ok: false, message: "streamer_id is required for YouTube access" });
      }
      const streamerRow = await dbGetAsync(
        `
          SELECT id, profile_id
          FROM streamers
          WHERE id = ?
            AND deleted_at IS NULL
          LIMIT 1
        `,
        [streamerId]
      );
      if (!streamerRow) {
        return res.status(400).json({ ok: false, message: "streamer_id must reference an existing active streamer" });
      }
      if (String(streamerRow.profile_id || "").trim() !== profileId) {
        return res.status(400).json({ ok: false, message: "profile_id must match the selected streamer's profile_id" });
      }
    } else {
      localWebsiteId = null;
      streamerId = null;
    }

    const duplicateAutoFilter = accessType === NEWS_EDITOR_ACCESS_TYPES.YOUTUBE
      ? ""
      : "AND COALESCE(is_captain, 0) = 0 AND COALESCE(is_streamer, 0) = 0";
    const duplicateRow = await dbGetAsync(
      `
        SELECT id
        FROM news_editors
        WHERE trim(COALESCE(profile_id, '')) = trim(?)
          AND access_type = ?
          AND trim(COALESCE(tournament_id, '')) = trim(COALESCE(?, ''))
          AND trim(COALESCE(country_id, '')) = trim(COALESCE(?, ''))
          AND COALESCE(local_website_id, 0) = COALESCE(?, 0)
          AND COALESCE(streamer_id, 0) = COALESCE(?, 0)
          ${duplicateAutoFilter}
        LIMIT 1
      `,
      [profileId, accessType, tournamentId, countryId, localWebsiteId, streamerId]
    );
    if (duplicateRow) {
      return res.status(409).json({ ok: false, message: "This news editor access already exists" });
    }

    const insertResult = await dbRunAsync(
      `
        INSERT INTO news_editors (
          profile_id,
          access_type,
          tournament_id,
          country_id,
          local_website_id,
          streamer_id,
          is_captain,
          is_streamer,
          created_by,
          updated_by,
          created_at,
          updated_at
        )
        VALUES (?, ?, ?, ?, ?, ?, 0, 0, ?, ?, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
      `,
      [profileId, accessType, tournamentId, countryId, localWebsiteId, streamerId, actorPlayerId, actorPlayerId]
    );

    const createdRow = await loadNewsEditorById(insertResult?.lastID);
    return logAuditEvent(
      {
        ...getAuditActor(req.user),
        event_type: "news_editor.created",
        entity_type: "news_editor",
        action: "create",
        record_id: String(insertResult?.lastID || ""),
        changes: buildAuditCreationChanges(createdRow || {}, NEWS_EDITOR_AUDIT_FIELDS),
      },
      () => res.status(201).json({ ok: true, news_editor: createdRow || null })
    );
  } catch (error) {
    if (String(error?.message || "").includes("UNIQUE")) {
      return res.status(409).json({ ok: false, message: "This news editor access already exists" });
    }
    console.error("Failed to create news editor", error);
    return res.status(500).json({ ok: false, message: "Failed to create news editor" });
  }
});

app.patch("/news-editors/:id", requireAdmin, async (req, res) => {
  try {
    const newsEditorId = normalizePositiveInteger(req.params.id);
    const payloadId = normalizePositiveInteger(req.body?.id);
    const actorPlayerId = getActorPlayerId(req.user);
    const profileId = String(req.body?.profile_id || "").trim();
    const accessType = normalizeNewsEditorAccessType(req.body?.access_type);
    const tournamentIdRaw = String(req.body?.tournament_id || "").trim();
    const countryIdRaw = String(req.body?.country_id || "").trim();
    let localWebsiteId = normalizePositiveInteger(req.body?.local_website_id ?? req.body?.localWebsiteId);
    let streamerId = normalizePositiveInteger(req.body?.streamer_id ?? req.body?.streamerId);

    if (!newsEditorId) {
      return res.status(400).json({ ok: false, message: "Invalid news editor id" });
    }
    if (payloadId && payloadId !== newsEditorId) {
      return res.status(400).json({ ok: false, message: "News editor id cannot be changed" });
    }
    if (!profileId) {
      return res.status(400).json({ ok: false, message: "profile_id is required" });
    }
    if (!accessType) {
      return res.status(400).json({ ok: false, message: "access_type must be local, local_website, tournament, global or youtube" });
    }

    const beforeRow = await loadNewsEditorById(newsEditorId);
    if (!beforeRow) {
      return res.status(404).json({ ok: false, message: "News editor not found" });
    }
    if (Number(beforeRow.is_captain) === 1) {
      return res.status(403).json({ ok: false, message: "Captain news editor access is managed automatically" });
    }
    if (Number(beforeRow.is_streamer) === 1) {
      return res.status(403).json({ ok: false, message: "Streamer news editor access is managed automatically" });
    }

    const profileRow = await dbGetAsync(
      `
        SELECT id
        FROM profiles
        WHERE trim(COALESCE(id, '')) = trim(?)
          AND deleted_at IS NULL
        LIMIT 1
      `,
      [profileId]
    );
    if (!profileRow) {
      return res.status(400).json({ ok: false, message: "profile_id must reference an existing active profile" });
    }

    let tournamentId = null;
    let countryId = null;
    if (accessType === NEWS_EDITOR_ACCESS_TYPES.LOCAL) {
      localWebsiteId = null;
      streamerId = null;
      countryId = await resolveAssociationId(countryIdRaw);
      if (!countryId) {
        return res.status(400).json({ ok: false, message: "country_id is required for local access" });
      }
    } else if (accessType === NEWS_EDITOR_ACCESS_TYPES.LOCAL_WEBSITE) {
      streamerId = null;
      if (!localWebsiteId) {
        return res.status(400).json({ ok: false, message: "local_website_id is required for Local Website access" });
      }
      const localWebsiteRow = await loadLocalWebsiteById(localWebsiteId);
      if (!localWebsiteRow) {
        return res.status(400).json({ ok: false, message: "local_website_id must reference an existing local website" });
      }
    } else if (accessType === NEWS_EDITOR_ACCESS_TYPES.TOURNAMENT) {
      localWebsiteId = null;
      streamerId = null;
      tournamentId = normalizeNullableText(tournamentIdRaw);
      if (!tournamentId) {
        return res.status(400).json({ ok: false, message: "tournament_id is required for tournament access" });
      }
      const tournamentRow = await dbGetAsync(
        `
          SELECT id
          FROM tournaments
          WHERE upper(trim(COALESCE(id, ''))) = upper(trim(?))
          LIMIT 1
        `,
        [tournamentId]
      );
      if (!tournamentRow) {
        return res.status(400).json({ ok: false, message: "tournament_id must reference an existing tournament" });
      }
    } else if (accessType === NEWS_EDITOR_ACCESS_TYPES.YOUTUBE) {
      localWebsiteId = null;
      if (!streamerId) {
        return res.status(400).json({ ok: false, message: "streamer_id is required for YouTube access" });
      }
      const streamerRow = await dbGetAsync(
        `
          SELECT id, profile_id
          FROM streamers
          WHERE id = ?
            AND deleted_at IS NULL
          LIMIT 1
        `,
        [streamerId]
      );
      if (!streamerRow) {
        return res.status(400).json({ ok: false, message: "streamer_id must reference an existing active streamer" });
      }
      if (String(streamerRow.profile_id || "").trim() !== profileId) {
        return res.status(400).json({ ok: false, message: "profile_id must match the selected streamer's profile_id" });
      }
    } else {
      localWebsiteId = null;
      streamerId = null;
    }

    const duplicateAutoFilter = accessType === NEWS_EDITOR_ACCESS_TYPES.YOUTUBE
      ? ""
      : "AND COALESCE(is_captain, 0) = 0 AND COALESCE(is_streamer, 0) = 0";
    const duplicateRow = await dbGetAsync(
      `
        SELECT id
        FROM news_editors
        WHERE trim(COALESCE(profile_id, '')) = trim(?)
          AND access_type = ?
          AND trim(COALESCE(tournament_id, '')) = trim(COALESCE(?, ''))
          AND trim(COALESCE(country_id, '')) = trim(COALESCE(?, ''))
          AND COALESCE(local_website_id, 0) = COALESCE(?, 0)
          AND COALESCE(streamer_id, 0) = COALESCE(?, 0)
          ${duplicateAutoFilter}
          AND id <> ?
        LIMIT 1
      `,
      [profileId, accessType, tournamentId, countryId, localWebsiteId, streamerId, newsEditorId]
    );
    if (duplicateRow) {
      return res.status(409).json({ ok: false, message: "This news editor access already exists" });
    }

    await dbRunAsync(
      `
        UPDATE news_editors
        SET
          profile_id = ?,
          access_type = ?,
          tournament_id = ?,
          country_id = ?,
          local_website_id = ?,
          streamer_id = ?,
          updated_by = ?,
          updated_at = CURRENT_TIMESTAMP
        WHERE id = ?
          AND COALESCE(is_captain, 0) = 0
          AND COALESCE(is_streamer, 0) = 0
      `,
      [profileId, accessType, tournamentId, countryId, localWebsiteId, streamerId, actorPlayerId, newsEditorId]
    );

    const updatedRow = await loadNewsEditorById(newsEditorId);
    const changes = buildAuditChanges(beforeRow || {}, updatedRow || {}, NEWS_EDITOR_AUDIT_FIELDS);
    if (!Object.keys(changes).length) {
      return res.json({ ok: true, news_editor: updatedRow || null });
    }

    return logAuditEvent(
      {
        ...getAuditActor(req.user),
        event_type: "news_editor.updated",
        entity_type: "news_editor",
        action: "update",
        record_id: String(newsEditorId),
        changes,
      },
      () => res.json({ ok: true, news_editor: updatedRow || null })
    );
  } catch (error) {
    if (String(error?.message || "").includes("UNIQUE")) {
      return res.status(409).json({ ok: false, message: "This news editor access already exists" });
    }
    console.error("Failed to update news editor", error);
    return res.status(500).json({ ok: false, message: "Failed to update news editor" });
  }
});

app.delete("/news-editors/:id", requireAdmin, async (req, res) => {
  try {
    const newsEditorId = normalizePositiveInteger(req.params.id);
    if (!newsEditorId) {
      return res.status(400).json({ ok: false, message: "Invalid news editor id" });
    }

    const beforeRow = await loadNewsEditorById(newsEditorId);
    if (!beforeRow) {
      return res.status(404).json({ ok: false, message: "News editor not found" });
    }
    if (Number(beforeRow.is_captain) === 1) {
      return res.status(403).json({ ok: false, message: "Captain news editor access is managed automatically" });
    }
    if (Number(beforeRow.is_streamer) === 1) {
      return res.status(403).json({ ok: false, message: "Streamer news editor access is managed automatically" });
    }

    await dbRunAsync(
      `
        DELETE FROM news_editors
        WHERE id = ?
          AND COALESCE(is_captain, 0) = 0
          AND COALESCE(is_streamer, 0) = 0
      `,
      [newsEditorId]
    );

    return logAuditEvent(
      {
        ...getAuditActor(req.user),
        event_type: "news_editor.deleted",
        entity_type: "news_editor",
        action: "delete",
        record_id: String(newsEditorId),
        changes: buildAuditDeletionChanges(beforeRow || {}, NEWS_EDITOR_AUDIT_FIELDS),
      },
      () => res.json({ ok: true })
    );
  } catch (error) {
    console.error("Failed to delete news editor", error);
    return res.status(500).json({ ok: false, message: "Failed to delete news editor" });
  }
});

app.get("/streams", (req, res, next) => {
  if (!req.user) {
    return res.status(401).json({ ok: false, message: "Unauthorized" });
  }

  const isAdmin = Number(req.user.admin) === 1;
  const linkedPlayerId = String(req.user.player_id || "").trim();
  const streamIdFilter = normalizePositiveInteger(req.query?.id);
  const sectionFilter = String(req.query?.section || "").trim().toLowerCase();
  const rawPageSize = normalizePositiveInteger(req.query?.page_size);
  const pageSize = [10, 20, 50].includes(rawPageSize) ? rawPageSize : 10;
  const requestedPage = normalizePositiveInteger(req.query?.page) || 1;
  const rawTodayStart = String(req.query?.today_start || "").trim();
  const todayStartMs = Date.parse(rawTodayStart);
  const now = new Date();
  const todayStart = Number.isFinite(todayStartMs)
    ? new Date(todayStartMs).toISOString()
    : new Date(now.getFullYear(), now.getMonth(), now.getDate()).toISOString();

  const continueWithStreamer = (streamerRow) => {
    if (!isAdmin && !streamerRow) {
      return res.status(403).json({ ok: false, message: "This section is available only to users added to streamers." });
    }

    const params = [];
    let whereSql = "WHERE s.deleted_at IS NULL";
    if (!isAdmin) {
      whereSql += " AND s.streamer_id = ?";
      params.push(streamerRow.id);
    }
    if (streamIdFilter) {
      whereSql += " AND s.id = ?";
      params.push(streamIdFilter);
    }
    if (sectionFilter === "ongoing" || sectionFilter === "finished") {
      whereSql += `
        AND (
          (s.entity_type = 'match' AND m.id IS NOT NULL)
          OR (s.entity_type = 'duel' AND d.id IS NOT NULL)
        )
      `;
      if (sectionFilter === "finished") {
        whereSql += " AND trim(COALESCE(m.time_utc, d.time_utc, '')) <> '' AND datetime(COALESCE(m.time_utc, d.time_utc)) < datetime(?)";
        params.push(todayStart);
      } else {
        whereSql += `
          AND (
            trim(COALESCE(m.time_utc, d.time_utc, '')) = ''
            OR datetime(COALESCE(m.time_utc, d.time_utc)) IS NULL
            OR datetime(COALESCE(m.time_utc, d.time_utc)) >= datetime(?)
          )
        `;
        params.push(todayStart);
      }
    }

    const orderSql = sectionFilter === "ongoing"
      ? "ORDER BY datetime(COALESCE(m.time_utc, d.time_utc, s.created_at)) ASC, s.id ASC"
      : "ORDER BY datetime(COALESCE(m.time_utc, d.time_utc, s.created_at)) DESC, s.id DESC";
    const shouldPaginate = !streamIdFilter && sectionFilter === "finished";
    const selectStreams = (paginationPayload = null) => {
      const selectParams = params.slice();
      let limitSql = "";
      if (paginationPayload) {
        limitSql = "LIMIT ? OFFSET ?";
        selectParams.push(pageSize, (paginationPayload.finished.page - 1) * pageSize);
      }

      return db.all(
        `
          SELECT
            s.id,
            s.entity_type,
            s.entity_id,
            s.streamer_id,
            s.link,
            s.created_at,
            s.updated_at,
            sr.name AS streamer_name,
            COALESCE(NULLIF(trim(sr.short_name), ''), sr.name) AS streamer_short_name,
            sr.avatar AS streamer_avatar,
            sr.scoreboard_style AS streamer_scoreboard_style,
            sr.profile_id AS streamer_profile_id,
            COALESCE(m.id, d.id) AS match_id,
            m.id AS team_match_id,
            d.id AS duel_id,
            m.tournament_id,
            COALESCE(t.logo, dt.logo) AS tournament_logo,
            d.challenge_period_id,
            cp.name AS challenge_period_name,
            cp.logo AS challenge_period_logo,
            COALESCE(m.time_utc, d.time_utc) AS time_utc,
            m.team_1,
            m.team_2,
            COALESCE(NULLIF(trim(p1.bga_nickname), ''), trim(d.player_1_id)) AS player_1_name,
            d.player_1_id,
            p1.avatar AS player_1_avatar,
            COALESCE(NULLIF(trim(t1.flag), ''), NULLIF(trim(t1.logo), ''), NULLIF(trim(a1.flag), '')) AS player_1_association_flag,
            COALESCE(NULLIF(trim(p2.bga_nickname), ''), trim(d.player_2_id)) AS player_2_name,
            d.player_2_id,
            p2.avatar AS player_2_avatar,
            COALESCE(NULLIF(trim(t2.flag), ''), NULLIF(trim(t2.logo), ''), NULLIF(trim(a2.flag), '')) AS player_2_association_flag,
            d.duel_format,
            m.status AS match_status
          FROM streams s
          INNER JOIN streamers sr
            ON sr.id = s.streamer_id
           AND sr.deleted_at IS NULL
          LEFT JOIN matches m
            ON s.entity_type = 'match'
           AND m.id = s.entity_id
           AND m.deleted_at IS NULL
          LEFT JOIN tournaments t
            ON upper(trim(COALESCE(t.id, ''))) = upper(trim(COALESCE(m.tournament_id, '')))
          LEFT JOIN duels d
            ON s.entity_type = 'duel'
           AND d.id = s.entity_id
           AND d.deleted_at IS NULL
          LEFT JOIN tournaments dt
            ON upper(trim(COALESCE(dt.id, ''))) = upper(trim(COALESCE(d.tournament_id, '')))
          LEFT JOIN challenge_periods cp
            ON trim(COALESCE(cp.id, '')) = trim(COALESCE(d.challenge_period_id, ''))
          LEFT JOIN profiles p1
            ON trim(COALESCE(p1.id, '')) = trim(COALESCE(d.player_1_id, ''))
          LEFT JOIN profiles p2
            ON trim(COALESCE(p2.id, '')) = trim(COALESCE(d.player_2_id, ''))
          LEFT JOIN associations a1
            ON upper(trim(COALESCE(a1.code, ''))) = upper(trim(COALESCE(p1.association, '')))
            OR lower(trim(COALESCE(a1.name, ''))) = lower(trim(COALESCE(p1.association, '')))
          LEFT JOIN associations a2
            ON upper(trim(COALESCE(a2.code, ''))) = upper(trim(COALESCE(p2.association, '')))
            OR lower(trim(COALESCE(a2.name, ''))) = lower(trim(COALESCE(p2.association, '')))
          LEFT JOIN teams t1
            ON upper(trim(COALESCE(t1.id, ''))) = upper(trim(COALESCE(p1.association, '')))
            OR lower(trim(COALESCE(t1.name, ''))) = lower(trim(COALESCE(p1.association, '')))
          LEFT JOIN teams t2
            ON upper(trim(COALESCE(t2.id, ''))) = upper(trim(COALESCE(p2.association, '')))
            OR lower(trim(COALESCE(t2.name, ''))) = lower(trim(COALESCE(p2.association, '')))
          ${whereSql}
          ${orderSql}
          ${limitSql}
        `,
        selectParams,
        (err, rows) => {
          if (err) return next(err);
          const payload = { ok: true, streams: rows || [] };
          if (paginationPayload) payload.pagination = paginationPayload;
          return res.json(payload);
        }
      );
    };

    if (!shouldPaginate) {
      return selectStreams(null);
    }

    return db.get(
      `
        SELECT COUNT(*) AS total
        FROM streams s
        INNER JOIN streamers sr
          ON sr.id = s.streamer_id
         AND sr.deleted_at IS NULL
        LEFT JOIN matches m
          ON s.entity_type = 'match'
         AND m.id = s.entity_id
         AND m.deleted_at IS NULL
        LEFT JOIN duels d
          ON s.entity_type = 'duel'
         AND d.id = s.entity_id
         AND d.deleted_at IS NULL
        ${whereSql}
      `,
      params,
      (countErr, countRow) => {
        if (countErr) return next(countErr);
        const total = Number(countRow?.total) || 0;
        const totalPages = Math.max(1, Math.ceil(total / pageSize));
        const page = Math.min(Math.max(1, requestedPage), totalPages);
        return selectStreams({
          finished: {
            page,
            page_size: pageSize,
            total,
            total_pages: totalPages,
          },
        });
      }
    );
  };

  if (isAdmin) return continueWithStreamer(null);
  return getUserStreamerByProfileId(linkedPlayerId, (streamerErr, streamerRow) => {
    if (streamerErr) return next(streamerErr);
    return continueWithStreamer(streamerRow || null);
  });
});

app.post("/streams", (req, res, next) => {
  if (!req.user) {
    return res.status(401).json({ ok: false, message: "Unauthorized" });
  }

  const isAdmin = Number(req.user.admin) === 1;
  const linkedPlayerId = String(req.user.player_id || "").trim();
  const entityType = normalizeStreamEntityType(req.body?.entity_type);
  const link = String(req.body?.link || "").trim();
  const entityIds = Array.from(new Set(
    (Array.isArray(req.body?.entity_ids) ? req.body.entity_ids : [req.body?.entity_id])
      .map((value) => String(value || "").trim())
      .filter(Boolean)
  ));

  if (!entityType) {
    return res.status(400).json({ ok: false, message: "entity_type must be match/matches or duel/duels" });
  }
  if (!link) {
    return res.status(400).json({ ok: false, message: "link is required" });
  }
  if (!entityIds.length) {
    return res.status(400).json({ ok: false, message: "At least one entity_id is required" });
  }

  const continueWithStreamer = (streamerRow) => {
    if (!streamerRow) {
      return res.status(403).json({ ok: false, message: "Current user is not linked to a streamer." });
    }

    const validateOne = (index) => {
      if (index >= entityIds.length) {
        const placeholders = entityIds.map(() => "?").join(", ");
        return db.all(
          `
            SELECT entity_id
            FROM streams
            WHERE deleted_at IS NULL
              AND streamer_id = ?
              AND entity_type = ?
              AND entity_id IN (${placeholders})
          `,
          [streamerRow.id, entityType, ...entityIds],
          (dupErr, rows) => {
            if (dupErr) return next(dupErr);
            const duplicates = new Set((rows || []).map((row) => String(row?.entity_id || "").trim()).filter(Boolean));
            if (duplicates.size) {
              return res.status(409).json({
                ok: false,
                message: "One or more selected matches already have a stream for this streamer.",
              });
            }

            db.run("BEGIN TRANSACTION", (beginErr) => {
              if (beginErr) return next(beginErr);
              const insertedIds = [];

              const rollback = (statusCode, message) => {
                db.run("ROLLBACK", () => {
                  res.status(statusCode).json({ ok: false, message });
                });
              };

              const insertOne = (insertIndex) => {
                if (insertIndex >= entityIds.length) {
                  return db.run("COMMIT", (commitErr) => {
                    if (commitErr) return rollback(500, "Failed to save streams.");
                    if (!insertedIds.length) return res.status(201).json({ ok: true, streams: [] });
                    const resultPlaceholders = insertedIds.map(() => "?").join(", ");
                    return db.all(
                      `
                        SELECT
                          s.id,
                          s.entity_type,
                          s.entity_id,
                          s.streamer_id,
                          s.link,
                          s.created_at,
                          s.updated_at,
                          sr.name AS streamer_name,
                          COALESCE(NULLIF(trim(sr.short_name), ''), sr.name) AS streamer_short_name,
                          sr.avatar AS streamer_avatar,
                          sr.scoreboard_style AS streamer_scoreboard_style,
                          sr.profile_id AS streamer_profile_id,
                          m.id AS match_id,
                          m.tournament_id,
                          m.time_utc,
                          m.team_1,
                          m.team_2,
                          m.status AS match_status
                        FROM streams s
                        INNER JOIN streamers sr
                          ON sr.id = s.streamer_id
                         AND sr.deleted_at IS NULL
                        LEFT JOIN matches m
                          ON s.entity_type = 'match'
                         AND m.id = s.entity_id
                         AND m.deleted_at IS NULL
                        WHERE s.id IN (${resultPlaceholders})
                        ORDER BY s.id ASC
                      `,
                      insertedIds,
                      (selectErr, rows) => {
                        if (selectErr) return next(selectErr);
                        return res.status(201).json({ ok: true, streams: rows || [] });
                      }
                    );
                  });
                }

                return db.run(
                  `
                    INSERT INTO streams (
                      entity_type,
                      entity_id,
                      streamer_id,
                      link,
                      created_at,
                      updated_at
                    )
                    VALUES (?, ?, ?, ?, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
                  `,
                  [entityType, entityIds[insertIndex], streamerRow.id, link],
                  function onInsert(insertErr) {
                    if (insertErr) return rollback(500, "Failed to create stream.");
                    insertedIds.push(this.lastID);
                    return insertOne(insertIndex + 1);
                  }
                );
              };

              return insertOne(0);
            });
          }
        );
      }

      return validateStreamMatchEntity(entityType, entityIds[index], (validateErr, isValid) => {
        if (validateErr) return next(validateErr);
        if (!isValid) {
          return res.status(400).json({ ok: false, message: `Invalid entity_id: ${entityIds[index]}` });
        }
        return validateOne(index + 1);
      });
    };

    return validateOne(0);
  };

  if (isAdmin) {
    const requestedStreamerId = normalizePositiveInteger(req.body?.streamer_id);
    if (requestedStreamerId) {
      return db.get(
        "SELECT id, name, short_name, avatar, profile_id FROM streamers WHERE id = ? AND deleted_at IS NULL LIMIT 1",
        [requestedStreamerId],
        (streamerErr, streamerRow) => {
          if (streamerErr) return next(streamerErr);
          return continueWithStreamer(streamerRow || null);
        }
      );
    }
  }

  return getUserStreamerByProfileId(linkedPlayerId, (streamerErr, streamerRow) => {
    if (streamerErr) return next(streamerErr);
    return continueWithStreamer(streamerRow || null);
  });
});

app.patch("/streams/:id", (req, res, next) => {
  if (!req.user) {
    return res.status(401).json({ ok: false, message: "Unauthorized" });
  }

  const streamId = normalizePositiveInteger(req.params.id);
  const payloadId = normalizePositiveInteger(req.body?.id);
  const link = String(req.body?.link || "").trim();

  if (!streamId) {
    return res.status(400).json({ ok: false, message: "Invalid stream id" });
  }
  if (payloadId && payloadId !== streamId) {
    return res.status(400).json({ ok: false, message: "Stream id cannot be changed" });
  }
  if (!link) {
    return res.status(400).json({ ok: false, message: "link is required" });
  }

  return getStreamById(streamId, (streamErr, streamRow) => {
    if (streamErr) return next(streamErr);
    if (!streamRow) {
      return res.status(404).json({ ok: false, message: "Stream not found" });
    }
    if (!canManageStreamRow(streamRow, req.user)) {
      return res.status(403).json({ ok: false, message: "Forbidden" });
    }

    return db.run(
      `
        UPDATE streams
        SET
          link = ?,
          updated_at = CURRENT_TIMESTAMP
        WHERE id = ?
          AND deleted_at IS NULL
      `,
      [link, streamId],
      function onUpdate(updateErr) {
        if (updateErr) return next(updateErr);
        if (!this || this.changes === 0) {
          return res.status(404).json({ ok: false, message: "Stream not found" });
        }
        return getStreamById(streamId, (selectErr, updatedRow) => {
          if (selectErr) return next(selectErr);
          return res.json({ ok: true, stream: updatedRow || null });
        });
      }
    );
  });
});

app.delete("/streams/:id", (req, res, next) => {
  if (!req.user) {
    return res.status(401).json({ ok: false, message: "Unauthorized" });
  }

  const streamId = normalizePositiveInteger(req.params.id);
  if (!streamId) {
    return res.status(400).json({ ok: false, message: "Invalid stream id" });
  }

  return getStreamById(streamId, (streamErr, streamRow) => {
    if (streamErr) return next(streamErr);
    if (!streamRow) {
      return res.status(404).json({ ok: false, message: "Stream not found" });
    }
    if (!canManageStreamRow(streamRow, req.user)) {
      return res.status(403).json({ ok: false, message: "Forbidden" });
    }

    return db.run(
      `
        UPDATE streams
        SET
          deleted_at = CURRENT_TIMESTAMP,
          updated_at = CURRENT_TIMESTAMP
        WHERE id = ?
          AND deleted_at IS NULL
      `,
      [streamId],
      function onDelete(deleteErr) {
        if (deleteErr) return next(deleteErr);
        if (!this || this.changes === 0) {
          return res.status(404).json({ ok: false, message: "Stream not found" });
        }
        return res.json({ ok: true });
      }
    );
  });
});

app.get("/games", requireAdmin, (_req, res, next) => {
  db.all(
    `
      SELECT
        id,
        duel_id,
        bga_table_id,
        game_number,
        player_1_score,
        player_2_score,
        player_1_rank,
        player_2_rank,
        player_1_clock,
        player_2_clock,
        status
      FROM games
      ORDER BY duel_id COLLATE NOCASE ASC, game_number ASC, id ASC
    `,
    (err, rows) => {
      if (err) return next(err);
      return res.json({ ok: true, games: rows || [] });
    }
  );
});

app.post("/games", requireAdmin, (req, res) => {
  const id = normalizeNullableText(req.body?.id);
  const duelId = normalizeNullableText(req.body?.duel_id);
  const bgaTableId = normalizeNullableText(req.body?.bga_table_id);
  const gameNumber = normalizePositiveInteger(req.body?.game_number);
  const player1Score = normalizeIntegerOrNull(req.body?.player_1_score);
  const player2Score = normalizeIntegerOrNull(req.body?.player_2_score);
  const player1Rank = normalizePositiveInteger(req.body?.player_1_rank);
  const player2Rank = normalizePositiveInteger(req.body?.player_2_rank);
  const player1Clock = normalizeIntegerOrNull(req.body?.player_1_clock);
  const player2Clock = normalizeIntegerOrNull(req.body?.player_2_clock);
  const status = normalizeNullableText(req.body?.status);

  if (!id) {
    return res.status(400).json({ ok: false, message: "id is required" });
  }
  if (!duelId) {
    return res.status(400).json({ ok: false, message: "duel_id is required" });
  }
  if (!gameNumber) {
    return res.status(400).json({ ok: false, message: "game_number must be a positive integer" });
  }
  if (hasNonEmptyValue(req.body?.player_1_score) && player1Score === null) {
    return res.status(400).json({ ok: false, message: "player_1_score must be an integer" });
  }
  if (hasNonEmptyValue(req.body?.player_2_score) && player2Score === null) {
    return res.status(400).json({ ok: false, message: "player_2_score must be an integer" });
  }
  if (hasNonEmptyValue(req.body?.player_1_rank) && !player1Rank) {
    return res.status(400).json({ ok: false, message: "player_1_rank must be a positive integer" });
  }
  if (hasNonEmptyValue(req.body?.player_2_rank) && !player2Rank) {
    return res.status(400).json({ ok: false, message: "player_2_rank must be a positive integer" });
  }
  if (hasNonEmptyValue(req.body?.player_1_clock) && player1Clock === null) {
    return res.status(400).json({ ok: false, message: "player_1_clock must be an integer" });
  }
  if (hasNonEmptyValue(req.body?.player_2_clock) && player2Clock === null) {
    return res.status(400).json({ ok: false, message: "player_2_clock must be an integer" });
  }
  if (player1Clock !== null && player1Clock !== 0 && player1Clock !== 1) {
    return res.status(400).json({ ok: false, message: "player_1_clock must be 0 or 1" });
  }
  if (player2Clock !== null && player2Clock !== 0 && player2Clock !== 1) {
    return res.status(400).json({ ok: false, message: "player_2_clock must be 0 or 1" });
  }

  return db.get(
    "SELECT id FROM duels WHERE upper(trim(id)) = upper(?) AND deleted_at IS NULL LIMIT 1",
    [duelId],
    (duelErr, duelRow) => {
      if (duelErr) {
        return res.status(500).json({ ok: false, message: "Failed to validate duel" });
      }
      if (!duelRow) {
        return res.status(400).json({ ok: false, message: "duel_id not found" });
      }

      return db.get(
        `
          SELECT id
          FROM games
          WHERE upper(trim(id)) = upper(?)
             OR (
               ? IS NOT NULL
               AND trim(COALESCE(bga_table_id, '')) <> ''
               AND trim(COALESCE(bga_table_id, '')) = trim(?)
             )
          LIMIT 1
        `,
        [id, bgaTableId, bgaTableId],
        (dupErr, dupRow) => {
          if (dupErr) {
            return res.status(500).json({ ok: false, message: "Failed to validate game uniqueness" });
          }
          if (dupRow) {
            return res.status(409).json({ ok: false, message: "Game with this id or BGA table already exists" });
          }

          return db.run(
            `
              INSERT INTO games (
                id,
                duel_id,
                bga_table_id,
                game_number,
                player_1_score,
                player_2_score,
                player_1_rank,
                player_2_rank,
                player_1_clock,
                player_2_clock,
                status
              )
              VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            `,
            [
              id,
              duelId,
              bgaTableId,
              gameNumber,
              player1Score,
              player2Score,
              player1Rank,
              player2Rank,
              player1Clock ?? 0,
              player2Clock ?? 0,
              status,
            ],
            (insertErr) => {
              if (insertErr) {
                if (String(insertErr.message || "").includes("UNIQUE")) {
                  return res.status(409).json({ ok: false, message: "Game with this id or BGA table already exists" });
                }
                return res.status(500).json({ ok: false, message: "Failed to create game" });
              }

              return db.get(
                `
                  SELECT
                    id,
                    duel_id,
                    bga_table_id,
                    game_number,
                    player_1_score,
                    player_2_score,
                    player_1_rank,
                    player_2_rank,
                    player_1_clock,
                    player_2_clock,
                    status
                  FROM games
                  WHERE upper(trim(id)) = upper(?)
                  LIMIT 1
                `,
                [id],
                (selectErr, row) => {
                  if (selectErr) {
                    return res.status(500).json({ ok: false, message: "Failed to load game" });
                  }
                  return res.json({ ok: true, game: row || null });
                }
              );
            }
          );
        }
      );
    }
  );
});

app.patch("/games/:id", requireAdmin, (req, res) => {
  const gameId = normalizeNullableText(req.params.id);
  const payloadId = normalizeNullableText(req.body?.id);
  const duelId = normalizeNullableText(req.body?.duel_id);
  const bgaTableId = normalizeNullableText(req.body?.bga_table_id);
  const gameNumber = normalizePositiveInteger(req.body?.game_number);
  const player1Score = normalizeIntegerOrNull(req.body?.player_1_score);
  const player2Score = normalizeIntegerOrNull(req.body?.player_2_score);
  const player1Rank = normalizePositiveInteger(req.body?.player_1_rank);
  const player2Rank = normalizePositiveInteger(req.body?.player_2_rank);
  const player1Clock = normalizeIntegerOrNull(req.body?.player_1_clock);
  const player2Clock = normalizeIntegerOrNull(req.body?.player_2_clock);
  const status = normalizeNullableText(req.body?.status);

  if (!gameId) {
    return res.status(400).json({ ok: false, message: "Invalid game id" });
  }
  if (payloadId && payloadId.toLowerCase() !== gameId.toLowerCase()) {
    return res.status(400).json({ ok: false, message: "id cannot be changed" });
  }
  if (!duelId) {
    return res.status(400).json({ ok: false, message: "duel_id is required" });
  }
  if (!gameNumber) {
    return res.status(400).json({ ok: false, message: "game_number must be a positive integer" });
  }
  if (hasNonEmptyValue(req.body?.player_1_score) && player1Score === null) {
    return res.status(400).json({ ok: false, message: "player_1_score must be an integer" });
  }
  if (hasNonEmptyValue(req.body?.player_2_score) && player2Score === null) {
    return res.status(400).json({ ok: false, message: "player_2_score must be an integer" });
  }
  if (hasNonEmptyValue(req.body?.player_1_rank) && !player1Rank) {
    return res.status(400).json({ ok: false, message: "player_1_rank must be a positive integer" });
  }
  if (hasNonEmptyValue(req.body?.player_2_rank) && !player2Rank) {
    return res.status(400).json({ ok: false, message: "player_2_rank must be a positive integer" });
  }
  if (hasNonEmptyValue(req.body?.player_1_clock) && player1Clock === null) {
    return res.status(400).json({ ok: false, message: "player_1_clock must be an integer" });
  }
  if (hasNonEmptyValue(req.body?.player_2_clock) && player2Clock === null) {
    return res.status(400).json({ ok: false, message: "player_2_clock must be an integer" });
  }
  if (player1Clock !== null && player1Clock !== 0 && player1Clock !== 1) {
    return res.status(400).json({ ok: false, message: "player_1_clock must be 0 or 1" });
  }
  if (player2Clock !== null && player2Clock !== 0 && player2Clock !== 1) {
    return res.status(400).json({ ok: false, message: "player_2_clock must be 0 or 1" });
  }

  return db.get(
    "SELECT id FROM duels WHERE upper(trim(id)) = upper(?) AND deleted_at IS NULL LIMIT 1",
    [duelId],
    (duelErr, duelRow) => {
      if (duelErr) {
        return res.status(500).json({ ok: false, message: "Failed to validate duel" });
      }
      if (!duelRow) {
        return res.status(400).json({ ok: false, message: "duel_id not found" });
      }

          return db.get(
            "SELECT id FROM games WHERE upper(trim(id)) = upper(?) AND deleted_at IS NULL LIMIT 1",
            [gameId],
            (rowErr, currentRow) => {
          if (rowErr) {
            return res.status(500).json({ ok: false, message: "Failed to load game" });
          }
          if (!currentRow) {
            return res.status(404).json({ ok: false, message: "Game not found" });
          }

          return db.get(
            `
              SELECT id
              FROM games
              WHERE ? IS NOT NULL
                AND trim(COALESCE(bga_table_id, '')) <> ''
                AND trim(COALESCE(bga_table_id, '')) = trim(?)
                AND upper(trim(id)) <> upper(?)
              LIMIT 1
            `,
            [bgaTableId, bgaTableId, gameId],
            (dupErr, dupRow) => {
              if (dupErr) {
                return res.status(500).json({ ok: false, message: "Failed to validate game uniqueness" });
              }
              if (dupRow) {
                return res.status(409).json({ ok: false, message: "Game with this BGA table already exists" });
              }

              return db.run(
                `
                  UPDATE games
                  SET
                    duel_id = ?,
                    bga_table_id = ?,
                    game_number = ?,
                    player_1_score = ?,
                    player_2_score = ?,
                    player_1_rank = ?,
                    player_2_rank = ?,
                    player_1_clock = ?,
                    player_2_clock = ?,
                    status = ?,
                    deleted_at = NULL
                  WHERE upper(trim(id)) = upper(?)
                `,
                [
                  duelId,
                  bgaTableId,
                  gameNumber,
                  player1Score,
                  player2Score,
                  player1Rank,
                  player2Rank,
                  player1Clock ?? 0,
                  player2Clock ?? 0,
                  status,
                  gameId,
                ],
                function onUpdate(err) {
                  if (err) {
                    if (String(err.message || "").includes("UNIQUE")) {
                      return res.status(409).json({ ok: false, message: "Game with this BGA table already exists" });
                    }
                    return res.status(500).json({ ok: false, message: "Failed to update game" });
                  }
                  if (!this || this.changes === 0) {
                    return res.status(404).json({ ok: false, message: "Game not found" });
                  }

                  return db.get(
                    `
                      SELECT
                        id,
                        duel_id,
                        bga_table_id,
                        game_number,
                        player_1_score,
                        player_2_score,
                        player_1_rank,
                        player_2_rank,
                        player_1_clock,
                        player_2_clock,
                        status
                      FROM games
                      WHERE upper(trim(id)) = upper(?)
                        AND deleted_at IS NULL
                      LIMIT 1
                    `,
                    [gameId],
                    (selectErr, row) => {
                      if (selectErr) {
                        return res.status(500).json({ ok: false, message: "Failed to load game" });
                      }
                      return res.json({ ok: true, game: row || null });
                    }
                  );
                }
              );
            }
          );
        }
      );
    }
  );
});

function normalizeMobileMenuArea(value) {
  const normalized = String(value || "").trim().toLowerCase();
  if (normalized === MOBILE_MENU_AREAS.TOP) return MOBILE_MENU_AREAS.TOP;
  return MOBILE_MENU_AREAS.DRAWER;
}

function normalizeMobileMenuItemType(value) {
  const normalized = String(value || "").trim().toLowerCase();
  if (normalized === MOBILE_MENU_ITEM_TYPES.GROUP) return MOBILE_MENU_ITEM_TYPES.GROUP;
  return MOBILE_MENU_ITEM_TYPES.LINK;
}

function normalizeBooleanInt(value) {
  if (typeof value === "boolean") return value ? 1 : 0;
  if (typeof value === "number") return value === 1 ? 1 : 0;
  const normalized = String(value || "").trim().toLowerCase();
  return ["1", "true", "yes", "on"].includes(normalized) ? 1 : 0;
}

function normalizeSortOrder(value) {
  const normalized = Number.parseInt(String(value ?? "").trim(), 10);
  return Number.isInteger(normalized) ? normalized : 0;
}

function serializeMobileMenuItem(row) {
  return {
    id: Number(row.id),
    parent_id: row.parent_id === null || row.parent_id === undefined ? null : Number(row.parent_id),
    menu_area: normalizeMobileMenuArea(row.menu_area),
    item_type: normalizeMobileMenuItemType(row.item_type),
    label: String(row.label || "").trim(),
    url: normalizeNullableText(row.url),
    open_in_new_tab: normalizeBooleanInt(row.open_in_new_tab),
    sort_order: normalizeSortOrder(row.sort_order),
    is_visible: normalizeBooleanInt(row.is_visible),
    created_at: row.created_at || null,
    updated_at: row.updated_at || null,
  };
}

async function fetchMobileMenuItemById(id) {
  const normalizedId = normalizePositiveInteger(id);
  if (!normalizedId) return null;
  return dbGetAsync("SELECT * FROM mobile_menu_items WHERE id = ?", [normalizedId]);
}

async function normalizeMobileMenuPayload(body, currentId = null) {
  const payload = body && typeof body === "object" ? body : {};
  const id = normalizePositiveInteger(currentId);
  const parentId = normalizePositiveInteger(payload.parent_id);
  const menuArea = normalizeMobileMenuArea(payload.menu_area);
  const itemType = normalizeMobileMenuItemType(payload.item_type);
  const label = String(payload.label || "").trim();
  const url = itemType === MOBILE_MENU_ITEM_TYPES.LINK ? String(payload.url || "").trim() : null;
  const openInNewTab = itemType === MOBILE_MENU_ITEM_TYPES.LINK ? normalizeBooleanInt(payload.open_in_new_tab) : 0;
  const sortOrder = normalizeSortOrder(payload.sort_order);
  const isVisible = normalizeBooleanInt(payload.is_visible === undefined ? 1 : payload.is_visible);

  if (!label) {
    const error = new Error("Menu item label is required.");
    error.status = 400;
    throw error;
  }
  if (itemType === MOBILE_MENU_ITEM_TYPES.LINK && !url) {
    const error = new Error("URL is required for menu links.");
    error.status = 400;
    throw error;
  }
  if (id && parentId === id) {
    const error = new Error("Menu item cannot be its own parent.");
    error.status = 400;
    throw error;
  }

  if (parentId) {
    let parent = await fetchMobileMenuItemById(parentId);
    if (!parent) {
      const error = new Error("Parent menu item does not exist.");
      error.status = 400;
      throw error;
    }
    parent = serializeMobileMenuItem(parent);
    if (parent.item_type !== MOBILE_MENU_ITEM_TYPES.GROUP) {
      const error = new Error("Parent menu item must be a group.");
      error.status = 400;
      throw error;
    }
    if (parent.menu_area !== menuArea) {
      const error = new Error("Parent menu item must be in the same menu area.");
      error.status = 400;
      throw error;
    }

    let cursor = parent;
    while (id && cursor?.parent_id) {
      if (Number(cursor.parent_id) === id) {
        const error = new Error("Menu item cannot be moved under its own child.");
        error.status = 400;
        throw error;
      }
      const nextParent = await fetchMobileMenuItemById(cursor.parent_id);
      cursor = nextParent ? serializeMobileMenuItem(nextParent) : null;
    }
  }

  if (id && itemType === MOBILE_MENU_ITEM_TYPES.LINK) {
    const childCount = await dbGetAsync(
      "SELECT COUNT(*) AS count FROM mobile_menu_items WHERE parent_id = ?",
      [id]
    );
    if (Number(childCount?.count) > 0) {
      const error = new Error("A group with children cannot be changed to a link.");
      error.status = 400;
      throw error;
    }
  }

  return {
    parent_id: parentId,
    menu_area: menuArea,
    item_type: itemType,
    label,
    url,
    open_in_new_tab: openInNewTab,
    sort_order: sortOrder,
    is_visible: isVisible,
  };
}

function buildMobileMenuTrees(rows) {
  const items = (Array.isArray(rows) ? rows : []).map(serializeMobileMenuItem);
  const byId = new Map();
  items.forEach((item) => {
    byId.set(Number(item.id), { ...item, children: [] });
  });

  const roots = { top: [], drawer: [] };
  byId.forEach((item) => {
    if (item.parent_id && byId.has(Number(item.parent_id))) {
      byId.get(Number(item.parent_id)).children.push(item);
      return;
    }
    roots[item.menu_area === MOBILE_MENU_AREAS.TOP ? "top" : "drawer"].push(item);
  });

  const sortItems = (entries) => {
    entries.sort((left, right) => (
      Number(left.sort_order) - Number(right.sort_order)
      || Number(left.id) - Number(right.id)
    ));
    entries.forEach((entry) => sortItems(entry.children));
  };
  sortItems(roots.top);
  sortItems(roots.drawer);
  return roots;
}

async function fetchMobileMenuItems({ visibleOnly = false } = {}) {
  const rows = await dbAllAsync(
    `
      SELECT *
      FROM mobile_menu_items
      ${visibleOnly ? "WHERE is_visible = 1" : ""}
      ORDER BY
        CASE menu_area WHEN 'top' THEN 0 ELSE 1 END ASC,
        COALESCE(parent_id, id) ASC,
        CASE WHEN parent_id IS NULL THEN 0 ELSE 1 END ASC,
        sort_order ASC,
        id ASC
    `
  );
  return rows.map(serializeMobileMenuItem);
}

app.get("/public/mobile-menu-items", async (_req, res) => {
  try {
    const items = await fetchMobileMenuItems({ visibleOnly: true });
    res.json({ ok: true, menu: buildMobileMenuTrees(items) });
  } catch (error) {
    console.error("Failed to load public mobile menu items", error);
    res.status(500).json({ ok: false, message: "Failed to load mobile menu items." });
  }
});

app.get("/mobile-menu-items", requireAdmin, async (_req, res) => {
  try {
    const items = await fetchMobileMenuItems({ visibleOnly: false });
    res.json({ ok: true, items, menu: buildMobileMenuTrees(items) });
  } catch (error) {
    console.error("Failed to load mobile menu items", error);
    res.status(500).json({ ok: false, message: "Failed to load mobile menu items." });
  }
});

app.post("/mobile-menu-items", requireAdmin, async (req, res) => {
  try {
    const payload = await normalizeMobileMenuPayload(req.body || {});
    const result = await dbRunAsync(
      `
        INSERT INTO mobile_menu_items (
          parent_id,
          menu_area,
          item_type,
          label,
          url,
          open_in_new_tab,
          sort_order,
          is_visible
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
      `,
      [
        payload.parent_id,
        payload.menu_area,
        payload.item_type,
        payload.label,
        payload.url,
        payload.open_in_new_tab,
        payload.sort_order,
        payload.is_visible,
      ]
    );
    const created = serializeMobileMenuItem(await fetchMobileMenuItemById(result.lastID));
    logAuditEvent({
      ...getAuditActor(req.user),
      event_type: "mobile_menu_item.created",
      entity_type: "mobile_menu_item",
      action: "create",
      record_id: String(created.id),
      changes: buildAuditCreationChanges(created, MOBILE_MENU_ITEM_AUDIT_FIELDS),
    });
    res.status(201).json({ ok: true, item: created });
  } catch (error) {
    const status = Number(error?.status) || 500;
    if (status >= 500) console.error("Failed to create mobile menu item", error);
    res.status(status).json({ ok: false, message: error?.message || "Failed to create mobile menu item." });
  }
});

app.patch("/mobile-menu-items/:id", requireAdmin, async (req, res) => {
  const itemId = normalizePositiveInteger(req.params.id);
  if (!itemId) {
    res.status(400).json({ ok: false, message: "Invalid menu item id." });
    return;
  }

  try {
    const existingRow = await fetchMobileMenuItemById(itemId);
    if (!existingRow) {
      res.status(404).json({ ok: false, message: "Menu item not found." });
      return;
    }
    const before = serializeMobileMenuItem(existingRow);
    const payload = await normalizeMobileMenuPayload(req.body || {}, itemId);

    await dbRunAsync(
      `
        UPDATE mobile_menu_items
        SET
          parent_id = ?,
          menu_area = ?,
          item_type = ?,
          label = ?,
          url = ?,
          open_in_new_tab = ?,
          sort_order = ?,
          is_visible = ?,
          updated_at = CURRENT_TIMESTAMP
        WHERE id = ?
      `,
      [
        payload.parent_id,
        payload.menu_area,
        payload.item_type,
        payload.label,
        payload.url,
        payload.open_in_new_tab,
        payload.sort_order,
        payload.is_visible,
        itemId,
      ]
    );

    if (before.item_type === MOBILE_MENU_ITEM_TYPES.GROUP && before.menu_area !== payload.menu_area) {
      await dbRunAsync(
        `
          WITH RECURSIVE descendants(id) AS (
            SELECT id FROM mobile_menu_items WHERE parent_id = ?
            UNION ALL
            SELECT mobile_menu_items.id
            FROM mobile_menu_items
            INNER JOIN descendants ON mobile_menu_items.parent_id = descendants.id
          )
          UPDATE mobile_menu_items
          SET menu_area = ?, updated_at = CURRENT_TIMESTAMP
          WHERE id IN (SELECT id FROM descendants)
        `,
        [itemId, payload.menu_area]
      );
    }

    const updated = serializeMobileMenuItem(await fetchMobileMenuItemById(itemId));
    logAuditEvent({
      ...getAuditActor(req.user),
      event_type: "mobile_menu_item.updated",
      entity_type: "mobile_menu_item",
      action: "update",
      record_id: String(updated.id),
      changes: buildAuditChanges(before, updated, MOBILE_MENU_ITEM_AUDIT_FIELDS),
    });
    res.json({ ok: true, item: updated });
  } catch (error) {
    const status = Number(error?.status) || 500;
    if (status >= 500) console.error("Failed to update mobile menu item", error);
    res.status(status).json({ ok: false, message: error?.message || "Failed to update mobile menu item." });
  }
});

app.delete("/mobile-menu-items/:id", requireAdmin, async (req, res) => {
  const itemId = normalizePositiveInteger(req.params.id);
  if (!itemId) {
    res.status(400).json({ ok: false, message: "Invalid menu item id." });
    return;
  }

  try {
    const existingRow = await fetchMobileMenuItemById(itemId);
    if (!existingRow) {
      res.status(404).json({ ok: false, message: "Menu item not found." });
      return;
    }
    const before = serializeMobileMenuItem(existingRow);
    const descendants = await dbAllAsync(
      `
        WITH RECURSIVE descendants(id) AS (
          SELECT id FROM mobile_menu_items WHERE id = ?
          UNION ALL
          SELECT mobile_menu_items.id
          FROM mobile_menu_items
          INNER JOIN descendants ON mobile_menu_items.parent_id = descendants.id
        )
        SELECT id FROM descendants
      `,
      [itemId]
    );
    const ids = descendants.map((row) => normalizePositiveInteger(row.id)).filter(Boolean);
    if (!ids.length) {
      res.status(404).json({ ok: false, message: "Menu item not found." });
      return;
    }
    await dbRunAsync(
      `DELETE FROM mobile_menu_items WHERE id IN (${ids.map(() => "?").join(",")})`,
      ids
    );
    logAuditEvent({
      ...getAuditActor(req.user),
      event_type: "mobile_menu_item.deleted",
      entity_type: "mobile_menu_item",
      action: "delete",
      record_id: String(before.id),
      changes: buildAuditDeletionChanges(before, MOBILE_MENU_ITEM_AUDIT_FIELDS),
      metadata: { deleted_ids: ids },
    });
    res.json({ ok: true, deleted: ids.length });
  } catch (error) {
    console.error("Failed to delete mobile menu item", error);
    res.status(500).json({ ok: false, message: "Failed to delete mobile menu item." });
  }
});

app.get("/users", requireAdmin, (req, res, next) => {
  const allowedPageSizes = new Set([10, 20, 50]);
  const parsedLimit = Number.parseInt(String(req.query.limit || "10"), 10);
  const parsedPage = Number.parseInt(String(req.query.page || "1"), 10);
  const limit = allowedPageSizes.has(parsedLimit) ? parsedLimit : 10;
  const page = Number.isInteger(parsedPage) && parsedPage > 0 ? parsedPage : 1;
  const offset = (page - 1) * limit;
  const { whereSql, params: whereParams } = buildUsersListFilter(req.query);

  return db.get(
    `
      SELECT COUNT(*) AS total
      FROM users u
      LEFT JOIN profiles p
        ON p.id = u.bga_id
       AND p.deleted_at IS NULL
      ${whereSql}
    `,
    whereParams,
    (countErr, countRow) => {
      if (countErr) return next(countErr);
      const total = Number(countRow?.total || 0);
      const totalPages = Math.max(1, Math.ceil(total / limit));
      const safePage = Math.min(page, totalPages);
      const safeOffset = (safePage - 1) * limit;

      return db.all(
        `
          SELECT
            u.id,
            u.google_id,
            u.email,
            u.name,
            u.picture,
            u.bga_id,
            COALESCE(u.admin, 0) AS admin,
            p.bga_nickname,
            u.created_at,
            u.last_login
          FROM users u
          LEFT JOIN profiles p
            ON p.id = u.bga_id
           AND p.deleted_at IS NULL
          ${whereSql}
          ORDER BY datetime(COALESCE(u.last_login, u.updated_at, u.created_at)) DESC, u.id ASC
          LIMIT ?
          OFFSET ?
        `,
        [...whereParams, limit, total > 0 ? safeOffset : offset],
        (err, rows) => {
          if (err) return next(err);
          return res.json({
            ok: true,
            users: rows || [],
            pagination: {
              page: safePage,
              page_size: limit,
              total,
              total_pages: totalPages,
            },
          });
        }
      );
    }
  );
});

app.get("/users/options", requireAdmin, (req, res, next) => {
  db.all(
    `
      SELECT
        u.id,
        u.email,
        u.name,
        p.bga_nickname
      FROM users u
      LEFT JOIN profiles p
        ON p.id = u.bga_id
       AND p.deleted_at IS NULL
      ORDER BY
        lower(COALESCE(NULLIF(trim(u.name), ''), NULLIF(trim(p.bga_nickname), ''), NULLIF(trim(u.email), ''), CAST(u.id AS TEXT))) ASC,
        u.id ASC
    `,
    (err, rows) => {
      if (err) return next(err);
      return res.json({ ok: true, users: rows || [] });
    }
  );
});

app.get("/audit-trail", requireAdmin, (req, res, next) => {
  const allowedPageSizes = new Set([10, 20, 50]);
  const parsedLimit = Number.parseInt(String(req.query.limit || "10"), 10);
  const parsedPage = Number.parseInt(String(req.query.page || "1"), 10);
  const parsedActorUserId = Number.parseInt(String(req.query.actor_user_id || ""), 10);
  const parsedRelatedUserId = Number.parseInt(String(req.query.related_user_id || ""), 10);
  const limit = allowedPageSizes.has(parsedLimit) ? parsedLimit : 10;
  const page = Number.isInteger(parsedPage) && parsedPage > 0 ? parsedPage : 1;
  const offset = (page - 1) * limit;
  const notAdminsOnly = String(req.query.not_admins || "").trim() === "1";
  const actorUserId = Number.isInteger(parsedActorUserId) && parsedActorUserId > 0
    ? parsedActorUserId
    : null;
  const relatedUserId = Number.isInteger(parsedRelatedUserId) && parsedRelatedUserId > 0
    ? parsedRelatedUserId
    : null;
  const auditFilterClauses = [];
  const auditFilterParams = [];

  if (notAdminsOnly) {
    auditFilterClauses.push(`
      NOT EXISTS (
        SELECT 1
        FROM users actor_users
        WHERE actor_users.id = COALESCE(audit_trail.effective_user_id, audit_trail.actor_user_id)
          AND COALESCE(actor_users.admin, 0) = 1
      )
    `);
  }

  if (actorUserId != null) {
    auditFilterClauses.push("audit_trail.actor_user_id = ?");
    auditFilterParams.push(actorUserId);
  }

  if (relatedUserId != null) {
    auditFilterClauses.push("COALESCE(audit_trail.effective_user_id, audit_trail.actor_user_id) = ?");
    auditFilterParams.push(relatedUserId);
  }

  const auditFilterSql = auditFilterClauses.length
    ? `WHERE ${auditFilterClauses.join(" AND ")}`
    : "";

  return db.get(
    `
      SELECT COUNT(*) AS total
      FROM audit_trail
      ${auditFilterSql}
    `,
    auditFilterParams,
    (countErr, countRow) => {
      if (countErr) return next(countErr);
      const total = Number(countRow?.total || 0);
      const totalPages = Math.max(1, Math.ceil(total / limit));
      const safePage = Math.min(page, totalPages);
      const safeOffset = (safePage - 1) * limit;

      return db.all(
        `
          SELECT
            id,
            event_type,
            entity_type,
            action,
            record_id,
            actor_user_id,
            actor_player_id,
            actor_bga_id,
            actor_bga_nickname,
            actor_email,
            effective_user_id,
            effective_player_id,
            effective_bga_nickname,
            effective_email,
            impersonation_id,
            idempotency_key,
            changes,
            metadata,
            created_at
          FROM audit_trail
          ${auditFilterSql}
          ORDER BY datetime(created_at) DESC, id DESC
          LIMIT ?
          OFFSET ?
        `,
        [...auditFilterParams, limit, total > 0 ? safeOffset : offset],
        (err, rows) => {
          if (err) return next(err);
          return res.json({
            ok: true,
            records: (rows || []).map((row) => ({
              ...row,
              changes: parseJsonOrNull(row?.changes),
              metadata: parseJsonOrNull(row?.metadata),
            })),
            pagination: {
              page: safePage,
              page_size: limit,
              total,
              total_pages: totalPages,
            },
          });
        }
      );
    }
  );
});

app.get("/duels", (req, res, next) => {
  const matchId = String(req.query.match_id || "").trim();
  const userAssociation = String(req.user?.association || "").trim().toUpperCase();
  if (!matchId) {
    return res.json({ ok: true, duels: [] });
  }

  return db.get(
    `
      SELECT
        id,
        tournament_id,
        team_1,
        team_2
      FROM matches
      WHERE id = ?
        AND deleted_at IS NULL
      LIMIT 1
    `,
    [matchId],
    (matchErr, matchRow) => {
      if (matchErr) return next(matchErr);
      if (!matchRow) {
        return res.status(404).json({ ok: false, message: "Match not found" });
      }

      return loadTournamentAccessForUser(matchRow.tournament_id, req.user, (tournamentErr, tournament) => {
        if (tournamentErr) return next(tournamentErr);
        if (!tournament) {
          return res.status(404).json({ ok: false, message: "Tournament not found" });
        }
        if (!tournament.has_access) {
          return res.status(403).json({ ok: false, message: "Forbidden" });
        }
        if (
          getTournamentAccessType(tournament) === TOURNAMENT_ACCESS_TYPES.OFFICIAL
          && tournament.access_role === TOURNAMENT_ACCESS_ROLES.CAPTAIN
          && !canClosedTournamentCaptainAccessMatch(tournament, userAssociation, matchRow.team_1, matchRow.team_2)
        ) {
          return res.status(403).json({ ok: false, message: "Forbidden" });
        }

        return loadDuelsByMatchId(matchId, (err, rows) => {
          if (err) return next(err);
          return res.json({ ok: true, duels: rows || [] });
        });
      });
    }
  );
});

app.post("/duels/:id/games/save", (req, res) => {
  if (!req.user) {
    return res.status(401).json({ ok: false, message: "Unauthorized" });
  }

  const duelId = String(req.params.id || "").trim();
  if (!duelId) {
    return res.status(400).json({ ok: false, message: "Duel id is required" });
  }

  const payload = req.body && typeof req.body === "object" ? req.body : {};
  const games = Array.isArray(payload.games) ? payload.games : [];
  const actorPlayerId = getActorPlayerId(req.user);
  const isAdmin = Number(req.user.admin) === 1;

  const normalizeZeroOneOrNull = (value) => {
    const normalized = normalizeIntegerOrNull(value);
    if (normalized === null) return null;
    return normalized === 0 || normalized === 1 ? normalized : null;
  };

  return db.get(
    `
      SELECT
        d.id,
        d.match_id,
        d.time_utc,
        d.duel_format,
        d.player_1_id,
        d.player_2_id,
        d.status AS duel_status,
        d.result_type,
        d.dw1,
        d.dw2,
        COALESCE(d.ranking, 0) AS ranking,
        d.challenge_period_id,
        d.challenge_request_id,
        d.source_type,
        COALESCE(NULLIF(trim(d.tournament_id), ''), m.tournament_id) AS tournament_id,
        m.team_1,
        m.team_2,
        m.status AS match_status
      FROM duels d
      LEFT JOIN matches m
        ON trim(COALESCE(m.id, '')) = trim(COALESCE(d.match_id, ''))
       AND m.deleted_at IS NULL
      WHERE trim(COALESCE(d.id, '')) = trim(?)
        AND d.deleted_at IS NULL
      LIMIT 1
    `,
    [duelId],
    (duelErr, duelRow) => {
      if (duelErr) {
        return res.status(500).json({ ok: false, message: "Failed to load duel" });
      }
      if (!duelRow) {
        return res.status(404).json({ ok: false, message: "Duel not found" });
      }

      const isChallengeDuel = String(duelRow.source_type || "").trim().toLowerCase() === "challenge";
      const isCclDuel = String(duelRow.source_type || "").trim().toLowerCase() === CCL_MATCH_SOURCE_TYPE;

      const saveDuelGames = async () => {
        const existingGames = await dbAllAsync(
          `
            SELECT
              id,
              game_number,
              status,
              player_1_score,
              player_2_score
            FROM games
            WHERE trim(COALESCE(duel_id, '')) = trim(?)
              AND deleted_at IS NULL
          `,
          [duelId]
        );
        const existingGamesById = new Map();
        const existingGamesByNumber = new Map();
        for (const row of Array.isArray(existingGames) ? existingGames : []) {
          const existingId = String(row?.id || "").trim();
          if (existingId) existingGamesById.set(existingId, row);
          const existingGameNumber = normalizePositiveInteger(row?.game_number);
          if (existingGameNumber) existingGamesByNumber.set(existingGameNumber, row);
        }

        const sanitizedGames = [];
        for (let index = 0; index < games.length; index += 1) {
          const item = games[index] && typeof games[index] === "object" ? games[index] : {};
          const gameNumber = normalizePositiveInteger(item.game_number);
          if (!gameNumber) {
            return res.status(400).json({ ok: false, message: "game_number must be a positive integer" });
          }
          const suppliedId = normalizeNullableText(item.id);
          const id = suppliedId || `${duelId}-${gameNumber}`;
          const bgaTableId = normalizeNullableText(item.bga_table_id);
          const existingGame = existingGamesById.get(id)
            || (!suppliedId ? existingGamesByNumber.get(gameNumber) : null) || null;
          const shouldLockExistingScores = !isAdmin && !isChallengeDuel && !isCclDuel && !!existingGame;
          const player1Score = shouldLockExistingScores
            ? normalizeIntegerOrNull(existingGame.player_1_score)
            : normalizeIntegerOrNull(item.player_1_score);
          const player2Score = shouldLockExistingScores
            ? normalizeIntegerOrNull(existingGame.player_2_score)
            : normalizeIntegerOrNull(item.player_2_score);
          const player1Rank = normalizeZeroOneOrNull(item.player_1_rank);
          const player2Rank = normalizeZeroOneOrNull(item.player_2_rank);
          const player1Clock = normalizeZeroOneOrNull(item.player_1_clock);
          const player2Clock = normalizeZeroOneOrNull(item.player_2_clock);
          const status = existingGame
            ? normalizeNullableText(existingGame?.status)
            : normalizeNullableText(item.status);
          const isNoShowGame = String(status || "").trim().toLowerCase() === "no show";

          if (!existingGame && !isNoShowGame) {
            if (!bgaTableId) {
              return res.status(400).json({ ok: false, message: "Table ID is required." });
            }
            if (!/^\d{9,10}$/.test(String(bgaTableId))) {
              return res.status(400).json({ ok: false, message: "Table ID must contain 9 or 10 digits." });
            }
          }

          sanitizedGames.push({
            id,
            duel_id: duelId,
            bga_table_id: bgaTableId,
            game_number: gameNumber,
            player_1_score: player1Score,
            player_2_score: player2Score,
            player_1_rank: player1Rank,
            player_2_rank: player2Rank,
            player_1_clock: player1Clock ?? 0,
            player_2_clock: player2Clock ?? 0,
            status,
          });
        }

        await dbRunAsync("BEGIN IMMEDIATE TRANSACTION");
        try {
          for (const item of sanitizedGames) {
            await dbRunAsync(
              `
                INSERT INTO games (
                  id,
                  duel_id,
                  bga_table_id,
                  game_number,
                  player_1_score,
                  player_2_score,
                  player_1_rank,
                  player_2_rank,
                  player_1_clock,
                  player_2_clock,
                  status,
                  deleted_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL)
                ON CONFLICT(id) DO UPDATE SET
                  duel_id = excluded.duel_id,
                  bga_table_id = excluded.bga_table_id,
                  game_number = excluded.game_number,
                  player_1_score = excluded.player_1_score,
                  player_2_score = excluded.player_2_score,
                  player_1_rank = excluded.player_1_rank,
                  player_2_rank = excluded.player_2_rank,
                  player_1_clock = excluded.player_1_clock,
                  player_2_clock = excluded.player_2_clock,
                  status = excluded.status,
                  deleted_at = NULL
              `,
              [
                item.id,
                item.duel_id,
                item.bga_table_id,
                item.game_number,
                item.player_1_score,
                item.player_2_score,
                item.player_1_rank,
                item.player_2_rank,
                item.player_1_clock,
                item.player_2_clock,
                item.status,
              ]
            );
          }

          const incomingGameIds = new Set(
            sanitizedGames
              .map((item) => String(item?.id || "").trim())
              .filter(Boolean)
          );
          const activeGames = await dbAllAsync(
            `
              SELECT id
              FROM games
              WHERE trim(COALESCE(duel_id, '')) = trim(?)
                AND deleted_at IS NULL
            `,
            [duelId]
          );
          const gameIdsToSoftDelete = (Array.isArray(activeGames) ? activeGames : [])
            .map((row) => String(row?.id || "").trim())
            .filter((id) => id && !incomingGameIds.has(id));

          if (gameIdsToSoftDelete.length) {
            await dbRunAsync(
              `DELETE FROM game_replays WHERE game_id IN (${gameIdsToSoftDelete.map(() => "?").join(", ")})`,
              gameIdsToSoftDelete
            );
            await dbRunAsync(
              `
                UPDATE games
                SET
                  deleted_at = CURRENT_TIMESTAMP
                WHERE id IN (${gameIdsToSoftDelete.map(() => "?").join(", ")})
              `,
              gameIdsToSoftDelete
            );
          }

          for (const item of sanitizedGames) {
            if (
              existingGamesById.has(item.id)
              || !/^\d{9,10}$/.test(String(item.bga_table_id || ""))
              || String(item.status || "").trim().toLowerCase() === "no show"
            ) continue;
            // Result-editor imports join the same fresh queue as BGA updater
            // imports. Preserve any existing replay and commit with the game.
            await dbRunAsync(
              `
                INSERT INTO game_replays (
                  game_id, bga_table_id, status, retry_reason, queue_class,
                  queued_at, next_attempt_at
                )
                VALUES (?, ?, 'pending', 'initial', 'fresh',
                  CURRENT_TIMESTAMP, datetime('now', '+5 minutes'))
                ON CONFLICT DO NOTHING
              `,
              [item.id, item.bga_table_id]
            );
          }

          const recomputedDuel = await recomputeDuelAggregates(duelId, actorPlayerId);
          if (isCclDuel && recomputedDuel?.status === "Planned") {
            // Games added before the new match time must survive the BGA update at that time.
            await markCclGamesKept(db, duelRow.id);
          }
          if (recomputedDuel?.matchId) {
            await recomputeMatchAggregates(recomputedDuel.matchId, actorPlayerId);
          }
          if (
            isChallengeDuel
            && String(recomputedDuel?.status || "").trim().toLowerCase() === "done"
            && duelRow.tournament_id
          ) {
            // Completed result edits can change standings inputs even when the duel
            // was already marked Done by the preceding admin metadata update.
            await recalculateTournamentStandings(duelRow.tournament_id);
          }
          await dbRunAsync("COMMIT");

          const [savedDuel] = await new Promise((resolve, reject) => {
            loadDuelsByIds([duelId], (loadErr, rows) => {
              if (loadErr) {
                reject(loadErr);
                return;
              }
              resolve(rows || []);
            });
          });
          const savedMatch = recomputedDuel?.matchId
            ? await dbGetAsync(
                `
                  SELECT
                    id,
                    status,
                    dw1,
                    dw2,
                    gw1,
                    gw2
                  FROM matches
                  WHERE id = ?
                    AND deleted_at IS NULL
                  LIMIT 1
                `,
                [recomputedDuel.matchId]
              )
            : null;

          if (isCompletedRankedDuel(savedDuel?.status, savedDuel?.ranking ?? duelRow.ranking)) {
            scheduleProfileGgEloAutoRecalculation();
          }

          return res.json({
            ok: true,
            duel: savedDuel || null,
            match: savedMatch || null,
          });
        } catch (error) {
          try {
            await dbRunAsync("ROLLBACK");
          } catch (_rollbackErr) {
            // ignore rollback error
          }
          if (String(error?.message || "").includes("UNIQUE")) {
            return res.status(409).json({ ok: false, message: "Game with this id or BGA table already exists" });
          }
          return res.status(500).json({ ok: false, message: "Failed to save duel games" });
        }
      };

      const runSaveDuelGames = () => saveDuelGames().catch((error) => {
        console.error(`Failed to save duel games for ${duelId}`, error);
        return res.status(500).json({ ok: false, message: "Failed to save duel games" });
      });

      if (isChallengeDuel) {
        if (!isCompletedMatchStatus(duelRow.duel_status)) {
          return res.status(403).json({ ok: false, message: "Challenge match results can be edited only for Done or Error matches" });
        }
        const userPlayerId = normalizeNullableText(req.user?.player_id ?? req.user?.bga_id);
        const isParticipant = [duelRow.player_1_id, duelRow.player_2_id]
          .map(normalizeNullableText)
          .includes(userPlayerId);
        if (!isAdmin && !isParticipant) {
          return res.status(403).json({ ok: false, message: "Forbidden" });
        }
        return runSaveDuelGames();
      }

      if (isCclDuel) {
        return checkCclResultEditAccess(db, req.user, duelRow)
          .then((access) => (access.allowed
            ? runSaveDuelGames()
            : res.status(403).json({ ok: false, message: access.message || "Forbidden" })))
          .catch((error) => {
            console.error(`Failed to validate CCL result access for ${duelId}`, error);
            return res.status(500).json({ ok: false, message: "Failed to validate tournament access" });
          });
      }

      if (!duelRow.match_id || !duelRow.tournament_id) {
        return res.status(404).json({ ok: false, message: "Match not found" });
      }
      if (!isCompletedMatchStatus(duelRow.match_status)) {
        return res.status(403).json({ ok: false, message: "Match results can be edited only for completed matches" });
      }

      return loadTournamentAccessForUser(duelRow.tournament_id, req.user, (tournamentErr, tournament) => {
        if (tournamentErr) {
          return res.status(500).json({ ok: false, message: "Failed to validate tournament access" });
        }
        if (!tournament) {
          return res.status(404).json({ ok: false, message: "Tournament not found" });
        }

        const resultAccess = canUserEditMatchResults({
          tournament,
          user: req.user,
          matchRow: duelRow,
        });
        if (!resultAccess.allowed) {
          return res.status(403).json({
            ok: false,
            message: resultAccess.expired
              ? "Match result editing is available for 1 day after match start."
              : "Forbidden",
          });
        }

        return runSaveDuelGames();
      });
    }
  );
});

app.post("/duels/:id/fix", (req, res) => {
  if (!req.user) {
    return res.status(401).json({ ok: false, message: "Unauthorized" });
  }

  const duelId = String(req.params.id || "").trim();
  if (!duelId) {
    return res.status(400).json({ ok: false, message: "Duel id is required" });
  }

  const payload = req.body && typeof req.body === "object" ? req.body : {};
  const action = String(payload.action || "").trim();
  const replacementPlayerId = normalizeNullableText(payload.replacement_player_id);
  const actorPlayerId = getActorPlayerId(req.user);

  return db.get(
    `
      SELECT
        d.id,
        d.match_id,
        d.duel_format,
        d.player_1_id,
        d.player_2_id,
        d.status,
        d.dw1,
        d.dw2,
        m.tournament_id,
        m.team_1,
        m.team_2,
        m.status AS match_status
      FROM duels d
      JOIN matches m
        ON trim(COALESCE(m.id, '')) = trim(COALESCE(d.match_id, ''))
       AND m.deleted_at IS NULL
      WHERE trim(COALESCE(d.id, '')) = trim(?)
        AND d.deleted_at IS NULL
      LIMIT 1
    `,
    [duelId],
    (duelErr, duelRow) => {
      if (duelErr) {
        return res.status(500).json({ ok: false, message: "Failed to load duel" });
      }
      if (!duelRow) {
        return res.status(404).json({ ok: false, message: "Duel not found" });
      }
      if (!isCompletedMatchStatus(duelRow.match_status)) {
        return res.status(403).json({ ok: false, message: "Match results can be edited only for completed matches" });
      }

      return loadTournamentAccessForUser(duelRow.tournament_id, req.user, async (tournamentErr, tournament) => {
        if (tournamentErr) {
          return res.status(500).json({ ok: false, message: "Failed to validate tournament access" });
        }
        if (!tournament) {
          return res.status(404).json({ ok: false, message: "Tournament not found" });
        }

        const resultAccess = canUserEditMatchResults({
          tournament,
          user: req.user,
          matchRow: duelRow,
        });
        if (!resultAccess.allowed) {
          return res.status(403).json({
            ok: false,
            message: resultAccess.expired
              ? "Match result editing is available for 1 day after match start."
              : "Forbidden",
          });
        }

        try {
          if (!["player1_no_show", "player2_no_show", "replace_player1", "replace_player2", "cancel_duel"].includes(action)) {
            return res.status(400).json({ ok: false, message: "Unsupported duel fix action" });
          }

          const gamesToWinRow = await dbGetAsync(
            `
              SELECT COALESCE(df.games_to_win, 1) AS games_to_win
              FROM duels d
              LEFT JOIN duel_formats df
                ON lower(trim(df.format)) = lower(trim(d.duel_format))
              WHERE trim(COALESCE(d.id, '')) = trim(?)
                AND d.deleted_at IS NULL
              LIMIT 1
            `,
            [duelId]
          );
          const gamesToWin = Math.max(1, Number(gamesToWinRow?.games_to_win || 1));
          const currentPlayer1Id = String(duelRow.player_1_id || "").trim();
          const currentPlayer2Id = String(duelRow.player_2_id || "").trim();

          if (action === "replace_player1" || action === "replace_player2") {
            if (!replacementPlayerId) {
              return res.status(400).json({ ok: false, message: "Replacement player is required" });
            }
            const replacementProfile = await dbGetAsync(
              `
                SELECT id
                FROM profiles
                WHERE trim(COALESCE(id, '')) = trim(?)
                LIMIT 1
              `,
              [replacementPlayerId]
            );
            if (!replacementProfile) {
              return res.status(404).json({ ok: false, message: "Replacement player not found" });
            }
            if (
              (action === "replace_player1" && replacementPlayerId === currentPlayer1Id)
              || (action === "replace_player2" && replacementPlayerId === currentPlayer2Id)
            ) {
              return res.status(400).json({ ok: false, message: "Select a different player for replacement" });
            }
            if (
              (action === "replace_player1" && replacementPlayerId === currentPlayer2Id)
              || (action === "replace_player2" && replacementPlayerId === currentPlayer1Id)
            ) {
              return res.status(400).json({ ok: false, message: "This player is already used on the other side of the duel" });
            }
          }

          await dbRunAsync("BEGIN IMMEDIATE TRANSACTION");
          try {
            if (action === "cancel_duel") {
              await dbRunAsync(
                `
                  UPDATE games
                  SET deleted_at = CURRENT_TIMESTAMP
                  WHERE trim(COALESCE(duel_id, '')) = trim(?)
                    AND deleted_at IS NULL
                `,
                [duelId]
              );
              await dbRunAsync(
                `
                  UPDATE duels
                  SET
                    deleted_at = CURRENT_TIMESTAMP,
                    deleted_by = ?,
                    updated_by = ?,
                    updated_at = CURRENT_TIMESTAMP
                  WHERE trim(COALESCE(id, '')) = trim(?)
                    AND deleted_at IS NULL
                `,
                [actorPlayerId, actorPlayerId, duelId]
              );
            } else if (action === "player1_no_show" || action === "player2_no_show") {
              const noShowSide = action === "player1_no_show" ? "player1" : "player2";
              const nextDw1 = noShowSide === "player1" ? 0 : gamesToWin;
              const nextDw2 = noShowSide === "player1" ? gamesToWin : 0;
              await dbRunAsync(
                `
                  UPDATE games
                  SET deleted_at = CURRENT_TIMESTAMP
                  WHERE trim(COALESCE(duel_id, '')) = trim(?)
                    AND deleted_at IS NULL
                `,
                [duelId]
              );
              await dbRunAsync(
                `
                  UPDATE duels
                  SET
                    dw1 = ?,
                    dw2 = ?,
                    status = 'No Show',
                    results_last_error = NULL,
                    results_checked_at = CURRENT_TIMESTAMP,
                    updated_by = ?,
                    updated_at = CURRENT_TIMESTAMP
                  WHERE trim(COALESCE(id, '')) = trim(?)
                    AND deleted_at IS NULL
                `,
                [nextDw1, nextDw2, actorPlayerId, duelId]
              );
            } else {
              const fieldName = action === "replace_player1" ? "player_1_id" : "player_2_id";
              await dbRunAsync(
                `
                  UPDATE games
                  SET deleted_at = CURRENT_TIMESTAMP
                  WHERE trim(COALESCE(duel_id, '')) = trim(?)
                    AND deleted_at IS NULL
                `,
                [duelId]
              );
              await dbRunAsync(
                `
                  UPDATE duels
                  SET
                    ${fieldName} = ?,
                    dw1 = 0,
                    dw2 = 0,
                    status = 'Error',
                    results_last_error = NULL,
                    results_checked_at = NULL,
                    updated_by = ?,
                    updated_at = CURRENT_TIMESTAMP
                  WHERE trim(COALESCE(id, '')) = trim(?)
                    AND deleted_at IS NULL
                `,
                [replacementPlayerId, actorPlayerId, duelId]
              );
            }

            await recomputeMatchAggregates(duelRow.match_id, actorPlayerId);
            await dbRunAsync("COMMIT");
          } catch (error) {
            try {
              await dbRunAsync("ROLLBACK");
            } catch (_rollbackErr) {
              // ignore rollback errors
            }
            throw error;
          }

          const savedDuel = action === "cancel_duel"
            ? null
            : (await new Promise((resolve, reject) => {
                loadDuelsByIds([duelId], (loadErr, rows) => {
                  if (loadErr) {
                    reject(loadErr);
                    return;
                  }
                  resolve((rows || [])[0] || null);
                });
              }));
          const savedMatch = await dbGetAsync(
            `
              SELECT
                id,
                status,
                dw1,
                dw2,
                gw1,
                gw2
              FROM matches
              WHERE id = ?
                AND deleted_at IS NULL
              LIMIT 1
            `,
            [duelRow.match_id]
          );

          return res.json({
            ok: true,
            duel: savedDuel,
            match: savedMatch || null,
            deleted_duel_id: action === "cancel_duel" ? duelId : null,
          });
        } catch (error) {
          console.error(`Failed to apply duel fix for ${duelId}`, error);
          return res.status(500).json({
            ok: false,
            message: error?.message || "Failed to apply duel fix",
          });
        }
      });
    }
  );
});

app.post("/duels/:id/refetch-results", (req, res) => {
  if (!req.user) {
    return res.status(401).json({ ok: false, message: "Unauthorized" });
  }

  const duelId = String(req.params.id || "").trim();
  if (!duelId) {
    return res.status(400).json({ ok: false, message: "Duel id is required" });
  }

  const actorPlayerId = getActorPlayerId(req.user);
  const authServerRoot = path.resolve(__dirname, "..");
  const updateScriptPath = path.resolve(authServerRoot, "run_update_matches.py");
  const pythonBin = String(process.env.PYTHON_BIN || "python3").trim() || "python3";

  return db.get(
    `
      SELECT
        d.id,
        d.match_id,
        m.tournament_id,
        m.team_1,
        m.team_2,
        m.time_utc,
        m.status AS match_status
      FROM duels d
      JOIN matches m
        ON trim(COALESCE(m.id, '')) = trim(COALESCE(d.match_id, ''))
       AND m.deleted_at IS NULL
      WHERE trim(COALESCE(d.id, '')) = trim(?)
        AND d.deleted_at IS NULL
      LIMIT 1
    `,
    [duelId],
    (duelErr, duelRow) => {
      if (duelErr) {
        return res.status(500).json({ ok: false, message: "Failed to load duel" });
      }
      if (!duelRow) {
        return res.status(404).json({ ok: false, message: "Duel not found" });
      }
      if (!isCompletedMatchStatus(duelRow.match_status)) {
        return res.status(403).json({ ok: false, message: "Match results can be edited only for completed matches" });
      }

      return loadTournamentAccessForUser(duelRow.tournament_id, req.user, async (tournamentErr, tournament) => {
        if (tournamentErr) {
          return res.status(500).json({ ok: false, message: "Failed to validate tournament access" });
        }
        if (!tournament) {
          return res.status(404).json({ ok: false, message: "Tournament not found" });
        }

        const resultAccess = canUserEditMatchResults({
          tournament,
          user: req.user,
          matchRow: duelRow,
        });
        if (!resultAccess.allowed) {
          return res.status(403).json({
            ok: false,
            message: resultAccess.expired
              ? "Match result editing is available for 1 day after match start."
              : "Forbidden",
          });
        }

        try {
          await dbRunAsync("BEGIN IMMEDIATE TRANSACTION");
          try {
            await dbRunAsync(
              `
                UPDATE duels
                SET
                  dw1 = 0,
                  dw2 = 0,
                  status = 'Planned',
                  results_last_error = NULL,
                  results_checked_at = NULL,
                  updated_by = ?,
                  updated_at = CURRENT_TIMESTAMP
                WHERE trim(COALESCE(id, '')) = trim(?)
                  AND deleted_at IS NULL
              `,
              [actorPlayerId, duelId]
            );
            await dbRunAsync(
              `
                DELETE FROM games
                WHERE trim(COALESCE(duel_id, '')) = trim(?)
              `,
              [duelId]
            );
            await dbRunAsync("COMMIT");
          } catch (resetError) {
            try {
              await dbRunAsync("ROLLBACK");
            } catch (_rollbackErr) {
              // ignore rollback errors
            }
            throw resetError;
          }

          const runUpdater = async (args) => {
            try {
              const execResult = await execFileAsync(
                pythonBin,
                [
                  updateScriptPath,
                  "--db-path",
                  dbFullPath,
                  ...args,
                ],
                {
                  cwd: authServerRoot,
                  env: process.env,
                  timeout: 5 * 60 * 1000,
                  maxBuffer: 1024 * 1024 * 10,
                }
              );
              return [execResult.stdout, execResult.stderr]
                .map((part) => String(part || "").trim())
                .filter(Boolean)
                .join("\n");
            } catch (error) {
              return [error?.stdout, error?.stderr, error?.message]
                .map((part) => String(part || "").trim())
                .filter(Boolean)
                .join("\n");
            }
          };

          const loadRefreshedDuel = async () => (
            await new Promise((resolve, reject) => {
              loadDuelsByIds([duelId], (loadErr, rows) => {
                if (loadErr) {
                  reject(loadErr);
                  return;
                }
                resolve((rows || [])[0] || null);
              });
            })
          );

          const updaterOutput = await runUpdater(["--duel-id", duelId]);
          logUpdaterOutput(`duel-refetch:${duelId}`, updaterOutput);
          let refreshedDuel = await loadRefreshedDuel();

          const duelErrorMessage = String(refreshedDuel?.results_last_error || "").trim();
          if (!refreshedDuel || !isResolvedDuelStatus(refreshedDuel?.status)) {
            const hasGames = Array.isArray(refreshedDuel?.games) && refreshedDuel.games.length > 0;
            const persistedErrorMessage = !hasGames
              ? "Duel not found on BGA."
              : (duelErrorMessage || "Failed to fetch duel results from BGA.");
            await dbRunAsync(
              `
                UPDATE duels
                SET
                  status = 'Error',
                  results_last_error = COALESCE(?, results_last_error),
                  results_checked_at = CURRENT_TIMESTAMP,
                  updated_by = ?,
                  updated_at = CURRENT_TIMESTAMP
                WHERE trim(COALESCE(id, '')) = trim(?)
                  AND deleted_at IS NULL
              `,
              [persistedErrorMessage, actorPlayerId, duelId]
            );
            await recomputeMatchAggregates(duelRow.match_id, actorPlayerId);
            refreshedDuel = await new Promise((resolve, reject) => {
              loadDuelsByIds([duelId], (loadErr, rows) => {
                if (loadErr) {
                  reject(loadErr);
                  return;
                }
                resolve((rows || [])[0] || null);
              });
            });
          }

          const savedMatch = await dbGetAsync(
            `
              SELECT
                id,
                status,
                dw1,
                dw2,
                gw1,
                gw2
              FROM matches
              WHERE id = ?
                AND deleted_at IS NULL
              LIMIT 1
            `,
            [duelRow.match_id]
          );

          if (!refreshedDuel || !isResolvedDuelStatus(refreshedDuel.status)) {
            const hasGames = Array.isArray(refreshedDuel?.games) && refreshedDuel.games.length > 0;
            const errorMessage = (!hasGames ? "Duel not found on BGA." : "")
              || String(refreshedDuel?.results_last_error || "").trim()
              || "Failed to fetch duel results from BGA.";
            return res.status(409).json({
              ok: false,
              message: errorMessage,
              duel: refreshedDuel || null,
              match: savedMatch || null,
            });
          }

          return res.json({
            ok: true,
            duel: refreshedDuel,
            match: savedMatch || null,
          });
        } catch (error) {
          console.error(`Failed to refetch duel results for ${duelId}`, error);
          return res.status(500).json({
            ok: false,
            message: error?.message || "Failed to fetch duel results from BGA.",
          });
        }
      });
    }
  );
});

app.post("/duels/bulk-upsert", async (req, res) => {
  if (!req.user) {
    return res.status(401).json({ ok: false, message: "Unauthorized" });
  }

  const payload = req.body && typeof req.body === "object" ? req.body : {};
  const matchId = String(payload.match_id || "").trim();
  const duels = Array.isArray(payload.duels) ? payload.duels : [];
  const isAdmin = Number(req.user.admin) === 1;
  const isTeamCaptain = Number(req.user.team_captain) === 1;
  const userAssociation = String(req.user.association || "").trim().toUpperCase();
  const actorPlayerId = getActorPlayerId(req.user);
  let ggRatingContext;
  try {
    ggRatingContext = await loadGgRatingContext();
  } catch (error) {
    console.error("Failed to load GG rating context", error);
    return res.status(500).json({ ok: false, message: "Failed to calculate GG ratings" });
  }

  const toIntOrNull = (v) => {
    if (v === null || v === undefined || String(v).trim() === "") return null;
    const n = Number(v);
    if (!Number.isFinite(n)) return null;
    return Math.trunc(n);
  };
  const normalizeText = (v) => {
    const s = String(v ?? "").trim();
    return s === "" ? null : s;
  };

  if (!matchId) {
    if (!isAdmin) {
      return res.status(403).json({ ok: false, message: "Forbidden" });
    }

    const sanitized = [];
    for (let index = 0; index < duels.length; index += 1) {
      const item = duels[index];
      const id = String(item?.id || "").trim();
      const player1 = normalizeText(item?.player_1_id);
      const player2 = normalizeText(item?.player_2_id);
      const duelNumberRaw = toIntOrNull(item?.duel_number);
      const duelNumber = Number.isInteger(duelNumberRaw) && duelNumberRaw > 0
        ? duelNumberRaw
        : index + 1;
      if (!id || (!player1 && !player2)) {
        return res.status(400).json({ ok: false, message: "Each duel requires id and at least one player" });
      }
      const status = normalizeText(item?.status) || "Planned";
      const normalizedDuelScores = normalizePlannedDuelScores(
        status,
        toIntOrNull(item?.dw1),
        toIntOrNull(item?.dw2)
      );
      const tournamentId = normalizeText(item?.tournament_id);
      const ranking = await loadTournamentRanking(tournamentId);
      const { ggRatingFull, ggRating } = calculateGgDuelRating(ggRatingContext, player1, player2, ranking);
      sanitized.push({
        id,
        tournament_id: tournamentId,
        match_id: null,
        ranking,
        duel_number: duelNumber,
        duel_format: normalizeText(item?.duel_format),
        time_utc: normalizeText(item?.time_utc),
        custom_time: toIntOrNull(item?.custom_time),
        player_1_id: player1,
        player_2_id: player2,
        dw1: normalizedDuelScores.dw1,
        dw2: normalizedDuelScores.dw2,
        gg_rating_full: ggRatingFull,
        gg_rating: ggRating,
        status,
      });
    }

    if (!sanitized.length) {
      return res.json({ ok: true, duels: [] });
    }

    let previousDuels = [];
    try {
      previousDuels = await dbAllAsync(
        `SELECT id, status FROM duels WHERE id IN (${sanitized.map(() => "?").join(", ")})`,
        sanitized.map((item) => item.id)
      );
    } catch (error) {
      console.error("Failed to load existing standalone duels", error);
      return res.status(500).json({ ok: false, message: "Failed to save duels" });
    }
    const previousStatusesByDuelId = new Map(
      previousDuels.map((duel) => [String(duel?.id || "").trim(), duel?.status])
    );

    return db.serialize(() => {
      db.run("BEGIN IMMEDIATE TRANSACTION");
      const stmt = db.prepare(`
        INSERT INTO duels (
          id,
          tournament_id,
          match_id,
          duel_number,
          duel_format,
          time_utc,
          custom_time,
          player_1_id,
          player_2_id,
          dw1,
          dw2,
          gg_rating_full,
          gg_rating,
          ranking,
          status,
          created_by,
          updated_by,
          deleted_by,
          deleted_at,
          created_at,
          updated_at
        )
        VALUES (?, ?, NULL, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL, NULL, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
        ON CONFLICT(id) DO UPDATE SET
          tournament_id = excluded.tournament_id,
          match_id = NULL,
          duel_number = excluded.duel_number,
          duel_format = excluded.duel_format,
          time_utc = excluded.time_utc,
          custom_time = excluded.custom_time,
          player_1_id = excluded.player_1_id,
          player_2_id = excluded.player_2_id,
          dw1 = excluded.dw1,
          dw2 = excluded.dw2,
          ranking = excluded.ranking,
          gg_rating_full = CASE
            WHEN lower(trim(COALESCE(excluded.status, 'Planned'))) = 'planned'
              AND NULLIF(trim(excluded.tournament_id), '') IS NOT NULL
            THEN excluded.gg_rating_full ELSE duels.gg_rating_full END,
          gg_rating = CASE
            WHEN lower(trim(COALESCE(excluded.status, 'Planned'))) = 'planned'
              AND NULLIF(trim(excluded.tournament_id), '') IS NOT NULL
            THEN excluded.gg_rating ELSE duels.gg_rating END,
          status = excluded.status,
          updated_by = excluded.updated_by,
          deleted_by = NULL,
          deleted_at = NULL,
          updated_at = CURRENT_TIMESTAMP
      `);

      let failed = false;
      let pending = sanitized.length;
      sanitized.forEach((item) => {
        stmt.run(
          [
            item.id,
            item.tournament_id,
            item.duel_number,
            item.duel_format,
            item.time_utc,
            item.custom_time,
            item.player_1_id,
            item.player_2_id,
            item.dw1,
            item.dw2,
            item.gg_rating_full,
            item.gg_rating,
            item.ranking,
            item.status,
            actorPlayerId,
            actorPlayerId,
          ],
          (insertErr) => {
            if (failed) return;
            if (insertErr) {
              failed = true;
              stmt.finalize(() => {
                db.run("ROLLBACK");
                return res.status(500).json({ ok: false, message: "Failed to save duels" });
              });
              return;
            }
            pending -= 1;
            if (pending === 0) {
              stmt.finalize(() => {
                db.run("COMMIT", (commitErr) => {
                  if (commitErr) {
                    return res.status(500).json({ ok: false, message: "Failed to save duels" });
                  }
                  return loadDuelsByIds(sanitized.map((item) => item.id), (loadErr, rows) => {
                    if (loadErr) {
                      return res.status(500).json({ ok: false, message: "Failed to load saved duels" });
                    }
                    if ((rows || []).some((duel) => didRankedDuelTransitionToDone(
                      previousStatusesByDuelId.get(String(duel?.id || "").trim()),
                      duel?.status,
                      duel?.ranking
                    ))) {
                      scheduleProfileGgEloAutoRecalculation();
                    }
                    return res.json({ ok: true, duels: rows || [] });
                  });
                });
              });
            }
          }
        );
      });
    });
  }

  return db.get(
    `
      SELECT
        tournament_id,
        team_1,
        team_2,
        lineup_type,
        lineups_published_at,
        COALESCE(is_test, 0) AS is_test
      FROM matches
      WHERE id = ?
        AND deleted_at IS NULL
      LIMIT 1
    `,
    [matchId],
    (matchErr, matchRow) => {
      if (matchErr) {
        return res.status(500).json({ ok: false, message: "Failed to validate match" });
      }
      if (!matchRow) {
        return res.status(404).json({ ok: false, message: "Match not found" });
      }
      if (
        isBlindLineupType(matchRow.lineup_type)
        && !matchRow.lineups_published_at
        && duels.length > 0
      ) {
        return res.status(409).json({
          ok: false,
          message: "Unpublished Blind lineups must be submitted through the private team lineup form",
        });
      }
      const team1 = String(matchRow.team_1 || "").trim().toUpperCase();
      const team2 = String(matchRow.team_2 || "").trim().toUpperCase();

      return loadTournamentAccessForUser(matchRow.tournament_id, req.user, (tournamentErr, tournament) => {
        if (tournamentErr) {
          return res.status(500).json({ ok: false, message: "Failed to validate tournament access" });
        }
        if (!tournament) {
          return res.status(404).json({ ok: false, message: "Tournament not found" });
        }

        const isClosedTournament = getTournamentAccessType(tournament) === TOURNAMENT_ACCESS_TYPES.OFFICIAL;
        const closedCaptainCanAccessMatch = canClosedTournamentCaptainAccessMatch(
          tournament,
          userAssociation,
          team1,
          team2
        );
        const canEdit = isClosedTournament
          ? (
              tournament.has_access
              && (
                tournament.access_role === TOURNAMENT_ACCESS_ROLES.ADMIN
                || closedCaptainCanAccessMatch
              )
            )
          : (isAdmin || (isTeamCaptain && userAssociation && (userAssociation === team1 || userAssociation === team2)));
        if (!canEdit) {
          return res.status(403).json({ ok: false, message: "Forbidden" });
        }

        const sanitized = [];
        for (let index = 0; index < duels.length; index += 1) {
          const item = duels[index];
          const id = String(item?.id || "").trim();
          const player1 = normalizeText(item?.player_1_id);
          const player2 = normalizeText(item?.player_2_id);
          const duelNumberRaw = toIntOrNull(item?.duel_number);
          const duelNumber = Number.isInteger(duelNumberRaw) && duelNumberRaw > 0
            ? duelNumberRaw
            : index + 1;
          if (!id || (!player1 && !player2)) {
            return res.status(400).json({ ok: false, message: "Each duel requires id and at least one player" });
          }
          const status = normalizeText(item?.status) || "Planned";
          const normalizedDuelScores = normalizePlannedDuelScores(
            status,
            toIntOrNull(item?.dw1),
            toIntOrNull(item?.dw2)
          );
          const { ggRatingFull, ggRating } = calculateGgDuelRating(ggRatingContext, player1, player2, tournament.ranking ? 1 : 0);
          sanitized.push({
            id,
            tournament_id: normalizeText(item?.tournament_id) || tournament.id,
            match_id: matchId,
            is_test: normalizeBooleanInt(matchRow.is_test),
            ranking: tournament.ranking ? 1 : 0,
            duel_number: duelNumber,
            duel_format: normalizeText(item?.duel_format),
            time_utc: normalizeText(item?.time_utc),
            custom_time: toIntOrNull(item?.custom_time),
            player_1_id: player1,
            player_2_id: player2,
            dw1: normalizedDuelScores.dw1,
            dw2: normalizedDuelScores.dw2,
            gg_rating_full: ggRatingFull,
            gg_rating: ggRating,
            status,
          });
        }

        return loadDuelsByMatchId(matchId, (beforeErr, previousLineups) => {
          if (beforeErr) {
            return res.status(500).json({ ok: false, message: "Failed to load existing duels" });
          }

          return db.serialize(() => {
            db.run("BEGIN IMMEDIATE TRANSACTION");
            db.run(
              `
                UPDATE duels
                SET
                  deleted_at = CURRENT_TIMESTAMP,
                  deleted_by = ?,
                  updated_by = ?,
                  updated_at = CURRENT_TIMESTAMP
                WHERE match_id = ?
                  AND deleted_at IS NULL
              `,
              [actorPlayerId, actorPlayerId, matchId],
              (deleteErr) => {
                if (deleteErr) {
                  db.run("ROLLBACK");
                  return res.status(500).json({ ok: false, message: "Failed to clear old duels" });
                }
                if (!sanitized.length) {
                  return syncMatchLineupAddedFlags(matchId, actorPlayerId)
                    .then(() => recomputeMatchAggregates(matchId, actorPlayerId))
                    .then(() => dbRunAsync("COMMIT"))
                    .then(() => {
                      const action = previousLineups.length ? "delete" : "update";
                      const eventType = previousLineups.length ? "lineups.deleted_all" : "lineups.updated";
                      const changes = previousLineups.length
                        ? buildAuditDeletionChanges({ lineups: previousLineups || [] }, ["lineups"])
                        : buildAuditChanges({ lineups: previousLineups || [] }, { lineups: [] }, ["lineups"]);

                      return logAuditEvent(
                        {
                          ...getAuditActor(req.user),
                          event_type: eventType,
                          entity_type: "lineups",
                          action,
                          record_id: matchId,
                          changes,
                          metadata: {
                            match_id: matchId,
                            lineups_count: 0,
                            team_1: team1,
                            team_2: team2,
                          },
                        },
                        () => res.json({ ok: true, duels: [] })
                      );
                    })
                    .catch(() => {
                      db.run("ROLLBACK");
                      return res.status(500).json({ ok: false, message: "Failed to save duels" });
                    });
                }

                const stmt = db.prepare(`
                INSERT INTO duels (
                  id,
                  tournament_id,
                  match_id,
                  is_test,
                  duel_number,
                  duel_format,
                  time_utc,
                  custom_time,
                  player_1_id,
                  player_2_id,
                  dw1,
                  dw2,
                  gg_rating_full,
                  gg_rating,
                  ranking,
                  status,
                  created_by,
                  updated_by,
                  deleted_by,
                  deleted_at,
                  created_at,
                  updated_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL, NULL, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
                ON CONFLICT(id) DO UPDATE SET
                  tournament_id = excluded.tournament_id,
                  match_id = excluded.match_id,
                  is_test = excluded.is_test,
                  duel_number = excluded.duel_number,
                  duel_format = excluded.duel_format,
                  time_utc = excluded.time_utc,
                  custom_time = excluded.custom_time,
                  player_1_id = excluded.player_1_id,
                  player_2_id = excluded.player_2_id,
                  dw1 = excluded.dw1,
                  dw2 = excluded.dw2,
                  ranking = excluded.ranking,
                  gg_rating_full = CASE
                    WHEN lower(trim(COALESCE(excluded.status, 'Planned'))) = 'planned'
                      AND NULLIF(trim(excluded.tournament_id), '') IS NOT NULL
                    THEN excluded.gg_rating_full ELSE duels.gg_rating_full END,
                  gg_rating = CASE
                    WHEN lower(trim(COALESCE(excluded.status, 'Planned'))) = 'planned'
                      AND NULLIF(trim(excluded.tournament_id), '') IS NOT NULL
                    THEN excluded.gg_rating ELSE duels.gg_rating END,
                  status = excluded.status,
                  updated_by = excluded.updated_by,
                  deleted_by = NULL,
                  deleted_at = NULL,
                  updated_at = CURRENT_TIMESTAMP
              `);

                let failed = false;
                let pending = sanitized.length;
                sanitized.forEach((item) => {
                  stmt.run(
                    [
                      item.id,
                      item.tournament_id,
                      item.match_id,
                      item.is_test,
                      item.duel_number,
                      item.duel_format,
                      item.time_utc,
                      item.custom_time,
                      item.player_1_id,
                      item.player_2_id,
                      item.dw1,
                      item.dw2,
                      item.gg_rating_full,
                      item.gg_rating,
                      item.ranking,
                      item.status,
                      actorPlayerId,
                      actorPlayerId,
                    ],
                    (insertErr) => {
                      if (failed) return;
                      if (insertErr) {
                        failed = true;
                        stmt.finalize(() => {
                          db.run("ROLLBACK");
                          return res.status(500).json({ ok: false, message: "Failed to insert duels" });
                        });
                        return;
                      }
                      pending -= 1;
                      if (pending === 0) {
                        stmt.finalize(() => {
                          syncMatchLineupAddedFlags(matchId, actorPlayerId)
                            .then(() => recomputeMatchAggregates(matchId, actorPlayerId))
                            .then(() => dbRunAsync("COMMIT"))
                            .then(() => new Promise((resolve, reject) => {
                              loadDuelsByMatchId(matchId, (loadErr, savedDuels) => {
                                if (loadErr) {
                                  reject(loadErr);
                                  return;
                                }
                                resolve(savedDuels || []);
                              });
                            }))
                            .then((savedDuels) => {
                              const previousStatusesByDuelId = new Map(
                                (previousLineups || []).map((duel) => [
                                  String(duel?.id || "").trim(),
                                  duel?.status,
                                ])
                              );
                              if ((savedDuels || []).some((duel) => didRankedDuelTransitionToDone(
                                previousStatusesByDuelId.get(String(duel?.id || "").trim()),
                                duel?.status,
                                duel?.ranking
                              ))) {
                                scheduleProfileGgEloAutoRecalculation();
                              }
                              const action = previousLineups.length ? "update" : "create";
                              const eventType = previousLineups.length ? "lineups.updated" : "lineups.created";
                              const changes = previousLineups.length
                                ? buildLineupsAuditChanges(previousLineups || [], savedDuels || [])
                                : buildAuditCreationChanges({ lineups: savedDuels || [] }, ["lineups"]);

                              return logAuditEvent(
                                {
                                  ...getAuditActor(req.user),
                                  event_type: eventType,
                                  entity_type: "lineups",
                                  action,
                                  record_id: matchId,
                                  changes,
                                  metadata: {
                                    match_id: matchId,
                                    lineups_count: savedDuels.length,
                                    team_1: team1,
                                    team_2: team2,
                                  },
                                },
                                () => res.json({ ok: true, duels: savedDuels || [] })
                              );
                            })
                            .catch(() => {
                              db.run("ROLLBACK");
                              return res.status(500).json({ ok: false, message: "Failed to save duels" });
                            });
                        });
                      }
                    }
                  );
                });
              }
            );
          });
        });
      });
    }
  );
});

app.get("/matches", (req, res, next) => {
  const isAdmin = Number(req.user?.admin) === 1;
  const userId = getTournamentAccessUserId(req.user);
  const currentProfileId = getTournamentAccessProfileId(req.user);
  const userAssociation = String(req.user?.association || "").trim().toUpperCase();
  const allowedPageSizes = [10, 20, 50];
  const matchSectionKeys = ["ongoing", "calendar", "finished"];
  const requestedSectionKey = matchSectionKeys.includes(String(req.query?.section || "").trim().toLowerCase())
    ? String(req.query.section).trim().toLowerCase()
    : "";
  const requestedTournamentId = String(req.query?.tournament_id || req.query?.tournament || "").trim();
  const requestedAssociation = String(req.query?.association || "").trim().toUpperCase();
  const requestedTeamIds = Object.prototype.hasOwnProperty.call(req.query || {}, "team_ids")
    ? normalizeTournamentCaptainTeamIds(req.query.team_ids)
    : null;
  const requestedStatus = String(req.query?.status || "").trim().toLowerCase();
  const todayStartRaw = String(req.query?.today_start || "").trim();
  const todayStartTs = Date.parse(todayStartRaw);
  const todayStartIso = Number.isFinite(todayStartTs)
    ? new Date(todayStartTs).toISOString()
    : new Date(new Date().getFullYear(), new Date().getMonth(), new Date().getDate()).toISOString();
  const parseSectionPagination = (key) => {
    const rawPageSize = parseInt(String(req.query?.[`${key}_page_size`] || "").trim(), 10);
    const rawPage = parseInt(String(req.query?.[`${key}_page`] || "").trim(), 10);
    return {
      pageSize: allowedPageSizes.includes(rawPageSize) ? rawPageSize : 10,
      page: Number.isInteger(rawPage) && rawPage > 0 ? rawPage : 1,
    };
  };
  const requestedPagination = matchSectionKeys.reduce((acc, key) => {
    acc[key] = parseSectionPagination(key);
    return acc;
  }, {});
  const hasSectionPagination = !!requestedSectionKey || matchSectionKeys.some((key) => (
    Object.prototype.hasOwnProperty.call(req.query || {}, `${key}_page_size`)
    || Object.prototype.hasOwnProperty.call(req.query || {}, `${key}_page`)
  ));
  const visibilitySql = isAdmin
    ? ""
    : `
      AND EXISTS (
        SELECT 1
        FROM tournaments t
        WHERE upper(trim(t.id)) = upper(trim(m.tournament_id))
          AND (
            COALESCE(${tournamentAccessTypeSql("t")}, ?) = ?
            OR (? > 0 AND EXISTS (
              SELECT 1
              FROM tournament_access_users tau
              WHERE tau.tournament_entity_type = 'tournament'
                AND upper(trim(tau.tournament_id)) = upper(trim(t.id))
                AND tau.user_id = ?
            ))
            OR (trim(?) <> '' AND EXISTS (
              SELECT 1
              FROM tournament_teams tt
              WHERE upper(trim(tt.tournament_id)) = upper(trim(t.id))
                AND trim(tt.captain_id) = trim(?)
            ))
        )
      )
    `;
  const officialCaptainVisibilitySql = isAdmin
    ? ""
    : `
      AND (
        COALESCE((
          SELECT COALESCE(${tournamentAccessTypeSql("t")}, ?)
          FROM tournaments t
          WHERE upper(trim(t.id)) = upper(trim(m.tournament_id))
          LIMIT 1
        ), ?) <> ?
        OR COALESCE((
          SELECT COALESCE(NULLIF(lower(trim(tau.role)), ''), ?)
          FROM tournament_access_users tau
          WHERE tau.tournament_entity_type = 'tournament'
            AND upper(trim(tau.tournament_id)) = upper(trim(m.tournament_id))
            AND tau.user_id = ?
          LIMIT 1
        ), '') = ?
        OR (
          ? > 0
          AND EXISTS (
            SELECT 1
            FROM tournament_access_users tau
            WHERE tau.tournament_entity_type = 'tournament'
              AND upper(trim(tau.tournament_id)) = upper(trim(m.tournament_id))
              AND tau.user_id = ?
          )
          AND (
            upper(trim(COALESCE(m.team_1, ''))) = upper(trim(?))
            OR upper(trim(COALESCE(m.team_2, ''))) = upper(trim(?))
          )
        )
        OR (
          trim(?) <> ''
          AND EXISTS (
            SELECT 1
            FROM tournament_teams tt
            WHERE upper(trim(tt.tournament_id)) = upper(trim(m.tournament_id))
              AND trim(tt.captain_id) = trim(?)
              AND (
                upper(trim(tt.team_id)) = upper(trim(COALESCE(m.team_1, '')))
                OR upper(trim(tt.team_id)) = upper(trim(COALESCE(m.team_2, '')))
              )
          )
        )
      )
    `;
  const baseWhereClauses = ["m.deleted_at IS NULL"];
  const baseWhereParams = [];
  if (requestedTournamentId) {
    baseWhereClauses.push("upper(trim(COALESCE(m.tournament_id, ''))) = upper(trim(?))");
    baseWhereParams.push(requestedTournamentId);
  }
  if (requestedAssociation) {
    baseWhereClauses.push(`
      (
        upper(trim(COALESCE(m.team_1, ''))) = upper(trim(?))
        OR upper(trim(COALESCE(m.team_2, ''))) = upper(trim(?))
      )
    `);
    baseWhereParams.push(requestedAssociation, requestedAssociation);
  }
  if (requestedStatus === "error") {
    baseWhereClauses.push("lower(trim(COALESCE(m.status, ''))) = ?");
    baseWhereParams.push("error");
  }
  // An additional display filter; the authorization predicates still apply.
  if (requestedTeamIds) {
    const teamPlaceholders = requestedTeamIds.map(() => "?").join(", ");
    baseWhereClauses.push(requestedTeamIds.length ? `(
      upper(trim(COALESCE(m.team_1, ''))) IN (${teamPlaceholders})
      OR upper(trim(COALESCE(m.team_2, ''))) IN (${teamPlaceholders})
    )` : "0 = 1");
    baseWhereParams.push(...requestedTeamIds, ...requestedTeamIds);
  }
  const sectionVisibilityParams = isAdmin
    ? []
    : [
        TOURNAMENT_ACCESS_TYPES.FRIENDLY,
        TOURNAMENT_ACCESS_TYPES.FRIENDLY,
        TOURNAMENT_ACCESS_TYPES.OFFICIAL,
        TOURNAMENT_ACCESS_ROLES.CAPTAIN,
        userId,
        TOURNAMENT_ACCESS_ROLES.ADMIN,
        userId,
        userId,
        userAssociation,
        userAssociation,
        currentProfileId,
        currentProfileId,
      ];
  const sectionWhereSql = `
      WHERE ${baseWhereClauses.join("\n        AND ")}
      ${visibilitySql}
      ${officialCaptainVisibilitySql}
    `;
  const sectionBaseParams = isAdmin
    ? [...baseWhereParams]
    : [
        ...baseWhereParams,
        TOURNAMENT_ACCESS_TYPES.FRIENDLY,
        TOURNAMENT_ACCESS_TYPES.FRIENDLY,
        userId,
        userId,
        currentProfileId,
        currentProfileId,
        ...sectionVisibilityParams,
      ];
  const selectMatchFields = `
      SELECT
        m.id,
        m.tournament_id,
        m.time_utc,
        m.proposed_time_utc,
        m.proposed_time_by_team_id,
        m.proposed_time_status,
        m.lineup_type,
        m.lineup_deadline_h,
        m.lineup_deadline_utc,
        m.lineups_published_at,
        COALESCE(m.team_1_lineup_added, 0) AS team_1_lineup_added,
        COALESCE(m.team_2_lineup_added, 0) AS team_2_lineup_added,
        m.number_of_duels,
        m.team_1,
        m.team_2,
        m.team_1_hint,
        m.team_2_hint,
        m.status,
        m.dw1,
        m.dw2,
        m.gw1,
        m.gw2,
        m.rating,
        m.stage,
        m."group",
        m.round_name,
        m.round_order,
        m.round_dates,
        m.round_short_name,
        m.match_short_name,
        m.third_place_match,
        COALESCE(m.main_event, 0) AS main_event,
        m.knockout_id,
        m.next_game_win,
        m.next_game_lose,
        m.multiple_elimination_stage,
        m.badge_name,
        m.badge_color,
        COALESCE(m.is_test, 0) AS is_test,
        m.metadata,
        (
          SELECT COALESCE(${tournamentAccessTypeSql("t")}, ?)
          FROM tournaments t
          WHERE upper(trim(t.id)) = upper(trim(m.tournament_id))
          LIMIT 1
        ) AS tournament_access_type,
        COALESCE(
          (
            SELECT COALESCE(NULLIF(lower(trim(tau.role)), ''), ?)
            FROM tournament_access_users tau
            WHERE tau.tournament_entity_type = 'tournament'
              AND upper(trim(tau.tournament_id)) = upper(trim(m.tournament_id))
              AND tau.user_id = ?
            LIMIT 1
          ),
          CASE
            WHEN trim(?) <> '' AND EXISTS (
              SELECT 1
              FROM tournament_teams tt
              WHERE upper(trim(tt.tournament_id)) = upper(trim(m.tournament_id))
                AND trim(tt.captain_id) = trim(?)
            ) THEN ?
            ELSE NULL
          END
        ) AS tournament_access_role,
        CASE
          WHEN ? > 0 AND EXISTS (
            SELECT 1
            FROM tournament_access_users tau_current
            WHERE tau_current.tournament_entity_type = 'tournament'
              AND upper(trim(tau_current.tournament_id)) = upper(trim(m.tournament_id))
              AND tau_current.user_id = ?
          ) THEN 1
          ELSE 0
        END AS tournament_access_via_access_users,
        (
          SELECT GROUP_CONCAT(tt_current.team_id, '|')
          FROM tournament_teams tt_current
          WHERE upper(trim(tt_current.tournament_id)) = upper(trim(m.tournament_id))
            AND trim(tt_current.captain_id) = trim(?)
        ) AS tournament_captain_team_ids_csv
      FROM matches m
    `;
  const selectMatchParams = [
    TOURNAMENT_ACCESS_TYPES.FRIENDLY,
    TOURNAMENT_ACCESS_ROLES.CAPTAIN,
    userId,
    currentProfileId,
    currentProfileId,
    TOURNAMENT_ACCESS_ROLES.CAPTAIN,
    userId,
    userId,
    currentProfileId,
  ];
  const sectionSql = {
    ongoing: {
      filter: "trim(COALESCE(m.time_utc, '')) <> '' AND datetime(m.time_utc) >= datetime(?)",
      order: "datetime(m.time_utc) ASC, m.id ASC",
      params: [todayStartIso],
    },
    calendar: {
      filter: "trim(COALESCE(m.time_utc, '')) = ''",
      order: "CASE WHEN m.knockout_id IS NULL THEN 1 ELSE 0 END ASC, m.knockout_id ASC, lower(trim(COALESCE(m.round_name, ''))) ASC, m.id ASC",
      params: [],
    },
    finished: {
      filter: "trim(COALESCE(m.time_utc, '')) <> '' AND datetime(m.time_utc) < datetime(?)",
      order: "datetime(m.time_utc) DESC, m.id ASC",
      params: [todayStartIso],
    },
  };
  const dbGetPromise = (sql, params) => new Promise((resolve, reject) => {
    db.get(sql, params, (err, row) => (err ? reject(err) : resolve(row)));
  });
  const dbAllPromise = (sql, params) => new Promise((resolve, reject) => {
    db.all(sql, params, (err, rows) => (err ? reject(err) : resolve(rows || [])));
  });
  if (hasSectionPagination) {
    return (async () => {
      const pagination = {};
      const rowsById = new Map();
      const keysToLoad = requestedSectionKey ? [requestedSectionKey] : matchSectionKeys;
      for (const key of keysToLoad) {
        const section = sectionSql[key];
        const requested = requestedPagination[key];
        const countRow = await dbGetPromise(
          `
            SELECT COUNT(*) AS total
            FROM matches m
            ${sectionWhereSql}
              AND ${section.filter}
          `,
          [...sectionBaseParams, ...section.params]
        );
        const total = Number(countRow?.total) || 0;
        const totalPages = Math.max(1, Math.ceil(total / requested.pageSize));
        const page = Math.min(requested.page, totalPages);
        const offset = (page - 1) * requested.pageSize;
        const rows = await dbAllPromise(
          `
            ${selectMatchFields}
            ${sectionWhereSql}
              AND ${section.filter}
            ORDER BY ${section.order}
            LIMIT ? OFFSET ?
          `,
          [...selectMatchParams, ...sectionBaseParams, ...section.params, requested.pageSize, offset]
        );
        rows.forEach((row) => {
          const id = String(row?.id || "").trim();
          if (id) rowsById.set(id, row);
        });
        pagination[key] = {
          page,
          page_size: requested.pageSize,
          total,
          total_pages: totalPages,
        };
      }
      const rows = Array.from(rowsById.values());
      return res.json({
        ok: true,
        pagination,
        matches: rows.map((row) => ({
          id: row.id,
          tournament_id: row.tournament_id,
          time_utc: row.time_utc,
          proposed_time_utc: row.proposed_time_utc,
          proposed_time_by_team_id: row.proposed_time_by_team_id,
          proposed_time_status: row.proposed_time_status,
          lineup_type: row.lineup_type,
          lineup_deadline_h: row.lineup_deadline_h,
          lineup_deadline_utc: row.lineup_deadline_utc,
          lineups_published_at: row.lineups_published_at,
          team_1_lineup_added: Number(row.team_1_lineup_added) === 1,
          team_2_lineup_added: Number(row.team_2_lineup_added) === 1,
          number_of_duels: row.number_of_duels,
          team_1: row.team_1,
          team_2: row.team_2,
          team_1_hint: row.team_1_hint,
          team_2_hint: row.team_2_hint,
          status: row.status,
          dw1: row.dw1,
          dw2: row.dw2,
          gw1: row.gw1,
          gw2: row.gw2,
          rating: row.rating,
          stage: row.stage,
          group: row.group,
          round_name: row.round_name,
          round_order: row.round_order,
          round_dates: row.round_dates,
          round_short_name: row.round_short_name,
          match_short_name: row.match_short_name,
          third_place_match: row.third_place_match,
          main_event: normalizeBooleanInt(row.main_event) === 1,
          knockout_id: row.knockout_id,
          next_game_win: row.next_game_win,
          next_game_lose: row.next_game_lose,
          multiple_elimination_stage: row.multiple_elimination_stage,
          badge_name: row.badge_name,
          badge_color: row.badge_color,
          is_test: normalizeBooleanInt(row.is_test) === 1,
          metadata: row.metadata,
        })),
      });
    })().catch(next);
  }
  db.all(
    `
      SELECT
        m.id,
        m.tournament_id,
        m.time_utc,
        m.proposed_time_utc,
        m.proposed_time_by_team_id,
        m.proposed_time_status,
        m.lineup_type,
        m.lineup_deadline_h,
        m.lineup_deadline_utc,
        m.lineups_published_at,
        COALESCE(m.team_1_lineup_added, 0) AS team_1_lineup_added,
        COALESCE(m.team_2_lineup_added, 0) AS team_2_lineup_added,
        m.number_of_duels,
        m.team_1,
        m.team_2,
        m.team_1_hint,
        m.team_2_hint,
        m.status,
        m.dw1,
        m.dw2,
        m.gw1,
        m.gw2,
        m.rating,
        m.stage,
        m."group",
        m.round_name,
        m.round_order,
        m.round_dates,
        m.round_short_name,
        m.match_short_name,
        m.third_place_match,
        COALESCE(m.main_event, 0) AS main_event,
        m.knockout_id,
        m.next_game_win,
        m.next_game_lose,
        m.multiple_elimination_stage,
        m.badge_name,
        m.badge_color,
        COALESCE(m.is_test, 0) AS is_test,
        m.metadata,
        (
          SELECT ${tournamentTypeSql("t")}
          FROM tournaments t
          WHERE upper(trim(t.id)) = upper(trim(m.tournament_id))
          LIMIT 1
        ) AS tournament_type,
        (
          SELECT ${tournamentCategorySql("t")}
          FROM tournaments t
          WHERE upper(trim(t.id)) = upper(trim(m.tournament_id))
          LIMIT 1
        ) AS tournament_category,
        (
          SELECT COALESCE(${tournamentAccessTypeSql("t")}, ?)
          FROM tournaments t
          WHERE upper(trim(t.id)) = upper(trim(m.tournament_id))
          LIMIT 1
        ) AS tournament_access_type,
        COALESCE(
          (
            SELECT COALESCE(NULLIF(lower(trim(tau.role)), ''), ?)
            FROM tournament_access_users tau
            WHERE tau.tournament_entity_type = 'tournament'
              AND upper(trim(tau.tournament_id)) = upper(trim(m.tournament_id))
              AND tau.user_id = ?
            LIMIT 1
          ),
          CASE
            WHEN trim(?) <> '' AND EXISTS (
              SELECT 1
              FROM tournament_teams tt
              WHERE upper(trim(tt.tournament_id)) = upper(trim(m.tournament_id))
                AND trim(tt.captain_id) = trim(?)
            ) THEN ?
            ELSE NULL
          END
        ) AS tournament_access_role,
        CASE
          WHEN ? > 0 AND EXISTS (
            SELECT 1
            FROM tournament_access_users tau_current
            WHERE tau_current.tournament_entity_type = 'tournament'
              AND upper(trim(tau_current.tournament_id)) = upper(trim(m.tournament_id))
              AND tau_current.user_id = ?
          ) THEN 1
          ELSE 0
        END AS tournament_access_via_access_users,
        (
          SELECT GROUP_CONCAT(tt_current.team_id, '|')
          FROM tournament_teams tt_current
          WHERE upper(trim(tt_current.tournament_id)) = upper(trim(m.tournament_id))
            AND trim(tt_current.captain_id) = trim(?)
        ) AS tournament_captain_team_ids_csv
      FROM matches m
      WHERE m.deleted_at IS NULL
      ${visibilitySql}
      ORDER BY m.time_utc DESC, m.id ASC
    `,
    isAdmin
      ? [
          TOURNAMENT_ACCESS_TYPES.FRIENDLY,
          TOURNAMENT_ACCESS_ROLES.CAPTAIN,
          userId,
          currentProfileId,
          currentProfileId,
          TOURNAMENT_ACCESS_ROLES.CAPTAIN,
          userId,
          userId,
          currentProfileId,
        ]
      : [
          TOURNAMENT_ACCESS_TYPES.FRIENDLY,
          TOURNAMENT_ACCESS_ROLES.CAPTAIN,
          userId,
          currentProfileId,
          currentProfileId,
          TOURNAMENT_ACCESS_ROLES.CAPTAIN,
          userId,
          userId,
          currentProfileId,
          TOURNAMENT_ACCESS_TYPES.FRIENDLY,
          TOURNAMENT_ACCESS_TYPES.FRIENDLY,
          userId,
          userId,
          currentProfileId,
          currentProfileId,
        ],
    (err, rows) => {
      if (err) return next(err);
      const filteredRows = (rows || []).filter((row) => {
        if (isAdmin) return true;
        const tournamentAccessType = normalizeTournamentAccessType(row?.tournament_access_type);
        if (tournamentAccessType !== TOURNAMENT_ACCESS_TYPES.OFFICIAL) return true;
        const tournamentAccessRole = row?.tournament_access_role
          ? normalizeTournamentAccessRole(row.tournament_access_role)
          : null;
        if (tournamentAccessRole === TOURNAMENT_ACCESS_ROLES.ADMIN) return true;
        return canClosedTournamentCaptainAccessMatch(
          {
            type: row.tournament_type,
            category: row.tournament_category,
            access_role: tournamentAccessRole,
            access_via_access_users: Number(row?.tournament_access_via_access_users) === 1,
            captain_team_ids: normalizeTournamentCaptainTeamIds(row?.tournament_captain_team_ids_csv),
          },
          userAssociation,
          row?.team_1,
          row?.team_2
        );
      }).map((row) => ({
        id: row.id,
        tournament_id: row.tournament_id,
        time_utc: row.time_utc,
        proposed_time_utc: row.proposed_time_utc,
        proposed_time_by_team_id: row.proposed_time_by_team_id,
        proposed_time_status: row.proposed_time_status,
        lineup_type: row.lineup_type,
        lineup_deadline_h: row.lineup_deadline_h,
        lineup_deadline_utc: row.lineup_deadline_utc,
        lineups_published_at: row.lineups_published_at,
        team_1_lineup_added: Number(row.team_1_lineup_added) === 1,
        team_2_lineup_added: Number(row.team_2_lineup_added) === 1,
        number_of_duels: row.number_of_duels,
        team_1: row.team_1,
        team_2: row.team_2,
        team_1_hint: row.team_1_hint,
        team_2_hint: row.team_2_hint,
        status: row.status,
        dw1: row.dw1,
        dw2: row.dw2,
        gw1: row.gw1,
        gw2: row.gw2,
        rating: row.rating,
        stage: row.stage,
        group: row.group,
        round_name: row.round_name,
        round_order: row.round_order,
        round_dates: row.round_dates,
        round_short_name: row.round_short_name,
        match_short_name: row.match_short_name,
        third_place_match: row.third_place_match,
        main_event: normalizeBooleanInt(row.main_event) === 1,
        knockout_id: row.knockout_id,
        next_game_win: row.next_game_win,
        next_game_lose: row.next_game_lose,
        multiple_elimination_stage: row.multiple_elimination_stage,
        badge_name: row.badge_name,
        badge_color: row.badge_color,
        is_test: normalizeBooleanInt(row.is_test) === 1,
        metadata: row.metadata,
      }));
      return res.json({ ok: true, matches: filteredRows });
    }
  );
});

function publicMainPageMatchesHandler(req, res, next) {
  const normalizeText = (value) => String(value ?? "").trim();
  const tournamentFilter = normalizeText(req?.query?.tournament_id || req?.query?.tournament);
  const includeBracket = ["1", "true", "yes"].includes(
    normalizeText(req?.query?.include_bracket || req?.query?.include_playoff).toLowerCase()
  );
  const stage2Names = new Set(["stage 2", "playoffs", "final stage"]);
  const hasValue = (value) => normalizeText(value) !== "";
  const isStage2Row = (row) => {
    const stageName = normalizeText(row?.stage).toLowerCase();
    return stage2Names.has(stageName) || hasValue(row?.knockout_id);
  };
  const buildRoundLabel = (row) => {
    const title = normalizeText(row?.round_name || row?.round_short_name || row?.badge_name || row?.match_short_name);
    const dates = normalizeText(row?.round_dates);
    if (title && dates) return `${title}: ${dates}`;
    return title || dates;
  };
  const inferStage2Format = (rows) => {
    const stage2Rows = (rows || []).filter(isStage2Row);
    if (!stage2Rows.length) return null;
    const hasLoserPath = stage2Rows.some((row) => (
      hasValue(row?.next_game_lose)
      || hasValue(row?.multiple_elimination_stage)
    ));
    return hasLoserPath ? "Double Elimination" : "Single Elimination";
  };
  const matchWhereClauses = ["m.deleted_at IS NULL"];
  const matchWhereParams = [];

  if (tournamentFilter) {
    matchWhereClauses.push("upper(trim(COALESCE(m.tournament_id, ''))) = upper(trim(?))");
    matchWhereParams.push(tournamentFilter);
  } else {
    matchWhereClauses.push("COALESCE(m.is_test, 0) = 0");
  }

  if (!includeBracket || !tournamentFilter) {
    matchWhereClauses.push(`
      (
        trim(COALESCE(m.time_utc, '')) = ''
        OR datetime(m.time_utc) IS NULL
        OR datetime(m.time_utc) >= datetime('now', '-7 days')
      )
    `);
  }

  const matchWhereSql = matchWhereClauses.join("\n        AND ");

  return db.all(
    `
      SELECT
        d.id,
        d.tournament_id,
        d.challenge_period_id,
        d.created_at,
        d.time_utc,
        d.duel_format,
        d.player_1_id,
        COALESCE(NULLIF(trim(p1.bga_nickname), ''), trim(d.player_1_id)) AS player_1_name,
        p1.name AS player_1_real_name,
        p1.avatar AS player_1_avatar,
        p1.bga_elo AS player_1_bga_elo,
        p1.gg_elo AS player_1_gg_elo,
        p1.gg_rating_position AS player_1_gg_rank,
        COALESCE(NULLIF(trim(t1.name), ''), NULLIF(trim(a1.name), ''), NULLIF(trim(p1.association), '')) AS player_1_association_name,
        COALESCE(NULLIF(trim(t1.flag), ''), NULLIF(trim(t1.logo), ''), NULLIF(trim(a1.flag), '')) AS player_1_association_flag,
        d.player_2_id,
        COALESCE(NULLIF(trim(p2.bga_nickname), ''), trim(d.player_2_id)) AS player_2_name,
        p2.name AS player_2_real_name,
        p2.avatar AS player_2_avatar,
        p2.bga_elo AS player_2_bga_elo,
        p2.gg_elo AS player_2_gg_elo,
        p2.gg_rating_position AS player_2_gg_rank,
        COALESCE(NULLIF(trim(t2.name), ''), NULLIF(trim(a2.name), ''), NULLIF(trim(p2.association), '')) AS player_2_association_name,
        COALESCE(NULLIF(trim(t2.flag), ''), NULLIF(trim(t2.logo), ''), NULLIF(trim(a2.flag), '')) AS player_2_association_flag,
        d.dw1,
        d.dw2,
        d.gg_rating,
        COALESCE(d.is_test, 0) AS is_test,
        d.status,
        d.source_type,
        d.stage,
        d.group_name,
        d.round_name,
        d.badge_name,
        d.badge_color,
        COALESCE(d.main_event, 0) AS main_event,
        cp.name AS challenge_period_name,
        cp.logo AS challenge_period_logo,
        cp.status AS challenge_period_status,
        cp.planning_starts_at AS challenge_period_planning_starts_at,
        cp.priority AS challenge_period_priority,
        tr.name AS tournament_name,
        tr.short_title AS tournament_short_title,
        tr.logo AS tournament_logo,
        tr.link AS tournament_link,
        tr.priority AS tournament_priority
      FROM duels d
      LEFT JOIN challenge_periods cp
        ON trim(COALESCE(cp.id, '')) = trim(COALESCE(d.challenge_period_id, ''))
      LEFT JOIN tournaments tr
        ON upper(trim(COALESCE(tr.id, ''))) = upper(trim(COALESCE(d.tournament_id, '')))
      LEFT JOIN profiles p1
        ON trim(COALESCE(p1.id, '')) = trim(COALESCE(d.player_1_id, ''))
      LEFT JOIN profiles p2
        ON trim(COALESCE(p2.id, '')) = trim(COALESCE(d.player_2_id, ''))
      LEFT JOIN associations a1
        ON upper(trim(COALESCE(a1.code, ''))) = upper(trim(COALESCE(p1.association, '')))
        OR lower(trim(COALESCE(a1.name, ''))) = lower(trim(COALESCE(p1.association, '')))
      LEFT JOIN associations a2
        ON upper(trim(COALESCE(a2.code, ''))) = upper(trim(COALESCE(p2.association, '')))
        OR lower(trim(COALESCE(a2.name, ''))) = lower(trim(COALESCE(p2.association, '')))
      LEFT JOIN teams t1
        ON upper(trim(COALESCE(t1.id, ''))) = upper(trim(COALESCE(p1.association, '')))
        OR lower(trim(COALESCE(t1.name, ''))) = lower(trim(COALESCE(p1.association, '')))
      LEFT JOIN teams t2
        ON upper(trim(COALESCE(t2.id, ''))) = upper(trim(COALESCE(p2.association, '')))
        OR lower(trim(COALESCE(t2.name, ''))) = lower(trim(COALESCE(p2.association, '')))
      WHERE d.deleted_at IS NULL
        AND COALESCE(d.is_test, 0) = 0
        AND (
          (d.source_type = 'challenge' AND cp.id IS NOT NULL)
          OR (
            d.source_type = 'ccl'
            AND tr.id IS NOT NULL
            AND COALESCE(tr.is_test, 0) = 0
            AND trim(COALESCE(d.player_1_id, '')) <> ''
            AND trim(COALESCE(d.player_2_id, '')) <> ''
          )
        )
        AND trim(COALESCE(d.match_id, '')) = ''
        AND d.status IN ('Planned', 'In progress', 'Done', 'Error')
        AND trim(COALESCE(d.time_utc, '')) <> ''
        AND datetime(d.time_utc) IS NOT NULL
        AND (
          (
            ? = ''
            AND datetime(d.time_utc) >= datetime('now', '-7 days')
          )
          OR (
            ? <> ''
            AND upper(trim(COALESCE(d.tournament_id, ''))) = upper(trim(?))
          )
        )
      ORDER BY datetime(d.time_utc) DESC, d.id ASC
    `,
    [tournamentFilter, tournamentFilter, tournamentFilter],
    (challengeDuelsErr, standaloneDuelRows) => {
      if (challengeDuelsErr) return next(challengeDuelsErr);
      // Standalone duels: challenge duels and CCL duels; CCL ones reach the list once their time is agreed.
      const isCclDuelRow = (row) => normalizeText(row?.source_type).toLowerCase() === "ccl";
      const challengeDuelRows = (standaloneDuelRows || []).filter((row) => !isCclDuelRow(row));
      const cclDuelRows = (standaloneDuelRows || []).filter(isCclDuelRow);

      return db.all(
    `
      SELECT
        m.id,
        m.tournament_id,
        m.time_utc,
        m.lineup_type,
        m.lineup_deadline_h,
        m.lineup_deadline_utc,
        m.number_of_duels,
        m.team_1,
        m.team_2,
        m.team_1_hint,
        m.team_2_hint,
        m.status,
        m.dw1,
        m.dw2,
        m.gw1,
        m.gw2,
        m.rating,
        m.gg_rating,
        m.stage,
        m."group" AS "group",
        m.round_name,
        m.round_order,
        m.round_dates,
        m.round_short_name,
        m.match_short_name,
        m.third_place_match,
        COALESCE(m.main_event, 0) AS main_event,
        m.knockout_id,
        m.next_game_win,
        m.next_game_lose,
        m.multiple_elimination_stage,
        m.badge_name,
        m.badge_color,
        COALESCE(m.is_test, 0) AS is_test,
        m.metadata,
        team1.name AS team_1_name,
        COALESCE(NULLIF(trim(team1.flag), ''), NULLIF(trim(team1.logo), '')) AS team_1_flag,
        team2.name AS team_2_name,
        COALESCE(NULLIF(trim(team2.flag), ''), NULLIF(trim(team2.logo), '')) AS team_2_flag,
        t.name AS tournament_name,
        t.short_title AS tournament_short_title,
        t.logo AS tournament_logo,
        t.link AS tournament_link,
        t.priority AS tournament_priority,
        CASE
          WHEN lower(${tournamentTypeSql("t")}) IN ('team', 'teams') THEN 'TEAM'
          WHEN lower(${tournamentTypeSql("t")}) IN ('individual', 'individuals') THEN 'Individual'
          ELSE COALESCE(${tournamentTypeSql("t")}, 'TEAM')
        END AS tournament_type
      FROM matches m
      LEFT JOIN tournaments t
        ON upper(trim(COALESCE(t.id, ''))) = upper(trim(COALESCE(m.tournament_id, '')))
      LEFT JOIN teams team1
        ON upper(trim(COALESCE(team1.id, ''))) = upper(trim(COALESCE(m.team_1, '')))
      LEFT JOIN teams team2
        ON upper(trim(COALESCE(team2.id, ''))) = upper(trim(COALESCE(m.team_2, '')))
      WHERE ${matchWhereSql}
      ORDER BY datetime(COALESCE(m.time_utc, '1970-01-01 00:00:00')) DESC, m.id ASC
    `,
    matchWhereParams,
    (matchesErr, matchRows) => {
      if (matchesErr) return next(matchesErr);

      const normalizedMatchIds = Array.from(new Set(
        (matchRows || [])
          .map((row) => String(row?.id || "").trim())
          .filter(Boolean)
      ));

      const finalize = (duelRows, gameRows = [], streamRows = [], newsRows = []) => {
        const gamesByDuelId = new Map();
        (gameRows || []).forEach((row) => {
          const duelId = String(row?.duel_id || "").trim();
          if (!duelId) return;
          if (!gamesByDuelId.has(duelId)) {
            gamesByDuelId.set(duelId, []);
          }
          gamesByDuelId.get(duelId).push({
            id: row.id,
            duel_id: row.duel_id,
            bga_table_id: row.bga_table_id,
            game_number: row.game_number,
            player_1_score: row.player_1_score,
            player_2_score: row.player_2_score,
            player_1_rank: row.player_1_rank,
            player_2_rank: row.player_2_rank,
            player_1_clock: row.player_1_clock,
            player_2_clock: row.player_2_clock,
            status: row.status,
            carcassonne_lab_url: row.carcassonne_lab_url || null,
            board_stats: parseJsonOrNull(row.board_stats_json),
            meeple_stats: parseJsonOrNull(row.meeple_stats_json),
            scoring: parseJsonOrNull(row.scoring_json),
            player_time: parseJsonOrNull(row.player_time_json),
          });
        });

        const streamsByMatchId = new Map();
        const streamsByDuelId = new Map();
        (streamRows || []).forEach((row) => {
          const entityId = String(row?.entity_id || "").trim();
          if (!entityId) return;
          const entityType = String(row?.entity_type || "").trim().toLowerCase();
          const targetMap = entityType === "duel" ? streamsByDuelId : streamsByMatchId;
          if (!targetMap.has(entityId)) {
            targetMap.set(entityId, []);
          }
          targetMap.get(entityId).push({
            id: row.id,
            link: row.link,
            streamer_name: row.streamer_name,
            streamer_short_name: row.streamer_short_name,
            streamer_avatar: row.streamer_avatar,
            streamer_profile_id: row.streamer_profile_id,
          });
        });

        const publishedNewsByMatchId = new Map();
        const buildPublishedNewsUrl = (row) => {
          const newsSlug = normalizeText(row?.short_title)
            .normalize("NFKD")
            .replace(/[\u0300-\u036f]/g, "")
            .replace(/[^\p{L}\p{N}]+/gu, "-")
            .replace(/^-+|-+$/g, "");
          if (newsSlug) {
            return `https://carcassonne.gg/news/?news=${encodeURIComponent(newsSlug)}`;
          }
          return `https://carcassonne.gg/news/?id=${encodeURIComponent(String(row.id))}`;
        };
        (newsRows || []).forEach((row) => {
          const matchId = String(row?.match_id || "").trim();
          if (!matchId) return;
          const newsId = Number(row?.id);
          if (!Number.isInteger(newsId) || newsId <= 0) return;
          if (!publishedNewsByMatchId.has(matchId)) {
            publishedNewsByMatchId.set(matchId, {
              count: 0,
              id: null,
              title: "",
              short_title: "",
              url: "",
              items: [],
            });
          }
          const entry = publishedNewsByMatchId.get(matchId);
          const title = normalizeText(row?.title);
          const shortTitle = normalizeText(row?.short_title);
          const url = buildPublishedNewsUrl(row);
          entry.count += 1;
          entry.items.push({
            id: newsId,
            title,
            short_title: shortTitle,
            url,
          });
          if (entry.count === 1) {
            entry.id = newsId;
            entry.title = title;
            entry.short_title = shortTitle;
            entry.url = url;
          } else {
            entry.id = null;
            entry.title = `${entry.count} news`;
            entry.short_title = "";
            entry.url = `https://carcassonne.gg/news/?match=${encodeURIComponent(matchId)}`;
          }
        });

        const tournaments = Array.from(new Map(
          (matchRows || [])
            .map((row) => {
              const tournamentId = String(row?.tournament_id || "").trim();
              if (!tournamentId) return null;
              const tournamentRows = (matchRows || []).filter((matchRow) => (
                String(matchRow?.tournament_id || "").trim() === tournamentId
              ));
              return [tournamentId, {
                tournament_id: tournamentId,
                id: tournamentId,
                name: row.tournament_name,
                short_title: row.tournament_short_title,
                logo_image: row.tournament_logo,
                logo: row.tournament_logo,
                external_link: row.tournament_link,
                link: row.tournament_link,
                type: row.tournament_type,
                priority: normalizeDisplayPriority(row.tournament_priority),
                stage2_format: inferStage2Format(tournamentRows),
                tournament_format: tournamentRows.some(isStage2Row) ? "2 Stages" : null,
                match_width: null,
                third_place_vertical_offset: null,
              }];
            })
            .filter(Boolean)
        ).values());

        const teams = Array.from(new Map(
          (matchRows || []).flatMap((row) => ([
            [row.team_1, row.team_1_name, row.team_1_flag],
            [row.team_2, row.team_2_name, row.team_2_flag],
          ]))
            .map(([id, name, logo]) => {
              const teamName = normalizeText(name || id);
              if (!teamName) return null;
              return [teamName, { iso: id, team: teamName, logo }];
            })
            .filter(Boolean)
        ).values());

        const players = Array.from(new Map(
          (duelRows || []).flatMap((row) => ([
            [row.player_1_id, row.player_1_name, row.player_1_avatar, row.player_1_elo],
            [row.player_2_id, row.player_2_name, row.player_2_avatar, row.player_2_elo],
          ]))
            .map(([id, name, avatar, elo]) => {
              const playerId = normalizeText(id);
              if (!playerId) return null;
              return [playerId, {
                player_id: playerId,
                player: name,
                avatar,
                elo,
              }];
            })
            .filter(Boolean)
        ).values());

        const mapStandaloneDuelRow = (row) => ({
          id: row.id,
          tournament_id: row.tournament_id,
          challenge_period_id: row.challenge_period_id,
          challenge_period_name: row.challenge_period_name,
          challenge_period_logo: row.challenge_period_logo,
          challenge_period_status: row.challenge_period_status,
          challenge_period_planning_starts_at: row.challenge_period_planning_starts_at,
          challenge_period_priority: normalizeDisplayPriority(row.challenge_period_priority),
          created_at: row.created_at,
          time_utc: row.time_utc,
          duel_format: row.duel_format,
          player_1_id: row.player_1_id,
          player_1_name: row.player_1_name,
          player_1_real_name: row.player_1_real_name,
          player_1_avatar: row.player_1_avatar,
          player_1_bga_elo: row.player_1_bga_elo,
          player_1_gg_elo: row.player_1_gg_elo,
          player_1_gg_rank: row.player_1_gg_rank,
          player_1_association_name: row.player_1_association_name,
          player_1_association_flag: row.player_1_association_flag,
          player_2_id: row.player_2_id,
          player_2_name: row.player_2_name,
          player_2_real_name: row.player_2_real_name,
          player_2_avatar: row.player_2_avatar,
          player_2_bga_elo: row.player_2_bga_elo,
          player_2_gg_elo: row.player_2_gg_elo,
          player_2_gg_rank: row.player_2_gg_rank,
          player_2_association_name: row.player_2_association_name,
          player_2_association_flag: row.player_2_association_flag,
          dw1: row.dw1,
          dw2: row.dw2,
          gg_rating: row.gg_rating,
          is_test: normalizeBooleanInt(row.is_test) === 1,
          status: row.status,
          games: gamesByDuelId.get(String(row.id || "").trim()) || [],
          streams: (streamsByDuelId.get(String(row.id || "").trim()) || []).map((stream) => stream.link),
          streamers: (streamsByDuelId.get(String(row.id || "").trim()) || []).map((stream) => stream.streamer_avatar),
          streamer_names: (streamsByDuelId.get(String(row.id || "").trim()) || []).map((stream) => stream.streamer_short_name),
        });

        return db.get(
          `
            SELECT last_success_at
            FROM job_runs
            WHERE job_name = 'update-player-elo-daily'
            LIMIT 1
          `,
          [],
          (jobRunsErr, jobRunRow) => {
            if (jobRunsErr) return next(jobRunsErr);
            return res.json({
              ok: true,
              elo_updated_at: jobRunRow?.last_success_at || null,
              tournaments,
              teams,
              players,
              matches: (matchRows || []).map((row) => {
                const publishedNews = publishedNewsByMatchId.get(String(row.id || "").trim()) || null;
                return {
                id: row.id,
                match_id: row.id,
                tournament_id: row.tournament_id,
                time_utc: row.time_utc,
                time: row.time_utc,
                lineup_type: row.lineup_type,
                lineup_deadline_h: row.lineup_deadline_h,
                lineup_deadline_utc: row.lineup_deadline_utc,
                number_of_duels: row.number_of_duels,
                team_1: row.team_1,
                team_2: row.team_2,
                team_1_hint: row.team_1_hint,
                team_2_hint: row.team_2_hint,
                team_1_name: row.team_1_name,
                team_1_flag: row.team_1_flag,
                team_2_name: row.team_2_name,
                team_2_flag: row.team_2_flag,
                status: row.status,
                dw1: row.dw1,
                dw2: row.dw2,
                gw1: row.gw1,
                gw2: row.gw2,
                rating: row.rating,
                gg_rating: row.gg_rating,
                stage: row.stage,
                group: row.group,
                round_name: row.round_name,
                round_order: row.round_order,
                round_dates: row.round_dates,
                round_short_name: row.round_short_name,
                match_short_name: row.match_short_name,
                round: buildRoundLabel(row),
                third_place_match: row.third_place_match,
                main_event: normalizeBooleanInt(row.main_event) === 1,
                knockout_stage: Number(row.third_place_match) ? "third_place" : "",
                knockout_id: row.knockout_id,
                next_game_win: row.next_game_win,
                next_game_lose: row.next_game_lose,
                multiple_elimination_stage: row.multiple_elimination_stage,
                team1: normalizeText(row.team_1_name || row.team_1) || "TBD",
                team2: normalizeText(row.team_2_name || row.team_2) || "TBD",
                duels_won1: row.dw1 ?? "",
                duels_won2: row.dw2 ?? "",
                games_won1: row.gw1 ?? "",
                games_won2: row.gw2 ?? "",
                badge_name: row.badge_name,
                badge_color: row.badge_color,
                is_test: normalizeBooleanInt(row.is_test) === 1,
                metadata: row.metadata,
                streams: (streamsByMatchId.get(String(row.id || "").trim()) || []).map((stream) => stream.link),
                streamers: (streamsByMatchId.get(String(row.id || "").trim()) || []).map((stream) => stream.streamer_avatar),
                streamer_names: (streamsByMatchId.get(String(row.id || "").trim()) || []).map((stream) => stream.streamer_short_name),
                news_id: publishedNews?.id || null,
                news_url: publishedNews?.url || "",
                news_title: publishedNews?.title || "",
                news_short_title: publishedNews?.short_title || "",
                news_count: publishedNews?.count || 0,
                news_items: publishedNews?.items || [],
                tournament_name: row.tournament_name,
                tournament_short_title: row.tournament_short_title,
                tournament_logo: row.tournament_logo,
                tournament_link: row.tournament_link,
                tournament_type: row.tournament_type,
                tournament_priority: normalizeDisplayPriority(row.tournament_priority),
                };
              }),
              challenge_duels: challengeDuelRows.map(mapStandaloneDuelRow),
              ccl_duels: cclDuelRows.map((row) => ({
                ...mapStandaloneDuelRow(row),
                source_type: "ccl",
                stage: row.stage,
                group_name: row.group_name,
                round_name: row.round_name,
                badge_name: row.badge_name,
                badge_color: row.badge_color,
                main_event: normalizeBooleanInt(row.main_event) === 1,
                tournament_name: row.tournament_name,
                tournament_short_title: row.tournament_short_title,
                tournament_logo: row.tournament_logo,
                tournament_link: row.tournament_link,
                tournament_priority: normalizeDisplayPriority(row.tournament_priority),
              })),
              duels: (duelRows || []).map((row) => ({
                id: row.id,
                tournament_id: row.tournament_id,
                match_id: row.match_id,
                duel_number: row.duel_number,
                duel_format: row.duel_format,
                time_utc: row.time_utc,
                time: row.time_utc,
                player_1_id: row.player_1_id,
                player_1_name: row.player_1_name,
                player_1_avatar: row.player_1_avatar,
                player_1_elo: row.player_1_elo,
                player_2_id: row.player_2_id,
                player_2_name: row.player_2_name,
                player_2_avatar: row.player_2_avatar,
                player_2_elo: row.player_2_elo,
                player1_id: row.player_1_id,
                player1: row.player_1_name,
                player2_id: row.player_2_id,
                player2: row.player_2_name,
                score1: row.dw1 ?? "",
                score2: row.dw2 ?? "",
                dw1: row.dw1,
                dw2: row.dw2,
                rating: row.rating,
                gg_rating: row.gg_rating,
                is_test: normalizeBooleanInt(row.is_test) === 1,
                status: row.status,
                games: gamesByDuelId.get(String(row.id || "").trim()) || [],
              })),
            });
          }
        );
      };

      const normalizedChallengeDuelIds = Array.from(new Set(
        (standaloneDuelRows || [])
          .map((row) => String(row?.id || "").trim())
          .filter(Boolean)
      ));

      if (!normalizedMatchIds.length) {
        return loadStreamsByDuelIds(normalizedChallengeDuelIds, (streamsErr, challengeStreamRows) => {
          if (streamsErr) return next(streamsErr);
          if (!normalizedChallengeDuelIds.length) {
            return finalize([], [], challengeStreamRows || [], []);
          }
          return loadGamesByDuelIds(normalizedChallengeDuelIds, (gamesErr, challengeGameRows) => {
            if (gamesErr) return next(gamesErr);
            return finalize([], challengeGameRows || [], challengeStreamRows || [], []);
          });
        });
      }

      const placeholders = normalizedMatchIds.map(() => "?").join(", ");
      return loadStreamsByMatchIds(normalizedMatchIds, (streamsErr, matchStreamRows) => {
        if (streamsErr) return next(streamsErr);

        return loadStreamsByDuelIds(normalizedChallengeDuelIds, (duelStreamsErr, challengeStreamRows) => {
          if (duelStreamsErr) return next(duelStreamsErr);
          const streamRows = [
            ...(matchStreamRows || []),
            ...(challengeStreamRows || []),
          ];

          return db.all(
          `
            SELECT
              id,
              match_id,
              title,
              short_title,
              time_utc
            FROM news
            WHERE deleted_at IS NULL
              AND lower(trim(COALESCE(status, ''))) = 'published'
              AND trim(COALESCE(title, '')) <> ''
              AND trim(COALESCE(match_id, '')) IN (${placeholders})
            ORDER BY
              CASE
                WHEN time_utc IS NULL OR trim(time_utc) = '' OR datetime(time_utc) IS NULL THEN 1
                ELSE 0
              END ASC,
              datetime(time_utc) DESC,
              id DESC
          `,
          normalizedMatchIds,
          (newsErr, newsRows) => {
            if (newsErr) return next(newsErr);

            return db.all(
          `
            SELECT
              d.id,
              d.tournament_id,
              d.match_id,
              d.duel_number,
              d.duel_format,
              d.time_utc,
              d.player_1_id,
              COALESCE(NULLIF(trim(p1.bga_nickname), ''), trim(d.player_1_id)) AS player_1_name,
              p1.avatar AS player_1_avatar,
              p1.bga_elo AS player_1_elo,
              d.player_2_id,
              COALESCE(NULLIF(trim(p2.bga_nickname), ''), trim(d.player_2_id)) AS player_2_name,
              p2.avatar AS player_2_avatar,
              p2.bga_elo AS player_2_elo,
              d.dw1,
              d.dw2,
              d.rating,
              d.gg_rating,
              COALESCE(d.is_test, 0) AS is_test,
              d.status
            FROM duels d
            LEFT JOIN profiles p1
              ON trim(COALESCE(p1.id, '')) = trim(COALESCE(d.player_1_id, ''))
            LEFT JOIN profiles p2
              ON trim(COALESCE(p2.id, '')) = trim(COALESCE(d.player_2_id, ''))
            WHERE d.deleted_at IS NULL
              ${tournamentFilter ? "" : "AND COALESCE(d.is_test, 0) = 0"}
              AND trim(COALESCE(d.match_id, '')) IN (${placeholders})
              ${includeBracket && tournamentFilter ? "" : `
              AND (
                trim(COALESCE(d.time_utc, '')) = ''
                OR datetime(d.time_utc) IS NULL
                OR datetime(d.time_utc) >= datetime('now', '-7 days')
              )
              `}
            ORDER BY
              CASE WHEN d.duel_number IS NULL THEN 1 ELSE 0 END ASC,
              d.duel_number ASC,
              datetime(COALESCE(d.time_utc, '1970-01-01 00:00:00')) ASC,
              d.id ASC
          `,
          normalizedMatchIds,
          (duelsErr, duelRows) => {
            if (duelsErr) return next(duelsErr);
            const normalizedDuelIds = Array.from(new Set(
              (duelRows || [])
                .map((row) => String(row?.id || "").trim())
                .filter(Boolean)
            ));
            const allNormalizedDuelIds = Array.from(new Set([
              ...normalizedDuelIds,
              ...normalizedChallengeDuelIds,
            ]));
            if (!allNormalizedDuelIds.length) {
              return finalize(duelRows || [], [], streamRows || [], newsRows || []);
            }
            return loadGamesByDuelIds(allNormalizedDuelIds, (gamesErr, gameRows) => {
              if (gamesErr) return next(gamesErr);
              return finalize(duelRows || [], gameRows || [], streamRows || [], newsRows || []);
            });
          }
        );
          }
        );
        });
      });
    }
      );
    }
  );
}

app.get("/public/main-page-matches", publicMainPageMatchesHandler);

app.get("/public/player-official-duels", async (req, res, next) => {
  const playerId = normalizeNullableText(req.query?.player_id ?? req.query?.player ?? req.query?.id);
  if (!playerId) {
    return res.status(400).json({ ok: false, message: "player_id is required" });
  }

  try {
    const settingsRow = await dbGetAsync(
      `
        SELECT setting_value
        FROM system_settings
        WHERE setting_key = 'gg_rating_base_date'
        LIMIT 1
      `
    );
    const baseDate = normalizeNullableText(settingsRow?.setting_value);

    if (!baseDate) {
      return res.json({
        ok: true,
        gg_rating_base_date: null,
        tournaments: [],
        teams: [],
        matches: [],
        duels: [],
      });
    }

    const duelRows = await dbAllAsync(
      `
        SELECT
          d.id,
          d.tournament_id,
          d.match_id,
          d.duel_number,
          d.duel_format,
          d.time_utc,
          d.player_1_id,
          COALESCE(NULLIF(trim(p1.bga_nickname), ''), trim(d.player_1_id)) AS player_1_name,
          p1.avatar AS player_1_avatar,
          d.player_2_id,
          COALESCE(NULLIF(trim(p2.bga_nickname), ''), trim(d.player_2_id)) AS player_2_name,
          p2.avatar AS player_2_avatar,
          d.dw1,
          d.dw2,
          d.rating,
          d.gg_rating,
          d.ranking,
          d.status,
          d.source_type,
          d.challenge_period_id,
          d.player1_elo_before,
          d.player1_elo_after,
          d.player2_elo_before,
          d.player2_elo_after,
          m.time_utc AS match_time_utc,
          m.team_1,
          m.team_2,
          m.dw1 AS match_dw1,
          m.dw2 AS match_dw2,
          m.gw1 AS match_gw1,
          m.gw2 AS match_gw2,
          m.round_name,
          m.round_short_name,
          m.match_short_name,
          m.round_dates,
          m.badge_name,
          team1.name AS team_1_name,
          COALESCE(NULLIF(trim(team1.flag), ''), NULLIF(trim(team1.logo), '')) AS team_1_flag,
          team2.name AS team_2_name,
          COALESCE(NULLIF(trim(team2.flag), ''), NULLIF(trim(team2.logo), '')) AS team_2_flag,
          t.name AS tournament_name,
          t.short_title AS tournament_short_title,
          t.logo AS tournament_logo,
          t.link AS tournament_link,
          ${tournamentTypeSql("t")} AS tournament_type,
          cp.name AS challenge_period_name,
          cp.logo AS challenge_period_logo
        FROM duels d
        LEFT JOIN profiles p1
          ON trim(COALESCE(p1.id, '')) = trim(COALESCE(d.player_1_id, ''))
        LEFT JOIN profiles p2
          ON trim(COALESCE(p2.id, '')) = trim(COALESCE(d.player_2_id, ''))
        LEFT JOIN matches m
          ON trim(COALESCE(m.id, '')) = trim(COALESCE(d.match_id, ''))
         AND m.deleted_at IS NULL
        LEFT JOIN tournaments t
          ON upper(trim(COALESCE(t.id, ''))) = upper(trim(COALESCE(d.tournament_id, '')))
        LEFT JOIN teams team1
          ON upper(trim(COALESCE(team1.id, ''))) = upper(trim(COALESCE(m.team_1, '')))
        LEFT JOIN teams team2
          ON upper(trim(COALESCE(team2.id, ''))) = upper(trim(COALESCE(m.team_2, '')))
        LEFT JOIN challenge_periods cp
          ON trim(COALESCE(cp.id, '')) = trim(COALESCE(d.challenge_period_id, ''))
        WHERE d.deleted_at IS NULL
          AND lower(trim(COALESCE(d.status, ''))) <> 'cancelled'
          AND COALESCE(d.ranking, 1) = 1
          AND trim(COALESCE(d.time_utc, '')) <> ''
          AND datetime(d.time_utc) IS NOT NULL
          AND datetime(d.time_utc) > datetime(?)
          AND (
            trim(COALESCE(d.player_1_id, '')) = trim(?)
            OR trim(COALESCE(d.player_2_id, '')) = trim(?)
          )
        ORDER BY datetime(d.time_utc) DESC, d.id ASC
      `,
      [baseDate, playerId, playerId]
    );

    const normalizeTournamentType = (value) => {
      const raw = normalizeNullableText(value) || "";
      const lower = raw.toLowerCase();
      if (lower === "team" || lower === "teams") return "TEAM";
      if (lower === "individual" || lower === "individuals") return "Individual";
      return raw || "Individual";
    };
    const buildRoundLabel = (row) => {
      const title = normalizeNullableText(row?.round_name || row?.round_short_name || row?.badge_name || row?.match_short_name);
      const dates = normalizeNullableText(row?.round_dates);
      if (title && dates) return `${title}: ${dates}`;
      return title || dates;
    };
    const getDuelTournamentId = (row) => {
      const sourceType = String(row?.source_type || "").trim().toLowerCase();
      if (sourceType === "challenge") {
        return "Challenges";
      }
      return normalizeNullableText(row?.tournament_id) || "Official-Matches";
    };
    const getDuelTournamentName = (row) => {
      const sourceType = String(row?.source_type || "").trim().toLowerCase();
      if (sourceType === "challenge") {
        return "Challenges";
      }
      return normalizeNullableText(row?.tournament_name || row?.tournament_short_title || row?.tournament_id) || "Official Matches";
    };

    const tournamentsById = new Map();
    const matchesById = new Map();
    const teamsById = new Map();

    (duelRows || []).forEach((row) => {
      const tournamentId = getDuelTournamentId(row);
      if (tournamentId && !tournamentsById.has(tournamentId)) {
        const isChallenge = String(row?.source_type || "").trim().toLowerCase() === "challenge";
        tournamentsById.set(tournamentId, {
          id: tournamentId,
          tournament_id: tournamentId,
          name: getDuelTournamentName(row),
          short_title: getDuelTournamentName(row),
          logo: isChallenge ? "https://carcassonne.gg/gallery/challenges.png" : normalizeNullableText(row?.tournament_logo),
          logo_image: isChallenge ? "https://carcassonne.gg/gallery/challenges.png" : normalizeNullableText(row?.tournament_logo),
          link: normalizeNullableText(isChallenge ? "https://carcassonne.gg/player-hub/challenges/" : row?.tournament_link),
          type: isChallenge ? "Individual" : normalizeTournamentType(row?.tournament_type),
        });
      }

      const matchId = normalizeNullableText(row?.match_id);
      if (matchId && !matchesById.has(matchId)) {
        matchesById.set(matchId, {
          id: matchId,
          match_id: matchId,
          tournament_id: tournamentId,
          time_utc: row.match_time_utc || row.time_utc,
          team1_id: row.team_1,
          team2_id: row.team_2,
          team1: normalizeNullableText(row.team_1_name || row.team_1),
          team2: normalizeNullableText(row.team_2_name || row.team_2),
          duels_won1: row.match_dw1 ?? "",
          duels_won2: row.match_dw2 ?? "",
          games_won1: row.match_gw1 ?? "",
          games_won2: row.match_gw2 ?? "",
          round: buildRoundLabel(row),
        });
      }

      [
        [row.team_1, row.team_1_name, row.team_1_flag],
        [row.team_2, row.team_2_name, row.team_2_flag],
      ].forEach(([id, name, flag]) => {
        const key = normalizeNullableText(id);
        const label = normalizeNullableText(name || id);
        const logo = normalizeNullableText(flag);
        if (!key || !label || !logo || teamsById.has(key)) return;
        teamsById.set(key, { iso: key, team: label, flag: logo, logo });
      });
    });

    return res.json({
      ok: true,
      gg_rating_base_date: baseDate,
      tournaments: Array.from(tournamentsById.values()),
      teams: Array.from(teamsById.values()),
      matches: Array.from(matchesById.values()),
      duels: (duelRows || []).map((row) => {
        const tournamentId = getDuelTournamentId(row);
        return {
          id: row.id,
          tournament_id: tournamentId,
          tournamentId,
          match_id: normalizeNullableText(row.match_id),
          matchId: normalizeNullableText(row.match_id),
          duel_number: row.duel_number,
          duel_format: row.duel_format,
          time_start_utc: row.time_utc,
          time_utc: row.time_utc,
          timestamp: row.time_utc,
          player1_id: row.player_1_id,
          player1: row.player_1_name,
          player2_id: row.player_2_id,
          player2: row.player_2_name,
          games_won1: row.dw1 ?? "",
          games_won2: row.dw2 ?? "",
          score1: row.dw1 ?? "",
          score2: row.dw2 ?? "",
          dw1: row.dw1,
          dw2: row.dw2,
          rating: row.rating,
          gg_rating: row.gg_rating,
          ranking: row.ranking,
          status: row.status,
          source_type: row.source_type,
          challenge_period_id: row.challenge_period_id,
          challenge_period_name: row.challenge_period_name,
          challenge_period_logo: row.challenge_period_logo,
          round: buildRoundLabel(row),
          player1_elo_before: row.player1_elo_before,
          player1_elo_after: row.player1_elo_after,
          player2_elo_before: row.player2_elo_before,
          player2_elo_after: row.player2_elo_after,
        };
      }),
    });
  } catch (error) {
    return next(error);
  }
});

app.get("/public/team-official-matches", async (req, res, next) => {
  const normalizeText = (value) => String(value ?? "").trim();
  const associationFilter = normalizeText(req?.query?.association).toUpperCase();
  const playerFilter = normalizeText(req?.query?.player);
  const tournamentFilter = normalizeText(req?.query?.tournament);
  const rawYear = parseInt(normalizeText(req?.query?.year), 10);
  const yearFilter = Number.isInteger(rawYear) && rawYear >= 2000 && rawYear <= 3000
    ? String(rawYear)
    : "";
  const rawResultsPageSize = parseInt(String(req?.query?.results_page_size || "").trim(), 10);
  const rawResultsPage = parseInt(String(req?.query?.results_page || "").trim(), 10);
  const resultsPageSize = Number.isInteger(rawResultsPageSize) && rawResultsPageSize > 0
    ? Math.min(rawResultsPageSize, 100)
    : null;
  const resultsPage = Number.isInteger(rawResultsPage) && rawResultsPage > 0
    ? rawResultsPage
    : 1;
  const resultsBeforeValue = String(req?.query?.results_before || "").trim();
  const resultsBeforeTs = Date.parse(resultsBeforeValue);
  const hasResultsPagination = resultsPageSize && Number.isFinite(resultsBeforeTs);
  const resultsBeforeIso = hasResultsPagination ? new Date(resultsBeforeTs).toISOString() : null;
  const matchFilterClauses = [
    "m.deleted_at IS NULL",
    `${tournamentTypeSql("t")} = 'Teams'`,
    `${tournamentAccessTypeSql("t")} = 'Official'`,
  ];
  const matchFilterParams = [];

  if (associationFilter) {
    matchFilterClauses.push(`
      (
        upper(trim(COALESCE(m.team_1, ''))) = upper(trim(?))
        OR upper(trim(COALESCE(m.team_2, ''))) = upper(trim(?))
      )
    `);
    matchFilterParams.push(associationFilter, associationFilter);
  }

  if (tournamentFilter) {
    matchFilterClauses.push("upper(trim(COALESCE(m.tournament_id, ''))) = upper(trim(?))");
    matchFilterParams.push(tournamentFilter);
  }

  if (yearFilter) {
    matchFilterClauses.push("trim(COALESCE(m.time_utc, '')) <> ''");
    matchFilterClauses.push("strftime('%Y', datetime(m.time_utc)) = ?");
    matchFilterParams.push(yearFilter);
  }

  if (playerFilter) {
    matchFilterClauses.push(`
      EXISTS (
        SELECT 1
        FROM duels fd
        LEFT JOIN profiles fp1
          ON trim(COALESCE(fp1.id, '')) = trim(COALESCE(fd.player_1_id, ''))
        LEFT JOIN profiles fp2
          ON trim(COALESCE(fp2.id, '')) = trim(COALESCE(fd.player_2_id, ''))
        WHERE fd.deleted_at IS NULL
          AND trim(COALESCE(fd.match_id, '')) = trim(COALESCE(m.id, ''))
          AND (
            lower(trim(COALESCE(fp1.bga_nickname, ''))) = lower(trim(?))
            OR lower(trim(COALESCE(fp2.bga_nickname, ''))) = lower(trim(?))
            OR trim(COALESCE(fd.player_1_id, '')) = trim(?)
            OR trim(COALESCE(fd.player_2_id, '')) = trim(?)
          )
      )
    `);
    matchFilterParams.push(playerFilter, playerFilter, playerFilter, playerFilter);
  }

  const whereSql = matchFilterClauses.join("\n          AND ");
  const selectMatchFields = `
    SELECT
      m.id,
      m.tournament_id,
      m.time_utc,
      m.lineup_type,
      m.lineup_deadline_h,
      m.lineup_deadline_utc,
      m.number_of_duels,
      m.team_1,
      m.team_2,
      m.status,
      m.dw1,
      m.dw2,
      m.gw1,
      m.gw2,
      m.rating,
      team1.name AS team_1_name,
      COALESCE(NULLIF(trim(team1.flag), ''), NULLIF(trim(team1.logo), '')) AS team_1_flag,
      team2.name AS team_2_name,
      COALESCE(NULLIF(trim(team2.flag), ''), NULLIF(trim(team2.logo), '')) AS team_2_flag,
      t.name AS tournament_name,
      t.short_title AS tournament_short_title,
      t.logo AS tournament_logo,
      t.link AS tournament_link,
      ${tournamentTypeSql("t")} AS tournament_type
    FROM matches m
    JOIN tournaments t
      ON upper(trim(COALESCE(t.id, ''))) = upper(trim(COALESCE(m.tournament_id, '')))
    LEFT JOIN teams team1
      ON upper(trim(COALESCE(team1.id, ''))) = upper(trim(COALESCE(m.team_1, '')))
    LEFT JOIN teams team2
      ON upper(trim(COALESCE(team2.id, ''))) = upper(trim(COALESCE(m.team_2, '')))
    WHERE ${whereSql}
  `;

  const loadMatchRows = async () => {
    if (!hasResultsPagination) {
      const rows = await dbAllAsync(
        `
          ${selectMatchFields}
          ORDER BY datetime(COALESCE(m.time_utc, '1970-01-01 00:00:00')) DESC, m.id ASC
        `,
        matchFilterParams
      );
      return { rows, pagination: null };
    }

    const activeRows = await dbAllAsync(
      `
        ${selectMatchFields}
          AND (
            trim(COALESCE(m.time_utc, '')) = ''
            OR datetime(m.time_utc) >= datetime(?)
          )
        ORDER BY datetime(COALESCE(m.time_utc, '9999-12-31 23:59:59')) ASC, m.id ASC
      `,
      [...matchFilterParams, resultsBeforeIso]
    );
    const countRow = await dbGetAsync(
      `
        SELECT COUNT(*) AS total
        FROM matches m
        JOIN tournaments t
          ON upper(trim(COALESCE(t.id, ''))) = upper(trim(COALESCE(m.tournament_id, '')))
        WHERE ${whereSql}
          AND trim(COALESCE(m.time_utc, '')) <> ''
          AND datetime(m.time_utc) < datetime(?)
      `,
      [...matchFilterParams, resultsBeforeIso]
    );
    const totalResults = Number(countRow?.total) || 0;
    const totalPages = Math.max(1, Math.ceil(totalResults / resultsPageSize));
    const safePage = Math.min(resultsPage, totalPages);
    const offset = (safePage - 1) * resultsPageSize;
    const resultRows = await dbAllAsync(
      `
        ${selectMatchFields}
          AND trim(COALESCE(m.time_utc, '')) <> ''
          AND datetime(m.time_utc) < datetime(?)
        ORDER BY datetime(m.time_utc) DESC, m.id ASC
        LIMIT ? OFFSET ?
      `,
      [...matchFilterParams, resultsBeforeIso, resultsPageSize, offset]
    );

    return {
      rows: [...activeRows, ...resultRows],
      pagination: {
        results: {
          before: resultsBeforeIso,
          page: safePage,
          page_size: resultsPageSize,
          total: totalResults,
          total_pages: totalPages,
        },
      },
    };
  };

  try {
    const { rows: matchRows, pagination } = await loadMatchRows();
    const normalizedMatchIds = Array.from(new Set(
      (matchRows || [])
        .map((row) => String(row?.id || "").trim())
        .filter(Boolean)
    ));

    let duelRows = [];
    let gameRows = [];
    if (normalizedMatchIds.length) {
      const placeholders = normalizedMatchIds.map(() => "?").join(", ");
      duelRows = await dbAllAsync(
        `
          SELECT
            d.id,
            d.tournament_id,
            d.match_id,
            d.duel_number,
            d.duel_format,
            d.time_utc,
            d.player_1_id,
            COALESCE(NULLIF(trim(p1.bga_nickname), ''), trim(d.player_1_id)) AS player_1_name,
            p1.name AS player_1_real_name,
            p1.avatar AS player_1_avatar,
            p1.bga_elo AS player_1_elo,
            p1.gg_elo AS player_1_gg_elo,
            p1.gg_rating_position AS player_1_gg_rank,
            association1.name AS player_1_association_name,
            COALESCE(NULLIF(trim(association1.flag), ''), NULLIF(trim(association1.logo), '')) AS player_1_association_flag,
            d.player_2_id,
            COALESCE(NULLIF(trim(p2.bga_nickname), ''), trim(d.player_2_id)) AS player_2_name,
            p2.name AS player_2_real_name,
            p2.avatar AS player_2_avatar,
            p2.bga_elo AS player_2_elo,
            p2.gg_elo AS player_2_gg_elo,
            p2.gg_rating_position AS player_2_gg_rank,
            association2.name AS player_2_association_name,
            COALESCE(NULLIF(trim(association2.flag), ''), NULLIF(trim(association2.logo), '')) AS player_2_association_flag,
            d.dw1,
            d.dw2,
            d.rating,
            d.status
          FROM duels d
          LEFT JOIN profiles p1
            ON trim(COALESCE(p1.id, '')) = trim(COALESCE(d.player_1_id, ''))
          LEFT JOIN profiles p2
            ON trim(COALESCE(p2.id, '')) = trim(COALESCE(d.player_2_id, ''))
          LEFT JOIN teams association1
            ON upper(trim(COALESCE(association1.id, ''))) = upper(trim(COALESCE(p1.association, '')))
          LEFT JOIN teams association2
            ON upper(trim(COALESCE(association2.id, ''))) = upper(trim(COALESCE(p2.association, '')))
          WHERE d.deleted_at IS NULL
            AND trim(COALESCE(d.match_id, '')) IN (${placeholders})
          ORDER BY
            CASE WHEN d.duel_number IS NULL THEN 1 ELSE 0 END ASC,
            d.duel_number ASC,
            datetime(COALESCE(d.time_utc, '1970-01-01 00:00:00')) ASC,
            d.id ASC
        `,
        normalizedMatchIds
      );

      const normalizedDuelIds = Array.from(new Set(
        (duelRows || [])
          .map((row) => String(row?.id || "").trim())
          .filter(Boolean)
      ));
      if (normalizedDuelIds.length) {
        gameRows = await new Promise((resolve, reject) => {
          loadGamesByDuelIds(normalizedDuelIds, (gamesErr, rows) => {
            if (gamesErr) {
              reject(gamesErr);
              return;
            }
            resolve(rows || []);
          });
        });
      }
    }

    const streamRows = await new Promise((resolve, reject) => {
      loadStreamsByMatchIds(normalizedMatchIds, (streamsErr, rows) => {
        if (streamsErr) {
          reject(streamsErr);
          return;
        }
        resolve(rows || []);
      });
    });
    const streamsByMatchId = new Map();
    streamRows.forEach(row => {
      const matchId = normalizeText(row?.entity_id);
      if (!matchId) return;
      if (!streamsByMatchId.has(matchId)) streamsByMatchId.set(matchId, []);
      streamsByMatchId.get(matchId).push(row);
    });

    const gamesByDuelId = new Map();
    (gameRows || []).forEach((row) => {
      const duelId = String(row?.duel_id || "").trim();
      if (!duelId) return;
      if (!gamesByDuelId.has(duelId)) {
        gamesByDuelId.set(duelId, []);
      }
      gamesByDuelId.get(duelId).push({
        id: row.id,
        duel_id: row.duel_id,
        bga_table_id: row.bga_table_id,
        game_number: row.game_number,
        player_1_score: row.player_1_score,
        player_2_score: row.player_2_score,
        player_1_rank: row.player_1_rank,
        player_2_rank: row.player_2_rank,
        player_1_clock: row.player_1_clock,
        player_2_clock: row.player_2_clock,
        status: row.status,
        carcassonne_lab_url: row.carcassonne_lab_url || null,
      });
    });

    const tournaments = Array.from(new Map(
      (matchRows || [])
        .map((row) => {
          const tournamentId = String(row?.tournament_id || "").trim();
          if (!tournamentId) return null;
          return [tournamentId, {
            id: tournamentId,
            name: row.tournament_name,
            short_title: row.tournament_short_title,
            logo: row.tournament_logo,
            link: row.tournament_link,
            type: "TEAM",
          }];
        })
        .filter(Boolean)
    ).values());

    return res.json({
      ok: true,
      tournaments,
      pagination: pagination || null,
      matches: (matchRows || []).map((row) => ({
        id: row.id,
        tournament_id: row.tournament_id,
        time_utc: row.time_utc,
        lineup_type: row.lineup_type,
        lineup_deadline_h: row.lineup_deadline_h,
        lineup_deadline_utc: row.lineup_deadline_utc,
        number_of_duels: row.number_of_duels,
        team_1: row.team_1,
        team_2: row.team_2,
        team_1_name: row.team_1_name,
        team_1_flag: row.team_1_flag,
        team_2_name: row.team_2_name,
        team_2_flag: row.team_2_flag,
        status: row.status,
        dw1: row.dw1,
        dw2: row.dw2,
        gw1: row.gw1,
        gw2: row.gw2,
        rating: row.rating,
        streams: (streamsByMatchId.get(normalizeText(row.id)) || []).map(stream => stream.link),
        streamers: (streamsByMatchId.get(normalizeText(row.id)) || []).map(stream => stream.streamer_avatar),
        tournament_name: row.tournament_name,
        tournament_short_title: row.tournament_short_title,
        tournament_logo: row.tournament_logo,
        tournament_link: row.tournament_link,
        tournament_type: row.tournament_type,
      })),
      duels: (duelRows || []).map((row) => ({
        id: row.id,
        tournament_id: row.tournament_id,
        match_id: row.match_id,
        duel_number: row.duel_number,
        duel_format: row.duel_format,
        time_utc: row.time_utc,
        player_1_id: row.player_1_id,
        player_1_name: row.player_1_name,
        player_1_real_name: row.player_1_real_name,
        player_1_avatar: row.player_1_avatar,
        player_1_elo: row.player_1_elo,
        player_1_gg_elo: row.player_1_gg_elo,
        player_1_gg_rank: row.player_1_gg_rank,
        player_1_association_name: row.player_1_association_name,
        player_1_association_flag: row.player_1_association_flag,
        player_2_id: row.player_2_id,
        player_2_name: row.player_2_name,
        player_2_real_name: row.player_2_real_name,
        player_2_avatar: row.player_2_avatar,
        player_2_elo: row.player_2_elo,
        player_2_gg_elo: row.player_2_gg_elo,
        player_2_gg_rank: row.player_2_gg_rank,
        player_2_association_name: row.player_2_association_name,
        player_2_association_flag: row.player_2_association_flag,
        dw1: row.dw1,
        dw2: row.dw2,
        rating: row.rating,
        status: row.status,
        games: gamesByDuelId.get(String(row.id || "").trim()) || [],
      })),
    });
  } catch (error) {
    return next(error);
  }
});

app.get("/public/team-official-matches/filters", async (_req, res, next) => {
  const officialTeamTournamentWhereSql = `
    ${tournamentTypeSql("t")} = 'Teams'
    AND ${tournamentAccessTypeSql("t")} = 'Official'
  `;

  try {
    const [yearRows, tournamentRows] = await Promise.all([
      dbAllAsync(
        `
          SELECT DISTINCT strftime('%Y', datetime(m.time_utc)) AS year
          FROM matches m
          JOIN tournaments t
            ON upper(trim(COALESCE(t.id, ''))) = upper(trim(COALESCE(m.tournament_id, '')))
          WHERE m.deleted_at IS NULL
            AND ${officialTeamTournamentWhereSql}
            AND trim(COALESCE(m.time_utc, '')) <> ''
            AND strftime('%Y', datetime(m.time_utc)) IS NOT NULL
          ORDER BY year DESC
        `
      ),
      dbAllAsync(
        `
          SELECT DISTINCT
            t.id,
            t.name,
            t.short_title,
            t.logo
          FROM tournaments t
          JOIN matches m
            ON upper(trim(COALESCE(m.tournament_id, ''))) = upper(trim(COALESCE(t.id, '')))
          WHERE m.deleted_at IS NULL
            AND ${officialTeamTournamentWhereSql}
          ORDER BY lower(trim(COALESCE(NULLIF(t.short_title, ''), NULLIF(t.name, ''), t.id))) ASC
        `
      ),
    ]);

    return res.json({
      ok: true,
      years: yearRows
        .map((row) => String(row?.year || "").trim())
        .filter(Boolean),
      tournaments: tournamentRows
        .map((row) => ({
          id: String(row?.id || "").trim(),
          name: String(row?.name || "").trim(),
          short_title: String(row?.short_title || "").trim(),
          logo: String(row?.logo || "").trim(),
        }))
        .filter((row) => row.id),
    });
  } catch (error) {
    return next(error);
  }
});

app.get("/public/challenge-duels", async (req, res, next) => {
  const normalizeText = (value) => String(value ?? "").trim();
  const associationFilter = normalizeText(req?.query?.association).toUpperCase();
  const playerFilter = normalizeText(req?.query?.player);
  const periodFilter = normalizeText(req?.query?.challenge_period || req?.query?.challengePeriod || req?.query?.period);
  const duelFilter = normalizeText(req?.query?.duel_id || req?.query?.duelId || req?.query?.duel);
  const rawResultsPageSize = parseInt(normalizeText(req?.query?.results_page_size), 10);
  const rawResultsPage = parseInt(normalizeText(req?.query?.results_page), 10);
  const resultsPageSize = Number.isInteger(rawResultsPageSize) && rawResultsPageSize > 0
    ? Math.min(rawResultsPageSize, 100)
    : null;
  const resultsPage = Number.isInteger(rawResultsPage) && rawResultsPage > 0 ? rawResultsPage : 1;
  const resultsBeforeValue = normalizeText(req?.query?.results_before);
  const resultsBeforeTs = Date.parse(resultsBeforeValue);
  const hasResultsPagination = resultsPageSize && Number.isFinite(resultsBeforeTs);
  const resultsBeforeIso = hasResultsPagination ? new Date(resultsBeforeTs).toISOString() : null;

  const filterClauses = [
    "d.deleted_at IS NULL",
    "d.source_type = 'challenge'",
    "trim(COALESCE(d.time_utc, '')) <> ''",
    "datetime(d.time_utc) IS NOT NULL",
    "lower(trim(COALESCE(d.status, ''))) <> 'cancelled'",
    "d.cancelled_at IS NULL",
  ];
  const filterParams = [];

  if (associationFilter) {
    filterClauses.push(`
      (
        upper(trim(COALESCE(p1.association, ''))) = upper(trim(?))
        OR upper(trim(COALESCE(p2.association, ''))) = upper(trim(?))
        OR upper(trim(COALESCE(a1.code, ''))) = upper(trim(?))
        OR upper(trim(COALESCE(a2.code, ''))) = upper(trim(?))
        OR upper(trim(COALESCE(t1.id, ''))) = upper(trim(?))
        OR upper(trim(COALESCE(t2.id, ''))) = upper(trim(?))
      )
    `);
    filterParams.push(
      associationFilter,
      associationFilter,
      associationFilter,
      associationFilter,
      associationFilter,
      associationFilter
    );
  }

  if (playerFilter) {
    filterClauses.push(`
      (
        lower(trim(COALESCE(p1.bga_nickname, ''))) = lower(trim(?))
        OR lower(trim(COALESCE(p2.bga_nickname, ''))) = lower(trim(?))
        OR trim(COALESCE(d.player_1_id, '')) = trim(?)
        OR trim(COALESCE(d.player_2_id, '')) = trim(?)
      )
    `);
    filterParams.push(playerFilter, playerFilter, playerFilter, playerFilter);
  }

  if (periodFilter) {
    filterClauses.push("trim(COALESCE(d.challenge_period_id, '')) = trim(?)");
    filterParams.push(periodFilter);
  }

  if (duelFilter) {
    filterClauses.push("trim(COALESCE(d.id, '')) = trim(?)");
    filterParams.push(duelFilter);
  }

  const whereSql = filterClauses.join("\n          AND ");
  const selectDuelFields = `
    SELECT
      d.id,
      d.challenge_period_id,
      d.challenge_request_id,
      d.created_at,
      d.time_utc,
      d.duel_format,
      d.player_1_id,
      COALESCE(NULLIF(trim(p1.bga_nickname), ''), trim(d.player_1_id)) AS player_1_name,
      p1.name AS player_1_real_name,
      p1.avatar AS player_1_avatar,
      p1.bga_elo AS player_1_bga_elo,
      p1.gg_elo AS player_1_gg_elo,
      p1.gg_rating_position AS player_1_gg_rank,
      COALESCE(NULLIF(trim(t1.name), ''), NULLIF(trim(a1.name), ''), NULLIF(trim(p1.association), '')) AS player_1_association_name,
      COALESCE(NULLIF(trim(t1.flag), ''), NULLIF(trim(t1.logo), ''), NULLIF(trim(a1.flag), '')) AS player_1_association_flag,
      d.player_2_id,
      COALESCE(NULLIF(trim(p2.bga_nickname), ''), trim(d.player_2_id)) AS player_2_name,
      p2.name AS player_2_real_name,
      p2.avatar AS player_2_avatar,
      p2.bga_elo AS player_2_bga_elo,
      p2.gg_elo AS player_2_gg_elo,
      p2.gg_rating_position AS player_2_gg_rank,
      COALESCE(NULLIF(trim(t2.name), ''), NULLIF(trim(a2.name), ''), NULLIF(trim(p2.association), '')) AS player_2_association_name,
      COALESCE(NULLIF(trim(t2.flag), ''), NULLIF(trim(t2.logo), ''), NULLIF(trim(a2.flag), '')) AS player_2_association_flag,
      d.dw1,
      d.dw2,
      d.gg_rating,
      d.status,
      cp.name AS challenge_period_name,
      cp.short_name AS challenge_period_short_name,
      cp.logo AS challenge_period_logo,
      cp.play_starts_at AS challenge_period_play_starts_at
    FROM duels d
    LEFT JOIN challenge_periods cp
      ON trim(COALESCE(cp.id, '')) = trim(COALESCE(d.challenge_period_id, ''))
    LEFT JOIN profiles p1
      ON trim(COALESCE(p1.id, '')) = trim(COALESCE(d.player_1_id, ''))
     AND p1.deleted_at IS NULL
    LEFT JOIN profiles p2
      ON trim(COALESCE(p2.id, '')) = trim(COALESCE(d.player_2_id, ''))
     AND p2.deleted_at IS NULL
    LEFT JOIN associations a1
      ON upper(trim(COALESCE(a1.code, ''))) = upper(trim(COALESCE(p1.association, '')))
      OR lower(trim(COALESCE(a1.name, ''))) = lower(trim(COALESCE(p1.association, '')))
    LEFT JOIN associations a2
      ON upper(trim(COALESCE(a2.code, ''))) = upper(trim(COALESCE(p2.association, '')))
      OR lower(trim(COALESCE(a2.name, ''))) = lower(trim(COALESCE(p2.association, '')))
    LEFT JOIN teams t1
      ON upper(trim(COALESCE(t1.id, ''))) = upper(trim(COALESCE(p1.association, '')))
      OR lower(trim(COALESCE(t1.name, ''))) = lower(trim(COALESCE(p1.association, '')))
      OR upper(trim(COALESCE(t1.id, ''))) = upper(trim(COALESCE(a1.code, '')))
    LEFT JOIN teams t2
      ON upper(trim(COALESCE(t2.id, ''))) = upper(trim(COALESCE(p2.association, '')))
      OR lower(trim(COALESCE(t2.name, ''))) = lower(trim(COALESCE(p2.association, '')))
      OR upper(trim(COALESCE(t2.id, ''))) = upper(trim(COALESCE(a2.code, '')))
    WHERE ${whereSql}
  `;

  const mapGameRow = (row) => ({
    id: row.id,
    duel_id: row.duel_id,
    bga_table_id: row.bga_table_id,
    game_number: row.game_number,
    player_1_score: row.player_1_score,
    player_2_score: row.player_2_score,
    player_1_rank: row.player_1_rank,
    player_2_rank: row.player_2_rank,
    player_1_clock: row.player_1_clock,
    player_2_clock: row.player_2_clock,
    status: row.status,
    carcassonne_lab_url: row.carcassonne_lab_url || null,
    board_stats: parseJsonOrNull(row.board_stats_json),
    meeple_stats: parseJsonOrNull(row.meeple_stats_json),
    scoring: parseJsonOrNull(row.scoring_json),
    player_time: parseJsonOrNull(row.player_time_json),
  });

  try {
    let duelRows = [];
    let pagination = null;
    if (!hasResultsPagination) {
      duelRows = await dbAllAsync(
        `
          ${selectDuelFields}
          ORDER BY datetime(d.time_utc) DESC, d.id ASC
        `,
        filterParams
      );
    } else {
      const activeRows = await dbAllAsync(
        `
          ${selectDuelFields}
            AND datetime(d.time_utc) >= datetime(?)
          ORDER BY datetime(d.time_utc) ASC, d.id ASC
        `,
        [...filterParams, resultsBeforeIso]
      );
      const countRow = await dbGetAsync(
        `
          SELECT COUNT(*) AS total
          FROM duels d
          LEFT JOIN challenge_periods cp
            ON trim(COALESCE(cp.id, '')) = trim(COALESCE(d.challenge_period_id, ''))
          LEFT JOIN profiles p1
            ON trim(COALESCE(p1.id, '')) = trim(COALESCE(d.player_1_id, ''))
           AND p1.deleted_at IS NULL
          LEFT JOIN profiles p2
            ON trim(COALESCE(p2.id, '')) = trim(COALESCE(d.player_2_id, ''))
           AND p2.deleted_at IS NULL
          LEFT JOIN associations a1
            ON upper(trim(COALESCE(a1.code, ''))) = upper(trim(COALESCE(p1.association, '')))
            OR lower(trim(COALESCE(a1.name, ''))) = lower(trim(COALESCE(p1.association, '')))
          LEFT JOIN associations a2
            ON upper(trim(COALESCE(a2.code, ''))) = upper(trim(COALESCE(p2.association, '')))
            OR lower(trim(COALESCE(a2.name, ''))) = lower(trim(COALESCE(p2.association, '')))
          LEFT JOIN teams t1
            ON upper(trim(COALESCE(t1.id, ''))) = upper(trim(COALESCE(p1.association, '')))
            OR lower(trim(COALESCE(t1.name, ''))) = lower(trim(COALESCE(p1.association, '')))
            OR upper(trim(COALESCE(t1.id, ''))) = upper(trim(COALESCE(a1.code, '')))
          LEFT JOIN teams t2
            ON upper(trim(COALESCE(t2.id, ''))) = upper(trim(COALESCE(p2.association, '')))
            OR lower(trim(COALESCE(t2.name, ''))) = lower(trim(COALESCE(p2.association, '')))
            OR upper(trim(COALESCE(t2.id, ''))) = upper(trim(COALESCE(a2.code, '')))
          WHERE ${whereSql}
            AND datetime(d.time_utc) < datetime(?)
        `,
        [...filterParams, resultsBeforeIso]
      );
      const totalResults = Number(countRow?.total) || 0;
      const totalPages = Math.max(1, Math.ceil(totalResults / resultsPageSize));
      const safePage = Math.min(resultsPage, totalPages);
      const offset = (safePage - 1) * resultsPageSize;
      const resultRows = await dbAllAsync(
        `
          ${selectDuelFields}
            AND datetime(d.time_utc) < datetime(?)
          ORDER BY datetime(d.time_utc) DESC, d.id ASC
          LIMIT ? OFFSET ?
        `,
        [...filterParams, resultsBeforeIso, resultsPageSize, offset]
      );
      duelRows = [...activeRows, ...resultRows];
      pagination = {
        results: {
          before: resultsBeforeIso,
          page: safePage,
          page_size: resultsPageSize,
          total: totalResults,
          total_pages: totalPages,
        },
      };
    }

    const duelIds = Array.from(new Set(
      duelRows
        .map((row) => String(row?.id || "").trim())
        .filter(Boolean)
    ));

    const [gameRows, streamRows] = await Promise.all([
      new Promise((resolve, reject) => {
        loadGamesByDuelIds(duelIds, (gamesErr, rows) => {
          if (gamesErr) reject(gamesErr);
          else resolve(rows || []);
        });
      }),
      new Promise((resolve, reject) => {
        loadStreamsByDuelIds(duelIds, (streamsErr, rows) => {
          if (streamsErr) reject(streamsErr);
          else resolve(rows || []);
        });
      }),
    ]);

    const gamesByDuelId = new Map();
    (gameRows || []).forEach((row) => {
      const duelId = String(row?.duel_id || "").trim();
      if (!duelId) return;
      if (!gamesByDuelId.has(duelId)) gamesByDuelId.set(duelId, []);
      gamesByDuelId.get(duelId).push(mapGameRow(row));
    });

    const streamsByDuelId = new Map();
    (streamRows || []).forEach((row) => {
      const duelId = String(row?.entity_id || "").trim();
      if (!duelId) return;
      if (!streamsByDuelId.has(duelId)) streamsByDuelId.set(duelId, []);
      streamsByDuelId.get(duelId).push(row);
    });

    const periods = Array.from(new Map(
      duelRows
        .map((row) => {
          const id = String(row?.challenge_period_id || "").trim();
          if (!id) return null;
          return [id, {
            id,
            name: String(row?.challenge_period_name || id).trim(),
            short_name: String(row?.challenge_period_short_name || "").trim(),
            logo: String(row?.challenge_period_logo || "").trim(),
            play_starts_at: row.challenge_period_play_starts_at || null,
          }];
        })
        .filter(Boolean)
    ).values());

    return res.json({
      ok: true,
      challenge_periods: periods,
      pagination,
      duels: duelRows.map((row) => {
        const streams = streamsByDuelId.get(String(row.id || "").trim()) || [];
        return {
          id: row.id,
          challenge_period_id: row.challenge_period_id,
          challenge_request_id: row.challenge_request_id,
          challenge_period_name: row.challenge_period_name,
          challenge_period_short_name: row.challenge_period_short_name,
          challenge_period_logo: row.challenge_period_logo,
          challenge_period_play_starts_at: row.challenge_period_play_starts_at,
          created_at: row.created_at,
          time_utc: row.time_utc,
          duel_format: row.duel_format,
          player_1_id: row.player_1_id,
          player_1_name: row.player_1_name,
          player_1_real_name: row.player_1_real_name,
          player_1_avatar: row.player_1_avatar,
          player_1_bga_elo: row.player_1_bga_elo,
          player_1_gg_elo: row.player_1_gg_elo,
          player_1_gg_rank: row.player_1_gg_rank,
          player_1_association_name: row.player_1_association_name,
          player_1_association_flag: row.player_1_association_flag,
          player_2_id: row.player_2_id,
          player_2_name: row.player_2_name,
          player_2_real_name: row.player_2_real_name,
          player_2_avatar: row.player_2_avatar,
          player_2_bga_elo: row.player_2_bga_elo,
          player_2_gg_elo: row.player_2_gg_elo,
          player_2_gg_rank: row.player_2_gg_rank,
          player_2_association_name: row.player_2_association_name,
          player_2_association_flag: row.player_2_association_flag,
          dw1: row.dw1,
          dw2: row.dw2,
          gg_rating: row.gg_rating,
          status: row.status,
          games: gamesByDuelId.get(String(row.id || "").trim()) || [],
          streams: streams.map((stream) => stream.link).filter(Boolean),
          streamers: streams.map((stream) => stream.streamer_avatar).filter(Boolean),
        };
      }),
    });
  } catch (error) {
    return next(error);
  }
});

app.get("/public/challenge-duels/filters", async (_req, res, next) => {
  try {
    const periodRows = await dbAllAsync(
      `
        SELECT
          id,
          name,
          short_name,
          logo,
          play_starts_at
        FROM challenge_periods
        WHERE trim(COALESCE(id, '')) <> ''
          AND lower(trim(COALESCE(status, ''))) <> 'cancelled'
        ORDER BY
          CASE WHEN play_starts_at IS NULL OR trim(play_starts_at) = '' OR datetime(play_starts_at) IS NULL THEN 1 ELSE 0 END ASC,
          datetime(play_starts_at) DESC,
          lower(trim(COALESCE(name, id))) ASC
      `
    );

    return res.json({
      ok: true,
      challenge_periods: (periodRows || [])
        .map((row) => ({
          id: String(row?.id || "").trim(),
          name: String(row?.name || "").trim(),
          short_name: String(row?.short_name || "").trim(),
          logo: String(row?.logo || "").trim(),
          play_starts_at: row?.play_starts_at || null,
        }))
        .filter((row) => row.id),
    });
  } catch (error) {
    return next(error);
  }
});

app.get("/public/friendly-matches", (req, res, next) => {
  const tournamentId = "Friendly-Matches";
  const normalizeText = (value) => String(value ?? "").trim();
  const associationFilter = normalizeText(req?.query?.association).toUpperCase();
  const playerFilter = normalizeText(req?.query?.player);
  const rawYear = parseInt(normalizeText(req?.query?.year), 10);
  const yearFilter = Number.isInteger(rawYear) && rawYear >= 2000 && rawYear <= 3000
    ? String(rawYear)
    : "";
  const rawResultsPageSize = parseInt(String(req?.query?.results_page_size || "").trim(), 10);
  const rawResultsPage = parseInt(String(req?.query?.results_page || "").trim(), 10);
  const resultsPageSize = Number.isInteger(rawResultsPageSize) && rawResultsPageSize > 0
    ? Math.min(rawResultsPageSize, 100)
    : null;
  const resultsPage = Number.isInteger(rawResultsPage) && rawResultsPage > 0
    ? rawResultsPage
    : 1;
  const resultsBeforeValue = String(req?.query?.results_before || "").trim();
  const resultsBeforeTs = Date.parse(resultsBeforeValue);
  const hasResultsPagination = resultsPageSize && Number.isFinite(resultsBeforeTs);
  const resultsBeforeIso = hasResultsPagination ? new Date(resultsBeforeTs).toISOString() : null;
  const matchFilterClauses = [
    "m.deleted_at IS NULL",
    "upper(trim(COALESCE(m.tournament_id, ''))) = upper(trim(?))",
  ];
  const matchFilterParams = [tournamentId];

  if (associationFilter) {
    matchFilterClauses.push(`
      (
        upper(trim(COALESCE(m.team_1, ''))) = upper(trim(?))
        OR upper(trim(COALESCE(m.team_2, ''))) = upper(trim(?))
      )
    `);
    matchFilterParams.push(associationFilter, associationFilter);
  }

  if (yearFilter) {
    matchFilterClauses.push("trim(COALESCE(m.time_utc, '')) <> ''");
    matchFilterClauses.push("strftime('%Y', datetime(m.time_utc)) = ?");
    matchFilterParams.push(yearFilter);
  }

  if (playerFilter) {
    matchFilterClauses.push(`
      EXISTS (
        SELECT 1
        FROM duels fd
        LEFT JOIN profiles fp1
          ON trim(COALESCE(fp1.id, '')) = trim(COALESCE(fd.player_1_id, ''))
        LEFT JOIN profiles fp2
          ON trim(COALESCE(fp2.id, '')) = trim(COALESCE(fd.player_2_id, ''))
        WHERE fd.deleted_at IS NULL
          AND trim(COALESCE(fd.match_id, '')) = trim(COALESCE(m.id, ''))
          AND (
            lower(trim(COALESCE(fp1.bga_nickname, ''))) = lower(trim(?))
            OR lower(trim(COALESCE(fp2.bga_nickname, ''))) = lower(trim(?))
            OR trim(COALESCE(fd.player_1_id, '')) = trim(?)
            OR trim(COALESCE(fd.player_2_id, '')) = trim(?)
          )
      )
    `);
    matchFilterParams.push(playerFilter, playerFilter, playerFilter, playerFilter);
  }

  return db.get(
    `
      SELECT
        t.id,
        t.name,
        t.short_title,
        t.logo,
        t.link
      FROM tournaments t
      WHERE upper(trim(t.id)) = upper(trim(?))
      LIMIT 1
    `,
    [tournamentId],
    (tournamentErr, tournamentRow) => {
      if (tournamentErr) return next(tournamentErr);
      if (!tournamentRow) {
        return res.json({ ok: true, tournament: null, matches: [], duels: [] });
      }

      const selectMatchFields = `
        SELECT
          m.id,
          m.tournament_id,
          m.time_utc,
          m.lineup_type,
          m.lineup_deadline_h,
          m.lineup_deadline_utc,
          m.number_of_duels,
          m.team_1,
          m.team_2,
          m.status,
          m.dw1,
          m.dw2,
          m.gw1,
          m.gw2,
          m.rating,
          team1.name AS team_1_name,
          COALESCE(NULLIF(trim(team1.flag), ''), NULLIF(trim(team1.logo), '')) AS team_1_flag,
          team2.name AS team_2_name,
          COALESCE(NULLIF(trim(team2.flag), ''), NULLIF(trim(team2.logo), '')) AS team_2_flag
        FROM matches m
        LEFT JOIN teams team1
          ON upper(trim(COALESCE(team1.id, ''))) = upper(trim(COALESCE(m.team_1, '')))
        LEFT JOIN teams team2
          ON upper(trim(COALESCE(team2.id, ''))) = upper(trim(COALESCE(m.team_2, '')))
        WHERE ${matchFilterClauses.join("\n          AND ")}
      `;

      const loadMatchRows = (callback) => {
        if (!hasResultsPagination) {
          return db.all(
            `
              ${selectMatchFields}
              ORDER BY datetime(COALESCE(m.time_utc, '1970-01-01 00:00:00')) DESC, m.id ASC
            `,
            matchFilterParams,
            (matchesErr, matchRows) => callback(matchesErr, matchRows || [], null)
          );
        }

        return db.all(
          `
              ${selectMatchFields}
              AND (
                trim(COALESCE(m.time_utc, '')) = ''
                OR datetime(m.time_utc) >= datetime(?)
              )
            ORDER BY datetime(COALESCE(m.time_utc, '9999-12-31 23:59:59')) ASC, m.id ASC
          `,
          [...matchFilterParams, resultsBeforeIso],
          (activeMatchesErr, activeMatchRows) => {
            if (activeMatchesErr) return callback(activeMatchesErr);

            return db.get(
              `
                SELECT COUNT(*) AS total
                FROM matches m
                WHERE ${matchFilterClauses.join("\n                  AND ")}
                  AND trim(COALESCE(m.time_utc, '')) <> ''
                  AND datetime(m.time_utc) < datetime(?)
              `,
              [...matchFilterParams, resultsBeforeIso],
              (countErr, countRow) => {
                if (countErr) return callback(countErr);

                const totalResults = Number(countRow?.total) || 0;
                const totalPages = Math.max(1, Math.ceil(totalResults / resultsPageSize));
                const safePage = Math.min(resultsPage, totalPages);
                const offset = (safePage - 1) * resultsPageSize;

                return db.all(
                  `
                    ${selectMatchFields}
                    AND trim(COALESCE(m.time_utc, '')) <> ''
                    AND datetime(m.time_utc) < datetime(?)
                    ORDER BY datetime(m.time_utc) DESC, m.id ASC
                    LIMIT ? OFFSET ?
                  `,
                  [...matchFilterParams, resultsBeforeIso, resultsPageSize, offset],
                  (resultsErr, resultsMatchRows) => {
                    if (resultsErr) return callback(resultsErr);
                    return callback(
                      null,
                      [...(activeMatchRows || []), ...(resultsMatchRows || [])],
                      {
                        results: {
                          before: resultsBeforeIso,
                          page: safePage,
                          page_size: resultsPageSize,
                          total: totalResults,
                          total_pages: totalPages,
                        },
                      }
                    );
                  }
                );
              }
            );
          }
        );
      };

      return loadMatchRows((matchesErr, matchRows, pagination) => {
          if (matchesErr) return next(matchesErr);

          const normalizedMatchIds = Array.from(new Set(
            (matchRows || [])
              .map((row) => String(row?.id || "").trim())
              .filter(Boolean)
          ));

          const finalize = (duelRows, gameRows = []) => {
            const gamesByDuelId = new Map();
            (gameRows || []).forEach((row) => {
              const duelId = String(row?.duel_id || "").trim();
              if (!duelId) return;
              if (!gamesByDuelId.has(duelId)) {
                gamesByDuelId.set(duelId, []);
              }
              gamesByDuelId.get(duelId).push({
                id: row.id,
                duel_id: row.duel_id,
                bga_table_id: row.bga_table_id,
                game_number: row.game_number,
                player_1_score: row.player_1_score,
                player_2_score: row.player_2_score,
                player_1_rank: row.player_1_rank,
                player_2_rank: row.player_2_rank,
                player_1_clock: row.player_1_clock,
                player_2_clock: row.player_2_clock,
                status: row.status,
              });
            });

            return res.json({
              ok: true,
              tournament: {
                id: tournamentRow.id,
                name: tournamentRow.name,
                short_title: tournamentRow.short_title,
                logo: tournamentRow.logo,
                link: tournamentRow.link,
                type: "TEAM",
              },
              pagination: pagination || null,
              matches: (matchRows || []).map((row) => ({
                id: row.id,
                tournament_id: row.tournament_id,
                time_utc: row.time_utc,
                lineup_type: row.lineup_type,
                lineup_deadline_h: row.lineup_deadline_h,
                lineup_deadline_utc: row.lineup_deadline_utc,
                number_of_duels: row.number_of_duels,
                team_1: row.team_1,
                team_2: row.team_2,
                team_1_name: row.team_1_name,
                team_1_flag: row.team_1_flag,
                team_2_name: row.team_2_name,
                team_2_flag: row.team_2_flag,
                status: row.status,
                dw1: row.dw1,
                dw2: row.dw2,
                gw1: row.gw1,
                gw2: row.gw2,
                rating: row.rating,
              })),
              duels: (duelRows || []).map((row) => ({
                id: row.id,
                match_id: row.match_id,
                duel_number: row.duel_number,
                duel_format: row.duel_format,
                time_utc: row.time_utc,
                player_1_id: row.player_1_id,
                player_1_name: row.player_1_name,
                player_1_elo: row.player_1_elo,
                player_2_id: row.player_2_id,
                player_2_name: row.player_2_name,
                player_2_elo: row.player_2_elo,
                dw1: row.dw1,
                dw2: row.dw2,
                rating: row.rating,
                status: row.status,
                games: gamesByDuelId.get(String(row.id || "").trim()) || [],
              })),
            });
          };

          if (!normalizedMatchIds.length) {
            return finalize([]);
          }

          const placeholders = normalizedMatchIds.map(() => "?").join(", ");
          return db.all(
            `
              SELECT
                d.id,
                d.match_id,
                d.duel_number,
                d.duel_format,
                d.time_utc,
                d.player_1_id,
                COALESCE(NULLIF(trim(p1.bga_nickname), ''), trim(d.player_1_id)) AS player_1_name,
                p1.bga_elo AS player_1_elo,
                d.player_2_id,
                COALESCE(NULLIF(trim(p2.bga_nickname), ''), trim(d.player_2_id)) AS player_2_name,
                p2.bga_elo AS player_2_elo,
                d.dw1,
                d.dw2,
                d.rating,
                d.status
              FROM duels d
              LEFT JOIN profiles p1
                ON trim(COALESCE(p1.id, '')) = trim(COALESCE(d.player_1_id, ''))
              LEFT JOIN profiles p2
                ON trim(COALESCE(p2.id, '')) = trim(COALESCE(d.player_2_id, ''))
              WHERE d.deleted_at IS NULL
                AND upper(trim(COALESCE(d.tournament_id, ''))) = upper(trim(?))
                AND trim(COALESCE(d.match_id, '')) IN (${placeholders})
              ORDER BY
                CASE WHEN d.duel_number IS NULL THEN 1 ELSE 0 END ASC,
                d.duel_number ASC,
                datetime(COALESCE(d.time_utc, '1970-01-01 00:00:00')) ASC,
                d.id ASC
            `,
            [tournamentId, ...normalizedMatchIds],
            (duelsErr, duelRows) => {
              if (duelsErr) return next(duelsErr);
              const normalizedDuelIds = Array.from(new Set(
                (duelRows || [])
                  .map((row) => String(row?.id || "").trim())
                  .filter(Boolean)
              ));
              if (!normalizedDuelIds.length) {
                return finalize(duelRows || [], []);
              }
              return loadGamesByDuelIds(normalizedDuelIds, (gamesErr, gameRows) => {
                if (gamesErr) return next(gamesErr);
                return finalize(duelRows || [], gameRows || []);
              });
            }
          );
        });
    }
  );
});

app.get("/public/friendly-matches/filters", async (_req, res, next) => {
  const tournamentId = "Friendly-Matches";

  try {
    const yearRows = await dbAllAsync(
      `
        SELECT DISTINCT strftime('%Y', datetime(m.time_utc)) AS year
        FROM matches m
        WHERE m.deleted_at IS NULL
          AND upper(trim(COALESCE(m.tournament_id, ''))) = upper(trim(?))
          AND trim(COALESCE(m.time_utc, '')) <> ''
          AND strftime('%Y', datetime(m.time_utc)) IS NOT NULL
        ORDER BY year DESC
      `,
      [tournamentId]
    );

    return res.json({
      ok: true,
      years: yearRows
        .map((row) => String(row?.year || "").trim())
        .filter(Boolean),
    });
  } catch (error) {
    return next(error);
  }
});

app.get("/public/friendly-matches/players", async (req, res, next) => {
  const tournamentId = "Friendly-Matches";
  const query = String(req?.query?.query || "").trim();
  const rawLimit = parseInt(String(req?.query?.limit || "").trim(), 10);
  const limit = Number.isInteger(rawLimit) && rawLimit > 0 ? Math.min(rawLimit, 50) : 20;

  if (!query) {
    return res.json({ ok: true, players: [] });
  }

  try {
    const rows = await dbAllAsync(
      `
        SELECT DISTINCT
          p.id,
          p.bga_nickname
        FROM profiles p
        JOIN duels d
          ON trim(COALESCE(p.id, '')) = trim(COALESCE(d.player_1_id, ''))
          OR trim(COALESCE(p.id, '')) = trim(COALESCE(d.player_2_id, ''))
        JOIN matches m
          ON trim(COALESCE(m.id, '')) = trim(COALESCE(d.match_id, ''))
        WHERE p.deleted_at IS NULL
          AND d.deleted_at IS NULL
          AND m.deleted_at IS NULL
          AND upper(trim(COALESCE(m.tournament_id, ''))) = upper(trim(?))
          AND trim(COALESCE(p.bga_nickname, '')) <> ''
          AND lower(COALESCE(p.bga_nickname, '')) LIKE lower(?)
        ORDER BY lower(trim(COALESCE(p.bga_nickname, ''))) ASC, trim(COALESCE(p.id, '')) ASC
        LIMIT ?
      `,
      [tournamentId, `${query}%`, limit]
    );

    return res.json({
      ok: true,
      players: rows.map((row) => ({
        id: row.id,
        bga_nickname: row.bga_nickname,
      })),
    });
  } catch (error) {
    return next(error);
  }
});

function resolveOfficialMatchCaptainTeamId(tournament, userAssociation, team1Value, team2Value) {
  if (getTournamentAccessType(tournament) !== TOURNAMENT_ACCESS_TYPES.OFFICIAL) {
    return null;
  }
  if (!tournament?.has_access) {
    return null;
  }

  const team1 = String(team1Value || "").trim().toUpperCase();
  const team2 = String(team2Value || "").trim().toUpperCase();
  const allowedMatchTeams = new Set([team1, team2].filter(Boolean));
  const candidates = new Set(
    normalizeTournamentCaptainTeamIds(tournament?.captain_team_ids)
      .filter((teamId) => allowedMatchTeams.has(teamId))
  );
  const association = String(userAssociation || "").trim().toUpperCase();
  // Admin is the effective access role even when the user also captains a team.
  // Only the legacy captain role may use association membership as a fallback.
  if (
    tournament?.access_role === TOURNAMENT_ACCESS_ROLES.CAPTAIN
    && tournament?.access_via_access_users === true
    && allowedMatchTeams.has(association)
  ) {
    candidates.add(association);
  }
  return candidates.size === 1 ? Array.from(candidates)[0] : null;
}

async function loadMatchTimeProposalContext(matchId, user) {
  const normalizedMatchId = String(matchId || "").trim();
  const match = await dbGetAsync(
    `
      SELECT
        id,
        tournament_id,
        time_utc,
        proposed_time_utc,
        proposed_time_by_team_id,
        proposed_time_status,
        lineup_type,
        lineup_deadline_h,
        lineup_deadline_utc,
        lineups_published_at,
        team_1_lineup_added,
        team_2_lineup_added,
        team_1,
        team_2,
        status,
        dw1,
        dw2,
        gw1,
        gw2,
        rating,
        gg_rating
      FROM matches
      WHERE id = ?
        AND deleted_at IS NULL
      LIMIT 1
    `,
    [normalizedMatchId]
  );
  if (!match) {
    const error = new Error("Match not found");
    error.httpStatus = 404;
    throw error;
  }

  const tournament = await loadTournamentAccessForUserAsync(match.tournament_id, user);
  if (!tournament) {
    const error = new Error("Tournament not found");
    error.httpStatus = 404;
    throw error;
  }
  if (getTournamentAccessType(tournament) !== TOURNAMENT_ACCESS_TYPES.OFFICIAL) {
    const error = new Error("Time proposals are available only for official tournaments");
    error.httpStatus = 403;
    throw error;
  }
  if (String(match.status || "").trim().toLowerCase() !== "planned") {
    const error = new Error("Match time can be changed only while the match is Planned");
    error.httpStatus = 409;
    throw error;
  }

  const captainTeamId = resolveOfficialMatchCaptainTeamId(
    tournament,
    user?.association,
    match.team_1,
    match.team_2
  );
  if (!captainTeamId) {
    const error = new Error("Only a captain of one of the match teams can manage its time proposal");
    error.httpStatus = 403;
    throw error;
  }
  return { match, tournament, captainTeamId };
}

function matchTimeProposalSnapshotMatches(match, payload) {
  const currentTime = normalizeUtcTimestamp(match?.proposed_time_utc);
  const currentTeam = String(match?.proposed_time_by_team_id || "").trim().toUpperCase() || null;
  const currentStatus = normalizeNullableText(match?.proposed_time_status);
  const expectedTime = normalizeUtcTimestamp(payload?.expected_proposed_time_utc);
  const expectedTeam = String(payload?.expected_proposed_time_by_team_id || "").trim().toUpperCase() || null;
  const expectedStatus = normalizeNullableText(payload?.expected_proposed_time_status);
  return currentTime === expectedTime && currentTeam === expectedTeam && currentStatus === expectedStatus;
}

async function loadSecretLineupCaptainContext(matchId, user, options = {}) {
  const normalizedMatchId = String(matchId || "").trim();
  const match = await dbGetAsync(
    `
      SELECT
        id,
        tournament_id,
        time_utc,
        lineup_type,
        lineup_deadline_h,
        lineup_deadline_utc,
        lineups_published_at,
        number_of_duels,
        team_1,
        team_2,
        status,
        CASE
          WHEN datetime(lineup_deadline_utc) IS NOT NULL
            AND datetime(lineup_deadline_utc) <= CURRENT_TIMESTAMP
          THEN 1 ELSE 0
        END AS lineup_deadline_passed
      FROM matches
      WHERE trim(COALESCE(id, '')) = trim(?)
        AND deleted_at IS NULL
      LIMIT 1
    `,
    [normalizedMatchId]
  );
  if (!match) {
    const error = new Error("Match not found");
    error.httpStatus = 404;
    throw error;
  }
  if (String(match.status || "").trim().toLowerCase() !== "planned") {
    const error = new Error("A lineup can be managed only while the match is Planned");
    error.httpStatus = 409;
    throw error;
  }
  if (!isBlindLineupType(match.lineup_type)) {
    const error = new Error("Private lineup submission is available only for Blind lineups");
    error.httpStatus = 409;
    throw error;
  }
  if (!normalizeUtcTimestamp(match.time_utc) || !normalizeUtcTimestamp(match.lineup_deadline_utc)) {
    const error = new Error("The match time must be agreed before submitting a lineup");
    error.httpStatus = 409;
    throw error;
  }

  const tournament = await loadTournamentAccessForUserAsync(match.tournament_id, user);
  if (!tournament) {
    const error = new Error("Tournament not found");
    error.httpStatus = 404;
    throw error;
  }
  const captainTeamId = resolveOfficialMatchCaptainTeamId(
    tournament,
    user?.association,
    match.team_1,
    match.team_2
  );
  if (!captainTeamId) {
    const error = new Error("Only a captain of one of the match teams can manage its lineup");
    error.httpStatus = 403;
    throw error;
  }
  const submission = await dbGetAsync(
    `
      SELECT
        match_id,
        team_id,
        first_submitted_at,
        submitted_by,
        revision,
        updated_at
      FROM match_lineup_submissions
      WHERE trim(COALESCE(match_id, '')) = trim(?)
        AND upper(trim(COALESCE(team_id, ''))) = upper(trim(?))
        AND deleted_at IS NULL
      LIMIT 1
    `,
    [normalizedMatchId, captainTeamId]
  );
  const entries = submission
    ? await dbAllAsync(
        `
          SELECT position, player_id
          FROM match_lineup_entries
          WHERE trim(COALESCE(match_id, '')) = trim(?)
            AND upper(trim(COALESCE(team_id, ''))) = upper(trim(?))
            AND deleted_at IS NULL
          ORDER BY position ASC
        `,
        [normalizedMatchId, captainTeamId]
      )
    : [];
  const roster = options.includeRoster === true
    ? await dbAllAsync(
        `
          SELECT
            trim(tp.player_id) AS id,
            p.bga_nickname,
            p.name
          FROM tournament_players tp
          INNER JOIN profiles p
            ON trim(COALESCE(p.id, '')) = trim(COALESCE(tp.player_id, ''))
           AND p.deleted_at IS NULL
          WHERE upper(trim(COALESCE(tp.tournament_id, ''))) = upper(trim(?))
            AND upper(trim(COALESCE(tp.team_id, ''))) = upper(trim(?))
          ORDER BY
            COALESCE(tp.captain, 0) DESC,
            p.bga_nickname COLLATE NOCASE ASC,
            p.name COLLATE NOCASE ASC,
            p.id ASC
        `,
        [match.tournament_id, captainTeamId]
      )
    : null;
  return {
    match,
    tournament,
    captainTeamId,
    submission,
    entries,
    roster,
  };
}

function buildMySecretLineupResponse(context) {
  const submitted = !!context?.submission;
  const deadlinePassed = Number(context?.match?.lineup_deadline_passed) === 1;
  const published = !!context?.match?.lineups_published_at;
  return {
    team_id: context?.captainTeamId || null,
    player_ids: (context?.entries || [])
      .map((entry) => String(entry?.player_id || "").trim())
      .filter(Boolean),
    submitted,
    first_submitted_at: context?.submission?.first_submitted_at || null,
    updated_at: context?.submission?.updated_at || null,
    revision: Number(context?.submission?.revision) || 0,
    editable: !published && (!deadlinePassed || !submitted),
    deadline_passed: deadlinePassed,
    lineup_deadline_utc: context?.match?.lineup_deadline_utc || null,
    lineups_published_at: context?.match?.lineups_published_at || null,
    ...(Array.isArray(context?.roster) ? { available_players: context.roster } : {}),
  };
}

app.get("/matches/:id/my-lineup", requireAuthenticated, async (req, res) => {
  res.set("Cache-Control", "private, no-store");
  try {
    const context = await loadSecretLineupCaptainContext(req.params.id, req.user, {
      includeRoster: String(req.query?.include_players || "").trim() === "1",
    });
    return res.json({ ok: true, lineup: buildMySecretLineupResponse(context) });
  } catch (error) {
    if (error?.httpStatus) {
      return res.status(error.httpStatus).json({ ok: false, message: error.message });
    }
    console.error("Failed to load captain lineup", error);
    return res.status(500).json({ ok: false, message: "Failed to load lineup" });
  }
});

app.put("/matches/:id/my-lineup", requireAuthenticated, async (req, res) => {
  res.set("Cache-Control", "private, no-store");
  const playerIds = Array.isArray(req.body?.player_ids)
    ? req.body.player_ids.map((value) => String(value || "").trim()).filter(Boolean)
    : [];
  if (playerIds.length !== SECRET_LINEUP_SIZE) {
    return res.status(400).json({
      ok: false,
      message: `Exactly ${SECRET_LINEUP_SIZE} players are required`,
    });
  }
  if (new Set(playerIds).size !== playerIds.length) {
    return res.status(400).json({ ok: false, message: "A player cannot be selected more than once" });
  }

  let transactionOpen = false;
  try {
    await dbRunAsync("BEGIN IMMEDIATE TRANSACTION");
    transactionOpen = true;
    const context = await loadSecretLineupCaptainContext(req.params.id, req.user);
    const currentState = buildMySecretLineupResponse(context);
    if (currentState.lineups_published_at) {
      const error = new Error("The lineups have already been published");
      error.httpStatus = 409;
      throw error;
    }
    if (currentState.deadline_passed && currentState.submitted) {
      const error = new Error("The lineup deadline has passed; an already submitted lineup can no longer be changed");
      error.httpStatus = 409;
      throw error;
    }

    const rosterRows = await dbAllAsync(
      `
        SELECT trim(tp.player_id) AS player_id
        FROM tournament_players tp
        INNER JOIN profiles p
          ON trim(COALESCE(p.id, '')) = trim(COALESCE(tp.player_id, ''))
         AND p.deleted_at IS NULL
        WHERE upper(trim(COALESCE(tp.tournament_id, ''))) = upper(trim(?))
          AND upper(trim(COALESCE(tp.team_id, ''))) = upper(trim(?))
          AND trim(COALESCE(tp.player_id, '')) IN (${playerIds.map(() => "?").join(", ")})
      `,
      [context.match.tournament_id, context.captainTeamId, ...playerIds]
    );
    const rosterPlayerIds = new Set(rosterRows.map((row) => String(row?.player_id || "").trim()));
    const invalidPlayerId = playerIds.find((playerId) => !rosterPlayerIds.has(playerId));
    if (invalidPlayerId) {
      const error = new Error("Every selected player must belong to your tournament roster");
      error.httpStatus = 400;
      throw error;
    }

    const actorPlayerId = normalizeNullableText(req.user?.player_id ?? req.user?.bga_id);
    await dbRunAsync(
      `
        INSERT INTO match_lineup_submissions (
          match_id,
          team_id,
          first_submitted_at,
          submitted_by,
          revision,
          deleted_by,
          deleted_at,
          created_at,
          updated_at
        )
        VALUES (?, ?, CURRENT_TIMESTAMP, ?, 1, NULL, NULL, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
        ON CONFLICT(match_id, team_id) DO UPDATE SET
          first_submitted_at = CASE
            WHEN match_lineup_submissions.deleted_at IS NOT NULL THEN CURRENT_TIMESTAMP
            ELSE match_lineup_submissions.first_submitted_at
          END,
          submitted_by = excluded.submitted_by,
          revision = CASE
            WHEN match_lineup_submissions.deleted_at IS NOT NULL THEN 1
            ELSE match_lineup_submissions.revision + 1
          END,
          deleted_by = NULL,
          deleted_at = NULL,
          updated_at = CURRENT_TIMESTAMP
      `,
      [context.match.id, context.captainTeamId, actorPlayerId]
    );
    await dbRunAsync(
      `
        DELETE FROM match_lineup_entries
        WHERE trim(COALESCE(match_id, '')) = trim(?)
          AND upper(trim(COALESCE(team_id, ''))) = upper(trim(?))
      `,
      [context.match.id, context.captainTeamId]
    );
    for (let index = 0; index < playerIds.length; index += 1) {
      await dbRunAsync(
        `
          INSERT INTO match_lineup_entries (
            match_id,
            team_id,
            position,
            player_id,
            deleted_by,
            deleted_at,
            created_at,
            updated_at
          )
          VALUES (?, ?, ?, ?, NULL, NULL, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
        `,
        [context.match.id, context.captainTeamId, index + 1, playerIds[index]]
      );
    }
    await syncMatchLineupAddedFlags(context.match.id, actorPlayerId);

    const publishResult = await publishSecretLineupMatchInTransaction(
      db,
      context.match.id,
      actorPlayerId
    );
    await dbRunAsync("COMMIT");
    transactionOpen = false;

    const savedContext = await loadSecretLineupCaptainContext(context.match.id, req.user);
    const savedLineup = buildMySecretLineupResponse(savedContext);
    if (publishResult?.published) {
      await recomputeMatchAggregates(context.match.id, actorPlayerId).catch((error) => {
        console.error("Failed to recompute match after lineup publication", error);
      });
    }
    logAuditEvent({
      ...getAuditActor(req.user),
      event_type: currentState.submitted ? "secret_lineup.updated" : "secret_lineup.submitted",
      entity_type: "secret_lineup",
      action: currentState.submitted ? "update" : "create",
      record_id: `${context.match.id}:${context.captainTeamId}`,
      changes: {
        revision: {
          from: currentState.revision || null,
          to: savedLineup.revision,
        },
      },
      metadata: {
        match_id: context.match.id,
        team_id: context.captainTeamId,
        players_count: playerIds.length,
        published: !!publishResult?.published,
      },
    });
    return res.json({
      ok: true,
      lineup: savedLineup,
      published: !!publishResult?.published,
    });
  } catch (error) {
    if (transactionOpen) await dbRunAsync("ROLLBACK").catch(() => {});
    if (error?.httpStatus) {
      return res.status(error.httpStatus).json({ ok: false, message: error.message });
    }
    console.error("Failed to save captain lineup", error);
    return res.status(500).json({ ok: false, message: "Failed to save lineup" });
  }
});

app.post("/matches", (req, res) => {
  if (!req.user) {
    return res.status(401).json({ ok: false, message: "Unauthorized" });
  }

  const isAdmin = Number(req.user.admin) === 1;
  const isTeamCaptain = Number(req.user.team_captain) === 1;
  const userAssociation = String(req.user.association || "").trim().toUpperCase();
  const actorPlayerId = getActorPlayerId(req.user);

  const payload = req.body && typeof req.body === "object" ? req.body : {};
  const normalizeCode = (value) => String(value || "").trim().toUpperCase();
  const normalizeText = (value) => {
    const v = String(value ?? "").trim();
    return v === "" ? null : v;
  };
  const parseIntOrNull = (value) => {
    const raw = String(value ?? "").trim();
    if (!raw) return null;
    const n = Number(raw);
    if (!Number.isFinite(n)) return null;
    return Math.trunc(n);
  };
  const parseBooleanInteger = (value) => {
    if (value === true) return 1;
    if (value === false) return 0;
    const raw = String(value ?? "").trim().toLowerCase();
    if (!raw) return 0;
    if (raw === "1" || raw === "true" || raw === "yes") return 1;
    return 0;
  };
  const parseUtcIsoOrNull = (value) => {
    const raw = String(value ?? "").trim();
    if (!raw) return null;
    const ts = Date.parse(raw);
    if (!Number.isFinite(ts)) return null;
    return new Date(ts).toISOString();
  };
  const tournamentId = normalizeText(payload.tournament_id) || "Friendly-Matches";
  const team1 = normalizeCode(payload.team_1);
  const team2 = normalizeCode(payload.team_2);
  const team1Hint = normalizeText(payload.team_1_hint);
  const team2Hint = normalizeText(payload.team_2_hint);
  if (team1 && team2 && team1 === team2) {
    return res.status(400).json({ ok: false, message: "team_1 and team_2 must be different" });
  }
  const timeUtc = parseUtcIsoOrNull(payload.time_utc);

  const status = normalizeText(payload.status) || "Planned";
  if (status !== "Planned" && status !== "Done") {
    return res.status(400).json({ ok: false, message: "status must be Planned or Done" });
  }

  const dw1 = parseIntOrNull(payload.dw1);
  const dw2 = parseIntOrNull(payload.dw2);
  const gw1 = parseIntOrNull(payload.gw1);
  const gw2 = parseIntOrNull(payload.gw2);
  const nonNegative = [dw1, dw2, gw1, gw2].every((v) => v === null || v >= 0);
  if (!nonNegative) {
    return res.status(400).json({ ok: false, message: "dw1/dw2/gw1/gw2 must be empty or non-negative integers" });
  }
  const normalizedMatchScores = normalizePlannedMatchScores(status, dw1, dw2, gw1, gw2);
  const stage = normalizeText(payload.stage);
  const group = normalizeText(payload.group);
  const roundName = normalizeText(payload.round_name);
  const roundOrder = parseIntOrNull(payload.round_order);
  const roundDates = normalizeText(payload.round_dates);
  const roundShortName = normalizeText(payload.round_short_name);
  const matchShortName = normalizeText(payload.match_short_name);
  const thirdPlaceMatch = parseBooleanInteger(payload.third_place_match);
  const mainEvent = parseBooleanInteger(payload.main_event);
  const team1LineupAdded = 0;
  const team2LineupAdded = 0;
  const knockoutId = parseIntOrNull(payload.knockout_id);
  const nextGameWin = parseIntOrNull(payload.next_game_win);
  const nextGameLose = parseIntOrNull(payload.next_game_lose);
  const multipleEliminationStage = normalizeText(payload.multiple_elimination_stage);
  const badgeName = normalizeText(payload.badge_name);
  const badgeColor = normalizeText(payload.badge_color);

  const idFromPayload = normalizeText(payload.id);
  const generatedId = buildGeneratedMatchId(
    timeUtc,
    team1,
    team2,
    new Date().toISOString(),
  ) || `match-${randomUUID()}`;
  const matchId = idFromPayload || generatedId;

  return loadTournamentAccessForUser(tournamentId, req.user, (tournamentErr, tournament) => {
    if (tournamentErr) {
      return res.status(500).json({ ok: false, message: "Failed to validate tournament access" });
    }
    if (!tournament) {
      return res.status(404).json({ ok: false, message: "Tournament not found" });
    }
    if (getTournamentType(tournament) !== "Teams") {
      return res.status(400).json({ ok: false, message: "Team matches require a Teams tournament" });
    }

    const isClosedTournament = getTournamentAccessType(tournament) === TOURNAMENT_ACCESS_TYPES.OFFICIAL;
    const canManageClosedTournamentMatches = tournament.access_role === TOURNAMENT_ACCESS_ROLES.ADMIN;
    if (isClosedTournament) {
      if (!tournament.has_access || !canManageClosedTournamentMatches) {
        return res.status(403).json({ ok: false, message: "Forbidden" });
      }
    } else {
      if (!isAdmin && !isTeamCaptain) {
        return res.status(403).json({ ok: false, message: "Forbidden" });
      }
      if (!isAdmin && isTeamCaptain && (!userAssociation || team1 !== userAssociation)) {
        return res.status(403).json({ ok: false, message: "Captain can create matches only for own team as team_1" });
      }
    }

    const canSaveMatchWithMissingTeams = isAdmin || (isClosedTournament && canManageClosedTournamentMatches);
    if ((!team1 || !team2) && !canSaveMatchWithMissingTeams) {
      return res.status(400).json({ ok: false, message: "team_1 and team_2 are required" });
    }

    const lineupTypeRaw = String(payload.lineup_type || "").trim() || "Open";
    const lineupType = normalizeTournamentLineupType(tournament.tournament_type, tournament.lineup_type) === "Blind"
      || isBlindLineupType(lineupTypeRaw)
      ? "Blind"
      : lineupTypeRaw;
    if (lineupType !== "Open" && lineupType !== "Blind") {
      return res.status(400).json({ ok: false, message: "lineup_type must be Open or Blind" });
    }

    const lineupDeadlineHoursRaw = parseIntOrNull(payload.lineup_deadline_h);
    const allowedDeadlineHours = new Set([6, 12, 24, 48]);
    const lineupDeadlineHours = lineupType === "Open"
      ? null
      : (Number.isInteger(lineupDeadlineHoursRaw) ? lineupDeadlineHoursRaw : 24);
    if (lineupType === "Blind" && !allowedDeadlineHours.has(lineupDeadlineHours)) {
      return res.status(400).json({ ok: false, message: "lineup_deadline_h must be one of 6, 12, 24, 48 for Blind lineup" });
    }
    const lineupDeadlineUtc = lineupType === "Open"
      ? null
      : calculateLineupDeadlineUtc(timeUtc, lineupDeadlineHours);
    if (lineupType === "Blind" && timeUtc && !lineupDeadlineUtc) {
      return res.status(400).json({ ok: false, message: "Failed to calculate lineup_deadline_utc" });
    }

    const numberOfDuels = lineupType === "Blind"
      ? SECRET_LINEUP_SIZE
      : parseIntOrNull(payload.number_of_duels);
    if (!Number.isInteger(numberOfDuels) || numberOfDuels <= 0) {
      return res.status(400).json({ ok: false, message: "number_of_duels must be a positive integer" });
    }

    return db.get(
    `
      SELECT id, deleted_at
      FROM matches
      WHERE id = ?
      LIMIT 1
    `,
    [matchId],
      (dupErr, dupRow) => {
      if (dupErr) {
        return res.status(500).json({ ok: false, message: "Failed to validate match uniqueness" });
      }

      if (dupRow) {
        const deletedAt = String(dupRow.deleted_at || "").trim();
        if (!deletedAt) {
          return res.status(409).json({ ok: false, message: "Match id already exists" });
        }

        return db.serialize(() => {
          db.run("BEGIN IMMEDIATE TRANSACTION");
          db.run(
            `
              UPDATE matches
              SET
                tournament_id = ?,
                is_test = ?,
                time_utc = ?,
                proposed_time_utc = NULL,
                proposed_time_by_team_id = NULL,
                proposed_time_status = NULL,
                lineup_type = ?,
                lineup_deadline_h = ?,
                lineup_deadline_utc = ?,
                lineups_published_at = NULL,
                team_1_lineup_added = ?,
                team_2_lineup_added = ?,
                number_of_duels = ?,
                team_1 = ?,
                team_2 = ?,
                team_1_hint = ?,
                team_2_hint = ?,
                status = ?,
                dw1 = ?,
                dw2 = ?,
                gw1 = ?,
                gw2 = ?,
                stage = ?,
                "group" = ?,
                round_name = ?,
                round_order = ?,
                round_dates = ?,
                round_short_name = ?,
                match_short_name = ?,
                third_place_match = ?,
                main_event = ?,
                knockout_id = ?,
                next_game_win = ?,
                next_game_lose = ?,
                multiple_elimination_stage = ?,
                badge_name = ?,
                badge_color = ?,
                deleted_at = NULL,
                deleted_by = NULL,
                updated_by = ?,
                updated_at = CURRENT_TIMESTAMP
              WHERE id = ?
            `,
            [
              tournamentId,
              tournament.is_test ? 1 : 0,
              timeUtc,
              lineupType,
              lineupDeadlineHours,
              lineupDeadlineUtc,
              team1LineupAdded,
              team2LineupAdded,
              numberOfDuels,
              team1,
              team2,
              team1Hint,
              team2Hint,
              status,
              normalizedMatchScores.dw1,
              normalizedMatchScores.dw2,
              normalizedMatchScores.gw1,
              normalizedMatchScores.gw2,
              stage,
              group,
              roundName,
              roundOrder,
              roundDates,
              roundShortName,
              matchShortName,
              thirdPlaceMatch,
              mainEvent,
              knockoutId,
              nextGameWin,
              nextGameLose,
              multipleEliminationStage,
              badgeName,
              badgeColor,
              actorPlayerId,
              matchId,
            ],
            function onRestoreMatch(restoreErr) {
              if (restoreErr) {
                db.run("ROLLBACK");
                return res.status(500).json({ ok: false, message: "Failed to restore match" });
              }
              if (!this || this.changes === 0) {
                db.run("ROLLBACK");
                return res.status(404).json({ ok: false, message: "Match not found" });
              }

              return db.run("COMMIT", (commitErr) => {
                if (commitErr) {
                  db.run("ROLLBACK");
                  return res.status(500).json({ ok: false, message: "Failed to restore match" });
                }

                return db.get(
                  `
                    SELECT
                      id,
                      tournament_id,
                      COALESCE(is_test, 0) AS is_test,
                      time_utc,
                      proposed_time_utc,
                      proposed_time_by_team_id,
                      proposed_time_status,
                      lineup_type,
                      lineup_deadline_h,
                      lineup_deadline_utc,
                      lineups_published_at,
                      team_1_lineup_added,
                      team_2_lineup_added,
                      number_of_duels,
                      team_1,
                      team_2,
                      team_1_hint,
                      team_2_hint,
                      status,
                      dw1,
                      dw2,
                      gw1,
                      gw2,
                      rating,
                      stage,
                      "group",
                      round_name,
                      round_order,
                      round_dates,
                      round_short_name,
                      match_short_name,
                      third_place_match,
                      main_event,
                      knockout_id,
                      next_game_win,
                      next_game_lose,
                      multiple_elimination_stage,
                      badge_name,
                      badge_color,
                      metadata
                    FROM matches
                    WHERE id = ?
                      AND deleted_at IS NULL
                    LIMIT 1
                  `,
                  [matchId],
                  (selectErr, row) => {
                    if (selectErr) {
                      return res.status(500).json({ ok: false, message: "Failed to load restored match" });
                    }
                    return logAuditEvent(
                      {
                        ...getAuditActor(req.user),
                        event_type: "match.created",
                        entity_type: "match",
                        action: "create",
                        record_id: matchId,
                        changes: buildAuditCreationChanges(row || {}, MATCH_AUDIT_FIELDS),
                        metadata: { restored: true },
                      },
                      () => res.status(200).json({ ok: true, restored: true, match: row || null })
                    );
                  }
                );
              });
            }
          );
        });
      }

      return db.run(
        `
          INSERT INTO matches (
            id,
            tournament_id,
            is_test,
            time_utc,
            lineup_type,
            lineup_deadline_h,
            lineup_deadline_utc,
            team_1_lineup_added,
            team_2_lineup_added,
            number_of_duels,
            team_1,
            team_2,
            team_1_hint,
            team_2_hint,
            status,
            dw1,
            dw2,
            gw1,
            gw2,
            stage,
            "group",
            round_name,
            round_order,
            round_dates,
            round_short_name,
            match_short_name,
            third_place_match,
            main_event,
            knockout_id,
            next_game_win,
            next_game_lose,
            multiple_elimination_stage,
            badge_name,
            badge_color,
            created_by,
            updated_by
          )
          VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        `,
        [
          matchId,
          tournamentId,
          tournament.is_test ? 1 : 0,
          timeUtc,
          lineupType,
          lineupDeadlineHours,
          lineupDeadlineUtc,
          team1LineupAdded,
          team2LineupAdded,
          numberOfDuels,
          team1,
          team2,
          team1Hint,
          team2Hint,
          status,
          normalizedMatchScores.dw1,
          normalizedMatchScores.dw2,
          normalizedMatchScores.gw1,
          normalizedMatchScores.gw2,
          stage,
          group,
          roundName,
          roundOrder,
          roundDates,
          roundShortName,
          matchShortName,
          thirdPlaceMatch,
          mainEvent,
          knockoutId,
          nextGameWin,
          nextGameLose,
          multipleEliminationStage,
          badgeName,
          badgeColor,
          actorPlayerId,
          actorPlayerId,
        ],
        function onInsert(insertErr) {
          if (insertErr) {
            if (String(insertErr.message || "").includes("UNIQUE")) {
              return res.status(409).json({ ok: false, message: "Match id already exists" });
            }
            return res.status(500).json({ ok: false, message: "Failed to create match" });
          }

          return db.get(
            `
              SELECT
                id,
                tournament_id,
                COALESCE(is_test, 0) AS is_test,
                time_utc,
                proposed_time_utc,
                proposed_time_by_team_id,
                proposed_time_status,
                lineup_type,
                lineup_deadline_h,
                lineup_deadline_utc,
                lineups_published_at,
                team_1_lineup_added,
                team_2_lineup_added,
                number_of_duels,
                team_1,
                team_2,
                team_1_hint,
                team_2_hint,
                status,
                dw1,
                dw2,
                gw1,
                gw2,
                rating,
                stage,
                "group",
                round_name,
                round_order,
                round_dates,
                round_short_name,
                match_short_name,
                third_place_match,
                main_event,
                knockout_id,
                next_game_win,
                next_game_lose,
                multiple_elimination_stage,
                badge_name,
                badge_color,
                metadata
              FROM matches
              WHERE id = ?
              LIMIT 1
            `,
            [matchId],
            (selectErr, row) => {
              if (selectErr) {
                return res.status(500).json({ ok: false, message: "Failed to load created match" });
              }
              return logAuditEvent(
                {
                  ...getAuditActor(req.user),
                  event_type: "match.created",
                  entity_type: "match",
                  action: "create",
                  record_id: matchId,
                  changes: buildAuditCreationChanges(row || {}, MATCH_AUDIT_FIELDS),
                },
                () => res.status(201).json({ ok: true, match: row || null })
              );
            }
          );
        }
      );
      }
    );
  });
});

app.patch("/matches/:id", (req, res) => {
  if (!req.user) {
    return res.status(401).json({ ok: false, message: "Unauthorized" });
  }

  const matchId = String(req.params.id || "").trim();
  if (!matchId) {
    return res.status(400).json({ ok: false, message: "Match id is required" });
  }

  const isAdmin = Number(req.user.admin) === 1;
  const isTeamCaptain = Number(req.user.team_captain) === 1;
  const userAssociation = String(req.user.association || "").trim().toUpperCase();
  const actorPlayerId = getActorPlayerId(req.user);

  const payload = req.body && typeof req.body === "object" ? req.body : {};
  const normalizeCode = (value) => String(value || "").trim().toUpperCase();
  const normalizeText = (value) => {
    const v = String(value ?? "").trim();
    return v === "" ? null : v;
  };
  const parseIntOrNull = (value) => {
    const raw = String(value ?? "").trim();
    if (!raw) return null;
    const n = Number(raw);
    if (!Number.isFinite(n)) return null;
    return Math.trunc(n);
  };
  const parseBooleanInteger = (value) => {
    if (value === true) return 1;
    if (value === false) return 0;
    const raw = String(value ?? "").trim().toLowerCase();
    if (!raw) return 0;
    if (raw === "1" || raw === "true" || raw === "yes") return 1;
    return 0;
  };
  const parseUtcIsoOrNull = (value) => {
    const raw = String(value ?? "").trim();
    if (!raw) return null;
    const ts = Date.parse(raw);
    if (!Number.isFinite(ts)) return null;
    return new Date(ts).toISOString();
  };
  return db.get(
    `
      SELECT
        id,
        tournament_id,
        COALESCE(is_test, 0) AS is_test,
        time_utc,
        proposed_time_utc,
        proposed_time_by_team_id,
        proposed_time_status,
        created_at,
        lineup_type,
        lineup_deadline_h,
        lineup_deadline_utc,
        lineups_published_at,
        team_1_lineup_added,
        team_2_lineup_added,
        number_of_duels,
        team_1,
        team_2,
        team_1_hint,
        team_2_hint,
        status,
        dw1,
        dw2,
        gw1,
        gw2,
        rating,
        stage,
        "group",
        round_name,
        round_order,
        round_dates,
        round_short_name,
        match_short_name,
        third_place_match,
        main_event,
        knockout_id,
        next_game_win,
        next_game_lose,
        multiple_elimination_stage,
        badge_name,
        badge_color,
        metadata
      FROM matches
      WHERE id = ?
        AND deleted_at IS NULL
      LIMIT 1
    `,
    [matchId],
    (findErr, existingRow) => {
      if (findErr) {
        return res.status(500).json({ ok: false, message: "Failed to load match" });
      }
      if (!existingRow) {
        return res.status(404).json({ ok: false, message: "Match not found" });
      }

      return loadTournamentAccessForUser(existingRow.tournament_id, req.user, (tournamentErr, tournament) => {
        if (tournamentErr) {
          return res.status(500).json({ ok: false, message: "Failed to validate tournament access" });
        }
        if (!tournament) {
          return res.status(404).json({ ok: false, message: "Tournament not found" });
        }

        const existingTeam1 = normalizeCode(existingRow.team_1);
        const existingTeam2 = normalizeCode(existingRow.team_2);
        const captainCanEdit = !isAdmin
          && isTeamCaptain
          && userAssociation
          && (existingTeam1 === userAssociation || existingTeam2 === userAssociation);
        const canUseOpenTournamentRules = isAdmin || isTeamCaptain;
        const canManageClosedTournamentMatches = tournament.access_role === TOURNAMENT_ACCESS_ROLES.ADMIN;
        const canEdit = getTournamentAccessType(tournament) === TOURNAMENT_ACCESS_TYPES.OFFICIAL
          ? (tournament.has_access && canManageClosedTournamentMatches)
          : (canUseOpenTournamentRules && (isAdmin || captainCanEdit));
        if (!canEdit) {
          return res.status(403).json({ ok: false, message: "Forbidden" });
        }

      const team1 = normalizeCode(payload.team_1);
      const team2 = normalizeCode(payload.team_2);
      const team1Hint = Object.prototype.hasOwnProperty.call(payload, "team_1_hint")
        ? normalizeText(payload.team_1_hint)
        : normalizeText(existingRow.team_1_hint);
      const team2Hint = Object.prototype.hasOwnProperty.call(payload, "team_2_hint")
        ? normalizeText(payload.team_2_hint)
        : normalizeText(existingRow.team_2_hint);
      const canSaveMatchWithMissingTeams = isAdmin || (
        getTournamentAccessType(tournament) === TOURNAMENT_ACCESS_TYPES.OFFICIAL
        && canManageClosedTournamentMatches
      );
      if ((!team1 || !team2) && !canSaveMatchWithMissingTeams) {
        return res.status(400).json({ ok: false, message: "team_1 and team_2 are required" });
      }
      if (team1 && team2 && team1 === team2) {
        return res.status(400).json({ ok: false, message: "team_1 and team_2 must be different" });
      }

      const timeUtc = parseUtcIsoOrNull(payload.time_utc);

      const lineupTypeRaw = String(payload.lineup_type || "").trim();
      const lineupType = isBlindLineupType(lineupTypeRaw) ? "Blind" : lineupTypeRaw;
      if (lineupType !== "Open" && lineupType !== "Blind") {
        return res.status(400).json({ ok: false, message: "lineup_type must be Open or Blind" });
      }

      const lineupDeadlineHoursRaw = parseIntOrNull(payload.lineup_deadline_h);
      const allowedDeadlineHours = new Set([6, 12, 24, 48]);
      const lineupDeadlineHours = lineupType === "Open"
        ? null
        : (Number.isInteger(lineupDeadlineHoursRaw) ? lineupDeadlineHoursRaw : 24);
      if (lineupType === "Blind" && !allowedDeadlineHours.has(lineupDeadlineHours)) {
        return res.status(400).json({ ok: false, message: "lineup_deadline_h must be one of 6, 12, 24, 48 for Blind lineup" });
      }
      const lineupDeadlineUtc = lineupType === "Open"
        ? null
        : calculateLineupDeadlineUtc(timeUtc, lineupDeadlineHours);
      if (lineupType === "Blind" && timeUtc && !lineupDeadlineUtc) {
        return res.status(400).json({ ok: false, message: "Failed to calculate lineup_deadline_utc" });
      }
      const lineupModeChanged = (
        isBlindLineupType(existingRow.lineup_type)
        !== isBlindLineupType(lineupType)
      );
      const lineupsPublishedAt = lineupModeChanged ? null : existingRow.lineups_published_at;

      const numberOfDuels = lineupType === "Blind"
        ? SECRET_LINEUP_SIZE
        : parseIntOrNull(payload.number_of_duels);
      if (!Number.isInteger(numberOfDuels) || numberOfDuels <= 0) {
        return res.status(400).json({ ok: false, message: "number_of_duels must be a positive integer" });
      }

      const status = normalizeText(payload.status);
      if (status !== "Planned" && status !== "Done") {
        return res.status(400).json({ ok: false, message: "status must be Planned or Done" });
      }

      const idFromPayload = normalizeText(payload.id);
      const generatedId = buildGeneratedMatchId(
        timeUtc,
        team1,
        team2,
        existingRow?.created_at || "",
      );
      const nextMatchId = (canSaveMatchWithMissingTeams && (!team1 || !team2))
        ? matchId
        : (!idFromPayload || idFromPayload === matchId)
          ? generatedId
          : idFromPayload;
      if (!nextMatchId) {
        return res.status(400).json({ ok: false, message: "id is required" });
      }

      const dw1 = parseIntOrNull(payload.dw1);
      const dw2 = parseIntOrNull(payload.dw2);
      const gw1 = parseIntOrNull(payload.gw1);
      const gw2 = parseIntOrNull(payload.gw2);
      const nonNegative = [dw1, dw2, gw1, gw2].every((v) => v === null || v >= 0);
      if (!nonNegative) {
        return res.status(400).json({ ok: false, message: "dw1/dw2/gw1/gw2 must be empty or non-negative integers" });
      }
      const normalizedMatchScores = normalizePlannedMatchScores(status, dw1, dw2, gw1, gw2);
      const stage = normalizeText(payload.stage);
      const group = normalizeText(payload.group);
      const roundName = normalizeText(payload.round_name);
      const roundOrder = parseIntOrNull(payload.round_order);
      const roundDates = normalizeText(payload.round_dates);
      const roundShortName = normalizeText(payload.round_short_name);
      const matchShortName = normalizeText(payload.match_short_name);
      const thirdPlaceMatch = parseBooleanInteger(payload.third_place_match);
      const mainEvent = Object.prototype.hasOwnProperty.call(payload, "main_event")
        ? parseBooleanInteger(payload.main_event)
        : parseBooleanInteger(existingRow.main_event);
      const team1LineupAdded = parseBooleanInteger(existingRow.team_1_lineup_added);
      const team2LineupAdded = parseBooleanInteger(existingRow.team_2_lineup_added);
      const knockoutId = parseIntOrNull(payload.knockout_id);
      const nextGameWin = parseIntOrNull(payload.next_game_win);
      const nextGameLose = parseIntOrNull(payload.next_game_lose);
      const multipleEliminationStage = normalizeText(payload.multiple_elimination_stage);
      const badgeName = normalizeText(payload.badge_name);
      const badgeColor = normalizeText(payload.badge_color);
      const existingTimeUtc = parseUtcIsoOrNull(existingRow.time_utc);
      const proposalMustReset = existingTeam1 !== team1
        || existingTeam2 !== team2
        || existingTimeUtc !== timeUtc
        || status !== "Planned";
      const proposedTimeUtc = proposalMustReset ? null : normalizeText(existingRow.proposed_time_utc);
      const proposedTimeByTeamId = proposalMustReset ? null : normalizeCode(existingRow.proposed_time_by_team_id) || null;
      const proposedTimeStatus = proposalMustReset ? null : normalizeText(existingRow.proposed_time_status);

        return db.run(
        `
          UPDATE matches
          SET
            id = ?,
            tournament_id = ?,
            is_test = ?,
            team_1 = ?,
            team_2 = ?,
            team_1_hint = ?,
            team_2_hint = ?,
            time_utc = ?,
            proposed_time_utc = ?,
            proposed_time_by_team_id = ?,
            proposed_time_status = ?,
            lineup_type = ?,
            lineup_deadline_h = ?,
            lineup_deadline_utc = ?,
            lineups_published_at = ?,
            team_1_lineup_added = ?,
            team_2_lineup_added = ?,
            number_of_duels = ?,
            status = ?,
            dw1 = ?,
            dw2 = ?,
            gw1 = ?,
            gw2 = ?,
            stage = ?,
            "group" = ?,
            round_name = ?,
            round_order = ?,
            round_dates = ?,
            round_short_name = ?,
            match_short_name = ?,
            third_place_match = ?,
            main_event = ?,
            knockout_id = ?,
            next_game_win = ?,
            next_game_lose = ?,
            multiple_elimination_stage = ?,
            badge_name = ?,
            badge_color = ?,
            updated_by = ?
          WHERE id = ?
            AND deleted_at IS NULL
        `,
        [
          nextMatchId,
          tournament.id,
          tournament.is_test ? 1 : 0,
          team1,
          team2,
          team1Hint,
          team2Hint,
          timeUtc,
          proposedTimeUtc,
          proposedTimeByTeamId,
          proposedTimeStatus,
          lineupType,
          lineupDeadlineHours,
          lineupDeadlineUtc,
          lineupsPublishedAt,
          team1LineupAdded,
          team2LineupAdded,
          numberOfDuels,
          status,
          normalizedMatchScores.dw1,
          normalizedMatchScores.dw2,
          normalizedMatchScores.gw1,
          normalizedMatchScores.gw2,
          stage,
          group,
          roundName,
          roundOrder,
          roundDates,
          roundShortName,
          matchShortName,
          thirdPlaceMatch,
          mainEvent,
          knockoutId,
          nextGameWin,
          nextGameLose,
          multipleEliminationStage,
          badgeName,
          badgeColor,
          actorPlayerId,
          matchId,
        ],
        async function onUpdate(updateErr) {
          if (updateErr) {
            if (String(updateErr.message || "").includes("UNIQUE")) {
              return res.status(409).json({ ok: false, message: "Match id already exists" });
            }
            return res.status(500).json({ ok: false, message: "Failed to update match" });
          }
          if (!this || this.changes === 0) {
            return res.status(404).json({ ok: false, message: "Match not found" });
          }

          if (lineupModeChanged) {
            try {
              await dbRunAsync(
                `
                  DELETE FROM match_lineup_entries
                  WHERE trim(COALESCE(match_id, '')) IN (trim(?), trim(?))
                `,
                [matchId, nextMatchId]
              );
              await dbRunAsync(
                `
                  DELETE FROM match_lineup_submissions
                  WHERE trim(COALESCE(match_id, '')) IN (trim(?), trim(?))
                `,
                [matchId, nextMatchId]
              );
              await syncMatchLineupAddedFlags(nextMatchId, actorPlayerId);
            } catch (lineupResetError) {
              console.error("Failed to reset private lineups after lineup type change", lineupResetError);
              return res.status(500).json({
                ok: false,
                message: "Match updated, but failed to reset private lineups",
              });
            }
          }

          const affectsStandings = String(existingRow.status || "").trim().toLowerCase() === "done"
            || status === "Done";
          if (affectsStandings) {
            try {
              await recalculateTournamentStandings(tournament.id);
            } catch (standingsError) {
              console.error("Failed to recalculate standings after match update", standingsError);
              return res.status(500).json({
                ok: false,
                message: "Match updated, but failed to recalculate standings",
              });
            }
          }

          const loadUpdatedMatch = () => db.get(
              `
                SELECT
                  id,
                  tournament_id,
                  COALESCE(is_test, 0) AS is_test,
                  time_utc,
                  proposed_time_utc,
                  proposed_time_by_team_id,
                  proposed_time_status,
                  lineup_type,
                  lineup_deadline_h,
                  lineup_deadline_utc,
                  lineups_published_at,
                  team_1_lineup_added,
                  team_2_lineup_added,
                  number_of_duels,
                  team_1,
                  team_2,
                  team_1_hint,
                  team_2_hint,
                  status,
                  dw1,
                  dw2,
                  gw1,
                  gw2,
                  rating,
                  stage,
                  "group",
                  round_name,
                  round_order,
                  round_dates,
                  round_short_name,
                  match_short_name,
                  third_place_match,
                  main_event,
                  knockout_id,
                  next_game_win,
                  next_game_lose,
                  multiple_elimination_stage,
                  badge_name,
                  badge_color,
                  metadata
                FROM matches
                WHERE id = ?
                LIMIT 1
              `,
              [nextMatchId],
              (selectErr, row) => {
                if (selectErr) {
                  return res.status(500).json({ ok: false, message: "Failed to load updated match" });
                }
                const changes = buildAuditChanges(existingRow || {}, row || {}, MATCH_AUDIT_FIELDS);
                if (!Object.keys(changes).length) {
                  return res.json({ ok: true, match: row || null });
                }
                return logAuditEvent(
                  {
                    ...getAuditActor(req.user),
                    event_type: "match.updated",
                    entity_type: "match",
                    action: "update",
                    record_id: nextMatchId,
                    changes,
                    metadata: { previous_record_id: matchId !== nextMatchId ? matchId : null },
                  },
                  () => res.json({ ok: true, match: row || null })
                );
              }
            );

          if (matchId !== nextMatchId) {
            return db.run(
              `
                UPDATE news
                SET
                  match_id = ?,
                  updated_at = CURRENT_TIMESTAMP
                WHERE trim(COALESCE(match_id, '')) = trim(?)
                  AND deleted_at IS NULL
              `,
              [nextMatchId, matchId],
              (newsSyncErr) => {
                if (newsSyncErr) {
                  return res.status(500).json({ ok: false, message: "Match updated, but failed to sync linked news" });
                }
                return loadUpdatedMatch();
              }
            );
          }

          return loadUpdatedMatch();
        }
      );
      });
    }
  );
});

app.post("/matches/:id/time-proposal", requireAuthenticated, async (req, res) => {
  const matchId = String(req.params.id || "").trim();
  const payload = req.body && typeof req.body === "object" ? req.body : {};
  const proposedTimeUtc = normalizeUtcTimestamp(payload.proposed_time_utc);
  if (!matchId) {
    return res.status(400).json({ ok: false, message: "Match id is required" });
  }
  if (!proposedTimeUtc) {
    return res.status(400).json({ ok: false, message: "A valid proposed_time_utc is required" });
  }
  if (Date.parse(proposedTimeUtc) <= Date.now()) {
    return res.status(400).json({ ok: false, message: "Proposed match time must be in the future" });
  }

  let transactionOpen = false;
  try {
    await dbRunAsync("BEGIN IMMEDIATE TRANSACTION");
    transactionOpen = true;
    const { match, captainTeamId } = await loadMatchTimeProposalContext(matchId, req.user);
    if (!matchTimeProposalSnapshotMatches(match, payload)) {
      const error = new Error("The time proposal has changed. Reload the match and try again");
      error.httpStatus = 409;
      throw error;
    }

    const currentProposedTimeUtc = normalizeUtcTimestamp(match.proposed_time_utc);
    const currentProposedByTeamId = String(match.proposed_time_by_team_id || "").trim().toUpperCase();
    const currentProposalStatus = String(match.proposed_time_status || "").trim().toLowerCase();
    const hasActiveProposal = [
      MATCH_TIME_PROPOSAL_STATUSES.PENDING,
      MATCH_TIME_PROPOSAL_STATUSES.CHANGE_PENDING,
    ].includes(currentProposalStatus);
    if (currentProposedTimeUtc === proposedTimeUtc) {
      const error = new Error(
        hasActiveProposal && currentProposedByTeamId !== captainTeamId
          ? "Choose a different time for the counter-proposal"
          : "Choose a time different from the current proposal"
      );
      error.httpStatus = 400;
      throw error;
    }

    const currentMatchTimeUtc = normalizeUtcTimestamp(match.time_utc);
    if (currentMatchTimeUtc && currentMatchTimeUtc === proposedTimeUtc) {
      const error = new Error("Choose a time different from the current match time");
      error.httpStatus = 400;
      throw error;
    }
    const nextProposalStatus = currentMatchTimeUtc
      ? MATCH_TIME_PROPOSAL_STATUSES.CHANGE_PENDING
      : MATCH_TIME_PROPOSAL_STATUSES.PENDING;
    const actorPlayerId = normalizeNullableText(req.user?.player_id ?? req.user?.bga_id);

    await dbRunAsync(
      `
        UPDATE matches
        SET
          proposed_time_utc = ?,
          proposed_time_by_team_id = ?,
          proposed_time_status = ?,
          updated_by = ?,
          updated_at = CURRENT_TIMESTAMP
        WHERE id = ?
          AND deleted_at IS NULL
          AND lower(trim(COALESCE(status, ''))) = 'planned'
      `,
      [proposedTimeUtc, captainTeamId, nextProposalStatus, actorPlayerId, matchId]
    );
    const updatedMatch = await dbGetAsync("SELECT * FROM matches WHERE id = ? AND deleted_at IS NULL LIMIT 1", [matchId]);
    await dbRunAsync("COMMIT");
    transactionOpen = false;

    const eventType = hasActiveProposal
      ? (
          currentProposedByTeamId === captainTeamId
            ? "match.time_proposal.updated"
            : "match.time_proposal.countered"
        )
      : (currentMatchTimeUtc ? "match.time_change_proposed" : "match.time_proposal.created");
    logAuditEvent({
      ...getAuditActor(req.user),
      event_type: eventType,
      entity_type: "match",
      action: "update",
      record_id: matchId,
      changes: buildAuditChanges(match, updatedMatch, MATCH_AUDIT_FIELDS),
      metadata: { captain_team_id: captainTeamId },
    });
    return res.status(hasActiveProposal ? 200 : 201).json({ ok: true, match: updatedMatch });
  } catch (error) {
    if (transactionOpen) await dbRunAsync("ROLLBACK").catch(() => {});
    if (error?.httpStatus) {
      return res.status(error.httpStatus).json({ ok: false, message: error.message });
    }
    console.error("Failed to save match time proposal", error);
    return res.status(500).json({ ok: false, message: "Failed to save match time proposal" });
  }
});

app.patch("/matches/:id/time-proposal/accept", requireAuthenticated, async (req, res) => {
  const matchId = String(req.params.id || "").trim();
  const payload = req.body && typeof req.body === "object" ? req.body : {};
  if (!matchId) {
    return res.status(400).json({ ok: false, message: "Match id is required" });
  }

  let transactionOpen = false;
  try {
    await dbRunAsync("BEGIN IMMEDIATE TRANSACTION");
    transactionOpen = true;
    const { match, captainTeamId } = await loadMatchTimeProposalContext(matchId, req.user);
    if (!matchTimeProposalSnapshotMatches(match, payload)) {
      const error = new Error("The time proposal has changed. Reload the match and review it again");
      error.httpStatus = 409;
      throw error;
    }

    const proposalStatus = String(match.proposed_time_status || "").trim().toLowerCase();
    if (![MATCH_TIME_PROPOSAL_STATUSES.PENDING, MATCH_TIME_PROPOSAL_STATUSES.CHANGE_PENDING].includes(proposalStatus)) {
      const error = new Error("There is no pending time proposal for this match");
      error.httpStatus = 409;
      throw error;
    }
    const proposedByTeamId = String(match.proposed_time_by_team_id || "").trim().toUpperCase();
    const matchTeamIds = new Set([
      String(match.team_1 || "").trim().toUpperCase(),
      String(match.team_2 || "").trim().toUpperCase(),
    ].filter(Boolean));
    if (!proposedByTeamId || !matchTeamIds.has(proposedByTeamId) || proposedByTeamId === captainTeamId) {
      const error = new Error("Only the other team's captain can accept this proposal");
      error.httpStatus = 403;
      throw error;
    }
    const proposedTimeUtc = normalizeUtcTimestamp(match.proposed_time_utc);
    if (!proposedTimeUtc || Date.parse(proposedTimeUtc) <= Date.now()) {
      const error = new Error("The proposed match time is no longer available");
      error.httpStatus = 409;
      throw error;
    }
    const currentMatchTimeUtc = normalizeUtcTimestamp(match.time_utc);
    const isMatchTimeChange = !!currentMatchTimeUtc && currentMatchTimeUtc !== proposedTimeUtc;

    const actorPlayerId = normalizeNullableText(req.user?.player_id ?? req.user?.bga_id);
    const isBlindLineup = isBlindLineupType(match.lineup_type);
    const storedDeadlineHours = Number(match.lineup_deadline_h);
    const lineupDeadlineHours = isBlindLineup
      ? ([6, 12, 24, 48].includes(storedDeadlineHours) ? storedDeadlineHours : 24)
      : null;
    const lineupDeadlineUtc = isBlindLineup
      ? calculateLineupDeadlineUtc(proposedTimeUtc, lineupDeadlineHours)
      : null;
    const nextMatchId = buildGeneratedMatchId(
      proposedTimeUtc,
      match.team_1,
      match.team_2,
    ) || matchId;

    await dbRunAsync(
      `
        UPDATE matches
        SET
          id = ?,
          time_utc = ?,
          proposed_time_status = ?,
          lineup_deadline_h = ?,
          lineup_deadline_utc = ?,
          lineups_published_at = CASE WHEN ? = 1 THEN NULL ELSE lineups_published_at END,
          team_1_lineup_added = CASE WHEN ? = 1 THEN 0 ELSE team_1_lineup_added END,
          team_2_lineup_added = CASE WHEN ? = 1 THEN 0 ELSE team_2_lineup_added END,
          dw1 = CASE WHEN ? = 1 THEN NULL ELSE dw1 END,
          dw2 = CASE WHEN ? = 1 THEN NULL ELSE dw2 END,
          gw1 = CASE WHEN ? = 1 THEN NULL ELSE gw1 END,
          gw2 = CASE WHEN ? = 1 THEN NULL ELSE gw2 END,
          rating = CASE WHEN ? = 1 THEN NULL ELSE rating END,
          gg_rating = CASE WHEN ? = 1 THEN NULL ELSE gg_rating END,
          updated_by = ?,
          updated_at = CURRENT_TIMESTAMP
        WHERE id = ?
          AND deleted_at IS NULL
          AND lower(trim(COALESCE(status, ''))) = 'planned'
      `,
      [
        nextMatchId,
        proposedTimeUtc,
        MATCH_TIME_PROPOSAL_STATUSES.ACCEPTED,
        lineupDeadlineHours,
        lineupDeadlineUtc,
        isMatchTimeChange ? 1 : 0,
        isMatchTimeChange ? 1 : 0,
        isMatchTimeChange ? 1 : 0,
        isMatchTimeChange ? 1 : 0,
        isMatchTimeChange ? 1 : 0,
        isMatchTimeChange ? 1 : 0,
        isMatchTimeChange ? 1 : 0,
        isMatchTimeChange ? 1 : 0,
        isMatchTimeChange ? 1 : 0,
        actorPlayerId,
        matchId,
      ]
    );
    let lineupReset = null;
    if (isMatchTimeChange) {
      lineupReset = await softDeleteMatchLineupDataInTransaction(db, nextMatchId, actorPlayerId);
    } else {
      await dbRunAsync(
        `
          UPDATE duels
          SET
            match_id = ?,
            time_utc = ?,
            updated_by = ?,
            updated_at = CURRENT_TIMESTAMP
          WHERE trim(COALESCE(match_id, '')) IN (trim(?), trim(?))
            AND deleted_at IS NULL
            AND COALESCE(custom_time, 0) = 0
            AND lower(trim(COALESCE(status, ''))) NOT IN ('done', 'error', 'no show', 'in progress')
        `,
        [nextMatchId, proposedTimeUtc, actorPlayerId, matchId, nextMatchId]
      );
    }
    const updatedMatch = await dbGetAsync("SELECT * FROM matches WHERE id = ? AND deleted_at IS NULL LIMIT 1", [nextMatchId]);
    await dbRunAsync("COMMIT");
    transactionOpen = false;

    logAuditEvent({
      ...getAuditActor(req.user),
      event_type: "match.time_proposal.accepted",
      entity_type: "match",
      action: "update",
      record_id: nextMatchId,
      changes: buildAuditChanges(match, updatedMatch, MATCH_AUDIT_FIELDS),
      metadata: {
        accepted_by_team_id: captainTeamId,
        proposed_by_team_id: proposedByTeamId,
        previous_record_id: matchId !== nextMatchId ? matchId : null,
        lineup_reset: lineupReset,
      },
    });
    return res.json({ ok: true, match: updatedMatch });
  } catch (error) {
    if (transactionOpen) await dbRunAsync("ROLLBACK").catch(() => {});
    if (error?.httpStatus) {
      return res.status(error.httpStatus).json({ ok: false, message: error.message });
    }
    if (String(error?.code || "") === "SQLITE_CONSTRAINT" || String(error?.message || "").includes("UNIQUE")) {
      return res.status(409).json({ ok: false, message: "A match with the accepted date and teams already exists" });
    }
    console.error("Failed to accept match time proposal", error);
    return res.status(500).json({ ok: false, message: "Failed to accept match time proposal" });
  }
});

app.delete("/matches/:id/time-proposal", requireAuthenticated, async (req, res) => {
  const matchId = String(req.params.id || "").trim();
  const payload = req.body && typeof req.body === "object" ? req.body : {};
  if (!matchId) {
    return res.status(400).json({ ok: false, message: "Match id is required" });
  }

  let transactionOpen = false;
  try {
    await dbRunAsync("BEGIN IMMEDIATE TRANSACTION");
    transactionOpen = true;
    const { match, captainTeamId } = await loadMatchTimeProposalContext(matchId, req.user);
    if (!matchTimeProposalSnapshotMatches(match, payload)) {
      const error = new Error("The time proposal has changed. Reload the match and try again");
      error.httpStatus = 409;
      throw error;
    }
    const proposalStatus = String(match.proposed_time_status || "").trim().toLowerCase();
    if (![MATCH_TIME_PROPOSAL_STATUSES.PENDING, MATCH_TIME_PROPOSAL_STATUSES.CHANGE_PENDING].includes(proposalStatus)) {
      const error = new Error("There is no pending time proposal for this match");
      error.httpStatus = 409;
      throw error;
    }
    const proposedByTeamId = String(match.proposed_time_by_team_id || "").trim().toUpperCase();
    if (proposedByTeamId !== captainTeamId) {
      const error = new Error("Only the captain of the team that made this proposal can delete it");
      error.httpStatus = 403;
      throw error;
    }
    // The match keeps its current time; without one it has no proposal at all.
    const nextProposalStatus = normalizeUtcTimestamp(match.time_utc) ? MATCH_TIME_PROPOSAL_STATUSES.ACCEPTED : null;
    const actorPlayerId = normalizeNullableText(req.user?.player_id ?? req.user?.bga_id);

    await dbRunAsync(
      `
        UPDATE matches
        SET
          proposed_time_utc = NULL,
          proposed_time_by_team_id = NULL,
          proposed_time_status = ?,
          updated_by = ?,
          updated_at = CURRENT_TIMESTAMP
        WHERE id = ?
          AND deleted_at IS NULL
          AND lower(trim(COALESCE(status, ''))) = 'planned'
      `,
      [nextProposalStatus, actorPlayerId, matchId]
    );
    const updatedMatch = await dbGetAsync("SELECT * FROM matches WHERE id = ? AND deleted_at IS NULL LIMIT 1", [matchId]);
    await dbRunAsync("COMMIT");
    transactionOpen = false;

    logAuditEvent({
      ...getAuditActor(req.user),
      event_type: "match.time_proposal.deleted",
      entity_type: "match",
      action: "update",
      record_id: matchId,
      changes: buildAuditChanges(match, updatedMatch, MATCH_AUDIT_FIELDS),
      metadata: { captain_team_id: captainTeamId },
    });
    return res.json({ ok: true, match: updatedMatch });
  } catch (error) {
    if (transactionOpen) await dbRunAsync("ROLLBACK").catch(() => {});
    if (error?.httpStatus) {
      return res.status(error.httpStatus).json({ ok: false, message: error.message });
    }
    console.error("Failed to delete match time proposal", error);
    return res.status(500).json({ ok: false, message: "Failed to delete match time proposal" });
  }
});

app.delete("/matches/:id", (req, res) => {
  if (!req.user) {
    return res.status(401).json({ ok: false, message: "Unauthorized" });
  }

  const matchId = String(req.params.id || "").trim();
  if (!matchId) {
    return res.status(400).json({ ok: false, message: "Match id is required" });
  }

  const isAdmin = Number(req.user.admin) === 1;
  const isTeamCaptain = Number(req.user.team_captain) === 1;
  const userAssociation = String(req.user.association || "").trim().toUpperCase();
  const actorPlayerId = getActorPlayerId(req.user);

  return db.get(
    `
      SELECT
        id,
        tournament_id,
        time_utc,
        lineup_type,
        lineup_deadline_h,
        lineup_deadline_utc,
        number_of_duels,
        team_1,
        team_2,
        status,
        dw1,
        dw2,
        gw1,
        gw2,
        rating
      FROM matches
      WHERE id = ?
        AND deleted_at IS NULL
      LIMIT 1
    `,
    [matchId],
    (findErr, row) => {
      if (findErr) {
        return res.status(500).json({ ok: false, message: "Failed to load match" });
      }
      if (!row) {
        return res.status(404).json({ ok: false, message: "Match not found" });
      }

      return loadTournamentAccessForUser(row.tournament_id, req.user, (tournamentErr, tournament) => {
        if (tournamentErr) {
          return res.status(500).json({ ok: false, message: "Failed to validate tournament access" });
        }
        if (!tournament) {
          return res.status(404).json({ ok: false, message: "Tournament not found" });
        }

        const team1 = String(row.team_1 || "").trim().toUpperCase();
        const team2 = String(row.team_2 || "").trim().toUpperCase();
        const captainCanDelete = !isAdmin
          && isTeamCaptain
          && userAssociation
          && (team1 === userAssociation || team2 === userAssociation);
        const canUseOpenTournamentRules = isAdmin || isTeamCaptain;
        const canManageClosedTournamentMatches = tournament.access_role === TOURNAMENT_ACCESS_ROLES.ADMIN;
        const canDelete = getTournamentAccessType(tournament) === TOURNAMENT_ACCESS_TYPES.OFFICIAL
          ? (tournament.has_access && canManageClosedTournamentMatches)
          : (canUseOpenTournamentRules && (isAdmin || captainCanDelete));
        if (!canDelete) {
          return res.status(403).json({ ok: false, message: "Forbidden" });
        }

        return db.all(
        `
          SELECT
            id,
            tournament_id,
            match_id,
            duel_number,
            duel_format,
            time_utc,
            custom_time,
            player_1_id,
            player_2_id,
            dw1,
            dw2,
            status
          FROM duels
          WHERE match_id = ?
            AND deleted_at IS NULL
          ORDER BY
            CASE WHEN duel_number IS NULL THEN 1 ELSE 0 END ASC,
            duel_number ASC,
            id ASC
        `,
        [matchId],
          (lineupsErr, activeLineups) => {
          if (lineupsErr) {
            return res.status(500).json({ ok: false, message: "Failed to load match duels" });
          }

          return db.serialize(() => {
            db.run("BEGIN IMMEDIATE TRANSACTION");
            db.run(
              `
                UPDATE matches
                SET
                  deleted_at = CURRENT_TIMESTAMP,
                  deleted_by = ?,
                  updated_by = ?,
                  updated_at = CURRENT_TIMESTAMP
                WHERE id = ?
                  AND deleted_at IS NULL
              `,
              [actorPlayerId, actorPlayerId, matchId],
              function onDeleteMatch(deleteErr) {
                if (deleteErr) {
                  db.run("ROLLBACK");
                  return res.status(500).json({ ok: false, message: "Failed to delete match" });
                }
                if (!this || this.changes === 0) {
                  db.run("ROLLBACK");
                  return res.status(404).json({ ok: false, message: "Match not found" });
                }

                return db.run(
                  `
                    UPDATE duels
                    SET
                      deleted_at = CURRENT_TIMESTAMP,
                      deleted_by = ?,
                      updated_by = ?,
                      updated_at = CURRENT_TIMESTAMP
                    WHERE match_id = ?
                      AND deleted_at IS NULL
                  `,
                  [actorPlayerId, actorPlayerId, matchId],
                  (deleteLineupsErr) => {
                    if (deleteLineupsErr) {
                      db.run("ROLLBACK");
                      return res.status(500).json({ ok: false, message: "Failed to delete match duels" });
                    }

                    return db.run("COMMIT", (commitErr) => {
                      if (commitErr) {
                        db.run("ROLLBACK");
                        return res.status(500).json({ ok: false, message: "Failed to delete match" });
                      }

                      return logAuditEvent(
                        {
                          ...getAuditActor(req.user),
                          event_type: "match.deleted",
                          entity_type: "match",
                          action: "delete",
                          record_id: matchId,
                          changes: buildAuditDeletionChanges(row || {}, MATCH_AUDIT_FIELDS),
                        },
                        () => {
                          if (!activeLineups.length) {
                            return res.json({ ok: true });
                          }

                          return logAuditEvent(
                            {
                              ...getAuditActor(req.user),
                              event_type: "lineups.deleted_all",
                              entity_type: "lineups",
                              action: "delete",
                              record_id: matchId,
                              changes: buildAuditDeletionChanges({ lineups: activeLineups || [] }, ["lineups"]),
                              metadata: {
                                match_id: matchId,
                                lineups_count: activeLineups.length,
                                team_1: row?.team_1 || null,
                                team_2: row?.team_2 || null,
                              },
                            },
                            () => res.json({ ok: true })
                          );
                        }
                      );
                    });
                  }
                );
              }
            );
          });
        });
      });
    }
  );
});

app.post("/matches/:id/get-results", requireAdmin, async (req, res) => {
  const matchId = String(req.params.id || "").trim();
  if (!matchId) {
    return res.status(400).json({ ok: false, message: "Match id is required" });
  }

  const actorPlayerId = getActorPlayerId(req.user);
  const authServerRoot = path.resolve(__dirname, "..");
  const updateScriptPath = path.resolve(authServerRoot, "run_update_matches.py");
  const pythonBin = String(process.env.PYTHON_BIN || "python3").trim() || "python3";

  const rollbackQuietly = async () => {
    try {
      await dbRunAsync("ROLLBACK");
    } catch (_error) {
      // ignore rollback errors
    }
  };

  try {
    const existingMatch = await dbGetAsync(
      `
        SELECT
          id,
          tournament_id,
          time_utc,
          lineup_type,
          lineup_deadline_h,
          lineup_deadline_utc,
          number_of_duels,
          team_1,
          team_2,
          status,
          dw1,
          dw2,
          gw1,
          gw2,
          rating
        FROM matches
        WHERE id = ?
          AND deleted_at IS NULL
        LIMIT 1
      `,
      [matchId]
    );
    if (!existingMatch) {
      return res.status(404).json({ ok: false, message: "Match not found" });
    }

    const duelRows = await dbAllAsync(
      `
        SELECT id
        FROM duels
        WHERE match_id = ?
          AND deleted_at IS NULL
      `,
      [matchId]
    );
    const duelIds = duelRows
      .map((row) => String(row?.id || "").trim())
      .filter(Boolean);

    // The result before the reset: a failed updater run puts it back (match, duels and their games).
    const matchSnapshot = await dbGetAsync(
      "SELECT dw1, dw2, gw1, gw2, status, updated_by, updated_at FROM matches WHERE id = ?",
      [matchId]
    );
    const duelSnapshots = [];
    for (const duelId of duelIds) {
      duelSnapshots.push({ duelId, snapshot: await snapshotDuelResult(db, duelId) });
    }

    await dbRunAsync("BEGIN IMMEDIATE TRANSACTION");
    try {
      await dbRunAsync(
        `
          UPDATE matches
          SET
            dw1 = NULL,
            dw2 = NULL,
            gw1 = NULL,
            gw2 = NULL,
            status = 'Planned',
            updated_by = ?,
            updated_at = CURRENT_TIMESTAMP
          WHERE id = ?
            AND deleted_at IS NULL
        `,
        [actorPlayerId, matchId]
      );

      await dbRunAsync(
        `
          UPDATE duels
          SET
            dw1 = NULL,
            dw2 = NULL,
            status = 'Planned',
            results_last_error = NULL,
            results_checked_at = NULL,
            updated_by = ?,
            updated_at = CURRENT_TIMESTAMP
          WHERE match_id = ?
            AND deleted_at IS NULL
        `,
        [actorPlayerId, matchId]
      );

      if (duelIds.length) {
        const placeholders = duelIds.map(() => "?").join(", ");
        await dbRunAsync(
          `
            DELETE FROM games
            WHERE trim(COALESCE(duel_id, '')) IN (${placeholders})
          `,
          duelIds
        );
      }

      await dbRunAsync("COMMIT");
    } catch (resetError) {
      await rollbackQuietly();
      throw resetError;
    }

    let execResult;
    try {
      execResult = await execFileAsync(
        pythonBin,
        [
          updateScriptPath,
          "--db-path",
          dbFullPath,
          "--match-id",
          matchId,
        ],
        {
          cwd: authServerRoot,
          env: process.env,
          timeout: 5 * 60 * 1000,
          maxBuffer: 1024 * 1024 * 10,
        }
      );
    } catch (updaterError) {
      logUpdaterOutput(
        `match-results:${matchId}`,
        [updaterError?.stdout, updaterError?.stderr, updaterError?.message]
          .map((part) => String(part || "").trim())
          .filter(Boolean)
          .join("\n")
      );
      try {
        for (const { duelId, snapshot } of duelSnapshots) {
          await restoreDuelResult(db, duelId, snapshot);
        }
        await dbRunAsync(
          `
            UPDATE matches
            SET dw1 = ?, dw2 = ?, gw1 = ?, gw2 = ?, status = ?, updated_by = ?, updated_at = ?
            WHERE id = ?
          `,
          [
            matchSnapshot?.dw1 ?? null,
            matchSnapshot?.dw2 ?? null,
            matchSnapshot?.gw1 ?? null,
            matchSnapshot?.gw2 ?? null,
            matchSnapshot?.status ?? null,
            matchSnapshot?.updated_by ?? null,
            matchSnapshot?.updated_at ?? null,
            matchId,
          ]
        );
      } catch (restoreError) {
        console.error(`Failed to restore match results for ${matchId}`, restoreError);
        return res.status(500).json({
          ok: false,
          message: "Could not get the results from BGA, and the previous result could not be restored.",
        });
      }
      console.error(`Failed to refresh match results for ${matchId}`, updaterError);
      return res.status(502).json({
        ok: false,
        message: "Could not get the results from BGA. Nothing was changed.",
      });
    }
    logUpdaterOutput(
      `match-results:${matchId}`,
      [execResult.stdout, execResult.stderr]
        .map((part) => String(part || "").trim())
        .filter(Boolean)
        .join("\n")
    );

    const refreshedMatch = await dbGetAsync(
      `
        SELECT
          id,
          tournament_id,
          time_utc,
          lineup_type,
          lineup_deadline_h,
          lineup_deadline_utc,
          number_of_duels,
          team_1,
          team_2,
          status,
          dw1,
          dw2,
          gw1,
          gw2,
          rating
        FROM matches
        WHERE id = ?
          AND deleted_at IS NULL
        LIMIT 1
      `,
      [matchId]
    );
    const refreshedDuels = await dbAllAsync(
      `
        SELECT
          id,
          dw1,
          dw2,
          status,
          results_last_error,
          results_checked_at
        FROM duels
        WHERE match_id = ?
          AND deleted_at IS NULL
        ORDER BY
          CASE WHEN duel_number IS NULL THEN 1 ELSE 0 END ASC,
          duel_number ASC,
          id ASC
      `,
      [matchId]
    );
    const refreshedDuelIds = refreshedDuels
      .map((row) => String(row?.id || "").trim())
      .filter(Boolean);
    const refreshedGames = refreshedDuelIds.length
      ? await dbAllAsync(
          `
            SELECT id
            FROM games
            WHERE trim(COALESCE(duel_id, '')) IN (${refreshedDuelIds.map(() => "?").join(", ")})
          `,
          refreshedDuelIds
        )
      : [];

    return logAuditEvent(
      {
        ...getAuditActor(req.user),
        event_type: "match.results_refetched",
        entity_type: "match",
        action: "refresh_results",
        record_id: matchId,
        changes: {
          results_refresh: {
            before: {
              status: existingMatch.status ?? null,
              dw1: existingMatch.dw1 ?? null,
              dw2: existingMatch.dw2 ?? null,
              gw1: existingMatch.gw1 ?? null,
              gw2: existingMatch.gw2 ?? null,
            },
            after: {
              status: refreshedMatch?.status ?? null,
              dw1: refreshedMatch?.dw1 ?? null,
              dw2: refreshedMatch?.dw2 ?? null,
              gw1: refreshedMatch?.gw1 ?? null,
              gw2: refreshedMatch?.gw2 ?? null,
            },
          },
        },
        metadata: {
          duels_total: refreshedDuels.length,
          duels_with_errors: refreshedDuels.filter((row) => String(row?.results_last_error || "").trim()).length,
          games_total: refreshedGames.length,
        },
      },
      () => res.json({
        ok: true,
        message: "Results updated.",
        match: refreshedMatch,
        summary: {
          duels_total: refreshedDuels.length,
          duels_done: refreshedDuels.filter((row) => String(row?.status || "").trim() === "Done").length,
          duels_in_progress: refreshedDuels.filter((row) => String(row?.status || "").trim() === "In progress").length,
          duels_error: refreshedDuels.filter((row) => String(row?.results_last_error || "").trim()).length,
          games_total: refreshedGames.length,
        },
        logs: String(execResult.stdout || execResult.stderr || "").trim(),
      })
    );
  } catch (error) {
    console.error(`Failed to refresh match results for ${matchId}`, error);
    const stderr = String(error?.stderr || "").trim();
    const stdout = String(error?.stdout || "").trim();
    return res.status(500).json({
      ok: false,
      message: stderr || stdout || error.message || "Failed to update match results.",
    });
  }
});

app.get("/friendly-find", (_req, res, next) => {
  db.all(
    `
      SELECT
        id,
        team,
        dates,
        time_1,
        time_2,
        number_of_players
      FROM friendly_find
      ORDER BY id DESC
    `,
    (err, rows) => {
      if (err) return next(err);
      return res.json({ ok: true, requests: rows || [] });
    }
  );
});

function parseFriendlyFindPayload(payload) {
  const team = String(payload?.team || "").trim().toUpperCase();
  const time1 = String(payload?.time_1 || "").trim();
  const time2 = String(payload?.time_2 || "").trim();
  const playersAvailable = String(payload?.number_of_players || "").trim();
  const rawDates = Array.isArray(payload?.dates) ? payload.dates : [];

  const normalizeDate = (value) => {
    const raw = String(value || "").trim();
    if (!/^\d{4}-\d{2}-\d{2}$/.test(raw)) return "";
    const ts = Date.parse(`${raw}T00:00:00Z`);
    if (!Number.isFinite(ts)) return "";
    return raw;
  };
  const normalizedDates = Array.from(new Set(rawDates.map(normalizeDate).filter(Boolean))).sort();

  return {
    team,
    time1,
    time2,
    playersAvailable,
    normalizedDates,
  };
}

app.post("/friendly-find", (req, res) => {
  if (!req.user) {
    return res.status(401).json({ ok: false, message: "Unauthorized" });
  }

  const isAdmin = Number(req.user.admin) === 1;
  const isTeamCaptain = Number(req.user.team_captain) === 1;
  const userAssociation = String(req.user.association || "").trim().toUpperCase();
  if (!isAdmin && !isTeamCaptain) {
    return res.status(403).json({ ok: false, message: "Forbidden" });
  }

  const payload = req.body && typeof req.body === "object" ? req.body : {};
  const {
    team,
    time1,
    time2,
    playersAvailable,
    normalizedDates,
  } = parseFriendlyFindPayload(payload);

  if (!team) {
    return res.status(400).json({ ok: false, message: "team is required" });
  }
  if (!isAdmin && (!userAssociation || team !== userAssociation)) {
    return res.status(403).json({ ok: false, message: "Captain can create requests only for own team" });
  }

  if (normalizedDates.length < 1 || normalizedDates.length > 5) {
    return res.status(400).json({ ok: false, message: "dates must contain from 1 to 5 valid dates" });
  }

  const isValidHour = (value) => /^([01]?\d|2[0-3]):00$/.test(String(value || "").trim());
  if (!isValidHour(time1) || !isValidHour(time2)) {
    return res.status(400).json({ ok: false, message: "time_1 and time_2 must be in HH:00 format" });
  }
  if (time1 > time2) {
    return res.status(400).json({ ok: false, message: "time_1 must be earlier than or equal to time_2" });
  }

  if (!playersAvailable) {
    return res.status(400).json({ ok: false, message: "number_of_players is required" });
  }

  return db.run(
    `
      INSERT INTO friendly_find (
        team,
        dates,
        time_1,
        time_2,
        number_of_players
      )
      VALUES (?, ?, ?, ?, ?)
    `,
    [team, JSON.stringify(normalizedDates), time1, time2, playersAvailable],
    function onInsert(insertErr) {
      if (insertErr) {
        return res.status(500).json({ ok: false, message: "Failed to create friendly find request" });
      }

      return db.get(
        `
          SELECT
            id,
            team,
            dates,
            time_1,
            time_2,
            number_of_players
          FROM friendly_find
          WHERE id = ?
          LIMIT 1
        `,
        [this.lastID],
        (selectErr, row) => {
          if (selectErr) {
            return res.status(500).json({ ok: false, message: "Failed to load created friendly find request" });
          }
          return logAuditEvent(
            {
              ...getAuditActor(req.user),
              event_type: "friendly_find.created",
              entity_type: "friendly_find",
              action: "create",
              record_id: String(this.lastID),
              changes: buildAuditCreationChanges(row || {}, FRIENDLY_FIND_AUDIT_FIELDS),
            },
            () => res.status(201).json({ ok: true, request: row || null })
          );
        }
      );
    }
  );
});

app.patch("/friendly-find/:id", (req, res) => {
  if (!req.user) {
    return res.status(401).json({ ok: false, message: "Unauthorized" });
  }

  const requestId = Number(req.params.id);
  if (!Number.isInteger(requestId) || requestId <= 0) {
    return res.status(400).json({ ok: false, message: "Invalid request id" });
  }

  const isAdmin = Number(req.user.admin) === 1;
  const isTeamCaptain = Number(req.user.team_captain) === 1;
  const userAssociation = String(req.user.association || "").trim().toUpperCase();
  if (!isAdmin && !isTeamCaptain) {
    return res.status(403).json({ ok: false, message: "Forbidden" });
  }

  return db.get(
    `
      SELECT
        id,
        team,
        dates,
        time_1,
        time_2,
        number_of_players
      FROM friendly_find
      WHERE id = ?
      LIMIT 1
    `,
    [requestId],
    (findErr, existingRow) => {
      if (findErr) {
        return res.status(500).json({ ok: false, message: "Failed to load friendly find request" });
      }
      if (!existingRow) {
        return res.status(404).json({ ok: false, message: "Friendly find request not found" });
      }

      const existingTeam = String(existingRow.team || "").trim().toUpperCase();
      if (!isAdmin && (!userAssociation || existingTeam !== userAssociation)) {
        return res.status(403).json({ ok: false, message: "Captain can edit requests only for own team" });
      }

      const payload = req.body && typeof req.body === "object" ? req.body : {};
      const {
        team,
        time1,
        time2,
        playersAvailable,
        normalizedDates,
      } = parseFriendlyFindPayload(payload);

      if (!team) {
        return res.status(400).json({ ok: false, message: "team is required" });
      }
      if (!isAdmin && (!userAssociation || team !== userAssociation)) {
        return res.status(403).json({ ok: false, message: "Captain can edit requests only for own team" });
      }
      if (normalizedDates.length < 1 || normalizedDates.length > 5) {
        return res.status(400).json({ ok: false, message: "dates must contain from 1 to 5 valid dates" });
      }

      const isValidHour = (value) => /^([01]?\d|2[0-3]):00$/.test(String(value || "").trim());
      if (!isValidHour(time1) || !isValidHour(time2)) {
        return res.status(400).json({ ok: false, message: "time_1 and time_2 must be in HH:00 format" });
      }
      if (time1 > time2) {
        return res.status(400).json({ ok: false, message: "time_1 must be earlier than or equal to time_2" });
      }
      if (!playersAvailable) {
        return res.status(400).json({ ok: false, message: "number_of_players is required" });
      }

      return db.run(
        `
          UPDATE friendly_find
          SET
            team = ?,
            dates = ?,
            time_1 = ?,
            time_2 = ?,
            number_of_players = ?
          WHERE id = ?
        `,
        [team, JSON.stringify(normalizedDates), time1, time2, playersAvailable, requestId],
        function onUpdate(updateErr) {
          if (updateErr) {
            return res.status(500).json({ ok: false, message: "Failed to update friendly find request" });
          }
          if (!this || this.changes === 0) {
            return res.status(404).json({ ok: false, message: "Friendly find request not found" });
          }
          return db.get(
            `
              SELECT
                id,
                team,
                dates,
                time_1,
                time_2,
                number_of_players
              FROM friendly_find
              WHERE id = ?
              LIMIT 1
            `,
            [requestId],
            (selectErr, row) => {
              if (selectErr) {
                return res.status(500).json({ ok: false, message: "Failed to load updated friendly find request" });
              }
              return logAuditEvent(
                {
                  ...getAuditActor(req.user),
                  event_type: "friendly_find.updated",
                  entity_type: "friendly_find",
                  action: "update",
                  record_id: String(requestId),
                  changes: buildAuditChanges(existingRow || {}, row || {}, FRIENDLY_FIND_AUDIT_FIELDS),
                },
                () => res.json({ ok: true, request: row || null })
              );
            }
          );
        }
      );
    }
  );
});

app.delete("/friendly-find/:id", (req, res) => {
  if (!req.user) {
    return res.status(401).json({ ok: false, message: "Unauthorized" });
  }

  const requestId = Number(req.params.id);
  if (!Number.isInteger(requestId) || requestId <= 0) {
    return res.status(400).json({ ok: false, message: "Invalid request id" });
  }

  const isAdmin = Number(req.user.admin) === 1;
  const isTeamCaptain = Number(req.user.team_captain) === 1;
  const userAssociation = String(req.user.association || "").trim().toUpperCase();
  if (!isAdmin && !isTeamCaptain) {
    return res.status(403).json({ ok: false, message: "Forbidden" });
  }

  return db.get(
    `
      SELECT
        id,
        team,
        dates,
        time_1,
        time_2,
        number_of_players
      FROM friendly_find
      WHERE id = ?
      LIMIT 1
    `,
    [requestId],
    (findErr, existingRow) => {
      if (findErr) {
        return res.status(500).json({ ok: false, message: "Failed to load friendly find request" });
      }
      if (!existingRow) {
        return res.status(404).json({ ok: false, message: "Friendly find request not found" });
      }

      const existingTeam = String(existingRow.team || "").trim().toUpperCase();
      if (!isAdmin && (!userAssociation || existingTeam !== userAssociation)) {
        return res.status(403).json({ ok: false, message: "Captain can delete requests only for own team" });
      }

      return db.run(
        `
          DELETE FROM friendly_find
          WHERE id = ?
        `,
        [requestId],
        function onDelete(deleteErr) {
          if (deleteErr) {
            return res.status(500).json({ ok: false, message: "Failed to delete friendly find request" });
          }
          if (!this || this.changes === 0) {
            return res.status(404).json({ ok: false, message: "Friendly find request not found" });
          }
          return logAuditEvent(
            {
              ...getAuditActor(req.user),
              event_type: "friendly_find.deleted",
              entity_type: "friendly_find",
              action: "delete",
              record_id: String(requestId),
              changes: buildAuditDeletionChanges(existingRow || {}, FRIENDLY_FIND_AUDIT_FIELDS),
            },
            () => res.json({ ok: true })
          );
        }
      );
    }
  );
});

app.get("/auth/me", (req, res) => {
  res.set("Cache-Control", "no-store");
  if (!req.user) {
    if (req.actorUser && req.impersonation?.active) {
      return res.status(409).json({
        authenticated: true,
        user: null,
        message: "Target user is unavailable",
        impersonation: {
          active: true,
          id: req.impersonation.id,
          startedAt: req.impersonation.startedAt,
          actor: getImpersonationUserSummary(req.actorUser),
          target: { id: req.impersonation.targetUserId },
        },
      });
    }
    return res.status(401).json({ authenticated: false });
  }

  const {
    id,
    google_id,
    email,
    name,
    picture,
    player_id,
    admin,
    bga_nickname,
    profile_name,
    profile_email,
    association,
    master_title,
    master_title_date,
    team_captain,
  } = req.user;
  // The bot's bga_id is its author id, not a player. Player Hub pages open only for users with profile.id,
  // so the bot gets its author id there and works like any other global admin.
  const bga_id = isGgBotUser(req.user) ? null : req.user.bga_id;
  const profileId = isGgBotUser(req.user) ? getActorPlayerId(req.user) : player_id || bga_id || null;
  const myProfileUrl = player_id
    ? `${SITE_BASE_URL}/player/?id=${encodeURIComponent(player_id)}`
    : `${SITE_BASE_URL}/player/?id=noprofile`;
  const isAdmin = Number(admin) === 1;

  const impersonation = req.impersonation?.active
    ? {
        active: true,
        id: req.impersonation.id,
        startedAt: req.impersonation.startedAt,
        actor: getImpersonationUserSummary(req.actorUser),
        target: getImpersonationUserSummary(req.user),
      }
    : { active: false };

  return res.json({
    authenticated: true,
    user: {
      id,
      user_id: id,
      googleId: google_id,
      google_id,
      email,
      name,
      picture,
      bgaId: bga_id || null,
      bga_id: bga_id || null,
      playerId: player_id || null,
      player_id: player_id || null,
      isAdmin,
      admin: Number(admin) === 1 ? 1 : 0,
      myProfileUrl,
      adminPanelUrl: isAdmin ? `${SITE_BASE_URL}/admin` : null,
      profile: {
        id: profileId,
        player_id: player_id || null,
        bga_id: bga_id || null,
        bgaNickname: bga_nickname || null,
        bga_nickname: bga_nickname || null,
        name: profile_name || null,
        association: association || null,
        email: profile_email || null,
        masterTitle: Number(master_title) === 1,
        master_title: Number(master_title) === 1 ? 1 : 0,
        masterTitleDate: master_title_date || null,
        master_title_date: master_title_date || null,
        teamCaptain: Number(team_captain) === 1,
        team_captain: Number(team_captain) === 1 ? 1 : 0,
      },
    },
    impersonation,
  });
});

app.get("/auth/can-edit-player/:playerId", (req, res) => {
  if (!req.user) {
    return res.status(401).json({ authenticated: false, canEdit: false });
  }

  const requestedPlayerId = String(req.params.playerId || "").trim();
  const linkedPlayerId = String(req.user.player_id || "").trim();
  const isAdmin = Number(req.user.admin) === 1;
  const isTeamCaptain = Number(req.user.team_captain) === 1;
  const userAssociation = String(req.user.association || "").trim().toLowerCase();

  if (!requestedPlayerId) {
    return res.json({
      authenticated: true,
      canEdit: false,
      isAdmin,
      isTeamCaptain,
      requestedPlayerId,
      linkedPlayerId: linkedPlayerId || null,
    });
  }

  // Rule 1: admin can edit any profile.
  if (isAdmin) {
    return res.json({
      authenticated: true,
      canEdit: true,
      isAdmin,
      isTeamCaptain,
      requestedPlayerId,
      linkedPlayerId: linkedPlayerId || null,
    });
  }

  // Rule 2: owner can edit own profile.
  if (requestedPlayerId === linkedPlayerId) {
    return res.json({
      authenticated: true,
      canEdit: true,
      isAdmin,
      isTeamCaptain,
      requestedPlayerId,
      linkedPlayerId: linkedPlayerId || null,
    });
  }

  // Rule 3: team captain can edit profiles with the same association.
  if (isTeamCaptain && userAssociation) {
    return db.get(
      "SELECT association FROM profiles WHERE id = ? LIMIT 1",
      [requestedPlayerId],
      (targetErr, targetRow) => {
        if (targetErr) return res.status(500).json({ authenticated: true, canEdit: false });
        const targetAssociation = String(targetRow?.association || "").trim().toLowerCase();
        const canEdit = targetAssociation !== "" && targetAssociation === userAssociation;
        return res.json({
          authenticated: true,
          canEdit,
          isAdmin,
          isTeamCaptain,
          requestedPlayerId,
          linkedPlayerId: linkedPlayerId || null,
        });
      }
    );
  }

  return res.json({
    authenticated: true,
    canEdit: false,
    isAdmin,
    isTeamCaptain,
    requestedPlayerId,
    linkedPlayerId: linkedPlayerId || null,
  });
});

app.patch("/profiles/:playerId", (req, res) => {
  if (!req.user) {
    return res.status(401).json({ ok: false, message: "Unauthorized" });
  }

  const requestedPlayerId = String(req.params.playerId || "").trim();
  if (!requestedPlayerId) {
    return res.status(400).json({ ok: false, message: "playerId is required" });
  }

  const linkedPlayerId = String(req.user.player_id || "").trim();
  const actorPlayerId = getActorPlayerId(req.user);
  const isAdmin = Number(req.user.admin) === 1;
  const isTeamCaptain = Number(req.user.team_captain) === 1;
  const userAssociation = String(req.user.association || "").trim().toLowerCase();

  const payload = req.body && typeof req.body === "object" ? req.body : {};
  const hasBgaNicknameInPayload = Object.prototype.hasOwnProperty.call(payload, "bga_nickname");
  const hasAssociationInPayload = Object.prototype.hasOwnProperty.call(payload, "association");
  const hasTeamCaptainInPayload = Object.prototype.hasOwnProperty.call(payload, "team_captain");

  if (hasBgaNicknameInPayload && !isAdmin) {
    return res.status(403).json({ ok: false, message: "Only global admins can edit BGA nickname" });
  }

  const normalizeText = (value) => {
    const v = String(value ?? "").trim();
    return v === "" ? null : v;
  };

  const normalizeBool = (value) => {
    if (typeof value === "boolean") return value;
    if (typeof value === "number") return value === 1;
    const raw = String(value ?? "").trim().toLowerCase();
    return raw === "1" || raw === "true" || raw === "yes" || raw === "on";
  };

  const profilePatch = {
    bga_nickname: hasBgaNicknameInPayload ? normalizeText(payload.bga_nickname) : null,
    name: normalizeText(payload.name),
    status: normalizeText(payload.status) || "Active",
    master_title: normalizeBool(payload.master_title) ? 1 : 0,
    master_title_date: normalizeText(payload.master_title_date),
    email: normalizeText(payload.email),
    association: normalizeText(payload.association),
    team_captain: hasTeamCaptainInPayload ? (normalizeBool(payload.team_captain) ? 1 : 0) : null,
    telegram: normalizeText(payload.telegram),
    whatsapp: normalizeText(payload.whatsapp),
    discord: normalizeText(payload.discord),
    instagram: normalizeText(payload.instagram),
    contact_email: normalizeText(payload.contact_email),
  };

  if (hasBgaNicknameInPayload && !profilePatch.bga_nickname) {
    return res.status(400).json({ ok: false, message: "bga_nickname cannot be empty" });
  }

  if (profilePatch.master_title === 1 && !profilePatch.master_title_date) {
    return res.status(400).json({
      ok: false,
      message: "master_title_date is required when master_title is enabled",
    });
  }

  if (profilePatch.master_title === 0) {
    profilePatch.master_title_date = null;
  }

  if (profilePatch.status !== "Active" && profilePatch.status !== "Inactive" && profilePatch.status !== "Removed") {
    return res.status(400).json({ ok: false, message: "status must be Active, Inactive or Removed" });
  }

  if (isAdmin && hasAssociationInPayload && !profilePatch.association) {
    return res.status(400).json({ ok: false, message: "association cannot be empty" });
  }

  const ownerCanEdit = requestedPlayerId === linkedPlayerId;
  const decideAndUpdate = (captainCanEdit) => {
    const canEdit = isAdmin || ownerCanEdit || captainCanEdit;
    if (!canEdit) {
      return res.status(403).json({ ok: false, message: "Forbidden" });
    }

    const allowedPatch = isAdmin
      ? profilePatch
      : captainCanEdit
        ? {
            name: profilePatch.name,
            status: profilePatch.status,
            master_title: profilePatch.master_title,
            master_title_date: profilePatch.master_title_date,
            email: profilePatch.email,
            telegram: profilePatch.telegram,
            whatsapp: profilePatch.whatsapp,
            discord: profilePatch.discord,
            instagram: profilePatch.instagram,
            contact_email: profilePatch.contact_email,
          }
        : {
            name: profilePatch.name,
            status: profilePatch.status,
            master_title: profilePatch.master_title,
            master_title_date: profilePatch.master_title_date,
            telegram: profilePatch.telegram,
            whatsapp: profilePatch.whatsapp,
            discord: profilePatch.discord,
            instagram: profilePatch.instagram,
            contact_email: profilePatch.contact_email,
          };

    const sql = isAdmin
      ? `
          UPDATE profiles
          SET
            bga_nickname = COALESCE(?, bga_nickname),
            name = ?,
            status = ?,
            master_title = ?,
            master_title_date = ?,
            email = ?,
            association = COALESCE(?, association),
            team_captain = COALESCE(?, team_captain),
            telegram = ?,
            whatsapp = ?,
            discord = ?,
            instagram = ?,
            contact_email = ?,
            updated_by = ?,
            updated_at = CURRENT_TIMESTAMP
          WHERE id = ?
            AND deleted_at IS NULL
        `
      : captainCanEdit
        ? `
          UPDATE profiles
          SET
            name = ?,
            status = ?,
            master_title = ?,
            master_title_date = ?,
            email = ?,
            telegram = ?,
            whatsapp = ?,
            discord = ?,
            instagram = ?,
            contact_email = ?,
            updated_by = ?,
            updated_at = CURRENT_TIMESTAMP
          WHERE id = ?
            AND deleted_at IS NULL
        `
      : `
          UPDATE profiles
          SET
            name = ?,
            status = ?,
            master_title = ?,
            master_title_date = ?,
            telegram = ?,
            whatsapp = ?,
            discord = ?,
            instagram = ?,
            contact_email = ?,
            updated_by = ?,
            updated_at = CURRENT_TIMESTAMP
          WHERE id = ?
            AND deleted_at IS NULL
        `;

    const params = isAdmin
      ? [
          allowedPatch.bga_nickname,
          allowedPatch.name,
          allowedPatch.status,
          allowedPatch.master_title,
          allowedPatch.master_title_date,
          allowedPatch.email,
          allowedPatch.association,
          allowedPatch.team_captain,
          allowedPatch.telegram,
          allowedPatch.whatsapp,
          allowedPatch.discord,
          allowedPatch.instagram,
          allowedPatch.contact_email,
          actorPlayerId,
          requestedPlayerId,
        ]
      : captainCanEdit
        ? [
          allowedPatch.name,
          allowedPatch.status,
          allowedPatch.master_title,
          allowedPatch.master_title_date,
          allowedPatch.email,
          allowedPatch.telegram,
          allowedPatch.whatsapp,
          allowedPatch.discord,
          allowedPatch.instagram,
          allowedPatch.contact_email,
          actorPlayerId,
          requestedPlayerId,
        ]
      : [
          allowedPatch.name,
          allowedPatch.status,
          allowedPatch.master_title,
          allowedPatch.master_title_date,
          allowedPatch.telegram,
          allowedPatch.whatsapp,
          allowedPatch.discord,
          allowedPatch.instagram,
          allowedPatch.contact_email,
          actorPlayerId,
          requestedPlayerId,
        ];

    const updateProfile = () => db.get(
      `
        SELECT
          id,
          bga_nickname,
          name,
          association,
          COALESCE(NULLIF(trim(status), ''), 'Active') AS status,
          email,
          COALESCE(master_title, 0) AS master_title,
          master_title_date,
          COALESCE(team_captain, 0) AS team_captain,
          telegram,
          whatsapp,
          discord,
          instagram,
          contact_email
        FROM profiles
        WHERE id = ?
          AND deleted_at IS NULL
        LIMIT 1
      `,
      [requestedPlayerId],
      (beforeErr, beforeRow) => {
        if (beforeErr) {
          return res.status(500).json({ ok: false, message: "Failed to load profile before update" });
        }
        if (!beforeRow) {
          return res.status(404).json({ ok: false, message: "Profile not found" });
        }

        return db.run(sql, params, function onUpdate(updateErr) {
          if (updateErr) {
            return res.status(500).json({ ok: false, message: "Failed to update profile" });
          }
          if (!this || this.changes === 0) {
            return res.status(404).json({ ok: false, message: "Profile not found" });
          }

          return db.get(
            `
              SELECT
                id,
                bga_nickname,
                name,
                association,
                COALESCE(NULLIF(trim(status), ''), 'Active') AS status,
                email,
                COALESCE(master_title, 0) AS master_title,
                master_title_date,
                COALESCE(team_captain, 0) AS team_captain,
                telegram,
                whatsapp,
                discord,
                instagram,
                contact_email
              FROM profiles
              WHERE id = ?
                AND deleted_at IS NULL
              LIMIT 1
            `,
            [requestedPlayerId],
            (selectErr, row) => {
              if (selectErr) {
                return res.status(500).json({ ok: false, message: "Failed to load updated profile" });
              }
              const changes = buildAuditChanges(beforeRow || {}, row || {}, PROFILE_AUDIT_FIELDS);
              return syncUsersBgaIdForProfile(
                requestedPlayerId,
                row?.email,
                {
                  actor: getAuditActor(req.user),
                  source: "profile_email_change",
                },
                async (syncErr) => {
                  if (syncErr) {
                    return res.status(500).json({ ok: false, message: "Profile updated, but failed to sync linked user" });
                  }
                  try {
                    await syncCaptainNewsEditorForProfile(requestedPlayerId, actorPlayerId);
                  } catch (newsEditorSyncErr) {
                    console.error("Failed to sync news editor after profile update", newsEditorSyncErr);
                    return res.status(500).json({ ok: false, message: "Profile updated, but failed to sync news editor access" });
                  }
                  if (!Object.keys(changes).length) {
                    return res.json({ ok: true, profile: row || null });
                  }
                  return logAuditEvent(
                    {
                      ...getAuditActor(req.user),
                      event_type: "profile.updated",
                      entity_type: "profile",
                      action: "update",
                      record_id: requestedPlayerId,
                      changes,
                    },
                    () => res.json({ ok: true, profile: row || null })
                  );
                }
              );
            }
          );
        });
      }
    );

    const runUpdate = () => {
      if (!hasBgaNicknameInPayload) return updateProfile();

      return db.get(
        `
          SELECT id
          FROM profiles
          WHERE lower(COALESCE(bga_nickname, '')) = lower(?)
            AND id <> ?
            AND deleted_at IS NULL
          LIMIT 1
        `,
        [allowedPatch.bga_nickname, requestedPlayerId],
        (dupNicknameErr, dupNicknameRow) => {
          if (dupNicknameErr) {
            return res.status(500).json({ ok: false, message: "Failed to validate BGA nickname uniqueness" });
          }
          if (dupNicknameRow) {
            return res.status(409).json({ ok: false, message: "BGA nickname is already used by another profile" });
          }
          return updateProfile();
        }
      );
    };

    const nextEmail = typeof allowedPatch.email === "string" ? String(allowedPatch.email || "").trim() : null;
    if (!nextEmail) {
      return runUpdate();
    }

    return db.get(
      `
        SELECT id
        FROM profiles
        WHERE lower(COALESCE(email, '')) = lower(?)
          AND id <> ?
          AND deleted_at IS NULL
        LIMIT 1
      `,
      [nextEmail, requestedPlayerId],
      (dupEmailErr, dupEmailRow) => {
        if (dupEmailErr) {
          return res.status(500).json({ ok: false, message: "Failed to validate email uniqueness" });
        }
        if (dupEmailRow) {
          return res.status(409).json({ ok: false, message: "Login Email is already used by another profile" });
        }
        return runUpdate();
      }
    );
  };

  if (isTeamCaptain && userAssociation && !isAdmin) {
    if (ownerCanEdit) {
      return decideAndUpdate(true);
    }
    return db.get(
      "SELECT association FROM profiles WHERE id = ? AND deleted_at IS NULL LIMIT 1",
      [requestedPlayerId],
      (targetErr, targetRow) => {
        if (targetErr) {
          return res.status(500).json({ ok: false, message: "Failed to validate access" });
        }
        const targetAssociation = String(targetRow?.association || "").trim().toLowerCase();
        const captainCanEdit = targetAssociation !== "" && targetAssociation === userAssociation;
        return decideAndUpdate(captainCanEdit);
      }
    );
  }

  return decideAndUpdate(false);
});

app.post("/profiles/:playerId/get-bga-data", requireAdmin, async (req, res) => {
  const requestedPlayerId = String(req.params.playerId || "").trim();
  if (!requestedPlayerId) {
    return res.status(400).json({ ok: false, message: "playerId is required" });
  }

  const actor = getAuditActor(req.user);
  const actorPlayerId = getActorPlayerId(req.user);
  const authServerRoot = path.resolve(__dirname, "..");
  const updateScriptPath = path.resolve(authServerRoot, "run_update_profile_bga_data.py");
  const pythonBin = String(process.env.PYTHON_BIN || "python3").trim() || "python3";

  const parseScriptJson = (raw) => {
    const text = String(raw || "").trim();
    if (!text) return null;
    try {
      return JSON.parse(text);
    } catch (_error) {
      return null;
    }
  };

  try {
    await ensureProfileAvatarColumn();

    const beforeRow = await dbGetAsync(
      `
        SELECT
          id,
          bga_nickname,
          avatar,
          name,
          association,
          COALESCE(NULLIF(trim(status), ''), 'Active') AS status,
          email,
          COALESCE(master_title, 0) AS master_title,
          master_title_date,
          COALESCE(team_captain, 0) AS team_captain,
          telegram,
          whatsapp,
          discord,
          instagram,
          contact_email
        FROM profiles
        WHERE id = ?
          AND deleted_at IS NULL
        LIMIT 1
      `,
      [requestedPlayerId]
    );
    if (!beforeRow) {
      return res.status(404).json({ ok: false, message: "Profile not found" });
    }

    let scriptPayload = null;
    try {
      const { stdout } = await execFileAsync(
        pythonBin,
        [updateScriptPath, "--db-path", dbFullPath, "--player-id", requestedPlayerId],
        { cwd: authServerRoot }
      );
      scriptPayload = parseScriptJson(stdout);
    } catch (error) {
      scriptPayload = parseScriptJson(error?.stdout);
      console.error("Get BGA Data failed", {
        playerId: requestedPlayerId,
        pythonBin,
        script: updateScriptPath,
        code: error?.code ?? null,
        signal: error?.signal ?? null,
        stdout: String(error?.stdout || "").trim(),
        stderr: String(error?.stderr || "").trim(),
      });
      const message = scriptPayload?.message
        || String(error?.stderr || "").trim()
        || "Failed to get BGA data";
      return res.status(500).json({ ok: false, message });
    }

    const afterRow = await dbGetAsync(
      `
        SELECT
          id,
          bga_nickname,
          avatar,
          name,
          association,
          COALESCE(NULLIF(trim(status), ''), 'Active') AS status,
          email,
          COALESCE(master_title, 0) AS master_title,
          master_title_date,
          COALESCE(team_captain, 0) AS team_captain,
          telegram,
          whatsapp,
          discord,
          instagram,
          contact_email
        FROM profiles
        WHERE id = ?
          AND deleted_at IS NULL
        LIMIT 1
      `,
      [requestedPlayerId]
    );
    if (!afterRow) {
      return res.status(404).json({ ok: false, message: "Profile not found after update" });
    }

    const changes = buildAuditChanges(beforeRow || {}, afterRow || {}, PROFILE_AUDIT_FIELDS);
    const responsePayload = {
      ok: true,
      message: scriptPayload?.message
        || (scriptPayload?.updated ? "BGA data updated." : "BGA data is already up to date."),
      profile: {
        id: afterRow.id,
        bga_nickname: afterRow.bga_nickname || null,
        avatar: afterRow.avatar || null,
        status: afterRow.status || "Active",
      },
      result: scriptPayload || null,
    };

    if (!Object.keys(changes).length) {
      return res.json(responsePayload);
    }

    return logAuditEvent(
      {
        ...actor,
        actor_player_id: actorPlayerId,
        event_type: "profile.updated",
        entity_type: "profile",
        action: "update",
        record_id: requestedPlayerId,
        changes,
        metadata: {
          source: "bga_get_data",
          matched_player_id: scriptPayload?.matched_player_id ?? null,
          source_url: scriptPayload?.source_url ?? null,
        },
      },
      () => res.json(responsePayload)
    );
  } catch (error) {
    console.error("Failed to get BGA profile data", error);
    return res.status(500).json({
      ok: false,
      message: String(error?.message || "").trim() || "Failed to get BGA data",
    });
  }
});

app.get("/profiles/:playerId/delete-check", (req, res) => {
  if (!req.user) {
    return res.status(401).json({ ok: false, message: "Unauthorized" });
  }

  const requestedPlayerId = String(req.params.playerId || "").trim();
  if (!requestedPlayerId) {
    return res.status(400).json({ ok: false, message: "playerId is required" });
  }

  const actorPlayerId = getActorPlayerId(req.user);
  const isAdmin = Number(req.user.admin) === 1;

  return db.get(
    `
      SELECT
        id,
        created_by,
        bga_nickname,
        name,
        association,
        COALESCE(NULLIF(trim(status), ''), 'Active') AS status,
        email,
        COALESCE(master_title, 0) AS master_title,
        master_title_date,
        COALESCE(team_captain, 0) AS team_captain,
        telegram,
        whatsapp,
        discord,
        instagram,
        contact_email
      FROM profiles
      WHERE id = ?
        AND deleted_at IS NULL
      LIMIT 1
    `,
    [requestedPlayerId],
    (profileErr, profileRow) => {
      if (profileErr) {
        return res.status(500).json({ ok: false, message: "Failed to load profile" });
      }
      if (!profileRow) {
        return res.status(404).json({ ok: false, message: "Profile not found" });
      }

      const createdBy = String(profileRow.created_by || "").trim();
      if (!isAdmin && (!actorPlayerId || createdBy !== actorPlayerId)) {
        return res.status(403).json({ ok: false, message: "Forbidden" });
      }

      return db.get(
        `
        SELECT 1 AS assigned
        FROM (
          SELECT player_1_id AS player_id
          FROM duels
          WHERE deleted_at IS NULL
            AND (player_1_id = ? OR player_2_id = ?)
          UNION ALL
          SELECT player_id
          FROM match_lineup_entries
          WHERE trim(COALESCE(player_id, '')) = trim(?)
            AND deleted_at IS NULL
        ) assigned_lineups
        LIMIT 1
      `,
        [requestedPlayerId, requestedPlayerId, requestedPlayerId],
        (lineupErr, lineupRow) => {
          if (lineupErr) {
            return res.status(500).json({ ok: false, message: "Failed to validate duels" });
          }
          if (lineupRow) {
            return res.json({
              ok: true,
              can_delete: false,
              message: "This player is already assigned to one or more match duels and cannot be deleted.",
            });
          }
          return res.json({ ok: true, can_delete: true });
        }
      );
    }
  );
});

app.delete("/profiles/:playerId", (req, res) => {
  if (!req.user) {
    return res.status(401).json({ ok: false, message: "Unauthorized" });
  }

  const requestedPlayerId = String(req.params.playerId || "").trim();
  if (!requestedPlayerId) {
    return res.status(400).json({ ok: false, message: "playerId is required" });
  }

  const actorPlayerId = getActorPlayerId(req.user);
  const isAdmin = Number(req.user.admin) === 1;

  return db.get(
    `
      SELECT
        id,
        created_by,
        bga_nickname,
        association,
        COALESCE(NULLIF(trim(status), ''), 'Active') AS status,
        name,
        email,
        COALESCE(master_title, 0) AS master_title,
        master_title_date,
        COALESCE(team_captain, 0) AS team_captain,
        telegram,
        whatsapp,
        discord,
        instagram,
        contact_email
      FROM profiles
      WHERE id = ?
        AND deleted_at IS NULL
      LIMIT 1
    `,
    [requestedPlayerId],
    (profileErr, profileRow) => {
      if (profileErr) {
        return res.status(500).json({ ok: false, message: "Failed to load profile" });
      }
      if (!profileRow) {
        return res.status(404).json({ ok: false, message: "Profile not found" });
      }

      const createdBy = String(profileRow.created_by || "").trim();
      if (!isAdmin && (!actorPlayerId || createdBy !== actorPlayerId)) {
        return res.status(403).json({ ok: false, message: "Forbidden" });
      }

      return db.get(
        `
        SELECT 1 AS assigned
        FROM (
          SELECT player_1_id AS player_id
          FROM duels
          WHERE deleted_at IS NULL
            AND (player_1_id = ? OR player_2_id = ?)
          UNION ALL
          SELECT player_id
          FROM match_lineup_entries
          WHERE trim(COALESCE(player_id, '')) = trim(?)
            AND deleted_at IS NULL
        ) assigned_lineups
        LIMIT 1
      `,
        [requestedPlayerId, requestedPlayerId, requestedPlayerId],
        (lineupErr, lineupRow) => {
          if (lineupErr) {
            return res.status(500).json({ ok: false, message: "Failed to validate duels" });
          }
          if (lineupRow) {
            return res.status(409).json({
              ok: false,
              message: "This player is already assigned to one or more match duels and cannot be deleted.",
            });
          }

          return db.run(
            `
              UPDATE profiles
              SET
                deleted_at = CURRENT_TIMESTAMP,
                deleted_by = ?,
                updated_by = ?,
                updated_at = CURRENT_TIMESTAMP
              WHERE id = ?
                AND deleted_at IS NULL
            `,
            [actorPlayerId, actorPlayerId, requestedPlayerId],
            function onDelete(deleteErr) {
              if (deleteErr) {
                return res.status(500).json({ ok: false, message: "Failed to delete profile" });
              }
              if (!this || this.changes === 0) {
                return res.status(404).json({ ok: false, message: "Profile not found" });
              }
              return deleteNewsEditorsForProfile(requestedPlayerId)
                .then(() => logAuditEvent(
                  {
                    ...getAuditActor(req.user),
                    event_type: "profile.deleted",
                    entity_type: "profile",
                    action: "delete",
                    record_id: requestedPlayerId,
                    changes: buildAuditDeletionChanges(profileRow || {}, PROFILE_AUDIT_FIELDS),
                  },
                  () => res.json({ ok: true })
                ))
                .catch((newsEditorDeleteErr) => {
                  console.error("Failed to delete news editor access after profile delete", newsEditorDeleteErr);
                  return res.status(500).json({ ok: false, message: "Profile deleted, but failed to clean news editor access" });
                });
            }
          );
        }
      );
    }
  );
});

app.post("/auth/logout", (req, res, next) => {
  req.logout((logoutErr) => {
    if (logoutErr) return next(logoutErr);
    req.session.destroy((destroyErr) => {
      if (destroyErr) return next(destroyErr);
      res.clearCookie("connect.sid");
      return res.json({ ok: true });
    });
  });
});

inPersonSchemaReady
  .then(() => ensureCategoriesSchema(db))
  .then(() => {
    app.listen(PORT, () => {
      console.log(`Auth server running on port ${PORT}`);
    });
    // Public data API: flushes key usage counters and rebuilds the bulk snapshots on a timer.
    publicDataApi.startBackgroundJobs();
    // The BGA updater writes CCL results straight into duels; move the brackets on every minute.
    startCclBracketSync(db, {
      logAuditEvent: (entry, done) => logAuditEvent({ actor_user_id: null, ...entry }, done),
    });
    // CCL matches generated before badges existed get their default badge once.
    backfillCclMatchBadges(db)
      .then((count) => { if (count) console.log(`CCL match badges filled: ${count}`); })
      .catch((error) => console.error("Failed to fill CCL match badges", error));
  })
  .catch((error) => {
    console.error("Failed to initialize required schemas; server will not start", error);
    process.exitCode = 1;
    db.close(() => {});
  });
