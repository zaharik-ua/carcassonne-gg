export const PROFILE_BGA_PEAK_ELO_SCRIPT_ID = "profile-bga-peak-elo";
export const PROFILE_BGA_PEAK_ELO_PROGRESS_PREFIX = "BGA_PEAK_ELO_BATCH_EVENT ";
export const PROFILE_BGA_PEAK_ELO_MAX_PLAYERS = 500;
const SELECTION_MODES = new Set(["gg_rank", "player_ids"]);

function parseIntegerOption(value, fallback, { name, min, max }) {
  if (value === undefined || value === null || value === "") {
    if (fallback === undefined) throw new RangeError(`${name} is required`);
    return fallback;
  }
  const normalized = typeof value === "number" ? value : Number(String(value).trim());
  if (!Number.isInteger(normalized) || normalized < min || normalized > max) {
    throw new RangeError(`${name} must be an integer between ${min} and ${max}`);
  }
  return normalized;
}

export function parsePlayerIdsList(value) {
  const tokens = (Array.isArray(value) ? value : [value])
    .flatMap((item) => String(item ?? "").split(/[\s,;]+/))
    .map((item) => item.trim())
    .filter(Boolean);
  const invalid = tokens.filter((item) => !/^\d+$/.test(item));
  if (invalid.length) {
    throw new RangeError(`player_ids must contain numeric BGA ids only: ${invalid.slice(0, 5).join(", ")}`);
  }
  const ids = [...new Set(tokens)];
  if (!ids.length) throw new RangeError("player_ids must contain at least one id");
  if (ids.length > PROFILE_BGA_PEAK_ELO_MAX_PLAYERS) {
    throw new RangeError(`player_ids can contain at most ${PROFILE_BGA_PEAK_ELO_MAX_PLAYERS} ids`);
  }
  return ids;
}

export function normalizeProfileBgaPeakEloOptions(input = {}) {
  const selectionMode = String(input?.selection_mode || "gg_rank").trim();
  if (!SELECTION_MODES.has(selectionMode)) {
    throw new RangeError("selection_mode must be gg_rank or player_ids");
  }
  const common = {
    batch_size: parseIntegerOption(input?.batch_size, 10, { name: "batch_size", min: 1, max: 50 }),
    stop_after_consecutive_failures: parseIntegerOption(input?.stop_after_consecutive_failures, 5, {
      name: "stop_after_consecutive_failures",
      min: 1,
      max: 100,
    }),
  };

  if (selectionMode === "player_ids") {
    return {
      selection_mode: selectionMode,
      player_ids: parsePlayerIdsList(input?.player_ids),
      gg_rank_from: null,
      gg_rank_to: null,
      ...common,
    };
  }

  const rankFrom = parseIntegerOption(input?.gg_rank_from, 1, { name: "gg_rank_from", min: 1, max: 100000 });
  const rankTo = parseIntegerOption(input?.gg_rank_to, 50, { name: "gg_rank_to", min: 1, max: 100000 });
  if (rankTo < rankFrom) throw new RangeError("gg_rank_to must be greater than or equal to gg_rank_from");
  if (rankTo - rankFrom + 1 > PROFILE_BGA_PEAK_ELO_MAX_PLAYERS) {
    throw new RangeError(`GG rank range can contain at most ${PROFILE_BGA_PEAK_ELO_MAX_PLAYERS} positions`);
  }
  return {
    selection_mode: selectionMode,
    player_ids: [],
    gg_rank_from: rankFrom,
    gg_rank_to: rankTo,
    ...common,
  };
}

export function buildProfileBgaPeakEloCandidatesQuery(options) {
  const select = `
    SELECT
      trim(id) AS id,
      bga_nickname,
      gg_rating_position,
      bga_peak_elo_2026,
      bga_peak_elo_2026_updated_at
    FROM profiles
    WHERE deleted_at IS NULL
      AND trim(COALESCE(id, '')) <> ''
      AND trim(id) NOT GLOB '*[^0-9]*'
  `;
  if (options.selection_mode === "player_ids") {
    const placeholders = options.player_ids.map(() => "?").join(", ");
    return {
      sql: `${select} AND trim(id) IN (${placeholders})`,
      params: [...options.player_ids],
    };
  }
  return {
    sql: `${select} AND gg_rating_position BETWEEN ? AND ? ORDER BY gg_rating_position ASC, rowid ASC`,
    params: [options.gg_rank_from, options.gg_rank_to],
  };
}

export function resolveProfileBgaPeakEloCandidates(options, rows) {
  const candidates = (Array.isArray(rows) ? rows : []).map((row) => ({
    id: String(row?.id || "").trim(),
    bga_nickname: row?.bga_nickname ? String(row.bga_nickname) : null,
    gg_rating_position: row?.gg_rating_position == null ? null : Number(row.gg_rating_position),
    bga_peak_elo_2026: row?.bga_peak_elo_2026 == null ? null : Number(row.bga_peak_elo_2026),
    bga_peak_elo_2026_updated_at: row?.bga_peak_elo_2026_updated_at || null,
  })).filter((row) => row.id);

  if (options.selection_mode !== "player_ids") return { candidates, missing_ids: [] };

  const byId = new Map(candidates.map((row) => [row.id, row]));
  return {
    candidates: options.player_ids.map((id) => byId.get(id)).filter(Boolean),
    missing_ids: options.player_ids.filter((id) => !byId.has(id)),
  };
}

export function buildProfileBgaPeakEloScriptArgs(dbPath, options, playerIds) {
  return [
    "--db-path",
    String(dbPath),
    "--player-ids",
    playerIds.map((id) => String(id)).join(","),
    "--batch-size",
    String(options.batch_size),
    "--stop-after-consecutive-failures",
    String(options.stop_after_consecutive_failures),
  ];
}

export function parseProfileBgaPeakEloProgressLine(line) {
  const text = String(line || "").trim();
  if (!text.startsWith(PROFILE_BGA_PEAK_ELO_PROGRESS_PREFIX)) return null;
  try {
    const event = JSON.parse(text.slice(PROFILE_BGA_PEAK_ELO_PROGRESS_PREFIX.length));
    if (!event || typeof event !== "object" || event.type !== "batch") return null;
    return event;
  } catch (_error) {
    return null;
  }
}

const counter = (value) => Math.max(0, Number(value) || 0);
const integerOrNull = (value) => (
  value === null || value === undefined || value === "" || !Number.isFinite(Number(value))
    ? null
    : Math.round(Number(value))
);
const textOrNull = (value) => String(value ?? "").trim() || null;

export function sanitizeProfileBgaPeakEloBatchEvent(event) {
  const results = (Array.isArray(event?.results) ? event.results : []).map((item) => ({
    index: Number(item?.index) || null,
    player_id: String(item?.player_id || "").trim(),
    nickname: textOrNull(item?.nickname),
    ok: item?.ok === true,
    status: textOrNull(item?.status),
    previous: integerOrNull(item?.previous),
    value: integerOrNull(item?.value),
    periods: (Array.isArray(item?.periods) ? item.periods : []).map((period) => ({
      label: textOrNull(period?.label),
      value: integerOrNull(period?.value),
      error: textOrNull(period?.error),
    })),
    message: textOrNull(item?.message),
  }));
  return {
    type: "batch",
    batch: Math.max(1, Number(event?.batch) || 1),
    requested: counter(event?.requested),
    processed: counter(event?.processed),
    updated: counter(event?.updated),
    removed: 0,
    unchanged: counter(event?.unchanged),
    no_games: counter(event?.no_games),
    failed: counter(event?.failed),
    results,
  };
}

export function sanitizeProfileBgaPeakEloSummary(summary) {
  if (!summary || typeof summary !== "object") return null;
  return {
    ok: summary.ok === true,
    mode: "peak_elo_2026",
    batch_limit: Math.max(1, Number(summary.batch_limit) || 1),
    batches: counter(summary.batches),
    requested: counter(summary.requested),
    processed: counter(summary.processed),
    updated: counter(summary.updated),
    unchanged: counter(summary.unchanged),
    no_games: counter(summary.no_games),
    removed: 0,
    failed: counter(summary.failed),
    stopped_early: summary.stopped_early === true,
    stop_reason: String(summary.stop_reason || ""),
  };
}

/**
 * Runs the peak Elo Python script as one background job at a time and
 * persists its progress in admin_script_runs.
 */
export function createProfileBgaPeakEloJobRunner({
  store,
  spawnProcess,
  runnerScriptPath,
  cwd,
  env = {},
  dbPath,
  createId,
  log = () => {},
  logError = console.error,
  now = () => new Date(),
}) {
  let job = null;
  let child = null;
  let starting = false;
  let readyPromise = null;
  let persistenceQueue = Promise.resolve();

  const ensureReady = () => {
    if (readyPromise) return readyPromise;
    readyPromise = store.ensureSchema()
      .then(() => store.interruptRunningRuns(
        PROFILE_BGA_PEAK_ELO_SCRIPT_ID,
        "The auth server restarted before the peak BGA Elo update finished."
      ))
      .catch((error) => {
        readyPromise = null;
        throw error;
      });
    return readyPromise;
  };

  const persist = (operation) => {
    const execute = () => Promise.resolve().then(operation);
    const task = persistenceQueue.then(execute, execute);
    persistenceQueue = task.catch((error) => {
      logError("Failed to persist peak BGA Elo job progress", error);
    });
    return task;
  };

  const getSnapshot = () => (job ? {
    id: job.id,
    script_id: PROFILE_BGA_PEAK_ELO_SCRIPT_ID,
    status: job.status,
    started_at: job.started_at,
    finished_at: job.finished_at,
    options: job.options,
    candidate_count: job.candidate_count,
    batches: job.batches,
    processed: job.processed,
    summary: job.summary,
    error: job.error,
    requested_by_user_id: job.requested_by_user_id,
  } : null);

  const loadLatest = async () => {
    if (job) return getSnapshot();
    await ensureReady();
    return store.loadLatestRun(PROFILE_BGA_PEAK_ELO_SCRIPT_ID);
  };

  const applyBatch = (currentJob, batch) => {
    const index = currentJob.batches.findIndex((item) => Number(item?.batch) === batch.batch);
    if (index >= 0) currentJob.batches.splice(index, 1, batch);
    else currentJob.batches.push(batch);
    currentJob.batches.sort((left, right) => Number(left.batch) - Number(right.batch));
    currentJob.processed = currentJob.batches.reduce((total, item) => total + counter(item?.processed), 0);
  };

  const handleStderrLine = (currentJob, line) => {
    const text = String(line || "").trim();
    if (!text) return;
    const progress = parseProfileBgaPeakEloProgressLine(text);
    if (!progress) {
      log(text);
      return;
    }
    const batch = sanitizeProfileBgaPeakEloBatchEvent(progress);
    applyBatch(currentJob, batch);
    persist(async () => {
      await store.saveBatch(currentJob.id, batch);
      await store.saveRun(currentJob);
    });
  };

  const parseJsonOutput = (output) => {
    try {
      const payload = JSON.parse(String(output || "").trim());
      return payload && typeof payload === "object" ? payload : null;
    } catch (_error) {
      return null;
    }
  };

  const spawnJob = (currentJob, playerIds) => {
    const proc = spawnProcess(
      "/bin/bash",
      [runnerScriptPath, ...buildProfileBgaPeakEloScriptArgs(dbPath, currentJob.options, playerIds)],
      { cwd, env, stdio: ["ignore", "pipe", "pipe"] }
    );
    child = proc;
    let stdout = "";
    let stderrBuffer = "";
    let finalized = false;

    const finalize = ({ code = null, signal = null, processError = null } = {}) => {
      if (finalized) return;
      finalized = true;
      if (stderrBuffer.trim()) handleStderrLine(currentJob, stderrBuffer);
      stderrBuffer = "";

      const rawSummary = parseJsonOutput(stdout);
      const summary = sanitizeProfileBgaPeakEloSummary(rawSummary);
      (Array.isArray(rawSummary?.results) ? rawSummary.results : []).forEach((event) => {
        if (!event || typeof event !== "object" || !event.batch) return;
        const batch = sanitizeProfileBgaPeakEloBatchEvent(event);
        if (!currentJob.batches.some((item) => Number(item?.batch) === batch.batch)) {
          applyBatch(currentJob, batch);
        }
      });
      currentJob.finished_at = now().toISOString();
      currentJob.summary = summary;
      if (summary) {
        currentJob.processed = Math.max(currentJob.processed, summary.processed);
        currentJob.status = summary.failed > 0 || summary.stopped_early ? "completed_with_errors" : "completed";
        currentJob.error = summary.stopped_early
          ? (summary.stop_reason || "The peak BGA Elo job stopped early.")
          : summary.failed > 0
            ? `${summary.failed} player update${summary.failed === 1 ? "" : "s"} failed.`
            : null;
      } else {
        currentJob.status = "failed";
        currentJob.error = processError?.message
          || (code === 0
            ? "Peak BGA Elo script did not start; another run may already hold the lock."
            : `Peak BGA Elo script exited without a valid summary${code === null ? "" : ` (code ${code})`}${signal ? `, signal ${signal}` : ""}.`);
      }
      if (child === proc) child = null;
      persist(async () => {
        for (const batch of currentJob.batches) {
          await store.saveBatch(currentJob.id, batch);
        }
        await store.saveRun(currentJob);
      });
    };

    proc.stdout.setEncoding("utf8");
    proc.stdout.on("data", (chunk) => {
      stdout += String(chunk || "");
    });
    proc.stderr.setEncoding("utf8");
    proc.stderr.on("data", (chunk) => {
      stderrBuffer += String(chunk || "");
      const lines = stderrBuffer.split(/\r?\n/);
      stderrBuffer = lines.pop() || "";
      lines.forEach((line) => handleStderrLine(currentJob, line));
    });
    proc.on("error", (error) => {
      logError("Failed to start peak BGA Elo admin script", error);
      finalize({ processError: error });
    });
    proc.on("close", (code, signal) => finalize({ code, signal }));
  };

  /**
   * Returns { conflict: true, job } when a run is already active,
   * otherwise { conflict: false, job, candidates, missing_ids }.
   */
  const start = async ({ options, resolveCandidates, requestedByUserId = null }) => {
    if (starting) return { conflict: true, job: getSnapshot() };
    starting = true;
    try {
      const latest = await loadLatest();
      if (latest?.status === "running") return { conflict: true, job: latest };

      const { candidates, missing_ids: missingIds } = await resolveCandidates();
      const playerIds = candidates.map((candidate) => candidate.id);
      const startedAt = now().toISOString();
      const userId = Number(requestedByUserId);
      const nextJob = {
        id: createId(),
        script_id: PROFILE_BGA_PEAK_ELO_SCRIPT_ID,
        status: playerIds.length ? "running" : "completed",
        started_at: startedAt,
        finished_at: playerIds.length ? null : startedAt,
        options,
        candidate_count: playerIds.length,
        batches: [],
        processed: 0,
        summary: playerIds.length ? null : sanitizeProfileBgaPeakEloSummary({ ok: true }),
        error: null,
        requested_by_user_id: Number.isInteger(userId) && userId > 0 ? userId : null,
      };
      job = nextJob;
      try {
        await ensureReady();
        await store.createRun(nextJob);
      } catch (error) {
        if (job === nextJob) job = null;
        throw error;
      }
      if (playerIds.length) spawnJob(nextJob, playerIds);
      return { conflict: false, job: getSnapshot(), candidates, missing_ids: missingIds };
    } finally {
      starting = false;
    }
  };

  return { ensureReady, getSnapshot, loadLatest, start };
}
