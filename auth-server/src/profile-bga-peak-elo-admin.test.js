import test from "node:test";
import assert from "node:assert/strict";
import { EventEmitter } from "node:events";
import { PassThrough } from "node:stream";

import {
  PROFILE_BGA_PEAK_ELO_PROGRESS_PREFIX,
  buildProfileBgaPeakEloCandidatesQuery,
  buildProfileBgaPeakEloScriptArgs,
  createProfileBgaPeakEloJobRunner,
  normalizeProfileBgaPeakEloOptions,
  parsePlayerIdsList,
  parseProfileBgaPeakEloProgressLine,
  resolveProfileBgaPeakEloCandidates,
} from "./profile-bga-peak-elo-admin.js";

test("normalizes GG rank selection with defaults", () => {
  assert.deepEqual(normalizeProfileBgaPeakEloOptions({}), {
    selection_mode: "gg_rank",
    player_ids: [],
    gg_rank_from: 1,
    gg_rank_to: 50,
    batch_size: 10,
    stop_after_consecutive_failures: 5,
  });
  assert.throws(
    () => normalizeProfileBgaPeakEloOptions({ gg_rank_from: 20, gg_rank_to: 10 }),
    /gg_rank_to/
  );
  assert.throws(
    () => normalizeProfileBgaPeakEloOptions({ gg_rank_from: 1, gg_rank_to: 501 }),
    /at most 500/
  );
  assert.throws(() => normalizeProfileBgaPeakEloOptions({ selection_mode: "all" }), /selection_mode/);
});

test("parses comma separated player ids", () => {
  assert.deepEqual(parsePlayerIdsList("85016225, 84375106,85016225\n123;456"), [
    "85016225",
    "84375106",
    "123",
    "456",
  ]);
  assert.deepEqual(
    normalizeProfileBgaPeakEloOptions({ selection_mode: "player_ids", player_ids: ["1", "2"] }).player_ids,
    ["1", "2"]
  );
  assert.throws(() => parsePlayerIdsList("123, abc"), /numeric/);
  assert.throws(() => parsePlayerIdsList(" , "), /at least one/);
});

test("builds candidate queries and keeps the requested id order", () => {
  const byIds = normalizeProfileBgaPeakEloOptions({ selection_mode: "player_ids", player_ids: "3,1,9" });
  const idsQuery = buildProfileBgaPeakEloCandidatesQuery(byIds);
  assert.match(idsQuery.sql, /trim\(id\) IN \(\?, \?, \?\)/);
  assert.deepEqual(idsQuery.params, ["3", "1", "9"]);

  const resolved = resolveProfileBgaPeakEloCandidates(byIds, [
    { id: "1", bga_nickname: "One", gg_rating_position: 4, bga_peak_elo_2026: null },
    { id: "3", bga_nickname: "Three", gg_rating_position: null, bga_peak_elo_2026: 512 },
  ]);
  assert.deepEqual(resolved.candidates.map((row) => row.id), ["3", "1"]);
  assert.deepEqual(resolved.missing_ids, ["9"]);

  const byRank = normalizeProfileBgaPeakEloOptions({ gg_rank_from: "5", gg_rank_to: "8" });
  const rankQuery = buildProfileBgaPeakEloCandidatesQuery(byRank);
  assert.match(rankQuery.sql, /gg_rating_position BETWEEN \? AND \?/);
  assert.deepEqual(rankQuery.params, [5, 8]);
});

test("builds runner args and parses progress lines", () => {
  const options = normalizeProfileBgaPeakEloOptions({ batch_size: 7, stop_after_consecutive_failures: 3 });
  assert.deepEqual(buildProfileBgaPeakEloScriptArgs("/db.sqlite", options, ["1", "2"]), [
    "--db-path",
    "/db.sqlite",
    "--player-ids",
    "1,2",
    "--batch-size",
    "7",
    "--stop-after-consecutive-failures",
    "3",
  ]);
  assert.deepEqual(
    parseProfileBgaPeakEloProgressLine(`${PROFILE_BGA_PEAK_ELO_PROGRESS_PREFIX}{"type":"batch","batch":2}`),
    { type: "batch", batch: 2 }
  );
  assert.equal(parseProfileBgaPeakEloProgressLine("[done] processed"), null);
});

function createMemoryStore() {
  const runs = new Map();
  const batches = [];
  return {
    runs,
    batches,
    ensureSchema: async () => {},
    interruptRunningRuns: async () => {},
    createRun: async (run) => runs.set(run.id, structuredClone(run)),
    saveRun: async (run) => runs.set(run.id, structuredClone(run)),
    saveBatch: async (runId, batch) => batches.push({ runId, batch }),
    loadLatestRun: async () => null,
  };
}

function createFakeProcess() {
  const proc = new EventEmitter();
  proc.stdout = new PassThrough();
  proc.stderr = new PassThrough();
  return proc;
}

test("job runner spawns the script, tracks batches and finalizes the summary", async () => {
  const store = createMemoryStore();
  const proc = createFakeProcess();
  const spawnCalls = [];
  const runner = createProfileBgaPeakEloJobRunner({
    store,
    spawnProcess: (...args) => {
      spawnCalls.push(args);
      return proc;
    },
    runnerScriptPath: "/srv/run.sh",
    cwd: "/srv",
    dbPath: "/srv/db.sqlite",
    createId: () => "run-1",
    log: () => {},
  });
  const options = normalizeProfileBgaPeakEloOptions({ selection_mode: "player_ids", player_ids: "11,12" });

  const started = await runner.start({
    options,
    resolveCandidates: async () => ({
      candidates: [{ id: "11" }, { id: "12" }],
      missing_ids: [],
    }),
    requestedByUserId: 7,
  });
  assert.equal(started.conflict, false);
  assert.equal(started.job.status, "running");
  assert.deepEqual(spawnCalls[0][1].slice(0, 5), ["/srv/run.sh", "--db-path", "/srv/db.sqlite", "--player-ids", "11,12"]);

  const second = await runner.start({ options, resolveCandidates: async () => ({ candidates: [], missing_ids: [] }) });
  assert.equal(second.conflict, true);

  const batch = {
    type: "batch",
    batch: 1,
    requested: 2,
    processed: 2,
    updated: 1,
    unchanged: 0,
    no_games: 0,
    failed: 1,
    results: [
      { index: 1, player_id: "11", ok: true, status: "updated", previous: 400, value: 455, periods: [] },
      { index: 2, player_id: "12", ok: false, status: "error", message: "Jan-Apr: API HTTP 500" },
    ],
  };
  proc.stderr.write(`${PROFILE_BGA_PEAK_ELO_PROGRESS_PREFIX}${JSON.stringify(batch)}\n`);
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(runner.getSnapshot().processed, 2);

  proc.stdout.write(JSON.stringify({
    ok: false,
    batches: 1,
    requested: 2,
    processed: 2,
    updated: 1,
    failed: 1,
    results: [batch],
  }));
  await new Promise((resolve) => setImmediate(resolve));
  proc.emit("close", 1, null);
  await new Promise((resolve) => setImmediate(resolve));

  const snapshot = runner.getSnapshot();
  assert.equal(snapshot.status, "completed_with_errors");
  assert.equal(snapshot.error, "1 player update failed.");
  assert.equal(snapshot.batches[0].results[0].value, 455);
  assert.equal(store.runs.get("run-1").status, "completed_with_errors");
});

test("job runner completes immediately when nobody matches", async () => {
  const store = createMemoryStore();
  let spawned = false;
  const runner = createProfileBgaPeakEloJobRunner({
    store,
    spawnProcess: () => {
      spawned = true;
      return createFakeProcess();
    },
    runnerScriptPath: "/srv/run.sh",
    cwd: "/srv",
    dbPath: "/srv/db.sqlite",
    createId: () => "run-empty",
  });

  const result = await runner.start({
    options: normalizeProfileBgaPeakEloOptions({}),
    resolveCandidates: async () => ({ candidates: [], missing_ids: [] }),
  });
  assert.equal(result.job.status, "completed");
  assert.equal(spawned, false);
});
