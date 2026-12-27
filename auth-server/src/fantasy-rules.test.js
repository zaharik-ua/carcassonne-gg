import assert from "node:assert/strict";
import test from "node:test";

import {
  currentRound, defaultRounds, fantasyElo, indexMatches, lateStint, liveCards, matchState, nextWindow, openWindow, planTransfer, planWildcard, priceByFantasyElo,
  rankSeasonTeams, roundOfMatch, scoreTeam, seasonPoints, underdogMultiplier, underdogProblem,
} from "./fantasy-rules.js";
import { eloOf2026 } from "./fantasy-prices.js";
import { inventSeason } from "./fantasy-test-league.js";

const ROUNDS = defaultRounds();
const at = (value) => Date.parse(value);
const stint = (id, from = 1, to = null, skip = []) => ({ player_id: id, from_round: from, to_round: to, skip_rounds: skip });
const played = (id, round, p1, p2, dw1 = 2, dw2 = 0) => ({
  id, round, player_1_id: p1, player_2_id: p2, dw1, dw2, status: "Done", time_utc: "2027-01-05T10:00:00Z", duel_format: "Bo3",
});
const planned = (id, round, p1, p2, time = null, extra = {}) => ({
  id, round, player_1_id: p1, player_2_id: p2, dw1: null, dw2: null, status: "Planned", time_utc: time, duel_format: "Bo3", ...extra,
});

test("points by the format of the match", () => {
  const scale = (format, scores) => scores.map(([own, opp]) => seasonPoints(own, opp, format));
  assert.deepEqual(scale("Bo3", [[2, 0], [2, 1], [1, 2], [0, 2]]), [4, 3, 1, 0]);
  assert.deepEqual(scale("Bo5", [[3, 0], [3, 1], [3, 2], [2, 3], [1, 3], [0, 3]]), [7, 6, 5, 2, 1, 0]);
  // Without a format it follows from the score.
  assert.deepEqual(scale(null, [[2, 1], [3, 1]]), [3, 6]);
});

test("starting prices: Fantasy Elo and the price scale, as in the sheet", () => {
  // Someone_you_know, f kenta, trinidadec, Helge_H, Pronom feble, Norberts96 and a player without BGA data.
  const known = [
    [{ average: 1842, now: 1872, bgaPeak: 798, duels: 100, duelsYear: 16, from: "Q3" }, 1937.1, 20],
    [{ average: 1593, now: 1746, bgaPeak: 780, duels: 18, duelsYear: 18, from: "Q3" }, 1752.3, 17.5],
    [{ average: 1543, now: 1591, bgaPeak: 830, duels: 17, duelsYear: 15, from: "Q1" }, 1626.6, 10.5],
    [{ average: 1571, now: 1654, bgaPeak: 806, duels: 18, duelsYear: 15, from: "Q2" }, 1647.7, 11.5],
    [{ average: 1604, now: 1604, bgaPeak: 767, duels: 20, duelsYear: 0, from: "Main" }, 1618.5, 10],
    [{ average: 1477, now: 1476, bgaPeak: 683, duels: 32, duelsYear: 4, from: "Main" }, 1494.3, 6.5],
    [{ average: 1500, now: 1500, bgaPeak: null, duels: 0, duelsYear: 0, from: "Main" }, 1500, 6.5],
  ];
  for (const [input, elo, price] of known) {
    assert.equal(Math.round(fantasyElo(input) * 10) / 10, elo);
    assert.equal(priceByFantasyElo(fantasyElo(input)), price);
  }
  assert.deepEqual([900, 1350, 1500, 1600, 1700, 1780, 1900, 2100, null, undefined].map(priceByFantasyElo), [5, 5, 6.5, 9, 14, 19, 20, 20, null, null]);
});

test("the average GG Elo of 2026 is counted by days", () => {
  const at = (day) => Date.parse(`${day}T18:00:00Z`);
  // 181 days of 1500, then 1600 from 1 October (88 days of the 180 left).
  const old = eloOf2026([1500, 181, 1500, 10, 4], [{ at: at("2026-10-01"), elo: 1600 }]);
  assert.deepEqual([Math.round(old.average * 100) / 100, old.duels, old.duelsYear], [1524.38, 11, 5]);
  // A newcomer: the days start on the first duel.
  assert.equal(eloOf2026([1500, 0, 1500, 0, 0], [{ at: at("2026-12-26"), elo: 1520 }, { at: at("2026-12-27"), elo: 1540 }]).average, 1530);
  assert.deepEqual(eloOf2026([1500, 0, 1500, 0, 0], []), { average: 1500, duels: 0, duelsYear: 0 });
});

test("the Underdog multiplier by the Elo gap", () => {
  assert.deepEqual([-50, 0, 29, 30, 99, 100, 199, 200, 249, 250, 600].map(underdogMultiplier), [1, 1, 1, 1.5, 1.5, 2, 2, 2.5, 2.5, 3, 3]);
  assert.equal(underdogMultiplier(NaN), 1);
});

test("rounds: Mondays from 4 January, windows 01:00 to 01:00 UTC, none in round 1", () => {
  assert.equal(ROUNDS.length, 10);
  assert.equal(ROUNDS[0].starts_at, "2027-01-04T00:00:00.000Z");
  assert.equal(ROUNDS[0].transfer_opens_at, null);
  assert.equal(ROUNDS[1].transfer_opens_at, "2027-01-11T01:00:00.000Z");
  assert.equal(ROUNDS[1].transfer_closes_at, "2027-01-12T01:00:00.000Z");
  assert.equal(ROUNDS[5].name, "Round of 24");
  assert.equal(ROUNDS[5].starts_at, "2027-02-08T00:00:00.000Z");
  assert.equal(openWindow(ROUNDS, at("2027-01-11T00:59:59Z")), null);
  assert.equal(openWindow(ROUNDS, at("2027-01-11T01:00:00Z")).number, 2);
  assert.equal(openWindow(ROUNDS, at("2027-01-12T01:00:00Z")), null);
  assert.equal(nextWindow(ROUNDS, at("2027-01-05T00:00:00Z")).number, 2);
  assert.equal(currentRound(ROUNDS, at("2026-12-28T00:00:00Z")), 1);
  assert.equal(currentRound(ROUNDS, at("2027-01-18T00:00:00Z")), 3);
});

test("the round of a match by its name, order or dates", () => {
  const round = (match) => roundOfMatch(match, ROUNDS);
  assert.equal(round({ stage: "Main", round_name: "Round 3: Jan 18-24" }), 3);
  assert.equal(round({ stage: "Main", round_name: "", round_order: 2 }), 2);
  assert.equal(round({ stage: "Main", time_utc: "2027-01-28T10:00:00Z" }), 4);
  assert.deepEqual(
    ["Round of 24: Feb 8-14", "Round of 16", "Quarter-final", "Semi-final", "Bronze Match", "GRAND FINAL"]
      .map((name) => round({ stage: "Playoffs", round_name: name })),
    [6, 7, 8, 9, 10, 10]
  );
  assert.equal(round({ stage: "Q1", round_name: "Round 1" }), null);
  assert.equal(round({ stage: "Main", round_name: "?" }), null);
});

test("match states", () => {
  const now = at("2027-01-06T12:00:00Z");
  assert.equal(matchState(played("a", 1, "x", "y"), now), "done");
  assert.equal(matchState(planned("a", 1, "x", "y", "2027-01-06T12:00:00Z"), now), "live");
  assert.equal(matchState(planned("a", 1, "x", "y", "2027-01-06T12:00:01Z"), now), "soon");
  assert.equal(matchState(planned("a", 1, "x", "y"), now), "tbd");
});

test("a team scores its stints by round only, so a time entered later still counts", () => {
  const matches = [played("m1", 1, "a", "b"), played("m2", 2, "b", "a", 2, 1), played("m3", 3, "a", "c", 0, 2)];
  const index = indexMatches(matches);
  const score = (stints, cards = []) => scoreTeam({ stints, cards, index, rounds: ROUNDS, now: at("2027-02-01T00:00:00Z") });
  const all = score([stint("a"), stint("b")]);
  assert.equal(all.total, 5 + 3);
  assert.equal(all.by_round[1], 4);
  assert.equal(score([stint("a", 1, 1)]).total, 4);
  assert.equal(score([stint("a", 1, null, [1])]).total, 1);
  assert.equal(score([stint("a")], [{ duel_id: "m2", player_id: "a", multiplier: 2.5 }]).total, 4 + 2.5);
});

test("cards on cancelled or forfeited matches, or on players who left, are free again", () => {
  const card = (duel, player, returned = null) => ({ duel_id: duel, player_id: player, returned_at: returned, multiplier: 2 });
  const matches = [planned("m1", 2, "a", "b"), { ...played("m2", 2, "c", "d"), result_type: "forfeit" }];
  const live = (cards, stints) => liveCards(cards, stints, matches).length;
  assert.equal(live([card("m1", "a")], [stint("a")]), 1);
  assert.equal(live([card("m1", "a", "2027-01-05")], [stint("a")]), 0);
  assert.equal(live([card("m2", "c")], [stint("c")]), 0);
  assert.equal(live([card("gone", "a")], [stint("a")]), 0);
  assert.equal(live([card("m1", "a")], [stint("a", 1, 1)]), 0);
});

test("equal points share a place", () => {
  const rows = rankSeasonTeams([{ team_name: "C", points: 5 }, { team_name: "B", points: 7 }, { team_name: "A", points: 5 }, { team_name: "D", points: 1 }]);
  assert.deepEqual(rows.map((row) => [row.place, row.team_name]), [[1, "B"], [2, "A"], [2, "C"], [4, "D"]]);
});

test("a transfer: one place scores once a round", () => {
  const now = at("2027-01-11T15:00:00Z");
  const plan = (matches, stints = [stint("a")]) => planTransfer({ stints, outId: "a", inId: "n", index: indexMatches(matches), round: 2, now });
  const later = "2027-01-13T10:00:00Z";
  const free = plan([planned("1", 2, "a", "x", later), planned("2", 2, "n", "y", later)]);
  assert.deepEqual([free.needs_ack, free.out.to_round, free.in.from_round, free.in.skip_rounds], [false, 1, 2, []]);
  const used = plan([played("1", 2, "a", "x"), planned("2", 2, "n", "y", later)]);
  assert.deepEqual([used.used, used.needs_ack, used.out.to_round, used.in.from_round], [true, true, 2, 3]);
  const started = plan([planned("1", 2, "a", "x", later), played("2", 2, "n", "y")]);
  assert.deepEqual([started.started, started.out.to_round, started.in.from_round, started.in.skip_rounds], [true, 1, 2, [2]]);
  const maybe = plan([planned("2", 2, "n", "y", null, { proposed_time_utc: "2027-01-11T10:00:00Z" })]);
  assert.deepEqual([maybe.maybe, maybe.needs_ack, maybe.in.from_round, maybe.in.skip_rounds], [true, true, 2, []]);
  // The one who leaves did not count in this round, so the place is still free.
  assert.equal(plan([played("1", 2, "a", "x")], [stint("a", 1, null, [2])]).used, false);
});

test("the Wildcard: as many new team members miss the round as leavers have played it", () => {
  const now = at("2027-01-11T15:00:00Z");
  const later = "2027-01-13T10:00:00Z";
  const stints = ["a", "b", "c", "d", "e"].map((id) => stint(id));
  const matches = [
    played("1", 2, "a", "z1"), played("2", 2, "b", "z2"), planned("3", 2, "c", "z3", later), planned("4", 2, "d", "z4", later),
    planned("5", 2, "e", "z5", later), planned("6", 2, "n", "z6", later), played("7", 2, "s", "z7"), planned("8", 2, "m", "z8", later),
  ];
  const plan = (newIds, hold) => planWildcard({ stints, newIds, hold, index: indexMatches(matches), round: 2, now });

  const open = plan(["n", "m", "c", "d", "e"], []);
  assert.equal(open.need, 2);
  assert.ok(open.error);
  assert.deepEqual(open.choices, ["n", "m", "c", "d", "e"]);
  const chosen = plan(["n", "m", "c", "d", "e"], ["n", "c"]);
  assert.equal(chosen.error, null);
  assert.deepEqual(chosen.leaving.map((row) => row.to_round), [2, 2]);
  assert.deepEqual(chosen.entering.map((row) => [row.player_id, row.from_round]), [["n", 3], ["m", 2]]);
  assert.deepEqual(chosen.keep_skips.map((row) => row.player_id), ["c"]);

  // A new player whose match has started misses the round anyway.
  const started = plan(["s", "m", "c", "d", "e"], ["m"]);
  assert.deepEqual([started.need, started.auto, started.needs_ack, started.error], [1, ["s"], true, null]);
  // Kept players who have played keep their points; nobody has to wait.
  const calm = plan(["a", "b", "n", "m", "c"], []);
  assert.deepEqual([calm.need, calm.error, calm.leaving.map((row) => row.to_round)], [0, null, [1, 1]]);
  assert.ok(plan(["a", "b", "n", "m", "c"], ["n"]).error);
});

test("no round of a place counts twice after a random Wildcard", () => {
  const { matches, pick } = inventSeason(Array.from({ length: 60 }, (_, i) => ({ id: `p${i}`, elo: 1450 + i * 5 })), ROUNDS);
  const now = at("2027-01-18T20:00:00Z");
  const index = indexMatches(matches.map((match, id) => {
    const started = Date.parse(match.time_utc) <= now;
    return { ...match, id: String(id), status: started ? "Done" : "Planned", ...(started ? {} : { dw1: null, dw2: null }), proposed_time_utc: null };
  }));
  const ids = Array.from({ length: 60 }, (_, i) => `p${i}`);
  for (let attempt = 0; attempt < 300; attempt += 1) {
    const draw = () => { const set = new Set(); while (set.size < 5) set.add(pick(ids)); return [...set]; };
    const stints = draw().map((id) => stint(id));
    const newIds = draw();
    const first = planWildcard({ stints, newIds, index, round: 3, now });
    const plan = planWildcard({ stints, newIds, hold: first.choices.slice(0, first.need), index, round: 3, now });
    assert.equal(plan.error, null);
    const after = [
      ...stints.map((row) => {
        const left = plan.leaving.find((item) => item.stint === row);
        return { ...row, to_round: left ? left.to_round : null, skip_rounds: plan.keep_skips.includes(row) ? [3] : [] };
      }),
      ...plan.entering,
    ];
    const scored = after.filter((row) => row.from_round <= 3 && (row.to_round ?? 99) >= 3 && !row.skip_rounds.includes(3)).length;
    assert.ok(scored <= 5, `${scored} places score`);
  }
});

test("a late team starts with matches that are still to play", () => {
  const now = at("2027-01-19T12:00:00Z");
  const later = "2027-01-20T10:00:00Z";
  const matches = [played("1", 1, "a", "x"), planned("2", 2, "a", "y", later), played("3", 3, "a", "z"), played("4", 1, "b", "q"), planned("5", 3, "b", "w", later)];
  const context = { index: indexMatches(matches), rounds: ROUNDS, round: 3, now };
  assert.deepEqual(lateStint("a", context), { from_round: 2, skip_rounds: [3] });
  assert.deepEqual(lateStint("b", context), { from_round: 3, skip_rounds: [] });
});

test("when an Underdog card can be played", () => {
  const now = at("2027-01-05T12:00:00Z");
  const match = planned("1", 1, "a", "x", "2027-01-06T10:00:00Z");
  const problem = (over = {}) => underdogProblem({ match, playerId: "a", stints: [stint("a")], gap: 40, now, ...over });
  assert.equal(problem(), null);
  assert.match(problem({ gap: 29 }), /at least 30/);
  assert.match(problem({ now: at("2027-01-06T10:00:00Z") }), /already started/);
  assert.match(problem({ stints: [stint("a", 2)] }), /does not count/);
});
