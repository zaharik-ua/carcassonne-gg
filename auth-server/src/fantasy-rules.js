// Rules of the main stage Fantasy league (League Stage and Playoffs), without a database.
// Data and routes: fantasy-season.js.
//
// - A stint is a player's time in a team: rounds from_round..to_round (null = still in the team), minus skip_rounds.
//   Whether a match counts depends only on its round and the stints. The start time matters once, when a move is
//   made: a match that has started is then left out. So a match whose time is entered later still counts.
// - One place in the team scores at most once a round: when a player who has played the round leaves, the new one
//   scores from the next round (for a Wildcard the manager chooses who does not score).

export const UNDERDOG_CARDS = 3;
const DAY_MS = 86400000;

const text = (value) => String(value ?? "").trim();

export const timeOf = (value) => {
  const time = Date.parse(text(value));
  return Number.isFinite(time) ? time : null;
};

// ---- Points

// Games needed to win: 2 in a Bo3, 3 in a Bo5. Without a known format it follows from the score.
export function gamesToWin(format, own = 0, opp = 0) {
  const bestOf = Number(/bo\s*(\d+)/i.exec(text(format))?.[1]);
  return bestOf ? Math.ceil(bestOf / 2) : Math.max(2, own, opp);
}

// Bo3: 2:0 → 4, 2:1 → 3, 1:2 → 1, 0:2 → 0. Bo5: 3:0 → 7, 3:1 → 6, 3:2 → 5, 2:3 → 2, 1:3 → 1, 0:3 → 0.
export function seasonPoints(own, opp, format) {
  if (own <= opp) return own;
  return Math.max(0, (gamesToWin(format, own, opp) >= 3 ? 7 : 4) - opp);
}

// The Underdog multiplier for an opponent stronger by `diff` GG Elo; 1 = the card cannot be played.
export function underdogMultiplier(diff) {
  if (!Number.isFinite(diff)) return 1;
  if (diff >= 250) return 3;
  if (diff >= 200) return 2.5;
  if (diff >= 100) return 2;
  return diff >= 30 ? 1.5 : 1;
}

// ---- Prices

export const PRICE_MIN = 5;
export const PRICE_MAX = 20;

// The harder ways into the main stage; Q2 and a direct place give nothing.
const QUALIFIER_BONUS = { Q1: 15, Q3: 60 };

// Fantasy Elo: how strong a player is expected to be in the main stage. The scheme by adrear, agreed on 27 December
// 2026 (sheet "CCL Fantasy. Players price", column "Fantasy Elo (Q3 +60, BGA ±100)", details on the tab "Pricing method").
// average, now: GG Elo, the average of 2026 and today's; duels, duelsYear: Elo duels ever and in 2026;
// from: the stage the player came from; bgaPeak: the best BGA Elo of 2026, or null.
export function fantasyElo({ average, now, duels, duelsYear, from, bgaPeak }) {
  const base = (average + now) / 2;
  const experience = 20 * (1 - Math.exp(-duels / 40)) + 20 * (1 - Math.exp(-duelsYear / 15));
  const qualifier = QUALIFIER_BONUS[from] ?? 0;
  // The BGA Elo against the one usual for this GG Elo. It says more about players with few duels.
  const bga = bgaPeak === null || bgaPeak === undefined ? 0
    : (bgaPeak - (729.1 + 0.523 * (base - 1584))) * (0.3 + 0.5 * Math.exp(-duels / 25));
  return base + experience + qualifier + Math.max(-100, Math.min(100, bga));
}

// Fantasy Elo → credits, straight lines in between; about 10 on average (column "Price: BGA ±100, avg 10" of the sheet).
const PRICE_SCALE = [[1470, 5], [1600, 8.5], [1700, 13.5], [1780, 19], [1900, 20]];

export function priceByFantasyElo(elo) {
  if (elo === null || elo === undefined || !Number.isFinite(Number(elo))) return null;
  const upper = PRICE_SCALE.findIndex(([point]) => elo < point);
  if (upper === 0) return PRICE_MIN;
  if (upper < 0) return PRICE_MAX;
  const [[x1, y1], [x2, y2]] = [PRICE_SCALE[upper - 1], PRICE_SCALE[upper]];
  return Math.round((y1 + ((elo - x1) * (y2 - y1)) / (x2 - x1)) * 2) / 2;
}

// ---- Rounds

// Which round of the season a match belongs to: by its round name, then round order, then its dates.
// rounds: [{ number, stage, stage_round, starts_at, ends_at }]. The Bronze Match and the Final share a round.
export function roundOfMatch(match, rounds) {
  const stage = text(match.stage);
  const own = rounds.filter((round) => round.stage === stage);
  if (!own.length) return null;
  const name = text(match.round_name).toLowerCase();
  let stageRound = null;
  if (stage === "Playoffs") {
    if (/semi/.test(name)) stageRound = 4;
    else if (/quarter/.test(name)) stageRound = 3;
    else if (/round of 16|\br16\b|1\/8/.test(name)) stageRound = 2;
    else if (/round of 24|\br24\b|round 1\b/.test(name)) stageRound = 1;
    else if (/bronze|3rd|third|final/.test(name)) stageRound = 5;
  } else {
    stageRound = Number(/round\s*(\d+)/.exec(name)?.[1]) || null;
  }
  if (!stageRound) stageRound = Number(match.round_order) || null;
  const found = own.find((round) => round.stage_round === stageRound);
  if (found) return found.number;
  for (const value of [match.deadline_utc, match.time_utc]) {
    const at = timeOf(value);
    const dated = at === null ? null : own.find((round) => at >= timeOf(round.starts_at) && at < timeOf(round.ends_at));
    if (dated) return dated.number;
  }
  return null;
}

// The round in play: the last one that has started; round 1 before the season starts.
export function currentRound(rounds, now) {
  const started = rounds.filter((round) => timeOf(round.starts_at) <= now);
  return (started.at(-1) || rounds[0])?.number ?? 1;
}

// The transfer window that is open now, or null.
export const openWindow = (rounds, now) => rounds.find((round) => (
  round.transfer_opens_at && timeOf(round.transfer_opens_at) <= now && now < timeOf(round.transfer_closes_at)
)) || null;

export const nextWindow = (rounds, now) => rounds.find((round) => (
  round.transfer_opens_at && timeOf(round.transfer_opens_at) > now
)) || null;

// The rounds of CCL 2027: a week each, from Monday 00:00 UTC. The transfer window of a round opens on its Monday
// at 01:00 UTC for 24 hours; round 1 has none. Admins can move them.
export function defaultRounds(firstMonday = "2027-01-04T00:00:00.000Z") {
  const names = [
    ...[1, 2, 3, 4, 5].map((n) => ["Main", n, `Round ${n}`, `R${n}`]),
    ["Playoffs", 1, "Round of 24", "R24"], ["Playoffs", 2, "Round of 16", "R16"], ["Playoffs", 3, "Quarter-finals", "QF"],
    ["Playoffs", 4, "Semi-finals", "SF"], ["Playoffs", 5, "Finals", "F"],
  ];
  const start = Date.parse(firstMonday);
  const iso = (time) => new Date(time).toISOString();
  return names.map(([stage, stageRound, name, short], index) => {
    const monday = start + index * 7 * DAY_MS;
    return {
      number: index + 1,
      stage,
      stage_round: stageRound,
      name,
      short,
      starts_at: iso(monday),
      ends_at: iso(monday + 7 * DAY_MS),
      transfer_opens_at: index ? iso(monday + 3600000) : null,
      transfer_closes_at: index ? iso(monday + DAY_MS + 3600000) : null,
    };
  });
}

// ---- Matches

// done: a decided result; live: started, no result yet; soon: has a time ahead; tbd: no time agreed.
export function matchState(match, now) {
  const status = text(match.status).toLowerCase();
  const own = Number(match.dw1);
  const opp = Number(match.dw2);
  if (status === "done" && match.dw1 !== null && match.dw2 !== null && own !== opp) return "done";
  const time = timeOf(match.time_utc);
  if (["done", "in progress", "error"].includes(status) || (time !== null && time <= now)) return "live";
  return time === null ? "tbd" : "soon";
}

export const hasStarted = (match, now) => Boolean(match) && ["done", "live"].includes(matchState(match, now));

// No agreed time, but a proposed one has passed: the match may have been played already.
export const maybeStarted = (match, now) => {
  if (!match || matchState(match, now) !== "tbd") return false;
  const proposed = timeOf(match.proposed_time_utc);
  return proposed !== null && proposed <= now;
};

// The match from the side of one of its players.
export function matchSide(match, playerId) {
  const first = text(match.player_1_id) === text(playerId);
  return {
    opponent_id: text(first ? match.player_2_id : match.player_1_id) || null,
    own: Number(first ? match.dw1 : match.dw2),
    opp: Number(first ? match.dw2 : match.dw1),
  };
}

const matchKey = (playerId, round) => `${text(playerId)}|${round}`;

// "player|round" → match. A player has one match a round; a forfeit never hides a played one.
export function indexMatches(matches) {
  const index = new Map();
  for (const match of matches) {
    if (!match.round || !text(match.player_1_id) || !text(match.player_2_id)) continue;
    for (const playerId of [match.player_1_id, match.player_2_id]) {
      const key = matchKey(playerId, match.round);
      const known = index.get(key);
      if (!known || (known.result_type === "forfeit" && match.result_type !== "forfeit")) index.set(key, match);
    }
  }
  return index;
}

export const matchOf = (index, playerId, round) => index.get(matchKey(playerId, round)) || null;

// ---- Stints

export const isOpen = (stint) => stint.to_round === null || stint.to_round === undefined;
export const inRounds = (stint, round) => round >= stint.from_round && (isOpen(stint) || round <= stint.to_round);
export const covers = (stint, round) => inRounds(stint, round) && !stint.skip_rounds.includes(round);

// Active Underdog cards of a team: not returned, and the match still counts for the team. A card on a match that
// was cancelled, forfeited or drawn again is free, as if it had been returned.
export function liveCards(cards, stints, matches) {
  const byId = new Map(matches.map((match) => [match.id, match]));
  return cards.filter((card) => {
    const match = byId.get(card.duel_id);
    if (card.returned_at || !match || match.result_type === "forfeit" || !match.round) return false;
    if (![match.player_1_id, match.player_2_id].map(text).includes(text(card.player_id))) return false;
    return stints.some((stint) => text(stint.player_id) === text(card.player_id) && covers(stint, match.round));
  });
}

// Points of a team: each stint with its matches by round, and the sums. cards: liveCards(...).
export function scoreTeam({ stints, cards, index, rounds, now }) {
  const multiplier = new Map(cards.map((card) => [`${card.duel_id}|${text(card.player_id)}`, Number(card.multiplier)]));
  const byRound = Object.fromEntries(rounds.map((round) => [round.number, 0]));
  let total = 0;
  const rows = stints.map((stint) => {
    const cells = {};
    let sum = 0;
    for (const { number } of rounds) {
      if (!inRounds(stint, number)) continue;
      const match = matchOf(index, stint.player_id, number);
      if (!match) continue;
      const state = matchState(match, now);
      const cell = { duel_id: match.id, state, points: 0, multiplier: 1 };
      if (stint.skip_rounds.includes(number)) {
        cell.skipped = true;
      } else {
        cell.multiplier = multiplier.get(`${match.id}|${text(stint.player_id)}`) || 1;
        if (state === "done") {
          const side = matchSide(match, stint.player_id);
          cell.raw = seasonPoints(side.own, side.opp, match.duel_format);
          // Multipliers and points are halves at the finest, so the sums stay exact.
          cell.points = cell.raw * cell.multiplier;
          sum += cell.points;
          byRound[number] += cell.points;
        }
      }
      cells[number] = cell;
    }
    total += sum;
    return { stint, cells, total: sum };
  });
  return { rows, by_round: byRound, total };
}

// Most points first; equal points share a place (1, 2, 2, 4) and are listed by name.
export function rankSeasonTeams(rows) {
  const sorted = [...rows].sort((left, right) => (
    right.points - left.points || String(left.team_name).localeCompare(String(right.team_name))
  ));
  let place = 0;
  return sorted.map((row, position) => {
    if (position === 0 || row.points !== sorted[position - 1].points) place = position + 1;
    return { place, ...row };
  });
}

// ---- Moves

// A late team scores the matches that start after Commit: from its earliest match still to play (it may be left
// from an earlier round), without the rounds already started in between.
export function lateStint(playerId, { index, rounds, round, now }) {
  const started = (number) => hasStarted(matchOf(index, playerId, number), now);
  let from = round;
  for (const { number } of rounds) {
    if (number >= round) break;
    if (matchOf(index, playerId, number) && !started(number)) {
      from = number;
      break;
    }
  }
  const skip = rounds.map(({ number }) => number).filter((number) => number >= from && number <= round && started(number));
  return { from_round: from, skip_rounds: skip };
}

// Has this team already got (or is it getting) a match of the player in this round.
const usedRound = (stints, playerId, context) => (
  hasStarted(matchOf(context.index, playerId, context.round), context.now)
  && stints.some((stint) => text(stint.player_id) === text(playerId) && covers(stint, context.round))
);

/**
 * One transfer in the window of `round`. Returns what the page warns about and the stints after it:
 * - used: the player who leaves has played this round for the team, so the new one scores from the next round;
 * - started / maybe: the new player's match of the round has started / may have been played already.
 */
export function planTransfer({ stints, outId, inId, index, round, now }) {
  const context = { index, round, now };
  const used = usedRound(stints, outId, context);
  const match = matchOf(index, inId, round);
  const started = hasStarted(match, now);
  const maybe = maybeStarted(match, now);
  return {
    used,
    started,
    maybe,
    needs_ack: used || started || maybe,
    out: { to_round: used ? round : round - 1 },
    in: { from_round: used ? round + 1 : round, skip_rounds: started && !used ? [round] : [] },
  };
}

/**
 * The Wildcard in the window of `round`. Players who leave after playing the round keep their points, so as many
 * players of the new team must not score in it. Those who cannot score anyway come off that number: new players
 * whose match has started or may have been played, and kept ones who already miss the round. The manager
 * chooses the rest (`hold`).
 * → { need, auto, choices, needs_ack, error, waits, leaving, entering }
 */
export function planWildcard({ stints, newIds, hold = [], index, round, now }) {
  const context = { index, round, now };
  const current = stints.filter(isOpen);
  const currentIds = current.map((stint) => text(stint.player_id));
  const wanted = newIds.map(text);
  const leaving = current.filter((stint) => !wanted.includes(text(stint.player_id)));
  const entering = wanted.filter((id) => !currentIds.includes(id));
  const kept = current.filter((stint) => wanted.includes(text(stint.player_id)));

  const gone = new Set(stints.filter((stint) => !wanted.includes(text(stint.player_id)) || !isOpen(stint))
    .filter((stint) => covers(stint, round) && hasStarted(matchOf(index, stint.player_id, round), now))
    .map((stint) => text(stint.player_id)));
  const started = entering.filter((id) => hasStarted(matchOf(index, id, round), now));
  const maybe = entering.filter((id) => maybeStarted(matchOf(index, id, round), now));
  const missing = kept.filter((stint) => !covers(stint, round)).map((stint) => text(stint.player_id));
  // Kept players who miss the round come first: nothing changes for them.
  const auto = [...missing, ...started, ...maybe].slice(0, gone.size);
  const need = gone.size - auto.length;
  const choices = wanted.filter((id) => (
    !hasStarted(matchOf(index, id, round), now) && !maybe.includes(id) && !missing.includes(id)
  ));
  const chosen = [...new Set(hold.map(text))];
  const error = chosen.some((id) => !choices.includes(id)) || chosen.length !== Math.min(need, choices.length)
    ? `Choose ${need} ${need === 1 ? "player" : "players"} who will not score in this round`
    : null;
  const waits = [...auto, ...chosen];
  return {
    need: Math.min(need, choices.length),
    auto,
    choices,
    started,
    maybe,
    needs_ack: started.length + maybe.length > 0,
    error,
    waits,
    leaving: leaving.map((stint) => ({
      stint,
      to_round: usedRound([stint], stint.player_id, context) ? round : round - 1,
    })),
    entering: entering.map((id) => ({
      player_id: id,
      from_round: waits.includes(id) ? round + 1 : round,
      skip_rounds: started.includes(id) && !waits.includes(id) ? [round] : [],
    })),
    keep_skips: kept.filter((stint) => chosen.includes(text(stint.player_id))),
  };
}

// Why an Underdog card cannot go on this match, or null when it can. gap = opponent's GG Elo minus the player's.
export function underdogProblem({ match, playerId, stints, gap, now }) {
  if (!match) return "Match not found";
  if (hasStarted(match, now)) return "The match has already started";
  if (!stints.some((stint) => text(stint.player_id) === text(playerId) && covers(stint, match.round))) {
    return "This match does not count for your team";
  }
  if (underdogMultiplier(gap) <= 1) return "The opponent must be stronger by at least 30 GG Elo";
  return null;
}
