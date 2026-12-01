// Time agreement between the two players of a duel (duels.proposed_time_*).
// Not tied to a tournament format: CCL uses it first, other individual events can follow.

export const DUEL_TIME_PROPOSAL_STATUSES = Object.freeze({
  PENDING: "pending",
  ACCEPTED: "accepted",
  CHANGE_PENDING: "change_pending",
});
const ACTIVE_PROPOSAL_STATUSES = [DUEL_TIME_PROPOSAL_STATUSES.PENDING, DUEL_TIME_PROPOSAL_STATUSES.CHANGE_PENDING];

const text = (value) => String(value ?? "").trim();
const has = (object, field) => Object.prototype.hasOwnProperty.call(object || {}, field);

export function normalizeUtc(value) {
  const raw = text(value);
  if (!raw) return null;
  const date = new Date(/^\d{4}-\d{2}-\d{2} \d{2}:\d{2}(:\d{2})?$/.test(raw) ? `${raw.replace(" ", "T")}Z` : raw);
  return Number.isNaN(date.getTime()) ? null : date.toISOString();
}

export function isPlannedDuel(duel) {
  return text(duel?.status || "Planned").toLowerCase() === "planned";
}

export function isActiveDuelTimeProposal(duel) {
  return ACTIVE_PROPOSAL_STATUSES.includes(text(duel?.proposed_time_status).toLowerCase())
    && !!normalizeUtc(duel?.proposed_time_utc)
    && !!text(duel?.proposed_time_by_player_id);
}

// 1 or 2 for a player of the duel, 0 otherwise.
export function getDuelSide(duel, playerId) {
  const id = text(playerId);
  if (!id) return 0;
  if (text(duel?.player_1_id) === id) return 1;
  if (text(duel?.player_2_id) === id) return 2;
  return 0;
}

// The client sends the proposal it saw; a mismatch means the other player acted meanwhile.
export function isDuelProposalSnapshotCurrent(duel, payload) {
  const input = payload && typeof payload === "object" ? payload : {};
  if (!has(input, "expected_proposed_time_utc")) return true;
  return normalizeUtc(input.expected_proposed_time_utc) === normalizeUtc(duel?.proposed_time_utc)
    && text(input.expected_proposed_time_by_player_id) === text(duel?.proposed_time_by_player_id)
    && text(input.expected_proposed_time_status).toLowerCase() === text(duel?.proposed_time_status).toLowerCase();
}

function denied(status, error) {
  return { status, error };
}

// Proposal or counter-proposal by one of the two players. deadline_utc is only shown in the UI:
// players may schedule the match after it. A time in the past is allowed (e.g. recording a match
// already played); the UI asks the player to confirm it.
export function planDuelTimeProposal({ duel, actorPlayerId, proposedTimeUtc }) {
  const side = getDuelSide(duel, actorPlayerId);
  if (!side) return denied(403, "Only the players of this match can propose its time");
  if (!isPlannedDuel(duel)) return denied(409, "The time can be changed only for a planned match");
  const proposed = normalizeUtc(proposedTimeUtc);
  if (!proposed) return denied(400, "A valid proposed_time_utc is required");

  const active = isActiveDuelTimeProposal(duel);
  const ownProposal = active && text(duel.proposed_time_by_player_id) === text(actorPlayerId);
  if (active && normalizeUtc(duel.proposed_time_utc) === proposed) {
    return denied(400, ownProposal ? "Choose a time different from the current proposal" : "Choose a different time for the counter-proposal");
  }
  const currentTime = normalizeUtc(duel?.time_utc);
  if (currentTime === proposed) return denied(400, "Choose a time different from the current match time");

  return {
    value: {
      proposed_time_utc: proposed,
      proposed_time_by_player_id: text(actorPlayerId),
      proposed_time_status: currentTime ? DUEL_TIME_PROPOSAL_STATUSES.CHANGE_PENDING : DUEL_TIME_PROPOSAL_STATUSES.PENDING,
    },
    event: !active
      ? (currentTime ? "duel.time_change_proposed" : "duel.time_proposal.created")
      : (ownProposal ? "duel.time_proposal.updated" : "duel.time_proposal.countered"),
  };
}

// The proposal is cancelled; the match keeps its current time. Who may cancel it:
// - the player who made it;
// - either player once the match is no longer planned (e.g. played before the proposal was answered);
// - a tournament admin (`asAdmin`), at any status.
export function planDuelTimeProposalDeletion({ duel, actorPlayerId, asAdmin = false }) {
  if (!isActiveDuelTimeProposal(duel)) return denied(409, "There is no pending time proposal for this match");
  if (!asAdmin) {
    const side = getDuelSide(duel, actorPlayerId);
    if (!side) return denied(403, "Only the players of this match can delete its time proposal");
    if (isPlannedDuel(duel) && text(duel.proposed_time_by_player_id) !== text(actorPlayerId)) {
      return denied(403, "Only the player who made this proposal can delete it");
    }
  }
  return {
    value: {
      proposed_time_utc: null,
      proposed_time_by_player_id: null,
      proposed_time_status: normalizeUtc(duel?.time_utc) ? DUEL_TIME_PROPOSAL_STATUSES.ACCEPTED : null,
    },
  };
}

// Acceptance by the player who did not make the proposal, or by a global admin on that player's
// behalf (`onBehalfOfOpponent`), e.g. when the opponent has no account on the site.
export function planDuelTimeAcceptance({ duel, actorPlayerId, onBehalfOfOpponent = false }) {
  if (!onBehalfOfOpponent) {
    const side = getDuelSide(duel, actorPlayerId);
    if (!side) return denied(403, "Only the players of this match can accept its time");
  }
  if (!isPlannedDuel(duel)) return denied(409, "The time can be changed only for a planned match");
  if (!isActiveDuelTimeProposal(duel)) return denied(409, "There is no pending time proposal for this match");
  if (!onBehalfOfOpponent && text(duel.proposed_time_by_player_id) === text(actorPlayerId)) {
    return denied(403, "Only the opponent can accept this proposal");
  }
  const proposed = normalizeUtc(duel.proposed_time_utc);
  return { value: { time_utc: proposed, proposed_time_status: DUEL_TIME_PROPOSAL_STATUSES.ACCEPTED } };
}
