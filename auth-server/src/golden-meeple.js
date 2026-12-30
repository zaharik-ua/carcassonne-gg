// Golden Meeple: expert voting for the Carcassonne Player of the Year.
// A ballot is one row of golden_meeple_votes: five players, 5-4-3-2-1 points.
// Voters are the Team Captains (profiles.team_captain = 1; all captains of an association share one ballot)
// and the people a global admin adds for the year: streamers, tournament organizers, developers.
// One person, one ballot: an added person who is also a captain votes personally, and another captain
// votes for the association.

// Per award year. Add a year here to reuse the same tables and routes.
// opensAt: null means voting is open from the release of the page.
export const GOLDEN_MEEPLE_SEASONS = {
  2026: {
    opensAt: null,
    // The last second of 23:59, so the page shows "January 2 at 23:59 UTC".
    closesAt: "2027-01-02T23:59:59Z",
  },
};

export const VOTER_ROLES = ["streamer", "organizer", "developer"];
const DETAILS_MAX = 300;
const PLACES = [1, 2, 3, 4, 5];
const PLACE_COLUMNS = PLACES.map((place) => `place_${place}_player_id`);

const GOLDEN_MEEPLE_SQL = `
  -- Voters other than captains.
  CREATE TABLE IF NOT EXISTS golden_meeple_voters (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    award_year INTEGER NOT NULL,
    player_id TEXT NOT NULL CHECK (trim(player_id) <> ''),
    role TEXT NOT NULL CHECK (role IN ('streamer', 'organizer', 'developer')),
    details TEXT,
    icon TEXT,
    created_by_user_id INTEGER,
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (award_year, player_id)
  );
  -- One row per ballot: association_id for the captains of an association, voter_id for the other voters.
  CREATE TABLE IF NOT EXISTS golden_meeple_votes (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    award_year INTEGER NOT NULL,
    association_id TEXT COLLATE NOCASE,
    voter_id INTEGER,
    place_1_player_id TEXT NOT NULL,
    place_2_player_id TEXT NOT NULL,
    place_3_player_id TEXT NOT NULL,
    place_4_player_id TEXT NOT NULL,
    place_5_player_id TEXT NOT NULL,
    created_by_player_id TEXT,
    updated_by_player_id TEXT,
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (award_year, association_id),
    UNIQUE (award_year, voter_id),
    CHECK ((association_id IS NULL) <> (voter_id IS NULL)),
    CHECK (
      place_1_player_id NOT IN (place_2_player_id, place_3_player_id, place_4_player_id, place_5_player_id)
      AND place_2_player_id NOT IN (place_3_player_id, place_4_player_id, place_5_player_id)
      AND place_3_player_id NOT IN (place_4_player_id, place_5_player_id)
      AND place_4_player_id <> place_5_player_id
    ),
    FOREIGN KEY (voter_id) REFERENCES golden_meeple_voters(id) ON DELETE CASCADE
  );
`;

// Same canonical association id as resolveAssociationId in server.js.
const ASSOCIATION_ID_SQL = "COALESCE(NULLIF(trim(a.code), ''), printf('ASSOCIATION_%s', a.rowid))";

const text = (value) => String(value ?? "").trim().replace(/\s+/g, " ");
const idKey = (value) => text(value).toUpperCase();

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

function requestError(status, message) {
  return Object.assign(new Error(message), { status });
}

const isUniqueViolation = (error) => String(error?.code) === "SQLITE_CONSTRAINT" && /UNIQUE/i.test(String(error?.message));

export async function ensureGoldenMeepleSchema(db) {
  await new Promise((resolve, reject) => {
    db.exec(GOLDEN_MEEPLE_SQL, (error) => (error ? reject(error) : resolve()));
  });
  // Tables created before voters had icons.
  const columns = await dbAll(db, "PRAGMA table_info(golden_meeple_voters)");
  if (!columns.some((column) => column.name === "icon")) {
    await dbRun(db, "ALTER TABLE golden_meeple_voters ADD COLUMN icon TEXT");
  }
}

export function getGoldenMeepleVotingStatus(season, now) {
  const time = now.getTime();
  if (season.opensAt && time < Date.parse(season.opensAt)) return "upcoming";
  if (time > Date.parse(season.closesAt)) return "closed";
  return "open";
}

// profiles.association holds an association code, canonical id or name.
async function loadAssociations(db) {
  const rows = (await dbAll(db, `SELECT ${ASSOCIATION_ID_SQL} AS id, a.name, a.flag FROM associations a`))
    .map((row) => ({ id: text(row.id), name: row.name, flag: row.flag || null }));
  const byKey = new Map(rows.map((row) => [idKey(row.name), row]));
  for (const row of rows) byKey.set(idKey(row.id), row);
  return { list: rows, find: (value) => (text(value) ? byKey.get(idKey(value)) || null : null) };
}

function loadProfile(db, playerId) {
  return dbGet(
    db,
    `
      SELECT trim(id) AS id, bga_nickname, name, association, COALESCE(team_captain, 0) AS team_captain
      FROM profiles
      WHERE trim(id) = ? AND deleted_at IS NULL
      LIMIT 1
    `,
    [text(playerId)]
  );
}

const displayName = (row) => text(row?.bga_nickname) || text(row?.name) || text(row?.id ?? row?.player_id);

// The ballot the signed-in user fills in, or null when the user does not vote.
// The role given by the admin goes first: such a captain leaves the association's ballot to the other captains.
async function resolveBallot(db, year, user, associations) {
  const playerId = text(user?.player_id);
  if (!playerId) return null;
  const association = associations.find(user.association);
  const isCaptain = Number(user.team_captain) === 1 && Boolean(association);
  const voter = await dbGet(
    db,
    "SELECT id, role FROM golden_meeple_voters WHERE award_year = ? AND player_id = ?",
    [year, playerId]
  );
  if (voter) {
    return { type: "personal", role: voter.role, playerId, association, isCaptain, column: "voter_id", key: voter.id };
  }
  return isCaptain
    ? { type: "association", role: "captain", playerId, association, isCaptain, column: "association_id", key: association.id }
    : null;
}

function loadVote(db, year, ballot) {
  return dbGet(
    db,
    `
      SELECT v.*, p.bga_nickname AS updated_by_nickname
      FROM golden_meeple_votes v
      LEFT JOIN profiles p ON p.id = v.updated_by_player_id
      WHERE v.award_year = ? AND v.${ballot.column} = ?
    `,
    [year, ballot.key]
  );
}

const votePlayerIds = (vote) => PLACE_COLUMNS.map((column) => vote[column]);

function publicVote(vote) {
  return vote && {
    player_ids: votePlayerIds(vote),
    updated_at: vote.updated_at,
    updated_by: text(vote.updated_by_nickname) || text(vote.updated_by_player_id) || null,
  };
}

// Five different player ids, 1st place first.
export function normalizeBallotPlayers(value) {
  const ids = Array.isArray(value) ? value.map(text) : [];
  if (ids.length !== PLACES.length || ids.some((id) => !id)) return { error: "Choose a player for each of the 5 places" };
  if (new Set(ids).size !== ids.length) return { error: "Choose 5 different players" };
  return { value: ids };
}

export function normalizeVoterInput(body) {
  const role = text(body?.role).toLowerCase();
  const details = text(body?.details);
  if (!VOTER_ROLES.includes(role)) return { error: `role must be one of ${VOTER_ROLES.join(", ")}` };
  if (details.length > DETAILS_MAX) return { error: `Details must be at most ${DETAILS_MAX} characters` };
  return { value: { role, details: details || null } };
}

// A link from the icon catalog, as in news and events. The saved icon stays valid after it leaves the catalog.
async function resolveIcon(db, body, before = null) {
  const saved = text(before?.icon) || null;
  if (body?.icon === undefined) return saved;
  const icon = text(body.icon) || null;
  if (icon && icon !== saved && !(await dbGet(db, "SELECT id FROM icons WHERE trim(icon_link) = ? LIMIT 1", [icon]))) {
    throw requestError(400, "Choose an icon from the catalog");
  }
  return icon;
}

export function registerGoldenMeepleRoutes(app, {
  db,
  requireAuthenticated,
  requireAdmin,
  requireTrustedJsonRequest,
  getAuditActor = () => ({}),
  logAuditEvent = null,
  logger = console,
  now = () => new Date(),
}) {
  if (!app || !db || !requireAuthenticated || !requireAdmin || !requireTrustedJsonRequest) {
    throw new Error("app, db and the access middleware are required");
  }

  const handle = (failureMessage, handler) => async (req, res) => {
    try {
      return await handler(req, res);
    } catch (error) {
      const status = Number(error?.status) || 500;
      if (status >= 500) logger.error?.(failureMessage, error);
      return res.status(status).json({ ok: false, message: status >= 500 ? failureMessage : error.message });
    }
  };

  const audit = (req, entry) => {
    if (typeof logAuditEvent === "function") logAuditEvent({ ...getAuditActor(req.user), ...entry }, () => {});
  };

  const loadSeason = (req) => {
    const year = text(req.params.year);
    if (!Object.hasOwn(GOLDEN_MEEPLE_SEASONS, year)) throw requestError(404, "There is no Golden Meeple vote for this year");
    return { year: Number(year), season: GOLDEN_MEEPLE_SEASONS[year] };
  };

  // Team Captains who cast their association's vote: those without a role of their own this year.
  const loadVotingCaptains = (year) => dbAll(
    db,
    `
      SELECT p.id, p.bga_nickname, p.name, p.association, p.email
      FROM profiles p
      WHERE COALESCE(p.team_captain, 0) = 1 AND p.deleted_at IS NULL
        AND NOT EXISTS (SELECT 1 FROM golden_meeple_voters v WHERE v.award_year = ? AND v.player_id = trim(p.id))
      ORDER BY p.bga_nickname COLLATE NOCASE
    `,
    [year]
  );

  // Who has voted, the earliest first vote on top: a changed vote keeps its place. Never the choice.
  const loadVoted = async (year, associations) => {
    const rows = await dbAll(
      db,
      `
        SELECT b.association_id, b.created_at, v.player_id, v.role, v.details, v.icon, p.bga_nickname, p.name, p.association
        FROM golden_meeple_votes b
        LEFT JOIN golden_meeple_voters v ON v.id = b.voter_id
        LEFT JOIN profiles p ON p.id = v.player_id AND p.deleted_at IS NULL
        WHERE b.award_year = ?
        ORDER BY b.created_at, b.id
      `,
      [year]
    );
    const captains = await loadVotingCaptains(year);
    return rows.map((row) => {
      if (!row.association_id) {
        return {
          type: "personal",
          role: row.role,
          details: row.details,
          icon: row.icon,
          association: associations.find(row.association),
          players: [displayName(row)],
          voted_at: row.created_at,
        };
      }
      const association = associations.find(row.association_id) || { id: row.association_id, name: row.association_id, flag: null };
      return {
        type: "association",
        role: "captain",
        details: null,
        icon: null,
        association,
        players: captains.filter((captain) => associations.find(captain.association)?.id === association.id).map(displayName),
        voted_at: row.created_at,
      };
    });
  };

  // Public: the voting window, who has voted and what the viewer may do. Only the viewer's own ballot is ever returned.
  app.get("/public/golden-meeple/:year", handle("Failed to load Golden Meeple", async (req, res) => {
    const { year, season } = loadSeason(req);
    const associations = await loadAssociations(db);
    const ballot = req.user ? await resolveBallot(db, year, req.user, associations) : null;
    return res.json({
      ok: true,
      year,
      voting: {
        opens_at: season.opensAt,
        closes_at: season.closesAt,
        status: getGoldenMeepleVotingStatus(season, now()),
      },
      voted: await loadVoted(year, associations),
      viewer: {
        authenticated: Boolean(req.user),
        admin: Number(req.user?.admin) === 1,
        ballot: ballot && {
          type: ballot.type,
          role: ballot.role,
          player_id: ballot.playerId,
          is_captain: ballot.isCaptain,
          association: ballot.association,
          vote: publicVote(await loadVote(db, year, ballot)),
        },
      },
    });
  }));

  // Public: every player for the pickers; the same data as /profiles/public, but small.
  app.get("/public/golden-meeple/:year/players", handle("Failed to load players", async (req, res) => {
    loadSeason(req);
    const associations = await loadAssociations(db);
    const rows = await dbAll(db, `
      SELECT trim(id) AS id, bga_nickname, name, association
      FROM profiles
      WHERE trim(COALESCE(id, '')) <> '' AND deleted_at IS NULL
    `);
    return res.json({
      ok: true,
      associations: associations.list,
      players: rows
        .map((row) => ({
          id: row.id,
          name: displayName(row),
          association_id: associations.find(row.association)?.id || null,
        }))
        .sort((left, right) => left.name.localeCompare(right.name)),
    });
  }));

  // Saves the viewer's ballot; a new save replaces the previous one.
  app.put(
    "/golden-meeple/:year/vote",
    requireAuthenticated,
    requireTrustedJsonRequest,
    handle("Failed to save the vote", async (req, res) => {
      const { year, season } = loadSeason(req);
      const associations = await loadAssociations(db);
      const ballot = await resolveBallot(db, year, req.user, associations);
      if (!ballot) throw requestError(403, "Only Golden Meeple voters can vote");
      const status = getGoldenMeepleVotingStatus(season, now());
      if (status === "upcoming") throw requestError(409, "Voting has not started yet");
      if (status === "closed") throw requestError(409, "Voting is closed");

      const input = normalizeBallotPlayers(req.body?.player_ids);
      if (input.error) throw requestError(400, input.error);
      for (const playerId of input.value) {
        const profile = await loadProfile(db, playerId);
        if (!profile) throw requestError(400, `Player not found: ${playerId}`);
        const own = ballot.association && associations.find(profile.association)?.id === ballot.association.id;
        if (own || profile.id === ballot.playerId) {
          throw requestError(400, `${displayName(profile)}: you cannot vote for players from your own association`);
        }
      }

      const before = await loadVote(db, year, ballot);
      await dbRun(
        db,
        `
          INSERT INTO golden_meeple_votes
            (award_year, ${ballot.column}, ${PLACE_COLUMNS.join(", ")}, created_by_player_id, updated_by_player_id)
          VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
          ON CONFLICT (award_year, ${ballot.column}) DO UPDATE SET
            ${PLACE_COLUMNS.map((column) => `${column} = excluded.${column}`).join(", ")},
            updated_by_player_id = excluded.updated_by_player_id,
            updated_at = CURRENT_TIMESTAMP
        `,
        [year, ballot.key, ...input.value, ballot.playerId, ballot.playerId]
      );
      const vote = await loadVote(db, year, ballot);
      audit(req, {
        event_type: "golden_meeple.vote_saved",
        entity_type: "golden_meeple_vote",
        action: before ? "update" : "create",
        record_id: String(vote.id),
        changes: { player_ids: { old: before ? votePlayerIds(before) : null, new: votePlayerIds(vote) } },
        metadata: { award_year: year, [ballot.column]: ballot.key },
      });
      return res.json({ ok: true, vote: publicVote(vote) });
    })
  );

  const loadVoters = async (year) => {
    const associations = await loadAssociations(db);
    const rows = await dbAll(
      db,
      `
        SELECT v.id, v.player_id, v.role, v.details, v.icon, p.bga_nickname, p.name, p.association,
               COALESCE(p.team_captain, 0) AS team_captain,
               EXISTS (SELECT 1 FROM golden_meeple_votes b WHERE b.voter_id = v.id) AS has_voted
        FROM golden_meeple_voters v
        LEFT JOIN profiles p ON p.id = v.player_id AND p.deleted_at IS NULL
        WHERE v.award_year = ?
        ORDER BY v.role, p.bga_nickname COLLATE NOCASE
      `,
      [year]
    );
    // Associations with a captain who is not in this list and so can cast the association's vote.
    const captains = await loadVotingCaptains(year);
    const withCaptain = new Set(captains.map((row) => associations.find(row.association)?.id));
    return rows.map((row) => {
      const association = associations.find(row.association);
      const isCaptain = Number(row.team_captain) === 1 && Boolean(association);
      return {
        id: row.id,
        player_id: row.player_id,
        name: displayName(row),
        association,
        role: row.role,
        details: row.details,
        icon: row.icon,
        has_voted: Number(row.has_voted) === 1,
        is_captain: isCaptain,
        // Nobody can vote for the association until the admin marks another Team Captain.
        association_needs_captain: isCaptain && !withCaptain.has(association.id),
      };
    });
  };

  // Everyone who can still cast a missing vote: all captains of an association without a vote and the added voters.
  // Login Email (profiles.email) is the one a voter signs in with.
  const loadNotVoted = async (year) => {
    const associations = await loadAssociations(db);
    const votes = await dbAll(
      db,
      "SELECT association_id FROM golden_meeple_votes WHERE award_year = ? AND association_id IS NOT NULL",
      [year]
    );
    const votedAssociations = new Set(votes.map((row) => idKey(row.association_id)));
    const captains = (await loadVotingCaptains(year))
      .map((row) => ({ ...row, role: "captain", association: associations.find(row.association) }))
      .filter((row) => row.association && !votedAssociations.has(idKey(row.association.id)));
    const voters = await dbAll(
      db,
      `
        SELECT v.player_id, v.role, p.bga_nickname, p.name, p.association, p.email
        FROM golden_meeple_voters v
        LEFT JOIN profiles p ON p.id = v.player_id AND p.deleted_at IS NULL
        WHERE v.award_year = ? AND NOT EXISTS (SELECT 1 FROM golden_meeple_votes b WHERE b.voter_id = v.id)
        ORDER BY v.role, p.bga_nickname COLLATE NOCASE
      `,
      [year]
    );
    return [...captains, ...voters.map((row) => ({ ...row, association: associations.find(row.association) }))]
      .map((row) => ({
        name: displayName(row),
        role: row.role,
        association: row.association,
        login_email: text(row.email) || null,
      }));
  };

  const votersResponse = async (year) => ({ ok: true, voters: await loadVoters(year), not_voted: await loadNotVoted(year) });

  const loadVoter = async (req, year) => {
    const voter = await dbGet(
      db,
      "SELECT * FROM golden_meeple_voters WHERE id = ? AND award_year = ?",
      [text(req.params.id), year]
    );
    if (!voter) throw requestError(404, "Voter not found");
    return voter;
  };

  // Global admins: the voters other than captains and the Login Emails of everyone who has not voted.
  // Shows who has voted, never the choice.
  app.get("/golden-meeple/:year/voters", requireAdmin, handle("Failed to load voters", async (req, res) => {
    const { year } = loadSeason(req);
    return res.json(await votersResponse(year));
  }));

  app.post(
    "/golden-meeple/:year/voters",
    requireAdmin,
    requireTrustedJsonRequest,
    handle("Failed to add the voter", async (req, res) => {
      const { year } = loadSeason(req);
      const input = normalizeVoterInput(req.body);
      if (input.error) throw requestError(400, input.error);
      const profile = await loadProfile(db, req.body?.player_id);
      if (!profile) throw requestError(400, "Choose a player");
      const icon = await resolveIcon(db, req.body);
      let result;
      try {
        result = await dbRun(
          db,
          "INSERT INTO golden_meeple_voters (award_year, player_id, role, details, icon, created_by_user_id) VALUES (?, ?, ?, ?, ?, ?)",
          [year, profile.id, input.value.role, input.value.details, icon, req.user.id]
        );
      } catch (error) {
        if (isUniqueViolation(error)) throw requestError(409, `${displayName(profile)} is already in the list`);
        throw error;
      }
      audit(req, {
        event_type: "golden_meeple.voter_added",
        entity_type: "golden_meeple_voter",
        action: "create",
        record_id: String(result.lastID),
        metadata: { award_year: year, player_id: profile.id, ...input.value, icon },
      });
      return res.status(201).json(await votersResponse(year));
    })
  );

  app.patch(
    "/golden-meeple/:year/voters/:id",
    requireAdmin,
    requireTrustedJsonRequest,
    handle("Failed to update the voter", async (req, res) => {
      const { year } = loadSeason(req);
      const voter = await loadVoter(req, year);
      const input = normalizeVoterInput(req.body);
      if (input.error) throw requestError(400, input.error);
      const icon = await resolveIcon(db, req.body, voter);
      await dbRun(
        db,
        "UPDATE golden_meeple_voters SET role = ?, details = ?, icon = ?, updated_at = CURRENT_TIMESTAMP WHERE id = ?",
        [input.value.role, input.value.details, icon, voter.id]
      );
      audit(req, {
        event_type: "golden_meeple.voter_updated",
        entity_type: "golden_meeple_voter",
        action: "update",
        record_id: String(voter.id),
        changes: {
          role: { old: voter.role, new: input.value.role },
          details: { old: voter.details, new: input.value.details },
          icon: { old: voter.icon, new: icon },
        },
        metadata: { award_year: year, player_id: voter.player_id },
      });
      return res.json(await votersResponse(year));
    })
  );

  // Also deletes the voter's ballot; the audit trail keeps it.
  app.delete(
    "/golden-meeple/:year/voters/:id",
    requireAdmin,
    requireTrustedJsonRequest,
    handle("Failed to remove the voter", async (req, res) => {
      const { year } = loadSeason(req);
      const voter = await loadVoter(req, year);
      const vote = await dbGet(db, "SELECT * FROM golden_meeple_votes WHERE voter_id = ?", [voter.id]);
      await dbRun(db, "DELETE FROM golden_meeple_votes WHERE voter_id = ?", [voter.id]);
      await dbRun(db, "DELETE FROM golden_meeple_voters WHERE id = ?", [voter.id]);
      audit(req, {
        event_type: "golden_meeple.voter_removed",
        entity_type: "golden_meeple_voter",
        action: "delete",
        record_id: String(voter.id),
        metadata: {
          award_year: year,
          player_id: voter.player_id,
          role: voter.role,
          details: voter.details,
          deleted_vote: vote ? votePlayerIds(vote) : null,
        },
      });
      return res.json(await votersResponse(year));
    })
  );
}
