# carcassonne.gg public data API (v1)

Read-only access to the players and their ratings, tournaments, matches, duels and games stored on carcassonne.gg, including BGA replay data where it has been fetched.

Base URL: `https://api.carcassonne.gg/public/api/v1`

## Access

Every data request needs an API key. Ask a carcassonne.gg admin for one. Send it in a header:

```
Authorization: Bearer cgg_xxxxxxxxxxxxxxxx
```

or `X-API-Key: cgg_xxxxxxxxxxxxxxxx`.

The API is meant for scripts and servers. Calls from a browser page on another domain are blocked by CORS, and the key should not be put in a web page anyway.

## Limits

- Each key has a per-minute request limit, 60 by default. Every response carries `X-RateLimit-Limit`, `X-RateLimit-Remaining` and `X-RateLimit-Reset` (seconds). Above the limit you get `429` with `Retry-After`.
- Snapshot downloads are limited separately, 30 files per hour per key by default.
- `503` with `Retry-After` means the server is busy: wait and retry.
- Identical list requests may be served from a cache up to 30 seconds old.

If you need all the data, download the snapshots instead of paging through the live endpoints.

## Live endpoints

| Endpoint | Rows |
| --- | --- |
| `GET /players` | Players with their current GG Elo and BGA Elo |
| `GET /tournaments` | Tournaments |
| `GET /matches` | Team matches |
| `GET /duels` | Duels: player vs player, inside a match or standalone, such as challenges |
| `GET /games` | Single games of a duel, with BGA replay stats when available |

Response:

```json
{ "ok": true, "dataset": "duels", "count": 100, "has_more": true, "next_cursor": "ZC0xMjM", "data": [ ... ] }
```

### Paging

`limit` is 1–500, 100 by default. To get the next page, pass `cursor=<next_cursor>` with the same filters. Rows are ordered by `id`. `has_more: false` marks the last page.

### Filters

| Parameter | Applies to | Meaning |
| --- | --- | --- |
| `tournament_id` | tournaments, matches, duels, games | Rows of one tournament |
| `match_id` | matches, duels, games | Rows of one match |
| `duel_id` | duels, games | Rows of one duel |
| `player_id` | players, duels, games | BGA player id. For duels and games, either side is this player. |
| `association` | players | Association code, case-insensitive, e.g. `UKR` |
| `stage` | matches, duels, games | Stage name, case-insensitive, e.g. `Q1` |
| `status` | players, matches, duels, games | Status, case-insensitive, e.g. `Done`, or `Active` for players |
| `source_type` | duels, games | e.g. `challenge` |
| `updated_since` | tournaments, matches, duels, games | ISO date or date-time, UTC. For games, this is the time the replay data last changed. Not available for players: GG Elo is recalculated for everyone at once, so fetch the full list. |
| `include=events` | games | Adds `players` and the raw replay `events`. The page limit drops to at most 50. |

### Fields

Player ids are BGA player ids. Duels and games carry `player_1_id`, `player_1_name` and `player_1_bga_nickname`, and the same fields for player 2.

Players:

- `id` (BGA player id), `bga_nickname`, `name`, `association`.
- `status`: `Active`, `Inactive` or `Removed`. All of them are returned; use `status=Active` to get active players only.
- `gg_elo`: current GG Elo, with up to two decimals. A player with no rated duels normally has the starting value, 1500. `null` means it has not been calculated yet.
- `gg_rating_position`: place in the GG Elo ranking. Only active players have one; for others it is `null`.
- `gg_elo_period_delta`: GG Elo change over the current rating period.
- `bga_elo`: the player's Elo on BGA, `null` if it has not been fetched.
- `gg_elo_updated_at`, `bga_elo_updated_at`: when each rating was last updated, UTC.

Duels:

- `player_1_elo_before`, `player_1_elo_after`, `player_2_elo_before`, `player_2_elo_after`: each player's GG Elo (not BGA Elo) before and after the duel. Filled only for finished duels that count towards the GG rating, otherwise `null`. Use them for rating history. They can change if earlier results are corrected, because the rating is then recalculated.

Games:

- `player_1_score`, `player_2_score`, `player_1_rank`, `player_2_rank`, `player_1_clock`, `player_2_clock`, `bga_table_id`, `game_number`.
- `replay_available`: `true` when the BGA replay has been fetched and parsed. Fetching runs in the background, so recent games may not have it yet.
- `starting_player_id`: the player who placed the first tile. `starting_player_slot` is `1` or `2` (player 1 or player 2 of the duel), and `null` when there is no replay.
- `carcassonne_lab_url`, `board_stats`, `meeple_stats`, `scoring`, `player_time`: replay-derived data.
- With `include=events`: `players` and `events`, the replay move list in order. Each event has `type` (`playTile`, `playPartisan`, `cantPlay`, …) and `player_id`.

### Example: GG Elo of all active players

```python
import requests

BASE = "https://api.carcassonne.gg/public/api/v1"
HEADERS = {"Authorization": "Bearer cgg_..."}

def fetch_all(dataset, **params):
    cursor = None
    while True:
        query = dict(params, limit=500, **({"cursor": cursor} if cursor else {}))
        response = requests.get(f"{BASE}/{dataset}", headers=HEADERS, params=query, timeout=60)
        response.raise_for_status()
        page = response.json()
        yield from page["data"]
        if not page["has_more"]:
            return
        cursor = page["next_cursor"]

gg_elo = {player["id"]: player["gg_elo"] for player in fetch_all("players", status="Active")}
```

For one player: `GET /players?player_id=<BGA player id>`.

### Example: how often each player started in every duel of a tournament

Uses `fetch_all` from the example above.

```python
import collections

starts = collections.defaultdict(collections.Counter)
for game in fetch_all("games", tournament_id="<tournament id>", stage="Q1"):
    if game["starting_player_id"]:
        starts[game["duel_id"]][game["starting_player_slot"]] += 1

for duel_id, counter in starts.items():
    print(duel_id, "P1 started", counter[1], "P2 started", counter[2])
```

## Snapshots (bulk download)

`GET /snapshots` lists the current files:

```json
{ "ok": true, "generated_at": "2026-12-10T12:00:00.000Z", "format": "gzip NDJSON",
  "files": [ { "name": "duels", "file": "duels.ndjson.gz", "rows": 15230, "bytes": 812345,
               "generated_at": "...", "url": "/public/api/v1/snapshots/duels.ndjson.gz" } ] }
```

Download a file with the same key header. Each file is gzip-compressed, one JSON object per line, with the same fields as the live endpoints.

| File | Content | Rebuilt |
| --- | --- | --- |
| `players.ndjson.gz` | All players | Hourly |
| `tournaments.ndjson.gz` | All tournaments | Hourly |
| `matches.ndjson.gz` | All matches | Hourly |
| `duels.ndjson.gz` | All duels | Hourly |
| `games.ndjson.gz` | All games, without raw events | Hourly |
| `games-with-events.ndjson.gz` | Games with a replay, including `players` and `events` | Daily |

```bash
curl -H "Authorization: Bearer cgg_..." -o duels.ndjson.gz \
  https://api.carcassonne.gg/public/api/v1/snapshots/duels.ndjson.gz
```

```python
import pandas as pd
duels = pd.read_json("duels.ndjson.gz", lines=True)
```

## What is not included

Test tournaments, deleted records (including deleted player profiles), duels of blind-lineup matches before the lineups are published, internal admin fields, and player contact details.
