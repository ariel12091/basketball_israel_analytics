# Writing queries that stay fast

General rules drawn from the slow paths found and fixed in 2026-12 (Win
probability, EuroLeague minutes 070, Team Ratings counts #162, On/Off totals
#163, EuroLeague plays insert 073, stored parent foul). Every one of those was a
query or data-shape problem; none needed a bigger server. Read this before
writing or reviewing a function, view or refresh.

The server: 2 CPUs, 0.9 GB RAM, `work_mem` about 3.5 MB, a 12 GB disk shared by
data, WAL and temp files, and `temp_file_limit` cannot be set. A sort or hash
bigger than 3.5 MB spills to disk, and a bad plan can fill the disk: it did
twice on 2026-12-22, once from a read-only `EXPLAIN ANALYZE`.

## The rules

### 1. Store a number once, at the grain readers need

When a read touches many rows to return few, the number it rebuilds belongs in
a table, written once by the load. Compare every place that computes it first:
storing EuroLeague floor time (070) showed pace was 1-2% too high on two pages.
The same holds for a fact about one row: a free throw's parent foul type is
stored on the row (`parent_foul_type`), so eleven readers no longer search the
season's fouls for it. Name the owner in `docs/shared_definitions.md`.

### 2. One pass per row: never join two per-row steps back together

If two steps each produce one row per play (or per play and team), do not
compute them separately and join them on (game, play). The planner cannot
estimate such a join, guesses one row, and then joins on the game alone. Use a
window function over the plays instead: running scores and the canonical clock
are `sum()` / `max()` `OVER (PARTITION BY game ORDER BY play)`. A membership
test (how many starters are on the floor) is a scalar subquery over a small
per-game array, not a join on lineup arrays.

EuroLeague plays insert (073): three per-play steps joined back on per-play
keys, then 16.4 s for 3 games and about 280 s for 80; in one pass, 0.2 s and
13 s for a 180-game season, output identical.

### 3. Join on the full key

A join on part of a key multiplies rows before a filter removes them.
`refresh_onoff_default_for_games` joins on team and season, not game, so it
compares 22.3 M row pairs and takes 15.5 s per game. Every join names every key
column it can, `game_id` first.

### 4. Never compute a join key inside the join

Sorting an array, hashing or casting inside `ON` (or inside a `LATERAL VALUES`
feeding a join) gives the planner nothing to estimate. Compute the key once,
where the row is produced, or store it.

### 5. Scope first, build second

Filter to the target games or season in the first step, then build. Building
every season and filtering last costs the whole history on every call:
`player_display_names_v` (0.3 s per web read). A refresh for N games must cost in proportion to N games.

A per-game read inside a `LATERAL` is not scoped by itself: the planner may
flatten it into one join on `game_id` and read every game. The EuroLeague rating
credits did (2027-01-02): 17 s for 10 games early in the list, 163 s for the
newest. The answer was not a fence (`OFFSET 0`) but rule 2: the walk already held
the row being searched for, so it now returns its id.

### 6. A wrong estimate is the bug

Read `EXPLAIN (ANALYZE, BUFFERS)` for estimate against actual rows. The signs:
`rows=1` estimated against thousands actual, a large `loops=`,
`Rows Removed by Join Filter` in the millions, `temp written`, a `Materialize`
or `Sort` far bigger than the result, a `Merge Join` or `Hash Join` whose
condition is `game_id` only. The fix is to remove the step the planner cannot
estimate (rules 2-5), not to steer the planner.

### 7. Do not mask a bad plan

`SET enable_nestloop = off`, a larger `work_mem`, a new index or more compute
make the symptom smaller and leave the wrong estimate in place; the next query
built on it inherits it. Use them only as a measured fact that explains a
spill, never as the fix. Masks still in place, to remove once their queries are
fixed: `enable_nestloop = off` on `fetch_lineups_all` (parked, see the open
items) and the whole-table `refresh_sub_lineups_stats`, and the ETL's
`work_mem = '256MB'` (`etl_full.R`). That one still hides spills: measured
2026-12-22 at the server's 3.5 MB on a one-game night, three steps wrote temp
files, `refresh_player_advanced_stats_for_games` (230 MB), the full refresh of
`team_ppp_ratings_mv` (68 MB) and `refresh_onoff_default_for_games` (24 MB);
the other thirteen wrote none. The first now adds each lineup up before its
players join (22 MB; every season 73 s and 3.8 GB -> 4.3 s and 259 MB,
`scripts/apply_player_advanced_refresh.R`). The Player Stats season rows
(`compute_player_traditional_stats`, which the nightly refresh runs for the
whole season) re-read every play of the season, 115 MB of temp on a full
season; they now add up `player_traditional_by_game`, which the same night
fills first (every season 9 s and 450 MB -> 0.06 s and none,
`scripts/apply_player_trad_stats_sum.R`). A twin search for the same
pairings-times-plays shape (2026-12-22) found nothing else that spills on the
web's paths; `get_player_traditional_dynamic` (Shiny only) writes 72 MB. The
Team Ratings season view `team_ppp_ratings_mv` re-read every play of every
season each night (7.8 s, 68 MB); it now adds up `team_rating_counts_by_game`
(0.25 s, 3 MB, `scripts/apply_team_ppp_view_sum.R`), so the load refreshes it
after the per-game tables and before the preset cache, whose top-4/bottom-4
presets rank opponents by it.
`refresh_onoff_default_for_games` is left spilling (recorded 2026-12-22,
user's choice): 24 MB on a 2026-27 night, 73 MB for a full season. Three wrong
estimates, measured on temp copies: its play totals by lineup expect 212,506
groups for 6,389 (it re-reads plays that `mv_lineup_totals_by_day` already
holds), the join of player pairings to lineups expects 3,816 rows for 103,405
(the pairings are a DISTINCT CTE with no statistics), and the player totals
after that join expect 53,813 groups for 1,412 (team and season are taken as
independent of the player). Summing the lineup table plus a stored season
pairings table keyed `season|team|lineup` fixed the first two and halved the
spill (12 MB and 37 MB); the third would need a stored `season|team|player`
key too (not measured), and the lineup table would need the seven layup, dunk
and corner-3 counts and an events marker. Too much table for the gain while
the ETL's `work_mem` covers it. Computing OFF as team total minus ON would
drop the last aggregate but changes the number (D44). Found on the way: the
refresh summed points with a bare `sum(team_score)`, so a side with
possessions but no points got NULL PPP instead of 0.0 and dropped out of the
rank population (player 1184, team 12, Def ON, 2026-27); fixed at the source
on 2026-12-23, see rule 12.
`fetch_lineups_four_factors` lost its mask on 2026-12-22, once two estimates
were fixed: its schedule step ranked the season's games and joined the ranks
back to the schedule on (game, team) (rule 2), so the planner expected one
game and, on a short season, rescanned the lineup groups for every lineup row
(2-man, last 10 games, 2026-27: over 2 minutes without the mask); and its
lineup totals were added by game and then by lineup, which changed no number
and made it expect a tenth of the lineups. Same rows on 108 calls
(`scripts/apply_lineups_ff_nestloop.R`), 81.8 s -> 61.5 s in all. A mask can also outlive its reason and
turn harmful: `refresh_segment_clock_fields_for_games` kept nested loops off
"for whole-table rebuilds", and on 2026-12-22 the whole table did not finish
in 3 minutes with it and took 33 s without it. Its rows=1 estimate came from
re-reading the table to find each segment's first play and joining that back
on the play id (rule 2); reading the starts off the same pass removed both
(`scripts/apply_segment_clock_fill.R`, identical rows on the whole table).

### 8. `MATERIALIZED` is a fence, not a fix

It stops the planner inlining a CTE or re-running it per row, and nothing else:
the estimate after it stays wrong. In 073's second draft a materialized step
was still estimated at 6 rows against 103,781, and the season took 50 s. Use it
to stop repeated work (as in `get_team_traditional_dynamic`), not to repair an
estimate.

### 9. Measure at full scale and under the real limit

A plan that is fine on 3 games can collapse on a season: 073's second draft ran
3 games in 0.2 s and a season in 50 s. Time every change on a full season, the
largest one (EuroLeague 2025 has 402 games), and anything the nightly load runs
under its 2-minute statement timeout.

### 10. Prove the output identical before applying

A performance change must return the same rows. Compare with `EXCEPT ALL` both
ways, or an md5 of the sorted rows, per season and competition, with the old
and new versions side by side. Dry-run in one transaction that is rolled back:
new functions in `pg_temp`, writes redirected to `pg_temp` copies, and
`REPEATABLE READ` so the live table and any copy share one snapshot
(`scripts/apply_parent_foul_type.R`, `scripts/apply_el_plays_one_pass.R`).

### 11. Mind the disk

Temp files and WAL share the 12 GB disk with the data. Run the Supabase
Overview workflow before heavy diagnostics (`gh workflow run
supabase-overview.yml`) and say what will run first. A backfill updates only the
rows whose value changes (`IS DISTINCT FROM`); updating every row of a big table
leaves it 2-3x its size (CLAUDE.md, PostgreSQL pitfalls).

Dry runs stay small too: prove output on one season per rolled-back
transaction, at the default `work_mem`. On 2026-12-23 one transaction that ran
every downstream refresh for every season twice, with `work_mem` 256 MB, held
the 0.9 GB server for 15 minutes until both poolers refused connections and
Postgres restarted (`scripts/apply_team_score_zero.R` now runs one season).

### 12. A count is 0, never NULL

NULL means unknown. A stored count that is NULL for "nothing happened" turns
every `sum()` over a group with nothing but such rows into NULL, so a rate built
on it disappears instead of being 0, and the row drops out of rank
populations. Each reader then has to remember `COALESCE`, and the ones that
forget are wrong only on small groups, where nobody looks. Store 0 at the
source and make the column `NOT NULL`. The Israeli play table stored
`team_score` NULL on every play that did not score (85% of rows) while
EuroLeague's `points` is `NOT NULL`; about 110 uses coalesced it and 13 bare
sums did not, leaving NULL points on 50,441 lineup-games, 432,667 player
Four Factors rows and 12 On/Off players out of the ranks. Fixed at the source
on 2026-12-23 (`scripts/apply_team_score_zero.R`): 0 and `NOT NULL`. Keep NULL
for what is really unknown, such as the 2025 State Cup games with no
play-by-play.

## Open items found by these rules (2026-12-22)

- `euroleague.wpa_actions_v` (found 2027-01-02): it works out which play each
  play belongs to once for its rows and again for the blocks, then joins the two
  on (game, play) (rule 2), on every read (rule 1); about 0.35 s per game. The
  fix is to store each play's link when the game loads.
- `player_display_names_v`: rule 5, parked by choice (2026-12-22). One
  season's read builds every season's names first (about 24,000 player-games):
  290-344 ms, growing about 0.1 s per stored season. The web caches it per
  data version, but a page waits for it after its main query, so each fresh
  server instance pays it once. Letting the season filter reach the base
  tables (`per_game` and `roster_players` NOT MATERIALIZED) gave the same rows
  in 2-8 s: nested loops on the estimates the fence had hidden. The fix is a
  stored table (one row per season, team and player, refreshed after the
  rosters load, the view kept as its definition). Do it before an expected
  traffic spike (many fresh instances at once queue this on the database's
  two CPUs) or a backfill of older seasons.
- Stale clock fields in 18 Israeli games (2,004 rows of
  `df_pts_poss_lineups_longer_mv`, found 2026-12-22): the stored segment times
  differ from what the clock fill computes today, by 444-11,580 summed seconds
  a game (games 168, 199, 354, 357, 388, 397, 62437, 62439, 62447, 62471,
  62478, 62500, 62511, 62567, 62572, 62584, 62590, 64893). Rows changed after
  their last fill; the nightly run touches only new games. Not yet refilled.
- `fetch_lineups_all` keeps `enable_nestloop = off`, parked by choice
  (2026-12-22). Its filtered path matches `mv_lineup_totals_by_day` to the
  filtered games on (game, team). The planner treats the two as independent
  and expects 4 lineup rows per team-game for 91 (a game has only two teams);
  extended statistics on (game_id, team_id) do not apply to join conditions
  (tested, no change). The Four Factors fixes (schedule read once, one
  grouping with starters attached per game) gave identical rows on 108 calls
  but, without the mask, ran filtered calls 3-18x slower with one over
  2 minutes, and with it 69.6 s -> 100.3 s in all, so neither was applied.
  The fix is a single team-game key (e.g. `team_game_id` in
  `final_schedule_mv` and `mv_lineup_totals_by_day`, filled by the nightly
  refresh) that the readers join on, so the planner counts its distinct
  values directly.

Measured and left as is: the Israeli `refresh_df_pts_poss_lineups_longer_for_games`
joins its running score back on game and play (the twin of 073), but it reads
the cold tables `possessions` and `pws`, which hold only the night's new games
(about 1,000 rows), so the join costs milliseconds. Its free-throw credit fill
takes 18 ms for a game. The 3-9 s the ETL logs for it also include a count of
the whole table and a database that starts the night with a cold cache.
