# Shared Definitions and Rules

**This document is the contract.** Every surface of the product -- SQL
functions and materialized views, the Shiny app, the Plumber API and React
frontend, the R and Python ETL, both leagues, every tab -- must use the
definitions below and follow the rules below.

- Where code disagrees with this document, it is a bug in the code, unless the
  difference is listed in section 5 (the deviation register).
- A definition is changed **here first**, then in its single owner, then the
  pins in section 7 are run. Never the other way round.
- Written 2026-10-12 from an audit of drift between the schema and the code.
  Section 1 is what that audit found; the rules are derived from it, not from
  taste.

Related: `docs/database_context.md` describes how the database is built and
queried. This document says what the numbers and controls **mean**. If the two
disagree, this one wins and the other is stale.

---

## 1. What went wrong, and why

Ten differences were found and fixed in one session, and an eleventh the day's audit turned up afterwards (Tab 3 pace on nominal game length), and a twelfth after that: Tab 3's rank arrows meant "since each team's own last game" in the default state and "since the last league game day" under any filter or on the defence side. Pinning the player fast paths the same evening found four more (D18, D19, D21, D22). None was a typo. Each was
a second copy of something that already existed.

| # | What differed | Where the two copies lived | Root cause |
|---|---|---|---|
| 1 | "Last N games": whole-season ranking vs ranking after the other filters | Stored functions vs inline R in Tabs 3, 4, 11 | A |
| 2 | Game-type labels | Typed into R constants; nothing in the schema | B |
| 3 | Team names (five teams spelled differently in 2027) | `full_rosters`, `schedule_team_dict`, `final_schedule_mv`, a static R list | B |
| 4 | "2PT Jumper" category | Derived in code from an unchecked assumption about the feed | E |
| 5 | Tab 3 Traditional: minutes, clutch margin, games played | Inline SQL in R next to stored functions that defined each differently | A |
| 6 | TS%: `FGA + 0.44 x FTA` vs real free-throw trips | Traditional views vs Four Factors views | A |
| 7 | Free-throw trips counted twice (TS% 1.8 points low) | Events grouped on the physical segment, which changes at every substitution | D |
| 8 | Clutch minutes 611 vs 704; "5 starters" meaning two things | `fetch_lineups_four_factors` vs `fetch_lineups_all` | C |
| 9 | Clutch segment time counted only with an offensive action | Both lineup readers; the pattern had already been fixed elsewhere | C |
| 10 | Lineup minutes 0.1 apart between two tabs | `ROUND(SUM(per-game minutes))` vs `ROUND(SUM(seconds) / 60)` | C |

Root causes:

- **A. One concept, two implementations.** A formula or filter was written
  again -- in R beside a stored function, or in a second SQL file -- instead of
  being called. The copies agreed on the day they were written.
- **B. A catalogue that lived in code.** Labels and names had no row in the
  schema, so each consumer typed its own.
- **C. Twins with nothing holding them together.** Two functions that must
  return the same thing (Summary and Four Factors readers; fast path and
  filtered path; Israeli and EuroLeague) were edited one at a time. One fix
  was applied to a starters branch and not to the branch beside it.
- **D. Events and time treated as the same kind of thing.** Both were grouped
  on the same key, though one follows who earned the event and the other who
  was on the floor.
- **E. A check that could not fail.** A migration gate printed differences
  and exited 0; a category depended on a data assumption nobody tested.

---

## 2. Rules

Each rule names the cause it prevents and how it is checked.

**R1. One definition, one implementation.** *(A)*
A metric, filter or classification is computed in exactly one place per
league. Everything else calls it.
- The database owns computation: stored functions and materialized views.
- R, Plumber and React own presentation: formatting, colour, sorting, ranking
  for display, and recombining **additive counts** (R5).
- R must not contain SQL that recomputes something a stored function already
  computes. Reading a relation is fine; re-deriving a metric from the base
  action table inside an R string is not.
- When a tab needs a variant, add a parameter to the owner. Do not copy it.

**R2. Catalogues live in tables.** *(B)*
Anything a user reads as a name or label -- game types, team names, phases --
has a row in a table, and code reads a generated copy
(`app/R/catalogues_generated.R`, built by `scripts/sync_catalogues.R`).
Never type a label into code, and never edit the generated file.

**R3. One control, one meaning.** *(A, C)*
A control with the same label means the same thing on every tab, on the fast
path and the filtered path, and in both leagues. Section 4 is the list. If a
tab cannot honour a meaning, it does not show the control.

**R4. No twin without a pin.** *(C)*
Sometimes two implementations must exist (two readers over one fact, a
precomputed path and a dynamic one, two leagues). Then a test must call both
with the same arguments and require equal results on every shared column.
Adding a twin without adding its pin is not allowed. An edit to one twin is
not finished until the same edit is made, or shown unnecessary, in the other.

**R5. Counts cross boundaries; rates are derived last.** *(A, C)*
- Sum raw counts, then divide once. Never average percentages.
- Never rebuild a count from a rounded rate. A reader whose rows may be
  recombined returns the additive count behind every rate it returns.
- Round once, at the end, from the exact total. For time, that total is
  seconds: `ROUND(SUM(seconds) / 60, 1)`, never `ROUND(SUM(minutes), 1)`.

**R6. Events follow credit; time follows the floor.** *(D)*
- Events -- points, possession ends, shots, rebounds, turnovers, free-throw
  trips, and any filter applied to events -- group on the `credit_*` columns.
- Floor time, games played and Gameflow's bars, +/-, points for/against and
  margin use the physical lineup columns. Gameflow stint ratings (Net, ORtg,
  DRtg on the card and the bar tooltip, since 2026-11-10) are events and
  follow credit, as On/Off does.
- When one query needs both, aggregate each on its own key and stack the
  results (`UNION ALL`). Do not join events to time: a credited event may have
  no time row to match, and an inner join drops it silently.

**R7. EuroLeague reuses the Israeli implementation.** *(A, C)*
Tabs pair 8-1, 9-3, 10-2, 11-4. A EuroLeague surface calls the shared
helper with league arguments. The legitimate differences are enumerable and
belong in one descriptor: schema name, function names and signatures, season
convention, round vs game number, phase text vs integer game type, and
feature flags. A difference in what a **number means** is never a league
difference; it goes in section 5 with a date and an owner, or it is fixed.

**R8. Every layer that is not SQL is a consumer.**
- ETL (R and Python) writes facts. It does not compute a displayed metric that
  a view or function also computes.
- Plumber's rename functions are the only SQL-to-React column contract.
- Plumber and React do not carry their own copy of a filter or formula that
  `app/R/helpers.R` owns; they call it or they are listed in section 5.

**R9. A check must be able to fail.** *(E)*
- A gate exits non-zero on an unexpected difference. Known, explained
  differences are declared with their reason; they are not silently tolerated.
- A test is watched failing before the fix that makes it pass.
- A label that depends on an assumption about the feed gets a nightly test of
  that assumption.
- The live-database tests are not flaky. Do not run them while anything else
  is querying as `app_readonly` (see `CLAUDE.md`, port 6543).

**R10. The fast path is an optimisation, not a second definition.** *(C)*
A precomputed path must return exactly what the dynamic path returns for the
same arguments. An explicit full-season date window takes the fast path too.

---

## 3. Definitions

"Owner" is the single place the definition is implemented. "EuroLeague" says
whether that league is known to match: **same**, **differs** (see section 5),
or **not re-verified** against this document.

### Seasons and identity

| Term | Definition | Owner | EuroLeague |
|---|---|---|---|
| Season (Israeli) | `game_year` = the year the season ends (2026 = 2025-26) | `DEFAULT_GAME_YEAR`, `global.R` | differs by design: provider season = starting year. Derived by `euro_default_season()`; one bump rolls both leagues |
| Team display name | The row in `season_teams` for `(game_year, team_id)` | `season_teams` | not re-verified |
| Team logo | Israeli: `season_teams.logo_url` for `(game_year, team_id)`, the icon on the team's latest game that season in the schedule feed, filled by `fill_season_team_logos()` (`scripts/team_identity.R`, run by the migration and the nightly catalogue sync; a non-NULL value is never overwritten). EuroLeague: `euroleague.teams.crest_url`. The web tables get it on each row as `team_logo` / `opp_team_logo` (`applyTeamLogos()`, `web/src/server/teamIdentity.ts`, via `decorateTeams()` and Game Logs) | `season_teams`, `euroleague.teams` | EuroLeague has no logo where the provider gives no crest |
| Player height, position and headshot | Israeli: `basket_player_registration` (`height_m`, `position_en`, and since 2026-11-19 `photo_url`: the team-page roster card, else the profile page, written by `write_basket_photos()` in `scripts/basket_rosters.R` on each Basket refresh and never blanked), read through `player_display_names_v`. Height and position join the player on identity and team; the headshot on identity and season only, so a player who changed teams has it on both (`sql/migrations/2026-11-19_basket_registration_photo.sql`). EuroLeague and EuroCup: `euroleague.player_season_profiles` for `(season, team_id, player_id)` (migration 067), from the provider season roster (`/v2/competitions/{c}/seasons/{c}{season}/people`): `height_m` = `person.height` / 100, `position_en` = `positionName` mapped Guard -> G, Forward -> F, Center -> C, `headshot_url` = the roster row's `images.headshot`, else the person's. Written by `euroleague_possessions.roster_collector` (backfill `scripts/apply_067_player_profiles.py`, then `scripts/refresh_player_profiles.py` after each load that publishes a game); an upsert that never blanks a stored value. A player who has not appeared in a loaded game has no row until they do. Display only. The web reads both leagues in `readPlayerNames()` (`web/src/server/playerNames.ts`; EuroLeague entries rename nothing) and puts the headshot on each player row as `player_photo` | `basket_player_registration`, `euroleague.player_season_profiles` | EuroLeague positions are only G / F / C (the provider has no PG, G-F, F-C) |
| Team colours | `primary_color` / `secondary_color` (`#RRGGBB`) on the team's catalogue row, entered by hand and approved by the user; NULL until then. Gameflow draws each side in its own club's colours and never in the other club's (the per-game pairing rule lives in the web app, `rules/teamColors.ts`) | `season_teams`, `euroleague.teams` | none |
| Team name in Hebrew (`team_name_he`, `opp_team_name_he`) | basket.co.il's spelling, `schedule_team_dict.team_name_basket` for `(game_year, team_id_rosters)`; matched to a result row by `team_id`, or by any of its English spellings when the row has none (Gameflow, Game Logs opponents). Every Israeli `/api/v1` answer carries it (applied in the answer functions); the Ask chat quotes it; no page shows it. A workaround until `season_teams` carries a Hebrew name, which then becomes the owner | `web/src/server/teamNames.ts` | none: Israeli league only |
| Game type label | The row in `game_types` | `game_types` | differs by design: phase text, labelled by `euro_phase_label()` |
| Player identity | `(game_year, team_id, player_id)`. There is no cross-season person key: ids are recycled and re-minted | identity dictionary | not re-verified |

### Events

| Term | Definition | Owner |
|---|---|---|
| Possession | One row with `final_end_poss`, counted in the credited lineup. A free throw awarded for a technical, unsportsmanlike or disqualifying foul does not end the possession; the shooting team keeps the ball (a trip that is the last event of a period still ends it). A made shot does not end the possession when the team rebounds its own missed and-one free throw; the possession continues to the team's next end. An offensive rebound logged after the put-back it led to is not a second end. The turnover of an offensive unsportsmanlike foul does not end the possession when the team's own end was the last one recorded and it has had no shot or offensive rebound since, or when it follows another such turnover at the same second with no live play between (D31) | `df_pts_poss_lineups_longer_mv`; the rule: `compute_possessions()` (`etl/possession_rules.R`), `is_special_foul()` (`euroleague/src/euroleague_possessions/parser.py`) |
| Points | Sum of `team_score` (the increment on a made shot or free throw), in the credited lineup. Final scores and W/L come from `final_schedule_mv` | same |
| Credited lineup | A free throw belongs to the lineup on its parent action's row: the foul, or the made shot of an and-one. Every other event belongs to its own lineup. Both leagues | `refresh_ft_credit_fields_for_games()` (`basketball_test`; `euroleague`, migration 062) |
| Free-throw trip | One distinct personal-foul parent action. An and-one free throw hangs off the made shot and is not a trip. Counted once, in the lineup that drew the foul | same |
| OFF side (On/Off) | A player's OFF side is every possession of his team, in every game the team played that season, in which he is not on the floor; his ON side is every possession in which he is. It covers every player on the team's roster at any point of the season, and every game of that season, including games before he joined, after he left and games he was not dressed for (user, 2026-11-29). So ON + OFF = the team's season possessions for every player, events by credit (R6). A player on two teams' rosters has one row per team, each over that team's games. Owners: the season tables (`onoff_default_mv`, `player_advanced_stats_mv`; EuroLeague `player_onoff_default_mv`, `player_advanced_stats_mv`) and the per-game tables they share with the filtered readers (`player_four_factors_by_game` in both schemas). Not yet implemented: D44 | see D44 |
| 2PT / 3PT | `parameters_points`. `parameters_type` is a shot label, never the split | feed |

EuroLeague follows the same rule since 2026-11-13 (migration 062:
`action_team_context_actions.credit_*`, filled by
`euroleague.refresh_ft_credit_fields_for_games()`). Until then it credited a
trip to the lineup on the floor for its last free throw (former D1), which
moved about 30% of EuroLeague free-throw points.

### Rates

All are computed from summed counts and shown as percentages to one decimal.

| Metric | Formula |
|---|---|
| Rating (`off_ppp`, `def_ppp`) | `100 x points / possessions`. The column is named `ppp` for history; it is per 100 possessions |
| Gameflow ORtg (web, since 2026-11-07) | Each team's own rating, the same `100 x points / possessions`, at each moment of one game, in the score tooltip. *Entire game*: every point and possession since tip-off, so it ends on the team-game rating (0 possession mismatches against `team_metrics_by_game_mv` in 170 team-games). *Last 20 poss*: each team's last 20 possessions, the points between the end of its possession k - 20 and of possession k, each read off the possession end's own row (an and-one free throw after the end therefore falls in the next window); before a team's 20th possession, all of them. Both from the first possession; none before a team's first. Both leagues since 2026-11-10: EuroLeague possession ends come from `euroleague.ribbon_events_v` (migration 061). Owner of the possession ends: the `poss` CTE of `RIBBON_SQL_ISRAEL` / `RIBBON_SQL_EURO` (`global.R`, exported to `web/src/data/gameflowSql.json`); rates: `ratingSeries()` / `windowSeries()` (`web/src/rules/gameflow.ts`) |
| Gameflow stint rating (web, since 2026-11-10) | On the player card and the bar tooltip. ORtg = `100 x points / possessions` over the side's offensive event rows whose **credited** lineup contains every selected player (for a stint, also whose elapsed time is within the stint, both ends inclusive); DRtg the same over the defensive rows; Net = ORtg - DRtg. Shown as the rating alone (no possession count, user 2026-11-11); no possession is a dash. Each lineup listed (the Gameflow lineup list, and the lineups in a bar's hover tip) shows its +/- with its raw points for and against beside it (`+/- +6 (20–14)`, floor-based like the +/-, `windowsSummary()`), then Net, ORtg and DRtg over that five's windows (`windowsRatings()`; user 2026-11-12). The +/- and points beside it stay physical (R6), so the two can differ slightly. "Head to head" (players of both teams) is a scoreboard over the minutes the selected players shared: each team with its ORtg under it (that team's selected players as its credited filter), the score with the game log's team's +/- in the middle and Net, that team's ORtg minus the other's, under it (user 2026-11-12: no DRtg, no second +/-). Owner of the rows: the `events` CTE of `RIBBON_SQL_ISRAEL` / `RIBBON_SQL_EURO` (`global.R`); rates: `stintRatings()` (`web/src/rules/gameflowRatings.ts`). EuroLeague: the same rule since 2026-11-13 (former D39) |
| Gameflow run (web, since 2026-11-10) | From the score alone: a stretch from one of a team's scoring events to another in which it outscores the other team by at least 8 while the other team scores at most 6 (8, not 10, since 2026-11-17: an 11-2 is a run). Starts at the run team's first point and ends at its last, across substitutions and period breaks. Candidates ranked by net points (shorter window first on a tie), taken greedily without overlap, at most 3 per game. The **defining stretch** is taken first and is always the winning team's: its run during which it went ahead for good (the first score after it last trailed or was level), else its biggest run; never the losing team's (user 2026-11-17: a comeback that fell short was marked defining in 19 of 68 games of 2026-27). Owner `detectRuns()` (`web/src/rules/gameflowRuns.ts`). Computed once on the server with each run's explanation and every player's whole-game ratings (`gameflowSummary()`, `web/src/rules/gameflowSummary.ts`) and returned by the Gameflow API as `runs` / `players`; the page and the Ask chat's `gameflow` tool read those, never recompute them (since 2026-11-11). Not stored: no table holds runs |
| Gameflow run standout (web, since 2026-11-10) | A number in a run's tooltip, per side: 2PT, 3PT, FT (made/attempts), turnovers per possession, offensive rebounds per own missed shot. Points per possession is never a standout: it restates the run (user 2026-11-11). Compared with the **rest of the same game** only, no season fallback. Shown when the run has at least 6 attempts (shooting) or 8 possessions (turnovers), the rest of the game has at least as many, and the gap is at least 20 percentage points; ranked by gap over that threshold, at most 2, of which at most one is a 3PT line (so both teams' threes cannot crowd out a non-luck cause). Worded rate first with its counts after, e.g. `75% from three (9/12), 18% the rest of the game (3/17)`. A 3PT standout is labelled shooting variance, never credited to the lineup. Owner `runStandouts()` (same file) |
| Gameflow run cause (web, since 2026-11-12) | The last line of a run's explanation, "Estimated cause: ...", built from three parts in this order, from nothing but the run's standouts and both teams' lineups. (1) The strongest standout that is not from three, as `<team>'s <two-point shooting | free-throw shooting | turnovers | offensive rebounding> (<run rate> vs <rest-of-game rate> the rest of the game)`. (2) A three-point standout, as `<team>'s hot|cold three-point shooting` (hot when the run's rate beats the rest of the game's): after (1) as `, with ... on top`, or alone when it is the only standout -- 3PT is luck (user), so it never stands for the cause alone when another result stood out. (3) Lineup changes: a team's change counts only when the five on the floor at the run's first point came on through a substitution (never the starting five) at most 120 s before that point (`CHANGE_WINDOW`); one team's is said to line up with the run, both teams' credit neither (`both teams changed lineups just before (...), so no lineup is credited`). Changes during the run are listed in the explanation, not weighed. Any line naming a lineup change ends `A timing match, not proof.`; a three-point-only cause with no change says `neither team changed lineups in the 2 minutes before the run`; with neither a standout nor a change it says so. Deterministic: computed on the server for each answer, not stored. Owner `causeLine()` via `runExplanation()` (`web/src/rules/gameflowRuns.ts`) |
| Lineup name order (web, since 2026-11-12) | Within every lineup shown -- Gameflow (lineup lists, a run's lineups, the hover tip) and every lineup list (Lineups, Home, Compare, the Ask chat; also the Hebrew list) -- the five names run shortest to tallest by basket.co.il's height, owned by `player_display_names_v` (`height_m`, `position_en`: verified rows of `basket_player_registration`, joined on identity and team as its names are; migrations `sql/migrations/2026-11-12_player_display_names_size.sql`, `..._registration.sql`). That table holds one row per registered player-season from one source: the season-stat pages with the player's profile (`source = 'stats'`, which wins), or the team page for a player the stats pages do not list (`'roster'`); a tie goes to position (PG, G, G-F, F, F-C, C), then name; a player without a height goes last. Display only: nothing is computed from it. Both leagues: EuroLeague and EuroCup by `euroleague.player_season_profiles` (height, then G / F / C, since 2026-11-19); the stored Shiny goldens keep name order. One comparison, `compareBySize()` / `orderBySize()` (`web/src/rules/playerSize.ts`), called by Gameflow's `bySize()` and by `applyPlayerNames()` (`web/src/server/playerNames.ts`, which reads the view's columns in `readPlayerNames()`); a lineup where nobody has a height keeps the `player_ids` order |
| Basket person key (since 2026-11-12) | One basket.co.il person across seasons. basket.co.il re-mints a player's PlayerId every season; his profile page links his other registrations (past-seasons table, previous-season tab), stored as `basket_player_registration.linked_basket_player_ids`. `basket_person_id` is the smallest PlayerId among the registrations those links join, in either direction and through pre-2022 ids; two dates of birth in one person stop the write. Owner `assign_basket_person_ids()` (`etl/basket_person_ids.R`), run by the Basket refresh. Its one consumer: the identity matcher borrows a person's English name from another registration when a row has none (`registration_english_names()`, `etl/basket_identity_match.R`), as a candidate under the same rules. Not `identity_id`, which is per season |
| Net rating | `off - def` |
| TS% | `points / (2 x (FGA + free-throw trips))`. **No view uses `0.44 x FTA`** |
| eFG% | `(FGM + 0.5 x 3PM) / FGA` |
| OREB% | `offensive rebounds / (missed or blocked shots + missed last personal-foul free throws)` |
| TOV% | `turnovers / possessions` |
| FTR | `all free throws / FGA`, technical and flagrant included on purpose |
| Usage | `(TS attempts + turnovers) x team possessions / ((team TS attempts + team turnovers) x possessions on floor)` |
| Pace | `40 x possessions / minutes`, minutes as defined below (measured floor time) |
| 3PT luck (On/Off) | Points per 100 from 3PM above the league rate on the 3PA actually taken (`300 x (3PM - league 3P% x 3PA) / possessions`), the team's own shooting minus the opponents', on minus off. League 3P% from each team's best-covered row. Tagged when the Net RTG Diff changes sign without it. Owner `onoff_3pt_luck()` / `onoff_league_3p()` (`helpers.R`); twin `threePtLuck()` / `league3p()` (`web/src/rules/onoff.ts`) |
| 3PT luck (Lineups, since 2026-10-29) | The same quantity for one unit: own 3PT shooting minus the opponents', against the 3P% of the whole population of the group size under the game filters, before team or player narrowing. Tagged when the unit's Net RTG changes sign without it. Summary view only, both leagues. No sample-size tag: fitted padding is ~900 possessions per side (2025-2026, odd/even games) against a median unit of a few dozen, so it would tag nearly every row; the explainer says so in words. Owner `lineup_3pt_luck()` / `lineup_league_3p()` (`helpers.R`); twin `lineupThreePtLuck()` (`web/src/rules/lineups.ts`), pinned case for case by `test-lineup-3pt-luck.R` and `lineupLuck.test.ts` |
| Shooting luck (Team Ratings, since 2026-11-20) | Points per 100 the team's Net Rtg owes to shooting that a team does not control: its own 3PT (`300 x (3PM - league 3P% x 3PA) / off possessions`), its opponents' 3PT (the same over def possessions, sign reversed) and its **opponents' free throws** (`-100 x (opp FTM - league FT% x opp FTA) / def possessions`; a defence has no say over them, user 2026-11-20; the team's own FT% is skill and is never a luck term). League rates are the league average over every team's own shots under the same game filters (user: "luck is simply FT on league average rate"); a EuroLeague team filter narrows the rows in SQL, so the rates then come from the same reader without it. All free throws count, technical and flagrant included, as FTR. Tagged when the Net Rtg changes sign without the luck (always, however small), or when the luck is at least 80% of the Net Rtg and at least 1.5 points per 100 (user 2026-11-20: the sign flip alone was too strict, half was too loose; a Net of 0 is tagged from 1.5). Owner `teamLuckTagged()` (`web/src/rules/luck.ts`). Summary view only, all three competitions; the tag reads "▲ Unlucky" when the Net would be higher without the luck and "▼ Lucky" when lower (`luckTag()`, amber, the same on every tab), and its pop-up shows the luck, its three parts, the net without it and which way it went. Counts: Israeli `get_team_ratings_dynamic` / `team_ppp_ratings_mv` (FTM `type = 'freeThrow' AND parameters_made = 'made'`), EuroLeague migrations 068 (`team_four_factors_by_game` and the four Summary readers) and 069 (`ft_made` on `lineup_totals_by_game` and `default_clutch_lineup_totals_by_game`, carried by `clutch_`/`select_`/`filtered_team_game_facts`); FTM is always counted as `play_type = 'FTM'`, never derived from points (user 2026-11-20). Rule `teamShootingLuck()` / `leagueShootingRates()` (`web/src/rules/teamRatings.ts`). Pins: `app/tests/testthat/test-team-shooting-luck-db.R` (every reader path agrees, and equals the Traditional reader's 3PM/3PA/FTM/FTA), `web/src/rules/teamShootingLuck.test.ts` |

A rate with a zero denominator is NULL, not 0. Unranked (under 100
possessions) is NULL, not 0 or 50.

### Time and games

| Term | Definition | Owner |
|---|---|---|
| Segment | `(game_id, team_id, lineup_hash, segment_id)`. `segment_id` repeats across games | base table |
| Minutes | `MAX(segment_seconds)` once per segment, summed over **every** segment, physical lineup. No offence filter, no grouping by quarter. Never the nominal game length (`40 + 5 per overtime`): a game with truncated play-by-play has partial possessions and must have partial time | team totals: `get_team_minutes_dynamic`; per-player reference: `player_traditional_stats_mv.segment_times` |
| Minutes inside a clutch window | Last minus first canonical event time among the segment's in-window rows, **including** substitution and timeout rows, over every segment | team totals: `get_team_minutes_dynamic`; lineups: `fetch_lineups_all` clutch path |
| Minutes rounding | Round the second total once | R5 |
| Games played, team | A game counts when at least one action survives the filters | `get_team_ratings_dynamic` |
| Games played, player | Physical floor presence in the game, never a credited join | `floor_lineup_hash` in the player traditional sources |

### Game Logs and the data version

| Term | Definition | Owner | Twins |
|---|---|---|---|
| Game Logs table (both leagues, both views) | Filters, per-team-game metrics, percentiles against the whole-season population, shot cells, header labels, rounding, scoreless-game flag | `svc_game_logs()` and its `gl_*` helpers, `app/R/svc_game_logs.R`; parameters parsed by `svc_game_logs_params()` over `svc_params.R` | Shiny Tab 4 (`server_tab4.R`) and Tab 11 (`server_tab11_euro_gamelogs.R`) reactives are consumers of it, not copies (the R API handler retired with `api/` on 2026-11-15; the web app's Game Logs has its own reader, pinned by its parity fixtures). Deviations D24, D25 |
| League differences in Game Logs | Shot columns, header labels, date-range handling, round vs GN | descriptor `GL_LEAGUE` (and `GL_IL_VIEWS`, `GL_SHOT_COLS`, `GL_ROUND_1`) | -- |
| ETL data version | The league's last successful load stamp that every season-level cache is keyed on: Israeli `app_meta.etl_full_last_success`; EuroLeague and EuroCup the latest completed `euroleague.load_runs` run. Caches never cross leagues (inventory id X-08 in `docs/superpowers/specs/2026-10-19-api-mcp-feature-inventory.md`) | Israeli: `etl_last_success_db()`, `global.R`, normalised by `shared_data_version()`. EuroLeague / EuroCup: `euro_data_version()`, `global_euro.R` | Shiny's cache keys and the API (`svc_data_version()` in `svc_params.R`, behind `GET /v1/meta/data-version`) read the same function per league |

### Exports

| Term | Definition | Owner | Twins |
|---|---|---|---|
| CSV export: formula cells defused | A text cell whose first character is `=`, `+`, `-`, `@`, tab or carriage return (`CSV_FORMULA_PREFIXES`), and which is not numeric text (`CSV_NUMERIC_TEXT_PATTERN`: `-5`, `+1.5`, `-3.2%`), is written with a leading `'` so a spreadsheet shows it as text instead of running it as a formula. Numeric columns are never touched: a negative rating stays a number. Security audit L-1 | `CSV_FORMULA_PREFIXES`, `CSV_NUMERIC_TEXT_PATTERN` and `csv_defuse_formula()`, `app/R/helpers.R` | Web: `defuseCsvCell()` (`web/src/server/csv.ts`), used by `csvText()` for the page's Download CSV and the API's `format=csv`, follows the same rule (the R API's `api_respond()` retired with `api/` on 2026-11-15); it was applied to every column. Shiny: every CSV button is `csv_export_button()`, whose `exportOptions$format$body` is `csv_body_formatter_js()`, generated from the same two constants. Pinned by `app/tests/testthat/test-csv-formula-defuse.R` (the JS against the R function, through V8) |

---

## 4. Controls

| Control | Meaning everywhere |
|---|---|
| Last N games | Rank each team's **whole season** by `game_date DESC, game_id DESC`; keep the last N; then apply the other filters. It is not "the last N games that pass the filter" |
| Date range | Inclusive schedule dates. The whole season (Israeli: 1 September to 1 July, `seasonBounds()` in `web/src/lib/tabQuery.ts`) equals no window, is what a page shows when no dates are set (`defaultDates()`), and is the only window the season tables may answer (R10). It includes every game type the season has played, the pre-season Winner Cup too; on Israeli pages with no Game type set, the Game type chips name them, one per type ("Regular season", "Winner Cup"; `seasonTypeChoices()`), and x on one leaves it out (D22) |
| GN / Round | Inclusive range. Israeli: schedule game number. EuroLeague: round |
| Home / Away, Outcome, Opponent | From the team-perspective schedule row; join on `game_id` **and** `team_id` |
| Opponent rank | Top or bottom N by season-wide rank; other filters do not recompute the ranks |
| Clutch margin | Absolute margin **before** the event (subtract the row's own points) |
| Clutch status | Leading, trailing or tied at the pre-event score, in the row team's perspective |
| Clutch time | Seconds remaining in regulation. Overtime always qualifies |
| Overtime and margin | Overtime bypasses margin and status unless `p_ot_margin_filter` is true |
| Starters (offence) | Number of the row team's own starters on the floor |
| Starters (defence) | Number of the opponent's starters on the floor |
| Starters, how applied | To every row of the team's perspective, never per side. Events test the credited starters, time tests the physical starters |
| Starters, player box scores | Only the action-row reader `get_player_traditional_custom_clutch` takes starters bounds (`p_num_starters_{off,def}_{min,max}`, since 2026-10-29); the per-game facts cannot. A starters request goes there with or without a clutch window. Outside a clutch window its minutes are measured segment time, as in `get_player_traditional_from_games`. Callers: `fetch_player_traditional_filtered()` (Shiny Compare team -> players) and `compareRepo.ts` (web). Pinned nightly by `test-player-reader-paths-db.R`: starters 0-5 equals the per-game reader, and each split adds back up to the season |
| Min possessions (lineups) | Threshold on `off_poss + def_poss`, applied **after** ranking the full population |
| Min possessions (on/off) | Threshold on ON possessions |
| Players on / any of / off | `A AND (at least or exactly k of B, C, D) AND NOT E`. "Any of" adds a clause; it never relaxes one |
| Rank-change arrows (team tabs) | Today's rank against the rank on the **last league game day before the latest one**, under the same filters: the stored reader called again with that end date. Never a per-team cut (each team rolled back to before its own latest game), which compares a table that never existed |
| Blank | `""` for every single-select |

Percentile ranks are computed on the full population before any local
narrowing, and no ranked table mixes leagues.

---

## 5. Deviation register

Known places where a surface does not yet follow this document. Each is a
debt, not a second definition. Add an entry the day a deviation is created or
found; remove it the day it is closed.

| # | Deviation | Rule | Status |
|---|---|---|---|
| D2 | Player readers do not return TS attempts, so the multi-team TOTAL row and the usage fallback imply them from a rounded TS%; a scoreless row loses its missed trips. App side ready (`ts_attempts()`) | R5 | Shelved 2026-10-12, both leagues |
| D3 | Plumber has its own `apply_lineup_local_filters()` with no count or "exactly" support | R1, R8 | Open |
| D4 | React `autoMinPoss()` only lowers the bar; Shiny raises to undo its own lowering | R3 | Open |
| D5 | Tab 7 Compare "any of" always means at least one; Tabs 2 and 10 take a count | R3 | Open (UI question) |
| D6 | `four_factors_compute` returns base rates as fractions; other readers return percentages | R3 | Open; confirm scale before combining |
| D7 | `onoff_compute` takes the season as text and recomputes opponent ranks under filters | R3 | Open, documented exception |
| D8 | `player_four_factors_by_game` holds partial rows for players not on a game's roster | data | Open |
| D9 | A side with possessions and no points returns a NULL rating, not 0 (`four_factors_dashboard_compute`), which also hides the row's minutes | R3 | Found 2026-10-12, open |
| D10 | `refresh_sub_lineups_stats()` writes all-zero rows for lineups with no base rows; the Four Factors reader never returns them | R4, R10 | 4 rows deleted 2026-10-12; a full refresh recreates them |
| D11 | `global.R`: the Gameflow readers (physical segments and margins for one game) and `fetch_scoreless_games()` read the base table. These read detail rows; they do not re-derive a metric | R1 | Audited 2026-10-12: allowed |
| D16 | The Traditional reader rounds team minutes to one decimal; the owner returns three. Same time, coarser figure (up to 0.05 min per team) | R5 | Explained 2026-10-12; harmless while nothing recombines them |
| D17 | `server_tab6_team_stats.R` is unwired and still holds inline SQL over the base table | R1 | Dead code; delete or ignore |
| D18 | **On/Off Summary, default state: the "On Net RTG" colour never reaches the top shades.** `onoff_default_mv` ranks `pr_on_net` over every row, NULLs included, so it tops out near 0.84 (2026: 0.842, 2027: 0.804); `onoff_compute` ranks the non-NULL rows and reaches 0.98. Same player, up to 0.18 of a percentile apart between the unfiltered and any filtered view. Every other percentile column agrees within 0.03 | R10 | **Fixed 2026-10-13.** `onoff_mv.sql` and its twin `refresh_onoff_default_for_games` rank only the rows that have a rating and leave the percentile NULL where there is none; all seasons refreshed. The pin now holds `pr_on_net` to the same 0.03 as the others and requires the best value to be 1. `onoff_compute` was left as it is: it drops players with no ON or OFF bucket before ranking, so it has no NULL to rank |
| D19 | On/Off Summary view and reader differ at the edge of the sample: the view keeps players with no ON or no OFF bucket (54 in 2026, at most 3 ON possessions), which the reader drops; a side with possessions and no points is NULL in the view and 0 in the reader (one player, 2026). Same quirk as D9. Four Factors fast path (On/Off and, since 2026-11-20, Compare's player Four Factors side when no filter is set, both leagues): the rating columns joined from the Summary view (Net/Off/Def ON Diff, minutes, PPP) are NULL in `four_factors_dashboard_compute` for a player with a side of at most 3 possessions and set in the view (3 players, EuroCup 2026-27); every Four Factors value is identical. Pinned in `test-player-reader-paths-db.R` | R10 | Open; never visible above the possession minimum |
| D20 | On/off minutes: the view rounds the season's second total to one decimal; `onoff_compute` sums per-game values already cut to three decimals. Up to 0.06 min apart | R5 | Open, display only |
| D21 | **Compare shows different player minutes from Player Stats.** Tab 7 calls `get_player_traditional_dynamic`, which measures the span between a segment's first and last event even with no clutch window; Tab 5's view and `get_player_traditional_from_games` use segment time. 190 of 312 players differ for 2026, by up to 6 minutes. Every other column is equal. `fetch_player_traditional_filtered()` in `helpers.R` already routes to the right readers and takes the same 18 parameters | R1, R3 | **Fixed 2026-10-13.** Compare calls `fetch_player_traditional_filtered()`; its default-player lookup calls `get_player_traditional_from_games`. No app file names `get_player_traditional_dynamic` any more (`test-shared-definitions.R` forbids it); the function still exists in the database and on the allowlist, unused by Shiny, and can be retired once nothing else calls it |
| D22 | **Israeli default date window.** Shiny and, again since 2026-11-20, the web app open on the whole season, 1 September to 1 July. From 2026-11-17 to 2026-11-20 the web opened on 1 October to keep the pre-season Winner Cup (23 of 2026-27's 27 Winner Cup games, 8-17 September) out of the default numbers; that window is not the season tables', so every Israeli default page took the filtered path (On/Off 8.6 s against 0.8 s on a full 2025-26, first uncached request; the 2026-11-20 sweep found Israeli defaults at 1-4 s on every first visit). The user chose the whole season back with Game type chips that say what it includes, one per type the season has played (`seasonTypeChoices()`, from `final_schedule_mv`, catalogue names), each removable. The two lineup readers' full-season sentinel requires a window starting on or before the season's first game (2026-11-17) | R3, R10 | Decided 2026-11-20 (user): whole season, named by the Game type chips |
| D23 | **A player who joins a team mid-season has two different OFF sides.** (Root cause: D44; the season tables do not cover every game either.) The season tables (`onoff_default_mv`, `player_advanced_stats_mv`) are recomputed whole from the current roster, so his OFF side covers every game the team has played. `player_four_factors_by_game`, which both filtered readers sum, is refreshed one game at a time, so it holds OFF rows for him only from the game he first appeared in. Seven players on 2026-10-13 (teams 6, 9, 14, 17, first seen in games 413-415): e.g. player 1384, OFF possessions 171 in the default view and 67 under any filter. Hidden on 2026-10-12 because the credit migration had just refreshed every game. `test-player-reader-paths-db.R` fails on it for 2026-27 | R10 | **Fixed 2026-10-29.** Refreshed all 47 distinct 2027 games (94 team-game rows); ON unchanged, Summary and both Four Factors readers match the season views. `etl/onoff_roster_refresh.R` expands the nightly per-game refresh to a team's earlier games when its season roster gains a player, with missing-coverage recovery on retries. Regression tests: `test-onoff-roster-refresh.R`, `test-onoff-roster-refresh-db.R`; live pin: `test-player-reader-paths-db.R`. Details: `docs/onoff_d23_fix_2026-10-29.md`. **Recurred 2026-11-09, fixed 2026-11-14:** the trigger keyed on players new to a team, so an existing player gaining a lookup pairing for a lineup that also played in earlier games left those games stale (teams 6 and 17; games 398, 406, 651; the pin failed every night from 11-09). It now keys on the (team, player, lineup, on/off) pairings, and `onoff_stale_games()` compares each affected team's earlier games with what the lookup implies on retries. Repaired with `scripts/repair_onoff_d23.R --games=398,406,651 --apply` (0 ON rows changed) |
| D24 | **EuroLeague Game Logs "Last N" counts rows, not games.** It keeps each team's last N starter-split rows of `team_four_factors_by_game` instead of its last N games (`svc_game_logs.R` `gl_filter_games()`, which both leagues share; formerly `gl_filter_euro_rows()`), so "last 5 + home" showed 9 rows for 2025-26 against about 50 expected. The Israeli schedule has one row per team-game, so the same code is correct there | R7, R3 | **Fixed 2026-10-20.** `gl_filter_games()` now picks each team's last N distinct games and keeps every row of them; `el_summary_last5_home` re-captured (9 -> 50 rows), all other goldens unchanged; pinned by `test-svc-game-logs.R` "last N counts games, not starter-split rows" |
| D25 | EuroLeague Game Logs: a date range with one blank end shows no games; Israeli Game Logs treats the blank end as open (`svc_game_logs.R` `gl_filter_games()`, `GL_LEAGUE$*$date_na`). Both filters were merged into one function; this difference is kept behind the descriptor so the extraction does not change what Shiny shows | R7, R3 | Found 2026-10-19 during the Game Logs extraction; kept as is, open |
| D15 | A team's five-man lineup minutes do not add up to its floor time: per team, the lineup readers' sum is up to about 10 minutes away from `get_team_minutes_dynamic` over a season (2026), more than row rounding explains. Likely lineups the readers do not list as five known players | data | Seen 2026-10-12, not traced |
| D12 | The React Shot Profile port differs from Shiny | R3 | Intentional, recorded |
| D13 | EuroLeague clutch, last-N, minutes and starters rules have not been re-verified against sections 3 and 4 | R7 | Not re-verified |
| D14 | `docs/database_context.md` still describes Traditional TS% as `0.44 x FTA` | -- | Stale text |
| D29 | **Israeli 2024-25 and 2025-26 counted the last made free throw of an unsportsmanlike or disqualifying foul as a possession end**, although the shooting team keeps the ball (`compute_possessions()` exempted only the label `technical`): about 120 phantom possessions a season (0.35%), each followed by the same team's next possession; the fouled team's offensive rating read about 0.3-0.5 pts/100 low. EuroLeague 2025-26 and earlier were not affected (the parser handled `CMT`/`CMU`). Both providers renamed these fouls for 2026-27, which broke the rule there for technicals too (plan `docs/superpowers/plans/2026-11-02-special-foul-possession-ends.md`) | R7 | Found and **fixed 2026-11-02** in every season: one rule in `compute_possessions()`; all three seasons by `scripts/apply_possession_end_backfill.R --rule special-foul` on the stored rows (the archived actions do not reproduce 2025, and re-fetching 2026-27 hit the ETL's 2-minute limit and today's lineup gate); its selection is pinned against the R rule on 2026 (123 rows) and the real rule's output in 40 games of 2027 (90 rows). EuroLeague remaining, by decision (its earlier seasons stay as stored): a `CMU`-family trip that is the last event of a period records no possession end, and `CMD` (disqualifying; 4 rows in 2025-26, none in 2026-27) is not treated as special. Reloaded on parser 0.2.2 on 2026-11-02: same-team repeats per game 1.21 -> 0.21 in EuroLeague 2026-27 and 1.86 -> 0.575 in EuroCup 2026-27 (46 repeats in 80 games). **The EuroCup figure misses the plan's limit of about 0.3 and was accepted by the user the same day:** only 5 of the 46 follow a free-throw end. By cause the 46 are 29 gaps in the feed, 12 likely real repeats and 5 needing a look. Check `AN_consecutive_same_team_possessions` in both data quality reports lists every repeat with its game and time stamps. The turnover of an offensive unsportsmanlike foul is not always an end: see D31 |
| D30 | **A made and-one followed by a missed free throw and the team's own rebound counted as two possessions in the Israeli league and one in EuroLeague.** `compute_possessions()` ended the possession on the made shot, and the team then ended another one after the offensive rebound; the EuroLeague parser ends it on the trip instead. Found 2026-11-02 through check `AN_consecutive_same_team_possessions`: 42, 37 and 8 cases in 2024-25, 2025-26 and 2026-27, none in EuroLeague or EuroCup | R7 | Found and **fixed 2026-11-03** in every season: the last step of `compute_possessions()`, and `scripts/apply_possession_end_backfill.R --rule and-one` on the stored rows (87 possession ends in 77 games, 174 rows). Repeats fell from 204, 200 and 69 to 162, 163 and 61 in the three seasons; each team-game's points and minutes did not change. In 27 of the 87 the shot's lineup differs from the next end's: the shot's lineup keeps its points and loses one possession, and the later lineup is unchanged. One lineup (game 158, team 15) therefore shows points, no possessions and no offensive rating for 2025-26. `test-and-one-targets-db.R` expects the targets SQL to find nothing in the current season each night, which pins it against the rule. The local cold archive held 82 of the 87 and those are patched; games 400, 422, 437, 648 and 651 are not in it. The `cold-storage/latest` release (46 games of 2026-27) still marked 8 of the 87 as ends, and 54 of the special-foul rule's 346 (D29), and was patched the same day, `possessions` and `pws` only, so a restore from it does not bring those ends back. **Remaining limit:** the end comes off only when the team's own next end in the period is recorded, so a shape with no later end or with the opponent's end next keeps the made shot's end (game 178 today), and such a possession can stay miscounted |
| D31 | **Two shapes of phantom possession end in the Israeli league: an offensive rebound logged after the put-back it led to, and the turnover of an offensive unsportsmanlike foul on a team that did not have the ball.** `compute_possessions()` ended a possession on each, so the same team ended two in a row with no opponent possession between. Found 2026-11-03 through check `AN_consecutive_same_team_possessions` | R7 | Found and **fixed 2026-11-03** in every season: the last step of `compute_possessions()` (`etl/possession_rules.R`), and `scripts/apply_possession_end_backfill.R --rule phantom-ends` on the stored rows (56 possession ends in 50 games, 112 rows). By season 24, 28 and 4; 32 are put-back rebounds and 24 are foul turnovers: 22 on a team without the ball and 2 from one brawl (game 358). Same-team repeats fell from 162, 163 and 61 to 138, 137 and 57; each team-game's points and minutes did not change and no lineup-game reached zero possessions. The On/Off repair trials changed 0 rows in all three seasons, so none was applied; the 2025 gap is unchanged at 45 rows. **Rulings (user, from video):** game 55 Q1 4:05 is defensive, Maccabi Tel Aviv never had the ball; game 358 Q2 4:57 Harper's is real, Henry's and Mobley's came from the brawl; game 108 Q4 3:53 both ordinary offensive fouls are real and unrelated; game 75 Q4 4:24 the basket counted and then an offensive foul followed, and no rule is built on it; ordinary offensive fouls stay possession ends; games 62580, 62584 Q1 and 82 are real offensive fouls; games 62439 and 75 Q2 are defensive; game 188 Q1 Williams lost the ball and fouled in one play, so one turnover on him: the feed has two rows and only the first stays an end. `test-phantom-end-targets-db.R` expects the targets SQL to find nothing in the current season each night and holds the ruled rows. The local cold archive held 53 of the 56 and those are patched; the `cold-storage/latest` release held 3 and was patched the same day, `possessions` and `pws` only. **Limits:** turnover counts still include these turnovers because the provider's box score does (open decision); the rule infers who had the ball, so a mislabelled foul whose previous end is the opponent's stays an end; 18 of the 22 no-ball removals were not checked on video (games 55, 62439, 75 and 188 Q1 were, and all agree); game 365's stale parent id is accepted; A removal can expose a further target in a rare shape (a brawl removal followed by the same team's later foul turnover, or a removed foul turnover before a put-back's rebound); none exists today, and the nightly test then fails until someone rules on it. The test sees ends the rule failed to remove, not ends it removed wrongly. |
| D32 | **Web Compare has a per-side Last N filter and a "Last N vs Season" preset; Shiny's Compare has neither** (it fixes `last_n` to NA, `server_tab7_compare.R:209`). Each team's last N games, the same `p_last_n_games` argument of the same stored readers as every other tab, so no number is redefined. Side B is the whole season including those games, as Clutch's side B includes clutch possessions. The preset defaults to 10, the window of Home's last-10 storyline, whose link opens it on the web and Team Ratings in Shiny. The web-only constant is `LAST_N_PRESET` (`web/src/lib/compareQuery.ts`), because `compareUi.json` is generated from Shiny's UI. | R3 | Intentional, recorded; ends when Shiny retires |
| D33 | **EuroLeague and EuroCup Team Ratings have a Traditional view on the web only** (Shiny Tab 9 keeps Summary and Four Factors). Readers: `euroleague.get_team_traditional_pergame` (no clutch window) and `_direct` (any clutch window, the standard preset included), migration `euroleague/sql/059_team_traditional_readers.sql`; same columns, sides and display modes as the Israeli `get_team_traditional_dynamic`. Differences from Israel, each a source fact, not a redefinition: whole-game counts are the official box score (`player_traditional_by_game`), not play-by-play, though on every game with play-by-play the two agree exactly (gated by `apply_059_team_traditional_readers.py`); team rebounds and team turnovers (no player in the box score) are added from the play-by-play's player-less rows (migration 060, partial index 060a), which equal the official box score's team row (E 2025: 1,460 / 1,493 / 533 against 1,462 / 1,497 / 535); `dfl` is NULL and the column is hidden, as in Player Stats; a game whose play-by-play failed QA is left out (E 2025 game 246, U 2025 493/549/650), as the ratings and minutes readers leave it out, while Player Stats keeps its box score. Clutch box counts can exceed the sum of Player Stats' clutch rows by a credit or two, where that reader drops a player with no possession or floor time in the window. **Checked 2026-11-06 against the official box totals and RealGM (2025-26):** season totals equal the official box score for every team without a QA-failed game (EuroCup 84/84 cells, EuroLeague all but Crvena Zvezda); points, shooting, assists, steals and blocks match RealGM within rounding, but RealGM's REB/ORB/DRB/TOV differ from the league's own official totals by up to about 1.8 per game (Paris ORB: RealGM 14.0, official 13.4, ours 13.4), so RealGM is not the reference for those four. Open: RealGM and the official totals include the QA-failed games, so GP and averages differ for those 7 teams | R7 | Intentional, recorded 2026-11-06 |
| D34 | **Web On/Off's auto min-poss fits the rows in view and moves both ways; Shiny's only lowers.** Shiny (`setup_onoff_auto_min()`, Tabs 1 and 8) keeps the top 35% of rows by ON possessions (`AUTO_TOP_PCT`), may only lower the slider below its default or hand-set value, and measures Four Factors' all-side bar on the rows that clear the ON bar. So selecting a team whose regulars play a lot left the bar where it was. The web (user, 2026-11-07) sets both bars to their computed values on every filter, season or view change, up or down, both measured on the same rows (`autoBars()` in `web/src/rules/onoff.ts`), keeping a share that depends on the team filter (`autoShare()`): **the whole league keeps the top 60%** (web-only; 2026-27 on 2026-11-07: bar 110, 140 of 231 players, above the 100-possession ranking baseline), because a league-wide 75% fell to a bar of 20 ON possessions and filled the table with noise while Shiny's 35% (bar 250, 81 players) hid regulars well past small-sample territory; **under a team filter the share relaxes to the top 75%** (`AUTO_TOP_PCT_TEAMS`, web-only), so about 75-80% of the team's players show after the bar is rounded down (most 2026-27 teams 75-80%; a small roster can land at 86% since one player is 7%). A hand move still turns auto off; Clear all turns it back on, so a cleared page shows the bars a fresh load shows (fixed 2026-11-08: it used to restore 300 / 100 with auto off when no filter had been set). The Ask chat applies the same bars unless its request names `min_on` / `min_all`. No number is redefined; this is which rows the table shows. Pins: `web/src/rules/onoffAutoMin.test.ts`, `web/src/ask/pageRows.test.ts`, `web/e2e/stats-layout.spec.ts` | R3 | Intentional, recorded 2026-11-07; ends when Shiny retires |
| D35 | **The web Gameflow shows each team's ORtg in its score tooltip for the Israeli league only; Shiny's Gameflow and EuroLeague/EuroCup have none.** Not a difference in what the number means: the Israeli possession ends ride along in `RIBBON_SQL_ISRAEL`, while the EuroLeague ones (`possession_flag`, `euroleague.action_team_context_actions`) are outside the curated read layer `app_readonly` may read, so `RIBBON_SQL_EURO` returns NULL and the toggle is hidden. Closing it needs a curated view of those possession ends, added to the grant list (`sql/security/enable_readonly_rls.sql`) and re-applied; Shiny ends when it retires | R7 | Open, recorded 2026-11-07. Web part closed 2026-11-10 by `euroleague.ribbon_events_v` (migration 061); Shiny keeps none until it retires |
| D36 | **EuroLeague: a technical, coach or bench foul took a personal foul's free throws in the same stoppage, and a technical between a miss and its rebound kept the miss from ending the possession.** Parser 0.2.2 gave these one-shot fouls priority for every free throw with no limit, so when one player shot both, the personal foul's trip was rooted on the technical and ended no possession (72 such trips in E/U 2025-26 and 2026-27). The rebound scans after a missed shot or a missed last free throw stopped at a special foul. `CMD` (disqualifying) was not a special foul either (D29's remaining item), so its free throws were unresolved or ended a possession the team keeps. Found 2026-11-09 through the same-team repeat check | R7 | **Fixed in parser 0.2.3 (branch `etl/el-tech-ft`) and applied 2026-11-10.** Every stored game whose output changes was re-derived (load runs 72-83, all of EuroLeague 2026-27 and EuroCup 2026-27 games 1-50 plus the games a replay against the stored ends found: 46 games, 59 end rows); a rescan afterwards finds no other game that changes except E 2026 100, whose provider clock values are corrupt (19 rows of control bytes; it stays on 0.2.2). The other games keep their older version, which `EQUIVALENT_PARSER_VERSIONS` (`euroleague/scripts/load_games.py`) accepts per season as proven identical. A one-shot special owns one free throw; when a team-mate shoots in the same stoppage, the fouled player's own free throws stay with the personal foul whatever order the feed logs them in; the scans pass over special fouls and their free throws; `CMD` is special; it also counts in the box-score fouls check (`reconciliation.py`) when a player committed it, the provider numbering it as his 4th-6th foul (E 2025 235, 265, U 2025 192), and not when it has no player, a bench disqualification (E 2025 14; changed 2026-11-11). Offline replay of all 793 stored games: 0.2.2 reproduces every stored end; 0.2.3 adds 62 ends and removes 12 (9 move onto the and-one free throw, 1 is a disqualifying foul whose team keeps the ball), net +50; same-team repeats 213 -> 171; unresolved free throws 18 -> 17; none created. Tests: `TechnicalWithPersonalFoulTest` (`euroleague/tests/test_parser.py`) |
| D37 | **EuroLeague lineups paired substitutions across teams.** `euroleague-api`'s `get_pbp_lineups()` pairs each IN or OUT row with the next opposite-type row of either team, so when both teams substitute at one stoppage and the feed interleaves their rows it puts one team's player into the other's lineup, or lists a player twice. A duplicated player made `lineup_totals_by_game_player_ids_check` fail in the derived refresh, which rolled the whole game back, team stats included (7 games: E 2025 249, E 2026 80, U 2025 73 and 174, U 2026 10, 18 and 79; `publication_status` is read by nothing). In other games it silently gave wrong lineups (E 2025 168 and 217, U 2025 17). Found 2026-11-10 | R7 | **Fixed in code and applied 2026-11-10 (branch `etl/el-tech-ft`, load runs 75-83).** The five unblocked games and the three corrected ones are re-derived and in every stats table. `build_pbp_lineups()` (`euroleague/src/euroleague_possessions/package_lineups.py`) keeps the package's contract and pairs within the same team; it matches the package in every column on 755 of 763 cached games, and on the 8 that differ the summed minutes error against the box score falls (E 2025 249: 72 min to 0.3 per team). Feed errors that pairing cannot fix go in `KNOWN_SUBSTITUTION_CORRECTIONS`, each guarded by the row it expects; the stored event is never edited. U 2026 10 (Napoli vs Bourg) is corrected since 2026-11-17: at Q1 4:03 the feed brings in Brown for Dowtin while Brown never left; Spissu, who acts from 3:02 and goes OUT for Dowtin at 1:00, is the one who came in (`KNOWN_SUBSTITUTION_CORRECTIONS` renames the row). Its box score still differs by Spissu -6:01 / Brown +4:24, spread over the game, with no player acting off the floor in our lineups. U 2026 18 (Tortona vs Le Mans) is corrected since 2026-11-17: at the Q1 5:06 timeout the feed logs sixteen substitutions, fourteen of them copies of substitutions made later in the quarter; the phantom_pair rule (D38) drops five pairs, `KNOWN_SUBSTITUTION_CORRECTIONS` ignores two more (Penda/Ajinca, Pecchia/Hubb: the outgoing player stays and acts), and the new `KNOWN_SUBSTITUTION_MOVES` applies Wood-for-Dufeal at the Q1 1:25 timeout, the first Le Mans stoppage after Wood's last action (he acts nine times after 5:06; the user chose the spot, no video). No player then acts off the floor. The box score still differs by exactly 4:54 (tip-off to 5:06) for twelve players whose stints are fixed by clean substitution rows (Gorham's 37:32 is unreachable), so that is the box score's error, plus about 3:50 for Wood and Dufeal from the placement. U 2026 100 (Rostock vs Ljubljana) is corrected since 2026-11-17: in a Q2 stretch the feed logs out of clock order (rows 175-209), the pair at 7:57 (IN Gainey, OUT Radovic) did not happen -- Radovic goes OUT again at 7:39, Gainey comes IN again at 4:51 -- and a substitution it never logs did: Hurt acts until row 193 and next comes IN at 2:32, Johnson acts from 6:51 and goes OUT at 3:58. The spurious pair is renamed to Johnson for Hurt and applied with the 7:39 block. The box score then differs by two exactly opposite pairs, Johnson -12:52 / Hurt +12:51 and Radovic -11:32 / Gainey +12:04 (it gives Gainey 8:02 although he acts in all four quarters), the box-score class of D38. Its stored `publication_status` is `blocked` for a separate reason: four running-score snapshots in that same stretch are out of order (final score and every box-score total match), so the margin is off by up to 4 points for about a minute of Q2. Tests: `SameTeamPairingTest`, `SubstitutionCorrectionTest` (`euroleague/tests/test_package_lineups.py`) |
| D38 | **EuroLeague: two kinds of substitution feed error gave a team the wrong five, and the official box score's minutes are themselves wrong in some games.** (1) An OUT row names a player who is not on the floor, so the pair changed nothing and the incoming player was never added (EuroCup 2025-26 game 32: OUT Olinde at Q2 6:45 was Golden). (2) A substitution pair is logged early and again at the real time; the outgoing player keeps acting in between (EuroCup 2026-27 game 71, Q2 9:20). Separately, N14 (lineup minutes against box-score minutes) found team-games whose remaining gap is an exactly opposite pair of players while the play-by-play is consistent: the box score's points, rebounds and assists match the feed for both players, and its plus/minus disagrees with ours for exactly those two, so the official on-floor tracking had a different five (EuroCup 2025-26 game 32, EuroCup 2026-27 game 71, EuroLeague 2025-26 game 215; in game 71 the official 15:05 for Phillip is shorter than the span of his own actions). Found 2026-11-11 | R7 | **Fixed in parser 0.2.4 and applied 2026-11-11.** `build_pbp_lineups()` repairs both by rule, from the invariant that a player's substitution rows alternate IN and OUT and he acts only on the floor (`INFER_SUBSTITUTION_REPAIRS`, `euroleague/src/euroleague_possessions/package_lineups.py`): *wrong_outgoing* -- the OUT names a player off the floor and exactly one player on it is next seen coming IN with no action before that, so he left; *phantom_pair* -- the outgoing player is OUT again without coming IN and acts in between, and the incoming one is IN again without going OUT, so the first pair did not happen. Anything else is left as the feed says. Over all 801 stored games the rules fire in 5 and reduce errors in each: U 2025 32 and U 2026 71 (re-derived), and the blocked U 2026 10, 18 and 100 (players acting off the floor 46 -> 14, 40 -> 15, 53 -> 19). U 2026 18 then has no duplicated player; 10 and 100 still failed the duplicate check. All three are corrected per row since 2026-11-17 (see D37). The box-score cases cannot be fixed from our side: N14 classes them as `box score minutes (feed consistent)` and does not count them, along with whole-minute gaps of up to 3 minutes. Tests: `InferredRepairTest` (`euroleague/tests/test_package_lineups.py`) |
| D40 | **EuroLeague standard-clutch player stats count a clutch game played from clutch minutes or credited clutch possessions**, so a player whose only clutch possession is a re-credited free throw gains or loses that clutch game (E 2025-26: 6 of 285 players, by one). The per-game player tables of both leagues follow the floor instead (on the floor at any possession end). Fixed by EuroLeague migration 064: `default_clutch_player_totals_by_game.floor_possessions` (clutch offensive possession ends with the player physically on the floor) decides gp; every sum keeps its rows. 22 players changed by one game across the four competition-seasons (E 2025-26: 6) | R6 | **Closed 2026-11-14** |
| D41 | **EuroLeague: a made basket with an unsportsmanlike or flagrant foul on the scorer ended the possession at the basket**, although the team keeps the ball after its free throw and the possession continues (user, 2026-11-19: "Unsportsmanlike does not finish possession"). The Israeli `compute_possessions()` already gives no end in a shot group holding a special foul. 22 such and-ones in the 786 cached games; parser 0.2.4 ended 21 at the basket (21 extra possessions for the scoring team). Found while building the free-throw stoppage model | R7 | **Fixed in parser 0.3.0** (branch `etl/el-ft-stoppages`, 2026-11-19): `ft_stoppages.apply_ft_stoppages()` overlays the stoppage model's unique answers on the parser's grouping (FT parent, trip and ordinary-trip ends; the and-one basket of a special foul gives no end). Offline over 786 cached games: 146 games change, 343 FTs change parent, 34 ends change (net -24), same-team repeats 173 -> 150, unresolved FTs 18 -> 7. Dead-ball FTs right after a made basket stay one possession rooted on the basket. **Limit:** the provider charges the fouling team a turnover on some special fouls while the other team has the ball (U 2026 5: three technicals and a flagrant; U 2026 68: one), the D31 shape; EuroLeague has no D31 rule, so those stay ends. **Reloaded 2026-11-19** (main 600af42): 155 changed games of 845 (E 2025 78, E 2026 28, U 2025 29, U 2026 20), load runs 102, 103 and 105-112, every loader check passed (run 104 was killed by the machine mid-run and replaced by 105-106; it stays `running` in the history). Afterwards 1,689 of 1,690 stored team-game possession counts equal the 0.3.0 replay; the other is E 2026 100, kept on 0.2.2 for its corrupt clocks. Games blocked by unresolved free throws 15 -> 6 |
| D42 | **Luck tags differ by page and by surface.** Team Ratings (web) tags "Shooting luck": own and opponents' 3PT plus the opponents' free throws. On/Off and Lineups (web and Shiny) still tag "3PT luck", threes only, because their readers return no free-throw counts. Shiny's Team Ratings (Tabs 3 and 9) has no luck tag; it reads the same readers, whose new columns it ignores. Their tags trigger only on a sign flip; Team Ratings also on luck of 80% of the Net (1.5 per 100 floor), until Lineups and On/Off get thresholds measured on their own samples. All three tabs show the same "▲ Unlucky" / "▼ Lucky" tag. Not a different meaning of one number: the free-throw part is missing where its counts are missing | R3 | Open, recorded 2026-11-20. Lineups and On/Off gain the free-throw part in phases 2 and 3 (spec `docs/superpowers/specs/2026-11-20-team-ratings-shooting-luck-design.md`); Shiny's part ends when it retires |
| D44 | **The OFF side does not cover every game of the season (row "OFF side"), in either league, and the two leagues differ.** Israeli: the season tables and `player_four_factors_by_game` pair a player with a lineup through `lineups_lookup` matched on (team, lineup) with no game or season key (`base0`), so in a game he was not on the roster for he gets OFF possessions only for lineups that also played in a game he was on the roster for. Part-season players cover a share of their team's possessions that depends on lineup recurrence, and changes whenever a game is re-run: Maccabi Tel-Aviv 2025-26 (2,963 possessions) had part-season players at 37-91%, full-season players at 100%. Between 2026-11-15 and 2026-11-22 player 2035 (Amit Ebo) moved by 9 OFF possessions in the per-game table and not the season table, failing `test-player-reader-paths-db.R` weekly for 2025-26. D23 is this deviation's symptom. EuroLeague: `062_player_four_factors_by_game.sql` and `009_consumers_read_the_fact.sql` join the roster on `game_id`, so OFF covers only the games a player is on the game roster for; deterministic, but a different definition | R7, R10 | Open (found 2026-11-29). Fix: build OFF from each team-season's possessions for every player on that team's season roster, both leagues; measure the change per season before applying |

Not deviations, though they look like one:

- **Gameflow and on/off disagree on about 3.5% of points.** Gameflow shows who
  was on the floor when each point was scored (R6: physical). On/off credits
  the lineup that drew the foul (R6: credit).
- **The two leagues label seasons differently.** A convention, held in one
  derived value.

---

## 6. Before you change anything

1. Find the term in section 3 or 4. If it is not there, add it before writing
   code, with one owner.
2. Find the owner. Change it there. If you are about to write the formula in a
   second file, stop: add a parameter to the owner (R1).
3. List the twins: the other reader, the other path, the other league, the
   Plumber route. Make the same change in each, or show why it is not needed
   (R4, R7).
4. Decide for each quantity whether it is an event or time, and group it
   accordingly (R6).
5. If rows of the result can be recombined, return the counts (R5).
6. Run the pins in section 7. Add one if the change created a twin.
7. If something must stay different, write it in section 5 the same day.

---

## 7. What holds this together

| Pin | Guards |
|---|---|
| `test-ft-credit-db.R` (nightly, live database) | Credit columns filled; each trip counted once; ON + OFF adds to the team; lineup day totals add to the team; no Israeli reader uses 0.44; Traditional TS% equals Four Factors TS%; **the two lineup readers agree** in five filter combinations |
| `test-game-types-db.R`, `test-season-teams-db.R` (nightly) | The generated catalogue copy equals the tables |
| `test-data-shape-db.R` (nightly) | The feed assumption behind "2PT Jumper" |
| `test-team-minutes-db.R` (nightly) | Team floor time: the owner equals the Traditional reader (to its one decimal), the clutch dashboard reader (exactly) and measured segment time; its per-game path equals its action-row path |
| `test-team-reader-paths-db.R` (nightly) | R10: the Traditional reader's per-game path equals its action-row path on every column, both sides, six filter sets; the two team views behind Tab 3's default state equal their dynamic readers |
| `test-player-reader-paths-db.R` (nightly) | R10 for the player tabs: `player_traditional_stats_mv` equals `get_player_traditional_from_games` on all 24 shared columns; `player_advanced_stats_mv` equals `four_factors_compute` and `four_factors_dashboard_compute` on all 37; `onoff_default_mv` equals `onoff_compute` on every value column for players with a real sample and within 0.03 on every percentile, with D19-D20 declared |
| `test-shared-definitions.R` | R1 as a ratchet: the R files that query the base action table directly are frozen at the D11/D17 list, which may only shrink; Tab 3 takes pace minutes and rank arrows from stored readers only; both `CLAUDE.md` files point here |
| `scripts/verify_ft_credit.R` | Migration gates that fail on an unexpected change |
| `test-svc-game-logs.R` | Game Logs: the service function `svc_game_logs()` (owner of the table: filters, per-game metrics, percentiles, header labels, rounding) returns what Shiny's Tab 4 / Tab 11 rendered when the goldens were recorded |
| `.github/workflows/catalogue-sync.yml` | Fails when the schedule holds a game type with no label |

Since 2026-11-14 the Shiny app (the fallback until the cut-over) has no
tests of its own: its helper, golden-replay and browser tests were removed,
and an R helper twin of a web rule (3PT luck, TS% trips, the player filter)
is pinned only on the web side. The pins above that call SQL are unchanged.

Pins that do not exist yet. Each is a twin without a test (R4):

- Israeli and EuroLeague readers return the same number for the same metric on
  a constructed game.
- `apply_local_lineup_filters()` (R) and `apply_lineup_local_filters()`
  (Plumber) agree.
- "Last N games" means the whole-season ranking on every surface that offers
  the control.
- No R file contains SQL that aggregates the base action table (would turn D11
  from a list into a failing test).
