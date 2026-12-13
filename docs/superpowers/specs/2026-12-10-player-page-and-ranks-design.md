# Player page, player search and table ranks -- design

Date: 2026-12-10. Branch: `react/player-page`. Status: design with the user's answers in, awaiting approval.

## Why

The user (2026-12-10) wants two things from player stats:

1. **To see quickly how a player ranks against the league.** Both ways round:
   reading down the table ("is 14 points a game good?") and looking up one
   player ("what is this player's profile?").
2. **More player stats.** The user pasted a full stats-site glossary (on-court
   percentages, percent of team, per 40, intervals, pace-adjusted, ratios,
   advanced stats, PER, win shares...). That is a later piece of work, in this
   order: (a) new raw counts from play-by-play (PF, PFD, BLA, dunks,
   technicals, flagrants, DQ, games started, double/triple doubles,
   plus-minus, W/L), (b) arithmetic on counts (per 40, intervals, ratios, PIR,
   EFF), (c) team and opponent totals while the player is on the floor
   (on-court %, OREB%/DREB%/AST%/STL%/BLK%), (d) model-based stats (PER, win
   shares, Oliver ratings). **Not in this design.** The player page built here
   is where those stats will show, so its layout must take more stat groups
   without a redesign.

The user also said: "I don't like the columns-only view" and wants to revisit
how stats are visualised after this first step. The page's first version uses
percentile bars; a better visual is a follow-up, not part of this design.

User's uses for Player Stats (2026-11-17): league leaders and team rotation
comparison.

## Goals

- A **Ranks** switch on the Player Stats table that writes each cell's league
  position under its value.
- A **player page**, one per person, showing that player's values and league
  percentile for every ranked stat, grouped.
- A **player search** that reaches the page without finding the player in the
  table.
- Clicking a player's name in the table opens their page with the table's
  current season, filters and mode.
- Both leagues (Israeli; EuroLeague and EuroCup), per shared-definitions rule 7.

## Non-goals

- New stats (see Why, item 2).
- Charts of a player's trend across seasons (the season table below is the
  multi-season view for now; richer visuals are the follow-up).
- A search in the navbar on every page (possible later).
- Height, weight or birth date beyond what the app already shows.

## Anti-goals (a failure even if it works)

- **No pop-ups or modals** (user, explicit). The player view is a page.
- **The page and the table must never disagree.** The same player, season,
  filters and mode give the same values and the same ranks in both. One rank
  computation, not two.
- **No copy of the filter controls.** The page uses the same filter sheet and
  mode switch components as Player Stats, reading the same URL keys.
- No re-derivation of any metric outside its owner (rule 1). Ranks are
  computed by the existing web rule, below.
- No naive per-player page caching that blows the 10 GB/month Fast Origin
  Transfer budget.

## Approaches considered

- **A. Card as a pop-up over the table**, built from rows already loaded.
  Instant and always consistent with the table. **Rejected by the user: no
  pop-ups**, and it cannot be reached by search alone.
- **B. Its own page per player** (chosen). Shareable link, reachable by
  search, the first piece of the player profile page in the backlog. Costs:
  the server must rebuild the ranking population for that season, and the
  page needs a transfer-budget check.
- **C. Card expanding inline under the table row.** Rejected: pushes the table
  down (user rule: minimal scrolling) and still not reachable by search.

## Decided

### Ranks in the table

- A **Ranks** on/off switch beside the column-view tabs (Main / Shooting / All).
  URL key `ranks=1`; off by default. Clear all leaves it as it is (like the
  column view).
- With it on, each ranked cell shows its **league position** under the value,
  as an ordinal ("4th"). Higher is better except TOV (lower is better), as the
  colours already do.
- **Who is ranked: the whole league, always** (user 2026-12-10, "league
  wide only"). `playerDisplay()` in `web/src/rules/playerStatsTable.ts` ranks
  every row of the context (season, game filters, mode) whose possessions
  clear `adaptiveBaseline()`, before the table is narrowed by player
  selection, minimum games, ineligibility or stat filters. **Change from
  today:** the team filter is applied in `playerPopulation()`
  (`playerStatsTable.ts`, called from `playerStatsRepo.ts`) *before* the
  ranking, so today the colours under a team filter compare only the chosen
  teams' players. The team filter moves after the ranking: it narrows the rows
  shown, never the ranked population. The heat colours change with it (league
  colours under a team filter) -- intended, one rank computation. Game filters
  (dates, opponent, home/away, clutch, game type, last N) still define the
  context, as today. Below the baseline: no rank, cell stays grey, no number.
- The position must be derived from the same ranking as the existing
  percentile (`percentRank` over the same values), so colour and number can
  never contradict. Ties share the better position (two players tied for 4th
  both show "4th"; my call). Note `percentRank` uses `indexOf`, so the
  position is derived from the sorted distinct values, not `indexOf` order.
- The position is "of N", N = ranked players for that stat; the page shows
  "4th of 152"; the table cell shows only "4th" (space), with N in the column
  header tooltip or table hint line.
- Multi-team TOTAL rows: **kept in the ranked population, as today** (user
  2026-12-10: a traded player counting twice or three times is "only a couple
  a season"). They get a position like any row; N includes them.

### The player page

- Route: `/[league]/players/[personId]`, query string = the Player Stats URL
  keys (season, dates, game type, opponent, clutch, mode `view`, etc.) so a
  link from the table carries the context.
- **Person key, Israeli:** `basket_player_registration.basket_person_id`
  (built by `etl/basket_person_ids.R`: the smallest Basket PlayerId of a
  person's linked registrations, one date of birth per person; covers 99.7% of
  possessions). It joins a season's play-by-play player through
  `(game_year, canonical_player_id)`. `docs/shared_definitions.md` row "Player
  identity" still says there is no cross-season person key: **update that row**
  (and add the person key's owner) as part of this work.
- **Person key, EuroLeague / EuroCup:** the provider player id
  (`euroleague.players`), stable across seasons. Builder verifies this on the
  data before relying on it.
- **Player with no person key** (the ~0.3% unlinked Israeli registrations): the
  page still works for that season, keyed by the season identity (builder picks
  the URL form, e.g. a prefixed season id); its season table has one row and
  says why the other seasons are missing.
- **Two sections** (user 2026-12-10: all seasons on the page, to compare
  them; layout "one row per season, like a career table"):
  1. **Season profile** (top): one season's percentile bars (see Body).
     Opens on the season in the URL; arriving without one, the latest season
     the person played. Selecting a row of the season table switches it.
  2. **By season** (below): one row per season the person played in that
     league, newest first, each value with its league position in that season
     ("21.0 96th"). Every season is ranked against **its own season's league**,
     by the same `playerDisplay()` run on that season's population. The table
     uses the same Main / Shooting / All column views as Player Stats. The
     selected season's row is marked.
- **Filters across seasons** (my call, proposed to the user twice, not
  objected to): the filters that mean the same in every season -- mode,
  clutch, home/away, game type, opponent, starters -- apply to every season.
  The season-scoped ones -- dates, last N, game-number range -- apply only to
  the season the link came from; that row carries a chip naming the filter,
  and the other seasons are whole-season. The row the link came from always
  equals the table the user clicked from. A team filter never changes ranks
  (league-wide) and is not applied on the page.
- **On/Off section** (user 2026-12-10: "first version"). For the selected
  season: the team's offensive, defensive and net rating per 100 possessions
  with the player on and off the floor, the net difference, and the Four
  Factors on/off differences, each with **the On/Off tab's own percentile**
  and its tags ("3PT luck", "small sample") where the tab shows them. The
  season table gets an "On/Off Net diff" column with its percentile.
  - **One owner per number:** values and percentiles come from the On/Off
    tab's readers as the tab calls them (`web/src/server/onoffRepo.ts`:
    `getOnOff()`, the season views `onoff_default_mv` /
    `euroleague.player_onoff_default_mv` on the fast path, `onoff_compute` /
    `four_factors_compute` and the EuroLeague equivalents under filters). No
    re-derivation, and On/Off percentiles are never mixed into the box-score
    bars: a separate, labelled section, ranked against On/Off's own population
    (its possession bar), which the section names.
  - **Filters:** the same cross-season rule. A filter the On/Off readers do
    not take (e.g. clutch, if they have none -- builder checks) hides the
    section's numbers with one line saying On/Off is not available under that
    filter; it never shows unfiltered numbers under a filtered heading.
  - Pin: the page's On/Off values for a player equal the On/Off tab's answer
    for the same query.
- **Cost:** a page reads one season population per season the person played
  (cached per season and data version, as the table's answer is). Check the
  latency on Preview for a player with every season.
- **Team:** a player who played for two teams in a season shows the
  multi-team TOTAL row as the headline, with its bars and positions (it is
  ranked, see above); each team's row with its own values and positions is
  available below or behind a switch (builder's control).
- **Header:** headshot, name (English; Hebrew as well for Israeli players),
  team(s) with logo, height and position where known, GP, minutes (per mode).
- **Body:** one percentile bar per ranked stat, grouped -- Scoring, Shooting,
  Playmaking, Rebounding, Defence (exact group membership: builder, from the
  stats in `PLAYER_LABELS`). Each bar: label, value in the current mode,
  percentile as the bar's length, "4th of 152" beside it. Unranked (below
  baseline): values shown, no bars, one line saying the player is below the
  ranking baseline and what the baseline is.
- The page has **the same filter sheet and mode switch** as Player Stats
  (shared components, same URL keys), and a link back to Player Stats with the
  same query.
- Mobile first, one layout per width (user rule): the page must read on a
  phone without horizontal scrolling.
- The group layout must accept more groups later (new stats, item 2 of Why).

### One rank computation, server and client

- The page's numbers come from the same answer as the table: the server reads
  the season population with the existing Player Stats reader
  (`playerStatsAnswer` / `web/src/server/playerStatsRepo.ts`, unchanged
  owners and signatures) and runs `playerDisplay()` on it, then picks the
  person's row(s). No new SQL for values or ranks.
- If the API gains a player-page answer, it goes on `/api/v1/[league]/...`
  and is listed in `web/src/server/apiCoverage.ts` (the inventory pin).

### Search

- A **"Find a player"** box at the top of Player Stats and on the player page.
- Matches any part of the name, case- and accent-insensitive; Hebrew too for
  Israeli players (names from `player_display_names_v`, the display-name owner,
  D27).
- Lists the selected season's players (name, team, logo); choosing one opens
  their page for that season. Keyboard accessible.
- Source: a small per-season list served by the app (cached by data version,
  like the existing reference lists), not the whole stats population.

### Transfer budget

- Measure the page's transfer per load on the Preview before merging, and
  pick a cache policy that keeps a month of realistic use well inside the
  10 GB Fast Origin Transfer budget (`web/CLAUDE.md`). Report the number.

- **Grants:** if `app_readonly` cannot read `basket_player_registration`
  (it is not in `sql/security/`), read the person key through a view that is
  granted, or add the grant to the security files and re-apply (check both
  leagues afterwards, per the re-apply trap).

## Left to the builder

- Component structure, file names, how the server picks the person's rows.
- Tie display, exact header/hint wording for "of N".
- Group membership and order of stats on the page.
- The URL form for unlinked players.
- The multi-team control on the page.
- Search ranking of matches.
- Tests: a pin that the page's value and rank for a player equal the table's
  for the same query (rule 4: no twin without a pin); the e2e live checks
  required by `web/CLAUDE.md` before merge.

## Process constraints

- Read `web/CLAUDE.md` first: feature branch -> Preview + live checks -> merge
  only on the user's explicit "deploy".
- Shared definitions: add rows for "Player league rank" (owner
  `playerDisplay()`), "Person key" and the player page; update "Player
  identity".
