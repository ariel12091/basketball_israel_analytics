# Player rating in Player Stats: PIR, Value and Leverage value

Agreed with the user on 2026-12-25. Follows the PIR-replacement study of
2026-12-24 (Israeli 2025-26, 221 games; reference code in
`2026-12-25-player-rating-reference/`).

## Intent

PIR, the box-score rating used by the EuroLeague and widely quoted in Israel,
is a poor guide to who actually decided a game: a missed 3 costs the same as
a missed lay-up, a turnover that hands over a fast break costs the same as one
out of bounds, and nothing in it knows the score or the clock. The user wants
a better rating "for finding the best player in the game, in the round (GN)
and for the season", shown **next to PIR so the two can be compared**, in
**Player Stats** (user, 2026-12-25).

Which version answers which question (user, 2026-12-25):

- **Game and round: Leverage value** (the study's "C half").
- **Season: Value per possession** (the study's "A per 100"; Player Stats'
  "Per 60 Possessions" mode gives the same ranking).

Player Stats already reaches all three: the season is its default, a round is
one game-number range (`min_gn = max_gn`), a game is one date plus the team.

## Goals

- Three new columns in Player Stats, both leagues (Israeli, EuroLeague,
  EuroCup): **PIR**, **Value** (A), **Leverage value** (C half).
- They obey every Player Stats filter, **clutch included** (user: "it can be
  calculated for clutch"), and every mode (Totals, Per Game, Per 60
  Possessions, Per 30 Minutes), like any other counted stat.
- One owner each in SQL; `docs/shared_definitions.md` rows for all three.

## Non-goals

- No Gameflow, Home, player-page or new round page (user chose Player Stats).
- No change to WPA or the win-probability model.
- No per-100 mode; Per 60 Possessions ranks the same.
- No refit of the usage-credit size (0.18) per league or season in this work.

## Anti-goals

- A rating that disagrees with itself across paths: the season fast path,
  the filtered path and both clutch paths must return the same numbers for
  the same games (rule 10).
- A table that silently goes stale when the win-probability fit changes.
- A second implementation of the play walk: Value and Leverage value come from
  the same walk and credit rules as player WPA (`player_wpa_plays`).

## Definitions (the contract rows to add)

**PIR** (EuroLeague's Performance Index Rating), from play-by-play only:
`PTS + REB + AST + STL + BLK + FD - missed FG - missed FT - TOV - BLKA - PF`.
FD = fouls drawn (`foul-drawn` actions), BLKA = the player's shots that were
blocked (`shot` with `made = 'blocked'`), PF = every foul the player committed
(`foul` actions, any type). Reference: `run_season.R` in the reference folder
(Israeli action types; EuroLeague's provider codes map to the same parts, the
mapping is the builder's, and check 4 tests it against the official PIR).

**Play value.** For every play, the change in
`V = margin + b x ball + v x ball x after_steal` from the state before it to
the state after it, in points, from the play's team's side. `b` and `v` are
the active win-probability fit's ball value and steal value (fit 10: 0.560,
0.175); `ball` is +1/-1/loose as in `wpa_state_value`. V is the numerator of
the win-probability formula, so it moves with the same states and the same
fit.

**Credit.** As player WPA credits a play (`player_wpa_plays`): the actor gets
the play's value times (1 - assist share), the assister the assist share
(1/3), the partner (stealer, blocker, fouled player...) minus the play's value
from the actor's side. **No five-way defensive share** (the study dropped it,
user 2026-12-24): rows whose kind starts with `opponent ` are not counted.

**Leverage.** `L` = the slope of the win-probability curve at the state before
the play: `phi(z) / (sigma x sqrt((t + c) / 2400))` (reference:
`plays_steal.sql`, column `lev`). Leverage value credits each play's value
times `sqrt(L) / N`, where N makes the |credit|-weighted mean weight 1 over the
league-season: `N = sum(|credit| x sqrt(L)) / sum(|credit|)`, summed over every
credit row (actor, assister and partner rows alike), as the study's `wnorm` in
`analyze.R` did.

**Centring.** Value and Leverage value subtract `k x poss_on_floor`, where
`k` = the league-season's total credit per possession on the floor (so the
league average is 0; study: 0.065 for Value, 0.065 for Leverage value).

**Usage credit** (two-way, user 2026-12-24). Each player gets
`0.18 x (used - u x poss_on_floor)`, `used` = his shots + turnovers + the
first free throw of each personal or unsportsmanlike trip, `u` = the
league-season's used possessions per possession on the floor (study 0.229).
It sums to zero over the league. The same credit is added to both ratings,
unweighted. 0.18 = 0.75 points a game for a team's top-usage regular, from the
star-off-the-floor test; a constant here, not refitted.

Order: raw credit -> centring (k from raw credit) -> usage credit.

## Approaches considered

1. **Extend the existing per-game tables (chosen, user 2026-12-25).** Both
   leagues already keep three levels that Player Stats reads; the new counts
   go into each, and the readers sum them as they sum points.
2. A new per-game table of ratings only. Rejected by the user: the existing
   tables already serve every filter and both clutch paths.
3. Compute on request from `player_wpa_plays`: ~220 games x 180-550 ms per
   season load, too slow.
4. Season-only stored values: no game or round view.

## Design

### Stored counts (league-season constants are NOT stored)

Stored per row are only counts that do not depend on the league-season
average, so a new game never rewrites old rows:

| Column | Meaning |
|---|---|
| `pf`, `fd`, `blka` | the three PIR parts the tables lack today |
| `used_poss` | used possessions (usage credit) |
| `val_raw` | sum of the player's play-value credit |
| `lev_raw` | sum of credit x sqrt(L) (Leverage value before N) |
| `lev_abs_w`, `val_abs` | sum of abs(credit) x sqrt(L) and of abs(credit) over the player's credit rows, for N |

| Table (both leagues) | Read by | Gains |
|---|---|---|
| `player_traditional_by_game` | season and filtered path | all columns above |
| `default_clutch_player_totals_by_game` | the standard clutch window | the same, counted inside the window |
| `player_stats_actions_by_game` (one row per action and team) | a custom clutch window | per row: `pf`, `fd`, `blka`, `used_poss`, and the action player's `val_raw`, `lev_raw`, `lev_abs_w`, `val_abs` |

Each credit lands on the row of the credited player's own action (the
assister on the assist row, the stealer on the steal row...), so the custom
clutch window keeps the credits of the plays inside it. A credit with no
action row of its own is the builder's to place; it must not be dropped (the
pin below catches that).

### Readers

`get_player_traditional_from_games`, `_dynamic`, `_custom_clutch` (Israeli)
and `euroleague.get_player_traditional_pergame`, `_standard_clutch`,
`_custom_clutch` return three more columns, `pir`, `value`, `lev_value`,
computed last from the summed counts:

- `pir` from the box-score sums;
- `k`, `u` and `N` from the **league-season under the same clutch setting**
  (none, standard, or the custom window), **ignoring every other filter**
  (team, opponent, dates, GN, last N, home/away, outcome): an average player
  is 0 whatever the table is cut to. One extra aggregate over the season's
  rows of the same table;
- `value = val_raw - k_val x poss_on_floor + 0.18 x (used_poss - u x poss_on_floor)`;
- `lev_value = lev_raw / N - k_lev x poss_on_floor + 0.18 x (used_poss - u x poss_on_floor)`.

New columns go at the end (DROP + CREATE; security re-apply after). The
season fast path (`player_traditional_stats_mv`) gains the same three
columns from the per-game table, or Player Stats takes the filtered path when
it needs them; the builder picks, under rule 10 and the pin below.

### Where the play values come from

A function `player_rating_plays(league, game_ids)` built from the live
`player_wpa_plays` body by exact edits (as the study did): same walk, same
credits, returning per player and action `val`, `lev`, and the action id; no
defensive share. The refresh functions of the three tables call it. Reference:
`plays_steal.sql` (study version; it used a fixed 0.21 steal bonus, the live
function reads `steal_value` from the active fit).

### Refreshes

- **Israeli:** ETL Phase 4 already refreshes the three tables per game
  (`refresh_player_traditional_by_game_for_games`,
  `refresh_default_clutch_player_totals_for_games`,
  `refresh_player_stats_actions_for_games`); they gain the columns. Each game
  stays well inside the 2-minute ETL statement limit (one walk ~180 ms).
- **EuroLeague:** the same in the load's refreshes (migration numbered after
  the last in `euroleague/sql/`).
- **A new win-probability fit** changes `val_raw`, `lev_raw`, `lev_abs_w`,
  `val_abs` for every game. `scripts/fit_win_probability.R --write` runs the
  rating refresh for every game of both leagues after storing the fit, one
  season per transaction (never all seasons in one: 2026-12-23 incident), and
  the data versions are advanced after. Heavy: the user is told first.

### Web

- `web/src/rules/playerStatsTable.ts`: three columns, scaled by mode like
  counts (Per Game, Per 60 Possessions, Per 30 Minutes), one decimal; in the
  Main and All views, after usage. Column explanations in the existing
  tooltip catalogue. The multi-team TOTAL row sums them like counts.
- Nothing else reads the formulas; the API serves the new columns as-is.
- Shiny's Tab 5 shows only the columns it lists; low priority (retiring).

### Checks (each must be able to fail)

1. **Twin pins:** for the current season's games, `player_traditional_by_game`
   equals the sum of `player_stats_actions_by_game` rows per player for every
   new column; `default_clutch_player_totals_by_game` equals the sum of the
   action rows inside the standard window. Catches a dropped credit.
2. **Paths agree:** each reader's season result with the standard clutch
   filter equals the custom-clutch reader with the standard window (as
   `test-team-reader-paths-db.R` does for teams).
3. **Same walk as WPA:** for every current-season game, `player_rating_plays`
   returns exactly the credit rows of `player_wpa_plays` (same action, player
   and kind) minus the `opponent ` rows. Catches the two walks drifting.
4. **PIR against the official box score:** EuroLeague publishes PIR; for a
   sample of games the play-by-play PIR matches it or the differences are
   listed and explained.
5. **Centring:** over the league-season, Value and Leverage value sum to 0
   (within rounding) under no filter and under the standard clutch filter.
6. Timing: the season and filtered paths stay within today's time plus the
   one extra aggregate; measured on a full season (2025-26), both leagues.

## Left to the builder

- Column labels and tooltip text (my proposal: "PIR", "Value", "Lev. value";
  name metrics by what they record).
- EuroLeague's mapping of PIR parts and of the used-possession free throw
  (its free-throw stoppage model, D41) to its action codes.
- How to place a credit with no action row of its own (check 1 decides
  whether any are lost).
- Fast-path MV columns vs routing to the filtered path.
- The migration order with the security re-apply and the data versions.
