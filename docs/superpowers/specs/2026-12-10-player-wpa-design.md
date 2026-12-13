# Player WPA (win probability added) in Gameflow: design

Date: 2026-12-10. Status: draft, awaiting the user's approval.
Spike: `scratchpad/wpa_spike_466/wpa.R` (game 466, R, untracked). Memory: `project-player-wpa-spike`.

## Intent

When the user opens a game, Gameflow should say **who won it**: which players moved their team's win chance the most, and the single top player of the game. Run WPA (already live) answers *when* the game turned. Player WPA answers *who* turned it.

The user expects to keep changing the credit rules after launch ("I believe we will keep tweaking it"). The build should make a rule change cheap: one SQL file, one apply script, and no grant re-apply.

## Goals

- Every player in a game gets a WPA: the sum of the win-chance swings of the plays credited to them, in percentage points from their own team's side.
- Gameflow shows:
  - a **ranked list** of the game's players by WPA;
  - a **"Top player"** headline.
- Both leagues (rule 7), every game that has win probabilities (the same games `game_win_probability()` covers).
- The Ask chat's `gameflow` tool returns the same numbers. It reads them and never recomputes them.

## Non-goals

- Season totals, leaderboards and a player rating. The contract's objection to player WPA, that it is "noisier than plain RAPM", is about a *rating*. This is a one-game description, and the contract row will say so. A season sum is possible later (see Approaches) but is not built now.
- Changing the win-probability model or its fit.
- Splitting off assists (the spike leaves them with the scorer).
  **Changed 2026-12-11 (user: "Third seems fair"):** an assisted made shot gives
  the passer a third of its swing; assists on free-throw trips are not split.

## Anti-goals (a failure even if it works)

- **A second copy of the win-probability formula.** Today it lives once, inline in `game_win_probability()`. It must stay in one place.
- **Credits that do not add up.** Within a game, each team's player credits plus its unassigned lines must equal its whole-game swing, from 50% at tip-off to 1 or 0 at the end. A total the user cannot reconcile is worse than no total.
- **Numbers recomputed in TypeScript.** The web app ranks and displays, nothing more.

## Approaches (user picked 1, 2026-12-10)

1. **SQL owner (picked).** New SQL functions next to `game_win_probability()` compute the per-play swings and the credit; the web app reads one row per player. One owner, and both leagues from one body. A season total is a sum. Cost: every rule change is a SQL apply.
2. **TypeScript credit logic.** Port the formula to `web/src/rules/` and pin it to SQL with a live check. Fastest to tweak, but it makes a twin of the formula, and a season total would mean computing every game in the web app.
3. **Split.** SQL returns the win chance before and after each play, and TypeScript assigns the credit. The formula keeps one owner, but the credit rules (which are part of what the number means) would live outside the database.

The user chose 1 knowing rules will change. The design below keeps the function signatures fixed, so a tweak is `CREATE OR REPLACE` (no DROP, so `app_readonly` keeps EXECUTE and needs no security re-apply).

## Credit rules (decided with the user; the spike implements all but the last)

Each play's swing is the change in the win chance across it:

- **Per-play win chance.** Use the active fit (`win_prob_model`, fit_id 9 today). The state is score, seconds left, and who has the ball. A loose ball after a miss takes the offensive-rebound weighting described below.
- **Actor credit.** The swing goes to the player who did the play, from their team's side; the opponent gets the mirror swing.
- **Partners** take the opponent's side of the play:
  - a steal shares the turnover's swing;
  - a block shares the shot's;
  - the fouled player shares the foul's.
- **Loose ball after a miss.** Its value is weighted at the league offensive-rebound rate. The spike used the Israeli counts: R_FG = 6654/21381 = 0.311 after a missed shot, R_FT = 156/1172 = 0.133 after a missed last free throw. So the rebound itself earns the gap between the weighted value and the possession it settles.
- **Baskets allowed with no defender on record** (user 2026-12-10, "let's try #2"): the opponent's side of the swing is split equally among the five defenders on the floor. "On the floor" means the **credited** defensive lineup of that play (rule 6: events follow credit).
- **Not credited to any player:**
  - *clock*: time running between plays, mostly while a team leads;
  - *period start*: the ball reset at a jump ball or period start;
  - *team plays*: plays whose actor has no player id (team rebounds, team turnovers, shot-clock violations).

  These are shown as unassigned lines so the team's total reconciles.

**Overtime.** The state matches `win_prob_states()`: seconds left in regulation, or in the current overtime period. The spike covered regulation only.

## Design

### SQL (owner)

Three changes, in one migration (`sql/migrations/2026-12-xx_player_wpa.sql`, applied by `scripts/apply_player_wpa.R`, dry run by default):

1. **Extract the formula.** Add `basketball_test.win_prob_value(margin, ball, seconds_left, neutral, ...)`, a scalar that applies the active fit. `game_win_probability()` then calls it instead of carrying the expression inline (`CREATE OR REPLACE`, same output). Before and after, every row of every game in both leagues must be identical. That proof is required before anything else uses the scalar (no twin without a pin).
2. **`basketball_test.player_wpa_plays(p_league text, p_game_id integer)`.** One row per credit:
   - columns: play id/order, period, seconds left, team, player id (NULL for unassigned), line (`player` / `clock` / `period_start` / `team`), play kind (`made 3`, `missed FT`, `steal`, `basket allowed (share)`, ...), and the swing, from the credited team's side;
   - this is the owner of the credit rules.
   - **Israeli source:** `df_pts_poss_lineups_longer_mv` (actions, `parent_action_id` links steal/block/foul-drawn to their play, credited lineups).
   - **EuroLeague source:** `euroleague.action_team_context_actions` (`action_player_id`, `play_type`, `parent_play_type`). Partner links there may have to come from event order rather than a parent id. The builder must establish this and report it.
3. **`basketball_test.player_wpa(p_league text, p_game_id integer)`.** One row per player and per unassigned line per team:
   - columns: team, player id, WPA total, and the two largest-magnitude play kinds with their sums, for the tooltip (as the spike printed: "offensive rebounds +26.6; missed FTs −17.5");
   - Gameflow reads this one.

Both are `LANGUAGE sql STABLE`, with `SET plan_cache_mode = force_custom_plan`. They are added to the `app_readonly` EXECUTE allowlist (`sql/security/enable_readonly_rls.sql`, `audit_app_access.sql`), so the first apply needs one security re-apply. Later tweaks do not.

**Speed.** One game per call, on a Gameflow request. Target: under 300 ms on a warm database for a full overtime game, in both leagues. Time it on the slowest game of a full season, not on game 466.

### Web (consumer)

- `winProbRepo.ts` (or a sibling `playerWpaRepo.ts`) reads `player_wpa()` alongside `game_win_probability()`.
- `gameflowSummary()` adds `wpa` (and its two-line breakdown) to each `players` entry, plus the unassigned lines per team. No arithmetic beyond ×100 and rounding for display.
- **The display, as I propose it** (a sketch; the look is settled on screenshots once it runs):

  ```
  Top player: Oturu (Hapoel) +47 win %        <- headline, above the runs
  ────────────────────────────────────────
  Win % added               Hapoel    Ness Ziona
  Oturu        H  +47.0   offensive rebounds +26.6; missed FTs −17.5
  Gillespie    N  +39.2   ...
  Bryant       H  +20.6   threes +12.1, +9.5
  ...
  Bar Timor    H  −21.5
  Not credited to a player: clock H +x / N −x; period starts ...; team plays ...
  ```

  - One list with both teams, ranked by WPA, each row marked with its team colour.
  - The breakdown shows on hover or tap.
  - Units are percentage points of win chance, shown as `+47.0`; the header says "Win % added".
- **Ask chat:** the `gameflow` tool payload carries the same `players[].wpa`, so the chat can answer "who won this game".

### Contract

`docs/shared_definitions.md`:

- Rewrite the WPA row. Its line "Not credited to players … no player WPA total exists" becomes a **Player WPA** row that states:
  - the credit rules above;
  - who owns what: `win_prob_value()` the formula, `player_wpa_plays()` the credit, `player_wpa()` the per-player sums;
  - that it describes one game and is not a rating.
- Update the Win probability row: the formula's owner is now `win_prob_value()`.

### Checks (each must be able to fail)

- **Refactor identity** (once, before the rest): `game_win_probability()` gives the same output before and after the extraction, for every game of every season in both leagues.
- **Zero-sum** (nightly DB test, `test-player-wpa-db.R`, current season nightly, all seasons weekly):
  - for every game and team, the credits (players and unassigned lines) sum to that team's final 1 or 0 minus 0.5, to 1e-9;
  - each play's two sides sum to zero.
- **Agreement with the possession rows:** at each possession start, the per-play win chance equals `game_win_probability()`'s row for that possession.
- **Oracle:** on game 466, before the five-way defender split, the per-player totals match the spike (Oturu +47.0, Bryant +20.6, Bar Timor −21.5, Gillespie +39.2), within 0.1.
- **Live smoke** (`web/e2e/live-smoke.spec.ts`, both leagues): the Gameflow API's player WPA plus its unassigned lines equals each team's whole-game swing.

## Decided by the user

- Approach 1 (SQL owner).
- Actor credit per play, with the partner and offensive-rebound rules above.
- Baskets allowed are split among the five defenders.
- The clock stays unassigned.
- Shown as a ranked list plus a "Top player" headline in Gameflow, per game.
  **Changed 2026-12-10 (user: the list box crowded the page):** the list became a
  WPA column in the chart's player gutter whose header ranks each team's rows
  (usual order first); the value and its largest parts sit in the player's card.
  **2026-12-11 (user: "its own tab under Gameflow"):** the ranked list returned as
  a "Win % added" view next to the chart, on every width; the column stays.

## My calls (the user can overrule)

- **Top player** = the highest WPA in the game, from either team. A player on the losing side can be top (Gillespie +39.2 would be second on game 466). The defining run, by contrast, is always the winner's; say if Top player should follow it.
- One list with both teams, rather than two lists side by side.
- The unassigned lines are shown in a footer, so the totals reconcile.
- The R_FG and R_FT rates are one value for both leagues, written into the function. They are not refitted per league until the numbers show a reason.
- One branch `react/player-wpa` off origin/main holds the migration, the apply script, the contract, the DB test and the web change. The migration is additive and is applied before the Preview checks, since Preview reads the production database.

## Left to the builder

- EuroLeague partner linking (steal, block, foul drawn), and how unlinked partners fall back (to the team line).
- The exact columns and play-kind labels.
- Where the list sits on the Gameflow page and on phone (minimal scrolling: the headline must be on screen with the chart).
- The fixtures and the test layout.
