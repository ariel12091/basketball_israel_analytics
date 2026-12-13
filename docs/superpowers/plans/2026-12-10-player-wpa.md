# Player WPA Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Gameflow shows each player's win probability added (WPA) for the game: a ranked list and a "Top player" headline. The numbers come from SQL owners and cover both leagues.

**Architecture:**
- The win-probability formula moves out of `game_win_probability()` into one pure SQL function. A new `player_wpa_plays()` walks a game's plays, prices each one with that function and credits the swing (the owner of the credit rules). `player_wpa()` sums the credits per player.
- The web app reads `player_wpa()` next to `game_win_probability()` (fail-soft, as today), adds the result to `gameflowSummary().players`, and renders the list and the headline.

**Tech Stack:** PostgreSQL (Supabase, `LANGUAGE sql` functions), R (DBI/RPostgres apply script and testthat DB tests), Next.js/TypeScript (`web/`), Vitest, Playwright live smoke.

**Spec:** `docs/superpowers/specs/2026-12-10-player-wpa-design.md`

## Global Constraints

- `docs/shared_definitions.md` is normative. Rule 1 (the database computes), rule 4 (no twin without a pin), rule 6 (events follow credit) and rule 7 (both leagues, one meaning) apply.
- The function signatures never change after the first apply. Later tweaks are `CREATE OR REPLACE`, so `app_readonly` keeps EXECUTE. Only the first apply needs `scripts/apply_db_security.R` with `CONFIRM_DB_SECURITY_APPLY=1`.
- The functions are `LANGUAGE sql STABLE` (the pure formula is `IMMUTABLE`), with `SET plan_cache_mode = force_custom_plan` on the table-reading ones. Schema: `basketball_test`.
- Units: the SQL returns a fraction (0.47). The web shows percentage points to one decimal with a sign (`+47.0`), under the header "Win % added".
- Constants: R_FG = 6654/21381 and R_FT = 156/1172, one value for both leagues, written in `player_wpa_plays()`.
- Per-game call time: under 300 ms warm for the slowest overtime game of a full season, in each league.
- Branch: `react/player-wpa` off `origin/main`. **The shared checkout is on another session's branch**: work as `feedback-work-beside-another-session` says (scratch copy plus temp index) or ask the user first. No extra worktree without asking.
- The C: drive is about 100% full: no local `next build`. Use `tsc`, Vitest and the Preview.
- Applying to the production database (`CONFIRM_PLAYER_WPA=1`, the security re-apply) and merging to main each need the user's explicit go-ahead.

## Review Focus

1. **Overtime games.** The spike covered regulation only. Seconds left must follow `win_prob_states()` (each OT period counts 300 → 0), and the possession-agreement check must hold in OT. Test it on an OT game in Task 2.
2. **A play with no lineup row on the defence side** (the 14 Israeli games whose play-by-play does not add up, truncated feeds). The opponent side's credit must go to the team line, not vanish. Zero-sum still holds; Task 2 test.
3. **A game with no active fit, or no states.** `player_wpa()` returns no rows. The web shows no list and no headline, and never an error or a column of zeros. Task 5 test.
4. **EuroLeague steal, block or foul-drawn rows that can't be linked to their play.** They fall back to the five-way split, and Task 3 counts them. Expected: a linked share above 95% of steals.
5. **A player with floor time but no credited play.** They appear with 0.0 only if they got a five-way share; otherwise they are absent from the list, not shown as 0.0. Task 5 test.

## Decision to confirm with the user before Task 2 (meaning, not code)

The spec says to split **baskets allowed** among the five defenders. In the spike, though, the team line was **every opponent side that had no partner**:
- made and missed shots with no block;
- free throws;
- the other side of an offensive rebound;
- turnovers with no steal.

If only baskets allowed are split, defenders are charged for makes but never credited for misses they forced, and the team line stays large and positive. This plan therefore splits **every partnerless opponent side** among the five on the floor. Plays with no actor (team rebounds and turnovers) and period starts stay on the team line. The spec is updated to say so in Task 4.

---

### Task 1: One owner for the win-probability formula

**Files:**
- Create: `sql/migrations/2026-12-10_player_wpa.sql` (part A; later tasks append)
- Create: `scripts/apply_player_wpa.R` (modelled on `scripts/apply_win_probability.R`: dry run by default, one transaction, gates, `CONFIRM_PLAYER_WPA=1` to commit, port 5432 from `etl/.Renviron`)
- Commit: the spec `docs/superpowers/specs/2026-12-10-player-wpa-design.md` and this plan

**Interfaces:**
- Produces:
  - `basketball_test.win_prob_value(m basketball_test.win_prob_model, p_margin float8, p_ball int, p_seconds_left float8, p_mu float8) RETURNS float8`. It is IMMUTABLE and pure: `0.5 * erfc(-z / sqrt(2))`, where `z = (margin + m.ball_value * ball + mu * t / 2400) / (m.sigma * sqrt((t + m.c_seconds) / 2400))`. `ball` is +1 home, −1 away, 0 nobody.
  - `basketball_test.win_prob_mu(m basketball_test.win_prob_model, p_league text, p_neutral bool, p_home_net numeric, p_home_poss numeric, p_away_net numeric, p_away_poss numeric, p_home_games int, p_away_games int) RETURNS float8`. Same IMMUTABLE, pure style; it holds the home-advantage and rating term exactly as `game_win_probability()` writes it today.
  - `game_win_probability()`: same signature and columns. Its body calls the two functions; the opening possession and the final row keep today's handling.

- [ ] **Step 1:** Create branch `react/player-wpa` from `origin/main` (see Global Constraints) and commit the spec and plan.
- [ ] **Step 2: Gate (write first).** In `apply_player_wpa.R`, gate 1 does this inside the transaction:
  - before replacing anything, saves `game_win_probability(league, g)` for every game of every season in both leagues (`'il'`, then `'euro'`) into a temp table;
  - after applying part A, compares the same calls;
  - requires 0 differing rows (`IS DISTINCT FROM` on every column; `home_win_probability` compared with `abs(diff) > 1e-12`), and prints the row count compared.
- [ ] **Step 3:** Run the dry run without part A written yet (an empty file). Expected: gate 1 passes trivially, and the row count is printed. This proves the gate runs.
- [ ] **Step 4:** Write part A: the two functions plus `CREATE OR REPLACE` of `game_win_probability()`. Do not copy the formula: move it, and diff the new body against the v3 migration's to show only the call sites changed.
- [ ] **Step 5:** Dry run. Expected: `gate 1 ok: <n> rows identical`, then ROLLBACK.
- [ ] **Step 6:** Commit: `sql: win_prob_value()/win_prob_mu() own the win-probability formula`.

### Task 2: `player_wpa_plays()`, Israeli

**Files:**
- Modify: `sql/migrations/2026-12-10_player_wpa.sql` (part B)
- Modify: `scripts/apply_player_wpa.R` (gates 2–5)
- Reference, do not copy: `scratchpad/wpa_spike_466/wpa.R`, which is the algorithm

**Interfaces:**
- Consumes: `win_prob_value()`, `win_prob_mu()`, `win_prob_states()` (first row per game: the mu inputs).
- Produces: `basketball_test.player_wpa_plays(p_league text, p_game_id integer) RETURNS TABLE (seq integer, action_id bigint, period integer, seconds_left numeric, team_id integer, player_id integer, line text, kind text, wpa float8)`.
  - `line` is one of `'player' | 'clock' | 'period_start' | 'team'`.
  - `wpa` is from `team_id`'s side.
  - `clock` rows carry the home team's id, and a mirrored row for the away team.

**Algorithm** (the spike's, which the signature does not determine):
- Order plays by `(coalesce(parent_action_id, id), id)`, deduped by id: offense rows plus rows with a null `type_lineup`, from `df_pts_poss_lineups_longer_mv`.
- Carry the state: score, ball (home/away/nobody/loose), seconds left (per `win_prob_states()`, OT = 300 per period).
- A loose ball is worth `R × V(offence keeps it) + (1 − R) × V(defence gets it)`. Use R_FG after a missed or blocked shot, and R_FT after a missed last free throw of a trip.
- Each play:
  - the clock row is `V(before, t) − V(before, t_prev)`;
  - then the play row is `V(after) − V(before)` for the actor's team, and the mirrored value for the other side.
- Other side:
  - the partner player when there is one (steal → turnover, block → shot, foul-drawn → foul, linked by `parent_action_id`);
  - otherwise split in five equal rows, one per player of that side's **credited** lineup on the play (the `type_lineup = 'defense'` row's `credit_lineup_hash` → `lineups_lookup`);
  - otherwise (no lineup) one `team` row.
- A play with no actor player puts its actor side on the `team` line.
- A period change settles the clock to the period end, and the ball reset is a `period_start` row.

- [ ] **Step 1: Gates (write first)** in `apply_player_wpa.R`, for every Israeli game of the current season (all seasons with `WPA_SCOPE=full`):
  - gate 2, **zero-sum**: per game and team, `sum(wpa)` equals `(won ? 1 : 0) − 0.5` within 1e-9;
  - gate 3, **pair sum**: for each `seq`, the two sides sum to 0 within 1e-12;
  - gate 4, **possession agreement**: the state value priced at each possession's first play equals `game_win_probability()`'s row for that possession within 1e-9;
  - gate 5, **oracle**, game 466:
    - per player, the sum of `wpa` over rows whose `kind` is not a five-way share is Oturu +0.470, Bryant +0.206, Bar Timor −0.215 and Gillespie +0.392, within 0.001;
    - per team, five-way shares plus the `team` line equal the spike's team line, Hapoel −0.329 and Ness Ziona −0.893, within 0.001. The spike dropped its period-start rows (team NA) from these totals, so `period_start` is excluded here too;
  - gate 6, **OT**: on the latest Israeli overtime game, gates 2–4 hold;
  - gate 7, **time**: the slowest game of the season answers in under 300 ms (median of 3).
- [ ] **Step 2:** Dry run with part B absent. Expected: the gates fail with "function player_wpa_plays does not exist".
- [ ] **Step 3:** Confirm the "Decision to confirm" above with the user, then write part B for `p_league = 'il'`. For `'euro'`, return no rows until Task 3.
- [ ] **Step 4:** Dry run. Expected: gates 1–7 ok. If gate 5 misses, print the per-player diff against `scratchpad/wpa_spike_466/cr466.rds` totals.
- [ ] **Step 5:** Commit: `sql: player_wpa_plays() credits each play's win-chance swing (Israeli)`.

### Task 3: `player_wpa_plays()`, EuroLeague

**Files:**
- Modify: `sql/migrations/2026-12-10_player_wpa.sql`
- Modify: `scripts/apply_player_wpa.R`

**Interfaces:**
- Consumes and produces: same as Task 2. The `'euro'` branch reads `euroleague.action_team_context_actions` (`action_player_id`, `play_type`, `parent_play_type`, `source_event_order`, `credit_own_lineup` and the lineup arrays). Seconds follow `win_prob_states()`'s EuroLeague expression.

- [ ] **Step 1: Investigate and report** before writing: how a steal, a block and a foul-drawn row point at their play, by parent field or by adjacency in `source_event_order`. Show 3 examples each from one game, and the share of each kind that links. Report it to the user.
- [ ] **Step 2: Gates** 2–4 and 6–7 for `'euro'`: the current EuroLeague and EuroCup seasons. Add gate 8, which prints the linked share per partner kind and fails if steals link below 95%.
- [ ] **Step 3:** Dry run. Expected: the `'euro'` gates fail (no rows).
- [ ] **Step 4:** Write the `'euro'` branch, reusing the Israeli pricing and credit steps (one body: the league picks only the source CTE).
- [ ] **Step 5:** Dry run. Expected: all gates ok in both leagues.
- [ ] **Step 6:** Commit: `sql: player_wpa_plays() covers EuroLeague and EuroCup`.

### Task 4: `player_wpa()`, grants, contract, nightly pin, apply

**Files:**
- Modify: `sql/migrations/2026-12-10_player_wpa.sql` (part C)
- Modify: `sql/security/enable_readonly_rls.sql` and `sql/security/audit_app_access.sql`: add `'win_prob_value'`, `'win_prob_mu'`, `'player_wpa_plays'` and `'player_wpa'` beside the win-probability entries
- Modify: `docs/shared_definitions.md`, as follows:
  - rewrite the "Win probability added, WPA" row (players are now credited);
  - add a "Player WPA" row with the credit rules, the owners and "a one-game description, not a rating";
  - in the Win probability row, make the formula's owner `win_prob_value()` / `win_prob_mu()`.
- Modify: `docs/superpowers/specs/2026-12-10-player-wpa-design.md` (the partnerless-side split)
- Create: `app/tests/testthat/test-player-wpa-db.R`

**Interfaces:**
- Produces: `basketball_test.player_wpa(p_league text, p_game_id integer) RETURNS TABLE (team_id integer, player_id integer, line text, wpa float8, kind1 text, wpa1 float8, kind2 text, wpa2 float8)`.
  - It returns one row per (team, player) for `line = 'player'`, and one row per (team, line) for the other lines.
  - `kind1` and `kind2` are the two kinds with the largest absolute sums (NULL when absent).
  - Ordered by `wpa DESC`.

- [ ] **Step 1: Write the test** `test-player-wpa-db.R`, gated as `test-ft-credit-db.R` is (`RUN_DB_TESTS`, `db_test_connect`, looping over `db_test_seasons()` / `db_test_euro_seasons()`):
  - `"player_wpa sums to each team's result"`: per game and team, `sum(wpa)` equals `±0.5` within 1e-9;
  - `"player_wpa equals the sum of player_wpa_plays"`: for 5 games per league, per (team, player, line), within 1e-12;
  - `"player_wpa_plays agrees with game_win_probability at possession starts"`: the gate 4 query, on 5 games per league.
- [ ] **Step 2:** Run it locally (`RUN_DB_TESTS=1`). Expected: FAIL, function missing.
- [ ] **Step 3:** Write part C, the security list entries and the contract rows.
- [ ] **Step 4:** Dry run of `apply_player_wpa.R`. Expected: all gates ok.
- [ ] **Step 5: Ask the user**, then apply: `CONFIRM_PLAYER_WPA=1`, followed by `scripts/apply_db_security.R` with `CONFIRM_DB_SECURITY_APPLY=1`. Afterwards, check that `app_readonly` can call `player_wpa('il', 466)` and `player_wpa('euro', <a game>)`, and curl one EuroLeague page (`feedback-security-reapply-check-both-leagues`).
- [ ] **Step 6:** Run the DB test. Expected: PASS.
- [ ] **Step 7:** Commit: `sql: player_wpa() per-player totals; contract, grants, nightly pin`.

### Task 5: Web: read and summarise

**Files:**
- Modify: `web/src/server/winProbRepo.ts`. Add `readPlayerWpa()` beside `readWinProb()`, with the same savepoint, timeout and fail-soft handling. Logged event: `player_wpa_unavailable`.
- Modify: `web/src/server/gameflowRepo.ts:42`. Read it after `readWinProb` and pass it to `gameflowSummary`.
- Modify: `web/src/rules/gameflowSummary.ts`
- Test: `web/src/server/winProbRepo.test.ts`, `web/src/rules/gameflowSummary.test.ts`

**Interfaces:**
- Produces:
  - `type RawPlayerWpa = { team_id: number; player_id: number | null; line: "player" | "clock" | "period_start" | "team"; wpa: number; kind1: string | null; wpa1: number | null; kind2: string | null; wpa2: number | null }`;
  - `readPlayerWpa(q: Query, league: "il" | "euro", game: number): Promise<RawPlayerWpa[]>`;
  - `PlayerRating` gains `wpa: number | null` and `wpaTop: { kind: string; wpa: number }[]`;
  - `gameflowSummary(model, names, wpa: RawPlayerWpa[] = [], teamIds: Record<Side, number>)` returns `{ runs, players, wpaUnassigned: { side: Side; line: string; wpa: number }[], topPlayer: { side: Side; player_key: string; player: string; wpa: number } | null }`.

- [ ] **Step 1: Write the failing tests:**
  - `"players carry their WPA and breakdown"`: given raw rows, players get `wpa` and `wpaTop`, keyed `side:player_id` → `player_key`;
  - `"top player is the largest WPA from either team"`: with a fixture where the loser's player leads, `topPlayer` is that player;
  - `"no WPA rows: wpa null, no top player, no unassigned lines"`;
  - `"a player with no credit row has wpa null"` (Review Focus 5);
  - `"unassigned lines are per side"`;
  - `readPlayerWpa` rolls back to its savepoint and returns `[]` on a SQL error, but rethrows `DeadlineError` (copy the existing `readWinProb` tests' shape).
- [ ] **Step 2:** Run `npx vitest run src/rules/gameflowSummary.test.ts src/server/winProbRepo.test.ts` (from `web/`, via PowerShell; see `feedback-npx-broken-in-bash-tool`). Expected: FAIL.
- [ ] **Step 3:** Implement. No arithmetic on `wpa` beyond picking the maximum and mapping it.
- [ ] **Step 4:** Run the tests and `npx tsc --noEmit`. Expected: PASS, clean.
- [ ] **Step 5:** Commit: `web: Gameflow summary carries player WPA`.

### Task 6: Web: ranked list and headline

**Files:**
- Modify: the Gameflow page component that renders the runs (find it from `GameflowClient.tsx` / `components/shiny/GameflowPanel.tsx`)
- Modify: `web/src/app/web.css`
- Modify: `web/src/ask/registry.ts`, if the `gameflow` tool's description lists the payload fields

**Interfaces:**
- Consumes: `players[].wpa`, `wpaTop`, `wpaUnassigned` and `topPlayer` from the Gameflow API payload.

- [ ] **Step 1:** Render the following:
  - **Headline:** `Top player: <name> (<team>) +47.0 win %`, on screen with the chart at phone width (minimal scrolling).
  - **List:** "Win % added", every player with a non-null `wpa`, both teams together, ranked descending. Each row shows a team-colour mark, the name and the signed value to one decimal. The row's `wpaTop` breakdown shows on hover or tap.
  - **Footer:** "Not credited to a player:" followed by the clock, period starts and team plays per team.
  - With no `topPlayer`, render neither the list nor the headline.
- [ ] **Step 2:** Run it in the dev server (the user runs it, or `next dev --webpack` from a scratch copy). Take screenshots at 390 px and 1440 px for game 466 and one EuroLeague game, and send them to the user. Adjust the layout to their answer.
- [ ] **Step 3:** Run the `react-doctor` skill on the change and fix what it finds.
- [ ] **Step 4:** Commit: `web: Gameflow ranks players by win % added`.

### Task 7: Live check, Preview, PR

**Files:**
- Modify: `web/e2e/live-smoke.spec.ts`

- [ ] **Step 1:** Add `"live {league}: Gameflow player WPA adds up to the result"` for `il` game 466 and one current EuroLeague game. Fetch the Gameflow API with the `x-vercel-protection-bypass` header (as the lineup game log check does). Then require, for each side, `sum(players.wpa) + sum(wpaUnassigned.wpa)` to equal `±0.5` within 1e-6, and `topPlayer.wpa` to equal the maximum `players.wpa`.
- [ ] **Step 2:** Push the branch and watch the Preview live checks in the background (`feedback-no-long-polling`). Expected: all pass. Send the user the Preview link.
- [ ] **Step 3:** Open the PR. Check `git log origin/main..HEAD` contains only this work. Do **not** merge until the user says "deploy".
- [ ] **Step 4:** Update the memory `project-player-wpa-spike` with the state.
