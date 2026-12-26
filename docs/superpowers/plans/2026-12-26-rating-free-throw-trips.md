# True PIR: free-throw trips and the bonus — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** `player_rating_plays()` values a free-throw trip when it is awarded
(drawer +R, fouler −R), judges each free throw against its expected value,
and credits a flat bonus step for every foul before the bonus (drawer
+c_bonus, fouler −c_bonus). It does this in both leagues, with fitted constants
stored per league, and every game is re-rated.

**Architecture:** A new function `player_rating_trips(league, game)` owns the
trip and team-foul classification, and both the walk and the fit read it
(rule 1). The fit writes `player_rating_play_constants`. The walk adds the
pending-trip term `R` and the bonus step to its points value only, so `wpa`
and `lev` are unchanged. One apply script works in a throwaway schema
`rating_dry` until the user says "apply". The re-rate reuses the refresh path
that `fit_win_probability.R --write` already runs, after it has been moved
into a shared file.

**Tech Stack:** PostgreSQL (Supabase, port 5432 for scripts), R 4.4.2
(DBI/RPostgres, data.table), testthat for the nightly DB pins.

**Spec:** `docs/superpowers/specs/2026-12-26-rating-free-throw-trips-design.md`
(the parent design is `docs/superpowers/specs/2026-12-25-player-rating-design.md`).

## Global Constraints

- Branch `sql/rating-trips` only, off origin/main. Never push or merge
  without the user's word. Never deploy without "deploy".
- **Nothing touches the live functions or tables without the user's
  "apply".** Every live read heavier than a few games is announced to the user
  first. Scripts connect on port 5432 with `etl/.Renviron`.
- No giant transactions: one season per transaction at most (re-rate
  Israeli), 20 games (EuroLeague side table), 60 games (copies). Never a
  multi-season refresh inside one rolled-back transaction (2026-12-23
  incident).
- Expected-error checks (check 6) run inside a SAVEPOINT or after COMMIT,
  never inside the apply transaction: an error there turns COMMIT into a
  silent ROLLBACK. Read the catalogue back after every apply.
- SQL edits are exact-string edits of the live file, never regex. Any content
  with backslashes is written with Write/Edit or `python -I`, never heredocs.
- `wpa`, `lev`, `seq`, `action_id`, `player_id` and `kind` of
  `player_rating_plays()` stay identical, row for row.
- The new table and function take the same grants as `player_rating_plays()`
  (`service_role` EXECUTE, `REVOKE ALL ... FROM PUBLIC`). The security
  re-apply runs only with the user's OK, and its audit is then read for both
  leagues.
- 2025-26 Israeli reference values (scratch measurement, the gates' targets
  to ±0.01 when fitted on 2025-26 alone): p_first 0.700, p_last 0.752, p_and1
  0.669, p_tech 0.761; rebound share after a missed last free throw 0.125;
  foul rate 0.47 a minute; m 0.161; scale 0.848; c_bonus 0.080. Two-shot
  trip R 0.369.

## Review Focus

1. **Free throws with no foul row before them** (a provider gap). Expected:
   no pending term. Those free throws are valued as today, and no unrelated
   play (a rebound, a substitution) picks up R. Pinned in Task 3, gate
   `orphan_trips`.
2. **An and-one whose free throw hangs off the shot while the foul sits
   elsewhere in the walk order** (other plays between them). Expected: the
   foul still carries `2b + R`, the shot `points − 2b`, and the shooter's
   total is unchanged. Pinned in Task 3, gate `shooter_totals`, listed per
   game.
3. **Fouls and free throws at or after the buzzer** (`t <= 0`, where the walk
   values the margin only). Expected: R uses that clock's values (a made
   free throw +1, missed 0), so a trip still sums to today's total. Pinned in
   Task 3, gate `buzzer_trips`.
4. **EuroLeague foul codes:** coach and bench technicals, unsportsmanlike and
   disqualifying fouls, as `euroleague.wpa_actions_v` presents them.
   Expected: technicals never count as team fouls, and unsportsmanlike fouls
   do. Pinned in Task 1, gate `euro_foul_kinds`.
5. **Trips of more than three free throws** (one seen in 2025-26: a technical
   plus a personal trip at the same clock). Expected: they split into the
   right trips and R is the sum of their expected values. Pinned in Task 1,
   gate `long_trips`.

---

### Task 1: `player_rating_trips()` and the constants table

**Files:**
- Create: `sql/functions/player_rating_trips.sql`
- Create: `sql/migrations/2026-12-26_rating_trips.sql` (the table DDL, its
  grants, the REVOKE)
- Create: `scripts/apply_rating_trips.R` (dry run by default; this task adds
  the `rating_dry` setup and the Task 1 gates)

**Interfaces:**
- Produces:
  - `basketball_test.player_rating_trips(p_league text, p_game_id integer)
    RETURNS TABLE(action_id bigint, kind text, trip_id bigint, ft_pos int,
    ft_n int, ft_class text, made boolean, foul_team_id int, per_group int,
    team_fouls_before int, counts_as_team_foul boolean, awards_trip boolean,
    shot_recorded boolean, t double precision)`. `kind` is 'foul' or
    'freeThrow'.
    - `ft_class` takes the values `first` (non-last, personal), `last`,
      `and1`, `special`, `tech`.
    - `per_group` is 1–4, with overtime counted as 4.
    - `trip_id` is the trip's awarding foul id, or the shot id for an and-one.
  - Table `basketball_test.player_rating_play_constants(league text PRIMARY
    KEY CHECK (league IN ('il','euro')), p_first, p_last, p_and1, p_special,
    p_tech, c_bonus, foul_rate, bonus_extra, scale double precision NOT NULL,
    n_trips bigint, n_fouls bigint, seasons text, fitted_at timestamptz NOT
    NULL DEFAULT now())`.
  - `scripts/apply_rating_trips.R` helpers that later tasks reuse:
    - `dry_schema()` creates `rating_dry` and deploys copies of the new
      objects into it;
    - `gate(name, ok, detail)`, as in `apply_player_rating.R`.

- [ ] **Step 1: Write the gates first** in `apply_rating_trips.R` (section
  "Task 1"), run against `rating_dry.player_rating_trips`:
  - `ot_count`: in one Israeli overtime game (the builder picks one from
    `final_schedule_mv` with period > 4), the first overtime foul of a team
    has `team_fouls_before` = that team's Q4 count, `per_group` = 4.
  - `tech_not_counted`: every row whose foul type matches `technical` has
    `counts_as_team_foul = FALSE`.
  - `classes_2026`: over every 2025-26 Israeli game (heavy: announce it to the
    user first), the trip counts by `ft_n` roughly match the scratch ones (2:
    ~3,483, 1: ~895, 3: ~83), within 3%. Each `trip_id` has exactly one
    `ft_pos = ft_n` row.
  - `long_trips`: no trip has `ft_n > 3`. A cluster of free throws at one clock
    that holds a technical and a personal trip comes back as two trips.
  - `euro_foul_kinds`: for the newest 20 EuroLeague games, the distinct
    foul-type strings with their `counts_as_team_foul` value are printed and
    checked against the rule (technical or coach/bench → FALSE,
    unsportsmanlike/disqualifying → TRUE).
- [ ] **Step 2: Run** `"$RSCRIPT" scripts/apply_rating_trips.R --task 1`.
  Expected: FAIL, because `player_rating_trips` does not exist.
- [ ] **Step 3: Write the function.**
  - It reads the same `act` and `roster` CTEs as `player_rating_plays.sql`
    (copied verbatim, with a comment naming the twin; the Task 3 gate
    `walk_trips_agree` pins them together).
  - Trips are grouped as `ft_last` and `special_foul` already group them,
    by the free throw's `pid`.
  - A free throw whose `pid` names no foul and no and-one shot gets
    `trip_id = NULL`.
  - Team fouls: player fouls only, technical excluded, per (game,
    fouling team, `least(period, 4)`), in walk order (`coalesce(pid, id), id`).
  - `shot_recorded`: a shot by the fouled team within 2 s before the foul,
    as in the scratch `shotchk.R`.

  Write the table DDL in the migration. Grants: `GRANT SELECT ... TO
  service_role` and `REVOKE ALL ... FROM PUBLIC`, copying the lines
  `apply_player_rating.R`'s `NEW_GRANTS` gives `player_rating_plays`.
- [ ] **Step 4: Run** `--task 1` again. Expected: every Task 1 gate `ok`, then
  ROLLBACK of the `rating_dry` setup (the dry run leaves no schema behind).
- [ ] **Step 5: Commit** `sql/functions/player_rating_trips.sql`,
  `sql/migrations/2026-12-26_rating_trips.sql` and
  `scripts/apply_rating_trips.R`, with the message "sql: player_rating_trips()
  and the play-constants table (dry run only)".

### Task 2: the constants fit

**Files:**
- Create: `scripts/fit_rating_play_constants.R`

**Interfaces:**
- Consumes: `player_rating_trips()` (Task 1), in a schema given by
  `RATING_SCHEMA` (default `basketball_test`; the dry run passes `rating_dry`).
- Produces: one row per league in `<schema>.player_rating_play_constants`.
  The script is read-only by default; `--write` with
  `CONFIRM_RATING_CONSTANTS=1` writes. `RATING_SEASONS=2026` restricts the fit
  to the gates' check season.

- [ ] **Step 1: Write the check** at the end of the script: when
  `RATING_SEASONS=2026` and league `il`, compare with the Global Constraints'
  reference values (±0.01 on rates, ±0.01 on c_bonus) and `stop()` on a miss.
- [ ] **Step 2: Run** `RATING_SCHEMA=rating_dry RATING_SEASONS=2026 RATING_LEAGUES=il "$RSCRIPT"
  scripts/fit_rating_play_constants.R`. Expected: FAIL (the script has no
  body yet).
- [ ] **Step 3: Implement the fit.**
  - Make rates per `ft_class` from `made`.
  - The rebound share is the walk's constant 156/1172; it is read from the
    function, not refitted.
  - `c_bonus` follows the spec's smooth model:
    - fouls arrive at a per-minute rate in 10 bins of minutes left (Q1–Q4
      only, from `counts_as_team_foul` rows);
    - `s` = the share of pre-bonus fouls with no recorded shot that award a
      trip, and `qb` the same share in the bonus;
    - `e = (1 - s/qb) × R_two_shot`, and `m` = the mean of e over in-bonus
      fouls (`team_fouls_before >= 4`, no recorded shot, awarding a trip);
    - `B(c, t) = m × E[max(0, N(t) - (4 - c))]` with N Poisson in the rest
      of the period;
    - `scale` = the least-squares ratio of the bonus value that actually
      followed to B;
    - `c_bonus` = the mean over pre-bonus fouls of `scale × (B(c+1,t) - B(c,t))`.
  - Print every constant with its count.
  - The reference is the scratch `state3.R` (copy its formulas, not its file
    reads).
- [ ] **Step 4: Run Step 2 again.** Expected: the check passes and prints
  values within the tolerances. Then run the all-season fit for both leagues,
  read-only, to see the pooled values (heavy: announce it to the user first).
- [ ] **Step 5: Commit** the script, with the message "scripts: fit the rating
  play constants".

### Task 3: the walk's pending trip and bonus step

**Files:**
- Modify: `sql/functions/player_rating_plays.sql`. Only the `model` CTE (it
  joins the constants row for `p_league`), a new trips join, and the
  `p_before` / `p_after` expressions change, through exact-string edits. `d`,
  `lev`, the state value calls and `credits` are untouched.
- Modify: `scripts/apply_rating_trips.R` (Task 3 gates).

**Interfaces:**
- Consumes: `player_rating_trips()`, `player_rating_play_constants` (Task 1),
  and a fitted row (Task 2, written into `rating_dry`).
- Produces: `player_rating_plays()` with the same signature and columns.
  `val` follows the spec's Definitions. The function raises
  `'player_rating_plays: no play constants for league %'` when the row is
  missing (a `RAISE` from a plpgsql helper `player_rating_play_constants_for(text)`,
  or a division that errors; the builder picks, but the message must name the
  league).

- [ ] **Step 1: Write the gates** (section "Task 3"). Each runs over every
  2025-26 game of the league in `rating_dry` (heavy: announce it first),
  against `rating_dry.player_rating_plays__before`, the live body copied
  unchanged:
  - `wpa_lev_identical`: every row's `seq, action_id, player_id, kind, wpa,
    lev` equal, and the row counts equal.
  - `shooter_totals`: per trip, the drawer's foul credit plus the shooter's
    free-throw credits equal the shooter's `__before` free-throw credits
    within 1e-9. Exceptions (shooter ≠ drawer, technical) are counted and
    printed, with the first 10 listed.
  - `team_change`: per game and team, `sum(val) - sum(val__before)` =
    `-sum(R)` over trips conceded − c_bonus × its pre-bonus fouls committed +
    c_bonus × the pre-bonus fouls it drew, within 1e-9.
  - `known_plays`: in one hand-checked Israeli game (the builder lists its
    two-shot trip, and-one, technical and a 4th vs 5th team foul, and writes
    the expected values from the stored rates into the gate), the values
    match to 1e-9. With the 2025-26 rates: first made +0.30 / missed −0.70,
    last made +0.21 / missed −0.64, and-one shot +0.88, its foul +0.72.
  - `orphan_trips` (Review Focus 1): a free throw with `trip_id IS NULL` has
    `val = val__before`, and the play before it is unchanged.
  - `buzzer_trips` (Review Focus 3): trips at `t <= 0` sum to their
    `__before` totals.
  - `walk_trips_agree`: the walk's `act` CTE text equals the one in
    `player_rating_trips.sql` (compare the two files' CTE blocks as strings).
  - `missing_constants` (check 6): inside a SAVEPOINT, delete the `il` row,
    call the function, expect the error naming `il`, and ROLLBACK TO
    SAVEPOINT.
  - `timing`: the mean ms per game, new vs `__before`, on 2025-26. The new
    one must be ≤ 1.2× the old.
- [ ] **Step 2: Run** `--task 3`. Expected: FAIL. With the body unchanged,
  `known_plays`, `team_change` and `missing_constants` fail.
- [ ] **Step 3: Edit the function:**
  - `model` gains the constants;
  - `eff` gains, per play:
    - `r_after`: the expected value still to come in the trip after this
      play, from `player_rating_trips`;
    - `bonus_step`: `c_bonus` toward the drawing team for a counted foul
      with `team_fouls_before < 4`, otherwise 0;
  - `p_before` / `p_after` add `ball × R` (the R of the state, from the
    shooting team's side);
  - `dp` adds the bonus step;
  - the and-one shot uses `points − 2b` and its foul `2b + R`, as the spec
    says.

  R values follow the walk's own free-throw values at that clock (the
  `t <= 0` branch included).
- [ ] **Step 4: Run** `--task 3`. Expected: every gate `ok`. Print the
  timing.
- [ ] **Step 5: Commit**, with the message "sql: player_rating_plays values
  free-throw trips when awarded and credits the bonus step".

### Task 4: the shared re-rate and the rehearsal

**Files:**
- Create: `scripts/lib/refresh_player_ratings.R`. Move the body of
  `fit_win_probability.R`'s `if (refresh_ratings) { ... }` block into
  `refresh_player_ratings(con)` without changing it.
- Modify: `scripts/fit_win_probability.R` (call it; nothing else changes).
- Modify: `scripts/apply_rating_trips.R`
  (`--rehearse`, `--apply` with `CONFIRM_RATING_TRIPS=1`).
- Modify: `scripts/fit_rating_play_constants.R`. `--write` against
  `basketball_test` ends with `refresh_player_ratings(con)` unless
  `--no-rating-refresh` is given, so a later refit re-rates every game (the
  spec's Fit script bullet).

**Interfaces:**
- Consumes: Tasks 1–3.
- Produces: `refresh_player_ratings(con)`, the same statements, order,
  batching and VACUUM as before.

- [ ] **Step 1: Verify the move by diff, not by new tests.** Reverse the
  transform (inline the function body back) and `diff` it against
  `git show HEAD:scripts/fit_win_probability.R`. Expected: only the
  `refresh_player_ratings <- function(con) {` wrapper lines differ.
- [ ] **Step 2: `--rehearse`** (announce it to the user first: it reads every
  2025-26 game of both leagues).
  - It runs every Task 1 and Task 3 gate in `rating_dry`.
  - It computes per player for 2025-26 the change in True PIR per game
    (Σval new − old minus the change in `k_val × poss_on_floor`, `k_val`
    recomputed from the new sums).
  - It prints the 20 players who move most, each with their fouler charge and
    bonus share.
  - It drops `rating_dry`.

  Expected: all gates `ok`. Send the list and the timings to the user and
  stop for "apply".
- [ ] **Step 3: `--apply`** (only on the user's "apply"):
  1. one transaction creates the table, inserts both fitted rows, deploys
     `player_rating_trips` and the new `player_rating_plays`, and grants
     them, after checking the ETL mark as `apply_player_rating.R`'s `swap()`
     does;
  2. COMMIT, then read the catalogue back: the table, both rows, the
     functions and the grants;
  3. run check 6 against the live function in its own rolled-back
     transaction;
  4. run `refresh_player_ratings(con)` (one season per transaction), which
     also advances the Israeli data version and runs VACUUM.
- [ ] **Step 4: Run the existing pins** as the ETL role:
  `RUN_DB_TESTS=1 "$RSCRIPT" -e "testthat::test_file('app/tests/testthat/test-player-rating-db.R')"`.
  Expected: 0 failures (paths agree, centred, EuroLeague twin). Then ask the
  user for the security re-apply. Once they agree, run it and read the audit
  for both leagues.
- [ ] **Step 5: Commit**, with the message "scripts: shared rating refresh;
  apply_rating_trips rehearse/apply".

### Task 5: nightly pins and the contract

**Files:**
- Modify: `app/tests/testthat/test-player-rating-db.R`
- Modify: `docs/shared_definitions.md` (the True PIR row)

**Interfaces:**
- Consumes: the live objects from Task 4.

- [ ] **Step 1: Add the pins** (the newest `RATING_NIGHTLY_GAMES` games per
  league):
  - "a trip's foul carries its expected value": each awarding foul's
    drawer credit equals R computed in R from the stored constants and that
    trip's `ft_class` rows;
  - "trip totals equal the free throws' face values": per trip, the drawer
    credit plus the free-throw credits equal the sum of the free throws'
    unadjusted values from the spec's table, at their clocks;
  - "no constants, no rating": the SAVEPOINT check 6;
  - "overtime continues Q4's foul count", on the latest overtime game in the
    nightly scope, or skip when there is none.
- [ ] **Step 2: Run** the file. Expected: the new pins pass. Then break one
  on purpose: run the R-side check with `p_first` off by 0.1, see it fail,
  and restore it (rule 9).
- [ ] **Step 3: Update the True PIR row:**
  - add the pending trip and the bonus step to **Play value**;
  - add `player_rating_trips()` and `player_rating_play_constants` to the
    owners, with `scripts/fit_rating_play_constants.R` (a refit re-rates
    every game);
  - add the line "Applied 2026-12-?? (`scripts/apply_rating_trips.R`)", and
    the design link.
- [ ] **Step 4: Commit**, with the message "test, docs: pins and contract for
  rating free-throw trips". Then push the branch and open the PR, only on the
  user's word.

### Task 6: the Hebrew article

- [ ] After the apply, edit the Claude Docs article "איך נבנה True PIR" (doc
  `42982649-ff2c-4fb7-bd6d-b0caccc69233`) in its free-throw section:
  - the pending trip and the five free-throw values;
  - the fouler charge;
  - the flat +0.08 bonus step and why it is flat.

  Read the doc first, then make exact block edits.
