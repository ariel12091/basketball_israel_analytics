# Player Rating in Player Stats Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Player Stats shows PIR, Value (A) and Leverage value (C half) for every player, in both leagues, under every filter and mode, clutch included.

**Architecture:** One SQL walk (`player_rating_plays`, built from `player_wpa_plays`) gives each credited play's value and leverage. The three per-game tables both leagues already keep gain raw counts; the Player Stats readers sum them, take the league-season constants from the same source and clutch setting, and finish the two ratings through one SQL helper. The web adds three counted columns.

**Tech Stack:** PostgreSQL (Supabase), plpgsql/sql functions, R (DBI/RPostgres) apply scripts and testthat DB pins, Python (EuroLeague load), Next.js/TypeScript (vitest).

**Spec:** `docs/superpowers/specs/2026-12-25-player-rating-design.md` (definitions, approaches, checks). Reference code from the study: `docs/superpowers/specs/2026-12-25-player-rating-reference/`.

## Global Constraints

- Usage credit: `0.18 x (used_poss - u x poss_on_floor)`; `used` = shots + turnovers + the first free throw of each personal or unsportsmanlike trip. Two-way, sums to zero.
- Credit rules are `player_wpa_plays`' (assist share 1/3, partner gets minus the actor's value) with **no** rows whose `kind` starts with `opponent `.
- Play value: change in `margin + b x ball + v x ball x after_steal` with the **active** fit's `ball_value` and `steal_value`; leverage `L` = `phi(z) / (sigma x sqrt((t + c) / 2400))` at the state before the play.
- Leverage value weight `sqrt(L) / N`, `N = sum(|credit| x sqrt(L)) / sum(|credit|)` over every credit row.
- Order: raw credit -> centring (`k` from raw credit) -> usage credit.
- `k`, `u`, `N` come from the **league-season under the same clutch setting** (none / standard / the custom window) and ignore every other filter.
- PIR = `PTS + REB + AST + STL + BLK + FD - missed FG - missed FT - TOV - BLKA - PF`; PF = every foul committed, any type.
- New reader columns go at the end, named `pir`, `value`, `lev_value`.
- **Column labels are not decided** (user, 2026-12-25: the proposed ones "are not good"). Task 8 does not start until the user has chosen them.
- DB scripts: port 5432, dry run by default, apply only with `CONFIRM_PLAYER_RATING=1` **and** the user's word "apply"; one season per transaction (2026-12-23 incident); after any DROP + CREATE, re-grant, and the security re-apply needs the user's OK. Web: never to `main` without the user's word "deploy".
- Ask the user before heavy live-DB reads (the full-season dry runs and backfills).

## Review Focus

- A player with games played but 0 possessions in the filter: ratings are 0 (no possessions, no credit), never NaN or an error. -> Task 3 gate `zero_poss`.
- A custom clutch window that holds no plays league-wide: constants divide by zero; ratings are NULL, the reader still returns rows. -> Task 3 gate `empty_window`.
- A multi-team player's TOTAL row: PIR and both ratings are the sum of his team rows. -> Task 8 test `total row sums ratings`.
- A game the walk returns no rows for (no states, truncated play-by-play): the refresh writes zeros for the rating counts and the ETL does not fail. -> Task 2 gate `no_walk_game`.
- An overtime game (Israeli 64942, EuroLeague 1681): every play has a finite leverage, credits land on rows. -> Task 1 gate `ot_finite`.

---

### Task 1: The rating walk, `player_rating_plays`

**Files:**
- Create: `sql/functions/player_rating_plays.sql`
- Create: `scripts/apply_player_rating.R` (gates + dry run; later tasks add to it)
- Test: `app/tests/testthat/test-player-rating-db.R`

**Interfaces:**
- Produces: `basketball_test.player_rating_plays(p_league text, p_game_id integer) RETURNS TABLE(seq integer, action_id bigint, team_id integer, player_id integer, kind text, val double precision, lev double precision)`. `p_league` takes what `player_wpa_plays` takes (`'il'`, `'euro'`). One row per credit row of `player_wpa_plays` without `opponent ` rows; `val` = the credited points value, `lev` = L before the play. Same `STABLE`, `SET plan_cache_mode = force_custom_plan`.
- Produces: `scripts/apply_player_rating.R` modes `--dry-run` (default: BEGIN, create objects, run gates, ROLLBACK) and `--apply`; a `gate(name, ok, detail)` helper that stops on a failed gate.

- [ ] **Step 1: Write the gates in `apply_player_rating.R`**, run for the current season of each league inside the dry-run transaction:
  - `same_walk`: for every current-season game, `SELECT action_id, player_id, kind FROM player_rating_plays(l, g)` EXCEPT/UNION-diff `SELECT ... FROM player_wpa_plays(l, g) WHERE line = 'player' AND kind NOT LIKE 'opponent %'` is empty both ways.
  - `matches_study`: Israeli games 24, 200, 466: per player, `sum(val)` equals the study's A for that game recomputed by `reference/plays_steal.sql` with its 0.21 replaced by the active `steal_value`, within 1e-9.
  - `ot_finite`: games 64942 (il) and 1681 (euro): `count(*) FILTER (WHERE lev IS NULL OR lev = 'NaN' OR lev <= 0) = 0`.
- [ ] **Step 2: Run `Rscript scripts/apply_player_rating.R` — expect FAIL**, the function does not exist.
- [ ] **Step 3: Write `player_rating_plays`** from the live `player_wpa_plays` body (`sql/migrations/2026-12-24_win_prob_steal.sql`) by exact-string edits only, as the study did (`reference/build_sql.R` shows which): keep the walk; output `val` from the margin-plus-ball value instead of `wpa`; add `lev`; drop the `opponent` branch.
- [ ] **Step 4: Run the dry run — expect all three gates ok**, `rolled back`. Ask the user first (current season, both leagues).
- [ ] **Step 5: Add to `test-player-rating-db.R`** (gated `identical(Sys.getenv("RUN_DB_TESTS"), "1")`, looping `db_test_seasons()` / `db_test_euro_seasons()`) the `same_walk` check for the latest 5 games of each league.
- [ ] **Step 6: Commit** `sql: player_rating_plays, the rating's walk`.

### Task 2: Israeli per-game counts

**Files:**
- Modify: `sql/functions/compute_player_traditional_by_game.sql` (both overloads), `sql/functions/compute_player_stats_actions_by_game.sql`
- Modify: `sql/materialized_views/player_stats_actions_by_game.sql`, `default_clutch_player_totals_by_game.sql` only if their column lists are spelled out
- Modify: `scripts/apply_player_rating.R`, `app/tests/testthat/test-player-rating-db.R`

**Interfaces:**
- Consumes: `player_rating_plays` (Task 1).
- Produces: new trailing columns on `player_traditional_by_game`, `default_clutch_player_totals_by_game` (per player-game) and `player_stats_actions_by_game` (per action row, for `action_player_id`): `pf int4, fd int4, blka int4, used_poss int4, val_raw float8, lev_raw float8, lev_abs_w float8, val_abs float8`. `lev_raw = sum(val x sqrt(lev))`, `lev_abs_w = sum(abs(val) x sqrt(lev))`, `val_abs = sum(abs(val))`. Each credit sits on the row of the credited player's own action.

- [ ] **Step 1: Add gates:**
  - `twin_game`: current season, per (game, team, player), each of the 8 columns of `compute_player_traditional_by_game(g, FALSE)` equals the sum over `compute_player_stats_actions_by_game(g)` rows of that player (float columns within 1e-9).
  - `twin_clutch`: the same for `compute_player_traditional_by_game(g, TRUE)` against action rows inside the standard window (`regulation_seconds_remaining <= 300 AND pre_abs_margin <= 5`, OT rows as the existing default-clutch filter keeps them — reuse its predicate).
  - `credit_kept`: per game, `sum(val_raw)` over players = `sum(val)` of `player_rating_plays` (no credit lost on placement).
  - `no_walk_game`: for a game with no walk rows (pick one with `win_prob_states` empty, or simulate with a game id absent from `etl_processed_games`), the compute functions return rating counts 0 and no error.
- [ ] **Step 2: Run the dry run — expect FAIL** (columns missing).
- [ ] **Step 3: Add the columns to the compute functions.** PIR parts from actions as `reference/run_season.R` counts them (`foul-drawn`, `shot` with `parameters_made = 'blocked'`, `foul`); `used_poss` as `reference/usage_credit.R` counts it, using `parent_foul_type IN ('personal','unsportsmanlike')`. Credits joined from `player_rating_plays` on `(game, action_id)`; a credit whose player has no own action row goes on the row its `action_id` names with `action_player_id` replaced (builder's choice; `credit_kept` decides).
- [ ] **Step 4: Run the dry run — expect all gates ok.**
- [ ] **Step 5: Add `twin_game` and `credit_kept` to the DB test** for the latest 5 games.
- [ ] **Step 6: Commit** `sql: Israeli per-game tables carry PIR parts and rating counts`.

### Task 3: Israeli readers and the season table

**Files:**
- Create: `sql/functions/player_rating_finish.sql`
- Modify: `sql/functions/get_player_traditional_from_games.sql`, `get_player_traditional_custom_clutch.sql`, `get_player_traditional_dynamic.sql`, `compute_player_traditional_stats.sql`
- Modify: `scripts/apply_player_rating.R`, `app/tests/testthat/test-player-rating-db.R`

**Interfaces:**
- Produces: `basketball_test.player_rating_finish(p_val_raw float8, p_lev_raw float8, p_used int4, p_poss int4, p_k_val float8, p_k_lev float8, p_n float8, p_u float8, OUT value float8, OUT lev_value float8) IMMUTABLE` — the formula's one owner; NULL constants -> NULL outputs. Both leagues call it.
- Produces: each reader and `compute_player_traditional_stats` return trailing `pir numeric, value numeric, lev_value numeric` (rounded to 1 decimal like the other rates, from the exact sums). Constants per call: `n = sum(lev_abs_w)/NULLIF(sum(val_abs),0)`, `k_val = sum(val_raw)/NULLIF(sum(poss),0)`, `k_lev = sum(lev_raw)/n/NULLIF(sum(poss),0)`, `u = sum(used_poss)/NULLIF(sum(poss),0)`, over the league-season rows of the same source and clutch setting with no other filter.

- [ ] **Step 1: Add gates:**
  - `paths_agree`: current season, `get_player_traditional_from_games` with the standard clutch arguments equals `get_player_traditional_custom_clutch` with the same window, for `pir`, `value`, `lev_value` of every player.
  - `season_equals_filtered`: `compute_player_traditional_stats(ARRAY[season])` equals `get_player_traditional_from_games` with the full-season window.
  - `centred`: per season, `sum(value)` and `sum(lev_value)` over players within 0.5 of 0, with no filter and with the standard clutch filter (rounding of each row to 1 decimal).
  - `filters_keep_constants`: a team-filtered call returns the same values for that team's players as the unfiltered call.
  - `zero_poss`: a player-row with `poss_on_floor = 0` gets `value = 0`, `lev_value = 0`.
  - `empty_window`: a custom window that holds no plays league-wide (try `p_max_margin = 0, p_max_time_remaining = 0`; assert first that the action table has no rows in it, else narrow it) returns rows with NULL ratings, no error.
- [ ] **Step 2: Run the dry run — expect FAIL.**
- [ ] **Step 3: Write `player_rating_finish`; add the constants CTE and the three columns to the four functions** (DROP + CREATE, signatures otherwise unchanged).
- [ ] **Step 4: Run the dry run — expect all gates ok;** also time `get_player_traditional_from_games` and `_custom_clutch` on 2025-26 (full season), n = 5 each, before/after, and print both (check 6).
- [ ] **Step 5: Add `paths_agree` and `centred` to the DB test.**
- [ ] **Step 6: Commit** `sql: Player Stats readers return PIR, value and lev_value`.

### Task 4: Israeli apply (backfill and swap)

**Files:**
- Modify: `scripts/apply_player_rating.R`
- Modify: `etl/etl_full.R` only if its refresh calls name columns

**Interfaces:**
- Consumes: Tasks 1-3.
- Produces: `--apply` that, for each of `player_traditional_by_game`, `default_clutch_player_totals_by_game`, `player_stats_actions_by_game`, `player_traditional_stats_mv`: creates `<table>__new` with the new columns, fills it **one season per transaction** from the compute functions, then in one short transaction (`lock_timeout = '5s'`) swaps names, recreates the indexes and grants of the old table, deploys the functions, and advances `etl_full_last_success`.

- [ ] **Step 1: Add the post-swap gate `row_counts`**: each new table has exactly the old table's rows per season (keys equal), and every pre-existing column is identical.
- [ ] **Step 2: Dry run on one season (2025-26) — expect ok** (ask the user first: heavy).
- [ ] **Step 3: Stop. Report to the user; apply only on their word "apply"**, then run `CONFIRM_PLAYER_RATING=1 Rscript scripts/apply_player_rating.R --apply`, then the security re-apply with their OK, then curl one Player Stats API call per league.
- [ ] **Step 4: Commit** `scripts: apply_player_rating backfills and swaps the Israeli tables`.

### Task 5: EuroLeague

**Files:**
- Create: `euroleague/sql/074_player_rating.sql` (and `074_player_rating_before.sql`, the live bodies, for rollback)
- Modify: `euroleague/src/euroleague_possessions/euroleague_function_contract.py` (or wherever the reader contract lives), `euroleague/tests/` contract test
- Modify: `scripts/apply_player_rating.R` (league switch), `app/tests/testthat/test-player-rating-db.R`

**Interfaces:**
- Consumes: `basketball_test.player_rating_plays('euro', g)`, `basketball_test.player_rating_finish` (grant EXECUTE to the EuroLeague readers' owner if needed).
- Produces: the same 8 columns on `euroleague.player_traditional_by_game`, `euroleague.default_clutch_player_totals_by_game`, `euroleague.player_stats_actions_by_game` via `euroleague.refresh_player_traditional_by_game_for_games`, `refresh_default_clutch_player_for_games`, `refresh_player_stats_actions_for_games`; `pir`, `value`, `lev_value` from `euroleague.get_player_traditional_pergame`, `_standard_clutch`, `_custom_clutch` and `euroleague.player_traditional_stats_mv`. Constants per competition and season.

- [ ] **Step 1: Run Tasks 1-4's gates with the league switch set to EuroLeague — expect FAIL.**
- [ ] **Step 2: Write 074**, mapping PIR parts and the used free throw to EuroLeague's action codes (the free-throw stoppage model, D41, decides which trips count).
- [ ] **Step 3: Dry run — expect all gates ok** (ask the user first).
- [ ] **Step 4: Update the function contract and its test; run `python -m pytest euroleague/tests -q` — expect pass.**
- [ ] **Step 5: Commit** `euroleague: 074 player rating columns`. Applying follows Task 4's Step 3.

### Task 6: PIR against the official box score

**Files:**
- Create: `scripts/check_pir_official.py`

**Interfaces:**
- Consumes: `boxscore_collector.py`'s box-score fetch; `euroleague.player_traditional_by_game` after Task 5.

- [ ] **Step 1: Write the script**: for 10 EuroLeague games of the current season, fetch the official box score, compare each player's official PIR ("Valuation") with the table's PIR; print matches, and for each difference which part differs.
- [ ] **Step 2: Run it — expect** every player equal, or every difference listed with its part. Report the differences to the user before Task 9 (they may change PF's "any type").
- [ ] **Step 3: Commit** `scripts: check play-by-play PIR against the official box score`.

### Task 7: A new win-probability fit refreshes the ratings

**Files:**
- Modify: `scripts/fit_win_probability.R`

**Interfaces:**
- Consumes: the refresh functions of both leagues.
- Produces: after `--write` stores a fit, the script refreshes the rating counts of every game, one season per transaction per league, prints the time per season, and advances both data versions (`etl_full_last_success`; EuroLeague moves only with a load, so print that it does not).

- [ ] **Step 1: Add the step behind `--write`; add `--no-rating-refresh` to skip it.**
- [ ] **Step 2: Parse check: `Rscript -e "invisible(parse('scripts/fit_win_probability.R'))"` — expect no output.**
- [ ] **Step 3: Commit** `scripts: a new fit refreshes the player ratings`.

### Task 8: Player Stats columns (web) — waits for the user's labels

**Files:**
- Modify: `web/src/rules/playerStatsTable.ts` (`PLAYER_LABELS`, `COUNTS`, `VIEW_STATS.Main`), `web/src/rules/playerStats.ts` (`COUNT_COLS`)
- Test: `web/src/rules/playerStatsTable.test.ts`

**Interfaces:**
- Consumes: `pir`, `value`, `lev_value` from the API rows.

- [ ] **Step 1: Write the failing tests:**
  - `ratings scale like counts`: a row `{gp: 2, poss_on_floor: 120, minutes: 60, pir: 20, value: 6, lev_value: 4}` gives Per Game `pir 10, value 3, lev_value 2`; Per 60 Possessions `10, 3, 2`; Per 30 Minutes `10, 3, 2`.
  - `total row sums ratings`: two team rows `value 3` and `-1` give a TOTAL row `value 2` (likewise `pir`, `lev_value`).
  - `Main view shows the ratings after usage`: `playerViewColumns("Main", mode, "il")` ends with `usg_pct, pir, value, lev_value`; the same in All.
- [ ] **Step 2: Run `cmd //c "npx vitest run src/rules/playerStatsTable.test.ts"` from `web/` — expect FAIL.**
- [ ] **Step 3: Add the three ids with the user's labels** to `PLAYER_LABELS`, `COUNTS`, `COUNT_COLS`, `VIEW_STATS.Main`; include them in the TOTAL-row sum list.
- [ ] **Step 4: Run the tests — expect PASS; run the whole `web` unit suite — expect PASS.**
- [ ] **Step 5: Commit on a `react/` branch** (short name), open a PR, Preview live checks pass on its head, send the Preview link; merge only on "deploy".

### Task 9: Definitions document

**Files:**
- Modify: `docs/shared_definitions.md`

- [ ] **Step 1: Add rows** for PIR, Value and Leverage value (owner `player_rating_finish` + the readers; inputs `player_rating_plays`; constants from the league-season under the same clutch setting), and the per-game count columns; register any PIR difference Task 6 left as a deviation.
- [ ] **Step 2: Commit** `docs: player rating definitions`.
