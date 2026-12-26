# True PIR: free-throw trips and the bonus

Agreed with the user on 2026-12-26. It amends the play values of
`docs/superpowers/specs/2026-12-25-player-rating-design.md` (True PIR and
True PIR (weighted)). Measured on the local 2025-26 Israeli play-by-play
(221 games). The scratch scripts are in the session scratchpad and are not
committed: `bonus.R`, `state3.R`, `fouler.R`.

## Intent

The user asked two questions:

1. Why is a missed first free throw worth 0?
2. Why does a drawn foul get nothing, when fouls before the bonus put the
   opponent in it and so bring free throws later?

Both answers come from how the play walk treats a free-throw trip. Nothing is
credited when the trip is awarded. Each free throw carries the whole value of
the trip as it happens: a made first one is worth +1.00, a missed first one 0,
and the ball changing hands lands on the last one.

The goal is that a trip is valued **when it is awarded**. Each free throw is
then judged against what a free throw is expected to be worth, and the fouls
that bring the opponent closer to the bonus get credit.

## Decisions (user, 2026-12-26)

- **Free throws as a pending trip.** The foul that awards a trip is credited
  with the trip's expected value. Each free throw is credited with its result
  minus what it was expected to be worth.
- **Charge the fouler.** The partner rule applies to the foul as to every
  other play ("Let's keep it", "Yes, charge the fouler"). The drawer gets
  +R and the fouler −R. A shooting foul is no longer free for the defender.
- **A flat bonus credit**: +0.08 for every foul drawn before the bonus, and
  the fouler is charged −0.08. The user rejected a credit that depends on the
  number of fouls and the time left: the smooth model differs from a flat
  value by at most ±0.03 a game for 90% of players, which is negligible.
- **A foul in the bonus keeps the full value of its trip.** Two points
  therefore pay 0.88 however they come (made two, 2/2 trip, bonus trip). The
  one exception is a pre-bonus shooting foul followed by 2/2, which pays
  0.88 + 0.08, because it also moved the opponent closer to the bonus.

## Goals

- `val` from `basketball_test.player_rating_plays()` follows the rules below,
  in both leagues. The credit rules, centring, usage and weighting are
  unchanged.
- The constants are fitted per league and stored, and every game is
  re-rated once they are stored.
- `docs/shared_definitions.md` (the True PIR row) and the Hebrew article
  describe the new rules.

## Non-goals

- No change to WPA or to leverage. The `wpa` and `lev` columns of
  `player_rating_plays()` stay identical row for row. The free-throw and
  bonus terms enter only `val`, the points value.
- No change to the win-probability model or its fits.
- M7 (buzzer heaves) and M8 (D50, physical vs credited possessions) stay open.
- No count- or time-dependent bonus credit, and no attempt to tell shooting
  fouls from non-shooting fouls foul by foul. The feed rarely records the
  missed shot of a shooting foul, so league rates are used instead.
- No web change: the columns, labels and modes stay as they are.

## Anti-goals

- Total value moving where the user was told it would not. For the shooter,
  the free-throw change only moves value between plays: the foul drawn plus
  the free throws must add up to today's total for every trip with a foul,
  except where the drawer did not shoot.
- A silent zero when no constants are stored (the earlier minor "no active fit
  gives a silent 0"). With no constants row the function must fail loudly.
- WPA drifting from the rating walk (check 3 of the player-rating design still
  holds).

## Definitions (the contract text)

Notation: `b` = the active fit's ball value (0.560), `r` = the offence's
rebound share after a missed last free throw (the function's loose rate
156/1172), `p_first`, `p_last`, `p_and1`, `p_special`, `p_tech` = the
league's make rates for a non-last free throw of a personal trip, the last
one, the single free throw of an and-one, a free throw of an
unsportsmanlike or disqualifying trip, and a technical free throw.

**What each free throw does today** (unchanged; this is the `dp` the walk
already computes):

| Free throw | Made | Missed |
|---|---|---|
| Not the last one of a personal trip | +1 | 0 |
| Last one of a personal trip (and an and-one's) | `1 - 2b` (−0.12) | `b(2r - 1) - b` (−0.97) |
| Unsportsmanlike / disqualifying trip (the ball is kept) | +1 | 0 |
| Technical | +1 | 0 |

**Expected value still to come, `R`.** At any point during a trip, `R` is the
sum over the free throws still to come of `p x made value + (1 - p) x missed
value`, from the table above. With the 2025-26 rates:
- two-shot trip: R = 0.37 (0.70 + (−0.33));
- the remaining last free throw: −0.33;
- and-one: −0.40;
- three-shot trip: about 1.07.

**Pending trip.** `val` adds `R` to the state value of the team with the ball,
from the foul that awards the trip until its last free throw. So:

- the **foul** that awards the trip is credited `+R` from the shooting team's
  side. The partner rule then gives the drawer `+R` and the fouler `−R`;
- each **free throw** is credited its value from the table minus the change
  in `R` across it. For a two-shot trip with 2025-26 rates: first made +0.30,
  missed −0.70; last made +0.21, missed −0.64;
- a trip whose foul has no player fouled that the walk credits (technicals,
  a feed that names no one), or whose free throws have no rostered shooter,
  keeps today's values: no `R` on the foul, each free throw its face value.
  Charging the fouler alone would take `R` from a team no one credits
  (amended 2026-12-26, rehearsal: game 209 and every technical).

**And-one.** The made shot is credited as a plain made basket: `2 - 2b`
(+0.88), `3 - 2b` for a three. The foul carries the change from "ball to the
defence" to "ball to the shooter with one free throw pending": `2b + R`
(+0.72, from 1.12 − 0.40). The free throw is judged as any last one. Today
the shot gets +2.00 and the foul 0, because the ball stays with the
shooter's team until the free throw. The and-one total is unchanged for the
shooter. On an assisted and-one the passer's third of the basket shrinks
with it: about 0.37 moves from the passer to the scorer, who drew the foul.

**Bonus credit.** A foul counts toward its team's fouls in the period: Q1 to
Q4 separately, overtime counting with Q4 (FIBA). Technical fouls, and fouls
without a player, do not count. A foul committed while its team had fewer
than four fouls in the period moves `val` by `c_bonus` toward the team that
drew it. The partner rule gives the drawer `+c_bonus` and the fouler
`−c_bonus`; a foul with no player fouled that the walk credits gets no
step (amended 2026-12-26, as for trips). Offensive fouls count and are
credited the same way.

**Fitting the constants.** Per league, pooled over every loaded season,
refitted by script (not nightly):
- the five make rates above;
- `c_bonus`: the mean over the league's pre-bonus fouls of the smooth model's
  credit. That credit is `scale x m x` the rise in the expected number of
  bonus fouls still to come in the period, where:
  - fouls arrive at the league's team-foul rate per minute;
  - `m` = the extra value a foul in the bonus brings (the share of in-bonus
    fouls that bring a trip only because of the bonus, times a two-shot
    trip's R);
  - `scale` matches the model to the bonus value that actually followed.
  2025-26 Israeli: 0.47 fouls a minute, m = 0.16, scale 0.85, c_bonus 0.080.

## Approaches considered

1. **Add the trip and bonus terms to `val` only, inside `player_rating_plays()`
   (chosen).** It is one owner and one walk, and WPA and leverage are
   untouched. The terms are added to the points value before and after each
   play, so the credit rules and every downstream count stay as they are.
2. **Put the trip into the win-probability state as well.** WPA would then see
   the trip when it is awarded too. Rejected: it changes the model and every
   Gameflow number, and the user asked about True PIR.
3. **A post-processing adjustment in `player_rating_credits()`.** Rejected:
   the credits there are already split across players, and the bonus needs
   the foul count of the walk, so it would be a second walk (rule 1).

## Design

- **Constants table.** `basketball_test.player_rating_play_constants`:
  - primary key `league`;
  - columns `p_first`, `p_last`, `p_and1`, `p_special`, `p_tech`,
    `c_bonus`, the fit's inputs (`foul_rate`, `bonus_extra`, `scale`), the
    counts each rate came from, and `fitted_at`;
  - an EuroLeague row in the same table, since `player_rating_plays()` serves
    both leagues;
  - read through the function's `model` CTE. A missing row raises an error.
- **Fit script.** `scripts/fit_rating_play_constants.R`:
  - dry run by default; `CONFIRM_RATING_CONSTANTS=1` to write;
  - reads the play rows the walk reads (`df_pts_poss_lineups_longer_mv`
    Israeli, `euroleague.wpa_actions_v` EuroLeague), on port 5432;
  - prints the fit next to the numbers above;
  - after writing, re-rates every game of the league one season per
    transaction, through the existing rebuild path of
    `scripts/apply_player_rating.R` / `apply_player_rating_euro.R` (60
    games per transaction, as there), then advances the data versions;
  - a `--write` of a new win-probability fit already re-rates every game; it
    needs no change.
- **The walk.** In `player_rating_plays()`, the trip each free throw belongs
  to (its `pid` group, already used for `ft_last` and `special_foul`), the
  free throws still to come after each play, and each team's foul count per
  period. `p_before` / `p_after` gain the `R` term and the bonus step. Only
  `dp` (and so `val`) changes; `d`, `wpa` and `lev` are computed exactly as
  today.
- **Grants.** The new table takes the same grants as the tables
  `player_rating_plays()` already reads, in both the migration and
  `sql/security/` (a copied migration copies its GRANT lines). The security
  re-apply then runs with the user's OK, and the audit is read back for both
  leagues.

## Checks (each must be able to fail)

1. **WPA and leverage untouched:** for a full season in each league, every
   row of `player_rating_plays()` has the same `seq`, `action_id`, `player_id`,
   `kind`, `wpa` and `lev` as the function before the change (kept as
   `player_rating_plays__before` during the rehearsal).
2. **Shooter totals per trip:** for every trip with a foul, the foul-drawn
   credit plus the shooter's free-throw credits equal today's free-throw
   credits, within 1e-9. The exceptions are trips whose shooter is not the
   drawer, and technical trips; they are counted and listed.
3. **Fouler charge:** per game, the change in each team's `val` sum equals
   `−sum(R)` over the trips it conceded minus `c_bonus` times its pre-bonus
   fouls, plus `c_bonus` times the pre-bonus fouls it drew.
4. **Known plays:** one Israeli game with a hand-checked two-shot trip,
   and-one, technical, a three-shot trip and a fourth versus a fifth team foul.
   The function returns the values in the table above, to the stored rates.
5. **Foul count:** the count matches FIBA for an overtime game: overtime
   continues Q4's count.
6. **Missing constants:** with the league's row removed (inside a rolled-back
   transaction), the function raises an error rather than returning zeros.
7. **The existing pins pass** after the re-rate: `test-player-rating-db.R`
   (paths agree, centred, the EuroLeague twin).
8. **Timing:** `player_rating_plays()` per game within today's time + 20% on a
   full season in each league. The re-rate runs one season per transaction,
   timed on a rehearsal copy first.

## Rehearsal before apply

Everything runs first in a throwaway schema, as the win-probability steal
change did (`wp_dry`):
- the new function next to the old;
- checks 1 to 6 on 2025-26 in each league;
- a list of the 20 players whose True PIR moves most per game, with the
  reason (fouler charge or bonus).

The user sees that list and the timings, and says "apply" before anything
touches the live functions or tables.

## Left to the builder

- How the walk finds the trip of a free throw when its foul's `pid` points
  at a shot (and-ones) or when free throws are split across plays. Check 2
  decides whether any trip is mishandled.
- EuroLeague's foul and free-throw codes (its free-throw stoppage model,
  D41) as `wpa_actions_v` presents them.
- The migration number for EuroLeague (after the last in `euroleague/sql/`)
  and the order with the security re-apply.
- Where the trip and bonus terms sit in the SQL, as long as `d`, `wpa` and
  `lev` are computed exactly as today (check 1).
