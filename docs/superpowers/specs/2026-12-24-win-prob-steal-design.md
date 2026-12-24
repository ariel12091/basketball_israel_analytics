# Win probability: the ball after a steal

Agreed with the user on 2026-12-24 ("Fit it in the model", "Let's go").

## Why

A possession that starts right after a steal scores more than an ordinary one:
Israeli 2025-26, 1.32 points against 1.107 on average (58% of them fast
breaks), while a dead-ball turnover is followed by 1.08. The PIR-replacement
study (A) priced a steal and a live-ball turnover with that extra 0.21 points;
the user asked for the same in WPA. Player WPA and Gameflow's win-chance line
read one model, so the steal goes into the model, not into WPA alone: otherwise
the line and the player breakdown would disagree after every steal (about one
possession in ten) and the nightly check that they agree would fail.

## Approaches considered

1. **Fit it inside the model (chosen).** A new input, `after_steal`, and a new
   constant, `steal_value`, fitted with sigma, c and b on every possession of
   both leagues. One owner, one fit, both leagues. Costs a refit, which moves
   every win chance slightly.
2. Measure it from next-possession points and store it beside fit 9. Less work,
   but a points measure inside a model fitted on results.
3. WPA only. Smallest, but Gameflow and the player breakdown would disagree.

## Design

- `win_prob_states()` returns `after_steal`: the possession starts right after
  the other team's possession ended with a turnover that has a steal (Israeli:
  a steal row whose `parent_action_id` is that turnover; EuroLeague: the
  steal-turnover pairing of `euroleague.wpa_actions_v`), in the same period.
- `win_prob_model.steal_value` (default 0, so fit 9 and older are unchanged).
- `win_prob_value(m, margin, ball, after_steal, t, mu)` adds
  `steal_value x ball` when `after_steal`. `wpa_state_value()` passes it on; a
  loose ball is never right after a steal.
- `game_win_probability()` passes the flag; `player_wpa_plays()` carries the
  value from a stolen turnover to the next play (the turnover's partner is a
  steal, as credited today).
- `scripts/fit_win_probability.R` fits `sv` with sigma, c and b, one value for
  both leagues, and stores it as `steal_value`.
- `docs/shared_definitions.md`: Win probability and Player WPA rows.

## How it ships

1. Dry run in a throwaway schema, `wp_dry` (`scripts/apply_win_prob_steal.R`,
   checks by `scripts/apply_player_wpa.R` with `WPA_SCHEMA=wp_dry`): with fit 9
   every game's win chance and the season's credits are identical to the live
   ones. A rolled-back migration in the live schema would lock the model table
   for the whole run and stall Gameflow reads.
2. Dump the new states, fit offline (`WIN_PROB_STATES`, `FIT_OUT`), check the
   fit out of sample.
3. Dry run with the new fit active in `wp_dry`: zero-sum, pairs, possession
   agreement, assists, rosters, overtime, time.
4. Apply (user says "apply"): the migration in one short transaction
   (`--apply`, numbers unchanged under fit 9), then
   `scripts/fit_win_probability.R --write` makes the new fit active.
5. Web: nothing reads the formula; Gameflow and the chat read the functions.
   The data version is advanced after the new fit is active.

## Left to the builder

- Steals whose partner is on the same team (WPA drops them) still set the
  states flag; expected to be rare.
- `wpa_actions_v` is per game; the all-games states read for the fit is slower.
