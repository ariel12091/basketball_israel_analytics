-- shot_zones.is_late_clock: basket.co.il's late-shot-clock flag
-- (`parameters.lastSeconds`) per shot, on every game since 2026-11-14. The ETL
-- used to drop it: actions_clean has no column for it and is emptied after
-- each run. Written in each game's load transaction by etl/shot_late_clock.R;
-- earlier 2026-27 games filled from basket.co.il's archive by
-- scripts/apply_shot_late_clock.R. NULL = not in the feed (not known).
--
-- shot_zones then holds two-point shots too, so is_corner3 becomes nullable
-- (NULL = no corner flag: a two-pointer, or a three without coordinates).
-- Every reader joins it for three-point shots only and counts
-- `is_corner3 IS TRUE` / `IS NOT NULL`, so their numbers do not move.
-- Both statements change the catalogue only (no table rewrite).
-- Applied by scripts/apply_shot_late_clock.R (dry run by default).

ALTER TABLE basketball_test.shot_zones ADD COLUMN IF NOT EXISTS is_late_clock boolean;
ALTER TABLE basketball_test.shot_zones ALTER COLUMN is_corner3 DROP NOT NULL;

COMMENT ON TABLE basketball_test.shot_zones IS
  'Per-shot flags. is_corner3: 3PT corner from actions_clean coords (y<=285 raw), NULL for 2PT or no coords. is_late_clock: basket.co.il lastSeconds (games since 2026-11-14), NULL = not known. Written in ETL Phase 2. Persistent - not cold storage.';
