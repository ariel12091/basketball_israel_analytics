-- shot_late_clock: basket.co.il's late-shot-clock flag (`parameters.lastSeconds`)
-- per shot, on every game since 2026-11-14. The ETL used to drop it:
-- actions_clean has no column for it and is emptied after each run. Written in
-- each game's load transaction by etl/shot_late_clock.R; earlier 2026-27 games
-- filled from basket.co.il's archive by scripts/apply_shot_late_clock.R.
-- A shot with no row = flag not in the feed (not known), never "not late".
-- NEVER add this table to etl/cold_storage.R COLD_TABLES.
-- Applied by scripts/apply_shot_late_clock.R (dry run by default).

CREATE TABLE IF NOT EXISTS basketball_test.shot_late_clock (
  game_id       integer NOT NULL,
  id            integer NOT NULL,
  is_late_clock boolean NOT NULL,
  PRIMARY KEY (game_id, id)
);

COMMENT ON TABLE basketball_test.shot_late_clock IS
  'basket.co.il lastSeconds flag per shot (games since 2026-11-14). Written by etl_full() Phase 2 (etl/shot_late_clock.R). Persistent, not cold storage.';

-- Read access as every other basketball_test table (sql/security/enable_readonly_rls.sql),
-- so no full security re-apply is needed.
GRANT SELECT ON basketball_test.shot_late_clock TO app_readonly;
ALTER TABLE basketball_test.shot_late_clock ENABLE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS app_readonly_select_all ON basketball_test.shot_late_clock;
CREATE POLICY app_readonly_select_all ON basketball_test.shot_late_clock
  FOR SELECT TO app_readonly USING (true);
