-- Whole counts for Player Stats (docs/shared_definitions.md, "Player counts
-- from plays"). Two tables, filled by refresh_player_game_counts_for_games();
-- EuroLeague's twin is euroleague/sql/077_player_counts.sql. Apply with
-- scripts/apply_player_counts.R.

-- One row per tagged play: a turnover with a steal on it, or a made basket
-- with an assist.
CREATE TABLE IF NOT EXISTS basketball_test.player_play_tags (
  game_id int4 NOT NULL,
  action_id int4 NOT NULL,
  tov_live boolean NOT NULL,
  fgm_ast boolean NOT NULL,
  PRIMARY KEY (game_id, action_id)
);

-- One row per player and game. clutch_* = inside the standard window (5
-- points, last 5:00, overtime whole).
CREATE TABLE IF NOT EXISTS basketball_test.player_game_counts (
  game_id int4 NOT NULL,
  team_id int4 NOT NULL,
  player_id int4 NOT NULL,
  is_starter boolean NOT NULL,
  plus_minus int4 NOT NULL,
  dunks int4 NOT NULL,
  tov_live int4 NOT NULL,
  fgm_ast int4 NOT NULL,
  clutch_tov_live int4 NOT NULL,
  clutch_fgm_ast int4 NOT NULL,
  PRIMARY KEY (game_id, team_id, player_id)
);

-- The readers run as app_readonly (SECURITY INVOKER), so it needs both tables;
-- the same policy sql/security/enable_readonly_rls.sql gives every base table.
DO $$
DECLARE v_table text;
BEGIN
  FOREACH v_table IN ARRAY ARRAY['player_play_tags', 'player_game_counts'] LOOP
    EXECUTE format('ALTER TABLE basketball_test.%I ENABLE ROW LEVEL SECURITY', v_table);
    EXECUTE format('REVOKE ALL ON basketball_test.%I FROM PUBLIC', v_table);
    EXECUTE format('GRANT SELECT ON basketball_test.%I TO app_readonly, service_role', v_table);
    EXECUTE format('DROP POLICY IF EXISTS app_readonly_select_all ON basketball_test.%I', v_table);
    EXECUTE format('CREATE POLICY app_readonly_select_all ON basketball_test.%I FOR SELECT TO app_readonly USING (true)', v_table);
  END LOOP;
END $$;
