-- refresh_player_game_counts_for_games(p_game_ids): player_play_tags and
-- player_game_counts for these games. NULL = every game; an empty array =
-- nothing. Called by refresh_player_stats_actions_for_games(), whose rows it
-- reads. Definitions: docs/shared_definitions.md, "Player counts from plays".
CREATE OR REPLACE FUNCTION basketball_test.refresh_player_game_counts_for_games(p_game_ids int4[])
RETURNS bigint
LANGUAGE plpgsql
SET plan_cache_mode = force_custom_plan
AS $$
DECLARE
  v_ids int4[] := p_game_ids;
  v_rows bigint;
BEGIN
  IF v_ids IS NULL THEN
    v_ids := ARRAY(SELECT DISTINCT a.game_id FROM basketball_test.player_stats_actions_by_game a ORDER BY 1);
  END IF;
  IF cardinality(v_ids) = 0 THEN RETURN 0; END IF;

  DELETE FROM basketball_test.player_play_tags t WHERE t.game_id = ANY (v_ids);
  DELETE FROM basketball_test.player_game_counts c WHERE c.game_id = ANY (v_ids);

  -- A steal hangs off its turnover and an assist off its made basket. An
  -- assist on a foul (a pass that led to free throws) tags nothing.
  INSERT INTO basketball_test.player_play_tags (game_id, action_id, tov_live, fgm_ast)
  SELECT p.game_id, p.id, bool_or(c.type = 'steal'), bool_or(c.type = 'assist')
  FROM basketball_test.df_pts_poss_lineups_longer_mv c
  JOIN basketball_test.df_pts_poss_lineups_longer_mv p
    ON p.game_id = c.game_id AND p.id = c.parent_action_id AND p.type_lineup = 'offense'
  WHERE c.game_id = ANY (v_ids) AND p.game_id = ANY (v_ids)
    AND ((c.type = 'steal' AND p.type = 'turnover')
         OR (c.type = 'assist' AND p.type = 'shot' AND p.parameters_made = 'made'))
  GROUP BY p.game_id, p.id;

  INSERT INTO basketball_test.player_game_counts (
    game_id, team_id, player_id, is_starter, plus_minus, dunks,
    tov_live, fgm_ast, clutch_tov_live, clutch_fgm_ast)
  WITH tagged AS (
    SELECT a.game_id, a.team_id, a.action_player_id AS player_id,
           (a.turnovers > 0 AND t.tov_live) AS is_live, (a.fgm > 0 AND t.fgm_ast) AS is_ast,
           (a.is_overtime OR (a.regulation_seconds_remaining <= 300 AND a.pre_abs_margin <= 5)) AS in_clutch
    FROM basketball_test.player_play_tags t
    JOIN basketball_test.player_stats_actions_by_game a
      ON a.game_id = t.game_id AND a.action_id = t.action_id
    WHERE t.game_id = ANY (v_ids) AND a.type_lineup = 'offense' AND a.action_player_id > 0
  ),
  plays AS (
    SELECT g.game_id, g.team_id, g.player_id,
           count(*) FILTER (WHERE g.is_live) AS tov_live,
           count(*) FILTER (WHERE g.is_ast) AS fgm_ast,
           count(*) FILTER (WHERE g.is_live AND g.in_clutch) AS clutch_tov_live,
           count(*) FILTER (WHERE g.is_ast AND g.in_clutch) AS clutch_fgm_ast
    FROM tagged g
    GROUP BY g.game_id, g.team_id, g.player_id
  ),
  made_dunks AS (
    SELECT d.game_id, d.team_id, d.player_id, count(*) AS dunks
    FROM basketball_test.df_pts_poss_lineups_longer_mv d
    WHERE d.game_id = ANY (v_ids) AND d.type_lineup = 'offense' AND d.type = 'shot'
      AND d.parameters_made = 'made' AND d.parameters_type IN ('dunk', 'allyhoop')
      AND d.player_id > 0
    GROUP BY d.game_id, d.team_id, d.player_id
  ),
  lineup_margin AS (
    -- +/- follows the floor (rule 6): the physical lineup at each point
    SELECT d.game_id, d.team_id, d.lineup_hash,
           sum(CASE d.type_lineup WHEN 'offense' THEN d.team_score ELSE -d.team_score END) AS margin
    FROM basketball_test.df_pts_poss_lineups_longer_mv d
    WHERE d.game_id = ANY (v_ids) AND d.type_lineup IN ('offense', 'defense') AND d.team_score > 0
    GROUP BY d.game_id, d.team_id, d.lineup_hash
  ),
  lineup_players AS (
    SELECT DISTINCT ll.game_id, ll.team_id, ll.lineup_hash, ll.player_id
    FROM basketball_test.lineups_lookup ll
    WHERE ll.game_id = ANY (v_ids) AND COALESCE(ll.is_on_verdict, 0)::int = 1
  ),
  floor AS (
    SELECT m.game_id, m.team_id, lp.player_id, sum(m.margin) AS plus_minus
    FROM lineup_margin m
    JOIN lineup_players lp
      ON lp.game_id = m.game_id AND lp.team_id = m.team_id AND lp.lineup_hash = m.lineup_hash
    GROUP BY m.game_id, m.team_id, lp.player_id
  ),
  roster AS (
    SELECT fr.game_id::int4 AS game_id, fr.team_id::int4 AS team_id, fr.player_id::int4 AS player_id,
           bool_or(COALESCE(fr.starter, FALSE)) AS is_starter
    FROM basketball_test.full_rosters fr
    WHERE fr.game_id = ANY (v_ids) AND fr.player_id > 0
    GROUP BY 1, 2, 3
  )
  SELECT r.game_id, r.team_id, r.player_id, r.is_starter,
         COALESCE(f.plus_minus, 0)::int4, COALESCE(k.dunks, 0)::int4,
         COALESCE(p.tov_live, 0)::int4, COALESCE(p.fgm_ast, 0)::int4,
         COALESCE(p.clutch_tov_live, 0)::int4, COALESCE(p.clutch_fgm_ast, 0)::int4
  FROM roster r
  LEFT JOIN plays p USING (game_id, team_id, player_id)
  LEFT JOIN made_dunks k USING (game_id, team_id, player_id)
  LEFT JOIN floor f USING (game_id, team_id, player_id);

  GET DIAGNOSTICS v_rows = ROW_COUNT;
  RETURN v_rows;
END;
$$;
