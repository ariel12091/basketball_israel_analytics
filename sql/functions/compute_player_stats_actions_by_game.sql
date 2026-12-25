-- The return type gained credit_lineup_hash on 2026-10-12 and the player-rating
-- columns (pf ... val_abs) on 2026-12-25, so the function has to be dropped
-- before it can be re-created.
DROP FUNCTION IF EXISTS basketball_test.compute_player_stats_actions_by_game(int4[]);

CREATE OR REPLACE FUNCTION basketball_test.compute_player_stats_actions_by_game(
  p_game_ids int4[] DEFAULT NULL
)
RETURNS TABLE (
  game_year int4,
  game_id int4,
  team_id int4,
  action_id int4,
  lineup_hash text,
  segment_id bigint,
  event_elapsed_seconds numeric,
  type_lineup text,
  possession_flag int2,
  action_player_id int4,
  points int2,
  oreb int2,
  dreb int2,
  assists int2,
  steals int2,
  blocks int2,
  deflections int2,
  turnovers int2,
  fgm int2,
  fga int2,
  fg3_made int2,
  fg3_att int2,
  ftm int2,
  ft_attempts int2,
  shot_ts_possession int2,
  personal_ft_trip_id int4,
  is_overtime boolean,
  regulation_seconds_remaining numeric,
  pre_margin int4,
  pre_abs_margin int4,
  pre_status int2,
  credit_lineup_hash text,
  pf int4,
  fd int4,
  blka int4,
  used_poss int4,
  val_raw double precision,
  lev_raw double precision,
  lev_abs_w double precision,
  val_abs double precision
)
LANGUAGE sql
STABLE
AS $$
WITH source_games AS (
  SELECT DISTINCT fs.game_year::int4, fs.game_id::int4, fs.team_id::int4
  FROM basketball_test.final_schedule_mv fs
  WHERE p_game_ids IS NULL OR fs.game_id = ANY(p_game_ids)
),
source_actions AS MATERIALIZED (
  SELECT d.*, sg.game_year
  FROM basketball_test.df_pts_poss_lineups_longer_mv d
  JOIN source_games sg
    ON sg.game_id = d.game_id
   AND sg.team_id = d.team_id
),
-- the first free throw of each personal or unsportsmanlike trip (a used possession)
trip_first AS (
  SELECT d.game_id, d.team_id, d.parent_action_id, min(d.id) AS first_id
  FROM source_actions d
  WHERE d.type = 'freeThrow' AND d.type_lineup = 'offense'
    AND (d.parent_foul_type = 'personal' OR d.parent_foul_type LIKE 'unsportsmanlike%')
  GROUP BY d.game_id, d.team_id, d.parent_action_id
),
credits AS MATERIALIZED (
  SELECT * FROM basketball_test.player_rating_credits(p_game_ids)
)
SELECT
  a.game_year,
  a.game_id::int4,
  a.team_id::int4,
  a.id::int4,
  a.lineup_hash,
  a.segment_id::bigint,
  a.event_elapsed_seconds::numeric,
  a.type_lineup,
  CASE WHEN a.type_lineup = 'offense' AND a.final_end_poss THEN 1 ELSE 0 END::int2,
  a.player_id::int4,
  CASE
    WHEN a.type = 'shot' AND a.parameters_made = 'made' AND a.type_lineup = 'offense'
      THEN COALESCE(a.parameters_points, 0)
    WHEN a.type = 'freeThrow' AND a.parameters_made = 'made' AND a.type_lineup = 'offense'
      THEN 1
    ELSE 0
  END::int2,
  CASE WHEN a.type = 'rebound' AND a.type_lineup = 'offense'
             AND a.parameters_type = 'offensive' THEN 1 ELSE 0 END::int2,
  CASE WHEN a.type = 'rebound' AND a.type_lineup = 'defense'
             AND a.parameters_type = 'defensive' THEN 1 ELSE 0 END::int2,
  CASE WHEN a.type = 'assist' AND a.type_lineup = 'offense' THEN 1 ELSE 0 END::int2,
  CASE WHEN a.type = 'steal' AND a.type_lineup = 'defense' THEN 1 ELSE 0 END::int2,
  CASE WHEN a.type = 'block' AND a.type_lineup = 'defense' THEN 1 ELSE 0 END::int2,
  CASE WHEN a.type = 'deflection' AND a.type_lineup = 'defense' THEN 1 ELSE 0 END::int2,
  CASE WHEN a.type = 'turnover' AND a.type_lineup = 'offense' THEN 1 ELSE 0 END::int2,
  CASE WHEN a.type = 'shot' AND a.parameters_made = 'made'
             AND a.type_lineup = 'offense' THEN 1 ELSE 0 END::int2,
  CASE WHEN a.type = 'shot' AND a.type_lineup = 'offense' THEN 1 ELSE 0 END::int2,
  CASE WHEN a.type = 'shot' AND a.parameters_made = 'made'
             AND a.parameters_points = 3 AND a.type_lineup = 'offense' THEN 1 ELSE 0 END::int2,
  CASE WHEN a.type = 'shot' AND a.parameters_points = 3
             AND a.type_lineup = 'offense' THEN 1 ELSE 0 END::int2,
  CASE WHEN a.type = 'freeThrow' AND a.parameters_made = 'made'
             AND a.type_lineup = 'offense' THEN 1 ELSE 0 END::int2,
  CASE WHEN a.type = 'freeThrow' AND a.type_lineup = 'offense' THEN 1 ELSE 0 END::int2,
  CASE WHEN a.type = 'shot' AND a.type_lineup = 'offense' THEN 1 ELSE 0 END::int2,
  CASE WHEN a.type_lineup = 'offense' AND a.type = 'freeThrow'
        AND a.parent_foul_type = 'personal' THEN a.parent_action_id END::int4,
  (a.quarter > 4),
  a.end_game_seconds_remaining::numeric,
  (
    CASE
      WHEN a.type_lineup = 'offense'
        THEN (COALESCE(a.own_team_score, 0) - COALESCE(a.team_score, 0))
             - COALESCE(a.opp_team_score, 0)
      ELSE COALESCE(a.own_team_score, 0)
           - (COALESCE(a.opp_team_score, 0) - COALESCE(a.team_score, 0))
    END
  )::int4,
  ABS(
    CASE
      WHEN a.type_lineup = 'offense'
        THEN (COALESCE(a.own_team_score, 0) - COALESCE(a.team_score, 0))
             - COALESCE(a.opp_team_score, 0)
      ELSE COALESCE(a.own_team_score, 0)
           - (COALESCE(a.opp_team_score, 0) - COALESCE(a.team_score, 0))
    END
  )::int4,
  SIGN(
    CASE
      WHEN a.type_lineup = 'offense'
        THEN (COALESCE(a.own_team_score, 0) - COALESCE(a.team_score, 0))
             - COALESCE(a.opp_team_score, 0)
      ELSE COALESCE(a.own_team_score, 0)
           - (COALESCE(a.opp_team_score, 0) - COALESCE(a.team_score, 0))
    END
  )::int2,
  a.credit_lineup_hash,
  CASE WHEN a.type = 'foul' AND a.type_lineup = 'defense' THEN 1 ELSE 0 END::int4,
  CASE WHEN a.type = 'foul-drawn' AND a.type_lineup = 'offense' THEN 1 ELSE 0 END::int4,
  CASE WHEN a.type = 'shot' AND a.parameters_made = 'blocked' AND a.type_lineup = 'offense' THEN 1 ELSE 0 END::int4,
  CASE WHEN a.type_lineup = 'offense' AND a.type IN ('shot', 'turnover') THEN 1
       WHEN tf.first_id IS NOT NULL THEN 1 ELSE 0 END::int4,
  COALESCE(cr.val_raw, 0)::double precision,
  COALESCE(cr.lev_raw, 0)::double precision,
  COALESCE(cr.lev_abs_w, 0)::double precision,
  COALESCE(cr.val_abs, 0)::double precision
FROM source_actions a
LEFT JOIN trip_first tf
  ON tf.game_id = a.game_id AND tf.team_id = a.team_id AND tf.first_id = a.id
LEFT JOIN credits cr
  ON cr.game_id = a.game_id AND cr.team_id = a.team_id
 AND cr.action_id = a.id AND cr.player_id = a.player_id
$$;
