CREATE OR REPLACE FUNCTION basketball_test.refresh_player_four_factors_by_game_for_games(game_ids int4[])
RETURNS bigint
LANGUAGE plpgsql
AS $$
DECLARE
  inserted_count bigint := 0;
BEGIN
  IF game_ids IS NULL THEN
    DELETE FROM basketball_test.player_four_factors_by_game;
  ELSE
    DELETE FROM basketball_test.player_four_factors_by_game
    WHERE game_id = ANY(game_ids);
  END IF;

  INSERT INTO basketball_test.player_four_factors_by_game (
    player_id, team_id, game_id, game_year, is_on_key, type_lineup,
    num_starters, own_starters, opp_starters, total_points, total_poss,
    ts_poss_count, oreb_count, oreb_opportunities, tov_count, steal_count, deflection_count,
    total_ft_attempts, total_fga, total_fgm, total_fg3_made,
    player_ts_poss_count, player_tov_count, minutes,
    fg2_made, fg2_att, fg3_made, fg3_att,
    layup_made, layup_att, dunk_made, dunk_att, c3_made, c3_att, c3_known_att,
    onoff_minutes
  )
  WITH clean_stats AS (
    SELECT
      d.id,
      d.game_id,
      sy.game_year,
      d.team_id,
      d.lineup_hash,
      d.team_score,
      d.type,
      d.parameters_type,
      d.parameters_made,
      d.parameters_points,
      d.player_id AS action_player_id,
      d.pct_ft,
      d.parent_action_id,
      d.parent_foul_type,
      d.type_lineup,
      d.own_starters,
      d.opp_starters,
      d.segment_id,
      d.credit_lineup_hash,
      d.credit_own_starters,
      d.credit_opp_starters,
      d.credit_segment_id,
      d.end_game_seconds_remaining,
      d.segment_seconds,
      CASE WHEN d.final_end_poss IS TRUE THEN 1 ELSE 0 END AS final_end_flag
    FROM basketball_test.df_pts_poss_lineups_longer_mv d
    -- The season once per play, read by every step below (each joined the
    -- schedule again for it).
    JOIN basketball_test.schedule sy ON sy.game_id = d.game_id
    WHERE game_ids IS NULL OR d.game_id = ANY(game_ids)
  ),
  target_team_years AS (
    -- The team-seasons the refreshed games belong to: only their pairings can
    -- meet these games' plays (2026-12-22; it built every season's, 180k rows,
    -- for each call).
    SELECT DISTINCT cs.team_id, cs.game_year
    FROM clean_stats cs
  ),
  base0 AS (
    -- Pairings are kept per season: a lineup that recurs in a later season must
    -- not give a player rows in the earlier one (players 1640 and 2035, 2025-26).
    SELECT DISTINCT
      ll.player_id,
      ll.team_id,
      ll.lineup_hash,
      ls.game_year,
      COALESCE(ll.is_on_verdict, 0::numeric)::integer AS is_on_key
    FROM basketball_test.lineups_lookup ll
    JOIN basketball_test.schedule ls ON ls.game_id = ll.game_id
    JOIN target_team_years ty
      ON ty.team_id = ll.team_id
     AND ty.game_year = ls.game_year
  ),
  lineup_stats AS (
    SELECT
      cs.game_id,
      cs.game_year,
      cs.team_id,
      cs.lineup_hash,
      cs.type_lineup,
      cs.own_starters,
      cs.opp_starters,
      SUM(CASE WHEN cs.type = 'shot' AND cs.parameters_points = 2 AND cs.parameters_made = 'made' THEN 1 ELSE 0 END) AS fg2_made,
      SUM(CASE WHEN cs.type = 'shot' AND cs.parameters_points = 2 THEN 1 ELSE 0 END) AS fg2_att,
      SUM(CASE WHEN cs.type = 'shot' AND cs.parameters_points = 3 AND cs.parameters_made = 'made' THEN 1 ELSE 0 END) AS fg3_made,
      SUM(CASE WHEN cs.type = 'shot' AND cs.parameters_points = 3 THEN 1 ELSE 0 END) AS fg3_att,
      SUM(CASE WHEN cs.type = 'shot' AND cs.parameters_points = 2 AND cs.parameters_type = 'lay-up' AND cs.parameters_made = 'made' THEN 1 ELSE 0 END) AS layup_made,
      SUM(CASE WHEN cs.type = 'shot' AND cs.parameters_points = 2 AND cs.parameters_type = 'lay-up' THEN 1 ELSE 0 END) AS layup_att,
      SUM(CASE WHEN cs.type = 'shot' AND cs.parameters_points = 2 AND cs.parameters_type IN ('dunk', 'allyhoop') AND cs.parameters_made = 'made' THEN 1 ELSE 0 END) AS dunk_made,
      SUM(CASE WHEN cs.type = 'shot' AND cs.parameters_points = 2 AND cs.parameters_type IN ('dunk', 'allyhoop') THEN 1 ELSE 0 END) AS dunk_att,
      SUM(CASE WHEN cs.type = 'shot' AND cs.parameters_points = 3 AND z.is_corner3 IS TRUE AND cs.parameters_made = 'made' THEN 1 ELSE 0 END) AS c3_made,
      SUM(CASE WHEN cs.type = 'shot' AND cs.parameters_points = 3 AND z.is_corner3 IS TRUE THEN 1 ELSE 0 END) AS c3_att,
      SUM(CASE WHEN cs.type = 'shot' AND cs.parameters_points = 3 AND z.is_corner3 IS NOT NULL THEN 1 ELSE 0 END) AS c3_known_att
    FROM clean_stats cs
    LEFT JOIN basketball_test.shot_zones z ON z.game_id = cs.game_id AND z.id = cs.id
    GROUP BY cs.game_id, cs.game_year, cs.team_id, cs.lineup_hash, cs.type_lineup, cs.own_starters, cs.opp_starters
  ),
  onoff_lineup_segments AS (
    SELECT
      cs.game_id,
      cs.team_id,
      cs.lineup_hash,
      cs.own_starters,
      cs.opp_starters,
      cs.segment_id,
      MAX(cs.segment_seconds)::numeric AS seg_seconds
    FROM clean_stats cs
    WHERE cs.lineup_hash IS NOT NULL
      AND cs.segment_id IS NOT NULL
      AND cs.segment_seconds IS NOT NULL
    GROUP BY cs.game_id, cs.team_id, cs.lineup_hash, cs.own_starters, cs.opp_starters, cs.segment_id
  ),
  onoff_lineup_minutes AS (
    SELECT
      game_id,
      team_id,
      lineup_hash,
      own_starters,
      opp_starters,
      ROUND(SUM(seg_seconds) / 60.0, 3) AS minutes
    FROM onoff_lineup_segments
    GROUP BY game_id, team_id, lineup_hash, own_starters, opp_starters
  ),
  lineup_totals AS (
    SELECT * FROM lineup_stats
    UNION ALL
    -- Time-only slices still need an offense row for the on/off minute payload.
    SELECT lm.game_id, s.game_year, lm.team_id, lm.lineup_hash,
           'offense'::text, lm.own_starters, lm.opp_starters,
           0::bigint, 0::bigint, 0::bigint, 0::bigint,
           0::bigint, 0::bigint, 0::bigint, 0::bigint,
           0::bigint, 0::bigint, 0::bigint
    FROM onoff_lineup_minutes lm
    JOIN basketball_test.schedule s USING (game_id)
    WHERE NOT EXISTS (
      SELECT 1 FROM lineup_stats ls
      WHERE ls.game_id = lm.game_id AND ls.team_id = lm.team_id
        AND ls.lineup_hash = lm.lineup_hash AND ls.type_lineup = 'offense'
        AND ls.own_starters IS NOT DISTINCT FROM lm.own_starters
        AND ls.opp_starters IS NOT DISTINCT FROM lm.opp_starters
    )
  ),
  onoff_player AS (
    SELECT
      b0.player_id,
      b0.team_id,
      lt.game_id,
      lt.game_year,
      b0.is_on_key,
      lt.type_lineup,
      lt.own_starters,
      lt.opp_starters,
      SUM(lt.fg2_made) AS fg2_made,
      SUM(lt.fg2_att) AS fg2_att,
      SUM(lt.fg3_made) AS fg3_made,
      SUM(lt.fg3_att) AS fg3_att,
      SUM(lt.layup_made) AS layup_made,
      SUM(lt.layup_att) AS layup_att,
      SUM(lt.dunk_made) AS dunk_made,
      SUM(lt.dunk_att) AS dunk_att,
      SUM(lt.c3_made) AS c3_made,
      SUM(lt.c3_att) AS c3_att,
      SUM(lt.c3_known_att) AS c3_known_att,
      SUM(CASE WHEN lt.type_lineup = 'offense'
               THEN COALESCE(lm.minutes, 0) ELSE 0 END) AS onoff_minutes
    FROM base0 b0
    JOIN lineup_totals lt
      ON lt.lineup_hash = b0.lineup_hash
     AND lt.team_id = b0.team_id
     AND lt.game_year = b0.game_year
    LEFT JOIN onoff_lineup_minutes lm
      ON lm.game_id = lt.game_id
     AND lm.team_id = lt.team_id
     AND lm.lineup_hash = lt.lineup_hash
     AND lm.own_starters = lt.own_starters
     AND lm.opp_starters = lt.opp_starters
    GROUP BY b0.player_id, b0.team_id, lt.game_id, lt.game_year, b0.is_on_key,
             lt.type_lineup, lt.own_starters, lt.opp_starters
  ),
  combined_data AS (
    SELECT
      b0.player_id,
      b0.team_id,
      b0.is_on_key,
      cs.game_year,
      cs.game_id,
      cs.type_lineup,
      cs.credit_own_starters AS num_starters,
      cs.credit_own_starters AS own_starters,
      cs.credit_opp_starters AS opp_starters,
      cs.team_score,
      cs.final_end_flag,
      cs.type,
      cs.parameters_type,
      cs.parameters_made,
      cs.parameters_points,
      cs.action_player_id,
      cs.pct_ft,
      cs.parent_action_id,
      cs.parent_foul_type,
      cs.credit_segment_id AS segment_id,
      cs.end_game_seconds_remaining,
      cs.segment_seconds
    FROM base0 b0
    JOIN clean_stats cs
      ON b0.lineup_hash = cs.credit_lineup_hash
     AND b0.team_id = cs.team_id
     AND b0.game_year = cs.game_year
  ),
  floor_data AS (
    SELECT
      b0.player_id,
      b0.team_id,
      b0.is_on_key,
      cs.game_year,
      cs.game_id,
      cs.own_starters AS num_starters,
      cs.own_starters,
      cs.opp_starters,
      cs.segment_id,
      cs.segment_seconds
    FROM base0 b0
    JOIN clean_stats cs
      ON b0.lineup_hash = cs.lineup_hash
     AND b0.team_id = cs.team_id
     AND b0.game_year = cs.game_year
  ),
  segment_times AS (
    SELECT
      cd.player_id,
      cd.team_id,
      cd.game_id,
      cd.game_year,
      cd.is_on_key,
      cd.num_starters,
      cd.own_starters,
      cd.opp_starters,
      cd.segment_id,
      MAX(cd.segment_seconds) AS stint_seconds
    FROM floor_data cd
    WHERE cd.segment_id IS NOT NULL
      AND cd.segment_seconds IS NOT NULL
    GROUP BY cd.player_id, cd.team_id, cd.game_id, cd.game_year,
             cd.is_on_key, cd.num_starters, cd.own_starters, cd.opp_starters,
             cd.segment_id
  ),
  player_minutes AS (
    SELECT
      player_id, team_id, game_id, game_year, is_on_key,
      num_starters, own_starters, opp_starters,
      SUM(stint_seconds) / 60.0 AS minutes
    FROM segment_times
    GROUP BY player_id, team_id, game_id, game_year, is_on_key,
             num_starters, own_starters, opp_starters
  ),
  segment_stats AS (
    SELECT
      cd.player_id,
      cd.team_id,
      cd.game_id,
      cd.game_year,
      cd.is_on_key,
      cd.type_lineup,
      cd.num_starters,
      cd.own_starters,
      cd.opp_starters,
      cd.segment_id,
      sum(cd.team_score)       AS total_points,
      sum(cd.final_end_flag)   AS total_poss,
      count(CASE WHEN cd.type = 'shot' THEN 1 END)
        + count(DISTINCT CASE
            WHEN cd.type = 'freeThrow'
              AND cd.parent_foul_type = 'personal'
            THEN cd.parent_action_id
          END)                 AS ts_poss_count,
      count(CASE WHEN cd.type = 'rebound' AND cd.parameters_type = 'offensive' THEN 1 END) AS oreb_count,
      count(CASE
        WHEN cd.type = 'shot' AND cd.parameters_made IN ('missed', 'blocked') THEN 1
        WHEN cd.type = 'freeThrow' AND cd.parameters_made = 'missed'
          AND cd.pct_ft = 1::numeric
          AND cd.parent_foul_type = 'personal' THEN 1
      END)                     AS oreb_opportunities,
      count(CASE WHEN cd.type = 'turnover' THEN 1 END) AS tov_count,
      count(CASE WHEN cd.type = 'steal' THEN 1 END) AS steal_count,
      count(CASE WHEN cd.type = 'deflection' THEN 1 END) AS deflection_count,
      count(CASE WHEN cd.type = 'freeThrow' THEN 1 END) AS total_ft_attempts,
      count(CASE WHEN cd.type = 'shot' THEN 1 END) AS total_fga,
      count(CASE WHEN cd.type = 'shot' AND cd.parameters_made = 'made' THEN 1 END) AS total_fgm,
      count(CASE WHEN cd.type = 'shot' AND cd.parameters_made = 'made' AND cd.parameters_points = 3 THEN 1 END) AS total_fg3_made,
      count(CASE WHEN cd.action_player_id = cd.player_id AND cd.type = 'shot' AND cd.type_lineup = 'offense' THEN 1 END)
        + count(DISTINCT CASE
            WHEN cd.action_player_id = cd.player_id
              AND cd.type = 'freeThrow'
              AND cd.type_lineup = 'offense'
              AND cd.parent_foul_type = 'personal'
            THEN cd.parent_action_id
          END) AS player_ts_poss_count,
      count(CASE
        WHEN cd.action_player_id = cd.player_id
          AND cd.type = 'turnover'
          AND cd.type_lineup = 'offense'
        THEN 1
      END) AS player_tov_count
    FROM combined_data cd
    GROUP BY cd.player_id, cd.team_id, cd.game_id, cd.game_year, cd.is_on_key,
             cd.type_lineup, cd.num_starters, cd.own_starters, cd.opp_starters,
             cd.segment_id
  ),
  ff_parts AS (
    -- Event slices and floor-time slices stacked, never joined (2026-12-22).
    -- A slice's minutes land on its offense row; a slice with floor time but no
    -- offense event still gets an offense row, with zero counts and its
    -- minutes (as sub_lineups_by_day and lineup_four_factors_by_game do).
    -- Before, minutes were joined on with = and the missing offense rows found
    -- by NOT EXISTS, both on the full slice key: a slice whose starters are
    -- unknown (NULL) matched nothing, so its minutes came as a row of their
    -- own. null_slice keeps that.
    SELECT
      ss.player_id, ss.team_id, ss.game_id, ss.game_year, ss.is_on_key,
      ss.type_lineup, ss.num_starters, ss.own_starters, ss.opp_starters,
      0 AS null_slice,
      TRUE AS is_event,
      ss.total_points, ss.total_poss, ss.ts_poss_count, ss.oreb_count,
      ss.oreb_opportunities, ss.tov_count, ss.steal_count, ss.deflection_count,
      ss.total_ft_attempts, ss.total_fga, ss.total_fgm, ss.total_fg3_made,
      ss.player_ts_poss_count, ss.player_tov_count,
      NULL::numeric AS minutes
    FROM segment_stats ss
    UNION ALL
    SELECT
      pm.player_id, pm.team_id, pm.game_id, pm.game_year, pm.is_on_key,
      'offense'::text, pm.num_starters, pm.own_starters, pm.opp_starters,
      CASE WHEN pm.num_starters IS NULL OR pm.own_starters IS NULL
             OR pm.opp_starters IS NULL THEN 1 ELSE 0 END,
      FALSE,
      NULL, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
      pm.minutes
    FROM player_minutes pm
  ),
  ff AS (
  SELECT
    fp.player_id,
    fp.team_id,
    fp.game_id,
    fp.game_year,
    fp.is_on_key,
    fp.type_lineup,
    fp.num_starters,
    fp.own_starters,
    fp.opp_starters,
    -- NULL when the slice's events carry no points, 0 when it has no events.
    CASE WHEN bool_or(fp.is_event) THEN SUM(fp.total_points)
         ELSE 0 END::numeric            AS total_points,
    SUM(fp.total_poss)::bigint          AS total_poss,
    SUM(fp.ts_poss_count)::bigint       AS ts_poss_count,
    SUM(fp.oreb_count)::bigint          AS oreb_count,
    SUM(fp.oreb_opportunities)::bigint  AS oreb_opportunities,
    SUM(fp.tov_count)::bigint           AS tov_count,
    SUM(fp.steal_count)::bigint         AS steal_count,
    SUM(fp.deflection_count)::bigint    AS deflection_count,
    SUM(fp.total_ft_attempts)::bigint   AS total_ft_attempts,
    SUM(fp.total_fga)::bigint           AS total_fga,
    SUM(fp.total_fgm)::bigint           AS total_fgm,
    SUM(fp.total_fg3_made)::bigint      AS total_fg3_made,
    SUM(fp.player_ts_poss_count)::bigint AS player_ts_poss_count,
    SUM(fp.player_tov_count)::bigint     AS player_tov_count,
    MAX(fp.minutes)                     AS minutes
  FROM ff_parts fp
  GROUP BY fp.player_id, fp.team_id, fp.game_id, fp.game_year, fp.is_on_key,
           fp.type_lineup, fp.num_starters, fp.own_starters, fp.opp_starters,
           fp.null_slice
  )
  SELECT
    ff.player_id,
    ff.team_id,
    ff.game_id,
    ff.game_year,
    ff.is_on_key,
    ff.type_lineup,
    ff.num_starters,
    ff.own_starters,
    ff.opp_starters,
    ff.total_points,
    ff.total_poss,
    ff.ts_poss_count,
    ff.oreb_count,
    ff.oreb_opportunities,
    ff.tov_count,
    ff.steal_count,
    ff.deflection_count,
    ff.total_ft_attempts,
    ff.total_fga,
    ff.total_fgm,
    ff.total_fg3_made,
    ff.player_ts_poss_count,
    ff.player_tov_count,
    ff.minutes,
    op.fg2_made::int AS fg2_made,
    op.fg2_att::int AS fg2_att,
    op.fg3_made::int AS fg3_made,
    op.fg3_att::int AS fg3_att,
    op.layup_made::int AS layup_made,
    op.layup_att::int AS layup_att,
    op.dunk_made::int AS dunk_made,
    op.dunk_att::int AS dunk_att,
    op.c3_made::int AS c3_made,
    op.c3_att::int AS c3_att,
    op.c3_known_att::int AS c3_known_att,
    op.onoff_minutes
  FROM ff
  LEFT JOIN onoff_player op
    ON op.player_id = ff.player_id
   AND op.team_id = ff.team_id
   AND op.game_id = ff.game_id
   AND op.is_on_key = ff.is_on_key
   AND COALESCE(op.type_lineup, '~') = COALESCE(ff.type_lineup, '~')
   AND COALESCE(op.own_starters, -1) = COALESCE(ff.own_starters, -1)
   AND COALESCE(op.opp_starters, -1) = COALESCE(ff.opp_starters, -1);

  GET DIAGNOSTICS inserted_count = ROW_COUNT;

  -- The starters-free totals the filtered On/Off readers sum. Refreshed here, so
  -- every caller (loads and repair scripts) keeps the two tables in step.
  PERFORM basketball_test.refresh_player_onoff_totals_by_game_for_games(game_ids);
  RETURN inserted_count;
END;
$$;
