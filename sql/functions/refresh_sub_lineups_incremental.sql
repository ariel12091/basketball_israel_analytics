-- Incremental refresh for sub_lineups_stats scoped to affected game_ids.
-- Use this in ETL single-game/backfill runs to avoid full-table recompute.

CREATE OR REPLACE FUNCTION basketball_test.refresh_sub_lineups_stats_for_games(p_game_ids int4[])
 RETURNS bigint
 LANGUAGE sql
AS $function$
WITH
-- A touched game recomputes its two teams' seasons: a group's season totals
-- add up every lineup of the team that holds it. Since 2026-12-22 each source
-- is read once and only for those teams (the plays through (team_id, game_id),
-- the group map through its key), the totals are added up per lineup before
-- they reach the groups, and events and floor time are stacked, not joined.
-- Before, both sources were read whole, twice, and joins between steps the
-- planner estimated at 1 row (against thousands) ran as nested loops; that was
-- hidden behind enable_nestloop = off, which this function no longer sets.
target_teams AS (
  SELECT DISTINCT t.team_id, t.game_year
  FROM basketball_test.lineups_lookup t
  WHERE t.game_id = ANY(p_game_ids)
),

target_lineups AS (
  SELECT DISTINCT
    l.lineup_hash,
    l.team_id,
    l.game_year
  FROM basketball_test.lineups_lookup l
  JOIN target_teams tt
    ON tt.team_id = l.team_id
   AND tt.game_year = l.game_year
  WHERE l.is_on_verdict = 1
),

sub_rows AS (
  SELECT
    s.team_id,
    s.sub_lineup_hash,
    s.lineup_hash,
    s.player_ids,
    s.num_lineup,
    s.game_year
  FROM basketball_test.sub_lineups s
  JOIN target_lineups tl
    ON tl.lineup_hash = s.lineup_hash
   AND tl.team_id = s.team_id
   AND tl.game_year = s.game_year
  WHERE s.num_lineup IN (2,3,4)
),

fr_latest AS (
  SELECT
    fr.team_id,
    fr.player_id,
    fr.game_year,
    MIN(btrim(fr.firstname) || ' ' || btrim(fr.lastname)) AS name
  FROM basketball_test.full_rosters fr
  GROUP BY fr.team_id, fr.player_id, fr.game_year
),

sub_dedup_234 AS (
  SELECT DISTINCT
    s.team_id,
    s.sub_lineup_hash,
    s.player_ids,
    s.num_lineup,
    s.game_year
  FROM sub_rows s
),

full_lineups AS (
  SELECT
    l.team_id,
    l.game_year,
    l.lineup_hash,
    ARRAY_AGG(DISTINCT l.player_id ORDER BY l.player_id)::int4[] AS player_ids
  FROM basketball_test.lineups_lookup_on l
  JOIN target_lineups tl
    ON tl.lineup_hash = l.lineup_hash
   AND tl.team_id = l.team_id
   AND tl.game_year = l.game_year
  GROUP BY l.team_id, l.game_year, l.lineup_hash
),

sub_dedup_5 AS (
  SELECT
    fl.team_id,
    fl.lineup_hash AS sub_lineup_hash,
    fl.player_ids,
    cardinality(fl.player_ids)::int2 AS num_lineup,
    fl.game_year
  FROM full_lineups fl
  WHERE cardinality(fl.player_ids) = 5
),

sub_dedup AS (
  SELECT * FROM sub_dedup_234
  UNION ALL
  SELECT * FROM sub_dedup_5
),

names_by_sub AS (
  SELECT
    d.team_id,
    d.sub_lineup_hash,
    d.game_year,
    -- The "Player display name" owner first (docs/shared_definitions.md); NULL
    -- only for a reused provider id, which keeps the roster spelling.
    ARRAY_AGG(COALESCE(dn.display_name, fr.name, '#' || u.player_id::text) ORDER BY u.ord) AS player_names,
    STRING_AGG(COALESCE(dn.display_name, fr.name, '#' || u.player_id::text), ', ' ORDER BY u.ord) AS player_names_str
  FROM sub_dedup d
  JOIN LATERAL UNNEST(d.player_ids) WITH ORDINALITY AS u(player_id, ord) ON TRUE
  LEFT JOIN basketball_test.player_display_names_v dn
    ON dn.team_id = d.team_id
   AND dn.player_id = u.player_id
   AND dn.game_year = d.game_year
  LEFT JOIN fr_latest fr
    ON fr.team_id = d.team_id
   AND fr.player_id = u.player_id
   AND fr.game_year = d.game_year
  GROUP BY d.team_id, d.sub_lineup_hash, d.game_year
),

sched AS (
  SELECT DISTINCT s.game_id, s.game_year
  FROM basketball_test.schedule s
  -- The season starts at its first regular-season game: the pre-season
  -- Winner Cup is left out (season_starts).
  JOIN basketball_test.season_starts ss
    ON ss.game_year = s.game_year AND s.game_date >= ss.start_date
),

-- The target teams' plays in the target seasons, read once.
team_rows AS MATERIALIZED (
  SELECT
    f.team_id,
    f.lineup_hash,
    f.credit_lineup_hash,
    f.game_id,
    sc.game_year,
    f.segment_id,
    f.credit_segment_id,
    f.segment_seconds,
    f.type_lineup,
    f.final_end_poss,
    f.team_score,
    f.type,
    f.parameters_points,
    f.parameters_made
  FROM basketball_test.df_pts_poss_lineups_longer_mv f
  JOIN target_teams tt
    ON tt.team_id = f.team_id
  JOIN sched sc
    ON sc.game_id = f.game_id
   AND sc.game_year = tt.game_year
),

-- Events on the credited lineup and floor time on the physical one, each
-- aggregated on its own key and stacked (never joined): an event counts only
-- in a segment that has floor time, which the window in seg_flagged reads off
-- the stack.
seg_parts AS (
  SELECT
    f.team_id,
    f.credit_lineup_hash AS lineup_hash,
    f.game_id,
    f.game_year,
    f.credit_segment_id AS segment_id,
    FALSE AS is_time,
    f.type_lineup,
    NULL AS stint_seconds,
    SUM(CASE WHEN COALESCE(f.final_end_poss, FALSE) THEN 1 ELSE 0 END) AS total_poss,
    COALESCE(SUM(f.team_score), 0) AS total_pts,
    SUM(CASE WHEN f.type = 'shot' AND f.parameters_points = 2 AND f.parameters_made = 'made' THEN 1 ELSE 0 END) AS fg2_made,
    SUM(CASE WHEN f.type = 'shot' AND f.parameters_points = 2 THEN 1 ELSE 0 END) AS fg2_att,
    SUM(CASE WHEN f.type = 'shot' AND f.parameters_points = 3 AND f.parameters_made = 'made' THEN 1 ELSE 0 END) AS fg3_made,
    SUM(CASE WHEN f.type = 'shot' AND f.parameters_points = 3 THEN 1 ELSE 0 END) AS fg3_att
  FROM team_rows f
  WHERE f.credit_lineup_hash IS NOT NULL
    AND f.credit_segment_id IS NOT NULL
  GROUP BY f.team_id, f.credit_lineup_hash, f.game_id, f.game_year, f.type_lineup, f.credit_segment_id
  UNION ALL
  SELECT
    f.team_id,
    f.lineup_hash,
    f.game_id,
    f.game_year,
    f.segment_id,
    TRUE,
    NULL,
    MAX(f.segment_seconds),
    NULL, NULL, NULL, NULL, NULL, NULL
  FROM team_rows f
  WHERE f.lineup_hash IS NOT NULL
    AND f.segment_id IS NOT NULL
    AND f.segment_seconds IS NOT NULL
  GROUP BY f.team_id, f.lineup_hash, f.game_id, f.game_year, f.segment_id
),

seg_flagged AS (
  SELECT
    sp.*,
    bool_or(sp.is_time) OVER (
      PARTITION BY sp.team_id, sp.lineup_hash, sp.game_id, sp.game_year, sp.segment_id
    ) AS has_time
  FROM seg_parts sp
),

lineup_game AS (
  SELECT
    team_id,
    lineup_hash,
    game_year,
    game_id,
    SUM(stint_seconds) FILTER (WHERE is_time) AS seconds,
    SUM(total_poss) FILTER (WHERE NOT is_time AND has_time) AS poss_all,
    SUM(total_poss) FILTER (WHERE NOT is_time AND has_time AND type_lineup = 'offense') AS off_poss,
    SUM(total_pts)  FILTER (WHERE NOT is_time AND has_time AND type_lineup = 'offense') AS off_pts,
    SUM(fg2_made)   FILTER (WHERE NOT is_time AND has_time AND type_lineup = 'offense') AS off_fg2_made,
    SUM(fg2_att)    FILTER (WHERE NOT is_time AND has_time AND type_lineup = 'offense') AS off_fg2_att,
    SUM(fg3_made)   FILTER (WHERE NOT is_time AND has_time AND type_lineup = 'offense') AS off_fg3_made,
    SUM(fg3_att)    FILTER (WHERE NOT is_time AND has_time AND type_lineup = 'offense') AS off_fg3_att,
    SUM(total_poss) FILTER (WHERE NOT is_time AND has_time AND type_lineup = 'defense') AS def_poss,
    SUM(total_pts)  FILTER (WHERE NOT is_time AND has_time AND type_lineup = 'defense') AS def_pts,
    SUM(fg2_made)   FILTER (WHERE NOT is_time AND has_time AND type_lineup = 'defense') AS def_fg2_made,
    SUM(fg2_att)    FILTER (WHERE NOT is_time AND has_time AND type_lineup = 'defense') AS def_fg2_att,
    SUM(fg3_made)   FILTER (WHERE NOT is_time AND has_time AND type_lineup = 'defense') AS def_fg3_made,
    SUM(fg3_att)    FILTER (WHERE NOT is_time AND has_time AND type_lineup = 'defense') AS def_fg3_att
  FROM seg_flagged
  GROUP BY team_id, lineup_hash, game_year, game_id
),

lineup_season AS (
  SELECT
    team_id, lineup_hash, game_year,
    SUM(seconds) AS seconds,
    SUM(off_poss) AS off_poss, SUM(off_pts) AS off_pts,
    SUM(off_fg2_made) AS off_fg2_made, SUM(off_fg2_att) AS off_fg2_att,
    SUM(off_fg3_made) AS off_fg3_made, SUM(off_fg3_att) AS off_fg3_att,
    SUM(def_poss) AS def_poss, SUM(def_pts) AS def_pts,
    SUM(def_fg2_made) AS def_fg2_made, SUM(def_fg2_att) AS def_fg2_att,
    SUM(def_fg3_made) AS def_fg3_made, SUM(def_fg3_att) AS def_fg3_att
  FROM lineup_game
  GROUP BY team_id, lineup_hash, game_year
),

-- The group's OWN starters, per game: how many of its players started that
-- game (full_rosters.starter), times the possessions in it. Counting the
-- starters among all five on the floor instead (credit_num_starters) let a
-- 3-man group show 4. Summed per player first: for a group, the sum over games
-- of possessions x its starters equals the sum over its players of each
-- player's possessions in games he started, so a lineup carries one weight per
-- player and each group adds up its own players' weights.
lineup_player_w AS (
  SELECT
    lg.team_id,
    lg.lineup_hash,
    lg.game_year,
    u.player_id,
    SUM(lg.poss_all) FILTER (WHERE fr.player_id IS NOT NULL) AS w
  FROM lineup_game lg
  JOIN full_lineups fl
    ON fl.team_id = lg.team_id
   AND fl.lineup_hash = lg.lineup_hash
   AND fl.game_year = lg.game_year
  CROSS JOIN LATERAL UNNEST(fl.player_ids) AS u(player_id)
  LEFT JOIN basketball_test.full_rosters fr
    ON fr.game_id = lg.game_id
   AND fr.team_id = lg.team_id
   AND fr.player_id = u.player_id
   AND fr.starter
  GROUP BY lg.team_id, lg.lineup_hash, lg.game_year, u.player_id
),

lineup_full AS (
  SELECT
    tl.team_id,
    tl.lineup_hash,
    tl.game_year,
    fl.player_ids,
    ls.seconds,
    ls.off_poss, ls.off_pts, ls.off_fg2_made, ls.off_fg2_att, ls.off_fg3_made, ls.off_fg3_att,
    ls.def_poss, ls.def_pts, ls.def_fg2_made, ls.def_fg2_att, ls.def_fg3_made, ls.def_fg3_att,
    -- The lineup appeared in a game of the season (from season_starts).
    ls.lineup_hash IS NOT NULL AS played,
    w.w_players,
    w.w_values
  FROM target_lineups tl
  LEFT JOIN full_lineups fl
    ON fl.team_id = tl.team_id
   AND fl.lineup_hash = tl.lineup_hash
   AND fl.game_year = tl.game_year
  LEFT JOIN lineup_season ls
    ON ls.team_id = tl.team_id
   AND ls.lineup_hash = tl.lineup_hash
   AND ls.game_year = tl.game_year
  LEFT JOIN (
    SELECT team_id, lineup_hash, game_year,
           ARRAY_AGG(player_id) AS w_players, ARRAY_AGG(w) AS w_values
    FROM lineup_player_w
    GROUP BY team_id, lineup_hash, game_year
  ) w
    ON w.team_id = tl.team_id
   AND w.lineup_hash = tl.lineup_hash
   AND w.game_year = tl.game_year
),

-- Each group's member lineups, found through sub_lineups' key, carrying the
-- lineup's season totals; a five-man group is its own lineup.
member AS (
  SELECT
    s.team_id,
    s.sub_lineup_hash,
    s.game_year,
    lf.seconds,
    lf.off_poss, lf.off_pts, lf.off_fg2_made, lf.off_fg2_att, lf.off_fg3_made, lf.off_fg3_att,
    lf.def_poss, lf.def_pts, lf.def_fg2_made, lf.def_fg2_att, lf.def_fg3_made, lf.def_fg3_att,
    lf.played,
    (SELECT SUM(x.v) FROM UNNEST(lf.w_players, lf.w_values) AS x(p, v) WHERE x.p = ANY(s.player_ids)) AS starters_w
  FROM lineup_full lf
  JOIN basketball_test.sub_lineups s
    ON s.team_id = lf.team_id
   AND s.lineup_hash = lf.lineup_hash
   AND s.game_year = lf.game_year
  WHERE s.num_lineup IN (2,3,4)
  UNION ALL
  SELECT
    lf.team_id,
    lf.lineup_hash,
    lf.game_year,
    lf.seconds,
    lf.off_poss, lf.off_pts, lf.off_fg2_made, lf.off_fg2_att, lf.off_fg3_made, lf.off_fg3_att,
    lf.def_poss, lf.def_pts, lf.def_fg2_made, lf.def_fg2_att, lf.def_fg3_made, lf.def_fg3_att,
    lf.played,
    (SELECT SUM(x.v) FROM UNNEST(lf.w_players, lf.w_values) AS x(p, v) WHERE x.p = ANY(lf.player_ids))
  FROM lineup_full lf
  WHERE cardinality(lf.player_ids) = 5
),

sub_totals AS (
  SELECT
    team_id, sub_lineup_hash, game_year,
    SUM(seconds) AS seconds,
    SUM(off_poss) AS off_poss, SUM(off_pts) AS off_pts,
    SUM(off_fg2_made) AS off_fg2_made, SUM(off_fg2_att) AS off_fg2_att,
    SUM(off_fg3_made) AS off_fg3_made, SUM(off_fg3_att) AS off_fg3_att,
    SUM(def_poss) AS def_poss, SUM(def_pts) AS def_pts,
    SUM(def_fg2_made) AS def_fg2_made, SUM(def_fg2_att) AS def_fg2_att,
    SUM(def_fg3_made) AS def_fg3_made, SUM(def_fg3_att) AS def_fg3_att,
    SUM(starters_w) AS starters_poss_num,
    bool_or(played) AS played
  FROM member
  GROUP BY team_id, sub_lineup_hash, game_year
),

final_rows AS (
  SELECT
    d.team_id,
    d.sub_lineup_hash,
    d.num_lineup,
    d.player_ids,
    n.player_names,
    n.player_names_str,
    d.game_year,
    COALESCE(t.off_poss, 0) AS off_poss,
    COALESCE(t.off_pts, 0) AS off_pts,
    ROUND(NULLIF(t.off_pts, 0)::numeric / NULLIF(t.off_poss, 0) * 100, 1) AS off_ppp,
    COALESCE(t.def_poss, 0) AS def_poss,
    COALESCE(t.def_pts, 0) AS def_pts,
    ROUND(NULLIF(t.def_pts, 0)::numeric / NULLIF(t.def_poss, 0) * 100, 1) AS def_ppp,
    ROUND(COALESCE(t.seconds / 60.0, 0)::numeric, 1) AS minutes,
    COALESCE(t.off_fg2_made, 0) AS off_fg2_made,
    COALESCE(t.off_fg2_att, 0) AS off_fg2_att,
    COALESCE(t.off_fg3_made, 0) AS off_fg3_made,
    COALESCE(t.off_fg3_att, 0) AS off_fg3_att,
    COALESCE(t.def_fg2_made, 0) AS def_fg2_made,
    COALESCE(t.def_fg2_att, 0) AS def_fg2_att,
    COALESCE(t.def_fg3_made, 0) AS def_fg3_made,
    COALESCE(t.def_fg3_att, 0) AS def_fg3_att,
    -- Weighted by offensive AND defensive possessions: the denominator is the
    -- stored off_poss + def_poss, as in fetch_lineups_all.
    COALESCE(t.starters_poss_num, 0) AS starters_poss_num
  FROM sub_dedup d
  JOIN names_by_sub n
    ON n.team_id = d.team_id
   AND n.sub_lineup_hash = d.sub_lineup_hash
   AND n.game_year = d.game_year
  -- A group that took no part in the season (one that played only in the
  -- pre-season, before season_starts) has no row.
  JOIN sub_totals t
    ON t.team_id = d.team_id
   AND t.sub_lineup_hash = d.sub_lineup_hash
   AND t.game_year = d.game_year
   AND t.played
),

-- ...and loses the row it had, so the season shortcut lists the groups the
-- filtered path lists (R10). Only the touched teams' seasons, as above.
deleted AS (
  DELETE FROM basketball_test.sub_lineups_stats s
  USING target_teams tt
  WHERE s.team_id = tt.team_id
    AND s.game_year = tt.game_year
    AND NOT EXISTS (
      SELECT 1 FROM sub_totals t
      WHERE t.team_id = s.team_id
        AND t.sub_lineup_hash = s.sub_lineup_hash
        AND t.game_year = s.game_year
        AND t.played)
  RETURNING 1
),

upserted AS (
  INSERT INTO basketball_test.sub_lineups_stats (
    team_id, sub_lineup_hash, num_lineup, player_ids, player_names, player_names_str,
    off_poss, off_pts, off_ppp, def_poss, def_pts, def_ppp, minutes, game_year,
    off_fg2_made, off_fg2_att, off_fg3_made, off_fg3_att,
    def_fg2_made, def_fg2_att, def_fg3_made, def_fg3_att,
    starters_poss_num
  )
  SELECT
    team_id, sub_lineup_hash, num_lineup, player_ids, player_names, player_names_str,
    off_poss, off_pts, off_ppp, def_poss, def_pts, def_ppp, minutes, game_year,
    off_fg2_made, off_fg2_att, off_fg3_made, off_fg3_att,
    def_fg2_made, def_fg2_att, def_fg3_made, def_fg3_att,
    starters_poss_num
  FROM final_rows
  ON CONFLICT (team_id, sub_lineup_hash, game_year) DO UPDATE
  SET
    num_lineup       = EXCLUDED.num_lineup,
    player_ids       = EXCLUDED.player_ids,
    player_names     = EXCLUDED.player_names,
    player_names_str = EXCLUDED.player_names_str,
    off_poss         = EXCLUDED.off_poss,
    off_pts          = EXCLUDED.off_pts,
    off_ppp          = EXCLUDED.off_ppp,
    def_poss         = EXCLUDED.def_poss,
    def_pts          = EXCLUDED.def_pts,
    def_ppp          = EXCLUDED.def_ppp,
    minutes          = EXCLUDED.minutes,
    off_fg2_made     = EXCLUDED.off_fg2_made,
    off_fg2_att      = EXCLUDED.off_fg2_att,
    off_fg3_made     = EXCLUDED.off_fg3_made,
    off_fg3_att      = EXCLUDED.off_fg3_att,
    def_fg2_made     = EXCLUDED.def_fg2_made,
    def_fg2_att      = EXCLUDED.def_fg2_att,
    def_fg3_made     = EXCLUDED.def_fg3_made,
    def_fg3_att      = EXCLUDED.def_fg3_att,
    starters_poss_num = EXCLUDED.starters_poss_num
  RETURNING 1
)
SELECT count(*)::bigint FROM upserted;
$function$
;
