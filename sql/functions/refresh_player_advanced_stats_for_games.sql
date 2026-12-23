CREATE OR REPLACE FUNCTION basketball_test.refresh_player_advanced_stats_for_games(game_ids int4[])
RETURNS bigint
LANGUAGE plpgsql
AS $$
DECLARE
  inserted_count bigint := 0;
BEGIN
  WITH affected_years AS (
    SELECT DISTINCT s.game_year
    FROM basketball_test.schedule s
    WHERE game_ids IS NULL OR s.game_id = ANY(game_ids)
  )
  DELETE FROM basketball_test.player_advanced_stats_mv p
  WHERE p.game_year IN (SELECT game_year FROM affected_years);

  INSERT INTO basketball_test.player_advanced_stats_mv (
    player_id, team_id, firstname, lastname, team_name, game_year,
    off_on_ts, off_off_ts, def_on_ts, def_off_ts,
    off_on_efg, off_off_efg, def_on_efg, def_off_efg,
    off_on_oreb, off_off_oreb, def_on_oreb, def_off_oreb,
    off_on_tov, off_off_tov, def_on_tov, def_on_disruptions, def_off_tov, def_off_disruptions,
    off_on_ftr, off_off_ftr, def_on_ftr, def_off_ftr,
    off_on_poss, off_off_poss, def_on_poss, def_off_poss,
    "Off eFG% Diff",
    "Off TS% Diff", "Off OREB% Diff", "Off TOV% Diff", "Off FTR Diff",
    "Def eFG% Diff",
    "Def TS% Diff", "Def OREB% Diff", "Def TOV% Diff", "Def Disruptions/100 Diff", "Def FTR Diff",
    pr_diff_off_efg, pr_diff_off_ts, pr_diff_off_oreb, pr_diff_def_efg, pr_diff_def_ts
  )
  WITH affected_years AS (
         SELECT DISTINCT s.game_year
         FROM basketball_test.schedule s
         WHERE game_ids IS NULL OR s.game_id = ANY(game_ids)
       ),
       season_games AS (
         SELECT DISTINCT s.game_id,
            s.game_date,
            s.game_year
           FROM basketball_test.schedule s
           JOIN affected_years ay ON ay.game_year = s.game_year
        ), sched AS (
         -- The season starts at its first regular-season game: the pre-season
         -- Winner Cup is left out of events and floor time (season_starts).
         -- Pairings and roster names stay on every game of the season, as in
         -- every dated reader (player_four_factors_by_game pairs the season).
         SELECT sg.game_id, sg.game_year
           FROM season_games sg
           JOIN basketball_test.season_starts ss
             ON ss.game_year = sg.game_year AND sg.game_date >= ss.start_date
        ), base0 AS (
         -- Pairings are kept per season: a lineup that recurs in a later season must
         -- not give a player rows in the earlier one (players 1640 and 2035, 2025-26).
         SELECT DISTINCT ll.player_id,
            ll.team_id,
            ll.lineup_hash,
            ls.game_year,
            COALESCE(ll.is_on_verdict, 0::numeric)::integer AS is_on_key
           FROM basketball_test.lineups_lookup ll
           JOIN season_games ls ON ls.game_id = ll.game_id
        ), clean_stats AS (
         SELECT d.id,
            d.game_id,
            d.credit_lineup_hash AS lineup_hash,
            d.team_score,
            d.type,
            d.parameters_type,
            d.parameters_made,
            d.parameters_points,
            d.pct_ft,
            d.parent_action_id,
            d.parent_foul_type,
            d.type_lineup,
                CASE
                    WHEN d.final_end_poss IS TRUE THEN 1
                    ELSE 0
                END AS final_end_flag
           FROM basketball_test.df_pts_poss_lineups_longer_mv d
           JOIN sched s ON s.game_id = d.game_id
        ), lineup_agg AS (
         -- Each lineup's events per season and side, added up before players
         -- join: joining every play to every paired player first sorted about
         -- 230 MB on disk for one game's season (2026-12-22). A free-throw trip
         -- is credited to one lineup, so its distinct count adds up per player.
         SELECT cs.lineup_hash,
            s.game_year,
            cs.type_lineup,
            sum(cs.team_score) AS total_points,
            sum(cs.final_end_flag) AS total_poss,
            count(CASE WHEN cs.type = 'shot'::text THEN 1 END) +
              count(DISTINCT CASE WHEN cs.type = 'freeThrow'::text AND cs.parent_foul_type = 'personal'::text THEN cs.parent_action_id END) AS ts_poss_count,
            count(CASE WHEN cs.type = 'rebound'::text AND cs.parameters_type = 'offensive'::text THEN 1 END) AS oreb_count,
            count(CASE
                    WHEN cs.type = 'shot'::text AND cs.parameters_made = ANY(ARRAY['missed'::text, 'blocked'::text]) THEN 1
                    WHEN cs.type = 'freeThrow'::text AND cs.parameters_made = 'missed'::text AND cs.pct_ft = 1::numeric AND cs.parent_foul_type = 'personal'::text THEN 1
                END) AS oreb_opportunities,
            count(CASE WHEN cs.type = 'turnover'::text THEN 1 END) AS tov_count,
            count(CASE WHEN cs.type = 'steal'::text THEN 1 END) AS steal_count,
            count(CASE WHEN cs.type = 'deflection'::text THEN 1 END) AS deflection_count,
            count(CASE WHEN cs.type = 'freeThrow'::text THEN 1 END) AS total_ft_attempts,
            count(CASE WHEN cs.type = 'shot'::text THEN 1 END) AS total_fga,
            count(CASE WHEN cs.type = 'shot'::text AND cs.parameters_made = 'made'::text THEN 1 END) AS total_fgm,
            count(CASE WHEN cs.type = 'shot'::text AND cs.parameters_made = 'made'::text AND cs.parameters_points = 3 THEN 1 END) AS total_fg3_made
           FROM clean_stats cs
             JOIN sched s ON s.game_id = cs.game_id
          GROUP BY cs.lineup_hash, s.game_year, cs.type_lineup
        ), agg AS (
         SELECT b0.player_id,
            b0.team_id,
            la.game_year,
            b0.is_on_key,
            la.type_lineup,
            sum(la.total_points) AS total_points,
            sum(la.total_poss) AS total_poss,
            sum(la.ts_poss_count) AS ts_poss_count,
            sum(la.oreb_count) AS oreb_count,
            sum(la.oreb_opportunities) AS oreb_opportunities,
            sum(la.tov_count) AS tov_count,
            sum(la.steal_count) AS steal_count,
            sum(la.deflection_count) AS deflection_count,
            sum(la.total_ft_attempts) AS total_ft_attempts,
            sum(la.total_fga) AS total_fga,
            sum(la.total_fgm) AS total_fgm,
            sum(la.total_fg3_made) AS total_fg3_made
           FROM base0 b0
             JOIN lineup_agg la ON la.lineup_hash = b0.lineup_hash AND la.game_year = b0.game_year
          GROUP BY b0.player_id, b0.team_id, la.game_year, b0.is_on_key, la.type_lineup
        ), calc_rates AS (
         SELECT a.player_id,
            a.team_id,
            a.game_year,
            a.is_on_key,
            a.type_lineup,
            a.total_points,
            a.total_poss,
            a.ts_poss_count,
            a.oreb_count,
            a.oreb_opportunities,
            a.tov_count,
            a.steal_count,
            a.deflection_count,
            a.total_ft_attempts,
            a.total_fga,
            a.total_fgm,
            a.total_fg3_made,
            a.total_points / (2.0 * NULLIF(a.ts_poss_count, 0)::numeric) AS ts_pct,
            (a.total_fgm + 0.5 * a.total_fg3_made)::numeric / NULLIF(a.total_fga, 0)::numeric AS efg_pct,
            a.oreb_count::numeric / NULLIF(a.oreb_opportunities, 0)::numeric AS oreb_pct,
            a.tov_count::numeric / NULLIF(a.total_poss, 0)::numeric AS tov_pct,
            (a.steal_count + a.deflection_count)::numeric / NULLIF(a.total_poss, 0)::numeric AS disruption_rate,
            a.total_ft_attempts::numeric / NULLIF(a.total_fga, 0)::numeric AS ft_rate
           FROM agg a
        ), pivoted AS (
         SELECT calc_rates.player_id,
            calc_rates.team_id,
            calc_rates.game_year,
            max(CASE WHEN calc_rates.type_lineup = 'offense'::text AND calc_rates.is_on_key = 1 THEN calc_rates.ts_pct END) AS off_on_ts,
            max(CASE WHEN calc_rates.type_lineup = 'offense'::text AND calc_rates.is_on_key = 1 THEN calc_rates.efg_pct END) AS off_on_efg,
            max(CASE WHEN calc_rates.type_lineup = 'offense'::text AND calc_rates.is_on_key = 1 THEN calc_rates.oreb_pct END) AS off_on_oreb,
            max(CASE WHEN calc_rates.type_lineup = 'offense'::text AND calc_rates.is_on_key = 1 THEN calc_rates.tov_pct END) AS off_on_tov,
            max(CASE WHEN calc_rates.type_lineup = 'offense'::text AND calc_rates.is_on_key = 1 THEN calc_rates.ft_rate END) AS off_on_ftr,
            max(CASE WHEN calc_rates.type_lineup = 'offense'::text AND calc_rates.is_on_key = 1 THEN calc_rates.total_poss END) AS off_on_poss,
            max(CASE WHEN calc_rates.type_lineup = 'offense'::text AND calc_rates.is_on_key = 0 THEN calc_rates.ts_pct END) AS off_off_ts,
            max(CASE WHEN calc_rates.type_lineup = 'offense'::text AND calc_rates.is_on_key = 0 THEN calc_rates.efg_pct END) AS off_off_efg,
            max(CASE WHEN calc_rates.type_lineup = 'offense'::text AND calc_rates.is_on_key = 0 THEN calc_rates.oreb_pct END) AS off_off_oreb,
            max(CASE WHEN calc_rates.type_lineup = 'offense'::text AND calc_rates.is_on_key = 0 THEN calc_rates.tov_pct END) AS off_off_tov,
            max(CASE WHEN calc_rates.type_lineup = 'offense'::text AND calc_rates.is_on_key = 0 THEN calc_rates.ft_rate END) AS off_off_ftr,
            max(CASE WHEN calc_rates.type_lineup = 'offense'::text AND calc_rates.is_on_key = 0 THEN calc_rates.total_poss END) AS off_off_poss,
            max(CASE WHEN calc_rates.type_lineup = 'defense'::text AND calc_rates.is_on_key = 1 THEN calc_rates.ts_pct END) AS def_on_ts,
            max(CASE WHEN calc_rates.type_lineup = 'defense'::text AND calc_rates.is_on_key = 1 THEN calc_rates.efg_pct END) AS def_on_efg,
            max(CASE WHEN calc_rates.type_lineup = 'defense'::text AND calc_rates.is_on_key = 1 THEN calc_rates.oreb_pct END) AS def_on_oreb,
            max(CASE WHEN calc_rates.type_lineup = 'defense'::text AND calc_rates.is_on_key = 1 THEN calc_rates.tov_pct END) AS def_on_tov,
            max(CASE WHEN calc_rates.type_lineup = 'defense'::text AND calc_rates.is_on_key = 1 THEN calc_rates.disruption_rate END) AS def_on_disruptions,
            max(CASE WHEN calc_rates.type_lineup = 'defense'::text AND calc_rates.is_on_key = 1 THEN calc_rates.ft_rate END) AS def_on_ftr,
            max(CASE WHEN calc_rates.type_lineup = 'defense'::text AND calc_rates.is_on_key = 1 THEN calc_rates.total_poss END) AS def_on_poss,
            max(CASE WHEN calc_rates.type_lineup = 'defense'::text AND calc_rates.is_on_key = 0 THEN calc_rates.ts_pct END) AS def_off_ts,
            max(CASE WHEN calc_rates.type_lineup = 'defense'::text AND calc_rates.is_on_key = 0 THEN calc_rates.efg_pct END) AS def_off_efg,
            max(CASE WHEN calc_rates.type_lineup = 'defense'::text AND calc_rates.is_on_key = 0 THEN calc_rates.oreb_pct END) AS def_off_oreb,
            max(CASE WHEN calc_rates.type_lineup = 'defense'::text AND calc_rates.is_on_key = 0 THEN calc_rates.tov_pct END) AS def_off_tov,
            max(CASE WHEN calc_rates.type_lineup = 'defense'::text AND calc_rates.is_on_key = 0 THEN calc_rates.disruption_rate END) AS def_off_disruptions,
            max(CASE WHEN calc_rates.type_lineup = 'defense'::text AND calc_rates.is_on_key = 0 THEN calc_rates.ft_rate END) AS def_off_ftr,
            max(CASE WHEN calc_rates.type_lineup = 'defense'::text AND calc_rates.is_on_key = 0 THEN calc_rates.total_poss END) AS def_off_poss
           FROM calc_rates
          GROUP BY calc_rates.player_id, calc_rates.team_id, calc_rates.game_year
        ), final_rows AS (
         SELECT p.player_id,
            p.team_id,
            p.game_year,
            p.off_on_ts,
            p.off_on_efg,
            p.off_on_oreb,
            p.off_on_tov,
            p.off_on_ftr,
            p.off_on_poss,
            p.off_off_ts,
            p.off_off_efg,
            p.off_off_oreb,
            p.off_off_tov,
            p.off_off_ftr,
            p.off_off_poss,
            p.def_on_ts,
            p.def_on_efg,
            p.def_on_oreb,
            p.def_on_tov,
            p.def_on_disruptions,
            p.def_on_ftr,
            p.def_on_poss,
            p.def_off_ts,
            p.def_off_efg,
            p.def_off_oreb,
            p.def_off_tov,
            p.def_off_disruptions,
            p.def_off_ftr,
            p.def_off_poss,
            p.off_on_efg - p.off_off_efg AS diff_off_efg,
            p.off_on_ts - p.off_off_ts AS diff_off_ts,
            p.off_on_oreb - p.off_off_oreb AS diff_off_oreb,
            p.off_on_tov - p.off_off_tov AS diff_off_tov,
            p.off_on_ftr - p.off_off_ftr AS diff_off_ftr,
            p.def_on_efg - p.def_off_efg AS diff_def_efg,
            p.def_on_ts - p.def_off_ts AS diff_def_ts,
            p.def_on_oreb - p.def_off_oreb AS diff_def_oreb,
            p.def_on_tov - p.def_off_tov AS diff_def_tov,
            p.def_on_disruptions - p.def_off_disruptions AS diff_def_disruptions,
            p.def_on_ftr - p.def_off_ftr AS diff_def_ftr,
            percent_rank() OVER (PARTITION BY p.game_year ORDER BY (p.off_on_efg - p.off_off_efg)) AS pr_diff_off_efg,
            percent_rank() OVER (PARTITION BY p.game_year ORDER BY (p.off_on_ts - p.off_off_ts)) AS pr_diff_off_ts,
            percent_rank() OVER (PARTITION BY p.game_year ORDER BY (p.off_on_oreb - p.off_off_oreb)) AS pr_diff_off_oreb,
            percent_rank() OVER (PARTITION BY p.game_year ORDER BY (p.def_on_efg - p.def_off_efg) DESC) AS pr_diff_def_efg,
            percent_rank() OVER (PARTITION BY p.game_year ORDER BY (p.def_on_ts - p.def_off_ts) DESC) AS pr_diff_def_ts
           FROM pivoted p
        ), roster_names AS (
         SELECT fr.player_id,
            fr.team_id,
            s.game_year,
            COALESCE(
              max(trim(regexp_replace(fr.firstname, '\s+', ' ', 'g'))) FILTER (WHERE fr.firstname ~ '^[A-Za-z .''-]+$'),
              max(trim(regexp_replace(fr.firstname, '\s+', ' ', 'g')))
            ) AS firstname,
            COALESCE(
              max(trim(regexp_replace(regexp_replace(fr.lastname, '\.\s+', '.', 'g'), '\s+', ' ', 'g'))) FILTER (WHERE fr.lastname ~ '^[A-Za-z .''-]+$'),
              max(trim(regexp_replace(regexp_replace(fr.lastname, '\.\s+', '.', 'g'), '\s+', ' ', 'g')))
            ) AS lastname,
            max(trim(regexp_replace(fr.team_name, '\s+', ' ', 'g'))) AS team_name
           FROM basketball_test.full_rosters fr
           JOIN season_games s ON s.game_id = fr.game_id
          GROUP BY fr.player_id, fr.team_id, s.game_year
        ), final_names AS (
         SELECT fr.player_id,
            fr.team_id,
            r.firstname,
            r.lastname,
            r.team_name,
            fr.game_year,
            fr.off_on_ts,
            fr.off_off_ts,
            fr.def_on_ts,
            fr.def_off_ts,
            fr.off_on_efg,
            fr.off_off_efg,
            fr.def_on_efg,
            fr.def_off_efg,
            fr.off_on_oreb,
            fr.off_off_oreb,
            fr.def_on_oreb,
            fr.def_off_oreb,
            fr.off_on_tov,
            fr.off_off_tov,
            fr.def_on_tov,
            fr.def_on_disruptions,
            fr.def_off_tov,
            fr.def_off_disruptions,
            fr.off_on_ftr,
            fr.off_off_ftr,
            fr.def_on_ftr,
            fr.def_off_ftr,
            fr.off_on_poss,
            fr.off_off_poss,
            fr.def_on_poss,
            fr.def_off_poss,
            round(fr.diff_off_efg * 100::numeric, 1) AS "Off eFG% Diff",
            round(fr.diff_off_ts * 100::numeric, 1) AS "Off TS% Diff",
            round(fr.diff_off_oreb * 100::numeric, 1) AS "Off OREB% Diff",
            round(fr.diff_off_tov * 100::numeric, 1) AS "Off TOV% Diff",
            round(fr.diff_off_ftr * 100::numeric, 1) AS "Off FTR Diff",
            round(fr.diff_def_efg * 100::numeric, 1) AS "Def eFG% Diff",
            round(fr.diff_def_ts * 100::numeric, 1) AS "Def TS% Diff",
            round(fr.diff_def_oreb * 100::numeric, 1) AS "Def OREB% Diff",
            round(fr.diff_def_tov * 100::numeric, 1) AS "Def TOV% Diff",
            round(fr.diff_def_disruptions * 100::numeric, 1) AS "Def Disruptions/100 Diff",
            round(fr.diff_def_ftr * 100::numeric, 1) AS "Def FTR Diff",
            fr.pr_diff_off_efg,
            fr.pr_diff_off_ts,
            fr.pr_diff_off_oreb,
            fr.pr_diff_def_efg,
            fr.pr_diff_def_ts
           FROM final_rows fr
             JOIN roster_names r
               ON fr.player_id = r.player_id
              AND fr.team_id = r.team_id
              AND fr.game_year = r.game_year
        )
 SELECT player_id,
    team_id,
    firstname,
    lastname,
    team_name,
    game_year,
    off_on_ts,
    off_off_ts,
    def_on_ts,
    def_off_ts,
    off_on_efg,
    off_off_efg,
    def_on_efg,
    def_off_efg,
    off_on_oreb,
    off_off_oreb,
    def_on_oreb,
    def_off_oreb,
    off_on_tov,
    off_off_tov,
    def_on_tov,
    def_on_disruptions,
    def_off_tov,
    def_off_disruptions,
    off_on_ftr,
    off_off_ftr,
    def_on_ftr,
    def_off_ftr,
    off_on_poss,
    off_off_poss,
    def_on_poss,
    def_off_poss,
    "Off eFG% Diff",
    "Off TS% Diff",
    "Off OREB% Diff",
    "Off TOV% Diff",
    "Off FTR Diff",
    "Def eFG% Diff",
    "Def TS% Diff",
    "Def OREB% Diff",
    "Def TOV% Diff",
    "Def Disruptions/100 Diff",
    "Def FTR Diff",
    pr_diff_off_efg,
    pr_diff_off_ts,
    pr_diff_off_oreb,
    pr_diff_def_efg,
    pr_diff_def_ts
   FROM final_names
  ORDER BY "Off eFG% Diff" DESC;

  GET DIAGNOSTICS inserted_count = ROW_COUNT;
  RETURN inserted_count;
END;
$$;
