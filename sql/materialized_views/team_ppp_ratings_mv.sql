-- basketball_test.team_ppp_ratings_mv source

CREATE MATERIALIZED VIEW basketball_test.team_ppp_ratings_mv
TABLESPACE pg_default
AS WITH base AS (
         -- Added up from team_rating_counts_by_game, the per-game counts Team
         -- Ratings already sums (same predicates; rows with no side kept, so
         -- games played still counts them). It re-read every play of every
         -- season before, ~70 MB of temp files a night (2026-12-22). The
         -- nightly load refreshes this view after that table (etl_full.R).
         SELECT s.game_year,
            c.team_id,
            c.type_lineup,
            sum(c.pts) / NULLIF(sum(c.poss), 0)::numeric AS ppp,
            sum(c.poss) AS total_poss,
            COUNT(DISTINCT c.game_id) AS games_count,
            sum(c.fga) AS fga,
            sum(c.layup_att) AS layup_att,
            sum(c.dunk_att) AS dunk_att,
            sum(c.fg3_att) AS fg3_att,
            sum(c.c3_att) AS c3_att,
            sum(c.c3_known_att) AS c3_known_att,
            -- Shooting luck counts (web teamShootingLuck), same predicates as get_team_ratings_dynamic
            sum(c.fg3_made) AS fg3_made,
            sum(c.ftm) AS ftm,
            sum(c.fta) AS fta
           FROM team_rating_counts_by_game c
             JOIN schedule s USING (game_id)
             -- The season starts at its first regular-season game: the
             -- pre-season Winner Cup is left out (season_starts).
             JOIN season_starts ss ON ss.game_year = s.game_year AND s.game_date >= ss.start_date
          GROUP BY s.game_year, c.team_id, c.type_lineup
        ), win_loss AS (
         SELECT fs.game_year,
            fs.team_id,
            COUNT(*) FILTER (WHERE fs.has_won = TRUE) AS wins,
            COUNT(*) FILTER (WHERE fs.has_won = FALSE) AS losses
           FROM final_schedule_mv fs
             JOIN season_starts ss ON ss.game_year = fs.game_year AND fs.game_date >= ss.start_date
          GROUP BY fs.game_year, fs.team_id
        ), pivoted AS (
         SELECT base.game_year,
            base.team_id,
            max(base.ppp) FILTER (WHERE base.type_lineup = 'offense'::text) AS off_ppp_raw,
            max(base.ppp) FILTER (WHERE base.type_lineup = 'defense'::text) AS def_ppp_raw,
            max(base.games_count) AS games_played,
            max(base.total_poss) FILTER (WHERE base.type_lineup = 'offense'::text) AS off_poss,
            max(base.total_poss) FILTER (WHERE base.type_lineup = 'defense'::text) AS def_poss,
            max(base.fga) FILTER (WHERE base.type_lineup = 'offense'::text) AS off_fga,
            max(base.layup_att) FILTER (WHERE base.type_lineup = 'offense'::text) AS off_layup_att,
            max(base.dunk_att) FILTER (WHERE base.type_lineup = 'offense'::text) AS off_dunk_att,
            max(base.fg3_att) FILTER (WHERE base.type_lineup = 'offense'::text) AS off_fg3_att,
            max(base.c3_att) FILTER (WHERE base.type_lineup = 'offense'::text) AS off_c3_att,
            max(base.c3_known_att) FILTER (WHERE base.type_lineup = 'offense'::text) AS off_c3_known_att,
            max(base.fga) FILTER (WHERE base.type_lineup = 'defense'::text) AS def_fga,
            max(base.layup_att) FILTER (WHERE base.type_lineup = 'defense'::text) AS def_layup_att,
            max(base.dunk_att) FILTER (WHERE base.type_lineup = 'defense'::text) AS def_dunk_att,
            max(base.fg3_att) FILTER (WHERE base.type_lineup = 'defense'::text) AS def_fg3_att,
            max(base.c3_att) FILTER (WHERE base.type_lineup = 'defense'::text) AS def_c3_att,
            max(base.c3_known_att) FILTER (WHERE base.type_lineup = 'defense'::text) AS def_c3_known_att,
            max(base.fg3_made) FILTER (WHERE base.type_lineup = 'offense'::text) AS off_fg3_made,
            max(base.fg3_made) FILTER (WHERE base.type_lineup = 'defense'::text) AS def_fg3_made,
            max(base.ftm) FILTER (WHERE base.type_lineup = 'offense'::text) AS off_ftm,
            max(base.fta) FILTER (WHERE base.type_lineup = 'offense'::text) AS off_fta,
            max(base.ftm) FILTER (WHERE base.type_lineup = 'defense'::text) AS def_ftm,
            max(base.fta) FILTER (WHERE base.type_lineup = 'defense'::text) AS def_fta
           FROM base
          GROUP BY base.game_year, base.team_id
        ), teams AS (
         SELECT DISTINCT full_rosters.game_year,
            full_rosters.team_id,
            full_rosters.team_name
           FROM full_rosters
        ), final AS (
         SELECT p.game_year,
            t.team_id,
            t.team_name,
            round(p.off_ppp_raw, 3) * 100::numeric AS off_ppp,
            round(p.def_ppp_raw, 3) * 100::numeric AS def_ppp,
            round(p.off_ppp_raw - p.def_ppp_raw, 3) * 100::numeric AS net_rtg,
            p.games_played,
            wl.wins,
            wl.losses,
            p.off_poss,
            p.def_poss,
            p.off_fga,
            p.off_layup_att,
            p.off_dunk_att,
            p.off_fg3_att,
            p.off_c3_att,
            p.off_c3_known_att,
            p.def_fga,
            p.def_layup_att,
            p.def_dunk_att,
            p.def_fg3_att,
            p.def_c3_att,
            p.def_c3_known_att,
            p.off_fg3_made,
            p.def_fg3_made,
            p.off_ftm,
            p.off_fta,
            p.def_ftm,
            p.def_fta
           FROM pivoted p
             JOIN teams t ON t.game_year = p.game_year AND t.team_id = p.team_id
             LEFT JOIN win_loss wl ON wl.game_year = p.game_year AND wl.team_id = p.team_id
        )
 SELECT game_year,
    team_id,
    team_name,
    off_ppp,
    def_ppp,
    net_rtg,
    games_played,
    wins,
    losses,
    off_poss,
    def_poss,
    dense_rank() OVER (PARTITION BY game_year ORDER BY net_rtg DESC NULLS LAST) AS rank_net_rtg,
    dense_rank() OVER (PARTITION BY game_year ORDER BY off_ppp DESC NULLS LAST) AS rank_off_ppp,
    dense_rank() OVER (PARTITION BY game_year ORDER BY def_ppp) AS rank_def_ppp,
    off_fga,
    off_layup_att,
    off_dunk_att,
    off_fg3_att,
    off_c3_att,
    off_c3_known_att,
    def_fga,
    def_layup_att,
    def_dunk_att,
    def_fg3_att,
    def_c3_att,
    def_c3_known_att,
    off_fg3_made,
    def_fg3_made,
    off_ftm,
    off_fta,
    def_ftm,
    def_fta
   FROM final
WITH DATA;

-- View indexes:
CREATE INDEX team_ppp_ratings_mv_join_idx ON basketball_test.team_ppp_ratings_mv USING btree (game_year, team_id);
