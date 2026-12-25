-- 074: the player rating in EuroLeague Player Stats
-- (docs/superpowers/specs/2026-12-25-player-rating-design.md, plan
-- docs/superpowers/plans/2026-12-25-player-rating.md Task 5).
--
-- The Israeli implementation, on the EuroLeague tables: the same walk
-- (basketball_test.player_rating_plays('euro', g)), the same per-game counts,
-- the same constants and the same formula (basketball_test.player_rating_finish).
-- What is EuroLeague's here is only the schema and the provider codes:
--
--   pf        a foul committed: CM, OF, CMT, CMT1, CMT2, CMTI, CMU, CMU_DI,
--             CMU_FL, CMD (B and C are bench and coach technicals: no player)
--   fd        a foul drawn: RV
--   blka      a shot blocked: AG
--   used_poss a field-goal attempt, a turnover, or the first free throw of a
--             personal (CM) or unsportsmanlike (CMU, CMU_DI, CMU_FL) trip,
--             by synthetic_ft_trip_id, counted once over the whole game
--
-- each counted on the player's own row: the perspective row of the team that
-- made the play (team_id = event_team_id), as the custom clutch reader reads
-- steals, blocks and defensive rebounds. The credits sit on the play itself, an
-- assist, steal, block or foul drawn on the child row (wpa_actions_v.pid).
--
-- The action counts live in a side table, euroleague.player_rating_actions,
-- which the action-context view joins (user 2026-12-25: same data as columns
-- on the 1 GB action table, +0.08 s on a full-season custom clutch read, and no
-- rebuild of that table). The two small per-game tables and the readers gain
-- the columns at the end. Applied by scripts/apply_player_rating_euro.R.
-- Rollback bodies: 074_player_rating_before.sql.

-- The rating's counts per action live in a side table, one row per action
-- with any count, keyed like the action rows; the action-context view joins it.
CREATE TABLE IF NOT EXISTS euroleague.player_rating_actions (
  game_id bigint NOT NULL,
  source_event_order integer NOT NULL,
  team_id bigint NOT NULL,
  pf integer NOT NULL, fd integer NOT NULL, blka integer NOT NULL, used_poss integer NOT NULL,
  val_raw double precision NOT NULL, lev_raw double precision NOT NULL,
  lev_abs_w double precision NOT NULL, val_abs double precision NOT NULL,
  PRIMARY KEY (game_id, source_event_order, team_id)
);
ALTER TABLE euroleague.player_rating_actions ENABLE ROW LEVEL SECURITY;
ALTER TABLE euroleague.default_clutch_player_totals_by_game
  ADD COLUMN IF NOT EXISTS pf integer, ADD COLUMN IF NOT EXISTS fd integer,
  ADD COLUMN IF NOT EXISTS blka integer, ADD COLUMN IF NOT EXISTS used_poss integer,
  ADD COLUMN IF NOT EXISTS val_raw double precision, ADD COLUMN IF NOT EXISTS lev_raw double precision,
  ADD COLUMN IF NOT EXISTS lev_abs_w double precision, ADD COLUMN IF NOT EXISTS val_abs double precision;
ALTER TABLE euroleague.player_traditional_by_game
  ADD COLUMN IF NOT EXISTS pf integer, ADD COLUMN IF NOT EXISTS fd integer,
  ADD COLUMN IF NOT EXISTS blka integer, ADD COLUMN IF NOT EXISTS used_poss integer,
  ADD COLUMN IF NOT EXISTS val_raw double precision, ADD COLUMN IF NOT EXISTS lev_raw double precision,
  ADD COLUMN IF NOT EXISTS lev_abs_w double precision, ADD COLUMN IF NOT EXISTS val_abs double precision;

-- ---------------------------------------------------------------------------
-- player_rating_credits(game ids): the walk's credits, placed on the row of the
-- credited player's own action and summed per (game, team, action, player).
--   val_raw = sum of value, lev_raw = sum of value x sqrt(leverage),
--   lev_abs_w = sum of |value| x sqrt(leverage), val_abs = sum of |value|.
-- NULL game ids = every game.
CREATE OR REPLACE FUNCTION euroleague.player_rating_credits(p_game_ids bigint[])
RETURNS TABLE (
  game_id bigint,
  team_id bigint,
  source_event_order integer,
  player_id bigint,
  val_raw double precision,
  lev_raw double precision,
  lev_abs_w double precision,
  val_abs double precision
)
LANGUAGE sql
STABLE
SET search_path TO 'pg_catalog', 'euroleague', 'public'
SET plan_cache_mode TO 'force_custom_plan'
AS $function$
WITH games AS MATERIALIZED (
  SELECT DISTINCT s.game_id
  FROM euroleague.schedule s
  WHERE p_game_ids IS NULL OR s.game_id = ANY (p_game_ids)
),
credit AS MATERIALIZED (
  SELECT g.game_id, r.team_id::bigint AS team_id, r.action_id AS play_id,
         r.player_id::bigint AS player_id, r.kind, r.val, r.lev
  FROM games g
  CROSS JOIN LATERAL basketball_test.player_rating_plays('euro', g.game_id::integer) r
),
-- the child rows a partner's or passer's credit sits on, one game at a time
child AS MATERIALIZED (
  SELECT g.game_id, w.id, w.pid, w.type, w.player::bigint AS player
  FROM games g
  CROSS JOIN LATERAL (
    SELECT v.id, v.pid, v.type, v.player
    FROM euroleague.wpa_actions_v v
    WHERE v.game_id = g.game_id
      AND v.type IN ('assist', 'steal', 'block', 'foul-drawn')
  ) w
),
placed AS (
  SELECT c.game_id, c.team_id, c.player_id, c.val, c.lev,
         CASE WHEN c.kind IN ('assist', 'steal', 'block', 'foul drawn') THEN
           (SELECT min(ch.id) FROM child ch
             WHERE ch.game_id = c.game_id AND ch.pid = c.play_id AND ch.player = c.player_id
               AND ch.type = CASE c.kind WHEN 'foul drawn' THEN 'foul-drawn' ELSE c.kind END)
         ELSE c.play_id END::integer AS source_event_order
  FROM credit c
)
SELECT p.game_id, p.team_id, p.source_event_order, p.player_id,
       sum(p.val), sum(p.val * sqrt(p.lev)), sum(abs(p.val) * sqrt(p.lev)), sum(abs(p.val))
FROM placed p
GROUP BY p.game_id, p.team_id, p.source_event_order, p.player_id
$function$;

REVOKE ALL ON FUNCTION euroleague.player_rating_credits(bigint[]) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION euroleague.player_rating_credits(bigint[]) TO service_role;

-- The rating's counts per action, for the given games: one row per action row
-- with a count. Called at the end of refresh_player_stats_actions_for_games
-- (it reads the action rows that function has just written) and on its own by
-- the backfill, which must not rewrite the action table.
CREATE OR REPLACE FUNCTION euroleague.refresh_player_rating_actions_for_games(p_game_ids bigint[])
 RETURNS bigint
 LANGUAGE plpgsql
AS $function$
DECLARE inserted_count bigint := 0;
BEGIN
 IF p_game_ids IS NULL OR array_length(p_game_ids, 1) IS NULL THEN RETURN 0; END IF;
 DELETE FROM euroleague.player_rating_actions WHERE game_id=ANY(p_game_ids);
 INSERT INTO euroleague.player_rating_actions(
  game_id,source_event_order,team_id,pf,fd,blka,used_poss,val_raw,lev_raw,lev_abs_w,val_abs)
 WITH trip_first AS (
  -- the first free throw of each personal or unsportsmanlike trip
  SELECT t.game_id, t.team_id, min(t.source_event_order) AS first_o
  FROM euroleague.action_team_context_actions t
  WHERE t.game_id = ANY(p_game_ids) AND t.team_id = t.event_team_id
    AND t.play_type IN ('FTA','FTM') AND t.parent_play_type IN ('CM','CMU','CMU_DI','CMU_FL')
  GROUP BY t.game_id, t.team_id, t.synthetic_ft_trip_id
 ), credits AS MATERIALIZED (
  SELECT cr.game_id, cr.team_id, cr.source_event_order,
         sum(cr.val_raw) val_raw, sum(cr.lev_raw) lev_raw, sum(cr.lev_abs_w) lev_abs_w, sum(cr.val_abs) val_abs
  FROM euroleague.player_rating_credits(p_game_ids) cr
  GROUP BY cr.game_id, cr.team_id, cr.source_event_order
 ), counted AS (
  SELECT atc.game_id, atc.source_event_order, atc.team_id,
   CASE WHEN own.is_own AND atc.play_type IN ('CM','OF','CMT','CMT1','CMT2','CMTI','CMU','CMU_DI','CMU_FL','CMD') THEN 1 ELSE 0 END pf,
   CASE WHEN own.is_own AND atc.play_type = 'RV' THEN 1 ELSE 0 END fd,
   CASE WHEN own.is_own AND atc.play_type = 'AG' THEN 1 ELSE 0 END blka,
   CASE WHEN own.is_own THEN coalesce(atc.fga,0) + coalesce(atc.turnovers,0)
                             + CASE WHEN tf.first_o IS NOT NULL THEN 1 ELSE 0 END ELSE 0 END used_poss,
   coalesce(c.val_raw,0) val_raw, coalesce(c.lev_raw,0) lev_raw, coalesce(c.lev_abs_w,0) lev_abs_w, coalesce(c.val_abs,0) val_abs
  FROM euroleague.action_team_context_actions atc
  CROSS JOIN LATERAL (SELECT atc.action_player_id IS NOT NULL AND atc.team_id = atc.event_team_id AS is_own) own
  LEFT JOIN trip_first tf
    ON own.is_own AND tf.game_id = atc.game_id AND tf.team_id = atc.team_id AND tf.first_o = atc.source_event_order
  LEFT JOIN credits c
    ON c.game_id = atc.game_id AND c.team_id = atc.team_id AND c.source_event_order = atc.source_event_order
  WHERE atc.game_id = ANY(p_game_ids)
 )
 SELECT * FROM counted
 WHERE pf + fd + blka + used_poss > 0 OR val_abs > 0 OR val_raw <> 0;
 GET DIAGNOSTICS inserted_count = ROW_COUNT;
 RETURN inserted_count;
END;
$function$;
REVOKE ALL ON FUNCTION euroleague.refresh_player_rating_actions_for_games(bigint[]) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION euroleague.refresh_player_rating_actions_for_games(bigint[]) TO service_role;

-- ---------------------------------------------------------------------------
-- The action rows: the live body (073 and before), then the rating's side table
-- for the same games.
CREATE OR REPLACE FUNCTION euroleague.refresh_player_stats_actions_for_games(game_ids bigint[])
 RETURNS bigint
 LANGUAGE plpgsql
AS $function$
DECLARE target_ids BIGINT[]; inserted_count BIGINT:=0;
BEGIN
 IF game_ids IS NULL OR array_length(game_ids,1) IS NULL THEN
  SELECT array_agg(game_id ORDER BY game_id) INTO target_ids FROM euroleague.schedule;
  DELETE FROM euroleague.player_stats_actions_by_game;
 ELSE
  SELECT array_agg(DISTINCT x ORDER BY x) INTO target_ids FROM unnest(game_ids) x;
  DELETE FROM euroleague.player_stats_actions_by_game WHERE game_id=ANY(target_ids);
 END IF;
 IF target_ids IS NULL THEN RETURN 0; END IF;
 INSERT INTO euroleague.player_stats_actions_by_game(
  game_id,team_id,source_event_order,own_lineup,segment_id,event_elapsed_seconds,
  type_lineup,possession_flag,action_player_id,points,play_type,turnovers,fgm,fga,
  fg3_made,fg3_att,ft_attempts,ts_possessions,is_overtime,
  regulation_seconds_remaining,pre_margin,pre_abs_margin,pre_status,
  own_starters,opp_starters,fg2_made,fg2_att,orebounds,oreb_opportunities,steals,
  credit_own_lineup,credit_own_starters,credit_opp_starters)
 SELECT atc.game_id,atc.team_id,atc.source_event_order,atc.own_lineup,atc.segment_id,
  atc.event_elapsed_seconds,atc.type_lineup,atc.possession_flag,atc.action_player_id,
  atc.points,atc.play_type,atc.turnovers,atc.fgm,atc.fga,atc.fg3_made,atc.fg3_att,
  atc.ft_attempts,atc.ts_possessions,(atc.period>4),
  greatest(2400-atc.event_elapsed_seconds,0)::numeric,
  (atc.own_team_score-CASE WHEN atc.event_team_id=atc.team_id THEN atc.points ELSE 0 END)
    -(atc.opp_team_score-CASE WHEN atc.event_team_id=atc.opponent_team_id THEN atc.points ELSE 0 END),
  abs((atc.own_team_score-CASE WHEN atc.event_team_id=atc.team_id THEN atc.points ELSE 0 END)
    -(atc.opp_team_score-CASE WHEN atc.event_team_id=atc.opponent_team_id THEN atc.points ELSE 0 END)),
  sign((atc.own_team_score-CASE WHEN atc.event_team_id=atc.team_id THEN atc.points ELSE 0 END)
    -(atc.opp_team_score-CASE WHEN atc.event_team_id=atc.opponent_team_id THEN atc.points ELSE 0 END))::smallint,
  atc.own_starters,atc.opp_starters,atc.fg2_made,atc.fg2_att,
  atc.orebounds,atc.oreb_opportunities,atc.steals,
  atc.credit_own_lineup,atc.credit_own_starters,atc.credit_opp_starters
 FROM euroleague.action_team_context_actions atc
 WHERE atc.game_id=ANY(target_ids);
 GET DIAGNOSTICS inserted_count=ROW_COUNT;
 PERFORM euroleague.refresh_player_rating_actions_for_games(target_ids);
 RETURN inserted_count;
END;
$function$;

-- The custom clutch reader reads the action rows through this view.
CREATE OR REPLACE VIEW euroleague.player_stats_action_context AS
 SELECT a.game_id, a.team_id, a.own_lineup, a.segment_id, a.source_event_order, a.event_elapsed_seconds,
    a.type_lineup, a.possession_flag, a.action_player_id, a.points, a.play_type, a.turnovers, a.fgm, a.fga,
    a.fg3_made, a.fg3_att, a.ft_attempts, a.ts_possessions, a.is_overtime, a.regulation_seconds_remaining,
    a.pre_margin, a.pre_abs_margin, a.pre_status, a.credit_own_lineup,
    coalesce(r.pf, 0) AS pf, coalesce(r.fd, 0) AS fd, coalesce(r.blka, 0) AS blka,
    coalesce(r.used_poss, 0) AS used_poss, coalesce(r.val_raw, 0::double precision) AS val_raw,
    coalesce(r.lev_raw, 0::double precision) AS lev_raw, coalesce(r.lev_abs_w, 0::double precision) AS lev_abs_w,
    coalesce(r.val_abs, 0::double precision) AS val_abs
   FROM euroleague.player_stats_actions_by_game a
   LEFT JOIN euroleague.player_rating_actions r USING (game_id, source_event_order, team_id);

-- ---------------------------------------------------------------------------
-- The standard clutch window's per-game rows: the live body plus the eight
-- columns, counted on the player's own rows inside the window and joined to the
-- box and floor rows.
-- Also a fix (user, 2026-12-25): the box counts are now read from the player's
-- own row (team_id = event_team_id). They were read from the offence rows only,
-- which filed defensive rebounds, steals and blocks under the opponent's team,
-- so the standard window showed fewer of them than the same custom window.
CREATE OR REPLACE FUNCTION euroleague.refresh_default_clutch_player_for_games(game_ids bigint[])
 RETURNS bigint
 LANGUAGE plpgsql
AS $function$
DECLARE
  target_game_ids BIGINT[];
  inserted_count BIGINT := 0;
BEGIN
  IF game_ids IS NULL OR array_length(game_ids, 1) IS NULL THEN
    SELECT array_agg(s.game_id ORDER BY s.game_id) INTO target_game_ids
    FROM euroleague.schedule s;
    DELETE FROM euroleague.default_clutch_player_totals_by_game;
  ELSE
    SELECT array_agg(DISTINCT x ORDER BY x) INTO target_game_ids
    FROM unnest(game_ids) x;
    DELETE FROM euroleague.default_clutch_player_totals_by_game c
    WHERE c.game_id = ANY(target_game_ids);
  END IF;

  IF target_game_ids IS NULL OR array_length(target_game_ids, 1) IS NULL THEN
    RETURN 0;
  END IF;

  INSERT INTO euroleague.default_clutch_player_totals_by_game (
    game_id, team_id, player_id, pts, reb, oreb, dreb, ast, stl, blk, tov,
    fg2m, fg2a, fg3m, fg3a, ftm, fta, player_ts_poss, player_tov,
    floor_possessions, derivation_version,
    pf, fd, blka, used_poss, val_raw, lev_raw, lev_abs_w, val_abs
  )
  WITH clutch_rows AS MATERIALIZED (
    -- the offence rows (floor possessions) and the player's own rows (box)
    SELECT atc.*
    FROM euroleague.action_team_context_actions atc
    WHERE atc.game_id = ANY(target_game_ids)
      AND (atc.type_lineup = 'offense' OR atc.team_id = atc.event_team_id)
      AND euroleague.clutch_event_qualifies(
        atc.period, atc.event_elapsed_seconds,
        atc.own_team_score - CASE WHEN atc.event_team_id = atc.team_id THEN atc.points ELSE 0 END,
        atc.opp_team_score - CASE WHEN atc.event_team_id = atc.opponent_team_id THEN atc.points ELSE 0 END,
        5, 'all', 300, false
      )
  ),
  box AS (
    SELECT
      atc.game_id,
      atc.team_id,
      atc.action_player_id AS player_id,
      sum(atc.points)::numeric AS pts,
      sum(atc.orebounds + CASE WHEN atc.play_type = 'D' THEN 1 ELSE 0 END)::numeric AS reb,
      sum(atc.orebounds)::numeric AS oreb,
      sum(CASE WHEN atc.play_type = 'D' THEN 1 ELSE 0 END)::numeric AS dreb,
      sum(CASE WHEN atc.play_type = 'AS' THEN 1 ELSE 0 END)::numeric AS ast,
      sum(CASE WHEN atc.play_type = 'ST' THEN 1 ELSE 0 END)::numeric AS stl,
      sum(CASE WHEN atc.play_type = 'FV' THEN 1 ELSE 0 END)::numeric AS blk,
      sum(atc.turnovers)::numeric AS tov,
      sum(atc.fg2_made)::numeric AS fg2m,
      sum(atc.fg2_att)::numeric AS fg2a,
      sum(atc.fg3_made)::numeric AS fg3m,
      sum(atc.fg3_att)::numeric AS fg3a,
      sum(CASE WHEN atc.play_type = 'FTM' THEN 1 ELSE 0 END)::numeric AS ftm,
      sum(atc.ft_attempts)::numeric AS fta,
      sum(atc.ts_possessions)::numeric AS player_ts_poss,
      sum(atc.turnovers)::numeric AS player_tov
    FROM clutch_rows atc
    JOIN euroleague.players p ON p.player_id = atc.action_player_id
    WHERE atc.action_player_id IS NOT NULL
      AND atc.team_id = atc.event_team_id
      AND lower(p.provider_player_id) NOT IN ('team', 'total')
    GROUP BY atc.game_id, atc.team_id, atc.action_player_id
  ),
  -- Physical lineup (own_lineup, not credit_own_lineup) on each possession end.
  floor AS (
    SELECT atc.game_id, atc.team_id, fr.player_id,
           sum(atc.possession_flag)::numeric AS floor_possessions
    FROM clutch_rows atc
    CROSS JOIN LATERAL unnest(atc.own_lineup) AS on_floor(source_player_name)
    JOIN euroleague.full_rosters fr
      ON fr.game_id = atc.game_id AND fr.team_id = atc.team_id
     AND fr.source_player_name = on_floor.source_player_name
    JOIN euroleague.players p ON p.player_id = fr.player_id
    WHERE atc.possession_flag > 0 AND atc.type_lineup = 'offense'
      AND lower(p.provider_player_id) NOT IN ('team', 'total')
    GROUP BY atc.game_id, atc.team_id, fr.player_id
  ),
  -- 074: the player rating's counts, on the player's own rows in the window
  rating AS (
    SELECT a.game_id, a.team_id, a.action_player_id AS player_id,
           sum(a.pf)::integer AS pf, sum(a.fd)::integer AS fd, sum(a.blka)::integer AS blka,
           sum(a.used_poss)::integer AS used_poss,
           sum(a.val_raw) AS val_raw, sum(a.lev_raw) AS lev_raw,
           sum(a.lev_abs_w) AS lev_abs_w, sum(a.val_abs) AS val_abs
    FROM euroleague.player_stats_action_context a
    WHERE a.game_id = ANY(target_game_ids)
      AND a.action_player_id IS NOT NULL
      AND (a.is_overtime OR a.regulation_seconds_remaining <= 300)
      AND (a.is_overtime OR a.pre_abs_margin <= 5)
    GROUP BY a.game_id, a.team_id, a.action_player_id
  ),
  base AS (
    SELECT
      game_id, team_id, player_id,
      coalesce(b.pts, 0) pts, coalesce(b.reb, 0) reb, coalesce(b.oreb, 0) oreb, coalesce(b.dreb, 0) dreb,
      coalesce(b.ast, 0) ast, coalesce(b.stl, 0) stl, coalesce(b.blk, 0) blk, coalesce(b.tov, 0) tov,
      coalesce(b.fg2m, 0) fg2m, coalesce(b.fg2a, 0) fg2a, coalesce(b.fg3m, 0) fg3m, coalesce(b.fg3a, 0) fg3a,
      coalesce(b.ftm, 0) ftm, coalesce(b.fta, 0) fta, coalesce(b.player_ts_poss, 0) player_ts_poss,
      coalesce(b.player_tov, 0) player_tov, coalesce(f.floor_possessions, 0) floor_possessions
    FROM box b
    FULL JOIN floor f USING (game_id, team_id, player_id)
  )
  SELECT
    x.game_id, x.team_id, x.player_id, x.pts, x.reb, x.oreb, x.dreb, x.ast, x.stl, x.blk, x.tov,
    x.fg2m, x.fg2a, x.fg3m, x.fg3a, x.ftm, x.fta, x.player_ts_poss, x.player_tov,
    x.floor_possessions, 'default-clutch-player-v2',
    coalesce(r.pf, 0), coalesce(r.fd, 0), coalesce(r.blka, 0), coalesce(r.used_poss, 0),
    coalesce(r.val_raw, 0), coalesce(r.lev_raw, 0), coalesce(r.lev_abs_w, 0), coalesce(r.val_abs, 0)
  FROM base x
  LEFT JOIN rating r USING (game_id, team_id, player_id);

  GET DIAGNOSTICS inserted_count = ROW_COUNT;
  RETURN inserted_count;
END;
$function$;

-- ---------------------------------------------------------------------------
-- The per-game rows: the live body plus the eight columns, summed from the
-- action rows (refreshed first by the load) and joined to the rows the table
-- always had.
CREATE OR REPLACE FUNCTION euroleague.refresh_player_traditional_by_game_for_games(p_game_ids bigint[])
 RETURNS bigint
 LANGUAGE plpgsql
 SET search_path TO 'pg_catalog', 'euroleague', 'public'
AS $function$
DECLARE
  inserted_count bigint := 0;
BEGIN
  IF p_game_ids IS NULL OR array_length(p_game_ids, 1) IS NULL THEN
    DELETE FROM euroleague.player_traditional_by_game;
  ELSE
    DELETE FROM euroleague.player_traditional_by_game
    WHERE game_id = ANY(p_game_ids);
  END IF;

  INSERT INTO euroleague.player_traditional_by_game (
    competition, game_year, game_id, team_id, player_id, load_run_id,
    gp, poss_on_floor, minutes,
    pts, reb, oreb, dreb, ast, stl, blk, tov,
    fg2m, fg2a, fg3m, fg3a, ftm, fta,
    player_ts_poss, player_tov, team_ts_poss, team_tov, team_poss,
    derivation_version, derived_at,
    pf, fd, blka, used_poss, val_raw, lev_raw, lev_abs_w, val_abs
  )
  WITH roster AS MATERIALIZED (
    SELECT s.competition, s.season::integer AS game_year,
      fr.game_id, fr.team_id, fr.player_id, fr.load_run_id,
      coalesce((fr.boxscore_stats ->> 'Points')::numeric, 0) pts,
      coalesce((fr.boxscore_stats ->> 'TotalRebounds')::numeric, 0) reb,
      coalesce((fr.boxscore_stats ->> 'OffensiveRebounds')::numeric, 0) oreb,
      coalesce((fr.boxscore_stats ->> 'DefensiveRebounds')::numeric, 0) dreb,
      coalesce((fr.boxscore_stats ->> 'Assistances')::numeric, 0) ast,
      coalesce((fr.boxscore_stats ->> 'Steals')::numeric, 0) stl,
      coalesce((fr.boxscore_stats ->> 'BlocksFavour')::numeric, 0) blk,
      coalesce((fr.boxscore_stats ->> 'Turnovers')::numeric, 0) tov,
      coalesce((fr.boxscore_stats ->> 'FieldGoalsMade2')::numeric, 0) fg2m,
      coalesce((fr.boxscore_stats ->> 'FieldGoalsAttempted2')::numeric, 0) fg2a,
      coalesce((fr.boxscore_stats ->> 'FieldGoalsMade3')::numeric, 0) fg3m,
      coalesce((fr.boxscore_stats ->> 'FieldGoalsAttempted3')::numeric, 0) fg3a,
      coalesce((fr.boxscore_stats ->> 'FreeThrowsMade')::numeric, 0) ftm,
      coalesce((fr.boxscore_stats ->> 'FreeThrowsAttempted')::numeric, 0) fta
    FROM euroleague.full_rosters fr
    JOIN euroleague.schedule s ON s.game_id = fr.game_id
    JOIN euroleague.players p ON p.player_id = fr.player_id
    WHERE (p_game_ids IS NULL OR fr.game_id = ANY(p_game_ids))
      AND lower(p.provider_player_id) NOT IN ('team', 'total')
      AND lower(btrim(p.display_name)) NOT IN ('team', 'total')
  ), exposure AS MATERIALIZED (
    -- lineup_totals already carries the resolved five player IDs. Expanding
    -- those five IDs once during publication preserves the legacy reader's
    -- exact lineup seconds without crossing the roster against lineup names.
    SELECT l.game_id, l.team_id, u.player_id,
      coalesce(sum(l.possessions), 0)::numeric AS poss_on_floor,
      coalesce(sum(l.seconds), 0)::numeric / 60.0 AS minutes
    FROM euroleague.lineup_totals_by_game l
    CROSS JOIN LATERAL unnest(l.player_ids) AS u(player_id)
    WHERE l.type_lineup = 'offense'
      AND (p_game_ids IS NULL OR l.game_id = ANY(p_game_ids))
    GROUP BY l.game_id, l.team_id, u.player_id
  ), floor_poss AS MATERIALIZED (
    -- Migration 062: on the floor at a possession end = played the
    -- game, whichever lineup the possession is credited to.
    SELECT DISTINCT a.game_id, a.team_id, u.player_id
    FROM euroleague.player_stats_actions_by_game a
    JOIN euroleague.lineup_totals_by_game l
      ON l.game_id = a.game_id AND l.team_id = a.team_id
     AND l.own_lineup = a.own_lineup AND l.type_lineup = 'offense'
    CROSS JOIN LATERAL unnest(l.player_ids) AS u(player_id)
    WHERE a.type_lineup = 'offense' AND a.possession_flag = 1
      AND (p_game_ids IS NULL OR a.game_id = ANY(p_game_ids))
  ), player_usage AS MATERIALIZED (
    SELECT pf.game_id, pf.team_id, pf.player_id,
      coalesce(sum(pf.player_ts_poss_count), 0)::numeric AS player_ts_poss,
      coalesce(sum(pf.player_tov_count), 0)::numeric AS player_tov
    FROM euroleague.player_four_factors_by_game pf
    WHERE pf.type_lineup = 'offense'
      AND (p_game_ids IS NULL OR pf.game_id = ANY(p_game_ids))
    GROUP BY pf.game_id, pf.team_id, pf.player_id
  ), team_usage AS MATERIALIZED (
    SELECT tf.game_id, tf.team_id,
      coalesce(sum(tf.off_ts_poss), 0)::numeric AS team_ts_poss,
      coalesce(sum(tf.off_tov), 0)::numeric AS team_tov,
      coalesce(sum(tf.off_poss), 0)::numeric AS team_poss
    FROM euroleague.team_four_factors_by_game tf
    WHERE p_game_ids IS NULL OR tf.game_id = ANY(p_game_ids)
    GROUP BY tf.game_id, tf.team_id
  ), rating AS MATERIALIZED (
    -- 074: the player rating's counts, from the player's own action rows
    SELECT a.game_id, a.team_id, a.action_player_id AS player_id,
      sum(a.pf)::integer AS pf, sum(a.fd)::integer AS fd, sum(a.blka)::integer AS blka,
      sum(a.used_poss)::integer AS used_poss,
      sum(a.val_raw) AS val_raw, sum(a.lev_raw) AS lev_raw,
      sum(a.lev_abs_w) AS lev_abs_w, sum(a.val_abs) AS val_abs
    FROM euroleague.player_stats_action_context a
    WHERE a.action_player_id IS NOT NULL
      AND (p_game_ids IS NULL OR a.game_id = ANY(p_game_ids))
    GROUP BY a.game_id, a.team_id, a.action_player_id
  ), typed AS (
    SELECT r.*,
      coalesce(e.poss_on_floor, 0)::numeric AS poss_on_floor,
      coalesce(e.minutes, 0)::numeric AS minutes,
      coalesce(pu.player_ts_poss, 0)::numeric AS player_ts_poss,
      coalesce(pu.player_tov, 0)::numeric AS player_tov,
      coalesce(t.team_ts_poss, 0)::numeric AS team_ts_poss,
      coalesce(t.team_tov, 0)::numeric AS team_tov,
      coalesce(t.team_poss, 0)::numeric AS team_poss,
      (fp.player_id IS NOT NULL) AS on_floor_at_poss,
      coalesce(rt.pf, 0) AS r_pf, coalesce(rt.fd, 0) AS r_fd, coalesce(rt.blka, 0) AS r_blka,
      coalesce(rt.used_poss, 0) AS r_used_poss,
      coalesce(rt.val_raw, 0) AS r_val_raw, coalesce(rt.lev_raw, 0) AS r_lev_raw,
      coalesce(rt.lev_abs_w, 0) AS r_lev_abs_w, coalesce(rt.val_abs, 0) AS r_val_abs
    FROM roster r
    LEFT JOIN exposure e
      ON e.game_id = r.game_id AND e.team_id = r.team_id
     AND e.player_id = r.player_id
    LEFT JOIN player_usage pu
      ON pu.game_id = r.game_id AND pu.team_id = r.team_id
     AND pu.player_id = r.player_id
    LEFT JOIN team_usage t
      ON t.game_id = r.game_id AND t.team_id = r.team_id
    LEFT JOIN floor_poss fp
      ON fp.game_id = r.game_id AND fp.team_id = r.team_id AND fp.player_id = r.player_id
    LEFT JOIN rating rt
      ON rt.game_id = r.game_id AND rt.team_id = r.team_id AND rt.player_id = r.player_id
  )
  SELECT competition, game_year, game_id, team_id, player_id, load_run_id,
    1, poss_on_floor, minutes,
    pts, reb, oreb, dreb, ast, stl, blk, tov,
    fg2m, fg2a, fg3m, fg3a, ftm, fta,
    player_ts_poss, player_tov, team_ts_poss, team_tov, team_poss,
    'player-traditional-pergame-v1', now(),
    r_pf, r_fd, r_blka, r_used_poss, r_val_raw, r_lev_raw, r_lev_abs_w, r_val_abs
  FROM typed
  WHERE minutes > 0 OR poss_on_floor > 0 OR on_floor_at_poss
     OR pts + reb + ast + stl + blk + tov + fg2a + fg3a + fta > 0;

  GET DIAGNOSTICS inserted_count = ROW_COUNT;
  RETURN inserted_count;
END;
$function$;

-- ---------------------------------------------------------------------------
-- player_rating_constants(competition, season, clutch window): the
-- league-season constants (basketball_test.player_rating_constants, on the
-- EuroLeague tables), over every player of the competition-season under the
-- same clutch window and no other filter.
--   n = sum(lev_abs_w) / sum(val_abs), k_val = sum(val_raw) / sum(poss),
--   k_lev = sum(lev_raw) / n / sum(poss), u = sum(used_poss) / sum(poss)
-- No window reads player_traditional_by_game (poss_on_floor), the standard
-- window (5 points, 5:00, unrestricted overtime)
-- default_clutch_player_totals_by_game (floor_possessions), any other window
-- the action rows (the credited lineup's players at each possession end, as
-- the physical lineup's players at each possession end, as
-- floor_possessions counts them); p_force_actions reads the action rows for
-- every window.
DROP FUNCTION IF EXISTS euroleague.player_rating_constants(text, integer, integer, text, integer, boolean, boolean);

CREATE FUNCTION euroleague.player_rating_constants(
  p_competition text,
  p_game_year integer,
  p_max_margin integer DEFAULT NULL,
  p_margin_status text DEFAULT 'all',
  p_max_time_remaining integer DEFAULT NULL,
  p_ot_margin_filter boolean DEFAULT FALSE,
  p_force_actions boolean DEFAULT FALSE
)
RETURNS TABLE (k_val double precision, k_lev double precision, n double precision, u double precision)
LANGUAGE sql
STABLE
SET search_path TO 'pg_catalog', 'euroleague', 'public'
SET plan_cache_mode TO 'force_custom_plan'
AS $function$
WITH opts AS (
  SELECT coalesce(nullif(btrim(p_competition), ''), 'E') AS competition,
         coalesce(nullif(btrim(p_margin_status), ''), 'all') AS status,
         p_max_margin IS NULL AND p_max_time_remaining IS NULL
           AND coalesce(nullif(btrim(p_margin_status), ''), 'all') = 'all'
           AND NOT coalesce(p_ot_margin_filter, FALSE) AS no_clutch,
         p_max_margin = 5 AND p_max_time_remaining = 300
           AND coalesce(nullif(btrim(p_margin_status), ''), 'all') = 'all'
           AND NOT coalesce(p_ot_margin_filter, FALSE) AS standard
),
season_games AS MATERIALIZED (
  SELECT s.game_id
  FROM euroleague.schedule s CROSS JOIN opts o
  WHERE s.competition = o.competition AND s.season::integer = p_game_year
),
from_tables AS (
  SELECT sum(f.val_raw) AS val_raw, sum(f.lev_raw) AS lev_raw, sum(f.lev_abs_w) AS lev_abs_w,
         sum(f.val_abs) AS val_abs, sum(f.used_poss)::double precision AS used, sum(f.poss)::double precision AS poss
  FROM (
    SELECT t.val_raw, t.lev_raw, t.lev_abs_w, t.val_abs, t.used_poss, t.poss_on_floor AS poss
    FROM euroleague.player_traditional_by_game t
    JOIN season_games g ON g.game_id = t.game_id
    WHERE (SELECT no_clutch FROM opts) AND NOT p_force_actions
    UNION ALL
    SELECT t.val_raw, t.lev_raw, t.lev_abs_w, t.val_abs, t.used_poss, t.floor_possessions
    FROM euroleague.default_clutch_player_totals_by_game t
    JOIN season_games g ON g.game_id = t.game_id
    WHERE (SELECT standard FROM opts) AND NOT p_force_actions
  ) f
),
acts AS MATERIALIZED (
  SELECT a.*
  FROM euroleague.player_stats_action_context a
  JOIN season_games g ON g.game_id = a.game_id
  CROSS JOIN opts o
  WHERE (p_force_actions OR NOT (o.no_clutch OR o.standard))
    AND (a.is_overtime OR p_max_time_remaining IS NULL
         OR a.regulation_seconds_remaining <= p_max_time_remaining)
    AND (
      (a.is_overtime AND NOT coalesce(p_ot_margin_filter, FALSE))
      OR (p_max_margin IS NULL OR a.pre_abs_margin <= p_max_margin)
         AND (o.status = 'all'
           OR (o.status = 'leading' AND a.pre_status > 0)
           OR (o.status = 'trailing' AND a.pre_status < 0)
           OR (o.status = 'tied' AND a.pre_status = 0))
    )
),
lineup_map AS MATERIALIZED (
  SELECT DISTINCT l.game_id, l.team_id, l.own_lineup, u.player_id
  FROM euroleague.lineup_totals_by_game l
  JOIN season_games g ON g.game_id = l.game_id
  CROSS JOIN LATERAL unnest(l.player_ids) u(player_id)
  WHERE l.type_lineup = 'offense'
    AND (p_force_actions OR NOT (SELECT no_clutch OR standard FROM opts))
),
from_actions AS (
  SELECT
    (SELECT sum(a.val_raw) FROM acts a WHERE a.action_player_id IS NOT NULL) AS val_raw,
    (SELECT sum(a.lev_raw) FROM acts a WHERE a.action_player_id IS NOT NULL) AS lev_raw,
    (SELECT sum(a.lev_abs_w) FROM acts a WHERE a.action_player_id IS NOT NULL) AS lev_abs_w,
    (SELECT sum(a.val_abs) FROM acts a WHERE a.action_player_id IS NOT NULL) AS val_abs,
    (SELECT sum(a.used_poss)::double precision FROM acts a WHERE a.action_player_id IS NOT NULL) AS used,
    -- every player on the floor for each possession end (the physical lineup,
    -- as the standard window's floor_possessions)
    (SELECT count(*)::double precision
       FROM (SELECT DISTINCT a.game_id, a.team_id, a.own_lineup, a.source_event_order
               FROM acts a
              WHERE a.type_lineup = 'offense' AND a.possession_flag = 1
                AND a.own_lineup IS NOT NULL) pe
       JOIN lineup_map lm
         ON lm.game_id = pe.game_id AND lm.team_id = pe.team_id AND lm.own_lineup = pe.own_lineup) AS poss
),
totals AS (
  SELECT * FROM from_tables WHERE (SELECT no_clutch OR standard FROM opts) AND NOT p_force_actions
  UNION ALL
  SELECT * FROM from_actions WHERE p_force_actions OR NOT (SELECT no_clutch OR standard FROM opts)
)
SELECT t.val_raw / nullif(t.poss, 0),
       t.lev_raw / nullif(t.lev_abs_w / nullif(t.val_abs, 0), 0) / nullif(t.poss, 0),
       t.lev_abs_w / nullif(t.val_abs, 0),
       t.used / nullif(t.poss, 0)
FROM totals t
$function$;

REVOKE ALL ON FUNCTION euroleague.player_rating_constants(text, integer, integer, text, integer, boolean, boolean) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION euroleague.player_rating_constants(text, integer, integer, text, integer, boolean, boolean) TO service_role;

-- ---------------------------------------------------------------------------
-- The three Player Stats readers: the live bodies plus pir, value, lev_value.
DROP FUNCTION IF EXISTS euroleague.get_player_traditional_pergame(text, integer, date, date, text, text, text, text, text, text, integer, text, integer, integer, integer);

CREATE FUNCTION euroleague.get_player_traditional_pergame(p_competition text, p_game_year integer, p_start_date date DEFAULT NULL::date, p_end_date date DEFAULT NULL::date, p_team_ids_csv text DEFAULT NULL::text, p_phase_csv text DEFAULT NULL::text, p_opp_ids_csv text DEFAULT NULL::text, p_home_away text DEFAULT 'all'::text, p_outcome text DEFAULT 'all'::text, p_opp_rank_side text DEFAULT NULL::text, p_opp_rank_n integer DEFAULT NULL::integer, p_opp_rank_metric text DEFAULT NULL::text, p_min_gn integer DEFAULT NULL::integer, p_max_gn integer DEFAULT NULL::integer, p_last_n_games integer DEFAULT NULL::integer)
 RETURNS TABLE(team_id bigint, player_id bigint, team_name text, "Player" text, gp integer, poss_on_floor numeric, minutes numeric, pts numeric, reb numeric, oreb numeric, dreb numeric, ast numeric, stl numeric, blk numeric, dfl numeric, tov numeric, fgm numeric, fga numeric, fg_pct numeric, "3pm" numeric, "3pa" numeric, tp_pct numeric, ftm numeric, fta numeric, ft_pct numeric, efg numeric, ts numeric, usg_pct numeric, pir numeric, value numeric, lev_value numeric)
 LANGUAGE sql
 STABLE SECURITY DEFINER
 SET search_path TO 'pg_catalog', 'euroleague', 'public'
 SET plan_cache_mode TO 'force_custom_plan'
AS $function$
WITH normalized AS (
  SELECT coalesce(nullif(btrim(p_competition), ''), 'E') competition,
    CASE WHEN nullif(btrim(p_team_ids_csv), '') IS NULL THEN NULL::bigint[]
      ELSE string_to_array(regexp_replace(p_team_ids_csv, '\s+', '', 'g'), ',')::bigint[] END team_ids,
    CASE WHEN nullif(btrim(p_phase_csv), '') IS NULL THEN NULL::text[]
      ELSE string_to_array(p_phase_csv, ',') END phases,
    CASE WHEN nullif(btrim(p_opp_ids_csv), '') IS NULL THEN NULL::bigint[]
      ELSE string_to_array(regexp_replace(p_opp_ids_csv, '\s+', '', 'g'), ',')::bigint[] END opp_ids,
    coalesce(nullif(btrim(p_home_away), ''), 'all') home_away,
    coalesce(nullif(btrim(p_outcome), ''), 'all') outcome,
    nullif(btrim(p_opp_rank_side), '') rank_side,
    coalesce(nullif(btrim(p_opp_rank_metric), ''), 'net') rank_metric
), schedule_ranked AS (
  SELECT fs.*, row_number() OVER (
    PARTITION BY fs.team_id ORDER BY fs.game_date DESC, fs.game_id DESC
  ) team_game_rank
  FROM euroleague.final_schedule_mv fs CROSS JOIN normalized n
  WHERE fs.competition = n.competition AND fs.game_year = p_game_year
), opponent_ranks AS (
  SELECT r.team_id, r.off_rank, r.def_rank, r.net_rank,
    count(*) OVER () team_count
  FROM euroleague.team_ppp_ratings_mv r CROSS JOIN normalized n
  WHERE r.competition = n.competition AND r.game_year = p_game_year
), games_filtered AS MATERIALIZED (
  SELECT s.game_id, s.team_id
  FROM schedule_ranked s CROSS JOIN normalized n
  LEFT JOIN opponent_ranks r ON r.team_id = s.opp_team_id
  WHERE (p_start_date IS NULL OR s.game_date >= p_start_date)
    AND (p_end_date IS NULL OR s.game_date <= p_end_date)
    AND (n.team_ids IS NULL OR s.team_id = ANY(n.team_ids))
    AND (n.phases IS NULL OR s.phase = ANY(n.phases))
    AND (n.opp_ids IS NULL OR s.opp_team_id = ANY(n.opp_ids))
    AND (n.home_away = 'all' OR n.home_away = 'home' AND s.is_home
      OR n.home_away = 'away' AND NOT s.is_home)
    AND (n.outcome = 'all' OR n.outcome = 'win' AND s.has_won
      OR n.outcome = 'loss' AND NOT s.has_won)
    AND (n.rank_side IS NULL OR p_opp_rank_n IS NULL
      OR n.rank_side = 'top' AND CASE n.rank_metric WHEN 'off' THEN r.off_rank
        WHEN 'def' THEN r.def_rank ELSE r.net_rank END <= p_opp_rank_n
      OR n.rank_side = 'bottom' AND CASE n.rank_metric WHEN 'off' THEN r.off_rank
        WHEN 'def' THEN r.def_rank ELSE r.net_rank END
        > r.team_count - p_opp_rank_n)
    AND (p_min_gn IS NULL OR s.round_number >= p_min_gn)
    AND (p_max_gn IS NULL OR s.round_number <= p_max_gn)
    AND (p_last_n_games IS NULL OR s.team_game_rank <= p_last_n_games)
), agg AS (
  SELECT f.team_id, f.player_id, sum(f.gp)::integer gp,
    sum(f.poss_on_floor)::numeric poss_on_floor,
    sum(f.minutes)::numeric minutes,
    sum(f.pts)::numeric pts, sum(f.reb)::numeric reb,
    sum(f.oreb)::numeric oreb, sum(f.dreb)::numeric dreb,
    sum(f.ast)::numeric ast, sum(f.stl)::numeric stl,
    sum(f.blk)::numeric blk, sum(f.tov)::numeric tov,
    sum(f.fg2m)::numeric fg2m, sum(f.fg2a)::numeric fg2a,
    sum(f.fg3m)::numeric fg3m, sum(f.fg3a)::numeric fg3a,
    sum(f.ftm)::numeric ftm, sum(f.fta)::numeric fta,
    sum(f.player_ts_poss)::numeric player_ts_poss,
    sum(f.player_tov)::numeric player_tov,
    sum(f.team_ts_poss)::numeric team_ts_poss,
    sum(f.team_tov)::numeric team_tov,
    sum(f.team_poss)::numeric team_poss,
    sum(f.pf)::numeric pf, sum(f.fd)::numeric fd, sum(f.blka)::numeric blka,
    sum(f.used_poss)::integer used_poss,
    sum(f.val_raw) val_raw, sum(f.lev_raw) lev_raw
  FROM euroleague.player_traditional_by_game f
  JOIN games_filtered g USING (game_id, team_id)
  WHERE f.competition = (SELECT competition FROM normalized)
    AND f.game_year = p_game_year
  GROUP BY f.team_id, f.player_id
), rating_const AS (
  -- the player rating's league-season constants (no clutch window, no other filter)
  SELECT * FROM euroleague.player_rating_constants((SELECT competition FROM normalized), p_game_year)
)
SELECT a.team_id, a.player_id, t.display_name,
  euroleague.person_display_name(p.display_name),
  a.gp, a.poss_on_floor, a.minutes,
  a.pts, a.reb, a.oreb, a.dreb, a.ast, a.stl, a.blk,
  NULL::numeric, a.tov,
  a.fg2m + a.fg3m, a.fg2a + a.fg3a,
  round(100 * (a.fg2m + a.fg3m) / nullif(a.fg2a + a.fg3a, 0), 1),
  a.fg3m, a.fg3a, round(100 * a.fg3m / nullif(a.fg3a, 0), 1),
  a.ftm, a.fta, round(100 * a.ftm / nullif(a.fta, 0), 1),
  round(100 * (a.fg2m + 1.5 * a.fg3m) / nullif(a.fg2a + a.fg3a, 0), 1),
  round(100 * a.pts / nullif(2 * a.player_ts_poss, 0), 1),
  round(100 * (a.player_ts_poss + a.player_tov) * a.team_poss
    / nullif((a.team_ts_poss + a.team_tov) * a.poss_on_floor, 0), 1),
  a.pts + a.reb + a.ast + a.stl + a.blk + a.fd
    - (a.fg2a + a.fg3a - a.fg2m - a.fg3m) - (a.fta - a.ftm) - a.tov - a.blka - a.pf,
  round(rf.value::numeric, 1),
  round(rf.lev_value::numeric, 1)
FROM agg a
JOIN euroleague.teams t ON t.team_id = a.team_id
JOIN euroleague.players p ON p.player_id = a.player_id
CROSS JOIN rating_const rc
CROSS JOIN LATERAL basketball_test.player_rating_finish(a.val_raw, a.lev_raw, a.used_poss, a.poss_on_floor::integer,
                                                        rc.k_val, rc.k_lev, rc.n, rc.u) rf
$function$;

REVOKE ALL ON FUNCTION euroleague.get_player_traditional_pergame(text, integer, date, date, text, text, text, text, text, text, integer, text, integer, integer, integer) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION euroleague.get_player_traditional_pergame(text, integer, date, date, text, text, text, text, text, text, integer, text, integer, integer, integer) TO app_readonly;

DROP FUNCTION IF EXISTS euroleague.get_player_traditional_standard_clutch(text, integer, date, date, text, text, text, text, text, text, integer, text, integer, integer, integer);

CREATE FUNCTION euroleague.get_player_traditional_standard_clutch(p_competition text, p_game_year integer, p_start_date date DEFAULT NULL::date, p_end_date date DEFAULT NULL::date, p_team_ids_csv text DEFAULT NULL::text, p_phase_csv text DEFAULT NULL::text, p_opp_ids_csv text DEFAULT NULL::text, p_home_away text DEFAULT 'all'::text, p_outcome text DEFAULT 'all'::text, p_opp_rank_side text DEFAULT NULL::text, p_opp_rank_n integer DEFAULT NULL::integer, p_opp_rank_metric text DEFAULT NULL::text, p_min_gn integer DEFAULT NULL::integer, p_max_gn integer DEFAULT NULL::integer, p_last_n_games integer DEFAULT NULL::integer)
 RETURNS TABLE(team_id bigint, player_id bigint, team_name text, "Player" text, gp integer, poss_on_floor numeric, minutes numeric, pts numeric, reb numeric, oreb numeric, dreb numeric, ast numeric, stl numeric, blk numeric, dfl numeric, tov numeric, fgm numeric, fga numeric, fg_pct numeric, "3pm" numeric, "3pa" numeric, tp_pct numeric, ftm numeric, fta numeric, ft_pct numeric, efg numeric, ts numeric, usg_pct numeric, pir numeric, value numeric, lev_value numeric)
 LANGUAGE sql
 STABLE SECURITY DEFINER
 SET search_path TO 'pg_catalog', 'euroleague', 'public'
 SET plan_cache_mode TO 'force_custom_plan'
AS $function$
WITH filtered_facts AS MATERIALIZED (
  SELECT f.*
  FROM euroleague.filtered_team_game_facts(
    p_competition, p_game_year, p_start_date, p_end_date,
    p_team_ids_csv, p_phase_csv, p_opp_ids_csv, p_home_away, p_outcome,
    p_opp_rank_side, p_opp_rank_n, p_opp_rank_metric,
    5, 'all', 300, false, p_min_gn, p_max_gn, p_last_n_games,
    NULL, NULL, NULL, NULL
  ) f
),
selected_games AS MATERIALIZED (
  SELECT DISTINCT game_id, team_id, team_name FROM filtered_facts
),
roster AS MATERIALIZED (
  SELECT sg.game_id, sg.team_id, sg.team_name,
         fr.player_id, fr.source_player_name,
         euroleague.person_display_name(p.display_name) AS player_name
  FROM selected_games sg
  JOIN euroleague.full_rosters fr
    ON fr.game_id = sg.game_id AND fr.team_id = sg.team_id
  JOIN euroleague.players p ON p.player_id = fr.player_id
  WHERE lower(p.provider_player_id) NOT IN ('team', 'total')
    AND lower(btrim(p.display_name)) NOT IN ('team', 'total')
),
exposure AS (
  SELECT r.game_id, r.team_id, r.player_id,
         coalesce(sum(ff.possessions) FILTER (
           WHERE r.source_player_name = ANY(ff.own_lineup)), 0)::numeric AS poss_on_floor,
         coalesce(sum(ff.seconds) FILTER (
           WHERE r.source_player_name = ANY(ff.own_lineup)), 0)::numeric / 60.0 AS minutes
  FROM roster r
  LEFT JOIN filtered_facts ff
    ON ff.game_id = r.game_id AND ff.team_id = r.team_id
   AND ff.type_lineup = 'offense'
  GROUP BY r.game_id, r.team_id, r.player_id
),
team_usage AS (
  SELECT game_id, team_id,
         sum(ts_possessions)::numeric AS team_ts_poss,
         sum(turnovers)::numeric AS team_tov,
         sum(possessions)::numeric AS team_poss
  FROM filtered_facts
  WHERE type_lineup = 'offense'
  GROUP BY game_id, team_id
),
player_games AS (
  SELECT r.game_id, r.team_id, r.player_id, r.team_name, r.player_name,
         e.poss_on_floor, e.minutes,
         -- D40: the game counts towards gp from floor presence, not credited
         -- possessions; the sums keep the rows they always had (in_sums).
         (e.minutes > 0 OR coalesce(c.floor_possessions, 0) > 0
          OR coalesce(c.pts + c.reb + c.ast + c.stl + c.blk + c.tov
                      + c.fg2a + c.fg3a + c.fta, 0) > 0) AS plays,
         coalesce(c.player_ts_poss, 0)::numeric AS player_ts_poss,
         coalesce(c.player_tov, 0)::numeric AS player_tov,
         CASE WHEN in_sums THEN coalesce(tu.team_ts_poss, 0) ELSE 0 END::numeric AS team_ts_poss,
         CASE WHEN in_sums THEN coalesce(tu.team_tov, 0) ELSE 0 END::numeric AS team_tov,
         CASE WHEN in_sums THEN coalesce(tu.team_poss, 0) ELSE 0 END::numeric AS team_poss,
         coalesce(c.pts, 0)::numeric AS pts,
         coalesce(c.reb, 0)::numeric AS reb,
         coalesce(c.oreb, 0)::numeric AS oreb,
         coalesce(c.dreb, 0)::numeric AS dreb,
         coalesce(c.ast, 0)::numeric AS ast,
         coalesce(c.stl, 0)::numeric AS stl,
         coalesce(c.blk, 0)::numeric AS blk,
         coalesce(c.tov, 0)::numeric AS tov,
         coalesce(c.fg2m, 0)::numeric AS fg2m,
         coalesce(c.fg2a, 0)::numeric AS fg2a,
         coalesce(c.fg3m, 0)::numeric AS fg3m,
         coalesce(c.fg3a, 0)::numeric AS fg3a,
         coalesce(c.ftm, 0)::numeric AS ftm,
         coalesce(c.fta, 0)::numeric AS fta,
         -- 074: the player rating's counts and its possessions (the table's
         -- floor possessions, as the league-season constants count them)
         coalesce(c.pf, 0)::numeric AS pf,
         coalesce(c.fd, 0)::numeric AS fd,
         coalesce(c.blka, 0)::numeric AS blka,
         coalesce(c.used_poss, 0) AS used_poss,
         coalesce(c.val_raw, 0) AS val_raw,
         coalesce(c.lev_raw, 0) AS lev_raw,
         coalesce(c.floor_possessions, 0) AS rating_poss
  FROM roster r
  JOIN exposure e USING (game_id, team_id, player_id)
  LEFT JOIN euroleague.default_clutch_player_totals_by_game c
    USING (game_id, team_id, player_id)
  LEFT JOIN team_usage tu USING (game_id, team_id)
  CROSS JOIN LATERAL (SELECT e.minutes > 0 OR e.poss_on_floor > 0
     OR coalesce(c.pts + c.reb + c.ast + c.stl + c.blk + c.tov
                 + c.fg2a + c.fg3a + c.fta, 0) > 0 AS in_sums) s
  -- 074: a game whose only play in the window is one the rating counts (a
  -- foul, a foul drawn) keeps its row in the sums, as the custom window keeps
  -- it; it adds no game played (plays is unchanged)
  WHERE s.in_sums OR coalesce(c.floor_possessions, 0) > 0
     OR coalesce(c.pf + c.fd + c.blka + c.used_poss, 0) > 0 OR coalesce(c.val_abs, 0) > 0
),
agg AS (
  SELECT team_id, player_id, min(team_name) AS team_name,
         min(player_name) AS player_name,
         count(DISTINCT game_id) FILTER (WHERE plays)::integer AS gp,
         sum(poss_on_floor)::numeric AS poss_on_floor, sum(minutes)::numeric AS minutes,
         sum(player_ts_poss)::numeric AS player_ts_poss,
         sum(player_tov)::numeric AS player_tov,
         sum(team_ts_poss)::numeric AS team_ts_poss,
         sum(team_tov)::numeric AS team_tov, sum(team_poss)::numeric AS team_poss,
         sum(pts)::numeric AS pts, sum(reb)::numeric AS reb,
         sum(oreb)::numeric AS oreb, sum(dreb)::numeric AS dreb,
         sum(ast)::numeric AS ast, sum(stl)::numeric AS stl,
         sum(blk)::numeric AS blk, sum(tov)::numeric AS tov,
         sum(fg2m)::numeric AS fg2m, sum(fg2a)::numeric AS fg2a,
         sum(fg3m)::numeric AS fg3m, sum(fg3a)::numeric AS fg3a,
         sum(ftm)::numeric AS ftm, sum(fta)::numeric AS fta,
         sum(pf)::numeric AS pf, sum(fd)::numeric AS fd, sum(blka)::numeric AS blka,
         sum(used_poss)::integer AS used_poss,
         sum(val_raw) AS val_raw, sum(lev_raw) AS lev_raw,
         sum(rating_poss)::integer AS rating_poss
  FROM player_games GROUP BY team_id, player_id
  HAVING count(DISTINCT game_id) FILTER (WHERE plays) > 0
),
rating_const AS (
  -- the player rating's league-season constants (the standard window, no other filter)
  SELECT * FROM euroleague.player_rating_constants(p_competition, p_game_year, 5, 'all', 300, false)
)
SELECT team_id, player_id, team_name, player_name AS "Player", gp,
       poss_on_floor, minutes, pts, reb, oreb, dreb, ast, stl, blk,
       NULL::numeric AS dfl, tov,
       fg2m + fg3m AS fgm, fg2a + fg3a AS fga,
       round(100 * (fg2m + fg3m) / nullif(fg2a + fg3a, 0), 1) AS fg_pct,
       fg3m AS "3pm", fg3a AS "3pa",
       round(100 * fg3m / nullif(fg3a, 0), 1) AS tp_pct,
       ftm, fta, round(100 * ftm / nullif(fta, 0), 1) AS ft_pct,
       round(100 * (fg2m + 1.5 * fg3m) / nullif(fg2a + fg3a, 0), 1) AS efg,
       round(100 * pts / nullif(2 * player_ts_poss, 0), 1) AS ts,
       round(100 * (player_ts_poss + player_tov) * team_poss
             / nullif((team_ts_poss + team_tov) * poss_on_floor, 0), 1) AS usg_pct,
       pts + reb + ast + stl + blk + fd
         - (fg2a + fg3a - fg2m - fg3m) - (fta - ftm) - tov - blka - pf AS pir,
       round(rf.value::numeric, 1) AS value,
       round(rf.lev_value::numeric, 1) AS lev_value
FROM agg
CROSS JOIN rating_const rc
CROSS JOIN LATERAL basketball_test.player_rating_finish(agg.val_raw, agg.lev_raw, agg.used_poss, agg.rating_poss,
                                                        rc.k_val, rc.k_lev, rc.n, rc.u) rf
$function$;

REVOKE ALL ON FUNCTION euroleague.get_player_traditional_standard_clutch(text, integer, date, date, text, text, text, text, text, text, integer, text, integer, integer, integer) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION euroleague.get_player_traditional_standard_clutch(text, integer, date, date, text, text, text, text, text, text, integer, text, integer, integer, integer) TO app_readonly;

DROP FUNCTION IF EXISTS euroleague.get_player_traditional_custom_clutch(text, integer, date, date, text, text, text, text, text, text, integer, text, integer, text, integer, boolean, integer, integer, integer);

CREATE FUNCTION euroleague.get_player_traditional_custom_clutch(p_competition text, p_game_year integer, p_start_date date DEFAULT NULL::date, p_end_date date DEFAULT NULL::date, p_team_ids_csv text DEFAULT NULL::text, p_phase_csv text DEFAULT NULL::text, p_opp_ids_csv text DEFAULT NULL::text, p_home_away text DEFAULT 'all'::text, p_outcome text DEFAULT 'all'::text, p_opp_rank_side text DEFAULT NULL::text, p_opp_rank_n integer DEFAULT NULL::integer, p_opp_rank_metric text DEFAULT NULL::text, p_max_margin integer DEFAULT NULL::integer, p_margin_status text DEFAULT NULL::text, p_max_time_remaining integer DEFAULT NULL::integer, p_ot_margin_filter boolean DEFAULT false, p_min_gn integer DEFAULT NULL::integer, p_max_gn integer DEFAULT NULL::integer, p_last_n_games integer DEFAULT NULL::integer)
 RETURNS TABLE(team_id bigint, player_id bigint, team_name text, "Player" text, gp integer, poss_on_floor numeric, minutes numeric, pts numeric, reb numeric, oreb numeric, dreb numeric, ast numeric, stl numeric, blk numeric, dfl numeric, tov numeric, fgm numeric, fga numeric, fg_pct numeric, "3pm" numeric, "3pa" numeric, tp_pct numeric, ftm numeric, fta numeric, ft_pct numeric, efg numeric, ts numeric, usg_pct numeric, pir numeric, value numeric, lev_value numeric)
 LANGUAGE plpgsql
 STABLE SECURITY DEFINER
 SET search_path TO 'pg_catalog', 'euroleague', 'public'
 SET plan_cache_mode TO 'force_custom_plan'
 SET jit TO 'off'
AS $function$
#variable_conflict use_column
BEGIN
RETURN QUERY
WITH normalized AS (
  SELECT coalesce(nullif(btrim(p_competition),''),'E') competition,
    CASE WHEN nullif(btrim(p_team_ids_csv),'') IS NULL THEN NULL::bigint[] ELSE string_to_array(regexp_replace(p_team_ids_csv,'\s+','','g'),',')::bigint[] END team_ids,
    CASE WHEN nullif(btrim(p_phase_csv),'') IS NULL THEN NULL::text[] ELSE string_to_array(p_phase_csv,',') END phases,
    CASE WHEN nullif(btrim(p_opp_ids_csv),'') IS NULL THEN NULL::bigint[] ELSE string_to_array(regexp_replace(p_opp_ids_csv,'\s+','','g'),',')::bigint[] END opp_ids,
    coalesce(nullif(btrim(p_home_away),''),'all') home_away,
    coalesce(nullif(btrim(p_outcome),''),'all') outcome,
    nullif(btrim(p_opp_rank_side),'') rank_side,
    coalesce(nullif(btrim(p_opp_rank_metric),''),'net') rank_metric
),
schedule_ranked AS (
  SELECT fs.*,row_number() OVER(PARTITION BY fs.team_id ORDER BY fs.game_date DESC,fs.game_id DESC) team_game_rank
  FROM euroleague.final_schedule_mv fs CROSS JOIN normalized n
  WHERE fs.competition=n.competition AND fs.game_year=p_game_year
),
opponent_ranks AS (
  SELECT r.team_id,r.off_rank,r.def_rank,r.net_rank,count(*) OVER() team_count
  FROM euroleague.team_ppp_ratings_mv r CROSS JOIN normalized n
  WHERE r.competition=n.competition AND r.game_year=p_game_year
),
games_filtered AS MATERIALIZED (
  SELECT sr.game_id,sr.team_id,sr.team_name
  FROM schedule_ranked sr CROSS JOIN normalized n
  LEFT JOIN opponent_ranks r ON r.team_id=sr.opp_team_id
  WHERE (p_start_date IS NULL OR sr.game_date>=p_start_date)
    AND (p_end_date IS NULL OR sr.game_date<=p_end_date)
    AND (n.team_ids IS NULL OR sr.team_id=ANY(n.team_ids))
    AND (n.phases IS NULL OR sr.phase=ANY(n.phases))
    AND (n.opp_ids IS NULL OR sr.opp_team_id=ANY(n.opp_ids))
    AND (n.home_away='all' OR (n.home_away='home' AND sr.is_home) OR (n.home_away='away' AND NOT sr.is_home))
    AND (n.outcome='all' OR (n.outcome='win' AND sr.has_won) OR (n.outcome='loss' AND NOT sr.has_won))
    AND (n.rank_side IS NULL OR p_opp_rank_n IS NULL
      OR (n.rank_side='top' AND CASE n.rank_metric WHEN 'off' THEN r.off_rank WHEN 'def' THEN r.def_rank ELSE r.net_rank END<=p_opp_rank_n)
      OR (n.rank_side='bottom' AND CASE n.rank_metric WHEN 'off' THEN r.off_rank WHEN 'def' THEN r.def_rank ELSE r.net_rank END>r.team_count-p_opp_rank_n))
    AND (p_min_gn IS NULL OR sr.round_number>=p_min_gn)
    AND (p_max_gn IS NULL OR sr.round_number<=p_max_gn)
    AND (p_last_n_games IS NULL OR sr.team_game_rank<=p_last_n_games)
),
acts AS MATERIALIZED (
  SELECT a.game_id,a.team_id,a.own_lineup,a.segment_id,a.source_event_order,
    a.event_elapsed_seconds,a.type_lineup,a.possession_flag,a.action_player_id,
    a.points,a.play_type,a.turnovers,a.fgm,a.fga,a.fg3_made,a.fg3_att,
    a.ft_attempts,a.ts_possessions,a.credit_own_lineup,
    a.pf,a.fd,a.blka,a.used_poss,a.val_raw,a.lev_raw
  FROM euroleague.player_stats_action_context a
  JOIN games_filtered gf USING(game_id,team_id)
  WHERE NOT a.is_overtime
    AND (p_max_time_remaining IS NULL
         OR a.regulation_seconds_remaining<=p_max_time_remaining)
    AND (p_max_margin IS NULL OR a.pre_abs_margin<=p_max_margin)
    AND (coalesce(nullif(btrim(p_margin_status),''),'all')='all'
      OR (p_margin_status='leading' AND a.pre_status>0)
      OR (p_margin_status='trailing' AND a.pre_status<0)
      OR (p_margin_status='tied' AND a.pre_status=0))
  UNION ALL
  SELECT a.game_id,a.team_id,a.own_lineup,a.segment_id,a.source_event_order,
    a.event_elapsed_seconds,a.type_lineup,a.possession_flag,a.action_player_id,
    a.points,a.play_type,a.turnovers,a.fgm,a.fga,a.fg3_made,a.fg3_att,
    a.ft_attempts,a.ts_possessions,a.credit_own_lineup,
    a.pf,a.fd,a.blka,a.used_poss,a.val_raw,a.lev_raw
  FROM euroleague.player_stats_action_context a
  JOIN games_filtered gf USING(game_id,team_id)
  WHERE a.is_overtime
    AND (NOT coalesce(p_ot_margin_filter,false) OR (
      (p_max_margin IS NULL OR a.pre_abs_margin<=p_max_margin)
      AND (coalesce(nullif(btrim(p_margin_status),''),'all')='all'
        OR (p_margin_status='leading' AND a.pre_status>0)
        OR (p_margin_status='trailing' AND a.pre_status<0)
        OR (p_margin_status='tied' AND a.pre_status=0))))
),
observed_lineups AS (
  SELECT game_id,team_id,own_lineup FROM acts WHERE own_lineup IS NOT NULL
  UNION SELECT game_id,team_id,credit_own_lineup FROM acts WHERE credit_own_lineup IS NOT NULL
),
lineup_identities AS (
  SELECT DISTINCT ol.game_id,ol.team_id,ol.own_lineup,l.player_ids
  FROM observed_lineups ol
  JOIN euroleague.lineup_totals_by_game l
    ON l.game_id=ol.game_id
   AND l.team_id=ol.team_id
   AND l.own_lineup=ol.own_lineup
   AND l.type_lineup='offense'
),
lineup_map AS MATERIALIZED (
  SELECT li.game_id,li.team_id,li.own_lineup,u.player_id
  FROM lineup_identities li
  CROSS JOIN LATERAL unnest(li.player_ids) u(player_id)
),
poss_end AS MATERIALIZED (
  SELECT DISTINCT game_id,team_id,own_lineup,credit_own_lineup,source_event_order poss_end_id
  FROM acts WHERE type_lineup='offense' AND possession_flag=1 AND own_lineup IS NOT NULL
),
player_usage AS MATERIALIZED (
  -- Migration 062: games played follow the floor lineup, possessions on
  -- the floor the credited one.
  SELECT player_id,team_id,coalesce(g.gp,0)::integer gp,coalesce(p.poss_on_floor,0)::numeric poss_on_floor
  FROM (SELECT lm.player_id,pe.team_id,count(DISTINCT pe.game_id)::integer gp
          FROM poss_end pe JOIN lineup_map lm USING(game_id,team_id,own_lineup)
         GROUP BY lm.player_id,pe.team_id) g
  FULL JOIN (SELECT lm.player_id,pe.team_id,
                    count(DISTINCT (pe.game_id,pe.team_id,pe.poss_end_id))::numeric poss_on_floor
               FROM poss_end pe JOIN lineup_map lm
                 ON lm.game_id=pe.game_id AND lm.team_id=pe.team_id AND lm.own_lineup=pe.credit_own_lineup
              GROUP BY lm.player_id,pe.team_id) p USING (player_id,team_id)
),
team_possession_totals AS MATERIALIZED (
  SELECT team_id,count(DISTINCT (game_id,team_id,poss_end_id))::numeric team_poss
  FROM poss_end GROUP BY team_id
),
rating_poss AS MATERIALIZED (
  -- 074: the player rating's possessions, the physical lineup at each
  -- possession end (as the standard window's floor_possessions)
  SELECT lm.player_id,pe.team_id,count(DISTINCT (pe.game_id,pe.team_id,pe.poss_end_id))::integer rating_poss
  FROM poss_end pe JOIN lineup_map lm USING(game_id,team_id,own_lineup)
  GROUP BY lm.player_id,pe.team_id
),
seg_times AS MATERIALIZED (
  SELECT game_id,team_id,own_lineup,segment_id,
    greatest(max(event_elapsed_seconds)-min(event_elapsed_seconds),0)::numeric seg_seconds
  FROM acts WHERE own_lineup IS NOT NULL AND segment_id IS NOT NULL AND event_elapsed_seconds IS NOT NULL
  GROUP BY game_id,team_id,own_lineup,segment_id
),
player_minutes AS MATERIALIZED (
  SELECT lm.player_id,st.team_id,round(sum(st.seg_seconds)::numeric/60.0,1) minutes
  FROM seg_times st JOIN lineup_map lm USING(game_id,team_id,own_lineup)
  GROUP BY lm.player_id,st.team_id
),
stats AS MATERIALIZED (
  SELECT a.action_player_id player_id,a.team_id,
    sum(CASE WHEN a.type_lineup='offense' THEN a.points ELSE 0 END)::numeric pts,
    sum(CASE WHEN a.play_type='O' AND a.type_lineup='offense' THEN 1 ELSE 0 END
      + CASE WHEN a.play_type='D' AND a.type_lineup='defense' THEN 1 ELSE 0 END)::numeric reb,
    sum(CASE WHEN a.play_type='O' AND a.type_lineup='offense' THEN 1 ELSE 0 END)::numeric oreb,
    sum(CASE WHEN a.play_type='D' AND a.type_lineup='defense' THEN 1 ELSE 0 END)::numeric dreb,
    sum(CASE WHEN a.play_type='AS' AND a.type_lineup='offense' THEN 1 ELSE 0 END)::numeric ast,
    sum(CASE WHEN a.play_type='ST' AND a.type_lineup='defense' THEN 1 ELSE 0 END)::numeric stl,
    sum(CASE WHEN a.play_type='FV' AND a.type_lineup='defense' THEN 1 ELSE 0 END)::numeric blk,
    sum(CASE WHEN a.type_lineup='offense' THEN a.turnovers ELSE 0 END)::numeric tov,
    sum(CASE WHEN a.type_lineup='offense' THEN a.fgm ELSE 0 END)::numeric fgm,
    sum(CASE WHEN a.type_lineup='offense' THEN a.fga ELSE 0 END)::numeric fga,
    sum(CASE WHEN a.type_lineup='offense' THEN a.fg3_made ELSE 0 END)::numeric "3pm",
    sum(CASE WHEN a.type_lineup='offense' THEN a.fg3_att ELSE 0 END)::numeric "3pa",
    sum(CASE WHEN a.play_type='FTM' AND a.type_lineup='offense' THEN 1 ELSE 0 END)::numeric ftm,
    sum(CASE WHEN a.type_lineup='offense' THEN a.ft_attempts ELSE 0 END)::numeric fta,
    sum(CASE WHEN a.type_lineup='offense' THEN a.ts_possessions ELSE 0 END)::numeric ts_poss_count,
    -- 074: the player rating's counts sit on the player's own rows only
    sum(coalesce(a.pf,0))::numeric pf,
    sum(coalesce(a.fd,0))::numeric fd,
    sum(coalesce(a.blka,0))::numeric blka,
    sum(coalesce(a.used_poss,0))::integer used_poss,
    sum(coalesce(a.val_raw,0)) val_raw,
    sum(coalesce(a.lev_raw,0)) lev_raw
  -- Match the Israeli function: type_lineup already selects the actor's team
  -- perspective. names_df removes the zero-valued opposite-perspective row.
  -- A roster join here forces millions of redundant action/roster comparisons.
  FROM acts a
  WHERE a.action_player_id IS NOT NULL
  GROUP BY a.action_player_id,a.team_id
),
team_usage_totals AS MATERIALIZED (
  SELECT team_id,sum(ts_possessions)::numeric team_ts_poss_count,
    sum(turnovers)::numeric team_tov
  FROM acts WHERE type_lineup='offense' GROUP BY team_id
),
names_df AS MATERIALIZED (
  SELECT fr.player_id,fr.team_id,min(gf.team_name) team_name,
    min(euroleague.person_display_name(p.display_name)) player_name
  FROM games_filtered gf JOIN euroleague.full_rosters fr USING(game_id,team_id)
  JOIN euroleague.players p USING(player_id)
  WHERE lower(p.provider_player_id) NOT IN ('team','total')
  GROUP BY fr.player_id,fr.team_id
),
rating_const AS (
  -- the player rating's league-season constants (the same window, no other filter)
  SELECT * FROM euroleague.player_rating_constants((SELECT competition FROM normalized), p_game_year,
    p_max_margin, p_margin_status, p_max_time_remaining, p_ot_margin_filter)
),
final_rows AS (
  SELECT s.team_id,s.player_id,nd.team_name,nd.player_name,coalesce(pu.gp,0)::integer gp,
    coalesce(pu.poss_on_floor,0)::numeric poss_on_floor,coalesce(pm.minutes,0)::numeric minutes,
    s.pts,s.reb,s.oreb,s.dreb,s.ast,s.stl,s.blk,NULL::numeric dfl,s.tov,s.fgm,s.fga,
    CASE WHEN s.fga>0 THEN round(100*s.fgm/s.fga,1) END fg_pct,
    s."3pm",s."3pa",CASE WHEN s."3pa">0 THEN round(100*s."3pm"/s."3pa",1) END tp_pct,
    s.ftm,s.fta,CASE WHEN s.fta>0 THEN round(100*s.ftm/s.fta,1) END ft_pct,
    CASE WHEN s.fga>0 THEN round(100*(s.fgm+0.5*s."3pm")/s.fga,1) END efg,
    CASE WHEN s.ts_poss_count>0 THEN round(100*s.pts/(2*s.ts_poss_count),1) END ts,
    CASE WHEN (s.ts_poss_count+s.tov)>0 AND (tut.team_ts_poss_count+tut.team_tov)>0
      AND coalesce(pu.poss_on_floor,0)>0 AND coalesce(tpt.team_poss,0)>0
      THEN round(100*(s.ts_poss_count+s.tov)*tpt.team_poss/
        nullif((tut.team_ts_poss_count+tut.team_tov)*pu.poss_on_floor,0),1) END usg_pct,
    s.pts+s.reb+s.ast+s.stl+s.blk+s.fd-(s.fga-s.fgm)-(s.fta-s.ftm)-s.tov-s.blka-s.pf pir,
    round(rf.value::numeric,1) value,
    round(rf.lev_value::numeric,1) lev_value
  FROM stats s LEFT JOIN team_usage_totals tut USING(team_id)
  LEFT JOIN player_usage pu USING(player_id,team_id)
  LEFT JOIN team_possession_totals tpt USING(team_id)
  LEFT JOIN player_minutes pm USING(player_id,team_id)
  LEFT JOIN names_df nd USING(player_id,team_id)
  LEFT JOIN rating_poss rp USING(player_id,team_id)
  CROSS JOIN rating_const rc
  CROSS JOIN LATERAL basketball_test.player_rating_finish(s.val_raw,s.lev_raw,s.used_poss,
    coalesce(rp.rating_poss,0),rc.k_val,rc.k_lev,rc.n,rc.u) rf
)
SELECT team_id,player_id,team_name,player_name "Player",gp,poss_on_floor,minutes,
 pts,reb,oreb,dreb,ast,stl,blk,dfl,tov,fgm,fga,fg_pct,"3pm","3pa",tp_pct,
 ftm,fta,ft_pct,efg,ts,usg_pct,pir,value,lev_value
FROM final_rows
WHERE player_name IS NOT NULL AND player_name<>'' AND team_name IS NOT NULL AND team_name<>''
  AND (gp>0 OR poss_on_floor>0 OR minutes>0);
END;
$function$;

REVOKE ALL ON FUNCTION euroleague.get_player_traditional_custom_clutch(text, integer, date, date, text, text, text, text, text, text, integer, text, integer, text, integer, boolean, integer, integer, integer) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION euroleague.get_player_traditional_custom_clutch(text, integer, date, date, text, text, text, text, text, text, integer, text, integer, text, integer, boolean, integer, integer, integer) TO app_readonly;

-- ---------------------------------------------------------------------------
-- The season view: the live definition plus pir, value, lev_value. PIR from
-- the view's own counts and the per-game table's pf, fd and blka; the ratings
-- from the per-game table's sums and possessions, so the view equals the
-- per-game reader with no filter.
DROP MATERIALIZED VIEW IF EXISTS euroleague.player_traditional_stats_mv;

CREATE MATERIALIZED VIEW euroleague.player_traditional_stats_mv AS
 WITH exposure_usage AS (
         SELECT pf.game_id,
            pf.team_id,
            pf.player_id,
            sum(pf.total_poss) FILTER (WHERE pf.is_on_key = 1)::bigint AS poss_on_floor,
            sum(pf.minutes) FILTER (WHERE pf.is_on_key = 1) AS minutes,
            sum(pf.player_ts_poss_count) AS player_ts_poss,
            sum(pf.player_tov_count) AS player_tov
           FROM euroleague.player_four_factors_by_game pf
          WHERE pf.type_lineup = 'offense'::text
          GROUP BY pf.game_id, pf.team_id, pf.player_id
        ), team_usage AS (
         SELECT tf.game_id,
            tf.team_id,
            sum(tf.off_ts_poss) AS team_ts_poss,
            sum(tf.off_tov) AS team_tov,
            sum(tf.off_poss) AS team_poss
           FROM euroleague.team_four_factors_by_game tf
          GROUP BY tf.game_id, tf.team_id
        ), player_games AS (
         SELECT s.competition,
            s.season AS game_year,
            fr.game_id,
            fr.team_id,
            fr.player_id,
            t.display_name AS team_name,
            euroleague.person_display_name(p.display_name) AS player_name,
            COALESCE(eu.poss_on_floor, 0::bigint) AS poss_on_floor,
            COALESCE(eu.minutes, fr.minutes_seconds::numeric / 60.0, 0::numeric) AS minutes,
            COALESCE(eu.player_ts_poss, 0::numeric) AS player_ts_poss,
            COALESCE(eu.player_tov, 0::numeric) AS player_tov,
            COALESCE(tu.team_ts_poss, 0::numeric) AS team_ts_poss,
            COALESCE(tu.team_tov, 0::numeric) AS team_tov,
            COALESCE(tu.team_poss, 0::numeric) AS team_poss,
            COALESCE((fr.boxscore_stats ->> 'Points'::text)::numeric, 0::numeric) AS pts,
            COALESCE((fr.boxscore_stats ->> 'TotalRebounds'::text)::numeric, 0::numeric) AS reb,
            COALESCE((fr.boxscore_stats ->> 'OffensiveRebounds'::text)::numeric, 0::numeric) AS oreb,
            COALESCE((fr.boxscore_stats ->> 'DefensiveRebounds'::text)::numeric, 0::numeric) AS dreb,
            COALESCE((fr.boxscore_stats ->> 'Assistances'::text)::numeric, 0::numeric) AS ast,
            COALESCE((fr.boxscore_stats ->> 'Steals'::text)::numeric, 0::numeric) AS stl,
            COALESCE((fr.boxscore_stats ->> 'BlocksFavour'::text)::numeric, 0::numeric) AS blk,
            COALESCE((fr.boxscore_stats ->> 'Turnovers'::text)::numeric, 0::numeric) AS tov,
            COALESCE((fr.boxscore_stats ->> 'FieldGoalsMade2'::text)::numeric, 0::numeric) AS fg2m,
            COALESCE((fr.boxscore_stats ->> 'FieldGoalsAttempted2'::text)::numeric, 0::numeric) AS fg2a,
            COALESCE((fr.boxscore_stats ->> 'FieldGoalsMade3'::text)::numeric, 0::numeric) AS fg3m,
            COALESCE((fr.boxscore_stats ->> 'FieldGoalsAttempted3'::text)::numeric, 0::numeric) AS fg3a,
            COALESCE((fr.boxscore_stats ->> 'FreeThrowsMade'::text)::numeric, 0::numeric) AS ftm,
            COALESCE((fr.boxscore_stats ->> 'FreeThrowsAttempted'::text)::numeric, 0::numeric) AS fta
           FROM euroleague.full_rosters fr
             JOIN euroleague.schedule s ON s.game_id = fr.game_id
             JOIN euroleague.teams t ON t.team_id = fr.team_id
             JOIN euroleague.players p ON p.player_id = fr.player_id
             LEFT JOIN exposure_usage eu ON eu.game_id = fr.game_id AND eu.team_id = fr.team_id AND eu.player_id = fr.player_id
             LEFT JOIN team_usage tu ON tu.game_id = fr.game_id AND tu.team_id = fr.team_id
          WHERE (lower(p.provider_player_id) <> ALL (ARRAY['team'::text, 'total'::text])) AND (lower(btrim(p.display_name)) <> ALL (ARRAY['team'::text, 'total'::text]))
        ), agg AS (
         SELECT player_games.competition,
            player_games.game_year,
            player_games.team_id,
            player_games.player_id,
            min(player_games.team_name) AS team_name,
            min(player_games.player_name) AS player_name,
            count(*) FILTER (WHERE player_games.minutes > 0::numeric)::integer AS gp,
            sum(player_games.poss_on_floor) AS poss_on_floor,
            sum(player_games.minutes) AS minutes,
            sum(player_games.player_ts_poss) AS player_ts_poss,
            sum(player_games.player_tov) AS player_tov,
            sum(player_games.team_ts_poss) AS team_ts_poss,
            sum(player_games.team_tov) AS team_tov,
            sum(player_games.team_poss) AS team_poss,
            sum(player_games.pts) AS pts,
            sum(player_games.reb) AS reb,
            sum(player_games.oreb) AS oreb,
            sum(player_games.dreb) AS dreb,
            sum(player_games.ast) AS ast,
            sum(player_games.stl) AS stl,
            sum(player_games.blk) AS blk,
            sum(player_games.tov) AS tov,
            sum(player_games.fg2m) AS fg2m,
            sum(player_games.fg2a) AS fg2a,
            sum(player_games.fg3m) AS fg3m,
            sum(player_games.fg3a) AS fg3a,
            sum(player_games.ftm) AS ftm,
            sum(player_games.fta) AS fta
           FROM player_games
          GROUP BY player_games.competition, player_games.game_year, player_games.team_id, player_games.player_id
        ), rating AS (
         -- 074: the player rating's counts and possessions, from the per-game table
         SELECT f.competition, f.game_year, f.team_id, f.player_id,
            sum(f.pf)::numeric AS pf, sum(f.fd)::numeric AS fd, sum(f.blka)::numeric AS blka,
            sum(f.used_poss)::integer AS used_poss,
            sum(f.val_raw) AS val_raw, sum(f.lev_raw) AS lev_raw,
            sum(f.poss_on_floor)::integer AS rating_poss
           FROM euroleague.player_traditional_by_game f
          GROUP BY f.competition, f.game_year, f.team_id, f.player_id
        ), rating_const AS (
         SELECT cs.competition, cs.game_year, c.k_val, c.k_lev, c.n, c.u
           FROM (SELECT DISTINCT agg.competition, agg.game_year FROM agg) cs
             CROSS JOIN LATERAL euroleague.player_rating_constants(cs.competition, cs.game_year::integer) c
        )
 SELECT a.competition,
    a.game_year,
    a.team_id,
    a.player_id,
    a.team_name,
    a.player_name AS "Player",
    a.gp,
    a.poss_on_floor,
    a.minutes,
    a.pts,
    a.reb,
    a.oreb,
    a.dreb,
    a.ast,
    a.stl,
    a.blk,
    NULL::numeric AS dfl,
    a.tov,
    a.fg2m + a.fg3m AS fgm,
    a.fg2a + a.fg3a AS fga,
    round(100::numeric * (a.fg2m + a.fg3m) / NULLIF(a.fg2a + a.fg3a, 0::numeric), 1) AS fg_pct,
    a.fg3m AS "3pm",
    a.fg3a AS "3pa",
    round(100::numeric * a.fg3m / NULLIF(a.fg3a, 0::numeric), 1) AS tp_pct,
    a.ftm,
    a.fta,
    round(100::numeric * a.ftm / NULLIF(a.fta, 0::numeric), 1) AS ft_pct,
    round(100::numeric * (a.fg2m + 1.5 * a.fg3m) / NULLIF(a.fg2a + a.fg3a, 0::numeric), 1) AS efg,
    round(100::numeric * a.pts / NULLIF(2::numeric * a.player_ts_poss, 0::numeric), 1) AS ts,
    round(100::numeric * (a.player_ts_poss + a.player_tov) * a.team_poss / NULLIF((a.team_ts_poss + a.team_tov) * a.poss_on_floor, 0::numeric), 1) AS usg_pct,
    a.pts + a.reb + a.ast + a.stl + a.blk + COALESCE(r.fd, 0::numeric)
      - (a.fg2a + a.fg3a - a.fg2m - a.fg3m) - (a.fta - a.ftm) - a.tov
      - COALESCE(r.blka, 0::numeric) - COALESCE(r.pf, 0::numeric) AS pir,
    round(rf.value::numeric, 1) AS value,
    round(rf.lev_value::numeric, 1) AS lev_value
   FROM agg a
     LEFT JOIN rating r ON r.competition = a.competition AND r.game_year = a.game_year::integer
       AND r.team_id = a.team_id AND r.player_id = a.player_id
     LEFT JOIN rating_const rc ON rc.competition = a.competition AND rc.game_year = a.game_year
     CROSS JOIN LATERAL basketball_test.player_rating_finish(COALESCE(r.val_raw, 0::double precision),
       COALESCE(r.lev_raw, 0::double precision), COALESCE(r.used_poss, 0), COALESCE(r.rating_poss, 0),
       rc.k_val, rc.k_lev, rc.n, rc.u) rf
  WHERE a.gp > 0;

CREATE UNIQUE INDEX euroleague_player_traditional_stats_mv_pk ON euroleague.player_traditional_stats_mv USING btree (competition, game_year, team_id, player_id);
CREATE INDEX euroleague_player_traditional_stats_mv_team_idx ON euroleague.player_traditional_stats_mv USING btree (competition, game_year, team_id);
GRANT SELECT ON euroleague.player_traditional_stats_mv TO app_readonly;
