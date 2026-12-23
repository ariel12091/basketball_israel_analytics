-- basketball_test.season_starts: the date each Israeli season starts, one row
-- per season. The single owner of "the season" for every season table and the
-- web's default window (docs/shared_definitions.md, Date range).
--
-- A season starts at its first regular-season game (game_type 5), so the
-- pre-season Winner Cup (2026-27: 26 games, 8 September - 5 October) is left
-- out of the season tables and the default pages (user, 2026-12-23). The
-- schedule is published ahead of the games, so this date is known before the
-- season opens. Every game on or after it counts, Winner Cup included (game
-- 673, 9 November 2026). A season with no regular-season game in the schedule
-- starts on 1 September. The pre-season stays reachable through the dates and
-- the Game type chips, on the filtered path. EuroLeague has no pre-season and
-- is not affected.
--
-- season_start_date(game_year): the same date as one value, for code that
-- needs one season's start (the lineup readers' season shortcut, the Compare
-- preset cache, the web). Row filters join the view instead of calling the
-- function per row.

CREATE OR REPLACE VIEW basketball_test.season_starts AS
SELECT s.game_year,
       COALESCE(min(s.game_date) FILTER (WHERE s.game_type = 5),
                make_date(s.game_year - 1, 9, 1)) AS start_date
  FROM basketball_test.schedule s
 WHERE s.game_year IS NOT NULL
 GROUP BY s.game_year;

CREATE OR REPLACE FUNCTION basketball_test.season_start_date(p_game_year integer)
RETURNS date
LANGUAGE sql
STABLE
AS $function$
  SELECT COALESCE(
    (SELECT ss.start_date FROM basketball_test.season_starts ss
      WHERE ss.game_year = p_game_year),
    make_date(p_game_year - 1, 9, 1))
$function$;
