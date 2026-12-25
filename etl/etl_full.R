# =============================================================================
# etl/etl_full.R â€” Full automated ETL pipeline
#
# Orchestrates:
#   Phase 1: Setup + connection
#   Phase 2: Base table ETL (etl_update)
#   Phase 3: Sub-lineup generation
#   Phase 4: MV refresh + incremental game-grain table refresh
#   Phase 5: Sub-lineup stats refresh
#   Phase 6: Validation (per-game row count checks)
#
# Usage:
#   Sys.setenv(APP_ENV = "test")
#   source("etl/etl_full.R")
#   etl_full()                    # auto-detect new games
#   etl_full(dry_run = TRUE)      # preview without writes
#   etl_full(game_ids = c(12345)) # specific games
# =============================================================================

# â”€â”€â”€ Sub-lineup helper functions (extracted from etl_lineups.R) â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€

make_subs_for_one <- function(lineup_df, ks = c(2, 3, 4)) {
  lineup_hash <- unique(lineup_df$lineup_hash)
  team_id     <- unique(lineup_df$team_id)
  game_year   <- unique(lineup_df$game_year)

  ids <- sort(unique(as.integer(lineup_df$player_id)))
  out <- list()

  for (k in ks) {
    if (length(ids) < k) next

    m <- t(combn(ids, k))

    sub_ids <- apply(
      m, 1L,
      function(v) paste(sort(as.integer(v)), collapse = "_")
    )

    sub_hash <- vapply(
      sub_ids,
      digest::digest,
      FUN.VALUE = character(1L),
      algo = "md5",
      USE.NAMES = FALSE
    )

    out[[length(out) + 1L]] <- tibble::tibble(
      lineup_hash     = lineup_hash,
      team_id         = team_id,
      game_year       = game_year,
      sub_lineup_id   = sub_ids,
      sub_lineup_hash = sub_hash,
      sub_size        = rep.int(k, nrow(m))
    )
  }

  if (!length(out)) {
    return(tibble::tibble(
      lineup_hash     = character(0),
      team_id         = integer(0),
      game_year       = integer(0),
      sub_lineup_id   = character(0),
      sub_lineup_hash = character(0),
      sub_size        = integer(0)
    ))
  }

  dplyr::bind_rows(out)
}

build_sub_lineups_all <- function(players_df, ks = c(2, 3, 4)) {
  if (!nrow(players_df)) {
    return(tibble::tibble(
      lineup_hash     = character(0),
      team_id         = integer(0),
      game_year       = integer(0),
      sub_lineup_id   = character(0),
      sub_lineup_hash = character(0),
      sub_size        = integer(0)
    ))
  }

  groups <- players_df %>%
    dplyr::group_by(lineup_hash, team_id, game_year) %>%
    dplyr::group_split()

  purrr::map_dfr(groups, make_subs_for_one, ks = ks)
}

# â”€â”€â”€ Logging â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€

setup_logging <- function() {
  log_dir <- file.path("etl", "logs")
  dir.create(log_dir, recursive = TRUE, showWarnings = FALSE)

  timestamp <- format(Sys.time(), "%Y%m%d_%H%M%S")
  log_file  <- file.path(log_dir, paste0("etl_full_", timestamp, ".log"))

  # Return a logging function that captures the file path
  log_fn <- function(msg, level = "INFO") {
    line <- sprintf("[%s] %s: %s", format(Sys.time(), "%Y-%m-%d %H:%M:%S"), level, msg)
    message(line)
    cat(line, "\n", file = log_file, append = TRUE)
  }

  list(log_msg = log_fn, log_file = log_file)
}

# ---- App meta: last successful ETL time ----
ensure_app_meta <- function(pg, schema) {
  DBI::dbExecute(
    pg,
    sprintf(
      'CREATE TABLE IF NOT EXISTS "%s"."app_meta" (key text PRIMARY KEY, value text NOT NULL, updated_at timestamptz NOT NULL DEFAULT now())',
      schema
    )
  )
}

set_last_success <- function(pg, schema, ts = Sys.time()) {
  ensure_app_meta(pg, schema)
  DBI::dbExecute(
    pg,
    sprintf(
      'INSERT INTO "%s"."app_meta"(key, value, updated_at) VALUES ($1, $2, now()) ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = now()',
      schema
    ),
    params = list("etl_full_last_success", format(ts, "%Y-%m-%d %H:%M:%S"))
  )
}
# ---- ETL processed games tracking ----
ensure_etl_processed_games <- function(pg, schema) {
  sql <- paste0(
    'CREATE TABLE IF NOT EXISTS "', schema, '"."etl_processed_games" (',
    ' game_id int PRIMARY KEY,',
    ' game_year int NOT NULL,',
    ' processed_at timestamptz DEFAULT now())'
  )
  DBI::dbExecute(pg, sql)
}

backfill_etl_processed_games <- function(pg, schema, log_msg) {
  cnt <- DBI::dbGetQuery(
    pg,
    paste0('SELECT count(*) AS n FROM "', schema, '"."etl_processed_games"')
  )$n
  if (cnt > 0) return(invisible(NULL))

  sql <- paste0(
    'INSERT INTO "', schema, '"."etl_processed_games" (game_id, game_year)',
    ' SELECT DISTINCT ac.game_id, s.game_year',
    ' FROM "', schema, '"."actions_clean" ac',
    ' JOIN "', schema, '"."schedule" s USING (game_id)',
    ' ON CONFLICT DO NOTHING'
  )
  n <- DBI::dbExecute(pg, sql)
  log_msg(sprintf("Backfilled etl_processed_games with %d games from actions_clean", n))
}


# â”€â”€â”€ Main pipeline â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€

etl_full <- function(game_ids = NULL, dry_run = FALSE, force_full_sub_lineup_stats = FALSE) {

  # =========================================================================
  # Phase 1: Setup + Connection
  # =========================================================================

  logger  <- setup_logging()
  log_msg <- logger$log_msg
  pipeline_ok <- TRUE
  phase_failures <- character(0)
  failed_base_ids <- integer(0)
  published_ids <- integer(0)
  ot_recovery_audit <- data.frame()
  mark_phase_failed <- function(phase, msg = NULL) {
    pipeline_ok <<- FALSE
    phase_failures <<- c(
      phase_failures,
      if (is.null(msg) || !nzchar(msg)) phase else sprintf("%s: %s", phase, msg)
    )
  }

  log_msg(sprintf("ETL Full pipeline started (dry_run = %s)", dry_run))
  log_msg(sprintf("Log file: %s", logger$log_file))

  # Load environment variables
  env_file <- file.path("etl", ".Renviron")
  if (file.exists(env_file)) {
    readRenviron(env_file)
    log_msg(sprintf("Loaded env from %s", env_file))
  } else {
    log_msg(sprintf("No .Renviron found at %s â€” using existing env vars", env_file), "WARN")
  }

  # Source etl_onoff.R to get pg connection, SCHEMA, and all helper functions.
  # The file has a bare etl_update() call at the bottom, so we parse and
  # evaluate only the definitions (everything up to the end of etl_update's
  # closing brace, excluding the "Usage" execution block).
  log_msg("Sourcing etl/etl_onoff.R (definitions only) ...")
  etl_lines <- readLines("etl/etl_onoff.R")
  # Strip the trailing execution block: lines after "# Usage"
  usage_marker <- grep("^#\\s*Usage", etl_lines)
  if (length(usage_marker)) {
    # Cut 2 lines before (the "# ===" separator line) to be safe
    cut_at <- usage_marker[1] - 2
    etl_lines <- etl_lines[seq_len(cut_at)]
  }
  eval(parse(text = etl_lines), envir = .GlobalEnv)
  source("etl/cold_reconcile.R")
  source("etl/cold_storage.R")
  log_msg("Sourced etl/cold_storage.R")
  source("etl/player_id_aliases.R")
  log_msg("Sourced etl/player_id_aliases.R")
  source("etl/player_identity_dictionary.R")
  log_msg("Sourced etl/player_identity_dictionary.R")
  source("etl/ot_lineup_recovery.R")
  log_msg("Sourced etl/ot_lineup_recovery.R")
  source("etl/shot_late_clock.R")
  log_msg("Sourced etl/shot_late_clock.R")
  log_msg(sprintf("Schema: %s (APP_ENV = %s)", SCHEMA, APP_ENV))

  ensure_etl_processed_games(pg, SCHEMA)
  backfill_etl_processed_games(pg, SCHEMA, log_msg)
  ensure_player_id_corrections_tables(pg, SCHEMA)
  identity_counts <- sync_player_identity_dictionary(pg, SCHEMA)
  log_msg(sprintf(
    "Player identity dictionary synced: %d identities, %d active mappings, %d active corrections",
    identity_counts$identities[[1]],
    identity_counts$active_mappings[[1]],
    identity_counts$active_corrections[[1]]
  ))

  # Ensure cleanup on exit
  on.exit({
    if (exists("pg") && DBI::dbIsValid(pg)) {
      log_msg("Closing database connection")
      DBI::dbDisconnect(pg)
    }
  }, add = TRUE)

  source("etl/onoff_roster_refresh.R")
  onoff_roster_before <- onoff_roster_snapshot(pg, SCHEMA)

  overall_start <- proc.time()

  # =========================================================================
  # Phase 2: Base Table ETL
  # =========================================================================

  log_msg("â”€â”€â”€ Phase 2: Base Table ETL â”€â”€â”€")

  # The dropped-action (DQ check AO) and rolled-back game files describe this
  # run only.
  unlink(file.path(ETL_RUN_FILES_DIR, c(LINEUP_COVERAGE_DROPPED_FILE, ROLLED_BACK_GAMES_FILE, RUN_GAMES_FILE)))

  processed_ids <- tryCatch({
    # Fetch schedule
    sched_df <- fetch_israel_schedule() %>%
      dplyr::filter(score_team1 > 0)

    log_msg(sprintf("Schedule fetched: %d games with scores", nrow(sched_df)))

    # Determine which games to process
    if (is.null(game_ids)) {
      existing <- DBI::dbGetQuery(
        pg, sprintf('SELECT game_id FROM "%s"."etl_processed_games"', SCHEMA)
      )
      ids <- setdiff(sched_df$game_id, existing$game_id) |> sort() |> unique()
    } else {
      ids <- sort(unique(as.integer(game_ids)))
    }

    # Build schedule subset for requested IDs, with DB fallback when IDs are not
    # present in the external schedule feed (common for cup games).
    sched_subset <- dplyr::semi_join(
      sched_df,
      tibble::tibble(game_id = ids),
      by = "game_id"
    )
    missing_in_feed <- setdiff(ids, sched_subset$game_id)
    if (length(missing_in_feed)) {
      missing_csv <- paste(as.integer(missing_in_feed), collapse = ",")
      db_subset <- DBI::dbGetQuery(
        pg,
        sprintf(
          paste0(
            'SELECT game_id, game_year, game_date, gn, game_type, team1, team2, ',
            'team_name_eng_1, team_name_eng_2, score_team1, score_team2 ',
            'FROM "%s"."schedule" WHERE game_id IN (%s)'
          ),
          SCHEMA, missing_csv
        )
      )
      if (nrow(db_subset)) {
        db_subset$game_date <- as.Date(db_subset$game_date)
        db_subset$pbp_url <- paste0(
          "https://stats.segevstats.com/realtimestat_heb/get_team_action.php?game_id=",
          db_subset$game_id
        )
        db_subset$box_url <- paste0(
          "https://stats.segevstats.com/realtimestat_heb/get_team_score.php?game_id=",
          db_subset$game_id
        )
        sched_subset <- dplyr::bind_rows(sched_subset, db_subset) |>
          dplyr::distinct(game_id, .keep_all = TRUE)
        log_msg(sprintf(
          "Added %d game(s) from %s.schedule fallback (missing from feed)",
          nrow(db_subset), SCHEMA
        ))
      }
      still_missing <- setdiff(ids, sched_subset$game_id)
      if (length(still_missing)) {
        log_msg(sprintf(
          "Requested IDs still missing from both feed and %s.schedule: %s",
          SCHEMA, paste(still_missing, collapse = ", ")
        ), "WARN")
      }
    }

    if (!length(ids)) {
      log_msg("No new games to process")
      ids
    } else {

    log_msg(sprintf("Games to process: %d (%s)", length(ids), paste(ids, collapse = ", ")))
    ensure_pws_num_starters_cols(pg, SCHEMA)
    player_aliases <- load_player_id_aliases(
      pg,
      SCHEMA,
      game_years = unique(sched_subset$game_year)
    )
    log_msg(sprintf("Loaded %d active player_id correction mapping(s)", nrow(player_aliases)))

    if (dry_run) {
      log_msg("[DRY RUN] Would run etl_update() for the above games")
      ids
    } else {
      t0 <- proc.time()
      # Read the small canonical team dictionary once for this write run.
      # The schedule and PBP providers use different team-ID namespaces.
      pbp_team_dictionary <- DBI::dbGetQuery(pg, sprintf(
        'SELECT game_year, team_id_schedule, team_id_rosters FROM "%s".schedule_team_dict',
        SCHEMA
      ))
      sched_subset <- map_pbp_schedule_teams(sched_subset, pbp_team_dictionary)
      # A rolled-back game: one line for the report and the issue (etl_run/),
      # one row for the site's Game Logs (etl_unloaded_games). Never stops the run.
      note_rolled_back <- function(gid, err, game_sched) {
        row <- rolled_back_game_row(gid, err)
        tryCatch(record_rolled_back_game(row, ETL_RUN_FILES_DIR), error = function(e2) log_msg(sprintf(
          "  could not record rolled-back game %d: %s", gid, conditionMessage(e2)), "WARN"))
        if (nrow(game_sched) == 1L) {
          tryCatch(record_unloaded_game(pg, SCHEMA, game_sched, row$headline), error = function(e2) log_msg(sprintf(
            "  could not record game %d as not loaded: %s", gid, conditionMessage(e2)), "WARN"))
        }
      }
      successful_ids <- integer(0)
      for (gid in ids) {
        game_sched <- sched_subset |>
          dplyr::filter(game_id == .env$gid)
        if (nrow(game_sched) != 1 || is.na(game_sched$pbp_url[[1]]) || !nzchar(game_sched$pbp_url[[1]])) {
          failed_base_ids <- c(failed_base_ids, gid)
          log_msg(sprintf("  game %d skipped: no usable schedule/PBP source row", gid), "ERROR")
          try(note_rolled_back(gid, simpleError("no usable schedule/PBP source row"), game_sched),
              silent = TRUE)
          next
        }

        # These computation helpers refer to sched_subset as a free variable.
        assign("game_ids", gid, envir = .GlobalEnv)
        assign("sched_subset", game_sched, envir = .GlobalEnv)
        transaction_open <- FALSE
        game_ok <- tryCatch({
      # Fetch PBP only for rows with usable URLs.
      fetchable_sched <- game_sched |>
        dplyr::filter(!is.na(pbp_url), nzchar(pbp_url))
      skipped_pbp <- setdiff(game_sched$game_id, fetchable_sched$game_id)
      if (length(skipped_pbp)) {
        log_msg(sprintf(
          "Skipping %d game(s) without pbp_url: %s",
          length(skipped_pbp), paste(skipped_pbp, collapse = ", ")
        ), "WARN")
      }
      if (!nrow(fetchable_sched)) {
        stop("No fetchable games (all requested rows missing pbp_url).", call. = FALSE)
      }
      game_year_map <- fetchable_sched |>
        dplyr::select(game_id, game_year) |>
        dplyr::distinct() |>
        dplyr::mutate(game_year = as.integer(game_year))
      player_aliases_for_game <- player_aliases[
        player_aliases$game_year %in% game_year_map$game_year,
        ,
        drop = FALSE
      ]
      pbps <- purrr::map(seq_len(nrow(fetchable_sched)), function(i) {
        fetch_game_pbp(fetchable_sched$game_id[[i]], fetchable_sched$pbp_url[[i]],
                       expected = fetchable_sched[i, , drop = FALSE], log_msg = log_msg)
      })
      log_msg(sprintf("Fetched PBP for %d games", length(pbps)))

      # actions_clean
      actions_df <- purrr::map(pbps, clean_actions) |>
        purrr::list_rbind() |>
        dplyr::left_join(game_year_map, by = "game_id")
      actions_df <- canonicalize_actions_player_ids(actions_df, player_aliases_for_game)
      if (nrow(player_aliases_for_game)) {
        assert_no_player_alias_dataframe_residue(
          actions_df,
          player_aliases_for_game,
          "actions_df",
          columns = c("player_id", "parameters_player_in", "parameters_player_out", "parameters_player", "parameters_fouled_on"),
          log_msg = log_msg
        )
      }

      # subs
      subs_df <- actions_df %>%
        dplyr::filter(type == "substitution") |>
        dplyr::mutate(
          parameters_player_in = dplyr::if_else(!is.na(parameters_player_in), player_id, NA),
          parameters_player_out = dplyr::if_else(!is.na(parameters_player_out), player_id, NA)
        )

      # full_rosters
      box_sched <- fetchable_sched |>
        dplyr::mutate(
          box_url = dplyr::if_else(
            is.na(box_url) | box_url == "",
            paste0(
              "https://stats.segevstats.com/realtimestat_heb/get_team_score.php?game_id=",
              game_id
            ),
            box_url
          )
        )
      boxes <- purrr::map(seq_len(nrow(box_sched)), function(i) {
        fetch_game_box(box_sched$game_id[[i]], box_sched$box_url[[i]], pbp = pbps[[i]])
      })
      roster_df <- purrr::map(pbps, extract_roster) |>
        purrr::list_rbind() |>
        dplyr::rename_with(tolower) |>
        dplyr::left_join(game_year_map, by = "game_id")
      roster_df <- complete_roster_from_action_players(pg, SCHEMA, roster_df, actions_df, log_msg)
      starters_df <- purrr::map(boxes, extract_starters) |>
        purrr::list_rbind() |>
        dplyr::rename_with(tolower) |>
        dplyr::left_join(game_year_map, by = "game_id")
      roster_df <- canonicalize_roster_player_ids(roster_df, player_aliases_for_game)
      starters_df <- canonicalize_starter_player_ids(starters_df, player_aliases_for_game)
      if (nrow(player_aliases_for_game)) {
        assert_no_player_alias_dataframe_residue(
          roster_df,
          player_aliases_for_game,
          "roster_df",
          columns = "player_id",
          log_msg = log_msg
        )
        assert_no_player_alias_dataframe_residue(
          starters_df,
          player_aliases_for_game,
          "starters_df",
          columns = "player_id",
          log_msg = log_msg
        )
      }
      starters_df <- starters_df |>
        dplyr::select(-dplyr::any_of("game_year"))
      team_name_map <- fetchable_sched |>
        dplyr::transmute(
          game_id,
          team_id = as.integer(team1),
          team_name_sched = as.character(team_name_eng_1)
        ) |>
        dplyr::bind_rows(
          fetchable_sched |>
            dplyr::transmute(
              game_id,
              team_id = as.integer(team2),
              team_name_sched = as.character(team_name_eng_2)
            )
        )
      roster_df <- roster_df |>
        dplyr::left_join(starters_df, by = c("game_id", "team_id", "player_id")) |>
        dplyr::left_join(team_name_map, by = c("game_id", "team_id")) |>
        dplyr::mutate(
          firstname = trimws(gsub("\\s+", " ", as.character(firstname))),
          lastname = trimws(gsub("\\s+", " ", as.character(lastname))),
          lastname = gsub("\\.\\s+", ".", lastname),
          team_name = dplyr::coalesce(team_name_sched, team_name),
          team_name = trimws(gsub("\\s+", " ", as.character(team_name))),
          firstname = dplyr::if_else(player_id == 29543L & firstname == "ירון", "YARON", firstname),
          lastname = dplyr::if_else(player_id == 29543L & lastname == "גולדמן", "GOLDMAN", lastname),
          starter = dplyr::coalesce(as.logical(starter), FALSE)
        ) |>
        normalize_full_roster_fields() |>
        dplyr::select(-team_name_sched)
      roster_df <- canonicalize_roster_player_ids(roster_df, player_aliases_for_game)
      roster_df <- enrich_roster_names_from_existing(pg, SCHEMA, roster_df)
      if (nrow(player_aliases_for_game)) {
        assert_no_player_alias_dataframe_residue(
          roster_df,
          player_aliases_for_game,
          "roster_df",
          columns = "player_id",
          log_msg = log_msg
        )
        log_msg(sprintf("  player alias pre-write guard passed for game %d", gid))
      }
      assert_action_players_in_roster(actions_df, roster_df, log_msg)
      DBI::dbBegin(pg)
      transaction_open <- TRUE
      if (nrow(player_aliases_for_game)) {
        cleanup_player_alias_lineup_derivatives(pg, SCHEMA, gid, log_msg)
      }
      # Replace a complete game snapshot so retries do not retain obsolete
      # rows left by an older partial load. The order satisfies action FKs.
      for (table_name in c(
        "pws", "stints", "lineups_lookup", "possessions", "subs",
        "actions_clean", "full_rosters"
      )) {
        DBI::dbExecute(
          pg,
          sprintf('DELETE FROM "%s"."%s" WHERE game_id = $1', SCHEMA, table_name),
          params = list(gid)
        )
      }
      action_table_cols <- get_table_cols(pg, SCHEMA, "actions_clean")
      ignored_action_cols <- setdiff(
        names(actions_df),
        c(action_table_cols, "team_score", "game_year", "parameters_last_seconds")
      )
      if (length(ignored_action_cols)) {
        log_msg(sprintf(
          "  game %d source action column(s) not persisted: %s",
          gid, paste(ignored_action_cols, collapse = ", ")
        ), "WARN")
      }
      base_payloads <- list(
        schedule = game_sched,
        actions_clean = actions_df,
        subs = subs_df,
        full_rosters = roster_df
      )
      for (table_name in names(base_payloads)) {
        tryCatch(
          upsert_by_like(
            pg, SCHEMA, table_name, base_payloads[[table_name]],
            manage_transaction = FALSE
          ),
          error = function(e) {
            stop(sprintf(
              "%s upsert failed [%s]: %s",
              table_name, paste(class(e), collapse = "/"), conditionMessage(e)
            ), call. = FALSE)
          }
        )
      }
      log_msg(sprintf("  game %d staged: schedule=%d, actions_clean=%d, subs=%d, full_rosters=%d",
                      gid, nrow(game_sched), nrow(actions_df), nrow(subs_df), nrow(roster_df)))
      # Late-shot-clock flags (etl/shot_late_clock.R): actions_clean has no
      # column for them, so they go to shot_zones.is_late_clock here.
      late_n <- write_late_clock_flags(pg, SCHEMA, fetchable_sched$game_id,
                                       late_clock_rows(actions_df))
      log_msg(sprintf("  shot_zones late-clock flags staged: %d shots", late_n))

      # possessions
      actions_tbl <- dplyr::tbl(pg, dbplyr::in_schema(SCHEMA, "actions_clean")) |>
        dplyr::filter(game_id %in% fetchable_sched$game_id)
      poss_stage <- compute_possessions(actions_tbl) |>
        dplyr::collect() |>
        dplyr::rename(quarter = quarter.x) |>
        dplyr::select(-quarter.y)
      upsert_by_like(pg, SCHEMA, "possessions", poss_stage, manage_transaction = FALSE)
      log_msg(sprintf("  possessions staged: %d rows", nrow(poss_stage)))

      # lineups_lookup
      df_lineups_df <- compute_lineups_lookup(pg) |>
        dplyr::filter(game_id %in% fetchable_sched$game_id) |>
        dplyr::collect()
      # Period-opening anchor gates (etl/period_opening_anchors.R): parity with
      # the pure helper and the opening-clock check stop the game; an anchor
      # whose carried state is not five players is dropped and logged.
      df_lineups_df <- apply_period_anchor_gates(
        df_lineups_df, actions_df,
        dplyr::distinct(roster_df, game_id, team_id),
        log_msg = log_msg
      )
      lineup_table_cols <- get_table_cols(pg, SCHEMA, "lineups_lookup")
      missing_lineup_cols <- setdiff(lineup_table_cols, names(df_lineups_df))
      if (length(missing_lineup_cols)) {
        stop(
          sprintf(
            "computed lineups are missing table column(s): %s",
            paste(missing_lineup_cols, collapse = ", ")
          ),
          call. = FALSE
        )
      }
      df_lineups_df <- df_lineups_df[, lineup_table_cols, drop = FALSE]
      upsert_by_like(pg, SCHEMA, "lineups_lookup", df_lineups_df, manage_transaction = FALSE)
      log_msg(sprintf("  lineups_lookup staged: %d rows", nrow(df_lineups_df)))
      if (nrow(player_aliases_for_game)) {
        assert_no_player_alias_base_residue(pg, SCHEMA, gid, log_msg)
        log_msg(sprintf("  player alias guard passed for game %d", gid))
      }

      # Build a provisional OT coverage result from the provider-derived
      # lineups. Recovery is considered only when the first action of an OT
      # period has no complete offense/defense stint match.
      provisional_stints_df <- compute_stints(pg) |>
        dplyr::filter(game_id %in% fetchable_sched$game_id) |>
        dplyr::collect() %>%
        dplyr::select(
          team_id_offense, game_id, final_start_seg, final_end_seg,
          segment_id, lineup_hash_offense, lineup_hash_defense, team_id_defense,
          q_bucket, final_start_id, final_end_id
        ) %>%
        dplyr::rename(team_id = team_id_offense)
      provisional_by <- dplyr::join_by(
        team_id, game_id, q_bucket,
        between(id, final_start_id, final_end_id, bounds = "[)")
      )
      provisional_pws <- dplyr::left_join(
        poss_stage %>%
          dplyr::mutate(q_bucket = as.integer(quarter)),
        provisional_stints_df,
        provisional_by
      )
      ot_gap_periods <- detect_ot_leading_lineup_gaps(provisional_pws)
      excluded_ot_periods <- ot_gap_periods[
        ot_gap_periods$game_id %in% OT_LINEUP_RECOVERY_EXCLUDED_GAMES,
        ,
        drop = FALSE
      ]
      if (nrow(excluded_ot_periods)) {
        log_msg(sprintf(
          paste0(
            "  OT lineup recovery skipped for known boundary issue: ",
            "game %d period(s) %s"
          ),
          gid,
          paste0("Q", sort(unique(excluded_ot_periods$quarter)), collapse = ", ")
        ), "WARN")
        ot_gap_periods <- ot_gap_periods[
          !ot_gap_periods$game_id %in% OT_LINEUP_RECOVERY_EXCLUDED_GAMES,
          ,
          drop = FALSE
        ]
      }

      if (nrow(ot_gap_periods)) {
        log_msg(sprintf(
          "  OT lineup recovery required for game %d period(s): %s",
          gid,
          paste0("Q", sort(unique(ot_gap_periods$quarter)), collapse = ", ")
        ), "WARN")

        recovery <- recover_ot_lineup_periods(
          actions_df = actions_df,
          roster_df = roster_df,
          lineup_df = df_lineups_df,
          periods = ot_gap_periods
        )
        ot_recovery_audit <- dplyr::bind_rows(ot_recovery_audit, recovery$audit)

        if (nrow(recovery$audit)) {
          for (audit_i in seq_len(nrow(recovery$audit))) {
            audit_row <- recovery$audit[audit_i, , drop = FALSE]
            log_level <- if (grepl("^accepted_", audit_row$recovery_status)) "INFO" else "ERROR"
            log_msg(sprintf(
              paste0(
                "  OT lineup recovery game=%d team=%s quarter=Q%d status=%s ",
                "reset=%s state_rows=%d ordering_warnings=%d unexplained=%d reason=%s"
              ),
              audit_row$game_id,
              ifelse(is.na(audit_row$team_id), "NA", audit_row$team_id),
              audit_row$quarter,
              audit_row$recovery_status,
              ifelse(is.na(audit_row$period_start_reset_type), "NA", audit_row$period_start_reset_type),
              audit_row$recovered_action_rows,
              audit_row$ordering_warning_count,
              audit_row$unexplained_event_count,
              ifelse(is.na(audit_row$reason) || !nzchar(audit_row$reason), "none", audit_row$reason)
            ), log_level)
          }
        }

        rejected <- recovery$audit[
          !grepl("^accepted_", recovery$audit$recovery_status),
          ,
          drop = FALSE
        ]
        if (nrow(rejected)) {
          stop(
            sprintf(
              "OT lineup recovery rejected for game %d: %s",
              gid,
              paste(unique(rejected$reason), collapse = " | ")
            ),
            call. = FALSE
          )
        }

        # Replace only the affected OT periods. The complete game is already
        # inside a transaction, so a later validation failure rolls this back.
        for (period_i in seq_len(nrow(ot_gap_periods))) {
          DBI::dbExecute(
            pg,
            sprintf(
              'DELETE FROM "%s"."lineups_lookup" WHERE game_id = $1 AND quarter = $2',
              SCHEMA
            ),
            params = list(
              as.integer(ot_gap_periods$game_id[[period_i]]),
              as.integer(ot_gap_periods$quarter[[period_i]])
            )
          )
        }
        upsert_by_like(
          pg,
          SCHEMA,
          "lineups_lookup",
          recovery$replacement_rows,
          manage_transaction = FALSE
        )
        df_lineups_df <- recovery$lineups
        log_msg(sprintf(
          "  OT lineup recovery staged %d reconstructed lineup-player rows",
          nrow(recovery$replacement_rows)
        ))
      }

      lineup_starters <- df_lineups_df %>%
        dplyr::select(game_id, team_id, lineup_hash, num_starters) %>%
        dplyr::distinct(game_id, team_id, lineup_hash, .keep_all = TRUE)

      # stints
      stints_df <- compute_stints(pg) |>
        dplyr::filter(game_id %in% fetchable_sched$game_id) |>
        dplyr::collect() %>%
        dplyr::select(
          team_id_offense, game_id, final_start_seg, final_end_seg,
          segment_id, lineup_hash_offense, lineup_hash_defense, team_id_defense,
          q_bucket, final_start_id, final_end_id
        ) %>%
        dplyr::rename(team_id = team_id_offense)
      upsert_by_like(pg, SCHEMA, "stints", stints_df, manage_transaction = FALSE)
      log_msg(sprintf("  stints staged: %d rows", nrow(stints_df)))

      # pws (possessions-within-stints)
      stints_for_join <- add_terminal_stint_join_end(stints_df)
      by <- dplyr::join_by(
        team_id, game_id, q_bucket,
        between(id, final_start_id, .join_end_id, bounds = "[)")
      )
      pws_stage <- dplyr::left_join(
        poss_stage %>% dplyr::mutate(q_bucket = as.integer(quarter)),
        stints_for_join,
        by
      ) |>
        dplyr::select(-.join_end_id)
      pws_stage <- pws_stage %>%
        dplyr::left_join(
          lineup_starters %>%
            dplyr::rename(
              lineup_hash_offense = lineup_hash,
              num_starters_offense = num_starters
            ),
          by = c("game_id", "team_id", "lineup_hash_offense")
        ) %>%
        dplyr::left_join(
          lineup_starters %>%
            dplyr::rename(
              team_id_defense = team_id,
              lineup_hash_defense = lineup_hash,
              num_starters_defense = num_starters
          ),
          by = c("game_id", "team_id_defense", "lineup_hash_defense")
        )

      if (nrow(ot_gap_periods)) {
        recovered_rows <- pws_stage %>%
          dplyr::semi_join(ot_gap_periods, by = c("game_id", "quarter")) %>%
          dplyr::filter(!is.na(team_id), team_id != 0)
        invalid_recovered_rows <- recovered_rows %>%
          dplyr::filter(
            is.na(segment_id) |
              is.na(team_id_defense) |
              is.na(lineup_hash_offense) |
              is.na(lineup_hash_defense)
          )
        if (nrow(invalid_recovered_rows)) {
          invalid_examples <- utils::head(
            invalid_recovered_rows %>%
              dplyr::select(
                dplyr::any_of(c(
                  "id", "quarter", "quarter_time", "type", "team_id",
                  "end_quarter_seconds_remaining", "segment_id",
                  "lineup_hash_offense", "lineup_hash_defense"
                ))
              ),
            10L
          )
          for (invalid_i in seq_len(nrow(invalid_examples))) {
            log_msg(sprintf(
              "  OT recovery incomplete row: %s",
              paste(
                sprintf(
                  "%s=%s",
                  names(invalid_examples),
                  vapply(
                    invalid_examples[invalid_i, , drop = FALSE],
                    function(x) ifelse(is.na(x[[1]]), "NA", as.character(x[[1]])),
                    character(1)
                  )
                ),
                collapse = " "
              )
            ), "ERROR")
          }
          current_game_audit <- ot_recovery_audit$game_id == gid &
            grepl("^accepted_", ot_recovery_audit$recovery_status)
          ot_recovery_audit$recovery_status[current_game_audit] <- "rejected_final_coverage"
          ot_recovery_audit$reason[current_game_audit] <- sprintf(
            "%d OT action rows remain without complete lineup/stint coverage",
            nrow(invalid_recovered_rows)
          )
          stop(
            sprintf(
              "OT lineup recovery final coverage failed for game %d: %d incomplete rows",
              gid, nrow(invalid_recovered_rows)
            ),
            call. = FALSE
          )
        }
        log_msg(sprintf(
          "  OT lineup recovery final coverage passed: %d action rows",
          nrow(recovered_rows)
        ))
      }

      # Reject missing/duplicate gameplay mappings before pws is written.
      # An error follows the per-game rollback path and leaves the game retryable.
      pws_stage <- assert_gameplay_lineup_coverage(
        actions_df, pws_stage, df_lineups_df, log_msg = log_msg,
        diagnostic_dir = ETL_RUN_FILES_DIR
      )
      upsert_by_like(pg, SCHEMA, "pws", pws_stage, manage_transaction = FALSE)
      log_msg(sprintf("  pws staged: %d rows", nrow(pws_stage)))

      DBI::dbCommit(pg)
      transaction_open <- FALSE
      tryCatch(
        record_lineup_coverage_dropped(
          attr(pws_stage, "lineup_coverage_dropped"),
          ETL_RUN_FILES_DIR
        ),
        error = function(e) log_msg(sprintf(
          "  could not record dropped lineup-coverage rows: %s", conditionMessage(e)), "WARN")
      )
      TRUE
        }, error = function(e) {
          if (isTRUE(transaction_open)) {
            try(DBI::dbRollback(pg), silent = TRUE)
          }
          log_msg(sprintf("  game %d base load FAILED and rolled back: %s", gid, conditionMessage(e)), "ERROR")
          tryCatch(note_rolled_back(gid, e, game_sched), error = function(e2) log_msg(sprintf(
            "  could not record rolled-back game %d: %s", gid, conditionMessage(e2)), "WARN"))
          FALSE
        })

        if (isTRUE(game_ok)) {
          successful_ids <- c(successful_ids, gid)
          log_msg(sprintf("  game %d base tables committed", gid))
        } else {
          failed_base_ids <- c(failed_base_ids, gid)
        }
      }

      if (length(successful_ids)) {
        DBI::dbExecute(pg, sprintf('ANALYZE "%s"."pws";', SCHEMA))
      }
      elapsed <- (proc.time() - t0)["elapsed"]
      log_msg(sprintf(
        "Phase 2 complete. %d game(s) committed, %d failed in %.1fs",
        length(successful_ids), length(unique(failed_base_ids)), elapsed
      ))

      successful_ids
    }
    }
  }, error = function(e) {
    log_msg(sprintf("Phase 2 FAILED: %s", conditionMessage(e)), "ERROR")
    stop("Base ETL failed â€” aborting pipeline.", call. = FALSE)
  })

  if (length(processed_ids)) {
    tryCatch({
      identity_counts <- sync_player_identity_dictionary(pg, SCHEMA)
      log_msg(sprintf(
        "Player identity dictionary updated after base load: %d identities, %d active mappings, %d active corrections",
        identity_counts$identities[[1]],
        identity_counts$active_mappings[[1]],
        identity_counts$active_corrections[[1]]
      ))
    }, error = function(e) {
      log_msg(sprintf(
        "Player identity dictionary refresh FAILED: %s",
        conditionMessage(e)
      ), "ERROR")
      mark_phase_failed("Player identity dictionary", conditionMessage(e))
    })
  }

  # Shot zones: persist coordinate-derived corner-3 flags for this run's
  # games BEFORE Phase 7 purges actions_clean. Corner rule = v2 cut
  # (y <= 285 raw units = 2.85 court units). 3PT shots with coords only.
  if (length(processed_ids)) {
    tryCatch({
      ids_csv <- paste(sort(unique(as.integer(processed_ids))), collapse = ",")
      zn <- DBI::dbExecute(pg, sprintf(
        'INSERT INTO "%s"."shot_zones" (game_id, id, is_corner3)
         SELECT game_id, id, (parameters_coord_y::numeric <= 285)
         FROM "%s"."actions_clean"
         WHERE type = \'shot\' AND parameters_points = 3
           AND parameters_coord_y IS NOT NULL
           AND game_id IN (%s)
         ON CONFLICT (game_id, id) DO UPDATE SET is_corner3 = EXCLUDED.is_corner3',
        SCHEMA, SCHEMA, ids_csv
      ))
      log_msg(sprintf("  shot_zones: %d 3PT rows upserted for %d game(s)",
                      zn, length(processed_ids)))
    }, error = function(e) {
      log_msg(sprintf("shot_zones upsert FAILED: %s", conditionMessage(e)), "ERROR")
      mark_phase_failed("Shot zones", conditionMessage(e))
    })
  }

  # Guardrail: verify key tables have rows
  # actions_clean and pws are purged after each run; only check non-purged tables
  for (tbl_name in c("schedule", "lineups_lookup")) {
    cnt <- DBI::dbGetQuery(
      pg, sprintf('SELECT count(*) AS n FROM "%s"."%s"', SCHEMA, tbl_name)
    )$n
    if (cnt == 0) {
      log_msg(sprintf("GUARDRAIL: %s.%s has 0 rows!", SCHEMA, tbl_name), "ERROR")
    } else {
      log_msg(sprintf("  %s: %s total rows", tbl_name, format(cnt, big.mark = ",")))
    }
  }

  if (!length(processed_ids)) {
    log_msg("No new games Ã¢â‚¬â€ skipping Phases 3-6")
  } else {
    # =========================================================================
    # Phase 3: Sub-Lineup Generation
    # =========================================================================

  log_msg("â”€â”€â”€ Phase 3: Sub-Lineup Generation â”€â”€â”€")

  tryCatch({
    t0 <- proc.time()

    # Pull ON lineups for processed games
    lineups_src <- dplyr::tbl(pg, dbplyr::in_schema(SCHEMA, "lineups_lookup"))

    src_rows <- lineups_src %>%
      dplyr::filter(game_id %in% !!processed_ids, is_on_verdict == 1) %>%
      dplyr::select(lineup_hash, team_id, player_id, game_year) %>%
      dplyr::distinct() %>%
      dplyr::arrange(lineup_hash, player_id) %>%
      dplyr::collect()

    log_msg(sprintf("  ON lineup rows from processed games: %d", nrow(src_rows)))

    if (nrow(src_rows) == 0) {
      log_msg("  No ON lineups found â€” skipping sub-lineup generation")
    } else {
      # Anti-join against existing lineups_lookup_on
      ll_on <- dplyr::tbl(pg, dbplyr::in_schema(SCHEMA, "lineups_lookup_on"))

      existing_rows <- ll_on %>%
        dplyr::filter(
          lineup_hash %in% !!unique(src_rows$lineup_hash),
          game_year   %in% !!unique(src_rows$game_year)
        ) %>%
        dplyr::select(lineup_hash, team_id, player_id, game_year) %>%
        dplyr::distinct() %>%
        dplyr::collect()

      new_rows_on <- dplyr::anti_join(
        src_rows, existing_rows,
        by = c("lineup_hash", "team_id", "player_id", "game_year")
      )

      log_msg(sprintf("  New ON lineup rows: %d (existing: %d)", nrow(new_rows_on), nrow(existing_rows)))

      if (nrow(new_rows_on) == 0) {
        log_msg("  All lineups already in lineups_lookup_on â€” skipping")
      } else if (dry_run) {
        log_msg(sprintf("[DRY RUN] Would insert %d rows into lineups_lookup_on", nrow(new_rows_on)))

        # Build sub-lineups to report count
        sub_lineups_table <- build_sub_lineups_all(new_rows_on, ks = c(2, 3, 4))
        log_msg(sprintf("[DRY RUN] Would generate %d sub-lineup rows", nrow(sub_lineups_table)))
      } else {
        # Insert into lineups_lookup_on
        DBI::dbWriteTable(
          pg,
          DBI::Id(schema = SCHEMA, table = "lineups_lookup_on"),
          new_rows_on,
          append = TRUE, row.names = FALSE
        )
        log_msg(sprintf("  Inserted %d rows into lineups_lookup_on", nrow(new_rows_on)))

        # Build sub-lineups
        sub_lineups_table <- build_sub_lineups_all(new_rows_on, ks = c(2, 3, 4))
        log_msg(sprintf("  Generated %d sub-lineup combinations", nrow(sub_lineups_table)))

        if (nrow(sub_lineups_table) > 0) {
          sub_line <- sub_lineups_table %>%
            dplyr::mutate(created_at = Sys.time()) %>%
            dplyr::rename(num_lineup = sub_size, lineup_id = sub_lineup_id) %>%
            dplyr::select(
              team_id, lineup_hash, sub_lineup_hash,
              lineup_id, num_lineup, game_year, created_at
            )

          DBI::dbWriteTable(
            pg,
            DBI::Id(schema = SCHEMA, table = "sub_lineups"),
            sub_line,
            append = TRUE, row.names = FALSE
          )
          log_msg(sprintf("  Inserted %d rows into sub_lineups", nrow(sub_line)))
        }
      }
    }

    elapsed <- (proc.time() - t0)["elapsed"]
    log_msg(sprintf("Phase 3 complete in %.1fs", elapsed))

  }, error = function(e) {
    log_msg(sprintf("Phase 3 FAILED: %s â€” continuing to Phase 4", conditionMessage(e)), "ERROR")
    mark_phase_failed("Phase 3", conditionMessage(e))
  })

  # Sort memory for Phases 4-5 (materialized-view rebuilds, per-game and
  # sub-lineup refreshes), this session only, reset before Phase 6. At the
  # server default (3.5 MB) the three full rebuilds alone wrote ~1.1 GB of
  # temp files on every night with games, which counts against Supabase's
  # disk I/O budget; at 256 MB they write none (measured 2026-11-14 with
  # EXPLAIN ANALYZE on each definition: lineup_four_factors_by_game 408 MB,
  # mv_lineup_totals_by_day 242 MB, player_traditional_stats_mv 448 MB -> 0).
  # Three of those used to be full rebuilds and are tables refreshed per game or
  # season since 2026-11-14 (PER_GAME_TABLES below, player_traditional_stats_mv);
  # a game corrected outside the ETL needs an ETL run with game_ids= to reach them.
  if (!dry_run) DBI::dbExecute(pg, "SET work_mem = '256MB'")

  # =========================================================================
  # Phase 4: MV Refresh + Incremental Table Refresh
  # =========================================================================

  log_msg("â”€â”€â”€ Phase 4: MV Refresh â”€â”€â”€")

  # Tables refreshed for this run's games (scripts/apply_il_per_game_tables.R).
  # They stay in mv_levels so the same code works before that migration, while
  # they are still materialized views: the loop refreshes only real views.
  PER_GAME_TABLES <- c(
    mv_lineup_totals_by_day = "refresh_mv_lineup_totals_by_day_for_games",
    lineup_four_factors_by_game = "refresh_lineup_four_factors_by_game_for_games",
    # Read by get_team_ratings_dynamic, so before team_ratings_preset_cache.
    team_rating_counts_by_game = "refresh_team_rating_counts_by_game_for_games"
  )

  mv_levels <- list(
    list(level = 1, mvs = c("final_schedule_mv")),
    list(level = 2, mvs = c("mv_lineup_totals_by_day")),
    list(level = 3, mvs = c("lineup_four_factors_by_game")),
    list(level = 4, mvs = c("team_metrics_rolling_mv", "team_four_factors_mv"))
  )

  if (dry_run) {
    for (lv in mv_levels) {
      for (mv in lv$mvs) {
        log_msg(sprintf("[DRY RUN] Would refresh: %s (level %d)", mv, lv$level))
      }
    }
    log_msg("[DRY RUN] Would refresh: team_ppp_ratings_mv (level 3, after the per-game tables)")
    log_msg(sprintf(
      "[DRY RUN] Would incrementally refresh table: df_pts_poss_lineups_longer_mv for %d game(s)",
      length(processed_ids)
    ))
    log_msg(sprintf(
      "[DRY RUN] Would incrementally refresh table: player_four_factors_by_game for %d game(s)",
      length(processed_ids)
    ))
    log_msg(sprintf(
      "[DRY RUN] Would incrementally refresh table: team_metrics_by_game_mv for %d game(s)",
      length(processed_ids)
    ))
    log_msg(sprintf(
      "[DRY RUN] Would incrementally refresh table: player_traditional_by_game for %d game(s)",
      length(processed_ids)
    ))
    log_msg(sprintf(
      "[DRY RUN] Would incrementally refresh table: default_clutch_player_totals_by_game for %d game(s)",
      length(processed_ids)
    ))
    log_msg(sprintf(
      "[DRY RUN] Would incrementally refresh table: player_stats_actions_by_game for %d game(s)",
      length(processed_ids)
    ))
    log_msg(sprintf(
      "[DRY RUN] Would incrementally refresh table: onoff_default_mv for %d game(s)",
      length(processed_ids)
    ))
    log_msg(sprintf(
      "[DRY RUN] Would incrementally refresh table: player_advanced_stats_mv for %d game(s)",
      length(processed_ids)
    ))
    log_msg(sprintf(
      "[DRY RUN] Would refresh table: team_ratings_preset_cache for %d game(s)' affected season(s)",
      length(processed_ids)
    ))
    log_msg("[DRY RUN] Would refresh materialized view: player_traditional_stats_mv (if exists)")
    if (isTRUE(force_full_sub_lineup_stats)) {
      log_msg("[DRY RUN] Would force full sub_lineups_stats refresh")
    }
  } else {
    tryCatch({
      t0 <- proc.time()

      DBI::dbBegin(pg)
      DBI::dbExecute(pg, sprintf("SET LOCAL search_path TO %s, public;", SCHEMA))
      log_msg(sprintf("  search_path set to %s, public (within transaction)", SCHEMA))

      fn_exists <- function(name) {
        DBI::dbGetQuery(
          pg,
          "SELECT EXISTS (
             SELECT 1
             FROM pg_proc p
             JOIN pg_namespace n ON n.oid = p.pronamespace
             WHERE n.nspname = $1 AND p.proname = $2
           ) AS ok",
          params = list(SCHEMA, name)
        )$ok[[1]]
      }

      matview_exists <- function(name) {
        DBI::dbGetQuery(
          pg,
          "SELECT EXISTS (
             SELECT 1
             FROM pg_matviews
             WHERE schemaname = $1 AND matviewname = $2
           ) AS ok",
          params = list(SCHEMA, name)
        )$ok[[1]]
      }

      for (lv in mv_levels) {
        for (mv in lv$mvs) {
          if (!isTRUE(matview_exists(mv))) next  # a per-game table now: level 3 below
          mv_t0 <- proc.time()

          sql <- sprintf("REFRESH MATERIALIZED VIEW %s;", mv)
          DBI::dbExecute(pg, sql)

          cnt <- DBI::dbGetQuery(pg, sprintf("SELECT count(*) AS n FROM %s;", mv))$n
          mv_elapsed <- (proc.time() - mv_t0)["elapsed"]
          log_msg(sprintf("  [L%d] %s refreshed - %s rows (%.1fs)",
                          lv$level, mv, format(cnt, big.mark = ","), mv_elapsed))
        }

        if (lv$level == 1) {
          ids_csv <- paste(sort(unique(as.integer(processed_ids))), collapse = ",")

          if (!isTRUE(fn_exists("refresh_df_pts_poss_lineups_longer_for_games"))) {
            stop("Missing function basketball_test.refresh_df_pts_poss_lineups_longer_for_games(int4[])")
          }
          if (!isTRUE(fn_exists("refresh_segment_clock_fields_for_games"))) {
            stop("Missing function basketball_test.refresh_segment_clock_fields_for_games(int4[])")
          }

          df_t0 <- proc.time()
          df_touch <- DBI::dbGetQuery(
            pg,
            sprintf(
              "SELECT refresh_df_pts_poss_lineups_longer_for_games(ARRAY[%s]::int4[]) AS n",
              ids_csv
            )
          )$n[[1]]
          df_cnt <- DBI::dbGetQuery(pg, "SELECT count(*) AS n FROM df_pts_poss_lineups_longer_mv")$n[[1]]
          df_elapsed <- (proc.time() - df_t0)["elapsed"]
          log_msg(sprintf(
            "  [INC] df_pts_poss_lineups_longer_mv refreshed for %d game(s) - touched %s rows, total %s (%.1fs)",
            length(processed_ids),
            format(as.integer(df_touch), big.mark = ","),
            format(as.integer(df_cnt), big.mark = ","),
            df_elapsed
          ))
        }

        if (lv$level == 3) {
          ids_csv <- paste(sort(unique(as.integer(processed_ids))), collapse = ",")

          # First, as their full refresh used to be: team_metrics_by_game_mv
          # and team_four_factors_mv read lineup_four_factors_by_game.
          for (tbl in names(PER_GAME_TABLES)) {
            if (isTRUE(matview_exists(tbl))) next  # still a view: refreshed above
            tbl_t0 <- proc.time()
            tbl_n <- DBI::dbGetQuery(pg, sprintf(
              "SELECT %s(ARRAY[%s]::int4[]) AS n", PER_GAME_TABLES[[tbl]], ids_csv))$n[[1]]
            log_msg(sprintf("  [INC] %s refreshed for %d game(s) - %s rows (%.1fs)",
                            tbl, length(processed_ids), format(as.integer(tbl_n), big.mark = ","),
                            (proc.time() - tbl_t0)["elapsed"]))
          }

          # team_ppp_ratings_mv adds up team_rating_counts_by_game, so it is
          # refreshed after it, and before the preset cache below, whose
          # top-4/bottom-4 presets rank opponents by it.
          tpr_t0 <- proc.time()
          DBI::dbExecute(pg, "REFRESH MATERIALIZED VIEW team_ppp_ratings_mv;")
          log_msg(sprintf("  [L3] team_ppp_ratings_mv refreshed - %s rows (%.1fs)",
                          format(DBI::dbGetQuery(pg, "SELECT count(*) AS n FROM team_ppp_ratings_mv")$n[[1]], big.mark = ","),
                          (proc.time() - tpr_t0)["elapsed"]))

          if (!isTRUE(fn_exists("refresh_player_four_factors_by_game_for_games"))) {
            stop("Missing function basketball_test.refresh_player_four_factors_by_game_for_games(int4[])")
          }
          if (!isTRUE(fn_exists("refresh_team_metrics_by_game_for_games"))) {
            stop("Missing function basketball_test.refresh_team_metrics_by_game_for_games(int4[])")
          }
          if (!isTRUE(fn_exists("refresh_player_traditional_by_game_for_games"))) {
            stop("Missing function basketball_test.refresh_player_traditional_by_game_for_games(int4[])")
          }
          if (!isTRUE(fn_exists("refresh_default_clutch_player_totals_for_games"))) {
            stop("Missing function basketball_test.refresh_default_clutch_player_totals_for_games(int4[])")
          }
          if (!isTRUE(fn_exists("refresh_player_stats_actions_for_games"))) {
            stop("Missing function basketball_test.refresh_player_stats_actions_for_games(int4[])")
          }
          if (!isTRUE(fn_exists("refresh_onoff_default_for_games"))) {
            stop("Missing function basketball_test.refresh_onoff_default_for_games(int4[])")
          }
          if (!isTRUE(fn_exists("refresh_player_advanced_stats_for_games"))) {
            stop("Missing function basketball_test.refresh_player_advanced_stats_for_games(int4[])")
          }

          pff_ids <- onoff_refresh_games(pg, SCHEMA, processed_ids, onoff_roster_before)
          pff_ids_csv <- paste(pff_ids, collapse = ",")
          log_msg(sprintf("  [D23] Including %d historical game(s) for current-roster OFF coverage",
                          length(setdiff(pff_ids, processed_ids))))
          pff_t0 <- proc.time()
          pff_touch <- DBI::dbGetQuery(
            pg,
            sprintf(
              "SELECT refresh_player_four_factors_by_game_for_games(ARRAY[%s]::int4[]) AS n",
              pff_ids_csv
            )
          )$n[[1]]
          pff_cnt <- DBI::dbGetQuery(pg, "SELECT count(*) AS n FROM player_four_factors_by_game")$n[[1]]
          pff_elapsed <- (proc.time() - pff_t0)["elapsed"]
          log_msg(sprintf(
            "  [INC] player_four_factors_by_game refreshed for %d game(s) - touched %s rows, total %s (%.1fs)",
            length(pff_ids),
            format(as.integer(pff_touch), big.mark = ","),
            format(as.integer(pff_cnt), big.mark = ","),
            pff_elapsed
          ))

          # lineup_four_factors_by_game is refreshed above (for this run's games
          # since it became a table), while
          # team_metrics_by_game_mv is normally refreshed only for this run's
          # games. Include any historical rows whose published minutes no
          # longer match the rebuilt canonical fact so offline corrections do
          # not leave the downstream table stale indefinitely.
          stale_tm_ids <- DBI::dbGetQuery(pg, "
            WITH canonical AS (
              SELECT
                game_year,
                game_id,
                team_id,
                round(sum(minutes)::numeric, 1) AS canonical_minutes
              FROM lineup_four_factors_by_game
              GROUP BY game_year, game_id, team_id
            )
            SELECT DISTINCT tm.game_id
            FROM team_metrics_by_game_mv tm
            JOIN canonical c USING (game_year, game_id, team_id)
            WHERE tm.off_minutes IS DISTINCT FROM c.canonical_minutes
               OR tm.def_minutes IS DISTINCT FROM c.canonical_minutes
          ")$game_id
          tm_refresh_ids <- sort(unique(c(
            as.integer(processed_ids),
            as.integer(stale_tm_ids)
          )))
          recovered_tm_ids <- setdiff(tm_refresh_ids, as.integer(processed_ids))
          if (length(recovered_tm_ids)) {
            log_msg(sprintf(
              "  [INC] team_metrics_by_game_mv found %d stale historical game(s): %s",
              length(recovered_tm_ids),
              paste(recovered_tm_ids, collapse = ", ")
            ), "WARN")
          }
          tm_ids_csv <- paste(tm_refresh_ids, collapse = ",")

          tm_t0 <- proc.time()
          tm_touch <- DBI::dbGetQuery(
            pg,
            sprintf(
              "SELECT refresh_team_metrics_by_game_for_games(ARRAY[%s]::int4[]) AS n",
              tm_ids_csv
            )
          )$n[[1]]
          tm_cnt <- DBI::dbGetQuery(pg, "SELECT count(*) AS n FROM team_metrics_by_game_mv")$n[[1]]
          tm_elapsed <- (proc.time() - tm_t0)["elapsed"]
          log_msg(sprintf(
            "  [INC] team_metrics_by_game_mv refreshed for %d game(s) - touched %s rows, total %s (%.1fs)",
            length(tm_refresh_ids),
            format(as.integer(tm_touch), big.mark = ","),
            format(as.integer(tm_cnt), big.mark = ","),
            tm_elapsed
          ))

          ptg_t0 <- proc.time()
          ptg_touch <- DBI::dbGetQuery(
            pg,
            sprintf(
              "SELECT refresh_player_traditional_by_game_for_games(ARRAY[%s]::int4[]) AS n",
              ids_csv
            )
          )$n[[1]]
          ptg_cnt <- DBI::dbGetQuery(pg, "SELECT count(*) AS n FROM player_traditional_by_game")$n[[1]]
          ptg_elapsed <- (proc.time() - ptg_t0)["elapsed"]
          log_msg(sprintf(
            "  [INC] player_traditional_by_game refreshed for %d game(s) - touched %s rows, total %s (%.1fs)",
            length(processed_ids),
            format(as.integer(ptg_touch), big.mark = ","),
            format(as.integer(ptg_cnt), big.mark = ","),
            ptg_elapsed
          ))

          clutch_ptg_t0 <- proc.time()
          clutch_ptg_touch <- DBI::dbGetQuery(
            pg,
            sprintf(
              "SELECT refresh_default_clutch_player_totals_for_games(ARRAY[%s]::int4[]) AS n",
              ids_csv
            )
          )$n[[1]]
          clutch_ptg_cnt <- DBI::dbGetQuery(
            pg,
            "SELECT count(*) AS n FROM default_clutch_player_totals_by_game"
          )$n[[1]]
          clutch_ptg_elapsed <- (proc.time() - clutch_ptg_t0)["elapsed"]
          log_msg(sprintf(
            "  [INC] default_clutch_player_totals_by_game refreshed for %d game(s) - touched %s rows, total %s (%.1fs)",
            length(processed_ids),
            format(as.integer(clutch_ptg_touch), big.mark = ","),
            format(as.integer(clutch_ptg_cnt), big.mark = ","),
            clutch_ptg_elapsed
          ))

          custom_actions_t0 <- proc.time()
          custom_actions_touch <- DBI::dbGetQuery(
            pg,
            sprintf(
              "SELECT refresh_player_stats_actions_for_games(ARRAY[%s]::int4[]) AS n",
              ids_csv
            )
          )$n[[1]]
          custom_actions_cnt <- DBI::dbGetQuery(
            pg,
            "SELECT count(*) AS n FROM player_stats_actions_by_game"
          )$n[[1]]
          custom_actions_elapsed <- (proc.time() - custom_actions_t0)["elapsed"]
          log_msg(sprintf(
            "  [INC] player_stats_actions_by_game refreshed for %d game(s) - touched %s rows, total %s (%.1fs)",
            length(processed_ids),
            format(as.integer(custom_actions_touch), big.mark = ","),
            format(as.integer(custom_actions_cnt), big.mark = ","),
            custom_actions_elapsed
          ))

          onoff_t0 <- proc.time()
          onoff_touch <- DBI::dbGetQuery(
            pg,
            sprintf(
              "SELECT refresh_onoff_default_for_games(ARRAY[%s]::int4[]) AS n",
              ids_csv
            )
          )$n[[1]]
          onoff_cnt <- DBI::dbGetQuery(pg, "SELECT count(*) AS n FROM onoff_default_mv")$n[[1]]
          onoff_elapsed <- (proc.time() - onoff_t0)["elapsed"]
          log_msg(sprintf(
            "  [INC] onoff_default_mv refreshed for %d game(s) - touched %s rows, total %s (%.1fs)",
            length(processed_ids),
            format(as.integer(onoff_touch), big.mark = ","),
            format(as.integer(onoff_cnt), big.mark = ","),
            onoff_elapsed
          ))

          pas_t0 <- proc.time()
          pas_touch <- DBI::dbGetQuery(
            pg,
            sprintf(
              "SELECT refresh_player_advanced_stats_for_games(ARRAY[%s]::int4[]) AS n",
              ids_csv
            )
          )$n[[1]]
          pas_cnt <- DBI::dbGetQuery(pg, "SELECT count(*) AS n FROM player_advanced_stats_mv")$n[[1]]
          pas_elapsed <- (proc.time() - pas_t0)["elapsed"]
          log_msg(sprintf(
            "  [INC] player_advanced_stats_mv refreshed for %d game(s) - touched %s rows, total %s (%.1fs)",
            length(processed_ids),
            format(as.integer(pas_touch), big.mark = ","),
            format(as.integer(pas_cnt), big.mark = ","),
            pas_elapsed
          ))

          if (isTRUE(matview_exists("player_traditional_stats_mv"))) {
            pts_t0 <- proc.time()
            DBI::dbExecute(pg, "REFRESH MATERIALIZED VIEW player_traditional_stats_mv;")
            pts_cnt <- DBI::dbGetQuery(pg, "SELECT count(*) AS n FROM player_traditional_stats_mv")$n[[1]]
            pts_elapsed <- (proc.time() - pts_t0)["elapsed"]
            log_msg(sprintf(
              "  [INC] player_traditional_stats_mv refreshed - total %s rows (%.1fs)",
              format(as.integer(pts_cnt), big.mark = ","),
              pts_elapsed
            ))
          } else {
            # A table since 2026-11-14: rebuild the season(s) of this run's games.
            pts_t0 <- proc.time()
            pts_n <- DBI::dbGetQuery(pg, sprintf(
              "SELECT refresh_player_traditional_stats_for_games(ARRAY[%s]::int4[]) AS n", ids_csv))$n[[1]]
            log_msg(sprintf(
              "  [INC] player_traditional_stats_mv refreshed for the season(s) of %d game(s) - %s rows (%.1fs)",
              length(processed_ids), format(as.integer(pts_n), big.mark = ","),
              (proc.time() - pts_t0)["elapsed"]
            ))
          }
        }
      }

      if (!isTRUE(fn_exists("refresh_team_ratings_preset_cache_for_games"))) {
        stop("Missing function basketball_test.refresh_team_ratings_preset_cache_for_games(int4[])")
      }

      ids_csv <- paste(sort(unique(as.integer(processed_ids))), collapse = ",")
      preset_t0 <- proc.time()
      preset_touch <- DBI::dbGetQuery(
        pg,
        sprintf(
          "SELECT refresh_team_ratings_preset_cache_for_games(ARRAY[%s]::int4[]) AS n",
          ids_csv
        )
      )$n[[1]]
      preset_cnt <- DBI::dbGetQuery(
        pg,
        "SELECT count(*) AS n FROM team_ratings_preset_cache"
      )$n[[1]]
      preset_elapsed <- (proc.time() - preset_t0)["elapsed"]
      log_msg(sprintf(
        "  [INC] team_ratings_preset_cache refreshed for %d game(s)' affected season(s) - wrote %s rows, total %s (%.1fs)",
        length(processed_ids),
        format(as.integer(preset_touch), big.mark = ","),
        format(as.integer(preset_cnt), big.mark = ","),
        preset_elapsed
      ))

      DBI::dbCommit(pg)
      elapsed <- (proc.time() - t0)["elapsed"]
      total_mvs <- sum(vapply(mv_levels, function(x) length(x$mvs), integer(1)))
      log_msg(sprintf("Phase 4 complete. %d MVs refreshed + incremental table updates completed in %.1fs", total_mvs, elapsed))

    }, error = function(e) {
      log_msg(sprintf("Phase 4 FAILED on MV refresh: %s", conditionMessage(e)), "ERROR")
      try(DBI::dbRollback(pg), silent = TRUE)
      log_msg("  Transaction rolled back â€” MV state unchanged", "ERROR")
      mark_phase_failed("Phase 4", conditionMessage(e))
    })
  }

  # =========================================================================
  # Phase 5: Sub-Lineup Stats Refresh
  # =========================================================================

  log_msg("â”€â”€â”€ Phase 5: Sub-Lineup Stats Refresh â”€â”€â”€")

  if (dry_run) {
    if (isTRUE(force_full_sub_lineup_stats)) {
      log_msg("[DRY RUN] Would call refresh_sub_lineups_stats()")
    } else if (length(processed_ids)) {
      log_msg(sprintf(
        "[DRY RUN] Would call refresh_sub_lineups_stats_for_games() for %d game(s): %s",
        length(processed_ids), paste(processed_ids, collapse = ", ")
      ))
    } else {
      log_msg("[DRY RUN] Would call refresh_sub_lineups_stats()")
    }
  } else {
    tryCatch({
      t0 <- proc.time()

      before_cnt <- DBI::dbGetQuery(
        pg, sprintf('SELECT count(*) AS n FROM "%s"."sub_lineups_stats"', SCHEMA)
      )$n
      log_msg(sprintf("  sub_lineups_stats before: %s rows", format(before_cnt, big.mark = ",")))

      # Prefer incremental refresh for processed game IDs when function exists.
      incr_exists <- DBI::dbGetQuery(
        pg,
        "SELECT EXISTS (
           SELECT 1
           FROM pg_proc p
           JOIN pg_namespace n ON n.oid = p.pronamespace
           WHERE n.nspname = $1
             AND p.proname = 'refresh_sub_lineups_stats_for_games'
         ) AS ok",
        params = list(SCHEMA)
      )$ok[[1]]

      # Schema-qualified calls inside a transaction with SET LOCAL: session-level
      # SET is not reliable on the transaction pooler (port 6543).
      refresh_tx <- function(stmt) {
        DBI::dbBegin(pg)
        tryCatch({
          DBI::dbExecute(pg, "SET LOCAL statement_timeout = 0;")
          res <- DBI::dbGetQuery(pg, stmt)
          DBI::dbCommit(pg)
          res
        }, error = function(e) {
          try(DBI::dbRollback(pg), silent = TRUE)
          stop(e)
        })
      }

      if (length(processed_ids) && isTRUE(incr_exists) && !isTRUE(force_full_sub_lineup_stats)) {
        ids_sql <- paste(sort(unique(as.integer(processed_ids))), collapse = ",")
        touched <- refresh_tx(sprintf(
          'SELECT "%s".refresh_sub_lineups_stats_for_games(ARRAY[%s]::int4[]) AS n',
          SCHEMA, ids_sql
        ))$n[[1]]
        log_msg(sprintf(
          "  Used incremental refresh for %d game(s); touched %s sub-lineup rows",
          length(processed_ids), format(as.integer(touched), big.mark = ",")
        ))
      } else {
        if (length(processed_ids) && !isTRUE(incr_exists)) {
          log_msg("  Incremental refresh function not found; falling back to full refresh", "WARN")
        } else if (isTRUE(force_full_sub_lineup_stats)) {
          log_msg("  Forced full refresh requested for sub_lineups_stats")
        }
        refresh_tx(sprintf('SELECT "%s".refresh_sub_lineups_stats();', SCHEMA))
        log_msg("  Used full refresh_sub_lineups_stats()")
      }

      after_cnt <- DBI::dbGetQuery(
        pg, sprintf('SELECT count(*) AS n FROM "%s"."sub_lineups_stats"', SCHEMA)
      )$n

      elapsed <- (proc.time() - t0)["elapsed"]
      log_msg(sprintf("  sub_lineups_stats after: %s rows (%.1fs)",
                      format(after_cnt, big.mark = ","), elapsed))
      delta <- after_cnt - before_cnt
      log_msg(sprintf("Phase 5 complete. Delta: %s%d rows",
                      if (delta >= 0) "+" else "", as.integer(delta)))

    }, error = function(e) {
      log_msg(sprintf("Phase 5 FAILED: %s â€” continuing to Phase 6", conditionMessage(e)), "ERROR")
      mark_phase_failed("Phase 5", conditionMessage(e))
    })
  }

  if (!dry_run) DBI::dbExecute(pg, "RESET work_mem")

  # =========================================================================
  # Phase 6: Validation (per-game row count checks)
  # =========================================================================

  log_msg("â”€â”€â”€ Phase 6: Validation â”€â”€â”€")

  tryCatch({
    checks <- list(
      list(table = "actions_clean",   min_rows = 50),
      list(table = "full_rosters",    min_rows = 10),
      list(table = "possessions",     min_rows = 50),
      list(table = "lineups_lookup",  min_rows = 1),
      list(table = "pws",            min_rows = 50)
    )

    warn_count <- 0
    minute_floor_warn <- 39.0

    for (gid in processed_ids) {
      for (chk in checks) {
        cnt <- DBI::dbGetQuery(
          pg,
          sprintf('SELECT count(*) AS n FROM "%s"."%s" WHERE game_id = $1', SCHEMA, chk$table),
          params = list(as.integer(gid))
        )$n

        if (cnt < chk$min_rows) {
          log_msg(sprintf("  game %d: %s has %d rows (expected >= %d)",
                          gid, chk$table, cnt, chk$min_rows), "WARN")
          warn_count <- warn_count + 1
        }
      }

      # Exact possession/action-row coverage through the stint/lineup join.
      # This must run before Phase 7 purges possessions and pws.
      lineup_match_rows <- DBI::dbGetQuery(
        pg,
        sprintf(
          "WITH row_matches AS (
             SELECT
               p.game_id,
               p.id,
               count(*) FILTER (
                 WHERE w.segment_id IS NOT NULL
                   AND w.team_id_defense IS NOT NULL
                   AND w.lineup_hash_offense IS NOT NULL
                   AND w.lineup_hash_defense IS NOT NULL
               )::int AS valid_match_count
             FROM \"%s\".\"possessions\" p
             LEFT JOIN \"%s\".\"pws\" w
               ON w.game_id = p.game_id
              AND w.id = p.id
             WHERE p.game_id = $1
               AND coalesce(p.team_id, 0) <> 0
               AND p.type <> 'substitution'
             GROUP BY p.game_id, p.id
           )
           SELECT
             count(*)::bigint AS total_source_rows,
             count(*) FILTER (WHERE valid_match_count = 0)::bigint AS zero_match_rows,
             count(*) FILTER (WHERE valid_match_count > 1)::bigint AS multi_match_rows,
             coalesce(sum(valid_match_count), 0)::bigint AS total_valid_matches
           FROM row_matches",
          SCHEMA, SCHEMA
        ),
        params = list(as.integer(gid))
      )

      total_source_rows <- as.numeric(lineup_match_rows$total_source_rows[[1]])
      zero_match_rows <- as.numeric(lineup_match_rows$zero_match_rows[[1]])
      multi_match_rows <- as.numeric(lineup_match_rows$multi_match_rows[[1]])
      zero_match_pct <- if (total_source_rows > 0) {
        100 * zero_match_rows / total_source_rows
      } else {
        NA_real_
      }
      multi_match_pct <- if (total_source_rows > 0) {
        100 * multi_match_rows / total_source_rows
      } else {
        NA_real_
      }

      log_msg(sprintf(
        paste0(
          "  game %d: lineup/stint match coverage ",
          "zero=%d/%d (%.3f%%), multiple=%d/%d (%.3f%%)"
        ),
        gid,
        zero_match_rows,
        total_source_rows,
        zero_match_pct,
        multi_match_rows,
        total_source_rows,
        multi_match_pct
      ))

      if (zero_match_rows > 0 || multi_match_rows > 0) {
        msg <- sprintf(
          "game %d has %d zero-match and %d multi-match rows out of %d source rows",
          gid, zero_match_rows, multi_match_rows, total_source_rows
        )
        # Unmatched coverage is retained for diagnosis but does not block
        # publication. The downstream data-quality report still records it.
        log_msg(sprintf("  Lineup/stint coverage warning: %s", msg), "WARN")
      }

      # Team-minute integrity check (canonical lineup-boundary segments):
      #  - warn if under 40 minutes
      #  - warn if over 40 minutes without OT
      minute_rows <- DBI::dbGetQuery(
        pg,
        sprintf(
          "WITH segment_times AS (
             SELECT
               game_id,
               team_id,
               lineup_hash,
               segment_id,
               max(segment_seconds)::numeric AS segment_seconds
             FROM \"%s\".\"df_pts_poss_lineups_longer_mv\"
             WHERE game_id = $1
               AND lineup_hash IS NOT NULL
               AND segment_id IS NOT NULL
               AND segment_seconds IS NOT NULL
             GROUP BY game_id, team_id, lineup_hash, segment_id
           ),
           team_minutes AS (
             SELECT
               game_id,
               team_id,
               COALESCE(SUM(segment_seconds), 0) / 60.0 AS minutes
             FROM segment_times
             GROUP BY game_id, team_id
           ),
           qtr AS (
             SELECT game_id, MAX(quarter)::int AS max_quarter
             FROM \"%s\".\"df_pts_poss_lineups_longer_mv\"
             WHERE game_id = $1
             GROUP BY game_id
           )
           SELECT
             tm.team_id,
             tm.minutes,
             COALESCE(qtr.max_quarter, 4) AS max_quarter,
             (COALESCE(qtr.max_quarter, 4) > 4) AS has_ot
           FROM team_minutes tm
           LEFT JOIN qtr USING (game_id)
           ORDER BY tm.team_id",
          SCHEMA, SCHEMA
        ),
        params = list(as.integer(gid))
      )

      if (!nrow(minute_rows)) {
        log_msg(sprintf("  game %d: minute integrity check has no team rows", gid), "WARN")
        warn_count <- warn_count + 1
      } else {
        for (i in seq_len(nrow(minute_rows))) {
          team_id_i <- minute_rows$team_id[[i]]
          mins_i    <- as.numeric(minute_rows$minutes[[i]])
          has_ot_i  <- isTRUE(minute_rows$has_ot[[i]])

          if (!is.finite(mins_i)) {
            log_msg(sprintf(
              "  game %d team %d: minute integrity check returned invalid minutes",
              gid, team_id_i
            ), "WARN")
            warn_count <- warn_count + 1
          } else if (mins_i < minute_floor_warn) {
            log_msg(sprintf(
              "  game %d team %d: minutes %.1f < %.1f",
              gid, team_id_i, mins_i, minute_floor_warn
            ), "WARN")
            warn_count <- warn_count + 1
          } else if (mins_i > 40 && !has_ot_i) {
            log_msg(sprintf(
              "  game %d team %d: minutes %.1f > 40.0 with no OT flag",
              gid, team_id_i, mins_i
            ), "WARN")
            warn_count <- warn_count + 1
          }
        }
      }
    }

    # Integrity guardrails for incremental tables: keys must remain unique.
    dup_onoff <- DBI::dbGetQuery(
      pg,
      sprintf(
        "SELECT count(*) AS n
         FROM (
           SELECT \"Year\", team_id, player_id
           FROM \"%s\".\"onoff_default_mv\"
           GROUP BY 1,2,3
           HAVING count(*) > 1
         ) d",
        SCHEMA
      )
    )$n[[1]]
    if (dup_onoff > 0) {
      msg <- sprintf("  Integrity FAILED: %s duplicate key group(s) in %s.onoff_default_mv (Year, team_id, player_id)", dup_onoff, SCHEMA)
      log_msg(msg, "ERROR")
      mark_phase_failed("Phase 6", msg)
    }

    dup_pas <- DBI::dbGetQuery(
      pg,
      sprintf(
        "SELECT count(*) AS n
         FROM (
           SELECT game_year, team_id, player_id
           FROM \"%s\".\"player_advanced_stats_mv\"
           GROUP BY 1,2,3
           HAVING count(*) > 1
         ) d",
        SCHEMA
      )
    )$n[[1]]
    if (dup_pas > 0) {
      msg <- sprintf("  Integrity FAILED: %s duplicate key group(s) in %s.player_advanced_stats_mv (game_year, team_id, player_id)", dup_pas, SCHEMA)
      log_msg(msg, "ERROR")
      mark_phase_failed("Phase 6", msg)
    }

    dup_presets <- DBI::dbGetQuery(
      pg,
      sprintf(
        "SELECT count(*) AS n
         FROM (
           SELECT game_year, preset_variant, team_id
           FROM \"%s\".\"team_ratings_preset_cache\"
           GROUP BY 1,2,3
           HAVING count(*) > 1
         ) d",
        SCHEMA
      )
    )$n[[1]]
    if (dup_presets > 0) {
      msg <- sprintf(
        "  Integrity FAILED: %s duplicate key group(s) in %s.team_ratings_preset_cache (game_year, preset_variant, team_id)",
        dup_presets,
        SCHEMA
      )
      log_msg(msg, "ERROR")
      mark_phase_failed("Phase 6", msg)
    }

    alias_residue <- player_alias_residue_summary(pg, SCHEMA, processed_ids)
    if (nrow(alias_residue)) {
      for (i in seq_len(nrow(alias_residue))) {
        log_msg(sprintf(
          "  Alias residue FAILED: %s has %d active alias row(s) for game_year=%d team_id=%d alias_player_id=%d (%d game(s))",
          alias_residue$source_table[[i]],
          as.integer(alias_residue$rows[[i]]),
          as.integer(alias_residue$game_year[[i]]),
          as.integer(alias_residue$team_id[[i]]),
          as.integer(alias_residue$alias_player_id[[i]]),
          as.integer(alias_residue$games[[i]])
        ), "ERROR")
      }
      mark_phase_failed("Phase 6", sprintf(
        "%d active player_id alias residue group(s) remain after refresh",
        nrow(alias_residue)
      ))
    }

    identity_ambiguities <- player_identity_ambiguity_summary(pg, SCHEMA)
    if (nrow(identity_ambiguities)) {
      for (i in seq_len(nrow(identity_ambiguities))) {
        log_msg(sprintf(
          "  Identity dictionary FAILED: %s for game_year=%s team_id=%s source_player_id=%s game_id=%s (%s)",
          identity_ambiguities$problem[[i]],
          identity_ambiguities$game_year[[i]],
          identity_ambiguities$team_id[[i]],
          identity_ambiguities$source_player_id[[i]],
          ifelse(is.na(identity_ambiguities$game_id[[i]]), "season", identity_ambiguities$game_id[[i]]),
          ifelse(is.na(identity_ambiguities$detail[[i]]), "no detail", identity_ambiguities$detail[[i]])
        ), "ERROR")
      }
      mark_phase_failed("Phase 6", sprintf(
        "%d player identity dictionary ambiguity row(s)",
        nrow(identity_ambiguities)
      ))
    }

    unresolved_identities <- player_identity_unresolved_summary(
      pg,
      SCHEMA,
      processed_ids
    )
    if (nrow(unresolved_identities)) {
      log_msg(sprintf(
        "  Identity dictionary warning: %d unresolved source player context(s) remain in processed games",
        nrow(unresolved_identities)
      ), "WARN")
    }

    # Additional or changed players in the seasons just processed whose names
    # fall back below Basket (data quality check AM). A warning, not a failure:
    # the fix is a Basket refresh and the identity matcher, which the ETL does
    # not run.
    name_gaps <- tryCatch({
      years <- DBI::dbGetQuery(pg, sprintf(
        'SELECT DISTINCT game_year FROM "%s"."schedule" WHERE game_id = ANY($1::int[])', SCHEMA
      ), params = list(sprintf("{%s}", paste(as.integer(processed_ids), collapse = ","))))$game_year
      if (length(years)) player_display_name_gaps(pg, SCHEMA, years) else NULL
    },
      error = function(e) {
        log_msg(sprintf("  Player name check skipped: %s", conditionMessage(e)), "WARN")
        NULL
      }
    )
    if (!is.null(name_gaps) && nrow(name_gaps)) {
      log_msg(sprintf(
        "  Player id warning: %d player(s) without an identity-backed name in season(s) %s (%s)",
        nrow(name_gaps),
        paste(sort(unique(name_gaps$game_year)), collapse = ","),
        paste(sprintf("%s=%d", names(table(name_gaps$problem)), as.integer(table(name_gaps$problem))),
              collapse = ", ")
      ), "WARN")
      for (i in seq_len(min(nrow(name_gaps), 25L))) {
        log_msg(sprintf(
          "    %s game_year=%s team_id=%s player_id=%s %s: %s",
          name_gaps$problem[[i]], name_gaps$game_year[[i]], name_gaps$team_id[[i]],
          ifelse(is.na(name_gaps$player_id[[i]]), "-", name_gaps$player_id[[i]]),
          name_gaps$display_name[[i]],
          ifelse(is.na(name_gaps$detail[[i]]), "", name_gaps$detail[[i]])
        ), "WARN")
      }
      if (any(name_gaps$problem %in% c("played_without_basket_link", "basket_registration_unlinked"))) {
        log_msg(paste(
          "    Fix: scripts/backfill_basket_shooting_history.R --seasons=<year> --with-profiles",
          "--refresh-cache --write, then etl/basket_identity_match.R --seasons=<year> --write"
        ), "WARN")
      }
    }

    if (warn_count == 0) {
      log_msg(sprintf("  All %d games passed validation checks", length(processed_ids)))
    } else {
      log_msg(sprintf("  %d warning(s) across %d games", warn_count, length(processed_ids)), "WARN")
    }

    log_msg("Phase 6 complete")

  }, error = function(e) {
    log_msg(sprintf("Phase 6 FAILED: %s", conditionMessage(e)), "WARN")
    mark_phase_failed("Phase 6", conditionMessage(e))
  })

  }


  # Publish only games whose base data and downstream refreshes completed.
  if (!dry_run && isTRUE(pipeline_ok) && length(processed_ids) > 0) {
    tryCatch({
      if (length(unique(failed_base_ids))) {
        log_msg(sprintf(
          "Publishing successful game(s) despite rolled back base game(s): %s",
          paste(unique(failed_base_ids), collapse = ", ")
        ), "WARN")
      }
      track_years <- sched_subset$game_year[match(processed_ids, sched_subset$game_id)]
      vals <- paste(
        sprintf("(%d, %d, now())", as.integer(processed_ids), as.integer(track_years)),
        collapse = ", "
      )
      DBI::dbExecute(
        pg,
        sprintf(
          'INSERT INTO "%s"."etl_processed_games" (game_id, game_year, processed_at)
           VALUES %s
           ON CONFLICT (game_id) DO NOTHING',
          SCHEMA, vals
        )
      )
      published_ids <- processed_ids
      log_msg(sprintf("Published %d game(s) in etl_processed_games: %s",
                      length(published_ids), paste(published_ids, collapse = ", ")))
    }, error = function(e) {
      log_msg(sprintf("Publication marker FAILED: %s", conditionMessage(e)), "ERROR")
      mark_phase_failed("Publication marker", conditionMessage(e))
    })
  } else if (!dry_run && length(processed_ids) > 0) {
    log_msg("Skipping etl_processed_games publication due to pipeline failures", "WARN")
  }

  # =========================================================================
  # Phase 7: Cold Storage Purge
  # =========================================================================

  if (!dry_run && isTRUE(pipeline_ok) && length(published_ids) > 0) {
    log_msg("--- Phase 7: Cold Storage Purge ---")
    tryCatch({
      t0 <- proc.time()
      cold_dir <- "exports/cold"

      # On CI the workspace is fresh, so exports/cold starts empty and
      # export_cold_table()'s merge has nothing to merge against -- the upload
      # below then REPLACES the release with only this run's games. Verified
      # 2026-09-19: the release held 3 games against 445 in the local archive,
      # and on 2026-09-20 games 404 and 406 existed ONLY in that release.
      # Seeding from the existing release first makes the export cumulative,
      # reusing export_cold_table()'s own key-based dedup instead of adding a
      # second merge path.
      if (nzchar(Sys.getenv("GITHUB_ACTIONS"))) {
        dir.create(cold_dir, recursive = TRUE, showWarnings = FALSE)
        already <- list.files(cold_dir, pattern = "[.]parquet$")
        if (length(already)) {
          # Never overwrite an archive that is already here: the release is the
          # smaller, per-run artifact, so clobbering a populated cold_dir with
          # it would DESTROY history. Downloading without --clobber also fails
          # on an existing file, so skip entirely and let export_cold_table()
          # merge into what is present.
          log_msg(sprintf(
            "  cold_dir already holds %d Parquet file(s); not seeding from the release",
            length(already)))
        } else {
          log_msg("  Seeding cold_dir from cold-storage/latest before export ...")
          # A failed seed must stop here, ahead of the export: the TRUNCATE below
          # would empty the hot tables, and the upload would replace the release
          # with this run's games alone. The hot rows stay, and the next run's
          # export rescues them (cold_export_scope).
          seed_listing <- suppressWarnings(system2(
            "gh",
            c("release", "view", "cold-storage/latest", "--json", "assets", "--jq", ".assets[].name"),
            stdout = TRUE, stderr = FALSE
          ))
          seed_list_exit <- attr(seed_listing, "status")
          if (is.null(seed_list_exit)) seed_list_exit <- 0L
          seed_assets <- grep("[.]parquet$", seed_listing, value = TRUE)
          seed_exit <- if (seed_list_exit == 0 && length(seed_assets)) {
            system(sprintf(
              "gh release download cold-storage/latest --dir %s",
              shQuote(cold_dir)
            ))
          } else 0L
          seeded <- list.files(cold_dir, pattern = "[.]parquet$")
          seed_problem <- cold_seed_problem(seed_list_exit, seed_assets, seed_exit, seeded)
          if (!is.null(seed_problem)) stop(seed_problem, call. = FALSE)
          if (length(seeded)) {
            log_msg(sprintf("  Seeded %d Parquet file(s) from the release", length(seeded)))
          } else {
            log_msg("  The release has no Parquet files; this export starts empty", "WARN")
          }
        }
      }

      purge_results <- run_cold_storage_purge(
        pg,
        SCHEMA,
        cold_dir,
        log_msg,
        game_ids = published_ids
      )

      # Upload to GH release on CI
      if (nzchar(Sys.getenv("GITHUB_ACTIONS"))) {
        log_msg("  Uploading Parquet files to GH release cold-storage/latest ...")
        parquet_files <- list.files(cold_dir, pattern = "\\.parquet$", full.names = TRUE)
        if (length(parquet_files)) {
          upload_cmd <- sprintf(
            'gh release upload cold-storage/latest %s --clobber',
            paste(shQuote(parquet_files), collapse = " ")
          )
          upload_exit <- system(upload_cmd)
          if (upload_exit == 0) {
            log_msg(sprintf("  Uploaded %d Parquet file(s) to cold-storage/latest", length(parquet_files)))
          } else {
            log_msg("  GH release upload failed (non-zero exit); Parquets saved locally", "WARN")
          }
        }
      }

      elapsed <- (proc.time() - t0)["elapsed"]
      log_msg(sprintf("Phase 7 complete in %.1fs", elapsed))
    }, error = function(e) {
      log_msg(sprintf("Phase 7 FAILED: %s", conditionMessage(e)), "ERROR")
      mark_phase_failed("Phase 7", conditionMessage(e))
    })
  } else if (!dry_run && !isTRUE(pipeline_ok)) {
    log_msg("Skipping Phase 7 (cold storage purge) due to pipeline failures")
  } else if (!dry_run) {
    log_msg("Skipping Phase 7 (cold storage purge): no new games processed")
  }

  # =========================================================================
  # Summary
  # =========================================================================

  overall_elapsed <- (proc.time() - overall_start)["elapsed"]
  log_msg(sprintf("â•â•â• ETL Full pipeline finished in %.1fs â•â•â•", overall_elapsed))
  log_msg(sprintf("Log saved to: %s", logger$log_file))

  run_success <- isTRUE(pipeline_ok) && length(unique(failed_base_ids)) == 0
  if (!dry_run && isTRUE(run_success) &&
      (length(published_ids) > 0 || length(processed_ids) == 0)) {
    tryCatch({
      set_last_success(pg, SCHEMA)
      log_msg("Recorded last_success timestamp in app_meta")
    }, error = function(e) {
      log_msg(sprintf("Failed to record last_success timestamp: %s", conditionMessage(e)), "WARN")
    })
  } else if (!dry_run && length(failed_base_ids) > 0 && length(published_ids) > 0) {
    log_msg(sprintf(
      "Skipped last_success update: partial run published game(s) %s but rolled back base game(s): %s",
      paste(unique(published_ids), collapse = ", "),
      paste(unique(failed_base_ids), collapse = ", ")
    ), "WARN")
  } else if (!dry_run && length(failed_base_ids) > 0 && !length(published_ids)) {
    log_msg(sprintf(
      "Skipped last_success update: no games published; rolled back base game(s): %s",
      paste(unique(failed_base_ids), collapse = ", ")
    ), "WARN")
  } else if (!dry_run) {
    reason <- if (length(phase_failures)) paste(phase_failures, collapse = " | ") else "unknown failure"
    log_msg(sprintf("Skipped last_success update due to failures: %s", reason), "WARN")
  }

  result <- list(
    game_ids             = if (dry_run) processed_ids else published_ids,
    base_loaded_game_ids = processed_ids,
    failed_game_ids      = unique(failed_base_ids),
    published_game_ids   = published_ids,
    phase_failures       = phase_failures,
    pipeline_ok          = isTRUE(pipeline_ok),
    success              = if (dry_run) isTRUE(pipeline_ok) else isTRUE(run_success),
    log_file             = logger$log_file,
    dry_run              = dry_run,
    ot_recovery_audit    = ot_recovery_audit
  )

  # The games this write run published or rolled back, for the workflow's
  # "Game N not loaded" issues: it closes the issue of a game that loaded.
  if (!dry_run) {
    tryCatch(record_run_games(published_ids, failed_base_ids, ETL_RUN_FILES_DIR),
      error = function(e) log_msg(sprintf("Could not record this run's games: %s", conditionMessage(e)), "WARN"))
    # A published game is loaded: the site stops listing it as not loaded.
    tryCatch(clear_unloaded_games(pg, SCHEMA, published_ids),
      error = function(e) log_msg(sprintf("Could not clear loaded games from etl_unloaded_games: %s", conditionMessage(e)), "WARN"))
  }

  # Generate a visual ETL + data-quality report after each write iteration.
  # Reporting failures are surfaced in the log but do not roll back completed ETL work.
  if (!dry_run) {
    report_result <- tryCatch({
      old_no_autorun <- Sys.getenv("DQ_NO_AUTORUN", unset = NA_character_)
      on.exit({
        if (is.na(old_no_autorun)) {
          Sys.unsetenv("DQ_NO_AUTORUN")
        } else {
          Sys.setenv(DQ_NO_AUTORUN = old_no_autorun)
        }
      }, add = TRUE)
      Sys.setenv(DQ_NO_AUTORUN = "true")
      source("etl/run_data_quality_report.R")
      source("etl/etl_run_report.R")

      dq_result <- run_data_quality_report(fail_on_error = FALSE, run_context = result)
      report_files <- write_etl_run_report(
        result,
        dq_result,
        overall_elapsed = as.numeric(overall_elapsed)
      )
      log_msg(sprintf("Visual ETL report written: %s", report_files$report_path))
      list(
        report_file = report_files$report_path,
        report_latest = report_files$latest_path,
        data_quality_export = dq_result$structured_path,
        data_quality_export_error = dq_result$structured_error,
        data_quality_status = dq_result$status,
        report_error = NA_character_
      )
    }, error = function(e) {
      log_msg(sprintf("Visual ETL report FAILED: %s", conditionMessage(e)), "ERROR")
      list(
        report_file = NA_character_,
        report_latest = NA_character_,
        data_quality_status = "REPORT_ERROR",
        report_error = conditionMessage(e)
      )
    })
    result <- c(result, report_result)
  }

  invisible(result)
}

