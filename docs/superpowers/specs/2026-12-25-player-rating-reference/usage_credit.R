S <- "C:/Users/ariel/AppData/Local/Temp/claude/s/538611230897/scratchpad/pir"
x <- readRDS(file.path(S, "checks2026.rds")); a <- x$act; fl <- x$floor; fl[] <- lapply(fl, function(v) if (is.numeric(v)) as.numeric(v) else v)
z <- readRDS(file.path(S, "usage_fit.rds")); ps <- z$ps
a$key <- paste(a$game_id, a$id); par <- a[match(paste(a$game_id, a$pid), a$key), ]
trip <- a$type == "freeThrow" & !is.na(par$type) & par$type == "foul" & par$ptype %in% c("personal", "unsportsmanlike")
first_ft <- trip & !duplicated(paste(a$game_id, a$pid, trip))
a$used <- (a$type == "shot") + (a$type == "turnover") + first_ft
u <- aggregate(used ~ game_id + player, a[!is.na(a$player) & a$used > 0, ], sum)
m <- merge(fl, setNames(u, c("game_id", "player_id", "used")), all.x = TRUE); m$used[is.na(m$used)] <- 0
m <- m[m$poss_on_floor > 0, ]
ubar <- sum(m$used) / sum(m$poss_on_floor); m$extra <- m$used - ubar * m$poss_on_floor
# calibrate: each team's top season-usage regular is worth 0.75 a game to his teammates
reg <- ps[ps$P >= 300, ]; reg <- reg[order(reg$off_id, -reg$ubar), ]; st <- reg[!duplicated(reg$off_id), ]
sm <- m[paste(m$player_id, m$team_id) %in% paste(st$player, st$off_id), ]
beta <- 0.75 / mean(sm$extra)
m$ucred <- beta * m$extra
cat(sprintf("league usage %.3f | stars' extra used poss per game %.2f | credit per extra used possession %.3f\n", ubar, mean(sm$extra), beta))
cat("credit per player-game: sd", round(sd(m$ucred), 2), " range", round(range(m$ucred), 2), " sum", round(sum(m$ucred), 6), "\n")
saveRDS(list(credit = m[, c("game_id", "team_id", "player_id", "used", "extra", "ucred")], beta = beta, ubar = ubar), file.path(S, "usage_credit.rds"))
