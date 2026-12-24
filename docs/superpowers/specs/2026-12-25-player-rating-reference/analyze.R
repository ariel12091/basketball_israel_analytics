S <- "C:/Users/ariel/AppData/Local/Temp/claude/s/538611230897/scratchpad/pir"
d <- readRDS(file.path(S, Sys.getenv("SEASON_RDS", "season2026.rds")))
P <- d$plays; B <- d$pir; G <- d$games
B[] <- lapply(B, function(x) if (is.numeric(x)) as.numeric(x) else x)
pl <- P[!is.na(P$player_id) & P$line == "player", ]
pl_all <- pl   # live WPA keeps every credit
if (Sys.getenv("DROP_DEF") == "1") pl <- pl[!grepl("^opponent ", pl$kind), ]   # no defensive share

# leverage normalised so the |points|-weighted mean weight is 1 (scale kept)
wnorm <- function(s) { w <- pl$lev^s; w / (sum(abs(pl$pts) * w, na.rm = TRUE) / sum(abs(pl$pts), na.rm = TRUE)) }
pl$c50 <- pl$pts * wnorm(0.5); pl$c100 <- pl$pts * wnorm(1)
pg <- aggregate(cbind(A = pts, C50 = c50, C100 = c100) ~ game_id + player_id, pl, sum)
pg <- merge(pg, aggregate(cbind(WPA = 100 * wpa) ~ game_id + player_id, pl_all, sum), by = c("game_id", "player_id"), all = TRUE)
for (k in c("A", "C50", "C100", "WPA")) pg[[k]][is.na(pg[[k]])] <- 0
B$PIR <- with(B, pts + reb + ast + stl + blk + fd - miss_fg - miss_ft - tov - blka - pf)
pg <- merge(pg, B[, c("game_id", "player_id", "PIR", "pts", "reb", "ast", "stl", "blk", "tov", "fga", "miss_fg", "fta", "miss_ft")],
            by = c("game_id", "player_id"), all = TRUE)
for (k in c("A", "C50", "C100", "WPA", "PIR", "pts", "reb", "ast", "stl", "blk", "tov", "fga", "miss_fg", "fta", "miss_ft")) pg[[k]][is.na(pg[[k]])] <- 0
pg <- merge(pg, unique(d$roster[, c("game_id", "player_id", "team_id")]), by = c("game_id", "player_id"), all.x = TRUE)
pg <- merge(pg, d$names[, c("team_id", "player_id", "player_name")], by = c("team_id", "player_id"), all.x = TRUE)
tn <- aggregate(team_name ~ team_id, d$names, function(x) x[1])
pg$player_name[is.na(pg$player_name)] <- paste0("#", pg$player_id[is.na(pg$player_name)])
pg <- pg[!is.na(pg$team_id), ]
# centring: subtract the league average per possession on the floor, so 0 = average
if (Sys.getenv("CENTRE") == "1") {
  fl <- readRDS(file.path(S, "checks2026.rds"))$floor; fl[] <- lapply(fl, function(v) if (is.numeric(v)) as.numeric(v) else v)
  pg <- merge(pg, setNames(fl[, c("game_id", "team_id", "player_id", "poss_on_floor")], c("game_id", "team_id", "player_id", "poss_c")),
              by = c("game_id", "team_id", "player_id"), all.x = TRUE)
  pg$poss_c[is.na(pg$poss_c)] <- 0
  centre_k <- sapply(c("A", "C50", "C100"), function(k) sum(pg[[k]]) / sum(pg$poss_c))
  for (k in names(centre_k)) pg[[k]] <- pg[[k]] - centre_k[[k]] * pg$poss_c
  cat("centre per possession:", round(centre_k, 4), "\n")
  pg$poss_c <- NULL
} else centre_k <- NULL
if (Sys.getenv("USAGE") == "1") {
  uc <- readRDS(file.path(S, "usage_credit.rds"))$credit
  pg <- merge(pg, uc[, c("game_id", "team_id", "player_id", "ucred")], by = c("game_id", "team_id", "player_id"), all.x = TRUE)
  pg$ucred[is.na(pg$ucred)] <- 0
  for (k in c("A", "C50", "C100")) pg[[k]] <- pg[[k]] + pg$ucred
  cat("usage credit added: sd", round(sd(pg$ucred), 2), "\n"); pg$ucred <- NULL
}

# games: score from play-by-play, winner, the winner's lowest win chance
sc <- aggregate(pts ~ game_id + team_id, pg, sum)
gi <- do.call(rbind, lapply(split(sc, sc$game_id), function(x) {
  x <- x[order(-x$pts), ]; if (nrow(x) != 2) return(NULL)
  data.frame(game_id = x$game_id[1], w = x$team_id[1], l = x$team_id[2], wp = x$pts[1], lp = x$pts[2]) }))
low <- sapply(gi$game_id, function(g) { p <- P[P$game_id == g, ]; p <- p[order(p$seq), ]
  w <- gi$w[gi$game_id == g]; min(0.5 + cumsum(ifelse(p$team_id == w, p$wpa, 0))) })
gi$low <- low; gi$margin <- gi$wp - gi$lp
gi <- merge(gi, G, by = "game_id")
nm <- function(id) tn$team_name[match(id, tn$team_id)]

top1 <- function(k) { x <- pg[order(pg$game_id, -pg[[k]]), ]; x[!duplicated(x$game_id), c("game_id", "player_id")] }
agree <- function(a, b) { x <- merge(top1(a), top1(b), by = "game_id"); mean(x$player_id.x == x$player_id.y) }
ag <- data.frame(pair = c("PIR vs A", "A vs C half", "A vs C full", "C half vs C full", "C full vs WPA", "A vs WPA", "PIR vs WPA"),
  v = c(agree("PIR", "A"), agree("A", "C50"), agree("A", "C100"), agree("C50", "C100"), agree("C100", "WPA"), agree("A", "WPA"), agree("PIR", "WPA")))
winner_share <- sapply(c("PIR", "A", "C50", "C100", "WPA"), function(k) { t <- top1(k); t <- merge(t, pg[, c("game_id", "player_id", "team_id")]); t <- merge(t, gi[, c("game_id", "w")]); mean(t$team_id == t$w) })

# stability: first half of each player's games vs second half (per game averages)
pg <- merge(pg, G[, c("game_id", "game_date")], by = "game_id")
half <- cut(as.numeric(pg$game_date), quantile(as.numeric(G$game_date), c(0, .5, 1)), include.lowest = TRUE, labels = c("h1", "h2"))
pg$half <- half
stab <- sapply(c("PIR", "A", "C50", "C100", "WPA"), function(k) {
  a <- aggregate(pg[[k]], list(p = pg$player_id, t = pg$team_id, h = pg$half), mean)
  n <- aggregate(pg[[k]], list(p = pg$player_id, t = pg$team_id, h = pg$half), length)
  a <- a[n$x >= 8, ]; w <- reshape(a, idvar = c("p", "t"), timevar = "h", direction = "wide"); w <- w[complete.cases(w), ]
  c(r = cor(w$x.h1, w$x.h2), n = nrow(w)) })

# season tables
gp <- aggregate(cbind(g = 1, PIR, A, C50, C100, WPA) ~ player_id + team_id + player_name, pg, sum)
MING <- 15
gp <- gp[gp$g >= MING, ]
for (k in c("PIR", "A", "C50", "C100", "WPA")) gp[[paste0(k, "_pg")]] <- gp[[k]] / gp$g
cors <- round(cor(gp[, c("PIR_pg", "A_pg", "C50_pg", "C100_pg", "WPA_pg")]), 2)

# game picks: 4 close, 3 blowouts, 3 comebacks, 2 where A and C full disagree most
set.seed(1)
t1a <- top1("A"); t1c <- top1("C100"); dis <- merge(t1a, t1c, by = "game_id"); dis <- dis$game_id[dis$player_id.x != dis$player_id.y]
close <- gi[abs(gi$margin) <= 3, ]; close <- close[order(close$margin, -close$low), ][1:4, "game_id"]
blow <- gi[order(-gi$margin), ][1:3, "game_id"]
comeb <- gi[order(gi$low), ][1:3, "game_id"]
rest <- setdiff(dis, c(close, blow, comeb)); dg <- gi[gi$game_id %in% rest, ]; dg <- dg[order(-abs(dg$margin)), ]
picks <- unique(c(close, blow, comeb, head(dg$game_id[dg$margin <= 12], 1), head(dg$game_id[dg$margin > 12], 1)))
label <- c(setNames(rep("Close", 4), close), setNames(rep("Blowout", 3), blow), setNames(rep("Comeback", 3), comeb))

# rounds: three regular-season rounds spread over the season
gns <- sort(unique(G$gn[G$game_type == 5 & !is.na(G$gn)])); rounds <- gns[round(quantile(seq_along(gns), c(.25, .6, .95)))]

saveRDS(list(centre_k = centre_k, pg = pg, gi = gi, ag = ag, winner_share = winner_share, stab = stab, gp = gp, cors = cors, picks = picks,
             label = label, rounds = rounds, tn = tn, ming = MING, ngames = nrow(gi)), file.path(S, "results.rds"))
cat("games", nrow(gi), "\n"); print(ag); print(round(winner_share, 2)); print(round(stab, 2)); print(cors)
cat("picks", picks, "\nrounds", rounds, "\n")
