# The calculations the reports on financial statements share, on companies made
# up so that every expected figure can be worked out by hand. Run by
# tests/test_report_fundamentals.py with the templates directory as argument.
templates <- commandArgs(trailingOnly = TRUE)[1]
Sys.setenv(FINCOMMONS_PACKAGE = dirname(templates))
source(file.path(templates, "r-fundamentals.R"))

near <- function(a, b, tolerance = 1e-6) {
  ok <- length(a) == 1 && !is.na(a) && abs(a - b) <= tolerance
  if (!ok) stop("expected ", b, ", got ", paste(a, collapse = ", "),
                " in ", deparse(sys.call()), call. = FALSE)
}
holds <- function(x) if (!isTRUE(x)) stop("does not hold: ", deparse(sys.call()), call. = FALSE)

filings <- list(); facts <- list()
# A report on `year` with this year's figures and, where given, last year's.
report <- function(id, year, flow = c(), stock = c(), flow_before = c(), stock_before = c(),
                   per_share = c(), per_share_before = c(), shares = c(), shares_before = c(),
                   suffix = "", errors = 0L, unit = "EUR", times = 1) {
  end <- as.Date(paste0(year, "-12-31")); before <- as.Date(paste0(year - 1, "-12-31"))
  filing <- paste0(id, "-", year, suffix)
  filings[[length(filings) + 1]] <<- tibble(id = id, filing = filing, name = id, country = "AT",
    period_end = end, errors = errors, source = "esef", form = "annual", filed = end + 90, prefer = 0L)
  add <- function(x, from, to, u, f = times) if (length(x)) facts[[length(facts) + 1]] <<- tibble(
    id = id, filing = filing, concept = paste0("ifrs-full:", names(x)), prd_start = from, prd_end = to,
    unit = u, value = unname(x) * f, source = "esef")
  add(flow, before + 1, end, unit); add(stock, as.Date(NA), end, unit)
  add(flow_before, as.Date(paste0(year - 1, "-01-01")), before, unit); add(stock_before, as.Date(NA), before, unit)
  add(per_share, before + 1, end, paste0(unit, "/shares"), 1)
  add(per_share_before, as.Date(paste0(year - 1, "-01-01")), before, paste0(unit, "/shares"), 1)
  add(shares, before + 1, end, "shares", 1)
  add(shares_before, as.Date(paste0(year - 1, "-01-01")), before, "shares", 1)
}
m <- 1e6
flow <- function(k) c(Revenue = 1000, ProfitLossFromOperatingActivities = 100, FinanceCosts = 20,
  ProfitLossBeforeTax = 80, IncomeTaxExpenseContinuingOperations = 20, ProfitLoss = 60,
  ProfitLossAttributableToOwnersOfParent = 60, CashFlowsFromUsedInOperatingActivities = 120,
  DepreciationAndAmortisationExpense = 50, PurchaseOfPropertyPlantAndEquipmentClassifiedAsInvestingActivities = 40,
  PaymentsOfLeaseLiabilitiesClassifiedAsFinancingActivities = 10) * k * m
stock <- function(k) c(Assets = 1000, Equity = 400, EquityAttributableToOwnersOfParent = 400,
  CurrentAssets = 300, CurrentLiabilities = 200, CashAndCashEquivalents = 50,
  LongtermBorrowings = 200, CurrentBorrowingsAndCurrentPortionOfNoncurrentBorrowings = 100) * k * m

# Steady: grows by a tenth a year. Its shares are split two for one in 2024,
# and the report of that year restates the year before.
report("STEADY", 2022, flow(1), stock(1), per_share = c(DilutedEarningsLossPerShare = 6), shares = c(AdjustedWeightedAverageShares = 10 * m))
report("STEADY", 2023, flow(1.1), stock(1.1), flow(1), stock(1), c(DilutedEarningsLossPerShare = 6.6), c(DilutedEarningsLossPerShare = 6), c(AdjustedWeightedAverageShares = 10 * m), c(AdjustedWeightedAverageShares = 10 * m))
report("STEADY", 2024, flow(1.21), stock(1.21), flow(1.1), stock(1.1), c(DilutedEarningsLossPerShare = 3.63), c(DilutedEarningsLossPerShare = 3.3), c(AdjustedWeightedAverageShares = 20 * m), c(AdjustedWeightedAverageShares = 20 * m))
# The same report again, a thousand times too small and with fewer errors.
report("STEADY", 2024, flow(1.21), stock(1.21), suffix = "-copy", errors = -1L, times = 1e-3)

# Silent: pays interest and tags no borrowings.
drop <- c("LongtermBorrowings", "CurrentBorrowingsAndCurrentPortionOfNoncurrentBorrowings")
quiet <- function(k) { x <- stock(k); x[!names(x) %in% drop] }
report("SILENT", 2023, flow(1), quiet(1)); report("SILENT", 2024, flow(1), quiet(1), flow(1), quiet(1))

# Under water: liabilities above assets, a loss, and last year's profit
# changed by the next report.
under <- function(k) { x <- stock(k); x[c("Equity", "EquityAttributableToOwnersOfParent")] <- -100 * m; x }
loss <- flow(1); loss[c("ProfitLoss", "ProfitLossAttributableToOwnersOfParent")] <- -30 * m
again <- loss; again[c("ProfitLoss", "ProfitLossAttributableToOwnersOfParent")] <- -60 * m
report("UNDER", 2023, loss, under(1)); report("UNDER", 2024, loss, under(1), again, under(1))

# Lender: tags its interest income in two parts, and the result of the year as
# the equity of the owners.
lender <- c(InterestRevenueCalculatedUsingEffectiveInterestMethod = 90, InterestIncomeOnFinancialAssetsDesignatedAtFairValueThroughProfitOrLoss = 10,
  InterestExpense = 60, FeeAndCommissionIncome = 20, ProfitLoss = 12, ProfitLossAttributableToOwnersOfParent = 12) * m
balance <- c(Assets = 2000, Equity = 120, EquityAttributableToOwnersOfParent = 12, LoansAndAdvancesToCustomers = 1000, DepositsFromCustomers = 1200) * m
report("LENDER", 2023, lender, balance); report("LENDER", 2024, lender, balance, lender, balance)

# Late: its own report of 2023 tags no investment and the next one states it.
# Later: the same, but the next report disagrees on the operating cash flow.
no_capex <- function(k) { x <- flow(k); x[!startsWith(names(x), "Purchase")] }
report("LATE", 2023, no_capex(1), stock(1)); report("LATE", 2024, flow(1), stock(1), flow(1), stock(1))
report("LATER", 2023, no_capex(1), stock(1)); report("LATER", 2024, flow(1), stock(1), flow(2), stock(1))

# Bare: tags no total assets, so its currency is told from its other figures.
bare <- stock(1); bare <- bare[names(bare) != "Assets"]
report("BARE", 2024, flow(1), bare)

raw <- list(filings = bind_rows(filings), facts = bind_rows(facts), catalogue = fundamentals_catalogue())
panel <- fundamentals_flag(fundamentals_derive(fundamentals_annual(raw)))
at <- function(who, year, key) panel[[key]][panel$id == who & panel$fy == year]

# The copy on the right scale is read, whatever its errors.
near(at("STEADY", 2024, "revenue"), 1210 * m)
holds(!any(panel$scale_off))

near(at("STEADY", 2024, "ebitda"), 1.21 * 150 * m)
near(at("STEADY", 2024, "debt"), 1.21 * 300 * m)
near(at("STEADY", 2024, "net_debt"), 1.21 * 250 * m)
holds(at("STEADY", 2024, "debt_basis") == "borrowings")
near(at("STEADY", 2024, "free_cash_flow"), 1.21 * 70 * m)
near(at("STEADY", 2024, "revenue_growth"), 10)
near(at("STEADY", 2024, "net_debt_to_ebitda"), 250 / 150)
near(at("STEADY", 2024, "interest_cover"), 5)
# After a quarter of tax, on the average of 650 at the start and the end.
near(at("STEADY", 2024, "roic"), 100 * (1.21 * 75) / ((1.1 + 1.21) / 2 * 650))
near(at("STEADY", 2024, "roe"), 100 * (1.21 * 60) / ((1.1 + 1.21) / 2 * 400))
# The first year has none before it to average with.
holds(is.na(at("STEADY", 2022, "roe")))

# A split is no dilution, and a year's earnings per share are put on it.
near(at("STEADY", 2023, "eps_adj"), 3.3)
near(at("STEADY", 2022, "eps_adj"), 3)
near(at("STEADY", 2024, "share_change"), 0)

# Debt that was not found is not nil.
holds(at("SILENT", 2024, "debt_basis") == "not found")
holds(is.na(at("SILENT", 2024, "net_debt")))
holds(is.na(at("SILENT", 2024, "sign_leverage")))

holds(at("BARE", 2024, "currency") == "EUR")
holds(at("BARE", 2024, "debt_basis") == "borrowings")

holds(at("LENDER", 2024, "kind") == "bank")
near(at("LENDER", 2024, "net_interest_income"), 40 * m)
near(at("LENDER", 2024, "roe"), 10)

near(at("LATE", 2023, "capex"), 40 * m)
holds(at("LATE", 2023, "capex_from_later")); holds(!at("LATE", 2024, "capex_from_later"))
holds(is.na(at("LATER", 2023, "capex"))); holds(!at("LATER", 2023, "capex_from_later"))

# A loss on negative equity is no return.
holds(is.na(at("UNDER", 2024, "roe")))
holds(isTRUE(at("UNDER", 2024, "sign_equity")))
holds(isTRUE(at("UNDER", 2024, "sign_loss")))
r <- fundamentals_restatements(panel) %>% filter(id == "UNDER", key == "profit")
near(nrow(r), 1); near(r$value, -30 * m); near(r$restated, -60 * m)
holds(isTRUE(at("UNDER", 2024, "sign_restated")))
holds(isFALSE(at("STEADY", 2024, "sign_restated")))
# What could not be tested is not counted as clear.
holds(all(panel$signs_tested < nrow(fundamentals_signs())))

# Standing: twelve companies, the strongest last; net cash is the best debt.
many <- panel[rep(which(panel$id == "STEADY" & panel$fy == 2024), 12), ]
many$id <- sprintf("C%02d", 1:12); many$ebit_margin <- 1:12
many$net_debt_to_ebitda <- 12:1; many$net_cash <- FALSE
many$net_cash[1] <- TRUE; many$net_debt_to_ebitda[1] <- NA
s <- fundamentals_strength(many)
near(s$strength[s$key == "ebit_margin" & s$id == "C12"], 100 * 11.5 / 12)
near(s$strength[s$key == "net_debt_to_ebitda" & s$id == "C01"], 100 * 11.5 / 12)
holds(is.na(percentile_in(5, 1:9)))
near(percentile_in(5, 1:10), 45)

# Every indicator and every sign of the dictionaries is a column of the panel.
holds(all(fundamentals_indicators()$key %in% names(panel)))
holds(all(paste0("sign_", fundamentals_signs()$sign) %in% names(panel)))
cat("fundamentals hold
")
