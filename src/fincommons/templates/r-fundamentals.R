# ---------------------------------------------------------------------------
# r-fundamentals.R
#
# From the tagged facts of financial reports to figures that can be compared:
# one row per company and financial year, with the lines of the statements, the
# indicators derived from them, and a note on what each rests on. The reports
# of the esef and sec modules source this script, so that a figure is worked
# out in one place and the same way in every report.
#
# Three rules hold throughout.
#
#   A figure that is not tagged is missing, never nil. A company whose debt
#   cannot be found has no net debt here, not a net debt of minus its cash.
#   Where only part of a figure can be found, `debt_basis` and its companions
#   say which part.
#
#   A ratio with a denominator of nil or less has no meaning and is missing.
#   A return on negative equity is not a high return.
#
#   A flow is set against the average of the balances at the start and the end
#   of its year, and only where the year before is held and is a year.
#
# Usage
#   source("r-fundamentals.R")
#   raw   <- fundamentals_read("paths.yaml", c("esef", "sec"))
#   panel <- fundamentals_derive(fundamentals_annual(raw))
#
# Provides
#   fundamentals_catalogue()    which concept a line is read from, best first
#   fundamentals_read()         the facts and the filings the lines need
#   fundamentals_annual()       one row per company and year, lines as filed
#   fundamentals_derive()       the same with the indicators
#   fundamentals_indicators()   the dictionary of the indicators
#   fundamentals_restatements() what a later report changed
#   fundamentals_quarters()     quarters and trailing twelve months (sec)
#   fundamentals_flag()         the panel with its warning signs
#   fundamentals_signs()        the dictionary of the warning signs
#   fundamentals_unique()       one report of a company that files in two places
#   fundamentals_strength()     the place of each company on each indicator
#   fundamentals_groups()       the average of that by group of indicators
# ---------------------------------------------------------------------------

suppressPackageStartupMessages({
  library(dplyr)
  library(tidyr)
})

# A file of the package: beside the template first, then in the package.
fundamentals_file <- function(name, folder = "data") {
  here <- c(name, file.path("..", "..", "..", folder, name),
            file.path("..", folder, name),
            file.path(Sys.getenv("FINCOMMONS_PACKAGE"), folder, name))
  here <- here[file.exists(here)]
  if (length(here) == 0) stop("The file ", name, " is neither beside this ",
                              "template nor in the package.")
  here[1]
}

fundamentals_catalogue <- function(path = fundamentals_file("financialreport_fundamentals.csv")) {
  utils::read.csv(path, stringsAsFactors = FALSE) %>% as_tibble()
}

# -- Reading ----------------------------------------------------------------

silver_path <- function(config, source) {
  path <- yaml::read_yaml(config)[[source]][["silver"]]
  if (is.list(path)) path <- path[["path"]]
  if (is.null(path)) return(NULL)
  for (table in c("filings", "facts")) {
    if (dir.exists(file.path(path, table, "_delta_log"))) {
      stop("The ", table, " table of the ", source, " module is a Delta ",
           "table, which this report does not read. Write the Silver layer ",
           "as parquet.")
    }
  }
  if (!dir.exists(file.path(path, "facts"))) return(NULL)
  path
}

# The facts of the lines of the catalogue and the filings they come from, for
# the companies in `ids` (LEIs, or CIKs of ten digits) or for every company.
fundamentals_read <- function(config, sources = c("esef", "sec"), ids = NULL,
                              catalogue = fundamentals_catalogue()) {
  wanted <- unique(catalogue$concept)
  filings <- list()
  facts <- list()
  for (source in sources) {
    path <- silver_path(config, source)
    if (is.null(path)) next
    key <- if (source == "esef") "lei" else "cik"
    f <- arrow::open_dataset(file.path(path, "filings"))
    x <- arrow::open_dataset(file.path(path, "facts"))
    if (!is.null(ids)) {
      f <- f %>% filter(.data[[key]] %in% ids)
      x <- x %>% filter(.data[[key]] %in% ids)
    }
    if (source == "esef") {
      filings[[source]] <- f %>%
        select(id = lei, filing, name, country, period_end, lang, errors, processed) %>%
        collect() %>%
        mutate(source = "esef", form = "annual", filed = as.Date(processed),
               prefer = if_else(coalesce(lang, "") == "en", 0L, 1L),
               errors = coalesce(errors, 0L)) %>%
        select(-lang, -processed)
      facts[[source]] <- x %>%
        filter(concept %in% wanted, is.na(dimensions), !is.na(value)) %>%
        select(id = lei, filing, concept, prd_start, prd_end, unit, value) %>%
        collect() %>% mutate(source = "esef")
    } else {
      filings[[source]] <- f %>%
        select(id = cik, filing, name, form, filed, period_end) %>%
        collect() %>%
        mutate(source = "sec", country = "US", prefer = 0L, errors = 0L)
      facts[[source]] <- x %>%
        filter(concept %in% wanted, !is.na(value)) %>%
        select(id = cik, filing, concept, prd_start, prd_end, unit, value) %>%
        collect() %>% mutate(source = "sec")
    }
  }
  if (length(facts) == 0) stop("The lake holds none of the sources ",
                               paste(sources, collapse = ", "), ".")
  list(filings = bind_rows(filings),
       facts = bind_rows(facts) %>%
         mutate(unit = sub("^iso4217:", "", unit, ignore.case = TRUE)),
       catalogue = catalogue)
}

annual_forms <- c("annual", "10-K", "10-KT", "20-F", "40-F")

# One filing per company and period end: one with facts, on the scale of the
# company's other reports, in English where there is a choice, with the fewest
# errors, and the first filed. For ESEF the last processed is taken, which is
# the corrected copy of a report.
fundamentals_filings <- function(raw) {
  # A report tagged in thousands where it says units has total assets a
  # thousandth of those in the company's other reports. Where the same report
  # was filed twice, the copy on the usual scale is the one to read.
  scale_of <- raw$facts %>%
    filter(concept %in% c("ifrs-full:Assets", "us-gaap:Assets"), value > 0) %>%
    group_by(id) %>% mutate(usual = median(log10(value))) %>%
    group_by(filing) %>%
    summarise(off_scale = median(abs(log10(value) - usual)) > 2, .groups = "drop")
  # The Commission's index names the wrong period end for a few reports, and a
  # year goes missing for it. The last full year a report states the cash flows
  # and the profit of is the year it is on.
  flows <- raw$facts %>%
    filter(source == "sec", !is.na(prd_start),
           as.numeric(prd_end - prd_start) %in% 349:379,
           sub(".*:", "", concept) %in% c("NetCashProvidedByUsedInOperatingActivities",
             "NetIncomeLoss", "ProfitLoss", "CashFlowsFromUsedInOperatingActivities")) %>%
    group_by(filing) %>% summarise(flow_end = max(prd_end), .groups = "drop")
  raw$filings %>%
    filter(form %in% annual_forms, filing %in% unique(raw$facts$filing)) %>%
    left_join(flows, by = "filing") %>%
    mutate(period_end = if_else(!is.na(flow_end) &
        (is.na(period_end) | abs(as.numeric(flow_end - period_end)) > 10),
        flow_end, period_end)) %>%
    filter(!is.na(period_end)) %>%
    select(-flow_end) %>%
    left_join(scale_of, by = "filing") %>%
    arrange(id, period_end, coalesce(off_scale, FALSE), prefer, errors,
            if_else(source == "esef", -as.numeric(filed), as.numeric(filed)),
            filing) %>%
    distinct(id, period_end, .keep_all = TRUE)
}

# -- One row per company and year --------------------------------------------

# A financial year is 350 to 380 days, which takes in the years of 52 and 53
# weeks. The figures of a year are those its own report states. Where no
# report of the year is held, the comparative figures of the next report stand
# in and `from_comparative` says so: the first year of a record is often known
# only from there, and without it no growth and no average can be formed.
fundamentals_annual <- function(raw) {
  chosen <- fundamentals_filings(raw)
  is_year <- function(a, b) {
    days <- as.numeric(b - a) + 1
    is.na(a) | (days >= 350 & days <= 380)
  }
  x <- raw$facts %>%
    inner_join(chosen %>% select(filing, period_end, form), by = "filing",
               relationship = "many-to-one") %>%
    filter(is_year(prd_start, prd_end)) %>%
    mutate(behind = as.numeric(period_end - prd_end),
           lag = case_when(abs(behind) <= 10 ~ 0L,
                           behind >= 350 & behind <= 380 ~ 1L,
                           behind >= 715 & behind <= 745 ~ 2L,
                           TRUE ~ NA_integer_)) %>%
    filter(!is.na(lag))

  # The currency of a report is the unit of its total assets, or of most of its
  # figures where it tags none. A figure in another currency, which some
  # reports give for convenience, is left out.
  currency <- x %>%
    filter(lag == 0L, grepl("^[A-Z]{3}$", unit)) %>%
    count(filing, of_assets = concept %in% c("ifrs-full:Assets", "us-gaap:Assets"), unit) %>%
    arrange(filing, desc(of_assets), desc(n)) %>% group_by(filing) %>%
    slice_head(n = 1) %>% ungroup() %>%
    select(filing, currency = unit)
  x <- x %>%
    left_join(currency, by = "filing") %>%
    filter(!grepl("^[A-Z]{3}$", unit) | is.na(currency) | unit == currency,
           !grepl("^[A-Z]{3}[/-]", unit) | is.na(currency) |
             substr(unit, 1, 3) == currency)

  # One value per concept and year of a filing. A figure tagged twice is the
  # same figure rounded differently, and the one with more digits wins.
  digits <- function(v) nchar(sub("0+$", "", sub("\\.", "",
    format(abs(v), scientific = FALSE, trim = TRUE, digits = 15))))
  x <- x %>%
    distinct(source, id, filing, period_end, lag, concept, unit, value, behind) %>%
    add_count(filing, lag, concept, name = "times")
  twice <- x %>% filter(times > 1) %>%
    mutate(places = digits(value)) %>%
    arrange(filing, lag, concept, abs(behind - 365 * lag), desc(places),
            desc(abs(value))) %>%
    distinct(filing, lag, concept, .keep_all = TRUE) %>%
    select(-places)
  x <- bind_rows(x %>% filter(times == 1), twice) %>% select(-times)

  own <- x %>% filter(lag == 0L)
  next_report <- x %>% filter(lag == 1L)

  # The years a company has: those it filed for, and the one before the first
  # filing or before a gap, known from the comparatives alone.
  pick <- function(d) {
    d %>%
      inner_join(raw$catalogue %>% select(key, concept, priority),
                 by = "concept", relationship = "many-to-many") %>%
      arrange(priority) %>%
      distinct(id, filing, key, .keep_all = TRUE)
  }
  own_long <- pick(own) %>%
    transmute(source, id, period_end, filing, key, value, concept,
              from_comparative = FALSE)
  comp_long <- pick(next_report) %>%
    transmute(source, id, period_end = period_end - behind, filing, key, value,
              concept, from_comparative = TRUE)
  held <- own_long %>% distinct(id, held = period_end)
  comp_only <- comp_long %>%
    distinct(id, period_end) %>%
    left_join(held, by = "id", relationship = "many-to-many") %>%
    group_by(id, period_end) %>%
    summarise(covered = any(abs(as.numeric(period_end - held)) <= 20, na.rm = TRUE),
              .groups = "drop") %>%
    filter(!covered)
  comp_only <- comp_long %>% semi_join(comp_only, by = c("id", "period_end")) %>%
    # Flows and balances of one comparative year end on the same day.
    group_by(id, filing) %>% mutate(period_end = max(period_end)) %>% ungroup() %>%
    distinct(id, period_end, key, .keep_all = TRUE)

  # The report before last is read for one purpose: a share split shows there
  # where the report between the two is not held.
  comp_two <- pick(x %>% filter(lag == 2L)) %>%
    transmute(source, id, period_end = period_end - behind, filing, key, value,
              concept, from_comparative = TRUE)

  long <- bind_rows(own_long, comp_only)
  # Which taxonomy the lines of a report were read from: a foreign company may
  # report to the Commission under IFRS.
  framework <- long %>% group_by(id, period_end) %>%
    summarise(framework = if (mean(startsWith(concept, "ifrs-full:")) > 0.5) "IFRS" else "US-GAAP",
              .groups = "drop")
  wide <- long %>%
    select(source, id, period_end, filing, from_comparative, key, value) %>%
    pivot_wider(names_from = key, values_from = value)
  for (key in setdiff(unique(raw$catalogue$key), names(wide))) wide[[key]] <- NA_real_

  names_of <- raw$filings %>% filter(!is.na(name)) %>%
    arrange(id, desc(period_end)) %>% distinct(id, .keep_all = TRUE) %>%
    select(id, name)
  countries <- chosen %>% arrange(id, desc(period_end)) %>%
    distinct(id, .keep_all = TRUE) %>% select(id, country)
  wide <- wide %>%
    left_join(currency, by = "filing") %>%
    left_join(framework, by = c("id", "period_end")) %>%
    left_join(names_of, by = "id") %>%
    left_join(countries, by = "id") %>%
    arrange(id, period_end)

  # A report tagged in thousands where it says units is a thousand times off,
  # and adds up all the same. It shows against the comparative the next
  # report gives for the same balance. Which of the two is wrong is not
  # settled here: the year is named, and a comparison leaves it out.
  assets_own <- own_long %>% filter(key == "assets") %>%
    select(id, period_end, own = value)
  assets_next <- comp_long %>% filter(key == "assets") %>%
    transmute(id, near = period_end, later = value, later_end = NA)
  scale_off <- assets_own %>%
    inner_join(assets_next, by = "id", relationship = "many-to-many") %>%
    filter(abs(as.numeric(period_end - near)) <= 10, own > 0, later > 0,
           abs(abs(log10(own / later)) - 3) < 0.05) %>%
    distinct(id, period_end) %>% mutate(scale_off = TRUE)
  wide <- wide %>% left_join(scale_off, by = c("id", "period_end")) %>%
    mutate(scale_off = coalesce(scale_off, FALSE))

  # Investment is the one line filled from a later report. A year whose own
  # report tags none has no free cash flow, while the next report often states
  # it as a comparative under a tag that is known. It is taken only where the
  # two reports share the currency and all but agree on the operating cash flow
  # of the year, and `capex_from_later` names the years.
  parts <- c("capex_combined", "capex_ppe", "capex_intangibles")
  later <- bind_rows(comp_long %>% mutate(back = 1L), comp_two %>% mutate(back = 2L)) %>%
    filter(key %in% c(parts, "operating_cash_flow")) %>%
    left_join(currency %>% rename(later_currency = currency), by = "filing") %>%
    select(id, near = period_end, later_filing = filing, back, later_currency, key, value) %>%
    pivot_wider(names_from = key, values_from = value, names_prefix = "later_")
  for (key in setdiff(paste0("later_", c(parts, "operating_cash_flow")), names(later))) later[[key]] <- NA_real_
  later <- later %>% filter(if_any(all_of(paste0("later_", parts)), ~ !is.na(.x)))
  fill <- wide %>%
    filter(if_all(all_of(parts), is.na), !is.na(operating_cash_flow), !scale_off) %>%
    select(id, period_end, currency, operating_cash_flow) %>%
    inner_join(later, by = "id", relationship = "many-to-many") %>%
    filter(abs(as.numeric(period_end - near)) <= 10, currency == later_currency,
           abs(later_operating_cash_flow - operating_cash_flow) <= 0.1 * abs(operating_cash_flow)) %>%
    arrange(id, period_end, back) %>%
    distinct(id, period_end, .keep_all = TRUE) %>%
    select(id, period_end, all_of(paste0("later_", parts))) %>%
    mutate(capex_from_later = TRUE)
  wide <- wide %>% left_join(fill, by = c("id", "period_end")) %>%
    mutate(capex_from_later = coalesce(capex_from_later, FALSE))
  for (key in parts) wide[[key]] <- coalesce(wide[[key]], wide[[paste0("later_", key)]])
  wide <- wide %>% select(-all_of(paste0("later_", parts)))

  attr(wide, "long") <- long
  attr(wide, "comparatives") <- comp_long
  attr(wide, "two_back") <- comp_two
  wide
}

# What the next report states differently for the same line of the same year,
# read from the same concept.
fundamentals_restatements <- function(annual, threshold = 0.005) {
  own <- attr(annual, "long") %>% filter(!from_comparative)
  later <- attr(annual, "comparatives")
  own %>%
    inner_join(later %>% select(id, key, concept, near = period_end,
                                restated = value, later_filing = filing),
               by = c("id", "key", "concept"), relationship = "many-to-many") %>%
    filter(abs(as.numeric(period_end - near)) <= 10, value != 0) %>%
    mutate(change = restated / value - 1) %>%
    filter(abs(change) > threshold) %>%
    select(source, id, period_end, key, concept, value, restated, change)
}

# -- Deriving ------------------------------------------------------------------

# A sum over what is there, missing where nothing is.
sum_known <- function(...) {
  m <- cbind(...)
  ifelse(rowSums(!is.na(m)) == 0, NA_real_, rowSums(m, na.rm = TRUE))
}
ratio <- function(a, b) ifelse(!is.na(b) & b > 0, a / b, NA_real_)

# What a company is, read from the lines only such a company presents, since
# neither source carries an industry. A company is one thing for all its
# years: the kind most of its latest three years show. Where a report tags
# hardly any line, the name settles whether it is a bank.
company_kind <- function(w) {
  seen <- function(x) !is.na(x) & x != 0
  bank_lines <- seen(w$deposits_customers) + seen(w$loans_customers) +
    seen(w$loans_banks) + seen(w$deposits_banks) + seen(w$central_bank_cash) +
    seen(w$net_interest_income) + (seen(w$fee_income) | seen(w$net_fee_income)) +
    (seen(w$interest_income) | seen(w$interest_income_effective)) + seen(w$credit_losses)
  trades <- seen(w$inventories) | seen(w$cost_of_sales) |
    (seen(w$current_assets) & seen(w$current_liabilities))
  named_bank <- grepl("\\bban(k|ca|co|que|cario|ka)\\b|bank\\b|sparkasse|kredit|credit",
                      w$name, ignore.case = TRUE)
  yearly <- case_when(
    seen(w$insurance_liabilities) & w$insurance_liabilities > 0.1 * w$assets &
      coalesce(w$deposits_customers, 0) < 0.2 * w$assets ~ "insurer",
    seen(w$insurance_revenue) & w$insurance_revenue > 0.03 * w$assets ~ "insurer",
    bank_lines >= 5 | (!trades & bank_lines >= 3) ~ "bank",
    seen(w$deposits_customers) & w$deposits_customers > 0.2 * w$assets ~ "bank",
    seen(w$loans_customers) & w$loans_customers > 0.3 * w$assets & !trades ~ "bank",
    named_bank & (bank_lines >= 2 | (!trades & !seen(w$revenue))) ~ "bank",
    seen(w$insurance_result) ~ "insurer",
    seen(w$investment_property) & w$investment_property > 0.5 * w$assets ~ "real estate",
    TRUE ~ "company")
  kinds <- tibble(id = w$id, period_end = w$period_end, yearly) %>%
    group_by(id) %>% slice_max(period_end, n = 3, with_ties = FALSE) %>%
    count(yearly) %>% slice_max(n, n = 1, with_ties = FALSE) %>% ungroup() %>%
    select(id, kind = yearly)
  w %>% left_join(kinds, by = "id")
}

fundamentals_derive <- function(annual) {
  w <- company_kind(annual) %>%
    # A payment is a positive amount in both taxonomies; a report that tags
    # it with a minus means the same payment.
    mutate(across(any_of(c("cost_of_sales", "employee_expense", "rd_expense",
                           "sga_expense", "admin_expense", "distribution_costs",
                           "finance_costs", "da_income", "da_cashflow",
                           "da_other", "da_accretion",
                           "da_impairment", "depreciation", "amortisation",
                           "capex_combined", "capex_ppe", "capex_intangibles",
                           "dividends_paid", "buybacks", "lease_payments",
                           "interest_paid_operating", "interest_paid_financing",
                           "interest_expense_bank", "operating_expense",
                           "fee_expense")), abs)) %>%
    mutate(
      # -- result
      gross_profit = coalesce(gross_profit, revenue - cost_of_sales),
      ebit_derived = is.na(ebit) & !is.na(profit_before_tax) & !is.na(finance_costs),
      ebit = coalesce(ebit, profit_before_tax + finance_costs -
                        coalesce(finance_income, 0)),
      profit_owners = coalesce(profit_owners, if_else(is.na(nci), profit, NA_real_)),
      # Some tag one component of equity, or the result of the year, as the
      # equity of the owners. Far from the total less the non-controlling
      # interests, it is taken from there. A smaller gap is left: it is the
      # capital instruments a bank or an insurer shows beside its owners.
      owners_share = equity - coalesce(nci, 0),
      equity_owners = if_else(framework == "IFRS" & coalesce(owners_share > 0 &
          (equity_owners > 1.1 * owners_share | equity_owners < 0.5 * owners_share &
             # Without a line for them the others may simply hold the rest.
             (!is.na(nci) | equity_owners == profit_owners)), FALSE),
        NA_real_, equity_owners),
      equity_owners = coalesce(equity_owners, if_else(is.na(nci), equity, equity - nci)),
      equity = coalesce(equity, equity_owners + coalesce(nci, 0)),
      da_basis = case_when(
        !is.na(da_income) | !is.na(da_cashflow) | !is.na(da_other) | !is.na(da_accretion) ~ "tagged",
        !is.na(depreciation) & !is.na(amortisation) ~ "sum of two lines",
        !is.na(da_impairment) ~ "with impairment",
        TRUE ~ "none"),
      # The statement of cash flows covers the whole group where the income
      # statement may tag one function's share, so the larger is the total.
      da = case_when(
        da_basis == "tagged" ~ pmax(da_income, da_cashflow, da_other, da_accretion, na.rm = TRUE),
        da_basis == "sum of two lines" ~ depreciation + amortisation,
        da_basis == "with impairment" ~ da_impairment,
        TRUE ~ NA_real_),
      ebitda = ebit + da,

      # -- debt
      debt_nc = coalesce(debt_noncurrent,
                         sum_known(bonds_noncurrent, loans_noncurrent,
                                   otherborrowings_noncurrent)),
      debt_cur = coalesce(debt_current, sum_known(debt_current_part,
        # Some tag the one current line of the balance sheet both ways.
        if_else(!is.na(debt_current_part) & debt_short == debt_current_part, NA_real_, debt_short))),
      debt_long_and_short = debt_long_all + coalesce(debt_short, 0),
      leases = coalesce(lease_total, sum_known(lease_noncurrent, lease_current)),
      other_financial = sum_known(otherfin_noncurrent, otherfin_current),
      borrowings = case_when(
        !is.na(debt_nc) & !is.na(debt_cur) ~ debt_nc + debt_cur,
        !is.na(debt_total) ~ debt_total,
        !is.na(debt_long_and_short) ~ debt_long_and_short,
        !is.na(debt_nc) ~ debt_nc,
        !is.na(debt_cur) ~ debt_cur,
        TRUE ~ other_financial),
      # A foreign company's report to the Commission tags its notes too, and
      # a lease total found only there is usually part of the borrowings on
      # the balance sheet; added to them it would count twice.
      leases_apart = framework == "US-GAAP" | source == "esef" |
        (!is.na(lease_noncurrent) & !is.na(lease_current)) | is.na(borrowings),
      # No line for borrowings is no proof that there are none. It is taken as
      # such only where nothing was borrowed or repaid in the year and the
      # finance costs are next to nothing.
      debt_free = is.na(borrowings) & coalesce(proceeds_borrowings, 0) == 0 &
        coalesce(repayments_borrowings, 0) == 0 &
        if_else(is.na(finance_costs), source == "sec", finance_costs < 0.001 * assets),
      debt_basis = case_when(
        !is.na(debt_nc) & !is.na(debt_cur) ~ "borrowings",
        !is.na(debt_total) | !is.na(debt_long_and_short) ~ "borrowings",
        !is.na(debt_nc) ~ "non-current borrowings only",
        !is.na(debt_cur) ~ "current borrowings only",
        !is.na(other_financial) ~ "other financial liabilities",
        coalesce(debt_free, FALSE) ~ "no borrowings",
        TRUE ~ "not found"),
      debt = case_when(debt_basis == "not found" ~ NA_real_,
                       leases_apart ~ coalesce(borrowings, 0) + coalesce(leases, 0),
                       TRUE ~ borrowings),
      # Debt above all liabilities is a tag read wrongly, not a company.
      debt_basis = if_else(coalesce(debt > (assets - equity) * 1.02, FALSE),
                           "not found", debt_basis),
      debt = if_else(debt_basis == "not found", NA_real_, debt),
      # Short-term investments tagged one year and gone the next are more often
      # tagged elsewhere than sold. The total the notes give stands in, and
      # where there is none the liquidity is not known.
      had = coalesce(lag(liquid_investments) > 0.03 * lag(assets) & lag(id) == id, FALSE),
      liquid_basis = case_when(
        !is.na(liquid_investments) ~ "balance sheet",
        had & !is.na(securities_note) ~ "notes",
        had ~ "not found",
        TRUE ~ "none tagged"),
      liquidity = case_when(
        liquid_basis == "notes" ~ cash + securities_note,
        liquid_basis == "not found" ~ NA_real_,
        TRUE ~ cash + coalesce(liquid_investments, 0)),
      net_debt = if_else(kind %in% c("bank", "insurer"), NA_real_, debt - liquidity),
      liabilities = assets - equity,

      # -- capital
      goodwill_and_intangibles = coalesce(goodwill_and_intangibles_tagged,
                                          sum_known(goodwill, intangibles)),
      invested_capital = if_else(kind == "company" | kind == "real estate",
                                 equity + net_debt, NA_real_),
      working_capital = receivables + coalesce(inventories, 0) - payables,

      # -- cash
      # A combined line may cover less than its name says, and the lines beside
      # it then add up to more.
      capex = pmax(capex_combined, sum_known(capex_ppe, capex_intangibles), na.rm = TRUE),
      # What is left for owners and for paying down debt. Under IFRS the lease
      # instalments, and for some companies the interest, stand in the
      # financing section; under US GAAP they are already in the operating
      # cash flow. Both are taken off, so that the figure means the same.
      free_cash_flow = operating_cash_flow - capex - coalesce(lease_payments, 0) -
        coalesce(interest_paid_financing, 0),
      shareholder_payout = sum_known(dividends_paid, buybacks),
      net_acquisitions = sum_known(acquisitions, -disposals),
      interest_paid = sum_known(interest_paid_operating, interest_paid_financing),
      shares = coalesce(shares_diluted, shares_basic,
                        ifelse(!is.na(eps) & abs(eps) > 0, profit_owners / eps, NA_real_)),
      shares = if_else(!is.na(shares) & shares > 0, shares, NA_real_),

      # -- bank and insurer
      # The parts of the interest income where no total is tagged. A total below
      # the part at effective interest is something else, a net figure at one
      # bank and the rest at another, and is not used.
      interest_income = case_when(
        coalesce(interest_income < interest_income_effective, FALSE) ~ NA_real_,
        !is.na(interest_income) ~ interest_income,
        !is.na(interest_income_effective) ~ interest_income_effective +
          coalesce(interest_income_fair, 0) + coalesce(interest_income_other, 0)),
      net_interest_income = coalesce(net_interest_income,
                                     if_else(kind == "bank", interest_income - interest_expense_bank, NA_real_)),
      net_fee_income = coalesce(net_fee_income, fee_income - coalesce(fee_expense, 0)))

  # -- shares on one footing. A split shows as the share count a later report
  # gives for a year being a whole multiple of what the year's own report gave.
  w <- split_adjust(w, annual)

  w <- w %>%
    group_by(id) %>%
    arrange(period_end, .by_group = TRUE) %>%
    mutate(
      gap = as.numeric(period_end - lag(period_end)),
      consecutive = coalesce(gap >= 340 & gap <= 390, FALSE) &
        coalesce(currency == lag(currency), FALSE) & !scale_off &
        !coalesce(lag(scale_off), FALSE)) %>%
    ungroup()

  prev <- function(x) {
    p <- dplyr::lag(x)
    p[!w$consecutive] <- NA
    p
  }
  avg <- function(x) (x + prev(x)) / 2
  growth <- function(x) {
    p <- prev(x)
    ifelse(!is.na(p) & p > 0, (x / p - 1) * 100, NA_real_)
  }
  pct <- function(a, b) 100 * ratio(a, b)
  over <- function(x, years) {
    p <- x
    ok <- rep(TRUE, length(x))
    c0 <- w$consecutive
    for (i in seq_len(years)) {
      ok <- ok & c0
      c0 <- dplyr::lag(c0, default = FALSE)
      p <- dplyr::lag(p)
    }
    p[!ok] <- NA
    p
  }
  cagr <- function(x, years) {
    p <- over(x, years)
    ifelse(!is.na(p) & p > 0 & !is.na(x) & x > 0, ((x / p)^(1 / years) - 1) * 100, NA_real_)
  }
  sd_of <- function(x) {
    m <- cbind(x, over(x, 1), over(x, 2), over(x, 3), over(x, 4))
    n <- rowSums(!is.na(m))
    s <- apply(m, 1, sd, na.rm = TRUE)
    ifelse(n >= 4, s, NA_real_)
  }

  tax <- ratio(w$income_tax, w$profit_before_tax)
  tax_used <- ifelse(is.na(tax), 0.25, pmin(pmax(tax, 0), 0.35))
  w$tax_rate <- 100 * tax
  w$nopat <- w$ebit * (1 - tax_used)

  w <- w %>% mutate(
    revenue_growth = growth(revenue),
    revenue_cagr3 = cagr(revenue, 3),
    ebit_growth = growth(ebit),
    eps_growth = growth(eps_adj),
    fcf_growth = growth(free_cash_flow),
    asset_growth = growth(assets),
    share_change = growth(shares_adj),

    gross_margin = pct(gross_profit, revenue),
    ebitda_margin = pct(ebitda, revenue),
    ebit_margin = pct(ebit, revenue),
    net_margin = pct(profit, revenue),
    fcf_margin = pct(free_cash_flow, revenue),
    ebit_margin_sd = sd_of(ebit_margin),
    rd_ratio = pct(rd_expense, revenue),
    employee_ratio = pct(employee_expense, revenue),
    sbc_ratio = pct(share_compensation, revenue),

    roe = ifelse(prev(equity_owners) > 0, pct(profit_owners, avg(equity_owners)), NA_real_),
    roa = pct(profit, avg(assets)),
    roic = ifelse(prev(invested_capital) > 0 & invested_capital > 0,
                  pct(nopat, avg(invested_capital)), NA_real_),
    gross_profitability = pct(gross_profit, avg(assets)),
    asset_turnover = ratio(revenue, avg(assets)),
    capital_turnover = ratio(revenue, avg(invested_capital)),
    # What each unit of capital added over three years earns. Below a tenth of
    # the capital there was, the added capital is too small to divide by.
    roic_incremental = ifelse(
      invested_capital - over(invested_capital, 3) > 0.1 * over(invested_capital, 3) &
        over(invested_capital, 3) > 0,
      100 * (nopat - over(nopat, 3)) / (invested_capital - over(invested_capital, 3)),
      NA_real_),

    cash_conversion = ifelse(ebitda > 0, pct(operating_cash_flow, ebitda), NA_real_),
    fcf_to_profit = pct(free_cash_flow, profit),
    capex_ratio = pct(capex, revenue),
    capex_to_da = ratio(capex, da),
    receivable_days = 365 * ratio(avg(receivables), revenue),
    inventory_days = 365 * ratio(avg(inventories), cost_of_sales),
    payable_days = 365 * ratio(avg(payables), cost_of_sales),
    cash_cycle = receivable_days + inventory_days - payable_days,
    working_capital_ratio = pct(working_capital, revenue),
    payout_to_fcf = pct(shareholder_payout, free_cash_flow),
    dividend_payout = pct(dividends_paid, profit_owners),

    net_debt_to_ebitda = ifelse(net_debt < 0, NA_real_, ratio(net_debt, ebitda)),
    net_cash = !is.na(net_debt) & net_debt < 0,
    interest_cover = ratio(ebit, coalesce(finance_costs, interest_paid)),
    equity_ratio = pct(equity, assets),
    debt_to_equity = ratio(debt, equity),
    current_ratio = ratio(current_assets, current_liabilities),
    goodwill_to_equity = pct(goodwill_and_intangibles, equity),
    cost_of_debt = pct(coalesce(finance_costs, interest_paid), avg(debt)),
    near_maturities = pct(maturity_1, liquidity),
    cash_tax_rate = pct(taxes_paid, profit_before_tax),

    # The part of the result that did not arrive as cash.
    accruals = pct(profit - operating_cash_flow, avg(assets)),
    noa = (assets - liquidity) - (assets - equity - coalesce(debt, 0)),
    noa_ratio = ifelse(is.na(debt), NA_real_, pct(noa, prev(assets))),

    nim = pct(net_interest_income, avg(assets)),
    bank_income = if_else(kind == "bank",
                          net_interest_income + coalesce(net_fee_income, noninterest_income), NA_real_),
    cost_of_risk = ifelse(kind == "bank",
                          1e4 * ratio(credit_losses, avg(loans_customers)), NA_real_),
    loans_to_deposits = ifelse(kind == "bank", pct(loans_customers, deposits_customers), NA_real_),
    loan_growth = ifelse(kind == "bank", growth(loans_customers), NA_real_),
    deposit_growth = ifelse(kind == "bank", growth(deposits_customers), NA_real_),
    # A result above the revenue it is earned on is a pair of tags the wrong
    # way round, and the two are exchanged.
    insurance_mixed = kind == "insurer" & coalesce(insurance_result > insurance_revenue, FALSE),
    insurance_larger = pmax(insurance_revenue, insurance_result),
    insurance_result = ifelse(insurance_mixed, insurance_revenue, insurance_result),
    insurance_revenue = ifelse(insurance_mixed, insurance_larger, insurance_revenue),
    insurance_margin = ifelse(kind == "insurer", pct(insurance_result, insurance_revenue), NA_real_))

  # A lender's and an insurer's statements have no operating result, capital
  # employed or free cash flow in the sense of the indicators above: their
  # borrowings are their trade.
  industrial_only <- c("gross_margin", "ebitda_margin", "ebit_margin", "net_margin",
    "fcf_margin", "ebit_margin_sd", "roic", "roic_incremental", "gross_profitability",
    "asset_turnover", "capital_turnover", "cash_conversion", "fcf_to_profit",
    "capex_ratio", "capex_to_da", "receivable_days", "inventory_days", "payable_days",
    "cash_cycle", "working_capital_ratio", "payout_to_fcf", "net_debt_to_ebitda",
    "interest_cover", "debt_to_equity", "current_ratio", "cost_of_debt",
    "near_maturities", "accruals", "noa_ratio", "ebit_growth", "fcf_growth",
    "revenue_growth", "revenue_cagr3", "employee_ratio", "ebitda", "free_cash_flow")
  financial <- w$kind %in% c("bank", "insurer")
  for (key in industrial_only) w[[key]][financial] <- NA_real_
  w$net_cash[financial] <- FALSE

  # -- scores, each only where every part of it is there
  w <- w %>% mutate(
    f_profit = as.integer(roa > 0),
    f_cash = as.integer(operating_cash_flow > 0),
    f_profit_up = as.integer(roa > prev(roa)),
    f_accruals = as.integer(operating_cash_flow > profit),
    f_leverage = as.integer(ratio(debt, assets) <= prev(ratio(debt, assets))),
    f_liquidity = as.integer(current_ratio > prev(current_ratio)),
    f_shares = as.integer(shares_adj <= prev(shares_adj) * 1.005),
    f_margin = as.integer(coalesce(gross_margin, ebitda_margin) >
                            prev(coalesce(gross_margin, ebitda_margin))),
    f_turnover = as.integer(asset_turnover > prev(asset_turnover)),
    z_score = ifelse(financial, NA_real_,
      3.25 + 6.56 * (current_assets - current_liabilities) / assets +
        3.26 * retained_earnings / assets + 6.72 * ebit / assets +
        1.05 * ratio(equity, liabilities)))
  f_keys <- grep("^f_(profit|cash|profit_up|accruals|leverage|liquidity|shares|margin|turnover)$",
                 names(w), value = TRUE)
  w$f_known <- rowSums(!is.na(w[f_keys]))
  w$f_score <- ifelse(w$f_known == 9 & !financial, rowSums(w[f_keys], na.rm = TRUE), NA_real_)

  # Beneish's M-score, eight ratios of a year to the year before. The selling
  # and administrative expense is tagged by few under IFRS; its index is set
  # to one, which is no change, where it is missing.
  idx <- function(a, b) ifelse(!is.na(b) & b > 0 & !is.na(a) & a > 0, a / b, NA_real_)
  rec_rev <- ratio(w$receivables, w$revenue)
  soft <- 1 - ratio(w$current_assets + w$ppe, w$assets)
  dep_rate <- ratio(w$da, w$da + w$ppe)
  overhead <- ratio(coalesce(w$sga_expense, w$admin_expense), w$revenue)
  lever <- ratio(w$current_liabilities + coalesce(w$debt_nc, w$debt), w$assets)
  w$m_receivables <- idx(rec_rev, prev(rec_rev))
  w$m_margin <- idx(prev(w$gross_margin), w$gross_margin)
  w$m_assets <- idx(soft, prev(soft))
  w$m_sales <- idx(w$revenue, prev(w$revenue))
  w$m_depreciation <- idx(prev(dep_rate), dep_rate)
  w$m_overhead <- coalesce(idx(overhead, prev(overhead)), 1)
  w$m_leverage <- idx(lever, prev(lever))
  w$m_accruals <- (w$profit - w$operating_cash_flow) / w$assets
  w$m_score <- ifelse(financial, NA_real_,
    -4.84 + 0.920 * w$m_receivables + 0.528 * w$m_margin + 0.404 * w$m_assets +
      0.892 * w$m_sales + 0.115 * w$m_depreciation - 0.172 * w$m_overhead +
      4.679 * w$m_accruals - 0.327 * w$m_leverage)

  w$year <- fy_name(w$period_end)
  w$fy <- fiscal_year(w$period_end)
  attr(w, "long") <- attr(annual, "long")
  attr(w, "comparatives") <- attr(annual, "comparatives")
  w
}

# The factor by which later splits multiplied a share, worked out from the
# share counts and earnings per share that two reports give for one year. Each
# report is on the footing of its own date, so the factor of a year is the step
# to the later report that restates it, times the factor of that report.
split_adjust <- function(w, annual) {
  whole <- c(1.5, 2, 2.5, 3, 4, 5, 6, 7, 8, 10, 15, 20, 25, 30, 40, 50, 100)
  steps <- c(1, whole, 1 / whole)
  keys <- c("shares_diluted", "shares_basic", "eps", "eps_diluted")
  own <- attr(annual, "long") %>% filter(!from_comparative)
  later <- bind_rows(attr(annual, "comparatives"), attr(annual, "two_back"))
  pairs <- own %>%
    filter(key %in% c(keys, "profit_owners", "profit")) %>%
    inner_join(later %>% select(id, key, concept, near = period_end,
                                restated = value, later_filing = filing),
               by = c("id", "key", "concept"), relationship = "many-to-many") %>%
    filter(abs(as.numeric(period_end - near)) <= 10, value != 0, restated != 0) %>%
    mutate(eps = startsWith(key, "eps"),
           times = if_else(eps, value / restated, restated / value)) %>%
    filter(times > 0)
  steady <- pairs %>% filter(startsWith(key, "profit")) %>%
    group_by(filing, later_filing) %>%
    summarise(steady = all(abs(times - 1) < 0.05), .groups = "drop")
  found <- pairs %>%
    filter(key %in% keys) %>%
    mutate(step = steps[max.col(-abs(outer(log(times), log(steps), "-")))],
           hit = abs(times / step - 1) < 0.03) %>%
    left_join(steady, by = c("filing", "later_filing")) %>%
    group_by(id, filing, later_filing) %>%
    # A restated profit moves the earnings per share as well. Without a share
    # count to go by, the profit has to have stayed as it was, and the figures
    # to be large enough that rounding to the cent does not look like a split.
    summarise(step = if (all(hit) && n_distinct(step) == 1 &&
                          (any(!eps) || (isTRUE(steady[1]) && min(abs(value)) >= 0.5 &&
                                           min(abs(restated)) >= 0.05))) step[1] else 1,
              .groups = "drop")
  report_end <- w %>% filter(!from_comparative) %>% distinct(id, filing, period_end)
  found <- found %>%
    inner_join(report_end %>% select(filing, own_end = period_end), by = "filing") %>%
    inner_join(report_end %>% select(later_filing = filing, later_end = period_end),
               by = "later_filing") %>%
    # The next report where it is held, else the one after it.
    group_by(filing) %>% slice_min(later_end, n = 1, with_ties = FALSE) %>% ungroup() %>%
    arrange(desc(own_end))
  factor_of <- setNames(rep(1, nrow(report_end)), report_end$filing)
  for (i in seq_len(nrow(found))) {
    factor_of[[found$filing[i]]] <- found$step[i] * factor_of[[found$later_filing[i]]]
  }
  # A year known from a comparative is on the footing of the report it is in.
  w %>%
    mutate(split_factor = unname(coalesce(factor_of[filing], 1)),
           shares_adj = shares * split_factor,
           eps_adj = coalesce(eps_diluted, eps) / split_factor,
           dps_adj = dps / split_factor)
}

fy_name <- function(date) {
  y <- as.integer(format(date, "%Y"))
  ifelse(format(date, "%m") == "12" | format(date, "%m-%d") <= "01-07",
         as.character(ifelse(format(date, "%m") == "12", y, y - 1)),
         paste0(y - 1, "/", sprintf("%02d", y %% 100)))
}
# The calendar year that holds most of the financial year, which is what
# companies with different year ends are lined up by.
fiscal_year <- function(date) as.integer(format(date - 182, "%Y"))

# -- Quarters ------------------------------------------------------------------

# The quarters of a registrant and the twelve months up to each. A report of
# the second and third quarter states the cash flows from the start of the
# year only, so a quarter is the difference of two such figures; the fourth
# is the year less nine months. The twelve months are the last year, plus the
# year so far, less the same months of the year before as this report gives
# them, which is right whether or not the quarters can be told apart.
fundamentals_quarters <- function(raw, keys = c("revenue", "gross_profit", "ebit",
    "profit", "operating_cash_flow", "capex_combined", "capex_ppe", "eps_diluted")) {
  q <- raw$filings %>%
    filter(source == "sec", form %in% c("10-Q", "10-K"), !is.na(period_end)) %>%
    arrange(id, period_end, filed) %>%
    distinct(id, period_end, .keep_all = TRUE)
  x <- raw$facts %>%
    filter(source == "sec", !is.na(prd_start)) %>%
    inner_join(q %>% select(filing, form, period_end), by = "filing") %>%
    inner_join(raw$catalogue %>% filter(key %in% keys) %>% select(key, concept, priority),
               by = "concept", relationship = "many-to-many") %>%
    group_by(filing, key) %>%
    # One concept per filing and line, the best it states for the period.
    filter(any(abs(as.numeric(prd_end - period_end)) <= 10),
           priority == min(c(priority[abs(as.numeric(prd_end - period_end)) <= 10], 99L))) %>%
    ungroup() %>%
    mutate(months = round(as.numeric(prd_end - prd_start + 1) / 30.4),
           behind = as.numeric(period_end - prd_end)) %>%
    filter(months %in% c(3, 6, 9, 12))
  cur <- x %>% filter(abs(behind) <= 10) %>%
    distinct(id, period_end, form, key, months, .keep_all = TRUE)
  ago <- x %>% filter(behind >= 350, behind <= 380) %>%
    distinct(id, period_end, key, months, .keep_all = TRUE)
  so_far <- cur %>% group_by(id, period_end, form, key) %>%
    slice_max(months, n = 1, with_ties = FALSE) %>% ungroup() %>%
    select(id, period_end, form, key, months, start = prd_start, value)
  year <- so_far %>% filter(months == 12) %>%
    select(id, key, year_end = period_end, year_value = value)
  ttm <- so_far %>% filter(months < 12) %>%
    inner_join(ago %>% select(id, period_end, key, months, before = value),
               by = c("id", "period_end", "key", "months")) %>%
    inner_join(year, by = c("id", "key"), relationship = "many-to-many") %>%
    filter(abs(as.numeric(start - year_end)) <= 10) %>%
    transmute(id, period_end, key, ttm = year_value + value - before) %>%
    bind_rows(year %>% transmute(id, period_end = year_end, key, ttm = year_value))
  single <- cur %>% filter(months == 3) %>%
    transmute(id, period_end, key, quarter = value)
  steps <- so_far %>%
    group_by(id, key) %>% arrange(period_end, .by_group = TRUE) %>%
    mutate(quarter = if_else(months > 3 & months - lag(months) == 3 &
                               abs(as.numeric(period_end - lag(period_end)) - 91) <= 14,
                             value - lag(value), NA_real_)) %>%
    ungroup() %>% filter(!is.na(quarter)) %>%
    select(id, period_end, key, quarter)
  bind_rows(single, steps) %>%
    distinct(id, period_end, key, .keep_all = TRUE) %>%
    full_join(ttm %>% distinct(id, period_end, key, .keep_all = TRUE),
              by = c("id", "period_end", "key")) %>%
    arrange(id, key, period_end)
}

# -- The dictionary of indicators ---------------------------------------------

# better: 1 where more is stronger, -1 where less is, 0 where neither holds.
fundamentals_indicators <- function() tribble(
  ~key, ~label, ~group, ~unit, ~digits, ~better, ~kinds, ~definition,
  "revenue_growth", "Revenue growth", "Growth", "%", 1, 1, "company", "Revenue on the year before.",
  "revenue_cagr3", "Revenue growth, three years a year", "Growth", "%", 1, 1, "company", "Compound yearly growth over three years.",
  "ebit_growth", "Operating result growth", "Growth", "%", 1, 1, "company", "On the year before; blank where that was a loss.",
  "eps_growth", "Earnings per share growth", "Growth", "%", 1, 1, "all", "Diluted, adjusted for splits; blank after a loss.",
  "gross_margin", "Gross margin", "Profitability", "%", 1, 1, "company", "Gross profit to revenue.",
  "ebitda_margin", "EBITDA margin", "Profitability", "%", 1, 1, "company", "Operating result plus depreciation and amortisation, to revenue.",
  "ebit_margin", "EBIT margin", "Profitability", "%", 1, 1, "company", "Operating result to revenue.",
  "net_margin", "Net margin", "Profitability", "%", 1, 1, "company", "Profit for the year to revenue.",
  "roic", "Return on invested capital", "Returns", "%", 1, 1, "company", "Operating result after tax to the average of equity plus net debt.",
  "roic_incremental", "Return on added capital, three years", "Returns", "%", 1, 1, "company", "Change in after-tax operating result over three years to the capital added.",
  "roe", "Return on equity", "Returns", "%", 1, 1, "all", "Profit to the average equity of the owners.",
  "roa", "Return on assets", "Returns", "%", 2, 1, "all", "Profit to average total assets.",
  "gross_profitability", "Gross profit to assets", "Returns", "%", 1, 1, "company", "Gross profit to average total assets (Novy-Marx 2013).",
  "asset_turnover", "Asset turnover", "Returns", "x", 2, 1, "company", "Revenue to average total assets.",
  "cash_conversion", "Operating cash flow to EBITDA", "Cash", "%", 0, 1, "company", "Blank where EBITDA is not positive.",
  "fcf_margin", "Free cash flow margin", "Cash", "%", 1, 1, "company", "Operating cash flow less investment, lease instalments and interest shown under financing, to revenue.",
  "fcf_to_profit", "Free cash flow to profit", "Cash", "%", 0, 1, "company", "Blank after a loss.",
  "capex_ratio", "Investment to revenue", "Cash", "%", 1, 0, "company", "Purchases of property, plant, equipment and intangibles.",
  "capex_to_da", "Investment to depreciation", "Cash", "x", 2, 0, "company", "Above one the asset base is being extended.",
  "cash_cycle", "Cash conversion cycle, days", "Cash", "days", 0, -1, "company", "Days of inventory and receivables less days of payables.",
  "net_debt_to_ebitda", "Net debt to EBITDA", "Balance sheet", "x", 1, -1, "company", "Borrowings and leases less cash and short-term investments; blank for net cash.",
  "interest_cover", "Interest cover", "Balance sheet", "x", 1, 1, "company", "Operating result to finance costs.",
  "equity_ratio", "Equity ratio", "Balance sheet", "%", 1, 1, "all", "Equity to total assets.",
  "current_ratio", "Current ratio", "Balance sheet", "x", 2, 1, "company", "Current assets to current liabilities.",
  "goodwill_to_equity", "Goodwill and intangibles to equity", "Balance sheet", "%", 0, -1, "all", "What a write-down could take from equity.",
  "accruals", "Accruals", "Quality", "%", 1, -1, "company", "Profit less operating cash flow, to average assets (Sloan 1996).",
  "asset_growth", "Asset growth", "Quality", "%", 1, -1, "all", "Total assets on the year before (Cooper, Gulen and Schill 2008).",
  "noa_ratio", "Net operating assets", "Quality", "%", 0, -1, "company", "Operating assets less operating liabilities, to assets a year before (Hirshleifer et al. 2004).",
  "share_change", "Change in shares", "Quality", "%", 1, -1, "all", "Diluted shares on the year before, adjusted for splits.",
  "f_score", "F-score", "Scores", "", 0, 1, "company", "Nine tests of direction (Piotroski 2000); all nine needed.",
  "z_score", "Z''-score", "Scores", "", 1, 1, "company", "Altman's score on book values; above 2.6 safe, below 1.1 distressed.",
  "m_score", "M-score", "Scores", "", 2, -1, "company", "Beneish (1999); above -1.78 the figures resemble those of manipulators.",
  "nim", "Net interest income to assets", "Bank", "%", 2, 1, "bank", "To average total assets.",
  "cost_of_risk", "Cost of risk, basis points", "Bank", "bp", 0, -1, "bank", "Impairment on loans to average loans.",
  "loans_to_deposits", "Loans to deposits", "Bank", "%", 0, 0, "bank", "Customer loans to customer deposits.",
  "loan_growth", "Loan growth", "Bank", "%", 1, 0, "bank", "Customer loans on the year before.",
  "insurance_margin", "Insurance service margin", "Insurer", "%", 1, 1, "insurer", "Insurance service result to insurance revenue (IFRS 17).")

# -- Warning signs -------------------------------------------------------------

# Each is a question a reader would put to the company, not a verdict on it. A
# sign that could not be tested is missing rather than absent, so that a
# company which tags little does not look clean.
fundamentals_signs <- function() tribble(
  ~sign, ~label, ~question,
  "loss", "Losses two years running", "Profit for the year below nil in the latest year and the one before.",
  "equity", "Negative equity", "Liabilities exceed assets at book value.",
  "cash", "Profit without cash", "Over three years a profit in total, and free cash flow below nil.",
  "accruals", "High accruals", "Profit above operating cash flow by more than 5 % of assets.",
  "receivables", "Receivables outrun revenue", "Receivables grew at least 15 percentage points faster than revenue.",
  "leverage", "High debt", "Net debt above four times EBITDA, or EBITDA below nil with net debt.",
  "cover", "Thin interest cover", "Operating result below twice the finance costs.",
  "maturities", "Debt due soon", "Debt falling due within a year exceeds cash and short-term investments.",
  "payout", "Paid out more than earned in cash", "Dividends and buybacks above free cash flow over three years.",
  "dilution", "Dilution", "Share count up by more than 5 %, adjusted for splits.",
  "goodwill", "Goodwill above equity", "Goodwill and intangibles exceed equity.",
  "margin", "Margin falling", "EBIT margin more than 3 percentage points below its level three years before.",
  "restated", "Earlier figures restated", "A later report changed revenue or profit of one of the last three years by more than 5 %.",
  "m_score", "M-score above -1.78", "The pattern of the figures resembles that of companies later found to have manipulated them.",
  "z_score", "Z''-score below 1.1", "Balance sheet and earnings resemble those of companies in distress.")

fundamentals_flag <- function(w) {
  kept <- attributes(w)[c("long", "comparatives", "two_back")]
  restated <- fundamentals_restatements(w, 0.05) %>%
    filter(key %in% c("revenue", "profit")) %>% distinct(id, at = period_end)
  w <- w %>% group_by(id) %>% arrange(period_end, .by_group = TRUE) %>%
    mutate(
      three = consecutive & coalesce(lag(consecutive), FALSE),
      fcf3 = if_else(three, free_cash_flow + lag(free_cash_flow) + lag(free_cash_flow, 2), NA_real_),
      profit3 = if_else(three, profit + lag(profit) + lag(profit, 2), NA_real_),
      payout3 = if_else(three, shareholder_payout + lag(shareholder_payout) + lag(shareholder_payout, 2), NA_real_),
      margin3 = if_else(three & coalesce(lag(consecutive, 2), FALSE),
                        ebit_margin - lag(ebit_margin, 3), NA_real_),
      sign_loss = if_else(consecutive, profit < 0 & lag(profit) < 0, NA),
      receivable_gap = if_else(consecutive & lag(receivables) > 0 & lag(revenue) > 0,
                               100 * (receivables / lag(receivables) - revenue / lag(revenue)), NA_real_)) %>%
    ungroup()
  lender <- w$kind %in% c("bank", "insurer")
  w <- w %>% mutate(
    sign_equity = equity < 0,
    sign_cash = profit3 > 0 & fcf3 < 0,
    sign_accruals = accruals > 5,
    sign_receivables = if_else(lender, NA, receivable_gap > 15),
    sign_leverage = if_else(is.na(ebitda) | is.na(net_debt), NA,
                            net_debt > 0 & (ebitda <= 0 | net_debt > 4 * ebitda)),
    sign_cover = if_else(net_cash, FALSE, interest_cover < 2),
    sign_maturities = near_maturities > 100,
    sign_payout = if_else(lender, NA, payout3 > 0 & payout3 > pmax(fcf3, 0)),
    sign_dilution = share_change > 5,
    sign_goodwill = if_else(lender | equity <= 0, NA, goodwill_to_equity > 100),
    sign_margin = margin3 < -3,
    sign_m_score = m_score > -1.78,
    sign_z_score = z_score < 1.1)
  recent <- w %>% select(id, period_end) %>%
    left_join(restated, by = "id", relationship = "many-to-many") %>%
    group_by(id, period_end) %>%
    summarise(sign_restated = any(at < period_end & as.numeric(period_end - at) < 1150,
                                  na.rm = TRUE), .groups = "drop")
  first <- w %>% group_by(id) %>% summarise(first = min(period_end), .groups = "drop")
  w <- w %>% left_join(recent, by = c("id", "period_end")) %>%
    left_join(first, by = "id") %>%
    mutate(sign_restated = if_else(period_end == first, NA, sign_restated)) %>%
    select(-first)
  keys <- paste0("sign_", fundamentals_signs()$sign)
  # A year on the wrong scale raises every alarm there is, and none of them.
  for (key in keys) w[[key]][w$scale_off] <- NA
  for (name in c("long", "comparatives", "two_back")) attr(w, name) <- kept[[name]]
  w$signs <- rowSums(as.matrix(w[keys]), na.rm = TRUE)
  w$signs_tested <- rowSums(!is.na(as.matrix(w[keys])))
  w
}

# One company once. A company listed in Europe and in the United States files
# in both places; its European report is kept, where the figures of its home
# market are.
fundamentals_unique <- function(d) {
  d %>%
    mutate(plain = gsub("[^a-z0-9]", "", gsub(
      "\\b(n\\.?v\\.?|s\\.?a\\.?|s\\.?e\\.?|plc|ag|inc|corp|ltd|holding|holdings|co|se)\\b\\.?", "",
      tolower(name)))) %>%
    arrange(source != "esef", desc(period_end)) %>%
    distinct(plain, fy, .keep_all = TRUE) %>%
    select(-plain)
}

# The share of a population a value stands above, in per cent.
percentile_in <- function(x, population) {
  v <- population[is.finite(population)]
  if (length(v) < 10 || !is.finite(x)) return(NA_real_)
  100 * (sum(v < x) + 0.5 * sum(v == x)) / length(v)
}

# -- Standing in a population --------------------------------------------------

# How strong each company of `d` is on each indicator, from 0 for the weakest
# to 100 for the strongest, and the average of that by group of indicators.
# `d` holds one row per company, all of one kind. An indicator fewer than ten
# state is left out, and so is one without a better direction, or a score
# built from the others. A company with net cash has the strongest leverage.
fundamentals_strength <- function(d, indicators = fundamentals_indicators()) {
  use <- indicators %>% filter(better != 0, group != "Scores", key %in% names(d))
  bind_rows(lapply(seq_len(nrow(use)), function(i) {
    x <- d[[use$key[i]]] * use$better[i]
    if (use$key[i] == "net_debt_to_ebitda") x[d$net_cash %in% TRUE] <- .Machine$double.xmax
    known <- !is.na(x) & !d$scale_off
    if (sum(known) < 10) return(NULL)
    tibble(id = d$id[known], group = use$group[i], key = use$key[i],
           strength = 100 * (rank(x[known]) - 0.5) / sum(known))
  }))
}

# One row per company and group. Half the indicators of a group are needed,
# so that a company is not placed by the one figure it happens to tag.
fundamentals_groups <- function(strength) {
  strength %>% group_by(group) %>% mutate(of = n_distinct(key)) %>%
    group_by(id, group) %>%
    summarise(score = mean(strength), n = n(), of = first(of), .groups = "drop") %>%
    filter(n >= of / 2)
}
