# ---------------------------------------------------------------------------
# r-report-helpers.R
#
# How the reports on financial statements write numbers, tables, the head of
# the document and the alternative text of a chart. Sourced after
# r-corporate-design-functions-ggplot2.R by the reports of `combined` that
# read r-fundamentals.R.
# ---------------------------------------------------------------------------

fmt <- function(x, digits = 0) {
  if (length(digits) > 1) return(unname(mapply(fmt, x, digits)))
  x <- ifelse(!is.na(x) & abs(x) < 0.5 / 10^digits, 0, x)
  ifelse(!is.finite(x), "–",
         sub("^-", "\u2212", formatC(x, format = "f", digits = digits, big.mark = ",")))
}
fmt_signed <- function(x, digits = 1) {
  ifelse(!is.finite(x), "–", paste0(ifelse(x > 0, "+", ""), fmt(x, digits)))
}

typst_escape <- function(x) gsub("\"", "\\\\\"", gsub("\\\\", "\\\\\\\\", x))
ts <- function(x) {
  if (length(x) == 0 || is.na(x)) x <- "–"
  paste0("\"", typst_escape(as.character(x)), "\"")
}

# Text that goes into markdown: a name with an asterisk or an underscore in it
# is a name and not an emphasis.
md <- function(x) gsub("([\\\\*_#$@<>\\[\\]`|~^])", "\\\\\\1", x, perl = TRUE)

# A table over the full width of the page, as raw Typst: text is text and is
# not read as markup, apart from a cell in ** **, which is set in bold, and one
# in backticks, a tag of a taxonomy, which may break between its words. A table
# short enough to stand on one page is kept together.
md_table <- function(d, align = NULL, header = names(d), wide = 1, widths = NULL) {
  if (is.null(align)) align <- paste0("l", strrep("r", ncol(d) - 1))
  align <- strsplit(align, "")[[1]]
  if (is.null(widths)) widths <- ifelse(seq_along(align) == wide, "1fr", "auto")
  cell <- function(x) {
    x <- as.character(x)
    if (is.na(x)) x <- "–"
    if (grepl("^\\*\\*.*\\*\\*$", x)) return(paste0("[#strong(", ts(gsub("\\*\\*", "", x)), ")]"))
    if (grepl("^`.*`$", x)) {
      x <- gsub("([a-z])([A-Z])", "\\1\u200b\\2", sub("^[a-z-]+:", "", gsub("`", "", x)))
      return(paste0("[#text(size: 7pt, hyphenate: false, ", ts(x), ")]"))
    }
    paste0("[#", ts(x), "]")
  }
  rows <- if (nrow(d)) apply(as.matrix(d), 1, function(r) paste(vapply(r, cell, ""), collapse = ", ")) else character(0)
  keep <- nrow(d) <= 24
  knitr::asis_output(paste0(
    "\n\n```{=typst}\n", if (keep) "#block(breakable: false)[" else "",
    "#set par(justify: false)\n#table(columns: (", paste(widths, collapse = ", "), ",), stroke: none,\n",
    "  align: (", paste(c(l = "left", r = "right", c = "center")[align], collapse = ", "), ",),\n",
    "  table.header(", paste0("[#strong(", vapply(header, ts, ""), ")]", collapse = ", "), "),\n",
    "  table.hline(stroke: 0.6pt + ink),\n",
    paste0("  ", rows, ",\n", collapse = ""), "  table.hline(stroke: 0.4pt + rule))", if (keep) "]" else "", "\n```\n\n"))
}

# One row per line and one column per year. `spec` names the key, the label,
# the decimals and the divisor. A line no year states is left out, and named.
year_table <- function(d, spec, unit = "") {
  known <- vapply(spec$key, function(k) k %in% names(d) && any(is.finite(d[[k]])), logical(1))
  shown <- spec[known, ]
  if (nrow(shown) == 0) {
    return(knitr::asis_output("*The reports tag none of these figures.*\n"))
  }
  out <- data.frame(line = shown$label, check.names = FALSE)
  for (i in seq_len(nrow(d))) {
    out[[d$year[i]]] <- mapply(function(k, digits, by) fmt(d[[k]][i] / by, digits),
                               shown$key, shown$digits, shown$by)
  }
  text <- as.character(md_table(out, header = c(unit, names(out)[-1])))
  if (any(!known)) {
    text <- paste0(text, "\n\n*Not found in the reports: ",
                   paste(spec$label[!known], collapse = ", "), ".*")
  }
  knitr::asis_output(paste0(text, "\n"))
}

line_spec <- function(...) tibble::tribble(~key, ~label, ~digits, ~by, ...)

# The alternative text of a chart by year: each series with its last, first,
# highest and lowest figure.
years_alt <- function(d, what, digits = 1) {
  d <- d[is.finite(d$value), ]
  parts <- vapply(unique(as.character(d$series)), function(s) {
    x <- d[d$series == s, ]
    x <- x[order(x$period_end), ]
    n <- nrow(x)
    paste0(gsub("\n", " ", s), ": ", fmt(x$value[n], digits), " in ", x$year[n],
           if (n > 1) paste0(", from ", fmt(x$value[1], digits), " in ", x$year[1],
                             ", between ", fmt(min(x$value), digits), " and ",
                             fmt(max(x$value), digits)) else "")
  }, character(1))
  paste0(what, ". ", paste(parts, collapse = "; "), ".")
}

long_years <- function(d, keys, labels, by = 1) {
  d %>% select(all_of(c("period_end", "year", keys))) %>%
    tidyr::pivot_longer(all_of(keys), names_to = "series") %>%
    mutate(value = value / by, series = factor(series, keys, labels))
}

chart_years <- function(d, keys, labels, unit, type = "line", by = 1, digits = 0, what = unit) {
  x <- long_years(d, keys, labels, by) %>% filter(is.finite(value))
  if (nrow(x) == 0) return(NULL)
  # Bars stand in narrow panels, where only a few names of years have room.
  ticks <- d[order(d$period_end), ]
  most <- if (type == "line") 9 else if (any(nchar(ticks$year) > 4)) 3 else 5
  step <- ceiling(nrow(ticks) / most)
  ticks <- ticks[rev(seq(nrow(ticks), 1, by = -step)), ]
  g <- ggplot(x, aes(period_end, value))
  if (type == "line") {
    g <- g + geom_line(aes(colour = series, linetype = series), linewidth = .8) +
      geom_point(aes(colour = series, shape = series), size = 1.6) +
      scale_colour_accessible() + scale_linetype_accessible() +
      scale_shape_manual(values = c(16, 17, 15, 18, 1, 2))
    if (nlevels(droplevels(x$series)) == 1) g <- g + guides(colour = "none", linetype = "none", shape = "none")
  } else {
    g <- g + geom_col(aes(fill = series), width = 240) +
      facet_wrap(~series, scales = "free_y") +
      scale_fill_manual(values = rep(palette_accessible, 2), guide = "none")
  }
  if (min(x$value) < 0 || type != "line") g <- g + geom_zeroline()
  g + scale_x_date(breaks = ticks$period_end, labels = ticks$year, expand = c(.04, 0)) +
    scale_y_continuous(labels = function(v) {
      # As many decimals as the marks need to differ from what they say.
      fmt(v, if (all(abs(v - round(v)) < 1e-6, na.rm = TRUE)) 0 else max(digits, 1)) }) +
    labs(subtitle = unit, alt = years_alt(x, what, digits)) +
    theme_corporate_design(base_size = 9, axis.title = element_blank(),
                           legend.key.width = grid::unit(2.2, "lines"))
}

# The head of the document: what it is, on whom, and as of when; and the
# running head and foot of the pages after.
report_head <- function(kicker, title, subtitle, running, source) {
  cat("```{=typst}\n",
      "#let ink = rgb(\"#22282E\")\n#let soft = rgb(\"#5C666F\")\n",
      "#let rule = rgb(\"#DCE1E5\")\n#let accent = rgb(\"#C10016\")\n",
      "#set text(font: (\"Segoe UI\", \"Helvetica Neue\", \"Arial\", \"Liberation Sans\"))\n",
      "#show table: set text(size: 8pt)\n#set table(inset: (x: 5pt, y: 2.7pt))\n",
      "#show heading: set block(above: 1.3em, below: 0.7em)\n",
      "#set page(numbering: \"1\",\n  header: context if counter(page).get().first() > 1 [",
      "#set text(size: 7pt, fill: soft)\n#grid(columns: (1fr, auto), [#text(weight: \"bold\", ",
      ts(title), ")], [#text(", ts(running), ")])\n#v(-4pt) #line(length: 100%, stroke: 0.5pt + rule)],\n",
      "  footer: [#set text(size: 7pt, fill: soft)\n#line(length: 100%, stroke: 0.5pt + rule) #v(-2pt)\n",
      "#grid(columns: (1fr, auto), [#text(", ts(source), ")], [#context counter(page).display()])])\n",
      "#text(size: 8pt, tracking: 1.4pt, fill: soft, ", ts(toupper(kicker)), ")\n",
      "#v(1pt)\n#line(length: 100%, stroke: 1.2pt + accent)\n#v(5pt)\n",
      "#{set par(justify: false); text(size: 21pt, weight: \"bold\", hyphenate: false, ", ts(title), ")}\n#v(1pt)\n",
      "#text(size: 9.5pt, fill: soft, ", ts(subtitle), ")\n#v(6pt)\n```\n\n", sep = "")
}

# The notice every report closes with.
report_notice <- paste(
  "Produced by a template of the open-source project fincommons from the",
  "figures companies tagged in their own reports. No market price, estimate or",
  "forecast is used. The indicators are worked out here and are not the",
  "company's own performance measures. A summary of published accounts, without",
  "warranty as to correctness or completeness; not investment advice.")
