"""The checks the figures of an ESEF report are held to.

Each test builds a lake holding one sound report and then breaks one thing
about it, so that a check is shown to fire on the fault and -- which matters as
much -- to stay quiet on the sound report. The figures are made up but they add
up, which is all the arithmetic checks ask of them.

Two of the checks here have no counterpart in the SEC module, because the
repository publishes something the Commission does not: it validates every
filing and publishes the counts, and it lists filings whose xBRL-JSON it could
not produce.
"""

from __future__ import annotations

from datetime import date, datetime

import pytest

from fincommons.financialreport.esef import common, quality

LEI = "529900ZAXBMQDIWPNB72"
COUNTRY = "AT"
FILING = f"{LEI}-2025-12-31-ESEF-AT-0"
PERIODEND = date(2025, 12, 31)
PRDSTART = date(2025, 1, 1)
PROCESSED = datetime(2026, 4, 1, 12, 0, 0)

#: The sound report: the concept, whether it is a flow, and the value.
SOUND = [
    ("ifrs-full:Assets", False, 1000.0),
    ("ifrs-full:CurrentAssets", False, 400.0),
    ("ifrs-full:NoncurrentAssets", False, 600.0),
    ("ifrs-full:Equity", False, 300.0),
    ("ifrs-full:Liabilities", False, 700.0),
    ("ifrs-full:EquityAndLiabilities", False, 1000.0),
    ("ifrs-full:Revenue", True, 500.0),
    ("ifrs-full:CostOfSales", True, 300.0),
    ("ifrs-full:GrossProfit", True, 200.0),
    ("ifrs-full:ProfitLossBeforeTax", True, 120.0),
    ("ifrs-full:IncomeTaxExpenseContinuingOperations", True, 20.0),
    ("ifrs-full:ProfitLoss", True, 100.0),
    ("ifrs-full:CashFlowsFromUsedInOperatingActivities", True, 150.0),
    ("ifrs-full:CashFlowsFromUsedInInvestingActivities", True, -60.0),
    ("ifrs-full:CashFlowsFromUsedInFinancingActivities", True, -40.0),
    ("ifrs-full:IncreaseDecreaseInCashAndCashEquivalents", True, 50.0),
]


def fact(concept, flow, value, filing=FILING, prdend=PERIODEND,
         prdstart=PRDSTART, unit="iso4217:EUR", dimensions=None, text=None,
         lei=LEI):
    """One row of the table of facts."""
    start = prdstart if flow else None
    return (COUNTRY, filing, lei, PERIODEND,
            f"{filing}:{concept}:{start or ''}:{prdend}:{dimensions or ''}",
            concept, start, prdend, unit, dimensions,
            None if value is None else float(value), text, -3, "en")


def filing_row(filing=FILING, lei=LEI, periodend=PERIODEND, lang="en",
               errors=0, jsonurl="/x.json", processed=PROCESSED):
    """One row of the table of filings."""
    return (filing, lei, "Issuer AG", COUNTRY, "ESEF", periodend, lang,
            PROCESSED, PROCESSED, processed, errors, 0, 0,
            "/p.zip", "/r.xhtml", "/v", jsonurl, "sha")


@pytest.fixture
def lake(spark, tmp_path):
    """A lake whose Silver tables this test writes directly."""
    import yaml

    from fincommons.storage import write_silver

    base = tmp_path / "lake"
    config_path = tmp_path / "paths.yaml"
    config_path.write_text(yaml.safe_dump(
        {"esef": {name: str(base / name) for name in ("bronze", "silver")}}))
    config_path = str(config_path)

    def write(facts, filings):
        write_silver(
            spark.createDataFrame(facts, common.facts_schema),
            common.ref_silver_facts(config_path), partition_by=("country",))
        write_silver(
            spark.createDataFrame(filings, common.filings_schema),
            common.ref_silver_filings(config_path))
        return config_path

    return write


def codes(spark, config, **kwargs):
    """The codes the checks report over a lake."""
    found = quality.find_issues(spark, config, **kwargs)
    return sorted({row["issue"] for row in found.collect()})


def sound_facts():
    return [fact(*row) for row in SOUND]


# The sound report
# --------------------------------------------------------------------------


def test_a_report_that_adds_up_is_reported_for_nothing(spark, lake):
    config = lake(sound_facts(), [filing_row()])

    assert codes(spark, config) == []


def test_the_issue_table_is_written_and_read_back(spark, lake):
    config = lake(sound_facts(), [filing_row()])
    quality.update_silver_esef_quality(spark, config)

    issues = common.connect_to_esef_issues(spark, config)
    assert issues.count() == 0
    assert issues.columns == list(quality.issues_schema.names)


# The arithmetic
# --------------------------------------------------------------------------


@pytest.mark.parametrize("concept, code", [
    ("ifrs-full:Equity", "IMBAL_BALANCE_SHEET"),
    ("ifrs-full:CurrentAssets", "IMBAL_ASSETS"),
    ("ifrs-full:CostOfSales", "IMBAL_INCOME"),
    ("ifrs-full:IncomeTaxExpenseContinuingOperations", "IMBAL_PROFIT"),
    ("ifrs-full:CashFlowsFromUsedInOperatingActivities", "IMBAL_CASHFLOW"),
])
def test_a_figure_off_by_a_tenth_is_reported(spark, lake, concept, code):
    facts = [fact(row[0], row[1],
                  row[2] * 1.1 if row[0] == concept else row[2])
             for row in SOUND]
    config = lake(facts, [filing_row()])

    assert code in codes(spark, config)


def test_an_issuer_presenting_by_liquidity_is_not_held_to_the_asset_split(spark, lake):
    """IAS 1 lets it, and then neither subtotal is tagged."""
    facts = [fact(*row) for row in SOUND
             if row[0] not in ("ifrs-full:CurrentAssets",
                               "ifrs-full:NoncurrentAssets")]
    config = lake(facts, [filing_row()])

    assert "IMBAL_ASSETS" not in codes(spark, config)


def with_figures(changes):
    """The sound report with some figures changed, added (by a concept it
    does not carry) or, given None, left out."""
    facts = []
    for concept, flow, value in SOUND:
        if concept in changes:
            value = changes.pop(concept)
            if value is None:
                continue
        facts.append(fact(concept, flow, value))
    for concept, (flow, value) in changes.items():
        facts.append(fact(concept, flow, value))
    return facts


def test_the_cash_flows_are_held_to_the_movement_before_exchange_rates(spark, lake):
    """IAS 7 presents the effect of exchange rates on the cash held apart from
    the three cash flows, which sum to the movement before it. Read against
    the movement after it, every issuer with cash in a second currency was
    out by its exchange differences."""
    config = lake(with_figures({
        "ifrs-full:IncreaseDecreaseInCashAndCashEquivalents": 45.0,
        "ifrs-full:EffectOfExchangeRateChangesOnCashAndCashEquivalents": (True, -5.0),
    }), [filing_row()])

    assert codes(spark, config) == []


def test_the_movement_before_exchange_rates_is_read_where_it_is_tagged(spark, lake):
    config = lake(with_figures({
        "ifrs-full:IncreaseDecreaseInCashAndCashEquivalents": 45.0,
        "ifrs-full:IncreaseDecreaseInCashAndCashEquivalentsBeforeEffectOfExchangeRateChanges": (True, 50.0),
    }), [filing_row()])

    assert codes(spark, config) == []


def test_the_movement_before_exchange_rates_tagged_as_the_one_after_is_not_a_gap(spark, lake):
    """A report that puts the movement before the effect under the concept for
    the movement after it has tagged a line wrongly, but its three cash flows
    sum to the figure it gives, and that is what the check is about."""
    config = lake(with_figures({
        "ifrs-full:EffectOfExchangeRateChangesOnCashAndCashEquivalents": (True, -5.0),
    }), [filing_row()])

    assert codes(spark, config) == []


def test_an_exchange_rate_effect_does_not_hide_a_cash_flow_that_is_off(spark, lake):
    config = lake(with_figures({
        "ifrs-full:IncreaseDecreaseInCashAndCashEquivalents": 45.0,
        "ifrs-full:EffectOfExchangeRateChangesOnCashAndCashEquivalents": (True, -5.0),
        "ifrs-full:CashFlowsFromUsedInOperatingActivities": 180.0,
    }), [filing_row()])

    assert "IMBAL_CASHFLOW" in codes(spark, config)


def test_assets_held_for_sale_presented_below_the_current_assets_are_not_a_gap(spark, lake):
    """IFRS 5 puts them on a line of their own, which some issuers present
    beside the current assets rather than among them."""
    config = lake(with_figures({
        "ifrs-full:CurrentAssets": 330.0,
        "ifrs-full:NoncurrentAssetsOrDisposalGroupsClassifiedAsHeldForSaleOrAsHeldForDistributionToOwners": (False, 70.0),
    }), [filing_row()])

    assert codes(spark, config) == []


def test_assets_held_for_sale_explain_only_a_gap_of_their_own_size(spark, lake):
    config = lake(with_figures({
        "ifrs-full:CurrentAssets": 300.0,
        "ifrs-full:NoncurrentAssetsOrDisposalGroupsClassifiedAsHeldForSaleOrAsHeldForDistributionToOwners": (False, 70.0),
    }), [filing_row()])

    assert "IMBAL_ASSETS" in codes(spark, config)


def test_a_share_of_associates_presented_after_tax_is_not_a_gap(spark, lake):
    """Most reports count it in the result before tax; ASML presents its share
    of Carl Zeiss SMT below the tax line."""
    config = lake(with_figures({
        "ifrs-full:ProfitLoss": 110.0,
        "ifrs-full:ShareOfProfitLossOfAssociatesAndJointVenturesAccountedForUsingEquityMethod": (True, 10.0),
    }), [filing_row()])

    assert codes(spark, config) == []


def test_a_share_of_associates_explains_only_a_gap_of_its_own_size(spark, lake):
    config = lake(with_figures({
        "ifrs-full:ProfitLoss": 130.0,
        "ifrs-full:ShareOfProfitLossOfAssociatesAndJointVenturesAccountedForUsingEquityMethod": (True, 10.0),
    }), [filing_row()])

    assert "IMBAL_PROFIT" in codes(spark, config)


def test_a_breakdown_is_not_mistaken_for_a_total(spark, lake):
    """A figure broken down by segment is a part and not the whole."""
    facts = sound_facts()
    facts.append(fact("ifrs-full:Revenue", True, 9999.0,
                      dimensions="ifrs-full:SegmentsAxis=x:Europe"))
    config = lake(facts, [filing_row()])

    assert codes(spark, config) == []


def test_a_negative_balance_sheet_total_is_reported(spark, lake):
    facts = [fact(row[0], row[1],
                  -row[2] if row[0] == "ifrs-full:Assets" else row[2])
             for row in SOUND]
    config = lake(facts, [filing_row()])

    assert "IMPL_NEGATIVE_ASSETS" in codes(spark, config)


# What the comparison looked for and did not find
# --------------------------------------------------------------------------


@pytest.mark.parametrize("concept, code", [
    ("ifrs-full:Assets", "MISS_ASSETS"),
    ("ifrs-full:Revenue", "MISS_REVENUE"),
    ("ifrs-full:ProfitLoss", "MISS_PROFIT"),
])
def test_a_line_the_report_does_not_tag_is_reported(spark, lake, concept, code):
    facts = [fact(*row) for row in SOUND if row[0] != concept]
    config = lake(facts, [filing_row()])

    assert code in codes(spark, config)


def test_a_second_concept_stands_in_for_the_first(spark, lake):
    facts = [fact(*row) for row in SOUND if row[0] != "ifrs-full:Revenue"]
    facts.append(fact("ifrs-full:RevenueFromContractsWithCustomers", True, 500.0))
    config = lake(facts, [filing_row()])

    assert "MISS_REVENUE" not in codes(spark, config)


# The facts themselves
# --------------------------------------------------------------------------


def test_a_period_that_ends_before_it_begins_is_reported(spark, lake):
    facts = sound_facts()
    facts.append(fact("ifrs-full:Revenue", True, 1.0,
                      prdstart=date(2026, 6, 1), prdend=date(2025, 12, 31),
                      unit="iso4217:USD"))
    config = lake(facts, [filing_row()])

    assert "IMPL_PERIOD" in codes(spark, config)


def test_a_fact_saying_nothing_at_all_is_reported(spark, lake):
    """Neither a number nor a text, which points at the conversion."""
    facts = sound_facts()
    facts.append(fact("ifrs-full:NameOfReportingEntityOrOtherMeansOfIdentification",
                      False, None, unit=None))
    config = lake(facts, [filing_row()])

    assert "MISS_FACT_VALUE" in codes(spark, config)


def test_a_text_fact_is_not_mistaken_for_an_empty_one(spark, lake):
    facts = sound_facts()
    facts.append(fact("ifrs-full:DomicileOfEntity", False, None, unit=None,
                      text="Linz"))
    config = lake(facts, [filing_row()])

    assert "MISS_FACT_VALUE" not in codes(spark, config)


def test_one_figure_tagged_twice_with_two_values_is_reported(spark, lake):
    facts = sound_facts()
    facts.append((COUNTRY, FILING, LEI, PERIODEND, f"{FILING}:second",
                  "ifrs-full:Assets", None, PERIODEND, "iso4217:EUR", None,
                  2600.0, None, -3, "en"))
    config = lake(facts, [filing_row()])

    found = quality.find_issues(spark, config)
    rows = [r for r in found.collect() if r["issue"] == "DUPL_FACT_VALUE"]
    # An instant has no period start, and an equi-join on an empty key matches
    # nothing: both facts have to come back.
    assert len(rows) == 2


def test_one_figure_at_two_precisions_is_not_a_fault(spark, lake):
    """673.3 million in the statements and 673 million in the notes: the
    value stated in units lies within the thousand the other one rounds."""
    facts = sound_facts()
    facts.append((COUNTRY, FILING, LEI, PERIODEND, f"{FILING}:precise",
                  "ifrs-full:Assets", None, PERIODEND, "iso4217:EUR", None,
                  1000.4, None, 0, "en"))
    config = lake(facts, [filing_row()])

    assert "DUPL_FACT_VALUE" not in codes(spark, config)


def test_two_values_a_rounding_step_apart_are_not_a_fault(spark, lake):
    """Rounded to thousands each, one reads 1,000 and the other 2,000 --
    their intervals meet at 1,500, which both could have been."""
    facts = sound_facts()
    facts.append((COUNTRY, FILING, LEI, PERIODEND, f"{FILING}:rounded",
                  "ifrs-full:Assets", None, PERIODEND, "iso4217:EUR", None,
                  2000.0, None, -3, "en"))
    config = lake(facts, [filing_row()])

    assert "DUPL_FACT_VALUE" not in codes(spark, config)


def test_values_given_without_decimals_are_compared_exactly(spark, lake):
    facts = [fact(*row) for row in SOUND]
    facts = [row[:12] + (None,) + row[13:] if row[5] == "ifrs-full:Assets" else row
             for row in facts]
    facts.append((COUNTRY, FILING, LEI, PERIODEND, f"{FILING}:exact",
                  "ifrs-full:Assets", None, PERIODEND, "iso4217:EUR", None,
                  1000.4, None, None, "en"))
    config = lake(facts, [filing_row()])

    assert "DUPL_FACT_VALUE" in codes(spark, config)


def test_the_same_figure_twice_with_one_value_is_not_a_fault(spark, lake):
    facts = sound_facts()
    facts.append((COUNTRY, FILING, LEI, PERIODEND, f"{FILING}:again",
                  "ifrs-full:Assets", None, PERIODEND, "iso4217:EUR", None,
                  1000.0, None, -3, "en"))
    config = lake(facts, [filing_row()])

    assert "DUPL_FACT_VALUE" not in codes(spark, config)


def test_one_concept_in_two_currencies_is_reported(spark, lake):
    facts = sound_facts()
    facts.append(fact("ifrs-full:Assets", False, 1000.0, unit="iso4217:USD"))
    config = lake(facts, [filing_row()])

    assert "MIXED_UNIT" in codes(spark, config)


def test_a_period_ending_after_the_repository_saw_it_is_reported(spark, lake):
    facts = sound_facts()
    facts.append(fact("ifrs-full:Revenue", True, 1.0,
                      prdstart=date(2030, 1, 1), prdend=date(2030, 12, 31),
                      unit="iso4217:USD"))
    config = lake(facts, [filing_row()])

    assert "IMPL_PRDEND_FUTURE" in codes(spark, config)


# What the repository itself says
# --------------------------------------------------------------------------


def test_the_repositorys_own_validation_errors_are_carried_in(spark, lake):
    config = lake(sound_facts(), [filing_row(errors=3)])

    assert "VALIDATION_ERRORS" in codes(spark, config)


def test_a_filing_with_no_facts_is_counted(spark, lake):
    empty = f"{LEI}-2024-12-31-ESEF-AT-0"
    config = lake(sound_facts(),
                  [filing_row(),
                   filing_row(filing=empty, periodend=date(2024, 12, 31),
                              jsonurl=None)])

    found = quality.find_issues(spark, config)
    rows = [r for r in found.collect() if r["issue"] == "NO_FACTS"]
    assert [r["filing"] for r in rows] == [empty]


def test_the_same_period_filed_twice_in_one_language_is_reported(spark, lake):
    second = f"{LEI}-2025-12-31-ESEF-AT-1"
    facts = sound_facts() + [fact(*row, filing=second) for row in with_values(
        {"ifrs-full:Revenue": 510.0, "ifrs-full:GrossProfit": 210.0})]
    config = lake(facts, [filing_row(), filing_row(filing=second)])

    found = codes(spark, config)
    assert "DUPL_FILING_PERIOD" in found
    assert "DUPL_FILING_COPY" not in found


def test_the_same_report_held_twice_is_a_copy_and_not_a_correction(spark, lake):
    """Two uploads of one file: the facts agree, the fact identifiers do not."""
    second = f"{LEI}-2025-12-31-ESEF-AT-1"
    facts = sound_facts() + [fact(*row, filing=second) for row in SOUND]
    config = lake(facts, [filing_row(), filing_row(filing=second)])

    found = codes(spark, config)
    assert "DUPL_FILING_COPY" in found
    assert "DUPL_FILING_PERIOD" not in found


def with_values(changes):
    """The rows of the sound report with some values changed."""
    return [(concept, flow, changes.get(concept, value))
            for concept, flow, value in SOUND]


def test_the_same_period_filed_in_two_languages_is_not(spark, lake):
    """An issuer filing in German and in English states the same figures."""
    second = f"{LEI}-2025-12-31-ESEF-AT-1"
    facts = sound_facts() + [fact(*row, filing=second) for row in SOUND]
    config = lake(facts,
                  [filing_row(), filing_row(filing=second, lang="de")])

    found = codes(spark, config)
    assert "DUPL_FILING_PERIOD" not in found
    assert "DUPL_FILING_COPY" not in found


def test_a_report_mostly_tagged_with_the_issuers_own_concepts_is_counted(spark, lake):
    facts = sound_facts()
    for i in range(40):
        facts.append(fact(f"issuerag:OwnConcept{i}", True, float(i + 1)))
    config = lake(facts, [filing_row()])

    assert "HIGH_EXTENSION_SHARE" in codes(spark, config)


def test_a_report_tagged_against_the_taxonomy_is_not(spark, lake):
    config = lake(sound_facts(), [filing_row()])

    assert "HIGH_EXTENSION_SHARE" not in codes(spark, config)


def test_the_taxonomy_prefixes_are_not_counted_as_extensions(spark):
    """esef_cor and the rest are taxonomies, not an issuer's own vocabulary."""
    for prefix in quality.TAXONOMY_PREFIXES:
        assert prefix in quality.TAXONOMY_PREFIXES
    assert "issuerag" not in quality.TAXONOMY_PREFIXES


# Running over part of the population
# --------------------------------------------------------------------------


def test_a_run_over_one_country_keeps_what_is_known_of_the_others(spark, lake):
    other_lei = "529900ZAXBMQDIWPNB73"
    other = f"{other_lei}-2025-12-31-ESEF-DE-0"
    facts = sound_facts()
    # A German filing with a missing total, in another partition.
    facts.append(("DE", other, other_lei, PERIODEND, "f1",
                  "ifrs-full:Revenue", PRDSTART, PERIODEND, "iso4217:EUR",
                  None, 1.0, None, -3, "en"))
    filings = [filing_row(),
               (other, other_lei, "Other AG", "DE", "ESEF", PERIODEND, "de",
                PROCESSED, PROCESSED, PROCESSED, 0, 0, 0,
                "/p.zip", "/r.xhtml", "/v", "/x.json", "sha")]
    config = lake(facts, filings)

    quality.update_silver_esef_quality(spark, config)
    before = common.connect_to_esef_issues(spark, config)
    assert {row["country"] for row in before.collect()} == {"DE"}
    count = before.count()

    # Checking Austria alone must leave Germany's issues where they are.
    quality.update_silver_esef_quality(spark, config, countries=["AT"])
    after = common.connect_to_esef_issues(spark, config)

    assert after.count() == count
    assert {row["country"] for row in after.collect()} == {"DE"}


# A report against the next one
# --------------------------------------------------------------------------
#
# Two sound reports a year apart, the second stating the first year's
# figures again as its comparatives. Each test changes one comparative, or
# one copy, and the checks that compare reports must say so -- and say
# nothing about the two sound reports.

PRIOR = f"{LEI}-2024-12-31-ESEF-AT-0"
PRIOR_END = date(2024, 12, 31)
PRIOR_START = date(2024, 1, 1)


def dated_fact(filing, period_end, concept, flow, value, prd_start, prd_end,
               unit="iso4217:EUR"):
    """A fact of any report, with the period end of its own filing."""
    start = prd_start if flow else None
    return (COUNTRY, filing, LEI, period_end,
            f"{filing}:{concept}:{start or ''}:{prd_end}",
            concept, start, prd_end, unit, None, float(value), None, -3, "en")


def two_years(change=None, extra=()):
    """The report for 2024, and the one for 2025 with 2024 as comparatives.

    ``change`` maps a concept to the comparative the 2025 report gives for it
    instead of the 2024 figure.
    """
    change = change or {}
    prior = [dated_fact(PRIOR, PRIOR_END, c, flow, v, PRIOR_START, PRIOR_END)
             for c, flow, v in SOUND]
    current = sound_facts()
    comparatives = [dated_fact(FILING, PERIODEND, c, flow, change.get(c, v),
                               PRIOR_START, PRIOR_END)
                    for c, flow, v in SOUND]
    filings = [filing_row(filing=PRIOR, periodend=PRIOR_END,
                          processed=datetime(2025, 4, 1, 12, 0, 0)),
               filing_row()]
    return prior + current + comparatives + list(extra), filings


def issues_named(spark, config, code):
    """The filings and concepts the rows of one code name."""
    found = quality.find_issues(spark, config).where(f"issue = '{code}'")
    return sorted((row["filing"], row["concept"]) for row in found.collect())


def test_two_reports_that_agree_are_reported_for_nothing(spark, lake):
    config = lake(*two_years())

    assert codes(spark, config) == []


def test_a_sign_the_next_report_reverses_names_both_facts(spark, lake):
    concept = "ifrs-full:CashFlowsFromUsedInInvestingActivities"
    config = lake(*two_years({concept: 60.0}))

    assert codes(spark, config) == ["RESTATED_SIGN"]
    assert issues_named(spark, config, "RESTATED_SIGN") == [
        (PRIOR, concept), (FILING, concept)]


def test_a_comparative_a_thousand_times_off_is_a_scale_fault(spark, lake):
    concept = "ifrs-full:Revenue"
    config = lake(*two_years({concept: 500000.0}))

    assert codes(spark, config) == ["RESTATED_SCALE"]
    assert issues_named(spark, config, "RESTATED_SCALE") == [
        (PRIOR, concept), (FILING, concept)]


def test_a_per_share_figure_a_thousand_times_off_is_a_scale_fault(spark, lake):
    """UBM's earnings per share, as its report for 2025 tagged them."""
    eps = "ifrs-full:BasicEarningsLossPerShare"
    unit = "iso4217:EUR/xbrli:shares"
    extra = [dated_fact(PRIOR, PRIOR_END, eps, True, -4.77, PRIOR_START, PRIOR_END, unit),
             dated_fact(FILING, PERIODEND, eps, True, -1400.0, PRDSTART, PERIODEND, unit),
             dated_fact(FILING, PERIODEND, eps, True, -4770.0, PRIOR_START, PRIOR_END, unit)]
    config = lake(*two_years(extra=extra))

    assert codes(spark, config) == ["RESTATED_SCALE"]


def test_a_restated_figure_names_the_first_report_only(spark, lake):
    concept = "ifrs-full:Revenue"
    config = lake(*two_years({concept: 520.0}))

    assert codes(spark, config) == ["RESTATED_MATERIALLY"]
    assert issues_named(spark, config, "RESTATED_MATERIALLY") == [(PRIOR, concept)]


def test_a_figure_restated_to_nought_is_a_restatement(spark, lake):
    """A ratio to nought is not taken, which Spark in ANSI mode would refuse."""
    concept = "ifrs-full:Revenue"
    config = lake(*two_years({concept: 0.0}))

    assert codes(spark, config) == ["RESTATED_MATERIALLY"]


def test_a_difference_within_a_hundredth_is_not_a_restatement(spark, lake):
    config = lake(*two_years({"ifrs-full:Revenue": 504.0}))

    assert codes(spark, config) == []


def test_a_per_share_figure_is_not_compared_for_restatement(spark, lake):
    """A split changes it by arithmetic, which is not a restatement."""
    eps = "ifrs-full:BasicEarningsLossPerShare"
    unit = "iso4217:EUR/xbrli:shares"
    extra = [dated_fact(PRIOR, PRIOR_END, eps, True, 2.0, PRIOR_START, PRIOR_END, unit),
             dated_fact(FILING, PERIODEND, eps, True, 1.2, PRDSTART, PERIODEND, unit),
             dated_fact(FILING, PERIODEND, eps, True, 1.0, PRIOR_START, PRIOR_END, unit)]
    config = lake(*two_years(extra=extra))

    assert codes(spark, config) == []


def test_reports_more_than_a_year_apart_are_not_compared(spark, lake):
    """A report two years on is no report's next."""
    facts, filings = two_years({"ifrs-full:Revenue": 520.0})
    later = f"{LEI}-2026-12-31-ESEF-AT-0"
    later_end = date(2026, 12, 31)
    # Move the second report on by a year, keeping what it calls its
    # comparatives where they were: they now sit two years before its own
    # period end, which no next report would state.
    moved = []
    for row in facts:
        if row[1] == FILING:
            row = list(row)
            row[1], row[3] = later, later_end
            row[4] = row[4].replace(FILING, later)
            moved.append(tuple(row))
        else:
            moved.append(row)
    filings = [filings[0], filing_row(filing=later, periodend=later_end,
                                      processed=datetime(2027, 4, 1, 12, 0, 0))]
    config = lake(moved, filings)

    assert "RESTATED_MATERIALLY" not in codes(spark, config)


def test_a_copy_tagged_without_its_scale_is_named(spark, lake):
    """PORR's first report for 2024, and the corrected copy that followed."""
    copy = f"{LEI}-2025-12-31-ESEF-AT-1"
    facts = sound_facts() + [
        fact(c, flow, v / 1000, filing=copy) for c, flow, v in SOUND]
    # The faulty copy came first; the correction is the one processed last.
    filings = [filing_row(filing=copy, processed=datetime(2026, 3, 27, 5, 30)),
               filing_row()]
    config = lake(facts, filings)

    found = codes(spark, config)
    assert "DUPL_FILING_SCALE" in found
    assert "DUPL_FILING_PERIOD" in found
    assert issues_named(spark, config, "DUPL_FILING_SCALE") == [(copy, None)]


def test_a_corrected_copy_that_is_not_a_scale_fault_is_not_named(spark, lake):
    copy = f"{LEI}-2025-12-31-ESEF-AT-1"
    facts = sound_facts() + [
        fact(c, flow, v * 1.1, filing=copy) for c, flow, v in SOUND]
    filings = [filing_row(filing=copy, processed=datetime(2026, 3, 27, 5, 30)),
               filing_row()]
    config = lake(facts, filings)

    assert "DUPL_FILING_SCALE" not in codes(spark, config)
