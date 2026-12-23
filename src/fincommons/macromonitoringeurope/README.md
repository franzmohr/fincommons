# macromonitoringeurope

The monthly and quarterly macroeconomic series of
[EA-MD-QD](https://arxiv.org/abs/2410.05082) (Barigozzi, Lissona and Tonni)
for the euro area and any European country. The series cover national
accounts, the labour market, credit, labour costs, financial markets,
interest rates, production and turnover, prices, confidence and money.

They are collected from the SDMX services of the publishers, not from the
EA-MD-QD files. Each series is collected as published, and every row of the
table says which series of which publisher it is. Each series can therefore be
watched as it is released, built for a country EA-MD-QD does not cover, and
traced back to its source.

```python
from fincommons import macromonitoringeurope as mme

mme.update_macromonitoringeurope(spark, "paths.yaml", areas="AT")    # one country
mme.update_macromonitoringeurope(spark, "paths.yaml", areas=["EA", "DE", "GR"])

df = mme.connect_to_macromonitoringeurope(spark, "paths.yaml")
mme.monitor(df, "AT")                                  # latest value of every series
mme.panel(df, "AT", "Q", transformed=True)             # EA-MD-QD panel, stationary
mme.indicators("PR")                                   # what each series is and where from
```

The forecasts of the IMF's [World Economic Outlook](#the-world-economic-outlook)
can be collected beside them.

Series of your own -- a nowcast, a forecast, a national series no SDMX
service publishes -- can be added as an [internal data set](#the-internal-data-set).

Without `areas`, a run collects the eleven areas of EA-MD-QD: the euro area,
Austria, Belgium, Germany, Greece, Spain, France, Ireland, Italy, the
Netherlands and Portugal. An area is a country's ISO 3166-1 alpha-2 code or
`EA` for the euro area. Any EU or EEA country, Switzerland or the United
Kingdom can be asked for. Eurostat's `EL` and `UK` are accepted as well.

## Configuration

```yaml
macromonitoringeurope:
  bronze: /data/macromonitoringeurope/bronze
  silver: /data/macromonitoringeurope/silver
```

The Silver layer can also be a catalogue schema, as for the other modules.

## The table

The table has one row per area, indicator and period. Its columns are the
concepts of an SDMX-CSV file, in snake case.

| Column | SDMX concept | Meaning |
|---|---|---|
| `ref_area` | `REF_AREA` | ISO 3166-1 alpha-2 (`AT`, `GR`), or `EA` for the euro area. The table is partitioned by it |
| `indicator` | | the series of the catalogue, its EA-MD-QD mnemonic (`GDP`, `HICPOV`, `TASS_SDB`) |
| `freq` | `FREQ` | `M` or `Q` (`CL_FREQ`) |
| `time_period` | `TIME_PERIOD` | `2024-03`, `2024-Q1` |
| `ref_date` | | the last day of the period, for joining by date |
| `obs_value` | `OBS_VALUE` | the value as published |
| `obs_status` | `OBS_STATUS` | `A` normal, `B` break, `P` provisional, `E` estimated, … (`CL_OBS_STATUS`); Eurostat's flags are mapped to it |
| `unit_measure` | `UNIT_MEASURE` | the publisher's unit code (`CLV20_MEUR`, `I21`, `PC_ACT`, `BAL`) |
| `adjustment` | `ADJUSTMENT` | `N` none, `S` seasonally, `Y` seasonally and calendar adjusted (`CL_ADJUSTMENT`) |
| `dataflow` | `DATAFLOW` | `ESTAT:NAMQ_10_GDP(1.0)`, `ECB:BSI(1.0)`, `OECD.SDD.STES:DSD_STES@DF_CLI(4.1)`, `BIS:WS_SPP(1.0)` |
| `series_key` | | the key the publisher's service takes (`Q.CLV20_MEUR.SCA.B1GQ.AT`) |

The table is described by its data contract,
`fincommons.macromonitoringeurope.silver.macromonitoringeurope`.

**No history is kept** of the published series. A run replaces the Bronze files and the Silver
partition of each area it collects. The table therefore holds every series as
it was last published: a revised quarter replaces the value it had. A series
that cannot be downloaded keeps the file collected before, and so does a
series that the publisher no longer has for an area: the answer does not say
whether it was withdrawn or renamed, so the series stays in the table and
counts as `failed`. To take a series withdrawn for good out of the table,
delete its file in the Bronze layer; the next run no longer counts it.

## Sources

| Group | Series | Publisher, dataflow |
|---|---|---|
| `NA` national accounts | GDP and its expenditure components, consumption by durability, investment by asset, sector ratios | Eurostat `namq_10_gdp`, `namq_10_fcs`, `namq_10_an6`, `nasq_10_ki` |
| `LMI` labour market | employment by industry, hours, unemployment rates, productivity, wages | Eurostat `namq_10_pe`, `namq_10_a10_e`, `une_rt_m`, `namq_10_lp_ulc`, `namq_10_gdp` |
| `CRED` credit | financial assets and liabilities of the economy, corporations, government, households | Eurostat `nasq_10_f_bs` |
| `LC` labour costs | nominal unit labour costs by industry | computed from Eurostat `namq_10_a10` and `namq_10_a10_e` |
| `FM` financial markets | real effective exchange rate, the dollar, share prices | Eurostat `ert_eff_ic_m`, `ert_bil_eur_m`; OECD `DF_FINMARK` |
| `IR` interest rates | 3- and 6-month money market rates, 10-year government bond yield | Eurostat `irt_st_m`, `irt_lt_mcby_m` |
| `IPT` production | industrial production and turnover by main industrial grouping, car registrations | Eurostat `sts_inpr_m`, `sts_intv_m`; ECB `STS` |
| `PR` prices | producer prices, HICP and its special aggregates, GDP deflator, real house prices | Eurostat `sts_inpp_m`, `prc_hicp_minr`, `namq_10_gdp`; BIS `WS_SPP` |
| `CONF` confidence | the Commission's sentiment and confidence indicators, the OECD's business and consumer confidence | Eurostat `ei_bssi_m_r2`; OECD `DF_CLI` |
| `MA` money | currency in circulation, M1, M2 (euro area) | ECB `BSI` |

`indicators()` holds the exact key of every series. The catalogue is the file
`src/fincommons/data/macromonitoringeurope_indicators.csv`.

## How the series differ from EA-MD-QD

- **All 120 series but one are covered.** The unit labour costs of mining
  (`ULCMQ`) have no quarterly source and are left out.
- **The unit labour costs by industry are computed.** Eurostat publishes no
  quarterly ULC by industry. They are computed as compensation per employee
  over real value added per person employed,
  `(D1 / employees) / (real GVA / employment)`. The inputs are in the table as
  group `INPUT`. The level is a ratio, not an index; its growth rate is the
  same.
- **Base years are the current ones.** Volumes are chain-linked to 2020
  (EA-MD-QD has 2015), HICP is 2025 = 100, and production and turnover are
  2021 = 100. The new HICP series by ECOICOP 2 (`prc_hicp_minr`) replaces the
  old one, which ended in December 2025.
- **House prices come from the BIS**, not from FRED's copy of the same series.
- **Nothing is seasonally adjusted by the module.** Credit aggregates and
  producer prices are unadjusted at the source; EA-MD-QD adjusts them itself.
  `adjustment` says how each series is.
- **The euro area is the composition each publisher uses.** Eurostat's
  current euro area (`EA21`), the ECB's `U2`, the OECD's `EA20`, the BIS's
  `XM`; `series_key` says which.
- **Car registrations stop early.** The ECB ended the national series in
  December 2022. `monitor` flags them as stale.
- **One mnemonic differs from the paper.** The paper's `GCFC` is `GFCF`
  (gross fixed capital formation), as in the EA-MD-QD files.

## Transformation codes

The transformation codes and the aggregation over a quarter are those of the
EA-MD-QD release files (03.2026), which hold three sets of codes:

| Set | `transformation=` | Unemployment rates | Interest rates |
|---|---|---|---|
| light, the baseline | `"light"` (default) | level (4) | level (4) |
| heavy | `"heavy"` | change (5) | change (5) |
| BLT | `"blt"` | change (5) | level (4) |

Every other series has the same code in all three sets. The catalogue holds
the euro area's codes (`tcode_light`, `tcode_heavy`, `tcode_blt`). For 38
series the release gives a country of EA-MD-QD a code of its own, chosen by
unit-root tests: employment in the Netherlands is differenced twice, for
instance. `transformation_codes(area, set)` returns the codes of an area with
those taken into account; an area outside EA-MD-QD takes the euro area's.
The series that are not in EA-MD-QD (the inputs of the unit labour costs)
have assumed codes, marked `tcode_source == "assumed"`.

The codes are 1 = 100 log x, 2 = 100 Δ log x, 3 = 100 Δ² log x, 4 = x,
5 = Δx and 6 = Δ²x. As in the release's own routine, a series with a value
that is not positive takes the code without the logarithm (1 → 4, 2 → 5,
3 → 6).

## Panels and monitoring

- **`panel(df, area, "M")`** puts each quarterly value into the last month of
  its quarter, the layout of the EA-MD-QD files, or the first with
  `quarter_month="first"`.
- **`panel(df, area, "Q")`** makes quarters of the monthly series as the
  catalogue's `aggregation` says: car registrations, a flow, are summed;
  every other monthly series is averaged, as in the release. Only complete
  quarters are kept.
- **`transformed=True`** applies the codes of the set `transformation`
  chooses.
- **`monitor(df, area)`** gives, per series:
  - the latest period and value;
  - the latest transformed value (a growth rate for code 2);
  - its status;
  - how many months ago the period ended;
  - whether that is more than six months for a monthly series, or nine for a
    quarterly one.

## The internal data set

**The module does not download internal data,** since what an organisation
keeps of its own differs from one organisation to the next. As with the
proprietary list of [`entitymasterdata`](../entitymasterdata/README.md), it
picks such data up from a folder of the Bronze layer that nothing writes into:

```text
{bronze}/internal/macromonitoringeurope_internal.csv             observations (required)
{bronze}/internal/macromonitoringeurope_internal_indicators.csv  descriptions (optional)
```

The observations are one row per area, indicator and period, in the columns
of the table:

| Column | |
|---|---|
| `ref_area` | The area, a code `check_area` takes (`AT`, `EL`, `EA`). Required. |
| `indicator` | Upper-case letters, digits and underscores. Required. |
| `time_period` | `2026-11` or `2026-Q3`; the form gives the frequency. Required. |
| `obs_value` | The value; empty for a missing one. Required. |
| `obs_status`, `unit_measure`, `adjustment` | Optional; `A`, the description's unit and `N` where left out. |

The descriptions are one row per indicator, in the columns of the catalogue:
`indicator`, and any of `name`, `group`, `class`, `tcode_light`,
`tcode_heavy`, `tcode_blt` (or `tcode` for all three), `aggregation`,
`unit_measure` and `adjustment`. What is not described is taken to be the
series as it is (code 4), averaged over a quarter, in group `INTERNAL`.

```text
ref_area,indicator,time_period,obs_value,obs_status
AT,NOWCAST_GDP,2026-Q4,0.4,E
AT,GDP,2026-Q3,105700.0,P
```

- **An internal series wins in full.** Where the internal data set holds an
  indicator of the catalogue for an area, the published series of that area
  is dropped, not filled in from. The other areas keep theirs. A description
  of such an indicator replaces the catalogue's.
- **The internal rows of an area go in when the area is updated**, and only
  then. In the table their dataflow is `INTERNAL:MME_INTERNAL(1.0)` and their
  series key `{freq}.{indicator}.{ref_area}`.
- **`indicators`, `panel` and `monitor` take `config_path=`** to include the
  internal indicators and their descriptions. The collection asks the
  publishers for the catalogue alone.
- **A file the module cannot take stops the update of the table**
  (`InternalDataError`): a missing or unknown column, an upper-case header, an
  area that is not known, a period that is not SDMX, a series with monthly and
  quarterly periods, a value that is not a number, a period given twice, or a
  description with an unknown column, a code other than 1 to 6, or an
  aggregation other than `mean` or `sum`.

## The World Economic Outlook

The IMF's [World Economic Outlook](https://data.imf.org/en/Datasets/WEO) comes
out in April and October: annual series with forecasts for the current year
and the five after it. The module collects 23 of them for the same areas, into
a table of their own, `weo`.

```python
mme.update_weo(spark, "paths.yaml", areas=["EA", "AT"])

weo = mme.connect_to_weo(spark, "paths.yaml")
mme.weo_panel(weo, "AT")                       # the latest release, one column per series
mme.compare_with_weo(df, weo, "AT")            # forecasts beside the published series
mme.weo_revisions(weo, "AT", "NGDP_RPCH")      # one release beside the next
mme.weo_indicators()                           # what each series is
```

- **Every release is kept**, named `2026-04` or `2026-10`, while the table of
  the published series holds each series as last published. Filter on
  `release` before using the table yourself: each one holds the whole history.
- **The current release is asked for on every run**, and replaced where the
  IMF corrected it. A run between two releases that finds nothing changed
  writes nothing. `update_macromonitoringeurope` does not include it.
- **Earlier releases are collected once, where the IMF still serves them.** In
  December 2026 these were October 2025 and April 2026. Older ones cannot be
  collected any more, so the history begins with the first run.
- **`obs_status` is `F` for a forecast.** The IMF does not flag them; it names
  the last actual year of each series (`latest_actual`), and the years after
  it are forecasts. That year differs between series and countries.
- **Amounts are in full units**: euros, not billions of euros.
- **`dropped` in the outcome names series the release before had** and the
  current one does not. The IMF answers a code it no longer knows without an
  error, so this is how a renamed series shows.

`compare_with_weo` makes real GDP, exports, imports, consumer prices and
unemployment annual, over complete years only, and gives the difference to
the IMF's value. In December 2026, for Austria, Greece and the euro area, the
actual years agreed closely for consumer prices (typically within 0.01
percentage points), unemployment and real GDP (within 0.1). They are further
apart for exports and imports, by several points in single years. Compare a
forecast error with the difference in the actual years before reading
anything into it.

The data is the IMF's. Its [terms](https://www.imf.org/en/about/copyright-and-terms)
ask for attribution, and commercial use may need its permission.

## Running it

One area takes some 130 requests and about ten seconds. A series that fails is
counted in the outcome (`failed`, `failed_sources`) and the run carries on.
`unavailable` counts the series a publisher does not have for the area, which
is no failure.
