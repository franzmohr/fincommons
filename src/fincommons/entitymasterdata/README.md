# Entity master data

Module `entitymasterdata` builds one table that says who the counterparties of a report are: for every legal entity identifier (LEI), the entity's name, country, sector, ultimate parent, fund manager and the markets it operates -- as it stands, and as it stood on any day since its history was begun. A report such as EMIR, SECR or SFTR identifies a counterparty by a code alone; join this table on the LEI to ask which sector is exposed, which group a set of entities belongs to, or which country a position sits in. The approach is based on [Lenoci and Letizia (2021)](https://link.springer.com/chapter/10.1007/978-3-030-66891-4_6): GLEIF says who an entity is and how it is related to other entities, and the registers of the ECB, EIOPA, ESMA, the PRA and the FDIC say what it does.

**At a glance**

- **Sources:** GLEIF Level 1 and Level 2 and GLEIF's MIC-, BIC- and PermID-to-LEI mappings, read from the histories of [`fincommons.gleif`](../gleif/README.md); the ECB's lists of MFIs and investment funds, EIOPA's registers of insurance undertakings and IORPs, ESMA's lists of CCPs, and optionally a proprietary list of your own.
- **GLEIF is received, not downloaded:** this module keeps no copy of GLEIF. It reads the histories of `fincommons.gleif`, and where one has not been built, `update_entitymasterdata` has that module build it; once it exists, carrying it forward is `fincommons.gleif`'s job.
- **Update:** `update_entitymasterdata` downloads every register but GLEIF on each run; run it daily or whenever the registers change.
- **Tables written:** in the Silver layer (the cleaned tables analyses read), `compact` (the entity master data set as it stands, one row per entity), and two histories of one row per version of an entity: `main` (the entity master data set) and `public` (the public sources alone).
- **Needs:** network access to GLEIF, the ECB, EIOPA, ESMA, the Bank of England and the FDIC (no credentials), and a Spark session with Delta. The two histories are Delta tables; `compact` is parquet by default, Delta on request or where the Silver layer is in a catalogue.

## Quick start

1. Add an `entitymasterdata` section to `paths.yaml`, and a `gleif` section for the GLEIF history this module reads:

```yaml
entitymasterdata:
  landing: /data/entitymasterdata/landing
  bronze: /data/entitymasterdata/bronze
  silver: /data/entitymasterdata/silver
gleif:
  landing: /data/gleif/landing
  bronze: /data/gleif/bronze
  silver: /data/gleif/silver
```

2. Create the folders and start Spark:

```python
config_path = "paths.yaml"   # the configuration file, where the paths are specified

from fincommons import entitymasterdata as em

# Create folders for entity master data, unless they already exist
em.create_directory_tree(config_path = config_path)

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

builder = SparkSession.builder \
                    .master("local[20]") \
                    .appName("fincommons") \
                    .config("spark.driver.memory", "15g") \
                    .config('spark.sql.extensions', 'io.delta.sql.DeltaSparkSessionExtension') \
                    .config('spark.sql.catalog.spark_catalog', 'org.apache.spark.sql.delta.catalog.DeltaCatalog')

spark = configure_spark_with_delta_pip(builder).getOrCreate()
```

3. Run the whole pipeline and read the result:

```python
em.update_entitymasterdata(spark, config_path)

em.connect_to_entitymasterdata(spark, config_path) \
    .select("lei", "name", "country", "sector", "ultimate_parent_lei", "mic", "bic", "permid").show(5)
```

The first run downloads every ECB list of PSRIs since 2014, the current lists and registers of the ECB, EIOPA and ESMA and of the FDIC, and the PRA's lists of the past year. Where the GLEIF histories have not been built yet, it has [`fincommons.gleif`](../gleif/README.md#quick-start) begin them from yesterday's publication, which means one full golden copy of each level (Level 1 is about half a gigabyte zipped), and every file of the MIC-, BIC- and PermID-to-LEI mappings GLEIF still holds (the PermIDs some 45 MB a file). Pass `gleif_start_date` to begin the history further back; GLEIF's publications are then read back to that day, which takes longer.

**About the session.**

- The two histories are Delta tables, so the session has to be built with the Delta extensions off-cluster, which needs the `delta-spark` package that comes with the `local` extra; on Databricks Delta is built in and the extra configuration is unnecessary. `compact` is written as parquet unless `file_format = 'delta'` asks for Delta or the configuration file addresses the Silver layer by catalogue name (see [Storage format and catalogue](#storage-format-and-catalogue)); a session built this way reads it either way.
- The cores are stated as `local[20]` rather than through `spark.cores.max`, which only a standalone or Mesos master reads: a session built without a master comes up as `local[*]` and runs a task on every core the machine has, dividing the driver heap -- which in local mode is the memory of the whole run, since the executors live in that JVM -- among all of them. The FIRDS [README](../firds/README.md) says what that costs on a machine with many cores.
- Sizing the cores, the heap and the scratch directory for your machine, and checking that the session got them, is in [Setting up a Spark session](../../../docs/spark-session.md).

**Keeping GLEIF current is `fincommons.gleif`'s job.** Once its histories exist, this module reads them as they stand and does not carry them forward. Run [`gleif.update_gleif` and `gleif.update_gleif_mappings`](../gleif/README.md#running-it-on-a-schedule) before this module on each scheduled run, so that it reads GLEIF's newest state:

```python
from fincommons import gleif

gleif.update_gleif(spark, config_path, start_date="2025-01-01")
gleif.update_gleif_mappings(spark, config_path)
em.update_entitymasterdata(spark, config_path)
```

## What you get

Three tables in the Silver layer, built as the FIRDS and GLEIF histories are:

| Table | Where | What it is | Read with |
| --- | --- | --- | --- |
| `compact` | `{silver}/compact` | The entity master data set as it stands, one row per entity: the public data with a proprietary list in front of it, plus two catch-all entities. | `connect_to_entitymasterdata(spark, config_path)` |
| `main` | `{silver}/main` | The history of the entity master data set: one row per version of an entity. `compact` is its versions in force. | `connect_to_entitymasterdata(spark, config_path, "main")` |
| `public` | `{silver}/public` | The history of the public sources alone, combined; the table an organisation without a list of its own would already query. | `connect_to_entitymasterdata(spark, config_path, "public")` |

`compact` is what a report joins its counterparties to; read a history where a report should be described as of its own date (see [What held on a day](#what-held-on-a-day)).

### The entity master data set (`compact`)

One row per entity in force: one per LEI, plus every entity of the proprietary list that has no LEI.

| Column | Content |
| --- | --- |
| `entity_key` | The key of the entity: its LEI, or `internal:` and the `internal_id_1` of an entity the proprietary list holds without one. It is the same in every build and in `main`, so it can be stored elsewhere as a reference. It changes only when the entity itself is known by something else: an internal entity that receives an LEI is known by the LEI from then on. |
| `lei` | The lei of the entity, where it has one. |
| `internal_id_1` to `internal_id_4` | The identifiers of the proprietary list, empty where there is none. |
| `mic` | The market identifier codes (MIC, ISO 10383) of the markets the entity operates, a sorted list, from GLEIF's MIC-to-LEI mapping; empty where there is none. |
| `bic` | The business identifier codes (BIC, ISO 9362) SWIFT assigned to the entity and its branches, a sorted list, from GLEIF's BIC-to-LEI mapping; empty where there is none. |
| `permid` | The PermID LSEG gives the entity, from GLEIF's PermID-to-LEI mapping; empty where there is none. |
| `name` | The legal name of the entity. |
| `country` | The ISO-2 code of the country of its legal address. |
| `sector`, `subsector` | What the entity does, see [Sectors](#sectors-and-which-register-wins). |
| `ultimate_parent_lei` | The lei of the entity that ultimately consolidates it. |
| `amc` | For a fund, the lei of the company that manages it. |
| `if_policy`, `if_type`, `if_ucits_compl` | For a fund, its investment policy, whether it is an ETF or a PEF, and whether it is UCITS compliant. They are filled for every entity the ECB fund register covers, including one another register describes -- a money market fund, say, whose `sector` is `MMF`. |

Two catch-all entities that no register carries are always in it:

| `lei` | `name` | Constant | Use |
| --- | --- | --- | --- |
| `XOTHERX0000000000064` | `Other` | `LEI_OTHER` | collects what an aggregation does not show on its own -- the EMIR and SFTR data quality monitoring files the reporting counterparties below its top fifteen under it |
| `XUNKNOWNX00000000025` | `Unknown` | `LEI_UNKNOWN` | an entity that could not be identified |

### The two histories (`main` and `public`)

**One row per version of an entity:** a new version begins whenever anything the table states about the entity changes. Each version carries the columns of `compact` and four columns of bookkeeping, as the FIRDS history and the GLEIF history do:

| Column | Content |
| --- | --- |
| `record_hash` | A SHA-256 digest of what the version states; a new version begins where it changes. |
| `valid_from` | The first day the version held: the day of the build that first described the entity this way. |
| `valid_to` | The last day it held, both days inclusive; empty while it is in force. |
| `latest_record` | Whether it is the newest version of its entity, one that has ended included. |

- **`main`** is keyed by `entity_key`: the LEI, or `internal:` and the `internal_id_1` of an entity the proprietary list holds without one.
- **`public`** is keyed by `lei`. It has no `internal_id_*` columns, which the entity master data set itself adds, and it has `ref_date`: the reference date of the GLEIF data the build that began the version was made from -- the day of the latest publication the history of [`fincommons.gleif`](../gleif/README.md) had applied. The reference date is kept with a version but is not part of what it states, so a newer publication of GLEIF that changed nothing about an entity begins no version of it. The columns stand in the order of `PUBLIC_HISTORY_COLUMNS`.

How a build is set against a history, and what that makes of an entity that changed, ended or came back, is under [The histories](#the-histories).

### Sectors

| Register | `sector` |
| --- | --- |
| ESMA list of CCPs | `CCP`, with the type of CCP as `subsector` (`EUCCP`, `T1CCP` or `T2CCP`) |
| EIOPA insurance undertakings | `INUN`, unless the undertaking's own registration has ended (see [EIOPA data](#13-eiopa-data)) |
| EIOPA IORPs | `ORPI`, unless the registration has ended |
| ECB MFIs | `CB`, `CDTI`, `OFI` or `MMF`, after the category of the register, and `MFI` where the category is not one of the four |
| PRA banks and building societies, FDIC insured institutions | `CDTI`, as for a credit institution on the ECB's list; below the ECB MFIs, the FDIC above the PRA |
| PRA designated investment firms | `IFRM`, at the rank of the PRA's other lists |
| ECB investment funds | `IF`, with `UCIT`, `AIFD` or `INVF` as `subsector` after what the register says about UCITS compliance |
| GLEIF Level 1, entity category `FUND` | `IF`, with `GLEIF` as `subsector`, for a fund no register above describes |

An entity on more than one register takes the sector of the one higher in this table; see [Sectors and which register wins](#sectors-and-which-register-wins). An entity no register covers, and GLEIF does not categorise as a fund, has an empty `sector`.

### How it joins

- `lei`, `ultimate_parent_lei` and `amc` join to the LEI of a counterparty in a report, and to `lei`, `start_lei` and `end_lei` of [`fincommons.gleif`](../gleif/README.md#what-you-get).
- Each code in `mic` joins to `mic` of GLEIF's MIC-to-LEI table and to `trading_venue` of [FIRDS](../firds/README.md).
- Each code in `bic` joins to a counterparty a payment or a report names by BIC, and `permid` to data from LSEG.

### The data contracts

What the columns of the three tables hold, and what a reader may rely on, is stated by their data contracts in the Open Data Contract Standard, `data/contract_entitymasterdata_silver_public.yaml`, `data/contract_entitymasterdata_silver_main.yaml` and `data/contract_entitymasterdata_silver_compact.yaml`, which `data/product_entitymasterdata.yaml` names as the output ports of the module, the public history first since the main one is built from it. They are the one place the columns are described -- `fincommons.describe_column("sector", dataset="entitymasterdata")` reads its answer from there -- and the tests hold `PUBLIC_HISTORY_COLUMNS`, `MAIN_HISTORY_COLUMNS` and `COLUMNS` to them.

- **Both histories** are keyed by their key and `valid_from`, and their contracts hold them to one version per key and day, at most one version in force and exactly one latest version per key, and versions of a key that neither end before they begin nor overlap.
- **The public history** is held besides to a `sector` and a `subsector` from the vocabulary under [Sectors](#sectors), and a subsector only for a CCP, a fund or a bank of the PRA's or the FDIC's list.
- **The main history** is held to the two catch-all entities being in force. Its sectors are not checked, because a proprietary list may describe an entity in a vocabulary of its own.
- **`compact`** is keyed by `entity_key`, and its contract holds it to one row per key, one row per LEI where there is one, and the two catch-all entities. `lei` is no key of it, since an entity of the proprietary list may have none.
- **Measured:** built on 27 November 2026 from the registers then in the Bronze layer and the GLEIF history, the public table held 3,508,564 entities and the main one 3,508,566, and every rule held. That was the table of one row per entity that `compact` now is; the histories have not been measured on the full registers yet.
- **The fund columns** keep what the ECB register says where the module does not abbreviate it: `if_ucits_compl` holds `Non-UCITS compliant, other than AIF` for 317 funds, and `if_policy` the register's own words (`Bonds`, `Equities`, `Mixed`, `Real estate`, ...).

## Common tasks

**Read the entity master data set, or its histories.**

```python
em.connect_to_entitymasterdata(spark, config_path)            # as it stands, one row per entity
em.connect_to_entitymasterdata(spark, config_path, "main")    # its history
em.connect_to_entitymasterdata(spark, config_path, "public")  # the history of the public sources alone
```

<a id="what-held-on-a-day"></a>**What held on a day.** `entities_on` reads the version of every entity that held on the day from a history, `main` unless `"public"` is asked for, so that the counterparties of a report can be described as of its own reference date:

```python
import datetime

entities = em.entities_on(spark, config_path, datetime.date(2026, 6, 30))
report.join(entities.select("lei", "sector"), report.counterparty_lei == entities.lei, "left")
```

A day before a history begins finds no entity in it. `main` begins with its first build, since the proprietary list keeps no past of its own; `public` with the first day it was built for, or, rebuilt, the first snapshot the Bronze layer holds.

**Build the public history from every snapshot the Bronze layer holds.** The first time, or to take in a day before the last one applied:

```python
em.rebuild_entitymasterdata_history(spark, config_path)
```

**Give the counterparties of a report a sector.** Join on the LEI; `report` stands for any data frame with a column `counterparty_lei`.

```python
entities = em.connect_to_entitymasterdata(spark, config_path) \
    .select("lei", "name", "country", "sector", "ultimate_parent_lei")
report.join(entities, report.counterparty_lei == entities.lei, "left")
```

**Find the operator of a market.**

```python
from pyspark.sql import functions as F

em.connect_to_entitymasterdata(spark, config_path) \
    .where(F.array_contains("mic", "XWBO")).select("lei", "name", "mic").show()
```

**The registers as they stood on a day.** `entities_as_of` combines the latest snapshot of every register on or before the day by the rules of the public table, and also returns which snapshot each register was read from (`None` where it had none by then). It works from the Bronze layer alone, while `entities_on` reads what the history recorded; for a day the public history covers, the two agree.

```python
import datetime

entities, used = em.entities_as_of(spark, config_path, datetime.date(2026, 6, 30))
```

**Count the entities of every sector over time, and render the sector report.**

```python
em.write_sector_counts(spark, config_path)
```

```bash
FINCOMMONS_CONFIG=/path/to/paths.yaml quarto render entitymasterdata-sector-report.qmd
```

**Put your own list in front of the public data.** Save it as `{bronze}/internal/entitymasterdata_internal.csv` (columns in [The proprietary list](#the-proprietary-list)) and carry `main` forward, which rewrites `compact` as well. A list corrected later on the same day replaces what the day recorded rather than adding a version:

```python
em.update_silver_entitymasterdata(spark, config_path)
```

**Store `compact` as Delta.** The histories are Delta tables whatever is asked.

```python
em.update_entitymasterdata(spark, config_path, file_format = "delta")
```

**Begin the GLEIF history further back.** Where the histories of [`fincommons.gleif`](../gleif/README.md) have not been built, the update begins them from yesterday's publication; give an earlier day to have GLEIF's publications read back to it. Once the history exists, the day decides nothing.

```python
em.update_entitymasterdata(spark, config_path, gleif_start_date = "2025-01-01")
```

## Running it on a schedule

`update_entitymasterdata` runs the whole pipeline:

1. GLEIF, from [`fincommons.gleif`](#11-gleif-from-fincommonsgleif): its histories are read as they stand, and begun by that module where they have not been built;
2. the downloads that can be automated ([Sources](#1-sources-and-the-landing-zone));
3. the import of everything the landing zone holds into the Bronze layer ([The Bronze layer](#2-the-bronze-layer));
4. the public history, then the history of the entity master data set and `compact` ([The public table](#3-the-public-table), [The final table](#4-the-final-table)), each carried forward to the day of the run.

```python
from fincommons import gleif

gleif.update_gleif(spark, config_path, start_date="2025-01-01")
gleif.update_gleif_mappings(spark, config_path)
em.update_entitymasterdata(spark, config_path)
```

- **GLEIF is received, not downloaded.** A GLEIF history that is held is read as it stands and not carried forward, so run [`gleif.update_gleif` and `gleif.update_gleif_mappings`](../gleif/README.md#running-it-on-a-schedule) first, as above, so that this module reads their newest state. A history that has not been built is begun by `fincommons.gleif` from `gleif_start_date`, yesterday by default; its failure stops the update, since the table cannot be built without GLEIF. The history of a mapping that cannot be built is logged and leaves its column -- `mic`, `bic` or `permid` -- empty.
- **Every other register is downloaded on each run:** the list of CCPs and the registers of the ECB, EIOPA, the PRA and the FDIC.
- **Their download failures do not stop it.** A register whose download fails is logged as an error and the update carries on with the register the Bronze layer already holds -- so a cluster without internet access, a host that is down or a page that has changed does not stop the update.
- **`file_format`** is passed on to `compact`, so its storage format is chosen here as well; the histories are Delta tables. The tables are checked before anything is downloaded, so that a format `compact` refuses, or a table written before the histories, does not surface only after the downloads.
- **A run carries each history forward to the day it runs on.** A second run on the same day replaces what the first recorded rather than adding to it, so a run can simply be repeated. Run it once a day at most where a version should mean a day; a register downloaded on a Friday that changed on the Tuesday is a version of the Friday.

## How it works

### 1 Sources and the landing zone

**Every register but GLEIF can be fetched over the network, and `update_entitymasterdata` does so on every run; a register can still be placed in the landing zone by hand.** A register whose download fails is logged as an error and the update carries on with the register the Bronze layer already holds. **Only GLEIF is required.** A register the Bronze layer has never held -- because its site refuses the download from where the pipeline runs, say -- is left out with a warning, and the table is built from GLEIF and the registers there are; its entities are described by the other registers, or by none, until it is imported. Where a site cannot be reached at all, placing its register here by hand is the way to bring it in. A register placed by hand goes under the names given below: the Bronze import reads the reference date off the name of the file, so the name is what dates the register.

The registers stored by hand as workbooks have to be saved as `.xlsx`. The legacy `.xls` format is not read -- doing so needs a package `fincommons` does not depend on -- and neither is anything else. A file the import leaves alone is named in a warning rather than passed over in silence, because in a folder filled by hand the likeliest reason for a file of the wrong kind is the register having been saved in the wrong format.

| Register | Download | Landing folder | File name |
| --- | --- | --- | --- |
| ECB investment funds | `download_ecb_investment_fund` | `ecb/investment_fund` | `IF_<year>_<month>.xlsx`, `IF_<year>_Q<quarter>.xlsx` |
| ECB MFIs | `download_ecb_mfi` | `ecb/mfi` | `<YYYYMMDD>.csv` (or `YYYYMMDD.xlsx` by hand) |
| ECB FVCs | `download_ecb_fvc` | `ecb/fvc` | `FVC_<year>_Q<quarter>.xlsx` |
| ECB PSRIs | `download_ecb_psri` | `ecb/psri` | `PSRIs_<year>.xlsx`, `PSRIs_<year>_H<half>.xlsx` |
| EIOPA insurance undertakings | `download_eiopa_insurance_undertaking` | `eiopa/insurance_undertaking` | `<YYYYMMDD>.csv` |
| EIOPA IORPs | `download_eiopa_iorp` | `eiopa/iorp` | `<YYYYMMDD>.csv` |
| ESMA CCPs | `download_esma_ccp` | `esma/ccp` | `YYYYMMDD.csv` |
| PRA banks | `download_pra` | `pra/bank` | `YYYYMMDD.csv` (the day the list is "as at") |
| PRA building societies | `download_pra` | `pra/building_society` | `YYYYMMDD.csv` |
| PRA designated investment firms | `download_pra` | `pra/investment_firm` | `YYYYMMDD.csv` |
| FDIC insured institutions | `download_fdic` | `fdic/institution` | `YYYYMMDD.csv` |

The folders are below the `landing` path of the `entitymasterdata` section.

**A download either leaves the file it was asked for or leaves nothing at all.** The landing zone is not a scratch directory -- the Bronze import reads the reference date off the name of a file, so a file under the name of a register is a claim that the register is there.

- An error answer from the server is therefore raised rather than stored, and so is an answer that does not open as an archive, which is what a stale link, a proxy or a login wall returns with a success status.
- The bytes are written under a name ending in `.part` and given the name the Bronze import looks for only once they are all there, so an interrupted download leaves nothing behind either.
- Requests carry a timeout, so a stalled connection does not hold the run indefinitely.

An error page stored under the name of a register would break the Bronze import, and -- since a file that cannot be read stays in the landing zone by design -- every later run as well, including the import of the other registers, until it is removed by hand.

#### 1.1 GLEIF, from fincommons.gleif

**This module keeps no copy of GLEIF: the names, countries and parents of the entities are read from the history of [`fincommons.gleif`](../gleif/README.md), and the MICs, BICs and PermIDs from its histories of GLEIF's mappings.** The configuration file therefore needs a `gleif` section. GLEIF Level 1 links an LEI to the name and the country of the entity it identifies; Level 2 holds the relationships between legal entities, from which the module takes the ultimate parent of an entity and, for a fund, the company that manages it. They are read as they stand for the public table, and as they stood on a day for `entities_as_of` and the sector counts; for a day before the history was begun, the state it was begun with is read.

**Where a history has not been built, `update_entitymasterdata` has `fincommons.gleif` build it** -- `take_gleif` calls `gleif.update_gleif` from `gleif_start_date`, yesterday by default, and `gleif.update_gleif_mapping` for each mapping. Where it has been built, nothing is downloaded: carrying it forward is that module's business. `gleif_history_held` says whether the history is there; a build that is asked for without it raises `FileNotFoundError` naming the functions that build it.

The MICs, BICs and PermIDs are not needed to build the table, so the history of a mapping that cannot be built does not stop the update: its column is left empty and a warning says so.

#### 1.2 ECB data

The ECB's page of the [lists of financial institutions](https://www.ecb.europa.eu/stats/financial_corporations/list_of_financial_institutions/html/index.en.html) links each list under a name that changes with the list, so the downloads read the current link off the page rather than keeping an address. The lists of investment funds, FVCs and PSRIs come as zip archives of workbooks, one per period, and are replaced as new lists are published. The download takes the latest archive and puts into the landing zone each workbook whose period the Bronze layer does not hold yet, under the name the ECB gives it. A run after the first therefore unpacks only the lists published since.

##### 1.2.1 Investment funds

```python
em.download_ecb_investment_fund(config_path)
```

The latest archive of a single year ("IFs Overview 2026") is taken; the page also links archives of several years, which hold no newer list. The list is published per month or per quarter and the name of the workbook states which, as `IF_<year>_<month>.xlsx` or `IF_<year>_Q<quarter>.xlsx`. The reference date of the Bronze file is the last day of that period. By hand: unzip the archive and save the workbooks in `{landing zone of entitymasterdata}/ecb/investment_fund`.

##### 1.2.2 Monetary financial institutions

```python
em.download_ecb_mfi(config_path)
```

The ECB publishes a [daily list of MFIs](https://www.ecb.europa.eu/stats/financial_corporations/list_of_financial_institutions/html/daily_list-MID.en.html), the "Full Dataset" of the day as `mfi_csv_<YYMMDD>.csv`. The download stores it in `{landing zone of entitymasterdata}/ecb/mfi` as `<YYYYMMDD>.csv`, unaltered, and does not fetch a day the Bronze layer holds. The file is text separated by tabs and encoded in UTF-16, which is why it used to be opened in a spreadsheet and saved as a workbook; the import reads it as it is, and still reads a workbook `YYYYMMDD.xlsx` stored by hand.

Every column is imported as text, as the register writes it. A postcode is not a number: read as one, `00187` loses its leading zero and `1012 AB` becomes a missing value.

##### 1.2.3 Financial vehicle corporations

```python
em.download_ecb_fvc(config_path)
```

The quarterly lists of financial vehicle corporations engaged in securitisation, `FVC_<year>_Q<quarter>.xlsx`, from the latest archive of a single year, stored in `{landing zone of entitymasterdata}/ecb/fvc`. Each is imported under the last day of its quarter.

##### 1.2.4 Payment statistics relevant institutions

```python
em.download_ecb_psri(config_path)
```

The lists of payment statistics relevant institutions -- payment service providers and payment system operators -- yearly until 2021, `PSRIs_<year>.xlsx`, and half-yearly since, `PSRIs_<year>_H<half>.xlsx`, all in one archive and stored in `{landing zone of entitymasterdata}/ecb/psri`. The first run puts every list since 2014 into the landing zone. Each is imported under the last day of its period, and with the columns as that list names them: the lists until 2021 spell `Country of residence` and have a column `PSP Geo Scope`, the later ones spell `Country of Residence`.

The FVCs and the PSRIs are imported into the Bronze layer but not yet part of the entity master data set: where they rank among the other registers in the field `sector` is still to be decided.

#### 1.3 EIOPA data

**EIOPA's registers are exported as CSV by sending the page's form back, as the "CSV" link would.** EIOPA's registers are SharePoint pages whose export is not a link to a file but a postback of the page's form. The download reads the page for its form -- the view state and the other hidden fields -- and sends it back as the "**CSV**" link would, then stores the answer in the landing zone as `<YYYYMMDD>.csv` under the day of the download. A second download on the same day replaces the first. EIOPA's gateway now and then answers an export with `403 Forbidden` that it serves a moment later, so an export turned away is asked for again from a fresh page, three times at most, thirty seconds apart.

**An incomplete export is refused.** From 12 to 17 December 2026 EIOPA served the insurance undertakings without Belgium, Romania and parts of other countries, and an entity the register lacks loses its sector. An export that lacks more than `EIOPA_MAXIMUM_LOSS` (5 per cent) of the entities of the newest snapshot in the Bronze layer, or every entity of a home country with at least `EIOPA_COUNTRY_MINIMUM` (5), is therefore not stored; the update logs an error and goes on with the snapshot held. Where EIOPA did remove that many, store the export by hand, which is not compared. A snapshot imported before this check stays: to correct the days built from one, move its file out of the Bronze folder and rebuild the history.

**An entity whose registration has ended is no insurer or pension fund any more.** EIOPA keeps it on the register, and in December 2026 992 of the 3,669 undertakings with an LEI had ended theirs, some ten years before. An undertaking is judged by its entries as a domestic undertaking or third-country branch, and by all its entries where it has none of these: it stands while one of them has no end date or one after the reference date of the register.

The CSV export is taken rather than the Excel one because the workbook stores an LEI made of digits alone as a number, and a twenty-digit number does not survive that: in the register of insurance undertakings of 28 October 2026, 276 LEIs came out of the workbook as `31570010000000098304`, `31570010000000000000` and the like -- several undertakings under one LEI -- and 337 in the register of IORPs. The CSV export writes every value as the register holds it. It is imported as text, every column; its dates, written day first with a time and now and then as ISO 8601 in the same column, are read into `YYYY-MM-DD`.

By hand: click "**CSV**" on the page and store the file under the current date, `YYYYMMDD.csv`. A workbook `YYYYMMDD.xlsx` from the "Excel" link is still read, with the LEIs it has lost.

##### 1.3.1 Insurance undertakings

```python
em.download_eiopa_insurance_undertaking(config_path)
```

From the [register of insurance undertakings](https://register.eiopa.europa.eu/registers/register-of-insurance-undertakings), into `{landing zone of entitymasterdata}/eiopa/insurance_undertaking`.

##### 1.3.2 Institutions for Occupational Retirement Provision

```python
em.download_eiopa_iorp(config_path)
```

From the [register of institutions for occupational retirement provision](https://register.eiopa.europa.eu/registers/register-of-institutions-for-occupational-retirement-provision), into `{landing zone of entitymasterdata}/eiopa/iorp`.

#### 1.4 ESMA data: CCPs

```python
em.download_esma_ccp(config_path)
```

**ESMA's two pdf lists of central counterparties (CCPs) are read for the CCPs that are current, with their Tier, and stored as a dated csv file.** ESMA publishes the CCPs authorised in the Union and the third-country CCPs recognised to offer their services in it, with the Tier each of them is in, as two pdf files at fixed addresses, `ESMA_EU_CCP_URL` and `ESMA_TC_CCP_URL`:

* [CCPs authorised under EMIR](https://www.esma.europa.eu/sites/default/files/library/ccps_authorised_under_emir.pdf), and
* [third-country CCPs recognised under EMIR](https://www.esma.europa.eu/sites/default/files/library/third-country_ccps_recognised_under_emir.pdf).

`download_esma_ccp` reads Table 1 of both and stores the CCPs that are current as `YYYYMMDD.csv` under the day of the download, as EIOPA's registers are stored, with the columns `LEI`, `SECTOR` (always `CCP`) and `SUBSECTOR` (`EUCCP`, `T1CCP` or `T2CCP`). It runs inside `update_entitymasterdata`.

The tables are read for where their text stands, not for their words alone:

* **A withdrawn CCP is struck through.** ESMA leaves a CCP whose authorisation or recognition was withdrawn in the table and crosses its row out -- the British CCPs since Brexit, the Indian ones since 2023. The strike-through is not a property of the text but a thin bar drawn through it, so the reader compares the bars of a page with the position of each LEI. A CCP withdrawn and recognised again stands in the table twice, crossed out and not, and counts as current.
* **An LEI is joined where the table wraps it.** The LEI column is narrow, and an LEI is often split over two lines. The pieces are joined where they stand one below the other, and only where the result has the check digits of an LEI (ISO 17442), so that a wrong join yields no LEI rather than a false one.
* **The Tier is read off the row** of a recognised third-country CCP. LCH Ltd and ICE Clear Europe, no longer authorised in the Union, are current in the second list as CCPs of Tier 2.

**A list that looks wrong is refused, and the one held is kept.** In October 2026 the lists named 15 current EU CCPs, 39 of Tier 1 and 2 of Tier 2. A list read as naming fewer than `ESMA_CCP_MINIMUM` -- five and ten -- or a current third-country CCP without a Tier is refused, since that is a layout the reader no longer understands rather than a market without CCPs. Nothing is stored then, the failure is logged as an error, and the update carries on with the list the Bronze layer already holds.

**The Bronze layer is the only record of how the lists changed.** Like every other register the file leaves the landing zone once the Bronze import has read it, and the Bronze layer keeps one list per day of download, the latest of which is current. ESMA publishes only the current lists and dates neither, so the lists kept are the only record of how they changed: a list replaced at ESMA cannot be fetched again. A list stored under the undated name `ccp_list` by an earlier version is renamed to the day it was last written on the next import, in the landing zone and in the Bronze layer; where a dated list of that day is already there, the import stops and names both rather than dropping either.

The list used to be taken from a reviewed copy kept by hand on GitHub. Reading ESMA's lists added six CCPs that copy lacked: CCP.RO Bucharest, authorised in July 2026, and CDS Clearing, Nasdaq Dubai, Dubai Clear, Dubai Commodities Clearing and the Clearing Corporation of India, recognised -- or recognised again -- since it was last updated. A list kept by hand can still be stored as `YYYYMMDD.csv` in `{landing zone of entitymasterdata}/esma/ccp`.

#### 1.5 PRA data: banks, building societies and investment firms

```python
em.download_pra(config_path)
```

**The Bank of England publishes the firms the PRA regulates as csv files linked from [one page](https://www.bankofengland.co.uk/prudential-regulation/authorisations/which-firms-does-the-pra-regulate), `PRA_LISTS_URL`.** The lists of banks and of building societies come out monthly, under names that carry the month (`banks-list-2612.csv`); the list of designated investment firms is replaced when it changes. Since June 2025 these three carry the LEI of each firm, which is what the module joins them to GLEIF on. The lists of insurers and of credit unions carry none, and are not read.

* **A list is stored under the day it says it describes**, its "as at" line, as `YYYYMMDD.csv`. The page links the lists of the past year, so a first run brings in a year of them; a list whose month the Bronze layer already holds is not fetched again.
* **A list holds several tables**, each under a heading of its own: the banks incorporated in the UK, those incorporated elsewhere that take deposits through a UK branch, those of Gibraltar, and those of the EEA in supervised run-off. The Bronze import reads them into one, with the heading in `Section`. A bank with a UK branch stands under the LEI of its head office, which is the entity that holds the authorisation and so the one described.
* **A link the page has but the Bank does not serve** is logged as a warning and the other lists are fetched all the same.

Banks and building societies get the sector `CDTI`, as credit institutions on the ECB's list do, designated investment firms `IFRM`.

#### 1.6 FDIC data: insured institutions

```python
em.download_fdic(config_path)
```

**The FDIC's [BankFind API](https://api.fdic.gov/banks/docs/), `FDIC_INSTITUTIONS_URL`, lists every institution the FDIC insures, with its LEI where the FDIC knows one and the RSSD ID the Federal Reserve knows it by.** The active institutions are stored as `YYYYMMDD.csv` under the day of the download, with the fields `FDIC_FIELDS`. The API answers today's state only, so the files kept are the only record of how the list changed, as for EIOPA's registers. An answer with fewer than `FDIC_MINIMUM` institutions (3,000; the FDIC insured some 4,200 in December 2026) is refused.

Every class of institution the FDIC insures takes deposits, so every one gets the sector `CDTI`. In December 2026 the FDIC knew the LEI of 2,281 of its 4,197 active institutions; the others, mostly small community banks, are not in the table, as an entity without an LEI never is. The Federal Reserve's National Information Center publishes a wider set, holding companies included, but its bulk download is behind a CAPTCHA, so it cannot be fetched by a pipeline.

### 2 The Bronze layer

**`update_from_landing_to_bronze` brings every register the landing zone holds into parquet, one entry per register and reference date, and removes a file from the landing zone only once it has been written.**

```python
em.update_from_landing_to_bronze(config_path)
```

A file that cannot be read stays where it is, rather than leaving a gap in the Bronze layer that nothing points at, and stops the import of its own register. The other registers are imported all the same, since EIOPA's and ESMA's lists cannot be downloaded again for a day gone by; the run then raises, naming every register that failed. Every register is small enough to be read without a Spark session; GLEIF, the one that is not, does not pass through this module's Bronze layer at all.

### 3 The public table

```python
em.update_silver_entitymasterdata_public(spark, config_path)
```

**`update_silver_entitymasterdata_public` combines the most recent version of every register in the Bronze layer into one row per lei, and carries the history `public` forward by it** -- stored in the Silver layer under `{silver layer of entitymasterdata}/public` (see [The histories](#the-histories)).

* `day`: The day the build describes. Where it is left out, the latest snapshot of every register is combined and the build is dated today. Where it is given, the registers are combined as they stood on that day, by `entities_as_of`.

What each source supplies:

- **GLEIF Level 1** supplies the row itself, with the name and the country, and the sector `IF` of a fund no register describes.
- **The sectoral registers** supply `sector` and, where they have one, `subsector` (table in [Sectors](#sectors)).
- **GLEIF Level 2** supplies `ultimate_parent_lei` and `amc`.
- **GLEIF's MIC-, BIC- and PermID-to-LEI mappings** supply `mic`, `bic` and `permid`.

#### How an LEI is written

**Every register is joined on the lei as text, so an lei is first written the way GLEIF writes it:** blanks removed -- the non-breaking space a spreadsheet leaves among them -- as is the apostrophe a spreadsheet marks text with, and letters in upper case. An lei holds none of these, so this changes no lei that was well-formed, and it is what the registers need: the ESMA list of CCPs of September 2026 carried six LEIs with a trailing space and the EIOPA IORP register three in lower case, which, joined as they stand, leave two central counterparties and three pension funds without a sector. An lei that still does not look like one -- eighteen letters or digits and two check digits -- is kept, but named in a warning with the register it came from, because it will not match GLEIF.

#### Sectors and which register wins

**The narrower description wins, in the order of the [sector table](#sectors).** An entity can stand in more than one register -- a central counterparty is licensed as a credit institution as well.

A register can also carry the same lei twice: a central counterparty authorised under more than one heading stands in the list of CCPs once per heading, and an institution licensed in several member states stands in the list of MFIs once per state. The order of the table settles nothing there, so the choice runs on through the sector and the subsector, preferring a row that states one to a row that does not and otherwise taking the alphabetical one. That decides nothing anyone asked about, but it decides it the same way on every run, which is what the table has to do to be comparable with itself.

The insurance register stands above the register of institutions for occupational retirement provision because the entities in both are insurers running occupational pension business, and the insurance register states the authorisation the entity holds while the IORP register states an activity carried on under it.

**`if_policy`, `if_type` and `if_ucits_compl` are not part of this contest.** They are facts about a fund that no other register carries, so they are taken from the fund register whichever register ends up describing the entity. A money market fund is the case this matters for, because it stands on the list of MFIs by definition and that register wins the sector; taken from the winning row, the fund characteristics would be lost along with the row the contest discards.

**`subsector` is part of the contest, and stays the statement of the register that won it.** It is the refinement that register offers, so filling it in from the fund register once another register has taken the sector would pair a sector from one taxonomy with a refinement from another. A fund that loses the sector to another register loses little by that, because whether it is a UCITS -- what the fund register would have contributed as `subsector` -- is what `if_ucits_compl` carries, and its investment policy is in `if_policy`.

**A fund no register describes takes the sector `IF` from GLEIF, with the subsector `GLEIF`.** GLEIF Level 1 gives every entity a category, and `FUND` is one of them; the fallback ranks below every register, so it fills only a sector that would otherwise stay empty. In December 2026, 99.9 per cent of the entities GLEIF Level 2 names a fund manager for (`amc`) were in that category, the rest being mostly pension funds and a few entities that are no fund at all, and 257,073 entities were categorised as funds, 103,555 of them without a manager. It is a broader statement than the ECB's: GLEIF's funds include pension funds and vehicles of every jurisdiction -- most of those the registers do not cover are outside the EEA -- so the subsector keeps them apart. A count of the investment funds the ECB lists excludes `subsector = 'GLEIF'`; a fund that a register does describe, a pension fund on EIOPA's list or a money market fund on the ECB's, keeps that register's sector.

**The `MFI` sector is the fallback for a category the module does not recognise.** A category the ECB relabels, or a list converted by hand in a way that alters the spelling, would otherwise leave the sector empty -- and an empty sector is what an entity no register covers carries, which is the one thing an institution that is on the register is not. The categories that fell through are named in a warning, so the run says where the description is coarser than the register would allow.

#### MICs

**`mic` holds the market identifier codes (ISO 10383) GLEIF links to the lei now, sorted, as a list,** since an operator often runs several markets or segments -- the busiest LEI held seven MICs in November 2026. A MIC whose lei GLEIF Level 1 does not know names no entity of the table. `entities_as_of` takes the MICs that held on its day.

#### BICs and PermIDs

**`bic` holds the business identifier codes (ISO 9362) GLEIF links to the lei now, sorted, as a list,** since SWIFT assigns an institution a BIC for itself and one for each branch: in the file of November 2026, 1,164 of 19,519 LEIs held more than one, the largest 3,580. A BIC is linked to one lei but for 30 of 38,791, which are linked to two or three and stand in the list of each.

**`permid` holds the PermID LSEG gives the entity,** linked one to one to the lei but for two of 3.2 million LEIs in the file of December 2026, which are given the smallest of their two by number, so that the column is the same on every run. A code whose lei GLEIF Level 1 does not know names no entity of the table, and `entities_as_of` takes the codes that held on its day, as for the MICs.

**A history written before fincommons 0.13 lacks the two columns.** It is carried forward with them empty in the versions it holds; an empty column is left out of the hash of a record, so only an entity that has a BIC or a PermID begins a new version, on the first day carried forward.

#### Parents and fund managers

**Only a relationship GLEIF still marks `ACTIVE` is read.** GLEIF Level 2 supplies `ultimate_parent_lei` from the `IS_ULTIMATELY_CONSOLIDATED_BY` relationship and `amc` from `IS_FUND-MANAGED_BY`. The file is a record of what has been reported rather than of what holds today: a relationship that has ended stays in it, marked `INACTIVE`, so an entity whose parent changed stands in two records of the same type and only one of them says who consolidates it now. An entity whose only record is an inactive one is left without a parent, which is what it has.

### 4 The final table

```python
em.update_silver_entitymasterdata(spark, config_path)
```

**`update_silver_entitymasterdata` puts a proprietary list in front of the public data of the day,** carries the history of the entity master data set forward by it under `{silver layer of entitymasterdata}/main`, and writes the versions in force as `{silver layer of entitymasterdata}/compact`.

* `file_format`: The format `compact` is stored in, `'parquet'` or `'delta'`. Where it is left out, the configuration file decides: a Silver layer addressed by path is written as parquet, and a table that exists already keeps the format it is stored in. See [Storage format and catalogue](#storage-format-and-catalogue) for what the choice amounts to. The history is a Delta table whatever is asked.
* `day`: The day the build describes, today where it is left out. The public history is read as it stood on that day, and has to have begun by then.

**Where an lei is described by both, the proprietary description wins in full:** the public row is dropped rather than filled in from, because a list an organisation maintains itself states what that organisation holds the entity to be. Entities the proprietary list carries without an lei are kept, since there is nothing in the public data to match them on, and the history knows them by their `internal_id_1`.

**An internal identifier stands in one row of the result,** in each of the columns `internal_id_1` to `internal_id_4`, so a lookup by it finds one entity. The list is made to hold this before it is combined; see [One row per internal identifier](#one-row-per-internal-identifier).

**`mic`, `bic` and `permid` are the exception to the proprietary description winning:** they are GLEIF's statement of which codes belong to an lei rather than a description of the entity, so they are taken by lei whichever source describes the entity, and the proprietary list has no column for them.

**The catch-all entities.** The table also carries two catch-all entities that no register does (see [the table above](#the-entity-master-data-set-compact)). Both LEIs have the form ISO 17442 gives an lei, check digits included, so they pass wherever an lei is checked. No lei of the GLEIF golden copy of 8 September 2026 begins with `XOTH` or `XUNK`. A proprietary list that describes either of them takes precedence, as it does for any other entity.

#### The proprietary list

**Due to the heterogeneity of the data source, the module does not provide any functionality to download data from proprietary sources.** It picks such data up from

```
{path to Bronze Layer of entitymasterdata as specified in config_path}/internal/entitymasterdata_internal.csv
```

if that file exists, and expects a comma-separated file with a header row and the following columns, named in the snake_case of the Silver table. The upper-case header the list used to have (`LEI`, `INTERNALID_1`, `CTRY`, `ULTPAR_LEI`, ...) is refused. Every column is read as text, so an identifier that happens to be all digits keeps its leading zeros. A value holding a comma or a quotation mark is put in quotation marks and a quotation mark within it written twice, as `to_csv` of pandas, `write.csv` of R and Excel do. A value must not hold a line break.

| Column | Content |
| --- | --- |
| `lei` | The LEI of the entity, where it has one. An entity without one is kept as it stands. |
| `internal_id_1` to `internal_id_4` | The identifiers the organisation knows the entity by, each given to one entity only. Any that are not used may be left out of the file, except `internal_id_1` where the list holds an entity without an LEI: the history knows such an entity by it. |
| `name` | The name of the entity. |
| `country` | The ISO-2 code of its country. |
| `sector`, `subsector` | The sector, in the vocabulary of the [sector table](#sectors). |
| `ultimate_parent_lei`, `amc` | The LEI of the ultimate parent and, for a fund, of the asset management company. |
| `if_policy`, `if_type`, `if_ucits_compl` | The fund characteristics, for a fund. |

The columns are taken from the header, so they may come in any order and the identifier columns that are not used may be left out. The LEIs are written the way GLEIF writes them, as the public registers' are (see [How an LEI is written](#how-an-lei-is-written)). The update refuses a list

* without an `lei` column, which would displace nothing;
* with a column the table above does not name -- `Sector` for `sector`, `LEI` for `lei`, say, or a `mic` column -- which would otherwise be dropped when the table is written, with everything the list says under it;
* that describes an LEI more than once, however it is spelled, since the choice between the two rows would then be left to the order Spark reads them in;
* that holds an entity with neither an LEI nor an `internal_id_1`, since the history could not tell such an entity from the next one;
* that gives an internal identifier to more than one entity, as set out below.

##### One row per internal identifier

Rows of the list that hold the same identifier in the same column, blanks around it aside, describe the same entity, and so do rows joined through a third. What happens to them depends on whether they can be made one row without a guess:

| Rows sharing an identifier | Result |
| --- | --- |
| One has an LEI, the others none, and they agree on every other identifier | One row. The row with the LEI describes the entity and takes over the identifiers only the others hold; their name, sector and other columns are dropped. A warning names the LEIs. |
| They have different LEIs | Refused: which LEI the identifier stands for is the organisation's to say. |
| None has an LEI | Refused: nothing says which row describes the entity. |
| They share one identifier and differ in another, such as a fund filed under its manager's | Refused: one of the two identifiers would be lost. |

The message counts the cases of each kind and gives up to three examples with the column, the identifier and the LEIs. The columns are separate systems of identifiers: the same code in `internal_id_1` of one row and `internal_id_2` of another is no duplicate. A column that is shared on purpose, such as the number of a group, does not belong in `internal_id_*`.

An entity of the list without an LEI that is given one later begins anew under it: the version under its `internal_id_1` ends, and one under the LEI begins.

#### The histories

**A history is fed by complete builds, each a full copy of one day,** as the GLEIF history is fed by GLEIF's full copies: the registers publish their current state and nothing about when it changed. The logic is in `fincommons.entitymasterdata.history`, written as transformations of data frames, and the build is set against the latest version of every key:

| The key in the build | What happens |
| --- | --- |
| not in the history yet | a version begins on the day |
| states what its open version states | nothing |
| states something else | the open version ends on the day before, and a new one begins on the day |
| absent, its version open | the version ends on the day before, and stays the latest record: it is the last state known, and it ended |
| back after it had ended | a new version begins on the day |

- **A version begins on the day of the build that first held it,** which is as precise as the builds are frequent.
- **What a version states** is every column but its key, the bookkeeping and `ref_date`, digested into `record_hash`.
- **A day is applied once; applying it again replaces it.** A second build of the last day applied first takes back what that day did -- the versions it began are removed, those it closed are opened again -- and then applies the new build. Every version a day closes ends on the day before it, so what a day did can be told from the table alone. A day before the last one applied is refused, since applying it would rewrite what came after; `rebuild_entitymasterdata_history` builds the public history afresh instead.
- **A day is applied in one Delta commit,** which rewrites the history whole and names the day in its `userMetadata` -- `entitymasterdata-silver-public:2026-11-28` -- so that the last day applied is read off the table even where nothing changed on it.
- **A table of one row per entity is refused.** A `public` or `main` table stored as parquet, or as Delta without `valid_from`, is what the module wrote before it kept a history. The update refuses it rather than beginning a history over it that would say nothing of the snapshots the Bronze layer still holds: move it aside and run `rebuild_entitymasterdata_history`, then `update_silver_entitymasterdata`.

**`rebuild_entitymasterdata_history` builds the public history from every snapshot the Bronze layer holds,** one commit per day: each reference date of a snapshot of any register, combined by `entities_as_of` with GLEIF as its history stood on that day. Over every snapshot (`days` left out) it replaces the history there is, so it is the way to begin a history over snapshots collected before it, or to take in a day before the last one applied. Given `days` that all come on or after the last day applied, it continues the history from there, which is how a rebuild that stopped is finished; `days` that begin after the history's first day but before its last are refused, since begun afresh from them the history would lose what came before; the versions replaced stay readable by Delta's time travel until they are vacuumed. `main` is not rebuilt -- the proprietary list keeps no past of its own -- and is carried forward from where it stands by the next update. GLEIF's history changes on more days than the Bronze layer holds snapshots of, so `days` can add the days in between.

```python
em.rebuild_entitymasterdata_history(spark, config_path)
```

#### Storage format and catalogue

**The two histories are Delta tables;** a day is applied by rewriting a history in one transaction, which parquet has no way to do.

**For `compact`, parquet is the default; ask for Delta where it may be queried while it is rebuilt.** Each update replaces it rather than adding to it. Parquet is the default, because it is the format every engine reads without a further dependency. A Delta update replaces the table in a single transaction, so a reader sees either the previous version in full or the new one, never a half-written file, and the previous versions remain readable. A parquet update deletes the table before it writes the new one, which leaves a window in which a reader finds it missing or half-written.

`connect_to_entitymasterdata` reads a table in whichever form it is addressed and stored in, so the choice does not have to be repeated when the table is queried.

**A table that exists already keeps its format.** An update that asks for the other one is refused before anything is written, because Delta will not adopt parquet files it has no transaction log for, and parquet written over a Delta table would throw its history away. Delete the directory before the first update in the new format to change it. The storage itself is shared with the other modules and described in `fincommons.storage`.

**The Silver layer may instead be addressed by catalogue name,** which puts the three tables within reach of Unity Catalog's grants and lineage. The configuration file alone says so; no argument of the updates has to change:

```yaml
entitymasterdata:
    landing: /Volumes/fincommons/entitymasterdata/lake/landing
    bronze: /Volumes/fincommons/entitymasterdata/lake/bronze
    silver:
        table: fincommons.entitymasterdata
```

The tables are then `fincommons.entitymasterdata.public`, `fincommons.entitymasterdata.main` and `fincommons.entitymasterdata.compact`, and they are always Delta tables, because that is what a Unity Catalog managed table is. Asking for `file_format = 'parquet'` there is refused before anything is read. `ref_silver_public`, `ref_silver_main` and `ref_silver_compact` say where the tables live in either case; `path_silver_public`, `path_silver_main` and `path_silver_compact` are `None` for a table in the catalogue.

### 5 The sector report

**`write_sector_counts` counts the entities of every sector on every date a register was published,** and the template [`templates/entitymasterdata-sector-report.qmd`](templates/entitymasterdata-sector-report.qmd) turns the counts into a report on banks, insurers and investment funds over time, the funds broken down by UCITS compliance and by investment policy.

```python
em.write_sector_counts(spark, config_path)
```

```bash
FINCOMMONS_CONFIG=/path/to/paths.yaml quarto render entitymasterdata-sector-report.qmd
```

- Each date combines the latest snapshot of every register on or before it by the rules the public table is built by (`entities_as_of`), so the report is the history of the registers in miniature.
- A register with no snapshot by a date is shown as not yet collected rather than as zero.
- GLEIF is read from its history as it stood on each date; for a date before the history was begun, the state it was begun with is used, since GLEIF is the frame the registers are joined onto rather than a statement about a sector.
- The counts are written to `sector_counts.parquet` and the snapshots behind them to `sector_snapshots.parquet`, in the Silver folder of the module, which is where the template reads them. `sector_counts_over_time` returns the same two frames without writing them.

## Reference

### Configuration

| Key in the `entitymasterdata` section | Holds | Catalogue name allowed? |
| --- | --- | --- |
| `landing` | the downloaded registers, in `ecb/investment_fund`, `ecb/mfi`, `ecb/fvc`, `ecb/psri`, `eiopa/insurance_undertaking`, `eiopa/iorp`, `esma/ccp` | no, a directory |
| `bronze` | the imported registers as parquet, in the same folders, plus `internal/entitymasterdata_internal.csv`, the proprietary list | no, a directory |
| `silver` | the tables `public`, `main` and `compact`, and the sector counts | yes, as `table: <catalogue>.<schema>` (see [Storage format and catalogue](#storage-format-and-catalogue)) |

A `gleif` section, read by [`fincommons.gleif`](../gleif/README.md#configuration), is required: it is where the GLEIF history and the MIC-to-LEI history this module reads are kept.

### Functions

All are available as `em.<name>` after `from fincommons import entitymasterdata as em`.

**Run and read**

| Function | What it does |
| --- | --- |
| `update_entitymasterdata(spark, config_path, gleif_start_date=None, file_format=None)` | The whole pipeline: GLEIF from `fincommons.gleif`, downloads, Bronze import, the two histories carried forward to today, `compact`. |
| `connect_to_entitymasterdata(spark, config_path, table="compact")` | Open `"compact"`, `"main"` or `"public"`. |
| `entities_on(spark, config_path, day, table="main")` | The version of every entity that held on `day`, from the history `"main"` or `"public"`. |
| `rebuild_entitymasterdata_history(spark, config_path, days=None)` | Build the public history afresh from every snapshot of the Bronze layer, or from `days`, continuing it where the first of them is its last day or after; returns what each day did. |
| `entities_as_of(spark, config_path, day)` | The public entity master data as the registers stood on `day`, combined afresh from the Bronze layer; returns the frame and the snapshot each register was read from. |
| `sector_counts_over_time(spark, config_path, dates=None)` | The entities per sector, subsector and investment policy on every date, as two pandas frames. |
| `write_sector_counts(spark, config_path)` | Write those counts for the sector report. |
| `create_directory_tree(config_path)` | Create the folders of the landing zone, the Bronze layer and a Silver layer addressed by path; can be repeated. |

**Single stages**

| Function | What it does |
| --- | --- |
| `take_gleif(spark, config_path, start_date=None)` | Have `fincommons.gleif` build the GLEIF history and the histories of the MIC-, BIC- and PermID-to-LEI mappings where they have not been built; nothing is downloaded where they have. |
| `download_ecb_investment_fund`, `download_ecb_mfi`, `download_ecb_fvc`, `download_ecb_psri` | The ECB's lists (each takes `config_path`). |
| `download_eiopa_insurance_undertaking`, `download_eiopa_iorp` | EIOPA's registers (each takes `config_path`). |
| `download_esma_ccp(config_path)` | ESMA's lists of CCPs. |
| `download_pra(config_path)` | The PRA's lists of banks, building societies and designated investment firms not yet held. |
| `download_fdic(config_path, today=None)` | The institutions the FDIC insures, under the day of the download. |
| `update_from_landing_to_bronze(config_path)` | Import everything the landing zone holds into the Bronze layer. |
| `update_silver_entitymasterdata_public(spark, config_path, day=None)` | Carry the public history forward to `day`, today where left out. |
| `update_silver_entitymasterdata(spark, config_path, file_format=None, day=None)` | Carry the history of the entity master data set forward to `day`, and write `compact`. |

**Helpers**

| Function | What it does |
| --- | --- |
| `gleif_history_held(spark, config_path)` | Whether the GLEIF history of `fincommons.gleif` has been built. |
| `require_gleif_history(spark, config_path)` | Raise `FileNotFoundError` where it has not. |
| `gleif_from_history(spark, config_path, day=None)` | GLEIF's entities and relationships from that history, in this module's names. |
| `gleif_identifier_links(spark, config_path, column)` | The codes of one mapping -- `"mic"`, `"bic"` or `"permid"` -- GLEIF links to each LEI now, or `None` where its history has not been built; `gleif_mic_lei` for the MICs. |
| `combine_registers(...)` | The rules the public table is built by, applied to one snapshot of each register. |
| `history_days(config_path)` | Every reference date of a snapshot the Bronze layer holds, which a rebuild is carried through. |
| `applied_day(spark, ref, table)` | The last day applied to a history, read off the tag of its commit. |
| `history.records_as_of`, `history.current_records`, `history.latest_records` | What a history frame held on a day, the versions in force, the latest version of every key. |
| `lei_is_valid(lei)` | Whether an LEI has the check digits of ISO 17442. |
| `ref_silver_public`, `ref_silver_main`, `ref_silver_compact`, `path_silver_public`, `path_silver_main`, `path_silver_compact`, `path_landing_*`, `path_bronze_*` | Where the files and tables live. |
| `migrate_folder_names(config_path)` | Rename the hyphenated folders and files of an older lake to the snake_case names the module reads. |

**Constants:** `LEI_OTHER`, `LEI_UNKNOWN`, `ESMA_EU_CCP_URL`, `ESMA_TC_CCP_URL`, `ESMA_CCP_MINIMUM`, `COLUMNS` (the columns of `compact`, in order), `PUBLIC_HISTORY_COLUMNS` and `MAIN_HISTORY_COLUMNS` (those of the two histories).

### Further reading

- [Lenoci and Letizia (2021)](https://link.springer.com/chapter/10.1007/978-3-030-66891-4_6), the approach the table follows.
- The handbook chapter, [`docs/handbook/01-entitymasterdata.tex`](../../../docs/handbook/01-entitymasterdata.tex).
- [`fincommons.gleif`](../gleif/README.md), the GLEIF history and MIC-to-LEI mapping this module reads.

### Tests

The module is covered by the tests in `tests/test_entitymasterdata.py` and, for the rules of the history alone, `tests/test_entitymasterdata_history.py`, which run against the local Spark session built by `tests/conftest.py`. Nothing in them reaches GLEIF, the ECB, EIOPA or ESMA: the landing zone fixtures are written inline in the shapes the publishers use, and every download is given a response of its own.

| Group | Covers |
| --- | --- |
| the data lake | creating the directory tree, including below a directory that does not exist yet, repeating the call, refusing an unknown table name, reporting a table that has never been built, and the package not re-exporting the modules its submodules import |
| the downloads | that every request carries a timeout, that the connection is closed when the download fails, and that an error answer, an answer that is not an archive and an interrupted download all leave the landing zone as it was; that the ECB's lists are found on its pages, only the lists the Bronze layer lacks are unpacked and an answer that is not the list of MFIs is refused; and that EIOPA's form is read off the page and sent for the CSV export, asked for again when it is turned away, and refused where the answer is not the register; and that ESMA's lists of CCPs are read for Table 1 alone, a wrapped LEI is joined, a struck-through row counts as withdrawn and a CCP recognised again as current, a list read as naming too few CCPs is refused and an answer that is not a pdf does not replace the list held |
| the Bronze layer | the reference date read off the name, a value pandas would take for missing kept as written, a file that dies while being written leaving nothing behind, the file leaving the landing zone only once it has been written -- the list of CCPs included, one per day of download, with an undated list of an earlier version dated by the day it was written -- a file that cannot be read staying where it is, files of another kind being left alone and named in a warning, the monthly and the quarterly list of investment funds, a missing LEI staying missing, MFI postcodes kept as text, and the import carrying on where the list of CCPs was never downloaded; the MFI list and EIOPA's registers read from their CSV as text, both spellings of EIOPA's dates, a workbook with mixed cells, and the lists of FVCs and PSRIs dated at the end of their period |
| the public table | the name and country from GLEIF, the sector each register contributes, which register wins where two describe the same entity, the fund characteristics surviving a register that outranks the fund register, a register that carries an LEI twice answering the same way whichever order the file holds the rows in, telling the two Level 2 relationships apart, reading only the relationships that are still active, the fallback sector for an unrecognised MFI category, GLEIF read as its history stands now, and reporting a register the Bronze layer never received |
| how an LEI is written | a trailing space, lower case and a non-breaking space in a register, a parent written differently in the Level 2 data, and an LEI still malformed being named with its register |
| the entity master data set | the public data passing through, the catch-all entities and the form of their LEIs, the numbering, the promised columns, what a proprietary list displaces -- written differently included --, entities without an LEI, leading zeros, a list describing an LEI twice, carrying a column the table does not have or no LEI column being refused, and the storage format of `compact` |
| GLEIF, MICs, BICs and PermIDs from `fincommons.gleif` | a history that is held read and not downloaded, one that is missing begun by `fincommons.gleif` from yesterday or from the day given, its failure stopping the update and a failed MIC-to-LEI history not, the other mappings built all the same, nothing built without the history; names, countries and parents read from the GLEIF history as they stand and as they stood; every MIC an entity operates, as a sorted list; the MICs of now and of a day; the table built without the MIC-to-LEI history; an entity the proprietary list describes keeping its MICs; a `MIC` column in the proprietary list being refused; every BIC of an entity as a sorted list, a BIC linked to two LEIs given to both, the smallest of two PermIDs, the BICs of a day, the table built without the BIC and PermID histories, and a history written before the two columns carried forward |
| the histories and `compact` | a key that is new, unchanged, changed, emptied, gone or back; a newer reference date alone beginning no version; what held on a day; the last day undone and applied again; the key of an entity without an LEI; the public history carried from one day to the next, rebuilt from every snapshot, replaced by a rebuild and agreeing with `entities_as_of`; a day before the last one refused; the list corrected on the day, changed on a later one, an entity taken off it; `compact` as the versions in force; an entity without an LEI and an `internal_id_1`, or two sharing one, a list in the upper-case header, refused; a table written before the history refused in either format; the histories being Delta whatever `compact` is; and each day named by its commit |

Some of these are worth naming, because they are pinned to rules that are easy to undo by accident rather than to behaviour that would obviously break:

* `test_the_narrower_register_wins_where_two_describe_the_same_entity` holds the order of the registers. The precedence rests on an explicit rank rather than on the order in which the rows of the union arrive, which is not specified.
* `test_internal_entities_without_an_lei_are_all_kept` holds those rows being set aside before the deduplication. A window partitioned by `lei` gathers every row without one into a single group and keeps one of them.
* `test_a_file_that_cannot_be_read_stays_in_the_landing_zone` holds the import raising rather than reporting and carrying on, which is what keeps a register from silently going missing from the Bronze layer.
* `test_an_error_answer_is_not_stored_as_the_register` holds the download refusing what the server said rather than storing it. The two rules meet here: a file that cannot be read stays in the landing zone, so a bad answer stored under the name of a register blocks every later run of the Bronze import.
* `test_an_internal_identifier_keeps_its_leading_zeros` holds the proprietary list being read as text throughout.
* `test_a_relationship_that_has_ended_is_not_the_current_one` holds the status of a Level 2 relationship being read. The parents in it are named so that the lapsed one sorts first, because ordering the rows of an LEI is what makes the choice repeatable and not what makes it right.
* `test_an_institution_on_the_mfi_register_is_never_read_as_uncovered` holds the fallback sector. Without it an unrecognised category is indistinguishable from an entity no register covers.
* `test_the_subsector_stays_the_statement_of_the_register_that_won` holds the line between the two kinds of column the fund register contributes. The fund characteristics cross the precedence of the registers and `subsector` does not, which is a decision rather than an accident of the code.
* `test_a_register_carrying_an_lei_twice_answers_the_same_way_either_way` runs the same two rows in both of the orders the file can hold them in, and holds that the answer does not depend on which. Asserting a single pick would pass against an incomplete ordering too, because Spark reads a small test file in one partition; it is the two orders having to agree that makes the test bite.

Run them, from the root of the repository, with

```bash
pytest tests/test_entitymasterdata.py
```

## Troubleshooting

- **Two runs at once.** An update and a rebuild, or two updates, must not write the public history at the same time: a day is applied by reading the history and writing it back whole, and a commit the other run makes in between is overwritten without an error. Run them one after the other; a history mixed that way is repaired only by `rebuild_entitymasterdata_history` over every snapshot.
- **The Bronze import stops on a file it cannot read, on every run.** A file that cannot be read stays in the landing zone by design -- often an error page stored from a stale link by hand. Remove it from the landing zone; then download from a fresh link.
- **A register saved by hand is ignored, with a warning.** Only `.xlsx` workbooks (and `.csv` where the register comes as one) are read, not `.xls`. Save it again as `.xlsx`.
- **The build raises `FileNotFoundError` naming `fincommons.gleif`.** The GLEIF history has not been built, or `paths.yaml` has no `gleif` section. Add the section and run `update_entitymasterdata`, which begins the history, or `gleif.update_gleif`.
- **The names are not GLEIF's latest.** This module reads the GLEIF history as it stands and does not carry it forward; run `gleif.update_gleif` before it.
- **An update is refused because of the format.** `compact` keeps the format it is stored in, and parquet is refused for a table in a catalogue. Delete the directory before the first update in the new format.
- **An update is refused with "Move it aside".** The `public` or `main` table was written before the module kept a history, as one row per entity. Move the directory aside, run `rebuild_entitymasterdata_history`, then `update_silver_entitymasterdata`.
- **An update is refused because the day is before the last one applied.** A history is carried forward one day at a time. Run `rebuild_entitymasterdata_history` to take in an earlier day of the public history.
- **The proprietary list is refused.** It has no `lei` column (an upper-case `LEI` header among them), a column the [list's table](#the-proprietary-list) does not name, an LEI described twice, an entity without an LEI whose `internal_id_1` is missing, or an internal identifier given to [more than one entity](#one-row-per-internal-identifier).
- **A warning names a malformed LEI.** A register carries an LEI that does not have eighteen letters or digits and two check digits even after normalisation; it will not match GLEIF.
- **A warning says a register has never been imported.** Its download failed and the Bronze layer holds no copy, so the table is built without it and its entities lack their sector. The download's error, logged before, says why: `Connection reset by peer` in the handshake is a network that filters by host, a `403` the site refusing the request. Place the register in the landing zone by hand, or have the host allowed.
- **A warning names MFI categories.** The ECB used a category the module does not recognise; those entities have sector `MFI`.
- **The list of CCPs is refused.** ESMA's layout changed so that too few CCPs were read, or a third-country CCP has no Tier; the list held is kept. Store a reviewed list by hand as `YYYYMMDD.csv` in `esma/ccp` if needed.
- **`mic`, `bic` or `permid` is empty, with a warning.** `paths.yaml` has no `gleif` section or the history of the mapping in [`fincommons.gleif`](../gleif/README.md#the-mappings) has not been built; run `gleif.update_gleif_mappings`.
- **`write_sector_counts` raises `ValueError`.** The counts are written as files, which a Silver layer addressed by catalogue name has no folder for.
- **A hyphenated lake from an earlier version is not found.** Run `migrate_folder_names(config_path)` once.
