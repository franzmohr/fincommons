"""Entity master data: the combined table in the Silver layer.

GLEIF says who a legal entity is; the registers of the ECB, EIOPA, ESMA, the
PRA and the FDIC say what it does. The Silver layer puts the two together, in the manner of Lenoci
and Letizia (2021): the LEI is the key, GLEIF Level 1 supplies the name and the
country, the sectoral registers supply the sector, and GLEIF Level 2 supplies
the ultimate parent and, for a fund, the company that manages it. Only a
relationship the golden copy still marks as active is read, because the file
keeps the ones that have ended alongside them.

It is built in two steps, each of which carries a history forward by a day.
``update_silver_entitymasterdata_public`` combines the public sources alone
into the history ``public``, which is the table an organisation without a list
of its own would already query; ``update_silver_entitymasterdata`` puts a
proprietary list in front of the public entities of the day, so that an entity
the organisation itself maintains is described the way the organisation
describes it, carries the history ``main`` forward, and writes the versions in
force as ``compact``, one row per entity. How a day is applied to a history is
set out in :mod:`fincommons.entitymasterdata.history`; the two histories are
Delta tables. ``compact`` is replaced on every build. Where the configuration
file addresses the Silver layer by catalogue name it is a Delta table. Where it
addresses it by path it is written as parquet unless ``file_format`` asks for
Delta, which is worth asking for where a reader may be querying the table while
it is rebuilt: a Delta overwrite is one transaction, while a parquet overwrite
deletes the table before it writes the new one.

``rebuild_entitymasterdata_history`` builds the history ``public`` afresh from
every snapshot the Bronze layer holds, by the rules of :func:`entities_as_of`.
"""

import logging
import os
import zipfile
from functools import reduce

import pyspark.sql.functions as func
import requests
from pyspark.sql import Window

from . import common, history
from .history import ENTITY_KEY
from ..log import context, pipeline_run
from .bronze import *
from .landing import *

logger = logging.getLogger(__name__)


#: The columns of the entity master data set as it stands -- the table
#: ``compact`` -- in the order they are stored in.
COLUMNS = ["id", "lei",
           "internal_id_1", "internal_id_2", "internal_id_3", "internal_id_4",
           "mic", "bic", "permid", "name", "country", "sector", "subsector", "ultimate_parent_lei", "amc",
           "if_policy", "if_type", "if_ucits_compl"]

#: The columns of the public entity master data, in the order they are stored
#: in: those of :data:`COLUMNS` that the public sources state, followed by the
#: reference date of the GLEIF data the table was built from: the day of the
#: latest publication the history of :mod:`fincommons.gleif` had applied.
PUBLIC_COLUMNS = ["lei", "mic", "bic", "permid", "name", "country", "sector", "subsector",
                  "ultimate_parent_lei", "amc",
                  "if_policy", "if_type", "if_ucits_compl", "ref_date"]

#: The columns of the history of the public entity master data, the table
#: ``public``: those of :data:`PUBLIC_COLUMNS`, followed by the bookkeeping of
#: :mod:`fincommons.entitymasterdata.history`.
PUBLIC_HISTORY_COLUMNS = PUBLIC_COLUMNS + list(history.BOOKKEEPING)

#: The columns of the history of the entity master data set, the table
#: ``main``: those of :data:`COLUMNS`, followed by the bookkeeping of
#: :mod:`fincommons.entitymasterdata.history`.
MAIN_HISTORY_COLUMNS = COLUMNS + list(history.BOOKKEEPING)

#: What a column of a Bronze register is called
#: in the Silver table. A Bronze table records what a publisher sent and keeps
#: the names it sent, so the Silver names are taken on where Bronze is read;
#: see :func:`with_silver_names`.
SILVER_NAMES = {
    "LEI": "lei", "NAME": "name", "CTRY": "country", "REFDT": "ref_date",
    "SECTOR": "sector", "SUBSECTOR": "subsector",
    "ULTPAR_LEI": "ultimate_parent_lei", "AMC": "amc",
    "IF_POLICY": "if_policy", "IF_TYPE": "if_type",
    "IF_UCITS_COMPL": "if_ucits_compl",
}

#: The columns a proprietary list contributes that the public sources do not,
#: the identifiers the organisation knows an entity by.
INTERNAL_ID_COLUMNS = ["internal_id_1", "internal_id_2", "internal_id_3",
                       "internal_id_4"]

#: The same four columns. The list is written in the Silver names, so the two
#: no longer differ; the name is kept for the callers that use it.
INTERNAL_ID_SILVER = INTERNAL_ID_COLUMNS

#: The columns a proprietary list may carry, in the snake_case names of the
#: Silver table: those of the entity master data set except ``id``, which the
#: update assigns, and ``ref_date``. ``lei`` is the one it must. The list
#: follows the naming convention of the package like every table it writes, so
#: the upper-case header of the registers (``LEI``, ``INTERNALID_1``,
#: ``CTRY``) is refused rather than read.
INTERNAL_COLUMNS = ["lei"] + INTERNAL_ID_COLUMNS + [
    "name", "country", "sector", "subsector", "ultimate_parent_lei", "amc",
    "if_policy", "if_type", "if_ucits_compl"]

#: What a well-formed LEI looks like after :func:`normalised_lei`: eighteen
#: letters or digits and two check digits (ISO 17442).
LEI_PATTERN = "^[A-Z0-9]{18}[0-9]{2}$"

#: The LEI an aggregation files everything under that it does not show on its
#: own, such as the reporting counterparties below the top fifteen.
LEI_OTHER = "XOTHERX0000000000064"

#: The LEI to file an entity under that could not be identified at all.
LEI_UNKNOWN = "XUNKNOWNX00000000025"

#: The entities the entity master data set carries that no register does, as
#: ``LEI: NAME``. They are there so that the two LEIs above resolve to a name
#: like any other, rather than dropping out of a join or leaving a legend with
#: an empty entry.
#:
#: Both LEIs have the form ISO 17442 gives an LEI, check digits included --
#: the part before them is padded with zeros to eighteen characters, and the
#: check digits make the whole number leave a remainder of 1 on division by
#: 97 -- so they pass wherever an LEI is validated, this module's own
#: :data:`LEI_PATTERN` among the checks, which a placeholder such as
#: ``XOTHERX`` would pass none of. The first four characters of an LEI
#: name the Local Operating Unit that issued it, and none has issued one
#: under ``XOTH`` or ``XUNK``: of the 3,424,918 LEIs of the GLEIF golden copy
#: of 8 September 2026, 521 begin with an ``X`` and none with either prefix.
#: That is a finding rather than a guarantee. Should a real entity ever be
#: given one of the two, the public row would win and the catch-all entity
#: would be gone from the table.
CATCH_ALL_ENTITIES = {LEI_OTHER: "Other", LEI_UNKNOWN: "Unknown"}

#: The sector each category of the ECB's list of MFIs stands for.
MFI_SECTORS = {
    "Central Bank": "CB",
    "Credit Institution": "CDTI",
    "Other Institution": "OFI",
    "Money Market Fund": "MMF",
}

#: The sector an institution on the list of MFIs is described by where its
#: category is not one :data:`MFI_SECTORS` covers.
#:
#: The register is downloaded and converted by hand, and a category the ECB
#: relabels, or a conversion that alters the spelling, would otherwise leave
#: the sector empty. An empty sector is worse than a coarse one here, because
#: the list of MFIs takes precedence over the list of investment funds: the row
#: that carries it wins, and an institution that also stands on the fund
#: register loses the description that register would have given it. Being on
#: the list of MFIs at all is a narrower statement than being a fund, so it is
#: the one that is recorded.
MFI_SECTOR_OTHER = "MFI"

#: The status a relationship of the GLEIF Level 2 data has to carry to be read
#: as current. The golden copy keeps a relationship after it has ended and
#: marks it ``INACTIVE``; an entity whose parent changed therefore stands in
#: two ``IS_ULTIMATELY_CONSOLIDATED_BY`` records, only one of which says who
#: consolidates it today.
ACTIVE_RELATIONSHIP = "ACTIVE"

#: The category GLEIF Level 1 gives an entity that is a fund
#: (``Entity.EntityCategory``).
GLEIF_FUND_CATEGORY = "FUND"


def latest_bronze_file(folder):
    """Return the path of the most recent file in a folder of the Bronze layer.

    The registers are stored one file per reference date, named after that
    date, so the most recent one is the last name in order. An empty folder is
    reported as such rather than left to fail somewhere further down, because
    the message that a register has never been imported is the one worth
    reading.

    Parameters
    ----------
    folder: str
        Folder of the Bronze layer that holds one file per reference date.
    """
    names = sorted(name for name in os.listdir(folder) if name.endswith(".parquet"))
    if len(names) == 0:
        raise FileNotFoundError(
            f"No parquet file in {folder!r}. The Bronze layer has to be updated "
            "before the Silver layer can be built."
        )
    return os.path.join(folder, names[-1])


def text_columns(data, columns):
    """Select ``columns`` from ``data``, each of them as text.

    The registers reach the Bronze layer with whatever type the file they came
    in suggested, and a code that happens to be all digits in one release of a
    register and not in the next would otherwise arrive as a number one time
    and as text the other. Spelling the type out keeps the Silver table the
    same shape whatever the registers happened to hold, and keeps the unions
    and joins below off Spark's rules for reconciling two types.

    Parameters
    ----------
    data: pyspark.sql.DataFrame
        The data frame to select from.
    columns: list
        Names of the columns to keep.
    """
    return data.select(*[func.col(column).cast("string").alias(column) for column in columns])


def with_internal_id_columns(data):
    """Add the proprietary identifier columns a data frame does not carry.

    A proprietary list is not obliged to fill all four identifier columns, and
    a data lake without such a list carries none of them at all. The missing
    ones are added as empty text, so that the entity master data set has the
    same shape either way and a caller can select an identifier column without
    knowing what the organisation happens to keep.

    Parameters
    ----------
    data: pyspark.sql.DataFrame
        The data frame the columns are added to.
    """
    for column in INTERNAL_ID_SILVER:
        if column not in data.columns:
            data = data.withColumn(column, func.lit(None).cast("string"))
    return data


def normalised_lei(column):
    """Return the expression that writes an LEI the way GLEIF writes it.

    The registers are joined to GLEIF on the LEI as text, so an LEI a register
    spells differently is a different key: it matches nothing, and the entity
    it stands for is left without the sector that register gives it. The
    registers of the ECB and EIOPA are converted from spreadsheets by hand and
    the list of CCPs is typed by ESMA, and both kinds of slip occur in them:
    the list of CCPs of September 2026 carried six LEIs with a trailing space,
    which left KDPW_CCP and Euronext Clearing Athens without a sector, and the
    IORP register three in lower case, which did the same to three pension
    funds. A spreadsheet also marks a cell as text with a leading
    apostrophe, which the PRA's list of banks of December 2026 kept in one
    LEI. An LEI holds neither blanks, apostrophes nor lower-case letters, so
    removing the first two and raising the last changes no LEI that was
    well-formed. What is left empty becomes null, the absence of an LEI
    rather than a key.

    Parameters
    ----------
    column: str
        Name of the column holding the LEI.
    """
    # \p{Z} catches the non-breaking space a spreadsheet leaves, which \s
    # does not.
    cleaned = func.upper(
        func.regexp_replace(func.col(column).cast("string"), r"[\s\p{Z}']", "")
    )
    return func.when(cleaned != "", cleaned)


def with_normalised_lei(data, source, columns = ("lei",), lei="lei"):
    """Normalise the LEI columns of a register and log the ones still malformed.

    See :func:`normalised_lei` for what is normalised. An LEI that does not
    look like one even then is kept -- it may yet match a row of the same
    register elsewhere, and dropping it would decide more than the module
    knows -- but it is named in a warning with the register it came from,
    because it will not match GLEIF.

    Parameters
    ----------
    data: pyspark.sql.DataFrame
        The register.
    source: str
        Name of the register, for the log.
    columns: tuple
        The columns that hold an LEI. Only ``lei`` itself is checked.
    """
    for column in columns:
        if column in data.columns:
            data = data.withColumn(column, normalised_lei(column))
    warn_of_malformed_leis(data, source, lei)
    return data


def warn_of_malformed_leis(data, source, lei="lei"):
    """Log the LEIs of a register that do not match :data:`LEI_PATTERN`.

    Parameters
    ----------
    data: pyspark.sql.DataFrame
        A data frame with a normalised LEI column.
    source: str
        Name of the register, for the log.
    lei: str
        Name of that column. It is the Silver name, except for the
        proprietary list, which is checked before it is read into the Silver
        names so that a duplicate is found on the normalised value.
    """
    # The count and the examples are taken in one pass over the register,
    # which for the GLEIF golden copy is some millions of rows.
    found = data.filter(
        func.col(lei).isNotNull() & ~func.col(lei).rlike(LEI_PATTERN)
    ).agg(
        func.countDistinct(lei).alias("_count"),
        func.sort_array(func.collect_set(lei)).alias("_leis"),
    ).first()
    if not found["_count"]:
        return
    logger.warning(
        "LEIs of the register are malformed and will not match GLEIF",
        extra=context(module="entitymasterdata", layer="silver", source=source,
                      count=found["_count"], leis="|".join(found["_leis"][:5])),
    )


def trimmed_internal_id(column):
    """Return the expression that writes a proprietary identifier without its surrounding blanks.

    An identifier written ``"A1 "`` in one row and ``"A1"`` in another is the
    same one, and has to be it in the table as well. One that holds nothing
    but blanks is null, the absence of an identifier.
    """
    # \p{Z} catches the non-breaking space a spreadsheet leaves, which trim
    # does not.
    cleaned = func.regexp_replace(
        func.col(column).cast("string"), r"^[\s\p{Z}]+|[\s\p{Z}]+$", "")
    return func.when(cleaned != "", cleaned)


def shared_internal_ids(internal):
    """Find the rows of the proprietary list that share an internal identifier.

    An identifier names one entity, so the rows holding the same one in the
    same column describe the same entity, and so do rows joined through a
    third. Where exactly one LEI is among them and they agree on every
    identifier, they can be made one row; see :func:`merge_shared_internal_ids`.
    Everything else would take a guess and is reported instead: two LEIs under
    one identifier, rows none of which has an LEI, and rows that share one
    identifier and differ in another, such as a fund filed under its
    manager's. The same code in two different columns is no match, since each
    column is a system of identifiers of its own.

    Only the rows holding a repeated identifier are collected to the driver.

    Parameters
    ----------
    internal: pyspark.sql.DataFrame
        The proprietary list, its LEIs normalised and its identifiers trimmed.

    Returns
    -------
    tuple
        The groups that can be made one row, a list of tuples of the LEI and
        one value per column of :data:`INTERNAL_ID_COLUMNS`, and the problems
        found, a list of text.
    """
    columns = [column for column in INTERNAL_ID_COLUMNS if column in internal.columns]
    if not columns:
        return [], []
    holding = internal.select("lei", *columns)
    for column in columns:
        repeated = internal.filter(func.col(column).isNotNull()) \
            .groupBy(column).count().filter(func.col("count") > 1) \
            .select(column, func.lit(True).alias(f"_shares_{column}"))
        holding = holding.join(repeated, on = column, how = "left")
    rows = holding.filter(reduce(
        lambda a, b: a | b, [func.col(f"_shares_{c}").isNotNull() for c in columns]
    )).collect()

    # Join the rows into groups, through whichever identifier they share.
    parent = list(range(len(rows)))

    def root(i):
        while parent[i] != i:
            parent[i] = parent[parent[i]]
            i = parent[i]
        return i

    first = {}
    for i, row in enumerate(rows):
        for column in columns:
            if row[f"_shares_{column}"]:
                parent[root(i)] = root(first.setdefault((column, row[column]), i))
    groups = {}
    for i, row in enumerate(rows):
        groups.setdefault(root(i), []).append(row)

    merged, two_leis, no_lei, differing = [], [], [], []
    for members in groups.values():
        leis = sorted({row["lei"] for row in members if row["lei"] is not None})
        values = {column: sorted({row[column] for row in members
                                  if row[column] is not None}) for column in columns}
        shared = ", ".join(sorted({f"{column} {row[column]}" for row in members
                                   for column in columns if row[f"_shares_{column}"]}))
        conflicts = [f"{column} {', '.join(found)}"
                     for column, found in values.items() if len(found) > 1]
        if len(leis) > 1:
            two_leis.append(f"{shared}: {', '.join(leis)}")
        elif not leis:
            no_lei.append(shared)
        elif conflicts:
            differing.append(f"{shared}: {'; '.join(conflicts)}")
        else:
            merged.append((leis[0], *[values[column][0] if values.get(column) else None
                                      for column in INTERNAL_ID_COLUMNS]))

    problems = [
        f"{len(found)} {what}, e.g. [{' | '.join(sorted(found)[:3])}]"
        for found, what in (
            (two_leis, "cases of an internal identifier given to more than one LEI"),
            (no_lei, "cases of an internal identifier given to more than one entity "
                     "without an LEI"),
            (differing, "cases of rows that share an internal identifier but disagree "
                        "on another"),
        ) if found
    ]
    return merged, problems


def merge_shared_internal_ids(internal, merged, source):
    """Make one row of the rows that describe an entity with and without its LEI.

    The row with the LEI describes the entity, and takes over the identifiers
    only the others hold, so that the entity is still found under each of
    them. What else the others say is dropped, as a public row is where the
    list describes its LEI.

    Parameters
    ----------
    internal: pyspark.sql.DataFrame
        The proprietary list with every column of :data:`INTERNAL_ID_COLUMNS`.
    merged: list of tuple
        The groups found by :func:`shared_internal_ids`.
    source: str
        Where the list was read from, for the log.
    """
    if not merged:
        return internal
    logger.warning(
        "Entities the proprietary list holds both with and without their LEI "
        "are kept as one, described by the row with the LEI",
        extra=context(module="entitymasterdata", layer="silver", source="INTERNAL",
                      path=source, count=len(merged),
                      leis="|".join(sorted(group[0] for group in merged)[:5])),
    )
    groups = internal.sparkSession.createDataFrame(
        merged, ", ".join(["_lei string"] + [f"_{c} string" for c in INTERNAL_ID_COLUMNS]))
    without_lei = internal.filter(func.col("lei").isNull())
    for column in INTERNAL_ID_COLUMNS:
        without_lei = without_lei.join(
            groups.select(func.col(f"_{column}").alias(column)).dropna(),
            on = column, how = "left_anti")
    with_lei = internal.filter(func.col("lei").isNotNull()) \
        .join(groups, func.col("lei") == func.col("_lei"), how = "left") \
        .select(*[func.coalesce(func.col(c), func.col(f"_{c}")).alias(c)
                  if c in INTERNAL_ID_COLUMNS else func.col(c) for c in internal.columns])
    return with_lei.unionByName(without_lei)


def check_internal_list(internal, source):
    """Refuse a proprietary list the combination would misread.

    The list is the one source whose shape the module does not learn from a
    publisher, and read by its header it is also the one whose columns are
    whatever the file says. Two things went wrong silently before. A column
    the entity master data set does not have -- ``Sector`` for ``sector``, or ``SECTOR`` from the old upper-case header, say
    -- was dropped when the table was written, and with it everything the list
    said under it. And an LEI the list carried twice left the choice between
    the two rows to the order Spark read them in wherever their
    ``internal_id_1`` agreed, which is not the organisation's choice to have
    made. Both are refused, and so is a list without an ``lei`` column, which
    would otherwise displace nothing.

    An entity the list holds without an LEI is known from one build of the
    history to the next by its ``internal_id_1`` alone, so such an entity has
    to carry one: an entity without either could not be told from the next
    one, and its history would be a new entity on every build.

    An internal identifier given to more than one entity is refused as well,
    in whichever of the four columns, because a lookup by it would find two
    rows of the finished table. The one case that is no contradiction, an
    entity listed both with and without its LEI, is not refused but returned;
    see :func:`shared_internal_ids`.

    Parameters
    ----------
    internal: pyspark.sql.DataFrame
        The proprietary list, its LEIs normalised and its identifiers trimmed.
    source: str
        Where it was read from, for the message.

    Returns
    -------
    list of tuple
        The groups of rows to be made one by :func:`merge_shared_internal_ids`.

    Raises
    ------
    ValueError
        Naming each problem found.
    """
    found, merged = [], []
    if "lei" not in internal.columns:
        found.append("no lei column")
    unknown = [column for column in internal.columns if column not in INTERNAL_COLUMNS]
    if unknown:
        found.append(
            f"columns the entity master data set does not have, {unknown} "
            f"(it has {INTERNAL_COLUMNS})"
        )
    if not found:
        duplicated = internal.filter(func.col("lei").isNotNull()) \
            .groupBy("lei").count().filter(func.col("count") > 1)
        count = duplicated.count()
        if count:
            examples = sorted(row["lei"] for row in duplicated.limit(3).collect())
            found.append(f"{count} LEIs described more than once, e.g. {examples}")
        without_lei = internal.filter(func.col("lei").isNull())
        if "internal_id_1" in internal.columns:
            unkeyed = without_lei.filter(func.col("internal_id_1").isNull()).count()
        else:
            unkeyed = without_lei.count()
        if unkeyed:
            found.append(
                f"{unkeyed} entities with neither an LEI nor an internal_id_1, "
                "which the history knows an entity by"
            )
        merged, shared = shared_internal_ids(internal)
        found.extend(shared)
    if found:
        raise ValueError(
            f"The proprietary entity master data in {source} cannot be combined "
            f"as it is: " + "; ".join(found) + "."
        )
    return merged


def with_silver_names(data):
    """Rename the Bronze columns of ``data`` to the Silver names.

    Whichever of :data:`SILVER_NAMES` the frame carries is renamed and the
    rest is left alone, so the same call serves a register that holds only an
    LEI and the GLEIF file that holds four of them. This is the one place the
    two layers meet: everything before it is spelled as the publisher spelled
    it, everything after it as the Silver table does.

    Parameters
    ----------
    data: pyspark.sql.DataFrame
        A frame read from the Bronze layer.
    """
    for bronze in SILVER_NAMES:
        if bronze in data.columns:
            data = data.withColumnRenamed(bronze, SILVER_NAMES[bronze])
    return data


def read_internal_list(spark, path):
    """Read, normalise and check the proprietary list.

    Every column is read as text. The proprietary identifiers are codes rather
    than numbers, and a code that happens to be all digits must not lose its
    leading zeros on the way in. The columns are taken from the header rather
    than declared by position, because the identifier columns a list does not
    use may be left out of it; :func:`check_internal_list` holds the header to
    :data:`INTERNAL_COLUMNS` instead, the snake_case names of the Silver table.

    In the list returned, an internal identifier is held by one row, in each
    of the four columns: an entity listed both with and without its LEI is
    made one row, and any other identifier held twice is refused.

    Parameters
    ----------
    spark: pyspark.sql.session.SparkSession
        An active Spark session.
    path: str
        Path of the proprietary list.
    """
    # A quotation mark within a quoted value is written twice, by pandas, R and
    # Excel alike. Spark expects a backslash before it unless told otherwise,
    # and ends the value at the next comma: the rest of a name such as
    # 'Verein "Haus", Wien' would then be read as the country.
    internal = spark.read.options(header="True", inferSchema="False", escape='"').csv(path)
    internal = with_normalised_lei(
        internal, "INTERNAL", columns=("lei", "ultimate_parent_lei", "amc")
    ) if "lei" in internal.columns else internal
    for column in INTERNAL_ID_COLUMNS:
        if column in internal.columns:
            internal = internal.withColumn(column, trimmed_internal_id(column))
    merged = check_internal_list(internal, path)
    refuse_internal_ids_like_leis(internal, path)
    return merge_shared_internal_ids(with_internal_id_columns(internal), merged, path)


def refuse_internal_ids_like_leis(internal, path):
    """Refuse a list that knows an entity without an LEI by what looks like one.

    Such an entity is known by its ``internal_id_1`` in the column the LEI of
    every other entity stands in, so an identifier in the form of an LEI could
    be taken for the entity that has that LEI.

    Parameters
    ----------
    internal: pyspark.sql.DataFrame
        The proprietary list, its LEIs and identifiers normalised.
    path: str
        Path of the list, for the message.

    Raises
    ------
    ValueError
        If the list holds such an identifier.
    """
    if "internal_id_1" not in internal.columns:
        return
    lei = func.col("lei").isNull() if "lei" in internal.columns else func.lit(True)
    alike = [r[0] for r in internal.filter(lei & func.col("internal_id_1").rlike(LEI_PATTERN))
             .select("internal_id_1").distinct().orderBy("internal_id_1").limit(5).collect()]
    if alike:
        raise ValueError(
            f"The proprietary list {path} holds entities without an LEI whose "
            f"internal_id_1 has the form of an LEI, among them {', '.join(alike)}. "
            f"Such an entity is known by its internal_id_1 beside the LEIs of the "
            f"others. Put the identifier into the column lei if it is one, or give "
            f"internal_id_1 a prefix of its own.")


def first_per_lei(data, order):
    """Keep one row per LEI, the first under ``order``.

    Two rules make the result of this repeatable, and a caller has to keep to
    both of them, because Spark reports no error where they are broken -- it
    simply answers with one of the rows.

    ``order`` has to distinguish every pair of rows a partition can hold. Where
    two rows of an LEI are equal under it the row kept is whichever Spark read
    first, which depends on how the file was partitioned and not on what the
    register says, so the table can differ between two runs over identical
    input. Ordering by a column no one asked about is not arbitrary in the way
    that matters: it is arbitrary once, in the code, rather than afresh on
    every run.

    Nulls belong last, which is the opposite of what ``orderBy`` does on its
    own. A null is the absence of a statement, so a row that says something
    should be preferred to one that does not.

    Parameters
    ----------
    data: pyspark.sql.DataFrame
        A data frame with an ``lei`` column.
    order: list
        The columns the rows of one LEI are ordered by. The first of them is
        kept.
    """
    window_spec = Window.partitionBy("lei").orderBy(*order)
    return data \
        .withColumn("_rn", func.row_number().over(window_spec)) \
        .filter(func.col("_rn") == 1) \
        .drop("_rn")


def active_relationship(data, relationship_type, column):
    """Return the counterpart of every entity in a current relationship.

    The GLEIF Level 2 data reports the relationships between legal entities,
    each of them from the entity it concerns to the entity it points at. The
    golden copy is a record of what has been reported rather than of what holds
    today: a relationship that has ended stays in the file and is marked
    inactive, so an entity whose parent changed stands in two records of the
    same type. Only the one marked :data:`ACTIVE_RELATIONSHIP` says who the
    parent is now, and an entity whose only record is an inactive one is not in
    the relationship at all any more and is left without a counterpart.

    An entity reports at most one current relationship of a kind, so the rows
    that remain are already one per LEI in a well-formed file. They are ordered
    by the counterpart and the first is kept all the same, which makes a file
    that does carry two answer the same way every time rather than with
    whichever row Spark happened to read first.

    Parameters
    ----------
    data: pyspark.sql.DataFrame
        The GLEIF Level 2 data as the Bronze layer holds it.
    relationship_type: str
        The value of ``Relationship.RelationshipType`` to select, such as
        ``'IS_ULTIMATELY_CONSOLIDATED_BY'``.
    column: str
        Name the counterpart is returned under, such as ``'ultimate_parent_lei'``.

    Returns
    -------
    pyspark.sql.DataFrame
        A frame with an ``lei`` column and ``column``, one row per LEI.
    """
    related = data \
        .filter(func.col("`Relationship.RelationshipType`") == relationship_type) \
        .filter(func.col("`Relationship.RelationshipStatus`") == ACTIVE_RELATIONSHIP) \
        .withColumnRenamed("Relationship.StartNode.NodeID", "lei") \
        .withColumnRenamed("Relationship.EndNode.NodeID", column) \
        .transform(lambda frame: text_columns(frame, ["lei", column])) \
        .withColumn("lei", normalised_lei("lei")) \
        .withColumn(column, normalised_lei(column))
    return first_per_lei(related, [func.col(column).asc_nulls_last()])


def mfi_sector():
    """Return the expression that reads the sector off an MFI's category.

    The categories the register is known to use are mapped to the vocabulary of
    the entity master data set and anything else to :data:`MFI_SECTOR_OTHER`,
    so that an institution on the register is never left without a sector. See
    :data:`MFI_SECTOR_OTHER` for why the fallback is not simply nothing.
    """
    expression = func
    for category, sector in MFI_SECTORS.items():
        expression = expression.when(func.col("CATEGORY") == category, sector)
    return expression.otherwise(func.lit(MFI_SECTOR_OTHER))


def warn_of_unknown_mfi_categories(data):
    """Log the categories of the MFI register that have no sector of their own.

    The run stays valid -- the institutions keep :data:`MFI_SECTOR_OTHER` -- but
    the sector is coarser than the register would allow, which is worth a
    record naming what was not understood rather than a table that is quietly
    less precise than the one before it.

    Parameters
    ----------
    data: pyspark.sql.DataFrame
        The list of MFIs as the Bronze layer holds it.
    """
    known = func.col("CATEGORY").isin(list(MFI_SECTORS))
    # A category that is missing altogether makes ``isin`` answer with null
    # rather than with false, so the comparison is resolved before it is
    # negated. Such a row is reported too: it is described no more precisely
    # than one whose category is spelled in a way the module does not know.
    unknown = data.filter(~func.coalesce(known, func.lit(False))) \
        .select("CATEGORY").distinct().collect()
    if not unknown:
        return
    categories = sorted(str(row["CATEGORY"]) for row in unknown)
    logger.warning(
        "Categories of the register have no sector of their own, the "
        "institutions carrying them are described as %s",
        MFI_SECTOR_OTHER,
        extra=context(module="entitymasterdata", layer="silver", source="ECB_MFI",
                      categories="|".join(categories)),
    )


def update_silver_entitymasterdata_public(spark, config_path, day = None):
    """Carry the history of the public entity master data forward to a day.

    Combines every public register of the Bronze layer into one row per LEI,
    as they stand on ``day``, and applies the result to the history
    ``public`` of the Silver layer by the rules of
    :mod:`fincommons.entitymasterdata.history`: an LEI whose description
    changed begins a version on the day, and the rest are left alone. The
    first build begins the history. The versions in force on a day are what
    ``update_silver_entitymasterdata`` puts a proprietary list in front of.

    The history is a Delta table, since a day is applied by rewriting the
    versions it changes in one commit; see :func:`check_history_table`.

    Parameters
    ----------
    spark: pyspark.sql.session.SparkSession
        An active Spark session.
    config_path: str
        Path to the configuration file, where paths are specified. This must be a yaml-file.
    day: datetime.date, optional
        The day the build describes. Where it is left out, the latest snapshot
        of every register is combined and dated today. Where it is given, the
        registers are combined as they stood on it, by
        :func:`entities_as_of`. A day before the last one applied is refused;
        the last one applied again replaces what it did.

    Examples
    --------
    >>> update_silver_entitymasterdata_public(spark, "path/to/configuration/file")
    """
    ref = common.ref_silver_public(config_path)
    check_history_table(spark, ref, "public")
    with pipeline_run(
        logger,
        "update_silver_entitymasterdata_public",
        module="entitymasterdata",
        layer="silver",
        table="public",
        config_path=config_path,
    ) as outcome:
        _update_silver_entitymasterdata_public(spark, config_path, day, outcome)


# Reading one register
# --------------------------------------------------------------------------
#
# Each register is read from one file of the Bronze layer -- one snapshot of
# it -- into the rows the combination below works with, the LEI normalised and
# every column named as the Silver layer names it. A function here says what a
# register states and nothing about which register wins: that is decided once,
# in :func:`combine_registers`, so that the table built from the latest
# snapshots and a history built from every snapshot apply the same rules.


def normalise_gleif_level_1(data):
    """The entities of GLEIF Level 1, as read from its history: who an LEI is."""
    return with_normalised_lei(data.transform(with_silver_names), "GLEIF_L1")


def normalise_gleif_level_2(data):
    """The current relationships of GLEIF Level 2, as read from its history, one row per LEI.

    The ultimate parent and, for a fund, the asset management company, which
    are the same reading of the same file under different relationship types.
    Both go through :func:`active_relationship`, so that neither can be read
    without the status of the relationship being taken into account.
    """
    data = data.transform(with_silver_names)
    return active_relationship(
        data, "IS_ULTIMATELY_CONSOLIDATED_BY", "ultimate_parent_lei"
    ).join(
        active_relationship(data, "IS_FUND-MANAGED_BY", "amc"),
        on="lei", how="fullouter",
    )


def normalise_gleif_mic_lei(data):
    """The market identifier codes GLEIF links to each LEI, one row per LEI.

    GLEIF links every MIC (ISO 10383) to the LEI of the entity that operates
    the market, and an operator often runs several: a market segment carries
    a MIC of its own beside that of the market, and a group runs a market per
    asset class. Each LEI is therefore given the list of its MICs, sorted and
    without repeats, so that the table stays one row per LEI and the list is
    the same on every run. A MIC is written in upper case without blanks, as
    ISO 10383 writes it, and the LEI as GLEIF writes it, see
    :func:`normalised_lei`.

    Parameters
    ----------
    data: pyspark.sql.DataFrame
        The links of MICs to LEIs, in columns ``mic`` and ``lei``: the
        versions of the history of :mod:`fincommons.gleif.mic_lei` that hold
        on one day.

    Returns
    -------
    pyspark.sql.DataFrame
        A frame with an ``lei`` column and ``mic``, an array of text.
    """
    data = with_normalised_lei(text_columns(data, ["lei", "mic"]), "GLEIF_MIC")
    mic = func.upper(func.regexp_replace(func.col("mic"), r"[\s\p{Z}]", ""))
    return data.withColumn("mic", func.when(mic != "", mic)) \
        .filter(func.col("lei").isNotNull() & func.col("mic").isNotNull()) \
        .groupBy("lei") \
        .agg(func.array_sort(func.collect_set("mic")).alias("mic"))


def normalise_gleif_bic_lei(data):
    """The business identifier codes GLEIF links to each LEI, one row per LEI.

    SWIFT assigns a BIC (ISO 9362) to an institution and one more to each of
    its branches, so a bank often holds several -- a large one some
    thousands -- while a BIC is linked to one LEI with few exceptions. Each
    LEI is therefore given the list of its BICs, sorted and without repeats,
    as with :func:`normalise_gleif_mic_lei`. A BIC is written in upper case
    without blanks, and the LEI as GLEIF writes it, see :func:`normalised_lei`.

    Parameters
    ----------
    data: pyspark.sql.DataFrame
        The links of BICs to LEIs, in columns ``bic`` and ``lei``: the
        versions of the BIC-to-LEI history of :mod:`fincommons.gleif.mapping`
        that hold on one day.

    Returns
    -------
    pyspark.sql.DataFrame
        A frame with an ``lei`` column and ``bic``, an array of text.
    """
    return _codes_of_lei(data, "bic", "GLEIF_BIC") \
        .groupBy("lei") \
        .agg(func.array_sort(func.collect_set("bic")).alias("bic"))


def normalise_gleif_permid_lei(data):
    """The PermID GLEIF links to each LEI, one row per LEI.

    LSEG gives an organisation one PermID, and GLEIF links it to the LEI of
    the entity; in the file of December 2026 two LEIs of more than three
    million are linked to two PermIDs. An LEI is therefore given one PermID,
    the smallest by number where it has more, so that it is the same on every
    run.

    Parameters
    ----------
    data: pyspark.sql.DataFrame
        The links of PermIDs to LEIs, in columns ``permid`` and ``lei``: the
        versions of the PermID-to-LEI history of
        :mod:`fincommons.gleif.mapping` that hold on one day.

    Returns
    -------
    pyspark.sql.DataFrame
        A frame with an ``lei`` column and ``permid``, as text.
    """
    smallest = func.min(func.struct(func.length("permid").alias("_length"),
                                    func.col("permid").alias("permid")))
    return _codes_of_lei(data, "permid", "GLEIF_PERMID") \
        .groupBy("lei") \
        .agg(smallest.getField("permid").alias("permid"))


def _codes_of_lei(data, code, source):
    """The links of ``code`` to LEIs, both written without blanks and in upper case."""
    data = with_normalised_lei(text_columns(data, ["lei", code]), source)
    value = func.upper(func.regexp_replace(func.col(code), r"[\s\p{Z}]", ""))
    return data.withColumn(code, func.when(value != "", value)) \
        .filter(func.col("lei").isNotNull() & func.col(code).isNotNull()) \
        .select("lei", code)


#: The type of the ``mic`` column, for a table built without the MIC-to-LEI
#: history.
MIC_TYPE = "array<string>"

#: The type of the ``bic`` column, for a table built without the BIC-to-LEI
#: history.
BIC_TYPE = "array<string>"

#: The type of the ``permid`` column.
PERMID_TYPE = "string"

#: The identifiers GLEIF's mappings give an entity, by the column of the
#: table: the name of the mapping in :data:`fincommons.gleif.mapping.MAPPINGS`
#: it is read from, the ``normalise_`` function that reads its links, the
#: argument of :func:`combine_registers` that takes them, and the column's type.
GLEIF_IDENTIFIERS = {
    "mic": ("mic", normalise_gleif_mic_lei, "mic_lei", MIC_TYPE),
    "bic": ("bic", normalise_gleif_bic_lei, "bic_lei", BIC_TYPE),
    "permid": ("permid", normalise_gleif_permid_lei, "permid_lei", PERMID_TYPE),
}


def normalise_ecb_investment_fund(data):
    """The funds of one ECB list of investment funds.

    Every fund has the sector ``IF``. The subsector says what the register
    states about UCITS compliance: ``UCIT`` for a UCITS, ``AIFD`` for an
    alternative investment fund and ``INVF`` for a fund the register reports
    neither about. The characteristics of the fund -- ``if_policy``,
    ``if_type`` and ``if_ucits_compl`` -- are what
    :func:`combine_registers` treats apart from the sector; the investment
    policy is in ``if_policy``.
    """
    return data.transform(with_silver_names) \
        .transform(lambda data: with_normalised_lei(data, "ECB_IF")) \
        .filter(func.col("lei").isNotNull()) \
        .withColumn("sector", func.lit("IF")) \
        .withColumn("subsector", func.when(func.col("UCITS compliance") == "Non-UCITS compliant, AIF", "AIFD") \
                                     .when(func.col("UCITS compliance") == "UCITS compliant", "UCIT") \
                                     .otherwise(func.lit("INVF"))) \
        .withColumn("if_policy", func.col("Investment policy")) \
        .withColumnRenamed("Type of investment fund", "if_type") \
        .withColumn("if_type", func.when(func.col("if_type") == "Exchange traded fund (ETF)", "ETF") \
                                   .when(func.col("if_type") == "Private equity fund (PEF)", "PEF") \
                                   .when(func.col("if_type") == "Investment fund other than an Exchange traded fund (ETF) and a Private equity fund (PEF)", "Neither ETF nor PEF") \
                                   .otherwise(func.col("if_type"))) \
        .withColumnRenamed("UCITS compliance", "if_ucits_compl") \
        .withColumn("if_ucits_compl", func.when(func.col("if_ucits_compl") == "Non-UCITS compliant, AIF", "AIF") \
                                          .when(func.col("if_ucits_compl") == "UCITS compliant", "UCITS") \
                                          .otherwise(func.col("if_ucits_compl"))) \
        .transform(lambda data: text_columns(
            data, ["lei", "sector", "subsector", "if_policy", "if_type", "if_ucits_compl"]
        ))


def normalise_ecb_mfi(data):
    """The institutions of one ECB list of MFIs, with the sector their category gives.

    The register is read before the sector is derived from it, so that a
    category the module does not know can be named in the log.
    """
    register = data.transform(with_silver_names) \
        .transform(lambda data: with_normalised_lei(data, "ECB_MFI")) \
        .filter(func.col("lei").isNotNull())
    warn_of_unknown_mfi_categories(register)
    return register \
        .withColumn("sector", mfi_sector()) \
        .transform(lambda data: text_columns(data, ["lei", "sector"]))


#: The entries of EIOPA's register of insurance undertakings that are a
#: registration of the undertaking itself. The others are what it does in
#: another country, whose end says nothing about the undertaking, and which
#: stay open now and then after the undertaking is gone.
EIOPA_HOME_ENTRIES = ("Domestic undertaking", "3rd country branch")


def without_ended_registrations(data, ended, home=None):
    """The entities of an EIOPA register whose registration stands.

    EIOPA keeps an entity on its registers after its registration has ended:
    a quarter of the undertakings of December 2026 had ended theirs, some of
    them ten years before. An entity is kept where one of its registrations
    has no end or one after the reference date of the register.

    Parameters
    ----------
    data: pyspark.sql.DataFrame
        The register, with its ``lei`` normalised.
    ended: str
        The column of the end date.
    home: pyspark.sql.Column, optional
        Which entries are a registration of the entity itself. An entity with
        such an entry is judged by those alone, any other by all it has.
    """
    if not {ended, "ref_date"} <= set(data.columns):
        return data
    # An end that is no date is no reason to drop the entity.
    stands = func.coalesce(
        func.expr(f"try_cast(`{ended}` AS date) > try_cast(ref_date AS date)"),
        func.lit(True))
    home = func.lit(True) if home is None else func.coalesce(home, func.lit(False))
    entity = Window.partitionBy("lei")
    return data \
        .withColumn("_home_stands", func.max(func.when(home, stands)).over(entity)) \
        .withColumn("_any_stands", func.max(stands).over(entity)) \
        .filter(func.coalesce(func.col("_home_stands"), func.col("_any_stands"))) \
        .drop("_home_stands", "_any_stands")


def normalise_eiopa_insurance_undertaking(data):
    """The undertakings of one EIOPA register whose registration stands.

    See :func:`without_ended_registrations`.
    """
    home = func.col("Cross border status").isin(*EIOPA_HOME_ENTRIES) \
        if "Cross border status" in data.columns else None
    return data.transform(with_silver_names) \
        .transform(lambda data: with_normalised_lei(data, "EIOPA_INUN")) \
        .filter(func.col("lei").isNotNull()) \
        .transform(lambda data: without_ended_registrations(
            data, "Registration end date", home)) \
        .withColumn("sector", func.lit("INUN")) \
        .transform(lambda data: text_columns(data, ["lei", "sector"]))


def normalise_eiopa_iorp(data):
    """The institutions of one EIOPA register of IORPs whose registration stands.

    See :func:`without_ended_registrations`.
    """
    return data.transform(with_silver_names) \
        .transform(lambda data: with_normalised_lei(data, "EIOPA_IORP")) \
        .filter(func.col("lei").isNotNull()) \
        .transform(lambda data: without_ended_registrations(
            data, "Registration End Date")) \
        .withColumn("sector", func.lit("ORPI")) \
        .transform(lambda data: text_columns(data, ["lei", "sector"]))


def normalise_esma_ccp(data):
    """The CCPs of one ESMA list of CCPs."""
    return data.transform(with_silver_names) \
        .transform(lambda data: with_normalised_lei(data, "ESMA_CCP")) \
        .filter(func.col("lei").isNotNull()) \
        .transform(lambda data: text_columns(data, ["lei", "sector", "subsector"]))


def _normalise_with_sector(data, source, sector, subsector=None):
    """The entities of a register that says one sector of all of them."""
    return data.transform(with_silver_names) \
        .transform(lambda data: with_normalised_lei(data, source)) \
        .filter(func.col("lei").isNotNull()) \
        .withColumn("sector", func.lit(sector)) \
        .withColumn("subsector", func.lit(subsector).cast("string")) \
        .transform(lambda data: text_columns(data, ["lei", "sector", "subsector"]))


def normalise_pra_bank(data):
    """The banks of one PRA list of banks: credit institutions, ``CDTI``.

    A credit institution has one sector whichever register names it, and no
    subsector, so a bank the PRA lists is described as one the ECB lists.

    A bank incorporated outside the UK stands on the list for its branch in
    the UK, under the LEI of its head office, which is the entity that holds
    the authorisation and so the one described.
    """
    return _normalise_with_sector(data, "PRA_BANK", "CDTI")


def normalise_pra_building_society(data):
    """The building societies of one PRA list: credit institutions, ``CDTI``."""
    return _normalise_with_sector(data, "PRA_BUILDING_SOCIETY", "CDTI")


def normalise_pra_investment_firm(data):
    """The firms of the PRA's list of designated investment firms: ``IFRM``."""
    return _normalise_with_sector(data, "PRA_INVESTMENT_FIRM", "IFRM")


def normalise_fdic(data):
    """The institutions the FDIC insures: credit institutions, ``CDTI``.

    Every class of institution the FDIC insures takes deposits -- commercial
    banks, savings banks and savings associations, and the insured branches
    of foreign banks -- so every one is a credit institution. An institution
    the FDIC knows no LEI of is not taken in, as in every register.
    """
    return _normalise_with_sector(data, "FDIC", "CDTI")


# Combining the registers
# --------------------------------------------------------------------------


def combine_registers(gleif_1, relationships, ccp, inun, orpi, mfi, invfund,
                      mic_lei=None, pra_bank=None, pra_building_society=None,
                      pra_investment_firm=None, fdic=None, bic_lei=None,
                      permid_lei=None):
    """Combine the registers into the public entity master data, one row per LEI.

    The arguments are the registers as the ``normalise_`` functions of this
    module return them, each from one snapshot. Which snapshots they are is the
    caller's business: :func:`update_silver_entitymasterdata_public` passes the
    latest of each.

    Parameters
    ----------
    gleif_1: pyspark.sql.DataFrame
        :func:`normalise_gleif_level_1`. Where it carries ``entity_category``,
        an entity GLEIF categorises as a fund and no register describes is
        given the sector ``IF`` with an empty subsector.
    relationships: pyspark.sql.DataFrame
        :func:`normalise_gleif_level_2`.
    ccp, inun, orpi, mfi, invfund: pyspark.sql.DataFrame
        :func:`normalise_esma_ccp`, :func:`normalise_eiopa_insurance_undertaking`,
        :func:`normalise_eiopa_iorp`, :func:`normalise_ecb_mfi` and
        :func:`normalise_ecb_investment_fund`.
    mic_lei, bic_lei, permid_lei: pyspark.sql.DataFrame, optional
        :func:`normalise_gleif_mic_lei`, :func:`normalise_gleif_bic_lei` and
        :func:`normalise_gleif_permid_lei`. Where one is left out its column
        -- ``mic``, ``bic`` or ``permid`` -- is empty for every entity, so the
        table has the same shape either way.
    pra_bank, pra_building_society, pra_investment_firm, fdic: pyspark.sql.DataFrame, optional
        :func:`normalise_pra_bank`, :func:`normalise_pra_building_society`,
        :func:`normalise_pra_investment_firm` and :func:`normalise_fdic`. A
        register left out contributes nothing.
    """
    # The fund register makes two different kinds of statement, and only one of
    # them is contested. The sector is a claim about what the entity is, which
    # the registers below argue over and the narrowest of them wins. The fund
    # characteristics are facts about a fund that no other register carries, so
    # there is nothing for them to lose to, and they are joined on separately
    # rather than travelling with the sector.
    #
    # Were they to travel with it, a fund that also stands on a register
    # ranked above the fund register would lose them: the sector is decided
    # by keeping one row per LEI, the row kept is the one the winning register
    # contributed, and that row has no such columns. A money market fund is the
    # case that matters, because it stands on the list of MFIs by definition.
    fund_characteristics = first_per_lei(
        invfund.select("lei", "if_policy", "if_type", "if_ucits_compl"),
        [func.col("if_ucits_compl").asc_nulls_last(),
         func.col("if_type").asc_nulls_last(),
         func.col("if_policy").asc_nulls_last()],
    )
    invfund = invfund.select("lei", "sector", "subsector")

    # An entity can appear in more than one register: a central counterparty is
    # licensed as a credit institution in several member states, and a fund can
    # be listed as an MFI where it is a money market fund. The narrower
    # description wins. The precedence is carried by an explicit rank rather
    # than by the order in which the rows of the union arrive, which is not
    # specified.
    # The two EIOPA registers sit next to one another: each names one specific
    # kind of supervised undertaking, which is a narrower statement than the
    # category an institution carries on the MFI list or the fact that it is a
    # fund.
    #
    # They do overlap, and the order between them therefore decides something.
    # A handful of entities stand in both, being insurance undertakings that
    # also run occupational pension business -- the Pensionskassen constituted
    # as insurers, and the institutions a French or Irish group runs for
    # retirement provision. Nine of them did so in the registers of September
    # 2026. The insurance register wins, because it states the authorisation
    # the entity holds, while the IORP register states an activity carried on
    # under it. An organisation that would rather see the activity should swap
    # the two ranks.
    sector = ccp.withColumn("_source_rank", func.lit(1)) \
        .unionByName(inun.withColumn("_source_rank", func.lit(2)), allowMissingColumns=True) \
        .unionByName(orpi.withColumn("_source_rank", func.lit(3)), allowMissingColumns=True) \
        .unionByName(mfi.withColumn("_source_rank", func.lit(4)), allowMissingColumns=True) \
        .unionByName(invfund.withColumn("_source_rank", func.lit(7)), allowMissingColumns=True)
    # Below every register: an entity GLEIF categorises as a fund is an
    # investment fund where no register says what it is. 99.9 per cent of the
    # entities GLEIF Level 2 names a fund manager for were in that category in
    # December 2026, and a register that does describe one -- a pension fund on
    # EIOPA's list, a money market fund on the ECB's -- outranks this. The
    # subsector stays empty, since GLEIF says nothing about the kind of fund;
    # every fund on the ECB's list has one.
    if "entity_category" in gleif_1.columns:
        sector = sector.unionByName(
            gleif_1.filter(func.col("entity_category") == GLEIF_FUND_CATEGORY)
            .select("lei",
                    func.lit("IF").alias("sector"),
                    func.lit(None).cast("string").alias("subsector"),
                    func.lit(8).alias("_source_rank")),
            allowMissingColumns=True)
    # The registers of the PRA and the FDIC rank just below the list of MFIs:
    # like it, each says what kind of institution its entities are, and they
    # cover other jurisdictions, so an entity stands in two of them mostly
    # where a bank of the Union has a branch in the UK, under the LEI of its
    # head office. The ECB's description of it wins then, being the one of
    # its home, and the narrower where it is not a credit institution. For
    # the same reason the FDIC ranks above the PRA: an American bank with a
    # branch in London stands in both, and is an American bank.
    for register, rank in ((fdic, 5), (pra_bank, 6), (pra_building_society, 6),
                           (pra_investment_firm, 6)):
        if register is not None:
            sector = sector.unionByName(
                register.select("lei", "sector", "subsector")
                .withColumn("_source_rank", func.lit(rank)),
                allowMissingColumns=True)

    # The rank settles which register describes the entity. Within one register
    # it settles nothing, and a register can carry an LEI twice: a central
    # counterparty authorised under more than one heading stands in the list of
    # CCPs once per heading, and an institution licensed in several member
    # states stands in the list of MFIs once per state. So the order runs on
    # past the rank, through every remaining column of the frame -- which after
    # the fund characteristics were taken out of it is just the sector and the
    # subsector.
    #
    # That the order covers every column is the point, not a detail: the row
    # kept is then fully determined, and the table is the same over two runs on
    # the same registers. Where the order stopped at the sector, the subsector
    # of a doubly authorised CCP came from whichever row Spark read first,
    # which follows from how the file happened to be partitioned. Between two
    # rows that do state a subsector the alphabetical one wins, which decides
    # nothing anyone asked about -- but it decides it once, here, rather than
    # afresh on every run.
    sector = first_per_lei(
        sector,
        [func.col("_source_rank"),
         func.col("sector").asc_nulls_last(),
         func.col("subsector").asc_nulls_last()],
    ).drop("_source_rank")

    # Enrich GLEIF Level 1 data with sector information
    result = gleif_1.join(sector, on = "lei", how = "leftouter")

    # And with what the fund register says about a fund, whichever register
    # ended up describing it. SUBSECTOR is not among these columns: it is the
    # refinement the winning register offers, so it stays that register's
    # statement rather than being filled in from another taxonomy. For a fund
    # that wins nothing is lost by that, because the investment policy the
    # sector step would have put in SUBSECTOR is what IF_POLICY carries.
    result = result.join(fund_characteristics, on = "lei", how = "leftouter")

    # And with the ultimate parent and the asset management company GLEIF
    # Level 2 reports for it.
    result = result.join(relationships, on = "lei", how = "leftouter")

    # And with the markets it operates, the BICs it holds and its PermID,
    # which GLEIF's mappings name. A mapping is joined onto GLEIF Level 1
    # rather than added to it: a code whose LEI the golden copy does not know
    # names no entity of the table.
    links = {"mic_lei": mic_lei, "bic_lei": bic_lei, "permid_lei": permid_lei}
    for column, (_, _, argument, _) in GLEIF_IDENTIFIERS.items():
        if links[argument] is None:
            result = result.withColumn(column, func.lit(None))
        else:
            result = result.join(links[argument], on = "lei", how = "leftouter")

    # In the shape of the public table, whichever way GLEIF was read: the
    # order of the columns would otherwise follow the joins, the reference
    # date is text in the Bronze layer and a date in the Silver, and each
    # identifier has one type whether its mapping was there or not.
    result = result.withColumn("ref_date", func.col("ref_date").cast("date"))
    for column, (_, _, _, kind) in GLEIF_IDENTIFIERS.items():
        result = result.withColumn(column, func.col(column).cast(kind))
    return result.select(*PUBLIC_COLUMNS)


# The registers as they stood on a day
# --------------------------------------------------------------------------


#: The registers :func:`entities_as_of` reads from snapshots, with the Bronze
#: folder of each and the ``normalise_`` function that reads one snapshot of
#: it. GLEIF is not among them: it is read from the history of
#: :mod:`fincommons.gleif`.
SNAPSHOT_REGISTERS = {
    "ccp": (common.path_bronze_esma_ccp, normalise_esma_ccp),
    "inun": (common.path_bronze_eiopa_insurance_undertaking,
             normalise_eiopa_insurance_undertaking),
    "orpi": (common.path_bronze_eiopa_iorp, normalise_eiopa_iorp),
    "mfi": (common.path_bronze_ecb_mfi, normalise_ecb_mfi),
    "invfund": (common.path_bronze_ecb_investment_fund, normalise_ecb_investment_fund),
    "pra_bank": (common.path_bronze_pra_bank, normalise_pra_bank),
    "pra_building_society": (common.path_bronze_pra_building_society,
                             normalise_pra_building_society),
    "pra_investment_firm": (common.path_bronze_pra_investment_firm,
                            normalise_pra_investment_firm),
    "fdic": (common.path_bronze_fdic_institution, normalise_fdic),
}


#: The columns each register contributes once normalised, all of them text.
#: A register the Bronze layer holds no snapshot of stands in as an empty frame
#: with these columns, so that it contributes nothing rather than stopping the
#: build; see :func:`register_or_empty`.
REGISTER_COLUMNS = {
    "ccp": ["lei", "sector", "subsector"],
    "inun": ["lei", "sector"],
    "orpi": ["lei", "sector"],
    "mfi": ["lei", "sector"],
    "invfund": ["lei", "sector", "subsector", "if_policy", "if_type", "if_ucits_compl"],
    "pra_bank": ["lei", "sector", "subsector"],
    "pra_building_society": ["lei", "sector", "subsector"],
    "pra_investment_firm": ["lei", "sector", "subsector"],
    "fdic": ["lei", "sector", "subsector"],
}

#: What each register is, for the warning that it is missing.
REGISTER_NAMES = {
    "ccp": "ESMA's list of CCPs",
    "inun": "EIOPA's register of insurance undertakings",
    "orpi": "EIOPA's register of IORPs",
    "mfi": "the ECB's list of MFIs",
    "invfund": "the ECB's list of investment funds",
    "pra_bank": "the PRA's list of banks",
    "pra_building_society": "the PRA's list of building societies",
    "pra_investment_firm": "the PRA's list of designated investment firms",
    "fdic": "the FDIC's list of insured institutions",
}


def empty_register(spark, name):
    """A register with no entity, in the columns it contributes once normalised."""
    return spark.createDataFrame(
        [], ", ".join(f"`{column}` string" for column in REGISTER_COLUMNS[name]))


def register_or_empty(spark, config_path, name, path=None):
    """One register normalised, or an empty one where the Bronze layer holds none.

    Every register but GLEIF is optional. GLEIF says who an entity is and is
    the frame the registers are joined onto, so without it there is no table;
    the registers only say what an entity does, and one that has never been
    imported -- because its site refuses the download from where the pipeline
    runs, say -- leaves its sector out rather than stopping the build. Its
    entities are then described by the registers there are, or by none, as an
    entity no register covers always was. The missing register is named in a
    warning, since a table whose sectors lack a whole register reads
    differently.

    Parameters
    ----------
    name: str
        One of :data:`SNAPSHOT_REGISTERS`.
    path: str, optional
        The snapshot to read. Where it is left out the latest the Bronze
        layer holds is read.
    """
    path_of, normalise = SNAPSHOT_REGISTERS[name]
    folder = path_of(config_path)
    if path is None:
        snapshots = snapshot_dates(folder)
        if not snapshots:
            logger.warning(
                "A register has never been imported, the entity master data is built without it",
                extra=context(module="entitymasterdata", layer="silver", register=name,
                              source=REGISTER_NAMES[name], folder=folder),
            )
            return empty_register(spark, name)
        path = latest_bronze_file(folder)
    return normalise(spark.read.parquet(path))


def snapshot_dates(folder):
    """The Bronze snapshots of one register by their reference date, oldest first.

    A register is stored one file per reference date, named ``YYYYMMDD`` or
    ``YYYY-MM-DD``. A file whose name carries no date -- the list of CCPs an
    earlier version stored as ``ccp_list``, replacing it on every import -- is
    dated by the day it was last written, which is the day of the download it
    holds.

    Returns
    -------
    list of tuple
        Pairs of the reference date, :class:`datetime.date`, and the path.
    """
    import datetime as _datetime

    snapshots = []
    for name in sorted(os.listdir(folder)) if os.path.isdir(folder) else []:
        if not name.endswith(".parquet"):
            continue
        digits = "".join(c for c in name if c.isdigit())[:8]
        path = os.path.join(folder, name)
        try:
            day = _datetime.datetime.strptime(digits, "%Y%m%d").date()
        except ValueError:
            day = _datetime.date.fromtimestamp(os.path.getmtime(path))
        snapshots.append((day, path))
    return sorted(snapshots)


def snapshot_as_of(snapshots, day):
    """The latest of ``snapshots`` on or before ``day``, or ``None``."""
    held = [snapshot for snapshot in snapshots if snapshot[0] <= day]
    return held[-1] if held else None


# GLEIF from the history of fincommons.gleif
# --------------------------------------------------------------------------
#
# This module receives GLEIF from :mod:`fincommons.gleif` and holds no copy of
# it: the entities and their parents are read from that module's history,
# which says what GLEIF said on any day since it was begun. The configuration
# file therefore needs a ``gleif`` section. Where the history has not been
# built, :func:`update_entitymasterdata` begins it with that module's own
# :func:`fincommons.gleif.silver.update_gleif`; once it has, carrying it
# forward is that module's business and not this one's. The frames are given
# the names the normalisation reads.


def gleif_history_held(spark, config_path):
    """Whether the GLEIF history of :mod:`fincommons.gleif` is there to read."""
    from ..addressing import delta_table_exists
    from ..gleif import common as gleif_common

    try:
        refs = [gleif_common.ref_silver(config_path, level)
                for level in gleif_common.LEVELS]
    except KeyError:
        return False
    return all(delta_table_exists(spark, ref) for ref in refs)


def require_gleif_history(spark, config_path):
    """Raise where the GLEIF history of :mod:`fincommons.gleif` is not there to read."""
    if not gleif_history_held(spark, config_path):
        raise FileNotFoundError(
            "The GLEIF history of fincommons.gleif has not been built, and the "
            "entity master data reads GLEIF from nowhere else. Give the "
            "configuration file a 'gleif' section and run "
            "fincommons.gleif.update_gleif, or update_entitymasterdata, which "
            "begins the history where it is missing."
        )


def take_gleif(spark, config_path, start_date=None):
    """Have :mod:`fincommons.gleif` download what this module reads of GLEIF.

    Nothing is downloaded where it is held already: this module receives
    GLEIF, and carrying the history forward is the business of the module
    that keeps it. Where the history of the entities and relationships has
    not been built, it is begun with
    :func:`fincommons.gleif.silver.update_gleif`, and its failure is raised,
    since the entity master data cannot be built without GLEIF. Where the
    history of one of the mappings of :data:`GLEIF_IDENTIFIERS` -- the MICs,
    the BICs, the PermIDs -- has not been built, it is built with
    :func:`fincommons.gleif.mapping.update_gleif_mapping`; its failure is
    logged and the update goes on, since the mappings only add an identifier
    to entities the table describes already.

    Parameters
    ----------
    start_date: datetime.date or str, optional
        The first day a history begun here covers. Yesterday where left out,
        so that it begins with the latest publication; an earlier day reads
        GLEIF's publications back to it, which takes longer.

    Returns
    -------
    dict
        For ``gleif`` and the table of each mapping -- ``mic_lei``,
        ``bic_lei``, ``permid_lei`` -- ``"held"`` or ``"begun"``, or
        ``"failed"`` for the history of a mapping that could not be built.
    """
    import datetime as _datetime

    from ..gleif import mapping as gleif_mapping
    from ..gleif import silver as gleif_silver

    taken = {}
    if gleif_history_held(spark, config_path):
        taken["gleif"] = "held"
    else:
        if start_date is None:
            start_date = _datetime.date.today() - _datetime.timedelta(days=1)
        gleif_silver.update_gleif(spark, config_path, start_date)
        require_gleif_history(spark, config_path)
        taken["gleif"] = "begun"

    for column, (name, _, _, _) in GLEIF_IDENTIFIERS.items():
        mapping = gleif_mapping.as_mapping(name)
        if gleif_mapping.mapping_held(spark, config_path, name):
            taken[mapping.table] = "held"
            continue
        try:
            gleif_mapping.update_gleif_mapping(spark, config_path, name)
            taken[mapping.table] = "begun"
        except (requests.RequestException, ValueError, zipfile.BadZipFile):
            logger.error(
                f"The {mapping.title} history of fincommons.gleif could not be "
                f"built, {column} is left empty",
                exc_info=True,
                extra=context(module="entitymasterdata", layer="landing",
                              source=f"GLEIF_{column.upper()}"),
            )
            taken[mapping.table] = "failed"
    return taken


def gleif_from_history(spark, config_path, day=None):
    """GLEIF's entities and relationships, from the history, in this module's names.

    Parameters
    ----------
    day: datetime.date, optional
        The day to read them as of; the records in force now where left out.
        For a day before the history was begun the state it was begun with is
        read, since GLEIF is the frame the registers are joined onto.

    Returns
    -------
    tuple
        The frames :func:`normalise_gleif_level_1` and
        :func:`normalise_gleif_level_2` read -- the entities under the Silver
        names, the relationships under GLEIF's -- and the day the history was
        read as of, which is the day it was begun where ``day`` is before it.
        The entities carry that day as ``ref_date``; where ``day`` is left
        out it is the day of the latest publication the history has applied.
    """
    from datetime import datetime

    from ..gleif import common as gleif_common
    from ..gleif import history as gleif_history

    require_gleif_history(spark, config_path)
    frames, read_as_of, dated = [], None, None
    for level in ("level_1", "level_2"):
        versions = gleif_common.connect_to_gleif(spark, config_path, level)
        if day is None:
            current = versions.where(func.col(gleif_history.VALID_TO).isNull())
            if level == "level_1":
                latest = versions.agg(func.max(gleif_history.PUBLICATION)).first()[0]
                dated = datetime.strptime(latest, "%Y%m%d-%H%M").date() if latest else None
        else:
            begun = versions.agg(func.min(gleif_history.PUBLICATION)).first()[0]
            if begun is None:
                # A level that holds no record at all -- a history begun from
                # a copy of Level 2 without relationships -- is read as it is.
                frames.append(versions)
                continue
            begun = datetime.strptime(begun, "%Y%m%d-%H%M").date()
            as_of = max(day, begun)
            read_as_of = as_of if read_as_of is None else max(read_as_of, as_of)
            # Before the history began, the state it was begun with: the
            # records in force on its first day. Not the first version of
            # every record, which would take in LEIs and relationships that
            # only appeared later.
            current = gleif_history.records_as_of(versions, as_of)
        frames.append(current)

    entities, relationships = frames
    # The Silver names already, which normalise_gleif_level_1 leaves as they
    # are.
    entities = entities.select(
        "lei",
        func.col("legal_name").alias("name"),
        func.col("legal_address_country").alias("country"),
        func.lit(dated if day is None else read_as_of).cast("date").alias("ref_date"),
        "entity_category",
    )
    relationships = relationships.select(
        func.col("start_lei").alias("Relationship.StartNode.NodeID"),
        func.col("end_lei").alias("Relationship.EndNode.NodeID"),
        func.col("relationship_type").alias("Relationship.RelationshipType"),
        func.col("relationship_status").alias("Relationship.RelationshipStatus"),
    )
    return entities, relationships, read_as_of


def entities_as_of(spark, config_path, day):
    """The public entity master data as the registers stood on ``day``.

    Every register is read from its latest snapshot on or before ``day`` and
    the registers are combined by :func:`combine_registers`, the rules the
    public table is built by. A sectoral register with no snapshot by then
    contributes nothing, which :func:`sector_counts_over_time` reports apart
    from a register that had no entity of a sector.

    GLEIF is read from the history of :mod:`fincommons.gleif` as of ``day``;
    see :func:`gleif_from_history`. It is the frame the registers are joined
    onto rather than a statement about a sector, so for a day before the
    history was begun the state it was begun with is read. GLEIF keeps every
    LEI ever issued, lapsed and retired ones included, so an entity a register
    names on ``day`` is in that state; what a later state changes is the name
    and the relationships, which a count of sectors does not read.

    ``mic``, ``bic`` and ``permid`` hold the codes GLEIF linked to an LEI on
    ``day`` where the history of the mapping in :mod:`fincommons.gleif` has
    been built, and are empty otherwise; they are not among the snapshots
    reported, since they say nothing about a sector.

    Returns
    -------
    tuple
        The combined frame, and a dict of the snapshot each register was read
        from, its reference date or ``None``.
    """
    frames, used = {}, {}
    entities, relationships, read_as_of = gleif_from_history(
        spark, config_path, day)
    frames["gleif_1"] = normalise_gleif_level_1(entities)
    frames["relationships"] = normalise_gleif_level_2(relationships)
    used["gleif_1"] = used["relationships"] = read_as_of
    for name, (path_of, normalise) in SNAPSHOT_REGISTERS.items():
        snapshot = snapshot_as_of(snapshot_dates(path_of(config_path)), day)
        if snapshot is None:
            # No snapshot by then, or none at all: the register contributes
            # nothing, as every register but GLEIF is optional.
            frames[name] = empty_register(spark, name)
            used[name] = None
        else:
            frames[name] = register_or_empty(spark, config_path, name, snapshot[1])
            used[name] = snapshot[0]
    from ..gleif import mapping as gleif_mapping

    for name, normalise, argument, _ in GLEIF_IDENTIFIERS.values():
        if gleif_mapping.mapping_held(spark, config_path, name):
            frames[argument] = normalise(
                gleif_mapping.mapping_as_of(spark, config_path, name, day))
    return combine_registers(**frames), used


def sector_counts_over_time(spark, config_path, dates=None):
    """How many entities each sector held, on every date a register was published.

    For every date, :func:`entities_as_of` combines the registers as they
    stood on it and the entities are counted by ``sector``, ``subsector`` and
    ``if_policy``, so that a report can show a sector as a whole or broken
    down by what its register says beyond the sector. This is the history of
    the registers in miniature: one snapshot per register and date, read and
    combined by the same rules as the public table.

    Parameters
    ----------
    spark: pyspark.sql.session.SparkSession
        An active Spark session.
    config_path: str
        Path to the configuration file, where paths are specified. This must be a yaml-file.
    dates: list of datetime.date, optional
        The dates to count on. Every reference date of a snapshot of a
        sectoral register where left out.

    Returns
    -------
    tuple of pandas.DataFrame
        The counts, with the columns ``date``, ``sector``, ``subsector``,
        ``if_policy`` and ``entities``; and the snapshots behind them, with
        ``date``, ``register`` and ``snapshot``, ``None`` where the register
        had no snapshot by then.
    """
    import pandas

    if dates is None:
        dates = history_days(config_path)
    counts, coverage = [], []
    for day in dates:
        entities, used = entities_as_of(spark, config_path, day)
        frame = entities.filter(func.col("sector").isNotNull()) \
            .groupBy("sector", "subsector", "if_policy").count() \
            .withColumnRenamed("count", "entities").toPandas()
        frame.insert(0, "date", day)
        counts.append(frame)
        coverage += [{"date": day, "register": name, "snapshot": snapshot}
                     for name, snapshot in used.items()]
    columns = ["date", "sector", "subsector", "if_policy", "entities"]
    counts = pandas.concat(counts, ignore_index=True) if counts else pandas.DataFrame(columns=columns)
    return counts[columns], pandas.DataFrame(coverage, columns=["date", "register", "snapshot"])


def write_sector_counts(spark, config_path):
    """Write :func:`sector_counts_over_time` beside the Silver layer, for the sector report.

    The counts go to ``sector_counts.parquet`` and the snapshots behind them to
    ``sector_snapshots.parquet``, in the Silver folder of the module, which is
    where the template ``entitymasterdata-sector-report.qmd`` reads them.

    Returns
    -------
    str
        The folder written to.
    """
    folder = common.path_silver_base(config_path)
    if folder is None:
        raise ValueError("The sector counts are written as files, which a Silver "
                         "layer addressed by catalogue name has no folder for.")
    counts, coverage = sector_counts_over_time(spark, config_path)
    os.makedirs(folder, exist_ok=True)
    counts.to_parquet(os.path.join(folder, "sector_counts.parquet"), index=False)
    coverage.to_parquet(os.path.join(folder, "sector_snapshots.parquet"), index=False)
    logger.info(
        "Wrote the sector counts of the registers over time",
        extra=context(module="entitymasterdata", layer="silver",
                      dates=int(counts["date"].nunique()), rows=len(counts)),
    )
    return folder


def _update_silver_entitymasterdata_public(spark, config_path, day, outcome):
    """Do the work of :func:`update_silver_entitymasterdata_public`."""
    import datetime

    if day is None:
        build = latest_public_build(spark, config_path, outcome)
        day = datetime.date.today()
    else:
        day = history.as_date(day)
        build, used = entities_as_of(spark, config_path, day)
    outcome["day"] = day.isoformat()
    outcome.update(apply_day(spark, common.ref_silver_public(config_path), "public",
                             build, day))


def latest_public_build(spark, config_path, outcome = None):
    """The public entity master data from the latest snapshot of every register.

    One row per LEI, in :data:`PUBLIC_COLUMNS`. GLEIF is read from the history
    of :mod:`fincommons.gleif` as it stands and is required. Every other
    register is optional: one the Bronze layer holds no snapshot of
    contributes nothing, with a warning; see :func:`register_or_empty`.
    ``outcome`` is kept for the callers that pass one; nothing is recorded in
    it.
    """
    entities, relationships, _ = gleif_from_history(spark, config_path)

    result = combine_registers(
        gleif_1=normalise_gleif_level_1(entities),
        relationships=normalise_gleif_level_2(relationships),
        **{name: register_or_empty(spark, config_path, name)
           for name in SNAPSHOT_REGISTERS},
        **{argument: gleif_identifier_links(spark, config_path, column)
           for column, (_, _, argument, _) in GLEIF_IDENTIFIERS.items()},
    )
    return result


def gleif_identifier_links(spark, config_path, column):
    """The codes of one of GLEIF's mappings that hold for each LEI now, or ``None``.

    ``column`` is ``"mic"``, ``"bic"`` or ``"permid"``; see
    :data:`GLEIF_IDENTIFIERS`. The mapping is kept by the pipeline of its own
    in :mod:`fincommons.gleif.mapping`, which this module reads rather than
    downloads. Unlike a register, its absence does not stop the update: the
    codes add an identifier to entities the table describes already, so where
    the configuration file has no ``gleif`` section, or the history has not
    been built, the table is built with the column empty, and a warning says
    so.
    """
    from ..gleif import mapping as gleif_mapping

    name, normalise, _, _ = GLEIF_IDENTIFIERS[column]
    if not gleif_mapping.mapping_held(spark, config_path, name):
        logger.warning(
            f"The {gleif_mapping.as_mapping(name).title} history of "
            f"fincommons.gleif has not been built, {column} is left empty",
            extra=context(module="entitymasterdata", layer="silver",
                          source=f"GLEIF_{column.upper()}"),
        )
        return None
    return normalise(gleif_mapping.current_mapping(spark, config_path, name))


def gleif_mic_lei(spark, config_path):
    """The MICs GLEIF links to each LEI now, or ``None``; see :func:`gleif_identifier_links`."""
    return gleif_identifier_links(spark, config_path, "mic")


# The histories in the Silver layer
# --------------------------------------------------------------------------
#
# A day is applied to a history by computing the whole table anew, from the
# table as it stands and the build of the day, and writing it over the table
# in one Delta commit. The commit names the day in its ``userMetadata``, so
# that the last day applied can be read off the table: a day with no change
# leaves no trace in the versions themselves.

#: The prefix of the ``userMetadata`` of a commit that applied a day.
COMMIT_TAG_PREFIX = "entitymasterdata-silver"

#: How many of the latest commits are searched for the last tag. A history is
#: written by one commit per day, and otherwise only by the upkeep of Delta.
TAG_COMMITS = 50


def commit_tag(table, day):
    """The ``userMetadata`` of the commit that applied ``day`` to ``table``."""
    return f"{COMMIT_TAG_PREFIX}-{table}:{day.isoformat()}"


def check_history_table(spark, ref, table):
    """Refuse a table at ``ref`` that is not a history this module can carry forward.

    The two histories are Delta tables. A table stored as parquet, or a Delta
    table of one row per entity, is what a version of the module before 0.7.0
    wrote under the same name; it is refused rather than overwritten, since
    the history begun over it would begin today and say nothing of the days
    the snapshots of the Bronze layer still hold. Move it aside, and begin
    the history with :func:`rebuild_entitymasterdata_history` (``public``) or
    the next update (``main``).

    Parameters
    ----------
    spark: pyspark.sql.session.SparkSession
        An active Spark session. It is only asked where the table exists.
    ref: fincommons.addressing.TableRef
        Where the history lives.
    table: str
        ``"public"`` or ``"main"``, for the message.

    Raises
    ------
    ValueError
        If the table is not a history.
    """
    from ..addressing import delta_table_exists, read_delta

    where = ref.name if ref.is_named else ref.path
    advice = (f"Move it aside, and begin the history with "
              f"{'rebuild_entitymasterdata_history' if table == 'public' else 'update_silver_entitymasterdata'}.")
    if not ref.is_named and common.file_format_on_disk(ref.path, default=None) == "parquet":
        raise ValueError(
            f"The {table} table at {where} is stored as parquet, as the module "
            f"wrote it before it kept a history; the history is a Delta table. "
            + advice)
    if spark is None or not delta_table_exists(spark, ref):
        return
    if history.VALID_FROM not in read_delta(spark, ref).columns:
        raise ValueError(
            f"The {table} table at {where} holds one row per entity, as the "
            f"module wrote it before it kept a history. " + advice)


def applied_day(spark, ref, table):
    """The last day applied to a history, or ``None`` where it has not been begun."""
    import datetime

    from ..addressing import delta_table, delta_table_exists, read_delta

    if not delta_table_exists(spark, ref):
        return None
    prefix = f"{COMMIT_TAG_PREFIX}-{table}:"
    commits = delta_table(spark, ref).history(TAG_COMMITS) \
        .select("version", "userMetadata").collect()
    for commit in sorted(commits, key=lambda c: c["version"], reverse=True):
        tag = commit["userMetadata"]
        if tag and tag.startswith(prefix):
            return datetime.date.fromisoformat(tag.split(":", 1)[1])
    # A history whose tags have aged out of the search: the latest day any of
    # its versions begins or ends on is the earliest the last day applied can
    # have been.
    row = read_delta(spark, ref).agg(
        func.max(history.VALID_FROM).alias("_began"),
        func.max(func.date_add(history.VALID_TO, 1)).alias("_ended"),
    ).first()
    days = [d for d in (row["_began"], row["_ended"]) if d is not None]
    return max(days) if days else None


def with_columns_of(current, incoming):
    """``current`` with every column of ``incoming`` it lacks, empty.

    A history written before a column was added to the table -- ``bic`` and
    ``permid`` in fincommons 0.13 -- is carried forward with the column empty
    in the versions it holds. An empty column is left out of the hash of a
    record, so a version whose new column is empty is the same version as
    before, and only an entity the new column says something about begins a
    new one.
    """
    for field in incoming.schema.fields:
        if field.name not in current.columns:
            current = current.withColumn(field.name, func.lit(None).cast(field.dataType))
    return current


def apply_day(spark, ref, table, build, day, begin = False):
    """Apply the build of ``day`` to the history at ``ref``, in one tagged commit.

    Parameters
    ----------
    spark: pyspark.sql.session.SparkSession
        An active Spark session.
    ref: fincommons.addressing.TableRef
        Where the history lives.
    table: str
        ``"public"`` or ``"main"``: which key the rows have, and which tag
        the commit carries.
    build: pyspark.sql.DataFrame
        One row per key, in the columns of the history but its bookkeeping.
    day: datetime.date
        The day the build describes.
    begin: bool
        Whether the build begins the history afresh, replacing the one there
        is, as :func:`rebuild_entitymasterdata_history` does with its first
        day.

    Returns
    -------
    dict
        How many versions the history holds, how many are in force, and
        how many the day began and closed.

    Raises
    ------
    ValueError
        If ``day`` is before the last day applied.
    """
    from ..addressing import delta_table_exists, read_delta, write_delta

    keys = history.KEYS[table]
    columns = PUBLIC_HISTORY_COLUMNS if table == "public" else MAIN_HISTORY_COLUMNS
    incoming = history.prepare_incoming(
        build.select(*[c for c in columns if c not in history.BOOKKEEPING]), keys, day)
    last = None if begin else applied_day(spark, ref, table)
    if last is not None and day < last:
        raise ValueError(
            f"The {table} history has been carried forward to {last.isoformat()}, "
            f"and {day.isoformat()} is before it. A day before the last one applied "
            f"cannot be applied without rewriting what came after it; rebuild the "
            f"history from the start instead."
        )

    if last is None:
        result = history.initialise_history(incoming)
    else:
        current = with_columns_of(
            history.without_gleif_subsector(
                history.with_entity_key(read_delta(spark, ref)), keys), incoming)
        if day == last:
            current = history.undo_day(current, keys, day)
        result = history.apply_build(current, incoming, keys, day)
    # The table is read and written in the same job, which Delta allows: the
    # read is pinned to the version it began from, and an overwrite only marks
    # the files of that version as removed.
    write_delta(result.select(*columns), ref, mode="overwrite",
                options={"userMetadata": commit_tag(table, day),
                         "overwriteSchema": "true"})
    counts = read_delta(spark, ref).agg(
        func.count(func.lit(1)).alias("_versions"),
        func.sum(func.col(history.VALID_TO).isNull().cast("int")).alias("_in_force"),
        func.sum((func.col(history.VALID_FROM) == func.lit(day)).cast("int")).alias("_began"),
        func.sum((func.col(history.VALID_TO) == func.date_sub(func.lit(day), 1))
                 .cast("int")).alias("_closed"),
    ).first().asDict()
    return {name.lstrip("_"): int(value or 0) for name, value in counts.items()}


def history_frame(spark, config_path, table):
    """The history ``"public"`` or ``"main"`` of the Silver layer, refusing a table that is none."""
    ref = common.TABLES[table](config_path)
    check_history_table(spark, ref, table)
    return history.without_gleif_subsector(
        history.with_entity_key(common.read_silver(spark, ref)), history.KEYS[table])


def entities_on(spark, config_path, day, table = "main"):
    """The entity master data as it stood on ``day``, from its history.

    One row per entity that held on the day: the version of it in force then.
    The main history begins with its first build, since the proprietary list
    keeps no past of its own, and the public history with the first day it
    was built for -- with :func:`rebuild_entitymasterdata_history`, the first
    snapshot of the Bronze layer. A day before either begins finds no entity
    in it.

    Unlike :func:`entities_as_of`, which combines the snapshots of the Bronze
    layer afresh, this reads what the history recorded, the proprietary list
    included.

    Parameters
    ----------
    spark: pyspark.sql.session.SparkSession
        An active Spark session.
    config_path: str
        Path to the configuration file, where paths are specified. This must be a yaml-file.
    day: datetime.date
        The day.
    table: str
        ``"main"``, the entity master data set, or ``"public"``, its public
        part.
    """
    if table not in history.KEYS:
        raise ValueError(f"Table {table!r} has no history. Use 'main' or 'public'.")
    return history.records_as_of(
        history_frame(spark, config_path, table), history.as_date(day))


def history_days(config_path):
    """The days a history built from the Bronze layer is carried through.

    Every reference date of a snapshot of a register the Bronze layer holds,
    oldest first: the days on which what the registers state about a sector
    can have changed. GLEIF is read as it stood on each of them from the
    history of :mod:`fincommons.gleif`, which changes with every publication
    and so sets no days of its own.
    """
    return sorted({day for path_of, _ in SNAPSHOT_REGISTERS.values()
                   for day, _ in snapshot_dates(path_of(config_path))})


def rebuild_entitymasterdata_history(spark, config_path, days = None):
    """Build the history ``public`` afresh, from every snapshot of the Bronze layer.

    The history is begun from the first of ``days`` and carried through the
    rest of them, one commit per day, each day combining the registers as
    they stood on it by :func:`entities_as_of`. It replaces the history there
    is, which is what makes it the way to take in a day before the last one
    applied, or to begin a history over snapshots collected before it was.
    The history ``main`` is not rebuilt, since the proprietary list it is
    built from keeps no past of its own; it is carried forward from where it
    stands by the next :func:`update_silver_entitymasterdata`.

    A run that stops leaves the history carried forward to the last day it
    applied, which a second run with the remaining days continues from:
    where the first of ``days`` is the last day the history holds or after
    it, they are applied to it rather than begun afresh (the last day again
    replaces what it recorded). A rebuild over all of the snapshots, with
    ``days`` left out, always begins the history again, as does one whose
    first day is on or before the first day the history holds. Other days
    that begin in between are refused, since begun afresh they would drop every version before them --
    a rebuild that stopped and was overtaken by an update before it was
    re-run, say.

    Parameters
    ----------
    spark: pyspark.sql.session.SparkSession
        An active Spark session.
    config_path: str
        Path to the configuration file, where paths are specified. This must be a yaml-file.
    days: list of datetime.date, optional
        The days to build, every day of :func:`history_days` where left out.
        Where GLEIF is read from the history of :mod:`fincommons.gleif`,
        which changes on more days than the Bronze layer holds snapshots of,
        the days in between can be added here.

    Returns
    -------
    list of dict
        For every day, what it did to the history.

    Examples
    --------
    >>> rebuild_entitymasterdata_history(spark, "path/to/configuration/file")
    """
    ref = common.ref_silver_public(config_path)
    check_history_table(spark, ref, "public")
    every_snapshot = days is None
    days = sorted({history.as_date(d) for d in (history_days(config_path)
                                                if days is None else days)})
    if not days:
        raise FileNotFoundError(
            "The Bronze layer holds no snapshot to build the history from.")
    with pipeline_run(
        logger,
        "rebuild_entitymasterdata_history",
        module="entitymasterdata",
        layer="silver",
        table="public",
        config_path=config_path,
        days=len(days),
    ) as outcome:
        # A run that stopped is continued: days that all come after the last
        # one applied are carried on from it. Otherwise the history begins
        # again: the first day is written over what stood before, and its
        # commit is then the latest tagged one, which the last day applied is
        # read from. The versions replaced stay readable by Delta's time
        # travel until they are vacuumed.
        from ..addressing import read_delta

        last = applied_day(spark, ref, "public")
        continued = not every_snapshot and last is not None and days[0] >= last
        if last is not None and not continued and not every_snapshot:
            # Days that begin after the history does but before its last day
            # cannot be applied to it, and begun afresh they would drop every
            # version before them: a rebuild that stopped and was overtaken by
            # an update, re-run with the days it had left.
            first = read_delta(spark, ref).agg(func.min(history.VALID_FROM)).first()[0]
            if first is not None and days[0] > first:
                raise ValueError(
                    f"The public history runs from {first.isoformat()} to "
                    f"{last.isoformat()}, and the rebuild would begin it again on "
                    f"{days[0].isoformat()}, dropping what came before. Rebuild over "
                    f"every snapshot (days left out), or give days from "
                    f"{first.isoformat()} on."
                )
        outcome["continued"] = continued
        steps = []
        for position, day in enumerate(days):
            build, _ = entities_as_of(spark, config_path, day)
            step = apply_day(spark, ref, "public", build, day,
                             begin=position == 0 and not continued)
            steps.append({"day": day, **step})
            logger.info(
                "Applied a day to the public history",
                extra=context(module="entitymasterdata", layer="silver",
                              table="public", day=day.isoformat(), **step),
            )
        outcome["first"] = days[0].isoformat()
        outcome["last"] = days[-1].isoformat()
        return steps


def update_silver_entitymasterdata(spark, config_path, file_format = None, day = None):
    """Carry the entity master data set forward to a day, and rebuild ``compact``.

    Combines the public entity master data as it stood on ``day`` with the
    proprietary list, if one is provided, and applies the result to the
    history ``main`` of the Silver layer, by the rules of
    :mod:`fincommons.entitymasterdata.history`. The versions in force are then
    written as ``compact``, one row per entity, which is the table
    :func:`fincommons.entitymasterdata.connect_to_entitymasterdata` opens.

    Where an LEI is described by both, the proprietary description wins in
    full: the public row is dropped rather than filled in from, because a list
    an organisation maintains itself states what that organisation holds the
    entity to be. Entities the proprietary list carries without an LEI are
    kept, since there is nothing to match them on in the public data, and are
    known to the history by their ``internal_id_1``. No internal identifier is
    held by two rows of the result; see :func:`read_internal_list`.

    Parameters
    ----------
    spark: pyspark.sql.session.SparkSession
        An active Spark session.
    config_path: str
        Path to the configuration file, where paths are specified. This must be a yaml-file.
    file_format: str, optional
        Format ``compact`` is written in, ``'parquet'`` or ``'delta'``. Where it
        is left out the configuration file decides: a Silver layer addressed
        by catalogue name is written as Delta, and one addressed by path keeps
        the format its table is stored in, or is written as parquet where
        there is no table yet. Parquet asked of a catalogue table, or a format
        other than the one the table is stored in, is refused before anything
        is read. See :func:`fincommons.storage.write_silver` for what the
        choice amounts to. The history is a Delta table whatever is asked.
    day: datetime.date, optional
        The day the build describes, today where it is left out. The public
        history is read as it stood on the day, and has to have begun by
        then. A day before the last one applied is refused; the last one
        applied again replaces what it did, which is how a corrected list is
        taken in on the day.

    Examples
    --------
    >>> update_silver_entitymasterdata(spark, "path/to/configuration/file")
    """
    file_format = common.silver_format(common.ref_silver_compact(config_path), file_format)
    check_history_table(spark, common.ref_silver_main(config_path), "main")
    with pipeline_run(
        logger,
        "update_silver_entitymasterdata",
        module="entitymasterdata",
        layer="silver",
        table="main",
        config_path=config_path,
        file_format=file_format,
    ) as outcome:
        _update_silver_entitymasterdata(spark, config_path, file_format, day, outcome)


def _update_silver_entitymasterdata(spark, config_path, file_format, day, outcome):
    """Do the work of :func:`update_silver_entitymasterdata`."""
    import datetime

    day = datetime.date.today() if day is None else history.as_date(day)
    public_history = history_frame(spark, config_path, "public")
    begun = public_history.agg(func.min(history.VALID_FROM)).first()[0]
    if begun is None or begun > day:
        raise ValueError(
            f"The public history begins on {begun}, after {day.isoformat()}: the "
            f"entity master data set of a day is built from the public entity "
            f"master data of that day."
        )
    public = history.records_as_of(public_history, day)
    # A public history written before fincommons 0.13 lacks bic and permid
    # until a day is applied to it, which carries it forward with them empty.
    for column, (_, _, _, kind) in GLEIF_IDENTIFIERS.items():
        if column not in public.columns:
            public = public.withColumn(column, func.lit(None).cast(kind))
    public = public.select(*PUBLIC_COLUMNS)

    build = main_build(spark, config_path, public, outcome)
    outcome["day"] = day.isoformat()
    outcome.update(apply_day(spark, common.ref_silver_main(config_path), "main",
                             build, day))

    write_compact(spark, config_path, file_format)
    outcome["rows"] = common.read_silver(
        spark, common.ref_silver_compact(config_path)
    ).count()


def write_compact(spark, config_path, file_format = None):
    """Write the versions in force of the history ``main`` as ``compact``.

    One row per entity, in :data:`COLUMNS`, known by the same ``id`` as
    in the history: its LEI, or without one its ``internal_id_1``. The
    key follows from the entity alone, so it is the same in every build.
    An entity that has ended -- an LEI the registers no longer list, an entity
    taken off the proprietary list -- is not in it.
    """
    current = history.current_records(history_frame(spark, config_path, "main"))

    # In the order of the key, so that a lookup by it or by the LEI reads little.
    common.write_silver(
        current.select(*COLUMNS).orderBy(ENTITY_KEY),
        common.ref_silver_compact(config_path),
        file_format = file_format,
    )


def main_build(spark, config_path, public, outcome = None):
    """The entity master data set of one day: the proprietary list in front of ``public``.

    One row per entity, in :data:`MAIN_HISTORY_COLUMNS` but the bookkeeping.

    Parameters
    ----------
    spark: pyspark.sql.session.SparkSession
        An active Spark session.
    config_path: str
        Path to the configuration file, where paths are specified. This must be a yaml-file.
    public: pyspark.sql.DataFrame
        The public entity master data of the day, in :data:`PUBLIC_COLUMNS`.
    outcome: dict, optional
        Where whether a proprietary list was read is recorded.
    """
    if outcome is None:
        outcome = {}
    path_internal = os.path.join(
        common.path_bronze_internal_entitymasterdata(config_path),
        "entitymasterdata_internal.csv",
    )

    # The MICs, BICs and PermIDs are GLEIF's statement of which codes belong
    # to an LEI, not a description of the entity, so they are taken by LEI
    # whichever source describes it -- the proprietary list included, which
    # has no column for them.
    identifiers = list(GLEIF_IDENTIFIERS)
    gleif_codes = public.select("lei", *identifiers).filter(
        reduce(lambda a, b: a | b, [func.col(c).isNotNull() for c in identifiers]))

    if os.path.exists(path_internal):
        internal = read_internal_list(spark, path_internal)

        described_internally = internal.filter(func.col("lei").isNotNull()).select("lei").distinct()
        public = public.join(described_internally, on = "lei", how = "left_anti")

        result = internal.withColumn("_source_rank", func.lit(1)) \
            .unionByName(public.withColumn("_source_rank", func.lit(2)), allowMissingColumns=True)
    else:
        result = with_internal_id_columns(public.withColumn("_source_rank", func.lit(2)))

    # The catch-all entities come last, so that a proprietary list that
    # describes one of them -- with a sector of its own, say -- has its way.
    catch_all = spark.createDataFrame(
        list(CATCH_ALL_ENTITIES.items()), "lei string, name string"
    ).withColumn("_source_rank", func.lit(3))
    result = result.unionByName(catch_all, allowMissingColumns=True)

    # An LEI describes one entity, so it may appear once. Rows without an LEI
    # cannot be matched and are all kept; they have to be set aside first,
    # because a window partitioned by LEI would gather them into a single group
    # and keep one of them. The proprietary list is refused where it carries an
    # LEI twice, and the public rows it describes are gone already, so this
    # finds one row per LEI in every table the update accepts; it stays as the
    # guarantee that the table is keyed by the LEI.
    without_lei = result.filter(func.col("lei").isNull())
    with_lei = first_per_lei(
        result.filter(func.col("lei").isNotNull()),
        [func.col("_source_rank"), func.col("internal_id_1").desc_nulls_last()],
    )
    result = with_lei.unionByName(without_lei).drop("_source_rank")
    result = result.drop(*identifiers).join(gleif_codes, on = "lei", how = "leftouter")

    outcome["internal"] = os.path.exists(path_internal)
    return result.withColumn(ENTITY_KEY, history.entity_key()) \
        .select(*[c for c in MAIN_HISTORY_COLUMNS if c not in history.BOOKKEEPING])


def update_entitymasterdata(spark, config_path, gleif_start_date = None,
                            file_format = None):
    """Update the entity master data set.

    Updates the entity master data set by calling the necessary update
    functions sequentially: the downloads that can be automated, the import of
    everything the landing zone holds into the Bronze layer, and the two steps
    of the Silver layer.

    GLEIF is not downloaded by this module. It is read from the histories of
    :mod:`fincommons.gleif`, and where one of them has not been built it is
    built by that module's own functions; see :func:`take_gleif`. A history
    that is held is read as it stands and not carried forward, which is the
    business of :func:`fincommons.gleif.silver.update_gleif`.

    The list of CCPs and the registers of the ECB and EIOPA are downloaded on
    every run. A register whose download fails is logged and the one the
    Bronze layer holds is used; a register can be placed into the landing zone
    by hand as the module README describes.

    Parameters
    ----------
    spark: pyspark.sql.session.SparkSession
        An active Spark session.
    config_path: str
        Path to the configuration file, where paths are specified. This must
        be a yaml-file, with a ``gleif`` section beside the one of this module.
    gleif_start_date: datetime.date or str, optional
        The first day the GLEIF history covers, where it has to be begun here;
        yesterday where left out. It decides nothing once the history exists.
    file_format: str, optional
        Format ``compact`` is written in, ``'parquet'`` or ``'delta'``. Where
        it is left out the configuration file decides, so that moving the
        Silver layer into a catalogue takes a change of the configuration file
        alone; see :func:`update_silver_entitymasterdata`. The two histories
        are Delta tables whatever is asked.

    Examples
    --------
    >>> update_entitymasterdata(spark, "path/to/configuration/file")
    """
    # The tables are checked before anything is downloaded, so that a format
    # one of them refuses does not surface only after the downloads.
    common.silver_format(common.ref_silver_compact(config_path), file_format)
    check_history_table(spark, common.ref_silver_public(config_path), "public")
    check_history_table(spark, common.ref_silver_main(config_path), "main")
    with pipeline_run(
        logger,
        "update_entitymasterdata",
        module="entitymasterdata",
        config_path=config_path,
    ):
        _update_entitymasterdata(spark, config_path, gleif_start_date, file_format)


def _update_entitymasterdata(spark, config_path, gleif_start_date, file_format):
    """Do the work of :func:`update_entitymasterdata`."""
    # The folders of registers added since the lake was set up, which the
    # downloads and the imports would otherwise find missing.
    common.create_directory_tree(config_path)
    # GLEIF, from fincommons.gleif: begun there where it is missing, read as
    # it stands otherwise.
    take_gleif(spark, config_path, gleif_start_date)
    # The list of CCPs and the registers of the ECB, EIOPA, the PRA and the
    # FDIC are the downloads
    # that run without being asked for, so an environment without access to
    # them -- a cluster without internet access, a host that is down, a page
    # that has changed -- must not stop the update. The Bronze layer keeps the
    # register it imported last, and the failure is recorded.
    unasked = (
        (download_esma_ccp, "ESMA_CCP", "The list of CCPs"),
        (download_ecb_mfi, "ECB_MFI", "The ECB's list of MFIs"),
        (download_ecb_investment_fund, "ECB_IF",
         "The ECB's lists of investment funds"),
        (download_ecb_fvc, "ECB_FVC", "The ECB's lists of FVCs"),
        (download_ecb_psri, "ECB_PSRI", "The ECB's lists of PSRIs"),
        (download_eiopa_insurance_undertaking, "EIOPA_IC",
         "EIOPA's register of insurance undertakings"),
        (download_eiopa_iorp, "EIOPA_IORP", "EIOPA's register of IORPs"),
        (download_pra, "PRA", "The PRA's lists of banks, building societies "
                              "and investment firms"),
        (download_fdic, "FDIC", "The FDIC's list of insured institutions"),
    )
    for download, source, register in unasked:
        try:
            download(config_path)
        except (requests.RequestException, ValueError, zipfile.BadZipFile):
            logger.error(
                f"{register} could not be downloaded, the one in the Bronze "
                "layer is used",
                exc_info=True,
                extra=context(module="entitymasterdata", layer="landing",
                              source=source),
            )

    # Update the Bronze layer
    update_from_landing_to_bronze(config_path)

    # Update the Silver layer
    update_silver_entitymasterdata_public(spark = spark, config_path = config_path)
    update_silver_entitymasterdata(
        spark = spark, config_path = config_path, file_format = file_format
    )


#: What this module offers. Combining the registers of the Bronze layer into
#: the entity master data set, and the pipeline that runs every stage.
__all__ = [
    "ACTIVE_RELATIONSHIP",
    "COLUMNS",
    "COMMIT_TAG_PREFIX",
    "CATCH_ALL_ENTITIES",
    "MAIN_HISTORY_COLUMNS",
    "PUBLIC_HISTORY_COLUMNS",
    "applied_day",
    "apply_day",
    "check_history_table",
    "commit_tag",
    "entities_on",
    "history_days",
    "history_frame",
    "latest_public_build",
    "main_build",
    "rebuild_entitymasterdata_history",
    "write_compact",
    "INTERNAL_COLUMNS",
    "INTERNAL_ID_COLUMNS",
    "LEI_OTHER",
    "LEI_PATTERN",
    "LEI_UNKNOWN",
    "MFI_SECTORS",
    "MFI_SECTOR_OTHER",
    "BIC_TYPE",
    "GLEIF_IDENTIFIERS",
    "MIC_TYPE",
    "PERMID_TYPE",
    "PUBLIC_COLUMNS",
    "active_relationship",
    "check_internal_list",
    "merge_shared_internal_ids",
    "shared_internal_ids",
    "trimmed_internal_id",
    "combine_registers",
    "first_per_lei",
    "latest_bronze_file",
    "with_silver_names",
    "SILVER_NAMES",
    "mfi_sector",
    "normalise_ecb_investment_fund",
    "GLEIF_FUND_CATEGORY",
    "normalise_ecb_mfi",
    "normalise_eiopa_insurance_undertaking",
    "normalise_eiopa_iorp",
    "without_ended_registrations",
    "normalise_esma_ccp",
    "normalise_fdic",
    "normalise_pra_bank",
    "normalise_pra_building_society",
    "normalise_pra_investment_firm",
    "gleif_from_history",
    "gleif_history_held",
    "require_gleif_history",
    "take_gleif",
    "normalise_gleif_level_1",
    "normalise_gleif_level_2",
    "normalise_gleif_bic_lei",
    "normalise_gleif_mic_lei",
    "normalise_gleif_permid_lei",
    "gleif_identifier_links",
    "gleif_mic_lei",
    "with_columns_of",
    "normalised_lei",
    "read_internal_list",
    "text_columns",
    "update_entitymasterdata",
    "update_silver_entitymasterdata",
    "update_silver_entitymasterdata_public",
    "warn_of_malformed_leis",
    "warn_of_unknown_mfi_categories",
    "with_internal_id_columns",
    "INTERNAL_ID_SILVER",
    "with_normalised_lei",
    "write_sector_counts",
    "snapshot_dates",
    "snapshot_as_of",
    "sector_counts_over_time",
    "entities_as_of",
    "SNAPSHOT_REGISTERS",
]
