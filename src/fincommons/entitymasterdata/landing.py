"""Entity master data: the downloads into the landing zone.

Every register can be fetched over the network. GLEIF is not among them: it
is downloaded and kept by :mod:`fincommons.gleif`, whose history this module
reads. ESMA's lists of CCPs are pdf
files at fixed addresses, which are read for the CCPs they name; the ECB's
lists of MFIs, investment funds, FVCs and PSRIs are linked from its pages
under names that change with each list, which are read off the pages; and
EIOPA's registers of insurance undertakings and of IORPs are exported by a
form on their pages, which :func:`download_eiopa_register` sends as the
page's "CSV" link would. The PRA's lists of banks, building societies and
designated investment firms are csv files linked from its page, and the
FDIC's institutions are read from its API. A register can still be placed into the landing
zone by hand, as the module README describes, where a download does not
work. Nothing here removes a file from the landing zone: that is
the business of the Bronze layer, which does it once the file has been read.

A download either leaves the file it was asked for or leaves nothing at all.
The landing zone is not a scratch directory: the Bronze import reads the
reference date off the name of a file, so a file under the name of a register
is a claim that the register is there, and an answer that is not the register
must not be allowed to make that claim. What the server says is checked before
it is written, the bytes go to a name that marks them as incomplete, and the
name the Bronze import looks for is given to them only once they are all there
and, for an archive, once the archive opens.
"""

import datetime
import html
import io
import logging
import os
import re
import tempfile
import time
import zipfile
from urllib.parse import urljoin

import pandas
import requests

from . import common
from ..log import context
from ..marketpricedata.common import USER_AGENT

logger = logging.getLogger(__name__)

#: How long a request may wait, in seconds: to connect, and between two chunks
#: of an answer. Without a limit a stalled connection holds the run
#: indefinitely. The second figure is generous because the archives of the
#: ECB are large, and it is the wait between chunks rather than the time the
#: whole download may take.
TIMEOUT = (30, 300)

#: ESMA's lists of CCPs, which it publishes under Article 88(1) of EMIR as pdf
#: files at fixed addresses: the CCPs authorised in the Union, and the
#: third-country CCPs recognised to offer their services in it, with the Tier
#: ESMA put each of them in.
ESMA_EU_CCP_URL = ("https://www.esma.europa.eu/sites/default/files/library/"
                   "ccps_authorised_under_emir.pdf")
ESMA_TC_CCP_URL = ("https://www.esma.europa.eu/sites/default/files/library/"
                   "third-country_ccps_recognised_under_emir.pdf")

#: The fewest CCPs a list may name before it is taken for a list that was not
#: read: ESMA's lists named 15 authorised and 41 recognised CCPs in October
#: 2026, and a layout the reader no longer understands yields few or none.
ESMA_CCP_MINIMUM = {"EU": 5, "TC": 10}

#: The suffix a file carries while it is being downloaded. The name the file is
#: finally stored under is only given to it once it is complete.
PARTIAL_SUFFIX = ".part"


def download_file(url, target_path, chunk_size = 1024 * 1024):
    """Download a file into the landing zone.

    The answer is written to ``target_path`` with :data:`PARTIAL_SUFFIX`
    appended and renamed only once the download is complete, so a download that
    is interrupted, or that answers with something other than the file, leaves
    nothing behind under the name the Bronze import reads.

    Three things are refused rather than written. An error answer from the
    server is raised, which is the case that matters most here: a link that
    has gone stale answers with an error page that would otherwise be stored
    under the name of the register. An archive that does not
    open is refused as well, for the same answer served with a success status.
    And a request that stalls is given up on rather than waited on forever, see
    :data:`TIMEOUT`.

    Parameters
    ----------
    url: str
        Address of the file.
    target_path: str
        Path the file should be written to. A path ending in ``.zip`` is taken
        to be an archive and the answer has to open as one.
    chunk_size: int
        Number of bytes read from the response at a time.
    """
    partial = target_path + PARTIAL_SUFFIX
    try:
        with requests.get(url, stream=True, timeout=TIMEOUT) as response:
            response.raise_for_status()
            with open(partial, 'wb') as fd:
                for chunk in response.iter_content(chunk_size=chunk_size):
                    fd.write(chunk)
        if target_path.lower().endswith(".zip") and not zipfile.is_zipfile(partial):
            raise zipfile.BadZipFile(
                f"{url} did not answer with a readable archive. Where the link "
                "was taken from a page some time ago, it has most likely been "
                "superseded; take the current one."
            )
        os.replace(partial, target_path)
    finally:
        # Nothing is left under the partial name either, so that a second
        # attempt starts from an empty landing zone rather than from the
        # remains of the first. The file is gone by now where the download
        # succeeded, and was never created where the folder does not exist.
        if os.path.exists(partial):
            os.remove(partial)


def lei_is_valid(lei):
    """Whether a text is an LEI: its form and its check digits (ISO 17442)."""
    return (re.fullmatch(r"[0-9A-Z]{18}[0-9]{2}", lei) is not None
            and int("".join(str(int(c, 36)) for c in lei)) % 97 == 1)


def _matrix(a, b):
    """The product of two PDF transformation matrices."""
    return [a[0] * b[0] + a[1] * b[2], a[0] * b[1] + a[1] * b[3],
            a[2] * b[0] + a[3] * b[2], a[2] * b[1] + a[3] * b[3],
            a[4] * b[0] + a[5] * b[2] + b[4], a[4] * b[1] + a[5] * b[3] + b[5]]


def _page_items(page):
    """The pieces of text of a page with their position, and its thin bars.

    A piece of text comes as ``(text, x, y, size)`` in the coordinates of the
    page, ``y`` its baseline. A bar is a rectangle at most 1.2 points high,
    ``(x, y, width, height)``: the strike-through of a cell, and the rules
    of the table.
    """
    pieces, bars = [], []

    def text(value, cm, tm, font, size):
        if value and value.strip():
            m = _matrix(tm, cm)
            pieces.append((value.strip(), m[4], m[5], size * abs(m[3] or 1)))

    def operator(op, args, cm, tm):
        if op != b"re":
            return
        x, y, w, h = (float(a) for a in args)
        x0, y0 = x * cm[0] + y * cm[2] + cm[4], x * cm[1] + y * cm[3] + cm[5]
        w, h = w * cm[0], h * cm[3]
        if w < 0:
            x0, w = x0 + w, -w
        if h < 0:
            y0, h = y0 + h, -h
        if h <= 1.2 and w > 3:
            bars.append((x0, y0, w, h))

    page.extract_text(visitor_text=text, visitor_operand_before=operator)
    return pieces, bars


def _struck(x, y, size, bars):
    """Whether a bar runs through text at ``(x, y)`` rather than under it."""
    return any(bx <= x + 2 and bx + bw >= x + 6
               and y + 0.05 * size <= by <= y + 0.6 * size
               for bx, by, bw, bh in bars)


def ccps_from_pdf(content):
    """The CCPs of Table 1 of one of ESMA's lists, by LEI.

    The reader looks at the table the way a person does rather than at its
    words alone. A row ESMA has struck through is a CCP whose authorisation or
    recognition was withdrawn -- the British CCPs since Brexit, the Indian
    ones since 2023 -- which ESMA leaves in the table and crosses out. The
    strike-through is not a property of the text but a thin bar drawn through
    it, so it is found by comparing the bars of the page with the position of
    each LEI. A CCP withdrawn and recognised again appears twice, crossed out
    and not; it is current where one of its rows is not crossed out.

    The LEI column is narrow, and an LEI is often wrapped over two lines.
    The pieces are joined where they stand one below the other and only
    where the result has the check digits of an LEI, so that a wrong join
    yields no LEI rather than a false one. Only Table 1 is read: the tables
    after it list the same CCPs again for other purposes.

    Parameters
    ----------
    content: bytes
        The pdf file.

    Returns
    -------
    dict
        For each LEI of the table, ``current`` -- whether a row of it is not
        struck through -- and ``tier``, the Tier of a third-country CCP as
        its current row states it, ``"1"`` or ``"2"``, None where none is
        stated.
    """
    import pypdf

    ccps = {}
    state = "before"
    for page in pypdf.PdfReader(io.BytesIO(content)).pages:
        if state == "after":
            break
        pieces, bars = _page_items(page)
        # The lines of the page, top to bottom, which is where the headings
        # of the tables are told apart: a heading comes in several pieces.
        lines = {}
        for piece in pieces:
            lines.setdefault(round(piece[2]), []).append(piece)
        tokens = []
        for y in sorted(lines, reverse=True):
            line = sorted(lines[y], key=lambda p: p[1])
            heading = " ".join(p[0] for p in line)
            if state == "before" and re.match(r"Table 1\s*:", heading):
                state = "inside"
                continue
            if state == "inside" and re.match(r"Table (1 bis|2)\b", heading):
                state = "after"
                break
            if state == "inside":
                tokens += [p for p in line if re.fullmatch(r"[0-9A-Z]{2,20}", p[0])]
        for value, x, y, size in tokens:
            lei = value if len(value) == 20 and lei_is_valid(value) else None
            if lei is None and len(value) < 20:
                for rest, x2, y2, size2 in tokens:
                    if (y - 2.2 * size <= y2 <= y - 0.5 * size and abs(x2 - x) < 70
                            and len(value) + len(rest) == 20
                            and lei_is_valid(value + rest)):
                        lei = value + rest
                        break
            if lei is None:
                continue
            # The Tier on the LEI's line: the nearest label within reach of
            # it, since the label of the next row can be within reach too.
            tier, nearest = None, None
            for piece in pieces:
                match = re.fullmatch(r"Tier\s*([12])", piece[0])
                distance = abs(piece[2] - y)
                if match and distance < 1.5 * size and (nearest is None or distance < nearest):
                    tier, nearest = match.group(1), distance
            current = not _struck(x, y, size, bars)
            known = ccps.setdefault(lei, {"current": False, "tier": None})
            if current:
                known["current"] = True
                known["tier"] = tier
    return ccps


def esma_ccp_list(eu, tc):
    """The list of current CCPs from ESMA's two lists, as the Bronze import reads it.

    Parameters
    ----------
    eu, tc: bytes
        The pdf files of the CCPs authorised in the Union and of the
        recognised third-country CCPs.

    Returns
    -------
    pandas.DataFrame
        ``LEI``, ``SECTOR`` -- always ``CCP`` -- and ``SUBSECTOR``: ``EUCCP``
        for a CCP authorised in the Union, ``T1CCP`` or ``T2CCP`` for a
        recognised third-country CCP of Tier 1 or 2. A CCP whose rows are all
        struck through is left out.

    Raises
    ------
    ValueError
        If either list names fewer current CCPs than
        :data:`ESMA_CCP_MINIMUM`, which is a layout the reader does not
        understand rather than a market without CCPs, or a third-country CCP
        without a Tier.
    """
    import pandas

    rows = []
    for kind, content in (("EU", eu), ("TC", tc)):
        ccps = {lei: ccp for lei, ccp in ccps_from_pdf(content).items()
                if ccp["current"]}
        if len(ccps) < ESMA_CCP_MINIMUM[kind]:
            raise ValueError(
                f"ESMA's list of {kind} CCPs was read as naming {len(ccps)} current "
                "CCPs. ESMA may have changed the layout of the list; the list in "
                "the Bronze layer is kept."
            )
        for lei, ccp in sorted(ccps.items()):
            if kind == "EU":
                subsector = "EUCCP"
            elif ccp["tier"] in ("1", "2"):
                subsector = f"T{ccp['tier']}CCP"
            else:
                raise ValueError(
                    f"ESMA's list of third-country CCPs states no Tier for the "
                    f"current CCP {lei}. ESMA may have changed the layout of the "
                    "list; the list in the Bronze layer is kept."
                )
            rows.append((lei, "CCP", subsector))
    return pandas.DataFrame(rows, columns=["LEI", "SECTOR", "SUBSECTOR"]) \
        .drop_duplicates("LEI", keep="last")


def download_esma_ccp(config_path, today=None):
    """Download ESMA's lists of CCPs into the landing zone, as one list.

    ESMA publishes the CCPs authorised in the Union and the recognised
    third-country CCPs as pdf files; the two are read, see
    :func:`ccps_from_pdf`, and stored with the columns ``LEI``, ``SECTOR`` and
    ``SUBSECTOR``, which the Bronze import reads. Nothing is stored where
    either list cannot be read; see :func:`esma_ccp_list`.

    ESMA publishes only the current lists and dates neither, so the list is
    stored as ``YYYYMMDD.csv`` under the day of the download, as EIOPA's
    registers are, and the Bronze layer keeps one list per day. A history of
    the register can only be built from the lists kept, since a list once
    replaced cannot be fetched again. A second download on the same day
    replaces the first.

    Parameters
    ----------
    config_path: str
        Path to the configuration file, where paths are specified. This must be a yaml-file.
    today: datetime.date, optional
        The day the list is stored under. The present where left out.

    Returns
    -------
    int
        The number of current CCPs stored.
    """
    today = today or datetime.date.today()
    target = os.path.join(common.path_landing_esma_ccp(config_path), f"{today:%Y%m%d}.csv")
    logger.info(
        "Downloading register into the landing zone",
        extra=context(module="entitymasterdata", layer="landing",
                      source="ESMA_CCP", file=os.path.basename(target)),
    )
    lists = []
    for url in (ESMA_EU_CCP_URL, ESMA_TC_CCP_URL):
        with requests.get(url, headers={"User-Agent": USER_AGENT},
                          timeout=TIMEOUT) as answer:
            answer.raise_for_status()
            if not answer.content.startswith(b"%PDF"):
                raise ValueError(f"{url} did not answer with a pdf file.")
            lists.append(answer.content)
    ccps = esma_ccp_list(*lists)
    _store(ccps.to_csv(index=False).encode("utf-8"), target)
    return len(ccps)


# EIOPA
# --------------------------------------------------------------------------

#: The page of EIOPA's register of insurance undertakings.
EIOPA_INSURANCE_UNDERTAKING_URL = (
    "https://register.eiopa.europa.eu/registers/register-of-insurance-undertakings"
)

#: The page of EIOPA's register of institutions for occupational retirement
#: provision.
EIOPA_IORP_URL = (
    "https://register.eiopa.europa.eu/registers/"
    "register-of-institutions-for-occupational-retirement-provision"
)

#: How often an export EIOPA turns away is asked for, and how long is waited
#: in between, in seconds. EIOPA's gateway now and then answers an export
#: with ``403 Forbidden`` that it serves a moment later, as it did in the first
#: run of the download; each attempt starts again from the page, for a fresh
#: form.
EIOPA_ATTEMPTS = 3
EIOPA_WAIT = 30
EIOPA_RETRY_STATUS = {403, 429, 500, 502, 503, 504}

#: The name of the control behind a page's "CSV" link, after its last ``$``.
#: The CSV export is the one downloaded rather than the "Excel" one,
#: ``lkbtnExcelExport``: the workbook stores an LEI made of digits alone as a
#: number, which a twenty-digit LEI does not survive -- 276 LEIs of the
#: register of insurance undertakings came out as ``31570010000000000000``
#: and the like, several undertakings under one -- while the CSV export
#: writes every value as the register holds it.
CSV_EXPORT = "lkbtnExport"

_FORM = re.compile(r'<form\b[^>]*\baction="([^"]*)"[^>]*\bid="aspnetForm"', re.I)
_HIDDEN = re.compile(r"<input\b[^>]*>", re.I)
_ATTRIBUTE = re.compile(r'\b(type|name|value)="([^"]*)"', re.I)


def export_form(page, url, link=CSV_EXPORT):
    """The request a register page's export link makes, read off the page.

    EIOPA's registers are SharePoint pages, and their export is not a link to
    a file but a postback of the page's form: the browser sends the form back
    with its hidden fields -- the view state, the event validation -- and the
    name of the link as ``__EVENTTARGET``, and the server answers with the
    file. Sending the same form does what clicking the link does.

    Parameters
    ----------
    page: str
        The page, as the server sent it.
    url: str
        Its address, which the form's address is relative to.
    link: str
        The name of the link's control after its last ``$``, see
        :data:`CSV_EXPORT`.

    Returns
    -------
    tuple
        The address the form is sent to and its fields.

    Raises
    ------
    ValueError
        If the page has no form or not the link: a page EIOPA has changed, or
        one that is not the register.
    """
    form = _FORM.search(page)
    target = re.search(r"PostBackOptions\(&quot;([^&\"]*\$" + re.escape(link)
                       + r")&quot;", page)
    if form is None or target is None:
        raise ValueError(
            f"The page {url} has no form with the export {link!r}. EIOPA may "
            "have changed the page; the register can still be stored in the "
            "landing zone by hand, as the module README describes."
        )
    fields = {}
    for tag in _HIDDEN.findall(page):
        attributes = {k.lower(): html.unescape(v) for k, v in _ATTRIBUTE.findall(tag)}
        if attributes.get("type", "").lower() == "hidden" and "name" in attributes:
            fields[attributes["name"]] = attributes.get("value", "")
    fields["__EVENTTARGET"] = html.unescape(target.group(1))
    fields["__EVENTARGUMENT"] = ""
    return urljoin(url, html.unescape(form.group(1))), fields


#: The share of the entities of a register held before that a new export may
#: lack. EIOPA keeps an entity on its registers after its registration has
#: ended, so hardly any ever leaves them: from November to December 2026 none
#: did, but for the exports of six days that lacked whole countries.
EIOPA_MAXIMUM_LOSS = 0.05

#: The fewest entities a home country has to hold for the export to be refused
#: where it lacks all of them.
EIOPA_COUNTRY_MINIMUM = 5


def refuse_incomplete_register(content, held, url):
    """Refuse an export of a register that lacks entities the last one held.

    EIOPA answered the export of the insurance undertakings of 12 to 17
    December 2026 with 21,900 of 34,304 rows: Belgium and Romania were
    missing, and other countries in part. Such a file reads like any other,
    and an entity it lacks loses its sector. An export is refused where it
    lacks more than :data:`EIOPA_MAXIMUM_LOSS` of the entities held, or every
    entity of a home country with at least :data:`EIOPA_COUNTRY_MINIMUM`.

    Parameters
    ----------
    content: bytes
        The CSV export.
    held: str or None
        The newest snapshot of the register in the Bronze layer. Without one
        there is nothing to compare with and nothing is refused.
    url: str
        The page of the register, for the message.

    Raises
    ------
    ValueError
        Naming how many entities are missing, and the countries.
    """
    if held is None:
        return
    before = pandas.read_parquet(held)
    if "LEI" not in before.columns:
        return
    before = before[before["LEI"].notna()]
    now = pandas.read_csv(io.BytesIO(content), sep=";", encoding="utf-8",
                          dtype="string", usecols=["LEI"])["LEI"].dropna()
    leis = set(before["LEI"])
    lost = leis - set(now)
    countries = []
    if "Home Country" in before.columns:
        by_country = before.groupby("Home Country")["LEI"].agg(set)
        countries = [country for country, members in by_country.items()
                     if len(members) >= EIOPA_COUNTRY_MINIMUM and members <= lost]
    if len(lost) > EIOPA_MAXIMUM_LOSS * len(leis) or countries:
        raise ValueError(
            f"The export of {url} lacks {len(lost)} of the {len(leis)} entities "
            f"of the register held, {os.path.basename(held)}"
            + (f", and everything from {', '.join(countries)}" if countries else "")
            + ". It is taken for incomplete and not stored. Where EIOPA did "
            "remove them, store the export in the landing zone by hand, as the "
            "module README describes."
        )


def download_eiopa_register(url, folder, source, today=None, held=None):
    """Download one of EIOPA's registers into the landing zone.

    The page is read for its form, and the form sent back as the "CSV" link
    would send it; see :func:`export_form` and :data:`CSV_EXPORT`. The file is
    stored as ``YYYYMMDD.csv`` under the day of the download, which the Bronze
    import reads as the reference date, as for a workbook stored by hand. A
    second download on the same day replaces the first.

    The answer is checked before it is stored, as in :func:`download_file`:
    an error status is raised, and an answer that is not the register -- the
    page again, which is what a form the server no longer accepts gets -- is
    refused, so that nothing that is not the register is stored under its
    name. So is an export that lacks much of the register held; see
    :func:`refuse_incomplete_register`.

    Parameters
    ----------
    url: str
        The page of the register.
    folder: str
        The folder of the register in the landing zone.
    source: str
        The name of the register in log records.
    today: datetime.date, optional
        The day the register is stored under. The present where left out.
    held: str, optional
        The newest snapshot of the register in the Bronze layer, which the
        export is compared with.
    """
    today = today or datetime.date.today()
    target = os.path.join(folder, f"{today:%Y%m%d}.csv")
    logger.info(
        "Downloading register into the landing zone",
        extra=context(module="entitymasterdata", layer="landing",
                      source=source, file=os.path.basename(target)),
    )
    headers = {"User-Agent": USER_AGENT}
    for attempt in range(EIOPA_ATTEMPTS):
        with requests.get(url, headers=headers, timeout=TIMEOUT) as page:
            page.raise_for_status()
            action, fields = export_form(page.text, url)
            # The cookies of the page keep the export on the server that
            # issued the form's view state.
            cookies = page.cookies
        with requests.post(action, data=fields, headers=headers, cookies=cookies,
                           timeout=TIMEOUT) as answer:
            if (answer.status_code in EIOPA_RETRY_STATUS
                    and attempt + 1 < EIOPA_ATTEMPTS):
                logger.warning(
                    "EIOPA turned the export away, it is asked for again",
                    extra=context(module="entitymasterdata", layer="landing",
                                  source=source, status=answer.status_code,
                                  wait=EIOPA_WAIT),
                )
                time.sleep(EIOPA_WAIT)
                continue
            answer.raise_for_status()
            content = answer.content
        break
    # The register is text in UTF-8, values in quotes and separated by
    # semicolons, and every register of EIOPA has a column "LEI".
    header = content[:4000].decode("utf-8", "replace").splitlines()[:1]
    if not header or '"LEI"' not in header[0].split(";"):
        raise ValueError(
            f"{url} did not answer the export with the register. EIOPA may have "
            "changed the page; the register can still be stored in the landing "
            "zone by hand, as the module README describes."
        )
    refuse_incomplete_register(content, held, url)
    _store(content, target)


def _newest_snapshot(folder):
    """The newest snapshot of a register in its Bronze folder, or ``None``."""
    names = sorted(name for name in os.listdir(folder) if name.endswith(".parquet")) \
        if os.path.isdir(folder) else []
    return os.path.join(folder, names[-1]) if names else None


def download_eiopa_insurance_undertaking(config_path, today=None):
    """Download EIOPA's register of insurance undertakings into the landing zone.

    See :func:`download_eiopa_register`.

    Parameters
    ----------
    config_path: str
        Path to the configuration file, where paths are specified. This must be a yaml-file.
    today: datetime.date, optional
        The day the register is stored under. The present where left out.
    """
    download_eiopa_register(
        EIOPA_INSURANCE_UNDERTAKING_URL,
        common.path_landing_eiopa_insurance_undertaking(config_path),
        "EIOPA_IC", today,
        held=_newest_snapshot(common.path_bronze_eiopa_insurance_undertaking(config_path)),
    )


def download_eiopa_iorp(config_path, today=None):
    """Download EIOPA's register of IORPs into the landing zone.

    See :func:`download_eiopa_register`.

    Parameters
    ----------
    config_path: str
        Path to the configuration file, where paths are specified. This must be a yaml-file.
    today: datetime.date, optional
        The day the register is stored under. The present where left out.
    """
    download_eiopa_register(
        EIOPA_IORP_URL, common.path_landing_eiopa_iorp(config_path),
        "EIOPA_IORP", today,
        held=_newest_snapshot(common.path_bronze_eiopa_iorp(config_path)),
    )


# ECB
# --------------------------------------------------------------------------

#: The ECB's page of the lists of financial institutions, which links the
#: yearly archives of the lists of investment funds.
ECB_LISTS_URL = ("https://www.ecb.europa.eu/stats/financial_corporations/"
                 "list_of_financial_institutions/html/index.en.html")

#: The ECB's page of the daily list of MFIs, which links the list of the day.
ECB_MFI_URL = ("https://www.ecb.europa.eu/stats/financial_corporations/"
               "list_of_financial_institutions/html/daily_list-MID.en.html")

#: The archive of the lists of investment funds of one year. The page also
#: links archives of several years, ``2019-2024``, which hold no list newer
#: than the archive of a single year.
_IF_ARCHIVE = re.compile(r'href="([^"?]*/ecb\.ifd_overview_(\d{4})\.en\.zip)[^"]*"')

#: A list of investment funds inside the archive, ``.../IF_2026_08.xlsx``.
_IF_WORKBOOK = re.compile(r"(?:^|/)(IF_\d{4}_(?:\d{2}|Q[1-4])\.xlsx)$")

#: The archive of the lists of FVCs of one year, as for the investment funds.
_FVC_ARCHIVE = re.compile(r'href="([^"?]*/ecb\.fvcd_overview_(\d{4})\.en\.zip)[^"]*"',
                          re.I)

#: A list of FVCs inside the archive, ``.../FVC_2026_Q3.xlsx``.
_FVC_WORKBOOK = re.compile(r"(?:^|/)(FVC_\d{4}_Q[1-4]\.xlsx)$")

#: The one archive of every list of PSRIs. The year is not in its name, so
#: the pattern gives a year of nought, which makes it the only candidate.
_PSRI_ARCHIVE = re.compile(r'href="([^"?]*/ecb\.psrid_overview\.en\.zip)()[^"]*"')

#: A list of PSRIs inside the archive, ``.../PSRIs_2021.xlsx`` or
#: ``.../PSRIs_2026_H1.xlsx``.
_PSRI_WORKBOOK = re.compile(r"(?:^|/)(PSRIs_\d{4}(?:_H[12])?\.xlsx)$")


#: The list of MFIs of the day, ``mfi_csv_261027.csv``; the page also links
#: the changes of the day, ``mfi_csv_update_...``, and compressed copies.
_MFI_LIST = re.compile(r'href="([^"?]*/mfi_csv_(\d{6})\.csv)"')


def _page(url):
    """A page of the ECB, as text."""
    with requests.get(url, headers={"User-Agent": USER_AGENT},
                      timeout=TIMEOUT) as page:
        page.raise_for_status()
        return page.text


def download_ecb_lists(archive, workbook, period_end, landing, bronze, source):
    """Download the ECB's lists of one sector the Bronze layer lacks into the landing zone.

    The ECB publishes the lists of investment funds, FVCs and PSRIs as
    workbooks gathered in zip archives, which its page of the lists of
    financial institutions links and which are replaced as new lists are
    published. The latest archive is downloaded -- of a single year, where the
    page links several -- and each list in it whose period the Bronze layer
    does not hold yet is put into the landing zone under the name the ECB
    gives it, which the Bronze import reads the period off. A list the Bronze
    layer holds is not unpacked again, so a run after the first puts only the
    lists published since into the landing zone.

    Parameters
    ----------
    archive: re.Pattern
        Matches a link of the page to an archive, its groups the address and
        the year.
    workbook: re.Pattern
        Matches a list inside the archive, its group the name of the file.
    period_end: callable
        Takes the name of a list and returns the last day of its period,
        which names its file in the Bronze layer.
    landing, bronze: str
        The folders of the sector in the landing zone and the Bronze layer.
    source: str
        The name of the register in log records.

    Returns
    -------
    list of str
        The names of the lists put into the landing zone.

    Raises
    ------
    ValueError
        If the page links no archive of the sector.
    """
    page = _page(ECB_LISTS_URL)
    archives = {int(year or 0): href for href, year in archive.findall(page)}
    if not archives:
        raise ValueError(
            f"The page {ECB_LISTS_URL} links no archive of the lists of {source}. "
            "The ECB may have changed the page; the lists can still be stored in "
            "the landing zone by hand, as the module README describes."
        )
    url = urljoin(ECB_LISTS_URL, archives[max(archives)])
    logger.info(
        "Downloading register into the landing zone",
        extra=context(module="entitymasterdata", layer="landing", source=source,
                      file=os.path.basename(url)),
    )
    stored = []
    with tempfile.TemporaryDirectory() as workspace:
        archive_path = os.path.join(workspace, "lists.zip")
        download_file(url, archive_path)
        with zipfile.ZipFile(archive_path) as lists:
            for member in sorted(lists.namelist()):
                match = workbook.search(member)
                if match is None:
                    continue
                name = match.group(1)
                if os.path.exists(os.path.join(bronze, period_end(name) + ".parquet")):
                    continue
                _store(lists.read(member), os.path.join(landing, name))
                stored.append(name)
    return stored


def download_ecb_investment_fund(config_path):
    """Download the lists of investment funds the Bronze layer lacks into the landing zone.

    The lists are monthly or quarterly, ``IF_2026_08.xlsx``, in one archive
    per year; see :func:`download_ecb_lists`.

    Parameters
    ----------
    config_path: str
        Path to the configuration file, where paths are specified. This must be a yaml-file.

    Returns
    -------
    list of str
        The names of the lists put into the landing zone.
    """
    from .bronze import end_of_investment_fund_period

    return download_ecb_lists(
        _IF_ARCHIVE, _IF_WORKBOOK, end_of_investment_fund_period,
        common.path_landing_ecb_investment_fund(config_path),
        common.path_bronze_ecb_investment_fund(config_path), "ECB_IF",
    )


def download_ecb_fvc(config_path):
    """Download the lists of FVCs the Bronze layer lacks into the landing zone.

    The lists are quarterly, ``FVC_2026_Q3.xlsx``, in one archive per year;
    see :func:`download_ecb_lists`.

    Parameters
    ----------
    config_path: str
        Path to the configuration file, where paths are specified. This must be a yaml-file.

    Returns
    -------
    list of str
        The names of the lists put into the landing zone.
    """
    from .bronze import end_of_period

    return download_ecb_lists(
        _FVC_ARCHIVE, _FVC_WORKBOOK, lambda name: end_of_period(name, "FVC"),
        common.path_landing_ecb_fvc(config_path),
        common.path_bronze_ecb_fvc(config_path), "ECB_FVC",
    )


def download_ecb_psri(config_path):
    """Download the lists of PSRIs the Bronze layer lacks into the landing zone.

    The lists are yearly until 2021, ``PSRIs_2021.xlsx``, and half-yearly
    since, ``PSRIs_2026_H1.xlsx``, all of them in one archive; see
    :func:`download_ecb_lists`. On the first run every list since 2014 is
    put into the landing zone.

    Parameters
    ----------
    config_path: str
        Path to the configuration file, where paths are specified. This must be a yaml-file.

    Returns
    -------
    list of str
        The names of the lists put into the landing zone.
    """
    from .bronze import end_of_period

    return download_ecb_lists(
        _PSRI_ARCHIVE, _PSRI_WORKBOOK, lambda name: end_of_period(name, "PSRIs"),
        common.path_landing_ecb_psri(config_path),
        common.path_bronze_ecb_psri(config_path), "ECB_PSRI",
    )


def download_ecb_mfi(config_path):
    """Download the ECB's list of MFIs of the day into the landing zone.

    The page of the daily list links the list of the day as
    ``mfi_csv_<YYMMDD>.csv``, text separated by tabs and encoded in UTF-16,
    which the Bronze import reads as it is. It is stored as
    ``<YYYYMMDD>.csv`` under the day the ECB gives it, and not downloaded
    where the Bronze layer already holds the list of that day.

    Parameters
    ----------
    config_path: str
        Path to the configuration file, where paths are specified. This must be a yaml-file.

    Returns
    -------
    str or None
        The name the list was stored under, or None where the Bronze layer
        holds it already.

    Raises
    ------
    ValueError
        If the page links no list, or the answer is not the list.
    """
    page = _page(ECB_MFI_URL)
    match = _MFI_LIST.search(page)
    if match is None:
        raise ValueError(
            f"The page {ECB_MFI_URL} links no list of MFIs. The ECB may have "
            "changed the page; the list can still be stored in the landing zone "
            "by hand, as the module README describes."
        )
    href, day = match.groups()
    name = f"20{day}.csv"
    if os.path.exists(os.path.join(common.path_bronze_ecb_mfi(config_path),
                                   f"20{day}.parquet")):
        return None
    url = urljoin(ECB_MFI_URL, href)
    logger.info(
        "Downloading register into the landing zone",
        extra=context(module="entitymasterdata", layer="landing", source="ECB_MFI",
                      file=name),
    )
    with requests.get(url, headers={"User-Agent": USER_AGENT},
                      timeout=TIMEOUT) as answer:
        answer.raise_for_status()
        content = answer.content
    try:
        header = content[:2000].decode("utf-16", "ignore")
    except UnicodeError:
        header = ""
    if not content.startswith(b"\xff\xfe") or "RIAD_CODE" not in header:
        raise ValueError(
            f"{url} did not answer with the list of MFIs. The ECB may have "
            "changed the file; the list can still be stored in the landing zone "
            "by hand, as the module README describes."
        )
    _store(content, os.path.join(common.path_landing_ecb_mfi(config_path), name))
    return name


# PRA
# --------------------------------------------------------------------------

#: The page of the Bank of England that links the PRA's lists of the firms it
#: regulates, as csv files under names that change with each list.
PRA_LISTS_URL = ("https://www.bankofengland.co.uk/prudential-regulation/"
                 "authorisations/which-firms-does-the-pra-regulate")

#: The PRA's lists this module reads, by the kind of firm: the pattern of the
#: name the list is linked under, and the folder of the landing zone it is
#: stored in. The monthly lists of banks and of building societies are named
#: after their month, ``banks-list-2612.csv``; the list of designated
#: investment firms is not dated in its name and is replaced when it changes.
#: The lists of insurers and of credit unions are not read: they carry no LEI,
#: which is what the registers are joined to GLEIF on.
PRA_LISTS = {
    "bank": (r"banks-list-(\d{4})\.csv", common.path_landing_pra_bank,
             common.path_bronze_pra_bank),
    "building_society": (r"building-societies-list-(\d{4})\.csv",
                         common.path_landing_pra_building_society,
                         common.path_bronze_pra_building_society),
    "investment_firm": (r"list-of-designated-firms()\.csv",
                        common.path_landing_pra_investment_firm,
                        common.path_bronze_pra_investment_firm),
}

#: The date a PRA list states it describes, ``as at 01 December 2026``.
_PRA_AS_AT = re.compile(r"as at\s+(\d{1,2}\s+[A-Za-z]+\s+\d{4})")


def pra_reference_date(text):
    """The day a PRA list describes, from the line that states it.

    Raises
    ------
    ValueError
        Where the list states no such day, which is no list the module knows.
    """
    match = _PRA_AS_AT.search(text)
    if match is None:
        raise ValueError("the file states no 'as at' date, it is not a PRA list")
    return datetime.datetime.strptime(" ".join(match.group(1).split()), "%d %B %Y").date()


def download_pra(config_path):
    """Download the PRA's lists of banks, building societies and investment firms.

    The page :data:`PRA_LISTS_URL` is read for the lists it links, and every
    list the Bronze layer does not hold yet is stored in the landing zone as
    ``YYYYMMDD.csv``, under the day the list says it describes ("as at"),
    which the Bronze import reads as the reference date. A monthly list whose
    month the Bronze layer already holds is not fetched again; the list of
    designated investment firms, which has no month in its name, is fetched
    and stored only where its day is new. The page links the lists of the
    past year, so a first run brings in a year of them.

    Parameters
    ----------
    config_path: str
        Path to the configuration file, where paths are specified. This must be a yaml-file.

    Returns
    -------
    list of str
        The paths of the lists stored.
    """
    page = _page(PRA_LISTS_URL)
    links = re.findall(r'href="([^"?]*\.csv)[^"]*"', page)
    stored, failed = [], []
    for kind, (pattern, landing_of, bronze_of) in PRA_LISTS.items():
        landing, bronze = landing_of(config_path), bronze_of(config_path)
        held = set(os.listdir(bronze)) if os.path.isdir(bronze) else set()
        found = [(href, re.search(pattern, href)) for href in links]
        found = sorted({(href, m.group(1)) for href, m in found if m})
        if not found:
            failed.append(f"{kind}: the page links none")
            continue
        for href, yymm in found:
            if yymm and any(name.startswith(f"20{yymm[:2]}-{yymm[2:]}") for name in held):
                continue
            url = urljoin(PRA_LISTS_URL, href)
            try:
                with requests.get(url, headers={"User-Agent": USER_AGENT},
                                  timeout=TIMEOUT) as answer:
                    if answer.status_code == 404:
                        # The page has linked a list it does not serve; the others
                        # are fetched all the same.
                        logger.warning(
                            "A list the page links is not there",
                            extra=context(module="entitymasterdata", layer="landing",
                                          source=f"PRA_{kind.upper()}", url=url),
                        )
                        continue
                    if answer.status_code >= 400:
                        # Any other refusal is recorded, and the lists after it
                        # are fetched; the next run tries this one again.
                        failed.append(f"{kind}: {url} answered {answer.status_code}")
                        logger.error(
                            "A list the page links could not be downloaded",
                            extra=context(module="entitymasterdata", layer="landing",
                                          source=f"PRA_{kind.upper()}", url=url,
                                          status=answer.status_code),
                        )
                        continue
                    content = answer.content
            except requests.RequestException as error:
                # A list that cannot be reached is recorded like one refused,
                # and the lists after it are fetched.
                failed.append(f"{kind}: {url}: {error}")
                logger.error(
                    "A list the page links could not be downloaded",
                    extra=context(module="entitymasterdata", layer="landing",
                                  source=f"PRA_{kind.upper()}", url=url),
                )
                continue
            text = content.decode("utf-8-sig", "replace")
            # A list that is not one -- a page served under its name -- is
            # logged and passed over, so that the lists after it are fetched.
            try:
                if not re.search(r'^"?Firm Name"?,"?FRN"?', text, re.M):
                    raise ValueError("the answer is not a PRA list of firms")
                day = pra_reference_date(text)
            except ValueError as error:
                failed.append(f"{os.path.basename(href)}: {error}")
                logger.error(
                    "A list the page links could not be read, the others are fetched",
                    extra=context(module="entitymasterdata", layer="landing",
                                  source=f"PRA_{kind.upper()}", url=url, error=str(error)),
                )
                continue
            target = os.path.join(landing, f"{day:%Y%m%d}.csv")
            if f"{day:%Y-%m-%d}.parquet" in held or os.path.exists(target):
                continue
            logger.info(
                "Downloading register into the landing zone",
                extra=context(module="entitymasterdata", layer="landing",
                              source=f"PRA_{kind.upper()}", file=os.path.basename(target)),
            )
            _store(content, target)
            stored.append(target)
    if failed:
        raise ValueError(
            f"{len(failed)} PRA list(s) could not be downloaded from {PRA_LISTS_URL}, "
            f"the others were: {'; '.join(failed)}. The Bank of England may have "
            "changed the page; a list can still be stored in the landing zone by "
            "hand, as the module README describes."
        )
    return stored


# FDIC
# --------------------------------------------------------------------------

#: The FDIC's API of the institutions it insures.
FDIC_INSTITUTIONS_URL = "https://api.fdic.gov/banks/institutions"

#: The fields of an institution the download keeps: its certificate number,
#: name and LEI, the RSSD ID the Federal Reserve knows it by and that of its
#: holding company, its class and charter, and where it is.
FDIC_FIELDS = ["CERT", "NAME", "LEI", "FED_RSSD", "RSSDHCR", "NAMEHCR", "BKCLASS",
               "CHARTER", "CHRTAGNT", "REGAGNT", "SPECGRPN", "STALP", "CITY",
               "ESTYMD"]

#: How many institutions are asked for at once; the API answers at most 10,000.
FDIC_PAGE = 10000

#: Fewer active institutions than this is an answer gone wrong rather than a
#: banking system: the FDIC insured some 4,200 in December 2026.
FDIC_MINIMUM = 3000


def download_fdic(config_path, today=None):
    """Download the institutions the FDIC insures into the landing zone.

    The active institutions are read from the FDIC's API,
    :data:`FDIC_INSTITUTIONS_URL`, with the fields :data:`FDIC_FIELDS`, and
    stored as ``YYYYMMDD.csv`` under the day of the download, which the
    Bronze import reads as the reference date. The API answers the state of
    today only, so the files kept are the only record of how the list
    changed, as for EIOPA's registers. A second download on the same day
    replaces the first.

    Parameters
    ----------
    config_path: str
        Path to the configuration file, where paths are specified. This must be a yaml-file.
    today: datetime.date, optional
        The day the list is stored under. The present where left out.

    Returns
    -------
    str
        The path of the list stored.

    Raises
    ------
    ValueError
        Where the API answers with fewer than :data:`FDIC_MINIMUM`
        institutions, or with fewer than it says it holds.
    """
    import csv

    today = today or datetime.date.today()
    target = os.path.join(common.path_landing_fdic_institution(config_path),
                          f"{today:%Y%m%d}.csv")
    logger.info(
        "Downloading register into the landing zone",
        extra=context(module="entitymasterdata", layer="landing",
                      source="FDIC", file=os.path.basename(target)),
    )
    rows, total = [], None
    while total is None or len(rows) < total:
        with requests.get(
            FDIC_INSTITUTIONS_URL,
            params={"filters": "ACTIVE:1", "fields": ",".join(FDIC_FIELDS),
                    "limit": FDIC_PAGE, "offset": len(rows), "sort_by": "CERT",
                    "sort_order": "ASC", "format": "json"},
            headers={"User-Agent": USER_AGENT}, timeout=TIMEOUT,
        ) as answer:
            answer.raise_for_status()
            body = answer.json()
        try:
            total = int(body["meta"]["total"])
        except (KeyError, TypeError) as error:
            raise ValueError(f"The FDIC answered without a total: {body!r:.300}") from error
        try:
            page = [entry["data"] for entry in body.get("data") or []]
        except (KeyError, TypeError) as error:
            raise ValueError(f"The FDIC answered in an unknown form: {body!r:.300}") from error
        if not page:
            break
        rows += page
    if len(rows) < max(total or 0, FDIC_MINIMUM):
        raise ValueError(
            f"{FDIC_INSTITUTIONS_URL} answered with {len(rows)} institutions of "
            f"{total}, fewer than the {FDIC_MINIMUM} an answer must hold; nothing "
            "is stored."
        )
    buffer = io.StringIO()
    writer = csv.DictWriter(buffer, fieldnames=FDIC_FIELDS, extrasaction="ignore",
                            quoting=csv.QUOTE_ALL)
    writer.writeheader()
    for row in rows:
        writer.writerow({k: "" if row.get(k) is None else str(row[k]) for k in FDIC_FIELDS})
    _store(buffer.getvalue().encode("utf-8"), target)
    return target


def _store(content, target):
    """Write a file into the landing zone under a temporary name, then its own."""
    partial = target + PARTIAL_SUFFIX
    os.makedirs(os.path.dirname(target), exist_ok=True)
    try:
        with open(partial, "wb") as handle:
            handle.write(content)
        os.replace(partial, target)
    finally:
        if os.path.exists(partial):
            os.remove(partial)


#: What this module offers. Downloading the registers that can be fetched
#: over the network into the landing zone.
__all__ = [
    "ECB_LISTS_URL",
    "ECB_MFI_URL",
    "CSV_EXPORT",
    "EIOPA_INSURANCE_UNDERTAKING_URL",
    "EIOPA_IORP_URL",
    "ESMA_CCP_MINIMUM",
    "ESMA_EU_CCP_URL",
    "ESMA_TC_CCP_URL",
    "PARTIAL_SUFFIX",
    "TIMEOUT",
    "ccps_from_pdf",
    "FDIC_FIELDS",
    "FDIC_INSTITUTIONS_URL",
    "FDIC_MINIMUM",
    "PRA_LISTS",
    "PRA_LISTS_URL",
    "download_fdic",
    "download_pra",
    "pra_reference_date",
    "download_ecb_fvc",
    "download_ecb_investment_fund",
    "download_ecb_lists",
    "download_ecb_mfi",
    "download_ecb_psri",
    "download_eiopa_insurance_undertaking",
    "download_eiopa_iorp",
    "download_eiopa_register",
    "refuse_incomplete_register",
    "download_esma_ccp",
    "download_file",
    "esma_ccp_list",
    "export_form",
    "lei_is_valid",
]
