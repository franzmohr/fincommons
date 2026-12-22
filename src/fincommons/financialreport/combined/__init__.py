"""Financial reports: the filings of the three regimes in one table.

Three regimes require the annual and periodic reports of listed issuers to be
tagged: the European Single Electronic Format in the Union, the inline XBRL
mandate of the Securities and Exchange Commission in the United States, and
EDINET in Japan. :mod:`fincommons.financialreport.esef`,
:mod:`fincommons.financialreport.sec` and
:mod:`fincommons.financialreport.edinet` each bring one of them into the
lake, as its publisher gives it out. This module puts them side by side.

``common``
    the layout of the combined tables, and what each source does and does not
    cover,
``silver``
    reducing each source to the same columns and putting them one after the
    other, which :func:`update_silver_financialreport` does,
``mapping``
    the only place in the package where a concept of one framework is put
    beside a concept of the other, as a catalogue that says on what basis and
    with what caveat.

Three things this module deliberately does not do.

It does not take anything away from the two source modules. Their tables stay
authoritative and complete, neither imports this module, and neither knows it
exists: an ESEF-only lake builds nothing here and loses nothing by it. The
dependency runs one way.

It does not join the regimes by entity, because it cannot. ESEF prescribes the
legal entity identifier, a filing with the Commission states a central index
key, and neither body publishes a mapping between the two. What GLEIF does
publish is where an entity is registered, which for some tens of thousands of
records is EDGAR -- but nearly all of those are funds, named by a series
identifier, and the record of an operating company points at its state
register. The issuers these tables hold are the ones it does not reach. Each
regime's identifier has a column of its own, and a row has its own regime's
filled and the others empty. It is the one thing
a lake holding both regimes would most like to do, and the honest shape of the
table says so.

It does not rewrite the vocabularies in the tables. ``ifrs-full:Revenue``
and ``us-gaap:Revenues`` stand as they were filed. What the two have in
common is a judgement about accounting, which ``mapping`` records as data
rather than as code. The combined table of facts writes it down only in
``measure``, beside the concept, and only for the first concept of each
measure :data:`~fincommons.financialreport.combined.mapping.MATERIALISED_MEASURES`
names; everything wider is applied per query by whoever has read what it
rests on.

The catalogue of measures is usable on its own. It joins on the concept as
both source tables spell it, so a lake that has only collected ESEF filings
can resolve a measure over :mod:`fincommons.financialreport.esef` directly, without building
a combined table.
"""

from .common import *
from .silver import *
from .mapping import *
