"""Macroeconomic monitoring for Europe: the series of EA-MD-QD, from their publishers.

EA-MD-QD (Barigozzi, Lissona and Tonni, 2024) is a database of some 120
monthly and quarterly macroeconomic series for the euro area and each of its
ten largest members -- national accounts, the labour market, credit, labour
costs, financial markets, interest rates, production, prices, confidence and
money -- built for forecasting and the analysis of monetary policy. This
module collects the same series for any European country, or the euro area,
from where they are published: the SDMX services of Eurostat, the ECB, the
OECD and the BIS. It keeps them as observations in the shape of SDMX-CSV, so
that every row says which series of which publisher it is, and turns them
into an EA-MD-QD panel where that is wanted.

``common``
    the layout of the data lake, the catalogue of the series
    (:func:`indicators`) and the codes of the areas,
``parse``
    reading an SDMX-CSV answer, and computing the series the module derives,
    in plain Python,
``bronze``
    requesting every series of an area from its publisher, the answer kept
    as it came,
``silver``
    one table with every observation, rebuilt area by area,
``pipeline``
    the whole pipeline in one call, :func:`update_macromonitoringeurope`,
``monitor``
    :func:`panel` and :func:`monitor`, a panel and an overview of one area,
``weo``
    the forecasts of the IMF's World Economic Outlook, in a table of their
    own: :func:`update_weo`, :func:`compare_with_weo`, :func:`weo_revisions`.

Of the published series nothing is kept as history: each run replaces what the
areas it collects held. Of the World Economic Outlook every release is kept.
"""

from .common import *
from .parse import *
from .internal import *
from .bronze import *
from .silver import *
from .pipeline import *
from .monitor import *
from .weo import *
