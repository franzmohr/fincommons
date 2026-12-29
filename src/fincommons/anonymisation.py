"""Replace the names in a table by neutral ones, for a report.

A report on single entities often has to show them without naming them.
:func:`anonymise` puts ``Bank 01``, ``Bank 02`` and so on in the place of the
names or LEIs of a column::

    >>> from fincommons.anonymisation import anonymise
    >>> names = {}
    >>> anonymise(table, "name", label="Bank", names=names)
    >>> anonymise(exposure, ["from_entity", "to_entity"], label="Bank", names=names)

The dictionary ``names`` holds who got which name. Handing the same one to
every call gives an entity the same name in every table and chart of the
report, and it tells the author who is who. It must not reach the reader.

The numbers are given out at random, so neither the alphabet nor the order of
the table shows in them.

Only the column is replaced. What stays in the table can still give an entity
away: another column with its name, a rare combination of country and sector,
or a figure it publishes itself, such as total assets. The function is made
for what is shown in a report. It does not turn a data set into anonymous data
in the terms of the GDPR.
"""

import random

__all__ = ["anonymise"]


def anonymise(df, columns, label="Entity", label_from=None, names=None, keep=(), seed=None):
    """Replace the values of one or more columns by neutral names.

    Parameters
    ----------
    df: pandas.DataFrame or pyspark.sql.DataFrame
        The table. It is not changed. The distinct values of the columns are
        collected, so a Spark frame should hold what the report shows rather
        than a whole population.
    columns: str or list of str
        The column, or the columns, to anonymise. A value has the same name in
        all of them.
    label: str, optional
        What the names begin with, such as ``"Bank"`` for ``Bank 01``. Where
        it is left out they are ``Entity 01`` and so on; an empty label gives
        the number alone.
    label_from: str or list of str, optional
        A column that gives each name its label instead, such as ``"sector"``
        for ``CDTI 01`` and ``IF 01``. Every label is numbered on its own.
        ``label`` is used where the column is empty. Where several columns are
        anonymised, one such column for each of them, in the same order. An
        entity has one name, so where the column says different things about
        it the first of them in the alphabet is taken, and an entity that has
        a name in ``names`` keeps it.
    names: dict, optional
        The names given out so far, by the value they stand for. The names
        this call gives out are added to it. Hand the same dictionary to every
        call of a report.
    keep: str or collection of str
        Values to leave as they are, such as the entity the report is about
        or ``"Other"``.
    seed: int, optional
        Gives the same names whenever the report is rendered again from the
        same values, so that a text can refer to them. Whoever knows the seed
        and the entities can work the names out, so do not print it.

    Returns
    -------
    pandas.DataFrame or pyspark.sql.DataFrame
        The table, of the kind given, with the same columns in the same order.
        The anonymised columns are text. An empty value stays empty.

    Raises
    ------
    TypeError
        If ``df`` is no data frame.
    ValueError
        If a column is not in the table, or ``label_from`` does not name one
        column for each of ``columns``.

    Examples
    --------
    >>> anonymise(df, "name")
    >>> anonymise(df, "name", label="Insurer")
    >>> anonymise(df, "name", label_from="sector")
    >>> anonymise(df, ["from_name", "to_name"], label_from=["from_sector", "to_sector"])
    >>> anonymise(df, "name", label="Bank", keep=["My Bank", "Other"], seed=20261229)
    """
    import pandas

    columns = [columns] if isinstance(columns, str) else list(columns)
    keep = {keep} if isinstance(keep, str) else {str(value) for value in keep}
    names = {} if names is None else names
    is_pandas = isinstance(df, pandas.DataFrame)
    if not is_pandas and not hasattr(df, "sparkSession"):
        raise TypeError(f"df has to be a pandas or Spark data frame, not {type(df).__name__}.")
    if not columns:
        raise ValueError("No column to anonymise was given.")
    label_from = [label_from] if isinstance(label_from, str) else list(label_from or [])
    if label_from and len(label_from) != len(columns):
        raise ValueError(f"label_from names {len(label_from)} columns for the "
                         f"{len(columns)} to anonymise. Give one for each.")
    missing = [c for c in columns + label_from if c not in df.columns]
    if missing:
        raise ValueError(f"Not in the table: {', '.join(map(str, missing))}.")

    pairs = (_pandas_pairs if is_pandas else _spark_pairs)(
        df, list(zip(columns, label_from or [None] * len(columns))))
    # The label of each value; None sorts last, so that it gives way to any other.
    labels = {}
    for value, own in sorted(pairs, key=lambda p: (p[0], p[1] is None, p[1] or "")):
        labels.setdefault(value, label if own is None else own)
    _name({v: own for v, own in labels.items() if v not in keep}, names, seed)
    shown = {value: value if value in keep else names[value] for value in labels}
    return _pandas_named(df, columns, shown) if is_pandas else _spark_named(df, columns, shown)


def _name(labels, names, seed):
    """Add a name to ``names`` for each value of ``labels`` that has none yet."""
    new = sorted(labels.keys() - names.keys())
    (random.SystemRandom() if seed is None else random.Random(seed)).shuffle(new)
    taken = set(names.values())
    for label in {labels[value] or "" for value in new}:
        group = [value for value in new if (labels[value] or "") == label]
        start = f"{label} " if label else ""
        held = sum(name.startswith(start) and name[len(start):].isdigit() for name in taken)
        # Numbers of one width, so that the names sort as text the way they count.
        width = len(str(held + len(group)))
        number = 0
        for value in group:
            while True:
                number += 1
                name = f"{start}{number:0{width}d}"
                if name not in taken:
                    break
            names[value] = name


def _text(label):
    """A label as text without blanks around it, None where there is none."""
    return (str(label).strip() or None) if label is not None else None


def _pandas_pairs(df, columns):
    """Every value of the columns with what its label column says beside it."""
    pairs = set()
    for column, own in columns:
        stated = df[column].notna()
        labels = df.loc[stated, own].astype(object) if own else [None] * int(stated.sum())
        if own:
            labels = labels.where(labels.notna(), None)
        pairs.update((str(value), _text(label))
                     for value, label in zip(df.loc[stated, column], labels))
    return pairs


def _pandas_named(df, columns, shown):
    result = df.copy()
    for column in columns:
        # As objects, since pandas before 2.1 cannot skip the empty values of a
        # categorical column.
        result[column] = df[column].astype(object).map(
            lambda value: shown[str(value)], na_action="ignore").astype("string")
    return result


def _quoted(name):
    from pyspark.sql import functions as func

    return func.col("`" + name.replace("`", "``") + "`")


def _spark_pairs(df, columns):
    """Every value of the columns with what its label column says beside it."""
    from pyspark.sql import functions as func

    pairs = func.array(*[
        func.struct(
            _quoted(column).cast("string").alias("value"),
            (_quoted(own) if own else func.lit(None)).cast("string").alias("label"))
        for column, own in columns])
    rows = df.select(func.explode(pairs).alias("pair")).select("pair.*").distinct().collect()
    return {(row["value"], _text(row["label"])) for row in rows if row["value"] is not None}


def _spark_named(df, columns, shown):
    from pyspark.sql import functions as func

    # The names are joined to the table rather than looked up in a literal, so
    # that the values they stand for are not printed with the plan.
    result = df
    for i, column in enumerate(columns):
        lookup = df.sparkSession.createDataFrame(
            list(shown.items()), f"__value_{i} string, __name_{i} string")
        result = result.join(
            func.broadcast(lookup),
            _quoted(column).cast("string") == func.col(f"__value_{i}"), "left")
    new = {column: func.col(f"__name_{i}").alias(column) for i, column in enumerate(columns)}
    return result.select(*[new.get(c, _quoted(c)) for c in df.columns])
