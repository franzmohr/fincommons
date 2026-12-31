# Contributing to fincommons

fincommons is maintained together by the institutions that use it, and a
contribution is welcome whether it is a fix, a new data set, a test, or a
sentence of documentation that was missing when you needed it. This file says
how to get from a clone to a pull request that can be merged without anyone
having to ask you for more.

The rules a contribution has to follow are set out in the handbook, in the
section *Code access and how to contribute* of
[`docs/handbook/introduction.qmd`](docs/handbook/introduction.qmd). They are few
and follow from the purpose of the package; the checklist of every pull request
repeats them, so that neither the author nor the reviewer has to remember
them.

## Setting up

You need Python 3.11 or later and, for the tests that run Spark, a Java
runtime. Java 17 is the version to install, the one continuous integration
runs on; Spark 4 also runs on Java 21. A Java that Spark does not support need
not fail with a clear message; the run may just stall.

Install the package in editable mode with the `dev` extra, which brings
PySpark, Delta and pytest, into a virtual environment of its own:

```
python -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"
```

[uv](https://docs.astral.sh/uv/) does the same faster, and also works where
the system Python ships without `venv`:

```
uv venv
uv pip install -e ".[dev]"
```

Spark cannot start natively on Windows. Work in WSL there.

## Running the tests

The suite has two tiers. Every test that needs the local Spark session is
marked `spark` as it is collected, by [`tests/conftest.py`](tests/conftest.py),
so a new test lands in the right tier without being marked by hand.

```
pytest -m "not spark"
```

runs the tests that need no Spark session. It takes seconds and is what to run
while working.

```
pytest
```

runs everything. It takes the better part of an hour on a laptop, so it is
usually enough to run the module you changed, for instance
`pytest tests/test_exchangerate.py`, and leave the whole suite to the
continuous integration, which runs it on every pull request.

Nothing in the suite reaches the network by default, and a new test must not
either: where a module downloads something, the test supplies the answer. A
test that checks a module against the publisher itself is skipped unless
`FINCOMMONS_NETWORK=1` is set, as the one of `famafrenchdata` is. Tests run on
synthetic data or on fixtures written into the test, never on data that is not
public.

## Working on the documentation

The documentation is in three places, and a change to the code that alters
what one of them states comes with a change to it:

* the **docstring** of every public function, which states what a caller may
  rely on;
* the **README** of every module, under `src/fincommons/<module>/README.md`,
  which explains how the module is used and why it works the way it does;
* the **handbook** in [`docs/handbook`](docs/handbook), which explains the
  architecture and documents every data set.

The READMEs are Markdown and can be edited in the browser on GitHub, which is
the easiest way to propose a correction: open the file, choose the pencil, and
GitHub turns the edit into a pull request.

The handbook is a [Quarto](https://quarto.org) book, one `.qmd` file per
chapter. Build it with

```
cd docs/handbook
quarto render
```

which writes the HTML and the PDF to `_book`; the PDF needs a TeX distribution,
which `quarto install tinytex` provides. The continuous integration builds it
on every pull request that changes it, fails if the render reports a warning --
an unresolved cross-reference or citation is reported only as one -- and
attaches the book to the run, so a change can be reviewed as it will read
without building it locally. A figure is committed with the source it is drawn
from -- a TikZ `.tex` file or a LibreOffice Draw `.odg` file in
`docs/handbook/figures`, beside the PDF and the SVG made from it -- so that the
next person can change it.

The documentation explains rather than lists: it says why something is done
the way it is, what a caller may rely on, and what was tried and rejected where
that is not obvious. Follow the tone of the chapter or README you are editing.

## Asking for a feature

Asking for something the package does not do yet is a contribution of its own,
and it puts you under no obligation to write it. Open an issue with the
*Feature* template, which asks for the three things a maintainer would
otherwise have to ask for:

* **What you need**, as concretely as you can put it: a function, a column, an
  option, an output. Where it is a figure, how it is defined -- a ratio that
  two institutions both call net debt is rarely the same ratio, and the
  definition is the part that has to be agreed before anything is written.
* **What it is for**: the analysis, the report or the supervisory process it
  serves, and who does it. What fincommons holds is decided by what the
  institutions using it need, so the use case is the argument. A request
  without one is hard to act on even where it would be easy to build, because
  there is nothing to design against and nothing to test against.
* **What you do today** without it -- the query you write, the step you do by
  hand, the figure you take from elsewhere. It is optional, and it is often
  what decides how the feature is built.

Three of the other templates fit a request better than *Feature* does: *New
data set* for a public data set the package does not collect yet, *Change at a
data source* where a pipeline should read another publisher or another file of
one it already reads, and *Documentation* where the package can already do
what you need but nothing says so. Where you cannot tell, the *Feature*
template is the right one; a maintainer will move it.

A request is read, labelled and answered with what it would take and whether it
fits the purpose of the package: infrastructure that several institutions
share, rather than the model or the report of one of them. A request that fits
and that nobody has time for yet stays open and labelled instead of being
closed, so that the next person who needs the same thing finds it and can say
so there. That -- a second institution saying it needs the same figure -- is
the strongest argument a request can carry. Nothing here comes with a date:
fincommons is maintained beside the work it serves.

Take the same care with a request as with a bug: an issue is public, so
describe the data you work with and never paste it.

## Proposing a change

1. Open an issue first for anything larger than a fix, so that the approach
   can be agreed before the work is done. The issue templates ask for what a
   maintainer would otherwise have to ask for.
2. Work on a branch, and keep a pull request to one subject.
3. Push finished work together rather than in many small steps. Commit as
   often as you like, but push once the change is complete, with its tests and
   its documentation, and has passed the tests you ran locally: every push to
   a pull request or to `main` starts the whole suite again.
4. Fill in the checklist of the pull request template.
5. The continuous integration runs the whole suite, the tests against the
   oldest versions of the dependencies the package declares, the licence
   check, the build of the wheel and, where the handbook changed, the build of
   the handbook. A pull request is merged when they pass and a maintainer has
   reviewed it.

A change that removes or renames a name listed in
[`tests/test_public_api.py`](tests/test_public_api.py) breaks the packages that
build on fincommons and calls for a new major version; say so in the pull
request.

## Licensing

fincommons is licensed under the
[European Union Public Licence 1.2](LICENSES/EUPL-1.2.txt), and a contribution
is made under the same licence. Every file is covered by
[`REUSE.toml`](REUSE.toml); `reuse lint` checks it, and the continuous
integration runs it. fincommons depends only on open source packages, and
[`tests/test_licensing.py`](tests/test_licensing.py) fails on an import of
anything else; a new dependency is declared in `pyproject.toml` and added to
the list in that test.

## Reporting a vulnerability

Never in a public issue. [`SECURITY.md`](SECURITY.md) says how.
