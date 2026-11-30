"""One-off conversion of the LaTeX handbook in docs/handbook into a Quarto book.

Run from the repository root:

    python tools/handbook_to_quarto/convert.py

It reads the .tex files and writes the .qmd chapters next to them; the
LaTeX sources are left untouched. Constructs pandoc cannot read are handled
before pandoc sees them:

* forest directory trees become text trees in code blocks, and a figure
  made of them becomes a Quarto figure div (with subfigures);
* TikZ pictures are compiled to SVG and PDF in figures/ and included;
* PDF figures get an SVG twin for the HTML output;
* \\hl{...} paragraphs (open questions) become callouts.

Cross-references are rewritten to Quarto's prefixes by crossref.lua.
"""

from __future__ import annotations

import re
import subprocess
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
BOOK = HERE.parents[1] / "docs" / "handbook"
FIG = BOOK / "figures"
LUA = HERE / "crossref.lua"

CHAPTERS = [
    ("00-infrastructure", "infrastructure"),
    ("01-exchangerate", "exchangerate"),
    ("01-entitymasterdata", "entitymasterdata"),
    ("01-gleif", "gleif"),
    ("01-firds", "firds"),
    ("01-sts", "sts"),
    ("01-marketpricedata", "marketpricedata"),
    ("01-famafrenchdata", "famafrenchdata"),
    ("01-esef", "esef"),
    ("01-sec", "sec"),
    ("01-edinet", "edinet"),
    ("01-financialreport", "financialreport"),
]


# --------------------------------------------------------------------------
# Helpers for balanced braces


def balanced(text: str, start: int, open_: str = "{", close: str = "}") -> int:
    """Index just after the group opening at text[start]."""
    assert text[start] == open_, text[start : start + 20]
    depth = 0
    i = start
    while i < len(text):
        c = text[i]
        if c == "\\":
            i += 2
            continue
        if c == open_:
            depth += 1
        elif c == close:
            depth -= 1
            if depth == 0:
                return i + 1
        i += 1
    raise ValueError("unbalanced group")


def latex_inline_to_md(tex: str) -> str:
    out = subprocess.run(
        ["pandoc", "-f", "latex", "-t", "markdown", "--wrap=none", "--lua-filter", str(LUA)],
        input=tex,
        capture_output=True,
        text=True,
        check=True,
    ).stdout.strip()
    return out


# --------------------------------------------------------------------------
# forest -> text tree


def parse_forest(body: str):
    """Parse the bracket notation of a forest tree into (label, children)."""
    i = body.index("for tree")
    i = balanced(body, body.index("{", i))
    i = body.index("[", i)

    def node(i):
        assert body[i] == "["
        i += 1
        j = i
        while body[j] not in "[]":
            j += 1
        label = body[i:j].strip()
        children = []
        i = j
        while True:
            while body[i].isspace():
                i += 1
            if body[i] == "]":
                return (label, children), i + 1
            child, i = node(i)
            children.append(child)

    tree, _ = node(i)
    return tree


def clean_label(s: str) -> str:
    s = s.replace("\\_", "_").replace("\\textbackslash{}", "\\").replace("\\&", "&")
    s = re.sub(r"\\(?:emph|textit|texttt|textbf)\{([^}]*)\}", r"\1", s)
    s = s.replace("{", "").replace("}", "").replace("$", "")
    return s.strip()


def render_tree(tree) -> str:
    label, children = tree
    lines = [clean_label(label)]

    def walk(children, prefix):
        for k, (lab, kids) in enumerate(children):
            last = k == len(children) - 1
            lines.append(prefix + ("└── " if last else "├── ") + clean_label(lab))
            walk(kids, prefix + ("    " if last else "│   "))

    walk(children, "")
    return "\n".join(lines)


FOREST_RE = re.compile(r"(\\resizebox\{[^}]*\}\{[^}]*\}\{%?\s*)?\\begin\{forest\}(.*?)\\end\{forest\}(\s*\})?", re.S)


def caption_and_label(tex: str):
    """Last top-level \\caption{...} of a block, and the label inside or after it."""
    k = tex.rfind("\\caption{")
    end = balanced(tex, k + len("\\caption"))
    cap = tex[k + len("\\caption{") : end - 1]
    m = re.search(r"\\label\{([^}]*)\}", cap) or re.search(r"\\label\{([^}]*)\}", tex[end:])
    label = m.group(1) if m else None
    cap = re.sub(r"\\label\{[^}]*\}", "", cap).strip()
    return cap, label


# Placeholders survive pandoc as plain paragraphs and are swapped back after.
blocks: dict[str, str] = {}


def placeholder(md: str) -> str:
    key = f"QBLOCK{len(blocks):03d}Q"
    blocks[key] = md
    return f"\n\n{key}\n\n"


def figure_of_trees(fig: str) -> str:
    cap, label = caption_and_label(fig)
    figid = "#" + quarto_id(label) if label else ""
    subs = re.findall(r"\\begin\{subfigure\}.*?\\end\{subfigure\}", fig, re.S)
    parts = []
    if subs:
        for n, sub in enumerate(subs):
            tree = render_tree(parse_forest(FOREST_RE.search(sub).group(2)))
            subcap, _ = caption_and_label(sub)
            subid = f"{figid}-{'abcdefgh'[n]}" if figid else ""
            parts.append(
                f"::: {{{subid}}}\n\n```text\n{tree}\n```\n\n{latex_inline_to_md(subcap)}\n\n:::"
            )
        # Text trees are too wide to stand side by side, so they are stacked
        layout = ""
    else:
        parts.append(f"```text\n{render_tree(parse_forest(FOREST_RE.search(fig).group(2)))}\n```")
        layout = ""
    body = "\n\n".join(parts)
    return placeholder(f"::: {{{figid}{layout}}}\n\n{body}\n\n{latex_inline_to_md(cap)}\n\n:::")


def quarto_id(label: str) -> str:
    prefix, _, rest = label.partition(":")
    rest = rest.replace("_", "-").replace(":", "-")
    return {"ch": "sec", "sec": "sec", "fig": "fig", "tab": "tbl"}.get(prefix, prefix) + "-" + rest


# --------------------------------------------------------------------------
# TikZ -> SVG/PDF

PREAMBLE_TIKZ = r"""\documentclass[tikz, border=4pt]{standalone}
\usepackage[T1]{fontenc}
\renewcommand{\familydefault}{\sfdefault}
\usetikzlibrary{arrows.meta, positioning}
\begin{document}
%s
\end{document}
"""


def compile_tikz(code: str, name: str) -> None:
    with tempfile.TemporaryDirectory() as tmp:
        tex = Path(tmp) / f"{name}.tex"
        tex.write_text(PREAMBLE_TIKZ % code)
        subprocess.run(["pdflatex", "-interaction=nonstopmode", tex.name], cwd=tmp, check=True, capture_output=True)
        pdf = Path(tmp) / f"{name}.pdf"
        (FIG / f"{name}.pdf").write_bytes(pdf.read_bytes())
        # The SVG goes through DVI, with TikZ told to draw for dvisvgm
        dvi = Path(tmp) / f"{name}-dvi.tex"
        dvi.write_text("\\def\\pgfsysdriver{pgfsys-dvisvgm.def}\n" + PREAMBLE_TIKZ % code)
        subprocess.run(["latex", "-interaction=nonstopmode", dvi.name], cwd=tmp, check=True, capture_output=True)
        subprocess.run(
            ["dvisvgm", "--no-fonts", "--exact-bbox", "-o", str(FIG / f"{name}.svg"), f"{name}-dvi.dvi"],
            cwd=tmp, check=True, capture_output=True,
        )


SOFFICE = "/Applications/LibreOffice.app/Contents/MacOS/soffice"


def odg_to_svg(odg: Path) -> None:
    """The drawn figures have their LibreOffice Draw source beside the PDF."""
    subprocess.run(
        [SOFFICE, "--headless", "--convert-to", "svg", "--outdir", str(odg.parent), str(odg)],
        check=True, capture_output=True,
    )


# --------------------------------------------------------------------------
# Per-document preprocessing


def preprocess(tex: str) -> str:
    tex = re.sub(r"(?m)^\s*%.*\n", "", tex)  # whole-line comments

    # Figures made of forest trees
    def fig_sub(m):
        fig = m.group(0)
        return figure_of_trees(fig) if "\\begin{forest}" in fig else fig

    tex = re.sub(r"\\begin\{figure\}.*?\\end\{figure\}", fig_sub, tex, flags=re.S)

    # TikZ pictures: one per figure, named after the figure label
    def tikz_sub(m):
        fig = m.group(0)
        t = re.search(r"\\begin\{tikzpicture\}.*?\\end\{tikzpicture\}", fig, re.S)
        if not t:
            return fig
        _, label = caption_and_label(fig)
        name = label.partition(":")[2].replace("_", "-")
        compile_tikz(t.group(0), name)
        return fig.replace(t.group(0), f"\\includegraphics{{{name}}}")

    tex = re.sub(r"\\begin\{figure\}.*?\\end\{figure\}", tikz_sub, tex, flags=re.S)

    # Sizes are LaTeX's business; without them pandoc writes a Markdown image
    tex = re.sub(r"\\includegraphics\[[^\]]*\]", r"\\includegraphics", tex)

    # Open questions
    tex = re.sub(r"\\hl\{", r"QOPENQ\\textsc{", tex)

    # \paragraph{Title.} -> bold run-in, which is what it is in the PDF
    tex = re.sub(r"\\paragraph\{([^}]*)\}", r"\\textbf{\1}", tex)

    # A call shown in a quote is a code block
    tex = re.sub(
        r"\\begin\{quote\}\s*\\verb\|([^|]*)\|\s*\\end\{quote\}",
        lambda m: placeholder(f"```python\n{m.group(1)}\n```"),
        tex,
    )
    return tex


def to_markdown(tex: str) -> str:
    md = subprocess.run(
        [
            "pandoc", "-f", "latex", "-t", "markdown-simple_tables-multiline_tables",
            "--wrap=none", "--lua-filter", str(LUA), "--resource-path", str(FIG),
        ],
        input=tex, capture_output=True, text=True, check=True, cwd=BOOK,
    ).stdout
    for key, val in blocks.items():
        md = md.replace(key, val)
    # Open questions -> callouts
    md = re.sub(
        r"(?m)^QOPENQ\[(.*)\]\{\.smallcaps\}\s*$",
        lambda m: f'::: {{.callout-note title="Open question"}}\n{m.group(1)}\n:::',
        md,
    )
    # ... and one inside a paragraph is highlighted, as in the PDF
    md = re.sub(r"QOPENQ\[(.*?)\]\{\.smallcaps\}", r"[\1]{.mark}", md)
    return md


def write(name: str, md: str) -> None:
    # Footnote labels must be unique across the book, which the PDF merges
    md = re.sub(r"\[\^(\d+)\]", rf"[^{name}-\1]", md)
    (BOOK / f"{name}.qmd").write_text(md.rstrip() + "\n")


def main() -> None:
    for odg in FIG.glob("*.odg"):
        odg_to_svg(odg)

    main_tex = (BOOK / "fincommons.tex").read_text()
    body = main_tex.split("\\maketitle", 1)[1].split("\\printbibliography", 1)[0]
    summary, rest = body.split("\\tableofcontents", 1)
    _, rest = rest.split("\\chapter{Introduction}", 1)
    intro, rest = rest.split("\\chapter{Foundational considerations}", 1)
    foundations, rest = rest.split("\\include{00-infrastructure}", 1)
    # Text between \part{...} of the second part and its first chapter
    k = rest.index("\\part{") + len("\\part")
    part2_text = rest[balanced(rest, k) :].split("\\include{", 1)[0]
    foundations = foundations.split("\\part{", 1)[0]

    summary = summary.replace("\\section*{Executive summary}", "")
    write("index", "# Executive summary {.unnumbered}\n\n" + to_markdown(preprocess(summary)))
    # A \chapter in front keeps the sections at the level they have in the chapters
    write("introduction", to_markdown(preprocess("\\chapter{Introduction}\\label{ch:introduction}\n" + intro)))
    write("foundations", to_markdown(preprocess("\\chapter{Foundational considerations}\\label{ch:foundations}\n" + foundations)))
    write("part-pipelines", to_markdown(preprocess("\\chapter{Data pipelines on public data}\n" + part2_text)))
    for src, dst in CHAPTERS:
        write(dst, to_markdown(preprocess((BOOK / f"{src}.tex").read_text())))


if __name__ == "__main__":
    main()
