-- Rewrites LaTeX labels and \ref to Quarto cross-references.
--   ch:x, sec:x -> sec-x   fig:x -> fig-x   tab:x -> tbl-x
-- Underscores become hyphens, since Quarto ids are matched on the prefix.

local map = { ch = "sec", sec = "sec", fig = "fig", tab = "tbl" }

local function qid(label)
  local prefix, rest = label:match("^(%a+):(.*)$")
  if not prefix then return label end
  rest = rest:gsub("[_:]", "-")
  return (map[prefix] or prefix) .. "-" .. rest
end

local function fix_attr(el)
  if el.identifier and el.identifier ~= "" then
    el.identifier = qid(el.identifier)
  end
  return el
end

local Header = function(h)
  -- \section{Title\label{x}} leaves the label as an empty span in the title
  h.content = h.content:walk({
    Span = function(s)
      if #s.content == 0 and s.identifier ~= "" then
        h.identifier = s.identifier
        return {}
      end
    end,
  })
  -- part labels have no Quarto counterpart
  if h.identifier:match("^part:") then h.identifier = "" end
  return fix_attr(h)
end
-- A figure holding one image is written the Quarto way, ![caption](src){#fig-x},
-- rather than as raw HTML.
local Figure = function(f)
  local img
  pandoc.walk_block(pandoc.Div(f.content), { Image = function(i) img = i end })
  if not img then return fix_attr(f) end
  img.identifier = qid(f.identifier)
  img.caption = pandoc.utils.blocks_to_inlines(f.caption.long)
  img.src = "figures/" .. img.src
  img.attributes = {}
  return pandoc.Para({ img })
end
local Table = fix_attr
local Div = fix_attr
local Span = function(s)
  -- a \label pandoc could not attach becomes an empty span: drop it
  if #s.content == 0 and s.identifier ~= "" then return {} end
  return s
end

local Link = function(l)
  local ref = l.attributes["reference"]
  if ref then
    -- Quarto does not number parts; the two parts are named instead
    local parts = { ["part:general"] = "I", ["part:basic-data-lake"] = "II" }
    if parts[ref] then return pandoc.Str(parts[ref]) end
    local cite = pandoc.Citation(qid(ref), "SuppressAuthor")
    return pandoc.Cite({ pandoc.Str("[-@" .. qid(ref) .. "]") }, { cite })
  end
end

-- Headers first, so that the label spans in their titles are still there
return {
  { Header = Header },
  { Figure = Figure, Table = Table, Div = Div, Span = Span, Link = Link },
}
