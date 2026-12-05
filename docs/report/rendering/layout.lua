-- Keep figure captions with their images and leave space around the group.
local function latex(block)
  return pandoc.write(pandoc.Pandoc({block}), "latex"):gsub("%s+$", "")
end

-- Cross-references. Figures and tables carry an identifier (#fig-… or #tbl-…) and
-- print their number as part of the caption ("图 3-1　…"). A reference is an
-- ordinary link whose text is that label: [图 3-1](#fig-architecture). The check
-- pass below fails the build if the text no longer matches the caption or the
-- target does not exist, so renumbering cannot leave stale references.
local targets = {}

local function caption_label(blocks)
  local text = pandoc.utils.stringify(blocks)
  return text:match("^(.-)\u{3000}") or text
end

local function register(identifier, label)
  if identifier ~= "" then targets[identifier] = label or true end
end

local check = {
  Header = function(header) register(header.identifier) end,
  Figure = function(figure)
    register(figure.identifier, caption_label(figure.caption.long))
  end,
  Table = function(tbl)
    register(tbl.identifier, caption_label(tbl.caption.long))
  end,
  Pandoc = function(doc)
    doc:walk({Link = function(link)
      local id = link.target:match("^#(.+)$")
      if not id then return nil end
      local label = targets[id]
      if label == nil then
        error("Link to unknown identifier #" .. id)
      end
      if type(label) == "string" and pandoc.utils.stringify(link.content) ~= label then
        error(string.format("Reference text '%s' does not match caption label '%s' of #%s",
          pandoc.utils.stringify(link.content), label, id))
      end
    end})
  end,
}

-- Prepare images before figures are rewritten into raw LaTeX.
local images = {}
local image_count = 0
local function prepare_image(image)
  if not FORMAT:match("latex") then return nil end
  local source_dir = assert(os.getenv("REPORT_SOURCE_DIR"), "REPORT_SOURCE_DIR is not set")
  local figure_dir = assert(os.getenv("REPORT_FIGURE_DIR"), "REPORT_FIGURE_DIR is not set")
  local target = image.src
  target = target:gsub("%%(%x%x)", function(hex)
    return string.char(tonumber(hex, 16))
  end)
  if target:find("\0", 1, true) then
    error("Report image paths must not contain NUL bytes")
  end
  if target:match("^[%a][%w+.-]*:") or target:match("^//") then
    error("Report images must be local files: " .. target)
  end
  local path = target:sub(1, 1) == "/" and target or source_dir .. "/" .. target
  path = pandoc.path.normalize(path)
  if not pcall(pandoc.pipe, "test", {"-f", path}, "") then
    error("Image does not exist: " .. path)
  end
  if path:lower():match("%.svg$") then
    if not images[path] then
      image_count = image_count + 1
      local output = figure_dir .. "/figure-" .. image_count .. ".pdf"
      pandoc.pipe("rsvg-convert", {"--format=pdf", "--output", output, path}, "")
      images[path] = output
    end
    path = images[path]
  end
  image.src = path
  return image
end

local function add_shared_header(meta)
  if not FORMAT:match("latex") then return nil end
  local path = assert(os.getenv("REPORT_HEADER"), "REPORT_HEADER is not set")
  local file, err = io.open(path, "r")
  if not file then error("Cannot read report header: " .. err) end
  local content = file:read("*a")
  file:close()
  -- Figure rendering can introduce this Pandoc helper after template feature
  -- detection. Supply the same bounds when the outer template did not.
  content = content .. "\n" .. [=[
\makeatletter
\ifdefined\pandocbounded\else
\newsavebox\report@imagebox
\newcommand*\pandocbounded[1]{%
  \sbox\report@imagebox{#1}%
  \Gscale@div\@tempa{\textheight}{\dimexpr\ht\report@imagebox+\dp\report@imagebox\relax}%
  \Gscale@div\@tempb{\linewidth}{\wd\report@imagebox}%
  \ifdim\@tempb\p@<\@tempa\p@\let\@tempa\@tempb\fi
  \ifdim\@tempa\p@<\p@\scalebox{\@tempa}{\usebox\report@imagebox}%
  \else\usebox\report@imagebox\fi
}
\fi
\makeatother
]=]
  local headers = {pandoc.MetaBlocks({pandoc.RawBlock("latex", content)})}
  local includes = meta["header-includes"]
  if includes then
    if pandoc.utils.type(includes) == "List" then
      for _, include in ipairs(includes) do headers[#headers + 1] = include end
    else
      headers[#headers + 1] = includes
    end
  end
  meta["header-includes"] = pandoc.MetaList(headers)
  return meta
end

-- Place the group note above the bold, evenly spaced author names.
function Meta(meta)
  if not FORMAT:match("latex") or not meta.author then
    return nil
  end
  local function metadata_latex(value)
    local blocks = value
    if pandoc.utils.type(value) ~= "Blocks" then
      blocks = {pandoc.Plain(value)}
    end
    return pandoc.write(pandoc.Pandoc(blocks), "latex"):gsub("%s+$", "")
  end
  local authors = meta.author
  if pandoc.utils.type(authors) ~= "List" then authors = {authors} end
  local names = {}
  for _, author in ipairs(authors) do
    names[#names + 1] = "\\textbf{" .. metadata_latex(author) .. "}"
  end
  -- The course's information table (project, difficulty, members) replaces the
  -- plain name line when the metadata supplies it.
  local info_table
  if meta.members then
    local function field(value)
      -- Inside a table cell `\\` ends the row; break the line with \newline.
      return value and (metadata_latex(value):gsub("\\\\\n", "\\newline ")) or ""
    end
    local function cell(width)
      return ">{\\centering\\arraybackslash}m{" .. width .. "}"
    end
    local value_width = "\\dimexpr 25em+2\\tabcolsep+\\arrayrulewidth\\relax"
    local rows = {
      "{\\normalsize\\renewcommand{\\arraystretch}{1.5}",
      "\\begin{tabular}{|" .. cell("10em") .. "|" .. cell("15em") .. "|" .. cell("10em") .. "|}",
      "\\hline",
      "\\textbf{实验项目名称} & \\multicolumn{2}{" .. cell(value_width) .. "|}{"
        .. field(meta.experiment) .. "} \\\\ \\hline",
      "\\textbf{难度等级} & \\multicolumn{2}{" .. cell(value_width) .. "|}{"
        .. field(meta.difficulty) .. "} \\\\ \\hline",
      "\\textbf{姓名} & \\textbf{学号} & \\textbf{工作量占比} \\\\ \\hline",
    }
    for _, member in ipairs(meta.members) do
      rows[#rows + 1] = field(member.name) .. " & " .. field(member.id) .. " & "
        .. field(member.share) .. " \\\\ \\hline"
    end
    rows[#rows + 1] = "\\end{tabular}}"
    info_table = table.concat(rows, "\n")
    meta.members = nil
    meta.experiment = nil
    meta.difficulty = nil
  end
  local rendered = ""
  if meta.affiliation then
    rendered = "{\\normalsize " .. metadata_latex(meta.affiliation) .. "}"
  end
  if meta.thanks then
    rendered = rendered .. "\\thanks{\\protect\\parbox[t]{\\dimexpr\\linewidth-1.8em\\relax}{"
      .. metadata_latex(meta.thanks) .. "}}"
  end
  if info_table then
    rendered = rendered .. "\\\\[1.2em]" .. info_table .. "\\vspace{1.2em}"
  else
    if meta.affiliation then rendered = rendered .. "\\\\[0.3em]" end
    rendered = rendered .. table.concat(names, "\\hspace{1.5em}")
  end
  meta.author = pandoc.MetaInlines({pandoc.RawInline("latex", rendered)})
  meta.thanks = nil
  return meta
end

function Figure(figure)
  if not FORMAT:match("latex") then return nil end
  if #figure.content ~= 1 or figure.content[1].t ~= "Plain"
      or #figure.content[1].content ~= 1 or figure.content[1].content[1].t ~= "Image" then
    error("Report figures must contain one standalone image")
  end
  figure.content[1].content[1].caption = {}
  local image = latex(figure.content[1])
  local caption = pandoc.write(pandoc.Pandoc(figure.caption.long), "latex")
  -- \phantomsection gives hyperref an anchor for \label without a counter.
  local anchor = ""
  if figure.identifier ~= "" then
    anchor = "\\phantomsection\\label{" .. figure.identifier .. "}"
  end
  return pandoc.RawBlock("latex", table.concat({
    "\\begin{center}",
    "\\begin{minipage}{\\linewidth}",
    anchor,
    "\\vspace*{8pt}",
    "\\centering",
    image .. "\\par\\medskip",
    "{\\small " .. caption .. "\\par}",
    "\\vspace{8pt}",
    "\\end{minipage}",
    "\\end{center}"
  }, "\n"))
end

function Table(table)
  if not FORMAT:match("latex") then return nil end
  -- Permit long PascalCase identifiers to wrap at word boundaries in cells.
  table = table:walk({Code = function(code)
    local rendered = pandoc.write(pandoc.Pandoc({pandoc.Plain({code})}), "latex")
    rendered = rendered:gsub("([a-z])([A-Z])", "%1\\allowbreak{}%2")
    return pandoc.RawInline("latex", rendered:gsub("%s+$", ""))
  end})
  return pandoc.RawBlock("latex", "\\Needspace{8\\baselineskip}\n" .. latex(table))
end

-- Keep short code blocks (pseudocode) on one page.
function CodeBlock(block)
  if not FORMAT:match("latex") then return nil end
  local _, lines = block.text:gsub("\n", "")
  if lines >= 30 then return nil end
  return {pandoc.RawBlock("latex", "\\Needspace{" .. (lines + 2) .. "\\baselineskip}"), block}
end

function Header(header)
  if not FORMAT:match("latex") then return nil end
  for _, class in ipairs(header.classes) do
    if class == "page-break" then
      return {pandoc.RawBlock("latex", "\\clearpage"), header}
    end
  end
end

-- Validate references before preparing images and rewriting figures as LaTeX.
return {
  {Header = check.Header, Figure = check.Figure, Table = check.Table, Pandoc = check.Pandoc},
  {Meta = add_shared_header, Image = prepare_image},
  {Meta = Meta, Figure = Figure, Table = Table, Header = Header, CodeBlock = CodeBlock},
}
