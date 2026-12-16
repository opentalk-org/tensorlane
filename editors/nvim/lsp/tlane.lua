-- The Fieldgraph language server: `fg lsp`. vim.g.tlane_fg (the nix package, .#tlane-nvim, can
-- set it), else the fg on PATH, else the checkout's release or debug build, found from wherever
-- this package really is (it may be symlinked into Neovim's packages).
local function bin()
  if vim.g.tlane_fg then return vim.g.tlane_fg end
  local onpath = vim.fn.exepath("fg")
  if onpath ~= "" then return onpath end
  local here = vim.uv.fs_realpath(debug.getinfo(1, "S").source:sub(2))
  -- here: editors/nvim/lsp/tlane.lua
  local root = vim.fs.dirname(vim.fs.dirname(vim.fs.dirname(vim.fs.dirname(here))))
  for _, build in ipairs({ "release", "debug" }) do
    local fg = root .. "/target/" .. build .. "/fg"
    if vim.uv.fs_stat(fg) then return fg end
  end
  return "fg"
end

-- vim.g.tlane_strict = false checks like `fg check --no-strict`.
local cmd = { bin(), "lsp" }
if vim.g.tlane_strict == false then table.insert(cmd, "--no-strict") end

return {
  cmd = cmd,
  filetypes = { "tlane" },
  root_markers = { "fg.toml", ".git" },
}
