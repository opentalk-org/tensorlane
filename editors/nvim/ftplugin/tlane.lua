-- Fieldgraph pipeline files: four-space blocks as `fg fmt` writes them, // comments, tree-sitter
-- highlighting, folding and (with nvim-treesitter) indentation when the tlane parser is installed.
vim.bo.commentstring = "// %s"
vim.bo.comments = "://,:#"
vim.bo.shiftwidth = 4
vim.bo.tabstop = 4
vim.bo.softtabstop = 4
vim.bo.expandtab = true
if pcall(vim.treesitter.start) then
  vim.wo[0][0].foldmethod = "expr"
  vim.wo[0][0].foldexpr = "v:lua.vim.treesitter.foldexpr()"
  vim.wo[0][0].foldlevel = 99
end
local ok, ts = pcall(require, "nvim-treesitter")
if ok and type(ts.indentexpr) == "function" then
  vim.bo.indentexpr = "v:lua.require'nvim-treesitter'.indentexpr()"
else
  vim.bo.smartindent = true
end
vim.b.undo_ftplugin = "setlocal commentstring< comments< shiftwidth< tabstop< softtabstop< expandtab< indentexpr< smartindent<"
  .. " | lua vim.treesitter.stop()"
