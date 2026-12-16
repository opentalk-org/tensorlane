-- Fieldgraph pipeline files: .tlane (topology), .trun (runtime manifest), .tvar (variables).
vim.filetype.add({ extension = { tlane = "tlane", trun = "tlane", tvar = "tlane" } })

-- The language server (lsp/tlane.lua). Here as well as in plugin/: lazy.nvim doesn't source
-- other packages' plugin/ scripts, but every setup reads ftdetect/.
vim.lsp.enable("tlane")
