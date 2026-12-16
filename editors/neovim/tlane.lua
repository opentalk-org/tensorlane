vim.filetype.add({ extension = { tlane = "tlane" } })
vim.lsp.config("tlane", {
  cmd = { "tl", "lsp" },
  filetypes = { "tlane" },
  root_markers = { "tl.toml", ".git" },
})
vim.lsp.enable("tlane")

vim.api.nvim_create_autocmd("FileType", {
  pattern = "tlane",
  callback = function(event)
    if #vim.api.nvim_get_runtime_file("parser/tlane.*", false) > 0 then
      vim.treesitter.start(event.buf, "tlane")
    end
  end,
})
