local success, msg = pcall(function()
  assert(vim.bo.filetype=="tlane","filetype")
  local tree=vim.treesitter.get_parser(0,"tlane"):parse()[1]
  assert(not tree:root():has_error(),"syntax")
  assert(vim.wait(5000, function()
    local c=vim.lsp.get_clients({name="tlane",bufnr=0})[1]
    return c and c.initialized
  end),"server startup")
  local client = vim.lsp.get_clients({name="tlane",bufnr=0})[1]
  local reply=client:request_sync("textDocument/semanticTokens/full",{textDocument={uri=vim.uri_from_bufnr(0)}},3000,0)
  assert(#reply.result.data>0,"empty semantic tokens")
  print("Neovim tl lsp passed", #reply.result.data/5, "tokens")
end)
if not success then print(msg) vim.cmd("cquit") end
vim.cmd("qa!")
