const vscode = require('vscode');
const { LanguageClient } = require('vscode-languageclient/node');

exports.activate = async context => {
  for (const folder of vscode.workspace.workspaceFolders || []) {
    if (folder.uri.scheme !== 'file') continue;
    const client = new LanguageClient(
      'tlane', 'Tensorlane',
      { command: 'tl', args: ['lsp'], options: { cwd: folder.uri.fsPath } },
      {
        workspaceFolder: folder,
        documentSelector: [{
          scheme: 'file', language: 'tlane',
          pattern: new vscode.RelativePattern(folder, '**/*.tlane')
        }]
      }
    );
    context.subscriptions.push(client);
    await client.start();
  }
};
