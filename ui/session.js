// How a page reaches the owner. A browser fetches over HTTP. An embedding
// host whose page cannot reach the owner (a VS Code webview) installs a
// fetch-shaped transport before the Workbench starts; the host keeps the
// owner's address and credential, so the page never sees either.
let transport = (url, init) => fetch(url, init)
export function useFetch(fetcher) { transport = fetcher }
export const send = (url, init) => transport(url, init)
