// What `tl ui` may ask of a tab.

/**
 * Run the one of `commands` that `ask` names. An older tab must not take a command that it does not know for another.
 * @param {Record<string, (ask: any) => any>} commands
 */
export async function command(commands, ask) {
  const kind = ask?.kind
  if (typeof kind !== 'string' || !Object.hasOwn(commands, kind)) throw Error(`this tab does not know the command ${kind ?? 'without a kind'}`)
  return commands[kind](ask)
}
