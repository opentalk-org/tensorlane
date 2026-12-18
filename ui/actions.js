// The owner supplies a selector only for a compatible historical call.
const keepShapes = new Set(['Once', 'Source', 'Map1To1', 'Expand1ToN', 'ManyToMany'])

export function actionBlocker(node, action, historical) {
  if (historical) return 'Historical commit is read-only'
  if (!node?.tables?.length) return 'No materialized target'
  if (action === 'slice') return null
  if (action !== 'keep') return 'Unknown action'
  if (node.kind !== 'Compute' || !keepShapes.has(node.shape))
    return 'Keep requires a compatible compute operation'
  return node.keep ? null : 'No matching cache selector'
}
