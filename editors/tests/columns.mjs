import {writeFile} from 'node:fs/promises'
import {join} from 'node:path'

export async function invoices(cwd) {
  await writeFile(join(cwd,'invoice.py'),`def scale(x: int) -> int:
    return x * 2

def add(x: int, y: int) -> int:
    return x + y
`)
  await writeFile(join(cwd,'main.tlane'),`from "invoice.py" import scale, add

let raw = [{id:"x",qty:3},{id:"y",qty:4}]
let small = raw pick { id }
let bill = raw extend {
    price = scale(raw.qty)
    fee = add(raw.qty, bill.price)
}
let pieces = scale(raw.qty)
let cases = scale(pieces)
`)
}
