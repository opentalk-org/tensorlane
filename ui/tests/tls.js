import {X509Certificate, createHash} from 'node:crypto'

export function pin(ca) {
  const cert=new X509Certificate(Buffer.from(ca))
  const spki=cert.publicKey.export({format:'der',type:'spki'})
  return '--ignore-certificate-errors-spki-list='+createHash('sha256').update(spki).digest('base64')
}
