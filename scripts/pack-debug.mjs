import { bundleTarball, tarballVersion } from '../lib/tarball.js'
import { writeFileSync } from 'node:fs'

const out = process.argv[2]
const buf = bundleTarball()
writeFileSync(out, buf)
console.log('wrote', buf.length, 'bytes; version', tarballVersion(buf))
