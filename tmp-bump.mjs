import { readFileSync, writeFileSync } from 'node:fs'
const file = 'package.json'
const raw = readFileSync(file, 'utf8')
const pkg = JSON.parse(raw)
pkg.version = '0.5.83'
writeFileSync(file, JSON.stringify(pkg, null, 2) + '\n', 'utf8')
console.log('version ->', pkg.version)
