import { createHash } from 'node:crypto'
import { existsSync, mkdirSync, readFileSync, writeFileSync } from 'node:fs'
import { join } from 'node:path'

export function digest(inputs) {
  return createHash('sha256').update(JSON.stringify(inputs)).digest('hex')
}

// Keep one successful fingerprint per model, even across many partial runs.
export function modelCache(dir, common) {
  if (dir) mkdirSync(dir, { recursive: true })
  return (model, src, spec) => {
    if (!dir) return { hit: false, save() {} }
    const file = join(dir, model.replaceAll('/', '-'))
    // JSON.stringify would otherwise discard all entries in the cases Map.
    const key = digest([common, model, src, { ...spec, cases: spec.cases && [...spec.cases] }])
    return {
      hit: existsSync(file) && readFileSync(file, 'utf8') === key,
      save() { writeFileSync(file, key) },
    }
  }
}
