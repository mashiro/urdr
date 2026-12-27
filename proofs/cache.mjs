import assert from 'node:assert/strict'
import { createHash } from 'node:crypto'
import { existsSync, mkdirSync, readFileSync, writeFileSync } from 'node:fs'
import { join } from 'node:path'

export function digest(inputs) {
  return createHash('sha256').update(JSON.stringify(inputs)).digest('hex')
}

// The tools that can change a result, as TOML keys.
const tools = ['node', '"npm:@informalsystems/quint"', 'java',
  '"github:apalache-mc/apalache"', '"github:quint-co/quint"']

// Return mise.toml and mise.lock without the other tools. Keep each part
// that is not clearly one of them: a needless check costs only time.
export function toolInputs(config, lock) {
  const locked = withoutOtherTools(lock)
  for (const tool of tools) {
    const entry = locked.filter(table => toolOf(table) === tool).join('')
    assert(/^version = "[^"]+"/m.test(entry) && /"sha256:\w+"/.test(entry),
      'No version and checksum for ' + tool + ' in mise.lock. Run mise lock.')
  }
  const kept = withoutOtherTools(config).map(table => table.startsWith('[tools]\n')
    ? table.replace(/^("[^"]*"|[\w-]+) = ("[^"]*"|\{[^{}\n]*\})\n/gm,
      (line, tool) => tools.includes(tool) ? line : '')
    : table)
  return [kept, locked]
}

// The name in the header of a [tools.name] or [[tools.name]] table.
function toolOf(table) {
  return table.match(/^\[\[?tools\.("[^"]*"|[\w-]+)/)?.[1]
}

function withoutOtherTools(toml) {
  return toml.split(/^(?=\[)/m).filter(table => {
    const tool = toolOf(table)
    return !tool || tools.includes(tool)
  })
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
