// Run the same protocol and design checks locally and in CI.
import assert from 'node:assert/strict'
import { spawn, spawnSync } from 'node:child_process'
import { once } from 'node:events'
import { openSync, readFileSync, readdirSync, writeFileSync } from 'node:fs'
import { createConnection, createServer } from 'node:net'
import { basename, relative, resolve } from 'node:path'
import { stripVTControlCharacters } from 'node:util'
import { setTimeout as delay } from 'node:timers/promises'

const work = process.env.QUINT_HOME
const version = '0.62.4'
const read = path => readFileSync(path, 'utf8')
const rows = path => read(path).trim().split('\n').map(line => line.split(/\s+/))
const models = new Map()

for (const [name, states, tests, faults] of rows('design-cases')) {
  const dir = states === 'induction' ? 'induction' : 'design'
  assert(!models.has(dir + '/' + name), 'Duplicate ' + name)
  assert.match(states, /^(induction|[1-9]\d*)$/)
  models.set(dir + '/' + name, { states, tests: Number(tests), faults: Number(faults) })
}
for (const [id, expected] of rows('cases')) {
  const [name, variant] = id.split('-')
  const model = 'protocol/' + name
  if (!models.has(model)) models.set(model, { cases: new Map() })
  const cases = models.get(model).cases
  assert(!cases.has(variant), 'Duplicate ' + id)
  cases.set(variant, expected)
}
const selected = process.argv.slice(2)
if (!selected.length) {
  const files = readdirSync('.', { recursive: true }).filter(f => f.endsWith('.qnt'))
  assert.deepEqual(files.sort(), [...models.keys()].map(m => m + '.qnt').sort())
  selected.push(...models.keys())
}
for (const model of selected) assert(models.has(model), 'Unknown model ' + model)

// Keep a checker alive across calls. Each task has its own port, working
// directory, npm install and distribution of Apalache (which includes TLC).
const socket = createServer().listen(0, '127.0.0.1')
await once(socket, 'listening')
const port = socket.address().port
await new Promise(done => socket.close(done))
const log = work + '/server.log'
const server = spawn('java', [
  '-Xmx2g', '-XX:ActiveProcessorCount=3', '-Djava.io.tmpdir=' + work,
  '-cp', work + '/apalache-dist-' + version + '/apalache/lib/apalache.jar',
  resolve('Checker.java'), String(port),
], { cwd: work, stdio: ['pipe', openSync(log, 'w'), 'inherit'] })
const stopped = once(server, 'exit')
process.on('exit', () => server.kill())

function quint(args, status = 0, ...checks) {
  const result = spawnSync(work + '/node_modules/.bin/quint', args, {
    cwd: work, encoding: 'utf8', timeout: 180000, maxBuffer: 16 * 1024 * 1024,
    env: { ...process.env, NO_COLOR: '1', TMPDIR: work },
  })
  if (result.error) throw result.error
  const text = stripVTControlCharacters(result.stdout + result.stderr)
  if (result.status !== status || !checks.every(pattern => pattern.test(text))) {
    throw new Error('quint ' + args.join(' ') + ' exited ' + result.status + '\n' + text.slice(-5000))
  }
}

function verify(file, ...args) {
  return ['verify', file, '--server-endpoint=127.0.0.1:' + port, '--apalache-version=' + version, ...args]
}

function tlc(file, source, init, prop, states) {
  const path = work + '/' + basename(file)
  writeFileSync(path, source)
  const progress = prop === 'progress'
  const args = verify(path, '--backend=tlc', '--tlc-config=' + resolve('tlc.json'),
    '--verbosity=3', '--init=' + init, (progress ? '--temporal=' : '--invariant=') + prop)
  const temporal = progress ? [/Checking temporal properties for the complete state space/] : []
  if (states) {
    quint(args, 0, ...temporal, /No error has been found/, /\[ok\]/,
      new RegExp('\\b' + states + ' distinct states? found, 0 states left on queue'))
  } else if (progress) {
    quint(args, 1, ...temporal, /Temporal property q_temporalProps was violated/,
      /found a counterexample/, /Back to state/)
  } else {
    quint(args, 1, /Invariant q_inv is violated/, /found a counterexample/, /^State 2:/m)
  }
}

function protocol(file, src, cases) {
  const variants = new Set(['normal'])
  if (src.includes('pure val single = false')) variants.add('single')
  for (const [, name] of src.matchAll(/\bfault (?:==|!=) "(\w+)"/g)) variants.add(name)
  assert.deepEqual(new Set(cases.keys()), variants, 'Check cases for ' + basename(file))
  for (const [variant, expected] of cases) {
    const single = variant === 'single'
    const pass = single || variant === 'normal'
    assert.equal(pass, /^[1-9]\d*$/.test(expected))
    const key = single ? '  pure val single = false' : '  pure val fault = "normal"'
    assert.equal(src.split(key + '\n').length, 2)
    const value = single ? '  pure val single = true' : '  pure val fault = "' + variant + '"'
    tlc(file, src.replace(key, value), 'init', pass ? 'safety' : expected, pass && expected)
    console.log(relative('.', file), variant, pass ? expected + ' states' : 'violated ' + expected)
  }
}

function induction(file, src, expected) {
  const args = verify(file, '--backend=apalache', '--invariant=safety', '--verbosity=2')
  quint([...args, '--inductive-invariant=inductive'], 0,
    /\[1\/3\]/, /\[2\/3\]/, /\[3\/3\]/, /\[ok\] No violation found/)
  const faults = [...src.matchAll(/^  action (stepFault\w+) =/gm)]
  assert.equal(faults.length, expected)
  for (const [, step] of faults) {
    quint([...args, '--step=' + step, '--max-steps=6'], 1,
      /\[violation\]/, /found a counterexample/, /safety/, /^\[State 1\]/m)
  }
}

// Quint 0.35 reports QNT409 when several initializers call the same
// action. Keep only the chosen one for TLC. Fixed runs use the full file.
function design(file, src, spec) {
  const initializers = /^  action (init(?:Fault\w+|Stuck\w+)?) = .*[)}]$/gm
  const names = [...src.matchAll(initializers)].map(m => m[1])
  assert(names.includes('init'))
  assert.equal(names.length - 1, spec.faults)
  const withoutRuns = src.replace(/^  run .*(?:\n    .*)*/gm, '')
  function check(init, prop, states) {
    const body = withoutRuns.replace(initializers, (line, name) => name === init ? line : '')
    tlc(file, body, init, prop, states)
  }
  check('init', 'safety', spec.states)
  check('init', 'noWitness')
  const progress = /^  temporal progress =/m.test(src)
  assert.equal(progress, names.some(n => n.startsWith('initStuck')))
  if (progress) check('init', 'progress', spec.states)
  for (const name of names) {
    if (name !== 'init') check(name, name.startsWith('initStuck') ? 'progress' : 'safety')
  }
}

try {
  for (let i = 0; ; i++) {
    if (i >= 300 || server.exitCode !== null) throw new Error('Apalache failed to start\n' + read(log))
    await delay(100)
    if (!read(log).includes('server is running on port ' + port)) continue
    const probe = createConnection(port, '127.0.0.1')
    if (await once(probe, 'connect').catch(() => false)) {
      probe.destroy()
      break
    }
  }
  for (const model of selected) {
    console.log('Checking', model)
    const spec = models.get(model)
    const file = resolve(model + '.qnt')
    const src = read(file)
    quint(['typecheck', file])
    const runs = [...src.matchAll(/^  run /gm)].length
    assert.equal(runs, spec.tests ?? 0)
    if (runs) quint(['test', file, '--backend=typescript', '--seed=1234'], 0, new RegExp('\\b' + runs + ' passing'))
    if (spec.cases) protocol(file, src, spec.cases)
    else {
      if (spec.states === 'induction') induction(file, src, spec.faults)
      else design(file, src, spec)
      console.log(model, spec.states, 'tests:', runs, 'faults:', spec.faults)
    }
  }
} finally {
  server.kill()
  await stopped
}
