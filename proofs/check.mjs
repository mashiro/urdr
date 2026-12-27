// Run the same protocol and design checks locally and in CI.
import assert from 'node:assert/strict'
import { spawn } from 'node:child_process'
import { once } from 'node:events'
import { openSync, readFileSync, readdirSync, writeFileSync } from 'node:fs'
import { createConnection, createServer } from 'node:net'
import { basename, relative, resolve } from 'node:path'
import { text } from 'node:stream/consumers'
import { setTimeout as delay } from 'node:timers/promises'
import { stripVTControlCharacters } from 'node:util'
import { digest, modelCache, toolInputs } from './cache.mjs'

const work = process.env.QUINT_HOME
const version = process.env.APALACHE_VERSION
const read = path => readFileSync(path, 'utf8')
const rows = path => read(path).trim().split('\n').map(line => line.split(/\s+/))
const models = new Map()

for (const [name, states, tests, faults] of rows('design-cases')) {
  const dir = states === 'induction' ? 'induction' : 'design'
  assert(!models.has(dir + '/' + name), 'Duplicate ' + name)
  assert.match(states, /^(induction|[1-9]\d*)$/)
  models.set(dir + '/' + name, { states, tests: Number(tests), faults: Number(faults) })
}
for (const [id, expected, ...invariants] of rows('cases')) {
  const [name, variant] = id.split('-')
  const model = 'protocol/' + name
  if (!models.has(model)) models.set(model, { cases: new Map() })
  const cases = models.get(model).cases
  assert(!cases.has(variant), 'Duplicate ' + id)
  cases.set(variant, expected)
  if (variant === 'normal') models.get(model).invariants = invariants
  else assert.equal(invariants.length, 0, 'Only a normal case lists invariants: ' + id)
}
const selected = process.argv.slice(2)
if (!selected.length) {
  const files = readdirSync('.', { recursive: true }).filter(f => f.endsWith('.qnt'))
  assert.deepEqual(files.sort(), [...models.keys()].map(m => m + '.qnt').sort())
  selected.push(...models.keys())
}
for (const model of selected) assert(models.has(model), 'Unknown model ' + model)

// Always check the inventory above and the Go references in test:proofs.
// The lock entry of Quint includes the digest of its npm dependencies.
const cache = modelCache(process.env.URDR_PROOF_CACHE, digest([
  process.platform, process.arch, process.version,
  ...toolInputs(read('../mise.toml'), read('../mise.lock')),
  ...['../mise-tasks/test/proofs', 'check.mjs', 'cache.mjs', 'Checker.java', 'tlc.json'].map(read),
]))
const pending = []
for (const model of selected) {
  const spec = models.get(model)
  const file = resolve(model + '.qnt')
  const src = read(file)
  // Only self-contained models have all their inputs in the fingerprint.
  const imports = /\bimport\b/.test(code(src).replace(/"[^"]*"/g, ''))
  const entry = imports ? undefined : cache(model, src, spec)
  if (entry?.hit) console.log('Cached', model)
  else pending.push({ model, spec, file, src, entry })
}
if (!pending.length) process.exit(0)

// Share a checker across calls. Each task has its own port and working directory.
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

// Quint does not stop TLC when it dies. Give each call its own process
// group and end that group on a timeout, an error or an interruption.
let running
function stopQuint() {
  if (!running?.pid) return
  try {
    process.kill(-running.pid, 'SIGKILL')
  } catch {
    // The whole group has already exited.
  }
  // The system can reuse the ID now, so signal each group only once.
  running = undefined
}
process.on('exit', () => {
  stopQuint()
  server.kill()
})
for (const signal of ['SIGHUP', 'SIGINT', 'SIGTERM']) process.on(signal, () => process.exit(1))

async function quint(args, status = 0, ...checks) {
  const child = running = spawn('quint', args, {
    cwd: work, detached: true, stdio: ['ignore', 'pipe', 'pipe'],
    env: { ...process.env, NO_COLOR: '1', TMPDIR: work },
  })
  const timeout = setTimeout(() => {
    console.error('quint timed out')
    stopQuint()
  }, 180000)
  try {
    const [[code, signal], out, err] = await Promise.all([
      once(child, 'close'), text(child.stdout), text(child.stderr),
    ])
    const output = stripVTControlCharacters(out + err)
    if (code !== status || !checks.every(pattern => pattern.test(output))) {
      throw new Error('quint ' + args.join(' ') + ' exited ' + (signal ?? code) + '\n' + output.slice(-5000))
    }
  } finally {
    clearTimeout(timeout)
    stopQuint()
  }
}

// Drop comments, but not a string that looks like one.
function code(src) {
  return src.replace(/"[^"]*"|\/\/.*|\/\*[\s\S]*?\*\//g, part => part.startsWith('"') ? part : '')
}

// Each fault that a model names must have the form that the checker runs.
function checkFaults(file, src, names) {
  const named = code(src).match(/\b(?:init|step)(?:Fault|Stuck)\w*/g)
  assert.deepEqual(new Set(names), new Set(named), 'Check the form of each fault in ' + basename(file))
}

function verify(file, ...args) {
  return ['verify', file, '--server-endpoint=127.0.0.1:' + port, '--apalache-version=' + version, ...args]
}

async function tlc(file, source, init, prop, states) {
  const path = work + '/' + basename(file)
  writeFileSync(path, source)
  const progress = prop === 'progress'
  const args = verify(path, '--backend=tlc', '--tlc-config=' + resolve('tlc.json'),
    '--verbosity=3', '--init=' + init, (progress ? '--temporal=' : '--invariant=') + prop)
  const temporal = progress ? [/Checking temporal properties for the complete state space/] : []
  if (states) {
    await quint(args, 0, ...temporal, /No error has been found/, /\[ok\]/,
      new RegExp('\\b' + states + ' distinct states? found, 0 states left on queue'))
  } else if (progress) {
    await quint(args, 1, ...temporal, /Temporal property q_temporalProps was violated/,
      /found a counterexample/, /Back to state/)
  } else {
    await quint(args, 1, /Invariant q_inv is violated/, /found a counterexample/, /^State 2:/m)
  }
}

async function protocol(file, src, { cases, invariants }) {
  const body = code(src)
  const variants = new Set(['normal'])
  if (/\bsingle\b/.test(body)) variants.add('single')
  const faults = [...body.matchAll(/\bfault (?:==|!=) "(\w+)"/g)]
  for (const [, name] of faults) variants.add(name)
  assert.equal(body.match(/\bfault\b/g).length, faults.length + 1,
    'Compare fault directly with a string in ' + basename(file))
  assert.deepEqual(new Set(cases.keys()), variants, 'Check cases for ' + basename(file))
  assert(body.includes('\n  val safety = ' + invariants.join(' and ') + '\n'),
    'safety must combine the invariants that cases lists for ' + basename(file))
  for (const [variant, expected] of cases) {
    const single = variant === 'single'
    const pass = single || variant === 'normal'
    if (pass) assert.match(expected, /^[1-9]\d*$/)
    else assert(invariants.includes(expected), 'Unknown invariant ' + expected)
    const key = single ? '  pure val single = false' : '  pure val fault = "normal"'
    assert.equal(src.split(key + '\n').length, 2)
    const value = single ? '  pure val single = true' : '  pure val fault = "' + variant + '"'
    await tlc(file, src.replace(key, value), 'init', pass ? 'safety' : expected, pass && expected)
    console.log(relative('.', file), variant, pass ? expected + ' states' : 'violated ' + expected)
  }
}

async function induction(file, src, expected) {
  const args = verify(file, '--backend=apalache', '--invariant=safety', '--verbosity=2')
  await quint([...args, '--inductive-invariant=inductive'], 0,
    /\[1\/3\]/, /\[2\/3\]/, /\[3\/3\]/, /\[ok\] No violation found/)
  const faults = [...src.matchAll(/^  action (stepFault\w+) =/gm)]
  assert.equal(faults.length, expected)
  checkFaults(file, src, faults.map(m => m[1]))
  for (const [, step] of faults) {
    await quint([...args, '--step=' + step, '--max-steps=6'], 1,
      /\[violation\]/, /found a counterexample/, /safety/, /^\[State 1\]/m)
  }
}

// Quint 0.35 reports QNT409 when several initializers call the same
// action. Keep only the chosen one for TLC. Fixed runs use the full file.
async function design(file, src, spec) {
  const initializers = /^  action (init(?:Fault\w+|Stuck\w+)?) = .*[)}]$/gm
  const names = [...src.matchAll(initializers)].map(m => m[1])
  assert(names.includes('init'))
  assert.equal(names.length - 1, spec.faults)
  checkFaults(file, src, names.filter(name => name !== 'init'))
  const withoutRuns = src.replace(/^  run .*(?:\n    .*)*/gm, '')
  async function check(init, prop, states) {
    const body = withoutRuns.replace(initializers, (line, name) => name === init ? line : '')
    await tlc(file, body, init, prop, states)
  }
  await check('init', 'safety', spec.states)
  await check('init', 'noWitness')
  const progress = /^  temporal progress =/m.test(src)
  assert.equal(progress, names.some(n => n.startsWith('initStuck')))
  if (progress) await check('init', 'progress', spec.states)
  for (const name of names) {
    if (name !== 'init') await check(name, name.startsWith('initStuck') ? 'progress' : 'safety')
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
  for (const { model, spec, file, src, entry } of pending) {
    console.log('Checking', model)
    await quint(['typecheck', file])
    const runs = [...src.matchAll(/^  run /gm)].length
    assert.equal(runs, spec.tests ?? 0)
    if (runs) await quint(['test', file, '--backend=typescript', '--seed=1234'], 0, new RegExp('\\b' + runs + ' passing'))
    if (spec.cases) await protocol(file, src, spec)
    else {
      if (spec.states === 'induction') await induction(file, src, spec.faults)
      else await design(file, src, spec)
      console.log(model, spec.states, 'tests:', runs, 'faults:', spec.faults)
    }
    entry?.save()
  }
} finally {
  server.kill()
  await stopped
}
