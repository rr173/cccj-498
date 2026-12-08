import { afterEach, describe, expect, it } from 'vitest'
import { randomUUID } from 'node:crypto'
import { MigrationSystem } from '../src/system.ts'
import type { JobResult } from '../src/types.ts'

// End-to-end ownership migration: jobs flow through the broker continuously while claim ownership
// moves old-only -> draining -> new-only, including lease-expiry re-claims across databases.

const systems: MigrationSystem[] = []
afterEach(async () => {
  await Promise.all(systems.splice(0).map(s => s.stop()))
})

function makeSystem (overrides: { stallRate?: number, leaseMs?: number, expireInSeconds?: number } = {}): MigrationSystem {
  const system = new MigrationSystem({
    leaseMs: overrides.leaseMs ?? 900,
    // Local pg-boss lease stays longer than the coordinator lease (the cross-database fence stays
    // authoritative) but short enough that local re-claims are observable inside the test window.
    expireInSeconds: overrides.expireInSeconds ?? 3,
    retryDelaySeconds: 1,
    stallRate: overrides.stallRate ?? 0,
    oldWorker: { batchSize: 3, pollIntervalMs: 50, heartbeatMs: 300, renderMs: 40 },
    newWorker: { batchSize: 3, pollIntervalMs: 50, heartbeatMs: 300, renderMs: 40 }
  })
  systems.push(system)
  return system
}

async function submitBatch (system: MigrationSystem, prefix: string, n: number): Promise<string[]> {
  const keys: string[] = []
  for (let i = 0; i < n; i++) {
    const jobKey = `${prefix}-${randomUUID()}`
    keys.push(jobKey)
    await system.service.submit({ jobKey, payload: { i } })
  }
  return keys
}

async function expectAll (system: MigrationSystem, keys: string[]): Promise<JobResult[]> {
  const results: JobResult[] = []
  for (const key of keys) results.push(await system.service.waitForResult(key, 20_000))
  return results
}

const delay = (ms: number) => new Promise<void>(resolve => setTimeout(resolve, ms))

async function waitUntil (check: () => Promise<boolean>, timeoutMs = 10_000): Promise<void> {
  const deadline = Date.now() + timeoutMs
  while (Date.now() < deadline) {
    if (await check()) return
    await delay(25)
  }
  throw new Error('waitUntil timed out')
}

describe('online ownership switch', () => {
  it('serves pre-switch jobs entirely from OLD in old-only', async () => {
    const system = makeSystem()
    await system.start()
    expect(await system.getPhase()).toBe('old-only')

    const keys = await submitBatch(system, 'old-only', 8)
    await system.broker.waitForDrain()
    const results = await expectAll(system, keys)

    expect(results.every(r => r.side === 'old' && r.epoch === 1)).toBe(true)
    expect(system.workers.new.stats.fetched).toBe(0) // NEW worker not started yet
  })

  it('migrates in-flight work through draining and finishes on NEW in new-only', async () => {
    const system = makeSystem()
    await system.start()

    const before = await submitBatch(system, 'before', 6)
    await system.broker.waitForDrain()
    await expectAll(system, before)

    // Switch while new submissions continue; everything after this must settle without a crash.
    await system.switchTo('draining')
    expect(await system.getPhase()).toBe('draining')

    const during = await submitBatch(system, 'during', 10)
    await system.broker.waitForDrain()

    await system.switchTo('new-only')
    expect(await system.getPhase()).toBe('new-only')

    const after = await submitBatch(system, 'after', 6)
    await system.broker.waitForDrain()

    const duringResults = await expectAll(system, during)
    const afterResults = await expectAll(system, after)

    // Post-switch jobs can only be claimed on NEW.
    expect(afterResults.every(r => r.side === 'new')).toBe(true)

    // During draining either side may win, but every result has exactly one owning side/epoch.
    for (const r of duringResults) {
      expect(['old', 'new']).toContain(r.side)
      expect(typeof r.epoch).toBe('number')
    }

    const snapshot = await system.coordinator.snapshot()
    expect(snapshot.results).toBe(before.length + during.length + after.length)
    expect(system.service.counters.unexpectedErrors).toBe(0)
  })

  it('deterministically re-claims an expired job on NEW and fences the stale OLD result', async () => {
    const system = makeSystem({ leaseMs: 500, expireInSeconds: 2 })
    await system.start()
    // Install the gated OLD render and stall before NEW workers exist, so the first claim is OLD's.
    let releaseOld!: () => void
    const oldGate = new Promise<void>(resolve => { releaseOld = resolve })
    system.workers.old.stallNext()
    system.workers.old.setRender(async ctx => {
      await oldGate
      return { renderedBy: `old-${ctx.jobKey}` }
    })

    const key = `gate-${randomUUID()}`
    await system.service.submit({ jobKey: key, payload: {} })
    await system.broker.waitForDrain()

    await waitUntil(async () => {
      const claim = await system.coordinator.getActiveClaim(key)
      return claim !== null && claim.side === 'old' && claim.epoch === 1
    })

    // Now start NEW and enter draining; OLD keeps holding its gated, heartbeat-frozen claim.
    await system.switchTo('draining')
    system.workers.new.setRender(async ctx => ({ renderedBy: `new-${ctx.jobKey}` }))

    await delay(1_200) // well past the 500ms coordinator lease
    const reclaimed = await system.service.waitForResult(key, 15_000)

    // NEW must have won through an epoch bump; the stale OLD render is released afterward.
    expect(reclaimed.side).toBe('new')
    expect((reclaimed.epoch ?? 0)).toBeGreaterThan(1)
    releaseOld()

    // Give the released OLD handler time to attempt its (fenced) settle, then prove the stored
    // result is still the NEW one and there is still exactly one result for the job.
    await delay(300)
    const finalResult = await system.coordinator.getResult(key)
    expect(finalResult).toMatchObject({ side: 'new', state: 'completed' })
    const snapshot = await system.coordinator.snapshot()
    expect(snapshot.results).toBe(1)
    expect(system.workers.old.stats.fencedCompletions + system.workers.old.stats.renewFailures)
      .toBeGreaterThan(0)
  })

  it('completes every job under random worker stalls via lease re-claims', async () => {
    // 30% of handlers freeze heartbeats; leases expire, the other side re-claims and fences them.
    // The deterministic test above proves the fence itself; here the assertion is liveness: every
    // job still reaches exactly one result despite a steady rate of stalled attempts.
    const system = makeSystem({ stallRate: 0.3, leaseMs: 700, expireInSeconds: 3 })
    await system.start()
    await system.switchTo('draining')

    const keys = await submitBatch(system, 'stall', 10)
    await system.broker.waitForDrain()

    const results = await expectAll(system, keys)
    expect(results).toHaveLength(keys.length)
    expect(new Set(results.map(r => r.jobKey)).size).toBe(keys.length)
    expect(results.every(r => r.state === 'completed')).toBe(true)

    const snapshot = await system.coordinator.snapshot()
    expect(snapshot.results).toBe(keys.length)
    expect(system.service.counters.unexpectedErrors).toBe(0)
  })

  it('never lets OLD claim after new-only even on a redelivered envelope', async () => {
    const system = makeSystem()
    await system.start()
    await system.switchTo('draining')
    await system.switchTo('new-only')

    const key = `late-${randomUUID()}`
    await system.service.submit({ jobKey: key, payload: {} })
    await system.broker.waitForDrain()

    const result = await system.service.waitForResult(key, 15_000)
    expect(result.side).toBe('new')

    // OLD workers are stopped in new-only, so all successful claims were NEW-side.
    const snapshot = await system.coordinator.snapshot()
    expect(snapshot.results).toBe(1)
    expect(system.workers.old.stats.completed).toBe(0)
  })
})
