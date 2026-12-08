import { afterEach, beforeEach, describe, expect, it } from 'vitest'
import { PGlite } from '@electric-sql/pglite'
import { Coordinator } from '../src/coordinator.ts'
import { ServiceError } from '../src/types.ts'

// Deterministic fence/lease tests against the control plane. A manually advanced fake clock makes
// lease expiry and epoch fencing observable without real timers.

describe('Coordinator fencing and lease semantics', () => {
  let db: PGlite
  let now: number
  let coordinator: Coordinator

  beforeEach(async () => {
    db = new PGlite()
    now = 1_000_000
    coordinator = new Coordinator(db, { leaseMs: 1_000, now: () => now })
    await coordinator.start()
    await coordinator.acceptJob('job-1')
    await coordinator.acceptJob('job-2')
  })

  afterEach(async () => {
    await db.close()
  })

  it('starts in old-only: OLD claims, NEW is refused', async () => {
    const oldClaim = await coordinator.claim('job-1', 'old')
    expect(oldClaim.ok).toBe(true)
    if (oldClaim.ok) expect(oldClaim.claim.epoch).toBe(1)

    const newClaim = await coordinator.claim('job-2', 'new')
    expect(newClaim).toEqual({ ok: false, reason: 'side-not-allowed' })
  })

  it('returns the same epoch/token for a repeated live claim on the same side', async () => {
    const first = await coordinator.claim('job-1', 'old')
    const second = await coordinator.claim('job-1', 'old')
    expect(first.ok && second.ok).toBe(true)
    if (first.ok && second.ok) {
      expect(second.claim.epoch).toBe(first.claim.epoch)
      expect(second.claim.token).toBe(first.claim.token)
    }
  })

  it('refuses the other side while a claim is live, even in draining', async () => {
    await coordinator.setPhase('draining')
    await coordinator.claim('job-1', 'old')
    const grab = await coordinator.claim('job-1', 'new')
    expect(grab).toEqual({ ok: false, reason: 'claimed-elsewhere' })
  })

  it('mints epoch+1 on expiry on the same side and permanently fences the stale token', async () => {
    const first = await coordinator.claim('job-1', 'old')
    expect(first.ok).toBe(true)
    if (!first.ok) throw new Error('setup failed')

    now += 1_001 // walk past the lease
    const second = await coordinator.claim('job-1', 'old')
    expect(second.ok).toBe(true)
    if (!second.ok) throw new Error('re-claim failed')
    expect(second.claim.epoch).toBe(2)
    expect(second.claim.token).not.toBe(first.claim.token)

    // The stale attempt can no longer renew or settle.
    await expect(coordinator.renew(first.claim)).rejects.toMatchObject({ code: 'not-current-claim' })
    await expect(coordinator.complete(first.claim, { stale: true }))
      .rejects.toMatchObject({ code: 'not-current-claim' })

    // The current claimant settles successfully and that is the one stored result.
    const done = await coordinator.complete(second.claim, { fresh: true })
    expect(done.inserted).toBe(true)
    const result = await coordinator.getResult('job-1')!
    expect(result).toMatchObject({
      state: 'completed',
      side: 'old',
      epoch: 2,
      output: { fresh: true }
    })
  })

  it('hands an expired claim across sides after the switch, with a new fencing epoch', async () => {
    await coordinator.setPhase('draining')
    const first = await coordinator.claim('job-1', 'old')
    if (!first.ok) throw new Error('setup failed')

    now += 1_001
    const second = await coordinator.claim('job-1', 'new')
    expect(second.ok).toBe(true)
    if (!second.ok) throw new Error('cross-side re-claim failed')
    expect(second.claim.epoch).toBe(2)
    expect(second.claim.side).toBe('new')

    await expect(coordinator.complete(first.claim, { stale: true }))
      .rejects.toMatchObject({ code: 'not-current-claim' })
  })

  it('rejects completion with an unknown token even within the lease window', async () => {
    const granted = await coordinator.claim('job-2', 'old')
    if (!granted.ok) throw new Error('setup failed')

    const forged = { ...granted.claim, token: 'forged-token' }
    await expect(coordinator.complete(forged, { x: 1 }))
      .rejects.toMatchObject({ code: 'not-current-claim' })
  })

  it('complete is idempotent for the current claim (retry after a network blip)', async () => {
    const granted = await coordinator.claim('job-2', 'old')
    if (!granted.ok) throw new Error('setup failed')

    const once = await coordinator.complete(granted.claim, { answer: 42 })
    const twice = await coordinator.complete(granted.claim, { answer: 42 })
    expect(once.inserted).toBe(true)
    expect(twice.inserted).toBe(false)

    const snapshot = await coordinator.snapshot()
    expect(snapshot.results).toBe(1)
  })

  it('never grants a claim for a completed job', async () => {
    const granted = await coordinator.claim('job-2', 'old')
    if (!granted.ok) throw new Error('setup failed')
    await coordinator.complete(granted.claim, {})

    now += 5_000
    const retry = await coordinator.claim('job-2', 'old')
    expect(retry).toEqual({ ok: false, reason: 'unavailable' })
  })

  it('renew extends the lease and blocks an otherwise-due re-claim', async () => {
    const granted = await coordinator.claim('job-1', 'old')
    if (!granted.ok) throw new Error('setup failed')

    now += 800
    const extended = await coordinator.renew(granted.claim)
    expect(extended).toBe(now + 1_000)

    now += 900 // would have expired without the renewal
    const still = await coordinator.claim('job-1', 'old')
    expect(still.ok).toBe(true)
    if (still.ok) expect(still.claim.epoch).toBe(1)
  })

  it('bumps config version on every phase move and reload', async () => {
    expect(await coordinator.getConfigVersion()).toBe(1)
    expect(await coordinator.setPhase('draining')).toBe(2)
    expect(await coordinator.setPhase('new-only')).toBe(3)
    expect(await coordinator.reloadConfig({ pollIntervalMs: 123 })).toBe(4)
  })

  it('rejects claims for unknown jobs with a classified error', async () => {
    await expect(coordinator.claim('never-seen', 'old')).rejects.toBeInstanceOf(ServiceError)
  })
})
