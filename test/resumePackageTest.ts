import { execFile } from 'node:child_process'
import { promisify } from 'node:util'
import { randomUUID } from 'node:crypto'
import { existsSync, readFileSync, rmSync, statSync, writeFileSync } from 'node:fs'
import { join, resolve } from 'node:path'
import { tmpdir } from 'node:os'
import { expect } from 'vitest'
import * as helper from './testHelper.ts'
import { ctx } from './hooks.ts'
import { PgBoss, ResumePackageError } from '../src/index.ts'

const execFileAsync = promisify(execFile)
const cliFile = resolve(import.meta.dirname, '../src/cli.ts')

function pkgPath (label: string): string {
  return join(tmpdir(), `rp-${label}-${randomUUID()}.pkg`)
}

function quoteIdent (name: string): string {
  return `"${name.replace(/"/g, '""')}"`
}

async function schemaCounts (schema: string): Promise<Record<string, number>> {
  const db = await helper.getDb()
  try {
    const { rows } = await db.executeSql(
      `SELECT name, count(*)::int AS n FROM ${quoteIdent(schema)}.job GROUP BY name`
    )
    return Object.fromEntries(rows.map((row: { name: string; n: number }) => [row.name, Number(row.n)]))
  } finally {
    await db.close()
  }
}

async function startDst (dstSchema: string, options: Record<string, unknown> = {}): Promise<PgBoss> {
  const config = helper.getConfig({ schema: dstSchema, ...options })
  const boss = new PgBoss(config)
  await boss.start()
  await boss.createQueue('render')
  await boss.createQueue('prep')
  return boss
}

async function stopDst (boss: PgBoss | undefined, dstSchema: string): Promise<void> {
  if (boss) await boss.stop({ timeout: 5000 })
  await helper.dropSchema(dstSchema)
}

function connArgs (): string[] {
  const cfg = helper.getConfig()
  return [
    '--host', String(cfg.host ?? '127.0.0.1'),
    '--port', String(cfg.port ?? 5432),
    '--database', String(cfg.database ?? 'pgboss'),
    '--user', String(cfg.user ?? 'postgres'),
    '--password', String(cfg.password ?? 'postgres')
  ]
}

describe('resume package export/import', function () {
  it('should export a full unfinished chain and import it with fresh ids, inputs and dependencies', async function () {
    ctx.boss = await helper.start(ctx.bossConfig)
    const src = ctx.boss
    await src.createQueue('render')
    await src.createQueue('prep')

    const body = 'Z'.repeat(4096)
    const flow = await src.flow([
      { ref: 'p1', name: 'prep', data: { step: 1, body }, options: { retryLimit: 3, expireInSeconds: 120 } },
      { ref: 'p2', name: 'prep', data: { step: 2 } },
      { ref: 'c1', name: 'render', data: { frame: 1 }, options: { priority: 5 }, dependsOn: ['p1', 'p2'] },
      { ref: 'c2', name: 'render', data: { frame: 2 }, dependsOn: ['p1'] }
    ])

    const file = pkgPath('roundtrip')
    try {
      const exp = await src.exportResumePackage(
        [{ name: 'render', id: flow.c1 }, { name: 'render', id: flow.c2 }],
        { file }
      )

      expect(exp.jobCount).toBe(4)
      expect(exp.edgeCount).toBe(3)
      expect(exp.queues).toEqual(['prep', 'render'])
      expect(exp.jobs.map(job => job.id).sort()).toEqual(Object.values(flow).sort())
      expect(statSync(file).size).toBe(exp.byteLength)

      const dstSchema = `${ctx.schema}dsta`
      const dst = await startDst(dstSchema)
      try {
        const imp = await dst.importResumePackage(file)

        expect(imp.jobCount).toBe(4)
        expect(imp.edgeCount).toBe(3)
        expect(imp.jobs).toHaveLength(4)
        const sourceIds = new Set(Object.values(flow))
        for (const mapping of imp.jobs) {
          expect(mapping.target.id).not.toBe(mapping.source.id)
          expect(sourceIds.has(mapping.sourceId)).toBe(true)
          expect(mapping.targetName).toBe(mapping.sourceName)
          expect(mapping.targetId).toBe(mapping.target.id)
          expect(mapping.sourceId).toBe(mapping.source.id)
        }

        const bySource = new Map(imp.jobs.map(m => [`${m.sourceName}\u0000${m.sourceId}`, m]))
        const p1 = bySource.get(`prep\u0000${flow.p1}`)!
        const p2 = bySource.get(`prep\u0000${flow.p2}`)!
        const c1 = bySource.get(`render\u0000${flow.c1}`)!
        const c2 = bySource.get(`render\u0000${flow.c2}`)!
        expect(p1).toBeTruthy()
        expect(c1).toBeTruthy()

        // Inputs and per-job execution options survive; the attempt counters reset.
        const p1Row = await dst.getJobById('prep', p1.targetId)
        expect(p1Row?.state).toBe('created')
        expect(p1Row?.retryCount).toBe(0)
        expect(p1Row?.retryLimit).toBe(3)
        expect(p1Row?.expireInSeconds).toBe(120)
        expect((p1Row?.data as { body?: string }).body).toBe(body)

        const c1Row = await dst.getJobById('render', c1.targetId)
        expect(c1Row?.priority).toBe(5)
        expect(c1Row?.blocked).toBe(true)
        expect(c1Row?.pendingDependencies).toBe(2)
        expect(p1Row?.blocking).toBe(true)

        // Dependency rows are remapped onto the fresh target ids.
        const c1Deps = await dst.getDependencies('render', c1.targetId)
        expect(c1Deps.map(d => d.id).sort()).toEqual([p1.targetId, p2.targetId].sort())
        const c2Deps = await dst.getDependencies('render', c2.targetId)
        expect(c2Deps.map(d => d.id)).toEqual([p1.targetId])

        // The whole batch is committed and visible at once.
        expect(await schemaCounts(dstSchema)).toEqual({ prep: 2, render: 2 })

        // Ordinary fetch/complete plus flow resolution runs the imported chain.
        const prepJobs = await dst.fetch('prep', { batchSize: 10 })
        expect(prepJobs.map(job => job.id).sort()).toEqual([p1.targetId, p2.targetId].sort())
        for (const job of prepJobs) {
          await dst.complete('prep', job.id)
        }
        await dst.resolveFlow()

        const renderReady = await dst.fetch('render', { batchSize: 10 })
        const readyIds = renderReady.map(job => job.id).sort()
        expect(readyIds).toContain(c1.targetId)
        expect(readyIds).toContain(c2.targetId)
        for (const job of renderReady) {
          await dst.complete('render', job.id)
        }

        const c1After = await dst.getJobById('render', c1.targetId)
        expect(c1After?.state).toBe('completed')
        const c2After = await dst.getJobById('render', c2.targetId)
        expect(c2After?.state).toBe('completed')
      } finally {
        await stopDst(dst, dstSchema)
      }
    } finally {
      rmSync(file, { force: true })
    }
  })

  it('should omit completed prerequisites as already-satisfied conditions', async function () {
    ctx.boss = await helper.start(ctx.bossConfig)
    const src = ctx.boss
    await src.createQueue('render')
    await src.createQueue('prep')

    const flow = await src.flow([
      { ref: 'p', name: 'prep', data: { done: true } },
      { ref: 'c', name: 'render', data: { frame: 1 }, dependsOn: ['p'] }
    ])

    // Settle the parent through a real claim so completion and flow resolution run.
    const [parent] = await src.fetch('prep')
    expect(parent?.id).toBe(flow.p)
    await src.complete('prep', flow.p)
    await src.resolveFlow()
    const childBefore = await src.getJobById('render', flow.c)
    expect(childBefore?.blocked).toBe(false)

    const file = pkgPath('completed')
    try {
      const exp = await src.exportResumePackage([{ name: 'render', id: flow.c }], { file })
      expect(exp.jobCount).toBe(1)
      expect(exp.edgeCount).toBe(0)
      expect(exp.jobs[0]).toEqual({ name: 'render', id: flow.c })

      const dstSchema = `${ctx.schema}dstb`
      const dst = await startDst(dstSchema)
      try {
        const imp = await dst.importResumePackage(file)
        expect(imp.jobCount).toBe(1)
        const targetC = imp.jobs[0].targetId

        const child = await dst.getJobById('render', targetC)
        expect(child?.blocked).toBe(false)
        expect(child?.pendingDependencies).toBe(0)
        expect(await dst.getDependencies('render', targetC)).toEqual([])
        expect(await schemaCounts(dstSchema)).toEqual({ render: 1 })

        const ready = await dst.fetch('render')
        expect(ready[0]?.id).toBe(targetC)
      } finally {
        await stopDst(dst, dstSchema)
      }
    } finally {
      rmSync(file, { force: true })
    }
  })

  it('should fail with a clear chain error when a prerequisite is cancelled', async function () {
    ctx.boss = await helper.start(ctx.bossConfig)
    const src = ctx.boss
    await src.createQueue('render')
    await src.createQueue('prep')

    const flow = await src.flow([
      { ref: 'p', name: 'prep' },
      { ref: 'c', name: 'render', dependsOn: ['p'] }
    ])
    await src.cancel('prep', flow.p)

    const file = pkgPath('cancelled')
    let error: unknown
    try {
      await src.exportResumePackage([{ name: 'render', id: flow.c }], { file })
    } catch (err) {
      error = err
    }

    expect(error).toBeInstanceOf(ResumePackageError)
    expect((error as ResumePackageError).code).toBe('chain_terminal')
    expect((error as Error).message).toContain('cancelled')
    expect((error as Error).message).toContain(flow.p)
    // A failed export must not leave a partial package behind.
    expect(existsSync(file)).toBe(false)
  })

  it('should fail with a clear chain error when a prerequisite is finally failed', async function () {
    ctx.boss = await helper.start(ctx.bossConfig)
    const src = ctx.boss
    await src.createQueue('render')
    await src.createQueue('prep', { retryLimit: 0 })

    const flow = await src.flow([
      { ref: 'p', name: 'prep', options: { retryLimit: 0 } },
      { ref: 'c', name: 'render', dependsOn: ['p'] }
    ])

    const [parent] = await src.fetch('prep')
    expect(parent?.id).toBe(flow.p)
    await src.fail('prep', flow.p, { message: 'rendering failed terminally' })
    const parentAfter = await src.getJobById('prep', flow.p)
    expect(parentAfter?.state).toBe('failed')

    const file = pkgPath('failed')
    let error: unknown
    try {
      await src.exportResumePackage([{ name: 'render', id: flow.c }], { file })
    } catch (err) {
      error = err
    }

    expect(error).toBeInstanceOf(ResumePackageError)
    expect((error as ResumePackageError).code).toBe('chain_terminal')
    expect((error as Error).message).toContain('failed')
    expect((error as Error).message).toContain(flow.p)
  })

  it('should report an unresolvable chain when a dependency points at a deleted job', async function () {
    ctx.boss = await helper.start(ctx.bossConfig)
    const src = ctx.boss
    await src.createQueue('render')
    await src.createQueue('prep')

    const flow = await src.flow([
      { ref: 'p', name: 'prep' },
      { ref: 'c', name: 'render', dependsOn: ['p'] }
    ])

    // Remove the parent row while its dependency edge remains (no maintenance run).
    const db = await helper.getDb()
    try {
      await db.executeSql(
        `DELETE FROM ${quoteIdent(ctx.schema)}.job WHERE name = 'prep' AND id = $1`,
        [flow.p]
      )
    } finally {
      await db.close()
    }

    const file = pkgPath('missing')
    await expect(
      src.exportResumePackage([{ name: 'render', id: flow.c }], { file })
    ).rejects.toMatchObject({ name: 'ResumePackageError', code: 'chain_unresolved' })
  })

  it('should include a shared prerequisite only once and remap all edges', async function () {
    ctx.boss = await helper.start(ctx.bossConfig)
    const src = ctx.boss
    await src.createQueue('render')
    await src.createQueue('prep')

    const flow = await src.flow([
      { ref: 'p', name: 'prep', data: { shared: true } },
      { ref: 'c1', name: 'render', data: { frame: 1 }, dependsOn: ['p'] },
      { ref: 'c2', name: 'render', data: { frame: 2 }, dependsOn: ['p'] }
    ])

    const file = pkgPath('shared')
    try {
      const exp = await src.exportResumePackage(
        [{ name: 'render', id: flow.c1 }, { name: 'render', id: flow.c2 }],
        { file }
      )
      expect(exp.jobCount).toBe(3)
      expect(exp.edgeCount).toBe(2)
      expect(new Set(exp.jobs.map(job => `${job.name}\u0000${job.id}`)).size).toBe(3)

      const dstSchema = `${ctx.schema}dstf`
      const dst = await startDst(dstSchema)
      try {
        const imp = await dst.importResumePackage(file)
        expect(imp.jobCount).toBe(3)
        const pTarget = imp.jobs.find(mapping => mapping.sourceId === flow.p)!.targetId
        const c1Target = imp.jobs.find(mapping => mapping.sourceId === flow.c1)!.targetId
        const c2Target = imp.jobs.find(mapping => mapping.sourceId === flow.c2)!.targetId

        const deps1 = await dst.getDependencies('render', c1Target)
        expect(deps1).toHaveLength(1)
        expect(deps1[0]).toEqual({ name: 'prep', id: pTarget })
        const deps2 = await dst.getDependencies('render', c2Target)
        expect(deps2).toHaveLength(1)
        expect(deps2[0]).toEqual({ name: 'prep', id: pTarget })
        expect(await schemaCounts(dstSchema)).toEqual({ prep: 1, render: 2 })
      } finally {
        await stopDst(dst, dstSchema)
      }
    } finally {
      rmSync(file, { force: true })
    }
  })

  it('should keep a pre-existing job using the source UUID as a separate execution', async function () {
    ctx.boss = await helper.start(ctx.bossConfig)
    const src = ctx.boss
    await src.createQueue('render')
    await src.createQueue('prep')

    const flow = await src.flow([
      { ref: 'p', name: 'prep', data: { step: 1 } },
      { ref: 'c', name: 'render', data: { frame: 1 }, dependsOn: ['p'] }
    ])

    const file = pkgPath('sameuuid')
    try {
      await src.exportResumePackage([{ name: 'render', id: flow.c }], { file })

      const dstSchema = `${ctx.schema}dstg`
      const dst = await startDst(dstSchema)
      try {
        // An ordinary target job that already uses the source UUID as its own id.
        const existingId = await dst.send('render', { kind: 'existing' }, { id: flow.c })
        expect(existingId).toBe(flow.c)

        const imp = await dst.importResumePackage({ file })
        const importedC = imp.jobs.find(mapping => mapping.sourceId === flow.c)!
        expect(importedC.targetId).not.toBe(flow.c)

        const existing = await dst.getJobById('render', flow.c)
        expect(existing?.state).toBe('created')
        expect(existing?.data).toEqual({ kind: 'existing' })

        const imported = await dst.getJobById('render', importedC.targetId)
        expect(imported?.data).toEqual({ frame: 1 })
        expect(imported?.blocked).toBe(true)

        // Both rows coexist; only the unblocked pre-existing job is claimable.
        expect(await schemaCounts(dstSchema)).toEqual({ prep: 1, render: 2 })
        const fetched = await dst.fetch('render', { batchSize: 10 })
        const ids = fetched.map(job => job.id)
        expect(ids).toContain(flow.c)
        expect(ids).not.toContain(importedC.targetId)

        // The pre-existing same-UUID job runs to completion on its own.
        await dst.complete('render', flow.c)
        expect((await dst.getJobById('render', flow.c))?.state).toBe('completed')

        // The imported chain then runs independently: its prep parent completes,
        // flow resolution unblocks the imported child, which also completes.
        const pTarget = imp.jobs.find(mapping => mapping.sourceId === flow.p)!.targetId
        const prepJobs = await dst.fetch('prep', { batchSize: 10 })
        expect(prepJobs.map(job => job.id)).toEqual([pTarget])
        await dst.complete('prep', pTarget)
        await dst.resolveFlow()

        const importedReady = await dst.fetch('render', { batchSize: 10 })
        expect(importedReady.map(job => job.id)).toEqual([importedC.targetId])
        await dst.complete('render', importedC.targetId)
        expect((await dst.getJobById('render', importedC.targetId))?.state).toBe('completed')

        // The two jobs sharing the source UUID lineage are distinct executions.
        expect(flow.c).not.toBe(importedC.targetId)
        expect(await schemaCounts(dstSchema)).toEqual({ prep: 1, render: 2 })
      } finally {
        await stopDst(dst, dstSchema)
      }
    } finally {
      rmSync(file, { force: true })
    }
  })

  it('should reject bad headers, truncation and length mismatches atomically and recover in the same process', async function () {
    ctx.boss = await helper.start(ctx.bossConfig)
    const src = ctx.boss
    await src.createQueue('chain')

    const jobs = []
    for (let i = 0; i < 6; i++) {
      jobs.push({
        ref: `j${i}`,
        name: 'chain',
        data: { i, note: 'x'.repeat(128) },
        dependsOn: i === 0 ? undefined : [`j${i - 1}`]
      })
    }
    const flow = await src.flow(jobs as Parameters<PgBoss['flow']>[0])
    const good = pkgPath('atomic-good')
    const goodBuffer = await src.exportResumePackage([{ name: 'chain', id: flow.j5 }], { file: good })
    expect(goodBuffer.jobCount).toBe(6)

    const dstSchema = `${ctx.schema}dsth`
    const dst = await startDst(dstSchema)
    await dst.createQueue('chain')
    try {
      // 1) Invalid header magic.
      const badHead = pkgPath('bad-head')
      const headBytes = readFileSync(good)
      headBytes.write('NOT-A-PKG', 0, 'ascii')
      writeFileSync(badHead, headBytes)
      await expect(dst.importResumePackage(badHead, { jobBatchSize: 2 }))
        .rejects.toMatchObject({ name: 'ResumePackageError', code: 'bad_header' })
      expect(await schemaCounts(dstSchema)).toEqual({})

      // 2) Truncated byte stream (cut into the later records; batches already flushed in the tx).
      const truncated = pkgPath('truncated')
      const full = readFileSync(good)
      writeFileSync(truncated, full.subarray(0, full.length - 256))
      await expect(dst.importResumePackage(truncated, { jobBatchSize: 2 }))
        .rejects.toMatchObject({ name: 'ResumePackageError', code: 'truncated' })
      expect(await schemaCounts(dstSchema)).toEqual({})

      // 3) Record length mismatch: inflate the first record's declared body length.
      const lengthBad = pkgPath('length-bad')
      const lengthBytes = readFileSync(good)
      const declared = lengthBytes.readUInt32BE(128)
      lengthBytes.writeUInt32BE(declared + 4096, 128)
      writeFileSync(lengthBad, lengthBytes)
      await expect(dst.importResumePackage(lengthBad, { jobBatchSize: 2 }))
        .rejects.toMatchObject({ name: 'ResumePackageError', code: 'length_mismatch' })
      expect(await schemaCounts(dstSchema)).toEqual({})

      // The same service process accepts the complete package afterwards.
      const recovery = await dst.importResumePackage(good, { jobBatchSize: 2 })
      expect(recovery.jobCount).toBe(6)
      expect(await schemaCounts(dstSchema)).toEqual({ chain: 6 })

      rmSync(badHead, { force: true })
      rmSync(truncated, { force: true })
      rmSync(lengthBad, { force: true })
    } finally {
      await stopDst(dst, dstSchema)
      rmSync(good, { force: true })
    }
  })

  helper.itPglite('should round-trip through the CLI resume-export and resume-import commands', async function () {
    ctx.boss = await helper.start(ctx.bossConfig)
    const src = ctx.boss
    await src.createQueue('render')
    await src.createQueue('prep')

    const flow = await src.flow([
      { ref: 'p', name: 'prep', data: { cli: true } },
      { ref: 'c', name: 'render', data: { cliFrame: 1 }, dependsOn: ['p'] }
    ])

    const pkg = pkgPath('cli')
    const mappingOut = `${pkg}.mapping.json`
    try {
      const exportArgs = [
        'resume-export', ...connArgs(),
        '--schema', ctx.schema,
        '--seed', `render:${flow.c}`,
        '--out', pkg
      ]
      const exported = await execFileAsync(process.execPath, ['--import=tsx', cliFile, ...exportArgs], {
        encoding: 'utf8',
        env: { ...process.env }
      })
      const exportJson = JSON.parse(exported.stdout)
      expect(exportJson.command).toBe('resume-export')
      expect(exportJson.jobCount).toBe(2)
      expect(exportJson.edgeCount).toBe(1)
      expect(statSync(pkg).size).toBeGreaterThan(0)

      const dstSchema = `${ctx.schema}dstc`
      const dst = await startDst(dstSchema)
      await dst.stop({ timeout: 5000 })

      const importArgs = [
        'resume-import', ...connArgs(),
        '--schema', dstSchema,
        '--in', pkg,
        '--mapping-out', mappingOut
      ]
      const imported = await execFileAsync(process.execPath, ['--import=tsx', cliFile, ...importArgs], {
        encoding: 'utf8',
        env: { ...process.env }
      })
      const importJson = JSON.parse(imported.stdout)
      expect(importJson.command).toBe('resume-import')
      expect(importJson.jobCount).toBe(2)
      expect(importJson.edgeCount).toBe(1)
      const mapping = JSON.parse(readFileSync(mappingOut, 'utf8')) as Array<{ sourceId: string; targetId: string }>
      expect(mapping).toHaveLength(2)
      const childMapping = mapping.find(m => m.sourceId === flow.c)!
      expect(childMapping.targetId).not.toBe(flow.c)

      expect(await schemaCounts(dstSchema)).toEqual({ prep: 1, render: 1 })
      await helper.dropSchema(dstSchema)
    } finally {
      rmSync(pkg, { force: true })
      rmSync(mappingOut, { force: true })
    }
  }, 30000)

  it('should run an imported chain through ordinary work() workers in dependency order', async function () {
    ctx.boss = await helper.start(ctx.bossConfig)
    const src = ctx.boss
    await src.createQueue('render')
    await src.createQueue('prep')

    const flow = await src.flow([
      { ref: 'p', name: 'prep', data: { role: 'prep' } },
      { ref: 'c', name: 'render', data: { role: 'render' }, dependsOn: ['p'] }
    ])

    const file = pkgPath('worker')
    try {
      await src.exportResumePackage([{ name: 'render', id: flow.c }], { file })

      const dstSchema = `${ctx.schema}dstw`
      const dst = new PgBoss(helper.getConfig({ schema: dstSchema, supervise: true, flowIntervalSeconds: 1 }))
      await dst.start()
      await dst.createQueue('render')
      await dst.createQueue('prep')

      try {
        const imp = await dst.importResumePackage(file)
        const targetC = imp.jobs.find(mapping => mapping.sourceId === flow.c)!.targetId

        const order: string[] = []
        await dst.work('prep', async jobs => {
          order.push(`prep:${(jobs[0].data as { role: string }).role}`)
        })
        await dst.work('render', async jobs => {
          order.push(`render:${(jobs[0].data as { role: string }).role}`)
        })

        await helper.until(async () => {
          const job = await dst.getJobById('render', targetC)
          return job?.state === 'completed'
        }, 20000)

        expect(order).toEqual(['prep:prep', 'render:render'])
      } finally {
        await stopDst(dst, dstSchema)
      }
    } finally {
      rmSync(file, { force: true })
    }
  }, 30000)

  it('should accept the one-request object form and a Buffer source', async function () {
    ctx.boss = await helper.start(ctx.bossConfig)
    const src = ctx.boss
    await src.createQueue('render')
    await src.createQueue('prep')

    const flow = await src.flow([
      { ref: 'p', name: 'prep' },
      { ref: 'c', name: 'render', dependsOn: ['p'] }
    ])

    const file = pkgPath('forms')
    try {
      // Request-object form with the jobs inside the options object.
      const exp = await src.exportResumePackage({ jobs: [{ name: 'render', id: flow.c }], file })
      expect(exp.jobCount).toBe(2)
      const bytes = readFileSync(file)

      const dstSchema = `${ctx.schema}dstk`
      const dst = await startDst(dstSchema)
      try {
        // Buffer source plus the package alias method.
        const imp = await dst.importPackage(bytes)
        expect(imp.jobCount).toBe(2)
        expect(imp.jobs.some(m => m.sourceId === flow.c)).toBe(true)
        expect(await schemaCounts(dstSchema)).toEqual({ prep: 1, render: 1 })
      } finally {
        await stopDst(dst, dstSchema)
      }
    } finally {
      rmSync(file, { force: true })
    }
  })
})
