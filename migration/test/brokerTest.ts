import { describe, expect, it } from 'vitest'
import { InMemoryBroker } from '../src/broker.ts'
import type { RenderRequest } from '../src/types.ts'

// Broker contract tests: publisher confirms, at-least-once redelivery on nack, outage back-pressure.

function req (n: number): RenderRequest {
  return { jobKey: `key-${n}`, payload: { n } }
}

describe('InMemoryBroker (RabbitMQ stand-in)', () => {
  it('delivers published messages and removes them on ack', async () => {
    const broker = new InMemoryBroker()
    const seen: number[] = []
    broker.subscribe(async request => { seen.push((request.payload as any).n) }, 2)

    await broker.publish(req(1))
    await broker.publish(req(2))
    await broker.waitForDrain()

    expect(seen.sort()).toEqual([1, 2])
    expect(broker.outstanding()).toBe(0)
    expect(broker.stats.acked).toBe(2)
  })

  it('requeues a nacked message and redelivers it (at-least-once)', async () => {
    const broker = new InMemoryBroker()
    let attempts = 0
    broker.subscribe(async (_request, tag) => {
      attempts++
      if (attempts === 1) {
        broker.nack(tag, true)
        return
      }
      broker.ack(tag)
    }, 1)

    await broker.publish(req(7))
    await broker.waitForDrain()

    expect(attempts).toBe(2)
    expect(broker.stats.redelivered).toBe(1)
  })

  it('rejects publishes while unavailable and never loses queued data', async () => {
    const broker = new InMemoryBroker()
    await broker.publish(req(1))

    broker.setAvailable(false)
    await expect(broker.publish(req(2))).rejects.toThrow('broker unavailable')
    expect(broker.stats.publishRejected).toBe(1)

    broker.setAvailable(true)
    const seen: number[] = []
    broker.subscribe(async request => { seen.push((request.payload as any).n) }, 4)
    await broker.publish(req(2))
    await broker.waitForDrain()

    expect(seen.sort()).toEqual([1, 2])
  })

  it('honors a capacity cap with a retryable rejection', async () => {
    const broker = new InMemoryBroker({ maxReady: 1 })
    // Hold the single message unacked so it stays outstanding and the cap stays saturated.
    let hold!: () => void
    const gate = new Promise<void>(resolve => { hold = resolve })
    broker.subscribe(() => gate, 1)

    await broker.publish(req(1))
    await new Promise(resolve => setTimeout(resolve, 20))
    await expect(broker.publish(req(2))).rejects.toThrow('capacity exceeded')

    hold()
    await broker.waitForDrain()

    // Capacity frees up after the held message is acknowledged.
    await broker.publish(req(2))
    await broker.waitForDrain()
  })
})
