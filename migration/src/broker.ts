import type { RenderRequest } from './types.ts'

// In-process stand-in for the independent RabbitMQ deployment. It reproduces the parts of the
// AMQP semantics the migration relies on:
//
//   * publisher confirms (publish() resolves only once the message is durably enqueued),
//   * push consumers with explicit ack/nack, nack requeues for redelivery,
//   * at-least-once delivery, so the ingress below must be idempotent,
//   * an availability switch so the stress run can prove ingress failures surface as retries
//     instead of unexpected crashes while the serving entrypoints stay up.
//
// Nothing here shares state with either PostgreSQL queue: the broker is deliberately independent,
// mirroring the production topology where RabbitMQ is a separate system.

export type MessageHandler = (request: RenderRequest, deliveryTag: number) => Promise<void>

interface Consumer {
  id: number
  prefetch: number
  handler: MessageHandler
  /** Delivery tags currently in flight with this consumer. */
  inflight: Set<number>
}

export interface BrokerOptions {
  /** Cap the ready queue to model broker back-pressure / disk alarms. 0 disables the cap. */
  maxReady?: number
}

export class InMemoryBroker {
  private ready: RenderRequest[] = []
  private pending = new Map<number, RenderRequest>()
  private consumers = new Map<number, Consumer>()
  private nextDeliveryTag = 1
  private nextConsumerId = 1
  private available = true
  private readonly maxReady: number
  public readonly stats = {
    published: 0,
    redelivered: 0,
    acked: 0,
    nacked: 0,
    publishRejected: 0
  }

  constructor (options: BrokerOptions = {}) {
    this.maxReady = options.maxReady ?? 0
  }

  /** Simulate a broker outage: publishes are rejected AND dispatch is paused until recovery. */
  setAvailable (available: boolean): void {
    this.available = available
    if (available) this.pump()
  }

  isAvailable (): boolean {
    return this.available
  }

  /** Publisher confirm. Rejects (retryably) while unavailable or over capacity; never drops data. */
  async publish (request: RenderRequest): Promise<void> {
    if (!this.available) {
      this.stats.publishRejected++
      throw new Error('broker unavailable')
    }

    // Capacity counts every message the broker is still responsible for (queued or in flight),
    // matching a broker resource-memory/disk alarm rather than just the ready-queue depth.
    if (this.maxReady > 0 && this.ready.length + this.pending.size >= this.maxReady) {
      this.stats.publishRejected++
      throw new Error('broker capacity exceeded')
    }

    this.ready.push(request)
    this.stats.published++
    this.pump()
  }

  /** Register a consumer. Returns its subscription handle. */
  subscribe (handler: MessageHandler, prefetch = 1): { consumerId: number } {
    const id = this.nextConsumerId++
    this.consumers.set(id, { id, prefetch, handler, inflight: new Set() })
    this.pump()
    return { consumerId: id }
  }

  unsubscribe (consumerId: number): void {
    this.consumers.delete(consumerId)
  }

  /** Acknowledge a delivered message. Unknown tags are ignored (duplicate acks are harmless). */
  ack (deliveryTag: number): void {
    if (this.pending.delete(deliveryTag)) this.stats.acked++
    for (const consumer of this.consumers.values()) consumer.inflight.delete(deliveryTag)
    this.pump()
  }

  /** Reject a message. requeue=true returns it to the ready queue for redelivery. */
  nack (deliveryTag: number, requeue = true): void {
    const request = this.pending.get(deliveryTag)
    if (!request) return
    this.pending.delete(deliveryTag)
    this.stats.nacked++
    for (const consumer of this.consumers.values()) consumer.inflight.delete(deliveryTag)

    if (requeue) {
      this.ready.unshift(request)
      this.stats.redelivered++
      this.pump()
    }
  }

  /** Count of messages not yet acknowledged (ready or in flight). */
  outstanding (): number {
    return this.ready.length + this.pending.size
  }

  /** Test helper: wait until every published message has been acknowledged. */
  async waitForDrain (timeoutMs = 10_000): Promise<void> {
    const deadline = Date.now() + timeoutMs
    while (this.ready.length + this.pending.size > 0) {
      if (Date.now() > deadline) {
        throw new Error(`broker drain timeout: ${this.ready.length} ready, ${this.pending.size} pending`)
      }
      await new Promise(resolve => setTimeout(resolve, 20))
    }
  }

  private pump (): void {
    if (!this.available) return

    for (const consumer of this.consumers.values()) {
      while (consumer.inflight.size < consumer.prefetch && this.ready.length > 0) {
        const request = this.ready.shift()!
        const deliveryTag = this.nextDeliveryTag++
        this.pending.set(deliveryTag, request)
        consumer.inflight.add(deliveryTag)

        // Run the handler detached from pump(); a rejected handler nacks and requeues.
        void Promise.resolve()
          .then(() => consumer.handler(request, deliveryTag))
          .then(
            () => this.ack(deliveryTag),
            err => {
              // A handler that already acked/nacked gets a no-op nack here.
              if (this.pending.has(deliveryTag)) this.nack(deliveryTag, true)
              else void err
            }
          )
      }
    }
  }
}
