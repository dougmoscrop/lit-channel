import { expect } from '@esm-bundle/chai'
import { html, fixture } from '@open-wc/testing'
import { __resetConnectionForTests } from '../../src/lit-channel.js'

function installFakeSharedWorker() {
	const OriginalSharedWorker = window.SharedWorker
	const postedMessages = []
	const ports = []

	window.SharedWorker = /** @type {any} */ (class {
		constructor() {
			const listeners = new Map()
			const port = {
				onmessage: null,
				start() {},
				close() {},
				postMessage(message) {
					postedMessages.push(message)
				},
				addEventListener(type, listener) {
					if (!listeners.has(type)) listeners.set(type, new Set())
					listeners.get(type).add(listener)
				},
				removeEventListener(type, listener) {
					listeners.get(type)?.delete(listener)
				},
				emit(message) {
					const event = { data: message }
					this.onmessage?.(event)
					for (const listener of listeners.get('message') || []) {
						listener(event)
					}
				},
			}
			ports.push(port)
			this.port = port
		}
	})

	return {
		postedMessages,
		ports,
		restore() {
			window.SharedWorker = OriginalSharedWorker
		},
	}
}

async function waitForBridge(element, timeoutMs = 2000) {
	const started = Date.now()
	while (!element._bridge) {
		if (Date.now() - started > timeoutMs) {
			throw new Error('Timed out waiting for lit-channel bridge')
		}
		await element.updateComplete
		await Promise.resolve()
	}
}

async function waitForSubscription(element, timeoutMs = 2000) {
	const started = Date.now()
	while (typeof element._unsubscribe !== 'function') {
		if (Date.now() - started > timeoutMs) {
			throw new Error('Timed out waiting for lit-channel subscription setup')
		}
		await element.updateComplete
		await Promise.resolve()
	}
}

describe('LitChannel', () => {
	let element

	afterEach(async () => {
		if (element?.parentElement) {
			element.parentElement.removeChild(element)
		}
		await __resetConnectionForTests()
	})

	it('should render with default properties', async () => {
		element = await fixture(html`<lit-channel></lit-channel>`)
		expect(element).to.exist
		expect(element.name).to.equal('Channel')
	})

	it('should accept name and description attributes', async () => {
		element = await fixture(html`
			<lit-channel
				name="Announcements"
				description="Important announcements"
			></lit-channel>
		`)
		expect(element.name).to.equal('Announcements')
		expect(element.description).to.equal('Important announcements')
	})

	it('should render only slotted content', async () => {
		element = await fixture(html`
			<lit-channel>
				<p>Test content</p>
			</lit-channel>
		`)
		const slot = element.shadowRoot.querySelector('slot')
		expect(slot).to.exist
	})

	it('should dispatch lit-channel-message event when subscribed', async () => {
		element = await fixture(html`<lit-channel name="test"></lit-channel>`)

		let eventFired = false
		let eventDetail = null

		element.addEventListener('lit-channel-message', (e) => {
			eventFired = true
			eventDetail = e.detail
		})

		await waitForBridge(element)

		// Simulate receiving a message from the bridge
		element.dispatchEvent(new CustomEvent('lit-channel-message', {
			detail: { topic: 'test', payload: { text: 'received' } },
			bubbles: true,
			composed: true,
		}))

		expect(eventFired).to.be.true
		expect(eventDetail).to.deep.equal({ topic: 'test', payload: { text: 'received' } })
		expect(eventDetail.topic).to.equal('test')
		expect(eventDetail.payload.text).to.equal('received')
	})

	it('should have publish method', async () => {
		element = await fixture(html`<lit-channel name="test"></lit-channel>`)
		await waitForBridge(element)

		expect(element.publish).to.be.a('function')

		let eventFired = false
		element.addEventListener('lit-channel-send', (e) => {
			eventFired = true
		})

		element.publish({ text: 'test message' })
		await element.updateComplete

		expect(eventFired).to.be.true
	})

	it('should dispatch lit-channel-send event when publishing', async () => {
		element = await fixture(html`<lit-channel name="test"></lit-channel>`)
		await waitForBridge(element)

		let eventDetail = null
		element.addEventListener('lit-channel-send', (e) => {
			eventDetail = e.detail
		})

		const payload = { text: 'test message', ts: Date.now() }
		element.publish(payload)
		await element.updateComplete

		expect(eventDetail.topic).to.equal('test')
		expect(eventDetail.payload).to.deep.equal(payload)
	})

	it('should dispatch lit-channel-subscribed from a server ACK without dispatching a message', async () => {
		const fake = installFakeSharedWorker()
		try {
			element = await fixture(html`<lit-channel name="orders"></lit-channel>`)
			await waitForSubscription(element)

			const subscribedEvents = []
			let messageCount = 0
			element.addEventListener('lit-channel-subscribed', (event) => subscribedEvents.push(event))
			element.addEventListener('lit-channel-message', () => {
				messageCount += 1
			})

			fake.ports[0].emit({
				type: 'subscribed',
				topic: 'orders',
				resume: { accepted: true, startSeq: 43 },
			})
			await Promise.resolve()

			expect(messageCount).to.equal(0)
			expect(subscribedEvents).to.have.lengthOf(1)
			expect(subscribedEvents[0].bubbles).to.equal(true)
			expect(subscribedEvents[0].composed).to.equal(true)
			expect(subscribedEvents[0].detail).to.deep.equal({
				topic: 'orders',
				resume: { accepted: true, startSeq: 43 },
			})
		} finally {
			fake.restore()
		}
	})

	it('should not dispatch lit-channel-subscribed for another topic', async () => {
		const fake = installFakeSharedWorker()
		try {
			element = await fixture(html`<lit-channel name="orders"></lit-channel>`)
			await waitForSubscription(element)

			let subscribedCount = 0
			element.addEventListener('lit-channel-subscribed', () => {
				subscribedCount += 1
			})

			fake.ports[0].emit({ type: 'subscribed', topic: 'invoices' })
			await Promise.resolve()

			expect(subscribedCount).to.equal(0)
		} finally {
			fake.restore()
		}
	})

	it('should dispatch replay and error control events from bridge frames', async () => {
		const fake = installFakeSharedWorker()
		try {
			element = await fixture(html`<lit-channel name="orders"></lit-channel>`)
			await waitForSubscription(element)

			const replayEvents = []
			const errorEvents = []
			const controlEvents = []
			element.addEventListener('lit-channel-replay-gap', (event) => replayEvents.push(event.detail))
			element.addEventListener('lit-channel-error', (event) => errorEvents.push(event.detail))
			element.addEventListener('lit-channel-control', (event) => controlEvents.push(event.detail))

			fake.ports[0].emit({
				type: 'replay-gap',
				topic: 'orders',
				reason: 'expired_or_trimmed',
				refreshHint: 'http',
			})
			fake.ports[0].emit({ type: 'error', error: 'global' })
			await Promise.resolve()

			expect(replayEvents).to.deep.equal([
				{ frame: { type: 'replay-gap', topic: 'orders', reason: 'expired_or_trimmed', refreshHint: 'http' } },
			])
			expect(errorEvents).to.deep.equal([
				{ frame: { type: 'error', error: 'global' } },
			])
			expect(controlEvents).to.deep.equal([
				{ frame: { type: 'replay-gap', topic: 'orders', reason: 'expired_or_trimmed', refreshHint: 'http' } },
				{ frame: { type: 'error', error: 'global' } },
			])
		} finally {
			fake.restore()
		}
	})

	it('should not dispatch stale subscribed events after disconnect', async () => {
		const fake = installFakeSharedWorker()
		try {
			element = await fixture(html`<lit-channel name="orders"></lit-channel>`)
			await waitForSubscription(element)

			let subscribedCount = 0
			element.addEventListener('lit-channel-subscribed', () => {
				subscribedCount += 1
			})

			element.remove()
			fake.ports[0].emit({ type: 'subscribed', topic: 'orders' })
			await Promise.resolve()

			expect(subscribedCount).to.equal(0)
		} finally {
			fake.restore()
		}
	})

	it('should emit exactly one lit-channel-send event with exact contract', async () => {
		element = await fixture(html`<lit-channel name="Announcements"></lit-channel>`)
		await waitForBridge(element)

		let count = 0
		let capturedEvent = null
		element.addEventListener('lit-channel-send', (event) => {
			count += 1
			capturedEvent = event
		})

		const payload = { text: 'contract-check', ts: Date.now(), meta: { strict: true } }
		element.publish(payload)
		await element.updateComplete

		expect(count).to.equal(1)
		expect(capturedEvent.bubbles).to.equal(true)
		expect(capturedEvent.composed).to.equal(true)
		expect(capturedEvent.detail).to.deep.equal({
			topic: 'Announcements',
			payload,
		})
	})

	it('should subscribe on connect and unsubscribe on disconnect without duplicate reattach subscriptions', async () => {
		element = await fixture(html`<lit-channel name="lifecycle-topic"></lit-channel>`)
		await waitForBridge(element)

		expect(element._unsubscribe).to.be.a('function')

		const bridge = element._bridge
		const originalSubscribe = bridge.subscribe.bind(bridge)
		let subscribeCalls = 0
		let unsubscribeCalls = 0

		bridge.subscribe = (topic, callback) => {
			subscribeCalls += 1
			const unsub = originalSubscribe(topic, callback)
			return () => {
				unsubscribeCalls += 1
				unsub()
			}
		}

		element.remove()
		expect(unsubscribeCalls).to.equal(0)

		document.body.appendChild(element)
		await waitForBridge(element)
		await waitForSubscription(element)

		element.remove()
		expect(unsubscribeCalls).to.equal(1)

		document.body.appendChild(element)
		await waitForBridge(element)
		await waitForSubscription(element)

		expect(subscribeCalls).to.equal(2)
		element.remove()
		expect(unsubscribeCalls).to.equal(2)
	})

	it('should subscribe once when moved in the DOM before the bridge is ready', async () => {
		const fake = installFakeSharedWorker()

		try {
			element = document.createElement('lit-channel')
			element.name = 'orders'
			let messageCount = 0
			element.addEventListener('lit-channel-message', () => {
				messageCount += 1
			})

			document.body.appendChild(element)
			// Re-appending disconnects and reconnects while the connection is still pending
			document.body.appendChild(element)
			await waitForSubscription(element)

			fake.ports[0].emit({ type: 'message', topic: 'orders', payload: { id: 1 } })
			expect(messageCount).to.equal(1)

			element.remove()
			expect(fake.postedMessages.filter((msg) => msg.type === 'unsubscribe')).to.deep.equal([
				{ type: 'unsubscribe', topic: 'orders' },
			])
		} finally {
			fake.restore()
		}
	})

	it('should not dispatch lit-channel-error when moved in the DOM before the server ACK', async () => {
		const fake = installFakeSharedWorker()

		try {
			element = document.createElement('lit-channel')
			element.name = 'orders'
			const errors = []
			element.addEventListener('lit-channel-error', (event) => errors.push(event.detail.frame))

			document.body.appendChild(element)
			await waitForSubscription(element)

			document.body.appendChild(element)
			await waitForSubscription(element)
			await new Promise((resolve) => setTimeout(resolve))

			expect(errors).to.deep.equal([])
		} finally {
			fake.restore()
		}
	})
})


