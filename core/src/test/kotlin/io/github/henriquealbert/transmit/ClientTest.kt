package io.github.henriquealbert.transmit

import java.io.IOException
import java.util.UUID
import kotlin.test.*
import kotlinx.coroutines.*
import kotlinx.coroutines.flow.*
import kotlinx.coroutines.test.*
import kotlinx.serialization.SerializationException
import kotlinx.serialization.json.*
import okhttp3.*
import okhttp3.sse.*
import org.junit.Test

@OptIn(ExperimentalCoroutinesApi::class)
class ClientTest {
    class FakeSource(private val request: Request) : EventSource {
        var cancelled = false
        override fun request() = request
        override fun cancel() { cancelled = true }
    }
    class FakeTransport : Transport {
        val sources = mutableListOf<FakeSource>()
        val listeners = mutableListOf<EventSourceListener>()
        val posts = mutableListOf<Request>()
        var post: suspend (Request) -> Unit = { }
        var closed = false
        override fun open(request: Request, listener: EventSourceListener): EventSource = FakeSource(request).also {
            sources += it; listeners += listener
        }
        override suspend fun send(request: Request) { posts += request; post(request) }
        override fun close() { closed = true }
        fun opened() { listeners.last().onOpen(sources.last(), response()) }
        fun event(data: String) { listeners.last().onEvent(sources.last(), null, null, data) }
        fun end() { listeners.last().onClosed(sources.last()) }
        fun fail(code: Int? = null, error: Throwable? = null) {
            listeners.last().onFailure(sources.last(), error, code?.let { response(it) })
        }
        fun response(code: Int = 200) = Response.Builder().request(sources.last().request()).protocol(Protocol.HTTP_1_1).code(code).message("test").build()
    }
    class Fixture(
        val scope: TestScope,
        owner: CoroutineScope? = null,
        retryPolicy: RetryPolicy = RetryPolicy.Default,
        token: suspend (rejectedToken: String?) -> String? = { null },
    ) {
        val transport = FakeTransport()
        val waits = mutableListOf<Long>()
        val client = TransmitClient(
            Requests("https://example.com", null, token),
            transport,
            StandardTestDispatcher(scope.testScheduler),
            owner,
            retryPolicy,
        ) {
            waits += it; delay(it)
        }
        fun start() { client.connect(); scope.runCurrent(); transport.opened(); scope.runCurrent() }
        suspend fun close() { client.close(); scope.runCurrent(); client.awaitClosed(); assertTrue(transport.closed) }
        fun retry() { scope.advanceTimeBy(waits.last()); scope.runCurrent() }
    }

    @Test fun `URL requests preserve prefix and credentials safely`() = runTest {
        val requests = Requests("https://example.com/api/", "access_token") { "a +&b" }
        val (stream, streamToken) = requests.create("events", "user")
        assertEquals("a +&b", streamToken)
        assertEquals("text/event-stream", stream.header("Accept"))
        assertEquals("/api/__transmit/events", stream.url.encodedPath)
        assertEquals("user", stream.url.queryParameter("uid"))
        assertEquals("a +&b", stream.url.queryParameter("access_token"))
        assertEquals("Bearer a +&b", stream.header("Authorization"))
        val post = requests.create("subscribe", "user", "a/b").first
        val buffer = okio.Buffer(); post.body!!.writeTo(buffer)
        assertEquals(buildJsonObject { put("uid", "user"); put("channel", "a/b") }, Json.parseToJsonElement(buffer.readUtf8()))
        assertNull(post.header("Accept"))
        assertNull(requests.create("unsubscribe", "user", "a/b").first.header("Accept"))
        assertNull(post.url.queryParameter("uid"))
        assertEquals("application/json; charset=utf-8", post.body!!.contentType().toString())
        val anonymous = Requests("http://localhost/api", "token") { null }.create("events", "user").first
        assertNull(anonymous.header("Authorization"))
        assertNull(anonymous.url.queryParameter("token"))
        for (url in listOf("ftp://example.com", "https://u:p@example.com", "https://example.com?q=x", "https://example.com/#a")) {
            assertFailsWith<IllegalArgumentException> { Requests(url, null) { null } }
        }
    }

    @Test fun `envelopes ignore malformed data and accept every JSON payload`() {
        for (data in listOf("", "no", "[]", "null", "{}", "{\"channel\":5,\"payload\":1}", "{\"channel\":\"a\"}", "{\"channel\":{},\"payload\":1}")) assertNull(parseEnvelope(data))
        for (payload in listOf("null", "true", "1", "\"text\"", "[]", "{}")) {
            assertEquals("a" to Json.parseToJsonElement(payload), parseEnvelope("{\"channel\":\"a\",\"payload\":$payload}"))
        }
    }

    @Test fun `collectors share subscribe after open and last cancellation unsubscribes`() = runTest {
        val f = Fixture(this)
        val a = mutableListOf<Int>(); val b = mutableListOf<JsonElement>()
        val one = backgroundScope.launch { f.client.messages<Int>("room").collect { a += it } }
        val two = backgroundScope.launch { f.client.messages("room").collect { b += it } }
        runCurrent()
        assertTrue(f.transport.posts.isEmpty())
        assertEquals(TransmitClient.State.Connecting, f.client.state.value)
        assertEquals(f.client.uid, UUID.fromString(f.client.uid).toString())
        f.client.connect(); runCurrent()
        assertEquals(1, f.transport.sources.size)
        f.transport.opened(); runCurrent()
        assertEquals(1, f.transport.posts.size)
        f.transport.event("bad"); f.transport.event("{\"channel\":\"room\",\"payload\":42}"); runCurrent()
        assertEquals(listOf(42), a); assertEquals(listOf<JsonElement>(JsonPrimitive(42)), b)
        one.cancel(); runCurrent(); assertEquals(1, f.transport.posts.size)
        two.cancel(); runCurrent(); assertEquals("/__transmit/unsubscribe", f.transport.posts.last().url.encodedPath)
        f.client.unsubscribe("missing"); runCurrent()
        f.transport.event("{\"channel\":\"missing\",\"payload\":null}"); runCurrent()
        f.close()
        assertTrue(f.transport.sources.single().cancelled)
        f.client.close(); f.client.connect(); f.client.refreshAuthentication(); f.client.unsubscribe("room")
        assertFailsWith<ClientClosedException> { f.client.messages("room").first() }
    }

    @Test fun `connected addition explicit unsubscribe decoding failure and failed post`() = runTest {
        val f = Fixture(this); f.start()
        val first = backgroundScope.launch { f.client.messages("a").collect() }; runCurrent()
        val second = backgroundScope.launch { f.client.messages("a").collect() }; runCurrent()
        assertEquals(1, f.transport.posts.size)
        f.client.unsubscribe("a"); runCurrent()
        assertTrue(first.isCompleted); assertTrue(second.isCompleted)
        var decodeError: Throwable? = null
        backgroundScope.launch { try { f.client.messages<Int>("b").collect() } catch (e: Throwable) { decodeError = e } }
        runCurrent(); f.transport.event("{\"channel\":\"b\",\"payload\":\"not an integer\"}"); runCurrent()
        assertIs<SerializationException>(decodeError)
        f.transport.post = { throw IOException("offline") }
        val received = mutableListOf<JsonElement>()
        val pending = backgroundScope.launch { f.client.messages("retry-net").collect { received += it } }
        val waiter = async { f.client.awaitSubscribed("retry-net") }
        runCurrent()
        assertTrue(pending.isActive)
        assertFalse(waiter.isCompleted)
        assertEquals("offline", f.client.lastError.value?.message)
        f.transport.post = { }
        f.transport.end(); runCurrent()
        f.retry(); f.transport.opened(); runCurrent()
        waiter.await()
        f.transport.event("{\"channel\":\"retry-net\",\"payload\":7}"); runCurrent()
        assertEquals(listOf<JsonElement>(JsonPrimitive(7)), received)
        pending.cancelAndJoin(); runCurrent()
        f.transport.post = { throw IOException("unsubscribe failed") }
        val last = backgroundScope.launch { f.client.messages("last").collect() }; runCurrent()
        last.cancel(); runCurrent()
        assertEquals(TransmitClient.State.Connected, f.client.state.value)
        f.close()
    }

    @Test fun `failed opens back off to cap and a quiet successful open resets delay`() = runTest {
        val f = Fixture(this)
        backgroundScope.launch { f.client.messages("room").collect() }; runCurrent()
        val originalListener = f.transport.listeners.first(); val originalSource = f.transport.sources.first()
        repeat(7) { f.transport.fail(500); runCurrent(); f.retry() }
        assertEquals(listOf(1000L, 2000L, 4000L, 8000L, 16000L, 30000L, 30000L), f.waits)
        assertTrue(f.transport.posts.isEmpty())
        f.transport.opened(); runCurrent()
        originalListener.onClosed(originalSource); originalListener.onEvent(originalSource, null, null, "{}"); runCurrent()
        assertEquals(TransmitClient.State.Connected, f.client.state.value)
        // No data events or pings are required to reset the delay.
        f.transport.end(); runCurrent()
        assertEquals(1000L, f.waits.last())
        f.client.connect(); runCurrent(); assertEquals(8, f.transport.sources.size)
        f.retry(); f.transport.opened(); runCurrent()
        assertEquals(2, f.transport.posts.size)
        assertEquals(f.transport.sources.size, f.transport.sources.map { it.request().url.queryParameter("uid") }.toSet().size)
        f.close()
    }

    @Test fun `authentication refresh bypasses backoff and immediately restores active channels`() = runTest {
        var token = "old"
        val f = Fixture(this) { token }
        backgroundScope.launch { f.client.messages("room").collect() }; runCurrent()
        f.transport.opened(); runCurrent()
        val original = f.transport.sources.single()
        val originalUid = original.request().url.queryParameter("uid")
        token = "new"
        f.client.refreshAuthentication(); runCurrent()
        assertTrue(original.cancelled)
        assertEquals(2, f.transport.sources.size)
        val refreshedUid = f.transport.sources.last().request().url.queryParameter("uid")
        assertNotEquals(originalUid, refreshedUid)
        assertEquals(refreshedUid, f.client.uid)
        assertTrue(f.waits.isEmpty())
        assertEquals("Bearer new", f.transport.sources.last().request().header("Authorization"))
        f.transport.opened(); runCurrent()
        assertEquals(2, f.transport.posts.size)
        val body = okio.Buffer(); f.transport.posts.last().body!!.writeTo(body)
        assertEquals(refreshedUid, Json.parseToJsonElement(body.readUtf8()).jsonObject["uid"]!!.jsonPrimitive.content)
        f.transport.fail(500); runCurrent()
        f.client.refreshAuthentication(); runCurrent()
        assertEquals(3, f.transport.sources.size)
        advanceTimeBy(30_000); runCurrent()
        assertEquals(3, f.transport.sources.size) // Cancelled retry cannot create another stream.
        f.close()
    }

    @Test fun `three consecutive auth failures stop and explicit refresh recovers`() = runTest {
        var token = "first"
        val f = Fixture(this) { token }
        var failure: Throwable? = null
        backgroundScope.launch { try { f.client.messages("a").collect() } catch (e: Throwable) { failure = e } }; runCurrent()
        repeat(3) { index -> f.transport.fail(if (index == 1) 403 else 401); runCurrent(); if (index < 2) f.retry() }
        assertEquals(TransmitClient.State.AuthenticationFailed, f.client.state.value)
        assertEquals(401, (failure as HttpStatusException).statusCode)
        assertSame(failure, f.client.lastError.value)
        val rejected = async { runCatching { f.client.messages("new").first() } }
        runCurrent(); assertIs<HttpStatusException>(rejected.await().exceptionOrNull())
        f.client.connect(); runCurrent(); assertEquals(3, f.transport.sources.size)
        token = "fresh"; f.client.refreshAuthentication(); runCurrent()
        assertEquals("Bearer fresh", f.transport.sources.last().request().header("Authorization"))
        assertNull(f.client.lastError.value)
        f.transport.opened(); runCurrent()
        assertEquals(TransmitClient.State.Connected, f.client.state.value)
        f.close()
    }

    @Test fun `non auth errors and successful open reset auth count`() = runTest {
        val f = Fixture(this); f.client.connect(); runCurrent()
        f.transport.fail(401); runCurrent(); f.retry()
        f.transport.fail(500); runCurrent(); f.retry()
        repeat(2) { f.transport.fail(403); runCurrent(); f.retry() }
        f.transport.opened(); runCurrent()
        f.transport.fail(401); runCurrent(); f.retry()
        f.transport.fail(error = IOException("socket")); runCurrent(); assertEquals("socket", f.client.lastError.value?.message); f.retry()
        f.transport.fail(); runCurrent(); assertEquals("SSE stream failed", f.client.lastError.value?.message)
        f.close()
    }

    @Test fun `provider errors retry and close cancels a suspended provider`() = runTest {
        var suspended = false
        val f = Fixture(this) { if (!suspended) throw IOException("token") else awaitCancellation() }
        f.client.connect(); runCurrent(); assertEquals("token", f.client.lastError.value?.message)
        suspended = true; f.retry(); f.close()
        assertEquals(TransmitClient.State.Closed, f.client.state.value)
    }

    @Test fun `close cancels subscribe and unsubscribe and pending collectors`() = runTest {
        for (action in listOf("subscribe", "unsubscribe")) {
            val f = Fixture(this); f.start()
            f.transport.post = { if (it.url.encodedPath.endsWith(action)) awaitCancellation() }
            val consumer = backgroundScope.launch { f.client.messages("a").collect() }; runCurrent()
            if (action == "unsubscribe") { consumer.cancel(); runCurrent() }
            f.close(); runCurrent(); assertTrue(consumer.isCompleted)
        }
        val f = Fixture(this)
        val consumer = backgroundScope.launch(start = CoroutineStart.UNDISPATCHED) { f.client.messages("pending").collect() }
        f.close(); runCurrent(); assertTrue(consumer.isCompleted)
    }

    @Test fun `confirmation waits for successful POST and confirms resubscription after reconnect`() = runTest {
        val f = Fixture(this)
        val first = async { f.client.awaitSubscribed("room") }; runCurrent()
        assertTrue(f.transport.sources.isEmpty()) // A wait never creates a hidden consumer.
        backgroundScope.launch { f.client.messages("room").collect() }; runCurrent()
        val release = CompletableDeferred<Unit>()
        f.transport.post = { release.await() }
        assertFalse(first.isCompleted)
        f.transport.opened(); runCurrent()
        val duringPost = async { f.client.awaitSubscribed("room") }; runCurrent()
        assertFalse(first.isCompleted); assertFalse(duringPost.isCompleted)
        release.complete(Unit); runCurrent()
        first.await(); duringPost.await()
        val confirmed = async { f.client.awaitSubscribed("room") }; runCurrent(); confirmed.await()
        assertEquals(1, f.transport.posts.size)
        f.transport.end(); runCurrent()
        val again = async { f.client.awaitSubscribed("room") }; runCurrent()
        assertFalse(again.isCompleted)
        f.retry(); f.transport.opened(); runCurrent(); again.await()
        assertEquals(2, f.transport.posts.size)
        f.close()
    }

    @Test fun `confirmation registered during a failing POST receives that HTTP error`() = runTest {
        val f = Fixture(this); f.start()
        val release = CompletableDeferred<Unit>()
        val expected = HttpStatusException(403)
        f.transport.post = { release.await(); throw expected }
        val consumer = async { runCatching { f.client.messages("room").first() } }; runCurrent()
        val receipt = async { runCatching { f.client.awaitSubscribed("room") } }; runCurrent()
        assertFalse(receipt.isCompleted)
        release.complete(Unit); runCurrent()
        assertSame(expected, receipt.await().exceptionOrNull())
        assertSame(expected, consumer.await().exceptionOrNull())
        f.close()
    }

    @Test fun `cancelled waits do not unsubscribe and channel termination releases confirmations`() = runTest {
        val f = Fixture(this)
        val cancelled = async { f.client.awaitSubscribed("room") }
        val survivor = async { runCatching { f.client.awaitSubscribed("room") } }; runCurrent()
        cancelled.cancelAndJoin(); runCurrent()
        val consumer = backgroundScope.launch { f.client.messages("room").collect() }; runCurrent()
        consumer.cancelAndJoin(); runCurrent()
        assertIs<CancellationException>(survivor.await().exceptionOrNull())
        assertTrue(f.transport.posts.isEmpty())
        val explicit = async { runCatching { f.client.awaitSubscribed("other") } }; runCurrent()
        f.client.unsubscribe("other"); runCurrent()
        assertIs<CancellationException>(explicit.await().exceptionOrNull())
        val only = async { f.client.awaitSubscribed("cancel-only") }; runCurrent(); only.cancelAndJoin(); runCurrent()
        val closing = async { runCatching { f.client.awaitSubscribed("closing") } }; runCurrent()
        f.close(); runCurrent()
        assertIs<ClientClosedException>(closing.await().exceptionOrNull())
        assertFailsWith<ClientClosedException> { f.client.awaitSubscribed("closed") }
    }

    @Test fun `replacement after old collectors finish keeps its subscription confirmation`() = runTest {
        for (explicit in listOf(true, false)) {
            val f = Fixture(this)
            val immediate = UnconfinedTestDispatcher(testScheduler)
            val previous = backgroundScope.launch(immediate) { f.client.messages("room").collect() }
            runCurrent(); f.transport.opened(); runCurrent()
            lateinit var replacement: Job
            lateinit var confirmation: Deferred<Result<Unit>>
            previous.invokeOnCompletion {
                replacement = backgroundScope.launch(immediate) { f.client.messages("room").collect() }
                confirmation = backgroundScope.async(immediate) { runCatching { f.client.awaitSubscribed("room") } }
            }
            if (explicit) f.client.unsubscribe("room") else previous.cancel()
            runCurrent()
            assertEquals(Unit, confirmation.await().getOrThrow())
            assertTrue(replacement.isActive)
            assertEquals(listOf("subscribe", "unsubscribe", "subscribe"), f.transport.posts.map { it.url.pathSegments.last() })
            f.close()
        }
    }

    @Test fun `authentication exhaustion releases confirmations even without a consumer`() = runTest {
        val f = Fixture(this)
        val pending = async { runCatching { f.client.awaitSubscribed("future") } }; runCurrent()
        f.client.connect(); runCurrent()
        repeat(3) { f.transport.fail(401); runCurrent(); if (it < 2) f.retry() }
        assertEquals(401, (pending.await().exceptionOrNull() as HttpStatusException).statusCode)
        val afterFailure = async { runCatching { f.client.awaitSubscribed("future") } }; runCurrent()
        assertSame(f.client.lastError.value, afterFailure.await().exceptionOrNull())
        f.close()
    }

    @Test fun `lifecycle cancellation closes the client without explicit close and preserves parent ownership`() = runTest {
        for (phase in listOf("connected", "retry", "post")) {
            val owner = CoroutineScope(SupervisorJob() + StandardTestDispatcher(testScheduler))
            val f = Fixture(this, owner)
            val consumer = backgroundScope.launch { f.client.messages("room").collect() }; runCurrent()
            if (phase == "post") f.transport.post = { awaitCancellation() }
            f.transport.opened(); runCurrent()
            if (phase == "retry") { f.transport.end(); runCurrent() }
            val receipt = async { runCatching { f.client.awaitSubscribed("pending") } }; runCurrent()
            owner.cancel(); runCurrent(); f.client.awaitClosed()
            assertEquals(TransmitClient.State.Closed, f.client.state.value)
            assertTrue(f.transport.closed); assertTrue(f.transport.sources.single().cancelled)
            assertTrue(consumer.isCompleted)
            assertIs<ClientClosedException>(receipt.await().exceptionOrNull())
            assertTrue(owner.coroutineContext[Job]!!.children.none())
            advanceTimeBy(30_000); runCurrent(); assertEquals(1, f.transport.sources.size)
        }
        val owner = CoroutineScope(SupervisorJob() + StandardTestDispatcher(testScheduler))
        val f = Fixture(this, owner); f.close()
        assertTrue(owner.isActive)
        owner.cancel()
        val alreadyCancelled = Fixture(this, owner); runCurrent(); alreadyCancelled.client.awaitClosed()
        assertEquals(TransmitClient.State.Closed, alreadyCancelled.client.state.value)
    }

    @Test fun `subscribe 400 reopens once before succeeding or failing`() = runTest {
        val f = Fixture(this); f.start()
        var attempts = 0
        f.transport.post = {
            if (++attempts == 1) throw HttpStatusException(400)
        }
        val firstUid = f.client.uid
        val received = mutableListOf<JsonElement>()
        val consumer = backgroundScope.launch { f.client.messages("recover").collect { received += it } }
        val waiter = async { f.client.awaitSubscribed("recover") }
        runCurrent()
        assertEquals(2, f.transport.sources.size)
        assertNotEquals(firstUid, f.client.uid)
        assertFalse(waiter.isCompleted)
        f.transport.opened(); runCurrent()
        waiter.await()
        assertTrue(consumer.isActive)
        f.transport.event("{\"channel\":\"recover\",\"payload\":\"ok\"}"); runCurrent()
        assertEquals(listOf<JsonElement>(JsonPrimitive("ok")), received)
        consumer.cancelAndJoin(); runCurrent()

        f.transport.post = { throw HttpStatusException(400) }
        val failing = async { runCatching { f.client.messages("still-400").first() } }
        val failingWaiter = async { runCatching { f.client.awaitSubscribed("still-400") } }
        runCurrent()
        f.transport.opened(); runCurrent()
        assertEquals(400, (failing.await().exceptionOrNull() as HttpStatusException).statusCode)
        assertEquals(400, (failingWaiter.await().exceptionOrNull() as HttpStatusException).statusCode)
        f.close()
    }

    @Test fun `tokenProvider receives rejected token after 401 or 403 on stream and subscribe`() = runTest {
        val seen = mutableListOf<String?>()
        var next = "t1"
        val f = Fixture(this) { rejected ->
            seen += rejected
            next
        }
        f.client.connect(); runCurrent()
        assertEquals(listOf<String?>(null), seen)
        next = "t2"
        f.transport.fail(401); runCurrent(); f.retry()
        assertEquals(listOf(null, "t1"), seen)
        f.transport.fail(500); runCurrent(); f.retry()
        assertEquals(listOf(null, "t1", null), seen)
        f.transport.opened(); runCurrent()

        next = "t3"
        f.transport.post = { throw HttpStatusException(403) }
        val rejectedSub = async { runCatching { f.client.messages("secret").first() } }
        runCurrent()
        assertEquals(403, (rejectedSub.await().exceptionOrNull() as HttpStatusException).statusCode)
        f.transport.post = { }
        val okSub = backgroundScope.launch { f.client.messages("open").collect() }
        runCurrent()
        assertEquals(listOf(null, "t1", null, null, "t3"), seen)
        okSub.cancelAndJoin(); runCurrent()
        f.close()
    }

    @Test fun `retry policy validates parameters and applies exponential backoff and jitter`() = runTest {
        assertFailsWith<IllegalArgumentException> { RetryPolicy(initialDelayMillis = -1) }
        assertFailsWith<IllegalArgumentException> { RetryPolicy(initialDelayMillis = 100, maxDelayMillis = 50) }
        assertFailsWith<IllegalArgumentException> { RetryPolicy(multiplier = 0.5) }
        assertFailsWith<IllegalArgumentException> { RetryPolicy(multiplier = Double.POSITIVE_INFINITY) }
        assertFailsWith<IllegalArgumentException> { RetryPolicy(jitterRatio = -0.1) }
        assertFailsWith<IllegalArgumentException> { RetryPolicy(jitterRatio = 1.1) }

        val defaultDelays = (0..6).map { RetryPolicy.Default.delayMillis(it) }
        assertEquals(listOf(1000L, 2000L, 4000L, 8000L, 16000L, 30000L, 30000L), defaultDelays)

        val jittered = RetryPolicy(initialDelayMillis = 1_000, maxDelayMillis = 5_000, multiplier = 2.0, jitterRatio = 0.2)
        assertEquals(900L, jittered.delayMillis(0) { 0.5 })
        assertEquals(4_000L, jittered.delayMillis(10) { 1.0 })
        val sample = jittered.delayMillis(1)
        assertTrue(sample in 1_600L..2_000L)

        val waits = mutableListOf<Long>()
        val f = Fixture(this, retryPolicy = RetryPolicy(initialDelayMillis = 50, maxDelayMillis = 120, multiplier = 2.0))
        f.client.connect(); runCurrent()
        repeat(3) { f.transport.fail(500); runCurrent(); waits += f.waits.last(); f.retry() }
        assertEquals(listOf(50L, 100L, 120L), waits)
        f.close()
    }

    @Test fun `public test seam constructor exposes dispatcher retry policy and delay`() = runBlocking<Unit> {
        val server = okhttp3.mockwebserver.MockWebServer(); server.start()
        try {
            server.enqueue(okhttp3.mockwebserver.MockResponse().setResponseCode(401))
            server.enqueue(okhttp3.mockwebserver.MockResponse().setResponseCode(401))
            val firstWait = CompletableDeferred<Long>()
            val gate = CompletableDeferred<Unit>()
            val firstRejected = CompletableDeferred<String?>()
            val secondRejected = CompletableDeferred<String?>()
            val calls = java.util.concurrent.atomic.AtomicInteger(0)
            val policy = RetryPolicy(initialDelayMillis = 25, maxDelayMillis = 50, multiplier = 2.0)
            val custom = TransmitClient(
                baseUrl = server.url("/").toString(),
                dispatcher = Dispatchers.IO,
                retryPolicy = policy,
                waitForRetry = {
                    if (firstWait.complete(it)) gate.await()
                    else awaitCancellation()
                },
                tokenProvider = { rejected ->
                    when (calls.getAndIncrement()) {
                        0 -> { firstRejected.complete(rejected); "bad" }
                        else -> { secondRejected.complete(rejected); "good" }
                    }
                },
            )
            custom.connect()
            assertEquals(25L, withTimeout(5_000) { firstWait.await() })
            assertNull(withTimeout(5_000) { firstRejected.await() })
            gate.complete(Unit)
            assertEquals("bad", withTimeout(5_000) { secondRejected.await() })
            custom.close(); custom.awaitClosed()

            val defaultServer = okhttp3.mockwebserver.MockWebServer(); defaultServer.start()
            try {
                defaultServer.enqueue(okhttp3.mockwebserver.MockResponse().setResponseCode(401))
                defaultServer.enqueue(okhttp3.mockwebserver.MockResponse().setHeader("Content-Type", "text/event-stream").setBody(": ping\n\n"))
                val defaults = TransmitClient(baseUrl = defaultServer.url("/").toString(), dispatcher = Dispatchers.IO)
                try {
                    defaults.connect()
                    assertNotNull(defaultServer.takeRequest(5, java.util.concurrent.TimeUnit.SECONDS))
                    assertNotNull(defaultServer.takeRequest(5, java.util.concurrent.TimeUnit.SECONDS))
                } finally {
                    defaults.close(); defaults.awaitClosed()
                }
            } finally {
                defaultServer.shutdown()
            }
        } finally {
            server.shutdown()
        }
    }
}
