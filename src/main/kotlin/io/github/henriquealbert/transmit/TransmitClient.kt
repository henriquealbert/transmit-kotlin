package io.github.henriquealbert.transmit

import java.io.IOException
import java.util.UUID
import kotlin.math.pow
import kotlin.random.Random
import kotlinx.coroutines.*
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.flow.*
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.decodeFromJsonElement
import okhttp3.OkHttpClient
import okhttp3.Response
import okhttp3.sse.EventSource
import okhttp3.sse.EventSourceListener

/** Controls exponential backoff delays between reconnection attempts. */
data class RetryPolicy(
    val initialDelayMillis: Long = 1_000L,
    val maxDelayMillis: Long = 30_000L,
    val multiplier: Double = 2.0,
    val jitterRatio: Double = 0.0,
) {
    init {
        require(initialDelayMillis >= 0L) { "initialDelayMillis must be non-negative" }
        require(maxDelayMillis >= initialDelayMillis) { "maxDelayMillis must be >= initialDelayMillis" }
        require(multiplier >= 1.0 && multiplier.isFinite()) { "multiplier must be finite and >= 1.0" }
        require(jitterRatio in 0.0..1.0) { "jitterRatio must be in 0.0..1.0" }
    }

    internal fun delayMillis(attempt: Int, random: () -> Double = { Random.nextDouble() }): Long {
        val base = (initialDelayMillis * multiplier.pow(attempt)).coerceAtMost(maxDelayMillis.toDouble()).toLong()
        if (jitterRatio == 0.0) return base
        val factor = 1.0 - jitterRatio * random()
        return (base * factor).toLong().coerceIn(0L, maxDelayMillis)
    }

    companion object {
        val Default = RetryPolicy()
    }
}

/** AdonisJS Transmit client. Retain while collecting messages and explicitly [close] its owner. */
class TransmitClient internal constructor(
    private val requests: Requests,
    private val transport: Transport,
    dispatcher: CoroutineDispatcher,
    lifecycleScope: CoroutineScope? = null,
    private val retryPolicy: RetryPolicy = RetryPolicy.Default,
    private val waitForRetry: suspend (Long) -> Unit,
) : AutoCloseable {
    constructor(
        baseUrl: String,
        tokenQueryParameter: String? = null,
        client: OkHttpClient? = null,
        tokenProvider: suspend () -> String? = { null },
    ) : this(
        requests = Requests(baseUrl, tokenQueryParameter) { tokenProvider() },
        transport = OkHttpTransport(client),
        dispatcher = Dispatchers.IO,
        lifecycleScope = null,
        retryPolicy = RetryPolicy.Default,
        waitForRetry = { delay(it) },
    )

    /** Binds cleanup to an owner's cancellation while retaining an independently closeable client. */
    constructor(
        baseUrl: String,
        lifecycleScope: CoroutineScope,
        tokenQueryParameter: String? = null,
        client: OkHttpClient? = null,
        tokenProvider: suspend () -> String? = { null },
    ) : this(
        requests = Requests(baseUrl, tokenQueryParameter) { tokenProvider() },
        transport = OkHttpTransport(client),
        dispatcher = Dispatchers.IO,
        lifecycleScope = lifecycleScope,
        retryPolicy = RetryPolicy.Default,
        waitForRetry = { delay(it) },
    )

    /** Exposes dispatcher, retry policy, retry-delay seam, and rejection-aware token provider. */
    constructor(
        baseUrl: String,
        dispatcher: CoroutineDispatcher,
        retryPolicy: RetryPolicy = RetryPolicy.Default,
        waitForRetry: suspend (Long) -> Unit = { delay(it) },
        lifecycleScope: CoroutineScope? = null,
        tokenQueryParameter: String? = null,
        client: OkHttpClient? = null,
        tokenProvider: suspend (rejectedToken: String?) -> String? = { null },
    ) : this(
        requests = Requests(baseUrl, tokenQueryParameter, tokenProvider),
        transport = OkHttpTransport(client),
        dispatcher = dispatcher,
        lifecycleScope = lifecycleScope,
        retryPolicy = retryPolicy,
        waitForRetry = waitForRetry,
    )

    enum class State { Idle, Connecting, Connected, Reconnecting, AuthenticationFailed, Closed }

    /** Identifies the current SSE stream; replaced on reconnect or authentication refresh. */
    @Volatile
    var uid: String = UUID.randomUUID().toString()
        private set
    private val mutableState = MutableStateFlow(State.Idle)
    val state: StateFlow<State> = mutableState.asStateFlow()
    private val mutableError = MutableStateFlow<Throwable?>(null)
    val lastError: StateFlow<Throwable?> = mutableError.asStateFlow()
    private val job = SupervisorJob(lifecycleScope?.let { requireNotNull(it.coroutineContext[Job]) { "lifecycleScope must contain a Job" } })
    private val scope = CoroutineScope(job + dispatcher)
    private val commands = Channel<suspend () -> Unit>(Channel.UNLIMITED)
    private val channels = mutableMapOf<String, MutableMap<UUID, Channel<JsonElement>>>()
    private val subscribed = mutableSetOf<String>()
    private val subscribe400Retried = mutableSetOf<String>()
    // Registered before enqueueing so an in-flight POST can settle its waiters immediately.
    private val subscriptionWaiters = mutableMapOf<String, MutableSet<CompletableDeferred<Unit>>>()
    private var source: EventSource? = null
    private var retry: Job? = null
    private var generation = 0L
    private var retryAttempt = 0
    private var authenticationFailures = 0
    private var rejectedToken: String? = null
    private val worker = scope.launch(start = CoroutineStart.UNDISPATCHED) {
        try {
            for (command in commands) command()
        } finally {
            transition(State.Closed)
            rejectWaiters(ClientClosedException())
            source?.cancel()
            for (channel in channels.keys.toList()) finish(channel)
            commands.cancel()
            transport.close()
        }
    }

    /** Schedules opening without subscribing; observe [state] for readiness. */
    fun connect() { commands.trySend { start() } }

    /** A cold flow: every collector is independent; collectors of a channel share one server subscription. */
    fun messages(channel: String): Flow<JsonElement> = flow {
        if (state.value == State.Closed) throw ClientClosedException()
        val id = UUID.randomUUID()
        val sink = Channel<JsonElement>(Channel.UNLIMITED)
        val completion = job.invokeOnCompletion { sink.close() }
        commands.trySend {
            if (state.value == State.AuthenticationFailed) sink.close(lastError.value)
            else {
                channels.getOrPut(channel) { mutableMapOf() }[id] = sink
                if (state.value == State.Connected) reconcile(channel)
                start()
            }
        }
        try { for (payload in sink) emit(payload) }
        finally {
            completion.dispose()
            sink.cancel()
            val endingWaiters = synchronized(subscriptionWaiters) { subscriptionWaiters[channel]?.toList().orEmpty() }
            commands.trySend {
                channels[channel]?.remove(id)
                if (channels[channel]?.isEmpty() == true) {
                    channels.remove(channel)
                    subscribe400Retried.remove(channel)
                    for (receipt in endingWaiters) receipt.completeExceptionally(CancellationException("Subscription ended: $channel"))
                    reconcile(channel)
                }
            }
        }
    }

    inline fun <reified T> messages(channel: String, json: Json = Json): Flow<T> =
        messages(channel).map { json.decodeFromJsonElement<T>(it) }

    /** Waits for a successful subscribe POST on this connection; never creates a consumer itself. */
    suspend fun awaitSubscribed(channel: String) {
        if (state.value == State.Closed) throw ClientClosedException()
        val receipt = CompletableDeferred<Unit>()
        val completion = job.invokeOnCompletion { receipt.completeExceptionally(ClientClosedException()) }
        synchronized(subscriptionWaiters) { subscriptionWaiters.getOrPut(channel) { mutableSetOf() }.add(receipt) }
        commands.trySend {
            if (state.value == State.AuthenticationFailed) receipt.completeExceptionally(requireNotNull(lastError.value))
            else if (channel in subscribed) receipt.complete(Unit)
        }
        try { receipt.await() }
        finally {
            completion.dispose()
            synchronized(subscriptionWaiters) {
                subscriptionWaiters[channel]?.let {
                    it.remove(receipt)
                    if (it.isEmpty()) subscriptionWaiters.remove(channel)
                }
            }
        }
    }

    /** Ends all consumers of a channel. Cancelling one collector only removes that collector. */
    fun unsubscribe(channel: String) { commands.trySend { finish(channel); reconcile(channel) } }

    /** Reopens with the provider's latest credentials. Register new collectors after AuthenticationFailed. */
    fun refreshAuthentication() {
        commands.trySend {
            if (state.value == State.AuthenticationFailed) {
                authenticationFailures = 0
                transition(State.Idle)
                mutableError.value = null
            }
            disconnect()
            start()
        }
    }

    /** Permanent, idempotent cancellation. Never shuts down a caller-supplied OkHttpClient. */
    override fun close() {
        mutableState.value = State.Closed
        scope.cancel()
    }

    /** Waits for cancelled requests, consumers, and the owned controller to settle. */
    suspend fun awaitClosed() { worker.join(); job.join() }

    private fun transition(next: State) {
        mutableState.update { current -> if (current == State.Closed) current else next }
    }

    private suspend fun start() {
        if (source != null || retry != null || state.value == State.AuthenticationFailed) return
        transition(if (state.value == State.Idle) State.Connecting else State.Reconnecting)
        val epoch = ++generation
        val rejected = rejectedToken
        rejectedToken = null
        try {
            val (request, usedToken) = requests.create("events", uid, rejectedToken = rejected)
            source = transport.open(request, object : EventSourceListener() {
                override fun onOpen(eventSource: EventSource, response: Response) { enqueue(epoch) {
                    authenticationFailures = 0
                    retryAttempt = 0
                    rejectedToken = null
                    mutableError.value = null
                    transition(State.Connected)
                    for (channel in channels.keys.toList()) reconcile(channel)
                } }
                override fun onEvent(eventSource: EventSource, id: String?, type: String?, data: String) { enqueue(epoch) {
                    val event = parseEnvelope(data)
                    if (event != null) {
                        for (sink in channels[event.first].orEmpty().values) sink.trySend(event.second)
                    }
                } }
                override fun onClosed(eventSource: EventSource) { enqueue(epoch) { scheduleRetry() } }
                override fun onFailure(eventSource: EventSource, t: Throwable?, response: Response?) { enqueue(epoch) {
                    val error = if (response != null && !response.isSuccessful) HttpStatusException(response.code)
                        else t ?: IOException("SSE stream failed")
                    failed(error, usedToken)
                } }
            })
        } catch (error: Exception) {
            if (error is CancellationException) throw error
            failed(error)
        }
    }

    private fun enqueue(epoch: Long, action: suspend () -> Unit) {
        commands.trySend { if (epoch == generation) action() }
    }

    private fun failed(error: Throwable, usedToken: String? = null) {
        mutableError.value = error
        val authError = error is HttpStatusException && (error.statusCode == 401 || error.statusCode == 403)
        if (authError) rejectedToken = usedToken
        authenticationFailures = if (authError) authenticationFailures + 1 else 0
        if (authenticationFailures >= 3) {
            disconnect()
            transition(State.AuthenticationFailed)
            for (channel in channels.keys.toList()) finish(channel, error)
            rejectWaiters(error)
        } else scheduleRetry()
    }

    private fun disconnect() {
        generation++
        source?.cancel()
        source = null
        // Old server-side close handlers can run after the replacement stream opens.
        // Reusing their UID lets that cleanup delete the new stream's subscription mapping.
        uid = UUID.randomUUID().toString()
        retry?.cancel()
        retry = null
        subscribed.clear()
    }

    private fun scheduleRetry() {
        disconnect()
        transition(State.Reconnecting)
        val wait = retryPolicy.delayMillis(retryAttempt++)
        retry = scope.launch {
            waitForRetry(wait)
            commands.send { retry = null; start() }
        }
    }

    private suspend fun reconcile(channel: String) {
        if (state.value != State.Connected) return
        if (channel in channels && channel !in subscribed) {
            var usedToken: String? = null
            try {
                val (request, token) = requests.create("subscribe", uid, channel, rejectedToken = rejectedToken)
                usedToken = token
                rejectedToken = null
                transport.send(request)
                subscribe400Retried.remove(channel)
                subscribed.add(channel)
                finishWaiters(channel)
            } catch (error: Exception) {
                if (error is CancellationException) throw error
                if (error is HttpStatusException) {
                    if (error.statusCode == 401 || error.statusCode == 403) rejectedToken = usedToken
                    if (error.statusCode == 400 && subscribe400Retried.add(channel)) {
                        disconnect()
                        start()
                    } else finish(channel, error)
                } else {
                    mutableError.value = error
                }
            }
        } else if (channel !in channels && subscribed.remove(channel)) {
            subscribe400Retried.remove(channel)
            try { transport.send(requests.create("unsubscribe", uid, channel).first) }
            catch (error: Exception) { if (error is CancellationException) throw error }
        }
    }

    private fun finishWaiters(channel: String, error: Throwable? = null) {
        val receipts = synchronized(subscriptionWaiters) { subscriptionWaiters.remove(channel) }
        receipts?.forEach { if (error == null) it.complete(Unit) else it.completeExceptionally(error) }
    }

    private fun rejectWaiters(error: Throwable) {
        val pending = synchronized(subscriptionWaiters) { subscriptionWaiters.keys.toList() }
        for (channel in pending) finishWaiters(channel, error)
    }

    private fun finish(channel: String, error: Throwable? = null) {
        subscribe400Retried.remove(channel)
        val consumers = channels.remove(channel)?.values
        // Ending a collector can immediately start a replacement and register a new waiter.
        finishWaiters(channel, error ?: CancellationException("Subscription ended: $channel"))
        consumers?.forEach { it.close(error) }
    }
}
