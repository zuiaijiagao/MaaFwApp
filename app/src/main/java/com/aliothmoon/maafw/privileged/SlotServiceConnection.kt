package com.aliothmoon.maafw.privileged

import android.content.Context
import android.os.IBinder
import android.os.SystemClock
import android.os.Process
import com.aliothmoon.maafw.MaaDispatchers
import com.aliothmoon.maafw.RemoteService
import com.aliothmoon.maafw.domain.RemoteBackend
import com.aliothmoon.maafw.root.RootServiceBootstrapRegistry
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.TimeoutCancellationException
import kotlinx.coroutines.async
import kotlinx.coroutines.cancel
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.delay
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.SharingStarted
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.flow.stateIn
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.withTimeoutOrNull
import timber.log.Timber
import java.util.concurrent.TimeoutException
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicReference
import kotlin.time.Duration.Companion.milliseconds

/**
 * 单个虚拟屏的特权服务连接
 *
 * 一个实例 = 一块屏：独占一个 binder、一份连接态、一份 linkToDeath 监听，
 * 以及一组按 [slot] 命名的连接器。多路并存时每路拉起的是独立进程
 * （`pkg:shizuku_service_1`、`pkg:shizuku_service_2` …），进程内状态天然隔离。
 *
 * 逻辑与上游单实例实现逐条一致（授权刷新、身份比对、调用判卡重启都保留），
 * 差别只在所有可变状态收进了实例内，不再共用一份全局状态。
 */
class SlotServiceConnection(
    val slot: Int,
    context: Context,
) : PrivilegedServicePort {

    // 纯兜底：连接器自带超时先行归因，此处按其最坏时长再放余量
    private val connectTimeoutGraceMs = 2_000L

    // 调用方默认等待须晚于兜底：先于连接器超时就只剩裸超时，launcher 日志尾部等根因全被截胡
    private val callerWaitMarginMs = 1_000L

    // 状态迁移（boundBackend / currentBinder / _state）统一在此锁内完成
    private val lock = Any()

    private val currentBinder = AtomicReference<IBinder>()
    private var currentDeathRecipient: BindingDeathRecipient? = null // guarded by lock
    private val _state = MutableStateFlow<RemoteServiceManager.ServiceState>(RemoteServiceManager.ServiceState.Disconnected)

    private val timeoutScope = CoroutineScope(MaaDispatchers.Default + SupervisorJob())

    // 卡住的调用挂在这，不拖住调用方
    private val callScope = CoroutineScope(MaaDispatchers.IO + SupervisorJob())
    private val connectAttempt = AtomicInteger(0)

    // 每路各建自己的连接器：进程名与日志文件都按 slot 分开
    private val connectors: Map<RemoteBackend, ProcessServiceConnectorBackend> = mapOf(
        RemoteBackend.SHIZUKU to ShizukuProcessServiceConnector(slot).apply { initialize(context) },
        RemoteBackend.ROOT to RootRemoteServiceConnector(slot).apply { initialize(context) },
    )

    @Volatile
    private var boundBackend: RemoteBackend? = null

    // 拉起进程时的身份（uid），guarded by lock
    private var boundIdentity: Int? = null

    // 起来就崩的计数：同一后端连续快速死亡到上限就不再自动重连，guarded by lock
    private var connectedAtMs = 0L
    private var quickDeaths = 0
    private var quickDeathBackend: RemoteBackend? = null

    /** 本类只服务一块屏，自己就是「当前路」 */
    override val activeSlot: StateFlow<Int> = MutableStateFlow(slot)

    override val serviceState: StateFlow<PrivilegedServiceState> = _state
        .map { it.toPrivilegedServiceState() }
        .stateIn(timeoutScope, SharingStarted.Eagerly, PrivilegedServiceState.Disconnected)

    override val currentBackend: RemoteBackend? get() = boundBackend

    // inner：object 里嵌套类可以直接调外部方法，改成普通类后必须持外部实例引用
    private inner class BindingDeathRecipient(val binder: IBinder) : IBinder.DeathRecipient {
        override fun binderDied() = onBinderDied(this)
    }

    private val connectorCallbacks = object : RemoteServiceConnectorBackend.Callbacks {
        override fun onConnected(backend: RemoteBackend, binder: IBinder) {
            // 先于 Connected 发布前把特权侧实验开关送达，避免首轮操作读到空集合
            RemoteServiceManager.pushLabFlags(RemoteService.Stub.asInterface(binder))
            val service: RemoteService
            synchronized(lock) {
                if (boundBackend != backend) {
                    ServiceBootLogger.event("CB_ON_CONNECTED_STALE", "slot=$slot backend=$backend bound=$boundBackend")
                    Timber.w("Ignoring stale %s connection (slot=%d)", backend, slot)
                    // 没人认领的进程不收就成了孤儿
                    runCatching { RemoteService.Stub.asInterface(binder).destroy() }
                    return
                }
                ServiceBootLogger.event("CB_ON_CONNECTED", "slot=$slot backend=$backend")
                clearCurrentBinderLocked()
                val recipient = BindingDeathRecipient(binder)
                try {
                    binder.linkToDeath(recipient, 0)
                } catch (e: Exception) {
                    ServiceBootLogger.event("CB_ON_CONNECTED_DEAD", "slot=$slot backend=$backend ${e.message}")
                    Timber.e(e, "RemoteService binder dead on arrival: %s (slot=%d)", backend, slot)
                    RootServiceBootstrapRegistry.closeHandshakeFdsForBinder(binder)
                    boundBackend = null
                    _state.value = RemoteServiceManager.ServiceState.Error(e)
                    return
                }
                currentBinder.set(binder)
                currentDeathRecipient = recipient
                service = RemoteService.Stub.asInterface(binder)
                _state.value = RemoteServiceManager.ServiceState.Connected(service)
                connectedAtMs = SystemClock.elapsedRealtime()
                ServiceBootLogger.event("BINDER_CONNECTED", "slot=$slot backend=$backend linkToDeath ok")
            }
            runCatching { service.heartbeat(Process.myPid()) }
                .onFailure { Timber.w(it, "heartbeat failed (slot=%d)", slot) }
            ServiceBootLogger.syncFromRemoteAsync(service)
        }

        override fun onDisconnected(backend: RemoteBackend) {
            synchronized(lock) {
                if (boundBackend != backend) {
                    return
                }
                ServiceBootLogger.event("CB_ON_DISCONNECTED", "slot=$slot backend=$backend")
                Timber.i("RemoteService disconnected: %s (slot=%d)", backend, slot)
                val wasConnected = _state.value is RemoteServiceManager.ServiceState.Connected
                clearCurrentBinderLocked()?.let { RootServiceBootstrapRegistry.closeHandshakeFdsForBinder(it) }
                boundBackend = null
                if (wasConnected) {
                    ServiceBootLogger.event("STATE_DIED", "slot=$slot")
                    _state.value = RemoteServiceManager.ServiceState.Died
                } else {
                    ServiceBootLogger.event("STATE_DISCONNECTED", "slot=$slot")
                    _state.value = RemoteServiceManager.ServiceState.Disconnected
                }
            }
        }

        override fun onError(backend: RemoteBackend, throwable: Throwable) {
            synchronized(lock) {
                if (boundBackend != backend) {
                    return
                }
                ServiceBootLogger.event(
                    "CB_ON_ERROR",
                    "slot=$slot backend=$backend ${throwable.javaClass.simpleName}: ${throwable.message}"
                )
                Timber.e(throwable, "RemoteService connection failed: %s (slot=%d)", backend, slot)
                clearCurrentBinderLocked()
                boundBackend = null
                _state.value = RemoteServiceManager.ServiceState.Error(throwable)
            }
        }
    }

    private fun onBinderDied(recipient: BindingDeathRecipient) {
        synchronized(lock) {
            if (currentBinder.get() !== recipient.binder) {
                ServiceBootLogger.event("BINDER_DIED_STALE", "slot=$slot")
                return
            }
            ServiceBootLogger.event("BINDER_DIED", "slot=$slot")
            Timber.w("RemoteService binder died (slot=%d)", slot)
            clearCurrentBinderLocked()
            RootServiceBootstrapRegistry.closeHandshakeFdsForBinder(recipient.binder)
            val diedBackend = boundBackend
            boundBackend = null
            noteDeathLocked(diedBackend)
            ServiceBootLogger.event("STATE_DIED", "slot=$slot")
            _state.value = RemoteServiceManager.ServiceState.Died
        }
    }

    /** 记录一次死亡：连着不到 [QUICK_DEATH_MS] 就死算「起来就崩」，连着计数 */
    private fun noteDeathLocked(backend: RemoteBackend?) {
        quickDeaths = if (SystemClock.elapsedRealtime() - connectedAtMs < QUICK_DEATH_MS) quickDeaths + 1 else 0
        quickDeathBackend = backend
    }

    /** 谁发起的连接，排查反复重连 */
    private fun bindCaller(): String = Throwable().stackTrace
        .firstOrNull {
            it.className.substringBefore('$') != RemoteServiceManager::class.java.name &&
                !it.className.startsWith("kotlin")
        }
        ?.let { "${it.className.substringAfterLast('.')}.${it.methodName}:${it.lineNumber}" }
        ?: "?"

    private fun clearCurrentBinderLocked(): IBinder? {
        val binder = currentBinder.getAndSet(null)
        val recipient = currentDeathRecipient
        currentDeathRecipient = null
        if (binder != null && recipient != null) {
            runCatching {
                binder.unlinkToDeath(recipient, 0)
            }.onFailure {
                Timber.w(it, "unlinkToDeath failed (slot=%d)", slot)
            }
        }
        return binder
    }

    override fun bind(force: Boolean) {
        val access = RemoteAccessCoordinator.refresh()
        val backend = access.configuredBackend
        synchronized(lock) {
            // 熔断只针对出事的那个后端，换了后端或手动重连重新计数
            if (force || backend != quickDeathBackend) {
                quickDeaths = 0
            } else if (quickDeaths >= MAX_QUICK_DEATHS) {
                ServiceBootLogger.event("BIND_REFUSED", "slot=$slot quickDeaths=$quickDeaths caller=${bindCaller()}")
                Timber.e(
                    "Elevated service died right after connecting %d times, auto reconnect stopped (slot=%d)",
                    quickDeaths,
                    slot,
                )
                _state.value = RemoteServiceManager.ServiceState.Error(
                    IllegalStateException(
                        "elevated service exited right after connecting $quickDeaths times in a row (slot=$slot)",
                    ),
                )
                return
            }
        }
        if (!access.isGranted(backend)) {
            val exception = RemoteAccessException(backend, access.failureOf(backend))
            ServiceBootLogger.event("BIND_DENIED", "slot=$slot backend=$backend ${exception.failure}")
            Timber.w(exception)
            synchronized(lock) {
                // 已起的进程不收掉就成了孤儿，之后的死亡还会回写状态
                unbindLocked()
                _state.value = RemoteServiceManager.ServiceState.Error(exception)
            }
            return
        }

        val identity = spawnIdentity(backend)
        val attempt: Int
        synchronized(lock) {
            if (_state.value is RemoteServiceManager.ServiceState.Connecting && boundBackend == backend) {
                ServiceBootLogger.event("BIND_SKIP", "slot=$slot already connecting backend=$backend")
                return
            }
            // Shizuku / su 重启不影响已经拉起的进程；授权一恢复就重绑会把在跑的那一轮打断。
            // 身份变了（adb 起的 Shizuku 换成 root 起的）才重起，旧进程的权限不对
            if (_state.value is RemoteServiceManager.ServiceState.Connected && boundBackend == backend &&
                currentBinder.get()?.isBinderAlive == true &&
                identity != null && identity == boundIdentity
            ) {
                ServiceBootLogger.event("BIND_SKIP", "slot=$slot already connected backend=$backend uid=$identity")
                Timber.i("Keep connected %s service (slot=%d uid=%d)", backend, slot, identity)
                return
            }

            if (boundBackend != null) {
                Timber.i("Unbinding old service before binding new one (slot=%d)", slot)
                unbindLocked()
            }

            boundBackend = backend
            boundIdentity = identity
            attempt = connectAttempt.incrementAndGet()
            ServiceBootLogger.event("BIND", "slot=$slot backend=$backend attempt=$attempt caller=${bindCaller()}")
            _state.value = RemoteServiceManager.ServiceState.Connecting
            ServiceBootLogger.event("CONNECTING", "slot=$slot backend=$backend attempt=$attempt")
            connectors.getValue(backend).connect(connectorCallbacks)
        }
        startConnectTimeout(attempt, backend)
    }

    private fun spawnIdentity(backend: RemoteBackend): Int? = when (backend) {
        RemoteBackend.SHIZUKU -> ShizukuManager.serverUid()
        RemoteBackend.ROOT -> 0
    }

    private fun startConnectTimeout(attempt: Int, backend: RemoteBackend) {
        val timeoutMs = fallbackTimeoutMs(backend)
        timeoutScope.launch {
            delay(timeoutMs)
            synchronized(lock) {
                if (connectAttempt.get() != attempt ||
                    _state.value !is RemoteServiceManager.ServiceState.Connecting ||
                    boundBackend != backend
                ) {
                    return@launch
                }
                ServiceBootLogger.event(
                    "CONNECT_TIMEOUT",
                    "slot=$slot still CONNECTING after ${timeoutMs}ms (backend=$backend attempt=$attempt) — service process likely failed to start or did not return binder, see service_boot_debug.log"
                )
                runCatching {
                    connectors.getValue(backend).disconnect(currentBinder.get())
                }.onFailure {
                    Timber.w(it, "disconnect after connect timeout failed (slot=%d)", slot)
                }
                clearCurrentBinderLocked()
                boundBackend = null
                _state.value = RemoteServiceManager.ServiceState.Error(
                    TimeoutException("connect timeout after ${timeoutMs}ms (slot=$slot backend=$backend)")
                )
            }
        }
    }

    private fun fallbackTimeoutMs(backend: RemoteBackend): Long =
        connectors.getValue(backend).worstCaseConnectMs + connectTimeoutGraceMs

    /** [timeoutMs] 为 null 时按当前后端推算默认等待 */
    private fun defaultWaitMs(backend: RemoteBackend): Long =
        fallbackTimeoutMs(backend) + callerWaitMarginMs

    private fun unbindLocked() {
        val backend = boundBackend ?: return
        connectors.getValue(backend).disconnect(currentBinder.get())
        clearCurrentBinderLocked()
        boundBackend = null
    }

    override fun unbind() {
        synchronized(lock) {
            if (_state.value == RemoteServiceManager.ServiceState.Disconnected && boundBackend == null) {
                return
            }
            unbindLocked()
            // 主动解绑不覆盖待消费的 Died 信号
            if (_state.value != RemoteServiceManager.ServiceState.Died) {
                ServiceBootLogger.event("STATE_DISCONNECTED", "slot=$slot")
                _state.value = RemoteServiceManager.ServiceState.Disconnected
            }
        }
    }

    private fun unbindIf(binder: IBinder) {
        synchronized(lock) {
            if (currentBinder.get() !== binder) return
            unbind()
        }
    }

    // 线程栈只进 service_boot_debug.log，不发 PI 作者的 Sentry。调用方走了就没人要这个结论，判卡时已经记过
    override suspend fun <R> callOrRestart(
        service: RemoteService,
        call: String,
        timeoutMs: Long,
        block: (RemoteService) -> R,
    ): R = awaitOrAbandon<R, RemoteCallStuckException>(callScope, timeoutMs, { block(service) }, onAbandoned = {}) {
        val dump = withTimeoutOrNull(DUMP_TIMEOUT_MS.milliseconds) {
            callScope.async { runCatching { service.dumpThreads() }.getOrNull() }.await()
        }
        ServiceBootLogger.event("CALL_STUCK", "slot=$slot call=$call after ${timeoutMs}ms" + dump?.let { "\n$it" }.orEmpty())
        Timber.e("Remote call %s stuck for %dms (slot=%d), restarting privileged process", call, timeoutMs, slot)
        unbindIf(service.asBinder())
        RemoteCallStuckException(call, dump)
    }

    suspend fun getInstance(timeoutMs: Long? = null): RemoteService {
        serviceOrNull()?.let { return it }

        bind()
        val waitMs =
            timeoutMs ?: defaultWaitMs(boundBackend ?: RemoteAccessCoordinator.configuredBackend())
        return try {
            withTimeout(waitMs) {
                // 连接中进程就死了会落到 Disconnected，不能干等到超时
                _state.first { it !is RemoteServiceManager.ServiceState.Connecting }
                    .let { currentState ->
                        when (currentState) {
                            is RemoteServiceManager.ServiceState.Connected -> currentState.service
                            is RemoteServiceManager.ServiceState.Error -> throw currentState.exception
                            else -> throw IllegalStateException(
                                "elevated service exited while connecting: $currentState (slot=$slot)",
                            )
                        }
                    }
            }
        } catch (e: TimeoutCancellationException) {
            ServiceBootLogger.event("GET_INSTANCE_TIMEOUT", "slot=$slot after ${waitMs}ms state=${_state.value}")
            throw e
        }
    }

    override fun serviceOrNull(): RemoteService? {
        val current = _state.value
        return if (current is RemoteServiceManager.ServiceState.Connected) current.service else null
    }

    /** 当前已连接的后端；未连接返回 null */
    fun connectedBackendOrNull(): RemoteBackend? =
        if (_state.value is RemoteServiceManager.ServiceState.Connected) boundBackend else null

    // 整体切到 IO：授权刷新与 getInstance 里的 bind 都是同步 binder 调用，调用方忘了切就是 ANR
    override suspend fun <R> useService(action: suspend (RemoteService) -> R): R = withContext(MaaDispatchers.IO) {
        ensureAccess()?.let { throw RemoteAccessException(it.backend, it.failure) }
        val service = getInstance()
        action(service)
    }

    override suspend fun connect(): ServiceConnectResult = withContext(MaaDispatchers.IO) { connectOnIo() }

    private suspend fun connectOnIo(): ServiceConnectResult {
        ensureAccess()?.let { return it }
        val backend = boundBackend ?: RemoteAccessCoordinator.configuredBackend()
        return try {
            getInstance()
            ServiceConnectResult.Connected
        } catch (e: TimeoutCancellationException) {
            currentCoroutineContext().ensureActive()
            ServiceConnectResult.Failed(backend, e)
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            ServiceConnectResult.Failed(backend, e)
        }
    }

    /** 未授权先请求一次；就绪返回 null，并把绑定切到当前后端 */
    private suspend fun ensureAccess(): ServiceConnectResult.NotReady? {
        // 已连着当前后端就直接用：Shizuku / su 停了，它拉起的进程照样活着，停止与新一轮都还能走
        if (serviceOrNull() != null && boundBackend == RemoteAccessCoordinator.configuredBackend()) return null

        var accessState = RemoteAccessCoordinator.refresh()
        var backend = accessState.configuredBackend
        if (!accessState.isGranted(backend)) {
            val granted = RemoteAccessCoordinator.request(backend)
            accessState = RemoteAccessCoordinator.refresh()
            backend = accessState.configuredBackend
            if (!granted || !accessState.isGranted(backend)) {
                return ServiceConnectResult.NotReady(backend, accessState.failureOf(backend))
            }
        }

        if (boundBackend != null && boundBackend != backend) {
            Timber.i("Rebinding remote service from %s to %s (slot=%d)", boundBackend, backend, slot)
            unbind()
        }
        return null
    }

    /**
     * 释放这一路：解绑、清掉残留进程，再停掉判卡协程
     *
     * 进程侧的虚拟屏、游戏与采集线程随进程退出一起消失，不需要在这里逐个收
     */
    fun release() {
        runCatching { unbind() }
            .onFailure { Timber.w(it, "release unbind failed (slot=%d)", slot) }
        runCatching { timeoutScope.cancel() }
        runCatching { callScope.cancel() }
    }

    private companion object {
        const val DUMP_TIMEOUT_MS = 3_000L

        /** 连上后这么快就死算「起来就崩」，连续 [MAX_QUICK_DEATHS] 次停止自动重连 */
        const val QUICK_DEATH_MS = 10_000L
        const val MAX_QUICK_DEATHS = 3
    }
}
