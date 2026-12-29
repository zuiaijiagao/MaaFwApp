package com.aliothmoon.maafw.privileged

import android.content.Context
import android.os.Process
import android.util.Log
import com.aliothmoon.maafw.MaaDispatchers
import com.aliothmoon.maafw.RemoteService
import com.aliothmoon.maafw.constant.AppPaths
import com.aliothmoon.maafw.domain.RemoteBackend
import com.aliothmoon.maafw.log.LogCatalog
import com.aliothmoon.maafw.log.NativeLogLib
import com.aliothmoon.maafw.remote.RemoteRuntimePaths
import com.aliothmoon.maafw.root.RootServiceBootstrapRegistry
import com.aliothmoon.maafw.root.userIdOf
import java.io.File
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.async
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.launch
import kotlinx.coroutines.withTimeoutOrNull
import timber.log.Timber
import kotlin.time.Duration.Companion.milliseconds

/**
 * binder 阻塞取消不掉：超时只是不再等，交给 [onStuck] 善后
 * 判卡在 [scope] 里进行，调用方中途取消也照样善后，此时结果交给 [onAbandoned]
 */
internal suspend fun <R, E : Throwable> awaitOrAbandon(
    scope: CoroutineScope,
    timeoutMs: Long,
    block: () -> R,
    onAbandoned: (E) -> Unit,
    onStuck: suspend () -> E,
): R {
    val pending = scope.async { block() }
    val verdict = scope.async {
        if (withTimeoutOrNull(timeoutMs.milliseconds) { pending.join() } == null) onStuck() else null
    }
    val stuck = try {
        verdict.await()
    } catch (e: CancellationException) {
        scope.launch { runCatching { verdict.await()?.let(onAbandoned) } }
        throw e
    }
    if (stuck != null) throw stuck
    return pending.await()
}

/**
 * 特权服务门面
 *
 * 对外 API 与上游单实例版完全一致（[bind] / [useService] / [connect] / [getInstance] …），
 * 只是不再自己握 binder：状态与连接都交给「当前虚拟屏」的 [SlotServiceConnection]。
 *
 * 这么改的好处是上游所有调用点一行不用动——什么都不开时，门面就是 0 号那一路，
 * 行为与改造前逐条相同；要开多路时，调用方用 [portFor] 拿指定屏的端口，
 * 各路互不影响。
 */
object RemoteServiceManager : PrivilegedServicePort {

    sealed class ServiceState {
        data object Disconnected : ServiceState()
        data object Connecting : ServiceState()
        data object Died : ServiceState()
        data class Connected(val service: RemoteService) : ServiceState()
        data class Error(val exception: Throwable) : ServiceState()
    }

    /** 虚拟屏登记处；[initializeConnectors] 之后才可用 */
    val slots: SlotServiceRegistry get() = SlotRegistryHolder.get()

    /** 特权服务未连上时兜底回捞启动日志用的上下文与后端 */
    @Volatile
    private var appContextRef: Context? = null

    @Volatile
    private var backendProviderRef: (() -> RemoteBackend)? = null

    @Volatile
    private var remoteLabFlagsProviderRef: (() -> Set<String>)? = null

    override val activeSlot: StateFlow<Int> get() = slots.activeSlot

    override val serviceState: StateFlow<PrivilegedServiceState> get() = active().serviceState

    override val currentBackend: RemoteBackend? get() = active().currentBackend

    fun initialize(
        context: Context,
        backendProvider: () -> RemoteBackend,
        autoConnect: AutoConnectGate,
        debugModeProvider: () -> Boolean = { false },
        remoteLabFlagsProvider: () -> Set<String> = { emptySet() },
    ) {
        appContextRef = context.applicationContext
        backendProviderRef = backendProvider
        remoteLabFlagsProviderRef = remoteLabFlagsProvider
        ServiceBootLogger.init()
        ShizukuManager.initSui(context.packageName)
        RemoteAccessCoordinator.initialize(backendProvider, autoConnect)
        initializeConnectors(context)
        // 提权进程是 shell 域，写不了 App 内部文件，日志环直接放外置 debug/logcat/remote
        val remoteLogDir = File(AppPaths.DEBUG_DIR, LogCatalog.REMOTE.dir)
        RootServiceBootstrapRegistry.setRemoteLogProvider {
            runCatching {
                val fds = LogCatalog.REMOTE.openAppend(remoteLogDir)
                RootServiceBootstrapRegistry.RemoteLogHandshake(
                    fds = fds,
                    maxSegmentBytes = LogCatalog.REMOTE.segmentBytes,
                    minPriority = if (debugModeProvider()) Log.VERBOSE else Log.WARN,
                    tzOffsetSec = NativeLogLib.currentTzOffsetSeconds(),
                )
            }.onFailure { Timber.w(it, "open remote log ring fds failed") }.getOrNull()
        }
        RootServiceBootstrapRegistry.setRemoteLogLevelProvider { if (debugModeProvider()) Log.VERBOSE else Log.WARN }
    }

    /** 连接器随每路端口自建，这里只保证登记处先于任何 bind 存在 */
    fun initializeConnectors(context: Context) {
        appContextRef = context.applicationContext
        SlotRegistryHolder.ensure(context)
    }

    /** 每槽连上时都把实验开关送达一次；送达失败不影响连接，后续 [LabRemoteSync] 会补 */
    internal fun pushLabFlags(service: RemoteService) {
        val provider = remoteLabFlagsProviderRef ?: return
        runCatching { service.setLabFlags(provider().toTypedArray()) }
            .onFailure { Timber.w(it, "handshake setLabFlags failed") }
    }

    /** 特权服务没连上时经当前后端的 spawner 读暂存目录里的日志尾部，刚崩完来导日志多半是这个状态 */
    fun readRuntimeLogTailsFallback(extraNames: List<String>, maxBytes: Int = 65_536): Map<String, String> = runCatching {
        val backend = backendProviderRef?.invoke() ?: return@runCatching emptyMap()
        val pkg = appContextRef?.packageName ?: return@runCatching emptyMap()
        val spawner = when (backend) {
            RemoteBackend.SHIZUKU -> ShizukuSpawner
            RemoteBackend.ROOT -> SuSpawner
        }
        val userId = userIdOf(Process.myUid())
        buildMap {
            for (name in listOf(RemoteRuntimePaths.launchLogName(backend)) + extraNames) {
                val file = RemoteRuntimePaths.bootLogFile(name, pkg, userId)
                spawner.readFileTail(file.path, maxBytes)?.let { put(name, it) }
            }
        }
    }.getOrDefault(emptyMap())

    private fun active(): PrivilegedServicePort = slots.activePort()

    /**
     * 取某块屏的端口，首次取会建连接器但不拉起进程
     *
     * 给出的是稳定句柄，收屏后再调用会拿到新连接，见 [SlotServiceHandle]。
     */
    fun portFor(slot: Int): SlotServiceHandle = slots.port(slot)

    /** 已建好的那一路；没有就返回 null，不顺便建连接器 */
    fun portOrNull(slot: Int): SlotServiceHandle? = slots.portOrNull(slot)

    /** 切换「当前虚拟屏」；只影响门面与界面，已连着的其它路不受影响 */
    fun switchActive(slot: Int) = slots.switchActive(slot)

    fun knownSlots(): List<Int> = slots.knownSlots()

    /** 收掉某块屏（解绑 + 清残留进程） */
    fun releaseSlot(slot: Int) = slots.release(slot)

    override fun bind(force: Boolean) {
        active().bind(force)
    }

    override fun unbind() {
        active().unbind()
    }

    override fun serviceOrNull(): RemoteService? = active().serviceOrNull()

    override suspend fun <R> useService(action: suspend (RemoteService) -> R): R = active().useService(action)

    override suspend fun connect(): ServiceConnectResult = active().connect()

    // 线程栈只进 service_bind_debug.log，不发 PI 作者的 Sentry。调用方走了就没人要这个结论，判卡时已经记过
    override suspend fun <R> callOrRestart(
        service: RemoteService,
        call: String,
        timeoutMs: Long,
        block: (RemoteService) -> R,
    ): R = active().callOrRestart(service, call, timeoutMs, block)

    suspend fun getInstance(timeoutMs: Long? = null): RemoteService = slots.activePort().getInstance(timeoutMs)

    /** 当前已连接的后端；未连接返回 null */
    fun connectedBackendOrNull(): RemoteBackend? = slots.activePort().connectedBackendOrNull()
}

/** 只在未授权时有意义：没在跑也就谈不上授权，两者分开报 */
internal fun RemoteAccessState.failureOf(backend: RemoteBackend): RemoteAccessFailure =
    if (isAvailable(backend)) RemoteAccessFailure.NOT_GRANTED else RemoteAccessFailure.UNAVAILABLE

internal fun RemoteServiceManager.ServiceState.toPrivilegedServiceState() = when (this) {
    is RemoteServiceManager.ServiceState.Connected -> PrivilegedServiceState.Connected
    RemoteServiceManager.ServiceState.Connecting -> PrivilegedServiceState.Connecting
    RemoteServiceManager.ServiceState.Died -> PrivilegedServiceState.Died
    RemoteServiceManager.ServiceState.Disconnected -> PrivilegedServiceState.Disconnected
    is RemoteServiceManager.ServiceState.Error -> PrivilegedServiceState.Error
}
