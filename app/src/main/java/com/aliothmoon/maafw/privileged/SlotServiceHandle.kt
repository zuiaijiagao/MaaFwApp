package com.aliothmoon.maafw.privileged

import com.aliothmoon.maafw.MaaDispatchers
import com.aliothmoon.maafw.RemoteService
import com.aliothmoon.maafw.domain.RemoteBackend
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.SharingStarted
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.flatMapLatest
import kotlinx.coroutines.flow.flowOf
import kotlinx.coroutines.flow.stateIn

/**
 * 一块虚拟屏的稳定端口
 *
 * [SlotServiceConnection] 只代表「这一次连接」，收掉即作废；而运行件、预览、看门狗要跨轮次活着，
 * 攥着旧连接就再也连不上。所以外面只碰这个句柄：里面连接被收就置空，下次调用现造一个，
 * 连接态、帧率这类订阅也跟着换源。
 */
@OptIn(ExperimentalCoroutinesApi::class)
class SlotServiceHandle(
    val slot: Int,
    private val createConnection: () -> SlotServiceConnection,
) : PrivilegedServicePort {

    private val current = MutableStateFlow<SlotServiceConnection?>(null)

    private val scope = CoroutineScope(MaaDispatchers.Default + SupervisorJob())

    /** 只服务一块屏，自己就是当前路 */
    override val activeSlot: StateFlow<Int> = MutableStateFlow(slot).asStateFlow()

    /** 连接一换就重新订阅：旧连接的流是死的，跟着它界面会停在上一轮读数 */
    override val serviceState: StateFlow<PrivilegedServiceState> = current
        .flatMapLatest { it?.serviceState ?: flowOf(PrivilegedServiceState.Disconnected) }
        .stateIn(scope, SharingStarted.Eagerly, PrivilegedServiceState.Disconnected)

    /** 现用连接；没有就按需造一个（只建连接器，不拉起进程） */
    fun connection(): SlotServiceConnection {
        current.value?.let { return it }
        return synchronized(this) {
            current.value ?: createConnection().also {
                warmed = true
                current.value = it
            }
        }
    }

    /** 是否预热过；收掉后不再自动重建，见 [warmUp] */
    private var warmed = false

    /**
     * 只为让连接器先就位，界面马上要渲染这块屏
     *
     * 只在「从没建过」时生效：收屏后再经门面读服务态不能把连接偷偷造回来，真用要走 [connection]。
     */
    fun warmUp(): SlotServiceHandle {
        if (!warmed) {
            synchronized(this) {
                if (!warmed) {
                    warmed = true
                    current.value = createConnection()
                }
            }
        }
        return this
    }

    /** 连接还在不在；收掉后为 false */
    fun hasConnection(): Boolean = current.value != null

    /** 收掉这次连接；句柄保留，下次调用拿到新造的连接 */
    fun releaseConnection() {
        val released = synchronized(this) {
            current.value.also { current.value = null }
        }
        released?.release()
    }

    override fun bind(force: Boolean) = connection().bind(force)

    override fun unbind() {
        current.value?.unbind()
    }

    override val currentBackend: RemoteBackend? get() = current.value?.currentBackend

    override fun serviceOrNull(): RemoteService? = current.value?.serviceOrNull()

    override suspend fun <R> useService(action: suspend (RemoteService) -> R): R = connection().useService(action)

    override suspend fun connect(): ServiceConnectResult = connection().connect()

    override suspend fun <R> callOrRestart(
        service: RemoteService,
        call: String,
        timeoutMs: Long,
        block: (RemoteService) -> R,
    ): R = connection().callOrRestart(service, call, timeoutMs, block)

    suspend fun getInstance(timeoutMs: Long? = null): RemoteService = connection().getInstance(timeoutMs)

    fun connectedBackendOrNull(): RemoteBackend? = connection().connectedBackendOrNull()
}
