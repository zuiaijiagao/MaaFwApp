package com.aliothmoon.maafw.service

import android.app.Notification
import android.app.NotificationChannel
import android.app.NotificationManager
import android.app.PendingIntent
import android.app.Service
import android.content.Context
import android.content.Intent
import android.os.IBinder
import android.os.SystemClock
import android.service.notification.StatusBarNotification
import androidx.core.app.NotificationCompat
import com.aliothmoon.maafw.MainActivity
import com.aliothmoon.maafw.di.AppCoroutineScope
import com.aliothmoon.maafw.R
import com.aliothmoon.maafw.notification.RunProgressSnapshots
import com.aliothmoon.maafw.notification.live.LiveBackend
import com.aliothmoon.maafw.notification.live.LiveCapabilityProbe
import com.aliothmoon.maafw.notification.live.RunNotificationContent
import com.aliothmoon.maafw.notification.live.RunNotificationFactory
import com.aliothmoon.maafw.notification.live.XmsfNetworkGate
import com.aliothmoon.maafw.notification.stringRes
import com.aliothmoon.maafw.privileged.RemoteServiceManager
import com.aliothmoon.maafw.runner.FocusChannel
import com.aliothmoon.maafw.runner.FocusDispatcher
import com.aliothmoon.maafw.runner.RunBusyRegistry
import com.aliothmoon.maafw.runner.RunJournalRegistry
import com.aliothmoon.maafw.runner.RunLogRecorder
import com.aliothmoon.maafw.runner.RunnerPhase
import com.aliothmoon.maafw.runner.RunnerPort
import com.aliothmoon.maafw.runner.RunnerState
import com.aliothmoon.maafw.runner.focusPlainText
import com.aliothmoon.maafw.runner.isBusy
import com.aliothmoon.maafw.settings.AppSettingsManager
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.flow.collectLatest
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.SharingStarted
import kotlinx.coroutines.flow.combine
import kotlinx.coroutines.flow.distinctUntilChanged
import kotlinx.coroutines.flow.flatMapLatest
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.stateIn
import kotlinx.coroutines.launch
import org.koin.android.ext.android.inject
import org.koin.core.qualifier.named
import timber.log.Timber

/**
 * 执行期间把 app 进程钉成前台
 *
 * 不是为了显示进度——是为了活着：app 进程一死，特权进程的看门狗随即自杀并释放虚拟屏，
 * 表现成「任务跑一半自己停了」。实测 MIUI 的 ProcessManager 会对 Adj=905 的空进程
 * 直接 force-stop（`SwipeUpClean: force-stop <pkg> Adj=905`），前台服务是唯一挡得住的一层
 *
 * 同一条通知顺带当运行通知：进度来自 [RunnerState]，状态句来自 [RunLogRecorder.liveUpdateStatus]，
 * 按用户选的展示方式（超级岛 / 实时更新 / 标准通知栏）由 [RunNotificationFactory] 拼。
 * 超级岛要先经 [XmsfNetworkGate] 断开小米推送的联网再发，拿到闸门前按标准通知栏发，免得被云端鉴权撤岛
 *
 * 只提供 [start] 不提供外部 stop：`startForegroundService` 之后若 `stopService` 抢在
 * onCreate 之前到达，系统会因 startForeground 未调用直接杀进程。终态退出由本服务自己
 * 观察 [RunnerPort.state] 完成
 */
class RunForegroundService : Service() {

    private val runnerPort: RunnerPort by inject()
    private val focusDispatcher: FocusDispatcher by inject()
    private val recorder: RunLogRecorder by inject()
    private val appSettings: AppSettingsManager by inject()
    private val liveProbe: LiveCapabilityProbe by inject()
    private val notificationFactory: RunNotificationFactory by inject()
    private val xmsfGate: XmsfNetworkGate by inject()
    private val appScope: CoroutineScope by inject(named<AppCoroutineScope>())

    private val serviceScope = CoroutineScope(SupervisorJob() + Dispatchers.Main)
    private var observeJob: Job? = null

    /**
     * 通知与保活看的那一路状态
     *
     * 0 号在跑就发它；0 号没跑而别的屏在跑（多开时），发最小编号那块在跑的。
     * 直接盯 0 号的话，只开第二块屏时这边一进来就看到「不忙」，立刻把自己停掉，
     * 后台那块屏就没有前台保护了
     */
    private val effectiveState: kotlinx.coroutines.flow.StateFlow<RunnerState> =
        combine(runnerPort.state, RunBusyRegistry.allStates) { own, others ->
            if (own.phase.isBusy) {
                own
            } else {
                others.filterValues { it.phase.isBusy }.minByOrNull { it.key }?.value ?: own
            }
        }.stateIn(serviceScope, SharingStarted.Eagerly, RunnerState())

    /**
     * 通知正文的进度句跟「正在跑的那块屏」走
     *
     * 每块屏各有一份记录器，原先读进程级那份（0 号），五号屏在跑却显示 0 号的进度。
     * 屏号一并带出：常驻通知只有一条，多开时正文要写明是几号屏。
     */
    private data class BusyStatus(val slot: Int?, val text: String?)

    @OptIn(ExperimentalCoroutinesApi::class)
    private val effectiveStatus: kotlinx.coroutines.flow.Flow<BusyStatus> =
        combine(runnerPort.state, RunBusyRegistry.allStates, appSettings.multiInstanceEnabled) { own, others, multi ->
            val slot = if (own.phase.isBusy) {
                // 门面在跑＝单开的进程级通道；多开时门面恒空闲，走下面那支
                0
            } else {
                // 只认真实屏号：进程级用哨兵键 -1 登记，不能拿来取记录器
                others.entries
                    .filter { it.key >= 0 && it.value.phase.isBusy }
                    .minByOrNull { it.key }?.key ?: 0
            }
            // 只有多开才有按屏记录器；关掉多开后 session 还留着，但那份是上一轮的，读会停在旧任务
            val source = if (multi) RunJournalRegistry.forSlot(slot) ?: recorder else recorder
            // 多开才写屏号：单开加个「虚拟屏一」前缀没意义
            (slot.takeIf { multi } to source)
        }.distinctUntilChanged().flatMapLatest { (slot, source) ->
            source.liveUpdateStatus.map { BusyStatus(slot, it) }
        }

    /** 通知刷新节流的上次落点；MaaFramework 的进度回调能一秒来好几条 */
    private var lastUpdateAt = 0L

    /** 上次真发出去的正文，与阶段一起挡掉没变化的重发 */
    private var lastNotifiedStatus: BusyStatus? = null

    private var focusChannelReady = false
    private var focusNotificationSeq = 0

    /** startForeground 被系统拒绝后本实例已 stopSelf，排队中的 start 不再重试 */
    private var foregroundDenied = false

    /** 超级岛：断网闸门是否已拿到；拿到之前按标准通知栏发 */
    private val islandReady = MutableStateFlow(false)
    private var islandGateJob: Job? = null

    /** 超级岛：本轮是否已浮出过一次，之后的刷新不再浮 */
    private var islandFloated = false
    private var lastStartId: Int = 0

    override fun onBind(intent: Intent?): IBinder? = null

    override fun onCreate() {
        super.onCreate()
        serviceActive = true
        notificationFactory.ensureChannels()
        // 必须先 startForeground 再判终态：慢一步就是 ForegroundServiceDidNotStartInTimeException
        // 这里同步读：effectiveState 的 first emit 要等调度，构造完立刻读还是初值 Idle
        val initial = busySnapshot()
        val terminal = !initial.phase.isBusy
        if (!startAsForeground(buildNotification(initial, recorder.liveUpdateStatus.value, forcePlain = terminal))) return
        if (!shouldKeepAlive(initial)) {
            stopNow()
            return
        }
        observe()
    }

    /** 0 号在跑就取 0 号，否则取编号最小的在跑的一路；都没在跑返回 0 号的当前态 */
    private fun busySnapshot(): RunnerState = runnerPort.state.value.let { own ->
        if (own.phase.isBusy) own else RunBusyRegistry.activeBusy() ?: own
    }

    /**
     * 还该不该留在前台
     *
     * 不止「有任务在跑」：屏里有游戏，停下后用户还要手动操作，撤了保活后台的屏会被系统回收。
     */
    private fun shouldKeepAlive(state: RunnerState): Boolean =
        state.phase.isBusy || screenPresence()

    private fun screenPresence(): Boolean =
        runCatching { RemoteServiceManager.slots.connectedSlots().isNotEmpty() }.getOrDefault(false)

    /**
     * 屏有没有：屏被收掉后忙态流不再变化，得靠这条轮询把服务放下来
     *
     * 只在服务活着时转（有屏才轮询）。
     */
    private fun screenPresenceFlow(): kotlinx.coroutines.flow.Flow<Boolean> = flow {
        while (true) {
            emit(screenPresence())
            delay(SCREEN_FOLLOW_UP_MS)
        }
    }.distinctUntilChanged()

    override fun onStartCommand(intent: Intent?, flags: Int, startId: Int): Int {
        lastStartId = startId
        if (foregroundDenied) return START_NOT_STICKY
        // 系统可能只走 onStartCommand；FGS 提升要在这里再保一次，哪怕是终态/残余认领也不能省掉 startForeground
        val snapshot = busySnapshot()
        val terminal = !snapshot.phase.isBusy
        if (!startAsForeground(buildNotification(snapshot, recorder.liveUpdateStatus.value, forcePlain = terminal))) {
            return START_NOT_STICKY
        }
        if (!shouldKeepAlive(snapshot)) {
            stopNow()
        } else {
            observe()
        }
        return START_NOT_STICKY
    }

    override fun onDestroy() {
        // 先停协程再撤通知与还闸门，免得撤完又发一条
        serviceActive = false
        observeJob = null
        serviceScope.cancel()
        clearProgressNotification()
        releaseIslandGate()
        super.onDestroy()
    }

    private fun observe() {
        if (observeJob?.isActive == true) return
        observeJob = serviceScope.launch {
            launch { observeProgress() }
            launch { observeFocusNotifications() }
        }
    }

    private suspend fun observeProgress() {
        var lastPostedPhase: RunnerPhase? = null
        var idlePosted = false
        // 展示方式、样式、闸门也算输入：设置一改或闸门拿到就立刻重发一帧
        // combine 最多五个流，先把「状态 + 正文」并成一个
        combine(
            combine(effectiveState, effectiveStatus) { state, status -> state to status },
            screenPresenceFlow(),
            appSettings.liveBackend,
            islandReady,
            notificationFactory.styleChanges,
        ) { stateStatus, presence, _, _, _ ->
            Triple(stateStatus.first, stateStatus.second, presence)
        }
            .collectLatest { (state, status, presence) ->
            if (!state.phase.isBusy && !presence) {
                lastPostedPhase = null
                stopNow()
                return@collectLatest
            }
            if (!state.phase.isBusy) {
                // 屏留着但任务停了：发一帧「就绪」，之后不再按帧刷
                lastPostedPhase = null
                if (!idlePosted) {
                    idlePosted = true
                    notify(buildNotification(state, status.text ?: getString(R.string.notification_screen_idle), status.slot))
                }
                return@collectLatest
            }
            idlePosted = false
            val now = SystemClock.elapsedRealtime()
            val wait = MIN_UPDATE_INTERVAL_MS - (now - lastUpdateAt)
            if (wait > 0 && state.phase == lastPostedPhase) delay(wait)
            if (!effectiveState.value.phase.isBusy && !screenPresence()) {
                lastPostedPhase = null
                stopNow()
                return@collectLatest
            }
            // 阶段和正文都没变就不重发：屏在时 presence 每两秒跳一次，否则通知栏一直闪
            if (state.phase == lastPostedPhase && status == lastNotifiedStatus) return@collectLatest
            lastUpdateAt = SystemClock.elapsedRealtime()
            lastPostedPhase = state.phase
            lastNotifiedStatus = status
            notify(buildNotification(state, status.text, status.slot))
            }
            }

    /**
     * PI 声明 `display: notification` 的模板消息走系统通知
     *
     * 接在这里而不是 UI 层：那一档的用意就是「应用在后台时也收得到」，
     * 而 SessionEffect 要 Activity 在场才消费得掉。本服务在整轮执行期都活着，正好覆盖
     *
     * 收的是 [FocusDispatcher] 补完之后的正文，不是原始事件——`$key`、文件路径、
     * `{name}` 这些形态得先补完，否则推给用户的是没处理过的模板
     *
     * 通知正文是纯文本面，Markdown 与 HTML 记号要先剥掉
     */
    private suspend fun observeFocusNotifications() {
        focusDispatcher.resolved.collect { focus ->
            if (FocusChannel.Notification !in focus.channels) return@collect
            // 只有一张图的模板剥完记号什么都不剩，不发空通知
            val text = focusPlainText(focus.content).ifEmpty { return@collect }
            ensureFocusChannel()
            val notification = NotificationCompat.Builder(this, FOCUS_CHANNEL_ID)
                .setSmallIcon(R.drawable.ic_notification)
                .setContentTitle(getString(R.string.notification_focus_title))
                .setContentText(text)
                // 模板正文可以很长，折叠成一行就没意义了
                .setStyle(NotificationCompat.BigTextStyle().bigText(text))
                .setContentIntent(contentIntent())
                .setAutoCancel(true)
                .setCategory(NotificationCompat.CATEGORY_STATUS)
                .build()
            // 逐条独立 id：这些是各自成立的消息，后一条不该顶掉前一条
            runCatching { notificationManager.notify(nextFocusNotificationId(), notification) }
                .onFailure { Timber.w(it, "Failed to post focus notification") }
        }
    }

    /** 用完才建：不带 notification 模板的 PI 不该在系统设置里多出一个空频道 */
    private fun ensureFocusChannel() {
        if (focusChannelReady) return
        val channel = NotificationChannel(
            FOCUS_CHANNEL_ID,
            getString(R.string.notification_channel_focus),
            // 与常驻通知相反，这一档是 PI 作者明确要求推给用户的，得出声
            NotificationManager.IMPORTANCE_DEFAULT,
        ).apply { description = getString(R.string.notification_channel_focus_desc) }
        notificationManager.createNotificationChannel(channel)
        focusChannelReady = true
    }

    private fun nextFocusNotificationId(): Int =
        FOCUS_NOTIFICATION_ID_BASE + (focusNotificationSeq++ % FOCUS_NOTIFICATION_ID_SLOTS)

    private fun stopNow() {
        observeJob?.cancel()
        observeJob = null
        clearProgressNotification()
        releaseIslandGate()
        if (lastStartId > 0) stopSelfResult(lastStartId) else stopSelf()
    }

    private fun clearProgressNotification() {
        stopForeground(STOP_FOREGROUND_REMOVE)
        runCatching { notificationManager.cancel(NOTIFICATION_ID) }
            .onFailure { Timber.w(it, "Failed to cancel run notification") }
    }

    /**
     * 这一帧实际用哪种方式发：选的是超级岛但闸门还没拿到，先按标准通知栏发并去拿闸门；
     * 中途换走了超级岛就把闸门还掉
     */
    private fun effectiveBackend(): LiveBackend {
        val backend = liveProbe.snapshot().backend
        if (backend != LiveBackend.HYPER_ISLAND) {
            releaseIslandGate()
            return backend
        }
        if (islandReady.value) return backend
        if (islandGateJob == null) {
            // 闸门要跑特权进程里的 shell，不能占主线程
            islandGateJob = serviceScope.launch(Dispatchers.IO) {
                xmsfGate.acquire()
                islandReady.value = true
            }
        }
        return LiveBackend.PLAIN
    }

    /**
     * 还闸门；拿闸门的协程还在路上就等它拿完，否则晚到的 acquire 会让 xmsf 一直断着
     *
     * 等待用应用级作用域，服务作用域此刻可能正在取消。
     */
    private fun releaseIslandGate() {
        val job = islandGateJob ?: return
        islandGateJob = null
        islandReady.value = false
        islandFloated = false
        appScope.launch(Dispatchers.IO) {
            job.join()
            xmsfGate.release()
        }
    }

    /** 被拒时停服务，onDestroy 撤掉已发出的进度通知；任务本身仍在提权进程继续 */
    private fun startAsForeground(notification: Notification): Boolean {
        try {
            SpecialUseFgsGate.startForeground(this, NOTIFICATION_ID, notification)
            return true
        } catch (e: RuntimeException) {
            // 预检放行但系统仍拒：appop 为 FOREGROUND 抛 SecurityException，12+ 后台重建抛
            // ForegroundServiceStartNotAllowedException（IllegalStateException）。AOSP 抛出前已清 fgRequired，
            // stopSelf 不会触发 ForegroundServiceDidNotStartInTimeException
            Timber.w(e, "RunForegroundService: startForeground denied, run without FGS")
            foregroundDenied = true
            stopSelf()
            return false
        }
    }

    /**
     * [slot] 非空时正文带上屏号：常驻通知只有一条，多开时不写清是哪块屏就对不上号
     */
    private fun buildNotification(
        state: RunnerState,
        statusText: String?,
        slot: Int? = null,
        forcePlain: Boolean = false,
    ): Notification {
        val snapshot = RunProgressSnapshots.from(state.phase, state.activeExecution, statusText)
        val content = RunNotificationContent(
            title = getString(snapshot.title.stringRes),
            text = if (slot != null) {
                getString(R.string.notification_run_status_with_screen, slot + 1, snapshot.contentText)
            } else {
                snapshot.contentText
            },
            progressLabel = snapshot.shortCriticalText,
            taskLabel = snapshot.taskLabel,
            statusLine = snapshot.statusLine,
            progress = snapshot.progress,
            indeterminate = snapshot.indeterminate,
            barColor = snapshot.barColor,
        )
        // 终态或认领残留时只发普通通知：不碰 xmsfGate 也不浮超级岛
        val backend = if (forcePlain) LiveBackend.PLAIN else effectiveBackend()
        val firstFloat = backend == LiveBackend.HYPER_ISLAND && !islandFloated
        if (firstFloat) islandFloated = true
        return notificationFactory.build(content, backend, NOTIFICATION_ID, firstFloat)
    }

    /** 通知权限被拒时 notify/cancel 会抛 SecurityException，不能让它掀翻 FGS 主线程 */
    private fun notify(notification: Notification) {
        runCatching { notificationManager.notify(NOTIFICATION_ID, notification) }
            .onFailure { Timber.w(it, "Failed to update run notification") }
    }

    private val notificationManager: NotificationManager
        get() = getSystemService(NOTIFICATION_SERVICE) as NotificationManager

    private fun contentIntent(): PendingIntent {
        val intent = Intent(this, MainActivity::class.java).apply {
            flags = Intent.FLAG_ACTIVITY_NEW_TASK or Intent.FLAG_ACTIVITY_CLEAR_TOP
        }
        return PendingIntent.getActivity(
            this,
            0,
            intent,
            PendingIntent.FLAG_IMMUTABLE or PendingIntent.FLAG_UPDATE_CURRENT,
        )
    }

    companion object {

        /** 屏还在、任务不在时，隔多久查一次屏是否已被收掉 */
        private const val SCREEN_FOLLOW_UP_MS = 2_000L
        internal const val NOTIFICATION_ID = 1001
        private const val MIN_UPDATE_INTERVAL_MS = 1_000L

        private const val FOCUS_CHANNEL_ID = "run_focus"

        /** 与 [NOTIFICATION_ID] 隔开一段，循环取用；一轮里堆几十条通知本身就是 PI 配错了 */
        private const val FOCUS_NOTIFICATION_ID_BASE = 1100
        private const val FOCUS_NOTIFICATION_ID_SLOTS = 20

        @Volatile
        private var serviceActive = false

        private fun reclaimAction(context: Context): String =
            "${context.packageName}.action.RECLAIM_ORPHAN_FGS"

        internal fun hasOrphanForegroundNotification(
            notifications: Array<StatusBarNotification>?,
        ): Boolean = notifications.orEmpty().any { sbn ->
            sbn.id == NOTIFICATION_ID &&
                (sbn.notification.flags and Notification.FLAG_FOREGROUND_SERVICE) != 0
        }

        /** App 撤不掉带 FGS 标记的残留进度通知，只能在空闲回前台时 startForeground 认领后再撤 */
        fun reclaimOrphanForegroundIfNeeded(context: Context, phase: RunnerPhase) {
            if (phase.isBusy || serviceActive || SpecialUseFgsGate.isDenied(context)) return
            val manager = context.getSystemService(NOTIFICATION_SERVICE) as? NotificationManager ?: return
            val hasOrphan = runCatching {
                hasOrphanForegroundNotification(manager.activeNotifications)
            }.getOrDefault(false)
            if (!hasOrphan) return
            Timber.w("RunForegroundService: orphan FGS progress notification detected, reclaiming")
            val intent = Intent(context, RunForegroundService::class.java).setAction(reclaimAction(context))
            runCatching { context.startForegroundService(intent) }
                .onFailure { Timber.w(it, "RunForegroundService: orphan FGS reclaim start failed") }
        }

        fun start(context: Context) {
            if (SpecialUseFgsGate.isDenied(context)) {
                Timber.w("RunForegroundService: specialUse appop denied, skip FGS start")
                return
            }
            runCatching {
                context.startForegroundService(Intent(context, RunForegroundService::class.java))
            }.onFailure { Timber.w(it, "Failed to start foreground service") }
        }
    }
}
