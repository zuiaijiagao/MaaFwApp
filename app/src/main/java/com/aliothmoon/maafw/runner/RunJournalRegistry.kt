package com.aliothmoon.maafw.runner

import java.util.concurrent.ConcurrentHashMap

/**
 * 虚拟屏号 → 这一路的运行日志记录器
 *
 * 保活服务要在某块屏自己的记录器里取状态句：原先读进程级那份（0 号），五号屏在跑通知里却是 0 号的进度。
 * 只存进程内引用，进程没了跟着没。
 */
object RunJournalRegistry {

    private val journals = ConcurrentHashMap<Int, RunLogRecorder>()

    fun register(slot: Int, recorder: RunLogRecorder) {
        journals[slot] = recorder
    }

    fun forSlot(slot: Int?): RunLogRecorder? = slot?.let { journals[it] }
}
