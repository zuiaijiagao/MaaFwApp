package com.aliothmoon.maafw.config

import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.combine
import kotlinx.coroutines.flow.distinctUntilChanged
import kotlinx.coroutines.flow.flatMapLatest
import kotlinx.coroutines.flow.map

/**
 * 所有虚拟屏上现存的运行配置 id
 *
 * 配置跟屏走：播种到子屏时换了新 id，规则绑的那份只留在建它的屏上。
 * 所以判断「配置还在不在」得看全部屏，只看当前屏一切屏就误报。
 */
@OptIn(ExperimentalCoroutinesApi::class)
class SlotConfigurationIds(
    private val slotListStore: SlotListStore,
    private val configurationStore: MultiSlotUserConfigurationStore,
) {

    val present: Flow<Set<String>> = slotListStore.slots
        .flatMapLatest { slots ->
            combine(
                slots.map { slot ->
                    configurationStore.dataForSlot(slot).map { config ->
                        config.configurations.mapTo(HashSet()) { it.id.value }
                    }
                },
            ) { sets -> sets.fold(HashSet<String>()) { acc, one -> acc.apply { addAll(one) } } }
        }
        .distinctUntilChanged()
}
