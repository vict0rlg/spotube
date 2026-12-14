/*
 * Copyright (C) 2026 Kingkor Roy Tirtho and Spotube Contributors
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License as published by
 * the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU Affero General Public License for more details.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with this program.  If not, see <https://www.gnu.org/licenses/>.
 */

package org.spotube.spotube.core.server

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.IO
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.collectLatest
import kotlinx.coroutines.flow.combine
import kotlinx.coroutines.flow.distinctUntilChanged
import kotlinx.coroutines.launch
import org.koin.core.component.KoinComponent
import org.spotube.spotube.core.audioplayer.AudioPlayerInterface
import org.spotube.spotube.core.audioplayer.AudioPlayerQueue
import org.spotube.spotube.core.audioplayer.LoopState
import org.spotube.spotube.core.audioplayer.QueueEntry
import org.spotube.spotube.core.di.injectLogger
import org.spotube.spotube.core.lyrics.LyricsCacheRepository
import kotlin.time.Duration.Companion.milliseconds

/**
 * Pre-resolves stream URLs for the next upcoming tracks in the queue so track transitions
 * and skips don't wait on plugin/YouTube resolution at the moment playback switches.
 */
class StreamPrefetchService(
    private val audioPlayer: AudioPlayerInterface,
    private val audioPlayerQueue: AudioPlayerQueue,
    private val streamingUrlRepository: StreamingUrlRepository,
    private val lyricsCacheRepository: LyricsCacheRepository,
    private val scope: CoroutineScope = CoroutineScope(SupervisorJob() + Dispatchers.IO),
) : KoinComponent {
    private val logger by injectLogger<StreamPrefetchService>()

    init {
        scope.launch {
            combine(
                audioPlayerQueue.queueFlow,
                audioPlayerQueue.currentQueueEntryFlow,
                audioPlayer.loopStateFlow,
            ) { queue, current, loop ->
                val currentStreaming = current as? QueueEntry.StreamingTrack
                currentStreaming to upcomingStreamingTracks(queue, current, loop)
            }
                .distinctUntilChanged { old, new ->
                    old.first?.track?.id == new.first?.track?.id &&
                        old.second.map { it.track.id } == new.second.map { it.track.id }
                }
                .collectLatest { (currentStreaming, upcoming) ->
                    if (currentStreaming == null && upcoming.isEmpty()) return@collectLatest
                    delay(PREFETCH_DEBOUNCE)
                    if (currentStreaming != null) {
                        scope.launch {
                            lyricsCacheRepository.prefetchLyrics(currentStreaming.track)
                        }
                    }
                    for (entry in upcoming) {
                        scope.launch {
                            lyricsCacheRepository.prefetchLyrics(entry.track)
                        }
                        try {
                            streamingUrlRepository.resolveStreamInfo(entry.track)
                        } catch (e: CancellationException) {
                            throw e
                        } catch (e: Throwable) {
                            logger.d { "Stream prefetch failed for ${entry.track.id}: ${e.message}" }
                        }
                    }
                }
        }
    }

    private fun upcomingStreamingTracks(
        queue: List<QueueEntry>,
        current: QueueEntry?,
        loop: LoopState,
    ): List<QueueEntry.StreamingTrack> {
        if (queue.isEmpty() || current == null || loop == LoopState.ONE) return emptyList()
        val currentIndex = queue.indexOfFirst { entry ->
            when {
                entry is QueueEntry.StreamingTrack && current is QueueEntry.StreamingTrack ->
                    entry.track.id == current.track.id
                else -> entry.url == current.url
            }
        }
        if (currentIndex < 0) return emptyList()

        val result = mutableListOf<QueueEntry.StreamingTrack>()
        for (offset in 1..PREFETCH_LOOKAHEAD) {
            val targetIndex = currentIndex + offset
            val resolvedIndex = when {
                targetIndex < queue.size -> targetIndex
                loop == LoopState.ALL && queue.size > 1 -> targetIndex % queue.size
                else -> break
            }
            val entry = queue.getOrNull(resolvedIndex)
            if (entry is QueueEntry.StreamingTrack && entry.track.id != (current as? QueueEntry.StreamingTrack)?.track?.id) {
                if (result.none { it.track.id == entry.track.id }) {
                    result.add(entry)
                }
            }
        }
        return result
    }

    private companion object {
        val PREFETCH_DEBOUNCE = 500.milliseconds
        const val PREFETCH_LOOKAHEAD = 2
    }
}
