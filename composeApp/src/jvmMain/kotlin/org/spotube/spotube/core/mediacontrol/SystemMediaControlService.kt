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

package org.spotube.spotube.core.mediacontrol

import dev.nucleusframework.media.control.MediaControlEvent
import dev.nucleusframework.media.control.MediaControlService
import dev.nucleusframework.media.control.MediaMetadata
import dev.nucleusframework.media.control.MediaPlaybackState
import dev.nucleusframework.media.control.MediaPlaybackStatus
import io.ktor.client.request.get
import io.ktor.client.statement.readRawBytes
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.flow.combine
import kotlinx.coroutines.flow.distinctUntilChanged
import kotlinx.coroutines.launch
import org.koin.core.component.KoinComponent
import org.spotube.spotube.core.audioplayer.AudioPlayerInterface
import org.spotube.spotube.core.audioplayer.MediaItem
import org.spotube.spotube.core.audioplayer.PlayerState
import org.spotube.spotube.core.di.injectLogger
import org.spotube.spotube.core.network.HttpClientFactory
import org.spotube.spotube.core.paths.Paths
import java.io.File
import java.security.MessageDigest
import kotlin.math.abs
import kotlin.time.Duration.Companion.milliseconds

/**
 * Publishes now-playing metadata and playback state to the OS media center
 * (MPRIS on Linux, Now Playing on macOS, SMTC on Windows) and forwards media
 * key commands back into the [AudioPlayerInterface].
 *
 * Events from the OS are delivered on the Swing EDT; playback commands are
 * dispatched onto [scope] so they reach the player's suspend API.
 */
class SystemMediaControlService(
    private val audioPlayer: AudioPlayerInterface,
    private val paths: Paths,
    private val httpClientFactory: HttpClientFactory,
) : KoinComponent, AutoCloseable {

    private val logger by injectLogger<SystemMediaControlService>()

    private val scope = CoroutineScope(Dispatchers.Default + SupervisorJob())

    private val enabled: Boolean = MediaControlService.isAvailable()

    private val coverCacheDir: File by lazy {
        File(paths.getApplicationCacheDirPath(), "smtc_covers").apply { mkdirs() }
    }

    private var onRaise: (() -> Unit)? = null
    private var onQuit: (() -> Unit)? = null
    private var skipJob: Job? = null
    private var coverJob: Job? = null

    init {
        if (enabled) {
            MediaControlService.configure()
            MediaControlService.attach(::onMediaControlEvent)
            observePlayer()
        } else {
            logger.i { "System media control backend unavailable; skipping integration" }
        }
    }

    fun setCallbacks(onRaise: () -> Unit, onQuit: () -> Unit) {
        this.onRaise = onRaise
        this.onQuit = onQuit
    }

    private fun onMediaControlEvent(event: MediaControlEvent) {
        when (event) {
            MediaControlEvent.Play -> scope.launch { audioPlayer.play() }
            MediaControlEvent.Pause -> scope.launch { audioPlayer.pause() }
            MediaControlEvent.Toggle -> scope.launch {
                if (audioPlayer.playerStateFlow.value == PlayerState.PLAYING) {
                    audioPlayer.pause()
                } else {
                    audioPlayer.play()
                }
            }
            MediaControlEvent.Next -> {
                skipJob?.cancel()
                skipJob = scope.launch { audioPlayer.skipToNext() }
            }
            MediaControlEvent.Previous -> {
                skipJob?.cancel()
                skipJob = scope.launch { audioPlayer.skipToPrevious() }
            }
            MediaControlEvent.Stop -> scope.launch { audioPlayer.stop() }
            is MediaControlEvent.SeekBy -> scope.launch {
                audioPlayer.seekTo(audioPlayer.positionFlow.value + event.offsetMs.milliseconds)
            }
            is MediaControlEvent.SetPosition -> scope.launch {
                audioPlayer.seekTo(event.positionMs.milliseconds)
            }
            is MediaControlEvent.SetVolume -> scope.launch {
                audioPlayer.setVolume(event.volume.toFloat())
            }
            MediaControlEvent.Raise -> onRaise?.invoke()
            MediaControlEvent.Quit -> onQuit?.invoke()
            is MediaControlEvent.OpenUri -> Unit
        }
    }

    private fun observePlayer() {
        scope.launch {
            combine(
                audioPlayer.currentMediaItemFlow,
                audioPlayer.durationFlow,
            ) { item, duration -> item to duration }
                .distinctUntilChanged()
                .collect { (item, duration) ->
                    coverJob?.cancel()
                    if (item == null) {
                        MediaControlService.setMetadata(
                            MediaMetadata(
                                title = "",
                                artist = "",
                                album = "",
                                coverUrl = null,
                                duration = 0L,
                            ),
                        )
                        MediaControlService.setPlaybackState(
                            MediaPlaybackState(
                                status = MediaPlaybackStatus.STOPPED,
                                positionMs = 0L,
                            ),
                        )
                        return@collect
                    }

                    val durationMs = duration.inWholeMilliseconds.takeIf { it > 0L }
                        ?: item.duration.inWholeMilliseconds

                    val localBytes = item.coverBytes
                    if (localBytes != null) {
                        val file = coverFileFor("local:${item.url}:${item.title}:${item.artist}", "jpg")
                        MediaControlService.setMetadata(
                            item.toMediaMetadata(
                                durationMs = durationMs,
                                coverUrl = if (file.exists() && file.length() > 0L) file.toURI().toString() else null,
                            ),
                        )
                        if (!file.exists() || file.length() == 0L) {
                            coverJob = scope.launch(Dispatchers.IO) {
                                runCatching {
                                    file.writeBytes(localBytes)
                                    pruneCoverCache()
                                    if (audioPlayer.currentMediaItemFlow.value == item) {
                                        MediaControlService.setMetadata(
                                            item.toMediaMetadata(
                                                durationMs = durationMs,
                                                coverUrl = file.toURI().toString(),
                                            ),
                                        )
                                    }
                                }.onFailure { e ->
                                    logger.w(e) { "Failed to write local SMTC cover" }
                                }
                            }
                        }
                    } else if (item.coverURL.isNotBlank()) {
                        val cachedFile = coverFileFor(item.coverURL, "img")
                        val hasCached = cachedFile.exists() && cachedFile.length() > 0L
                        MediaControlService.setMetadata(
                            item.toMediaMetadata(
                                durationMs = durationMs,
                                coverUrl = if (hasCached) cachedFile.toURI().toString() else item.coverURL,
                            ),
                        )
                        if (!hasCached) {
                            coverJob = scope.launch(Dispatchers.IO) {
                                runCatching {
                                    val bytes = httpClientFactory.default.get(item.coverURL).readRawBytes()
                                    if (bytes.isNotEmpty()) {
                                        cachedFile.writeBytes(bytes)
                                        pruneCoverCache()
                                        if (audioPlayer.currentMediaItemFlow.value == item) {
                                            MediaControlService.setMetadata(
                                                item.toMediaMetadata(
                                                    durationMs = durationMs,
                                                    coverUrl = cachedFile.toURI().toString(),
                                                ),
                                            )
                                        }
                                    }
                                }.onFailure { e ->
                                    logger.w(e) { "Failed to cache SMTC cover from ${item.coverURL}" }
                                }
                            }
                        }
                    } else {
                        MediaControlService.setMetadata(item.toMediaMetadata(durationMs = durationMs, coverUrl = null))
                    }
                }
        }

        scope.launch {
            var lastStableStatus = MediaPlaybackStatus.STOPPED
            var lastSentStatus: MediaPlaybackStatus? = null
            var lastSentPositionMs = 0L
            var lastSentWallMs = 0L

            combine(
                audioPlayer.playerStateFlow,
                audioPlayer.positionFlow,
            ) { state, position -> state to position }
                .collect { (state, position) ->
                    val status = when (state) {
                        PlayerState.PLAYING -> MediaPlaybackStatus.PLAYING.also { lastStableStatus = it }
                        PlayerState.PAUSED -> MediaPlaybackStatus.PAUSED.also { lastStableStatus = it }
                        PlayerState.BUFFERING, PlayerState.READY ->
                            if (lastStableStatus == MediaPlaybackStatus.STOPPED) {
                                MediaPlaybackStatus.PAUSED
                            } else {
                                lastStableStatus
                            }
                        PlayerState.IDLE, PlayerState.COMPLETED ->
                            MediaPlaybackStatus.STOPPED.also { lastStableStatus = it }
                    }

                    val posMs = position.inWholeMilliseconds
                    val nowMs = System.currentTimeMillis()
                    val expectedPosMs = if (lastSentStatus == MediaPlaybackStatus.PLAYING) {
                        lastSentPositionMs + (nowMs - lastSentWallMs)
                    } else {
                        lastSentPositionMs
                    }

                    val statusChanged = status != lastSentStatus
                    val seekDetected = abs(posMs - expectedPosMs) > SEEK_THRESHOLD_MS
                    val heartbeatDue = status == MediaPlaybackStatus.PLAYING &&
                        (nowMs - lastSentWallMs) >= HEARTBEAT_INTERVAL_MS

                    if (statusChanged || seekDetected || heartbeatDue) {
                        MediaControlService.setPlaybackState(
                            MediaPlaybackState(
                                status = status,
                                positionMs = posMs,
                            ),
                        )
                        lastSentStatus = status
                        lastSentPositionMs = posMs
                        lastSentWallMs = nowMs
                    }
                }
        }

        scope.launch {
            audioPlayer.volumeFlow.collect { volume ->
                MediaControlService.setVolume(volume.toDouble())
            }
        }
    }

    private fun coverFileFor(key: String, ext: String): File {
        val digest = MessageDigest.getInstance("SHA-256").digest(key.toByteArray())
        val hex = digest.joinToString("") { "%02x".format(it) }.take(32)
        return File(coverCacheDir, "$hex.$ext")
    }

    private fun pruneCoverCache() {
        val files = coverCacheDir.listFiles() ?: return
        if (files.size <= MAX_CACHED_COVERS) return
        files.sortedBy { it.lastModified() }
            .take(files.size - MAX_CACHED_COVERS)
            .forEach { it.delete() }
    }

    private fun MediaItem.toMediaMetadata(durationMs: Long, coverUrl: String?): MediaMetadata {
        return MediaMetadata(
            title = title,
            artist = artist,
            album = album,
            coverUrl = coverUrl,
            duration = durationMs,
        )
    }

    override fun close() {
        if (enabled) {
            MediaControlService.detach()
        }
        scope.cancel()
    }

    companion object {
        private const val SEEK_THRESHOLD_MS = 1500L
        private const val HEARTBEAT_INTERVAL_MS = 10_000L
        private const val MAX_CACHED_COVERS = 20
    }
}
