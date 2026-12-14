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

package org.spotube.spotube.core.lyrics

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.IO
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import kotlinx.serialization.Serializable
import kotlinx.serialization.json.Json
import okio.FileSystem
import okio.Path
import okio.Path.Companion.toPath
import okio.SYSTEM
import org.koin.core.component.KoinComponent
import org.spotube.plugin_interfaces.plugin_apis.metadata.track.MetadataTrack
import org.spotube.plugin_interfaces.plugin_apis.lyrics.LyricsResponse
import org.spotube.spotube.core.di.injectLogger
import org.spotube.spotube.core.paths.Paths
import org.spotube.spotube.modules.plugin.PluginManager
import kotlin.time.Clock

@Serializable
data class CachedLyricsEntry(
    val trackId: String,
    val pluginId: String,
    val cachedAtMs: Long,
    val response: LyricsResponse,
)

class LyricsCacheRepository(
    private val paths: Paths,
    private val pluginManager: PluginManager,
) : KoinComponent {
    private val logger by injectLogger<LyricsCacheRepository>()
    private val fileSystem: FileSystem = FileSystem.SYSTEM
    private val json = Json { ignoreUnknownKeys = true }

    private val memoryMutex = Mutex()
    private val memoryCache = LinkedHashMap<String, LyricsResponse>()

    private val inFlightMutex = Mutex()
    private val inFlight = mutableMapOf<String, CompletableDeferred<LyricsResponse?>>()

    private val cacheDir: Path by lazy {
        "${paths.getApplicationCacheDirPath()}/lyrics".toPath()
    }

    suspend fun getLyrics(track: MetadataTrack, forceRefresh: Boolean = false): LyricsResponse? {
        val plugin = pluginManager.selectedLyricsPlugin.value ?: return null
        val key = "${plugin.pluginId}:${track.id}"

        if (!forceRefresh) {
            getFromMemory(key)?.let { return it }

            val diskCached = readFromDisk(plugin.pluginId, track.id)
            if (diskCached != null) {
                putInMemory(key, diskCached)
                return diskCached
            }
        }

        val (deferred, isOwner) = inFlightMutex.withLock {
            val existing = inFlight[key]
            if (existing != null) {
                existing to false
            } else {
                val created = CompletableDeferred<LyricsResponse?>()
                inFlight[key] = created
                created to true
            }
        }

        if (!isOwner) {
            return deferred.await()
        }

        return try {
            val fetched = plugin.use {
                lyricsAPI.getLyrics(track)
            }
            if (fetched != null && isValidLyrics(fetched)) {
                putInMemory(key, fetched)
                writeToDisk(plugin.pluginId, track.id, fetched)
            }
            deferred.complete(fetched)
            fetched
        } catch (e: CancellationException) {
            deferred.cancel(e)
            throw e
        } catch (e: Throwable) {
            deferred.completeExceptionally(e)
            throw e
        } finally {
            inFlightMutex.withLock {
                if (inFlight[key] === deferred) {
                    inFlight.remove(key)
                }
            }
        }
    }

    suspend fun prefetchLyrics(track: MetadataTrack) {
        try {
            getLyrics(track, forceRefresh = false)
        } catch (e: CancellationException) {
            throw e
        } catch (e: Throwable) {
            logger.d { "Lyrics prefetch failed for ${track.id}: ${e.message}" }
        }
    }

    private fun isValidLyrics(response: LyricsResponse): Boolean {
        return !response.syncedLyrics.isNullOrEmpty() || !response.plainLyrics.isNullOrBlank()
    }

    private suspend fun getFromMemory(key: String): LyricsResponse? = memoryMutex.withLock {
        val value = memoryCache.remove(key) ?: return null
        memoryCache[key] = value
        value
    }

    private suspend fun putInMemory(key: String, response: LyricsResponse) = memoryMutex.withLock {
        memoryCache.remove(key)
        memoryCache[key] = response
        while (memoryCache.size > MAX_MEMORY_ENTRIES) {
            val eldestKey = memoryCache.keys.firstOrNull() ?: break
            memoryCache.remove(eldestKey)
        }
    }

    private suspend fun readFromDisk(pluginId: String, trackId: String): LyricsResponse? =
        withContext(Dispatchers.IO) {
            val filePath = cacheFilePath(pluginId, trackId)
            try {
                if (!fileSystem.exists(filePath)) return@withContext null
                val raw = fileSystem.read(filePath) { readUtf8() }
                val entry = json.decodeFromString<CachedLyricsEntry>(raw)
                if (isValidLyrics(entry.response)) entry.response else null
            } catch (e: CancellationException) {
                throw e
            } catch (e: Throwable) {
                logger.d { "Failed to read cached lyrics at $filePath: ${e.message}" }
                null
            }
        }

    private suspend fun writeToDisk(
        pluginId: String,
        trackId: String,
        response: LyricsResponse,
    ) = withContext(Dispatchers.IO) {
        try {
            fileSystem.createDirectories(cacheDir)
            val targetPath = cacheFilePath(pluginId, trackId)
            val tmpPath = "$targetPath.tmp".toPath()
            val entry = CachedLyricsEntry(
                trackId = trackId,
                pluginId = pluginId,
                cachedAtMs = Clock.System.now().toEpochMilliseconds(),
                response = response,
            )
            val serialized = json.encodeToString(CachedLyricsEntry.serializer(), entry)
            fileSystem.write(tmpPath) {
                writeUtf8(serialized)
            }
            fileSystem.atomicMove(tmpPath, targetPath)
            evictDiskIfNeeded()
        } catch (e: CancellationException) {
            throw e
        } catch (e: Throwable) {
            logger.d { "Failed to write cached lyrics for $trackId: ${e.message}" }
        }
    }

    private fun evictDiskIfNeeded() {
        try {
            val files = fileSystem.list(cacheDir)
                .filter { it.name.endsWith(".json") }
            if (files.size <= MAX_DISK_FILES) return

            val toDelete = files
                .sortedBy { fileSystem.metadataOrNull(it)?.lastModifiedAtMillis ?: 0L }
                .take(files.size - MAX_DISK_FILES)

            for (file in toDelete) {
                fileSystem.delete(file, mustExist = false)
            }
        } catch (_: Throwable) {
            // Best-effort eviction
        }
    }

    private fun cacheFilePath(pluginId: String, trackId: String): Path {
        val safePlugin = sanitizeFilePart(pluginId)
        val safeTrack = sanitizeFilePart(trackId)
        return cacheDir / "${safePlugin}_${safeTrack}.json"
    }

    private fun sanitizeFilePart(value: String): String {
        return value.replace(INVALID_FILENAME_CHARS, "_")
    }

    private companion object {
        const val MAX_MEMORY_ENTRIES = 64
        const val MAX_DISK_FILES = 1000
        val INVALID_FILENAME_CHARS = Regex("[^a-zA-Z0-9._-]")
    }
}
