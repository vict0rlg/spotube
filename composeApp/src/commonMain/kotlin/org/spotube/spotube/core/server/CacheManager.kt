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

import org.spotube.plugin_interfaces.plugin_apis.metadata.track.MetadataTrack
import org.spotube.spotube.core.paths.Paths
import org.spotube.spotube.modules.settings.SettingsRepository
import io.ktor.http.ContentType
import io.ktor.http.Headers
import io.ktor.http.HeadersBuilder
import io.ktor.http.HttpHeaders
import io.ktor.http.HttpStatusCode
import io.ktor.http.content.OutgoingContent
import io.ktor.server.application.ApplicationCall
import io.ktor.server.response.respond
import io.ktor.utils.io.writeFully
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.IO
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.serialization.Serializable
import kotlinx.serialization.json.Json
import okio.FileSystem
import okio.Path
import okio.Path.Companion.toPath
import okio.SYSTEM
import okio.buffer
import okio.use

@Serializable
data class CacheIndex(
    val entries: List<CacheEntry> = emptyList(),
    val rangeEntries: List<RangeChunkEntry> = emptyList()
)

@Serializable
data class CacheEntry(
    val trackId: String,
    val filename: String,
    val sizeBytes: Long,
    val createdAtMs: Long,
    val contentType: String = "application/octet-stream",
    val lastAccessedAtMs: Long = createdAtMs)

@Serializable
data class RangeChunkEntry(
    val trackId: String,
    val start: Long,
    val endInclusive: Long,
    val totalLength: Long? = null,
    val filename: String,
    val contentType: String = "application/octet-stream",
    val createdAtMs: Long,
    val lastAccessedAtMs: Long = createdAtMs
) {
    val sizeBytes: Long get() = endInclusive - start + 1
}

data class CachedRangeHit(
    val filePath: Path,
    val start: Long,
    val endInclusive: Long,
    val totalLength: Long?,
    val contentType: String,
    val chunkStart: Long
)

class CacheManager(
    private val paths: Paths,
    private val settingsRepository: SettingsRepository) {
    private val fileSystem: FileSystem = FileSystem.SYSTEM
    private val cacheMutex: Mutex = Mutex()
    private val json: Json = Json { ignoreUnknownKeys = true }
    private val touchScope = CoroutineScope(Dispatchers.IO + SupervisorJob())
    private val pendingEntryTouches = mutableMapOf<String, Long>()
    private val pendingRangeTouches = mutableMapOf<String, Long>()
    private var touchFlushJob: Job? = null

    private val _committed = kotlinx.coroutines.flow.MutableSharedFlow<String>(extraBufferCapacity = 16)

    /** Ids of tracks whose audio was just stored completely (track analysis picks them up). */
    val committed: kotlinx.coroutines.flow.SharedFlow<String> = _committed

    companion object {
        private val cacheIndexFileName = "cache_index.json".toPath()
        const val DEFAULT_LRU_CACHE_LIMIT_MB = 500L
        private const val TOUCH_DEBOUNCE_MS = 2000L
    }

    private fun resolveCacheFolder(): String? {
        return settingsRepository.userSettings.value.cacheFolder
    }

    private fun resolveSizeLimitMB(): Long {
        return settingsRepository.userSettings.value.cacheSizeLimitMB
    }

    fun resolveCacheDir(): Path {
        val folder = resolveCacheFolder()
        return if (!folder.isNullOrBlank()) {
            folder.toPath()
        } else {
            paths.getMusicCacheDirPath().toPath()
        }
    }

    private fun getCacheIndexPath(): Path = resolveCacheDir() / cacheIndexFileName

    fun readCacheIndex(): CacheIndex {
        return runCatching {
            val indexPath = getCacheIndexPath()
            if (!fileSystem.exists(indexPath)) return CacheIndex()
            fileSystem.source(indexPath).buffer().use { source ->
                json.decodeFromString<CacheIndex>(source.readUtf8())
            }
        }.getOrDefault(CacheIndex())
    }

    fun writeCacheIndex(index: CacheIndex) {
        val indexPath = getCacheIndexPath()
        fileSystem.createDirectories(indexPath.parent ?: resolveCacheDir())
        fileSystem.sink(indexPath).buffer().use { sink ->
            sink.writeUtf8(json.encodeToString(index))
        }
    }

    private fun scheduleTouchEntry(trackId: String) {
        val now = kotlin.time.Clock.System.now().toEpochMilliseconds()
        touchScope.launch {
            pendingEntryTouches[trackId] = now
            scheduleTouchFlush()
        }
    }

    private fun scheduleTouchRange(filename: String) {
        val now = kotlin.time.Clock.System.now().toEpochMilliseconds()
        touchScope.launch {
            pendingRangeTouches[filename] = now
            scheduleTouchFlush()
        }
    }

    private fun scheduleTouchFlush() {
        touchFlushJob?.cancel()
        touchFlushJob = touchScope.launch {
            delay(TOUCH_DEBOUNCE_MS)
            val entryTouches = pendingEntryTouches.toMap().also { pendingEntryTouches.clear() }
            val rangeTouches = pendingRangeTouches.toMap().also { pendingRangeTouches.clear() }
            if (entryTouches.isEmpty() && rangeTouches.isEmpty()) return@launch
            cacheMutex.withLock {
                val index = readCacheIndex()
                val updatedEntries = index.entries.map { entry ->
                    val touched = entryTouches[entry.trackId]
                    if (touched != null && touched > entry.lastAccessedAtMs) {
                        entry.copy(lastAccessedAtMs = touched)
                    } else entry
                }
                val updatedRanges = index.rangeEntries.map { chunk ->
                    val touched = rangeTouches[chunk.filename]
                    if (touched != null && touched > chunk.lastAccessedAtMs) {
                        chunk.copy(lastAccessedAtMs = touched)
                    } else chunk
                }
                writeCacheIndex(index.copy(entries = updatedEntries, rangeEntries = updatedRanges))
            }
        }
    }

    fun findCachedEntry(trackId: String): Pair<Path, CacheEntry>? {
        return runCatching {
            val index = readCacheIndex()
            val entry = index.entries.firstOrNull { it.trackId == trackId } ?: return null
            val filePath = resolveCacheDir() / entry.filename.toPath()
            if (!fileSystem.exists(filePath)) return null
            // A file that doesn't match its entry (cut off, overwritten) would make players wait for
            // bytes that never come: treat it as not cached, the next download replaces it.
            val size = fileSystem.metadataOrNull(filePath)?.size
            if (size != null && size != entry.sizeBytes) return null
            // A stale SAF grant or a read-only custom folder must not prevent upstream playback.
            fileSystem.source(filePath).close()
            scheduleTouchEntry(trackId)
            filePath to entry
        }.getOrNull()
    }

    fun findCachedRange(trackId: String, start: Long, endInclusive: Long?): CachedRangeHit? {
        findCachedEntry(trackId)?.let { (filePath, entry) ->
            val end = (endInclusive ?: (entry.sizeBytes - 1)).coerceAtMost(entry.sizeBytes - 1)
            if (start in 0..end) {
                return CachedRangeHit(
                    filePath = filePath,
                    start = start,
                    endInclusive = end,
                    totalLength = entry.sizeBytes,
                    contentType = entry.contentType,
                    chunkStart = 0L
                )
            }
        }
        return runCatching {
            val index = readCacheIndex()
            val chunk = index.rangeEntries.firstOrNull { c ->
                c.trackId == trackId &&
                    c.start <= start &&
                    (if (endInclusive != null) c.endInclusive >= endInclusive else c.endInclusive >= start)
            } ?: return null
            val filePath = resolveCacheDir() / chunk.filename.toPath()
            if (!fileSystem.exists(filePath)) return null
            val size = fileSystem.metadataOrNull(filePath)?.size
            if (size != null && size != chunk.sizeBytes) return null
            fileSystem.source(filePath).close()
            scheduleTouchRange(chunk.filename)
            val actualEnd = (endInclusive ?: chunk.endInclusive).coerceAtMost(chunk.endInclusive)
            CachedRangeHit(
                filePath = filePath,
                start = start,
                endInclusive = actualEnd,
                totalLength = chunk.totalLength,
                contentType = chunk.contentType,
                chunkStart = chunk.start
            )
        }.getOrNull()
    }

    suspend fun storeCachedRange(
        trackId: String,
        start: Long,
        endInclusive: Long,
        totalLength: Long?,
        contentType: String?,
        tempFile: Path
    ) {
        if (endInclusive < start) return
        val safeTrackId = trackId.sanitizeFilenamePart().ifBlank { "unknown" }
        val relPath = "chunks/$safeTrackId/$start-$endInclusive.chunk"
        val now = kotlin.time.Clock.System.now().toEpochMilliseconds()
        val entry = RangeChunkEntry(
            trackId = trackId,
            start = start,
            endInclusive = endInclusive,
            totalLength = totalLength,
            filename = relPath,
            contentType = contentType ?: "application/octet-stream",
            createdAtMs = now,
            lastAccessedAtMs = now
        )
        cacheMutex.withLock {
            val cacheDir = resolveCacheDir()
            val dest = cacheDir / relPath.toPath()
            fileSystem.createDirectories(dest.parent ?: cacheDir)
            fileSystem.atomicMove(tempFile, dest)
            val index = readCacheIndex()
            writeCacheIndex(index.copy(
                rangeEntries = index.rangeEntries.filter { it.filename != relPath } + entry
            ))
        }
        evictIfNeeded()
    }

    suspend fun invalidateCacheEntry(trackId: String) {
        cacheMutex.withLock {
            val index = readCacheIndex()
            val entry = index.entries.firstOrNull { it.trackId == trackId } ?: return
            val filePath = resolveCacheDir() / entry.filename.toPath()
            if (fileSystem.exists(filePath)) {
                fileSystem.delete(filePath)
            }
            writeCacheIndex(index.copy(entries = index.entries.filter { it.trackId != trackId }))
        }
    }

    fun resolveCacheFilename(track: MetadataTrack, contentType: String?): String {
        val artists = track.artists.joinToString(", ") { it.name }.sanitizeFilenamePart()
        val title = track.title.sanitizeFilenamePart()
        val ext = contentTypeToExtension(contentType)
        return "$artists - $title.$ext"
    }

    suspend fun evictIfNeeded() {
        val configuredLimitMB = resolveSizeLimitMB()
        val limitMB = if (configuredLimitMB <= 0L) DEFAULT_LRU_CACHE_LIMIT_MB else configuredLimitMB

        cacheMutex.withLock {
            val cacheDir = resolveCacheDir()
            if (!fileSystem.exists(cacheDir)) return

            val index = readCacheIndex()
            val remainingEntries = index.entries.toMutableList()
            val remainingRanges = index.rangeEntries.toMutableList()

            data class Evictable(val isRange: Boolean, val key: String, val filename: String, val sizeBytes: Long, val lastAccessedAtMs: Long)
            val allItems = (
                remainingEntries.map { Evictable(false, it.trackId, it.filename, it.sizeBytes, it.lastAccessedAtMs) } +
                    remainingRanges.map { Evictable(true, it.filename, it.filename, it.sizeBytes, it.lastAccessedAtMs) }
                ).sortedBy { it.lastAccessedAtMs }.toMutableList()

            var totalSize = allItems.sumOf { it.sizeBytes }
            val limitBytes = limitMB * 1024 * 1024

            while (totalSize > limitBytes && allItems.isNotEmpty()) {
                val item = allItems.removeFirst()
                val filePath = cacheDir / item.filename.toPath()
                if (fileSystem.exists(filePath)) {
                    fileSystem.delete(filePath)
                }
                if (item.isRange) {
                    remainingRanges.removeAll { it.filename == item.key }
                } else {
                    remainingEntries.removeAll { it.trackId == item.key }
                }
                totalSize -= item.sizeBytes
            }

            writeCacheIndex(index.copy(entries = remainingEntries, rangeEntries = remainingRanges))
        }
    }

    suspend fun commitCacheEntry(
        trackId: String,
        filename: String,
        sizeBytes: Long,
        contentType: String) {
        val entry = CacheEntry(
            trackId = trackId,
            filename = filename,
            sizeBytes = sizeBytes,
            createdAtMs = kotlin.time.Clock.System.now().toEpochMilliseconds(),
            contentType = contentType)
        cacheMutex.withLock {
            val index = readCacheIndex()
            writeCacheIndex(CacheIndex(
                entries = index.entries.filter { it.trackId != trackId } + entry
            ))
        }
        _committed.tryEmit(trackId)
    }

    suspend fun serveCacheHead(call: ApplicationCall, entry: CacheEntry) {
        call.respond(object : OutgoingContent.NoContent() {
            override val status: HttpStatusCode = HttpStatusCode.OK
            override val headers: Headers = HeadersBuilder().apply {
                append(HttpHeaders.ContentType, entry.contentType)
                append(HttpHeaders.ContentLength, entry.sizeBytes.toString())
                append(HttpHeaders.AcceptRanges, "bytes")
            }.build()
            override val contentLength: Long = entry.sizeBytes
            override val contentType: ContentType = entry.toContentType()
        })
    }

    suspend fun serveCacheGet(call: ApplicationCall, filePath: Path, entry: CacheEntry) {
        scheduleTouchEntry(entry.trackId)
        val fileSize = entry.sizeBytes
        val rangeHeader = call.request.headers[HttpHeaders.Range]

        if (rangeHeader != null) {
            val range = parseRange(rangeHeader, fileSize)
            if (range != null) {
                val (start, end) = range
                val length = end - start + 1
                val contentRange = "bytes $start-$end/$fileSize"
                call.respond(object : OutgoingContent.WriteChannelContent() {
                    override val status: HttpStatusCode = HttpStatusCode.PartialContent
                    override val contentLength: Long = length
                    override val contentType: ContentType = entry.toContentType()
                    override val headers: Headers = HeadersBuilder().apply {
                        append(HttpHeaders.ContentRange, contentRange)
                        append(HttpHeaders.AcceptRanges, "bytes")
                    }.build()
                    override suspend fun writeTo(channel: io.ktor.utils.io.ByteWriteChannel) {
                        streamFileRange(fileSystem, filePath, start, length, channel)
                    }
                })
                return
            }
            call.respond(object : OutgoingContent.NoContent() {
                override val status: HttpStatusCode = HttpStatusCode.RequestedRangeNotSatisfiable
                override val headers: Headers = HeadersBuilder().apply {
                    append(HttpHeaders.ContentRange, "bytes */$fileSize")
                }.build()
            })
            return
        }

        call.respond(object : OutgoingContent.WriteChannelContent() {
            override val status: HttpStatusCode = HttpStatusCode.OK
            override val contentLength: Long = fileSize
            override val contentType: ContentType = entry.toContentType()
            override val headers: Headers = HeadersBuilder().apply {
                append(HttpHeaders.AcceptRanges, "bytes")
            }.build()
            override suspend fun writeTo(channel: io.ktor.utils.io.ByteWriteChannel) {
                streamFileRange(fileSystem, filePath, 0, fileSize, channel)
            }
        })
    }

    suspend fun serveCachedRange(call: ApplicationCall, hit: CachedRangeHit) {
        val length = hit.endInclusive - hit.start + 1
        val totalStr = hit.totalLength?.toString() ?: "*"
        val contentRange = "bytes ${hit.start}-${hit.endInclusive}/$totalStr"
        val ct = runCatching { ContentType.parse(hit.contentType) }.getOrDefault(ContentType.Application.OctetStream)
        call.respond(object : OutgoingContent.WriteChannelContent() {
            override val status: HttpStatusCode = HttpStatusCode.PartialContent
            override val contentLength: Long = length
            override val contentType: ContentType = ct
            override val headers: Headers = HeadersBuilder().apply {
                append(HttpHeaders.ContentRange, contentRange)
                append(HttpHeaders.AcceptRanges, "bytes")
            }.build()
            override suspend fun writeTo(channel: io.ktor.utils.io.ByteWriteChannel) {
                streamFileRange(fileSystem, hit.filePath, hit.start - hit.chunkStart, length, channel)
            }
        })
    }

}

private const val STREAM_CHUNK_BYTES = 64 * 1024

/**
 * Copies [length] bytes from [start] in fixed-size chunks. Cached tracks are tens of MB and the
 * player re-requests them on every seek, so they must never be read into the heap whole.
 */
internal suspend fun streamFileRange(
    fileSystem: FileSystem,
    filePath: Path,
    start: Long,
    length: Long,
    channel: io.ktor.utils.io.ByteWriteChannel) {
    fileSystem.source(filePath).buffer().use { source ->
        source.skip(start)
        val chunk = ByteArray(STREAM_CHUNK_BYTES)
        var remaining = length
        while (remaining > 0) {
            val read = source.read(chunk, 0, minOf(chunk.size.toLong(), remaining).toInt())
            if (read == -1) break
            channel.writeFully(chunk, 0, read)
            remaining -= read
        }
    }
}

internal fun parseRange(rangeHeader: String, fileSize: Long): Pair<Long, Long>? {
    val match = Regex("""bytes=(\d*)-(\d*)""").find(rangeHeader) ?: return null
    val startStr = match.groupValues[1]
    val endStr = match.groupValues[2]
    if (startStr.isEmpty() && endStr.isEmpty()) return null

    val start = startStr.toLongOrNull() ?: 0L
    val end = if (endStr.isNotEmpty()) endStr.toLongOrNull() ?: (fileSize - 1) else (fileSize - 1)

    if (start >= fileSize || start > end) return null
    return start to end.coerceAtMost(fileSize - 1)
}

internal fun CacheEntry.toContentType(): ContentType =
    runCatching { ContentType.parse(contentType) }.getOrDefault(ContentType.Application.OctetStream)

internal fun contentTypeToExtension(contentType: String?): String {
    return when {
        contentType == null -> "dat"
        "webm" in contentType -> "webm"
        "ogg" in contentType || "opus" in contentType -> "ogg"
        "mp4" in contentType || "m4a" in contentType || "aac" in contentType -> "m4a"
        "mpeg" in contentType || "mp3" in contentType -> "mp3"
        "flac" in contentType -> "flac"
        "wav" in contentType -> "wav"
        else -> "dat"
    }
}

internal fun String.sanitizeFilenamePart(): String {
    return this.replace(Regex("""[/\\:*?"<>|]"""), "_").take(200).trim()
}
