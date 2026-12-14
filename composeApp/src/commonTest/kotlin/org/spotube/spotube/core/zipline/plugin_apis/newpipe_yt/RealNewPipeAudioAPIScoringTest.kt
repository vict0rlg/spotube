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

package org.spotube.spotube.core.zipline.plugin_apis.newpipe_yt

import kotlin.test.Test
import kotlin.test.assertFalse
import kotlin.test.assertTrue
import org.spotube.plugin_interfaces.plugin_apis.metadata.album.MetadataAlbum
import org.spotube.plugin_interfaces.plugin_apis.metadata.album.MetadataAlbumType
import org.spotube.plugin_interfaces.plugin_apis.metadata.artist.MetadataArtist
import org.spotube.plugin_interfaces.plugin_apis.metadata.track.MetadataTrack
import org.spotube.spotube.core.newpipe.SearchKind
import org.spotube.spotube.core.newpipe.VideoSearchResult

class RealNewPipeAudioAPIScoringTest {
    private val api = RealNewPipeAudioAPI()

    private fun testTrack(
        title: String = "Midnight City",
        artist: String = "M83",
        album: String? = "Hurry Up, We're Dreaming",
        durationMs: Long = 243_000L,
    ): MetadataTrack {
        val artistObj = MetadataArtist.Basic(
            id = "artist-1",
            name = artist,
            thumbnails = emptyList(),
            externalUri = null,
        )
        return MetadataTrack(
            id = "track-1",
            title = title,
            durationMs = durationMs,
            trackNumber = 1,
            discNumber = 1,
            artists = listOf(artistObj),
            album = album?.let {
                MetadataAlbum.Detailed(
                    releaseDate = null,
                    genres = emptyList(),
                    trackCount = 1,
                    id = "album-1",
                    title = it,
                    description = null,
                    thumbnails = emptyList(),
                    albumType = MetadataAlbumType.Album,
                    artists = listOf(artistObj),
                    externalUri = null,
                )
            },
            thumbnails = emptyList(),
            explicit = false,
            popularity = null,
            isrcCode = null,
            externalUri = null,
        )
    }

    private fun testVideo(
        id: String = "vid-1",
        title: String = "Midnight City",
        uploader: String = "M83 - Topic",
        durationMs: Long = 243_000L,
    ) = VideoSearchResult(
        id = id,
        title = title,
        uploader = uploader,
        durationMs = durationMs,
        thumbnailUrl = "https://example.com/thumb.jpg",
        url = "https://www.youtube.com/watch?v=$id",
    )

    @Test
    fun topicChannelSongBeatsNormalVideoAndDerivativeVersions() {
        val track = testTrack()
        val topicSong = api.scoreVideoCandidate(
            track = track,
            video = testVideo(id = "topic", title = "Midnight City", uploader = "M83 - Topic"),
            searchKind = SearchKind.SONGS,
        )
        val normalVideo = api.scoreVideoCandidate(
            track = track,
            video = testVideo(id = "normal", title = "M83 - Midnight City", uploader = "RandomUploader"),
            searchKind = SearchKind.VIDEOS,
        )
        val coverVideo = api.scoreVideoCandidate(
            track = track,
            video = testVideo(id = "cover", title = "Midnight City (Acoustic Cover)", uploader = "CoverChannel"),
            searchKind = SearchKind.VIDEOS,
        )
        val slowedReverb8d = api.scoreVideoCandidate(
            track = track,
            video = testVideo(id = "slowed", title = "Midnight City (Slowed + Reverb) 8D", uploader = "M83"),
            searchKind = SearchKind.VIDEOS,
        )

        assertFalse(topicSong.hasUnwantedPenalty)
        assertTrue(topicSong.confidence > normalVideo.confidence)
        assertTrue(topicSong.confidence > coverVideo.confidence)
        assertTrue(topicSong.confidence > slowedReverb8d.confidence)
        assertTrue(coverVideo.hasUnwantedPenalty)
        assertTrue(slowedReverb8d.hasUnwantedPenalty)
        assertTrue(slowedReverb8d.confidence < 0.6f)
    }

    @Test
    fun liveOrRemixInSpotifyTitleIsNotPenalized() {
        val liveTrack = testTrack(title = "Midnight City (Live)")
        val liveVideo = api.scoreVideoCandidate(
            track = liveTrack,
            video = testVideo(title = "Midnight City (Live)", uploader = "M83 - Topic"),
            searchKind = SearchKind.SONGS,
        )
        assertFalse(liveVideo.hasUnwantedPenalty)

        val remixTrack = testTrack(title = "Midnight City - Eric Prydz Remix")
        val remixVideo = api.scoreVideoCandidate(
            track = remixTrack,
            video = testVideo(title = "Midnight City (Eric Prydz Remix)", uploader = "M83 - Topic"),
            searchKind = SearchKind.SONGS,
        )
        assertFalse(remixVideo.hasUnwantedPenalty)
    }

    @Test
    fun severeDurationMismatchReducesScore() {
        val track = testTrack(durationMs = 240_000L)
        val exactMatch = api.scoreVideoCandidate(
            track = track,
            video = testVideo(durationMs = 240_000L, uploader = "M83"),
            searchKind = SearchKind.VIDEOS,
        )
        val longMismatch = api.scoreVideoCandidate(
            track = track,
            video = testVideo(durationMs = 400_000L, uploader = "M83"),
            searchKind = SearchKind.VIDEOS,
        )

        assertTrue(longMismatch.confidence < exactMatch.confidence)
    }
}
