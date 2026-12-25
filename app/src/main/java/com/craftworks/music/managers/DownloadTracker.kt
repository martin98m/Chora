package com.craftworks.music.managers

import android.app.DownloadManager
import android.content.BroadcastReceiver
import android.content.Context
import android.content.Intent
import android.net.Uri
import android.util.Log
import androidx.core.content.edit
import androidx.core.net.toUri
import androidx.media3.common.MediaMetadata
import com.craftworks.music.data.model.id
import com.craftworks.music.data.model.providerId
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.launch
import kotlinx.serialization.Serializable
import kotlinx.serialization.json.Json
import java.util.concurrent.ConcurrentHashMap

/**
 * Keeps track of songs downloaded through the system [DownloadManager], so the app knows
 * which songs have been downloaded to the device.
 *
 * Entries are keyed by "providerId/songId". An entry without a [Entry.uri] is still downloading.
 */
object DownloadTracker {
    @Serializable
    private data class Entry(val downloadId: Long, val uri: String? = null)

    private const val PREFS_NAME = "song_downloads"
    private const val PREFS_KEY = "entries"
    private const val TAG = "DownloadTracker"

    private lateinit var appContext: Context
    private val entries = ConcurrentHashMap<String, Entry>()
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.IO)

    private val _downloaded = MutableStateFlow<Set<String>>(emptySet())
    /** Keys ("providerId/songId") of songs that are fully downloaded. */
    val downloaded: StateFlow<Set<String>> = _downloaded.asStateFlow()

    private val downloadManager: DownloadManager
        get() = appContext.getSystemService(Context.DOWNLOAD_SERVICE) as DownloadManager

    fun key(providerId: String, songId: String) = "$providerId/$songId"

    fun key(metadata: MediaMetadata): String? {
        val providerId = metadata.providerId ?: return null
        val songId = metadata.id ?: return null
        return key(providerId, songId)
    }

    fun init(context: Context) {
        appContext = context.applicationContext
        val stored = prefs().getString(PREFS_KEY, null)
        if (stored != null) {
            runCatching { Json.decodeFromString<Map<String, Entry>>(stored) }
                .onSuccess { entries.putAll(it) }
                .onFailure { Log.w(TAG, "Could not read stored downloads", it) }
        }
        publish()
        // Downloads may have finished, failed or been deleted while the app was not running.
        scope.launch {
            entries.keys.toList().forEach { refresh(it) }
            save()
        }
    }

    fun track(providerId: String, songId: String, downloadId: Long) {
        entries[key(providerId, songId)] = Entry(downloadId)
        save()
    }

    /** Called when the system reports a finished (or failed) download. */
    fun onDownloadComplete(downloadId: Long, onDone: () -> Unit = {}) {
        scope.launch {
            try {
                val key = entries.entries.firstOrNull { it.value.downloadId == downloadId }?.key
                if (key != null) {
                    refresh(key)
                    save()
                }
            } finally {
                onDone()
            }
        }
    }

    /**
     * Whether the song's downloaded file still exists. Forgets the download if it has been deleted.
     * Does I/O: avoid calling on the main thread when possible.
     */
    fun isDownloaded(providerId: String, songId: String): Boolean {
        val key = key(providerId, songId)
        val uri = entries[key]?.uri?.toUri() ?: return false
        if (isReadable(uri)) return true
        entries.remove(key)
        save()
        return false
    }

    private fun refresh(key: String) {
        val entry = entries[key] ?: return
        when (queryStatus(entry.downloadId)) {
            DownloadManager.STATUS_PENDING,
            DownloadManager.STATUS_RUNNING,
            DownloadManager.STATUS_PAUSED -> Unit // still in progress

            DownloadManager.STATUS_SUCCESSFUL -> {
                val uri = downloadManager.getUriForDownloadedFile(entry.downloadId)
                if (uri != null && isReadable(uri))
                    entries[key] = entry.copy(uri = uri.toString())
                else
                    entries.remove(key)
            }

            // Failed, or removed from the system's download list.
            else -> entries.remove(key)
        }
    }

    private fun queryStatus(downloadId: Long): Int? = runCatching {
        downloadManager.query(DownloadManager.Query().setFilterById(downloadId)).use { cursor ->
            if (cursor.moveToFirst())
                cursor.getInt(cursor.getColumnIndexOrThrow(DownloadManager.COLUMN_STATUS))
            else null
        }
    }.getOrNull()

    private fun isReadable(uri: Uri): Boolean = runCatching {
        appContext.contentResolver.openFileDescriptor(uri, "r")?.use { true } ?: false
    }.getOrDefault(false)

    private fun prefs() = appContext.getSharedPreferences(PREFS_NAME, Context.MODE_PRIVATE)

    @Synchronized
    private fun save() {
        prefs().edit { putString(PREFS_KEY, Json.encodeToString(entries.toMap())) }
        publish()
    }

    private fun publish() {
        _downloaded.value = entries.filterValues { it.uri != null }.keys.toSet()
    }
}

class DownloadCompleteReceiver : BroadcastReceiver() {
    override fun onReceive(context: Context, intent: Intent) {
        if (intent.action != DownloadManager.ACTION_DOWNLOAD_COMPLETE) return
        val downloadId = intent.getLongExtra(DownloadManager.EXTRA_DOWNLOAD_ID, -1L)
        if (downloadId == -1L) return
        val pendingResult = goAsync()
        DownloadTracker.onDownloadComplete(downloadId) { pendingResult.finish() }
    }
}
