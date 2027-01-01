package ai.river.pilot

import ai.river.pilot.kit.RelayTransport
import ai.river.pilot.kit.sample.SampleComputer
import android.content.Context
import android.content.ContextWrapper
import android.content.SharedPreferences
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.setValue
import androidx.core.net.toUri
import java.io.File
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext

/**
 * A separate computer, model and storage namespace; the user's real pairings are never replaced.
 */
class SampleMode(private val context: Context, private val realModel: () -> AppModel) {
    var model by mutableStateOf<AppModel?>(null)
        private set

    private data class Session(val model: AppModel, val client: RelayTransport, val directory: File)

    private var session: Session? = null
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.Main.immediate)
    private val directory by lazy { File(context.cacheDir, "river-pilot-sample") }
    private val activeDirectories = ConcurrentHashMap.newKeySet<File>()

    /** Reopening the link keeps the current session; Reset explicitly starts fresh. */
    fun enter() {
        if (model != null) return
        val storage = File(directory, UUID.randomUUID().toString())
        activeDirectories.add(storage)
        val isolated = SampleContext(context, storage)
        PairingPreferences(isolated).saveAll(listOf(SampleComputer.pairing))
        val computer = SampleComputer(Dispatchers.Main.immediate)
        val next =
            AppModel(
                isolated,
                relayClient = computer.client,
                routes = { error("The sample computer cannot open a real route") },
                network = {},
                updatesSupported = false,
                autoDirectPair = false,
                sampleMode = this,
            )
        session = Session(next, computer.client, storage)
        model = next
        next.start()
        // Abandoned samples after process death are only cache, never restored into a new session.
        scope.launch(Dispatchers.IO) {
            directory
                .listFiles()
                ?.filterNot { it in activeDirectories }
                ?.forEach { it.deleteRecursively() }
        }
    }

    fun reset() {
        leave()
        enter()
    }

    fun leave() {
        val previous = session ?: return
        session = null
        model = null
        scope.launch {
            previous.model.close()
            previous.client.close()
            previous.model.awaitClosed()
            withContext(Dispatchers.IO) { previous.directory.deleteRecursively() }
            activeDirectories.remove(previous.directory)
        }
    }

    fun leaveToPair() {
        leave()
        realModel().openAddComputer()
    }

    /** Real pairing links always return to the real model and its confirmation dialog. */
    fun offer(link: String) {
        if (isLink(link)) enter()
        else {
            leave()
            realModel().offer(link)
        }
    }

    companion object {
        const val LINK = "river-pilot://pair?demo"

        fun isLink(text: String): Boolean {
            val uri = text.trim().toUri()
            return uri.scheme.equals("river-pilot", ignoreCase = true) &&
                uri.authority.equals("pair", ignoreCase = true) &&
                uri.path.isNullOrEmpty() &&
                uri.encodedQuery.equals("demo", ignoreCase = true) &&
                uri.fragment == null
        }
    }
}

/** Preferences stay in memory; drafts and caches use a disposable directory, never real storage. */
internal class SampleContext(base: Context, private val directory: File) : ContextWrapper(base) {
    private val preferences = mutableMapOf<String, SharedPreferences>()

    override fun getApplicationContext(): Context = this

    override fun getSharedPreferences(name: String, mode: Int): SharedPreferences =
        preferences.getOrPut(name) { SamplePreferences() }

    override fun getNoBackupFilesDir(): File = File(directory, "private")

    override fun getFilesDir(): File = File(directory, "files")

    override fun getCacheDir(): File = File(directory, "cache")
}

/**
 * The small SharedPreferences contract used by AppModel, with no disk or platform preference IDs.
 */
private class SamplePreferences : SharedPreferences {
    private val values = mutableMapOf<String, Any>()
    private val listeners = mutableSetOf<SharedPreferences.OnSharedPreferenceChangeListener>()

    @Synchronized override fun getAll(): Map<String, *> = values.toMap()

    @Synchronized override fun contains(key: String): Boolean = values.containsKey(key)

    @Synchronized
    override fun getString(key: String, defValue: String?): String? =
        values[key] as? String ?: defValue

    @Synchronized
    override fun getStringSet(key: String, defValues: Set<String>?): Set<String>? =
        (values[key] as? Set<*>)?.filterIsInstance<String>()?.toSet() ?: defValues

    @Synchronized
    override fun getInt(key: String, defValue: Int): Int = values[key] as? Int ?: defValue

    @Synchronized
    override fun getLong(key: String, defValue: Long): Long = values[key] as? Long ?: defValue

    @Synchronized
    override fun getFloat(key: String, defValue: Float): Float = values[key] as? Float ?: defValue

    @Synchronized
    override fun getBoolean(key: String, defValue: Boolean): Boolean =
        values[key] as? Boolean ?: defValue

    @Synchronized
    override fun registerOnSharedPreferenceChangeListener(
        listener: SharedPreferences.OnSharedPreferenceChangeListener
    ) {
        listeners.add(listener)
    }

    @Synchronized
    override fun unregisterOnSharedPreferenceChangeListener(
        listener: SharedPreferences.OnSharedPreferenceChangeListener
    ) {
        listeners.remove(listener)
    }

    override fun edit(): SharedPreferences.Editor = Editor()

    private inner class Editor : SharedPreferences.Editor {
        private val changes = mutableMapOf<String, Any?>()
        private var clear = false

        override fun putString(key: String, value: String?) = apply { changes[key] = value }

        override fun putStringSet(key: String, values: Set<String>?) = apply {
            changes[key] = values?.toSet()
        }

        override fun putInt(key: String, value: Int) = apply { changes[key] = value }

        override fun putLong(key: String, value: Long) = apply { changes[key] = value }

        override fun putFloat(key: String, value: Float) = apply { changes[key] = value }

        override fun putBoolean(key: String, value: Boolean) = apply { changes[key] = value }

        override fun remove(key: String) = apply { changes[key] = null }

        override fun clear() = apply { clear = true }

        override fun commit(): Boolean {
            val changed: Set<String>
            val notify: List<SharedPreferences.OnSharedPreferenceChangeListener>
            synchronized(this@SamplePreferences) {
                changed = (if (clear) values.keys.toSet() else emptySet()) + changes.keys
                if (clear) values.clear()
                for ((key, value) in changes) if (value == null) values.remove(key)
                else values[key] = value
                notify = listeners.toList()
            }
            for (key in changed) for (listener in notify) listener.onSharedPreferenceChanged(
                this@SamplePreferences,
                key,
            )
            return true
        }

        override fun apply() {
            commit()
        }
    }
}
