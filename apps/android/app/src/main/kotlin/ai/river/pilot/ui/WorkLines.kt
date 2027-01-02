package ai.river.pilot.ui

import ai.river.pilot.kit.Item
import ai.river.pilot.kit.ThreadKey
import ai.river.pilot.kit.ThreadStore
import ai.river.pilot.kit.TurnReading.WorkActivity
import ai.river.pilot.kit.WorkLine
import androidx.compose.foundation.interaction.DragInteraction
import androidx.compose.foundation.lazy.LazyListState
import androidx.compose.runtime.Composable
import androidx.compose.runtime.LaunchedEffect
import androidx.compose.runtime.MutableState
import androidx.compose.runtime.SideEffect
import androidx.compose.runtime.Stable
import androidx.compose.runtime.derivedStateOf
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.remember
import androidx.compose.runtime.rememberUpdatedState
import androidx.compose.runtime.setValue
import androidx.compose.runtime.snapshotFlow
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.launch

/** What a run's line says, and whether it is [ready] to be seen. */
internal data class ShownWorkLine(val line: WorkLine, val ready: Boolean)

/**
 * What the finished runs of a thread did. The host sums up an older run as a count, so its steps
 * are read, without their output, to say it in words. They are read before the run is scrolled to:
 * the ones on screen first, then outwards from there.
 */
@Stable
internal class WorkLines(
    private val known: (List<Item>) -> WorkLine?,
    private val readable: (List<Item>) -> Boolean,
    private val read: suspend (List<Item>) -> WorkLine?,
) {
    /** A run as it is now: one that grows is read again. */
    private data class Run(val id: String, val through: Long?)

    private sealed interface Reading {
        data object Waiting : Reading

        data object Started : Reading

        /** Without a [line] when its steps cannot be read, so the count stands. */
        data class Done(val line: WorkLine?) : Reading
    }

    private val readings = HashMap<Run, MutableState<Reading>>()

    /** The list's rows in order, each with its run when the host summed that up. */
    var rows by mutableStateOf<List<WorkActivity?>>(emptyList())

    /**
     * Whether the thread is just opening, when a line waits for its words. Once the reader goes
     * anywhere, by hand or by a jump, a line without words shows its count at once.
     */
    var opening by mutableStateOf(true)

    private fun reading(activity: WorkActivity): MutableState<Reading> {
        val items = activity.items
        val run = Run(items.first().id, items.last().let { it.work?.through ?: it.seq })
        return readings.getOrPut(run) {
            val line = known(items)
            mutableStateOf(
                if (line != null || !readable(items)) Reading.Done(line) else Reading.Waiting
            )
        }
    }

    private fun waiting(index: Int) =
        rows.getOrNull(index)?.takeIf { reading(it).value == Reading.Waiting }

    /** The unread run nearest the rows on screen, and above them before below. */
    private fun next(visible: IntRange): WorkActivity? =
        visible.firstNotNullOfOrNull(::waiting)
            ?: (1..AHEAD).firstNotNullOfOrNull {
                waiting(visible.first - it) ?: waiting(visible.last + it)
            }

    /** Read runs around the [visible] rows until cancelled, as when the computer goes offline. */
    suspend fun readAround(visible: () -> IntRange?) = coroutineScope {
        // What could not be read before may be readable over this connection.
        for (reading in readings.values) if (reading.value == Reading.Done(null))
            reading.value = Reading.Waiting
        repeat(READERS) {
            launch {
                while (true) {
                    snapshotFlow { visible()?.let(::next) }.first { it != null }
                    // Another reader may have taken it between the two.
                    val activity = visible()?.let(::next) ?: continue
                    val reading = reading(activity)
                    reading.value = Reading.Started
                    var result: Reading = Reading.Waiting
                    try {
                        result = Reading.Done(read(activity.items))
                    } finally {
                        reading.value = result
                    }
                }
            }
        }
    }

    /**
     * The line of one row. As a thread opens it waits a moment for its words, so its first screen
     * does not change under the reader. A line that has been seen never goes blank again.
     */
    @Composable
    fun shown(activity: WorkActivity, running: Boolean, online: Boolean): ShownWorkLine {
        // A run still going may be long, and is not summed up until it ends.
        if (running) return ShownWorkLine(activity.now, true)
        if (!activity.folded) return ShownWorkLine(activity.line, true)
        val done = reading(activity).value as? Reading.Done
        var seen by remember { mutableStateOf(false) }
        val ready = seen || done != null || !opening || !online
        if (ready && !seen) seen = true
        return ShownWorkLine(done?.line ?: activity.line, ready)
    }

    companion object {
        /** How many rows are read ahead each way: several screens, so a fling lands on words. */
        const val AHEAD = 20

        /** How many runs are read at once. */
        const val READERS = 4

        /** How long the first lines of a thread may wait for their words. */
        const val OPENING_MILLIS = 1_000L
    }
}

/** The lines of the thread [list] shows, whose rows start after [lead] others. */
@Composable
internal fun rememberWorkLines(
    store: ThreadStore,
    key: ThreadKey,
    list: LazyListState,
    rows: List<WorkActivity?>,
    lead: Int,
    /** Whether the computer can say what a run did, which an older or absent one cannot. */
    readable: Boolean,
): WorkLines {
    val lines =
        remember(store, key) {
            WorkLines(
                known = { store.knownWorkLine(key, it) },
                readable = store::canReadWorkLine,
                read = { store.readWorkLine(key, it) },
            )
        }
    lines.Follow(list, rows, lead, readable)
    return lines
}

/** Reads the lines of [rows] around what [list] shows, and ends the opening. */
@Composable
internal fun WorkLines.Follow(
    list: LazyListState,
    rows: List<WorkActivity?>,
    lead: Int,
    readable: Boolean,
) {
    val lines = this
    SideEffect { if (lines.rows !== rows) lines.rows = rows }
    val before by rememberUpdatedState(lead)
    val visible by
        remember(list) {
            derivedStateOf {
                val shown = list.layoutInfo.visibleItemsInfo
                if (shown.isEmpty()) null
                else shown.first().index - before..shown.last().index - before
            }
        }
    if (readable) LaunchedEffect(lines) { lines.readAround { visible } }
    LaunchedEffect(lines) {
        snapshotFlow { !lines.opening || lines.rows.any { it != null } && visible != null }
            .first { it }
        if (!lines.opening) return@LaunchedEffect
        delay(WorkLines.OPENING_MILLIS)
        lines.opening = false
    }
    LaunchedEffect(lines, list) {
        list.interactionSource.interactions.first { it is DragInteraction.Start }
        lines.opening = false
    }
}
