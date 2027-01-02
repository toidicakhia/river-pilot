package ai.river.pilot.ui

import ai.river.pilot.AppModel
import ai.river.pilot.R
import ai.river.pilot.kit.Action
import ai.river.pilot.kit.BodyPart
import ai.river.pilot.kit.HostState
import ai.river.pilot.kit.Item
import ai.river.pilot.kit.ItemKind
import ai.river.pilot.kit.PartText
import ai.river.pilot.kit.ThreadKey
import ai.river.pilot.kit.ThreadStore
import ai.river.pilot.kit.ToolKind
import ai.river.pilot.kit.TranscriptEntry
import ai.river.pilot.kit.TurnReading
import ai.river.pilot.kit.WorkStep
import ai.river.pilot.kit.canCancelTool
import ai.river.pilot.kit.failedCommand
import ai.river.pilot.kit.fields
import ai.river.pilot.kit.heading
import ai.river.pilot.kit.owner
import ai.river.pilot.kit.threadTitle
import ai.river.pilot.kit.title
import ai.river.pilot.kit.workPreviews
import androidx.compose.foundation.background
import androidx.compose.foundation.border
import androidx.compose.foundation.clickable
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.PaddingValues
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.fillMaxSize
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.heightIn
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.layout.size
import androidx.compose.foundation.lazy.LazyColumn
import androidx.compose.foundation.lazy.items
import androidx.compose.foundation.lazy.rememberLazyListState
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.foundation.text.selection.SelectionContainer
import androidx.compose.material.icons.automirrored.filled.List
import androidx.compose.material.icons.filled.Edit
import androidx.compose.material3.CircularProgressIndicator
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.Text
import androidx.compose.material3.TextButton
import androidx.compose.runtime.Composable
import androidx.compose.runtime.LaunchedEffect
import androidx.compose.runtime.getValue
import androidx.compose.runtime.key
import androidx.compose.runtime.mutableIntStateOf
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.produceState
import androidx.compose.runtime.remember
import androidx.compose.runtime.rememberCoroutineScope
import androidx.compose.runtime.rememberUpdatedState
import androidx.compose.runtime.saveable.rememberSaveable
import androidx.compose.runtime.setValue
import androidx.compose.runtime.snapshotFlow
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.draw.clip
import androidx.compose.ui.platform.testTag
import androidx.compose.ui.res.pluralStringResource
import androidx.compose.ui.res.stringResource
import androidx.compose.ui.semantics.Role
import androidx.compose.ui.semantics.contentDescription
import androidx.compose.ui.semantics.semantics
import androidx.compose.ui.semantics.stateDescription
import androidx.compose.ui.text.font.FontFamily
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.text.style.TextOverflow
import androidx.compose.ui.unit.dp
import androidx.lifecycle.compose.collectAsStateWithLifecycle
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.flow.distinctUntilChanged
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.launch
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive

/** What the work details show for one run of work a `turns` row summed up. */
private sealed interface RunDetails {
    data object Loading : RunDetails

    data class Loaded(val items: List<Item>) : RunDetails

    data object Failed : RunDetails
}

internal sealed interface WorkRow {
    val id: String

    data class Step(val item: Item) : WorkRow {
        override val id: String
            get() = item.id
    }

    data class Loading(val run: Item) : WorkRow {
        override val id: String
            get() = "loading-${run.id}"
    }

    data class Failed(val run: Item) : WorkRow {
        override val id: String
            get() = "failed-${run.id}"
    }
}

/**
 * The tool calls and reasoning one "Working" row stands for. A run the host summed up is read here,
 * as headers: each call with its arguments, and its output only when the reader asks.
 */
@Composable
internal fun workRows(
    store: ThreadStore,
    key: ThreadKey,
    members: List<Item>,
    attempt: Int,
): List<WorkRow> {
    val held = members.filter { it.work == null }.mapTo(HashSet()) { it.id }
    val rows = mutableListOf<WorkRow>()
    for (run in members) {
        val through = run.work?.through
        if (through == null) {
            rows += WorkRow.Step(run)
            continue
        }
        // A growing range replaces the previous read, including its cached headers.
        key(key, run.id, run.seq, through) {
            val details by
                produceState<RunDetails>(RunDetails.Loading, attempt) {
                    if (value is RunDetails.Loaded) return@produceState
                    value = RunDetails.Loading
                    value =
                        try {
                            RunDetails.Loaded(store.workItems(key, run))
                        } catch (cancelled: CancellationException) {
                            throw cancelled
                        } catch (failure: Exception) {
                            store.error.value = failure.message
                            RunDetails.Failed
                        }
                }
            when (val read = details) {
                is RunDetails.Loaded ->
                    for (item in read.items) {
                        // Prefer the live item to a compact header for that same step.
                        if (item.id !in held) rows += WorkRow.Step(item)
                    }
                RunDetails.Failed -> rows += WorkRow.Failed(run)
                RunDetails.Loading -> rows += WorkRow.Loading(run)
            }
        }
    }
    return rows.distinctBy { it.id }
}

@Composable
internal fun WorkSheet(
    model: AppModel,
    key: ThreadKey,
    work: TranscriptEntry.Work,
    inspectedStep: String? = null,
    onDismiss: () -> Unit,
) {
    val store = model.store
    val transcript by
        remember(store, key) { store.observeTranscript(key) }
            .collectAsStateWithLifecycle(store.transcript(key))
    val hosts by store.hosts.collectAsStateWithLifecycle()
    // The group grows and regroups while the agent works: follow it by the items it started with.
    val current =
        transcript.entries.firstOrNull { it.id == work.id } as? TranscriptEntry.Work
            ?: transcript.entries.filterIsInstance<TranscriptEntry.Work>().firstOrNull { entry ->
                work.itemIds.any(entry::contains)
            }
    val ids = (current ?: work).itemIds.toSet()
    val members = transcript.items.filter { it.id in ids }
    var attempt by remember(key) { mutableIntStateOf(0) }
    val rows = workRows(store, key, members, attempt)
    val running =
        (current ?: work).running && store.host(key.host)?.thread(key.thread)?.isRunning == true
    val entry = current ?: work
    WorkSheetContent(
        members,
        rows,
        entry,
        running,
        onDismiss,
        retry = { attempt++ },
        savedAnchor =
            store.workDetailAnchor(key, entry.id)
                ?: transcript.scrollAnchor?.takeIf { it.entryId == entry.id }?.itemId,
        onAnchor = { visibleId ->
            store.setWorkDetailAnchor(key, entry.id, visibleId)
            if (visibleId in entry.itemIds) store.setTranscriptAnchor(key, entry.id, visibleId)
        },
    ) { item ->
        if (item.kind == ItemKind.Tool && item.tool != null) {
            ToolDetail(store, key, item, initiallyExpanded = item.id == inspectedStep)
        } else {
            val bytes = item.textBytes.takeUnless { item.isQuestionReply }
            // Another length is another text: what was read of the old one goes with its read.
            var whole by remember(item.id, bytes) { mutableStateOf<String?>(null) }
            val shown = whole?.let { item.copy(text = it, textBytes = null) } ?: item
            MessageView(
                shown,
                key.host,
                store,
                model.drafts,
                item.from?.let { hosts.threadTitle(it) },
            ) {
                onDismiss()
                model.open(ThreadKey(store.hosts.value.owner(it, key.host), it))
            }
            if (bytes != null)
                key(item.id, bytes) {
                    RestOfPart(
                        store,
                        key,
                        item.id,
                        BodyPart.Text,
                        bytes,
                        stringResource(R.string.work_show_all),
                    ) {
                        whole = it
                    }
                }
        }
    }
}

@Composable
internal fun WorkSheetContent(
    members: List<Item>,
    rows: List<WorkRow>,
    entry: TranscriptEntry.Work,
    running: Boolean,
    onDismiss: () -> Unit,
    retry: () -> Unit,
    savedAnchor: String?,
    onAnchor: (String) -> Unit,
    step: @Composable (Item) -> Unit,
) {
    val duration = remember(members) { TurnReading.WorkActivity(members).duration }
    val title =
        when {
            running -> stringResource(R.string.work_title)
            duration == null -> stringResource(R.string.work_done)
            else -> stringResource(R.string.work_done_in, duration)
        }
    PilotSheet(onDismiss = onDismiss, expandable = true, fillViewport = true) {
        val close = stringResource(R.string.work_close)
        SheetHeader(
            title,
            onNavigate = onDismiss,
            navigationModifier = Modifier.semantics { contentDescription = close },
        )
        val workListState = rememberLazyListState()
        val entryId = entry.id
        val currentRows by rememberUpdatedState(rows)
        val saveAnchor by rememberUpdatedState(onAnchor)
        val rowIds = remember(rows) { rows.map { it.id } }
        val isReloading = remember(rows) { rows.any { it is WorkRow.Loading } }
        val currentReloading by rememberUpdatedState(isReloading)
        var needsRestore by remember(entryId) { mutableStateOf(true) }
        val currentNeedsRestore by rememberUpdatedState(needsRestore)
        val currentSavedAnchor by rememberUpdatedState(savedAnchor)
        LaunchedEffect(entryId, isReloading) {
            // Re-arm restoration whenever a run's range grows and its steps temporarily reload.
            if (isReloading) needsRestore = true
        }
        LaunchedEffect(entryId, rowIds, savedAnchor, needsRestore, isReloading) {
            if (!needsRestore) return@LaunchedEffect
            if (savedAnchor == null) {
                needsRestore = false
                return@LaunchedEffect
            }
            val targetIndex = currentRows.indexOfFirst { it.id == savedAnchor }
            if (targetIndex >= 0) {
                workListState.scrollToItem(targetIndex)
                needsRestore = false
            } else if (!isReloading) {
                // Reload finished and the previously saved step is gone; resume normal tracking.
                needsRestore = false
            }
        }
        LaunchedEffect(entryId, workListState) {
            snapshotFlow {
                    val index = workListState.firstVisibleItemIndex
                    val offset = workListState.firstVisibleItemScrollOffset
                    index to offset
                }
                .collect { (index, _) ->
                    // Never overwrite the saved anchor while any run is reloading (clamping onto
                    // a surviving step would replace the restore target) or before a pending
                    // restore finishes.
                    if (currentReloading || (currentNeedsRestore && currentSavedAnchor != null))
                        return@collect
                    val row = currentRows.getOrNull(index) as? WorkRow.Step ?: return@collect
                    saveAnchor(row.id)
                }
        }
        LazyColumn(
            Modifier.fillMaxSize().testTag("work-details"),
            state = workListState,
            contentPadding = PaddingValues(16.dp),
            verticalArrangement = Arrangement.spacedBy(16.dp),
        ) {
            items(rows, key = { it.id }) { row ->
                when (row) {
                    is WorkRow.Loading ->
                        Row(
                            Modifier.fillMaxWidth().testTag("work-loading-${row.run.id}"),
                            horizontalArrangement = Arrangement.spacedBy(8.dp),
                            verticalAlignment = Alignment.CenterVertically,
                        ) {
                            CircularProgressIndicator(Modifier.size(12.dp), strokeWidth = 2.dp)
                            Text(
                                pluralStringResource(
                                    R.plurals.work_loading_steps,
                                    row.run.work?.events ?: 0,
                                    row.run.work?.events ?: 0,
                                ),
                                style = MaterialTheme.typography.bodySmall,
                                color = MaterialTheme.colorScheme.onSurfaceVariant,
                            )
                        }
                    is WorkRow.Failed ->
                        Column(Modifier.fillMaxWidth().testTag("work-failed-${row.run.id}")) {
                            Text(
                                stringResource(R.string.work_steps_failed),
                                style = MaterialTheme.typography.bodySmall,
                                color = MaterialTheme.colorScheme.error,
                            )
                            TextButton(onClick = retry) {
                                Text(stringResource(R.string.work_retry))
                            }
                        }
                    is WorkRow.Step -> {
                        val item = row.item
                        Column(
                            Modifier.fillMaxWidth().testTag("work-detail-${item.id}"),
                            verticalArrangement = Arrangement.spacedBy(6.dp),
                        ) {
                            if (item.kind != ItemKind.Tool || item.tool == null) {
                                Text(
                                    item.kind.name,
                                    style = MaterialTheme.typography.labelMedium,
                                    fontWeight = FontWeight.SemiBold,
                                    color = MaterialTheme.colorScheme.onSurfaceVariant,
                                )
                            }
                            step(item)
                        }
                    }
                }
            }
        }
    }
}

@Composable
internal fun ToolDetail(
    store: ThreadStore,
    key: ThreadKey,
    step: Item,
    expansion: WorkExpansion? = null,
    initiallyExpanded: Boolean = false,
    lone: Boolean = false,
) {
    ToolDetailContent(
        key,
        step,
        expansion,
        initiallyExpanded,
        lone,
        cancel = { CancelCall(store, key, step.id) },
    ) { bytes, expanded, onRead ->
        RestOfPart(
            store,
            key,
            step.id,
            BodyPart.Output,
            bytes,
            stringResource(R.string.work_show_output),
            visible = expanded,
            onText = onRead,
        )
    }
}

@Composable
private fun CancelCall(store: ThreadStore, key: ThreadKey, id: String) {
    fun availability(host: HostState?): Boolean? {
        val snapshot = host?.snapshot ?: return null
        val live =
            snapshot.items.firstOrNull { it.id == id && it.threadId == key.thread } ?: return null
        if (!live.canCancelTool(host.thread(key.thread)?.runningTools)) return null
        return host.hasCurrentSnapshot
    }
    val enabled by
        remember(store, key, id) {
                store.observeHost(key.host).map(::availability).distinctUntilChanged()
            }
            .collectAsStateWithLifecycle(
                remember(store, key, id) { availability(store.host(key.host)) }
            )
    if (enabled == null) return
    HostActionButton(
        stringResource(R.string.conversation_cancel_tool),
        stringResource(R.string.conversation_cancelling),
        "cancel-tool-$id",
        enabled = enabled == true,
    ) {
        availability(store.host(key.host)) == true &&
            store.act(key.host, Action.CancelTool(key.thread, id))
    }
}

/** `lone` is the only step of its line, which already names it, so only what it did shows. */
@Composable
internal fun ToolDetailContent(
    key: ThreadKey,
    step: Item,
    expansion: WorkExpansion? = null,
    initiallyExpanded: Boolean = false,
    lone: Boolean = false,
    cancel: @Composable () -> Unit = {},
    readMore: @Composable (Long, Boolean, (String) -> Unit) -> Unit,
) {
    val item = step.id
    val tool = checkNotNull(step.tool)
    val kind = ToolKind.from(tool.name)
    val command = kind == ToolKind.Command && tool.name != "code_execution"
    val inline = expansion != null
    val sheet =
        if (!inline)
            rememberSaveable(key.host, key.thread, item) { mutableStateOf(initiallyExpanded) }
        else null
    val expanded =
        lone ||
            (expansion?.isOpen(item, command && step.isToolInFlight) ?: checkNotNull(sheet).value)
    val heading =
        remember(tool.name, tool.arguments, step.state, inline) {
            tool.heading(step.isToolInFlight, preferCommand = !inline)
        }
    val title = heading.text
    val exit = tool.exitCode?.takeIf { command && !step.isToolInFlight }
    val failed = if (inline) step.failedCommand else exit != null && exit != 0
    val state = stringResource(if (expanded) R.string.work_expanded else R.string.work_collapsed)
    val edit = inline && kind == ToolKind.Edit
    val card = !inline && command
    val headerCut =
        expanded &&
            (tool.fromHeader || (tool.output == null && tool.outputBytes != null)) &&
            remember(tool.arguments) { tool.arguments.hasCutString() }
    val previews =
        if (inline && expanded)
            remember(tool.name, tool.arguments, headerCut) {
                val fields = tool.workPreviews()
                if (headerCut) fields.map { it.copy(clipped = true) } else fields
            }
        else emptyList()
    val shape = RoundedCornerShape(8.dp)
    val surface = if (failed) MaterialTheme.colorScheme.errorContainer else ConversationColors.card
    Column(
        if (card)
            Modifier.fillMaxWidth()
                .clip(shape)
                .background(surface)
                .border(0.5.dp, RiverPilotPalette.border, shape)
        else Modifier.fillMaxWidth()
    ) {
        val open =
            foldClick(expanded) {
                if (expansion != null) expansion.set(item, !expanded)
                else checkNotNull(sheet).value = !expanded
            }
        val body =
            lone && (previews.isNotEmpty() || tool.output != null || tool.outputBytes != null)
        if (inline && !body)
            StepRow(
                WorkStep.of(tool.name),
                heading.did,
                expanded,
                open,
                Modifier.testTag("inline-tool-$item"),
                heading.subject,
            ) {
                if (command) CommandEnd(step, expanded, exit, failed)
            }
        else if (!inline) {
            val disclosure =
                Modifier.testTag("tool-disclosure-$item")
                    .clickable(role = Role.Button, onClick = open)
                    .heightIn(min = RiverPilotMetrics.touchTarget)
                    .semantics { stateDescription = state }
            Row(
                disclosure
                    .fillMaxWidth()
                    .then(
                        if (card) Modifier.padding(horizontal = 12.dp, vertical = 6.dp)
                        else Modifier
                    ),
                verticalAlignment = Alignment.CenterVertically,
                horizontalArrangement = Arrangement.spacedBy(8.dp),
            ) {
                val tint =
                    if (failed) MaterialTheme.colorScheme.onErrorContainer
                    else MaterialTheme.colorScheme.onSurfaceVariant
                StepIcon(WorkStep.of(tool.name), tint, 20.dp)
                Text(
                    title,
                    modifier = Modifier.weight(1f),
                    color = if (failed) tint else RiverPilotPalette.primaryText,
                    style = MaterialTheme.typography.bodyMedium,
                    maxLines = if (command) 2 else 1,
                    overflow = TextOverflow.Ellipsis,
                )
                if (exit != null)
                    Text(
                        stringResource(R.string.work_command_exit, exit),
                        style =
                            MaterialTheme.typography.bodySmall.copy(
                                fontFamily = FontFamily.Monospace
                            ),
                        color = tint,
                    )
                StepChevron(expanded, tint)
            }
        }
        // Outside the inset only while closed, when it draws nothing but keeps what was read.
        Column(
            if (inline && expanded)
                Modifier.fillMaxWidth()
                    .padding(horizontal = 12.dp)
                    .padding(top = if (body) 12.dp else 0.dp, bottom = 12.dp)
                    .clip(RoundedCornerShape(10.dp))
                    .background(RiverPilotPalette.colors.code)
            else if (expanded) Modifier.padding(top = 4.dp) else Modifier,
            verticalArrangement = Arrangement.spacedBy(4.dp),
        ) {
            val bytes = tool.outputBytes ?: 0
            var read by remember(item, bytes) { mutableStateOf<String?>(null) }
            val output = tool.output ?: read
            if (expanded) {
                if (inline) {
                    for (preview in previews) {
                        when {
                            command && preview.label == "command" ->
                                SelectionContainer {
                                    Text(
                                        "$ " + preview.lines.joinToString("\n") { it.text },
                                        Modifier.fillMaxWidth()
                                            .padding(horizontal = 12.dp)
                                            .padding(top = 10.dp, bottom = 6.dp),
                                        style = MaterialTheme.typography.bodySmall,
                                        fontFamily = FontFamily.Monospace,
                                        color = RiverPilotPalette.primaryText,
                                    )
                                }
                            command &&
                                preview.label == "description" &&
                                !preview.clipped &&
                                preview.lines.singleOrNull()?.text == title -> Unit
                            else -> ArgumentPreview(item, preview, expansion.takeIf { edit })
                        }
                    }
                    if (
                        !headerCut &&
                            (previews.any { it.clipped } ||
                                (previews.isEmpty() &&
                                    tool.output == null &&
                                    tool.outputBytes == null))
                    )
                        Note(stringResource(R.string.chat_work_preview))
                } else {
                    for ((name, value) in remember(tool.arguments) { tool.fields() }) {
                        key(name) { ToolField(name, value) }
                    }
                }
                // An edit preview describes the request, not the outcome. Even refused edits
                // complete.
                output
                    ?.takeIf { it.isNotEmpty() }
                    ?.let {
                        ToolField(
                            stringResource(R.string.work_output).takeUnless { inline && command },
                            it,
                            Modifier.testTag("tool-output-$item"),
                            failed = inline && failed,
                        )
                    }
            }
            // A header cuts each argument string at 1 KiB.
            if (headerCut) {
                Text(
                    stringResource(R.string.work_arguments_preview),
                    style = MaterialTheme.typography.bodySmall,
                    color = MaterialTheme.colorScheme.onSurfaceVariant,
                )
            }
            // A header carries the call without its output, which is read when the reader asks for
            // it.
            if (tool.output == null && bytes > 0)
                key(item, bytes) { readMore(bytes, expanded) { read = it } }
            if (step.isToolInFlight && (expanded || !inline)) cancel()
        }
    }
}

/** How a command ended: what it took, and its exit status once the reader opens it. */
@Composable
private fun CommandEnd(step: Item, expanded: Boolean, exit: Int?, failed: Boolean) {
    if (step.isToolInFlight) {
        CircularProgressIndicator(
            Modifier.size(12.dp),
            color = RiverPilotPalette.muted,
            strokeWidth = 1.5.dp,
        )
        return
    }
    val duration =
        remember(step.at, step.doneAt) { TurnReading.commandDuration(step.at, step.doneAt) }
    val text =
        when {
            exit != null && expanded -> stringResource(R.string.work_inline_exit, exit)
            failed -> stringResource(R.string.work_failed)
            else -> duration ?: return
        }
    Text(
        text,
        style = MaterialTheme.typography.bodySmall.copy(fontFeatureSettings = "tnum"),
        color = if (failed) RiverPilotPalette.error else RiverPilotPalette.muted,
        maxLines = 1,
    )
}

/**
 * A button that reads `part` of `item` a chunk at a time and hands `onText` everything read so far.
 * It stays, as "Show more", while a chunk follows the ones read. The caller wraps it in `key(item,
 * bytes)`, so a text of another length starts over and ends the read in flight.
 */
@Composable
private fun RestOfPart(
    store: ThreadStore,
    key: ThreadKey,
    item: String,
    part: BodyPart,
    bytes: Long,
    label: String,
    visible: Boolean = true,
    onText: (String) -> Unit,
) {
    val scope = rememberCoroutineScope()
    var read by remember { mutableStateOf(PartText()) }
    var loading by remember { mutableStateOf(false) }
    var error by remember { mutableStateOf<Int?>(null) }
    // Keep a requested read and its cursor alive if the reader collapses this row.
    if (!visible) return
    val offset = read.next
    error?.let {
        Text(
            stringResource(it),
            style = MaterialTheme.typography.bodySmall,
            color = MaterialTheme.colorScheme.error,
        )
    }
    if (offset == null) return
    TextButton(
        enabled = !loading,
        onClick = {
            loading = true
            error = null
            scope.launch {
                try {
                    read = read.add(store.body(key, item, part, offset))
                    onText(read.text)
                    if (read.restarted) error = R.string.work_content_changed
                } catch (cancelled: CancellationException) {
                    throw cancelled
                } catch (failure: Exception) {
                    store.error.value = failure.message
                    error = R.string.work_body_failed
                } finally {
                    loading = false
                }
            }
        },
        modifier = Modifier.testTag("rest-${part.wire}-$item"),
    ) {
        val size = byteSize(bytes)
        Text(
            when {
                loading -> stringResource(R.string.work_loading)
                offset == 0L -> stringResource(R.string.work_load_size, label, size)
                else -> stringResource(R.string.work_show_more, byteSize(offset), size)
            },
            style = MaterialTheme.typography.bodySmall,
        )
    }
}

@Composable
private fun ToolField(
    label: String?,
    value: String,
    modifier: Modifier = Modifier,
    failed: Boolean = false,
) {
    var showAll by rememberSaveable(label) { mutableStateOf(false) }
    // Output mostly ends in a line break, which would stand as an empty line under it.
    val whole = remember(value) { value.trimEnd().ifEmpty { value } }
    val preview =
        remember(whole) {
            if (whole.length <= 1200) null
            else whole.take(1200).let { it.substringBeforeLast('\n', it).ifBlank { it } }
        }
    Column(
        modifier
            .fillMaxWidth()
            .then(
                // A command's output follows it in the same inset.
                if (label == null) Modifier.padding(start = 12.dp, end = 12.dp, bottom = 10.dp)
                else
                    Modifier.background(
                            MaterialTheme.colorScheme.surfaceContainer,
                            RoundedCornerShape(8.dp),
                        )
                        .padding(10.dp)
            ),
        verticalArrangement = Arrangement.spacedBy(4.dp),
    ) {
        if (label != null)
            Text(
                label,
                style = MaterialTheme.typography.labelSmall,
                color = MaterialTheme.colorScheme.onSurfaceVariant,
            )
        SelectionContainer {
            Text(
                if (showAll || preview == null) whole else preview,
                color =
                    if (failed) RiverPilotPalette.error
                    else if (label == null) RiverPilotPalette.muted
                    else RiverPilotPalette.primaryText,
                style = MaterialTheme.typography.bodySmall,
                fontFamily = FontFamily.Monospace,
            )
        }
        if (preview != null && !showAll) {
            TextButton(onClick = { showAll = true }) {
                Text(stringResource(R.string.work_show_all))
            }
        }
    }
}

/**
 * Whether a string in `this` is as long as a header's cut leaves one: 1 KiB, less the bytes of a
 * character it would have split.
 */
private fun JsonElement.hasCutString(): Boolean =
    when (this) {
        is JsonPrimitive -> isString && content.toByteArray(Charsets.UTF_8).size in 1021..1024
        is JsonArray -> any { it.hasCutString() }
        is JsonObject -> values.any { it.hasCutString() }
    }

@Composable
private fun byteSize(bytes: Long): String =
    when {
        bytes < 1024 -> stringResource(R.string.work_bytes, bytes)
        bytes < 1024 * 1024 -> stringResource(R.string.work_kilobytes, bytes / 1024)
        else -> stringResource(R.string.work_megabytes, bytes / (1024 * 1024))
    }
