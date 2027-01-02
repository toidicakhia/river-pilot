package ai.river.pilot.ui

import ai.river.pilot.R
import ai.river.pilot.kit.Item
import ai.river.pilot.kit.ItemKind
import ai.river.pilot.kit.ItemState
import ai.river.pilot.kit.ThreadKey
import ai.river.pilot.kit.ThreadStore
import ai.river.pilot.kit.ToolKind
import ai.river.pilot.kit.WorkPreview
import ai.river.pilot.kit.WorkStep
import ai.river.pilot.kit.readPath
import androidx.compose.foundation.background
import androidx.compose.foundation.border
import androidx.compose.foundation.clickable
import androidx.compose.foundation.horizontalScroll
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.ColumnScope
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.fillMaxSize
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.heightIn
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.layout.size
import androidx.compose.foundation.rememberScrollState
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.foundation.text.selection.SelectionContainer
import androidx.compose.foundation.verticalScroll
import androidx.compose.material.icons.Icons
import androidx.compose.material.icons.filled.Close
import androidx.compose.material.icons.filled.Search
import androidx.compose.material3.HorizontalDivider
import androidx.compose.material3.Icon
import androidx.compose.material3.IconButton
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.Text
import androidx.compose.material3.TextButton
import androidx.compose.runtime.Composable
import androidx.compose.runtime.LaunchedEffect
import androidx.compose.runtime.MutableState
import androidx.compose.runtime.getValue
import androidx.compose.runtime.key
import androidx.compose.runtime.mutableIntStateOf
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.produceState
import androidx.compose.runtime.remember
import androidx.compose.runtime.saveable.mapSaver
import androidx.compose.runtime.saveable.rememberSaveable
import androidx.compose.runtime.setValue
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.draw.clip
import androidx.compose.ui.draw.drawBehind
import androidx.compose.ui.geometry.Offset
import androidx.compose.ui.geometry.Size
import androidx.compose.ui.graphics.Color
import androidx.compose.ui.platform.LocalDensity
import androidx.compose.ui.platform.testTag
import androidx.compose.ui.res.painterResource
import androidx.compose.ui.res.pluralStringResource
import androidx.compose.ui.res.stringResource
import androidx.compose.ui.semantics.Role
import androidx.compose.ui.semantics.semantics
import androidx.compose.ui.semantics.stateDescription
import androidx.compose.ui.text.SpanStyle
import androidx.compose.ui.text.TextLayoutResult
import androidx.compose.ui.text.buildAnnotatedString
import androidx.compose.ui.text.font.FontFamily
import androidx.compose.ui.text.style.TextOverflow
import androidx.compose.ui.text.withStyle
import androidx.compose.ui.unit.dp
import androidx.compose.ui.unit.sp
import androidx.compose.ui.window.Dialog
import androidx.compose.ui.window.DialogProperties
import kotlinx.coroutines.CancellationException

// Limit raw steps before grouping: opening a run of hundreds of reads must stay cheap.
private const val INLINE_STEPS = 12

/** Retain only the reader's choices, not composed rows, fetched output or decoded previews. */
internal class WorkExpansion(initial: Map<String, Boolean> = emptyMap()) {
    private var choices by mutableStateOf(initial)

    // The inspected edit can move out of the inline window as new steps arrive.
    class Zoom(val itemId: String, val preview: WorkPreview, val wrap: MutableState<Boolean>)

    var zoom by mutableStateOf<Zoom?>(null)

    fun isOpen(id: String, default: Boolean = false) = choices["step:$id"] ?: default

    fun set(id: String, open: Boolean) = update(listOf("step:$id"), open)

    private fun update(ids: List<String>, open: Boolean) {
        val next = LinkedHashMap(choices)
        for (id in ids) {
            next.remove(id)
            next[id] = open
        }
        while (next.size > INLINE_STEPS * 2) next.remove(next.keys.first())
        choices = next
    }

    // A lone read can become a group, and its first member can scroll out of the inline window.
    fun explorationOpen(items: List<Item>) =
        items.firstNotNullOfOrNull { choices["run:${it.id}"] } ?: items.any { isOpen(it.id) }

    fun setExploration(items: List<Item>, open: Boolean) {
        update(items.map { "run:${it.id}" }, open)
    }

    companion object {
        val saver =
            mapSaver<WorkExpansion>(
                save = { it.choices },
                restore = { saved -> WorkExpansion(saved.mapValues { it.value == true }) },
            )
    }
}

@Composable
internal fun InlineWork(
    expansion: WorkExpansion,
    store: ThreadStore,
    thread: ThreadKey,
    members: List<Item>,
    showAll: () -> Unit,
) {
    var attempt by remember { mutableIntStateOf(0) }
    val recent = remember(members) { members.takeLast(INLINE_STEPS) }
    val rows = workRows(store, thread, recent, attempt)
    InlineWorkContent(
        expansion,
        rows,
        members.size,
        showAll,
        retry = { attempt++ },
        tool = { step, lone -> ToolDetail(store, thread, step, expansion, lone = lone) },
        readFullText = { store.fullText(thread, it) },
    )
}

private fun WorkRow.explorationItem(): Item? {
    val item = (this as? WorkRow.Step)?.item ?: return null
    if (item.kind != ItemKind.Tool) return null
    val tool = item.tool ?: return null
    return when (ToolKind.from(tool.name)) {
        ToolKind.Read -> item.takeIf { tool.name == "read_file" || tool.name == "view_image" }
        ToolKind.Search,
        ToolKind.Web -> item
        else -> null
    }
}

@Composable
internal fun InlineWorkContent(
    expansion: WorkExpansion,
    rows: List<WorkRow>,
    memberCount: Int,
    showAll: () -> Unit,
    retry: () -> Unit,
    tool: @Composable (Item, Boolean) -> Unit,
    readFullText: suspend (Item) -> String,
) {
    val clipped = memberCount > INLINE_STEPS || rows.size > INLINE_STEPS
    val lone = !clipped && rows.size == 1
    // A step on show stays open when the next one gives it a row of its own.
    if (lone) LaunchedEffect(rows[0].id) { expansion.set(rows[0].id, true) }
    val shape = RoundedCornerShape(14.dp)
    Column(
        Modifier.fillMaxWidth()
            .clip(shape)
            .background(ConversationColors.card)
            .border(1.dp, RiverPilotPalette.border, shape)
            .testTag("inline-work")
    ) {
        if (clipped)
            TextButton(onClick = showAll, modifier = Modifier.padding(horizontal = 4.dp)) {
                Text(stringResource(R.string.chat_more_steps))
            }
        val first = (rows.size - INLINE_STEPS).coerceAtLeast(0)
        // Keep each tool at the same keyed call site when a second read adds an
        // exploration header. Moving it into another Column loses its body reader.
        var end = first
        var groupOpen = false
        for (index in first until rows.size) {
            val row = rows[index]
            if ((index > first || clipped) && (index >= end || groupOpen))
                HorizontalDivider(color = RiverPilotPalette.border)
            if (index >= end && row.explorationItem() != null) {
                end = index + 1
                while (end < rows.size && rows[end].explorationItem() != null) end++
                if (end > index + 1) {
                    val range = rows.subList(index, end)
                    val items = remember(range) { range.map { (it as WorkRow.Step).item } }
                    groupOpen = expansion.explorationOpen(items)
                    key("exploration", row.id) { Exploration(items, expansion, groupOpen) }
                } else end = index
            }
            val grouped = index < end
            if (grouped && !groupOpen) continue
            key(row.id) {
                when (row) {
                    is WorkRow.Loading -> Aside { Note(stringResource(R.string.work_loading)) }
                    is WorkRow.Failed ->
                        Aside {
                            Note(stringResource(R.string.work_steps_failed))
                            TextButton(onClick = retry) {
                                Text(stringResource(R.string.work_retry))
                            }
                        }
                    is WorkRow.Step -> {
                        val step = row.item
                        when {
                            step.kind == ItemKind.Tool && step.tool != null ->
                                Column(if (grouped) Modifier.padding(start = 20.dp) else Modifier) {
                                    tool(step, lone)
                                }
                            step.kind == ItemKind.Error ->
                                Aside { TranscriptError(step) { readFullText(step) } }
                            step.kind == ItemKind.Reasoning ->
                                InlineReasoning(step, expansion, lone, readFullText)
                            else ->
                                Aside {
                                    Note(step.kind.name)
                                    SelectionContainer {
                                        Text(
                                            step.shownText.take(1200),
                                            maxLines = 6,
                                            overflow = TextOverflow.Ellipsis,
                                            style = MaterialTheme.typography.bodyMedium,
                                        )
                                    }
                                }
                        }
                    }
                }
            }
        }
    }
}

/** What stands in the list without being a step to open. */
@Composable
private fun Aside(content: @Composable ColumnScope.() -> Unit) {
    Column(Modifier.fillMaxWidth().padding(12.dp), content = content)
}

/** One step: what it did, and at the end how it went. The arrow stays beside the words. */
@Composable
internal fun StepRow(
    step: WorkStep,
    did: String,
    expanded: Boolean,
    toggle: () -> Unit,
    modifier: Modifier = Modifier,
    subject: String = "",
    subjectColor: Color = RiverPilotPalette.primaryText,
    end: @Composable () -> Unit = {},
) {
    val state = stringResource(if (expanded) R.string.work_expanded else R.string.work_collapsed)
    Row(
        modifier
            .fillMaxWidth()
            .clickable(
                interactionSource = null,
                indication = null,
                role = Role.Button,
                onClick = toggle,
            )
            .heightIn(min = RiverPilotMetrics.touchTarget)
            .padding(horizontal = 12.dp)
            .semantics { stateDescription = state },
        verticalAlignment = Alignment.CenterVertically,
        horizontalArrangement = Arrangement.spacedBy(8.dp),
    ) {
        StepIcon(step)
        Row(
            Modifier.weight(1f),
            verticalAlignment = Alignment.CenterVertically,
            horizontalArrangement = Arrangement.spacedBy(6.dp),
        ) {
            Text(
                did,
                if (subject.isEmpty()) Modifier.weight(1f, fill = false) else Modifier,
                style = workText,
                color = RiverPilotPalette.muted,
                maxLines = 1,
                overflow = TextOverflow.Ellipsis,
            )
            if (subject.isNotEmpty())
                Text(
                    subject,
                    Modifier.weight(1f, fill = false),
                    style = workText,
                    color = subjectColor,
                    maxLines = 1,
                    overflow = TextOverflow.Ellipsis,
                )
            StepChevron(expanded)
        }
        end()
    }
}

@Composable
private fun Exploration(items: List<Item>, expansion: WorkExpansion, expanded: Boolean) {
    val files =
        remember(items) {
            items
                .mapNotNull { item ->
                    item.tool
                        ?.takeIf { ToolKind.from(it.name) == ToolKind.Read }
                        ?.let { it.readPath() ?: item.id }
                }
                .distinct()
                .size
        }
    val searches = items.count { ToolKind.from(checkNotNull(it.tool).name) != ToolKind.Read }
    val counts =
        listOfNotNull(
                if (files > 0) pluralStringResource(R.plurals.work_files, files, files) else null,
                if (searches > 0) pluralStringResource(R.plurals.work_searches, searches, searches)
                else null,
            )
            .joinToString(" · ")
    val title =
        stringResource(
            if (items.any { it.isToolInFlight }) R.string.work_exploring
            else R.string.work_explored,
            counts,
        )
    StepRow(
        WorkStep.Search,
        title,
        expanded,
        foldClick(expanded) { expansion.setExploration(items, !expanded) },
        Modifier.testTag("explore-${items.first().id}"),
    )
}

/** Opened, a thought shows all it says. The rest of one the host sent cut is read then. */
@Composable
private fun InlineReasoning(
    step: Item,
    expansion: WorkExpansion,
    lone: Boolean,
    readFullText: suspend (Item) -> String,
) {
    val expanded = lone || expansion.isOpen(step.id)
    val active = step.state == ItemState.Running || step.state == ItemState.Pending
    val preview =
        remember(step.text) { plainLine(step.text.trimStart().take(160).lineSequence().first()) }
    if (!lone)
        StepRow(
            WorkStep.Thought,
            stringResource(if (active) R.string.work_thinking else R.string.work_thought),
            expanded,
            foldClick(expanded) { expansion.set(step.id, !expanded) },
            Modifier.testTag("inline-reasoning-${step.id}"),
            if (expanded) "" else preview,
            RiverPilotPalette.muted,
        )
    if (!expanded) return
    var attempt by remember(step.id) { mutableIntStateOf(0) }
    val cut = step.textBytes != null && !active
    val rest by
        produceState<Result<String>?>(null, step.id, cut, attempt) {
            value = null
            if (!cut) return@produceState
            value =
                try {
                    Result.success(readFullText(step))
                } catch (cancelled: CancellationException) {
                    throw cancelled
                } catch (failure: Exception) {
                    Result.failure(failure)
                }
        }
    val text = (if (cut) rest?.getOrNull() else null) ?: step.text
    if (text.isNotBlank())
        SelectionContainer {
            MarkdownView(
                text,
                Modifier.fillMaxWidth()
                    .padding(horizontal = 12.dp)
                    .padding(top = if (lone) 12.dp else 0.dp, bottom = 12.dp)
                    .testTag("thought-body-${step.id}"),
                MaterialTheme.typography.bodyMedium.copy(color = RiverPilotPalette.muted),
            )
        }
    if (cut && rest?.isFailure == true)
        Aside {
            Note(stringResource(R.string.work_thought_failed))
            TextButton(onClick = { attempt++ }) { Text(stringResource(R.string.work_retry)) }
        }
}

@Composable
internal fun WorkPreviewDialog(expansion: WorkExpansion, openDetails: (String) -> Unit) {
    val zoom = expansion.zoom ?: return
    Dialog(
        { expansion.zoom = null },
        properties = DialogProperties(usePlatformDefaultWidth = false),
    ) {
        Column(
            Modifier.fillMaxSize().background(ConversationColors.card).testTag("work-full-diff")
        ) {
            if (zoom.preview.clipped)
                TextButton(
                    onClick = {
                        expansion.zoom = null
                        openDetails(zoom.itemId)
                    },
                    modifier = Modifier.testTag("work-preview-details"),
                ) {
                    Text(stringResource(R.string.work_partial_preview))
                }
            ArgumentPreview(zoom.itemId, zoom.preview, expansion, enlarged = zoom)
        }
    }
}

@Composable
internal fun ArgumentPreview(
    itemId: String,
    preview: WorkPreview,
    expansion: WorkExpansion?,
    enlarged: WorkExpansion.Zoom? = null,
) {
    val edit = expansion != null
    val expanded = enlarged != null
    val added = RiverPilotPalette.success
    val removed = RiverPilotPalette.error
    val code =
        remember(preview, added, removed) {
            buildAnnotatedString {
                preview.lines.forEachIndexed { index, line ->
                    if (index > 0) append('\n')
                    when (line.change) {
                        WorkPreview.Change.Added -> {
                            withStyle(SpanStyle(color = added)) { append("+ ") }
                            append(line.text)
                        }
                        WorkPreview.Change.Removed -> {
                            withStyle(SpanStyle(color = removed)) { append("− ") }
                            append(line.text)
                        }
                        WorkPreview.Change.Context -> append("  ${line.text}")
                    }
                }
            }
        }
    val wrap = enlarged?.wrap ?: rememberSaveable { mutableStateOf(false) }
    var wrapped by wrap
    val largeText = LocalDensity.current.fontScale > 1.35f
    Column(Modifier.fillMaxWidth().padding(bottom = 6.dp)) {
        Row(
            Modifier.padding(start = 12.dp, end = 4.dp),
            verticalAlignment = Alignment.CenterVertically,
        ) {
            Row(
                Modifier.weight(1f),
                verticalAlignment = Alignment.CenterVertically,
                horizontalArrangement = Arrangement.spacedBy(6.dp),
            ) {
                Text(
                    preview.label,
                    Modifier.weight(1f, fill = false),
                    color = RiverPilotPalette.primaryText,
                    style =
                        MaterialTheme.typography.bodySmall.copy(fontFamily = FontFamily.Monospace),
                    maxLines = if (expanded) 4 else 2,
                    overflow = TextOverflow.Ellipsis,
                )
                if (edit && !preview.clipped && !largeText) {
                    val plus = preview.lines.count { it.change == WorkPreview.Change.Added }
                    val minus = preview.lines.count { it.change == WorkPreview.Change.Removed }
                    if (plus > 0)
                        Text("+$plus", color = added, style = MaterialTheme.typography.labelSmall)
                    if (minus > 0)
                        Text(
                            "−$minus",
                            color = removed,
                            style = MaterialTheme.typography.labelSmall,
                        )
                }
            }
            if (expansion != null) {
                IconButton(
                    { wrapped = !wrapped },
                    Modifier.size(width = 36.dp, height = 44.dp).testTag("work-wrap"),
                ) {
                    Icon(
                        painterResource(R.drawable.ic_code_wrap),
                        stringResource(if (wrapped) R.string.code_unwrap else R.string.code_wrap),
                        Modifier.size(16.dp),
                        tint =
                            if (wrapped) RiverPilotPalette.primaryText else RiverPilotPalette.muted,
                    )
                }
                IconButton(
                    {
                        expansion.zoom =
                            if (expanded) null else WorkExpansion.Zoom(itemId, preview, wrap)
                    },
                    Modifier.size(width = 48.dp, height = 44.dp).testTag("work-expand"),
                ) {
                    if (expanded)
                        Icon(
                            Icons.Filled.Close,
                            stringResource(R.string.code_close),
                            Modifier.size(18.dp),
                            tint = RiverPilotPalette.primaryText,
                        )
                    else
                        Icon(
                            painterResource(R.drawable.ic_code_expand),
                            stringResource(R.string.code_expand),
                            Modifier.size(16.dp),
                            tint = RiverPilotPalette.muted,
                        )
                }
            }
        }
        val scroll =
            if (expanded) Modifier.weight(1f).verticalScroll(rememberScrollState()) else Modifier
        // Paint the full width of each changed line, including wrapped continuations. Keep
        // one selectable Text rather than composing and measuring each diff line separately.
        var layout by remember(code) { mutableStateOf<TextLayoutResult?>(null) }
        SelectionContainer(scroll) {
            Text(
                code,
                Modifier.fillMaxWidth()
                    .drawBehind {
                        val result = layout ?: return@drawBehind
                        for (span in code.spanStyles) {
                            val start = result.getLineForOffset(span.start)
                            val end =
                                code.text.indexOf('\n', span.end).let {
                                    if (it < 0) code.length else it
                                }
                            val top = result.getLineTop(start)
                            val bottom = result.getLineBottom(result.getLineForOffset(end - 1))
                            drawRect(
                                span.item.color.copy(alpha = 0.12f),
                                Offset(0f, top),
                                Size(size.width, bottom - top),
                            )
                        }
                    }
                    .padding(horizontal = 12.dp)
                    .then(
                        if (wrapped) Modifier else Modifier.horizontalScroll(rememberScrollState())
                    ),
                onTextLayout = { layout = it },
                fontFamily = FontFamily.Monospace,
                color = RiverPilotPalette.primaryText,
                style = MaterialTheme.typography.bodySmall.copy(lineHeight = 17.sp),
            )
        }
    }
}
