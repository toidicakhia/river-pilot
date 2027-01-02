package ai.river.pilot.ui

import ai.river.pilot.AppModel
import ai.river.pilot.R
import ai.river.pilot.kit.ModelChangeState
import ai.river.pilot.kit.ModelList
import ai.river.pilot.kit.ModelSection
import ai.river.pilot.kit.ModelSectionRow
import ai.river.pilot.kit.ModelSettings
import ai.river.pilot.kit.NewThreadOptions
import ai.river.pilot.kit.RiverPilotThread
import ai.river.pilot.kit.ThreadKey
import ai.river.pilot.kit.quickSections
import ai.river.pilot.kit.sections
import androidx.activity.compose.BackHandler
import androidx.compose.animation.AnimatedContent
import androidx.compose.animation.SizeTransform
import androidx.compose.animation.core.tween
import androidx.compose.animation.fadeIn
import androidx.compose.animation.fadeOut
import androidx.compose.animation.togetherWith
import androidx.compose.foundation.background
import androidx.compose.foundation.clickable
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Box
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.ColumnScope
import androidx.compose.foundation.layout.PaddingValues
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.Spacer
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.height
import androidx.compose.foundation.layout.heightIn
import androidx.compose.foundation.layout.imePadding
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.layout.size
import androidx.compose.foundation.layout.width
import androidx.compose.foundation.lazy.LazyColumn
import androidx.compose.foundation.lazy.itemsIndexed
import androidx.compose.foundation.rememberScrollState
import androidx.compose.foundation.selection.selectable
import androidx.compose.foundation.selection.selectableGroup
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.foundation.text.KeyboardActions
import androidx.compose.foundation.text.KeyboardOptions
import androidx.compose.foundation.verticalScroll
import androidx.compose.material.icons.Icons
import androidx.compose.material.icons.filled.Close
import androidx.compose.material.icons.filled.Search
import androidx.compose.material3.CircularProgressIndicator
import androidx.compose.material3.HorizontalDivider
import androidx.compose.material3.Icon
import androidx.compose.material3.IconButton
import androidx.compose.material3.IconToggleButton
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.Surface
import androidx.compose.material3.Text
import androidx.compose.material3.TextButton
import androidx.compose.runtime.Composable
import androidx.compose.runtime.SideEffect
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.remember
import androidx.compose.runtime.rememberUpdatedState
import androidx.compose.runtime.saveable.listSaver
import androidx.compose.runtime.saveable.rememberSaveable
import androidx.compose.runtime.setValue
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.graphics.Color
import androidx.compose.ui.platform.LocalDensity
import androidx.compose.ui.platform.LocalFocusManager
import androidx.compose.ui.platform.LocalWindowInfo
import androidx.compose.ui.platform.testTag
import androidx.compose.ui.res.painterResource
import androidx.compose.ui.res.pluralStringResource
import androidx.compose.ui.res.stringResource
import androidx.compose.ui.semantics.Role
import androidx.compose.ui.semantics.contentDescription
import androidx.compose.ui.semantics.heading
import androidx.compose.ui.semantics.semantics
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.text.input.ImeAction
import androidx.compose.ui.text.style.TextOverflow
import androidx.compose.ui.unit.Dp
import androidx.compose.ui.unit.dp
import androidx.lifecycle.compose.collectAsStateWithLifecycle

/** The model of a thread, open from its composer or its menu. */
@Composable
internal fun ThreadModelSheet(
    model: AppModel,
    key: ThreadKey,
    thread: RiverPilotThread,
    online: Boolean,
    onDismiss: () -> Unit,
) {
    val store = model.store
    val change by
        remember(store, key) { store.observeModelChange(key) }
            .collectAsStateWithLifecycle(remember(store, key) { store.modelChange(key) })
    ModelSheet(
        catalog = rememberModelCatalog(store, key.host, active = true),
        settings = change?.pending ?: thread.modelSettings,
        pinned = model.pinnedModels,
        recent = remember(key) { store.recentModels(key.host) },
        onPin = model::togglePinnedModel,
        onDismiss = onDismiss,
        enabled = online && change?.isPending != true,
        running = thread.isRunning,
    ) {
        store.setModel(key.host, key.thread, it)
    }
}

/** A new thread's model. Choices stay in the draft until the thread starts. */
@Composable
internal fun DraftModelSheet(
    model: AppModel,
    options: NewThreadOptions,
    onDismiss: () -> Unit,
    onChoose: (ModelSettings) -> Unit,
) {
    val store = model.store
    val host = options.host
    ModelSheet(
        catalog = rememberModelCatalog(store, host, active = true),
        settings = options.settings,
        pinned = model.pinnedModels,
        recent = remember(host) { store.recentModels(host) },
        onPin = model::togglePinnedModel,
        onDismiss = onDismiss,
        draft = true,
    ) {
        store.recordChosenModel(host, it.model)
        onChoose(it)
    }
}

internal val RiverPilotThread.modelSettings: ModelSettings
    get() = ModelSettings(model, effort.orEmpty(), chosenWindow)

/** What a change still on its way asks for. */
internal val ModelChangeState.pending: ModelSettings?
    get() =
        when (this) {
            is ModelChangeState.Saving -> requested
            is ModelChangeState.Unconfirmed -> requested
            is ModelChangeState.Refused -> null
        }

/**
 * What was adjusted in the sheet, for the [model] it was adjusted on. It goes over the thread's own
 * settings as they are when it is sent, so a change made elsewhere meanwhile is not undone.
 */
internal data class ModelEdits(
    val model: String,
    val effort: String? = null,
    val windowChosen: Boolean = false,
    val window: Long? = null,
) {
    fun over(settings: ModelSettings): ModelSettings =
        if (settings.model != model) settings
        else
            settings.copy(
                effort = effort ?: settings.effort,
                contextWindow = if (windowChosen) window else settings.contextWindow,
            )

    companion object {
        val Saver =
            listSaver<ModelEdits?, Any?>(
                save = { it?.run { listOf(model, effort, windowChosen, window) }.orEmpty() },
                restore = {
                    if (it.isEmpty()) null
                    else
                        ModelEdits(
                            it[0] as String,
                            it[1] as String?,
                            it[2] as Boolean,
                            it[3] as Long?,
                        )
                },
            )
    }
}

/**
 * The models used most, with the current one's effort and context window under them, and a page of
 * all the others. Choosing a model closes the sheet. A thread's effort and window can be adjusted
 * together, and are sent as one change with the model chosen or when the sheet closes. A draft has
 * nothing to send, so it keeps each adjustment as it is made.
 */
@Composable
internal fun ModelSheet(
    catalog: ModelCatalog,
    /** Null for a draft that runs its computer's default. */
    settings: ModelSettings?,
    pinned: List<String>,
    recent: List<String>,
    onPin: (String) -> Unit,
    onDismiss: () -> Unit,
    enabled: Boolean = true,
    running: Boolean = false,
    /** For a thread not started yet. Marks the computer's default model. */
    draft: Boolean = false,
    initialQuery: String? = null,
    onChoose: (ModelSettings) -> Unit,
) {
    val list = (catalog as? ModelCatalog.Loaded)?.list
    var browsing by rememberSaveable { mutableStateOf(initialQuery != null) }
    var edits by rememberSaveable(stateSaver = ModelEdits.Saver) { mutableStateOf(null) }
    var closing by remember { mutableStateOf(false) }
    // The catalog and the thread can change while the sheet is open, and its rows outlive that. So
    // a choice reads what is true as it is made, not what its row was drawn with.
    val latestList by rememberUpdatedState(list)
    val latestSettings by rememberUpdatedState(settings)
    val latestChoose by rememberUpdatedState(onChoose)
    fun saved() = latestList?.resolved(latestSettings, latestSettings, draft)
    fun current() =
        saved()?.let { latestList?.resolved(edits?.over(it) ?: it, latestSettings, draft) }
    fun choose(next: ModelSettings) {
        latestList?.change(next, latestSettings, draft)?.let(latestChoose)
    }
    fun adjust(change: (ModelEdits) -> ModelEdits) {
        val now = current() ?: return
        edits = change(edits?.takeIf { it.model == now.model } ?: ModelEdits(now.model))
        if (draft) current()?.let(::choose)
    }
    fun close(next: ModelSettings? = current().takeIf { it?.model == edits?.model }) {
        if (closing) return
        closing = true
        if (next != null) choose(next)
    }
    fun pick(id: String) {
        val now = current() ?: return
        close(if (id == now.model) now else latestList?.switched(now, id))
    }
    // Adjustments end with the model they were made on, so they do not return if it does.
    SideEffect {
        val now = saved()?.model
        if (now != null && edits != null && edits?.model != now) edits = null
    }
    val current = current()
    PilotSheet(
        onDismiss = {
            close()
            onDismiss()
        },
        dismissOnBack = !browsing,
        containerColor = RiverPilotPalette.page,
        closing = closing,
    ) {
        BackHandler(browsing) { browsing = false }
        val tallest =
            with(LocalDensity.current) { LocalWindowInfo.current.containerSize.height.toDp() }
        AnimatedContent(
            browsing,
            transitionSpec = {
                (fadeIn(tween(220, delayMillis = 50)) togetherWith fadeOut(tween(120))) using
                    SizeTransform { _, _ -> tween(280) }
            },
            label = "Model page",
        ) { all ->
            if (all)
                Column(
                    // As tall as it gets at once, so finding a model does not resize the sheet.
                    Modifier.height(tallest * 0.86f).imePadding().testTag("model-sheet")
                ) {
                    PageHeader(
                        stringResource(R.string.model_more),
                        { browsing = false },
                        tag = "model-back",
                    )
                    if (list == null || current == null) ModelsAway(catalog)
                    else
                        AllModels(
                            list,
                            current.model,
                            pinned,
                            onPin,
                            enabled,
                            initialQuery.orEmpty(),
                            ::pick,
                        )
                }
            else
                Column(Modifier.testTag("model-menu")) {
                    PageHeader(
                        stringResource(R.string.model_title),
                        { close() },
                        tag = "model-close",
                        close = true,
                    )
                    Column(
                        Modifier.verticalScroll(rememberScrollState())
                            .padding(horizontal = 16.dp)
                            .padding(top = 4.dp, bottom = 12.dp),
                        verticalArrangement = Arrangement.spacedBy(14.dp),
                    ) {
                        if (list == null || current == null) ModelsAway(catalog)
                        else {
                            QuickModels(
                                list,
                                current.model,
                                pinned,
                                recent,
                                enabled,
                                running,
                                draft,
                                ::pick,
                            )
                            Adjustments(list, current, enabled, ::adjust)
                            SettingsSection {
                                SettingsRow(
                                    Modifier.clickable(role = Role.Button) { browsing = true }
                                        .testTag("model-all")
                                ) {
                                    Text(
                                        stringResource(R.string.model_more),
                                        Modifier.weight(1f),
                                        style = MaterialTheme.typography.bodyLarge,
                                    )
                                    Chevron()
                                }
                            }
                        }
                    }
                }
        }
    }
}

@Composable
private fun ModelsAway(catalog: ModelCatalog) {
    if (catalog is ModelCatalog.Failed)
        TextButton(catalog.retry, Modifier.testTag("model-retry")) {
            Text(stringResource(R.string.model_load_failed))
        }
    else
        Row(
            Modifier.padding(16.dp),
            horizontalArrangement = Arrangement.spacedBy(12.dp),
            verticalAlignment = Alignment.CenterVertically,
        ) {
            CircularProgressIndicator(Modifier.size(18.dp), strokeWidth = 2.dp)
            Text(stringResource(R.string.model_loading), color = RiverPilotPalette.muted)
        }
}

@Composable
private fun QuickModels(
    list: ModelList,
    selected: String,
    pinned: List<String>,
    recent: List<String>,
    enabled: Boolean,
    running: Boolean,
    markDefault: Boolean,
    onChoose: (String) -> Unit,
) {
    // A choice moves only the tick: the list stays as it opened while the sheet slides away.
    val opened = remember { selected }
    val sections =
        remember(list, selected, pinned, recent) {
            list.quickSections(opened, pinned, recent).takeIf { sections ->
                sections.any { s -> s.rows.any { it.option.id == selected } }
            } ?: list.quickSections(selected, pinned, recent)
        }
    val names = sections.flatMap { it.rows }.groupingBy { it.displayName }.eachCount()
    val defaultLabel = stringResource(R.string.destination_default)
    for (section in sections) {
        val title =
            when (section.id) {
                ModelSection.PINNED -> R.string.model_pinned
                ModelSection.RECENT -> R.string.model_recent
                else -> R.string.model_suggested
            }
        SettingsSection(
            stringResource(title),
            footer =
                stringResource(R.string.model_busy_note).takeIf {
                    running && section === sections.last()
                },
        ) {
            Column(Modifier.selectableGroup().testTag("model-section-${section.id}")) {
                section.rows.forEachIndexed { index, row ->
                    if (index > 0) ModelDivider()
                    ModelRow(
                        row,
                        selected = row.option.id == selected,
                        enabled = enabled,
                        detail =
                            // The provider only tells apart models that would otherwise read alike.
                            row.rawId
                                ?: row.source.takeIf { names.getValue(row.displayName) > 1 }
                                ?: defaultLabel.takeIf {
                                    markDefault && row.option.id == list.defaultModel
                                },
                    ) {
                        onChoose(row.option.id)
                    }
                }
            }
        }
    }
}

@Composable
private fun Adjustments(
    list: ModelList,
    current: ModelSettings,
    enabled: Boolean,
    onAdjust: ((ModelEdits) -> ModelEdits) -> Unit,
) {
    val option = list.option(current.model)
    val efforts = option?.efforts.orEmpty()
    val windows = option?.contextWindows.orEmpty()
    if (efforts.size <= 1 && windows.size <= 1) return
    SettingsSection {
        if (efforts.size > 1)
            EffortSlider(efforts, current.effort, enabled) { effort ->
                onAdjust { it.copy(effort = effort) }
            }
        if (efforts.size > 1 && windows.size > 1) ModelDivider()
        if (windows.size > 1)
            WindowChoice(windows, current.contextWindow, enabled) { window ->
                onAdjust { it.copy(windowChosen = true, window = window) }
            }
    }
}

/** Finds, chooses and pins a model. */
@Composable
private fun ColumnScope.AllModels(
    list: ModelList,
    selected: String,
    pinned: List<String>,
    onPin: (String) -> Unit,
    enabled: Boolean,
    initialQuery: String,
    onChoose: (String) -> Unit,
) {
    var query by rememberSaveable { mutableStateOf(initialQuery) }
    var showOlder by rememberSaveable { mutableStateOf(false) }
    // A star tapped here leaves its row in place. The next visit puts a pinned one with the latest.
    val opened = remember { pinned }
    val sections =
        remember(list, selected, query, pinned) { list.sections(selected, query, pinned, opened) }
    ModelSearch(query) { query = it }
    LazyColumn(
        Modifier.fillMaxWidth().weight(1f).selectableGroup(),
        contentPadding = PaddingValues(start = 16.dp, end = 16.dp, top = 8.dp, bottom = 16.dp),
    ) {
        if (sections.isEmpty())
            item(key = "empty") {
                Text(
                    stringResource(R.string.model_none),
                    Modifier.padding(16.dp).testTag("model-empty"),
                    color = RiverPilotPalette.muted,
                )
            }
        for (section in sections) {
            val older = section.id == ModelSection.OLDER
            if (older)
                item(key = section.id) {
                    OlderModels(section.rows.size, showOlder) { showOlder = !showOlder }
                }
            else if (section.title != null)
                item(key = section.id) { SectionTitle(section.id, section.title.orEmpty()) }
            if (!older || showOlder)
                itemsIndexed(section.rows, key = { _, row -> "model:${row.option.id}" }) {
                    index,
                    row ->
                    CardRow(index, section.rows.lastIndex) {
                        if (index > 0) ModelDivider(start = 52.dp)
                        val id = row.option.id
                        ModelRow(
                            row,
                            selected = id == selected,
                            enabled = enabled,
                            detail = row.rawId ?: row.source,
                            pin = {
                                // A pin shows only where the computer lists the model.
                                if (list.option(id) != null) PinButton(row) { onPin(id) }
                                else Spacer(Modifier.width(RiverPilotMetrics.touchTarget))
                            },
                        ) {
                            onChoose(id)
                        }
                    }
                }
        }
    }
}

/** One row of a card whose rows are drawn one by one: only the ends are round. */
@Composable
private fun CardRow(index: Int, last: Int, content: @Composable ColumnScope.() -> Unit) {
    val top = if (index == 0) 16.dp else 0.dp
    val bottom = if (index == last) 16.dp else 0.dp
    Surface(
        Modifier.fillMaxWidth(),
        shape = RoundedCornerShape(top, top, bottom, bottom),
        color = RiverPilotPalette.card,
        contentColor = RiverPilotPalette.ink,
    ) {
        Column(content = content)
    }
}

@Composable
private fun ModelDivider(start: Dp = 16.dp) {
    HorizontalDivider(Modifier.padding(start = start), color = RiverPilotPalette.colors.border)
}

@Composable
private fun ModelSearch(query: String, onChange: (String) -> Unit) {
    val focus = LocalFocusManager.current
    RiverPilotTextField(
        value = query,
        onValueChange = onChange,
        placeholder = stringResource(R.string.model_search_hint),
        modifier =
            Modifier.fillMaxWidth()
                .padding(horizontal = 16.dp, vertical = 2.dp)
                .testTag("model-search"),
        fieldStyle = FieldStyle.PageSearch,
        leadingIcon = {
            Icon(Icons.Filled.Search, null, Modifier.size(18.dp), tint = RiverPilotPalette.muted)
        },
        trailingIcon =
            if (query.isEmpty()) null
            else {
                {
                    IconButton({ onChange("") }, Modifier.testTag("model-search-clear")) {
                        Icon(
                            Icons.Filled.Close,
                            stringResource(R.string.model_search_clear),
                            Modifier.size(18.dp),
                            tint = RiverPilotPalette.muted,
                        )
                    }
                }
            },
        keyboardOptions = KeyboardOptions(imeAction = ImeAction.Search),
        keyboardActions = KeyboardActions(onSearch = { focus.clearFocus() }),
    )
}

@Composable
private fun SectionTitle(id: String, title: String) {
    Text(
        title,
        Modifier.fillMaxWidth()
            .padding(start = 16.dp, top = 12.dp, bottom = 6.dp)
            .semantics { heading() }
            .testTag("model-section-$id"),
        style = MaterialTheme.typography.labelMedium,
        color = RiverPilotPalette.muted,
    )
}

/**
 * The star that pins is always at the start of a row, and the tick of the one in use at its end.
 */
@Composable
private fun ModelRow(
    row: ModelSectionRow,
    selected: Boolean,
    enabled: Boolean,
    detail: String?,
    pin: (@Composable () -> Unit)? = null,
    onChoose: () -> Unit,
) {
    Row(
        Modifier.fillMaxWidth()
            .background(if (selected) RiverPilotPalette.colors.control else Color.Transparent),
        verticalAlignment = Alignment.CenterVertically,
    ) {
        if (pin != null) Box(Modifier.padding(start = 2.dp)) { pin() }
        Row(
            Modifier.weight(1f)
                .selectable(
                    selected,
                    enabled = enabled,
                    role = Role.RadioButton,
                    onClick = onChoose,
                )
                .testTag("model-${row.option.id}")
                .heightIn(min = RiverPilotMetrics.touchTarget)
                .padding(
                    start = if (pin == null) 16.dp else 2.dp,
                    end = 16.dp,
                    top = 8.dp,
                    bottom = 8.dp,
                ),
            horizontalArrangement = Arrangement.spacedBy(12.dp),
            verticalAlignment = Alignment.CenterVertically,
        ) {
            Column(Modifier.weight(1f)) {
                Text(
                    row.displayName,
                    style = MaterialTheme.typography.bodyLarge,
                    fontWeight = if (selected) FontWeight.Medium else FontWeight.Normal,
                    maxLines = 1,
                    overflow = TextOverflow.Ellipsis,
                )
                if (detail != null)
                    Text(
                        detail,
                        style = MaterialTheme.typography.bodySmall,
                        color = RiverPilotPalette.muted,
                        maxLines = 1,
                        overflow = TextOverflow.Ellipsis,
                    )
            }
            if (selected)
                Icon(painterResource(R.drawable.ic_model_check), null, Modifier.size(20.dp))
        }
    }
}

@Composable
private fun PinButton(row: ModelSectionRow, onPin: () -> Unit) {
    val label = stringResource(R.string.model_pin, row.displayName)
    IconToggleButton(
        row.pinned,
        { onPin() },
        Modifier.testTag("pin-${row.option.id}").semantics { contentDescription = label },
    ) {
        Icon(
            painterResource(
                if (row.pinned) R.drawable.ic_model_star_on else R.drawable.ic_model_star
            ),
            null,
            Modifier.size(20.dp),
            tint = if (row.pinned) RiverPilotPalette.ink else RiverPilotPalette.subtle,
        )
    }
}

@Composable
private fun OlderModels(count: Int, expanded: Boolean, onToggle: () -> Unit) {
    Box(Modifier.padding(top = 14.dp, bottom = if (expanded) 14.dp else 0.dp)) {
        CardRow(0, 0) {
            SettingsRow(
                Modifier.clickable(role = Role.Button, onClick = onToggle).testTag("model-older")
            ) {
                Text(
                    if (expanded) stringResource(R.string.model_hide_older)
                    else pluralStringResource(R.plurals.model_show_older, count, count),
                    style = MaterialTheme.typography.bodyLarge,
                )
            }
        }
    }
}
