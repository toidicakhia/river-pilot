package ai.river.pilot.ui

import ai.river.pilot.R
import ai.river.pilot.kit.TurnReading
import ai.river.pilot.kit.WorkLine
import ai.river.pilot.kit.WorkStep
import androidx.annotation.DrawableRes
import androidx.compose.animation.AnimatedContent
import androidx.compose.animation.SizeTransform
import androidx.compose.animation.core.LinearEasing
import androidx.compose.animation.core.animateFloat
import androidx.compose.animation.core.animateFloatAsState
import androidx.compose.animation.core.infiniteRepeatable
import androidx.compose.animation.core.keyframes
import androidx.compose.animation.core.rememberInfiniteTransition
import androidx.compose.animation.core.tween
import androidx.compose.animation.fadeIn
import androidx.compose.animation.fadeOut
import androidx.compose.animation.togetherWith
import androidx.compose.foundation.combinedClickable
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.heightIn
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.layout.size
import androidx.compose.material3.Icon
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.Text
import androidx.compose.runtime.Composable
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.produceState
import androidx.compose.runtime.remember
import androidx.compose.runtime.saveable.rememberSaveable
import androidx.compose.runtime.setValue
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.draw.drawWithContent
import androidx.compose.ui.draw.rotate
import androidx.compose.ui.graphics.BlendMode
import androidx.compose.ui.graphics.Brush
import androidx.compose.ui.graphics.Color
import androidx.compose.ui.graphics.CompositingStrategy
import androidx.compose.ui.graphics.graphicsLayer
import androidx.compose.ui.graphics.lerp
import androidx.compose.ui.graphics.luminance
import androidx.compose.ui.layout.layout
import androidx.compose.ui.platform.testTag
import androidx.compose.ui.res.painterResource
import androidx.compose.ui.res.pluralStringResource
import androidx.compose.ui.res.stringResource
import androidx.compose.ui.semantics.Role
import androidx.compose.ui.semantics.semantics
import androidx.compose.ui.semantics.stateDescription
import androidx.compose.ui.text.style.TextOverflow
import androidx.compose.ui.unit.Dp
import androidx.compose.ui.unit.dp
import androidx.compose.ui.unit.sp
import androidx.lifecycle.Lifecycle
import androidx.lifecycle.compose.LocalLifecycleOwner
import androidx.lifecycle.repeatOnLifecycle
import kotlinx.coroutines.delay

/** Keep the whole run in one lazy-list item. Only the time beside its line needs the clock. */
@Composable
internal fun WorkGroup(
    id: String,
    activity: TurnReading.WorkActivity,
    line: WorkLine,
    running: Boolean,
    expanded: Boolean,
    toggle: () -> Unit,
    openDetails: (String?) -> Unit,
    ready: Boolean = true,
    content: @Composable (WorkExpansion) -> Unit,
) {
    val expansion = rememberSaveable(id, saver = WorkExpansion.saver) { WorkExpansion() }
    // More room under it than over it: the line belongs to the message before.
    Column(Modifier.fillMaxWidth().raise(7.dp).padding(bottom = 16.dp)) {
        WorkLineRow(id, activity, line, running, expanded, ready || expanded, toggle) {
            openDetails(null)
        }
        if (expanded) {
            Column(Modifier.padding(top = 8.dp)) { content(expansion) }
            WorkPreviewDialog(expansion, openDetails)
        }
    }
}

/** Take [by] of the space the list leaves above this row. */
private fun Modifier.raise(by: Dp) = layout { measurable, constraints ->
    val row = measurable.measure(constraints)
    val up = by.roundToPx()
    layout(row.width, (row.height - up).coerceAtLeast(0)) { row.place(0, -up) }
}

@Composable
private fun WorkLineRow(
    id: String,
    activity: TurnReading.WorkActivity,
    line: WorkLine,
    running: Boolean,
    expanded: Boolean,
    ready: Boolean,
    toggle: () -> Unit,
    openDetails: () -> Unit,
) {
    val state = stringResource(if (expanded) R.string.work_expanded else R.string.work_collapsed)
    val action =
        stringResource(if (expanded) R.string.chat_collapse_work else R.string.chat_show_work)
    val words =
        if (running) Words(activity.currentStep, activity.current) else Words(line.step, line.title)
    // Only a line that runs, or shows a count, changes its words. The rest do no work to animate.
    val changes = running || (ready && activity.folded && line == activity.line)
    var live by remember { mutableStateOf(changes) }
    if (changes && !live) live = true
    val seen = animateFloatAsState(if (ready) 1f else 0f, tween(220), label = "Work line")
    // The row is as tall as its words. Compose still takes touches 48 dp around it.
    Row(
        Modifier.fillMaxWidth()
            .combinedClickable(
                interactionSource = null,
                indication = null,
                role = Role.Button,
                onClickLabel = action,
                onClick = toggle,
                onLongClickLabel = stringResource(R.string.conversation_open_work),
                onLongClick = openDetails,
            )
            .heightIn(min = 28.dp)
            .graphicsLayer { alpha = seen.value }
            .testTag(id)
            .semantics { stateDescription = state },
        horizontalArrangement = Arrangement.spacedBy(8.dp),
        verticalAlignment = Alignment.CenterVertically,
    ) {
        val tag = if (running) "work-current-$id" else "work-summary-$id"
        val shown = Modifier.weight(1f, fill = false).sweep(running)
        if (live)
            AnimatedContent(
                words,
                shown,
                transitionSpec = {
                    (fadeIn(tween(220)) togetherWith fadeOut(tween(160))) using
                        SizeTransform(clip = false) { _, _ -> tween(220) }
                },
                contentAlignment = Alignment.CenterStart,
                label = "Work line",
            ) {
                WorkWords(it, Modifier, if (it == words) Modifier.testTag(tag) else Modifier)
            }
        else WorkWords(words, shown, Modifier.testTag(tag))
        val failed = if (running) 0 else line.failed
        if (live)
            AnimatedContent(
                failed,
                transitionSpec = {
                    (fadeIn(tween(220)) togetherWith fadeOut(tween(160))) using
                        SizeTransform(clip = false) { _, _ -> tween(220) }
                },
                contentAlignment = Alignment.CenterStart,
                label = "Work outcome",
            ) {
                WorkOutcome(id, activity, running, it)
            }
        else WorkOutcome(id, activity, running, failed)
        StepChevron(expanded)
    }
}

/** How long it took, or how many commands failed: with both, the words would not fit a phone. */
@Composable
private fun WorkOutcome(
    id: String,
    activity: TurnReading.WorkActivity,
    running: Boolean,
    failed: Int,
) {
    if (failed > 0)
        Text(
            pluralStringResource(R.plurals.work_failed_count, failed, failed),
            style = workText,
            color = RiverPilotPalette.error,
            maxLines = 1,
        )
    else WorkTime(id, activity, running)
}

private data class Words(val step: WorkStep, val title: String)

@Composable
private fun WorkWords(words: Words, modifier: Modifier, title: Modifier = Modifier) {
    Row(
        modifier,
        horizontalArrangement = Arrangement.spacedBy(9.dp),
        verticalAlignment = Alignment.CenterVertically,
    ) {
        StepIcon(words.step)
        Text(
            words.title,
            title,
            style = workText,
            color = RiverPilotPalette.muted,
            maxLines = 1,
            overflow = TextOverflow.Ellipsis,
        )
    }
}

/** The clock is read here so that a second passing redraws only the time. */
@Composable
private fun WorkTime(id: String, activity: TurnReading.WorkActivity, running: Boolean) {
    val lifecycle = LocalLifecycleOwner.current.lifecycle
    val fixed = LocalDisplayTime.current
    val clock by
        produceState(fixed ?: System.currentTimeMillis(), running, lifecycle, fixed) {
            if (!running || fixed != null) return@produceState
            lifecycle.repeatOnLifecycle(Lifecycle.State.STARTED) {
                while (true) {
                    value = System.currentTimeMillis()
                    delay(1_000)
                }
            }
        }
    val time = activity.time(running, fixed ?: clock) ?: return
    Text(
        time,
        Modifier.testTag("work-time-$id"),
        style = workText.copy(fontFeatureSettings = "tnum"),
        color = RiverPilotPalette.muted,
        maxLines = 1,
    )
}

/** The text of a work line and of the steps under it. */
internal val workText
    @Composable get() = MaterialTheme.typography.bodyMedium.copy(fontSize = 15.sp)

/**
 * A light 56 dp wide crosses the icon and then the words, and rests before the next. It is read
 * only while drawing, so nothing recomposes, and it stops when animations are off.
 */
@Composable
private fun Modifier.sweep(active: Boolean): Modifier {
    if (!active) return this
    val canvas = RiverPilotPalette.colors.canvas
    val light =
        if (canvas.luminance() < 0.5f) Color.White else lerp(canvas, RiverPilotPalette.muted, 0.25f)
    val place =
        rememberInfiniteTransition("Work line light")
            .animateFloat(
                0f,
                1f,
                infiniteRepeatable(
                    keyframes {
                        durationMillis = 2_500
                        0f at 125 using LinearEasing
                        1f at 2_000
                    }
                ),
                "Work line light",
            )
    return graphicsLayer { compositingStrategy = CompositingStrategy.Offscreen }
        .drawWithContent {
            drawContent()
            val half = 28.dp.toPx()
            val center = (size.width + 2 * half) * place.value - half
            val clear = light.copy(alpha = 0f)
            drawRect(
                Brush.horizontalGradient(
                    listOf(clear, light, clear),
                    startX = center - half,
                    endX = center + half,
                ),
                blendMode = BlendMode.SrcAtop,
            )
        }
}

@Composable
internal fun StepIcon(step: WorkStep, tint: Color = RiverPilotPalette.muted, size: Dp = 18.dp) {
    Icon(painterResource(step.drawable), null, Modifier.size(size), tint = tint)
}

@Composable
internal fun StepChevron(expanded: Boolean, tint: Color = RiverPilotPalette.muted) {
    val turn by animateFloatAsState(if (expanded) 90f else 0f, tween(180), label = "Chevron")
    Icon(
        painterResource(R.drawable.ic_step_chevron),
        null,
        Modifier.size(16.dp).rotate(turn),
        tint = tint,
    )
}

@get:DrawableRes
private val WorkStep.drawable: Int
    get() =
        when (this) {
            WorkStep.Thought -> R.drawable.ic_step_thought
            WorkStep.Search -> R.drawable.ic_step_search
            WorkStep.Edit -> R.drawable.ic_step_edit
            WorkStep.Command -> R.drawable.ic_step_command
            WorkStep.Commit -> R.drawable.ic_step_commit
            WorkStep.Merge -> R.drawable.ic_step_merge
            WorkStep.PullRequest -> R.drawable.ic_step_pull_request
            WorkStep.Web -> R.drawable.ic_step_web
            WorkStep.Message -> R.drawable.ic_step_message
            WorkStep.Question -> R.drawable.ic_step_question
            WorkStep.Image -> R.drawable.ic_step_image
            WorkStep.Skill -> R.drawable.ic_step_skill
            WorkStep.Reminder -> R.drawable.ic_step_reminder
            WorkStep.Thread -> R.drawable.ic_step_thread
            WorkStep.Steps -> R.drawable.ic_step_steps
            WorkStep.Other -> R.drawable.ic_step_other
        }
