package ai.river.pilot.ui

import ai.river.pilot.R
import ai.river.pilot.kit.ModelDisplay
import ai.river.pilot.kit.ModelList
import ai.river.pilot.kit.ThreadStore
import androidx.compose.foundation.BorderStroke
import androidx.compose.foundation.Canvas
import androidx.compose.foundation.background
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Box
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.FlowRow
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.height
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.layout.size
import androidx.compose.foundation.layout.sizeIn
import androidx.compose.foundation.selection.selectable
import androidx.compose.foundation.selection.selectableGroup
import androidx.compose.foundation.shape.CircleShape
import androidx.compose.material3.ExperimentalMaterial3Api
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.Slider
import androidx.compose.material3.Surface
import androidx.compose.material3.Text
import androidx.compose.material3.rememberSliderState
import androidx.compose.runtime.Composable
import androidx.compose.runtime.LaunchedEffect
import androidx.compose.runtime.SideEffect
import androidx.compose.runtime.getValue
import androidx.compose.runtime.key
import androidx.compose.runtime.mutableIntStateOf
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.remember
import androidx.compose.runtime.setValue
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.draw.alpha
import androidx.compose.ui.draw.drawBehind
import androidx.compose.ui.geometry.CornerRadius
import androidx.compose.ui.geometry.Offset
import androidx.compose.ui.geometry.Size
import androidx.compose.ui.graphics.Color
import androidx.compose.ui.graphics.drawscope.scale
import androidx.compose.ui.graphics.lerp
import androidx.compose.ui.graphics.luminance
import androidx.compose.ui.hapticfeedback.HapticFeedbackType
import androidx.compose.ui.platform.LocalHapticFeedback
import androidx.compose.ui.platform.testTag
import androidx.compose.ui.res.stringResource
import androidx.compose.ui.semantics.Role
import androidx.compose.ui.semantics.contentDescription
import androidx.compose.ui.semantics.semantics
import androidx.compose.ui.semantics.stateDescription
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.unit.LayoutDirection
import androidx.compose.ui.unit.dp
import kotlin.math.roundToInt
import kotlinx.coroutines.CancellationException

internal sealed interface ModelCatalog {
    data object Loading : ModelCatalog

    data class Failed(val retry: () -> Unit) : ModelCatalog

    data class Loaded(val list: ModelList) : ModelCatalog
}

/** The host's catalog while [active]: the last copy at once, then a fresh one if that is stale. */
@Composable
internal fun rememberModelCatalog(store: ThreadStore, host: String, active: Boolean): ModelCatalog {
    fun cached() = store.cachedModels(host)?.let(ModelCatalog::Loaded)
    var catalog by
        remember(store, host) { mutableStateOf<ModelCatalog>(cached() ?: ModelCatalog.Loading) }
    var attempt by remember(store, host) { mutableIntStateOf(0) }
    LaunchedEffect(store, host, active, attempt) {
        if (!active) return@LaunchedEffect
        val known = cached()
        catalog = known ?: ModelCatalog.Loading
        try {
            catalog = ModelCatalog.Loaded(store.models(host))
        } catch (cancelled: CancellationException) {
            throw cancelled
        } catch (failure: Exception) {
            // A failed refresh leaves the known models in place.
            if (known == null) {
                store.error.value = failure.message
                catalog = ModelCatalog.Failed { attempt++ }
            }
        }
    }
    return catalog
}

private val effortThumb = 26.dp

/** The desktop's effort control: a capsule filled up to a round thumb, with a dot at each stop. */
@OptIn(ExperimentalMaterial3Api::class)
@Composable
internal fun EffortSlider(
    efforts: List<String>,
    effort: String,
    enabled: Boolean,
    onChange: (String) -> Unit,
) {
    val title = stringResource(R.string.model_effort)
    val label = ModelDisplay.effortLabel(effort)
    val index = efforts.indexOf(effort).coerceAtLeast(0)
    val haptic = LocalHapticFeedback.current
    val slider =
        key(efforts) {
            rememberSliderState(
                value = index.toFloat(),
                trackRange = 0f..efforts.lastIndex.toFloat(),
                steps = efforts.size - 2,
            )
        }
    SideEffect { slider.value = index.toFloat() }
    Column(Modifier.padding(horizontal = 16.dp).padding(top = 12.dp, bottom = 4.dp)) {
        Row(Modifier.fillMaxWidth(), horizontalArrangement = Arrangement.SpaceBetween) {
            Text(title, style = MaterialTheme.typography.bodyLarge)
            Text(
                label,
                Modifier.testTag("model-effort-value"),
                style = MaterialTheme.typography.bodyLarge,
                fontWeight = FontWeight.Medium,
            )
        }
        Slider(
            state = slider,
            onValueChange = {
                val next = efforts[it.roundToInt()]
                if (next != effort) {
                    haptic.performHapticFeedback(HapticFeedbackType.SegmentTick)
                    onChange(next)
                }
            },
            modifier =
                Modifier.testTag("model-effort").semantics {
                    contentDescription = title
                    stateDescription = label
                },
            enabled = enabled,
            thumb = {
                Surface(
                    Modifier.size(effortThumb),
                    shape = CircleShape,
                    color = Color.White,
                    border = BorderStroke(0.5.dp, RiverPilotPalette.border),
                    shadowElevation = 2.dp,
                ) {}
            },
            track = { EffortTrack(index, efforts.lastIndex, enabled) },
        )
    }
}

@Composable
private fun EffortTrack(index: Int, last: Int, enabled: Boolean) {
    val colors = RiverPilotPalette.colors
    Canvas(Modifier.fillMaxWidth().height(effortThumb).alpha(if (enabled) 1f else 0.5f)) {
        // The slider insets its track by half a thumb, so the capsule's round ends lie outside it.
        val cap = size.height / 2
        fun capsule(color: Color, end: Float) =
            drawRoundRect(
                color,
                Offset(-cap, 0f),
                Size(end + 2 * cap, size.height),
                CornerRadius(cap),
            )
        scale(if (layoutDirection == LayoutDirection.Rtl) -1f else 1f, 1f) {
            capsule(colors.ink.copy(alpha = 0.10f), size.width)
            capsule(colors.accent, size.width * index / last)
            for (stop in 0..last) {
                val passed = stop <= index
                drawCircle(
                    if (passed) colors.canvas.copy(alpha = 0.4f)
                    else colors.ink.copy(alpha = 0.45f),
                    2.5.dp.toPx(),
                    Offset(size.width * stop / last, center.y),
                )
            }
        }
    }
}

/** The first window is the model's default, which is sent as no choice. */
@Composable
internal fun WindowChoice(
    windows: List<Long>,
    chosen: Long?,
    enabled: Boolean,
    onChange: (Long?) -> Unit,
) {
    val colors = RiverPilotPalette.colors
    FlowRow(
        Modifier.fillMaxWidth().padding(start = 16.dp, end = 12.dp, top = 4.dp, bottom = 4.dp),
        horizontalArrangement = Arrangement.SpaceBetween,
        itemVerticalAlignment = Alignment.CenterVertically,
    ) {
        Text(stringResource(R.string.model_window), style = MaterialTheme.typography.bodyLarge)
        // One capsule holds the choices. Each takes touches 48 dp tall around it.
        Row(
            Modifier.selectableGroup().drawBehind {
                val inset = 5.dp.toPx()
                drawRoundRect(
                    colors.inset,
                    Offset(0f, inset),
                    Size(size.width, size.height - 2 * inset),
                    CornerRadius(size.height),
                )
            }
        ) {
            for (window in windows) {
                val selected = window == (chosen ?: windows[0])
                Box(
                    Modifier.selectable(
                            selected,
                            interactionSource = null,
                            indication = null,
                            enabled = enabled,
                            role = Role.RadioButton,
                        ) {
                            onChange(window.takeIf { it != windows[0] })
                        }
                        .testTag("window-$window")
                        .sizeIn(minWidth = 64.dp, minHeight = RiverPilotMetrics.touchTarget)
                        .padding(horizontal = 3.dp, vertical = 8.dp)
                        .background(
                            if (selected) colors.windowThumb else Color.Transparent,
                            CircleShape,
                        )
                        .padding(horizontal = 12.dp),
                    contentAlignment = Alignment.Center,
                ) {
                    Text(
                        ModelList.windowLabel(window),
                        style = MaterialTheme.typography.bodySmall,
                        fontWeight = if (selected) FontWeight.Medium else FontWeight.Normal,
                        color = if (selected) colors.ink else colors.muted,
                        maxLines = 1,
                    )
                }
            }
        }
    }
}

/** White on the light capsule. On the dark one, lighter than the capsule rather than darker. */
private val PilotColors.windowThumb: Color
    get() = if (canvas.luminance() < 0.5f) lerp(inset, ink, 0.18f) else card
