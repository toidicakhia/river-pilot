package ai.river.pilot.lab

import ai.river.pilot.R
import ai.river.pilot.kit.ActionFeedback
import ai.river.pilot.kit.Answer
import ai.river.pilot.kit.Item
import ai.river.pilot.kit.ModelList
import ai.river.pilot.kit.ModelOption
import ai.river.pilot.kit.ModelSettings
import ai.river.pilot.kit.QuestionDraft
import ai.river.pilot.ui.ApprovalContent
import ai.river.pilot.ui.ModelCatalog
import ai.river.pilot.ui.ModelSheet
import ai.river.pilot.ui.Note
import ai.river.pilot.ui.QuestionContent
import ai.river.pilot.ui.QuestionPlacement
import ai.river.pilot.ui.RecordedQuestion
import androidx.compose.runtime.Composable
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.remember
import androidx.compose.runtime.setValue
import androidx.compose.ui.res.stringResource

/** Kept outside the dock so that collapsing the card doesn't discard a written answer. */
internal class SampleAnswers(initial: QuestionDraft = QuestionDraft()) {
    var draft by mutableStateOf(initial)
        private set

    fun change(id: String, update: (Answer) -> Answer) {
        val answer = update(draft.answers[id] ?: Answer())
        draft = draft.copy(answers = draft.answers + (id to answer))
    }

    fun explain(id: String) {
        draft = draft.copy(explanations = draft.explanations + (id to id))
    }
}

@Composable
internal fun SampleQuestion(
    item: Item,
    answers: SampleAnswers = remember(item.id) { SampleAnswers() },
    docked: Boolean = false,
    expanded: Boolean = false,
    onExplain: (String) -> Unit = {},
    onAnswered: (Answer) -> Unit,
) {
    QuestionContent(
        item,
        answers.draft,
        online = true,
        allowSkip = true,
        placement = if (docked) QuestionPlacement.Docked else QuestionPlacement.Inline,
        dictatingAnswer = false,
        onChange = answers::change,
        onAnswer = { onAnswered(answers.draft.answers.values.first()) },
        onDismiss = { onAnswered(Answer()) },
        onExplain = { id, prompt ->
            answers.explain(id)
            onExplain(prompt)
        },
        explanation = { Note(stringResource(R.string.question_explain_sent)) },
        history = { RecordedQuestion(item) },
        initiallyReading = expanded,
    )
}

@Composable
internal fun SampleApproval(
    item: Item,
    computer: String,
    docked: Boolean = false,
    onRespond: (Boolean) -> Unit,
) {
    ApprovalContent(
        item,
        computer,
        docked,
        online = true,
        feedback = ActionFeedback.Ready,
        submitted = null,
        onRespond = onRespond,
        waitNote = null,
    )
}

private val models =
    ModelList(
        models =
            listOf(
                ModelOption(
                    id = "sample-large",
                    owner = "sample",
                    efforts = listOf("low", "medium", "high", "xhigh"),
                    contextWindows = listOf(200_000L, 1_000_000L),
                    provider = "sample",
                    providerName = "Sample",
                ),
                ModelOption(
                    id = "sample-fast",
                    owner = "sample",
                    efforts = listOf("low", "medium", "high"),
                    provider = "sample",
                    providerName = "Sample",
                ),
                ModelOption(
                    id = "openai/gpt-5.5",
                    owner = "openai",
                    efforts = listOf("low", "medium", "high", "xhigh"),
                    contextWindows = listOf(400_000L, 1_000_000L),
                    model = "gpt-5.5",
                    provider = "openai",
                    providerName = "OpenAI",
                ),
                ModelOption(
                    id = "openai/gpt-5.4",
                    owner = "openai",
                    efforts = listOf("low", "medium", "high"),
                    model = "gpt-5.4",
                    provider = "openai",
                    providerName = "OpenAI",
                ),
                ModelOption(
                    id = "anthropic/claude-opus-4-6",
                    owner = "anthropic",
                    efforts = listOf("low", "medium", "high", "xhigh"),
                    contextWindows = listOf(200_000L, 1_000_000L),
                    model = "claude-opus-4-6",
                    provider = "anthropic",
                    providerName = "Anthropic",
                ),
                ModelOption(
                    id = "anthropic/claude-opus-4-5",
                    owner = "anthropic",
                    efforts = listOf("low", "medium", "high"),
                    model = "claude-opus-4-5",
                    provider = "anthropic",
                    providerName = "Anthropic",
                ),
                ModelOption(
                    id = "google/gemini-2.5-pro",
                    owner = "google",
                    efforts = listOf("low", "medium", "high"),
                    contextWindows = listOf(200_000L, 1_000_000L),
                    model = "gemini-2.5-pro",
                    provider = "google",
                    providerName = "Google",
                ),
            ),
        defaultModel = "sample-large",
        defaultEffort = "medium",
        providers = listOf("sample", "openai", "anthropic", "google"),
    )

private val sampleCatalog = ModelCatalog.Loaded(models)

@Composable
internal fun SampleModelSheet(
    settings: ModelSettings?,
    pinned: List<String>,
    onPin: (String) -> Unit,
    onDismiss: () -> Unit,
    /** Opens on the page of all models, looking for this. */
    query: String? = null,
    running: Boolean = false,
    draft: Boolean = false,
    onChoose: (ModelSettings) -> Unit,
) =
    ModelSheet(
        sampleCatalog,
        settings,
        pinned,
        recent = listOf("openai/gpt-5.5"),
        onPin,
        onDismiss,
        running = running,
        draft = draft,
        initialQuery = query,
        onChoose = onChoose,
    )

/** Pinned when a scene opens; pins made there last as long as the scene. */
internal val samplePins = listOf("sample-fast", "anthropic/claude-opus-4-6")
