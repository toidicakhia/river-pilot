package ai.river.pilot.kit

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.put

class WorkLineTest {
    private var next = 0

    private fun step(kind: ItemKind, tool: ToolCall? = null, seconds: Int = 1) =
        Item(
            id = "s${next++}",
            threadId = "thread",
            kind = kind,
            text = "",
            state = ItemState.Complete,
            at = "2026-01-01T00:00:00Z",
            doneAt = "2026-01-01T00:00:${seconds.toString().padStart(2, '0')}Z",
            tool = tool,
        )

    private fun call(
        name: String,
        vararg args: Pair<String, String>,
        exit: Int? = null,
        seconds: Int = 1,
    ) =
        step(
            ItemKind.Tool,
            ToolCall(
                name,
                buildJsonObject { for ((key, value) in args) put(key, value) },
                exitCode = exit,
            ),
            seconds,
        )

    private fun run(what: String, exit: Int? = 0, seconds: Int = 1) =
        call("bash", "command" to "x", "description" to what, exit = exit, seconds = seconds)

    private fun line(vararg steps: Item) = WorkLine.of(steps.toList())

    @Test
    fun oneOrTwoStepsShowTheLatestInFull() {
        val thought = step(ItemKind.Reasoning)
        assertEquals(WorkLine(WorkStep.Thought, "Thought"), line(thought))
        assertEquals(
            WorkLine(WorkStep.Command, "Run the checks"),
            line(thought, run("Run the checks")),
        )
        assertEquals(
            WorkLine(WorkStep.Edit, "Edited style.css"),
            line(run("Find it"), call("edit_file", "path" to "src/style.css")),
        )
        assertEquals(WorkLine(WorkStep.Message, "Got a message"), line(step(ItemKind.Peer)))
    }

    @Test
    fun longerWorkNamesWhatChangedBeforeWhatOnlyLooked() {
        val steps =
            arrayOf(
                call("search", "query" to "a"),
                call("read_file", "path" to "a.kt"),
                run("Check"),
                call("edit_file", "path" to "a.kt"),
                call("edit_file", "path" to "b.kt"),
            )
        assertEquals(
            WorkLine(WorkStep.Edit, "Edited 2 files, ran 1 command, and 2 more steps"),
            line(*steps),
        )
        assertEquals(
            WorkLine(WorkStep.Commit, "Committed, edited 2 files, and 3 more steps"),
            line(*steps, call("commit", "message" to "Fix")),
        )
    }

    @Test
    fun commandsAloneNameTheLongestInItsOwnWords() {
        assertEquals(
            WorkLine(WorkStep.Command, "Run every test and 2 more steps", failed = 1),
            line(run("List"), run("Run every test", seconds = 40), run("Look", exit = 2)),
        )
    }

    @Test
    fun aSearchThatFindsNothingDidNotFail() {
        fun failed(command: String, exit: Int) =
            line(call("bash", "command" to command, exit = exit)).failed
        assertEquals(0, failed("rg missing src", 1))
        assertEquals(1, failed("rg missing src", 2))
        assertEquals(1, failed("rg missing src && make", 1))
        assertEquals(1, failed("make", 1))
    }

    @Test
    fun callsOfOtherKindsGoByTheirOwnNames() {
        val pr = "https://github.com/o/r/pull/7"
        assertEquals(
            WorkLine(WorkStep.PullRequest, "Checked PR #7, loaded a skill, and 1 more step"),
            line(
                call("pr_status", "url" to pr),
                call("skill_use", "name" to "ship"),
                call("scratchpad"),
            ),
        )
        assertEquals(
            WorkLine(WorkStep.Other, "Updated scratchpad"),
            line(call("scratchpad"), call("scratchpad"), call("scratchpad")),
        )
    }
}
