package ai.river.pilot.kit

import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonPrimitive

/** The kind of step an icon stands for, the same kinds the desktop draws. */
enum class WorkStep {
    Thought,
    Search,
    Edit,
    Command,
    Commit,
    Merge,
    PullRequest,
    Web,
    Message,
    Question,
    Image,
    Skill,
    Reminder,
    Thread,
    Steps,
    Other;

    companion object {
        fun of(tool: String?): WorkStep =
            when (tool) {
                null -> Thought
                "bash",
                "shell",
                "code_execution" -> Command
                "edit_file",
                "write_file",
                "create_plan",
                "update_plan",
                "create_brief",
                "update_brief",
                "record_milestone" -> Edit
                "view_image" -> Image
                "skill_use" -> Skill
                "commit" -> Commit
                "merge_pr" -> Merge
                "attach_pr",
                "detach_pr",
                "pr_status",
                "watch_pr",
                "pr_check_log" -> PullRequest
                "web_search",
                "open_page" -> Web
                "ask_question" -> Question
                "sleep_thread",
                "wake_thread" -> Reminder
                "warp",
                "delegate" -> Thread
                "search",
                "read_file",
                "read_thread",
                "read_brief",
                "read_activity",
                "warp_threads" -> Search
                else -> Other
            }
    }
}

/** What finished work did, in one line, and how many of its commands failed. */
data class WorkLine(val step: WorkStep, val title: String, val failed: Int = 0) {
    companion object {
        /**
         * One or two steps show the latest, in the words of its own row. More are summed up by the
         * two kinds that matter most, what changed something before what only looked, and how many
         * steps are left. The desktop's `stepsSummary` (`src/Trace.tsx`).
         */
        fun of(items: List<Item>): WorkLine {
            val unread = items.sumOf { it.work?.events ?: 0 }
            val steps = items.filter { it.work == null && it.kind in STEPS }
            val failed = steps.count { it.failedCommand }
            if (steps.isEmpty())
                return if (unread > 0) WorkLine(WorkStep.Steps, count(unread, "step"))
                else WorkLine(WorkStep.Thought, "Thought")
            if (steps.size + unread <= 2) {
                val last = steps.last()
                return WorkLine(last.workStep, last.did, failed)
            }
            val kinds = kinds(steps)
            if (kinds.size == 1 && kinds[0].step == WorkStep.Command && unread == 0) {
                // Commands alone: the one that took longest is what the rest were about.
                val main = steps.maxBy { it.tookMillis }
                return WorkLine(
                    WorkStep.Command,
                    "${main.did} and ${count(steps.size - 1, "more step")}",
                    failed,
                )
            }
            val said = kinds.take(2)
            val more = steps.size + unread - said.sumOf { it.steps }
            val title = said.joinToString(", ") { it.did }.replaceFirstChar(Char::uppercase)
            val rest =
                if (more > 0) (if (said.size > 1) "," else "") + " and ${count(more, "more step")}"
                else ""
            return WorkLine(said[0].step, title + rest, failed)
        }

        private val STEPS = setOf(ItemKind.Tool, ItemKind.User, ItemKind.Peer)

        private class Kind(val step: WorkStep, val steps: Int, val did: String)

        /** What `steps` did by kind, the most telling first. */
        private fun kinds(steps: List<Item>): List<Kind> {
            var left = steps
            val kinds = mutableListOf<Kind>()
            fun take(step: WorkStep, vararg names: String, did: (List<ToolCall>) -> String) {
                val (found, others) = left.partition { it.tool?.name in names }
                if (found.isEmpty()) return
                left = others
                kinds += Kind(step, found.size, did(found.mapNotNull { it.tool }))
            }
            take(WorkStep.Merge, "merge_pr") { "merged ${pullRequests(it)}" }
            take(WorkStep.Commit, "commit") {
                if (it.size == 1) "committed" else "made ${it.size} commits"
            }
            take(WorkStep.Edit, "edit_file", "write_file") {
                "edited ${count(files(it).coerceAtLeast(1), "file")}"
            }
            take(WorkStep.Command, "bash", "shell", "code_execution") {
                "ran ${count(it.size, "command")}"
            }
            take(WorkStep.Question, "ask_question") { "asked you" }
            take(
                WorkStep.PullRequest,
                "attach_pr",
                "detach_pr",
                "pr_status",
                "watch_pr",
                "pr_check_log",
            ) {
                "checked ${pullRequests(it)}"
            }
            val (messages, calls) = left.partition { it.kind != ItemKind.Tool }
            if (messages.isNotEmpty()) {
                left = calls
                val did =
                    if (messages.size == 1) "got a message" else "got ${messages.size} messages"
                kinds += Kind(WorkStep.Message, messages.size, did)
            }
            take(WorkStep.Web, "web_search", "open_page") { "searched the web" }
            take(WorkStep.Search, "search", "read_file") { calls ->
                if (calls.any { it.name == "search" }) "searched files"
                else "read ${count(files(calls).coerceAtLeast(1), "file")}"
            }
            take(WorkStep.Skill, "skill_use") { "loaded a skill" }
            // Calls of other kinds go by the names their own rows have.
            if (kinds.isEmpty())
                for ((did, same) in left.groupBy { it.did }) kinds +=
                    Kind(same[0].workStep, same.size, did.replaceFirstChar(Char::lowercase))
            return kinds
        }

        private fun files(calls: List<ToolCall>) =
            calls.flatMapTo(mutableSetOf()) { it.namedArguments().paths() }.size

        private fun pullRequests(calls: List<ToolCall>): String {
            val names = calls.mapTo(mutableSetOf()) { it.pullRequest }
            return names.singleOrNull() ?: "${names.size} PRs"
        }

        private fun count(count: Int, one: String) = "$count $one" + if (count == 1) "" else "s"
    }
}

val Item.workStep: WorkStep
    get() =
        when (kind) {
            ItemKind.Tool -> WorkStep.of(tool?.name.orEmpty())
            ItemKind.User,
            ItemKind.Peer -> WorkStep.Message
            else -> WorkStep.Thought
        }

private val Item.did: String
    get() =
        if (kind == ItemKind.Tool) tool?.title(active = false) ?: "Used a tool" else "Got a message"

private val Item.tookMillis: Long
    get() {
        val start = TurnReading.millis(at) ?: return 0
        return (TurnReading.millis(doneAt) ?: return 0) - start
    }

/**
 * One search or comparison and nothing after it, which exits 1 to say "no match" or "they differ".
 */
private val LONE_COMPARISON =
    Regex("^(rg|grep|egrep|fgrep|git grep|diff|cmp|git diff)\\b[^|&;<>()`$\\n]*$")

/** Whether a shell command ended in an error, as the desktop counts it. */
val Item.failedCommand: Boolean
    get() {
        val call = tool?.takeIf { it.name == "bash" || it.name == "shell" } ?: return false
        val code = call.exitCode ?: return false
        if (code != 1) return code != 0
        val command =
            when (val value = call.namedArguments()["command"]) {
                is JsonArray ->
                    value.mapNotNull { (it as? JsonPrimitive)?.content }.joinToString(" ")
                is JsonPrimitive -> value.content
                else -> ""
            }
        return !LONE_COMPARISON.matches(command.trim())
    }
