package ai.river.pilot.kit.sample

import ai.river.pilot.kit.BriefDetail
import ai.river.pilot.kit.DashboardPR
import ai.river.pilot.kit.Item
import ai.river.pilot.kit.ItemKind
import ai.river.pilot.kit.ItemRequest
import ai.river.pilot.kit.ItemState
import ai.river.pilot.kit.ModelList
import ai.river.pilot.kit.ModelOption
import ai.river.pilot.kit.Placement
import ai.river.pilot.kit.PlanDetail
import ai.river.pilot.kit.PlanTask
import ai.river.pilot.kit.Question
import ai.river.pilot.kit.RiverPilotThread
import ai.river.pilot.kit.ThreadStatus
import ai.river.pilot.kit.Warp

/** Invented coding work, following the iPhone sample. No real computer or repository is named. */
internal object SampleContent {
    const val CAPTAIN = "5a000000-0000-4000-8000-000000000002"
    const val ROCKS = "5a000000-0000-4000-8000-000000000001"
    const val UPLOADS = "5a000000-0000-4000-8000-000000000004"
    const val QUESTION = "sample-hits-question"
    const val APPROVAL = "sample-uploads-approval"
    private const val RAPIDS = "sample-rapids"
    private const val CRASHES = "sample-crashes"
    val models =
        ModelList(
            models =
                listOf(
                    ModelOption(
                        "sample-large",
                        "sample",
                        listOf("low", "medium", "high"),
                        listOf(200_000),
                    ),
                    ModelOption("sample-fast", "sample", listOf("low", "medium"), listOf(200_000)),
                ),
            defaultModel = "sample-large",
            defaultEffort = "medium",
        )
    val warps = listOf(Warp(RAPIDS, "Rapids", 1), Warp(CRASHES, "Crash backlog", 4))

    fun threads(at: String): List<RiverPilotThread> =
        listOf(
                Triple(CAPTAIN, "Captain: Rapids", ThreadStatus.Waiting),
                Triple(ROCKS, "Ship and rocks", ThreadStatus.Idle),
                Triple("sample-controls", "Smooth controls", ThreadStatus.Running),
                Triple("sample-playtest", "Playtest", ThreadStatus.Idle),
                Triple(UPLOADS, "Uploads that time out", ThreadStatus.Waiting),
                Triple("sample-artwork", "Artwork", ThreadStatus.Idle),
                Triple("sample-overview", "Project overview", ThreadStatus.Idle),
            )
            .mapIndexed { index, (id, title, status) ->
                RiverPilotThread(
                    id = id,
                    title = title,
                    cwd = "/sample/code/rapids",
                    model = models.defaultModel,
                    effort = models.defaultEffort,
                    placement = Placement.Active,
                    position = index,
                    lastUsedAt = at,
                    status = status,
                    unread = status == ThreadStatus.Waiting,
                    warp = if (id == UPLOADS) CRASHES else RAPIDS,
                )
            }

    fun transcripts(threads: List<RiverPilotThread>, at: String): Map<String, MutableList<Item>> {
        var sequence = 0L
        fun item(thread: String, kind: ItemKind, text: String, request: ItemRequest? = null): Item {
            sequence += 1
            return Item(
                id = request?.id ?: "sample-item-$sequence",
                seq = sequence,
                threadId = thread,
                kind = kind,
                text = text,
                state = if (request == null) ItemState.Complete else ItemState.Pending,
                request = request,
                at = at,
                doneAt = if (request == null) at else null,
                display = "reply",
                notification = kind == ItemKind.Assistant,
            )
        }
        return threads.associate { thread ->
            val messages =
                when (thread.id) {
                    CAPTAIN ->
                        mutableListOf(
                            item(
                                thread.id,
                                ItemKind.User,
                                "Make a game where you pilot a ship through rapids.",
                            ),
                            item(
                                thread.id,
                                ItemKind.Assistant,
                                "The ship steers through the rapids. One choice is yours: how forgiving should the game be?",
                            ),
                            item(
                                thread.id,
                                ItemKind.Question,
                                "How many rocks can the ship hit before it sinks?",
                                ItemRequest(
                                    QUESTION,
                                    true,
                                    listOf(
                                        Question(
                                            QUESTION,
                                            "How many rocks can the ship hit before it sinks?",
                                            listOf("Three hits", "Unlimited hits"),
                                            false,
                                        )
                                    ),
                                ),
                            ),
                        )
                    ROCKS ->
                        mutableListOf(
                            item(
                                thread.id,
                                ItemKind.User,
                                "Sometimes the ship sails straight through a rock. Find out why.",
                            ),
                            item(
                                thread.id,
                                ItemKind.Assistant,
                                "Fast ships moved **18 pixels** a frame, farther than a rock is wide.\n\n- The fix checks the whole path of each frame\n- A new test covers the fastest stretches\n- The pull request is ready to review\n\n```js\nconst rock = rocks.find(r => r.crosses(from, to))\n```",
                            ),
                        )
                    UPLOADS ->
                        mutableListOf(
                            item(
                                thread.id,
                                ItemKind.User,
                                "Uploads over 50 MB time out. Fix it, and deploy when ready.",
                            ),
                            item(
                                thread.id,
                                ItemKind.Assistant,
                                "Large files now upload in parts. The tests passed. Deploying the change needs your approval.",
                            ),
                            item(
                                thread.id,
                                ItemKind.Approval,
                                "npm run deploy -- uploads",
                                ItemRequest(APPROVAL, false),
                            ),
                        )
                    else ->
                        mutableListOf(
                            item(
                                thread.id,
                                ItemKind.User,
                                "Show the progress on ${thread.title.lowercase()}.",
                            ),
                            item(
                                thread.id,
                                ItemKind.Assistant,
                                "This sample project is making progress.\n\n- [x] Review the current behavior\n- [x] Prepare the change\n- [ ] Check the next playtest\n\nYou can send a message here to try the conversation.",
                            ),
                        )
                }
            thread.id to messages
        }
    }

    fun plan(at: String) =
        PlanDetail(
            id = "sample-rock-plan",
            title = "Hit rocks at top speed",
            summary = "Check the whole movement path in each frame.",
            text =
                "## Fix the missed collisions\n\nA fast ship can move past a rock between frames. Test the entire path rather than its final position.\n\nThis is a synthetic plan. Building it runs no commands.",
            state = "active",
            threadId = ROCKS,
            threadTitle = "Ship and rocks",
            revision = 1,
            at = at,
            todos =
                listOf(
                    PlanTask("replay", "Reproduce the missed collision", "completed"),
                    PlanTask("path", "Check the complete movement path", "pending"),
                    PlanTask("test", "Play through ten fast runs", "pending"),
                ),
        )

    fun brief(at: String) =
        BriefDetail(
            id = "sample-rapids-brief",
            title = "Rapids playtest",
            summary = "Seven of ten ships reached the sea.",
            text =
                "## Playtest notes\n\nThe ship reached the sea **7 times in 10**. Most crashes happened at the third bend.\n\nNext, spread out the rocks there and repeat the playtest. All results in this sample are invented.",
            threadId = "sample-playtest",
            threadTitle = "Playtest",
            revision = 1.0,
            at = at,
        )

    fun pullRequests(at: String) =
        listOf(
            DashboardPR(
                id = "sample-pr-12",
                // Synthetic identity in the canonical form the real PR screen validates.
                // Sample mode suppresses external navigation; this URL is never fetched.
                url = "https://github.com/river-pilot-sample/rapids/pull/12",
                number = 12,
                threadId = ROCKS,
                threadTitle = "Ship and rocks",
                title = "Hit rocks at top speed",
                state = "OPEN",
                isDraft = false,
                checks = "passed",
                reviewDecision = "APPROVED",
                mergeable = "MERGEABLE",
                autoMerge = false,
                lastCheckedAt = at,
            )
        )
}
