package ai.river.pilot.kit

import ai.river.pilot.kit.sample.SampleComputer
import java.time.Instant
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.test.StandardTestDispatcher
import kotlinx.coroutines.test.advanceTimeBy
import kotlinx.coroutines.test.advanceUntilIdle
import kotlinx.coroutines.test.runCurrent
import kotlinx.coroutines.test.runTest
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.put

@OptIn(ExperimentalCoroutinesApi::class)
class SampleComputerTest {
    private suspend fun RelayTransport.snapshot(): Snapshot =
        call(SampleComputer.HOST_ID, "snapshot").decode()

    private suspend fun RelayTransport.transcript(thread: String): TranscriptPage =
        call(SampleComputer.HOST_ID, "transcript_page", buildJsonObject { put("threadId", thread) })
            .decode()

    private suspend fun RelayTransport.act(action: Action): JsonElement =
        call(SampleComputer.HOST_ID, "act", buildJsonObject { put("action", action.json) })

    @Test
    fun startsWithTypedThreadsAndRequestsOnOnlyTheSampleComputer() = runTest {
        val client = SampleComputer(StandardTestDispatcher(testScheduler)).client
        try {
            client.start()
            val snapshot = client.snapshot()
            assertEquals(7, snapshot.threads.size)
            assertEquals(7, snapshot.threads.map { it.id }.toSet().size)
            assertEquals(SampleComputer.HOST_ID, SampleComputer.pairing.hostId)
            assertNotNull(client.openFor(SampleComputer.HOST_ID))
            assertNull(client.openFor("unpaired-computer"))
            val pending = snapshot.items.filter { it.isPendingRequest }
            assertEquals(
                setOf(ItemKind.Question, ItemKind.Approval),
                pending.map { it.kind }.toSet(),
            )
            assertTrue(pending.all { item -> snapshot.threads.any { it.id == item.threadId } })
            for (thread in snapshot.threads) {
                val page = client.transcript(thread.id)
                assertEquals(thread.id, page.threadId)
                assertTrue(page.items.isNotEmpty())
                assertTrue(page.items.all { it.threadId == thread.id })
            }
        } finally {
            client.close()
        }
    }

    @Test
    fun answeringQuestionResolvesItsRequestAndKeepsTheStructuredAnswer() = runTest {
        val client = SampleComputer(StandardTestDispatcher(testScheduler)).client
        try {
            client.start()
            val question =
                client.snapshot().items.single {
                    it.kind == ItemKind.Question && it.isPendingRequest
                }
            val request = assertNotNull(question.request)
            val field = assertNotNull(request.questions).single()
            val answer = Answer(selected = listOf(assertNotNull(field.options).first()))
            client.call(
                SampleComputer.HOST_ID,
                "answer_question",
                buildJsonObject {
                    put("threadId", question.threadId)
                    put("id", request.id)
                    put("answers", mapOf(field.id to answer).toJson())
                },
            )
            assertFalse(client.snapshot().items.any { it.id == question.id && it.isPendingRequest })
            val settled = client.transcript(question.threadId).items.single { it.id == question.id }
            assertEquals(ItemState.Resolved, settled.state)
            val answered = assertNotNull(settled.request?.questions).single()
            assertEquals(answer, answered.answer)
        } finally {
            client.close()
        }
    }

    @Test
    fun decliningApprovalSettlesOnlyTheApproval() = runTest {
        val client = SampleComputer(StandardTestDispatcher(testScheduler)).client
        try {
            client.start()
            val before = client.snapshot()
            val approval =
                before.items.single { it.kind == ItemKind.Approval && it.isPendingRequest }
            val question =
                before.items.single { it.kind == ItemKind.Question && it.isPendingRequest }
            client.act(Action.Approve(approval.threadId, assertNotNull(approval.request).id, false))
            val after = client.snapshot()
            assertFalse(after.items.any { it.id == approval.id && it.isPendingRequest })
            assertTrue(after.items.any { it.id == question.id && it.isPendingRequest })
            assertEquals(
                ItemState.Resolved,
                client.transcript(approval.threadId).items.single { it.id == approval.id }.state,
            )
        } finally {
            client.close()
        }
    }

    @Test
    fun stoppingBeforeReplyCancelsItWithoutLosingTheSubmittedMessage() = runTest {
        val client =
            SampleComputer(StandardTestDispatcher(testScheduler), replyDelayMillis = 900).client
        try {
            client.start()
            val thread = client.snapshot().threads.first { it.status == ThreadStatus.Idle }.id
            val before = client.transcript(thread).items
            client.act(Action.Send(thread, "stop-before-reply", "Try another approach"))
            runCurrent()
            val pending = client.transcript(thread).items
            assertEquals(before.size + 1, pending.size)
            assertEquals(ItemKind.User, pending.last().kind)
            assertEquals(
                ThreadStatus.Running,
                client.snapshot().threads.single { it.id == thread }.status,
            )
            advanceTimeBy(899)
            runCurrent()
            assertEquals(pending, client.transcript(thread).items)
            client.act(Action.Stop(thread))
            advanceUntilIdle()
            assertEquals(pending, client.transcript(thread).items)
            assertEquals(
                ThreadStatus.Idle,
                client.snapshot().threads.single { it.id == thread }.status,
            )
        } finally {
            client.close()
        }
    }

    @Test
    fun retryingTheSameRequestCreatesOneMessageAndOneDelayedReply() = runTest {
        val client =
            SampleComputer(StandardTestDispatcher(testScheduler), replyDelayMillis = 900).client
        try {
            client.start()
            val thread = client.snapshot().threads.first { it.status == ThreadStatus.Idle }.id
            val before = client.transcript(thread).items
            val send = Action.Send(thread, "one-request", "Check the next step")
            client.act(send)
            client.act(send)
            runCurrent()
            assertEquals(before.size + 1, client.transcript(thread).items.size)
            advanceTimeBy(900)
            runCurrent()
            val after = client.transcript(thread).items
            assertEquals(
                listOf(ItemKind.User, ItemKind.Assistant),
                after.drop(before.size).map { it.kind },
            )
            assertTrue(after.drop(before.size).all { it.state == ItemState.Complete })
            assertEquals(
                ThreadStatus.Idle,
                client.snapshot().threads.single { it.id == thread }.status,
            )
            client.act(send)
            advanceUntilIdle()
            assertEquals(after, client.transcript(thread).items)
        } finally {
            client.close()
        }
    }

    @Test
    fun closingCancelsWorkAndASeparateSampleStartsFresh() = runTest {
        val dispatcher = StandardTestDispatcher(testScheduler)
        val first = SampleComputer(dispatcher, replyDelayMillis = 900).client
        val fresh = SampleComputer(dispatcher, replyDelayMillis = 900).client
        try {
            first.start()
            val thread = first.snapshot().threads.first { it.status == ThreadStatus.Idle }.id
            val original = first.transcript(thread).items
            first.act(Action.Send(thread, "discard-on-close", "Try a sample message"))
            runCurrent()
            first.close()
            advanceUntilIdle()
            assertNull(first.openFor(SampleComputer.HOST_ID))
            assertFailsWith<RelayError> { first.snapshot() }
            fresh.start()
            val reset = fresh.transcript(thread).items
            assertEquals(original.map { it.id }, reset.map { it.id })
            assertEquals(original.map { it.kind }, reset.map { it.kind })
            assertEquals(7, fresh.snapshot().threads.size)
            assertEquals(
                ThreadStatus.Idle,
                fresh.snapshot().threads.single { it.id == thread }.status,
            )
        } finally {
            first.close()
            fresh.close()
        }
    }

    @Test
    fun documentsModelsAndPullRequestsUseTheProductionStoreGates() = runTest {
        val dispatcher = StandardTestDispatcher(testScheduler)
        var now = Instant.now()
        val client = SampleComputer(dispatcher, now = { now }).client
        val store = ThreadStore(client, backgroundScope, dispatcher)
        try {
            store.start()
            runCurrent()
            assertTrue(assertNotNull(store.host(SampleComputer.HOST_ID)).hasCurrentSnapshot)
            val models = client.call(SampleComputer.HOST_ID, "models").decode<ModelList>()
            assertTrue(models.models.any { it.id == models.defaultModel })
            val plans =
                DocumentsDecoder.decodePlans(
                    client.call(SampleComputer.HOST_ID, "plans"),
                    SampleComputer.HOST_ID,
                )
            val summary = plans.plans.single()
            val plan =
                assertNotNull(
                    DocumentsDecoder.decodePlanDetail(
                        client.call(
                            SampleComputer.HOST_ID,
                            "plan",
                            buildJsonObject { put("id", summary.id) },
                        )
                    )
                )
            assertEquals(summary.id, plan.id)
            assertTrue(assertNotNull(plan.todos).isNotEmpty())
            val briefs =
                DocumentsDecoder.decodeBriefs(
                    client.call(SampleComputer.HOST_ID, "read_brief"),
                    plans.threadIndex,
                )
            val brief =
                assertNotNull(
                    DocumentsDecoder.decodeBriefDetail(
                        client.call(
                            SampleComputer.HOST_ID,
                            "read_brief",
                            buildJsonObject { put("id", briefs.single().id) },
                        )
                    )
                )
            assertEquals(briefs.single().id, brief.id)
            val dashboard = DashboardStore()
            dashboard.refresh(store)
            val oldRow = dashboard.pullRequests(store).single()
            now = now.plusSeconds(11 * 60)
            dashboard.refresh(store)
            val row = dashboard.pullRequests(store).single()
            assertNull(dashboard.target(oldRow, store))
            assertEquals(now, Instant.parse(assertNotNull(row.pr.lastCheckedAt)))
            assertTrue(githubPullRequest(row.pr.url, row.pr.number))
            assertNull(row.pr.mergeObstacle)
            val target = assertNotNull(dashboard.target(row, store))
            dashboard.merge(target, MergeMethod.Squash, store)
            assertTrue(dashboard.pullRequests(store).isEmpty())
            assertTrue(
                client
                    .call(SampleComputer.HOST_ID, "dashboard")
                    .decode<MobileDashboard>()
                    .prs
                    .none { it.id == row.pr.id }
            )
        } finally {
            client.close()
        }
    }

    @Test
    fun newThreadsRemainInsideTheSampleAndUnknownCallsCannotMutateIt() = runTest {
        val client = SampleComputer(StandardTestDispatcher(testScheduler)).client
        try {
            client.start()
            val request =
                NewThreadOptions(SampleComputer.HOST_ID)
                    .request("new-sample-draft", "Explore the sample project", emptyList())
            client.call(SampleComputer.HOST_ID, request.call, request.args())
            client.call(SampleComputer.HOST_ID, request.call, request.args())
            assertEquals(8, client.snapshot().threads.size)
            assertEquals(1, client.snapshot().threads.count { it.id == request.id })
            assertTrue(client.transcript(request.id).items.any { it.kind == ItemKind.User })
            val folder =
                client
                    .call(SampleComputer.HOST_ID, "list_dir", JsonObject(emptyMap()))
                    .decode<RemoteFolder>()
            assertTrue(folder.entries.isNotEmpty())
            val before = client.snapshot()
            assertFailsWith<RelayError> { client.call("unpaired-computer", "snapshot") }
            assertFailsWith<RelayError> { client.call(SampleComputer.HOST_ID, "run_shell") }
            assertEquals(before, client.snapshot())
        } finally {
            client.close()
        }
    }
}
