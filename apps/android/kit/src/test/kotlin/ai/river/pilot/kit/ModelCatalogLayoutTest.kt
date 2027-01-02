package ai.river.pilot.kit

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertIs
import kotlin.test.assertNull
import kotlin.test.assertTrue
import kotlinx.coroutines.async
import kotlinx.coroutines.launch
import kotlinx.coroutines.test.advanceTimeBy
import kotlinx.coroutines.test.runCurrent
import kotlinx.coroutines.test.runTest
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import kotlinx.serialization.json.put

class ModelCatalogLayoutTest {
    @Test
    fun displayNamesAndLabelsFormatKnownFamiliesAndKeepCustomIds() {
        assertEquals("Claude Opus 4.6", ModelDisplay.displayName("anthropic/claude-opus-4-6"))
        assertEquals("GPT-6 Astra", ModelDisplay.displayName("openai/gpt-6-astra"))
        assertEquals("GPT-5.4 Mini", ModelDisplay.displayName("gpt-5.4-mini"))
        assertEquals("Gemini 2.5 Pro", ModelDisplay.displayName("google/gemini-2.5-pro"))
        assertEquals("GLM 5.3", ModelDisplay.displayName("zai-org/glm-5.3"))
        assertEquals("DeepSeek V3", ModelDisplay.displayName("deepseek-ai/deepseek-v3"))
        assertEquals("custom-local-model", ModelDisplay.displayName("custom-local-model"))

        assertEquals("Extra High", ModelDisplay.effortLabel("xhigh"))
        assertEquals("Medium", ModelDisplay.effortLabel("medium"))
        assertEquals("OpenAI", ModelDisplay.providerLabel("openai"))
        assertEquals("xAI", ModelDisplay.providerLabel("xai"))
    }

    @Test
    fun sectionsShowEachModelOnceAndPutSupersededVersionsLast() {
        val list =
            ModelList(
                models =
                    listOf(
                        ModelOption(
                            id = "openai/gpt-5.5",
                            owner = "openai",
                            model = "gpt-5.5",
                            provider = "openai",
                            providerName = "OpenAI",
                            efforts = listOf("low", "medium", "high", "xhigh"),
                        ),
                        ModelOption(
                            id = "openai/gpt-5.4",
                            owner = "openai",
                            model = "gpt-5.4",
                            provider = "openai",
                            providerName = "OpenAI",
                        ),
                        ModelOption(
                            id = "openai/gpt-5.5-20260301",
                            owner = "openai",
                            model = "gpt-5.5-20260301",
                            provider = "openai",
                            providerName = "OpenAI",
                        ),
                        ModelOption(
                            id = "anthropic/claude-opus-4-6",
                            owner = "anthropic",
                            model = "claude-opus-4-6",
                            provider = "anthropic",
                            providerName = "Anthropic",
                        ),
                        ModelOption(
                            id = "anthropic/claude-opus-4-5",
                            owner = "anthropic",
                            model = "claude-opus-4-5",
                            provider = "anthropic",
                            providerName = "Anthropic",
                        ),
                        ModelOption(
                            id = "meta/llama-3.1-8b",
                            owner = "meta",
                            model = "llama-3.1-8b",
                            provider = "meta",
                            providerName = "Meta",
                        ),
                        ModelOption(
                            id = "meta/llama-3.1-70b",
                            owner = "meta",
                            model = "llama-3.1-70b",
                            provider = "meta",
                            providerName = "Meta",
                        ),
                    ),
                defaultModel = "openai/gpt-5.5",
                defaultEffort = "medium",
                providers = listOf("anthropic", "openai", "meta"),
            )

        fun ids(section: ModelSection) = section.rows.map { it.option.id }
        val sections =
            list.sections("openai/gpt-5.4", pinnedIds = listOf("missing", "openai/gpt-5.5"))
        assertEquals(
            listOf("provider:anthropic", "provider:openai", "provider:meta", ModelSection.OLDER),
            sections.map { it.id },
            "the host's provider order, then superseded versions",
        )
        assertEquals(listOf("anthropic/claude-opus-4-6"), ids(sections[0]))
        assertEquals(
            listOf("openai/gpt-5.5", "openai/gpt-5.4"),
            ids(sections[1]),
            "a pin stays with its provider, and the current model is never put away",
        )
        assertEquals(listOf(true, false), sections[1].rows.map { it.pinned })
        // Sizes are different models, not versions of one.
        assertEquals(setOf("meta/llama-3.1-70b", "meta/llama-3.1-8b"), ids(sections[2]).toSet())
        assertEquals(
            setOf("anthropic/claude-opus-4-5", "openai/gpt-5.5-20260301"),
            ids(sections[3]).toSet(),
        )
        assertEquals(list.models.size, sections.sumOf { it.rows.size }, "each model shows once")
    }

    @Test
    fun quickModelsLeadWithPinsThenRecentsAndAlwaysShowTheCurrentOne() {
        val list = ModelList(('a'..'h').map { ModelOption("$it", "openai") }, defaultModel = "a")
        fun quick(
            current: String,
            pinned: List<String> = emptyList(),
            recent: List<String> = emptyList(),
        ) = list.quickModels(current, pinned, recent).map { it.option.id }
        assertEquals(listOf("c", "f", "e", "a"), quick("c", recent = listOf("f", "missing", "e")))
        assertEquals(
            listOf("h", "b", "c", "f"),
            quick("c", listOf("h", "missing", "b"), listOf("f", "h")),
        )
        assertEquals(listOf("b", "c", "f", "a"), quick("c", listOf("b", "c"), listOf("f")))
        val many = listOf("h", "g", "f", "e", "d")
        assertEquals(many + "c", quick("c", many), "every pin shows, and so does the current model")
        assertEquals(listOf("local", "a", "b", "c"), quick("local"), "the catalog may not list it")
    }

    @Test
    fun theFirstPageHasNoEmptySectionAndCallsOnlyUsedModelsRecent() {
        val list = ModelList(('a'..'h').map { ModelOption("$it", "openai") }, defaultModel = "a")
        fun quick(pinned: List<String>, recent: List<String>) =
            list.quickSections("a", pinned, recent).map { section ->
                section.id to section.rows.joinToString("") { it.option.id }
            }
        val used = listOf("a", "d", "e", "f")
        assertEquals(listOf("pinned" to "hg", "recent" to "ad"), quick(listOf("h", "g"), used))
        assertEquals(listOf("recent" to "adef"), quick(emptyList(), used))
        assertEquals(
            listOf("pinned" to "hg", "suggested" to "ab"),
            quick(listOf("h", "g"), emptyList()),
        )
        assertEquals(listOf("suggested" to "abcd"), quick(emptyList(), emptyList()))
        val many = listOf("h", "g", "f", "e")
        assertEquals(listOf("pinned" to "hgfe", "recent" to "a"), quick(many, emptyList()))
        assertEquals(listOf("pinned" to "agfe"), quick(listOf("a", "g", "f", "e"), used))
    }

    @Test
    fun aModelListedTwiceShowsOnce() {
        val twice = ModelList(listOf("a", "b", "b").map { ModelOption(it, "openai") }, "a")
        assertEquals(
            listOf("a", "b"),
            twice.sections("a").single().rows.map { it.option.id },
            "and is not taken for an older version of itself",
        )
        assertEquals(2, twice.quickModels("a").size)
    }

    @Test
    fun pinsKeepTheirOrderAndSurviveStorage() {
        val pins = PinnedModels.toggle(PinnedModels.toggle(emptyList(), "b"), "a")
        assertEquals(listOf("b", "a"), PinnedModels.decode(PinnedModels.encode(pins)))
        assertEquals(listOf("a"), PinnedModels.toggle(pins, "b"))
        assertEquals(emptyList(), PinnedModels.decode(null))
    }

    @Test
    fun searchMatchesMultiTokenDisplayNameProviderAndRevealsOlderModels() {
        val list =
            ModelList(
                models =
                    listOf(
                        ModelOption(
                            id = "anthropic/claude-opus-4-6",
                            owner = "anthropic",
                            model = "claude-opus-4-6",
                            provider = "anthropic",
                            providerName = "Anthropic",
                        ),
                        ModelOption(
                            id = "anthropic/claude-opus-4-5",
                            owner = "anthropic",
                            model = "claude-opus-4-5",
                            provider = "anthropic",
                            providerName = "Anthropic",
                        ),
                        ModelOption(
                            id = "openai/gpt-6-astra",
                            owner = "openai",
                            model = "gpt-6-astra",
                            provider = "openai",
                            providerName = "OpenAI",
                        ),
                    ),
                defaultModel = "openai/gpt-6-astra",
            )

        val byProviderAndName =
            list.sections(current = "openai/gpt-6-astra", query = "anthropic 4.5")
        assertEquals(1, byProviderAndName.size)
        assertEquals("search", byProviderAndName.single().id)
        assertEquals(
            listOf("anthropic/claude-opus-4-5"),
            byProviderAndName.single().rows.map { it.option.id },
        )

        val byOwner = list.sections(current = "openai/gpt-6-astra", query = "openai")
        assertEquals(listOf("openai/gpt-6-astra"), byOwner.single().rows.map { it.option.id })

        val missing = list.sections(current = "openai/gpt-6-astra", query = "nonexistent")
        assertTrue(missing.isEmpty())
    }

    @Test
    fun threadStoreCachesModelCatalogPerHostAndRefreshesAfterTtl() = runTest {
        var fetchCount = 0
        val harness =
            Harness(
                this,
                responder = { frame ->
                    when (frame.getValue("call").jsonPrimitive.content) {
                        "snapshot" -> FakeHost.result(frame, Fixtures.snapshotJson())
                        "needs" ->
                            FakeHost.result(
                                frame,
                                buildJsonObject {
                                    put("needs", JsonArray(emptyList()))
                                    put("total", 0)
                                },
                            )
                        "models" -> {
                            fetchCount += 1
                            FakeHost.result(
                                frame,
                                RiverPilotJson.parseToJsonElement(
                                    """{"models":[{"id":"gpt-6-astra","owner":"openai","efforts":["low","high"]}],"defaultModel":"gpt-6-astra","defaultEffort":"high"}"""
                                ),
                            )
                        }
                        else -> FakeHost.responder()(frame)
                    }
                },
            )
        harness.connect(this)

        assertNull(harness.store.cachedModels(Fixtures.MAC))
        val first = harness.store.models(Fixtures.MAC)
        assertEquals(1, fetchCount)
        assertEquals(first, harness.store.cachedModels(Fixtures.MAC))

        // Within the 60s TTL, reopen uses the cached catalog with zero extra RPCs.
        advanceTimeBy(30_000L)
        val second = harness.store.models(Fixtures.MAC)
        assertEquals(first, second)
        assertEquals(1, fetchCount)

        // Past the 60s TTL, the cache is stale and fetches fresh models.
        advanceTimeBy(31_000L)
        harness.store.models(Fixtures.MAC)
        assertEquals(2, fetchCount)
    }

    @Test
    fun aCatalogAskedForBeforeTheHostWasLostIsNeitherSharedNorCached() = runTest {
        val asked = ArrayList<JsonObject>()
        val answer = FakeHost.responder()
        val harness =
            Harness(
                this,
                responder = { frame ->
                    when (frame.getValue("call").jsonPrimitive.content) {
                        "snapshot" -> FakeHost.result(frame, Fixtures.snapshotJson())
                        "models" -> null.also { asked.add(frame) }
                        else -> answer(frame)
                    }
                },
            )
        harness.connect(this)
        val store = harness.store
        fun reply(index: Int, model: String) {
            val list = """{"models":[{"id":"$model"}],"defaultModel":"$model"}"""
            harness.socket.deliver(
                FakeHost.result(asked[index], RiverPilotJson.parseToJsonElement(list))
            )
            runCurrent()
        }
        val before = async { runCatching { store.models(Fixtures.MAC) } }
        runCurrent()
        // The relay's socket stays open while the computer leaves and returns.
        harness.socket.deliver("""{"type":"hosts","hosts":[]}""")
        runCurrent()
        harness.socket.deliver(FakeHost.hostsFrame)
        runCurrent()
        val after = async { store.models(Fixtures.MAC) }
        runCurrent()
        assertEquals(2, asked.size)
        reply(0, "old")
        assertNull(store.cachedModels(Fixtures.MAC))
        reply(1, "new")
        assertEquals("new", after.await().defaultModel)
        assertEquals("new", store.cachedModels(Fixtures.MAC)?.defaultModel)
        assertTrue(before.await().isFailure, "nor shown to the menu that asked for it")
    }

    @Test
    fun aFailedMessageIsNotRetriedOnTheModelBeingReplaced() = runTest {
        val changes = ArrayList<JsonObject>()
        var refusing = true
        val answer = FakeHost.responder()
        val harness =
            Harness(
                this,
                responder = { frame ->
                    when (frame.getValue("call").jsonPrimitive.content) {
                        "snapshot" -> FakeHost.result(frame, Fixtures.snapshotJson())
                        "act" ->
                            when {
                                frame
                                    .getValue("args")
                                    .jsonObject
                                    .getValue("action")
                                    .jsonObject["action"]
                                    ?.jsonPrimitive
                                    ?.content == "set_model" -> null.also { changes.add(frame) }
                                refusing -> FakeHost.error(frame, "host unreachable")
                                else -> FakeHost.result(frame, JsonObject(emptyMap()))
                            }
                        else -> answer(frame)
                    }
                },
            )
        harness.connect(this)
        val store = harness.store
        val key = ThreadKey(Fixtures.MAC, Fixtures.SHIP)
        store.send(key.host, key.thread, "look", request = "send-1", delivery = Delivery.Steer)
        runCurrent()
        refusing = false
        store.setModel(key.host, key.thread, ModelSettings("claude-opus-5", "high", null))
        runCurrent()
        assertNull(store.retryPending(key, "send-1"))
        assertTrue(
            store.pending.value[key]?.single()?.error != null,
            "the message is kept to retry",
        )
        harness.socket.deliver(FakeHost.result(changes.single(), JsonObject(emptyMap())))
        runCurrent()
        assertTrue(store.retryPending(key, "send-1") != null)
    }

    @Test
    fun setModelShowsSavingOptimisticallyHandlesRefusalAndReconcilesOnReconnect() = runTest {
        val held = ArrayList<JsonObject>()
        var failNextAct: String? = null
        val harness =
            Harness(
                this,
                responder = { frame ->
                    when (frame.getValue("call").jsonPrimitive.content) {
                        "snapshot" -> FakeHost.result(frame, Fixtures.snapshotJson())
                        "needs" ->
                            FakeHost.result(
                                frame,
                                buildJsonObject {
                                    put("needs", JsonArray(emptyList()))
                                    put("total", 0)
                                },
                            )
                        "act" -> {
                            val err = failNextAct
                            if (err != null) {
                                failNextAct = null
                                FakeHost.error(frame, err)
                            } else {
                                held.add(frame)
                                null
                            }
                        }
                        else -> FakeHost.responder()(frame)
                    }
                },
            )
        harness.connect(this)

        val key = ThreadKey(Fixtures.MAC, Fixtures.SHIP)
        val next = ModelSettings("claude-opus-5", "xhigh", 1_000_000L)

        // Submit starts Saving synchronously and sends set_model on the store's scope.
        harness.store.setModel(Fixtures.MAC, Fixtures.SHIP, next)
        val saving = assertIs<ModelChangeState.Saving>(harness.store.modelChanges.value[key])
        assertEquals(next, saving.requested)
        val queued = QueuedMessage("send-1", Fixtures.SHIP, "later", "queued")
        assertNull(
            harness.store.changeQueued(Fixtures.MAC, queued, QueuedChange.Sending),
            "it could start a turn on the model being replaced",
        )
        assertFalse("claude-opus-5" in harness.store.recentModels(Fixtures.MAC))
        runCurrent()
        assertEquals(1, held.size)

        // Host confirmation updates the thread row, records Recent, and clears Saving.
        harness.socket.deliver(FakeHost.result(held.removeAt(0), JsonObject(emptyMap())))
        runCurrent()
        assertNull(harness.store.modelChanges.value[key])
        assertEquals(listOf("claude-opus-5"), harness.store.recentModels(Fixtures.MAC).take(1))
        val updated = harness.store.host(Fixtures.MAC)?.thread(Fixtures.SHIP)
        assertEquals("claude-opus-5", updated?.model)
        assertEquals("xhigh", updated?.effort)
        assertEquals(1_000_000L, updated?.chosenWindow)

        // A host refusal records Refused with the host's reason, keeps the row, and does not
        // pollute Recent.
        failNextAct = "Unknown model"
        val rejected = ModelSettings("bad-model", "high", null)
        harness.store.setModel(Fixtures.MAC, Fixtures.SHIP, rejected)
        runCurrent()
        val refused = assertIs<ModelChangeState.Refused>(harness.store.modelChanges.value[key])
        assertEquals("Change refused: Unknown model", refused.message)
        assertEquals(
            "claude-opus-5",
            harness.store.host(Fixtures.MAC)?.thread(Fixtures.SHIP)?.model,
        )
        assertFalse("bad-model" in harness.store.recentModels(Fixtures.MAC))

        harness.store.clearModelChangeNotice(key)
        assertNull(harness.store.modelChanges.value[key])

        // Dropping the connection while Saving marks Unconfirmed and reconciles on reconnect.
        val reconnectSocket =
            ScriptedSocket().also {
                it.responder = { frame ->
                    when (frame.getValue("call").jsonPrimitive.content) {
                        "snapshot" -> FakeHost.result(frame, Fixtures.snapshotJson())
                        "needs" ->
                            FakeHost.result(
                                frame,
                                buildJsonObject {
                                    put("needs", JsonArray(emptyList()))
                                    put("total", 0)
                                },
                            )
                        else -> FakeHost.responder()(frame)
                    }
                }
            }
        harness.opener.enqueue(reconnectSocket)
        val pending = ModelSettings("gpt-6-astra", "low", null)
        val job = async { harness.store.setModel(Fixtures.MAC, Fixtures.SHIP, pending).join() }
        runCurrent()
        assertEquals(1, held.size)
        harness.socket.drop()
        runCurrent()
        job.await()
        assertIs<ModelChangeState.Unconfirmed>(harness.store.modelChanges.value[key])

        // Reconnect returns a snapshot without the change -> settles to Refused.
        advanceTimeBy(2_000L)
        runCurrent()
        reconnectSocket.deliver(FakeHost.hostsFrame)
        runCurrent()
        val settled = assertIs<ModelChangeState.Refused>(harness.store.modelChanges.value[key])
        assertTrue(settled.message.contains("Connection was lost"))
    }

    @Test
    fun disambiguatesDuplicateDisplayNamesAcrossSections() {
        val list =
            ModelList(
                models =
                    listOf(
                        ModelOption(
                            id = "hosted-responses/gpt-5.5",
                            model = "gpt-5.5",
                            provider = "hosted-responses",
                            group = "hosted",
                            groupName = "Hosted",
                        ),
                        ModelOption(
                            id = "hosted-chat/gpt-5.5",
                            model = "gpt-5.5",
                            provider = "hosted-chat",
                            group = "hosted",
                            groupName = "Hosted",
                        ),
                    ),
                defaultModel = "hosted-responses/gpt-5.5",
            )

        val sections = list.sections("", pinnedIds = listOf("hosted-responses/gpt-5.5"))
        assertEquals(
            setOf("hosted-responses/gpt-5.5", "hosted-chat/gpt-5.5"),
            sections.flatMap { it.rows }.map { it.rawId }.toSet(),
        )
    }

    @Test
    fun newerThreadEventDuringSetModelIsNotOverwrittenByStaleResponse() = runTest {
        val heldActs = ArrayList<JsonObject>()
        val harness =
            Harness(
                this,
                responder = { frame ->
                    when (frame.getValue("call").jsonPrimitive.content) {
                        "snapshot" -> FakeHost.result(frame, Fixtures.snapshotJson())
                        "needs" ->
                            FakeHost.result(
                                frame,
                                buildJsonObject {
                                    put("needs", JsonArray(emptyList()))
                                    put("total", 0)
                                },
                            )
                        "act" -> {
                            heldActs.add(frame)
                            null
                        }
                        else -> FakeHost.responder()(frame)
                    }
                },
            )
        harness.connect(this)

        val key = ThreadKey(Fixtures.MAC, Fixtures.SHIP)
        harness.store.setModel(
            Fixtures.MAC,
            Fixtures.SHIP,
            ModelSettings("claude-opus-5", "high", null),
        )
        runCurrent()
        assertEquals(1, heldActs.size)

        // A live thread event arrives with a newer authoritative model before the act response
        // returns.
        val currentRow = harness.store.host(Fixtures.MAC)!!.thread(Fixtures.SHIP)!!
        val newerRow =
            currentRow.copy(model = "gpt-6-astra", effort = "xhigh", contextWindow = 1_000_000L)
        harness.socket.deliver(
            FakeHost.event(
                buildJsonObject {
                    put("kind", "thread")
                    put("threadId", Fixtures.SHIP)
                    put(
                        "thread",
                        RiverPilotJson.encodeToJsonElement(RiverPilotThread.serializer(), newerRow),
                    )
                }
            )
        )
        runCurrent()

        // The older set_model RPC returns now; it must NOT overwrite the newer live thread event.
        harness.socket.deliver(FakeHost.result(heldActs.removeAt(0), JsonObject(emptyMap())))
        runCurrent()
        assertNull(harness.store.modelChanges.value[key])
        val finalRow = harness.store.host(Fixtures.MAC)?.thread(Fixtures.SHIP)
        assertEquals("gpt-6-astra", finalRow?.model)
        assertEquals("xhigh", finalRow?.effort)
        assertEquals(1_000_000L, finalRow?.chosenWindow)
    }

    @Test
    fun newerSnapshotDuringSetModelIsNotOverwrittenByStaleResponse() = runTest {
        val heldActs = ArrayList<JsonObject>()
        var snapshotOverride: JsonObject? = null
        val harness =
            Harness(
                this,
                responder = { frame ->
                    when (frame.getValue("call").jsonPrimitive.content) {
                        "snapshot" ->
                            FakeHost.result(frame, snapshotOverride ?: Fixtures.snapshotJson())
                        "needs" ->
                            FakeHost.result(
                                frame,
                                buildJsonObject {
                                    put("needs", JsonArray(emptyList()))
                                    put("total", 0)
                                },
                            )
                        "act" -> {
                            heldActs.add(frame)
                            null
                        }
                        else -> FakeHost.responder()(frame)
                    }
                },
            )
        harness.connect(this)

        val key = ThreadKey(Fixtures.MAC, Fixtures.SHIP)
        harness.store.setModel(
            Fixtures.MAC,
            Fixtures.SHIP,
            ModelSettings("claude-opus-5", "low", null),
        )
        runCurrent()
        assertEquals(1, heldActs.size)

        // A resync installs a newer snapshot with different authoritative settings while set_model
        // is in flight.
        val baseSnapshot = Fixtures.snapshot()
        val updatedThreads =
            baseSnapshot.threads.map { row ->
                if (row.id == Fixtures.SHIP)
                    row.copy(model = "gpt-6-astra", effort = "xhigh", contextWindow = 1_000_000L)
                else row
            }
        snapshotOverride =
            RiverPilotJson.encodeToJsonElement(
                    Snapshot.serializer(),
                    baseSnapshot.copy(threads = updatedThreads),
                )
                .jsonObject
        harness.store.resync(Fixtures.MAC)
        runCurrent()

        // Releasing the stale act response must not clobber the newer snapshot's model settings.
        harness.socket.deliver(FakeHost.result(heldActs.removeAt(0), JsonObject(emptyMap())))
        runCurrent()
        assertNull(harness.store.modelChanges.value[key])
        val finalRow = harness.store.host(Fixtures.MAC)?.thread(Fixtures.SHIP)
        assertEquals("gpt-6-astra", finalRow?.model)
        assertEquals("xhigh", finalRow?.effort)
        assertEquals(1_000_000L, finalRow?.chosenWindow)
    }

    @Test
    fun nothingStartsATurnWhileTheModelIsChanging() = runTest {
        val answering = FakeHost.responder()
        val sent = ArrayList<String>()
        var heldChange: JsonObject? = null
        val harness =
            Harness(
                this,
                responder = { frame ->
                    val call = frame.getValue("call").jsonPrimitive.content
                    val action =
                        ((frame["args"] as? JsonObject)?.get("action") as? JsonObject)
                            ?.get("action")
                            ?.jsonPrimitive
                            ?.content
                    if (action == "set_model") {
                        heldChange = frame
                        null
                    } else {
                        if (call == "answer_question") sent.add(call)
                        else if (call == "act") sent.add(action.orEmpty())
                        when (call) {
                            "snapshot" -> FakeHost.result(frame, Fixtures.snapshotJson())
                            "act",
                            "answer_question" -> FakeHost.result(frame, JsonObject(emptyMap()))
                            else -> answering(frame)
                        }
                    }
                },
            )
        harness.connect(this)
        harness.store.setModel(
            Fixtures.MAC,
            Fixtures.SHIP,
            ModelSettings("claude-opus-5", "low", null),
        )
        runCurrent()
        assertTrue(harness.store.isModelChangePending(ThreadKey(Fixtures.MAC, Fixtures.SHIP)))

        assertFalse(harness.store.act(Fixtures.MAC, Action.Resume(Fixtures.SHIP, "r1")))
        val question =
            Item(
                id = "q1",
                threadId = Fixtures.SHIP,
                kind = ItemKind.Question,
                text = "Which one?",
                state = ItemState.Pending,
                at = "2026-10-19T17:00:00Z",
            )
        val drafts = QuestionDrafts(harness.store, backgroundScope)
        drafts.explain(Fixtures.MAC, question, "q1", "Clarify")
        runCurrent()
        assertTrue(drafts.drafts.value.isEmpty())
        val answer = launch {
            harness.store.answer(
                Fixtures.MAC,
                Fixtures.SHIP,
                "q1",
                mapOf("q1" to Answer(text = "Yes")),
            )
        }
        val edited = launch {
            harness.store.act(
                Fixtures.MAC,
                Action.EditQueued(Fixtures.SHIP, "m1", prompt = "Edited", editing = false),
            )
        }
        // Another thread's work does not wait for this one's model.
        assertTrue(harness.store.act(Fixtures.MAC, Action.Resume("another", "r2")))
        runCurrent()
        assertEquals(listOf("resume"), sent)

        harness.socket.deliver(FakeHost.result(checkNotNull(heldChange), JsonObject(emptyMap())))
        runCurrent()
        answer.join()
        edited.join()
        assertEquals(setOf("answer_question", "edit_queued"), sent.drop(1).toSet())
        assertTrue(harness.store.act(Fixtures.MAC, Action.Resume(Fixtures.SHIP, "r3")))
    }

    @Test
    fun aLostConnectionDoesNotLetATurnStartBeforeTheModelIsKnown() = runTest {
        val sent = ArrayList<String>()
        var heldSnapshot: JsonObject? = null
        var holdSnapshot = false
        val answering = FakeHost.responder()
        val responder: (JsonObject) -> JsonElement? = { frame ->
            val call = frame.getValue("call").jsonPrimitive.content
            val action =
                ((frame["args"] as? JsonObject)?.get("action") as? JsonObject)
                    ?.get("action")
                    ?.jsonPrimitive
                    ?.content
            val mac = frame.getValue("host").jsonPrimitive.content == Fixtures.MAC
            when {
                action == "set_model" -> null
                call == "snapshot" && mac && holdSnapshot -> null.also { heldSnapshot = frame }
                call == "snapshot" -> FakeHost.result(frame, Fixtures.snapshotJson())
                call == "act" || call == "answer_question" -> {
                    sent.add(action ?: call)
                    FakeHost.result(frame, buildJsonObject { put("resumed", 1) })
                }
                else -> answering(frame)
            }
        }
        val harness = Harness(this, responder = responder)
        harness.connect(this)
        val key = ThreadKey(Fixtures.MAC, Fixtures.SHIP)
        val other = harness.store.hosts.value.first { it.id != Fixtures.MAC }.id
        val next = ScriptedSocket().also { it.responder = responder }
        harness.opener.enqueue(next)
        harness.store.setModel(
            Fixtures.MAC,
            Fixtures.SHIP,
            ModelSettings("claude-opus-5", "low", null),
        )
        runCurrent()
        val answer = async {
            runCatching {
                harness.store.answer(
                    Fixtures.MAC,
                    Fixtures.SHIP,
                    "q1",
                    mapOf("q1" to Answer(text = "Yes")),
                )
            }
        }
        val resumed = async { harness.store.resumeAll(other, perHostTimeoutMs = 60_000L) }
        runCurrent()

        holdSnapshot = true
        harness.socket.drop()
        runCurrent()
        assertTrue(answer.await().isFailure)
        advanceTimeBy(2_000L)
        runCurrent()
        next.deliver(FakeHost.hostsFrame)
        runCurrent()
        // The other computer is back and could reach the thread; what became of its model is not.
        assertIs<ModelChangeState.Unconfirmed>(harness.store.modelChanges.value[key])
        assertEquals(emptyList(), sent)

        next.deliver(FakeHost.result(checkNotNull(heldSnapshot), Fixtures.snapshotJson()))
        runCurrent()
        assertIs<ModelChangeState.Refused>(harness.store.modelChanges.value[key])
        assertEquals(1, resumed.await().resumed)
        assertEquals(listOf("resume_all"), sent)
    }

    @Test
    fun aComputerThatStaysOffDoesNotHoldBackTheOthers() = runTest {
        val answering = FakeHost.responder()
        val responder: (JsonObject) -> JsonElement? = { frame ->
            val call = frame.getValue("call").jsonPrimitive.content
            val action =
                ((frame["args"] as? JsonObject)?.get("action") as? JsonObject)
                    ?.get("action")
                    ?.jsonPrimitive
                    ?.content
            when {
                action == "set_model" -> null
                action == "resume_all" ->
                    FakeHost.result(frame, buildJsonObject { put("resumed", 1) })
                call == "snapshot" -> FakeHost.result(frame, Fixtures.snapshotJson())
                else -> answering(frame)
            }
        }
        val harness = Harness(this, responder = responder)
        harness.connect(this)
        val key = ThreadKey(Fixtures.MAC, Fixtures.SHIP)
        val other = harness.store.hosts.value.first { it.id != Fixtures.MAC }.id
        val next =
            ScriptedSocket().also {
                it.responder = { frame ->
                    val snapshot = frame.getValue("call").jsonPrimitive.content == "snapshot"
                    val mac = frame.getValue("host").jsonPrimitive.content == Fixtures.MAC
                    if (snapshot && mac) null else responder(frame)
                }
            }
        harness.opener.enqueue(next)
        harness.store.setModel(
            Fixtures.MAC,
            Fixtures.SHIP,
            ModelSettings("claude-opus-5", "low", null),
        )
        runCurrent()
        harness.socket.drop()
        runCurrent()
        assertIs<ModelChangeState.Unconfirmed>(harness.store.modelChanges.value[key])
        advanceTimeBy(2_000L)
        runCurrent()
        next.deliver(FakeHost.hostsFrame)
        runCurrent()

        advanceTimeBy(ThreadStore.UNCONFIRMED_MODEL_CHANGE_MS)
        runCurrent()
        assertIs<ModelChangeState.Refused>(harness.store.modelChanges.value[key])
        assertEquals(1, harness.store.resumeAll(other).resumed)
    }
}
