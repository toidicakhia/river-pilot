package ai.river.pilot.kit.sample

import ai.river.pilot.kit.Answer
import ai.river.pilot.kit.Capabilities
import ai.river.pilot.kit.ConnectionState
import ai.river.pilot.kit.Direct
import ai.river.pilot.kit.DirectPairing
import ai.river.pilot.kit.DocProgress
import ai.river.pilot.kit.HostInfo
import ai.river.pilot.kit.Item
import ai.river.pilot.kit.ItemKind
import ai.river.pilot.kit.ItemState
import ai.river.pilot.kit.MobileDashboard
import ai.river.pilot.kit.Placement
import ai.river.pilot.kit.PlanSummary
import ai.river.pilot.kit.RelayError
import ai.river.pilot.kit.RelayTransport
import ai.river.pilot.kit.RelayUpdate
import ai.river.pilot.kit.RemoteFolder
import ai.river.pilot.kit.RiverPilotJson
import ai.river.pilot.kit.RiverPilotThread
import ai.river.pilot.kit.RuntimeEvent
import ai.river.pilot.kit.SettledPR
import ai.river.pilot.kit.Snapshot
import ai.river.pilot.kit.ThreadStatus
import ai.river.pilot.kit.TranscriptPage
import java.time.Instant
import java.util.UUID
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.channels.ReceiveChannel
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.booleanOrNull
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.decodeFromJsonElement
import kotlinx.serialization.json.encodeToJsonElement
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import kotlinx.serialization.json.longOrNull
import kotlinx.serialization.json.put

/** An in-memory computer. This transport has no socket, filesystem or model-provider access. */
class SampleComputer(
    dispatcher: CoroutineDispatcher,
    replyDelayMillis: Long = 900,
    now: () -> Instant = Instant::now,
) {
    val client: RelayTransport = SampleTransport(dispatcher, replyDelayMillis, now)

    companion object {
        const val HOST_ID = "5a000000-0000-4000-8000-0000000000aa"
        val pairing =
            DirectPairing(
                "wss://sample.invalid",
                ByteArray(Direct.PIN_BYTES),
                HOST_ID,
                "Sample computer",
                "sample-phone",
            )
    }
}

private class SampleTransport(
    private val dispatcher: CoroutineDispatcher,
    private val replyDelayMillis: Long,
    private val now: () -> Instant,
) : RelayTransport {
    override val url = "wss://sample.invalid"
    private val channel = Channel<RelayUpdate>(Channel.UNLIMITED)
    override val updates: ReceiveChannel<RelayUpdate> = channel
    private val connections = MutableStateFlow<Map<String, ConnectionState>>(emptyMap())
    override val hostConnections: StateFlow<Map<String, ConnectionState>> = connections
    override var openUpdate: RelayUpdate.State? = null
        private set

    private val scope = CoroutineScope(SupervisorJob() + dispatcher)
    private var closed = false
    private val at = now().toString()
    private val threads = SampleContent.threads(at).associateByTo(linkedMapOf()) { it.id }
    private val transcripts = SampleContent.transcripts(threads.values.toList(), at).toMutableMap()
    private var sequence = transcripts.values.flatten().maxOf { it.seq ?: 0 }
    private val replies = mutableMapOf<String, Job>()
    private val merged = mutableSetOf<String>()
    private var plan = SampleContent.plan(at)
    private val brief = SampleContent.brief(at)

    override fun openFor(host: String): RelayUpdate.State? =
        openUpdate.takeIf { host == SampleComputer.HOST_ID }

    override suspend fun start() =
        withContext(dispatcher) {
            check(!closed) { "This sample is closed. Open a new sample to start again." }
            if (openUpdate == null) {
                val opened = RelayUpdate.State(ConnectionState.Open, SampleComputer.HOST_ID)
                openUpdate = opened
                connections.value = mapOf(SampleComputer.HOST_ID to ConnectionState.Open)
                channel.send(opened)
                channel.send(
                    RelayUpdate.Hosts(
                        listOf(
                            HostInfo(
                                SampleComputer.HOST_ID,
                                "Sample computer",
                                Direct.PROTOCOL,
                                "sample",
                            )
                        )
                    )
                )
            }
        }

    override suspend fun close() =
        withContext(dispatcher) {
            closed = true
            openUpdate = null
            connections.value = emptyMap()
            scope.cancel()
            replies.clear()
            channel.close()
            Unit
        }

    override suspend fun networkSwitched() = false

    override suspend fun reconnectNow(fresh: Boolean) = false

    override suspend fun callOn(
        host: String,
        name: String,
        args: JsonElement,
        on: RelayUpdate.State?,
    ): JsonElement =
        withContext(dispatcher) {
            if (on !== openUpdate) throw RelayError.ConnectionLost(name, host)
            call(host, name, args)
        }

    override suspend fun call(host: String, name: String, args: JsonElement): JsonElement =
        withContext(dispatcher) {
            if (closed || openUpdate == null) throw RelayError.NotConnected(name, host)
            if (host != SampleComputer.HOST_ID) refuse("This computer is not part of the sample.")
            val fields = args.jsonObject
            when (name) {
                "snapshot" ->
                    encoded(
                        Snapshot(
                            threads.values.toList(),
                            transcripts.values.flatten().filter { it.isMetadata },
                            emptyList(),
                            emptyMap(),
                            warps = SampleContent.warps,
                            capabilities =
                                Capabilities(
                                    dashboard = true,
                                    questionBatches = true,
                                    questionDismiss = true,
                                    placementEdits = true,
                                    newThreads = true,
                                    models = true,
                                    modelSettings = true,
                                    documents = true,
                                    titleEdits = true,
                                    buildPlan = true,
                                    mergePr = true,
                                ),
                        )
                    )
                "transcript_page" -> {
                    val id = thread(fields.text("threadId")).id
                    encoded(TranscriptPage(id, transcripts[id].orEmpty().toList()))
                }
                "models" -> encoded(SampleContent.models)
                "dashboard" -> {
                    val checkedAt = now().toString()
                    val prs = SampleContent.pullRequests(checkedAt).filter { it.url !in merged }
                    encoded(
                        MobileDashboard(
                            prs,
                            emptyList(),
                            merged.map { SettledPR(it, checkedAt) },
                            prs.size,
                            false,
                            false,
                        )
                    )
                }
                "merge_pr" -> {
                    val pr =
                        SampleContent.pullRequests(at).find {
                            it.url == fields.text("url") && it.url !in merged
                        } ?: refuse("This sample pull request is no longer open.")
                    if (fields.text("method") !in listOf("", "squash", "rebase", "merge"))
                        refuse("Choose a supported merge method.")
                    merged += pr.url
                    buildJsonObject {
                        put("outcome", "merged")
                        put("summary", "Merged the sample pull request. No repository was changed.")
                    }
                }
                "plans" ->
                    buildJsonObject {
                        put(
                            "plans",
                            encoded(
                                listOf(
                                    PlanSummary(
                                        plan.id,
                                        plan.title.orEmpty(),
                                        plan.state,
                                        plan.threadId,
                                        plan.threadTitle,
                                        plan.summary,
                                        tasks = DocProgress(1, 3),
                                        revision = plan.revision?.toDouble(),
                                        at = at,
                                    )
                                )
                            ),
                        )
                        put("threads", JsonArray(emptyList()))
                    }
                "plan" -> {
                    if (fields.text("id") != plan.id) refuse("This sample plan does not exist.")
                    encoded(plan)
                }
                "read_brief" ->
                    if (fields["id"] == null)
                        buildJsonObject { put("briefs", encoded(listOf(brief))) }
                    else {
                        if (fields.text("id") != brief.id)
                            refuse("This sample brief does not exist.")
                        encoded(brief)
                    }
                "build_plan" -> buildPlan(fields)
                "needs" ->
                    buildJsonObject {
                        put("needs", JsonArray(emptyList()))
                        put("total", 0)
                    }
                "create_thread",
                "create_thread_with_options" -> create(fields)
                "list_dir" -> folder(fields.text("path"))
                "answer_question",
                "dismiss_question" -> answer(fields, name == "answer_question")
                "act",
                "command" ->
                    act(fields["action"]?.jsonObject ?: refuse("A sample action is required."))
                "unpair" -> emptyResult()
                else -> refuse("This operation is not available in the sample.")
            }
        }

    private fun act(action: JsonObject): JsonElement {
        if (action.text("action") == "stop_all") {
            val busy = threads.values.filter { it.status.turnUnfinished }.map { it.id }
            busy.forEach(::stop)
            return buildJsonObject { put("stopped", busy.size) }
        }
        val original = thread(action.text("id"))
        val id = original.id
        when (action.text("action")) {
            "send" -> {
                val request = action.text("request").ifEmpty { UUID.randomUUID().toString() }
                if (transcripts[id].orEmpty().any { it.id == request }) return emptyResult()
                settle(id)
                append(id, ItemKind.User, action.text("prompt"), request)
                reply(
                    id,
                    "This is a sample conversation, so nothing runs. On your own computer, your coding agent receives your message and works on it.",
                )
            }
            "stop",
            "kill_thread",
            "cancel_tool" -> stop(id)
            "approve" -> {
                if (
                    transcripts[id].orEmpty().none {
                        it.kind == ItemKind.Approval && it.isPendingRequest
                    }
                )
                    refuse("This sample approval was already resolved.")
                settle(id)
                val allowed = action["allow"]?.jsonPrimitive?.booleanOrNull == true
                reply(
                    id,
                    if (allowed)
                        "Approved in the sample. No command was executed and nothing was deployed."
                    else "Denied in the sample. No command was executed.",
                )
            }
            "set_unread" ->
                change(
                    original.copy(unread = action["unread"]?.jsonPrimitive?.booleanOrNull == true)
                )
            "set_title" -> {
                val title =
                    action.text("title").trim().ifEmpty { refuse("A sample thread needs a title.") }
                change(original.copy(title = title))
            }
            "set_placement" -> {
                val placement =
                    RiverPilotJson.decodeFromJsonElement<Placement>(
                        action["placement"] ?: refuse("Choose a placement.")
                    )
                change(original.copy(placement = placement))
            }
            "set_model" -> {
                val model = action.text("model")
                if (SampleContent.models.models.none { it.id == model })
                    refuse("Choose a sample model.")
                val changed =
                    original.copy(
                        model = model,
                        effort = action.text("effort"),
                        contextWindow = action["contextWindow"]?.jsonPrimitive?.longOrNull,
                    )
                change(changed)
                return encoded(changed)
            }
            else -> refuse("This action is not available in the sample.")
        }
        return emptyResult()
    }

    private fun answer(args: JsonObject, answered: Boolean): JsonElement {
        val id = thread(args.text("threadId")).id
        val answers =
            args["answers"]
                ?.let { RiverPilotJson.decodeFromJsonElement<Map<String, Answer>>(it) }
                .orEmpty()
        val items = transcripts.getValue(id)
        var found = false
        for (index in items.indices) {
            val item = items[index]
            if (item.kind != ItemKind.Question || !item.isPendingRequest) continue
            found = true
            val request =
                item.request?.copy(
                    dismissed = !answered,
                    questions = item.request.questions?.map { it.copy(answer = answers[it.id]) },
                )
            items[index] = item.copy(state = ItemState.Resolved, request = request)
            event(RuntimeEvent("item", id, item = items[index]))
        }
        if (!found) refuse("This sample question was already resolved.")
        if (answered)
            reply(
                id,
                "Your answer is recorded in this sample. On your own computer, the agent continues with your choice.",
            )
        else stop(id)
        return emptyResult()
    }

    private fun create(args: JsonObject): JsonElement {
        val id = args.text("id").ifEmpty { refuse("A new sample thread needs an ID.") }
        if (id in threads) return buildJsonObject { put("id", id) }
        val prompt =
            args.text("prompt").ifBlank { refuse("Add a message to start a sample thread.") }
        val created =
            RiverPilotThread(
                id,
                prompt.lineSequence().first().take(60),
                args.text("cwd").ifEmpty { "/sample/code/rapids" },
                args.text("model").ifEmpty { SampleContent.models.defaultModel },
                Placement.Active,
                position = threads.size,
                lastUsedAt = now().toString(),
                status = ThreadStatus.Idle,
                unread = false,
                warp = args.text("warp").ifEmpty { null },
                effort = args.text("effort"),
            )
        transcripts[id] = mutableListOf()
        change(created)
        append(
            id,
            ItemKind.User,
            prompt,
            args.text("request").ifEmpty { UUID.randomUUID().toString() },
        )
        reply(
            id,
            "This new sample thread stays on your phone. Pair your computer to start a real coding agent.",
        )
        return buildJsonObject { put("id", id) }
    }

    private fun buildPlan(args: JsonObject): JsonElement {
        if (
            args.text("id") != plan.id ||
                args["revision"]?.jsonPrimitive?.longOrNull != plan.revision
        )
            refuse("Open the current sample plan before building it.")
        val id = checkNotNull(plan.threadId)
        if (args.text("threadId").let { it.isNotEmpty() && it != id })
            refuse("This plan belongs to another sample thread.")
        plan = plan.copy(builtRevision = plan.revision)
        append(id, ItemKind.User, "Build the sample plan.")
        reply(
            id,
            "This is a sample plan, so no files change and no commands run. Your own coding agent would work through these steps.",
        )
        return buildJsonObject {
            put("id", plan.id)
            put("threadId", id)
            put("builtRevision", plan.revision)
        }
    }

    private fun folder(path: String): JsonElement {
        val root = "/sample/code"
        val chosen = path.ifBlank { root }.trimEnd('/')
        val entries =
            when (chosen) {
                "/sample" -> listOf(RemoteFolder.Entry("code", root))
                root ->
                    listOf(
                        RemoteFolder.Entry("rapids", "$root/rapids", true),
                        RemoteFolder.Entry("uploads", "$root/uploads", true),
                    )
                "$root/rapids",
                "$root/uploads" -> emptyList()
                else -> refuse("Only the sample folders are available here.")
            }
        return encoded(RemoteFolder(chosen, entries))
    }

    private fun reply(id: String, text: String) {
        replies.remove(id)?.cancel()
        status(id, ThreadStatus.Running)
        replies[id] =
            scope.launch {
                delay(replyDelayMillis)
                append(id, ItemKind.Assistant, text)
                status(id, ThreadStatus.Idle)
                replies.remove(id)
            }
    }

    private fun stop(id: String) {
        replies.remove(id)?.cancel()
        settle(id)
        status(id, ThreadStatus.Idle)
    }

    private fun settle(id: String) {
        val items = transcripts.getValue(id)
        for (index in items.indices) {
            val item = items[index]
            if (!item.isPendingRequest && !item.isToolInFlight) continue
            items[index] =
                item.copy(
                    state =
                        if (item.kind == ItemKind.Tool) ItemState.Complete else ItemState.Resolved,
                    request =
                        item.request?.let { if (it.question) it.copy(dismissed = true) else it },
                    doneAt = now().toString(),
                )
            event(RuntimeEvent("item", id, item = items[index]))
        }
    }

    private fun append(
        id: String,
        kind: ItemKind,
        text: String,
        request: String = UUID.randomUUID().toString(),
    ) {
        sequence += 1
        val item =
            Item(
                request,
                sequence,
                id,
                kind,
                text,
                ItemState.Complete,
                display = "reply",
                at = now().toString(),
                notification = kind == ItemKind.Assistant,
            )
        transcripts.getValue(id).add(item)
        event(RuntimeEvent("item", id, item = item))
    }

    private fun status(id: String, status: ThreadStatus) {
        threads[id] = thread(id).copy(status = status, lastUsedAt = now().toString())
        event(RuntimeEvent("status", id, status = status, turn = status == ThreadStatus.Running))
    }

    private fun change(thread: RiverPilotThread) {
        threads[thread.id] = thread
        event(RuntimeEvent("thread", thread.id, thread = thread))
    }

    private fun event(event: RuntimeEvent) {
        channel
            .trySend(RelayUpdate.Event(SampleComputer.HOST_ID, "river-pilot-event", encoded(event)))
            .getOrThrow()
    }

    private fun thread(id: String): RiverPilotThread =
        threads[id] ?: refuse("This sample thread does not exist.")

    private fun refuse(message: String): Nothing =
        throw RelayError.HostError("sample", SampleComputer.HOST_ID, message)

    private fun JsonObject.text(key: String): String =
        (get(key) as? JsonPrimitive)?.content.orEmpty()

    private fun emptyResult(): JsonObject = JsonObject(emptyMap())

    private inline fun <reified T> encoded(value: T): JsonElement =
        RiverPilotJson.encodeToJsonElement(value)
}
