package ai.river.pilot.kit

/** Ordered phone-local pinned models persistence, matching desktop's `model-favorites.ts`. */
object PinnedModels {
    fun decode(raw: String?): List<String> =
        raw?.lineSequence()?.map { it.trim() }?.filter { it.isNotEmpty() }?.distinct()?.toList()
            ?: emptyList()

    fun encode(ids: List<String>): String =
        ids.asSequence().map { it.trim() }.filter { it.isNotEmpty() }.distinct().joinToString("\n")

    fun toggle(current: List<String>, id: String): List<String> {
        val clean = id.trim()
        if (clean.isEmpty()) return current
        return if (clean in current) current.filterNot { it == clean } else current + clean
    }
}

/**
 * Formatting, grouping, pinning, older-version folding, and multi-token search for a host's
 * [ModelList], aligned with desktop's `apps/desktop/src/models.ts` and `Palette.tsx`.
 */
object ModelDisplay {
    private val orgPrefix =
        Regex("^(?:deepseek-ai|zai-org|moonshotai|meta-llama|Qwen)/", RegexOption.IGNORE_CASE)
    private val versionedSlug =
        Regex(
            "^(claude|gpt|gemini|glm|deepseek|kimi|llama|qwen|grok|mistral|muse)[- ]?((?:[a-z]+-)*v?\\d[\\w.:-]*)$",
            RegexOption.IGNORE_CASE,
        )
    private val minorHyphen = Regex("(\\d)-(\\d)(?=-|$)")

    /** Format known versioned catalog names cleanly while leaving custom references intact. */
    fun displayName(option: ModelOption): String = displayName(servedId(option))

    fun displayName(id: String): String {
        val trimmed = id.trim()
        if (trimmed.isEmpty()) return ""
        val stripped =
            orgPrefix.replace(trimmed, "").let {
                if ('/' in it) it.substringAfterLast('/').ifEmpty { it } else it
            }
        val match = versionedSlug.matchEntire(stripped) ?: return stripped
        val family = match.groupValues[1].lowercase()
        val brand =
            when (family) {
                "gpt",
                "glm" -> family.uppercase()
                "deepseek" -> "DeepSeek"
                else -> family.replaceFirstChar { it.titlecase() }
            }
        val version =
            match.groupValues[2].replaceFirst(minorHyphen, "$1.$2").split('-').joinToString(" ") {
                part ->
                part.replaceFirstChar { it.titlecase() }
            }
        return if (family == "gpt") "$brand-$version" else "$brand $version"
    }

    /** Human-readable reasoning effort label, matching desktop's `effortLabel`. */
    fun effortLabel(level: String): String =
        when (level.trim().lowercase()) {
            "xhigh" -> "Extra High"
            "" -> ""
            else -> level.trim().replaceFirstChar { it.titlecase() }
        }

    /** Human-readable fallback label for a raw provider or owner slug. */
    fun providerLabel(raw: String): String {
        val clean = raw.trim()
        if (clean.isEmpty()) return ""
        return when (clean.lowercase()) {
            "openai" -> "OpenAI"
            "anthropic" -> "Anthropic"
            "google" -> "Google"
            "xai" -> "xAI"
            "deepseek" -> "DeepSeek"
            "openrouter" -> "OpenRouter"
            "lmstudio" -> "LM Studio"
            "chatgpt" -> "ChatGPT"
            else -> clean.replaceFirstChar { it.titlecase() }
        }
    }

    internal fun servedId(option: ModelOption): String =
        option.model?.takeIf { it.isNotBlank() } ?: option.id
}

data class ModelSectionRow(
    val option: ModelOption,
    val displayName: String,
    /** Raw identifier shown when needed to disambiguate rows with identical display names. */
    val rawId: String? = null,
    /** Provider/group heading, for rows shown outside their provider's section. */
    val source: String? = null,
    val pinned: Boolean = false,
)

data class ModelSection(
    /**
     * Stable key: `"provider:<groupId>"`, [OLDER], `"search"`, or one of the quick page's three.
     */
    val id: String,
    /** Visible heading, or null for search results and older versions. */
    val title: String?,
    val rows: List<ModelSectionRow>,
) {
    companion object {
        /** Superseded versions of every provider, last, for the list to keep collapsed. */
        const val OLDER = "older"

        // The sections of [quickSections], which the app gives their headings.
        const val PINNED = "pinned"
        const val RECENT = "recent"
        const val SUGGESTED = "suggested"
    }
}

private val versionParseRegex = Regex("^(\\D*)(\\d+(?:[.-]\\d+)*)(.*)$")
private val datedSuffixRegex = Regex("-(20\\d\\d-?\\d\\d-?\\d\\d)$")
private val paramSizeRegex =
    Regex("(^|[-_ ])(\\d+(?:\\.\\d+)?[bm])(?=$|[-_ :]|\\z)", RegexOption.IGNORE_CASE)
private val familyPartsRegex = Regex("^(\\D+?)(\\d+(?:[.-]\\d+)*)(.*)$")
private const val QUICK_ROWS = 4

/**
 * Newest first within a family: `gpt-5.6` before `gpt-5.5`, `claude-opus-5-5` before
 * `claude-opus-5`, and a bare id before its variants (`gpt-5.5` before `gpt-5.5-mini`). Families
 * sort alphabetically.
 */
internal fun compareNewestFirst(a: String, b: String): Int {
    data class Parsed(val family: String, val version: List<Long>, val variant: String)
    fun parse(id: String): Parsed {
        val match = versionParseRegex.matchEntire(id) ?: return Parsed(id, emptyList(), "")
        val nums = match.groupValues[2].split('.', '-').mapNotNull { it.toLongOrNull() }
        return Parsed(match.groupValues[1], nums, match.groupValues[3])
    }
    val left = parse(a)
    val right = parse(b)
    val familyCmp = left.family.compareTo(right.family, ignoreCase = true)
    if (familyCmp != 0) return familyCmp
    val maxLen = maxOf(left.version.size, right.version.size)
    for (i in 0 until maxLen) {
        val lv = left.version.getOrElse(i) { 0L }
        val rv = right.version.getOrElse(i) { 0L }
        if (lv != rv) return rv.compareTo(lv)
    }
    val leftHasVariant = left.variant.isNotEmpty()
    val rightHasVariant = right.variant.isNotEmpty()
    if (leftHasVariant != rightHasVariant) return if (leftHasVariant) 1 else -1
    return left.variant.compareTo(right.variant, ignoreCase = true)
}

private fun providerKeyOf(option: ModelOption): String =
    option.provider?.takeIf { it.isNotBlank() }
        ?: option.owner?.takeIf { it.isNotBlank() }
        ?: option.id.substringBefore('/', "").takeIf { '/' in option.id }
        ?: ""

private fun groupKeyOf(option: ModelOption): String =
    option.group?.takeIf { it.isNotBlank() } ?: providerKeyOf(option)

private fun groupHeadingsOf(models: List<ModelOption>): Map<String, String> {
    val names = LinkedHashMap<String, String>()
    for (option in models) {
        val key = groupKeyOf(option)
        if (key !in names) {
            val explicit =
                if (!option.group.isNullOrBlank()) option.groupName else option.providerName
            val label =
                explicit?.takeIf { it.isNotBlank() }
                    ?: ModelDisplay.providerLabel(key).ifEmpty { "Other" }
            names[key] = label
        }
    }
    fun apart(id: String): String =
        if (id.isBlank()) names.getValue(id) else "${names.getValue(id)} ($id)"
    val headings = LinkedHashMap(names)
    while (true) {
        val counts = HashMap<String, Int>()
        for (heading in headings.values) counts[heading] = (counts[heading] ?: 0) + 1
        val colliding =
            headings.entries.filter { (id, heading) ->
                (counts[heading] ?: 0) > 1 && heading != apart(id)
            }
        if (colliding.isEmpty()) return headings
        for ((id, _) in colliding) headings[id] = apart(id)
    }
}

/**
 * Identify older versions / dated snapshots within each provider + model family, preserving
 * parameter-size variants (`8B`, `70B`) as separate families.
 */
internal fun olderModelIds(models: List<ModelOption>): Set<String> {
    data class Latest(val id: String, val name: String, val date: String)
    val older = HashSet<String>()
    val latest = HashMap<String, Latest>()
    for (option in models) {
        val raw = ModelDisplay.servedId(option)
        val dateMatch = datedSuffixRegex.find(raw)
        val date = dateMatch?.groupValues?.get(1).orEmpty()
        val name = if (date.isNotEmpty()) raw.dropLast(date.length + 1) else raw
        val sizes = mutableListOf<String>()
        val sized =
            paramSizeRegex.replace(name) { match ->
                sizes.add(match.groupValues[2].lowercase())
                "${match.groupValues[1]}#"
            }
        val parts = familyPartsRegex.matchEntire(sized)
        val family =
            if (parts != null)
                "${parts.groupValues[1]}#${parts.groupValues[3]}#${sizes.joinToString(",")}"
            else "$sized#${sizes.joinToString(",")}"
        val key = "${providerKeyOf(option)}\n$family"
        val candidate = Latest(option.id, name, date.replace("-", ""))
        val previous = latest[key]
        if (previous != null) {
            val order = compareNewestFirst(name, previous.name)
            if (
                order > 0 ||
                    (order == 0 &&
                        (previous.date.isEmpty() ||
                            (date.isNotEmpty() && previous.date >= candidate.date)))
            ) {
                older.add(option.id)
                continue
            }
            older.add(previous.id)
        }
        latest[key] = candidate
    }
    return older
}

private fun matchScore(term: String, text: String): Int {
    if (term.isEmpty()) return 1
    if (text.isEmpty()) return 0
    val haystack = text.lowercase()
    val needle = term.lowercase()
    if (haystack == needle) return 4
    if (haystack.startsWith(needle)) return 3
    if (needle in haystack) return 2
    var index = 0
    for (ch in needle) {
        index = haystack.indexOf(ch, index)
        if (index < 0) return 0
        index += 1
    }
    return 1
}

private class CatalogContext(
    val list: ModelList,
    val current: String,
    pinnedIds: List<String>,
    recentIds: List<String>,
) {
    /** Each id once, the first as in [ModelList.option]: the full list keys its rows by them. */
    val listed = list.models.distinctBy { it.id }
    val catalogById = listed.associateBy { it.id }
    val allModels =
        if (current.isNotBlank() && current !in catalogById) {
            listOf(ModelOption(current)) + listed
        } else {
            listed
        }
    val headings = groupHeadingsOf(allModels)
    /** A model pinned on another computer that this one does not list is left out. */
    val pinned = pinnedIds.distinct().mapNotNull { catalogById[it] }
    val pinnedSet = pinned.mapTo(HashSet()) { it.id }
    val configuredOrder = list.providers?.takeIf { it.isNotEmpty() } ?: ModelList.OWNER_ORDER

    /** Versions a newer one replaced, but for the current model, the default one and [shown]. */
    fun olderBut(shown: Collection<String>): Set<String> =
        olderModelIds(listed) - shown.toSet() - setOfNotNull(current, list.defaultModel)

    val recentOrder =
        (sequenceOf(current) + recentIds.asSequence())
            .map { it.trim() }
            .filter { it.isNotEmpty() }
            .distinct()
            .toList()
    // Compute display-name collisions across the complete catalog per provider group so rows stay
    // distinguishable across every section and search result.
    val collidingNames =
        allModels
            .groupingBy { groupKeyOf(it) to ModelDisplay.displayName(it) }
            .eachCount()
            .filterValues { it > 1 }
            .keys

    fun headingOf(option: ModelOption): String? =
        headings[groupKeyOf(option)]?.takeIf { it.isNotBlank() }

    fun providerRank(option: ModelOption): Int {
        val group = groupKeyOf(option)
        val idx = configuredOrder.indexOf(group)
        if (idx >= 0) return idx
        val ownerIdx = option.owner?.let { configuredOrder.indexOf(it) } ?: -1
        return if (ownerIdx >= 0) ownerIdx else configuredOrder.size
    }

    fun recencyRank(id: String): Int {
        val idx = recentOrder.indexOf(id)
        return if (idx < 0) recentOrder.size else idx
    }

    val byProviderAndNewest =
        Comparator<ModelOption> { a, b ->
            val rankCmp = providerRank(a).compareTo(providerRank(b))
            if (rankCmp != 0) return@Comparator rankCmp
            val headingCmp = (headingOf(a) ?: "").compareTo(headingOf(b) ?: "", ignoreCase = true)
            if (headingCmp != 0) return@Comparator headingCmp
            val newestCmp = compareNewestFirst(ModelDisplay.servedId(a), ModelDisplay.servedId(b))
            if (newestCmp != 0) return@Comparator newestCmp
            a.id.compareTo(b.id, ignoreCase = true)
        }

    fun rowFor(option: ModelOption, source: String?): ModelSectionRow {
        val display = ModelDisplay.displayName(option)
        val needsRaw = (groupKeyOf(option) to display) in collidingNames && option.id != display
        return ModelSectionRow(
            option = option,
            displayName = display,
            rawId = if (needsRaw) option.id else null,
            source = source,
            pinned = option.id in pinnedSet,
        )
    }

    fun search(query: String): List<ModelSectionRow> {
        val terms = query.trim().split(Regex("\\s+")).filter { it.isNotEmpty() }
        if (terms.isEmpty()) return emptyList()
        data class Scored(val option: ModelOption, val total: Int, val min: Int)
        return allModels
            .mapNotNull { option ->
                val display = ModelDisplay.displayName(option)
                val served = ModelDisplay.servedId(option)
                val heading = headingOf(option).orEmpty()
                val fields =
                    listOfNotNull(
                        option.id,
                        served,
                        display,
                        option.owner,
                        option.provider,
                        option.providerName,
                        option.groupName,
                        heading,
                    )
                var total = 0
                var min = Int.MAX_VALUE
                for (term in terms) {
                    val best = fields.maxOfOrNull { matchScore(term, it) } ?: 0
                    if (best == 0) return@mapNotNull null
                    total += best
                    if (best < min) min = best
                }
                Scored(option, total, min)
            }
            .sortedWith(
                compareByDescending<Scored> { it.min }
                    .thenByDescending { it.total }
                    .thenByDescending { it.option.id in pinnedSet }
                    .thenComparator { a, b -> byProviderAndNewest.compare(a.option, b.option) }
            )
            .map { (option, _, _) -> rowFor(option, source = headingOf(option)) }
    }
}

/**
 * The composer menu's few models: every pinned one in the order pinned, then the current, recently
 * used and latest ones up to [QUICK_ROWS]. The current model always shows, so its check does.
 */
fun ModelList.quickModels(
    current: String,
    pinnedIds: List<String> = emptyList(),
    recentIds: List<String> = emptyList(),
): List<ModelSectionRow> {
    val ctx = CatalogContext(this, current, pinnedIds, recentIds)
    val replaced = ctx.olderBut(pinnedIds)
    fun recent(option: ModelOption) = ctx.recencyRank(option.id) < ctx.recentOrder.size
    val others =
        ctx.allModels
            .filter { it.id !in ctx.pinnedSet && (recent(it) || it.id !in replaced) }
            .sortedWith(
                compareBy<ModelOption> { ctx.recencyRank(it.id) }
                    .thenBy { it.id != defaultModel }
                    .thenComparator(ctx.byProviderAndNewest::compare)
            )
    // `current` ranks first among the others, so one place is enough to keep it.
    val needed = if (current.isBlank() || current in ctx.pinnedSet) 0 else 1
    val room = maxOf(QUICK_ROWS - ctx.pinned.size, needed)
    return (ctx.pinned + others.take(room)).map { ctx.rowFor(it, source = ctx.headingOf(it)) }
}

/**
 * [quickModels] in sections: the pinned ones, then the rest. The rest are recent only when each has
 * been used here, the current one included. Otherwise some only fill the list, and it says so.
 */
fun ModelList.quickSections(
    current: String,
    pinnedIds: List<String> = emptyList(),
    recentIds: List<String> = emptyList(),
): List<ModelSection> {
    val (pinned, others) = quickModels(current, pinnedIds, recentIds).partition { it.pinned }
    val recent = others.all { it.option.id == current || it.option.id in recentIds }
    val rest = if (recent) ModelSection.RECENT else ModelSection.SUGGESTED
    return listOf(ModelSection(ModelSection.PINNED, null, pinned), ModelSection(rest, null, others))
        .filter { it.rows.isNotEmpty() }
}

/**
 * The whole catalog: each provider's latest and pinned models, then every older version. Only the
 * [shownPins] count as pinned for that, so a page that keeps them leaves a row it pins in place. A
 * [query] gives one ranked section instead, older versions included.
 */
fun ModelList.sections(
    current: String,
    query: String = "",
    pinnedIds: List<String> = emptyList(),
    shownPins: List<String> = pinnedIds,
): List<ModelSection> {
    val ctx = CatalogContext(this, current, pinnedIds, emptyList())
    if (query.isNotBlank()) {
        val matches = ctx.search(query)
        return if (matches.isEmpty()) emptyList() else listOf(ModelSection("search", null, matches))
    }
    fun outside(options: List<ModelOption>) =
        options.map { ctx.rowFor(it, source = ctx.headingOf(it)) }
    val replaced = ctx.olderBut(shownPins)
    val (older, latest) =
        ctx.allModels.sortedWith(ctx.byProviderAndNewest).partition { it.id in replaced }
    return buildList {
        for ((group, options) in latest.groupBy(::groupKeyOf)) {
            val rows = options.map { ctx.rowFor(it, source = null) }
            add(ModelSection("provider:$group", ctx.headings.getValue(group), rows))
        }
        if (older.isNotEmpty()) add(ModelSection(ModelSection.OLDER, null, outside(older)))
    }
}
