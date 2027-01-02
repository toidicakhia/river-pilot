package ai.river.pilot.ui

import ai.river.pilot.BuildConfig
import ai.river.pilot.R
import androidx.compose.foundation.clickable
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.layout.size
import androidx.compose.foundation.text.selection.SelectionContainer
import androidx.compose.material3.Icon
import androidx.compose.material3.Text
import androidx.compose.runtime.Composable
import androidx.compose.runtime.CompositionLocalProvider
import androidx.compose.runtime.compositionLocalOf
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.remember
import androidx.compose.runtime.setValue
import androidx.compose.ui.Modifier
import androidx.compose.ui.platform.LocalUriHandler
import androidx.compose.ui.platform.UriHandler
import androidx.compose.ui.platform.testTag
import androidx.compose.ui.res.stringResource
import androidx.compose.ui.semantics.Role
import androidx.compose.ui.unit.dp

private val LocalPublisherUriHandler = compositionLocalOf<UriHandler?> { null }

/** Sample content cannot open external links; explicit publisher controls still can. */
@Composable
internal fun AppLinks(sample: Boolean, content: @Composable () -> Unit) {
    val handler = LocalUriHandler.current
    CompositionLocalProvider(
        LocalPublisherUriHandler provides handler,
        LocalUriHandler provides if (sample) SampleUris else handler,
        content = content,
    )
}

private object SampleUris : UriHandler {
    override fun openUri(uri: String) = Unit
}

@Composable
internal fun PublisherPages() {
    PublisherPage(
        stringResource(R.string.settings_privacy),
        BuildConfig.PRIVACY_URL,
        "privacy-policy",
    )
    PublisherPage(stringResource(R.string.settings_support), BuildConfig.SUPPORT_URL, "support")
}

@Composable
internal fun PublisherPage(label: String, url: String, tag: String) {
    if (url.isEmpty()) return
    val handler = LocalPublisherUriHandler.current ?: LocalUriHandler.current
    var failed by remember(url) { mutableStateOf(false) }
    SettingsDivider()
    SettingsRow(
        Modifier.testTag(tag).clickable(role = Role.Button) {
            failed = runCatching { handler.openUri(url) }.isFailure
        }
    ) {
        Text(label, Modifier.weight(1f))
        Icon(ThreadGlyph.Link.image, null, Modifier.size(18.dp), tint = RiverPilotPalette.muted)
    }
    if (failed) {
        SelectionContainer { Caption(url, Modifier.padding(horizontal = 16.dp, vertical = 8.dp)) }
    }
}
