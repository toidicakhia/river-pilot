package ai.river.pilot

import ai.river.pilot.kit.Lookup
import ai.river.pilot.kit.PairingLink
import ai.river.pilot.kit.RiverPilotAddress
import ai.river.pilot.kit.ThreadKey
import ai.river.pilot.kit.UpdateState
import ai.river.pilot.kit.base64Url
import ai.river.pilot.kit.sample.SampleComputer
import ai.river.pilot.ui.AppLinks
import ai.river.pilot.ui.LocalPairingCameraTestOverride
import ai.river.pilot.ui.PairingCameraState
import ai.river.pilot.ui.PairingCameraTestOverride
import ai.river.pilot.ui.PublisherPage
import ai.river.pilot.ui.RiverPilotTheme
import ai.river.pilot.ui.RootScreen
import ai.river.pilot.ui.SettingsSection
import android.content.ClipData
import android.content.ClipboardManager
import android.content.ComponentName
import android.content.Context
import android.content.Intent
import android.net.Uri
import androidx.activity.ComponentActivity
import androidx.compose.material3.Text
import androidx.compose.material3.TextButton
import androidx.compose.runtime.CompositionLocalProvider
import androidx.compose.runtime.key
import androidx.compose.runtime.mutableStateOf
import androidx.compose.ui.platform.LocalUriHandler
import androidx.compose.ui.platform.UriHandler
import androidx.compose.ui.test.assertIsDisplayed
import androidx.compose.ui.test.assertTextContains
import androidx.compose.ui.test.junit4.v2.createComposeRule
import androidx.compose.ui.test.onNodeWithTag
import androidx.compose.ui.test.onNodeWithText
import androidx.compose.ui.test.performClick
import androidx.compose.ui.test.performScrollTo
import androidx.compose.ui.test.performTextInput
import java.io.File
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.runBlocking
import org.junit.After
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotSame
import org.junit.Assert.assertNull
import org.junit.Assert.assertSame
import org.junit.Assert.assertTrue
import org.junit.Before
import org.junit.Rule
import org.junit.Test
import org.junit.rules.ExternalResource
import org.junit.runner.RunWith
import org.robolectric.Robolectric
import org.robolectric.RobolectricTestRunner
import org.robolectric.RuntimeEnvironment
import org.robolectric.Shadows.shadowOf
import org.robolectric.annotation.Config
import org.robolectric.shadows.ShadowLooper

@RunWith(RobolectricTestRunner::class)
@Config(sdk = [35], application = RiverPilotApplication::class, qualifiers = "w411dp-h891dp")
class SampleModeTest {
    // Play's production manifest deliberately has no Compose test activity. Register it only in
    // Robolectric, before the Compose rule starts; no test component is added to the shipped app.
    @get:Rule(order = 0)
    val testActivity =
        object : ExternalResource() {
            override fun before() {
                shadowOf(app.packageManager)
                    .addActivityIfNotPresent(ComponentName(app, ComponentActivity::class.java))
                    .theme = android.R.style.Theme_Material_Light_NoActionBar
            }
        }

    @get:Rule(order = 1) val compose = createComposeRule()
    private val app
        get() = RuntimeEnvironment.getApplication() as RiverPilotApplication

    private lateinit var real: AppModel
    private val parsed = mutableListOf<String>()
    private val realLink =
        PairingLink(
            RiverPilotAddress.Iroh("b".repeat(64), emptyList(), Lookup.Public, emptyList()),
            ByteArray(32) { 1 }.base64Url(),
            "real-computer",
            "My computer",
        )

    @Before
    fun setUp() {
        real =
            AppModel(
                app,
                network = {},
                routes = { error("Sample entry attempted a real connection") },
                parseLink = {
                    parsed.add(it)
                    realLink
                },
            )
        app.modelOverride = real
    }

    @After
    fun tearDown() {
        app.sampleMode.leave()
        settled { sampleDirectories().isEmpty() }
        app.modelOverride = null
        runBlocking { real.close() }
    }

    private fun sampleDirectories() =
        File(app.cacheDir, "river-pilot-sample").listFiles().orEmpty().toList()

    private fun settled(condition: () -> Boolean) =
        compose.waitUntil(10_000) {
            ShadowLooper.idleMainLooper()
            condition()
        }

    private fun showRoot(camera: PairingCameraTestOverride) {
        compose.setContent {
            CompositionLocalProvider(LocalPairingCameraTestOverride provides camera) {
                val shown = app.model
                RiverPilotTheme { key(shown) { RootScreen(shown, app.sampleMode) } }
            }
        }
    }

    @Test
    fun sampleContentLinksStayBlockedWhileExplicitPublisherControlsWork() {
        val opened = mutableListOf<String>()
        val handler =
            object : UriHandler {
                override fun openUri(uri: String) {
                    opened.add(uri)
                }
            }
        val sample = mutableStateOf(true)
        val publisher = "https://publisher.example/privacy"
        val content = "https://content.example/arbitrary"
        compose.setContent {
            CompositionLocalProvider(LocalUriHandler provides handler) {
                AppLinks(sample.value) {
                    val contentHandler = LocalUriHandler.current
                    RiverPilotTheme {
                        SettingsSection {
                            PublisherPage("Privacy", publisher, "privacy-policy")
                            TextButton(onClick = { contentHandler.openUri(content) }) {
                                Text("Content link")
                            }
                        }
                    }
                }
            }
        }
        assertTrue(opened.isEmpty())
        compose.onNodeWithText("Content link").performClick()
        assertTrue(opened.isEmpty())
        compose.onNodeWithTag("privacy-policy").performClick()
        assertEquals(listOf(publisher), opened)
        compose.runOnIdle { sample.value = false }
        compose.onNodeWithText("Content link").performClick()
        assertEquals(listOf(publisher, content), opened)
    }

    @Test
    fun configuredPublisherPagesWorkBeforePairingAndInSampleSettings() {
        val opened = mutableListOf<String>()
        val handler =
            object : UriHandler {
                override fun openUri(uri: String) {
                    opened.add(uri)
                }
            }
        compose.setContent {
            CompositionLocalProvider(LocalUriHandler provides handler) {
                val shown = app.model
                RiverPilotTheme { key(shown) { RootScreen(shown, app.sampleMode) } }
            }
        }
        fun openConfiguredPages() {
            for ((tag, url) in
                listOf(
                    "privacy-policy" to BuildConfig.PRIVACY_URL,
                    "support" to BuildConfig.SUPPORT_URL,
                )) {
                val page = compose.onNodeWithTag(tag)
                if (url.isEmpty()) page.assertDoesNotExist()
                else {
                    page.performScrollTo().assertIsDisplayed().performClick()
                    assertEquals(url, opened.last())
                }
            }
        }
        assertTrue(opened.isEmpty())
        openConfiguredPages()
        compose.onNodeWithTag("sample-try").assertDoesNotExist()
        compose.runOnIdle { app.sampleMode.offer(SampleMode.LINK) }
        settled { app.model.store.host(SampleComputer.HOST_ID)?.hasCurrentSnapshot == true }
        compose.onNodeWithTag("settings").performClick()
        compose.onNodeWithTag("settings-about").performScrollTo().performClick()
        val count = opened.size
        openConfiguredPages()
        assertEquals(count * 2, opened.size)
        assertTrue(app.model.isSample)
        assertTrue(parsed.isEmpty())
    }

    @Test
    fun pastedDemoLinkEntersTheActualScreensAndResetExitAndConnectPreserveTheRealModel() {
        showRoot(PairingCameraTestOverride(PairingCameraState.Ready))
        compose.onNodeWithTag("sample-try").assertDoesNotExist()
        compose.onNodeWithTag("pairing-start").assertIsDisplayed().performClick()
        compose.onNodeWithTag("pairing-next").performClick()
        compose.onNodeWithTag("pairing-use-link").performClick()
        val clipboard = app.getSystemService(ClipboardManager::class.java)!!
        compose.runOnIdle {
            clipboard.setPrimaryClip(ClipData.newPlainText("Demo", SampleMode.LINK))
        }
        compose.onNodeWithTag("pairing-paste").performClick()
        compose.onNodeWithTag("pairing-link").assertTextContains(SampleMode.LINK)
        compose.onNodeWithTag("pairing-connect").performClick()
        settled {
            app.sampleMode.model?.store?.host(SampleComputer.HOST_ID)?.hasCurrentSnapshot == true
        }
        val first = app.model
        assertTrue(first.isSample)
        compose.onNodeWithText("Sample data").assertIsDisplayed()
        assertTrue(first.store.hosts.value.single().snapshot!!.threads.isNotEmpty())
        compose.onNodeWithTag("sample-reset").performClick()
        settled {
            app.model !== first &&
                app.model.store.host(SampleComputer.HOST_ID)?.hasCurrentSnapshot == true
        }
        assertTrue(app.model.isSample)
        compose.onNodeWithTag("sample-exit").performClick()
        compose.runOnIdle {
            assertNull(app.sampleMode.model)
            assertSame(real, app.model)
            assertTrue(real.pairings.isEmpty())
        }
        compose.onNodeWithTag("pairing-start").assertIsDisplayed()
        compose.onNodeWithTag("sample-try").assertDoesNotExist()
        compose.runOnIdle { app.sampleMode.offer(SampleMode.LINK) }
        settled { app.model.store.host(SampleComputer.HOST_ID)?.hasCurrentSnapshot == true }
        compose.onNodeWithTag("sample-connect").performClick()
        compose.runOnIdle {
            assertNull(app.sampleMode.model)
            assertSame(real, app.model)
            assertTrue(real.showAddComputer)
            assertTrue(parsed.isEmpty())
        }
        compose.onNodeWithTag("pairing-screen").assertIsDisplayed()
    }

    @Test
    fun demoLinkEntryWorksWhenCameraAccessIsRefused() {
        showRoot(PairingCameraTestOverride(PairingCameraState.Refused))
        compose.onNodeWithTag("pairing-start").performClick()
        compose.onNodeWithTag("pairing-next").performClick()
        compose.onNodeWithTag("pairing-link").performTextInput(SampleMode.LINK)
        compose.onNodeWithTag("pairing-connect").performClick()
        settled { app.model.store.host(SampleComputer.HOST_ID)?.hasCurrentSnapshot == true }
        compose.onNodeWithText("Sample data").assertIsDisplayed()
        assertTrue(app.model.isSample)
        assertTrue(parsed.isEmpty())
        assertTrue(real.pairings.isEmpty())
    }

    @Test
    fun scannedDemoLinkEntersSampleWithoutPairingARealComputer() {
        var scan: ((String) -> Unit)? = null
        showRoot(
            PairingCameraTestOverride(
                PairingCameraState.Ready,
                scannerContent = { _, onCode -> scan = onCode },
            )
        )
        compose.onNodeWithTag("pairing-start").performClick()
        compose.onNodeWithTag("pairing-next").performClick()
        compose.runOnIdle { requireNotNull(scan)(SampleMode.LINK) }
        settled { app.model.store.host(SampleComputer.HOST_ID)?.hasCurrentSnapshot == true }
        compose.onNodeWithText("Sample data").assertIsDisplayed()
        assertTrue(app.model.isSample)
        assertTrue(parsed.isEmpty())
        assertTrue(real.pairings.isEmpty())
    }

    @Test
    fun samplePreferencesAndDraftsResetWithoutTouchingTheUsersStorage() {
        val realPreferences = app.getSharedPreferences("river-pilot", Context.MODE_PRIVATE)
        realPreferences.edit().putString("keep", "real preference").commit()
        real.chooseAppearance(Appearance.Dark)
        val realStorage =
            File(app.noBackupFilesDir, "sample-test-real-data").apply { writeText("real cache") }
        val pairingBefore = PairingPreferences(app).loadAll()
        app.sampleMode.enter()
        val first = app.model
        first.chooseAppearance(Appearance.Light)
        val key = ThreadKey(SampleComputer.HOST_ID, "synthetic-thread")
        val draft = first.messageDrafts.editor(key)
        draft.enter()
        settled { draft.ready }
        draft.text = "An unsent sample draft"
        draft.leave()
        app.sampleMode.reset()
        val next = app.model
        assertNotSame(first, next)
        assertEquals(Appearance.System, next.appearance)
        val fresh = next.messageDrafts.editor(key)
        fresh.enter()
        settled { fresh.ready }
        assertEquals("", fresh.text)
        fresh.leave()
        app.sampleMode.leave()
        settled { sampleDirectories().isEmpty() }
        assertEquals(Appearance.Dark, real.appearance)
        assertEquals("real preference", realPreferences.getString("keep", null))
        assertEquals("real cache", realStorage.readText())
        assertEquals(pairingBefore, PairingPreferences(app).loadAll())
        realStorage.delete()
    }

    @Test
    fun aSampleNeverStartsUsageUpdatesNotificationsOrNetworkMonitoring() {
        val computer = SampleComputer(Dispatchers.Main.immediate)
        val context = SampleContext(app, File(app.cacheDir, "isolated-sample-test"))
        val model =
            AppModel(
                context,
                relayClient = computer.client,
                routes = { error("Sample requested a real route") },
                network = { error("Sample started network monitoring") },
                updateClient = { error("Sample created an updater") },
                updatesSupported = true,
                createUsage = { error("Sample created analytics") },
                sampleMode = app.sampleMode,
            )
        try {
            model.start()
            model.foregrounded()
            model.backgrounded()
            model.foregrounded()
            model.alerts.choose(true)
            model.alerts.choose(false)
            model.updates.checkNow()
            assertNull(model.usage)
            assertFalse(model.alerts.enabled)
            assertFalse(model.alerts.allowed())
            assertEquals(UpdateState.Unsupported, model.updates.state.value)
        } finally {
            runBlocking {
                model.close()
                computer.client.close()
            }
        }
    }

    @Test
    fun reviewerLinksSelectSampleBeforePairingAndRealLinksLeaveItForConfirmation() {
        val controller =
            Robolectric.buildActivity(
                    MainActivity::class.java,
                    Intent(Intent.ACTION_VIEW, Uri.parse(SampleMode.LINK)),
                )
                .create()
        assertTrue(app.model.isSample)
        assertTrue(parsed.isEmpty())
        val first = app.model
        assertSame(real, app.initializedModelOrNull())
        app.sampleMode.offer(SampleMode.LINK)
        assertSame(first, app.model)
        app.sampleMode.offer("river-pilot://pair?v=2&code=review-test")
        assertNull(app.sampleMode.model)
        assertSame(real, app.model)
        assertEquals(listOf("river-pilot://pair?v=2&code=review-test"), parsed)
        assertEquals(realLink, real.offeredLink)
        assertTrue(real.pairings.isEmpty())
        controller.destroy()
    }

    @Test
    fun installerCallbacksUseOnlyAnInitializedRealModel() {
        app.modelOverride = null
        app.sampleMode.enter()
        assertTrue(app.model.isSample)
        assertNull(app.initializedModelOrNull())
        app.modelOverride = real
        assertSame(real, app.initializedModelOrNull())
        assertTrue(app.model.isSample)
    }

    @Test
    fun forgettingTheSampleReturnsToTheExistingRealModel() {
        app.sampleMode.enter()
        app.model.forget(SampleComputer.HOST_ID)
        assertNull(app.sampleMode.model)
        assertSame(real, app.model)
        assertTrue(real.pairings.isEmpty())
    }

    @Test
    fun onlyTheStandaloneDemoMarkerSelectsSampleMode() {
        assertTrue(SampleMode.isLink(SampleMode.LINK))
        assertTrue(SampleMode.isLink(" RIVER-PILOT://PAIR?DEMO "))
        for (text in
            listOf(
                "https://pair?demo",
                "river-pilot://other?demo",
                "river-pilot://pair?demo&code=abc",
                "river-pilot://pair?demo=true",
                "river-pilot://pair?code=demo",
                "river-pilot://pair/path?demo",
                "river-pilot://pair?demo#fragment",
                "river-pilot://user@pair?demo",
            )) assertFalse(text, SampleMode.isLink(text))
    }
}
