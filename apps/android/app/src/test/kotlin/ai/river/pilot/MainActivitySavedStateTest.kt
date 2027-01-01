package ai.river.pilot

import ai.river.pilot.kit.RelayTransport
import ai.river.pilot.kit.sample.SampleComputer
import android.content.Intent
import android.os.Bundle
import androidx.compose.ui.test.assertIsDisplayed
import androidx.compose.ui.test.assertTextContains
import androidx.compose.ui.test.junit4.v2.createEmptyComposeRule
import androidx.compose.ui.test.onNodeWithTag
import androidx.compose.ui.test.performClick
import androidx.compose.ui.test.performTextInput
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.runBlocking
import org.junit.After
import org.junit.Rule
import org.junit.Test
import org.junit.runner.RunWith
import org.robolectric.Robolectric
import org.robolectric.RobolectricTestRunner
import org.robolectric.RuntimeEnvironment
import org.robolectric.android.controller.ActivityController
import org.robolectric.annotation.Config
import org.robolectric.shadows.ShadowLooper

@RunWith(RobolectricTestRunner::class)
@Config(sdk = [35], application = RiverPilotApplication::class, qualifiers = "w411dp-h891dp")
class MainActivitySavedStateTest {
    @get:Rule val compose = createEmptyComposeRule()
    private val app
        get() = RuntimeEnvironment.getApplication() as RiverPilotApplication

    private val models = mutableListOf<AppModel>()
    private val clients = mutableListOf<RelayTransport>()
    private var activity: ActivityController<MainActivity>? = null

    @After
    fun tearDown() {
        activity?.pause()?.stop()?.destroy()
        app.modelOverride = null
        runBlocking {
            models.forEach { it.close() }
            clients.forEach { it.close() }
        }
    }

    private fun startModel(): AppModel {
        val client = SampleComputer(Dispatchers.Main.immediate).client
        clients.add(client)
        return AppModel(
                app,
                relayClient = client,
                network = {},
                updatesSupported = false,
                autoDirectPair = false,
            )
            .also {
                models.add(it)
                app.modelOverride = it
                it.start()
            }
    }

    private fun open(saved: Bundle? = null): ActivityController<MainActivity> =
        Robolectric.buildActivity(MainActivity::class.java, Intent(Intent.ACTION_MAIN))
            .create(saved)
            .start()
            .resume()
            .visible()
            .also { activity = it }

    private fun settled(condition: () -> Boolean) =
        compose.waitUntil(10_000) {
            ShadowLooper.idleMainLooper()
            condition()
        }

    @Test
    fun realSearchStateSurvivesActivityRestoreWithANewModelInstance() {
        // The transport is synthetic; this is the real session and real MainActivity saveable tree.
        PairingPreferences(app).saveAll(listOf(SampleComputer.pairing))
        val first = startModel()
        val firstActivity = open()
        settled { first.store.host(SampleComputer.HOST_ID)?.hasCurrentSnapshot == true }
        compose.onNodeWithTag("tab-Search").performClick()
        compose.onNodeWithTag("search-open").performClick()
        compose.onNodeWithTag("search-field").performTextInput("rocks")
        val saved = Bundle()
        compose.runOnIdle {
            firstActivity.pause().saveInstanceState(saved).stop().destroy()
            activity = null
        }
        runBlocking {
            first.close()
            clients.first().close()
        }
        val replacement = startModel()
        open(saved)
        settled { replacement.store.host(SampleComputer.HOST_ID)?.hasCurrentSnapshot == true }
        compose.onNodeWithTag("search-field").assertIsDisplayed().assertTextContains("rocks")
    }
}
