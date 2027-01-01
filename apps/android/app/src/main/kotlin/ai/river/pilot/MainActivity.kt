package ai.river.pilot

import ai.river.pilot.ui.RiverPilotTheme
import ai.river.pilot.ui.RootScreen
import android.content.Intent
import android.graphics.Color
import android.os.Bundle
import android.os.SystemClock
import android.view.KeyEvent
import android.view.View
import android.view.ViewTreeObserver
import androidx.activity.ComponentActivity
import androidx.activity.SystemBarStyle
import androidx.activity.compose.setContent
import androidx.activity.enableEdgeToEdge
import androidx.compose.foundation.isSystemInDarkTheme
import androidx.compose.runtime.LaunchedEffect
import androidx.compose.runtime.key
import androidx.core.view.ViewCompat
import androidx.core.view.WindowInsetsCompat

// Compose reports a text input session on the focused Android view, even with a hidden IME.
internal fun KeyEvent.isPlacementUndo(focus: View?, ime: Boolean): Boolean =
    action == KeyEvent.ACTION_DOWN && keyCode == KeyEvent.KEYCODE_Z && repeatCount == 0 &&
        (hasModifiers(KeyEvent.META_CTRL_ON) || hasModifiers(KeyEvent.META_META_ON)) &&
        flags and KeyEvent.FLAG_SOFT_KEYBOARD == 0 && !ime && focus?.onCheckIsTextEditor() != true

/** Keep the system splash during a fast restore, never wait for a slow computer. */
internal fun View.holdStartupSplash(startMillis: Long, cold: Boolean, intent: Intent, loading: () -> Boolean) {
    if (!cold || intent.action != Intent.ACTION_MAIN || !loading()) return
    viewTreeObserver.addOnPreDrawListener(object : ViewTreeObserver.OnPreDrawListener {
        override fun onPreDraw(): Boolean {
            if (SystemClock.uptimeMillis() - startMillis < 400L && loading()) return false
            viewTreeObserver.removeOnPreDrawListener(this)
            return true
        }
    })
}

class MainActivity : ComponentActivity() {
    private val pilot get() = application as RiverPilotApplication
    private val model get() = pilot.model

    override fun onCreate(savedInstanceState: Bundle?) {
        val start = SystemClock.uptimeMillis()
        super.onCreate(savedInstanceState)
        enableEdgeToEdge()
        val cold = savedInstanceState == null && (application as RiverPilotApplication).initializedModelOrNull() == null
        window.decorView.holdStartupSplash(start, cold, intent) { model.awaitingFirstSidebar }
        // Only a fresh start follows a pairing link; a restored activity has used it, and comes
        // back to the screens it showed.
        if (savedInstanceState == null) {
            pairingLink(intent)?.let(pilot.sampleMode::offer)
        } else {
            if (savedInstanceState.getBoolean("sample")) pilot.sampleMode.enter()
            savedInstanceState.getBundle("navigation")?.let(model::restoreNavigation)
        }
        // A new tap can also restore a task. Consumed tickets never navigate twice.
        openNotification(intent)
        setContent {
            val dark = when (model.appearance) {
                Appearance.System -> isSystemInDarkTheme()
                Appearance.Light -> false
                Appearance.Dark -> true
            }
            val darkBars = dark || !model.connects || model.showAddComputer
            LaunchedEffect(darkBars) {
                val style = SystemBarStyle.auto(Color.TRANSPARENT, Color.TRANSPARENT) { darkBars }
                enableEdgeToEdge(statusBarStyle = style, navigationBarStyle = style)
            }
            RiverPilotTheme(
                dark = dark,
                palette = model.palette,
                pureBlack = model.pureBlack,
                readingPercent = model.readingPercent,
            ) {
                // Real sessions keep saveable UI keys across process death; each sample reset is fresh.
                key(model.takeIf { it.isSample }) { RootScreen(model, pilot.sampleMode) }
            }
        }
    }

    override fun onKeyDown(keyCode: Int, event: KeyEvent): Boolean {
        // Focused views get the event first. Even if an empty editor declined it, leave it alone.
        if (keyCode == KeyEvent.KEYCODE_Z) {
            val ime = ViewCompat.getRootWindowInsets(window.decorView)?.isVisible(WindowInsetsCompat.Type.ime()) == true
            if (event.isPlacementUndo(currentFocus, ime) && model.store.placementUndo.undoLatest()) return true
        }
        return super.onKeyDown(keyCode, event)
    }

    override fun onSaveInstanceState(outState: Bundle) {
        super.onSaveInstanceState(outState)
        outState.putBoolean("sample", model.isSample)
        outState.putBundle("navigation", model.saveNavigation())
    }

    override fun onNewIntent(intent: Intent) {
        super.onNewIntent(intent)
        pairingLink(intent)?.let(pilot.sampleMode::offer)
        openNotification(intent)
    }

    private fun openNotification(intent: Intent) {
        if (model.isSample && isThreadAlertIntent(intent) && pilot.refreshModel.alerts.canOpen(intent)) {
            pilot.sampleMode.leave()
        }
        model.alerts.open(intent)
    }

    // A slow computer must not redirect the user after they start doing something else.
    override fun onUserInteraction() {
        super.onUserInteraction()
        model.alerts.cancelOpening()
    }

    override fun onStop() {
        model.alerts.cancelOpening()
        super.onStop()
    }

    /** A `river-pilot://pair?…` link another app (a QR scanner, a browser) opened River Pilot with. */
    private fun pairingLink(intent: Intent?): String? =
        intent?.takeIf { it.action == Intent.ACTION_VIEW }?.data?.takeIf { it.scheme == "river-pilot" && it.host == "pair" }?.toString()
}
