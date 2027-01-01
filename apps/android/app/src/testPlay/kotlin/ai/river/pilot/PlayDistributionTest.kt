package ai.river.pilot

import ai.river.pilot.kit.UpdateState
import android.app.Application
import android.content.pm.PackageManager
import java.lang.reflect.Proxy
import kotlinx.coroutines.runBlocking
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test
import org.junit.runner.RunWith
import org.robolectric.RobolectricTestRunner
import org.robolectric.RuntimeEnvironment
import org.robolectric.annotation.Config

@RunWith(RobolectricTestRunner::class)
@Config(sdk = [35], application = Application::class)
class PlayDistributionTest {
    @Test
    fun playBuildNeverChecksOrInstallsAnApk() = runBlocking {
        assertTrue(BuildConfig.PLAY_DISTRIBUTION)
        assertFalse(BuildConfig.DEBUG)
        assertFalse(
            "Run with -PriverPilot.android.version.code=<version-code>",
            BuildConfig.VERSION_NAME == "dev",
        )
        val installer =
            Proxy.newProxyInstance(
                ApkInstaller::class.java.classLoader,
                arrayOf(ApkInstaller::class.java),
            ) { _, method, _ ->
                error("Play must not call the APK installer: ${method.name}")
            } as ApkInstaller
        val model =
            AppModel(
                RuntimeEnvironment.getApplication(),
                updateClient = { error("Play must not create an APK download client") },
                apkInstaller = installer,
            )
        try {
            model.updates.start()
            model.updates.onForegrounded()
            model.updates.maybeAutoCheck()
            model.updates.checkNow()
            model.updates.downloadAndInstall()
            assertEquals(UpdateState.Unsupported, model.updates.state.value)
            assertFalse(model.updates.shouldShowBanner())
        } finally {
            model.close()
        }
    }

    @Test
    fun playManifestRetainsPairingPermissionsButCannotInstallPackages() {
        val app = RuntimeEnvironment.getApplication()
        val info =
            app.packageManager.getPackageInfo(
                app.packageName,
                PackageManager.GET_PERMISSIONS or PackageManager.GET_RECEIVERS,
            )
        val permissions = info.requestedPermissions.orEmpty().toSet()
        assertFalse("android.permission.REQUEST_INSTALL_PACKAGES" in permissions)
        assertTrue("android.permission.INTERNET" in permissions)
        assertTrue("android.permission.CAMERA" in permissions)
        assertTrue("android.permission.RECORD_AUDIO" in permissions)
        assertFalse(
            info.receivers.orEmpty().any { it.name == UpdateInstallReceiver::class.java.name }
        )
    }
}
