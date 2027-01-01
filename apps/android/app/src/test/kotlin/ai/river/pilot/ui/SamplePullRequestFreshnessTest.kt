package ai.river.pilot.ui

import ai.river.pilot.kit.MobileDashboard
import ai.river.pilot.kit.decode
import ai.river.pilot.kit.sample.SampleComputer
import java.time.Instant
import kotlinx.coroutines.test.StandardTestDispatcher
import kotlinx.coroutines.test.runTest
import org.junit.Assert.assertTrue
import org.junit.Test

class SamplePullRequestFreshnessTest {
    @Test
    fun dashboardRefreshRenewsTheProductionExpirationAfterALongSampleSession() = runTest {
        var now = Instant.now()
        val client = SampleComputer(StandardTestDispatcher(testScheduler), now = { now }).client
        try {
            client.start()
            val original =
                client
                    .call(SampleComputer.HOST_ID, "dashboard")
                    .decode<MobileDashboard>()
                    .prs
                    .single()
            val originalExpiration = checkNotNull(original.expiration())
            now = Instant.ofEpochMilli(originalExpiration).plusSeconds(1)
            assertTrue(originalExpiration <= now.toEpochMilli())
            val refreshed =
                client
                    .call(SampleComputer.HOST_ID, "dashboard")
                    .decode<MobileDashboard>()
                    .prs
                    .single()
            assertTrue(checkNotNull(refreshed.expiration()) > now.toEpochMilli())
        } finally {
            client.close()
        }
    }
}
