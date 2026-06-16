package com.revenuecat.purchases.common.remoteconfig

import androidx.test.ext.junit.runners.AndroidJUnit4
import com.revenuecat.purchases.InternalRevenueCatAPI
import com.revenuecat.purchases.PurchasesError
import com.revenuecat.purchases.PurchasesErrorCode
import com.revenuecat.purchases.VerificationResult
import com.revenuecat.purchases.common.Backend
import com.revenuecat.purchases.common.DateProvider
import com.revenuecat.purchases.common.networking.RCContainer
import com.revenuecat.purchases.common.networking.RCElement
import io.mockk.coEvery
import io.mockk.coVerify
import io.mockk.coVerifyOrder
import io.mockk.every
import io.mockk.mockk
import io.mockk.slot
import io.mockk.verify
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.test.StandardTestDispatcher
import kotlinx.coroutines.test.UnconfinedTestDispatcher
import org.assertj.core.api.Assertions.assertThat
import org.junit.Before
import org.junit.Test
import org.junit.runner.RunWith
import org.robolectric.annotation.Config
import java.nio.ByteBuffer
import java.util.Date

@OptIn(InternalRevenueCatAPI::class, ExperimentalCoroutinesApi::class)
@RunWith(AndroidJUnit4::class)
@Config(manifest = Config.NONE)
class RemoteConfigManagerTest {

    private lateinit var backend: Backend
    private lateinit var diskCache: RemoteConfigDiskCache
    private lateinit var blobStore: RemoteConfigBlobStore
    private lateinit var manager: RemoteConfigManager

    // Unconfined so the launched 200-path coroutine runs eagerly: invoke(onSuccess) then verify still works.
    private val testScope = CoroutineScope(UnconfinedTestDispatcher())

    private var capturedDomain: String? = null
    private var capturedManifest: String? = null
    private var capturedPrefetchedBlobs: List<String>? = null
    private lateinit var onSuccess: (RCContainer?, VerificationResult) -> Unit
    private lateinit var onError: (PurchasesError) -> Unit

    @Before
    fun setup() {
        backend = mockk()
        diskCache = mockk(relaxed = true)
        blobStore = mockk(relaxed = true)
        manager = RemoteConfigManager(backend, diskCache, blobStore, dateProvider = FixedDateProvider, scope = testScope)

        every {
            backend.getRemoteConfig(any(), any(), any(), any(), any(), any())
        } answers {
            capturedDomain = arg(1)
            capturedManifest = arg(2)
            capturedPrefetchedBlobs = arg(3)
            onSuccess = arg(4)
            onError = arg(5)
        }
    }

    @Test
    fun `first run sends the app domain with no manifest`() {
        every { diskCache.read() } returns null

        manager.refreshRemoteConfig(appInBackground = false)

        assertThat(capturedDomain).isEqualTo("app")
        assertThat(capturedManifest).isNull()
        assertThat(capturedPrefetchedBlobs).isEmpty()
    }

    @Test
    fun `replays the persisted opaque manifest on subsequent runs`() {
        every { diskCache.read() } returns persisted(manifest = "v1.123.sources:etag1", domain = "app")

        manager.refreshRemoteConfig(appInBackground = false)

        assertThat(capturedDomain).isEqualTo("app")
        assertThat(capturedManifest).isEqualTo("v1.123.sources:etag1")
    }

    @Test
    fun `reports only the prefetch blobs actually held on the request`() {
        every { diskCache.read() } returns persisted(
            manifest = "v1.1.sources:etag1",
            prefetchBlobs = listOf(REF_VALID, REF_TAMPERED),
        )
        every { blobStore.contains(REF_VALID) } returns true
        every { blobStore.contains(REF_TAMPERED) } returns false

        manager.refreshRemoteConfig(appInBackground = false)

        assertThat(capturedPrefetchedBlobs).containsExactly(REF_VALID)
    }

    @Test
    fun `a 200 response persists the server manifest, active topics and changed topic blob refs`() {
        every { diskCache.read() } returns null
        val response = """
            {
              "domain": "app",
              "manifest": "v1.200.sources:etag2",
              "active_topics": ["sources"],
              "prefetch_blobs": ["newBlob"],
              "topics": { "sources": { "default": { "blob_ref": "newBlob" } } }
            }
        """.trimIndent()

        manager.refreshRemoteConfig(appInBackground = false)
        onSuccess.invoke(containerWithConfig(response), VerificationResult.VERIFIED)

        val written = slot<PersistedRemoteConfig>()
        verify(exactly = 1) { diskCache.write(capture(written)) }
        assertThat(written.captured.manifest).isEqualTo("v1.200.sources:etag2")
        assertThat(written.captured.activeTopics).containsExactly("sources")
        assertThat(written.captured.prefetchBlobs).containsExactly("newBlob")
        assertThat(written.captured.topicBlobRefs).containsExactlyEntriesOf(mapOf("sources" to listOf("newBlob")))
        assertThat(written.captured.lastRefreshAt).isEqualTo(FIXED_MILLIS)
    }

    @Test
    fun `a 200 response merges unchanged topics and prunes topics no longer active`() {
        every { diskCache.read() } returns persisted(
            manifest = "v1.1.sources:etag1,product_entitlement_mapping:pemEtag1",
            activeTopics = listOf("sources", "product_entitlement_mapping"),
            topicBlobRefs = mapOf(
                "sources" to listOf("oldSources"),
                "product_entitlement_mapping" to listOf("pemBlob"),
            ),
        )
        // sources changed; product_entitlement_mapping no longer active.
        val response = """
            {
              "domain": "app",
              "manifest": "v1.2.sources:etag2",
              "active_topics": ["sources"],
              "topics": { "sources": { "default": { "blob_ref": "newSources" } } }
            }
        """.trimIndent()

        manager.refreshRemoteConfig(appInBackground = false)
        onSuccess.invoke(containerWithConfig(response), VerificationResult.VERIFIED)

        val written = slot<PersistedRemoteConfig>()
        verify(exactly = 1) { diskCache.write(capture(written)) }
        assertThat(written.captured.topicBlobRefs)
            .containsExactlyEntriesOf(mapOf("sources" to listOf("newSources")))
    }

    @Test
    fun `a 200 response caches valid inline blobs and skips tampered ones`() {
        every { diskCache.read() } returns null
        val response = """
            {
              "domain": "app",
              "manifest": "v1.200.sources:etag2",
              "active_topics": ["sources"],
              "prefetch_blobs": ["$REF_VALID", "$REF_TAMPERED"],
              "topics": { "sources": { "default": { "blob_ref": "$REF_VALID" } } }
            }
        """.trimIndent()
        val validData = ByteBuffer.wrap(byteArrayOf(1, 2, 3))

        manager.refreshRemoteConfig(appInBackground = false)
        onSuccess.invoke(
            containerWithConfig(
                response,
                elements = mapOf(
                    REF_VALID to inlineElement(validData, checksumValid = true),
                    REF_TAMPERED to inlineElement(ByteBuffer.wrap(byteArrayOf(9)), checksumValid = false),
                ),
            ),
            VerificationResult.VERIFIED,
        )

        verify(exactly = 1) { blobStore.write(REF_VALID, validData) }
        verify(exactly = 0) { blobStore.write(REF_TAMPERED, any()) }
    }

    @Test
    fun `a 200 response evicts blobs no longer referenced by the config`() {
        every { diskCache.read() } returns null
        val response = """
            {
              "domain": "app",
              "manifest": "v1.200.sources:etag2",
              "active_topics": ["sources"],
              "prefetch_blobs": ["$REF_VALID"],
              "topics": { "sources": { "default": { "blob_ref": "$REF_TAMPERED" } } }
            }
        """.trimIndent()

        manager.refreshRemoteConfig(appInBackground = false)
        onSuccess.invoke(containerWithConfig(response), VerificationResult.VERIFIED)

        val retained = slot<Set<String>>()
        verify(exactly = 1) { blobStore.retainOnly(capture(retained)) }
        // Prefetch blobs plus topic blob refs are retained; everything else is evicted.
        assertThat(retained.captured).containsExactlyInAnyOrder(REF_VALID, REF_TAMPERED)
    }

    @Test
    fun `a 200 response records no blob refs for an inline-only topic and does no blob work`() {
        every { diskCache.read() } returns null
        val response = """
            {
              "domain": "app",
              "manifest": "v1.200.sources:etag2",
              "active_topics": ["sources"],
              "topics": {
                "sources": {
                  "api": { "id": "primary", "url": "https://api.revenuecat.com", "priority": 100, "weight": 100 }
                }
              }
            }
        """.trimIndent()

        manager.refreshRemoteConfig(appInBackground = false)
        onSuccess.invoke(containerWithConfig(response), VerificationResult.VERIFIED)

        val written = slot<PersistedRemoteConfig>()
        verify(exactly = 1) { diskCache.write(capture(written)) }
        // An inline-only topic references no blobs, so it persists an empty list and triggers no blob write.
        assertThat(written.captured.topicBlobRefs).containsExactlyEntriesOf(mapOf("sources" to emptyList()))
        verify(exactly = 0) { blobStore.write(any(), any()) }
    }

    @Test
    fun `a 204 response leaves the cache untouched and does no blob work`() {
        every { diskCache.read() } returns persisted(manifest = "v1.1.sources:etag1")

        manager.refreshRemoteConfig(appInBackground = false)
        onSuccess.invoke(null, VerificationResult.VERIFIED)

        verify(exactly = 0) { diskCache.write(any()) }
        verify(exactly = 0) { blobStore.write(any(), any()) }
        verify(exactly = 0) { blobStore.retainOnly(any()) }
    }

    @Test
    fun `an error leaves the cache untouched`() {
        every { diskCache.read() } returns persisted(manifest = "v1.1.sources:etag1")

        manager.refreshRemoteConfig(appInBackground = false)
        onError.invoke(PurchasesError(PurchasesErrorCode.UnknownError, "boom"))

        verify(exactly = 0) { diskCache.write(any()) }
    }

    @Test
    fun `a malformed config payload leaves the cache untouched`() {
        every { diskCache.read() } returns null

        manager.refreshRemoteConfig(appInBackground = false)
        onSuccess.invoke(containerWithConfig("{ not valid json"), VerificationResult.VERIFIED)

        verify(exactly = 0) { diskCache.write(any()) }
    }

    @Test
    fun `a 200 response dispatches a changed topic to its handler`() {
        every { diskCache.read() } returns null
        val sourcesHandler = handlerFor("sources")
        val manager = managerWith(sourcesHandler)
        val response = """
            {
              "domain": "app",
              "manifest": "v1.2.sources:etag2",
              "active_topics": ["sources"],
              "topics": { "sources": { "default": { "blob_ref": "newBlob" } } }
            }
        """.trimIndent()

        manager.refreshRemoteConfig(appInBackground = false)
        onSuccess.invoke(containerWithConfig(response), VerificationResult.VERIFIED)

        val items = slot<ConfigTopic>()
        coVerify(exactly = 1) { sourcesHandler.handle(capture(items), blobStore) }
        assertThat(items.captured.getValue("default").blobRef).isEqualTo("newBlob")
        verify(exactly = 0) { sourcesHandler.clear() }
    }

    @Test
    fun `a 200 response clears a handler whose topic is no longer active`() {
        val sourcesHandler = handlerFor("sources")
        val manager = managerWith(sourcesHandler)
        every { diskCache.read() } returns persisted(
            manifest = "v1.1.sources:etag1",
            activeTopics = listOf("sources"),
            topicBlobRefs = mapOf("sources" to listOf("oldBlob")),
        )
        // sources is gone from the active set entirely.
        val response = """
            {
              "domain": "app",
              "manifest": "v1.2.",
              "active_topics": [],
              "topics": {}
            }
        """.trimIndent()

        manager.refreshRemoteConfig(appInBackground = false)
        onSuccess.invoke(containerWithConfig(response), VerificationResult.VERIFIED)

        verify(exactly = 1) { sourcesHandler.clear() }
        coVerify(exactly = 0) { sourcesHandler.handle(any(), any()) }
    }

    @Test
    fun `a 200 response leaves an unchanged topic's handler untouched`() {
        val sourcesHandler = handlerFor("sources")
        val manager = managerWith(sourcesHandler)
        every { diskCache.read() } returns persisted(
            manifest = "v1.1.sources:etag1",
            activeTopics = listOf("sources"),
            topicBlobRefs = mapOf("sources" to listOf("oldBlob")),
        )
        // sources still active but absent from the changed-topic bodies.
        val response = """
            {
              "domain": "app",
              "manifest": "v1.1.sources:etag1",
              "active_topics": ["sources"],
              "topics": {}
            }
        """.trimIndent()

        manager.refreshRemoteConfig(appInBackground = false)
        onSuccess.invoke(containerWithConfig(response), VerificationResult.VERIFIED)

        coVerify(exactly = 0) { sourcesHandler.handle(any(), any()) }
        verify(exactly = 0) { sourcesHandler.clear() }
    }

    @Test
    fun `a 200 response ignores a changed topic that has no registered handler`() {
        every { diskCache.read() } returns null
        val sourcesHandler = handlerFor("sources")
        val manager = managerWith(sourcesHandler)
        val response = """
            {
              "domain": "app",
              "manifest": "v1.2.future_topic:etagF",
              "active_topics": ["future_topic"],
              "topics": { "future_topic": { "default": { "blob_ref": "futureBlob" } } }
            }
        """.trimIndent()

        manager.refreshRemoteConfig(appInBackground = false)
        onSuccess.invoke(containerWithConfig(response), VerificationResult.VERIFIED)

        coVerify(exactly = 0) { sourcesHandler.handle(any(), any()) }
        // The unknown topic is still persisted, keeping the SDK forward-compatible.
        val written = slot<PersistedRemoteConfig>()
        verify(exactly = 1) { diskCache.write(capture(written)) }
        assertThat(written.captured.topicBlobRefs.keys).containsExactly("future_topic")
    }

    @Test
    fun `a 200 response dispatches handlers in registration order`() {
        every { diskCache.read() } returns null
        val sourcesHandler = handlerFor("sources")
        val pemHandler = handlerFor("product_entitlement_mapping")
        val manager = managerWith(sourcesHandler, pemHandler)
        val response = """
            {
              "domain": "app",
              "manifest": "v1.2.sources:etag2,product_entitlement_mapping:pemEtag2",
              "active_topics": ["sources", "product_entitlement_mapping"],
              "topics": {
                "product_entitlement_mapping": { "default": { "blob_ref": "pemBlob" } },
                "sources": { "default": { "blob_ref": "sourcesBlob" } }
              }
            }
        """.trimIndent()

        manager.refreshRemoteConfig(appInBackground = false)
        onSuccess.invoke(containerWithConfig(response), VerificationResult.VERIFIED)

        // Registration order wins over the order topics appear in the response body.
        coVerifyOrder {
            sourcesHandler.handle(any(), blobStore)
            pemHandler.handle(any(), blobStore)
        }
    }

    @Test
    fun `a 204 response dispatches no handlers`() {
        val sourcesHandler = handlerFor("sources")
        val manager = managerWith(sourcesHandler)
        every { diskCache.read() } returns persisted(manifest = "v1.1.sources:etag1", activeTopics = listOf("sources"))

        manager.refreshRemoteConfig(appInBackground = false)
        onSuccess.invoke(null, VerificationResult.VERIFIED)

        coVerify(exactly = 0) { sourcesHandler.handle(any(), any()) }
        verify(exactly = 0) { sourcesHandler.clear() }
    }

    @Test
    fun `the cache is not written until an async handler completes`() {
        every { diskCache.read() } returns null
        val gate = CompletableDeferred<Unit>()
        val sourcesHandler = handlerFor("sources")
        coEvery { sourcesHandler.handle(any(), any()) } coAnswers { gate.await() }
        // StandardTestDispatcher: the launched coroutine only runs when the scheduler is advanced.
        val dispatcher = StandardTestDispatcher()
        val manager = RemoteConfigManager(
            backend,
            diskCache,
            blobStore,
            topicHandlers = listOf(sourcesHandler),
            scope = CoroutineScope(dispatcher),
        )
        val response = """
            {
              "domain": "app",
              "manifest": "v1.2.sources:etag2",
              "active_topics": ["sources"],
              "topics": { "sources": { "default": { "blob_ref": "newBlob" } } }
            }
        """.trimIndent()

        manager.refreshRemoteConfig(appInBackground = false)
        onSuccess.invoke(containerWithConfig(response), VerificationResult.VERIFIED)

        // Handler is suspended on the gate: persistence must not have happened yet.
        dispatcher.scheduler.advanceUntilIdle()
        verify(exactly = 0) { diskCache.write(any()) }

        // Completing the handler lets the manager finish and persist.
        gate.complete(Unit)
        dispatcher.scheduler.advanceUntilIdle()
        verify(exactly = 1) { diskCache.write(any()) }
    }

    @Test
    fun `a failed changed-topic handler rolls back to the previous manifest`() {
        val sourcesHandler = handlerFor("sources")
        coEvery { sourcesHandler.handle(any(), any()) } throws RuntimeException("boom")
        val manager = managerWith(sourcesHandler)
        every { diskCache.read() } returns persisted(
            manifest = "v1.1.sources:etag1",
            activeTopics = listOf("sources"),
            prefetchBlobs = listOf("oldBlob"),
            topicBlobRefs = mapOf("sources" to listOf("oldBlob")),
        )
        val response = """
            {
              "domain": "app",
              "manifest": "v1.2.sources:etag2",
              "active_topics": ["sources"],
              "topics": { "sources": { "default": { "blob_ref": "newBlob" } } }
            }
        """.trimIndent()

        manager.refreshRemoteConfig(appInBackground = false)
        onSuccess.invoke(containerWithConfig(response), VerificationResult.VERIFIED)

        val written = slot<PersistedRemoteConfig>()
        verify(exactly = 1) { diskCache.write(capture(written)) }
        // Rolled back: previous manifest/active-topics/refs kept so the server re-sends; only the clock advances.
        assertThat(written.captured.manifest).isEqualTo("v1.1.sources:etag1")
        assertThat(written.captured.activeTopics).containsExactly("sources")
        assertThat(written.captured.topicBlobRefs).containsExactlyEntriesOf(mapOf("sources" to listOf("oldBlob")))
        assertThat(written.captured.lastRefreshAt).isEqualTo(FIXED_MILLIS)
    }

    @Test
    fun `any changed-topic handler failure rolls back the whole sync`() {
        val sourcesHandler = handlerFor("sources")
        val pemHandler = handlerFor("product_entitlement_mapping")
        coEvery { pemHandler.handle(any(), any()) } throws RuntimeException("boom")
        val manager = managerWith(sourcesHandler, pemHandler)
        val previous = persisted(
            manifest = "v1.1.sources:sEtag1,product_entitlement_mapping:pEtag1",
            activeTopics = listOf("sources", "product_entitlement_mapping"),
            topicBlobRefs = mapOf(
                "sources" to listOf("oldSources"),
                "product_entitlement_mapping" to listOf("oldPem"),
            ),
        )
        every { diskCache.read() } returns previous
        val response = """
            {
              "domain": "app",
              "manifest": "v1.2.sources:sEtag2,product_entitlement_mapping:pEtag2",
              "active_topics": ["sources", "product_entitlement_mapping"],
              "topics": {
                "sources": { "default": { "blob_ref": "newSources" } },
                "product_entitlement_mapping": { "default": { "blob_ref": "newPem" } }
              }
            }
        """.trimIndent()

        manager.refreshRemoteConfig(appInBackground = false)
        onSuccess.invoke(containerWithConfig(response), VerificationResult.VERIFIED)

        val written = slot<PersistedRemoteConfig>()
        verify(exactly = 1) { diskCache.write(capture(written)) }
        // The sync is the commit unit: even the successfully-applied sources topic is not committed.
        assertThat(written.captured.manifest).isEqualTo(previous.manifest)
        assertThat(written.captured.topicBlobRefs).isEqualTo(previous.topicBlobRefs)
    }

    @Test
    fun `a failed handler on the first run persists nothing`() {
        val sourcesHandler = handlerFor("sources")
        coEvery { sourcesHandler.handle(any(), any()) } throws RuntimeException("boom")
        val manager = managerWith(sourcesHandler)
        every { diskCache.read() } returns null
        val response = """
            {
              "domain": "app",
              "manifest": "v1.2.sources:etag2",
              "active_topics": ["sources"],
              "topics": { "sources": { "default": { "blob_ref": "newBlob" } } }
            }
        """.trimIndent()

        manager.refreshRemoteConfig(appInBackground = false)
        onSuccess.invoke(containerWithConfig(response), VerificationResult.VERIFIED)

        // No previous state to roll back to: nothing is committed, so the next sync starts fresh.
        verify(exactly = 0) { diskCache.write(any()) }
    }

    @Test
    fun `a failed sync does not run blob retention`() {
        val sourcesHandler = handlerFor("sources")
        coEvery { sourcesHandler.handle(any(), any()) } throws RuntimeException("boom")
        val manager = managerWith(sourcesHandler)
        every { diskCache.read() } returns persisted(
            manifest = "v1.1.sources:etag1",
            activeTopics = listOf("sources"),
            topicBlobRefs = mapOf("sources" to listOf("oldBlob")),
        )
        val response = """
            {
              "domain": "app",
              "manifest": "v1.2.sources:etag2",
              "active_topics": ["sources"],
              "topics": { "sources": { "default": { "blob_ref": "newBlob" } } }
            }
        """.trimIndent()

        manager.refreshRemoteConfig(appInBackground = false)
        onSuccess.invoke(containerWithConfig(response), VerificationResult.VERIFIED)

        // Eviction is skipped on rollback, so blobs the retry may still need are not pruned.
        verify(exactly = 0) { blobStore.retainOnly(any()) }
    }

    private fun managerWith(vararg handlers: ConfigTopicHandler) = RemoteConfigManager(
        backend,
        diskCache,
        blobStore,
        topicHandlers = handlers.toList(),
        dateProvider = FixedDateProvider,
        scope = testScope,
    )

    private fun handlerFor(name: String): ConfigTopicHandler {
        val handler = mockk<ConfigTopicHandler>(relaxed = true)
        every { handler.topicName } returns name
        return handler
    }

    private fun persisted(
        manifest: String,
        domain: String = "app",
        activeTopics: List<String> = emptyList(),
        prefetchBlobs: List<String> = emptyList(),
        topicBlobRefs: Map<String, List<String>> = emptyMap(),
    ) = PersistedRemoteConfig(
        domain = domain,
        manifest = manifest,
        activeTopics = activeTopics,
        prefetchBlobs = prefetchBlobs,
        topicBlobRefs = topicBlobRefs,
    )

    private fun inlineElement(data: ByteBuffer, checksumValid: Boolean): RCElement {
        val element = mockk<RCElement>()
        every { element.data } returns data
        every { element.isChecksumValid() } returns checksumValid
        return element
    }

    private fun containerWithConfig(json: String, elements: Map<String, RCElement> = emptyMap()): RCContainer {
        val element = mockk<RCElement>()
        every { element.data } returns ByteBuffer.wrap(json.toByteArray())
        val container = mockk<RCContainer>()
        every { container.config } returns element
        every { container.elements } returns elements
        return container
    }

    private companion object {
        private const val FIXED_MILLIS = 1_710_000_000_000L
        private const val REF_VALID = "AAAABBBBCCCCDDDDEEEEFFFFGGGGHHHH"
        private const val REF_TAMPERED = "IIIIJJJJKKKKLLLLMMMMNNNNOOOOPPPP"
        private val FixedDateProvider = object : DateProvider {
            override val now: Date get() = Date(FIXED_MILLIS)
        }
    }
}
