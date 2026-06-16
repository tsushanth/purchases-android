package com.revenuecat.purchases.common.remoteconfig

import com.revenuecat.purchases.InternalRevenueCatAPI
import com.revenuecat.purchases.common.Backend
import com.revenuecat.purchases.common.DateProvider
import com.revenuecat.purchases.common.DefaultDateProvider
import com.revenuecat.purchases.common.errorLog
import com.revenuecat.purchases.common.networking.RCContainer
import kotlinx.serialization.SerializationException

/**
 * Orchestrates a single `/v2/config` sync: replays the persisted opaque manifest, then on `204` keeps the cache
 * untouched and on `200` extracts any inlined blobs, persists the fresh server manifest plus the per-topic blob
 * refs, and reports which prefetch blobs are now cached locally on the next request.
 *
 * The manifest is opaque (stored and replayed verbatim); the active-topic set and removed-topic detection come
 * from the response's [RemoteConfiguration.activeTopics]. Only blobs that arrive inlined in the response are
 * handled here; fetching missing prefetch blobs over the network (Phase 5, once blob sources are resolved),
 * topic-handler dispatch (Phase 4) and lifecycle wiring (Phase 7) are not done here yet.
 */
@OptIn(InternalRevenueCatAPI::class)
internal class RemoteConfigManager(
    private val backend: Backend,
    private val diskCache: RemoteConfigDiskCache,
    private val blobStore: RemoteConfigBlobStore,
    private val dateProvider: DateProvider = DefaultDateProvider(),
) {
    fun refreshRemoteConfig(appInBackground: Boolean) {
        val persisted = diskCache.read()
        backend.getRemoteConfig(
            appInBackground = appInBackground,
            domain = persisted?.domain ?: DEFAULT_DOMAIN,
            // Opaque manifest replayed verbatim; null on the first run when nothing is persisted yet.
            manifest = persisted?.manifest,
            // Report only the prefetch blobs we actually hold, so the server stops re-inlining them.
            prefetchedBlobs = persisted?.prefetchBlobs?.filter { blobStore.contains(it) } ?: emptyList(),
            onSuccess = { container, _ ->
                if (container == null) {
                    // 204: nothing changed, keep the cache.
                    return@getRemoteConfig
                }
                try {
                    val response = RemoteConfiguration.parse(container.config.data)
                    persist(previous = persisted, response = response, container = container)
                } catch (e: SerializationException) {
                    errorLog(e) { "Failed to parse remote config response. Keeping the cached configuration." }
                }
            },
            onError = { error ->
                errorLog(error)
            },
        )
    }

    private fun persist(
        previous: PersistedRemoteConfig?,
        response: RemoteConfiguration,
        container: RCContainer,
    ) {
        val previousBlobRefs = previous?.topicBlobRefs ?: emptyMap()
        // Changed topics overwrite their refs; topics no longer active are pruned.
        val mergedBlobRefs = (previousBlobRefs + response.topics.toTopicBlobRefs())
            .filterKeys { it in response.activeTopics }

        extractInlineBlobs(container)

        // Retain only blobs the current config still references: the prefetch set plus any topic blob ref.
        val referencedRefs = response.prefetchBlobs.toSet() + mergedBlobRefs.values.flatten()
        blobStore.retainOnly(referencedRefs)

        diskCache.write(
            PersistedRemoteConfig(
                domain = response.domain,
                manifest = response.manifest,
                activeTopics = response.activeTopics,
                prefetchBlobs = response.prefetchBlobs,
                topicBlobRefs = mergedBlobRefs,
                lastRefreshAt = dateProvider.now.time,
            ),
        )
    }

    /** Caches every inlined content element whose bytes match its content-address ref; skips the rest. */
    private fun extractInlineBlobs(container: RCContainer) {
        container.elements.forEach { (ref, element) ->
            if (element.isChecksumValid()) {
                blobStore.write(ref, element.data)
            } else {
                errorLog { "Skipping remote config blob '$ref': checksum verification failed." }
            }
        }
    }

    private companion object {
        private const val DEFAULT_DOMAIN = "app"
    }
}

/** The blob refs each topic's items reference, keyed by topic name (empty list for inline-only topics). */
internal fun Map<String, ConfigTopic>.toTopicBlobRefs(): Map<String, List<String>> =
    mapValues { (_, topic) -> topic.values.mapNotNull { it.blobRef } }
