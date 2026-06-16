package com.revenuecat.purchases.common.remoteconfig

import com.revenuecat.purchases.InternalRevenueCatAPI
import com.revenuecat.purchases.common.Backend
import com.revenuecat.purchases.common.DateProvider
import com.revenuecat.purchases.common.DefaultDateProvider
import com.revenuecat.purchases.common.errorLog
import com.revenuecat.purchases.common.networking.RCContainer
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.launch
import kotlinx.serialization.SerializationException

/**
 * Orchestrates a single `/v2/config` sync: replays the persisted opaque manifest, then on `204` keeps the cache
 * untouched and on `200` extracts any inlined blobs, dispatches changed/removed topics to their
 * [ConfigTopicHandler]s, and persists the fresh server state.
 *
 * The manifest is opaque (stored and replayed verbatim); the active-topic set and removed-topic detection come
 * from the response's [RemoteConfiguration.activeTopics]. The manager is topic-agnostic: it never interprets
 * item shapes or branches on topic name. Topic-specific logic lives in [topicHandlers], dispatched in
 * registration order so a handler can depend on an earlier one (e.g. `sources` before blob-dependent topics).
 *
 * Handler dispatch is asynchronous: a handler may do network work, so the `200` path runs on [scope] and the
 * manager awaits every invoked handler before finalizing persistence. The sync is the **commit unit**: only if
 * every changed-topic handler succeeds does the manager advance the persisted manifest. If any changed-topic
 * handler fails, the previous manifest is kept (not advanced) so the next request replays it and the server
 * re-sends the changed topics for a retry; only the refresh-cadence clock advances. Successfully-extracted
 * blobs stay in the store regardless and are reported as prefetched on the next request.
 *
 * Only blobs that arrive inlined in the response are handled here; fetching missing prefetch blobs over the
 * network (Phase 5, once blob sources are resolved) and lifecycle wiring (Phase 7) are not done here yet.
 */
@OptIn(InternalRevenueCatAPI::class)
internal class RemoteConfigManager(
    private val backend: Backend,
    private val diskCache: RemoteConfigDiskCache,
    private val blobStore: RemoteConfigBlobStore,
    private val topicHandlers: List<ConfigTopicHandler> = emptyList(),
    private val dateProvider: DateProvider = DefaultDateProvider(),
    private val scope: CoroutineScope = CoroutineScope(SupervisorJob() + Dispatchers.IO),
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
                scope.launch {
                    try {
                        val response = RemoteConfiguration.parse(container.config.data)
                        persist(previous = persisted, response = response, container = container)
                    } catch (e: SerializationException) {
                        errorLog(e) {
                            "Failed to parse remote config response. Keeping the cached configuration."
                        }
                    }
                }
            },
            onError = { error ->
                errorLog(error)
            },
        )
    }

    /** Cancels in-flight handler dispatch. Called on SDK teardown (Phase 7 wiring). */
    fun close() {
        scope.cancel()
    }

    private suspend fun persist(
        previous: PersistedRemoteConfig?,
        response: RemoteConfiguration,
        container: RCContainer,
    ) {
        extractInlineBlobs(container)

        // Dispatch first: a handler may fetch blobs (reflected in prefetched_blobs on the next request), and its
        // outcome decides whether the whole sync commits. The manifest is opaque, so retry is all-or-nothing.
        val failedTopics = dispatchTopics(previous = previous, response = response)
        if (failedTopics.isNotEmpty()) {
            // Roll back: keep the previous manifest/topics so the next sync replays it and the server re-sends
            // the changed topics. Only advance the cadence clock. Blobs extracted this sync stay in the store and
            // are reclaimed by the next successful sync's retention.
            previous?.let { diskCache.write(it.copy(lastRefreshAt = dateProvider.now.time)) }
            return
        }

        // Commit: every changed-topic handler succeeded. Advance the manifest and derived state.
        val previousBlobRefs = previous?.topicBlobRefs ?: emptyMap()
        // Changed topics overwrite their refs; topics no longer active are pruned.
        val mergedBlobRefs = (previousBlobRefs + response.topics.toTopicBlobRefs())
            .filterKeys { it in response.activeTopics }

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

    /**
     * Routes each topic to its handler: a topic with a changed body is applied via [ConfigTopicHandler.handle];
     * a topic removed from the active set (present before, gone now) is cleared via [ConfigTopicHandler.clear].
     * Unchanged-but-active topics and topics with no registered handler are left untouched.
     *
     * Handlers are awaited in registration order, so a blob-producing handler (`sources`) completes before
     * blob-consuming ones. Concurrency lives inside a handler (it may fan its own requests out).
     *
     * Returns the names of **changed** topics whose handler threw: applying them did not fully succeed, so the
     * caller rolls the whole sync back rather than advancing the manifest. A failed handler is logged and
     * skipped so it neither aborts its siblings nor blocks persistence; a failing `clear()` on a removed topic is
     * logged but not reported (the topic is gone from the active set regardless).
     */
    private suspend fun dispatchTopics(
        previous: PersistedRemoteConfig?,
        response: RemoteConfiguration,
    ): Set<String> {
        val activeTopics = response.activeTopics.toSet()
        val previousTopics = previous?.activeTopics ?: emptyList()
        val failed = mutableSetOf<String>()
        topicHandlers.forEach { handler ->
            val name = handler.topicName
            try {
                when {
                    name in response.topics -> handler.handle(response.topics.getValue(name), blobStore)
                    name in previousTopics && name !in activeTopics -> handler.clear()
                }
            } catch (e: CancellationException) {
                throw e
            } catch (@Suppress("TooGenericExceptionCaught") e: Exception) {
                if (name in response.topics) failed += name
                errorLog(e) { "Remote config topic handler for '$name' failed; continuing." }
            }
        }
        return failed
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
