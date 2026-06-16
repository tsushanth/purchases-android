package com.revenuecat.purchases.common.remoteconfig

/**
 * Applies the items of a single `/v2/config` topic. One handler owns one topic name; the
 * [RemoteConfigManager] stays topic-agnostic and dispatches to the registered handlers.
 *
 * A handler is invoked only when its topic actually changed in a sync ([handle]), or when the topic is removed
 * from the manifest ([clear]). Topics that are present but unchanged, and topics with no registered handler,
 * are left untouched.
 *
 * Each item's payload resolves the same way regardless of delivery mode:
 * `blobRef?.let { blobStore.read(it) then parse } ?: item.content` — a topic delivered inline and the same
 * topic delivered by `blob_ref` are handled by one rule.
 */
internal interface ConfigTopicHandler {
    /** The topic name (e.g. `sources`) this handler owns. */
    val topicName: String

    /**
     * Applies a changed topic's items. Called only when this topic's body changed in the current sync.
     * Resolve each item's payload from its [ConfigItem.blobRef] (read from [blobStore]) or its
     * [ConfigItem.content] when no ref is present.
     *
     * This may perform network work (e.g. fetch this topic's blobs) and may fan those requests out
     * concurrently. [RemoteConfigManager] awaits it before finalizing persistence, so any blob a handler
     * fetches is reflected in the persisted `prefetched_blobs`.
     *
     * **Returning normally means the topic was fully applied.** If the handler cannot fully apply the topic
     * (a required blob is missing, payload fails to parse/validate, etc.) it must **throw**: the manager then
     * keeps this topic's previous etag instead of committing the new one, so the server re-sends the topic on
     * the next sync and the SDK retries. Do not swallow such failures.
     */
    suspend fun handle(items: ConfigTopic, blobStore: RemoteConfigBlobStore)

    /** Drops any state this handler owns. Synchronous (no network); called when the topic is removed. */
    fun clear()
}
