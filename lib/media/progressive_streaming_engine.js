/*! @license
 * Shaka Player
 * Copyright 2016 Google LLC
 * SPDX-License-Identifier: Apache-2.0
 */

goog.provide('shaka.media.ProgressiveStreamingEngine');

goog.require('goog.asserts');
goog.require('shaka.log');
goog.require('shaka.util.BufferUtils');
goog.require('shaka.util.ExpGolomb');
goog.require('shaka.util.Destroyer');
goog.require('shaka.util.Error');
goog.require('shaka.util.EventManager');
goog.require('shaka.util.IDestroyable');
goog.require('shaka.util.Mp4Generator');
goog.require('shaka.net.NetworkingEngine');
goog.require('shaka.util.StringUtils');
goog.require('shaka.util.Timer');
goog.require('shaka.util.TsParser');
goog.require('shaka.util.Uint8ArrayUtils');
goog.require('shaka.device.DeviceFactory');

/**
 * TiviMate-style User-Agent string sent with all progressive
 * streaming requests. Many IPTV CDNs use the UA to decide routing,
 * throttling, and even whether to serve the stream at all.
 * @const {string}
 */
shaka.media.ProgressiveStreamingEngine.TIVIMATE_USER_AGENT =
  'TiviMate/4.7.0 (Linux; Android 12; SHIELD Android TV) ' +
  'ExoPlayerLib/2.19.1';

/**
 * Progressive Streaming Engine for raw container files (MKV, TS).
 * Unlike the regular StreamingEngine which fetches segments, this engine
 * streams the entire file progressively and processes data as it arrives.
 *
 * @implements {shaka.util.IDestroyable}
 */
shaka.media.ProgressiveStreamingEngine = class {
  /**
   * @param {shaka.media.ProgressiveStreamingEngine.PlayerInterface} pInterface
   */
  constructor(pInterface) {
    /** @private {shaka.media.ProgressiveStreamingEngine.PlayerInterface} */
    this.playerInterface_ = pInterface;

    /** @private {?string} */
    this.currentUri_ = null;

    /** @private {?shaka.net.NetworkingEngine.PendingRequest} */
    this.pendingRequest_ = null;

    /** @private {boolean} */
    this.isSeeking_ = false;

    /** @private {?shaka.net.NetworkingEngine.PendingRequest} */
    this.mainFetchRequest_ = null;

    /** @private {boolean} */
    this.isStreaming_ = false;

    /** @type {?shaka.media.ProgressiveStreamingEngine.Demuxer_} */
    this.demuxer_ = null;

    /** @type {?shaka.media.ProgressiveStreamingEngine.Remuxer_} */
    this.remuxer_ = null;

    /**
     * @private {!Map<string,
     *     !Array<!shaka.media.ProgressiveStreamingEngine.Segment_>>}
     */
    this.appendQueues_ = new Map([
      ['video', []],
      ['audio', []],
    ]);

    /** @private {!Map<string, boolean>} */
    this.sourceBufferUpdating_ = new Map([
      ['video', false],
      ['audio', false],
    ]);

    /** @private {!Set<string>} */
    this.sourceBuffersReady_ = new Set();

    /** @private {!Set<string>} */
    this.sourceBuffersInitializing_ = new Set();

    /** @private {boolean} */
    this.initSegmentAppended_ = false;

    /** @private {boolean} */
    this.audioSkipped_ = false;

    /** @private {boolean} */
    this.playbackReadyFired_ = false;

    /**
     * Time (performance.now()) when playback was first started.
     * Used to apply a grace period before rebuffering kicks in.
     * @private {number}
     */
    this.playbackStartTime_ = 0;

    /** @private {number} */
    this.mediaSegmentsAppended_ = 0;

    /** @private {number} */
    this.videoSegmentsAppended_ = 0;

    /** @private {number} */
    this.audioSegmentsAppended_ = 0;

    /** @private {?number} */
    this.fileSize_ = null;

    /** @private {number} */
    this.bytesReceived_ = 0;

    /** @private {number} */
    this.lastReportTime_ = 0;

    /** @private {shaka.util.Destroyer} */
    this.destroyer_ = new shaka.util.Destroyer(() => this.doDestroy_());

    /** @private {shaka.util.EventManager} */
    this.eventManager_ = new shaka.util.EventManager();


    /** @private {?number} */
    this.lastSeekOffset_ = null;

    /** @private {number} */
    this.requestId_ = 0;

    /** @private {!Set<!shaka.net.NetworkingEngine.PendingRequest>} */
    this.activeRequests_ = new Set();

    /** @private {!Set<number>} */
    this.metadataOffsets_ = new Set();

    /** @private {?number} */
    this.audioPid_ = null;

    /** @private {?number} */
    this.videoPid_ = null;

    // Single-thread pipeline: no separate chunk/packet queues.
    // Network data flows inline: demux → remux → append queue.

    /**
     * Queue of incoming network chunks waiting to be processed.
     * Chunks are batched and processed async to avoid blocking
     * the main thread during demux+remux.
     * @private {!Array<!Uint8Array>}
     */
    this.chunkQueue_ = [];

    /**
     * True while the async chunk processing loop is running.
     * Prevents multiple concurrent loops.
     * @private {boolean}
     */
    this.chunkProcessing_ = false;

    /**
     * Maximum bytes to process in one batch before yielding
     * to the event loop.  512KB keeps each batch under ~10ms
     * on most devices.
     * @private {number}
     */
    this.chunkBatchSize_ = 512 * 1024;

    /** @private {number} */
    this.startTime_ = performance.now();

    /** @private {number} */
    this.lastBytesRealTime_ = 0;

    /** @private {number} */
    this.lastTimeRealTime_ = performance.now();

    /** @private {boolean} */
    this.isLive_ = false;

    /** @private {number} */
    this.lastStallCheckTime_ = 0;

    /** @private {number} */
    this.lastStallCurrentTime_ = 0;

    /** @private {number} */
    this.videoStalledCount_ = 0;

    /** @private {boolean} */
    this.isMonitoring_ = false;

    /** @private {boolean} */
    this.isNudging_ = false;

    /** @private {number} */
    this.consecutiveStalls_ = 0;

    /** @private {number} */
    this.lastStallTime_ = 0;

    /**
     * True while the player is in a proactive rebuffering pause.
     * @private {boolean}
     */
    this.isRebuffering_ = false;
  }

  /**
   * Immediately stop streaming without a full async destroy.
   * This synchronously stops the monitor loop, aborts auto-buffering,
   * and prevents any further video.play() / video.pause() calls.
   * Call this before video_.pause() during unload to avoid the
   * monitor loop from resuming playback.
   *
   * Also immediately aborts all in-flight network requests so the
   * browser stops downloading data.
   */
  stopStreaming() {
    this.isStreaming_ = false;
    this.isMonitoring_ = false;
    this.isRebuffering_ = false;

    // Drain the chunk queue so the async processing loop stops.
    this.chunkQueue_.length = 0;
    this.chunkProcessing_ = false;

    // Invalidate the streamDataCallback so it returns false on the
    // next chunk, which causes the HTTP fetch plugin to cancel() the
    // ReadableStream reader and close the network connection.
    this.requestId_++;

    // Fire-and-forget abort all tracked network requests.
    // AbortController.abort() is synchronous so the browser signals the
    // connection to stop immediately; the returned promises are for cleanup.
    if (this.mainFetchRequest_) {
      this.mainFetchRequest_.abort();
      this.mainFetchRequest_ = null;
    }
    if (this.pendingRequest_) {
      this.pendingRequest_.abort();
      this.pendingRequest_ = null;
    }
    for (const request of this.activeRequests_) {
      request.abort();
    }
    this.activeRequests_.clear();
  }

  /**
   * @override
   */
  destroy() {
    this.stopStreaming();
    return this.destroyer_.destroy();
  }

  /**
   * @private
   */
  async doDestroy_() {
    // Abort all in-flight network requests (belt-and-suspenders;
    // stopStreaming() already fire-and-forget aborted, but doDestroy_
    // awaits so cleanup promises settle).
    await this.abortAllRequests_();

    this.appendQueues_.clear();
    this.isStreaming_ = false;
    this.currentUri_ = null;
  }

  /**
   * Start streaming from the given URI.
   *
   * @param {string} uri
   * @param {string} mimeType
   * @return {!Promise}
   */
  async start(uri, mimeType) {
    // Skip the separate redirect-resolution request.
    // The main fetch uses redirect: 'follow' which handles
    // redirects natively, saving 1-2 seconds of startup latency.
    this.currentUri_ = uri;


    this.bytesReceived_ = 0;
    this.initSegmentAppended_ = false;
    this.lastStallCheckTime_ = 0;
    this.lastStallCurrentTime_ = 0;
    this.videoStalledCount_ = 0;

    // Live Identification (Attempt 12):
    // TS streams are almost always live. Force infinity duration.
    this.isLive_ = mimeType.includes('mp2t');
    if (this.isLive_) {
      // Force the player to treat this as live from the start
      this.playerInterface_.setDuration(Infinity);
    }

    // Create demuxer based on mime type
    if (mimeType.includes('matroska') || mimeType.includes('webm')) {
      this.demuxer_ = new shaka.media.ProgressiveStreamingEngine.MkvDemuxer_();
    } else if (mimeType.includes('mp2t')) {
      this.demuxer_ = new shaka.media.ProgressiveStreamingEngine.TsDemuxer_();
    } else {
      throw new shaka.util.Error(
          shaka.util.Error.Severity.CRITICAL,
          shaka.util.Error.Category.MANIFEST,
          shaka.util.Error.Code.CONTENT_UNSUPPORTED_BY_BROWSER,
          'Unsupported mime type for progressive streaming: ' + mimeType,
      );
    }

    // Create remuxer
    this.remuxer_ = new shaka.media.ProgressiveStreamingEngine.Fmp4Remuxer_(
        this.playerInterface_.video);

    this.isStreaming_ = true;
    this.startMonitorLoop_();

    // Set up demuxer callbacks
    this.demuxer_.onTrackInfo = (tracks) => this.onTrackInfo_(tracks);
    this.demuxer_.onPacket = (packet) => this.onPacket_(packet);
    this.demuxer_.onDuration = (duration) => this.onDuration_(duration);

    // Set up remuxer callbacks
    this.remuxer_.onSegment = (segment) => this.onSegment_(segment);

    // Set up metadata fetching
    /** @suppress {checkTypes} */
    this.demuxer_.onMetadataRequest = (offset, elementId) => {
      if (this.isSeeking_) {
        return;
      }
      // Always fetch Cues immediately for seeking support
      // For other elements, only request if reasonably far ahead (> 128KB)
      const isCues = elementId === 0x1c53bb6b; // Cues element
      const shouldFetch = isCues || offset > this.bytesReceived_ + 131072;


      if (shouldFetch) {
        if (this.metadataOffsets_.has(offset)) {
          return;
        }
        this.metadataOffsets_.add(offset);
        if (isCues) {
          // noop
        }
        this.fetchMetadata_(uri, offset, this.requestId_);
      }
    };

    // Start fetching
    await this.startFetch_(uri);
  }

  /**
   * Start a high-frequency monitor loop for stall detection and recovery.
   * @private
   */
  async startMonitorLoop_() {
    if (this.isMonitoring_) {
      return;
    }
    this.isMonitoring_ = true;
    while (this.isStreaming_ && !this.destroyer_.destroyed()) {
      const video = this.playerInterface_.video;
      const buffered = video ? video.buffered : {length: 0};

      if (video) {
        this.detectAndFixStall_(video, buffered);
        // Clean up old buffer behind playhead for long-running
        // live streams to prevent memory growth.
        this.cleanupBuffer_(video, buffered);

        // Smart rebuffering for bandwidth-limited connections.
        // When the buffer gets critically thin, proactively pause
        // playback and wait until a comfortable cushion is rebuilt.
        // This produces one visible pause instead of repeated
        // micro-stalls (the "stutter" effect) which is far more
        // disruptive to the viewer.
        this.smartRebuffer_(video, buffered);
      }

      // Poll at 250ms for faster gap/stall detection.
      /* eslint-disable-next-line no-await-in-loop */
      await new Promise((resolve) => {
        new shaka.util.Timer(resolve).tickAfter(0.25);
      });
    }
    this.isMonitoring_ = false;
  }

  // No separate chunk/packet processing loops.
  // The entire demux → remux pipeline runs inline in the network
  // callback (streamDataCallback) to minimise scheduling overhead.

  /**
   * Called by Player.js when a seek event happens.
   * Defined to satisfy interface, but logic is handled by seek().
   */
  seeked() {
    // No-op
  }

  /**
   * Track a pending request so it can be aborted later.
   * @param {!shaka.net.NetworkingEngine.PendingRequest} request
   * @private
   */
  trackRequest_(request) {
    this.activeRequests_.add(request);
    request.promise.finally(() => {
      this.activeRequests_.delete(request);
    });
  }

  /**
   * Abort all active requests immediately.
   * @return {!Promise}
   * @private
   */
  async abortAllRequests_() {
    const requests = new Set(this.activeRequests_);
    if (this.pendingRequest_) {
      requests.add(this.pendingRequest_);
    }
    if (this.mainFetchRequest_) {
      requests.add(this.mainFetchRequest_);
    }
    this.activeRequests_.clear();


    for (const request of requests) {
      try {
        // eslint-disable-next-line no-await-in-loop
        await request.abort();
      } catch (e) { }
    }

    this.pendingRequest_ = null;
    this.mainFetchRequest_ = null;
  }

  /**
   * Start the fetch with ReadableStream for progressive data.
   *
   * @param {string} uri
   * @param {number=} startOffset
   * @return {!Promise}
   * @private
   */
  async startFetch_(uri, startOffset = 0) {
    const currentRequestId = ++this.requestId_;

    this.metadataOffsets_.clear();

    await this.abortAllRequests_();


    /** @type {?shaka.net.NetworkingEngine.PendingRequest} */
    let currentRequest = null;

    let abortedByCallback = false;

    // Abort any in-flight requests so only the latest fetch continues.
    if (this.pendingRequest_) {
      await this.pendingRequest_.abort();
      this.pendingRequest_ = null;
    }
    if (this.mainFetchRequest_) {
      await this.mainFetchRequest_.abort();
      this.mainFetchRequest_ = null;
    }

    const retryParams = shaka.net.NetworkingEngine.defaultRetryParameters();
    retryParams.timeout = 0; // No timeout for progressive fetch
    retryParams.stallTimeout = 0;

    const requestObj = shaka.net.NetworkingEngine.makeRequest(
        [uri],
        retryParams,
        async (data) => {
          if (this.destroyer_.destroyed()) {
            return false;
          }
          // Ignore data from previous requests
          if (this.requestId_ !== currentRequestId) {
            if (currentRequest && !abortedByCallback) {
              abortedByCallback = true;
              await currentRequest.abort();
            }
            return false;
          }
          const uint8 = shaka.util.BufferUtils.toUint8(data);
          // Single-thread inline pipeline: demux → remux → append queue.
          // No intermediate queues or async loops — runs synchronously
          // in the network callback to minimise scheduling overhead.
          this.processChunkInline_(uint8);
          return true;
        },
    );
    requestObj.redirect = 'follow';
    requestObj.resolveOnHeaders = false;

    // Only add Range header for non-zero offsets (seek).
    // For initial fetch (offset 0), omit Range — some CDNs
    // throttle range requests or return the full file anyway
    // (200 instead of 206), wasting the header processing.
    if (startOffset > 0) {
      requestObj.headers['Range'] = `bytes=${startOffset}-`;
    }

    try {
      this.isStreaming_ = true;
      currentRequest = this.playerInterface_.networkingEngine.request(
          shaka.net.NetworkingEngine.RequestType.SEGMENT,
          requestObj,
      );
      this.mainFetchRequest_ = currentRequest;
      this.trackRequest_(currentRequest);

      await currentRequest.promise;


      // Ignore if this request was superseded
      if (this.requestId_ !== currentRequestId) {
        return;
      }

      this.isStreaming_ = false;

      // Drain any remaining queued chunks before final flush.
      for (const chunk of this.chunkQueue_) {
        this.demuxer_.append(chunk);
      }
      this.chunkQueue_.length = 0;
      this.chunkProcessing_ = false;

      this.demuxer_.flush();
      this.remuxer_.flush();
    } catch (error) {
      // Ignore if this request was superseded
      if (this.requestId_ !== currentRequestId) {
        return;
      }
      this.isStreaming_ = false;
      this.mainFetchRequest_ = null;
      if (error && error.code === shaka.util.Error.Code.OPERATION_ABORTED) {
        return;
      }
      shaka.log.error('Progressive streaming error:', error);
      throw error;
    }
  }

  /**
   * Resolves a potentially redirecting URI to its final destination.
   * Useful for Safari which drops Range headers on redirects.
   *
   * @param {string} uri
   * @return {!Promise<string>}
   * @private
   */
  async resolveUri_(uri) {
    const retryParams = shaka.net.NetworkingEngine.defaultRetryParameters();
    const request = shaka.net.NetworkingEngine.makeRequest([uri], retryParams);
    // Use GET with a small range and 'follow' redirect.
    // The browser will follow all redirects internally, and the final URL
    // will be available in the response.uri property regardless of CORS
    // Location header exposure.
    request.method = 'GET';
    request.headers['Range'] = 'bytes=0-0';
    request.redirect = 'follow';
    request.skipBody = true;

    try {
      this.pendingRequest_ = this.playerInterface_.networkingEngine.request(
          shaka.net.NetworkingEngine.RequestType.SEGMENT,
          request,
      );
      const response = await this.pendingRequest_.promise;

      if (this.destroyer_.destroyed()) {
        return uri;
      }


      // Capture file size for progress reporting
      const contentRange = response.headers['content-range'];
      const contentLength = response.headers['content-length'];
      if (contentRange) {
        const parts = contentRange.split('/');
        if (parts.length > 1 && parts[1] !== '*') {
          this.fileSize_ = parseInt(parts[1], 10);
        }
      } else if (contentLength) {
        this.fileSize_ = parseInt(contentLength, 10);
      }

      return response.uri;
    } catch (e) {
      if (e && e.code === shaka.util.Error.Code.OPERATION_ABORTED) {
        return uri;
      }
      shaka.log.warning(
          'ProgressiveStreamingEngine: Manual resolution ' +
        'failed, falling back to original URI:',
          e,
      );
      return uri;
    } finally {
      this.pendingRequest_ = null;
    }
  }

  /**
   * Fetch a small range of metadata if needed.
   *
   * @param {string} uri
   * @param {number} offset
   * @private
   */
  async fetchMetadata_(uri, offset, requestId = this.requestId_) {
    // Ignore metadata requests from superseded sessions.
    if (this.requestId_ !== requestId) {
      return;
    }

    if (this.pendingRequest_) {
      await this.pendingRequest_.abort();
      this.pendingRequest_ = null;
    }

    const retryParams = shaka.net.NetworkingEngine.defaultRetryParameters();

    const request = shaka.net.NetworkingEngine.makeRequest([uri], retryParams);
    // Fetch a larger range (512KB) to ensure we get the whole element
    // (e.g. Cues)
    request.headers['Range'] = `bytes=${offset}-${offset + 524287}`;

    try {
      this.pendingRequest_ = this.playerInterface_.networkingEngine.request(
          shaka.net.NetworkingEngine.RequestType.SEGMENT,
          request,
      );
      this.trackRequest_(this.pendingRequest_);
      const response = await this.pendingRequest_.promise;


      if (this.requestId_ !== requestId) {
        return;
      }

      if (this.destroyer_.destroyed()) {
        return;
      }

      // Check if server honored Range request
      // Safari 16+ sometimes gets 200 even with Range header if redirected
      if (offset > 0 && response.status === 200) {
        shaka.log.warning(
            'ProgressiveStreamingEngine: Server ignored Range header (200).',
            'Aborting metadata fetch.',
        );
        return;
      }

      const uint8 = shaka.util.BufferUtils.toUint8(response.data);
      // We process this chunk separately, but we need to tell the demuxer
      // where it belongs if it's not contiguous.
      // For now, our demuxer handles random appends if we jump to offsets.
      this.demuxer_.append(uint8, offset);
    } catch (error) {
      if (error && error.code === shaka.util.Error.Code.OPERATION_ABORTED) {
        return;
      }
      shaka.log.error('Failed to fetch metadata:', error);
    } finally {
      this.pendingRequest_ = null;
    }
  }

  /**
   * Queue a chunk of data for async processing.
   * Instead of processing synchronously in the network callback
   * (which blocks the main thread), chunks are queued and
   * processed in batches with yielding to the event loop.
   *
   * @param {!Uint8Array} chunk
   * @private
   */
  processChunkInline_(chunk) {
    if (this.destroyer_.destroyed()) {
      return;
    }

    this.bytesReceived_ += chunk.length;
    this.chunkQueue_.push(chunk);

    // Kick off the async processing loop if not already running.
    if (!this.chunkProcessing_) {
      this.processChunkQueue_();
    }
  }

  /**
   * Async loop that drains the chunk queue in batches.
   * Processes up to chunkBatchSize_ bytes per batch, then
   * yields to the event loop via setTimeout(0) so the browser
   * can handle rendering, user input, and appendBuffer callbacks.
   *
   * @private
   */
  processChunkQueue_() {
    if (this.chunkProcessing_) {
      return;
    }
    this.chunkProcessing_ = true;

    while (this.chunkQueue_.length > 0) {
      if (this.destroyer_.destroyed()) {
        break;
      }

      // Process ALL queued chunks in one pass — no yielding.
      // The setTimeout(0) yield was adding latency between batches
      // and delaying data consumption.  Processing synchronously
      // ensures data flows through the pipeline as fast as possible.
      const chunk = this.chunkQueue_.shift();

      // demuxer_.append() synchronously calls onPacket_() for each
      // demuxed packet, which in turn calls remuxer_.addPacket().
      this.demuxer_.append(chunk);
    }

    // Flush any accumulated samples after draining the queue.
    if (this.remuxer_) {
      this.remuxer_.flushPending();
    }

    this.chunkProcessing_ = false;
  }

  /**
   * Log progress periodically.
   * @private
   */
  logProgress_() {
    const now = performance.now();
    if (now - this.lastReportTime_ < 5000) {
      return;
    }
    this.lastReportTime_ = now;

    const vQueue = this.appendQueues_.get('video').length;
    const aQueue = this.appendQueues_.get('audio').length;

    // No separate chunk queue in single-thread pipeline.
    const pendingMb = '0.00';

    // Attempt 20: Stable Gap Calculation
    let gap = 0;
    if (this.remuxer_ && this.remuxer_.lastPts_) {
      const vPid = /** @type {number} */ (this.videoPid_);
      const aPid = /** @type {number} */ (this.audioPid_);
      const vTrack = this.remuxer_.tracks_.get(vPid);
      const aTrack = this.remuxer_.tracks_.get(aPid);
      // Only report gap if both tracks are active; otherwise it's misleading.
      if (vTrack && aTrack && !this.audioSkipped_) {
        const videoPts = (this.remuxer_.lastPts_.get(vPid) || 0) /
          (vTrack.timescale || 90000);
        const audioPts = (this.remuxer_.lastPts_.get(aPid) || 0) /
          (aTrack.timescale || 48000);
        gap = videoPts - audioPts;
      }
    }

    // Real-time Speed (Attempt 11): Last 5 seconds instead of average.
    const deltaBytes = this.bytesReceived_ - this.lastBytesRealTime_;
    const deltaTime = now - this.lastTimeRealTime_;
    this.lastBytesRealTime_ = this.bytesReceived_;
    this.lastTimeRealTime_ = now;

    const realTimeThroughput = (deltaBytes / 1024 / 1024 /
      (deltaTime / 1000)).toFixed(2);
    const averageThroughput = (this.bytesReceived_ / 1024 / 1024 /
      (now - this.startTime_) * 1000).toFixed(2);

    const video = this.playerInterface_.video;
    const buffered = video ?
        /** @type {TimeRanges} */ (video.buffered) : {length: 0};
    let bufferRange = '[]';
    if (buffered.length > 0) {
      const b = /** @type {TimeRanges} */ (buffered);
      bufferRange =
        `[${b.start(0).toFixed(2)}-${b.end(0).toFixed(2)}]`;
    }

    const quality = this.playerInterface_.getVideoInfo();
    const dropped = quality ?
      `${quality.droppedFrames}/${quality.totalFrames}` : '0/0';

    // Auto-Rebuffering (Attempt 12):
    // If buffer is dangerously low (< 5s) and we were playing,
    // enter Auto-Rebuffer mode to wait for a 20s cushion.
    if (video && buffered.length > 0) {
      const b = /** @type {!TimeRanges} */ (buffered);
      const now = video.currentTime;
      for (let i = 0; i < b.length; ++i) {
        if (b.start(i) <= now + 0.1 &&
          b.end(i) >= now - 0.1) {
          // Buffer depth is available but used only for logging below
          break;
        }
      }
    }

    // Monitor functions moved to startMonitorLoop_ for high frequency.

    shaka.log.info(
        'ProgressiveStreamingEngine: Progress –',
        `${(this.bytesReceived_ / 1024 / 1024).toFixed(1)} MB`,
        '– Queues:', vQueue, '/', aQueue,
        '– Pending MB:', pendingMb,
        '– Time:', video ? video.currentTime.toFixed(2) : '0.00',
        '– Dropped:', dropped,
        '– Buffer:', bufferRange,
        '– Gap:', `${gap.toFixed(3)}s`,
        '– Speed (RT):', `${realTimeThroughput} MB/s`,
        '– Speed (Avg):', `${averageThroughput} MB/s`,
    );
  }

  /**
   * Called when demuxer detects track info.
   *
   * @param {!Map<number,
   *     !shaka.media.ProgressiveStreamingEngine.Track_>} tracks
   * @private
   */
  async onTrackInfo_(tracks) {
    // Initialize remuxer with tracks
    this.remuxer_.setTracks(tracks);

    // Initialize source buffers via player interface
    const initPromises = [];
    for (const track of tracks.values()) {
      const type = track.type === 1 ? 'video' : 'audio';

      if (
        this.sourceBuffersReady_.has(type) ||
        this.sourceBuffersInitializing_.has(type)
      ) {
        continue;
      }

      const codec = this.getCodecString_(track);
      track.codecString = codec;
      const mimeType = `${type}/mp4; codecs="${codec}"`;

      shaka.log.info(
          'ProgressiveStreamingEngine: Detected track:', type,
          'Rate:', track.samplingRate || 'N/A',
          'Timescale:', track.timescale || 'N/A',
          'Mime:', mimeType,
      );

      if (type === 'video') {
        this.videoPid_ = track.number;
      } else {
        this.audioPid_ = track.number;
      }

      // Check if the browser actually supports this codec via MSE
      if (type === 'audio') {
        const isSupported =
          MediaSource.isTypeSupported(mimeType);
        if (!isSupported) {
          shaka.log.warning(
              'ProgressiveStreamingEngine: Audio codec',
              'not supported by MSE, skipping audio:',
              mimeType,
          );
          // Mark audio as skipped so packets are ignored
          this.audioSkipped_ = true;
          continue;
        }
      }

      this.sourceBuffersInitializing_.add(type);

      // Prepare track metadata
      const trackInfo = {
        width: track.width || null,
        height: track.height || null,
        channelsCount: track.channels || null,
        audioSamplingRate: track.samplingRate || null,
      };


      // Wait for source buffer to be ready
      const promise = this.playerInterface_
          .initSourceBuffer(type, mimeType, trackInfo)
          .then(() => {
            this.sourceBuffersReady_.add(type);
            this.sourceBuffersInitializing_.delete(type);
          })
          .catch((e) => {
            shaka.log.error(
                'ProgressiveStreamingEngine: Init error:',
                type, e,
            );
            this.sourceBuffersInitializing_.delete(type);
          });
      initPromises.push(promise);
    }

    await Promise.all(initPromises);

    // Process any segments that were queued while waiting for buffers
    this.processAppendQueue_('video');
    this.processAppendQueue_('audio');
  }

  /**
   * Get codec string for a track.
   *
   * @param {!shaka.media.ProgressiveStreamingEngine.Track_} track
   * @return {string}
   * @private
   */
  getCodecString_(track) {
    if (track.type === 1) {
      // Video
      if (track.codec === 'V_MPEG4/ISO/AVC') {
        if (track.codecPrivate && track.codecPrivate.length >= 4) {
          const hex = (n) => n.toString(16).padStart(2, '0').toUpperCase();
          const p = track.codecPrivate;
          return `avc1.${hex(p[1])}${hex(p[2])}${hex(p[3])}`;
        }
        return 'avc1.42E01E';
      } else if (track.codec === 'V_MPEGH/ISO/HEVC') {
        // Most modern browsers (Safari, Chrome, Edge) prefer hvc1 for hardware
        // acceleration as it signals SPS/PPS in the sample entry.
        const isApple =
          /iPad|iPhone|iPod|Macintosh/.test(navigator.userAgent) ||
          (navigator.maxTouchPoints && navigator.maxTouchPoints > 2);
        const isChromium = /Chrome|Edg/.test(navigator.userAgent);
        return isApple || isChromium ? 'hvc1.1.6.L120.90' : 'hev1.1.6.L120.90';
      } else if (track.codec === 'V_VP9') {
        return 'vp09.00.10.08';
      }
      return 'avc1.42E01E';
    } else {
      // Audio — handle both MKV-style (A_AAC) and TS-style (mp4a.40.2) names
      if (track.codec === 'A_AAC' || track.codec === 'mp4a.40.2') {
        return 'mp4a.40.2';
      } else if (track.codec === 'A_OPUS' || track.codec === 'opus') {
        return 'opus';
      } else if (track.codec === 'A_AC3' || track.codec === 'ac-3') {
        // Safari requires AC3 to be signaled as EC3 for MSE compatibility
        const device = shaka.device.DeviceFactory.getDevice();
        if (device && device.requiresEC3InitSegments()) {
          return 'ec-3';
        }
        return 'ac-3';
      } else if (track.codec === 'A_EAC3' || track.codec === 'ec-3') {
        return 'ec-3';
      } else if (track.codec === 'mp3' || track.codec === '.mp3') {
        return 'mp3';
      }
      return 'mp4a.40.2';
    }
  }

  /**
   * Called when demuxer emits a packet.
   *
   * @param {!shaka.media.ProgressiveStreamingEngine.Packet_} packet
   * @private
   */
  onPacket_(packet) {
    if (this.destroyer_.destroyed()) {
      return;
    }

    if (this.audioSkipped_ && packet.trackNumber === this.audioPid_) {
      return;
    }

    // Single-thread pipeline: feed packet directly to remuxer.
    // No intermediate queue — addPacket() is called synchronously
    // from inside demuxer_.append().
    if (this.remuxer_) {
      this.remuxer_.addPacket(packet);
    }
  }

  /**
   * Called when demuxer determines duration.
   *
   * @param {number} duration
   * @private
   */
  onDuration_(duration) {
    // Attempt 12: For TS/Live streams, ignore duration updates from
    // the demuxer (which might be based on timestamps) and force Infinity.
    if (this.isLive_) {
      duration = Infinity;
    }
    this.playerInterface_.setDuration(duration);
    this.playerInterface_.updateDuration(duration);
  }

  /**
   * Called when remuxer emits a segment.
   *
   * @param {!shaka.media.ProgressiveStreamingEngine.Segment_} segment
   * @private
   */
  onSegment_(segment) {
    const type = segment.type;

    if (this.audioSkipped_ && type === 'audio') {
      return;
    }

    // Queue the full segment (preserving isInit flag)
    this.appendQueues_.get(type).push(segment);

    // Process the queue
    this.processAppendQueue_(type);
  }

  /**
   * Check if we have enough buffer to start playback safely.
   * @return {boolean}
   * @private
   */
  hasEnoughToPlay_() {
    const video = this.playerInterface_.video;
    if (!video) {
      return this.videoSegmentsAppended_ >= 1;
    }

    const buffered = video.buffered;
    if (buffered.length === 0) {
      return false;
    }

    const currentTime = video.currentTime;
    let maxEnd = 0;
    // Find the end of the buffered range containing or immediately
    // following the current time.
    for (let i = 0; i < buffered.length; i++) {
      if (currentTime >= buffered.start(i) - 0.1 &&
        currentTime <= buffered.end(i)) {
        maxEnd = buffered.end(i);
        break;
      }
    }

    if (maxEnd === 0 && buffered.length > 0 &&
      currentTime < buffered.start(0)) {
      maxEnd = buffered.end(0);
    }

    const bufferDepth = maxEnd - currentTime;

    // Start playback as soon as we have minimal data.
    // On bandwidth-limited connections (0.22 MB/s vs 0.58 MB/s
    // stream bitrate), waiting for a large buffer means the user
    // stares at a spinner for 30+ seconds.  Start quickly and
    // rely on smartRebuffer_ to handle buffer depletion gracefully.
    const videoReady = this.videoSegmentsAppended_ >= 1;
    const audioReady = this.audioSkipped_ ||
      !this.sourceBuffersReady_.has('audio') ||
      this.audioSegmentsAppended_ >= 1;
    const bufferReady = bufferDepth >= 2.0;

    return videoReady && audioReady && bufferReady;
  }

  /**
   * Smart rebuffering for bandwidth-limited connections.
   *
   * When the buffer ahead of the playhead drops below a critical
   * threshold (1s), playback is paused and a "rebuffering" state is
   * entered.  Instead of many micro-stalls the viewer sees a single
   * spinner while the download catches up.  Playback resumes once
   * a comfortable cushion (5s) has been rebuilt.
   *
   * The method respects a 10s grace period after initial playback
   * start so the initial buffer fill isn't interrupted.
   *
   * @param {HTMLMediaElement} video
   * @param {(!TimeRanges|{length: number})} buffered
   * @private
   */
  smartRebuffer_(video, buffered) {
    // Don't rebuffer before playback has started.
    if (!this.playbackReadyFired_ || !this.playbackStartTime_) {
      return;
    }

    // Grace period: don't rebuffer in the first 5s of playback.
    // Give the buffer time to grow after initial fast start (2s).
    if (performance.now() - this.playbackStartTime_ < 5000) {
      return;
    }

    const b = /** @type {!TimeRanges} */ (buffered);
    if (b.length === 0) {
      return;
    }

    // Find the buffer ahead of current playback position.
    const currentTime = video.currentTime;
    let bufferAhead = 0;
    for (let i = 0; i < b.length; i++) {
      if (currentTime >= b.start(i) - 0.1 &&
        currentTime <= b.end(i) + 0.1) {
        bufferAhead = b.end(i) - currentTime;
        break;
      }
    }

    // Already rebuffering: wait for target buffer to resume.
    if (this.isRebuffering_) {
      if (bufferAhead >= 5.0) {
        this.isRebuffering_ = false;
        shaka.log.info(
            'ProgressiveStreamingEngine: Rebuffer complete.',
            'Buffer:', bufferAhead.toFixed(1) + 's.',
            'Resuming playback.',
        );
        if (this.playerInterface_.onBuffering) {
          this.playerInterface_.onBuffering(false);
        }
        video.play().catch(() => { });
      }
      return;
    }

    // Enter rebuffering if buffer is critically thin.
    if (bufferAhead < 1.0 && !video.paused) {
      this.isRebuffering_ = true;
      shaka.log.warning(
          'ProgressiveStreamingEngine: Buffer critical (' +
        bufferAhead.toFixed(1) + 's).',
          'Pausing for rebuffer.',
      );
      video.pause();
      if (this.playerInterface_.onBuffering) {
        this.playerInterface_.onBuffering(true);
      }
    }
  }

  /**
   * Attempt 13: Detect if playback is stuck in a gap (common in TS).
   * Inspired by mpegts.js StartupStallJumper.
   * @param {HTMLMediaElement} video
   * @param {(!TimeRanges|{length: number})} buffered
   * @private
   */
  detectAndFixStall_(video, buffered) {
    if (video.paused) {
      return;
    }

    const b = /** @type {!TimeRanges} */ (buffered);
    if (b.length === 0) {
      return;
    }

    const now = Date.now();
    // Check every 500ms
    if (now - this.lastStallCheckTime_ < 500) {
      return;
    }
    this.lastStallCheckTime_ = now;

    const currentTime = video.currentTime;

    // Only handle real mid-buffer GAPS. Buffer-edge starvation (waiting
    // for more data from the network) is handled natively by the browser
    // and should NEVER be "nudged" — nudging causes visible stutter.
    //
    // A real gap looks like:
    //   buffered: [0-5], [5.2-10]  with currentTime stuck at 5.0
    //   → There's a 0.2s gap we need to jump over.
    //
    // Buffer-edge starvation looks like:
    //   buffered: [0-5] with currentTime at 4.9
    //   → Just wait for more data. The browser pauses naturally.

    // Find which buffered range we're in (or near)
    let inRange = false;
    for (let i = 0; i < b.length; i++) {
      if (currentTime >= b.start(i) - 0.1 &&
        currentTime <= b.end(i) + 0.1) {
        inRange = true;
        // Check if there's a NEXT range right after this one (a gap)
        if (i + 1 < b.length) {
          const gapStart = b.end(i);
          const gapEnd = b.start(i + 1);
          const gapSize = gapEnd - gapStart;
          // If currentTime is within 0.2s of the gap and gap is small
          if (currentTime >= gapStart - 0.2 && gapSize < 2.0) {
            const jumpTo = gapEnd + 0.01;
            shaka.log.warning('ProgressiveStreamingEngine: Gap Jump!',
                'Gap:', gapStart.toFixed(3), '->', gapEnd.toFixed(3),
                'Jumping to:', jumpTo.toFixed(3));
            this.isNudging_ = true;
            video.currentTime = jumpTo;
            return;
          }
        }
        break;
      }
    }

    // If currentTime is before the first buffered range, jump to it
    if (!inRange && b.length > 0 && currentTime < b.start(0)) {
      const gapSize = b.start(0) - currentTime;
      if (gapSize > 0.1 && gapSize < 2.0) {
        const jumpTo = b.start(0) + 0.01;
        shaka.log.warning('ProgressiveStreamingEngine: Initial Gap Jump!',
            'From:', currentTime.toFixed(3),
            'To:', jumpTo.toFixed(3));
        this.isNudging_ = true;
        video.currentTime = jumpTo;
      }
    }

    // No nudging for buffer-edge starvation. The browser handles this.
  }

  /**
   * Clean up old buffered data behind the playhead for long-running
   * streams. Inspired by mpegts.js's autoCleanupSourceBuffer.
   * Keeps up to 30s behind playhead, removes anything older.
   * @param {HTMLMediaElement} video
   * @param {(!TimeRanges|{length: number})} buffered
   * @private
   */
  cleanupBuffer_(video, buffered) {
    const b = /** @type {!TimeRanges} */ (buffered);
    if (b.length === 0) {
      return;
    }

    const currentTime = video.currentTime;
    // For live streams, keep only 30s behind the playhead to
    // limit memory growth.  Trigger cleanup once there's more
    // than 45s of old data.
    const cleanupThreshold = 45;
    const keepBehind = 30;

    if (currentTime - b.start(0) < cleanupThreshold) {
      return; // Not enough old data to bother cleaning
    }

    const removeEnd = currentTime - keepBehind;
    if (removeEnd <= b.start(0)) {
      return;
    }

    // Actually remove old buffer data to free memory and
    // SourceBuffer quota.  Uses removeBuffer() which calls
    // SourceBuffer.remove(start, end).
    for (const type of ['video', 'audio']) {
      if (this.sourceBuffersReady_.has(type) &&
        !this.sourceBufferUpdating_.get(type)) {
        if (this.playerInterface_.removeBuffer) {
          this.playerInterface_.removeBuffer(
              type, b.start(0), removeEnd,
          ).catch(() => { });
        }
      }
    }
  }

  /**
   * Process a queue of segments for appending.
   * @param {string} type
   * @private
   */
  async processAppendQueue_(type) {
    if (this.destroyer_.destroyed()) {
      return;
    }
    // Wait for source buffer to be ready
    if (!this.sourceBuffersReady_.has(type)) {
      return; // Will be called again after buffer is ready
    }

    if (this.sourceBufferUpdating_.get(type)) {
      return;
    }

    const queue = this.appendQueues_.get(type);
    if (!queue || queue.length === 0) {
      return;
    }

    // Skew Protection (Attempt 10):
    // Tightened to 10s to ensure audio always has priority.
    if (type === 'video' && this.remuxer_ && this.remuxer_.lastPts_) {
      const video = this.playerInterface_.video;
      if (video) {
        const vPid = /** @type {number} */ (this.videoPid_);
        const vTrack = this.remuxer_.tracks_.get(vPid);
        const lastVideoPts = (this.remuxer_.lastPts_.get(vPid) || 0) /
          (vTrack?.timescale || 90000);
        const ahead = lastVideoPts - video.currentTime;

        if (ahead > 10) {
          // Stay in queue and try again later.
          return;
        }
      }
    }

    // Process init segments first (must be appended individually).
    const firstInit = queue.findIndex((s) => s.isInit);
    if (firstInit !== -1) {
      const segment = queue.splice(firstInit, 1)[0];
      try {
        this.sourceBufferUpdating_.set(type, true);
        await this.playerInterface_.appendBuffer(
            type, segment.data, /* isInit= */ true);
        this.sourceBufferUpdating_.set(type, false);
      } catch (error) {
        shaka.log.error(
            'ProgressiveStreamingEngine: Init append error:',
            error, 'type:', type);
        this.sourceBufferUpdating_.set(type, false);
      }
      this.processAppendQueue_(type);
      return;
    }

    // Batch all queued media segments into a single appendBuffer call.
    // Multiple moof+mdat pairs in one appendBuffer is valid MSE and
    // dramatically reduces the per-call overhead that causes stutter.
    const segments = queue.splice(0, queue.length);
    let data;
    if (segments.length === 1) {
      data = segments[0].data;
    } else {
      const totalSize = segments.reduce(
          (acc, s) => acc + s.data.byteLength, 0);
      data = new Uint8Array(/** @type {number} */(totalSize));
      let offset = 0;
      for (const s of segments) {
        data.set(s.data, offset);
        offset += s.data.byteLength;
      }
    }

    try {
      this.sourceBufferUpdating_.set(type, true);
      const appendStart = performance.now();
      await this.playerInterface_.appendBuffer(
          type, data, /* isInit= */ false);
      this.sourceBufferUpdating_.set(type, false);
      const appendEnd = performance.now();
      if (appendEnd - appendStart > 100) {
        // noop
      }

      // Track media segments to know when to trigger playback
      this.mediaSegmentsAppended_ += segments.length;
      if (type === 'video') {
        this.videoSegmentsAppended_ += segments.length;
      } else if (type === 'audio') {
        this.audioSegmentsAppended_ += segments.length;
      }

      // Trigger playback when we have enough data
      if (!this.playbackReadyFired_ && this.hasEnoughToPlay_()) {
        this.playbackReadyFired_ = true;
        this.playbackStartTime_ = performance.now();
        // Tell the remuxer playback has started so it switches to
        // batched emission mode for steady-state efficiency.
        if (this.remuxer_) {
          this.remuxer_.setPlaybackStarted(true);
        }
        if (this.playerInterface_.onPlaybackReady) {
          this.playerInterface_.onPlaybackReady();
        }
      }

      // Process any new items that arrived during the append
      this.processAppendQueue_(type);
    } catch (error) {
      shaka.log.error(
          'ProgressiveStreamingEngine: Append error:',
          error,
          'type:', type,
          'segments:', segments.length,
          'size:', data.byteLength,
      );
      this.sourceBufferUpdating_.set(type, false);
    }
  }

  /**
   * Stop streaming and abort any pending fetch.
   *
   * @return {!Promise}
   */
  async stop() {
    // Invalidate any in-flight request callbacks immediately.
    this.requestId_++;

    await this.abortAllRequests_();

    // Clear any pending chunks so stale data from the previous
    // stream isn't processed after a seek.
    this.chunkQueue_.length = 0;
    this.chunkProcessing_ = false;

    this.isStreaming_ = false;
  }

  /**
   * Seek to a new position.
   *
   * @param {number} time
   */
  async seek(time) {
    if (this.isNudging_) {
      this.isNudging_ = false;
      return;
    }


    if (!this.demuxer_) {
      return;
    }

    const cuePoints = this.demuxer_.getCuePoints();
    if (!cuePoints || cuePoints.length === 0) {
      shaka.log.warning(
          'Seeking not supported: Cue points not found or parsed yet',
      );
      return;
    }


    // Find closest cue point
    let bestCue = cuePoints[0];
    for (const cue of cuePoints) {
      if (cue.time > time) {
        break;
      }
      bestCue = cue;
    }

    if (this.lastSeekOffset_ === bestCue.offset) {
      return; // Already seeking/at this offset
    }
    this.lastSeekOffset_ = bestCue.offset;


    this.isSeeking_ = true;
    try {
      // 1. Stop current fetch
      await this.stop();

      // 2. Clear SourceBuffers
      const promises = [];
      if (this.playerInterface_.clearBuffer) {
        if (this.sourceBuffersReady_.has('video')) {
          promises.push(this.playerInterface_.clearBuffer('video'));
        }
        if (this.sourceBuffersReady_.has('audio')) {
          promises.push(this.playerInterface_.clearBuffer('audio'));
        }
      }
      await Promise.all(promises);

      // 2b. Discard any queued segments from previous fetches.
      this.appendQueues_.set('video', []);
      this.appendQueues_.set('audio', []);
      this.sourceBufferUpdating_.set('video', false);
      this.sourceBufferUpdating_.set('audio', false);

      // 3. Reset internal state
      this.demuxer_.flush();
      if (this.remuxer_.reset) {
        this.remuxer_.reset();
      }

      // Reset flags
      this.initSegmentAppended_ = true;
      this.bytesReceived_ = bestCue.offset;

      // 4. Start new fetch
      goog.asserts.assert(this.currentUri_, 'URI should not be null');
      if (this.currentUri_) {
        this.startFetch_(this.currentUri_, bestCue.offset);
      }
    } catch (e) {
      shaka.log.error('ProgressiveStreamingEngine: Seek failed', e);
    } finally {
      this.isSeeking_ = false;
    }
  }

  /**
   * @return {boolean}
   */
  isStreaming() {
    return this.isStreaming_;
  }
};

/**
 * @typedef {{
 *   networkingEngine: !shaka.net.NetworkingEngine,
 *   initSourceBuffer: function(string, string, Object=): !Promise,
 *   appendBuffer: function(string, !Uint8Array, boolean=): !Promise,
 *   setDuration: function(number),
 *   updateDuration: function(number),
 *   clearBuffer: function(string): !Promise,
 *   removeBuffer: (function(string, number, number): !Promise|undefined),
 *   onPlaybackReady: (function()|undefined),
 *   onBuffering: (function(boolean)|undefined),
 *   video: !HTMLMediaElement,
 *   getVideoInfo: function(): ?{
 *     currentTime: number,
 *     droppedFrames: ?number,
 *     totalFrames: ?number,
 *     buffered: !Array<{start: number, end: number}>
 *   }
 * }}
 */
shaka.media.ProgressiveStreamingEngine.PlayerInterface;

/**
 * @typedef {{
 *   number: number,
 *   type: number,
 *   codec: string,
 *   codecPrivate: ?Uint8Array,
 *   audioConfig: (?Uint8Array|undefined),
 *   videoConfig: (?Uint8Array|undefined),
 *   width: ?number,
 *   height: ?number,
 *   samplingRate: ?number,
 *   channels: ?number,
 *   language: (string|undefined),
 *   codecString: (string|undefined),
 *   timescale: (number|undefined)
 * }}
 * @private
 */
shaka.media.ProgressiveStreamingEngine.Track_;

/**
 * @typedef {{
 *   trackNumber: number,
 *   pts: number,
 *   dts: number,
 *   duration: (number|undefined),
 *   data: !Uint8Array,
 *   isKeyframe: boolean
 * }}
 * @private
 */
shaka.media.ProgressiveStreamingEngine.Packet_;

/**
 * @typedef {{
 *   type: string,
 *   data: !Uint8Array,
 *   isInit: boolean
 * }}
 * @private
 */
shaka.media.ProgressiveStreamingEngine.Segment_;

/**
 * Base class for demuxer implementations.
 * @private
 */
shaka.media.ProgressiveStreamingEngine.Demuxer_ = class {
  constructor() {
    /**
     * @type {?function(!Map<number,
     *     !shaka.media.ProgressiveStreamingEngine.Track_>)}
     */
    this.onTrackInfo = null;

    /** @type {?function(!shaka.media.ProgressiveStreamingEngine.Packet_)} */
    this.onPacket = null;

    /** @type {?function(number)} */
    this.onDuration = null;

    /** @type {?function(number, number=)} */
    this.onMetadataRequest = null;

    /** @type {shaka.media.ProgressiveStreamingEngine.Remuxer_} */
    this.remuxer_ = null;
  }

  /** @param {shaka.media.ProgressiveStreamingEngine.Remuxer_} remuxer */
  setRemuxer(remuxer) {
    this.remuxer_ = remuxer;
  }

  /**
   * @param {!Uint8Array} data
   * @param {number=} absoluteOffset
   */
  append(data, absoluteOffset) { }

  /**
   * Flush any remaining data.
   */
  flush() { }

  /**
   * Destroy the demuxer.
   */
  destroy() { }

  /**
   * Get the cue points for seeking.
   * @return {!Array<{time: number, offset: number}>}
   */
  getCuePoints() {
    return [];
  }
};

/** @private */
shaka.media.ProgressiveStreamingEngine.Remuxer_ = class {
  constructor() {
    /** @type {?function(!shaka.media.ProgressiveStreamingEngine.Segment_)} */
    this.onSegment = null;

    /**
     * @private {!Map<number,
     *     !shaka.media.ProgressiveStreamingEngine.Track_>}
     */
    this.tracks_ = new Map();

    /**
     * Track last PTS seen for each track (for debugging sync drift).
     * @private {!Map<number, number>}
     */
    this.lastPts_ = new Map();

    /** @private {?number} */
    this.baseDts_ = null;
  }

  /**
   * @param {!Map<number,
   *     !shaka.media.ProgressiveStreamingEngine.Track_>} tracks
   */
  setTracks(tracks) { }

  /**
   * @param {boolean} started
   */
  setPlaybackStarted(started) { }

  /**
   * @param {!shaka.media.ProgressiveStreamingEngine.Packet_} packet
   */
  addPacket(packet) { }

  /**
   * Flush any remaining packets.
   */
  flush() { }

  /**
   * Flush accumulated (pending) samples at chunk boundaries.
   */
  flushPending() { }

  /**
   * Reset the remuxer.
   */
  reset() { }

  /**
   * Destroy the remuxer.
   */
  destroy() { }
};

/**
 * MKV Demuxer - parses MKV/WebM containers incrementally.
 * @extends {shaka.media.ProgressiveStreamingEngine.Demuxer_}
 * @private
 */
shaka.media.ProgressiveStreamingEngine.MkvDemuxer_ = class extends (
  shaka.media.ProgressiveStreamingEngine.Demuxer_
) {
  constructor() {
    super();

    /** @private {!Uint8Array} */
    this.buffer_ = new Uint8Array(0);

    /**
     * @private {!Map<number,
     *     !shaka.media.ProgressiveStreamingEngine.Track_>}
     */
    this.tracks_ = new Map();

    /** @private {boolean} */
    this.tracksEmitted_ = false;

    /** @private {number} */
    this.timecodeScale_ = 1000000; // Default: 1ms

    /** @private {number} */
    this.clusterTimecode_ = 0;

    /** @private {number} */
    this.duration_ = 0;

    /** @private {?number} */
    this.basePts_ = null;

    /** @private {number} */
    this.segmentOffset_ = 0;

    /** @private {!Set<number>} */
    this.seenElements_ = new Set();

    /**
     * Cue points for seeking (time in seconds -> byte offset)
     * @private {!Array<{time: number, offset: number}>}
     */
    this.cuePoints_ = [];

    /** @type {?function(!Array<{time: number, offset: number}>)} */
    this.onCuesParsed = null;
  }

  /**
   * Get the cue points for seeking.
   * @return {!Array<{time: number, offset: number}>}
   * @override
   */
  getCuePoints() {
    return this.cuePoints_;
  }

  /** @override */
  flush() {
    this.buffer_ = new Uint8Array(0);
    this.clusterTimecode_ = 0;
  }

  /**
   * @param {!Uint8Array} data
   * @param {number=} absoluteOffset
   * @override
   */
  append(data, absoluteOffset) {
    if (absoluteOffset !== undefined) {
      // Temporary support for out-of-order metadata
      const oldBuffer = this.buffer_;
      this.buffer_ = data;
      this.parseElements_(0);
      this.buffer_ = oldBuffer;
      return;
    }

    // Append to buffer
    const newBuffer = new Uint8Array(this.buffer_.length + data.length);
    newBuffer.set(this.buffer_);
    newBuffer.set(data, this.buffer_.length);
    this.buffer_ = newBuffer;

    // Parse EBML elements
    this.parseElements_();
  }

  /**
   * Parse EBML elements from buffer.
   * @param {number=} startOffset
   * @private
   */
  parseElements_(startOffset = 0) {
    let offset = startOffset;

    while (offset < this.buffer_.length) {
      const result = this.parseElement_(offset, this.buffer_.length);
      if (!result) {
        // Incomplete element, save remaining data
        this.buffer_ = this.buffer_.subarray(offset);
        return;
      }

      offset = result.nextOffset;
    }

    // All data consumed
    this.buffer_ = new Uint8Array(0);
  }

  /**
   * Parse a single EBML element.
   *
   * @param {number} offset
   * @param {number} endOffset
   * @return {?{
   *   id: number,
   *   size: number,
   *   dataOffset: number,
   *   totalSize: number,
   *   nextOffset: number
   * }}
   * @private
   */
  parseElement_(offset, endOffset) {
    if (offset >= endOffset) {
      return null;
    }

    const startOffset = offset;

    // Parse element ID (variable length)
    const idResult = this.readVint_(offset, false);
    if (!idResult) {
      return null;
    }
    const elementId = idResult.value;
    offset = idResult.nextOffset;

    // Debug: log element IDs
    // shaka.log.debug('MkvDemuxer: Element ID:', elementId.toString(16));

    // Parse element size (variable length)
    const sizeResult = this.readVint_(offset, true);
    if (!sizeResult) {
      return null;
    }
    const elementSize = sizeResult.value;
    offset = sizeResult.nextOffset;

    const dataOffset = offset;
    const totalSize =
      elementSize === -1 ? -1 : offset - startOffset + elementSize;

    // Master elements we "drill into" - let the parsing loop handle children
    const drillIntoMasterIds = new Set([
      0x18538067, // Segment
      0x1549a966, // Info
      0x1654ae6b, // Tracks
      0x1f43b675, // Cluster - drill into for blocks
    ]);

    const isDrillMaster = drillIntoMasterIds.has(elementId);

    // Check if we have complete element data
    // For "drill-into" master elements, we don't need the whole thing to start
    if (
      elementSize !== -1 &&
      offset + elementSize > endOffset &&
      !isDrillMaster
    ) {
      return null; // Incomplete
    }

    // Master elements we handle internally - skip after processing
    const internalMasterIds = new Set([
      0x1a45dfa3, // EBML (skip entirely)
      0xae, // TrackEntry (parseTrackEntry_ handles children)
      0xe0, // Video (parseVideoSettings_ handles children)
      0xe1, // Audio (parseAudioSettings_ handles children)
      0xa0, // BlockGroup
      0x1c53bb6b, // Cues
    ]);

    if (isDrillMaster) {
      // Drill into: let the main loop parse children
      this.handleElement_(elementId, elementSize, dataOffset);
      return {
        id: elementId,
        size: elementSize,
        dataOffset: dataOffset,
        totalSize: totalSize,
        nextOffset: dataOffset, // Continue with first child
      };
    }

    if (internalMasterIds.has(elementId)) {
      // Handle internally then skip: our handler processes children
      this.handleElement_(elementId, elementSize, dataOffset);
      const skipOffset =
        elementSize === -1 ? dataOffset : dataOffset + elementSize;
      return {
        id: elementId,
        size: elementSize,
        dataOffset: dataOffset,
        totalSize: totalSize,
        nextOffset: skipOffset, // Skip to next sibling
      };
    }

    // Leaf elements
    this.handleElement_(elementId, elementSize, dataOffset);

    // Move to next element
    const nextOffset = elementSize === -1 ? offset : dataOffset + elementSize;
    return {
      id: elementId,
      size: elementSize,
      dataOffset: dataOffset,
      totalSize: totalSize,
      nextOffset: nextOffset,
    };
  }

  /**
   * Handle specific EBML elements.
   *
   * @param {number} id
   * @param {number} size
   * @param {number} dataOffset
   * @private
   */
  handleElement_(id, size, dataOffset) {
    switch (id) {
      case 0x2ad7b1: // TimecodeScale
        this.timecodeScale_ = this.readUint_(dataOffset, size);
        break;

      case 0x4489: {
        // Duration (in Info)
        const rawDuration = this.readFloat_(dataOffset, size);
        this.duration_ = (rawDuration * this.timecodeScale_) / 1000000000;
        if (this.onDuration && this.duration_ > 0) {
          this.onDuration(this.duration_);
        }
        break;
      }

      case 0x1654ae6b: // Tracks
        this.seenElements_.add(id);
        break;

      case 0x114d9b74: // SeekHead
        this.parseSeekHead_(dataOffset, size);
        break;

      case 0x18538067: // Segment
        this.segmentOffset_ = dataOffset;
        break;

      case 0xae: // TrackEntry
        this.parseTrackEntry_(dataOffset, size);
        break;

      case 0x1549a966: // Info
        this.seenElements_.add(id);
        break;

      case 0xe7: // Timecode (Cluster)
        this.clusterTimecode_ = this.readUint_(dataOffset, size);
        break;

      case 0xa3: // SimpleBlock
      case 0xa1: // Block
        // If we haven't seen tracks yet, we might be in a file where they
        // are at the end. We should already have requested them if SeekHead
        // was found.
        this.parseBlock_(dataOffset, size);
        break;

      case 0x1c53bb6b: // Cues
        this.seenElements_.add(id);
        this.parseCues_(dataOffset, size);
        break;

      case 0x1254c367: // Tags
        this.seenElements_.add(id);
        break;
    }
  }

  /**
   * Parse SeekHead to find Info and Tracks.
   * @param {number} offset
   * @param {number} size
   * @private
   */
  parseSeekHead_(offset, size) {
    const end = offset + size;
    while (offset < end) {
      const result = this.parseElement_(offset, end);
      if (!result) {
        break;
      }
      if (result.id === 0x4dbb) {
        // Seek
        this.parseSeek_(result.dataOffset, result.size);
      }
      offset = result.nextOffset;
    }
  }

  /**
   * Parse Seek entry.
   * @param {number} offset
   * @param {number} size
   * @private
   */
  parseSeek_(offset, size) {
    const end = offset + size;
    let seekId = 0;
    let seekPos = 0;
    while (offset < end) {
      const result = this.parseElement_(offset, end);
      if (!result) {
        break;
      }
      if (result.id === 0x53ab) {
        seekId = this.readUint_(result.dataOffset, result.size);
      }
      if (result.id === 0x53ac) {
        seekPos = this.readUint_(result.dataOffset, result.size);
      }
      offset = result.nextOffset;
    }

    // Positions in SeekHead are relative to Segment start
    const absolutePos = this.segmentOffset_ + seekPos;

    if (
      (seekId === 0x1549a966 ||
        seekId === 0x1654ae6b ||
        seekId === 0x1c53bb6b ||
        seekId === 0x114d9b74) &&
      !this.seenElements_.has(seekId)
    ) {
      if (this.onMetadataRequest) {
        this.onMetadataRequest(absolutePos, seekId);
        // Mark as "seen" (requested) to avoid infinite loops with SeekHead
        this.seenElements_.add(seekId);
      }
    }
  }

  /**
   * Parse Cues element.
   * @param {number} offset
   * @param {number} size
   * @private
   */
  parseCues_(offset, size) {
    const end = offset + size;
    let currentOffset = offset;

    while (currentOffset < end) {
      const result = this.parseElement_(currentOffset, end);
      if (!result) {
        break;
      }
      if (result.id === 0xbb) {
        // CuePoint
        this.parseCuePoint_(result.dataOffset, result.size);
      }
      currentOffset = result.nextOffset;
    }

    // Notify cues parsed
    if (this.onCuesParsed) {
      this.onCuesParsed(this.cuePoints_);
    }
  }

  /**
   * Parse CuePoint element.
   * @param {number} offset
   * @param {number} size
   * @private
   */
  parseCuePoint_(offset, size) {
    const end = offset + size;
    let currentOffset = offset;
    let time = null;
    let clusterOffset = null;

    while (currentOffset < end) {
      const result = this.parseElement_(currentOffset, end);
      if (!result) {
        break;
      }

      if (result.id === 0xb3) {
        // CueTime
        const rawTime = this.readUint_(result.dataOffset, result.size);
        time = (rawTime * this.timecodeScale_) / 1000000000;
      } else if (result.id === 0xb7) {
        // CueTrackPositions
        const pos = this.parseCueTrackPositions_(
            result.dataOffset,
            result.size,
        );
        if (pos !== null) {
          clusterOffset = pos;
        }
      }

      currentOffset = result.nextOffset;
    }

    if (time !== null && clusterOffset !== null) {
      this.cuePoints_.push({
        time: time,
        offset: this.segmentOffset_ + clusterOffset,
      });
    }
  }

  /**
   * Parse CueTrackPositions element.
   * @param {number} offset
   * @param {number} size
   * @return {?number} Cluster position or null
   * @private
   */
  parseCueTrackPositions_(offset, size) {
    const end = offset + size;
    let currentOffset = offset;
    let clusterOffset = null;

    while (currentOffset < end) {
      const result = this.parseElement_(currentOffset, end);
      if (!result) {
        break;
      }

      if (result.id === 0xf1) {
        // CueClusterPosition
        clusterOffset = this.readUint_(result.dataOffset, result.size);
      }

      currentOffset = result.nextOffset;
    }

    return clusterOffset;
  }

  /**
   * Parse a TrackEntry master element.
   *
   * @param {number} offset
   * @param {number} size
   * @private
   */
  parseTrackEntry_(offset, size) {
    const end = offset + size;
    /** @type {?} */
    const track = {};

    while (offset < end) {
      const result = this.parseElement_(offset, end);
      if (!result) {
        break;
      }

      const id = result.id;
      const dataOffset = result.dataOffset;
      const elementSize = result.size;

      switch (id) {
        case 0xd7: // TrackNumber
          track.number = this.readUint_(dataOffset, elementSize);
          break;
        case 0x83: // TrackType
          track.type = this.readUint_(dataOffset, elementSize);
          break;
        case 0x86: // CodecID
          track.codec = this.readString_(dataOffset, elementSize);
          break;
        case 0x63a2: // CodecPrivate
          track.codecPrivate = this.buffer_.subarray(
              dataOffset,
              dataOffset + elementSize,
          );
          break;
        case 0xe0: // Video
          this.parseVideoSettings_(dataOffset, elementSize, track);
          break;
        case 0xe1: // Audio
          this.parseAudioSettings_(dataOffset, elementSize, track);
          break;
      }

      offset = result.nextOffset;
      if (offset === dataOffset) {
        // Master element drill-in, we need to skip it here to avoid infinite
        // loop in this manual sub-loop. Actually parseElement_ for Video/Audio
        // will return nextOffset = dataOffset, so we skip totalSize.
        offset += result.totalSize;
      }
    }

    if (track.number !== undefined) {
      this.tracks_.set(
          track.number,
          /** @type {shaka.media.ProgressiveStreamingEngine.Track_} */(track),
      );
    }
  }

  /**
   * @param {number} offset
   * @param {number} size
   * @param {!Object} track
   * @private
   */
  parseVideoSettings_(offset, size, track) {
    const t =
      /** @type {shaka.media.ProgressiveStreamingEngine.Track_} */
      (track);
    const end = offset + size;
    while (offset < end) {
      const result = this.parseElement_(offset, end);
      if (!result) {
        break;
      }
      if (result.id === 0xb0) {
        // PixelWidth
        t.width = this.readUint_(result.dataOffset, result.size);
      } else if (result.id === 0xba) {
        // PixelHeight
        t.height = this.readUint_(result.dataOffset, result.size);
      }
      offset = result.nextOffset;
      if (offset === result.dataOffset) {
        offset += result.totalSize;
      }
    }
  }

  /**
   * @param {number} offset
   * @param {number} size
   * @param {!Object} track
   * @private
   */
  parseAudioSettings_(offset, size, track) {
    const t =
      /** @type {shaka.media.ProgressiveStreamingEngine.Track_} */
      (track);
    const end = offset + size;
    while (offset < end) {
      const result = this.parseElement_(offset, end);
      if (!result) {
        break;
      }
      if (result.id === 0xb5) {
        // SamplingFrequency
        t.samplingRate = this.readFloat_(result.dataOffset, result.size);
      } else if (result.id === 0x9f) {
        // Channels
        t.channels = this.readUint_(result.dataOffset, result.size);
      }
      offset = result.nextOffset;
      if (offset === result.dataOffset) {
        offset += result.totalSize;
      }
    }
  }

  /**
   * Parse a SimpleBlock or Block.
   *
   * @param {number} dataOffset
   * @param {number} size
   * @private
   */
  parseBlock_(dataOffset, size) {
    if (size < 4) {
      return;
    }

    if (this.tracks_.size > 0 && !this.tracksEmitted_) {
      // Log first few blocks to debug timestamps
    }

    let offset = dataOffset;

    // Read track number (variable length)
    const trackResult = this.readVint_(offset, true);
    if (!trackResult) {
      return;
    }
    const trackNumber = trackResult.value;
    offset = trackResult.nextOffset;

    // Read relative timecode (2 bytes, signed)
    const relativeTimecode =
      ((this.buffer_[offset] << 24) >> 16) | this.buffer_[offset + 1];
    offset += 2;

    // Calculate PTS in 90kHz units (standard for our remuxer)
    let pts =
      (this.clusterTimecode_ + relativeTimecode) *
      (this.timecodeScale_ / 1000000) *
      90;

    // Log calculated PTS
    if (this.tracks_.size > 0 && !this.tracksEmitted_) {
      // noop
    }

    // Normalize PTS so first packet starts at 0, and persists across seeks
    if (this.basePts_ === null) {
      this.basePts_ = pts;
    }
    pts -= this.basePts_;

    // Read flags
    const flags = this.buffer_[offset];
    offset += 1;

    const isKeyframe = (flags & 0x80) !== 0;
    const lacing = (flags & 0x06) >> 1;

    const track = this.tracks_.get(trackNumber);
    if (!track) {
      shaka.log.warning('MkvDemuxer: Unknown track number:', trackNumber);
      return;
    }

    // Emit track info if not already done
    if (!this.tracksEmitted_) {
      if (this.onTrackInfo) {
        this.onTrackInfo(this.tracks_);
      }
      this.tracksEmitted_ = true;
    }

    // Get payload
    const payload = this.buffer_.subarray(offset, dataOffset + size);

    // Handle Lacing
    let frames = [];
    if (lacing === 0) {
      frames.push(payload);
    } else {
      frames = this.splitLacedFrames_(payload, lacing);
    }

    for (let i = 0; i < frames.length; i++) {
      let frameData = frames[i];

      // Convert NAL units for H.264/HEVC if necessary
      if (track.type === 1) {
        // Video
        if (
          track.codec === 'V_MPEG4/ISO/AVC' ||
          track.codec === 'V_MPEGH/ISO/HEVC'
        ) {
          frameData = this.convertNALUnits_(frameData, track);
        }
      }

      // For laced frames, we need to increment the PTS.
      // For audio, we can estimate based on sampling rate.
      let frameDuration = 0;
      if (frames.length > 1) {
        if (track.type === 2 && track.samplingRate) {
          // Assume 1024 samples for AAC
          frameDuration = (1024 * 90000) / track.samplingRate;
        } else {
          // Fallback or video (video lacing is rare)
          frameDuration = 90000 / 30; // Assume 30fps
        }
      }

      // Emit packet
      if (this.onPacket) {
        /** @type {shaka.media.ProgressiveStreamingEngine.Packet_} */
        const packet = {
          trackNumber: trackNumber,
          pts: pts + i * frameDuration,
          dts: pts + i * frameDuration, // Simple approximation for now
          duration: frameDuration || undefined,
          data: frameData,
          isKeyframe: isKeyframe && i === 0,
        };
        this.onPacket(packet);
      }
    }
  }

  /**
   * @param {number} offset
   * @param {number} size
   * @return {string}
   * @private
   */
  readString_(offset, size) {
    const data = this.buffer_.subarray(offset, offset + size);
    return shaka.util.StringUtils.fromUTF8(data);
  }

  /**
   * Convert NAL units from MKV format to fMP4 format (4-byte length prefix).
   * @param {!Uint8Array} data
   * @param {!shaka.media.ProgressiveStreamingEngine.Track_} track
   * @return {!Uint8Array}
   * @private
   */
  convertNALUnits_(data, track) {
    // Detect Annex-B (00 00 01 or 00 00 00 01)
    if (
      data.length >= 4 &&
      data[0] === 0 &&
      data[1] === 0 &&
      (data[2] === 1 || (data[2] === 0 && data[3] === 1))
    ) {
      return this.annexBToAVCC_(data);
    }

    // MKV usually uses AVCC (length prefix), but the length size might vary.
    // If it's already 4-byte length, we are fine.
    // If not, we might need to convert.
    // For now, let's assume it's either Annex-B or 4-byte length AVCC.
    // The javascript_mkv_player has more complex logic here.
    return data;
  }

  /**
   * @param {!Uint8Array} data
   * @return {!Uint8Array}
   * @private
   */
  annexBToAVCC_(data) {
    const nalUnits = [];
    let totalSize = 0;
    let i = 0;

    while (i < data.length) {
      // Find the next start code (0x000001 or 0x00000001)
      if (data[i] === 0 && data[i + 1] === 0 && data[i + 2] === 1) {
        i += 3;
      } else if (
        data[i] === 0 &&
        data[i + 1] === 0 &&
        data[i + 2] === 0 &&
        data[i + 3] === 1
      ) {
        i += 4;
      } else {
        i++;
        continue;
      }

      const start = i;
      // Find the end of this NAL unit (the next start code)
      while (i < data.length) {
        if (data[i] === 0 && data[i + 1] === 0) {
          if (data[i + 2] === 1 || (data[i + 2] === 0 && data[i + 3] === 1)) {
            break;
          }
        }
        i++;
      }

      const nal = data.subarray(start, i);
      if (nal.length > 0) {
        nalUnits.push(nal);
        totalSize += 4 + nal.length;
      }
    }

    const out = new Uint8Array(totalSize);
    const view = shaka.util.BufferUtils.toDataView(out);
    let outOffset = 0;
    for (const nal of nalUnits) {
      view.setUint32(outOffset, nal.length);
      out.set(nal, outOffset + 4);
      outOffset += 4 + nal.length;
    }
    return out;
  }

  /**
   * Read a variable-length integer (VINT).
   *
   * @param {number} offset
   * @param {boolean} removeLeadingBit
   * @return {?{value: number, nextOffset: number}}
   * @private
   */
  readVint_(offset, removeLeadingBit) {
    if (offset >= this.buffer_.length) {
      return null;
    }

    const firstByte = this.buffer_[offset];
    let length = 0;
    let mask = 0x80;

    while (length < 8 && (firstByte & mask) === 0) {
      length++;
      mask >>= 1;
    }
    length++;

    if (offset + length > this.buffer_.length) {
      return null;
    }

    let value = firstByte;
    if (removeLeadingBit) {
      value &= mask - 1;
    }

    for (let i = 1; i < length; i++) {
      value = (value << 8) | this.buffer_[offset + i];
    }

    // Check for unknown size
    if (removeLeadingBit && value === Math.pow(2, 7 * length) - 1) {
      value = -1; // Unknown size
    }

    return {value, nextOffset: offset + length};
  }

  /**
   * Split laced frames in a block payload.
   *
   * @param {!Uint8Array} data
   * @param {number} lacingType
   * @return {!Array<!Uint8Array>}
   * @private
   */
  splitLacedFrames_(data, lacingType) {
    if (data.length === 0) {
      return [];
    }
    const numFrames = data[0] + 1;
    let offset = 1;
    const frameSizes = [];

    if (lacingType === 1) {
      // Xiph lacing
      for (let i = 0; i < numFrames - 1; i++) {
        let size = 0;
        while (offset < data.length) {
          const b = data[offset++];
          size += b;
          if (b < 255) {
            break;
          }
        }
        frameSizes.push(size);
      }
    } else if (lacingType === 2) {
      // Fixed-size lacing
      const size = Math.floor((data.length - offset) / numFrames);
      for (let i = 0; i < numFrames - 1; i++) {
        frameSizes.push(size);
      }
    } else if (lacingType === 3) {
      // EBML lacing
      let lastSize = 0;
      for (let i = 0; i < numFrames - 1; i++) {
        const result = this.readVintFromBuffer_(data, offset, true);
        if (!result) {
          break;
        }
        offset = result.nextOffset;
        let size = result.value;
        if (i > 0) {
          // EBML lacing uses signed differences after the first VINT
          const bit = 1 << (7 * result.length - 1);
          if (size >= bit) {
            size -= bit << 1;
          }
          size += lastSize;
        }
        frameSizes.push(size);
        lastSize = size;
      }
    }

    const frames = [];
    let dataOffset = offset;
    for (const size of frameSizes) {
      if (dataOffset + size > data.length) {
        break;
      }
      frames.push(data.subarray(dataOffset, dataOffset + size));
      dataOffset += size;
    }
    if (dataOffset < data.length) {
      frames.push(data.subarray(dataOffset));
    }
    return frames;
  }

  /**
   * Read a variable-length integer (VINT) from a specific buffer.
   *
   * @param {!Uint8Array} buffer
   * @param {number} offset
   * @param {boolean} removeLeadingBit
   * @return {?{value: number, nextOffset: number, length: number}}
   * @private
   */
  readVintFromBuffer_(buffer, offset, removeLeadingBit) {
    if (offset >= buffer.length) {
      return null;
    }

    const firstByte = buffer[offset];
    let length = 0;
    let mask = 0x80;

    while (length < 8 && (firstByte & mask) === 0) {
      length++;
      mask >>= 1;
    }
    length++;

    if (offset + length > buffer.length) {
      return null;
    }

    let value = firstByte;
    if (removeLeadingBit) {
      value &= mask - 1;
    }

    for (let i = 1; i < length; i++) {
      value = (value << 8) | buffer[offset + i];
    }

    // Check for unknown size
    if (removeLeadingBit && value === Math.pow(2, 7 * length) - 1) {
      value = -1; // Unknown size
    }

    return {value, nextOffset: offset + length, length: length};
  }

  /**
   * Read an unsigned integer.
   *
   * @param {number} offset
   * @param {number} size
   * @return {number}
   * @private
   */
  readUint_(offset, size) {
    let value = 0;
    for (let i = 0; i < size; i++) {
      value = value * 256 + this.buffer_[offset + i];
    }
    return value;
  }

  /**
   * Read a float.
   *
   * @param {number} offset
   * @param {number} size
   * @return {number}
   * @private
   */
  readFloat_(offset, size) {
    const view = shaka.util.BufferUtils.toDataView(this.buffer_);
    if (size === 4) {
      return view.getFloat32(offset);
    } else if (size === 8) {
      return view.getFloat64(offset);
    }
    return 0;
  }

  /**
   * @override
   */
  destroy() {
    this.buffer_ = new Uint8Array(0);
    this.tracks_.clear();
  }
};

/**
 * FMP4 Remuxer - converts packets to fMP4 segments.
 * @extends {shaka.media.ProgressiveStreamingEngine.Remuxer_}
 * @private
 */
shaka.media.ProgressiveStreamingEngine.Fmp4Remuxer_ = class extends (
  shaka.media.ProgressiveStreamingEngine.Remuxer_
) {
  /**
   * @param {HTMLMediaElement} video
   */
  constructor(video) {
    super();

    /** @private {HTMLMediaElement} */
    this.video_ = video;

    /**
     * @private {!Map<number,
     *     !shaka.media.ProgressiveStreamingEngine.Track_>}
     */
    this.tracks_ = new Map();

    /**
     * @private {!Map<number, number>}
     */
    this.sequenceNumbers_ = new Map();

    /**
     * @private {!Map<number,
     *     !Array<!shaka.media.ProgressiveStreamingEngine.Packet_>>}
     */
    this.trackSamples_ = new Map();

    /**
     * @private {!Map<number, ?shaka.media.ProgressiveStreamingEngine.Packet_>}
     */
    this.stashedLastSample_ = new Map();

    /** @private {!Set<number>} */
    this.initSegmentsEmitted_ = new Set();

    /** @private {?number} */
    this.baseDts_ = null;

    /**
     * Track expected next DTS for each track to ensure zero-gap continuity.
     * @private {!Map<number, number>}
     */
    this.nextDts_ = new Map();

    /**
     * Track last PTS seen for each track (for debugging sync drift).
     * @private {!Map<number, number>}
     */
    this.lastPts_ = new Map();

    /** @private {!Map<number, boolean>} */
    this.nextDtsInitialized_ = new Map();

    /**
     * Packets that arrive before setTracks() is called.
     * These are replayed once tracks are initialized.
     * @private {!Array<!shaka.media.ProgressiveStreamingEngine.Packet_>}
     */
    this.preInitQueue_ = [];

    /** @private {boolean} */
    this.tracksReady_ = false;

    /**
     * Track last emit time per track for batching segment emission.
     * @private {!Map<number, number>}
     */
    this.lastEmitTime_ = new Map();

    /**
     * Set to true once playback has started. During startup (false),
     * flushPending() emits every sample immediately for instant start.
     * @private {boolean}
     */
    this.playbackStarted_ = false;
  }

  /**
   * @param {boolean} started
   * @override
   */
  setPlaybackStarted(started) {
    this.playbackStarted_ = started;
  }

  /**
   * @param {!Map<number,
   *          !shaka.media.ProgressiveStreamingEngine.Track_>} tracks
   * @override
   */
  setTracks(tracks) {
    this.tracks_ = tracks;
    for (const [trackNumber, track] of tracks) {
      const id = /** @type {number} */ (trackNumber);
      if (!this.sequenceNumbers_.has(id)) {
        this.sequenceNumbers_.set(id, 1);
        this.trackSamples_.set(id, []);
        this.stashedLastSample_.set(id, null);
        this.nextDts_.set(id, 0);
        this.lastPts_.set(id, 0);
        this.nextDtsInitialized_.set(id, false);
        this.lastEmitTime_.set(id, 0);
      }
    }
    this.tracksReady_ = true;

    // Replay any packets that arrived before tracks were ready
    if (this.preInitQueue_.length > 0) {
      const queued = this.preInitQueue_;
      this.preInitQueue_ = [];
      for (const packet of queued) {
        this.addPacket(packet);
      }
    }
  }

  /**
   * @param {shaka.media.ProgressiveStreamingEngine.Packet_} packet
   * @override
   */
  addPacket(packet) {
    if (packet.isKeyframe) {
      // Keyframe logging removed for performance —
      // AC-3 audio marks every frame as keyframe, generating
      // hundreds of log calls per second.
    }
    const track = this.tracks_.get(packet.trackNumber);
    if (!track) {
      // Queue packets that arrive before setTracks()
      if (!this.tracksReady_) {
        this.preInitQueue_.push(packet);
      }
      return;
    }

    if (this.baseDts_ === null) {
      this.baseDts_ = packet.dts;
    }

    if (!this.initSegmentsEmitted_.has(packet.trackNumber)) {
      const initData = this.generateInitSegment_(track);
      if (this.onSegment) {
        this.onSegment({
          type: track.type === 1 ? 'video' : 'audio',
          data: initData,
          isInit: true,
        });
      }
      this.initSegmentsEmitted_.add(packet.trackNumber);
    }

    const samples = this.trackSamples_.get(packet.trackNumber);
    const stashed = this.stashedLastSample_.get(packet.trackNumber);
    if (stashed) {
      // Use provided duration if available, else calculate from DTS gap
      stashed.duration = packet.duration ||
        Math.max(1, packet.dts - stashed.dts);
      samples.push(stashed);
    }
    this.stashedLastSample_.set(packet.trackNumber, packet);
    // Samples are accumulated here; flushing happens at chunk
    // boundaries via flushPending(), called by the demuxer.
  }

  /**
   * @param {number} trackNumber
   * @private
   */
  emitMediaSegment_(trackNumber) {
    const samples = this.trackSamples_.get(trackNumber);
    if (!samples || !samples.length) {
      return;
    }

    const track = this.tracks_.get(trackNumber);
    const timescale = track.type === 1 ? 90000 : track.samplingRate || 48000;
    const audioScale = track.type === 1 ? 1 : timescale / 90000;

    // Force both tracks to start at baseMediaDecodeTime=0.
    // In sequence mode, MSE auto-manages the timeline so starting at 0
    // prevents the browser from applying a non-zero timestampOffset
    // (e.g. -0.04s) that could desync audio and video.
    if (!this.nextDtsInitialized_.get(trackNumber)) {
      this.nextDts_.set(trackNumber, 0);
      this.nextDtsInitialized_.set(trackNumber, true);
    }

    let nextDts = this.nextDts_.get(trackNumber) || 0;

    const mp4Samples = [];
    // Duration-carry accumulator to prevent rounding error drift
    // (Guide §4.1 / §5.1): When converting from 90kHz TS ticks to the
    // MP4 timescale, Math.round() drops sub-tick fractional parts.
    // Over hundreds of samples this accumulates into a multi-ms gap
    // between audio and video, triggering the browser's stall heuristic.
    // By carrying the fractional remainder to the next sample, the
    // running total stays in perfect sync with the source clock.
    let durationCarry = 0;
    for (let i = 0; i < samples.length; i++) {
      const s = samples[i];
      // Precise duration with carry-over of fractional remainder.
      const rawDuration = ((s.duration || 0) * audioScale) + durationCarry;
      const duration = Math.round(rawDuration);
      durationCarry = rawDuration - duration;

      const cts = Math.round((s.pts - s.dts) * audioScale);
      const pts = nextDts + cts;
      mp4Samples.push({
        data: s.data,
        size: s.data.length,
        duration: duration,
        cts: cts,
        flags: {
          isLeading: 0,
          isDependedOn: 0,
          hasRedundancy: 0,
          degradPrio: 0,
          dependsOn: s.isKeyframe ? 2 : 1,
          isNonSync: s.isKeyframe ? 0 : 1,
        },
      });
      nextDts += duration;
      this.lastPts_.set(trackNumber, pts);
    }

    const baseMediaDecodeTime = this.nextDts_.get(trackNumber) || 0;
    this.nextDts_.set(trackNumber, nextDts);


    const streamInfo = {
      id: track.number,
      type: track.type === 1 ? 'video' : 'audio',
      codecs: track.codecString,
      timescale: timescale,
      duration: 0,
      videoNalus: [],
      audioConfig: track.audioConfig || new Uint8Array(0),
      videoConfig: track.codecPrivate || new Uint8Array(0),
      hSpacing: 0,
      vSpacing: 0,
      data: {
        sequenceNumber: this.sequenceNumbers_.get(trackNumber),
        baseMediaDecodeTime: baseMediaDecodeTime,
        samples: mp4Samples,
      },
      stream: /** @type {?} */ ({
        id: track.number,
        type: track.type === 1 ? 'video' : 'audio',
      }),
    };

    const generator = new shaka.util.Mp4Generator([streamInfo]);
    const segmentData = generator.segmentData();

    if (this.onSegment) {
      this.onSegment({
        type: streamInfo.type,
        data: segmentData,
        isInit: false,
      });
    }

    this.sequenceNumbers_.set(
        trackNumber,
        this.sequenceNumbers_.get(trackNumber) + 1,
    );
    this.trackSamples_.set(trackNumber, []);
  }

  /**
   * Generate an init segment.
   *
   * @param {!shaka.media.ProgressiveStreamingEngine.Track_} track
   * @return {!Uint8Array}
   * @private
   */
  generateInitSegment_(track) {
    const type = track.type === 1 ? 'video' : 'audio';
    const timescale = type === 'video' ? 90000 : track.samplingRate || 48000;

    const codecs =
      track.codecString || (type === 'video' ? 'avc1.42E01E' : 'mp4a.40.2');

    /** @type {shaka.util.Mp4Generator.StreamInfo} */
    const streamInfo = {
      id: track.number,
      type: type,
      codecs: codecs,
      timescale: timescale,
      duration: 0,
      videoNalus: [],
      audioConfig: track.audioConfig || new Uint8Array(0),
      videoConfig:
        type === 'video' ?
          track.codecPrivate || new Uint8Array(0) :
          new Uint8Array(0),
      hSpacing: 0,
      vSpacing: 0,
      data: null,
      stream: /** @type {?} */ ({
        id: track.number,
        type: type,
        mimeType: type === 'video' ? 'video/mp4' : 'audio/mp4',
        codecs: codecs,
        language: track.language || 'und',
        width: track.width || 1280,
        height: track.height || 720,
        channelsCount: track.channels || 2,
        audioSamplingRate: track.samplingRate || 48000,
        encrypted: false,
        drmInfos: [],
        keyIds: new Set(),
      }),
    };

    const generator = new shaka.util.Mp4Generator([streamInfo]);
    const initData = generator.initSegment();
    return initData;
  }

  /**
   * Flush accumulated samples for all tracks that have enough data.
   * Called at chunk boundaries (after each batch of packets).
   * Requires a minimum sample count to prevent micro-segments that
   * overwhelm the MSE pipeline with too many appendBuffer() calls.
   * @override
   */
  flushPending() {
    const now = performance.now();

    // Reference to the outer engine's playbackReadyFired_ flag.
    // During startup we want low latency; after that we batch heavily.
    const isStartup = !this.playbackStarted_;

    // Startup: batch at least 3 samples before emitting.
    // This prevents per-frame micro-segments that overwhelm MSE while
    // still filling the buffer quickly for fast start.
    if (isStartup) {
      for (const trackNumber of this.tracks_.keys()) {
        const samples = this.trackSamples_.get(trackNumber);
        if (samples && samples.length >= 3) {
          this.emitMediaSegment_(trackNumber);
          this.lastEmitTime_.set(trackNumber, now);
        }
      }
      return;
    }

    // Steady-state: batch segments by SAMPLE COUNT ONLY.
    // The previous time-based fallback (MAX_PENDING_MS) caused
    // per-frame micro-segments when async chunk processing
    // introduced setTimeout delays.  With 30fps video, 30 samples
    // = ~1s of content.  The 10s safety timeout only catches truly
    // stuck/low-fps edge cases.
    const MIN_VIDEO_SAMPLES = 30;
    const MIN_AUDIO_SAMPLES = 45;
    const SAFETY_TIMEOUT_MS = 10000;

    for (const trackNumber of this.tracks_.keys()) {
      const samples = this.trackSamples_.get(trackNumber);
      if (!samples || samples.length === 0) {
        continue;
      }

      const track = this.tracks_.get(trackNumber);
      const isVideo = track.type === 1;
      const minSamples = isVideo ? MIN_VIDEO_SAMPLES : MIN_AUDIO_SAMPLES;

      const lastEmit = this.lastEmitTime_.get(trackNumber) || 0;
      const timeSinceEmit = now - lastEmit;

      if (samples.length >= minSamples ||
          timeSinceEmit >= SAFETY_TIMEOUT_MS) {
        this.emitMediaSegment_(trackNumber);
        this.lastEmitTime_.set(trackNumber, now);
      }
    }
  }

  /**
   * @override
   */
  flush() {
    for (const trackNumber of this.tracks_.keys()) {
      const stashed = this.stashedLastSample_.get(trackNumber);
      if (stashed) {
        stashed.duration = 33; // Default 33ms for last sample
        this.trackSamples_.get(trackNumber).push(stashed);
        this.stashedLastSample_.set(trackNumber, null);
      }
      this.emitMediaSegment_(trackNumber);
    }
  }

  /**
   * @override
   */
  reset() {
    for (const trackNumber of this.tracks_.keys()) {
      const samples = this.trackSamples_.get(trackNumber);
      if (samples) {
        samples.length = 0;
      }
      this.stashedLastSample_.set(trackNumber, null);
      this.lastEmitTime_.set(trackNumber, 0);
    }
  }

  /**
   * @override
   */
  destroy() {
    this.tracks_.clear();
    this.trackSamples_.clear();
    this.stashedLastSample_.clear();
    this.sequenceNumbers_.clear();
  }
};

/**
 * Demuxer implementation for MPEG-2 Transport Stream (TS).
 * @private
 */
shaka.media.ProgressiveStreamingEngine.TsDemuxer_ = class extends (
  shaka.media.ProgressiveStreamingEngine.Demuxer_
) {
  constructor() {
    super();

    /** @private {!Uint8Array} */
    this.buffer_ = new Uint8Array(0);

    /** @private {?number} */
    this.pmtPid_ = null;

    /** @private {?number} */
    this.videoPid_ = null;

    /** @private {?number} */
    this.audioPid_ = null;

    /** @private {!Map<number, !Array<!Uint8Array>>} */
    this.pesSlices_ = new Map();

    /**
     * @private {!Map<number,
                   !shaka.media.ProgressiveStreamingEngine.Track_>} */
    this.tracks_ = new Map();

    /** @private {boolean} */
    this.tracksDetected_ = false;

    /** @private {!shaka.util.TsParser} */
    this.parser_ = new shaka.util.TsParser();

    /** @private {number} */
    this.packetCount_ = 0;

    /** @private {boolean} */
    this.firstVideoKeyframeEmitted_ = false;

    /**
     * @private {!Array<!shaka.media.ProgressiveStreamingEngine.Packet_>}
     */
    this.audioQueue_ = [];

    /** @private {?number} */
    this.baseDts_ = null;

    /** @private {number} */
    this.packetSize_ = 188;

    /** @private {number} */
    this.syncOffset_ = 0;

    /** @private {boolean} */
    this.probed_ = false;

    /**
     * Tracks the random_access_indicator per PID so it can be passed
     * access through PES assembly to emitPES_.
     * @private {!Map<number, number>}
     */
    this.randomAccessFlags_ = new Map();

    /**
     * Track expected next audio DTS to smooth out TS jitter.
     * @private {?number}
     */
    this.expectedNextAudioDts_ = null;

    /**
     * Track expected next video DTS to smooth out TS jitter.
     * @private {?number}
     */
    this.expectedNextVideoDts_ = null;

    /** @private {number|undefined} */
    this.lastVideoDts_ = undefined;

    /**
     * Last observed video frame duration in 90kHz ticks, used as a
     * more accurate default than 1800 when the first frame's duration
     * cannot be computed from a gap.
     * @private {number}
     */
    this.lastVideoFrameDuration_ = 0;
  }

  /** @override */
  append(data) {
    this.buffer_ = shaka.util.Uint8ArrayUtils.concat(this.buffer_, data);

    // Probe TS packet size and sync offset on first data
    if (!this.probed_ && this.buffer_.length >= 564) {
      this.probePacketSize_();
      this.probed_ = true;
    }
    if (!this.probed_) {
      return; // Need more data to probe
    }

    let offset = this.syncOffset_;
    // Only apply syncOffset_ on the very start
    if (this.packetCount_ > 0) {
      offset = 0;
    }

    const packetSize = this.packetSize_;
    const tsOffset = packetSize === 192 ? 4 : 0;
    while (offset + packetSize <= this.buffer_.length) {
      if (this.buffer_[offset + tsOffset] !== 0x47) {
        offset++;
        continue;
      }

      const packet = this.buffer_.subarray(
          offset + tsOffset, offset + tsOffset + 188);
      this.processPacket_(packet);
      offset += packetSize;

      this.packetCount_++;
      if (this.packetCount_ % 100000 === 0) {
        this.parser_.clearData();
      }
    }

    this.buffer_ = this.buffer_.subarray(offset);
  }

  /**
   * Probe the TS packet size (188 or 192 for M2TS) and sync offset.
   * @private
   */
  probePacketSize_() {
    const buf = this.buffer_;
    // Try packet sizes: 188 (standard TS), 192 (M2TS)
    for (const size of [188, 192]) {
      for (let start = 0; start < size && start + 3 * size < buf.length;
        start++) {
        const tsOff = size === 192 ? start + 4 : start;
        if (buf[tsOff] === 0x47 &&
          buf[tsOff + size] === 0x47 &&
          buf[tsOff + 2 * size] === 0x47) {
          this.packetSize_ = size;
          this.syncOffset_ = start;
          return;
        }
      }
    }
    // Fallback
    this.packetSize_ = 188;
    this.syncOffset_ = 0;
  }

  /**
   * @param {!Uint8Array} packet
   * @private
   */
  processPacket_(packet) {
    const payloadStart = !!(packet[1] & 0x40);
    const pid = ((packet[1] & 0x1f) << 8) | packet[2];
    const adaptationField = (packet[3] & 0x30) >> 4;

    // Discovery: parse ALL packets (PAT, PMT, video PES, audio PES)
    // so the TsParser can detect SPS/PPS and audio config.
    // After tracks are detected, skip parser entirely — PIDs are
    // fixed for the stream lifetime, and all video/audio goes
    // directly to handlePESSlice_ below.
    if (!this.tracksDetected_) {
      if (pid === 0 || pid === this.pmtPid_) {
        this.parser_.parse(packet);
        this.pmtPid_ = this.parser_.getPmtId();
        this.videoPid_ = this.parser_.getVideoPid();
        this.audioPid_ = this.parser_.getAudioPid();
      } else {
        // Video/audio PES packets — parser needs these to
        // extract SPS/PPS for codec detection.
        this.parser_.parse(packet);
      }

      if (this.packetCount_ < 10 || this.packetCount_ % 50 === 0) {
        this.checkTracks_();
      }
    }

    let payloadOffset = 4;
    let randomAccessIndicator = 0;
    if (adaptationField > 1) {
      const adaptationLength = packet[4];
      if (adaptationLength > 0) {
        randomAccessIndicator = (packet[5] & 0x40) >>> 6;
      }
      payloadOffset += 1 + adaptationLength;
    }

    // Store random_access_indicator for this PID on payload start
    if (payloadStart && randomAccessIndicator) {
      this.randomAccessFlags_.set(pid, randomAccessIndicator);
    }

    if (payloadOffset < 188) {
      const payload = packet.subarray(payloadOffset);
      if (pid === this.videoPid_ || pid === this.audioPid_) {
        this.handlePESSlice_(pid, payload, payloadStart);
      }
    }
  }

  /**
   * @private
   */
  checkTracks_() {
    const pmtId = this.parser_.getPmtId();
    if (pmtId === null) {
      return;
    }

    const videoPid = this.parser_.getVideoPid();
    const audioPid = this.parser_.getAudioPid();
    let selectedAudioPid = audioPid;

    if (videoPid === null && audioPid === null) {
      return;
    }

    const codecs = this.parser_.getCodecs();

    // CRITICAL: The TsParser caches parsed PES/NALU results in
    // videoPes_/audioPes_. Once populated (even with partial data from
    // 1-2 TS packets), getVideoData()/getAudioData() skip reprocessing.
    // Since checkTracks_() is called on every TS packet, the first call
    // after a video PID packet arrives populates the cache before the
    // full access unit (SPS/PPS/IDR) is assembled. Clear the PES cache
    // so each check reprocesses ALL accumulated raw TS data.
    this.parser_.clearPesCache();

    const videoInfo = this.parser_.getVideoInfo();
    const videoNalus = this.parser_.getVideoNalus();

    let videoReady = videoPid === null;
    if (videoPid !== null) {
      const sps = videoNalus.find((n) => n.type === 7 || n.type === 33);
      videoReady = !!(sps && videoInfo.width);

      // Fallback: if we know the video codec from PMT but can't extract
      // SPS/dimensions after many packets, proceed with defaults.
      // This handles streams with unusual NAL ordering or non-standard
      // parameter set delivery.
      if (!videoReady && codecs.video && this.packetCount_ > 2000) {
        shaka.log.warning(
            'TsDemuxer: Video SPS detection timed out;',
            'using defaults.',
            'codec:', codecs.video,
            'hasSPS:', !!sps,
            'width:', videoInfo.width,
            'naluCount:', videoNalus.length,
            'packets:', this.packetCount_,
        );
        videoReady = true;
      }
    }

    let audioReady = audioPid === null;
    if (audioPid !== null) {
      const audioPes = this.parser_.getAudioData();
      if (audioPes.length > 0) {
        const pes = audioPes[0];
        if (codecs.audio === 'ac3' || codecs.audio === 'ec3') {
          const config =
            codecs.audio === 'ac3' ?
              this.parseAC3Header_(pes.data) :
              this.parseEAC3Header_(pes.data);
          audioReady = !!config;
        } else {
          audioReady = true;
        }
      }
    }

    // Some TS streams expose an AC3/EAC3 PID that does not provide enough
    // header data early on. Do not block playback forever waiting for audio;
    // after a reasonable amount of data, continue with video-only.
    if (!audioReady && videoReady && audioPid !== null &&
      this.packetCount_ > 3000) {
      shaka.log.warning(
          'TsDemuxer: audio track probing timed out;' +
        ' falling back to video-only',
          'audioCodec:',
          codecs.audio,
          'audioPid:',
          audioPid,
      );
      selectedAudioPid = null;
      audioReady = true;
    }

    // Log detection progress every 500 packets for diagnostics
    if (this.packetCount_ % 500 === 0 && this.packetCount_ > 0) {
      // noop
    }

    if (videoReady && audioReady) {
      this.pmtPid_ = pmtId;
      this.videoPid_ = videoPid;
      this.audioPid_ = selectedAudioPid;
      this.emitTracks_();
      this.tracksDetected_ = true;
    }
  }

  /**
   * @private
   */
  emitTracks_() {
    const codecs = this.parser_.getCodecs();
    const videoInfo = this.parser_.getVideoInfo();
    const videoNalus = this.parser_.getVideoNalus();

    if (this.videoPid_) {
      let codecStr;
      if (codecs.video === 'hvc') {
        // HEVC: use codec string from TsParser if available
        codecStr = videoInfo.codec || 'hev1.1.6.L93.B0';
      } else {
        // AVC: build from SPS NAL data
        const sps = videoNalus.find((n) => n.type === 7);
        codecStr = sps && sps.data.length >= 3 ?
          'avc1.' +
          shaka.util.Uint8ArrayUtils.toHex(sps.data.subarray(0, 3)) :
          'avc1.64002A';
      }

      /** @type {shaka.media.ProgressiveStreamingEngine.Track_} */
      const track = {
        number: /** @type {number} */ (this.videoPid_),
        type: 1, // Video
        codec: codecs.video === 'avc' ?
          'V_MPEG4/ISO/AVC' : 'V_MPEGH/ISO/HEVC',
        codecString: codecStr,
        width: parseInt(videoInfo.width, 10) || 1280,
        height: parseInt(videoInfo.height, 10) || 720,
        codecPrivate: null,
        samplingRate: null,
        channels: null,
      };

      if (codecs.video === 'avc') {
        const sps = videoNalus.find((n) => n.type === 7);
        const pps = videoNalus.find((n) => n.type === 8);
        // For avcC box, we need the full NAL units including headers
        // Use fullData which includes the NAL header byte
        if (sps && pps && sps.fullData && pps.fullData) {
          const spsData = sps.fullData;
          const ppsData = pps.fullData;
          const avcc = new Uint8Array(11 + spsData.length + ppsData.length);
          avcc[0] = 1; // version
          // Profile/constraint/level from sps.data (NAL header stripped)
          avcc[1] = sps.data[0]; // profile_idc
          avcc[2] = sps.data[1]; // constraint_set
          avcc[3] = sps.data[2]; // level_idc
          avcc[4] = 0xff; // lengthSizeMinusOne: 3
          avcc[5] = 0xe1; // 1 SPS
          avcc[6] = (spsData.length >> 8) & 0xff;
          avcc[7] = spsData.length & 0xff;
          avcc.set(spsData, 8);
          let offset = 8 + spsData.length;
          avcc[offset++] = 1; // 1 PPS
          avcc[offset++] = (ppsData.length >> 8) & 0xff;
          avcc[offset++] = ppsData.length & 0xff;
          avcc.set(ppsData, offset);
          track.codecPrivate = avcc;
        }
      } else if (codecs.video === 'hvc') {
        // HEVC: build hvcC from VPS + SPS + PPS NALUs
        const vps = videoNalus.find((n) => n.type === 32);
        const spsH = videoNalus.find((n) => n.type === 33);
        const ppsH = videoNalus.find((n) => n.type === 34);
        if (vps && spsH && ppsH && vps.fullData && spsH.fullData &&
          ppsH.fullData) {
          track.codecPrivate =
            this.buildHvcC_(vps.fullData, spsH.fullData, ppsH.fullData);
        }
      }
      this.tracks_.set(/** @type {number} */(this.videoPid_), track);
    }

    if (this.audioPid_) {
      const audioPes = this.parser_.getAudioData();
      let audioConfig = null;
      let samplingRate = 48000;
      if (audioPes.length > 0) {
        const pes = audioPes[0];
        if (codecs.audio === 'ac3') {
          audioConfig = this.parseAC3Header_(pes.data);
          samplingRate = this.getAc3SamplingRate_(pes.data);
        } else if (codecs.audio === 'ec3') {
          audioConfig = this.parseEAC3Header_(pes.data);
          samplingRate = this.getEac3SamplingRate_(pes.data);
        } else if (codecs.audio === 'aac') {
          samplingRate = this.getAacSamplingRate_(pes.data);
          // Don't set audioConfig for AAC; Mp4Generator.esds_()
          // builds the proper ES_Descriptor from codec string,
          // sampling rate, and channel count.
        }
      }

      /** @type {shaka.media.ProgressiveStreamingEngine.Track_} */
      const track = {
        number: /** @type {number} */ (this.audioPid_),
        type: 2, // Audio
        codec: this.getAudioCodec_(codecs.audio),
        codecString: this.getAudioCodec_(codecs.audio),
        channels: 2,
        samplingRate: samplingRate,
        codecPrivate: audioConfig,
        audioConfig: audioConfig,
        width: null,
        height: null,
      };
      this.tracks_.set(
          /** @type {number} */(this.audioPid_), track);
    }

    if (this.onTrackInfo) {
      this.onTrackInfo(this.tracks_);
    }
  }

  /**
   * @param {?string} codec
   * @return {string}
   * @private
   */
  getAudioCodec_(codec) {
    switch (codec) {
      case 'aac':
        return 'mp4a.40.2';
      case 'ac3': {
        // Safari requires AC3 to be signaled as EC3 for MSE compatibility
        const device = shaka.device.DeviceFactory.getDevice();
        if (device && device.requiresEC3InitSegments()) {
          return 'ec-3';
        }
        return 'ac-3';
      }
      case 'ec3':
        return 'ec-3';
      case 'mp3':
        return 'mp3';
      case 'opus':
        return 'opus';
      default:
        return 'mp4a.40.2';
    }
  }

  /**
   * @param {!Uint8Array} data
   * @return {?Uint8Array}
   * @private
   */
  parseAC3Header_(data) {
    let offset = 0;
    while (offset + 5 < data.length) {
      if (data[offset] === 0x0b && data[offset + 1] === 0x77) {
        const fscod = data[offset + 4] >> 6;
        const bsid = data[offset + 5] >> 3;
        const bsmod = data[offset + 5] & 0x07;
        const acmod = data[offset + 6] >> 5;
        const lfeon = (data[offset + 6] >> 4) & 0x01;
        const frmsizecod = data[offset + 4] & 0x3f;

        const config = new Uint8Array(3);
        config[0] = (fscod << 6) | (bsid << 1) | (bsmod >> 2);
        config[1] =
          ((bsmod & 0x03) << 6) |
          (acmod << 3) |
          (lfeon << 2) |
          (frmsizecod >> 4);
        config[2] = (frmsizecod << 4) & 0xe0;
        return config;
      }
      offset++;
    }
    return null;
  }

  /**
   * @param {!Uint8Array} data
   * @return {number}
   * @private
   */
  getAacSamplingRate_(data) {
    let offset = 0;
    while (offset + 7 < data.length) {
      if (data[offset] === 0xff && (data[offset + 1] & 0xf0) === 0xf0) {
        const samplingFreqIndex = (data[offset + 2] & 0x3c) >> 2;
        const rates = [
          96000, 88200, 64000, 48000, 44100, 32000, 24000, 22050, 16000, 12000,
          11025, 8000, 7350,
        ];
        return rates[samplingFreqIndex] || 44100;
      }
      offset++;
    }
    return 44100;
  }

  /**
   * Build a 2-byte AAC AudioSpecificConfig from ADTS header.
   * Ref: ISO 14496-3, section 1.6.2.1
   *
   * @param {!Uint8Array} data
   * @return {?Uint8Array}
   * @private
   */
  buildAacConfig_(data) {
    let offset = 0;
    while (offset + 7 < data.length) {
      if (data[offset] === 0xff && (data[offset + 1] & 0xf0) === 0xf0) {
        // ADTS header found
        // audioObjectType = profile + 1 (ADTS profile is 0-based, AOT is
        // 1-based)
        const profile = (data[offset + 2] & 0xc0) >>> 6;
        const audioObjectType = profile + 1; // AAC-LC = 2
        const samplingFreqIndex = (data[offset + 2] & 0x3c) >>> 2;
        const channelConfig =
          ((data[offset + 2] & 0x01) << 2) |
          ((data[offset + 3] & 0xc0) >>> 6);

        // Build 2-byte AudioSpecificConfig:
        // 5 bits audioObjectType + 4 bits samplingFrequencyIndex
        //   + 4 bits channelConfiguration + 3 bits padding
        const config = new Uint8Array(2);
        config[0] =
          (audioObjectType << 3) | ((samplingFreqIndex & 0x0e) >>> 1);
        config[1] =
          ((samplingFreqIndex & 0x01) << 7) | (channelConfig << 3);

        return config;
      }
      offset++;
    }
    return null;
  }

  /**
   * Build an HEVCDecoderConfigurationRecord from VPS, SPS, and PPS NALUs.
   * Ref: ISO 14496-15, section 8.3.3.1
   *
   * @param {!Uint8Array} vps  Full VPS NALU including NAL header
   * @param {!Uint8Array} sps  Full SPS NALU including NAL header
   * @param {!Uint8Array} pps  Full PPS NALU including NAL header
   * @return {!Uint8Array}
   * @private
   */
  buildHvcC_(vps, sps, pps) {
    // Minimal hvcC: 23-byte header + 3 arrays (VPS, SPS, PPS)
    // Each array: 3 bytes header + 2 bytes count + (2 bytes length + data)
    const vpsLen = vps.length;
    const spsLen = sps.length;
    const ppsLen = pps.length;

    // 23 bytes configHeader +
    // 3 nalu arrays × (3 bytes arrayHeader + 2 bytes count + 2 bytes length)
    const totalLen = 23 + (3 + 2 + 2 + vpsLen) + (3 + 2 + 2 + spsLen) +
      (3 + 2 + 2 + ppsLen);
    const data = new Uint8Array(totalLen);
    const view = shaka.util.BufferUtils.toDataView(data);

    // Parse minimal info from SPS NAL (after 2-byte NAL header)
    let generalProfileSpace = 0;
    let generalTierFlag = 0;
    let generalProfileIdc = 0;
    let generalProfileCompatibility = 0;
    let generalLevelIdc = 0;

    if (sps.length > 15) {
      generalProfileSpace = (sps[4] & 0xc0) >>> 6;
      generalTierFlag = (sps[4] & 0x20) >>> 5;
      generalProfileIdc = sps[4] & 0x1f;
      generalProfileCompatibility =
        (sps[5] << 24) | (sps[6] << 16) | (sps[7] << 8) | sps[8];
      generalLevelIdc = sps[15];
    }

    // configurationVersion
    data[0] = 1;
    // general_profile_space, general_tier_flag, general_profile_idc
    data[1] =
      (generalProfileSpace << 6) | (generalTierFlag << 5) | generalProfileIdc;
    // general_profile_compatibility_flags
    view.setUint32(2, generalProfileCompatibility);
    // general_constraint_indicator_flags (48 bits) - use from SPS bytes 9-14
    if (sps.length > 14) {
      data[6] = sps[9];
      data[7] = sps[10];
      data[8] = sps[11];
      data[9] = sps[12];
      data[10] = sps[13];
      data[11] = sps[14];
    }
    // general_level_idc
    data[12] = generalLevelIdc;
    // min_spatial_segmentation_idc
    view.setUint16(13, 0xf000);
    // parallelismType
    data[15] = 0xfc;
    // chromaFormat
    data[16] = 0xfc | 1;
    // bitDepthLumaMinus8
    data[17] = 0xf8;
    // bitDepthChromaMinus8
    data[18] = 0xf8;
    // avgFrameRate
    view.setUint16(19, 0);
    // constantFrameRate, numTemporalLayers, temporalIdNested,
    // lengthSizeMinusOne
    data[21] = 0x03; // lengthSizeMinusOne = 3 (4-byte length prefix)
    // numOfArrays
    data[22] = 3;

    let offset = 23;
    // Write NALU arrays: VPS(32), SPS(33), PPS(34)
    const naluArrays = [
      {type: 32, nalu: vps},
      {type: 33, nalu: sps},
      {type: 34, nalu: pps},
    ];
    for (const arr of naluArrays) {
      // array_completeness(1) + reserved(1) + nal_unit_type(6)
      data[offset++] = 0x80 | (arr.type & 0x3f);
      // numNalus
      view.setUint16(offset, 1);
      offset += 2;
      // naluLength
      view.setUint16(offset, arr.nalu.length);
      offset += 2;
      // naluData
      data.set(arr.nalu, offset);
      offset += arr.nalu.length;
    }

    return data;
  }

  /**
   * @param {!Uint8Array} data
   * @return {number}
   * @private
   */
  getAc3SamplingRate_(data) {
    let offset = 0;
    while (offset + 5 < data.length) {
      if (data[offset] === 0x0b && data[offset + 1] === 0x77) {
        const fscod = data[offset + 4] >> 6;
        const rates = [48000, 44100, 32000];
        return rates[fscod] || 48000;
      }
      offset++;
    }
    return 48000;
  }

  /**
   * @param {!Uint8Array} data
   * @return {number}
   * @private
   */
  getEac3SamplingRate_(data) {
    let offset = 0;
    while (offset + 5 < data.length) {
      if (data[offset] === 0x0b && data[offset + 1] === 0x77) {
        const reader = new shaka.util.ExpGolomb(data.subarray(offset + 2));
        reader.readBits(16); // styp, substreamid, frmsiz
        const fscod = reader.readBits(2);
        if (fscod === 3) {
          const fscod2 = reader.readBits(2);
          const rates = [24000, 22050, 16000];
          return rates[fscod2] || 48000;
        } else {
          const rates = [48000, 44100, 32000];
          return rates[fscod] || 48000;
        }
      }
      offset++;
    }
    return 48000;
  }

  /**
   * @param {!Uint8Array} data
   * @return {?Uint8Array}
   * @private
   */
  parseEAC3Header_(data) {
    let offset = 0;
    while (offset + 5 < data.length) {
      if (data[offset] === 0x0b && data[offset + 1] === 0x77) {
        const reader = new shaka.util.ExpGolomb(data.subarray(offset + 2));
        reader.readBits(2); // styp
        reader.readBits(3); // substreamid
        const frmsiz = (reader.readBits(11) + 1) << 1;
        const fscod = reader.readBits(2);
        let numblkscod = 3;
        if (fscod === 3) {
          reader.readBits(2); // fscod2
        } else {
          numblkscod = reader.readBits(2);
        }
        const acmod = reader.readBits(3);
        const lfeon = reader.readBits(1);
        const bsid = reader.readBits(5);

        const samplingFrequency =
          fscod === 3 ? 24000 : [48000, 44100, 32000][fscod];
        const numBlks = [1, 2, 3, 6][numblkscod];
        const dataRate = Math.floor(
            (frmsiz * samplingFrequency) / (numBlks * 16),
        );

        const config = new Uint8Array(5);
        config[0] = (dataRate & 0x1fe0) >> 5;
        config[1] = (dataRate & 0x001f) << 3;
        config[2] = (fscod << 6) | (bsid << 1);
        config[3] = (acmod << 1) | lfeon;
        config[4] = 0x00; // reserved
        return config;
      }
      offset++;
    }
    return null;
  }

  /**
   * @param {number} pid
   * @param {!Uint8Array} payload
   * @param {boolean} payloadStart
   * @private
   */
  handlePESSlice_(pid, payload, payloadStart) {
    if (payloadStart) {
      const slices = this.pesSlices_.get(pid);
      if (slices && slices.length) {
        // Retrieve stored random_access_indicator for this PID
        const rai = this.randomAccessFlags_.get(pid) || 0;
        this.emitPES_(
            pid,
            shaka.util.Uint8ArrayUtils.concat(...slices),
            true,
            rai,
        );
      }
      // Reset random_access_indicator for next PES
      this.randomAccessFlags_.delete(pid);
      this.pesSlices_.set(pid, [payload]);
    } else {
      const slices = this.pesSlices_.get(pid);
      if (slices) {
        slices.push(payload);
      }
    }
  }

  /**
   * @param {number} pid
   * @param {!Uint8Array} pesData
   * @param {boolean} payloadUnitStartIndicator
   * @param {number=} randomAccessIndicator
   * @private
   */
  emitPES_(pid, pesData, payloadUnitStartIndicator,
      randomAccessIndicator = 0) {
    const pes = this.parser_.parsePES(pesData);
    if (!pes || pes.pts === null || pes.dts === null) {
      return;
    }

    // Initialize baseDts_ from the FIRST PES packet (audio or video)
    if (this.baseDts_ === null) {
      this.baseDts_ = pes.dts;
      goog.asserts.assert(this.baseDts_ != null, 'baseDts_ must not be null');
    }

    goog.asserts.assert(this.baseDts_ != null, 'baseDts_ must be set');
    const normalizedPts = pes.pts - this.baseDts_;
    const normalizedDts = pes.dts - this.baseDts_;

    if (normalizedDts < 0) {
      // Skip samples before our base timestamp
      return;
    }

    if (pid === this.videoPid_) {
      const codecs = this.parser_.getCodecs();
      const isHevc = codecs.video === 'hvc';
      const videoNalus = this.parser_.parseNalus(pes, {nalu: null, state: 0});
      if (videoNalus.length > 0) {
        // Filter NALUs: only include VCL (slice) NALUs in the sample data.
        // SPS, PPS, AUD, SEI, etc. belong in the init segment (avcC/hvcC)
        // and should NOT be in the media segment's sample data.
        const vcl = [];
        let isKeyframe = false;
        for (const nalu of videoNalus) {
          if (isHevc) {
            // HEVC: VCL NAL types are 0-31
            if (nalu.type >= 32) {
              // Non-VCL (VPS=32, SPS=33, PPS=34, AUD=35, SEI=39, etc.)
              continue;
            }
            // HEVC keyframe types: IDR_W_RADL=19, IDR_N_LP=20, CRA_NUT=21,
            // BLA_W_LP=16, BLA_W_RADL=17, BLA_N_LP=18
            if (nalu.type >= 16 && nalu.type <= 21) {
              isKeyframe = true;
            }
          } else {
            // AVC: VCL NAL types are 1-5
            // Skip AUD (9), SPS (7), PPS (8), SEI (6), and others
            if (nalu.type === 9 || nalu.type === 7 || nalu.type === 8 ||
              nalu.type === 6) {
              continue;
            }
            // IDR=5
            if (nalu.type === 5) {
              isKeyframe = true;
            }
          }
          vcl.push(nalu);
        }

        if (vcl.length > 0) {
          const dataLength = vcl.reduce(
              (acc, n) => acc + 4 + n.fullData.length,
              0,
          );
          const data = shaka.util.BufferUtils.toUint8(
              new ArrayBuffer(dataLength),
          );
          let offset = 0;
          for (const nalu of vcl) {
            data[offset++] = (nalu.fullData.length >> 24) & 0xff;
            data[offset++] = (nalu.fullData.length >> 16) & 0xff;
            data[offset++] = (nalu.fullData.length >> 8) & 0xff;
            data[offset++] = nalu.fullData.length & 0xff;
            data.set(nalu.fullData, offset);
            offset += nalu.fullData.length;
          }

          // Open-GOP guard (Guide §3.1): Do NOT trust the
          // random_access_indicator from the TS adaptation field to
          // mark a frame as an MSE keyframe.  The TS RAI can be set
          // on non-IDR I-frames that reference earlier GOPs.  MSE
          // requires true IDR (NAL type 5 for H.264, types 16-21
          // for HEVC) so the sample_flags.isNonSync is accurate.
          // We only log a warning for diagnostic purposes.
          // Open-GOP guard: don't log per-GOP to save CPU.

          // Pre-keyframe skip (Guide §3.1): Drop all video frames
          // that arrive before the first IDR keyframe.  The browser's
          // decoder cannot decode P/B frames whose reference frames
          // are missing, so sending them only results in dropped
          // frames and visible stutter at startup.
          if (!this.firstVideoKeyframeEmitted_) {
            if (!isKeyframe) {
              return;
            }
            this.firstVideoKeyframeEmitted_ = true;
            // Reset DTS smoothing state to start fresh from the
            // first decodable frame.
            this.expectedNextVideoDts_ = normalizedDts;
            this.lastVideoDts_ = undefined;
            shaka.log.info(
                'TsDemuxer: First IDR keyframe found.',
                'Starting video emission at normalizedDts:',
                normalizedDts);
          }

          if (this.onPacket) {
            goog.asserts.assert(pes.dts != null, 'dts must be set');

            // Smooth out TS jitter if drift is small (<100ms)
            // (Guide §4.1): Use expected DTS from the previous
            // frame's end to eliminate timestamp translation gaps.
            if (this.expectedNextVideoDts_ === null) {
              this.expectedNextVideoDts_ = normalizedDts;
            }
            let dts = this.expectedNextVideoDts_;
            if (Math.abs(normalizedDts - dts) > 9000) {
              dts = normalizedDts;
            }

            // Compute duration from raw TS gap, but use smoothed DTS
            // for the output so that the remuxer's baseMediaDecodeTime
            // chain stays gap-free (Guide §4.2).
            // Use adaptive default: if we know the frame rate from
            // previous samples, use that; otherwise fall back to
            // 1800 (50fps at 90kHz) which is more common in TS/DVB
            // than 3003 (29.97fps).
            const defaultDuration = this.lastVideoFrameDuration_ || 1800;
            const duration = this.lastVideoDts_ !== undefined ?
              Math.max(1, normalizedDts - this.lastVideoDts_) :
              defaultDuration;
            this.lastVideoDts_ = normalizedDts;
            this.expectedNextVideoDts_ = dts + duration;
            // Track the last non-default duration for future defaults
            if (this.lastVideoDts_ !== undefined && duration > 1) {
              this.lastVideoFrameDuration_ = duration;
            }

            this.onPacket({
              trackNumber: pid,
              data,
              dts: dts,
              pts: dts + (pes.pts - pes.dts), // Preserve PTS-DTS offset
              duration: duration,
              isKeyframe,
            });
          }
        }
      }
    } else if (pid === this.audioPid_) {
      const codecs = this.parser_.getCodecs();
      if (codecs.audio === 'aac' || codecs.audio === 'aac-loas') {
        this.emitAacFrames_(pes, normalizedDts);
      } else if (codecs.audio === 'ac3' || codecs.audio === 'ec3') {
        this.emitAc3Frames_(pes, codecs.audio === 'ec3', normalizedDts);
      } else {
        goog.asserts.assert(pes.dts != null, 'dts must be set');
        this.remuxer_.addPacket({
          trackNumber: pid,
          data: pes.data,
          dts: /** @type {number} */ (normalizedDts),
          pts: /** @type {number} */ (normalizedPts),
          isKeyframe: true,
        });
      }
    }
  }

  /**
   * @param {shaka.extern.MPEG_PES} pes
   * @param {number} normalizedDts
   * @private
   */
  emitAacFrames_(pes, normalizedDts) {
    let offset = 0;
    const sampleRate =
      this.tracks_.get(/** @type {number} */(this.audioPid_))?.samplingRate ||
      44100;
    const frameDuration90k = (1024 * 90000) / sampleRate;

    // Smooth audio DTS jitter across PES packets (Guide §4):
    // Use expectedNextAudioDts_ when the drift from the raw TS
    // timestamp is small (< 1 audio frame).  This closes micro-gaps
    // and micro-overlaps that Chrome's MSE stall heuristics would
    // otherwise interpret as buffer holes.
    let dts;
    if (this.expectedNextAudioDts_ !== null &&
      Math.abs(normalizedDts - this.expectedNextAudioDts_) <
      frameDuration90k) {
      dts = this.expectedNextAudioDts_;
    } else {
      if (this.expectedNextAudioDts_ !== null) {
        // noop
      }
      dts = normalizedDts;
    }

    while (offset + 7 < pes.data.length) {
      if (pes.data[offset] === 0xff && (pes.data[offset + 1] & 0xf0) === 0xf0) {
        const frameLength =
          ((pes.data[offset + 3] & 0x03) << 11) |
          (pes.data[offset + 4] << 3) |
          ((pes.data[offset + 5] & 0xe0) >> 5);
        if (frameLength === 0 || offset + frameLength > pes.data.length) {
          break;
        }
        const hasCrc = !(pes.data[offset + 1] & 0x01);
        const headerSize = hasCrc ? 9 : 7;
        const frameData = pes.data.subarray(
            offset + headerSize,
            offset + frameLength,
        );

        if (this.onPacket) {
          goog.asserts.assert(dts != null, 'dts must be set');
          this.onPacket({
            trackNumber: /** @type {number} */ (this.audioPid_),
            data: frameData,
            dts: dts,
            pts: dts,
            duration: frameDuration90k,
            isKeyframe: true,
          });
        }
        offset += frameLength;
        dts += frameDuration90k;
      } else {
        offset++;
      }
    }
    this.expectedNextAudioDts_ = dts;
  }

  /**
   * @param {shaka.extern.MPEG_PES} pes
   * @param {boolean} isEac3
   * @param {number} normalizedDts
   * @private
   */
  emitAc3Frames_(pes, isEac3, normalizedDts) {
    let offset = 0;
    const sampleRate =
      this.tracks_.get(/** @type {number} */(this.audioPid_))?.samplingRate ||
      48000;
    const frameDuration90k = (1536 * 90000) / sampleRate;

    // Smooth audio DTS jitter across PES packets (Guide §4):
    // Same logic as emitAacFrames_ — prefer the expected DTS
    // when the TS clock drift is small.
    let dts;
    if (this.expectedNextAudioDts_ !== null &&
      Math.abs(normalizedDts - this.expectedNextAudioDts_) <
      frameDuration90k) {
      dts = this.expectedNextAudioDts_;
    } else {
      if (this.expectedNextAudioDts_ !== null) {
        // noop
      }
      dts = normalizedDts;
    }

    while (offset + 5 < pes.data.length) {
      if (pes.data[offset] === 0x0b && pes.data[offset + 1] === 0x77) {
        let frameSize = 0;
        if (!isEac3) {
          const fscod = pes.data[offset + 4] >> 6;
          const frmsizecod = pes.data[offset + 4] & 0x3f;
          const frameSizeTable = [
            [
              64, 64, 80, 80, 96, 96, 112, 112, 128, 128, 160, 160, 192, 192,
              224, 224, 256, 256, 320, 320, 384, 384, 448, 448, 512, 512, 640,
              640, 768, 768, 896, 896, 1024, 1024, 1152, 1152, 1280, 1280,
            ],
            [
              69, 70, 87, 88, 104, 105, 121, 122, 139, 140, 174, 175, 208, 209,
              243, 244, 278, 279, 348, 349, 417, 418, 487, 488, 557, 558, 696,
              697, 835, 836, 975, 976, 1114, 1115, 1253, 1254, 1393, 1394,
            ],
            [
              96, 96, 120, 120, 144, 144, 168, 168, 192, 192, 240, 240, 288,
              288, 336, 336, 384, 384, 480, 480, 576, 576, 672, 672, 768, 768,
              960, 960, 1152, 1152, 1344, 1344, 1536, 1536, 1728, 1728, 1920,
              1920,
            ],
          ];
          frameSize = frameSizeTable[fscod][frmsizecod] * 2;
        } else {
          frameSize =
            (((pes.data[offset + 2] & 0x07) << 8) |
              (pes.data[offset + 3] + 1)) <<
            1;
        }
        if (frameSize === 0 || offset + frameSize > pes.data.length) {
          break;
        }
        const frameData = pes.data.subarray(offset, offset + frameSize);

        if (this.onPacket) {
          goog.asserts.assert(dts != null, 'dts must be set');
          this.onPacket({
            trackNumber: /** @type {number} */ (this.audioPid_),
            data: frameData,
            dts: dts,
            pts: dts,
            duration: frameDuration90k,
            isKeyframe: true,
          });
        }
        offset += frameSize;
        dts += frameDuration90k;
      } else {
        offset++;
      }
    }
    this.expectedNextAudioDts_ = dts;
  }

  /**
   * @param {!Array<shaka.extern.VideoNalu>} nalus
   * @return {!Uint8Array}
   * @private
   */
  nalusToAVCC_(nalus) {
    let totalSize = 0;
    for (const nalu of nalus) {
      totalSize += 4 + nalu.fullData.length;
    }

    const out = new Uint8Array(totalSize);
    const view = shaka.util.BufferUtils.toDataView(out);
    let outOffset = 0;
    for (const nalu of nalus) {
      view.setUint32(outOffset, nalu.fullData.length);
      out.set(nalu.fullData, outOffset + 4);
      outOffset += 4 + nalu.fullData.length;
    }
    return out;
  }

  /** @override */
  flush() {
    this.buffer_ = new Uint8Array(0);
    for (const [pid, slices] of this.pesSlices_) {
      const uint8Slices = /** @type {!Array<!Uint8Array>} */ (slices);
      if (uint8Slices.length) {
        const rai =
          this.randomAccessFlags_.get(/** @type {number} */(pid)) || 0;
        this.emitPES_(
            /** @type {number} */(pid),
            shaka.util.Uint8ArrayUtils.concat(...uint8Slices),
            /* payloadUnitStartIndicator= */ true,
            rai,
        );
      }
    }
    this.pesSlices_.clear();
    this.randomAccessFlags_.clear();
  }

  /** @override */
  destroy() {
    this.buffer_ = new Uint8Array(0);
    this.pesSlices_.clear();
    this.tracks_.clear();
  }

  /** @override */
  getCuePoints() {
    return [];
  }
};
