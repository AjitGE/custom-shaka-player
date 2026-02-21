/*! @license
 * Shaka Player
 * Copyright 2016 Google LLC
 * SPDX-License-Identifier: Apache-2.0
 */

goog.provide('shaka.mkv.MkvParser');

goog.require('goog.asserts');
goog.require('shaka.log');
goog.require('shaka.media.ManifestParser');
goog.require('shaka.media.PresentationTimeline');
goog.require('shaka.media.SegmentIndex');
goog.require('shaka.media.SegmentReference');
goog.require('shaka.util.EbmlParser');
goog.require('shaka.util.ManifestParserUtils');


/**
 * MKV manifest parser for standalone MKV files.
 * Creates a synthetic manifest from an MKV file.
 *
 * @implements {shaka.extern.ManifestParser}
 * @export
 */
shaka.mkv.MkvParser = class {
  /** Creates an MKV Parser object. */
  constructor() {
    /** @private {?shaka.extern.ManifestParser.PlayerInterface} */
    this.playerInterface_ = null;

    /** @private {?shaka.extern.ManifestConfiguration} */
    this.config_ = null;

    /** @private {string} */
    this.mkvUri_ = '';

    /** @private {?shaka.extern.Manifest} */
    this.manifest_ = null;
  }

  /**
   * @param {shaka.extern.ManifestConfiguration} config
   * @param {(function():boolean)=} isPreloadFn
   * @override
   * @exportInterface
   */
  configure(config, isPreloadFn) {
    this.config_ = config;
  }

  /**
   * @override
   * @exportInterface
   */
  async start(uri, playerInterface) {
    shaka.log.info('MkvParser starting (chunked streaming) for:', uri);
    goog.asserts.assert(this.config_, 'Must call configure() before start()!');
    this.playerInterface_ = playerInterface;
    this.mkvUri_ = uri;
    await Promise.resolve();

    // Chunked streaming approach:
    // - NO pre-fetch at all (no HEAD, no Range:0-512)
    // - Create many small ~3MB segment references
    // - Each segment fetches a byte range, transmuxes, and plays immediately
    // - File size will be discovered from Content-Range on first segment fetch

    // Create manifest with chunked segments
    this.manifest_ = this.createChunkedManifest_(uri);
    return this.manifest_;
  }

  /**
   * Parse MKV header to extract duration and codec information.
   * @param {!Uint8Array} data
   * @return {{duration: number, videoCodec: string, audioCodec: string,
   *           width: number, height: number, sampleRate: number,
   *           channelCount: number}}
   * @private
   */
  parseMkvHeader_(data) {
    const EbmlParser = shaka.util.EbmlParser;
    const parser = new EbmlParser(data);

    let duration = 0;
    let timecodeScale = 1000000; // Default: 1ms
    let videoCodec = '';
    let audioCodec = '';
    let width = 0;
    let height = 0;
    let sampleRate = 0;
    let channelCount = 2;

    // EBML Element IDs
    const EBML_ID = 0x1a45dfa3;
    const SEGMENT_ID = 0x18538067;
    const INFO_ID = 0x1549a966;
    const TRACKS_ID = 0x1654ae6b;
    const TRACK_ENTRY_ID = 0xae;
    const TRACK_TYPE_ID = 0x83;
    const CODEC_ID = 0x86;
    const VIDEO_ID = 0xe0;
    const AUDIO_ID = 0xe1;
    const PIXEL_WIDTH_ID = 0xb0;
    const PIXEL_HEIGHT_ID = 0xba;
    const SAMPLING_FREQUENCY_ID = 0xb5;
    const CHANNELS_ID = 0x9f;
    const DURATION_ID = 0x4489;
    const TIMECODE_SCALE_ID = 0x2ad7b1;

    try {
      // Skip EBML header
      const ebmlElement = parser.parseElement();
      if (ebmlElement.id != EBML_ID) {
        shaka.log.warning('Not a valid EBML file');
        return {duration: 0, videoCodec: 'avc1.42E01E', audioCodec: 'mp4a.40.2',
          width: 1920, height: 1080, sampleRate: 48000, channelCount: 2};
      }

      // Parse Segment
      const segmentElement = parser.parseElement();
      if (segmentElement.id != SEGMENT_ID) {
        shaka.log.warning('Missing Segment element');
        return {duration: 0, videoCodec: 'avc1.42E01E', audioCodec: 'mp4a.40.2',
          width: 1920, height: 1080, sampleRate: 48000, channelCount: 2};
      }

      const segmentParser = segmentElement.createParser();
      while (segmentParser.hasMoreData()) {
        const element = segmentParser.parseElement();

        if (element.id == INFO_ID) {
          // Parse Info for duration and timecode scale
          const infoParser = element.createParser();
          while (infoParser.hasMoreData()) {
            const infoElem = infoParser.parseElement();
            if (infoElem.id == TIMECODE_SCALE_ID) {
              timecodeScale = infoElem.getUint();
            } else if (infoElem.id == DURATION_ID) {
              duration = infoElem.getFloat();
            }
          }
        } else if (element.id == TRACKS_ID) {
          // Parse Tracks for codec info
          const tracksParser = element.createParser();
          while (tracksParser.hasMoreData()) {
            const trackEntry = tracksParser.parseElement();
            if (trackEntry.id == TRACK_ENTRY_ID) {
              let trackType = 0;
              let codecId = '';
              let trackWidth = 0;
              let trackHeight = 0;
              let trackSampleRate = 0;
              let trackChannels = 2;

              const trackParser = trackEntry.createParser();
              while (trackParser.hasMoreData()) {
                const trackElem = trackParser.parseElement();
                if (trackElem.id == TRACK_TYPE_ID) {
                  trackType = trackElem.getUint();
                } else if (trackElem.id == CODEC_ID) {
                  codecId = trackElem.getString();
                } else if (trackElem.id == VIDEO_ID) {
                  const videoParser = trackElem.createParser();
                  while (videoParser.hasMoreData()) {
                    const videoElem = videoParser.parseElement();
                    if (videoElem.id == PIXEL_WIDTH_ID) {
                      trackWidth = videoElem.getUint();
                    } else if (videoElem.id == PIXEL_HEIGHT_ID) {
                      trackHeight = videoElem.getUint();
                    }
                  }
                } else if (trackElem.id == AUDIO_ID) {
                  const audioParser = trackElem.createParser();
                  while (audioParser.hasMoreData()) {
                    const audioElem = audioParser.parseElement();
                    if (audioElem.id == SAMPLING_FREQUENCY_ID) {
                      trackSampleRate = audioElem.getFloat();
                    } else if (audioElem.id == CHANNELS_ID) {
                      trackChannels = audioElem.getUint();
                    }
                  }
                }
              }

              // Track type 1 = video, 2 = audio
              if (trackType == 1) {
                videoCodec = this.convertCodecId_(codecId);
                width = trackWidth || 1920;
                height = trackHeight || 1080;
              } else if (trackType == 2) {
                audioCodec = this.convertCodecId_(codecId);
                sampleRate = trackSampleRate || 48000;
                channelCount = trackChannels;
              }
            }
          }
          // We have enough info, stop parsing
          break;
        }
      }
    } catch (e) {
      shaka.log.warning('Error parsing MKV header:', e);
    }

    // Convert duration from timecode scale to seconds
    if (duration > 0 && timecodeScale > 0) {
      duration = (duration * timecodeScale) / 1000000000;
    }

    shaka.log.info('MkvParser extracted metadata:', {
      duration, videoCodec, audioCodec, width, height, sampleRate,
      channelCount,
    });

    return {
      duration: duration || 0,
      videoCodec: videoCodec || 'avc1.42E01E',
      audioCodec: audioCodec || '', // Empty if not found
      width: width || 1920,
      height: height || 1080,
      sampleRate: sampleRate || 48000,
      channelCount: channelCount || 2,
    };
  }

  /**
   * Convert MKV codec ID to web codec string.
   * @param {string} codecId
   * @return {string}
   * @private
   */
  convertCodecId_(codecId) {
    if (!codecId) {
      return '';
    }
    const id = codecId.trim().toUpperCase();
    switch (id) {
      case 'V_MPEG4/ISO/AVC':
        return 'avc1.42E01E';
      case 'V_MPEGH/ISO/HEVC':
        return 'hvc1.1.6.L93.90';
      case 'V_VP8':
        return 'vp8';
      case 'V_VP9':
        return 'vp09.00.10.08';
      case 'A_AAC':
      case 'A_AAC/MPEG4/LC':
      case 'A_AAC/MPEG2/LC':
        return 'mp4a.40.2';
      case 'A_AC3':
        return 'ac-3';
      case 'A_EAC3':
        return 'ec-3';
      case 'A_OPUS':
        return 'opus';
      case 'A_VORBIS':
        return 'vorbis';
      default:
        shaka.log.info('Unknown MKV codec ID:', codecId);
        return '';
    }
  }

  /**
   * Create a manifest with a single segment for progressive download.
   * For servers that don't support Range requests - downloads file as a stream
   * and transmuxes/plays progressively as data arrives.
   *
   * @param {string} uri
   * @return {shaka.extern.Manifest}
   * @private
   */
  createChunkedManifest_(uri) {
    const ContentType = shaka.util.ManifestParserUtils.ContentType;

    // Default codecs - transmuxer handles actual format
    const videoCodecStr = 'avc1.42E01E';

    // Use a large placeholder duration - will be refined during playback
    // Estimate ~2 hours for typical movie files
    const placeholderDuration = 7200; // 2 hours

    shaka.log.info('MkvParser: Creating single-segment manifest (no Range)', {
      uri,
      placeholderDuration: placeholderDuration + 's',
    });

    // Create presentation timeline
    const timeline = new shaka.media.PresentationTimeline(0, 0);
    timeline.setDuration(placeholderDuration);
    timeline.setStatic(true);

    // Create a SINGLE segment reference covering the entire file
    // startByte=0, endByte=null means no Range header - full file download
    // The transmuxer will process data as it streams in
    const videoRef = new shaka.media.SegmentReference(
        0, // startTime
        placeholderDuration, // endTime
        () => [uri],
        0, // startByte
        null, // endByte = null means no Range header, download entire file
        null, 0, 0, Infinity);

    const videoSegmentRefs = [videoRef];

    // Create video stream
    /** @type {shaka.extern.Stream} */
    const videoStream = {
      id: 1,
      originalId: 'video',
      groupId: null,
      createSegmentIndex: () => Promise.resolve(),
      closeSegmentIndex: () => {
        if (videoStream.segmentIndex) {
          videoStream.segmentIndex.release();
          videoStream.segmentIndex = null;
        }
      },
      segmentIndex: new shaka.media.SegmentIndex(videoSegmentRefs),
      mimeType: 'video/x-matroska',
      codecs: videoCodecStr,
      frameRate: 24,
      pixelAspectRatio: '1:1',
      bandwidth: 5000000,
      width: 1920,
      height: 1080,
      kind: undefined,
      encrypted: false,
      keyIds: new Set(),
      drmInfos: [],
      language: 'und',
      originalLanguage: null,
      label: null,
      type: ContentType.VIDEO,
      primary: true,
      trickModeVideo: null,
      emsgSchemeIdUris: null,
      roles: [],
      forced: false,
      channelsCount: null,
      audioSamplingRate: null,
      spatialAudio: false,
      closedCaptions: new Map(),
      accessibilityPurpose: null,
      external: false,
      fastSwitching: false,
      fullMimeTypes: new Set(['video/x-matroska']),
      isAudioMuxedInVideo: false, // Video only for now - testing
      baseOriginalId: null,
      colorGamut: undefined,
      videoLayout: undefined,
      hdr: undefined,
      supplementalCodecs: '',
      dependencyStream: null,
    };

    // Create variant - video only (audio is muxed inside)
    // No separate audio stream = no duplicate fetch!
    const variants = [{
      id: 1,
      language: 'und',
      disabledUntilTime: 0,
      primary: true,
      audio: null, // Audio extracted from video stream by transmuxer
      video: videoStream,
      bandwidth: videoStream.bandwidth,
      allowedByApplication: true,
      allowedByKeySystem: true,
      decodingInfos: [],
    }];

    return {
      presentationTimeline: timeline,
      variants: variants,
      textStreams: [],
      imageStreams: [],
      chapterStreams: [],
      offlineSessionIds: [],
      sequenceMode: true, // Important: treat samples as sequential
      ignoreManifestTimestampsInSegmentsMode: false,
      type: 'VOD',
      serviceDescription: null,
      nextUrl: null,
      periodCount: 1,
      gapCount: 0,
      isLowLatency: true, // Enable progressive streaming for large files
      startTime: null,
    };
  }

  /**
   * Create a stream-first manifest with a single segment.
   * No metadata pre-fetch - duration and codecs will be discovered during
   * transmuxing.
   *
   * @param {string} uri
   * @param {?number} totalFileSize
   * @return {shaka.extern.Manifest}
   * @private
   */
  createStreamFirstManifest_(uri, totalFileSize) {
    const ContentType = shaka.util.ManifestParserUtils.ContentType;

    // Use default codecs - the transmuxer will handle whatever is actually
    // in the file
    const videoCodecStr = 'avc1.42E01E';
    const audioCodecStr = 'mp4a.40.2';

    // Use a placeholder duration - Shaka will treat this as a very long VOD
    // The actual duration will be discovered as we stream and can be updated
    // via timeline.setDuration() if needed
    const placeholderDuration = 3600; // 1 hour placeholder

    shaka.log.info('createStreamFirstManifest_:', {
      uri, totalFileSize, placeholderDuration,
    });

    // Create presentation timeline with placeholder duration
    const timeline = new shaka.media.PresentationTimeline(0, 0);
    timeline.setDuration(placeholderDuration);
    timeline.setStatic(true);

    // Create a SINGLE segment reference covering the entire file
    // This means one fetch from byte 0 to end, streaming progressively
    const videoRef = new shaka.media.SegmentReference(
        0, // startTime
        placeholderDuration, // endTime (placeholder)
        () => [uri],
        0, // startByte
        totalFileSize ? totalFileSize - 1 : null, // endByte (null = to end)
        null, 0, 0, Infinity);

    const audioRef = new shaka.media.SegmentReference(
        0, // startTime
        placeholderDuration, // endTime (placeholder)
        () => [uri],
        0, // startByte
        totalFileSize ? totalFileSize - 1 : null, // endByte (null = to end)
        null, 0, 0, Infinity);

    // Create video stream with defaults
    /** @type {shaka.extern.Stream} */
    const videoStream = {
      id: 1,
      originalId: 'video',
      groupId: null,
      createSegmentIndex: () => Promise.resolve(),
      closeSegmentIndex: () => {
        if (videoStream.segmentIndex) {
          videoStream.segmentIndex.release();
          videoStream.segmentIndex = null;
        }
      },
      segmentIndex: new shaka.media.SegmentIndex([videoRef]),
      mimeType: 'video/x-matroska',
      codecs: videoCodecStr,
      frameRate: 24,
      pixelAspectRatio: '1:1',
      bandwidth: 5000000,
      width: 1920,
      height: 1080,
      kind: undefined,
      encrypted: false,
      keyIds: new Set(),
      drmInfos: [],
      language: 'und',
      originalLanguage: null,
      label: null,
      type: ContentType.VIDEO,
      primary: true,
      trickModeVideo: null,
      emsgSchemeIdUris: null,
      roles: [],
      forced: false,
      channelsCount: null,
      audioSamplingRate: null,
      spatialAudio: false,
      closedCaptions: new Map(),
      accessibilityPurpose: null,
      external: false,
      fastSwitching: false,
      fullMimeTypes: new Set(['video/x-matroska']),
      isAudioMuxedInVideo: false,
      baseOriginalId: null,
      colorGamut: undefined,
      videoLayout: undefined,
      hdr: undefined,
      supplementalCodecs: '',
      dependencyStream: null,
    };

    // Create audio stream with defaults
    /** @type {shaka.extern.Stream} */
    const audioStream = {
      id: 2,
      originalId: 'audio',
      groupId: null,
      createSegmentIndex: () => Promise.resolve(),
      closeSegmentIndex: () => {
        if (audioStream.segmentIndex) {
          audioStream.segmentIndex.release();
          audioStream.segmentIndex = null;
        }
      },
      segmentIndex: new shaka.media.SegmentIndex([audioRef]),
      mimeType: 'audio/x-matroska',
      codecs: audioCodecStr,
      frameRate: undefined,
      pixelAspectRatio: undefined,
      bandwidth: 128000,
      width: undefined,
      height: undefined,
      kind: undefined,
      encrypted: false,
      keyIds: new Set(),
      drmInfos: [],
      language: 'und',
      originalLanguage: null,
      label: null,
      type: ContentType.AUDIO,
      primary: true,
      trickModeVideo: null,
      emsgSchemeIdUris: null,
      roles: [],
      forced: false,
      channelsCount: 2,
      audioSamplingRate: 48000,
      spatialAudio: false,
      closedCaptions: new Map(),
      accessibilityPurpose: null,
      external: false,
      fastSwitching: false,
      fullMimeTypes: new Set(['audio/x-matroska']),
      isAudioMuxedInVideo: false,
      baseOriginalId: null,
      colorGamut: undefined,
      videoLayout: undefined,
      hdr: undefined,
      supplementalCodecs: '',
      dependencyStream: null,
    };

    // Create variant with both audio and video
    const variants = [{
      id: 1,
      language: 'und',
      disabledUntilTime: 0,
      primary: true,
      audio: audioStream,
      video: videoStream,
      bandwidth: videoStream.bandwidth + audioStream.bandwidth,
      allowedByApplication: true,
      allowedByKeySystem: true,
      decodingInfos: [],
    }];

    return {
      presentationTimeline: timeline,
      variants: variants,
      textStreams: [],
      imageStreams: [],
      chapterStreams: [],
      offlineSessionIds: [],
      sequenceMode: true, // Important: treat samples as sequential
      ignoreManifestTimestampsInSegmentsMode: false,
      type: 'VOD',
      serviceDescription: null,
      nextUrl: null,
      periodCount: 1,
      gapCount: 0,
      isLowLatency: false,
      startTime: null,
    };
  }

  /**
   * Create a manifest from the parsed MKV data.
   * @param {string} uri
   * @param {number} duration
   * @param {string} videoCodec
   * @param {string} audioCodec
   * @param {number} width
   * @param {number} height
   * @param {number} sampleRate
   * @param {number} channelCount
   * @param {?number} totalFileSize
   * @return {shaka.extern.Manifest}
   * @private
   */
  createManifest_(uri, duration, videoCodec, audioCodec, width, height,
      sampleRate, channelCount, totalFileSize) {
    const ContentType = shaka.util.ManifestParserUtils.ContentType;
    const videoCodecStr = videoCodec || 'avc1.42E01E';
    const audioCodecStr = audioCodec;

    shaka.log.info('createManifest_', {
      uri, duration, videoCodecStr, audioCodecStr,
    });

    // Create presentation timeline
    const timeline = new shaka.media.PresentationTimeline(0, 0);
    timeline.setDuration(duration);
    timeline.setStatic(true);

    const videoSegmentRefs = [];
    const audioSegmentRefs = [];

    // For streaming large files, create multiple segment references
    // Each segment covers ~10 seconds of video
    const segmentDuration = 10; // seconds
    const numSegments = Math.ceil(duration / segmentDuration);

    // Estimate bytes per second for byte-range calculation
    // If we don't have file size, we can't do byte ranges
    const bytesPerSecond = totalFileSize ? totalFileSize / duration : 0;

    shaka.log.info('MkvParser: Creating', numSegments, 'segments for',
        duration, 'seconds, bytesPerSecond:', bytesPerSecond);

    for (let i = 0; i < numSegments; i++) {
      const startTime = i * segmentDuration;
      const endTime = Math.min((i + 1) * segmentDuration, duration);

      // Calculate byte range for this segment
      let startByte = 0;
      let endByte = null;
      if (totalFileSize && bytesPerSecond > 0) {
        // Estimate byte positions based on time
        // Add 20% overlap to ensure we don't miss cluster boundaries
        const estimatedStart = Math.floor(startTime * bytesPerSecond);
        const estimatedEnd = Math.ceil(endTime * bytesPerSecond * 1.2);
        startByte = i === 0 ? 0 : estimatedStart;
        endByte = Math.min(estimatedEnd, totalFileSize - 1);
        // For the last segment, always go to end of file
        if (i === numSegments - 1) {
          endByte = totalFileSize - 1;
        }
      } else {
        // Fallback: If no file size, only first segment covers everything
        if (i > 0) {
          break;
        }
        startByte = 0;
        endByte = null;
      }

      const videoRef = new shaka.media.SegmentReference(
          startTime, endTime,
          () => [uri],
          startByte, endByte,
          null, 0, 0, Infinity);
      videoSegmentRefs.push(videoRef);

      if (audioCodecStr) {
        const audioRef = new shaka.media.SegmentReference(
            startTime, endTime,
            () => [uri],
            startByte, endByte,
            null, 0, 0, Infinity);
        audioSegmentRefs.push(audioRef);
      }
    }

    // Create video stream
    /** @type {shaka.extern.Stream} */
    const videoStream = {
      id: 1,
      originalId: 'video',
      groupId: null,
      createSegmentIndex: () => Promise.resolve(),
      closeSegmentIndex: () => {
        if (videoStream.segmentIndex) {
          videoStream.segmentIndex.release();
          videoStream.segmentIndex = null;
        }
      },
      segmentIndex: new shaka.media.SegmentIndex(videoSegmentRefs),
      mimeType: 'video/x-matroska',
      codecs: videoCodecStr,
      frameRate: 24,
      pixelAspectRatio: '1:1',
      bandwidth: 5000000,
      width: width || 1920,
      height: height || 1080,
      kind: undefined,
      encrypted: false,
      keyIds: new Set(),
      drmInfos: [],
      language: 'und',
      originalLanguage: null,
      label: null,
      type: ContentType.VIDEO,
      primary: true,
      trickModeVideo: null,
      emsgSchemeIdUris: null,
      roles: [],
      forced: false,
      channelsCount: null,
      audioSamplingRate: null,
      spatialAudio: false,
      closedCaptions: new Map(),
      accessibilityPurpose: null,
      external: false,
      fastSwitching: false,
      fullMimeTypes: new Set(['video/x-matroska']),
      isAudioMuxedInVideo: false,
      baseOriginalId: null,
      colorGamut: undefined,
      videoLayout: undefined,
      hdr: undefined,
      supplementalCodecs: '',
      dependencyStream: null,
    };

    const variants = [];

    if (audioCodecStr) {
      // Create audio stream
      /** @type {shaka.extern.Stream} */
      const audioStream = {
        id: 2,
        originalId: 'audio',
        groupId: null,
        createSegmentIndex: () => Promise.resolve(),
        closeSegmentIndex: () => {
          if (audioStream.segmentIndex) {
            audioStream.segmentIndex.release();
            audioStream.segmentIndex = null;
          }
        },
        segmentIndex: new shaka.media.SegmentIndex(audioSegmentRefs),
        mimeType: 'audio/x-matroska',
        codecs: audioCodecStr,
        frameRate: undefined,
        pixelAspectRatio: undefined,
        bandwidth: 128000,
        width: undefined,
        height: undefined,
        kind: undefined,
        encrypted: false,
        keyIds: new Set(),
        drmInfos: [],
        language: 'und',
        originalLanguage: null,
        label: null,
        type: ContentType.AUDIO,
        primary: true,
        trickModeVideo: null,
        emsgSchemeIdUris: null,
        roles: [],
        forced: false,
        channelsCount: channelCount,
        audioSamplingRate: sampleRate,
        spatialAudio: false,
        closedCaptions: new Map(),
        accessibilityPurpose: null,
        external: false,
        fastSwitching: false,
        fullMimeTypes: new Set(['audio/x-matroska']),
        isAudioMuxedInVideo: false,
        baseOriginalId: null,
        colorGamut: undefined,
        videoLayout: undefined,
        hdr: undefined,
        supplementalCodecs: '',
        dependencyStream: null,
      };

      variants.push({
        id: 1,
        language: 'und',
        disabledUntilTime: 0,
        primary: true,
        audio: audioStream,
        video: videoStream,
        bandwidth: videoStream.bandwidth + (audioStream.bandwidth || 0),
        allowedByApplication: true,
        allowedByKeySystem: true,
        decodingInfos: [],
      });
    } else {
      variants.push({
        id: 1,
        language: 'und',
        disabledUntilTime: 0,
        primary: true,
        audio: null,
        video: videoStream,
        bandwidth: videoStream.bandwidth,
        allowedByApplication: true,
        allowedByKeySystem: true,
        decodingInfos: [],
      });
    }

    return {
      presentationTimeline: timeline,
      variants: variants,
      textStreams: [],
      imageStreams: [],
      chapterStreams: [],
      offlineSessionIds: [],
      sequenceMode: false,
      ignoreManifestTimestampsInSegmentsMode: false,
      type: 'VOD',
      serviceDescription: null,
      nextUrl: null,
      periodCount: 1,
      gapCount: 0,
      isLowLatency: false,
      startTime: null,
    };
  }

  /**
   * @override
   * @exportInterface
   */
  stop() {
    this.playerInterface_ = null;
    this.config_ = null;
    this.manifest_ = null;
    return Promise.resolve();
  }

  /**
   * @override
   * @exportInterface
   */
  async update() {
    // MKV files are static, no updates needed.
  }

  /**
   * @override
   * @exportInterface
   */
  onExpirationUpdated(sessionId, expiration) {
    // No-op
  }

  /**
   * @override
   * @exportInterface
   */
  onInitialVariantChosen(variant) {
    // No-op
  }

  /**
   * @override
   * @exportInterface
   */
  banLocation(uri) {
    // No-op
  }

  /**
   * @override
   * @exportInterface
   */
  setMediaElement(mediaElement) {
    // No-op
  }
};


// Register the parser for MKV MIME type - video only
// Audio is muxed inside video stream, no separate audio registration
shaka.media.ManifestParser.registerParserByMime(
    'video/x-matroska',
    () => new shaka.mkv.MkvParser());
