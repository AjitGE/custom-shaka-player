/*! @license
 * Shaka Player
 * Copyright 2016 Google LLC
 * SPDX-License-Identifier: Apache-2.0
 */

goog.provide('shaka.transmuxer.MkvTransmuxer');

goog.require('shaka.log');
goog.require('shaka.util.EbmlParser');
goog.require('shaka.media.Capabilities');
goog.require('shaka.transmuxer.Ec3');
goog.require('shaka.transmuxer.TransmuxerEngine');
goog.require('shaka.util.BufferUtils');
goog.require('shaka.util.ManifestParserUtils');
goog.require('shaka.util.MimeUtils');
goog.require('shaka.util.Mp4Generator');
goog.require('shaka.util.StringUtils');

goog.requireType('shaka.util.EbmlElement');


/**
 * @implements {shaka.extern.Transmuxer}
 * @export
 */
shaka.transmuxer.MkvTransmuxer = class {
  /**
   * @param {string} mimeType
   */
  constructor(mimeType) {
    /** @private {string} */
    this.originalMimeType_ = mimeType;

    /** @private {number} */
    this.frameIndex_ = 0;

    /** @private {!Map<string, !Uint8Array>} */
    this.initSegments_ = new Map();

    /** @private {?Uint8Array} */
    this.lastInitSegment_ = null;

    /** @private {!Map<number, shaka.transmuxer.MkvTransmuxer.Track>} */
    this.tracks_ = new Map();

    /** @private {number} */
    this.timecodeScale_ = 1000000;
  }


  /**
   * @override
   * @export
   */
  destroy() {
    this.initSegments_.clear();
    this.tracks_.clear();
  }


  /**
   * @param {string} mimeType
   * @param {string=} contentType
   * @param {Object=} config
   * @return {boolean}
   * @override
   * @export
   */
  isSupported(mimeType, contentType, config) {
    if (config && config['enableMkvTransmuxing'] === false) {
      return false;
    }

    const Capabilities = shaka.media.Capabilities;

    if (!this.isMkvContainer_(mimeType)) {
      return false;
    }

    const ContentType = shaka.util.ManifestParserUtils.ContentType;
    const audioMime = 'audio/mp4; codecs="mp4a.40.2"';
    const videoMime = 'video/mp4; codecs="avc1.42E01E"';

    if (contentType == ContentType.AUDIO) {
      return Capabilities.isTypeSupported(audioMime);
    }
    if (contentType == ContentType.VIDEO) {
      return Capabilities.isTypeSupported(videoMime);
    }

    const isSupported = Capabilities.isTypeSupported(audioMime) ||
        Capabilities.isTypeSupported(videoMime);

    shaka.log.info('MkvTransmuxer.isSupported:', {
      mimeType, contentType, isSupported,
    });

    return isSupported;
  }


  /**
   * @param {string} mimeType
   * @return {boolean}
   * @private
   */
  isMkvContainer_(mimeType) {
    const type = mimeType.toLowerCase().split(';')[0];
    return type == 'video/x-matroska' || type == 'audio/x-matroska' ||
        type == 'video/webm' || type == 'audio/webm';
  }


  /**
   * @override
   * @export
   */
  convertCodecs(contentType, mimeType) {
    if (this.isMkvContainer_(mimeType)) {
      const ContentType = shaka.util.ManifestParserUtils.ContentType;
      // Extract basic codecs without duplicated "codecs=" if present
      let codecStr = shaka.util.MimeUtils.getCodecs(mimeType);

      // If the input was already duplicated, MimeUtils.getCodecs might be
      // messy. e.g. "avc1.42E01E\"; codecs=\"avc1.42E01E"
      // Clean it up.
      codecStr = codecStr.split(';')[0].replace(/"/g, '').trim();

      const converted = codecStr.split(',').map((codec) => {
        codec = codec.trim().toLowerCase();
        if (codec.includes('avc') || codec.includes('h264')) {
          // Use a more standard AVC High Profile string for compatibility
          return 'avc1.640028';
        }
        if (codec.includes('hev') || codec.includes('hvc') ||
            codec.includes('h265')) {
          return 'hvc1.1.6.L93.90';
        }
        if (codec.includes('aac')) {
          return 'mp4a.40.2';
        }
        if (codec.includes('ac-3') || codec.includes('ac3')) {
          return 'ac-3';
        }
        if (codec.includes('ec-3') || codec.includes('ec3') ||
            codec.includes('eac3')) {
          return 'ec-3';
        }
        if (codec.includes('opus')) {
          return 'opus';
        }
        return codec;
      }).filter((c) => !!c).join(',');

      const resultType = contentType == ContentType.AUDIO ?
          'audio/mp4' : 'video/mp4';
      const finalResult = resultType + '; codecs="' +
          (converted || (contentType == ContentType.AUDIO ?
              'mp4a.40.2' : 'avc1.640028')) + '"';

      shaka.log.info('MkvTransmuxer.convertCodecs result:', finalResult);
      return finalResult;
    }
    return mimeType;
  }


  /**
   * @override
   * @export
   */
  getOriginalMimeType() {
    return this.originalMimeType_;
  }


  /**
   * @override
   * @export
   */
  transmux(data, stream, reference, duration, contentType) {
    const MkvTransmuxer = shaka.transmuxer.MkvTransmuxer;
    const uint8ArrayData = shaka.util.BufferUtils.toUint8(data);
    shaka.log.info('MkvTransmuxer.transmux: Processing', uint8ArrayData.length,
        'bytes for', contentType, 'startTime:', reference.startTime);

    /** @type {!Array<!shaka.util.Mp4Generator.Mp4Sample>} */
    const samples = [];

    let videoConfig = new Uint8Array([]);
    let audioConfig = new Uint8Array([]);
    let codec = '';

    // Try to parse as normal EBML structure first
    let parsedAsEbml = false;
    try {
      const parser = new shaka.util.EbmlParser(uint8ArrayData);
      while (parser.hasMoreData()) {
        const elem = parser.parseElement();
        if (elem.id == MkvTransmuxer.ID_EBML ||
            elem.id == MkvTransmuxer.ID_SEGMENT) {
          parsedAsEbml = true;
          if (elem.id == MkvTransmuxer.ID_SEGMENT) {
            this.parseSegment_(elem, samples, contentType);
          }
        } else if (elem.id == MkvTransmuxer.ID_CLUSTER) {
          // Direct cluster in data
          parsedAsEbml = true;
          this.parseCluster_(elem, samples, contentType);
        }
      }
    } catch (e) {
      // EBML parsing failed, try scanning for clusters
      shaka.log.debug('MkvTransmuxer: EBML parsing failed, scanning for',
          'clusters. Error:', e.message);
    }

    // If EBML parsing didn't find anything, scan for Cluster starts
    if (!parsedAsEbml || samples.length === 0) {
      shaka.log.debug('MkvTransmuxer: Scanning for cluster boundaries...');
      this.scanForClusters_(uint8ArrayData, samples, contentType);
    }

    if (samples.length == 0) {
      shaka.log.warning('MkvTransmuxer: No samples from', contentType);
      return Promise.resolve({data: new Uint8Array([]), init: null});
    }

    const keyframeCount = samples.filter((s) => s.flags.isNonSync == 0).length;
    shaka.log.info('MkvTransmuxer: Extracted', samples.length, 'samples (',
        keyframeCount, 'keyframes) for', contentType);
    if (samples.length > 0) {
      shaka.log.info('MkvTransmuxer: First sample PTS:', samples[0]['pts'],
          'isKeyframe:', samples[0]['flags']['isNonSync'] == 0);
    }

    // Normalize PTS to start from 0 (relative to first sample)
    let originalBasePts = 0;
    if (samples.length > 0) {
      originalBasePts = samples[0]['pts'];
      // Normalize PTS to start from 0 for this segment
      for (const sample of samples) {
        sample['pts'] -= originalBasePts;
      }
    }

    // Determine timescale (need it for scaling PTS)
    const timescale = contentType == 'video' ? 90000 : 1000;

    // Calculate sample durations (before scaling)
    for (let i = 0; i < samples.length - 1; i++) {
      samples[i]['duration'] = samples[i+1]['pts'] - samples[i]['pts'];
    }
    if (samples.length > 0) {
      // Last sample duration placeholder or extrapolate
      const lastDuration = samples.length > 1 ?
          samples[samples.length - 2]['duration'] : 33;
      samples[samples.length - 1]['duration'] = lastDuration;
    }

    // Scale PTS and duration from milliseconds to timescale
    for (const sample of samples) {
      sample['pts'] = Math.round(sample['pts'] * (timescale / 1000));
      sample['duration'] = Math.round(sample['duration'] * (timescale / 1000));
    }

    // Debug logging
    if (samples.length > 0) {
      shaka.log.info('MkvTransmuxer: Sample timing (scaled) -',
          'first PTS:', samples[0]['pts'],
          'first duration:', samples[0]['duration'],
          'last PTS:', samples[samples.length - 1]['pts'],
          'timescale:', timescale);
    }

    // Determine codec and config from tracks
    for (const track of this.tracks_.values()) {
      if ((contentType == 'video' && track.type == 1) ||
          (contentType == 'audio' && track.type == 2)) {
        if (track.codec == 'V_MPEG4/ISO/AVC') {
          codec = 'avc1.42E01E';
          videoConfig = track.codecPrivate || new Uint8Array([]);
          shaka.log.info('MkvTransmuxer: videoConfig (avcC) size:',
              videoConfig.byteLength, 'bytes');
        } else if (track.codec == 'V_MPEGH/ISO/HEVC') {
          codec = 'hvc1.1.6.L93.90';
          videoConfig = track.codecPrivate || new Uint8Array([]);
        } else if (track.codec == 'A_AAC') {
          codec = 'mp4a.40.2';
          audioConfig = track.codecPrivate || new Uint8Array([]);
        } else if (track.codec == 'A_AC3') {
          codec = 'ac-3';
          audioConfig = track.codecPrivate || new Uint8Array([]);
        } else if (track.codec == 'A_EAC3') {
          codec = 'ec-3';
          audioConfig = track.codecPrivate || new Uint8Array([]);
        } else if (track.codec == 'A_OPUS') {
          codec = 'opus';
          audioConfig = track.codecPrivate || new Uint8Array([]);
        }
      }
    }

    // timescale already defined above
    const streamInfo = {
      id: stream.id,
      type: contentType,
      codecs: codec || (contentType == 'video' ? 'avc1.42E01E' : 'mp4a.40.2'),
      timescale: timescale,
      duration: duration,
      videoNalus: [],
      audioConfig: audioConfig,
      videoConfig: videoConfig,
      hSpacing: 0,
      vSpacing: 0,
      data: {
        sequenceNumber: this.frameIndex_++,
        baseMediaDecodeTime: Math.round(originalBasePts * (timescale / 1000)),
        samples: samples,
      },
      stream: stream,
    };

    if (contentType == 'audio' && samples.length > 0 &&
        (codec.startsWith('ec-3') || codec.startsWith('ac-3'))) {
      const frameData = samples[0]['data'];
      const frame = shaka.transmuxer.Ec3.parseFrame(frameData, 0);
      if (frame && frame['isAtmos']) {
        stream.spatialAudio = true;
      }
    }

    const mp4Generator = new shaka.util.Mp4Generator([streamInfo]);
    const initSegmentKey = stream.id + '_' + reference.discontinuitySequence;
    if (!this.initSegments_.has(initSegmentKey)) {
      this.initSegments_.set(initSegmentKey, mp4Generator.initSegment());
    }
    const initSegment = this.initSegments_.get(initSegmentKey);
    const appendInitSegment = this.lastInitSegment_ !== initSegment;
    const segmentData = mp4Generator.segmentData();
    this.lastInitSegment_ = initSegment;

    return Promise.resolve({
      data: segmentData,
      init: appendInitSegment ? initSegment : null,
    }).then((result) => {
      shaka.log.info('MkvTransmuxer: Generated MP4 -',
          'init:', result.init ? result.init.byteLength + ' bytes' : 'null',
          'media:', result.data.byteLength, 'bytes');
      return result;
    });
  }


  /**
   * @param {!shaka.util.EbmlElement} tracksElem
   * @private
   */
  parseTracks_(tracksElem) {
    const MkvTransmuxer = shaka.transmuxer.MkvTransmuxer;
    const tracksParser = tracksElem.createParser();
    while (tracksParser.hasMoreData()) {
      const trackElem = tracksParser.parseElement();
      if (trackElem.id == MkvTransmuxer.ID_TRACK_ENTRY) {
        const entryParser = trackElem.createParser();
        const track = {
          number: 0,
          type: 0,
          codec: '',
          codecPrivate: null,
          width: 0,
          height: 0,
          sampleRate: 0,
          channels: 0,
        };
        while (entryParser.hasMoreData()) {
          const entryElem = entryParser.parseElement();
          if (entryElem.id == MkvTransmuxer.ID_TRACK_NUMBER) {
            track.number = entryElem.getUint();
          } else if (entryElem.id == MkvTransmuxer.ID_TRACK_TYPE) {
            track.type = entryElem.getUint();
          } else if (entryElem.id == MkvTransmuxer.ID_CODEC_ID) {
            // Read codec ID as string
            track.codec = shaka.util.StringUtils.fromUTF8(
                shaka.util.BufferUtils.toUint8(entryElem.getDataView()));
          } else if (entryElem.id == MkvTransmuxer.ID_CODEC_PRIVATE) {
            track.codecPrivate =
                shaka.util.BufferUtils.toUint8(entryElem.getDataView());
          } else if (entryElem.id == MkvTransmuxer.ID_VIDEO) {
            const videoParser = entryElem.createParser();
            while (videoParser.hasMoreData()) {
              const videoElem = videoParser.parseElement();
              if (videoElem.id == MkvTransmuxer.ID_PIXEL_WIDTH) {
                track.width = videoElem.getUint();
              } else if (videoElem.id == MkvTransmuxer.ID_PIXEL_HEIGHT) {
                track.height = videoElem.getUint();
              }
            }
          } else if (entryElem.id == MkvTransmuxer.ID_AUDIO) {
            const audioParser = entryElem.createParser();
            while (audioParser.hasMoreData()) {
              const audioElem = audioParser.parseElement();
              if (audioElem.id == MkvTransmuxer.ID_SAMPLING_FREQUENCY) {
                track.sampleRate = audioElem.getFloat();
              } else if (audioElem.id == MkvTransmuxer.ID_CHANNELS) {
                track.channels = audioElem.getUint();
              }
            }
          }
        }

        // Parse NAL length size from codecPrivate for AVC/HEVC
        if (track.codec == 'V_MPEGH/ISO/HEVC') {
          // HEVC: NAL length size is in byte 21, lower 2 bits + 1
          if (track.codecPrivate && track.codecPrivate.length >= 23) {
            track.nalLengthSize = (track.codecPrivate[21] & 0x03) + 1;
          } else {
            track.nalLengthSize = 4; // Default
          }
        } else if (track.codec == 'V_MPEG4/ISO/AVC') {
          // AVC: NAL length size is in byte 4, lower 2 bits + 1
          if (track.codecPrivate && track.codecPrivate.length >= 5) {
            track.nalLengthSize = (track.codecPrivate[4] & 0x03) + 1;
          } else {
            track.nalLengthSize = 4; // Default
          }
        } else {
          track.nalLengthSize = 4; // Default for other codecs
        }

        this.tracks_.set(track.number, track);
      }
    }
  }


  /**
   * Parse a Segment element and extract samples.
   * @param {!shaka.util.EbmlElement} segmentElem
   * @param {!Array<!shaka.util.Mp4Generator.Mp4Sample>} samples
   * @param {string} contentType
   * @private
   */
  parseSegment_(segmentElem, samples, contentType) {
    const MkvTransmuxer = shaka.transmuxer.MkvTransmuxer;
    const segmentParser = segmentElem.createParser();
    while (segmentParser.hasMoreData()) {
      const segElem = segmentParser.parseElement();
      if (segElem.id == MkvTransmuxer.ID_INFO) {
        const infoParser = segElem.createParser();
        while (infoParser.hasMoreData()) {
          const infoElem = infoParser.parseElement();
          if (infoElem.id == MkvTransmuxer.ID_TIMECODE_SCALE) {
            this.timecodeScale_ = infoElem.getUint();
          }
        }
      } else if (segElem.id == MkvTransmuxer.ID_TRACKS) {
        this.parseTracks_(segElem);
      } else if (segElem.id == MkvTransmuxer.ID_CLUSTER) {
        this.parseCluster_(segElem, samples, contentType);
      }
    }
  }


  /**
   * Parse a Cluster element and extract samples.
   * @param {!shaka.util.EbmlElement} clusterElem
   * @param {!Array<!shaka.util.Mp4Generator.Mp4Sample>} samples
   * @param {string} contentType
   * @private
   */
  parseCluster_(clusterElem, samples, contentType) {
    const MkvTransmuxer = shaka.transmuxer.MkvTransmuxer;
    const clusterParser = clusterElem.createParser();
    let clusterTimecode = 0;
    while (clusterParser.hasMoreData()) {
      const clusterElemChild = clusterParser.parseElement();
      if (clusterElemChild.id == MkvTransmuxer.ID_TIMECODE) {
        clusterTimecode = clusterElemChild.getUint();
      } else if (clusterElemChild.id == MkvTransmuxer.ID_SIMPLE_BLOCK ||
                 clusterElemChild.id == MkvTransmuxer.ID_BLOCK_GROUP) {
        const blockSamples = this.parseBlock_(
            clusterElemChild, clusterTimecode, contentType);
        samples.push(...blockSamples);
      }
    }
  }


  /**
   * Scan raw data for Cluster boundaries and parse them.
   * Used when EBML parsing fails (e.g., for mid-stream chunks).
   * @param {!Uint8Array} data
   * @param {!Array<!shaka.util.Mp4Generator.Mp4Sample>} samples
   * @param {string} contentType
   * @private
   */
  scanForClusters_(data, samples, contentType) {
    const MkvTransmuxer = shaka.transmuxer.MkvTransmuxer;
    // Cluster ID is 0x1F43B675 (4 bytes)
    let offset = 0;
    while (offset < data.length - 4) {
      // Look for Cluster start: 0x1F 0x43 0xB6 0x75
      if (data[offset] === 0x1F && data[offset + 1] === 0x43 &&
          data[offset + 2] === 0xB6 && data[offset + 3] === 0x75) {
        try {
          const parser = new shaka.util.EbmlParser(data.subarray(offset));
          const elem = parser.parseElement();
          if (elem.id == MkvTransmuxer.ID_CLUSTER) {
            this.parseCluster_(elem, samples, contentType);
            // Full size = offset to payload + payload length
            offset += elem.getOffset() + elem.getDataView().byteLength;
            continue;
          }
        } catch (e) {
          // Failed to parse this cluster, move on
          shaka.log.debug('MkvTransmuxer: Failed to parse cluster at', offset);
        }
      }
      offset++;
    }
  }


  /**
   * @param {!shaka.util.EbmlElement} blockElem
   * @param {number} clusterTimecode
   * @param {string} contentType
   * @return {!Array<shaka.util.Mp4Generator.Mp4Sample>}
   * @private
   */
  parseBlock_(blockElem, clusterTimecode, contentType) {
    const MkvTransmuxer = shaka.transmuxer.MkvTransmuxer;
    let dataElem = blockElem;
    let hasReferenceBlock = false;

    // If this is a BlockGroup, extract Block and check for ReferenceBlock
    if (blockElem.id == MkvTransmuxer.ID_BLOCK_GROUP) {
      const groupParser = blockElem.createParser();
      while (groupParser.hasMoreData()) {
        const subElem = groupParser.parseElement();
        if (subElem.id == MkvTransmuxer.ID_BLOCK) {
          dataElem = subElem;
        } else if (subElem.id == MkvTransmuxer.ID_REFERENCE_BLOCK) {
          hasReferenceBlock = true;
        }
      }
    }

    const dataView = dataElem.getDataView();
    const uint8Data = shaka.util.BufferUtils.toUint8(dataView);
    if (uint8Data.length < 4) {
      return [];
    }

    let offset = 0;
    const trackNumberVint = MkvTransmuxer.readVint_(uint8Data, offset);
    if (!trackNumberVint) {
      return [];
    }
    offset += trackNumberVint.length;

    const trackNumber = trackNumberVint.value;
    const relativeTimecode = (dataView.getInt16(offset));
    offset += 2;
    const flags = uint8Data[offset++];
    const lacing = (flags & 0x06) >> 1;

    // Timecode is in nanoseconds * timecodeScale
    const pts = (clusterTimecode + relativeTimecode) *
        (this.timecodeScale_ / 1000000);

    const payload = uint8Data.subarray(offset);
    let frames = [];
    if (lacing == 0) {
      frames.push(payload);
    } else {
      frames = this.splitLacedFrames_(payload, lacing);
    }

    const track = this.tracks_.get(trackNumber);
    if (!track) {
      return [];
    }

    // Filter by content type: video is 1, audio is 2
    if ((contentType == 'video' && track.type != 1) ||
        (contentType == 'audio' && track.type != 2)) {
      return [];
    }

    // Determine if this is a keyframe
    let isKeyframe = false;
    if (blockElem.id == MkvTransmuxer.ID_SIMPLE_BLOCK) {
      isKeyframe = (flags & 0x80) != 0;
    } else if (blockElem.id == MkvTransmuxer.ID_BLOCK_GROUP) {
      // BlockGroup without ReferenceBlock = keyframe
      isKeyframe = !hasReferenceBlock;
    }

    const samples = [];
    for (let i = 0; i < frames.length; i++) {
      let frameData = frames[i];

      // For video tracks (H.264/AVC or H.265/HEVC), ensure 4-byte NAL prefixes
      if (track.type == 1 && (track.codec == 'V_MPEG4/ISO/AVC' ||
          track.codec == 'V_MPEGH/ISO/HEVC')) {
        // First, detect if data is Annex-B format (start codes) and convert
        frameData = this.convertVideoFrame_(frameData, track);
      }

      samples.push({
        'data': frameData,
        'size': frameData.byteLength,
        'pts': pts, // Store temp PTS for duration calculation
        'duration': 0, // Will be filled later
        'cts': 0,
        'flags': {
          'isLeading': 0,
          'isDependedOn': 0,
          'hasRedundancy': 0,
          'degradPrio': 0,
          // ISO 14496-12: dependsOn = 2 means 'does not depend' (sync sample)
          // dependsOn = 1 means 'depends on other samples' (non-sync)
          'dependsOn': isKeyframe ? 2 : 1,
          'isNonSync': isKeyframe ? 0 : 1,
        },
      });
    }

    return samples;
  }


  /**
   * Convert NAL units from source length prefix size to 4-byte length prefix.
   * This is required for fMP4 which always uses 4-byte NAL length prefixes.
   *
   * @param {!Uint8Array} data
   * @param {number} srcNalLengthSize
   * @return {!Uint8Array}
   * @private
   */
  convertNalUnits_(data, srcNalLengthSize) {
    if (srcNalLengthSize === 4 || data.length === 0) {
      return data;
    }

    // Parse NAL units with source length size
    const nalUnits = [];
    let totalSize = 0;
    let offset = 0;

    while (offset < data.length) {
      if (offset + srcNalLengthSize > data.length) {
        break;
      }

      let nalLength = 0;
      for (let i = 0; i < srcNalLengthSize; i++) {
        nalLength = (nalLength << 8) | data[offset + i];
      }

      const endOffset = offset + srcNalLengthSize + nalLength;
      if (nalLength <= 0 || endOffset > data.length) {
        break;
      }

      nalUnits.push({
        offset: offset + srcNalLengthSize,
        length: nalLength,
      });
      totalSize += 4 + nalLength;
      offset += srcNalLengthSize + nalLength;
    }

    // Build output with 4-byte length prefixes
    const output = new Uint8Array(totalSize);
    let outOffset = 0;

    for (const nal of nalUnits) {
      // Write 4-byte NAL length in big-endian
      output[outOffset] = (nal.length >> 24) & 0xff;
      output[outOffset + 1] = (nal.length >> 16) & 0xff;
      output[outOffset + 2] = (nal.length >> 8) & 0xff;
      output[outOffset + 3] = nal.length & 0xff;
      const nalEnd = nal.offset + nal.length;
      output.set(data.subarray(nal.offset, nalEnd), outOffset + 4);
      outOffset += 4 + nal.length;
    }

    return output;
  }


  /**
   * Convert video frame data to fMP4-compatible format.
   * Detects Annex-B format (start codes) and converts to AVCC
   * (length-prefixed). Also handles NAL length size conversion if needed.
   *
   * @param {!Uint8Array} data
   * @param {shaka.transmuxer.MkvTransmuxer.Track} track
   * @return {!Uint8Array}
   * @private
   */
  convertVideoFrame_(data, track) {
    if (data.length === 0) {
      return data;
    }

    // Detect Annex-B format: starts with 00 00 01 or 00 00 00 01
    if (data.length >= 4 && data[0] === 0 && data[1] === 0 &&
        (data[2] === 1 || (data[2] === 0 && data[3] === 1))) {
      // Annex-B format detected, convert to AVCC
      return this.annexBToAvcc_(data);
    }

    // Already AVCC format, check if NAL length size needs conversion
    if (track.nalLengthSize && track.nalLengthSize != 4) {
      return this.convertNalUnits_(data, track.nalLengthSize);
    }

    return data;
  }


  /**
   * Convert Annex-B byte stream to AVCC format.
   * Annex-B uses start codes (00 00 01 or 00 00 00 01).
   * AVCC uses 4-byte big-endian length prefixes.
   *
   * @param {!Uint8Array} data
   * @return {!Uint8Array}
   * @private
   */
  annexBToAvcc_(data) {
    const nalUnits = [];
    let totalSize = 0;
    let start = 0;

    while (start < data.length) {
      // Find start code: 00 00 01 (3 bytes) or 00 00 00 01 (4 bytes)
      while (start < data.length - 3) {
        if (data[start] === 0 && data[start + 1] === 0) {
          if (data[start + 2] === 1) {
            break; // Found 3-byte start code
          }
          if (data[start + 2] === 0 && data[start + 3] === 1) {
            break; // Found 4-byte start code
          }
        }
        start++;
      }

      if (start >= data.length - 3) {
        break;
      }

      // Move past start code (3 or 4 bytes)
      const isFourByte = (data[start + 2] === 0);
      start += isFourByte ? 4 : 3;

      // Find end of this NAL unit (next start code or end of data)
      let end = start;
      while (end < data.length - 3) {
        if (data[end] === 0 && data[end + 1] === 0 &&
            (data[end + 2] === 1 ||
             (data[end + 2] === 0 && data[end + 3] === 1))) {
          break;
        }
        end++;
      }
      if (end >= data.length - 3) {
        end = data.length;
      }

      const nalData = data.subarray(start, end);
      if (nalData.length > 0) {
        nalUnits.push(nalData);
        totalSize += 4 + nalData.length;
      }
      start = end;
    }

    // Build output with 4-byte length prefixes
    const output = new Uint8Array(totalSize);
    let outOffset = 0;

    for (const nal of nalUnits) {
      // Write 4-byte NAL length in big-endian
      output[outOffset] = (nal.length >> 24) & 0xff;
      output[outOffset + 1] = (nal.length >> 16) & 0xff;
      output[outOffset + 2] = (nal.length >> 8) & 0xff;
      output[outOffset + 3] = nal.length & 0xff;
      output.set(nal, outOffset + 4);
      outOffset += 4 + nal.length;
    }

    return output;
  }


  /**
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

    if (lacingType === 1) { // Xiph lacing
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
    } else if (lacingType === 2) { // Fixed-size lacing
      const size = Math.floor((data.length - offset) / numFrames);
      for (let i = 0; i < numFrames - 1; i++) {
        frameSizes.push(size);
      }
    } else if (lacingType === 3) { // EBML lacing
      let lastSize = 0;
      for (let i = 0; i < numFrames - 1; i++) {
        const result = shaka.transmuxer.MkvTransmuxer.readVint_(data, offset);
        if (!result) {
          break;
        }
        offset += result.length;
        let size = result.value;
        if (i > 0) {
          const bit = 1 << (7 * result.length - 1);
          if (size >= bit) {
            size -= (bit << 1);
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
   * @param {!Uint8Array} data
   * @param {number} offset
   * @return {?{value: number, length: number}}
   * @private
   */
  static readVint_(data, offset) {
    if (offset >= data.length) {
      return null;
    }
    const firstByte = data[offset];
    if (firstByte === 0) {
      return null;
    }

    let length = 1;
    while (((firstByte << (length - 1)) & 0x80) === 0) {
      length++;
      if (length > 8) {
        return null;
      }
    }

    if (offset + length > data.length) {
      return null;
    }

    let value = firstByte & (0xff >> length);
    for (let i = 1; i < length; i++) {
      value = (value * 256) + data[offset + i];
    }

    return {value, length};
  }
};


/**
 * @typedef {{
 *   number: number,
 *   type: number,
 *   codec: string,
 *   codecPrivate: ?Uint8Array,
 *   width: number,
 *   height: number,
 *   sampleRate: number,
 *   channels: number,
 *   nalLengthSize: number
 * }}
 */
shaka.transmuxer.MkvTransmuxer.Track;


shaka.transmuxer.MkvTransmuxer.ID_EBML = 0x1A45DFA3;
shaka.transmuxer.MkvTransmuxer.ID_SEGMENT = 0x18538067;
shaka.transmuxer.MkvTransmuxer.ID_INFO = 0x1549A966;
shaka.transmuxer.MkvTransmuxer.ID_TIMECODE_SCALE = 0x2AD7B1;
shaka.transmuxer.MkvTransmuxer.ID_TRACKS = 0x1654AE6B;
shaka.transmuxer.MkvTransmuxer.ID_TRACK_ENTRY = 0xAE;
shaka.transmuxer.MkvTransmuxer.ID_TRACK_NUMBER = 0xD7;
shaka.transmuxer.MkvTransmuxer.ID_TRACK_TYPE = 0x83;
shaka.transmuxer.MkvTransmuxer.ID_CODEC_ID = 0x86;
shaka.transmuxer.MkvTransmuxer.ID_CODEC_PRIVATE = 0x63A2;
shaka.transmuxer.MkvTransmuxer.ID_AUDIO = 0xE1;
shaka.transmuxer.MkvTransmuxer.ID_VIDEO = 0xE0;
shaka.transmuxer.MkvTransmuxer.ID_PIXEL_WIDTH = 0xB0;
shaka.transmuxer.MkvTransmuxer.ID_PIXEL_HEIGHT = 0xBA;
shaka.transmuxer.MkvTransmuxer.ID_SAMPLING_FREQUENCY = 0xB5;
shaka.transmuxer.MkvTransmuxer.ID_CHANNELS = 0x9F;
shaka.transmuxer.MkvTransmuxer.ID_CLUSTER = 0x1F43B675;
shaka.transmuxer.MkvTransmuxer.ID_TIMECODE = 0xE7;
shaka.transmuxer.MkvTransmuxer.ID_SIMPLE_BLOCK = 0xA3;
shaka.transmuxer.MkvTransmuxer.ID_BLOCK_GROUP = 0xA0;
shaka.transmuxer.MkvTransmuxer.ID_BLOCK = 0xA1;
shaka.transmuxer.MkvTransmuxer.ID_REFERENCE_BLOCK = 0xFB;
shaka.transmuxer.MkvTransmuxer.ID_BLOCK_DURATION = 0x9B;


// Register transmuxer for MKV - video only
// The transmuxer will process both video and audio from the container
shaka.transmuxer.TransmuxerEngine.registerTransmuxer(
    'video/x-matroska',
    () => new shaka.transmuxer.MkvTransmuxer('video/x-matroska'),
    shaka.transmuxer.TransmuxerEngine.PluginPriority.FALLBACK);
