/*! @license
 * Shaka Player
 * Copyright 2016 Google LLC
 * SPDX-License-Identifier: Apache-2.0
 */


goog.provide('shakaDemo.Mkv');


/** @type {?shakaDemo.Mkv} */
let shakaDemoMkv;


/**
 * Shaka Player demo, MKV page layout.
 */
shakaDemo.Mkv = class {
  /**
   * Register the page configuration.
   */
  static init() {
    const elements = shakaDemoMain.addNavButton('mkv');
    shakaDemoMkv = new shakaDemo.Mkv(elements.container, elements.button);
  }

  /**
   * @param {!Element} container
   * @param {!Element} button
   */
  constructor(container, button) {
    /** @private {!Element} */
    this.container_ = container;

    /** @private {!Array<!shakaDemo.AssetCard>} */
    this.assetCards_ = [];

    document.addEventListener('shaka-main-page-changed', () => {
      if (!this.container_.childNodes.length &&
          !this.container_.classList.contains('hidden')) {
        this.remakeContents_();
      }
    });

    // If this is the initially selected tab, remake contents immediately.
    if (!this.container_.classList.contains('hidden')) {
      this.remakeContents_();
    }
  }

  /** @private */
  remakeContents_() {
    shaka.util.Dom.removeAllChildren(this.container_);
    this.assetCards_ = [];

    const mkvAssets = shakaAssets.testAssets.filter((asset) => {
      return asset.features.includes(shakaAssets.Feature.MKV) ||
              asset.manifestUri.endsWith('.mkv') ||
              asset.manifestUri.endsWith('.ts');
    });

    for (const asset of mkvAssets) {
      const card = new shakaDemo.AssetCard(this.container_, asset,
          /* isFeatured= */ false, (c) => {
            c.addBaseButtons();
          });
      this.assetCards_.push(card);
    }
  }
};


document.addEventListener('shaka-main-loaded', () => {
  shakaDemo.Mkv.init();
});
