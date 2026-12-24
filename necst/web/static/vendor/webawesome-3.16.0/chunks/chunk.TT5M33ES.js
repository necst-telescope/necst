/*! Copyright 2026 Fonticons, Inc. - https://webawesome.com/license */
import {
  o,
  require_react
} from "./chunk.T2TGK4AS.js";
import {
  WaLightbox
} from "./chunk.AAXXFXUY.js";
import {
  __toESM
} from "./chunk.BDMHJI3Z.js";

// src/react/lightbox/index.ts
var React = __toESM(require_react(), 1);
var tagName = "wa-lightbox";
var reactWrapper = o({
  tagName,
  elementClass: WaLightbox,
  react: React,
  events: {
    onWaShow: "wa-show",
    onWaAfterShow: "wa-after-show",
    onWaHide: "wa-hide",
    onWaAfterHide: "wa-after-hide",
    onWaItemChange: "wa-item-change"
  },
  displayName: "WaLightbox"
});
var lightbox_default = reactWrapper;

export {
  lightbox_default
};
