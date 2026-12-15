/*! Copyright 2026 Fonticons, Inc. - https://webawesome.com/license */
import {
  o,
  require_react
} from "./chunk.T2TGK4AS.js";
import {
  WaTimeInput
} from "./chunk.IHZAK5A2.js";
import {
  __toESM
} from "./chunk.BDMHJI3Z.js";

// src/react/time-input/index.ts
var React = __toESM(require_react(), 1);
var tagName = "wa-time-input";
var reactWrapper = o({
  tagName,
  elementClass: WaTimeInput,
  react: React,
  events: {
    onWaClear: "wa-clear",
    onWaShow: "wa-show",
    onWaAfterShow: "wa-after-show",
    onWaHide: "wa-hide",
    onWaAfterHide: "wa-after-hide",
    onWaInvalid: "wa-invalid"
  },
  displayName: "WaTimeInput"
});
var time_input_default = reactWrapper;

export {
  time_input_default
};
