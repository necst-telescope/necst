/*! Copyright 2026 Fonticons, Inc. - https://webawesome.com/license */
import {
  o,
  require_react
} from "./chunk.T2TGK4AS.js";
import {
  WaAccordion
} from "./chunk.Z6SB74P5.js";
import {
  __toESM
} from "./chunk.BDMHJI3Z.js";

// src/react/accordion/index.ts
var React = __toESM(require_react(), 1);
var tagName = "wa-accordion";
var reactWrapper = o({
  tagName,
  elementClass: WaAccordion,
  react: React,
  events: {
    onWaExpand: "wa-expand",
    onWaAfterExpand: "wa-after-expand",
    onWaCollapse: "wa-collapse",
    onWaAfterCollapse: "wa-after-collapse"
  },
  displayName: "WaAccordion"
});
var accordion_default = reactWrapper;

export {
  accordion_default
};
