/*! Copyright 2026 Fonticons, Inc. - https://webawesome.com/license */
import {
  o,
  require_react
} from "./chunk.T2TGK4AS.js";
import {
  WaOtpInput
} from "./chunk.N45GP2ON.js";
import {
  __toESM
} from "./chunk.BDMHJI3Z.js";

// src/react/otp-input/index.ts
var React = __toESM(require_react(), 1);
var tagName = "wa-otp-input";
var reactWrapper = o({
  tagName,
  elementClass: WaOtpInput,
  react: React,
  events: {
    onWaComplete: "wa-complete",
    onWaClear: "wa-clear",
    onWaInvalid: "wa-invalid"
  },
  displayName: "WaOtpInput"
});
var otp_input_default = reactWrapper;

export {
  otp_input_default
};
