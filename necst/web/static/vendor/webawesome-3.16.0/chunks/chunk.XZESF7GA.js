/*! Copyright 2026 Fonticons, Inc. - https://webawesome.com/license */
import {
  timeline_item_styles_default
} from "./chunk.OP5O5Y3W.js";
import {
  HasSlotController
} from "./chunk.RWNXKUCF.js";
import {
  variants_styles_default
} from "./chunk.K5Q2EBKV.js";
import {
  e
} from "./chunk.KWDPKKFO.js";
import {
  WebAwesomeElement,
  n,
  t
} from "./chunk.ETMMT5QJ.js";
import {
  x
} from "./chunk.BKE5EYM3.js";
import {
  __decorateClass
} from "./chunk.BDMHJI3Z.js";

// src/components/timeline-item/timeline-item.ts
var WaTimelineItem = class extends WebAwesomeElement {
  constructor() {
    super(...arguments);
    this.hasSlotController = new HasSlotController(this, "opposite", "icon");
    this.variant = "neutral";
    this.withOpposite = false;
    this.withIcon = false;
    this.role = "listitem";
  }
  render() {
    const hasOpposite = this.hasSlotController.test("opposite", "withOpposite");
    const hasIcon = this.hasSlotController.test("icon", "withIcon");
    return x`
      <div part="timeline-item" class=${e({ item: true, "has-icon": hasIcon })}>
        <span part="opposite" class="opposite" ?hidden=${!hasOpposite}>
          <slot name="opposite"></slot>
        </span>
        <span class="rail">
          <span part="marker" class="marker">
            <slot name="icon"></slot>
          </span>
          <span part="connector" class="connector connector-start"></span>
          <span part="connector" class="connector connector-end"></span>
        </span>
        <span part="content" class="content">
          <slot></slot>
        </span>
      </div>
    `;
  }
};
WaTimelineItem.css = [variants_styles_default, timeline_item_styles_default];
__decorateClass([
  n({ reflect: true })
], WaTimelineItem.prototype, "variant", 2);
__decorateClass([
  n({ type: Boolean, attribute: "with-opposite" })
], WaTimelineItem.prototype, "withOpposite", 2);
__decorateClass([
  n({ type: Boolean, attribute: "with-icon" })
], WaTimelineItem.prototype, "withIcon", 2);
__decorateClass([
  n({ reflect: true })
], WaTimelineItem.prototype, "role", 2);
WaTimelineItem = __decorateClass([
  t("wa-timeline-item")
], WaTimelineItem);
WaTimelineItem.disableWarning?.("change-in-update");

export {
  WaTimelineItem
};
