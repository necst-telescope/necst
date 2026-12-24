/*! Copyright 2026 Fonticons, Inc. - https://webawesome.com/license */
import {
  timeline_styles_default
} from "./chunk.UNHOBRT3.js";
import {
  e
} from "./chunk.KWDPKKFO.js";
import {
  watch
} from "./chunk.PZAN6FPN.js";
import {
  WebAwesomeElement,
  n,
  r,
  t
} from "./chunk.ETMMT5QJ.js";
import {
  o
} from "./chunk.TLFIX76K.js";
import {
  E,
  x
} from "./chunk.BKE5EYM3.js";
import {
  __decorateClass
} from "./chunk.BDMHJI3Z.js";

// src/components/timeline/timeline.ts
var ROW_EM_PER_GAP = 10;
var ALTERNATE_MIN_EM = 30;
var WaTimeline = class extends WebAwesomeElement {
  constructor() {
    super(...arguments);
    this.isAlternateTooNarrow = false;
    this.hasRoomForRow = false;
    this.orientation = "vertical";
    this.markerPlacement = "start";
    this.markerAlignment = "start";
    this.label = "";
  }
  connectedCallback() {
    super.connectedCallback();
    if (o) return;
    this.updateComplete.then(() => {
      if (this.isConnected) this.syncItems();
    });
    this.resizeObserver = new ResizeObserver((entries) => {
      requestAnimationFrame(() => {
        for (const entry of entries) {
          this.resolveLayout(entry.borderBoxSize[0].inlineSize);
        }
      });
    });
    this.resizeObserver.observe(this);
  }
  disconnectedCallback() {
    super.disconnectedCallback();
    this.resizeObserver?.disconnect();
  }
  handleSlotChange() {
    this.syncItems();
  }
  getAllItems() {
    return [...this.children].filter((el) => el.localName === "wa-timeline-item");
  }
  /**
   * Decides the layout at the given width. An auto timeline needs about 10em between each pair of items to be a row.
   * Below 30em, the columns on either side of an alternating timeline's rail get too narrow to read.
   */
  resolveLayout(width) {
    const fontSize = parseFloat(getComputedStyle(this).fontSize);
    if (this.orientation === "auto") {
      const itemCount = this.getAllItems().length;
      this.hasRoomForRow = width >= fontSize * ROW_EM_PER_GAP * Math.max(1, itemCount - 1);
    } else {
      this.hasRoomForRow = false;
    }
    if (this.isLaidOutVertically() && this.markerPlacement === "alternate") {
      this.isAlternateTooNarrow = width < fontSize * ALTERNATE_MIN_EM;
    } else {
      this.isAlternateTooNarrow = false;
    }
  }
  isLaidOutVertically() {
    if (this.orientation === "vertical") return true;
    if (this.orientation === "horizontal") return false;
    return !this.hasRoomForRow;
  }
  isAlternating() {
    return this.isLaidOutVertically() && this.markerPlacement === "alternate" && !this.isAlternateTooNarrow;
  }
  /** Hands each item its layout as `data-wa-timeline-*` attributes. */
  syncItems() {
    const items = this.getAllItems();
    this.resolveLayout(this.offsetWidth);
    const isVertical = this.isLaidOutVertically();
    this.customStates.set("stacked", isVertical);
    const isAlternating = this.isAlternating();
    items.forEach((item, index) => {
      let placement = "";
      if (isVertical && this.markerPlacement === "end") placement = "end";
      if (isAlternating) placement = index % 2 === 0 ? "alternate-start" : "alternate-end";
      item.toggleAttribute("data-wa-timeline-horizontal", !isVertical);
      item.toggleAttribute("data-wa-timeline-center", isVertical && this.markerAlignment === "center");
      if (placement) {
        item.setAttribute("data-wa-timeline-placement", placement);
      } else {
        item.removeAttribute("data-wa-timeline-placement");
      }
    });
  }
  handleLayoutChange() {
    this.syncItems();
  }
  render() {
    const isVertical = this.isLaidOutVertically();
    return x`
      <ol
        part="timeline"
        class=${e({
      timeline: true,
      row: !isVertical,
      end: isVertical && this.markerPlacement === "end",
      alternating: this.isAlternating()
    })}
        role="list"
        aria-label=${this.label || E}
      >
        <slot @slotchange=${this.handleSlotChange}></slot>
      </ol>
    `;
  }
};
WaTimeline.css = [timeline_styles_default];
__decorateClass([
  r()
], WaTimeline.prototype, "isAlternateTooNarrow", 2);
__decorateClass([
  r()
], WaTimeline.prototype, "hasRoomForRow", 2);
__decorateClass([
  n({ reflect: true })
], WaTimeline.prototype, "orientation", 2);
__decorateClass([
  n({ attribute: "marker-placement", reflect: true })
], WaTimeline.prototype, "markerPlacement", 2);
__decorateClass([
  n({ attribute: "marker-alignment", reflect: true })
], WaTimeline.prototype, "markerAlignment", 2);
__decorateClass([
  n()
], WaTimeline.prototype, "label", 2);
__decorateClass([
  watch(["orientation", "markerPlacement", "markerAlignment", "isAlternateTooNarrow", "hasRoomForRow"], {
    waitUntilFirstUpdate: true
  })
], WaTimeline.prototype, "handleLayoutChange", 1);
WaTimeline = __decorateClass([
  t("wa-timeline")
], WaTimeline);

export {
  WaTimeline
};
