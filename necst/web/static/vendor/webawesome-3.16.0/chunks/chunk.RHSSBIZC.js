/*! Copyright 2026 Fonticons, Inc. - https://webawesome.com/license */
import {
  WaErrorEvent
} from "./chunk.YDQCS2HK.js";
import {
  WaLoadEvent
} from "./chunk.WDIIGUNP.js";
import {
  WebAwesomeElement,
  n,
  t
} from "./chunk.ETMMT5QJ.js";
import {
  ambiance_styles_default
} from "./chunk.I3EGLZPL.js";
import {
  o
} from "./chunk.TLFIX76K.js";
import {
  x
} from "./chunk.BKE5EYM3.js";
import {
  __decorateClass
} from "./chunk.BDMHJI3Z.js";

// ../../node_modules/colorthief/dist/index.browser.js
var __defProp = Object.defineProperty;
var __getOwnPropNames = Object.getOwnPropertyNames;
var __esm = (fn, res) => function __init() {
  return fn && (res = (0, fn[__getOwnPropNames(fn)[0]])(fn = 0)), res;
};
var __export = (target, all) => {
  for (var name in all)
    __defProp(target, name, { get: all[name], enumerable: true });
};
function supportsP3Canvas() {
  if (p3Support !== void 0) return p3Support;
  try {
    const canvas2 = document.createElement("canvas");
    const ctx = canvas2.getContext("2d", {
      colorSpace: "display-p3"
    });
    p3Support = !!ctx && ctx.getContextAttributes?.().colorSpace === "display-p3";
  } catch {
    p3Support = false;
  }
  return p3Support;
}
function wantsWide(gamut) {
  return gamut === "display-p3" || gamut === "auto";
}
function effectiveColorSpace(gamut) {
  return wantsWide(gamut) && supportsP3Canvas() ? "display-p3" : "srgb";
}
function getImageDataChecked(ctx, width, height, colorSpace) {
  try {
    return colorSpace === "display-p3" ? ctx.getImageData(0, 0, width, height, { colorSpace: "display-p3" }) : ctx.getImageData(0, 0, width, height);
  } catch (e) {
    if (e instanceof DOMException && e.name === "SecurityError") {
      const err = new Error(
        'Image is tainted by cross-origin data. Add crossorigin="anonymous" to the <img> tag and ensure the server sends appropriate CORS headers.'
      );
      err.cause = e;
      throw err;
    }
    throw e;
  }
}
function readViaCanvas(width, height, gamut, draw) {
  const colorSpace = effectiveColorSpace(gamut);
  const canvas2 = document.createElement("canvas");
  canvas2.width = width;
  canvas2.height = height;
  const ctx = colorSpace === "display-p3" ? canvas2.getContext("2d", { colorSpace: "display-p3" }) : canvas2.getContext("2d");
  draw(ctx);
  const imageData = getImageDataChecked(ctx, width, height, colorSpace);
  return { data: imageData.data, width, height, colorSpace };
}
function readFromContext(ctx, width, height, gamut) {
  const colorSpace = effectiveColorSpace(gamut);
  const imageData = getImageDataChecked(ctx, width, height, colorSpace);
  return { data: imageData.data, width, height, colorSpace };
}
var p3Support;
var init_canvas_utils = __esm({
  "src/loaders/canvas-utils.ts"() {
    "use strict";
  }
});
var browser_exports = {};
__export(browser_exports, {
  BrowserPixelLoader: () => BrowserPixelLoader
});
var BrowserPixelLoader;
var init_browser = __esm({
  "src/loaders/browser.ts"() {
    "use strict";
    init_canvas_utils();
    BrowserPixelLoader = class {
      async load(source, _signal, gamut = "srgb") {
        if (typeof HTMLImageElement !== "undefined" && source instanceof HTMLImageElement) {
          return this.loadFromImage(source, gamut);
        }
        if (typeof HTMLCanvasElement !== "undefined" && source instanceof HTMLCanvasElement) {
          return this.loadFromCanvas(source, gamut);
        }
        if (typeof ImageData !== "undefined" && source instanceof ImageData) {
          return {
            data: source.data,
            width: source.width,
            height: source.height,
            // ImageData carries its own color space — honor it.
            colorSpace: source.colorSpace ?? "srgb"
          };
        }
        if (typeof HTMLVideoElement !== "undefined" && source instanceof HTMLVideoElement) {
          return this.loadFromVideo(source, gamut);
        }
        if (typeof ImageBitmap !== "undefined" && source instanceof ImageBitmap) {
          return this.loadFromImageBitmap(source, gamut);
        }
        if (typeof OffscreenCanvas !== "undefined" && source instanceof OffscreenCanvas) {
          return this.loadFromOffscreenCanvas(source, gamut);
        }
        throw new Error(
          "Unsupported source type. Expected HTMLImageElement, HTMLCanvasElement, HTMLVideoElement, ImageData, ImageBitmap, or OffscreenCanvas."
        );
      }
      loadFromImage(img, gamut) {
        if (!img.complete) {
          throw new Error(
            'Image has not finished loading. Wait for the "load" event before calling getColor/getPalette.'
          );
        }
        if (!img.naturalWidth) {
          throw new Error(
            "Image has no dimensions. It may not have loaded successfully."
          );
        }
        return readViaCanvas(
          img.naturalWidth,
          img.naturalHeight,
          gamut,
          (ctx) => ctx.drawImage(img, 0, 0, img.naturalWidth, img.naturalHeight)
        );
      }
      loadFromCanvas(canvas2, gamut) {
        const ctx = canvas2.getContext("2d");
        return readFromContext(ctx, canvas2.width, canvas2.height, gamut);
      }
      loadFromVideo(video, gamut) {
        if (video.readyState < 2) {
          throw new Error(
            'Video is not ready. Wait for the "loadeddata" or "canplay" event before calling getColor/getPalette.'
          );
        }
        const width = video.videoWidth;
        const height = video.videoHeight;
        if (!width || !height) {
          throw new Error(
            "Video has no dimensions. It may not have loaded successfully."
          );
        }
        return readViaCanvas(
          width,
          height,
          gamut,
          (ctx) => ctx.drawImage(video, 0, 0, width, height)
        );
      }
      loadFromOffscreenCanvas(canvas2, gamut) {
        const ctx = canvas2.getContext("2d");
        if (!ctx) {
          throw new Error(
            "Could not get 2D context from OffscreenCanvas."
          );
        }
        return readFromContext(ctx, canvas2.width, canvas2.height, gamut);
      }
      loadFromImageBitmap(bitmap, gamut) {
        return readViaCanvas(
          bitmap.width,
          bitmap.height,
          gamut,
          (ctx) => ctx.drawImage(bitmap, 0, 0)
        );
      }
    };
  }
});
function srgbToLinear(c) {
  const s = c / 255;
  return s <= 0.04045 ? s / 12.92 : Math.pow((s + 0.055) / 1.055, 2.4);
}
function linearToSrgb(c) {
  const s = c <= 31308e-7 ? 12.92 * c : 1.055 * Math.pow(c, 1 / 2.4) - 0.055;
  return Math.round(Math.max(0, Math.min(255, s * 255)));
}
function mat3Mul(a, b) {
  const out = [
    [0, 0, 0],
    [0, 0, 0],
    [0, 0, 0]
  ];
  for (let i = 0; i < 3; i++) {
    for (let j = 0; j < 3; j++) {
      out[i][j] = a[i][0] * b[0][j] + a[i][1] * b[1][j] + a[i][2] * b[2][j];
    }
  }
  return out;
}
function mat3Inv(m) {
  const [a, b, c] = m[0];
  const [d, e, f] = m[1];
  const [g, h, i] = m[2];
  const A = e * i - f * h;
  const B = -(d * i - f * g);
  const C = d * h - e * g;
  const det = a * A + b * B + c * C;
  const invDet = 1 / det;
  return [
    [A * invDet, (c * h - b * i) * invDet, (b * f - c * e) * invDet],
    [B * invDet, (a * i - c * g) * invDet, (c * d - a * f) * invDet],
    [C * invDet, (b * g - a * h) * invDet, (a * e - b * d) * invDet]
  ];
}
function mat3Apply(m, x2, y, z) {
  return [
    m[0][0] * x2 + m[0][1] * y + m[0][2] * z,
    m[1][0] * x2 + m[1][1] * y + m[1][2] * z,
    m[2][0] * x2 + m[2][1] * y + m[2][2] * z
  ];
}
var XYZ_TO_LMS = [
  [0.8189330101, 0.3618667424, -0.1288597137],
  [0.0329845436, 0.9293118715, 0.0361456387],
  [0.0482003018, 0.2643662691, 0.633851707]
];
var LINEAR_P3_TO_XYZ = [
  [0.4865709486, 0.2656676932, 0.1982172852],
  [0.2289745641, 0.6917385218, 0.0792869141],
  [0, 0.0451133819, 1.0439443689]
];
var LINEAR_SRGB_TO_XYZ = [
  [0.4123907993, 0.3575843394, 0.1804807884],
  [0.2126390059, 0.7151686788, 0.0721923154],
  [0.0193308187, 0.1191947798, 0.9505321522]
];
var LINEAR_P3_TO_LMS = mat3Mul(XYZ_TO_LMS, LINEAR_P3_TO_XYZ);
var LMS_TO_LINEAR_P3 = mat3Inv(LINEAR_P3_TO_LMS);
var XYZ_TO_LINEAR_SRGB = mat3Inv(LINEAR_SRGB_TO_XYZ);
var LINEAR_P3_TO_LINEAR_SRGB = mat3Mul(XYZ_TO_LINEAR_SRGB, LINEAR_P3_TO_XYZ);
var LINEAR_SRGB_TO_LINEAR_P3 = mat3Inv(LINEAR_P3_TO_LINEAR_SRGB);
var SRGB_LUMA = [0.2126, 0.7152, 0.0722];
function lmsToOklch(l3, m3, s3) {
  const L = 0.2104542553 * l3 + 0.793617785 * m3 - 0.0040720468 * s3;
  const a = 1.9779984951 * l3 - 2.428592205 * m3 + 0.4505937099 * s3;
  const bLab = 0.0259040371 * l3 + 0.7827717662 * m3 - 0.808675766 * s3;
  const C = Math.sqrt(a * a + bLab * bLab);
  let H = Math.atan2(bLab, a) * (180 / Math.PI);
  if (H < 0) H += 360;
  return { l: L, c: C, h: H };
}
function p3ToOklch(r, g, b) {
  const [l_, m_, s_] = mat3Apply(
    LINEAR_P3_TO_LMS,
    srgbToLinear(r),
    srgbToLinear(g),
    srgbToLinear(b)
  );
  return lmsToOklch(Math.cbrt(l_), Math.cbrt(m_), Math.cbrt(s_));
}
function rgbToOklch(r, g, b, gamut = "srgb") {
  if (gamut === "display-p3") return p3ToOklch(r, g, b);
  const lr = srgbToLinear(r);
  const lg = srgbToLinear(g);
  const lb = srgbToLinear(b);
  const l_ = 0.4122214708 * lr + 0.5363325363 * lg + 0.0514459929 * lb;
  const m_ = 0.2119034982 * lr + 0.6806995451 * lg + 0.1073969566 * lb;
  const s_ = 0.0883024619 * lr + 0.2817188376 * lg + 0.6299787005 * lb;
  const l3 = Math.cbrt(l_);
  const m3 = Math.cbrt(m_);
  const s3 = Math.cbrt(s_);
  const L = 0.2104542553 * l3 + 0.793617785 * m3 - 0.0040720468 * s3;
  const a = 1.9779984951 * l3 - 2.428592205 * m3 + 0.4505937099 * s3;
  const bLab = 0.0259040371 * l3 + 0.7827717662 * m3 - 0.808675766 * s3;
  const C = Math.sqrt(a * a + bLab * bLab);
  let H = Math.atan2(bLab, a) * (180 / Math.PI);
  if (H < 0) H += 360;
  return { l: L, c: C, h: H };
}
function oklchToLms(l, c, h) {
  const hRad = h * (Math.PI / 180);
  const a = c * Math.cos(hRad);
  const bLab = c * Math.sin(hRad);
  const l3 = l + 0.3963377774 * a + 0.2158037573 * bLab;
  const m3 = l - 0.1055613458 * a - 0.0638541728 * bLab;
  const s3 = l - 0.0894841775 * a - 1.291485548 * bLab;
  return [l3 * l3 * l3, m3 * m3 * m3, s3 * s3 * s3];
}
function oklchToP3(l, c, h) {
  const [l_, m_, s_] = oklchToLms(l, c, h);
  const [lr, lg, lb] = mat3Apply(LMS_TO_LINEAR_P3, l_, m_, s_);
  return [linearToSrgb(lr), linearToSrgb(lg), linearToSrgb(lb)];
}
function oklchToRgb(l, c, h, gamut = "srgb") {
  if (gamut === "display-p3") return oklchToP3(l, c, h);
  const hRad = h * (Math.PI / 180);
  const a = c * Math.cos(hRad);
  const bLab = c * Math.sin(hRad);
  const l3 = l + 0.3963377774 * a + 0.2158037573 * bLab;
  const m3 = l - 0.1055613458 * a - 0.0638541728 * bLab;
  const s3 = l - 0.0894841775 * a - 1.291485548 * bLab;
  const l_ = l3 * l3 * l3;
  const m_ = m3 * m3 * m3;
  const s_ = s3 * s3 * s3;
  const lr = 4.0767416621 * l_ - 3.3077115913 * m_ + 0.2309699292 * s_;
  const lg = -1.2684380046 * l_ + 2.6097574011 * m_ - 0.3413193965 * s_;
  const lb = -0.0041960863 * l_ - 0.7034186147 * m_ + 1.707614701 * s_;
  return [linearToSrgb(lr), linearToSrgb(lg), linearToSrgb(lb)];
}
function pixelsRgbToOklchScaled(pixels, gamut = "srgb") {
  const out = new Array(pixels.length);
  for (let i = 0; i < pixels.length; i++) {
    const [r, g, b] = pixels[i];
    const { l, c, h } = rgbToOklch(r, g, b, gamut);
    out[i] = [
      Math.round(l * 255),
      Math.round(c / 0.4 * 255),
      Math.round(h / 360 * 255)
    ];
  }
  return out;
}
function paletteOklchScaledToRgb(colors, gamut = "srgb") {
  return colors.map(({ color: [ls, cs, hs], population }) => {
    const l = ls / 255;
    const c = cs / 255 * 0.4;
    const h = hs / 255 * 360;
    return { color: oklchToRgb(l, c, h, gamut), population };
  });
}
function p3ToSrgb(r, g, b) {
  const [lr, lg, lb] = mat3Apply(
    LINEAR_P3_TO_LINEAR_SRGB,
    srgbToLinear(r),
    srgbToLinear(g),
    srgbToLinear(b)
  );
  return [linearToSrgb(lr), linearToSrgb(lg), linearToSrgb(lb)];
}
function srgbToP3(r, g, b) {
  const [lr, lg, lb] = mat3Apply(
    LINEAR_SRGB_TO_LINEAR_P3,
    srgbToLinear(r),
    srgbToLinear(g),
    srgbToLinear(b)
  );
  return [linearToSrgb(lr), linearToSrgb(lg), linearToSrgb(lb)];
}
var GAMUT_EPS = 1e-3;
function isOutOfSrgbGamut(r, g, b) {
  const [lr, lg, lb] = mat3Apply(
    LINEAR_P3_TO_LINEAR_SRGB,
    srgbToLinear(r),
    srgbToLinear(g),
    srgbToLinear(b)
  );
  return lr < -GAMUT_EPS || lr > 1 + GAMUT_EPS || lg < -GAMUT_EPS || lg > 1 + GAMUT_EPS || lb < -GAMUT_EPS || lb > 1 + GAMUT_EPS;
}
function relativeLuminance(r, g, b, gamut = "srgb") {
  const lr = srgbToLinear(r);
  const lg = srgbToLinear(g);
  const lb = srgbToLinear(b);
  const [wr, wg, wb] = gamut === "display-p3" ? LINEAR_P3_TO_XYZ[1] : SRGB_LUMA;
  return wr * lr + wg * lg + wb * lb;
}
function rgbToHsl(r, g, b) {
  const r1 = r / 255;
  const g1 = g / 255;
  const b1 = b / 255;
  const max = Math.max(r1, g1, b1);
  const min = Math.min(r1, g1, b1);
  const l = (max + min) / 2;
  let h = 0;
  let s = 0;
  if (max !== min) {
    const d = max - min;
    s = l > 0.5 ? d / (2 - max - min) : d / (max + min);
    if (max === r1) {
      h = ((g1 - b1) / d + (g1 < b1 ? 6 : 0)) / 6;
    } else if (max === g1) {
      h = ((b1 - r1) / d + 2) / 6;
    } else {
      h = ((r1 - g1) / d + 4) / 6;
    }
  }
  return {
    h: Math.round(h * 360),
    s: Math.round(s * 100),
    l: Math.round(l * 100)
  };
}
function contrastRatio(l1, l2) {
  const lighter = Math.max(l1, l2);
  const darker = Math.min(l1, l2);
  return (lighter + 0.05) / (darker + 0.05);
}
var ColorImpl = class {
  constructor(r, g, b, population, proportion, gamut = "srgb") {
    this._r = r;
    this._g = g;
    this._b = b;
    this.gamut = gamut;
    this.population = population;
    this.proportion = proportion;
  }
  /** Channels gamut-mapped to sRGB (identity when already sRGB). */
  get srgb() {
    if (!this._srgb) {
      this._srgb = this.gamut === "display-p3" ? p3ToSrgb(this._r, this._g, this._b) : [this._r, this._g, this._b];
    }
    return this._srgb;
  }
  rgb(gamut = "srgb") {
    if (gamut === this.gamut) {
      return { r: this._r, g: this._g, b: this._b };
    }
    const [r, g, b] = gamut === "display-p3" ? srgbToP3(this._r, this._g, this._b) : this.srgb;
    return { r, g, b };
  }
  hex() {
    const [r, g, b] = this.srgb;
    const toHex = (n2) => n2.toString(16).padStart(2, "0");
    return `#${toHex(r)}${toHex(g)}${toHex(b)}`;
  }
  hsl() {
    if (!this._hsl) {
      const [r, g, b] = this.srgb;
      this._hsl = rgbToHsl(r, g, b);
    }
    return this._hsl;
  }
  oklch() {
    if (!this._oklch) {
      this._oklch = rgbToOklch(this._r, this._g, this._b, this.gamut);
    }
    return this._oklch;
  }
  css(format) {
    if (format === void 0) {
      if (this.gamut === "display-p3") {
        const f = (n2) => +(n2 / 255).toFixed(4);
        return `color(display-p3 ${f(this._r)} ${f(this._g)} ${f(this._b)})`;
      }
      format = "rgb";
    }
    switch (format) {
      case "hsl": {
        const { h, s, l } = this.hsl();
        return `hsl(${h}, ${s}%, ${l}%)`;
      }
      case "oklch": {
        const { l, c, h } = this.oklch();
        return `oklch(${l.toFixed(3)} ${c.toFixed(3)} ${h.toFixed(1)})`;
      }
      case "rgb":
      default: {
        const [r, g, b] = this.srgb;
        return `rgb(${r}, ${g}, ${b})`;
      }
    }
  }
  array() {
    return [...this.srgb];
  }
  toString() {
    return this.hex();
  }
  get textColor() {
    return this.isDark ? "#ffffff" : "#000000";
  }
  get luminance() {
    if (this._luminance === void 0) {
      this._luminance = relativeLuminance(this._r, this._g, this._b, this.gamut);
    }
    return this._luminance;
  }
  get isDark() {
    return this.luminance <= 0.179;
  }
  get isLight() {
    return !this.isDark;
  }
  get contrast() {
    if (!this._contrast) {
      const lum = this.luminance;
      const white = contrastRatio(lum, 1);
      const black = contrastRatio(lum, 0);
      const foreground = this.isDark ? createColor(255, 255, 255, 0, 0) : createColor(0, 0, 0, 0, 0);
      this._contrast = {
        white: Math.round(white * 100) / 100,
        black: Math.round(black * 100) / 100,
        foreground
      };
    }
    return this._contrast;
  }
};
function createColor(r, g, b, population, proportion = 0, gamut = "srgb") {
  return new ColorImpl(r, g, b, population, proportion, gamut);
}
function checkFraction(value, name) {
  if (typeof value !== "number" || !Number.isFinite(value)) {
    throw new Error(
      `region.${name} must be a finite number between 0 and 1 (received ${String(value)})`
    );
  }
  if (value < 0 || value > 1) {
    throw new Error(
      `region.${name} must be between 0 and 1 (received ${value}). Region coordinates are fractions of the image size, not pixels.`
    );
  }
  return value;
}
function validateRegion(region) {
  if (region === null || typeof region !== "object") {
    throw new Error(
      "region must be an object of the form { x, y, width, height } with values between 0 and 1"
    );
  }
  const x2 = checkFraction(region.x, "x");
  const y = checkFraction(region.y, "y");
  const width = checkFraction(region.width, "width");
  const height = checkFraction(region.height, "height");
  if (width <= 0 || height <= 0) {
    throw new Error(
      `region.width and region.height must be greater than 0 (received ${width} and ${height})`
    );
  }
  const clampedWidth = Math.min(width, 1 - x2);
  const clampedHeight = Math.min(height, 1 - y);
  if (clampedWidth <= 0 || clampedHeight <= 0) {
    throw new Error(
      `region is outside the image: x=${x2}, y=${y} leaves no area to sample`
    );
  }
  return { x: x2, y, width: clampedWidth, height: clampedHeight };
}
function regionToPixelRect(region, width, height) {
  const { x: x2, y, width: w, height: h } = validateRegion(region);
  const left = Math.min(Math.max(Math.round(x2 * width), 0), Math.max(width - 1, 0));
  const top = Math.min(Math.max(Math.round(y * height), 0), Math.max(height - 1, 0));
  const rectWidth = Math.min(Math.max(Math.round(w * width), 1), width - left);
  const rectHeight = Math.min(Math.max(Math.round(h * height), 1), height - top);
  return { left, top, width: rectWidth, height: rectHeight };
}
function allocateLike(source, length) {
  return source instanceof Uint8ClampedArray ? new Uint8ClampedArray(length) : new Uint8Array(length);
}
function cropPixelData(pixels, region) {
  if (!region) return pixels;
  const { width, height } = pixels;
  if (!width || !height) return pixels;
  const rect = regionToPixelRect(region, width, height);
  if (rect.left === 0 && rect.top === 0 && rect.width === width && rect.height === height) {
    return pixels;
  }
  const rowBytes = rect.width * 4;
  const cropped = allocateLike(pixels.data, rowBytes * rect.height);
  for (let row = 0; row < rect.height; row++) {
    const srcStart = ((rect.top + row) * width + rect.left) * 4;
    cropped.set(pixels.data.subarray(srcStart, srcStart + rowBytes), row * rowBytes);
  }
  return {
    data: cropped,
    width: rect.width,
    height: rect.height,
    colorSpace: pixels.colorSpace
  };
}
function validateOptions(options) {
  let { colorCount, quality } = options;
  if (typeof colorCount === "undefined" || !Number.isInteger(colorCount)) {
    colorCount = 10;
  } else if (colorCount === 1) {
    throw new Error(
      "colorCount should be between 2 and 20. To get one color, call getColor() instead of getPalette()"
    );
  } else {
    colorCount = Math.max(colorCount, 2);
    colorCount = Math.min(colorCount, 20);
  }
  if (typeof quality === "undefined" || !Number.isInteger(quality) || quality < 1) {
    quality = 10;
  }
  const ignoreWhite = options.ignoreWhite !== void 0 ? !!options.ignoreWhite : true;
  const whiteThreshold = typeof options.whiteThreshold === "number" ? options.whiteThreshold : 250;
  const alphaThreshold = typeof options.alphaThreshold === "number" ? options.alphaThreshold : 125;
  const minSaturation = typeof options.minSaturation === "number" ? Math.max(0, Math.min(1, options.minSaturation)) : 0;
  const colorSpace = options.colorSpace ?? "oklch";
  const gamut = options.gamut ?? "srgb";
  const region = options.region !== void 0 ? validateRegion(options.region) : void 0;
  return {
    colorCount,
    quality,
    ignoreWhite,
    whiteThreshold,
    alphaThreshold,
    minSaturation,
    colorSpace,
    gamut,
    region
  };
}
function resolveOutputGamut(pixelArray, nativeGamut, requested) {
  if (requested === "srgb") return "srgb";
  if (nativeGamut !== "display-p3") return "srgb";
  if (requested === "auto") {
    return pixelArray.some(([r, g, b]) => isOutOfSrgbGamut(r, g, b)) ? "display-p3" : "srgb";
  }
  return "display-p3";
}
function createPixelArray(data, pixelCount, quality, filterOptions) {
  const {
    ignoreWhite = true,
    whiteThreshold = 250,
    alphaThreshold = 125,
    minSaturation = 0
  } = filterOptions;
  const pixelArray = [];
  for (let i = 0; i < pixelCount; i += quality) {
    const offset = i * 4;
    const r = data[offset];
    const g = data[offset + 1];
    const b = data[offset + 2];
    const a = data[offset + 3];
    if (a !== void 0 && a < alphaThreshold) continue;
    if (ignoreWhite && r > whiteThreshold && g > whiteThreshold && b > whiteThreshold)
      continue;
    if (minSaturation > 0) {
      const max = Math.max(r, g, b);
      if (max === 0 || (max - Math.min(r, g, b)) / max < minSaturation)
        continue;
    }
    pixelArray.push([r, g, b]);
  }
  return pixelArray;
}
function computeFallbackColor(data, pixelCount, quality) {
  let rTotal = 0;
  let gTotal = 0;
  let bTotal = 0;
  let count = 0;
  for (let i = 0; i < pixelCount; i += quality) {
    const offset = i * 4;
    rTotal += data[offset];
    gTotal += data[offset + 1];
    bTotal += data[offset + 2];
    count++;
  }
  if (count === 0) return null;
  return [
    Math.round(rTotal / count),
    Math.round(gTotal / count),
    Math.round(bTotal / count)
  ];
}
function extractPalette(data, width, height, opts, quantizer, pixelColorSpace = "srgb") {
  const pixelCount = width * height;
  const filterOptions = {
    ignoreWhite: opts.ignoreWhite,
    whiteThreshold: opts.whiteThreshold,
    alphaThreshold: opts.alphaThreshold,
    minSaturation: opts.minSaturation
  };
  let pixelArray = createPixelArray(data, pixelCount, opts.quality, filterOptions);
  if (pixelArray.length === 0) {
    pixelArray = createPixelArray(data, pixelCount, opts.quality, {
      ...filterOptions,
      ignoreWhite: false
    });
  }
  if (pixelArray.length === 0) {
    pixelArray = createPixelArray(data, pixelCount, opts.quality, {
      ...filterOptions,
      ignoreWhite: false,
      alphaThreshold: 0
    });
  }
  const nativeGamut = pixelColorSpace;
  const outputGamut = resolveOutputGamut(pixelArray, nativeGamut, opts.gamut);
  const toOutput = (c) => nativeGamut === outputGamut ? c : p3ToSrgb(c[0], c[1], c[2]);
  let quantized;
  const seenColors = /* @__PURE__ */ new Set();
  const uniqueColors = [];
  for (const color of pixelArray) {
    const key = color.join(",");
    if (!seenColors.has(key)) {
      seenColors.add(key);
      uniqueColors.push(color);
      if (uniqueColors.length > opts.colorCount) break;
    }
  }
  if (uniqueColors.length <= opts.colorCount) {
    const countMap = /* @__PURE__ */ new Map();
    for (const color of pixelArray) {
      const key = color.join(",");
      countMap.set(key, (countMap.get(key) || 0) + 1);
    }
    quantized = uniqueColors.map((color) => ({
      color,
      population: countMap.get(color.join(","))
    }));
  } else if (opts.colorSpace === "oklch") {
    const scaled = pixelsRgbToOklchScaled(pixelArray, nativeGamut);
    quantized = paletteOklchScaledToRgb(
      quantizer.quantize(scaled, opts.colorCount),
      nativeGamut
    );
  } else {
    quantized = quantizer.quantize(pixelArray, opts.colorCount);
  }
  if (quantized.length > 0) {
    const totalPopulation = quantized.reduce((sum, q) => sum + q.population, 0);
    return quantized.map(({ color, population }) => {
      const [r2, g2, b2] = toOutput(color);
      return createColor(
        r2,
        g2,
        b2,
        population,
        totalPopulation > 0 ? population / totalPopulation : 0,
        outputGamut
      );
    });
  }
  const fallback = computeFallbackColor(data, pixelCount, opts.quality);
  if (!fallback) return null;
  const [r, g, b] = toOutput(fallback);
  return [createColor(r, g, b, 1, 1, outputGamut)];
}
var WHITE = createColor(255, 255, 255, 0);
var BLACK = createColor(0, 0, 0, 0);
var SIGBITS = 5;
var RSHIFT = 8 - SIGBITS;
var MAX_ITERATIONS = 1e3;
var FRACT_BY_POPULATIONS = 0.75;
var HISTO_SIZE = 1 << 3 * SIGBITS;
function getColorIndex(r, g, b) {
  return (r << 2 * SIGBITS) + (g << SIGBITS) + b;
}
var VBox = class _VBox {
  constructor(r1, r2, g1, g2, b1, b2, histo) {
    this.r1 = r1;
    this.r2 = r2;
    this.g1 = g1;
    this.g2 = g2;
    this.b1 = b1;
    this.b2 = b2;
    this.histo = histo;
  }
  volume(force = false) {
    if (this._volume === void 0 || force) {
      this._volume = (this.r2 - this.r1 + 1) * (this.g2 - this.g1 + 1) * (this.b2 - this.b1 + 1);
    }
    return this._volume;
  }
  count(force = false) {
    if (this._count === void 0 || force) {
      let npix = 0;
      for (let i = this.r1; i <= this.r2; i++) {
        for (let j = this.g1; j <= this.g2; j++) {
          for (let k = this.b1; k <= this.b2; k++) {
            npix += this.histo[getColorIndex(i, j, k)] || 0;
          }
        }
      }
      this._count = npix;
    }
    return this._count;
  }
  copy() {
    return new _VBox(this.r1, this.r2, this.g1, this.g2, this.b1, this.b2, this.histo);
  }
  avg(force = false) {
    if (this._avg === void 0 || force) {
      const mult = 1 << RSHIFT;
      if (this.r1 === this.r2 && this.g1 === this.g2 && this.b1 === this.b2) {
        this._avg = [
          this.r1 << RSHIFT,
          this.g1 << RSHIFT,
          this.b1 << RSHIFT
        ];
      } else {
        let ntot = 0;
        let rsum = 0;
        let gsum = 0;
        let bsum = 0;
        for (let i = this.r1; i <= this.r2; i++) {
          for (let j = this.g1; j <= this.g2; j++) {
            for (let k = this.b1; k <= this.b2; k++) {
              const hval = this.histo[getColorIndex(i, j, k)] || 0;
              ntot += hval;
              rsum += hval * (i + 0.5) * mult;
              gsum += hval * (j + 0.5) * mult;
              bsum += hval * (k + 0.5) * mult;
            }
          }
        }
        if (ntot) {
          this._avg = [
            ~~(rsum / ntot),
            ~~(gsum / ntot),
            ~~(bsum / ntot)
          ];
        } else {
          this._avg = [
            ~~(mult * (this.r1 + this.r2 + 1) / 2),
            ~~(mult * (this.g1 + this.g2 + 1) / 2),
            ~~(mult * (this.b1 + this.b2 + 1) / 2)
          ];
        }
      }
    }
    return this._avg;
  }
};
var PQueue = class {
  constructor(comparator) {
    this.comparator = comparator;
    this.contents = [];
    this.sorted = false;
  }
  sort() {
    this.contents.sort(this.comparator);
    this.sorted = true;
  }
  push(item) {
    this.contents.push(item);
    this.sorted = false;
  }
  peek(index) {
    if (!this.sorted) this.sort();
    return this.contents[index ?? this.contents.length - 1];
  }
  pop() {
    if (!this.sorted) this.sort();
    return this.contents.pop();
  }
  size() {
    return this.contents.length;
  }
  map(fn) {
    return this.contents.map(fn);
  }
};
function getHisto(pixels) {
  const histo = new Uint32Array(HISTO_SIZE);
  for (const pixel of pixels) {
    const rval = pixel[0] >> RSHIFT;
    const gval = pixel[1] >> RSHIFT;
    const bval = pixel[2] >> RSHIFT;
    histo[getColorIndex(rval, gval, bval)]++;
  }
  return histo;
}
function vboxFromPixels(pixels, histo) {
  let rmin = 1e6;
  let rmax = 0;
  let gmin = 1e6;
  let gmax = 0;
  let bmin = 1e6;
  let bmax = 0;
  for (const pixel of pixels) {
    const rval = pixel[0] >> RSHIFT;
    const gval = pixel[1] >> RSHIFT;
    const bval = pixel[2] >> RSHIFT;
    if (rval < rmin) rmin = rval;
    else if (rval > rmax) rmax = rval;
    if (gval < gmin) gmin = gval;
    else if (gval > gmax) gmax = gval;
    if (bval < bmin) bmin = bval;
    else if (bval > bmax) bmax = bval;
  }
  return new VBox(rmin, rmax, gmin, gmax, bmin, bmax, histo);
}
function medianCutApply(histo, vbox) {
  if (!vbox.count()) return void 0;
  if (vbox.count() === 1) return [vbox.copy(), null];
  const rw = vbox.r2 - vbox.r1 + 1;
  const gw = vbox.g2 - vbox.g1 + 1;
  const bw = vbox.b2 - vbox.b1 + 1;
  const maxw = Math.max(rw, gw, bw);
  let total = 0;
  const partialsum = [];
  const lookaheadsum = [];
  if (maxw === rw) {
    for (let i = vbox.r1; i <= vbox.r2; i++) {
      let sum = 0;
      for (let j = vbox.g1; j <= vbox.g2; j++) {
        for (let k = vbox.b1; k <= vbox.b2; k++) {
          sum += histo[getColorIndex(i, j, k)] || 0;
        }
      }
      total += sum;
      partialsum[i] = total;
    }
  } else if (maxw === gw) {
    for (let i = vbox.g1; i <= vbox.g2; i++) {
      let sum = 0;
      for (let j = vbox.r1; j <= vbox.r2; j++) {
        for (let k = vbox.b1; k <= vbox.b2; k++) {
          sum += histo[getColorIndex(j, i, k)] || 0;
        }
      }
      total += sum;
      partialsum[i] = total;
    }
  } else {
    for (let i = vbox.b1; i <= vbox.b2; i++) {
      let sum = 0;
      for (let j = vbox.r1; j <= vbox.r2; j++) {
        for (let k = vbox.g1; k <= vbox.g2; k++) {
          sum += histo[getColorIndex(j, k, i)] || 0;
        }
      }
      total += sum;
      partialsum[i] = total;
    }
  }
  partialsum.forEach((d, i) => {
    lookaheadsum[i] = total - d;
  });
  function doCut(color) {
    const dim1 = color + "1";
    const dim2 = color + "2";
    for (let i = vbox[dim1]; i <= vbox[dim2]; i++) {
      if (partialsum[i] > total / 2) {
        const vbox1 = vbox.copy();
        const vbox2 = vbox.copy();
        const left = i - vbox[dim1];
        const right = vbox[dim2] - i;
        let d2;
        if (left <= right) {
          d2 = Math.min(vbox[dim2] - 1, ~~(i + right / 2));
        } else {
          d2 = Math.max(vbox[dim1], ~~(i - 1 - left / 2));
        }
        while (!partialsum[d2]) d2++;
        let count2 = lookaheadsum[d2];
        while (!count2 && partialsum[d2 - 1]) count2 = lookaheadsum[--d2];
        vbox1[dim2] = d2;
        vbox2[dim1] = vbox1[dim2] + 1;
        return [vbox1, vbox2];
      }
    }
    return void 0;
  }
  if (maxw === rw) return doCut("r");
  if (maxw === gw) return doCut("g");
  return doCut("b");
}
function iterate(pq, target, histo) {
  let ncolors = pq.size();
  let niters = 0;
  while (niters < MAX_ITERATIONS) {
    if (ncolors >= target) return;
    niters++;
    const vbox = pq.pop();
    if (!vbox.count()) {
      pq.push(vbox);
      continue;
    }
    const result = medianCutApply(histo, vbox);
    if (!result || !result[0]) return;
    pq.push(result[0]);
    if (result[1]) {
      pq.push(result[1]);
      ncolors++;
    }
  }
}
function quantize(pixels, maxColors) {
  if (!pixels.length || maxColors < 2 || maxColors > 256) return [];
  const histo = getHisto(pixels);
  const vbox = vboxFromPixels(pixels, histo);
  const pq = new PQueue((a, b) => a.count() - b.count());
  pq.push(vbox);
  iterate(pq, FRACT_BY_POPULATIONS * maxColors, histo);
  const pq2 = new PQueue((a, b) => a.count() * a.volume() - b.count() * b.volume());
  while (pq.size()) {
    pq2.push(pq.pop());
  }
  iterate(pq2, maxColors, histo);
  const results = [];
  while (pq2.size()) {
    const box = pq2.pop();
    results.push({
      color: box.avg(),
      population: box.count()
    });
  }
  return results;
}
var MmcqQuantizer = class {
  async init() {
  }
  quantize(pixels, maxColors) {
    return quantize(pixels, maxColors);
  }
};
init_canvas_utils();
var defaultQuantizer = new MmcqQuantizer();
function getPaletteSync(source, options) {
  const opts = validateOptions(options ?? {});
  const quantizer = options?.quantizer ?? defaultQuantizer;
  const pixels = cropPixelData(loadPixelsSync(source, opts.gamut), opts.region);
  return extractPalette(
    pixels.data,
    pixels.width,
    pixels.height,
    opts,
    quantizer,
    pixels.colorSpace ?? "srgb"
  );
}
function loadPixelsSync(source, gamut) {
  if (typeof HTMLImageElement !== "undefined" && source instanceof HTMLImageElement) {
    return loadFromImage(source, gamut);
  }
  if (typeof HTMLCanvasElement !== "undefined" && source instanceof HTMLCanvasElement) {
    return readFromContext(source.getContext("2d"), source.width, source.height, gamut);
  }
  if (typeof ImageData !== "undefined" && source instanceof ImageData) {
    return {
      data: source.data,
      width: source.width,
      height: source.height,
      colorSpace: source.colorSpace ?? "srgb"
    };
  }
  if (typeof HTMLVideoElement !== "undefined" && source instanceof HTMLVideoElement) {
    return loadFromVideo(source, gamut);
  }
  if (typeof ImageBitmap !== "undefined" && source instanceof ImageBitmap) {
    return readViaCanvas(
      source.width,
      source.height,
      gamut,
      (ctx) => ctx.drawImage(source, 0, 0)
    );
  }
  if (typeof OffscreenCanvas !== "undefined" && source instanceof OffscreenCanvas) {
    const ctx = source.getContext("2d");
    if (!ctx) {
      throw new Error("Could not get 2D context from OffscreenCanvas.");
    }
    return readFromContext(ctx, source.width, source.height, gamut);
  }
  throw new Error(
    "Unsupported source type. Expected HTMLImageElement, HTMLCanvasElement, HTMLVideoElement, ImageData, ImageBitmap, or OffscreenCanvas."
  );
}
function loadFromImage(img, gamut) {
  if (!img.complete) {
    throw new Error(
      'Image has not finished loading. Wait for the "load" event before calling getColorSync/getPaletteSync.'
    );
  }
  if (!img.naturalWidth) {
    throw new Error(
      "Image has no dimensions. It may not have loaded successfully."
    );
  }
  return readViaCanvas(
    img.naturalWidth,
    img.naturalHeight,
    gamut,
    (ctx) => ctx.drawImage(img, 0, 0, img.naturalWidth, img.naturalHeight)
  );
}
function loadFromVideo(video, gamut) {
  if (video.readyState < 2) {
    throw new Error(
      'Video is not ready. Wait for the "loadeddata" or "canplay" event before calling getColorSync/getPaletteSync.'
    );
  }
  const width = video.videoWidth;
  const height = video.videoHeight;
  if (!width || !height) {
    throw new Error(
      "Video has no dimensions. It may not have loaded successfully."
    );
  }
  return readViaCanvas(
    width,
    height,
    gamut,
    (ctx) => ctx.drawImage(video, 0, 0, width, height)
  );
}

// src/components/ambiance/ambiance.ts
var SAMPLE_SIZE = 64;
var MIN_PROPORTION = 0.02;
var MIN_EXTREME_PROPORTION = 0.01;
var PROPERTY_NAMES = ["1", "2", "3", "4", "5", "accent", "lightest", "darkest"];
var MIN_ACCENT_CHROMA = 0.03;
var ACCENT_TIE_RATIO = 0.9;
var MERGE_DISTANCE = 0.04;
var ALPHA_THRESHOLD = 125;
var canvas;
var stepCanvas;
function readPixels(img) {
  canvas ?? (canvas = document.createElement("canvas"));
  const context = canvas.getContext("2d", { willReadFrequently: true });
  const scale = Math.min(1, SAMPLE_SIZE / Math.max(img.naturalWidth, img.naturalHeight));
  const width = Math.max(1, Math.round(img.naturalWidth * scale));
  const height = Math.max(1, Math.round(img.naturalHeight * scale));
  let source = img;
  if (scale < 0.25) {
    stepCanvas ?? (stepCanvas = document.createElement("canvas"));
    stepCanvas.width = width * 4;
    stepCanvas.height = height * 4;
    stepCanvas.getContext("2d").drawImage(img, 0, 0, stepCanvas.width, stepCanvas.height);
    source = stepCanvas;
  }
  canvas.width = width;
  canvas.height = height;
  context.drawImage(source, 0, 0, width, height);
  try {
    return context.getImageData(0, 0, width, height);
  } catch (error) {
    canvas = stepCanvas = void 0;
    throw error;
  }
}
function isCrossOriginWithoutCors(img) {
  const { origin, protocol } = new URL(img.currentSrc, location.href);
  return !img.crossOrigin && protocol !== "data:" && origin !== location.origin;
}
function oklabDistance(first, second) {
  const toOklab = (color) => {
    const { l, c, h } = color.oklch();
    const radians = h * Math.PI / 180;
    return [l, c * Math.cos(radians), c * Math.sin(radians)];
  };
  const [l1, a1, b1] = toOklab(first);
  const [l2, a2, b2] = toOklab(second);
  return Math.hypot(l1 - l2, a1 - a2, b1 - b2);
}
function mergeSimilar(colors) {
  const merged = [];
  for (const color of colors.sort((a, b) => b.population - a.population)) {
    const index = merged.findIndex((kept2) => oklabDistance(kept2, color) < MERGE_DISTANCE);
    const kept = merged[index];
    if (kept) {
      const { r, g, b } = kept.rgb(kept.gamut);
      const population = kept.population + color.population;
      merged[index] = createColor(r, g, b, population, kept.proportion + color.proportion, kept.gamut);
    } else {
      merged.push(color);
    }
  }
  return merged.sort((a, b) => b.proportion - a.proportion);
}
function toEntry(color) {
  return { color: color.hex(), on: color.textColor, proportion: color.proportion };
}
function hasOpaquePixels({ data }) {
  for (let i = 3; i < data.length; i += 4) {
    if (data[i] >= ALPHA_THRESHOLD) return true;
  }
  return false;
}
var WaAmbiance = class extends WebAwesomeElement {
  constructor() {
    super();
    this.runId = 0;
    this.source = null;
    this.colors = [];
    this.named = null;
    this.handleImageLoad = (event) => {
      if (event.target instanceof HTMLImageElement && event.target === this.source) {
        this.extract(event.target);
      }
    };
    this.handleImageError = (event) => {
      if (event.target instanceof HTMLImageElement && event.target === this.source) {
        this.runId++;
        this.finish(event.target.currentSrc, () => this.fail());
      }
    };
    if (!o) {
      this.addEventListener("load", this.handleImageLoad, true);
      this.addEventListener("error", this.handleImageError, true);
    }
  }
  /**
   * Up to five extracted colors, most common first. Each has `color` and `on` hex strings, where `on` is black or
   * white, and a `proportion` from 0 to 1 for how much of the image it covers. Empty until colors are available.
   */
  get palette() {
    return this.colors.map((entry) => ({ ...entry }));
  }
  /** The accent color, shaped like a palette entry. Null until colors are available. */
  get accent() {
    return this.named && { ...this.named.accent };
  }
  /** The lightest color, shaped like a palette entry. Null until colors are available. */
  get lightest() {
    return this.named && { ...this.named.lightest };
  }
  /** The darkest color, shaped like a palette entry. Null until colors are available. */
  get darkest() {
    return this.named && { ...this.named.darkest };
  }
  connectedCallback() {
    super.connectedCallback();
    this.observer ?? (this.observer = new MutationObserver((records) => {
      const reloaded = records.some(
        (record) => record.type === "attributes" && record.attributeName !== "data-ambiance-source" && record.target === this.source
      );
      if (reloaded) this.finishedSrc = void 0;
      this.checkSource(reloaded);
    }));
    this.observer.observe(this, {
      childList: true,
      subtree: true,
      attributes: true,
      attributeFilter: ["src", "srcset", "data-ambiance-source"]
    });
    this.checkSource(true);
  }
  disconnectedCallback() {
    super.disconnectedCallback();
    this.observer?.disconnect();
    this.runId++;
  }
  /**
   * Returns the first marked image inside, at any depth, or else the first image. Skips images that belong to a nested
   * ambiance.
   */
  findSource() {
    const images = [...this.querySelectorAll("img")].filter((img) => img.closest("wa-ambiance") === this);
    return images.find((img) => img.hasAttribute("data-ambiance-source")) ?? images[0] ?? null;
  }
  /**
   * Finds the current source and reads it if it has finished loading. Otherwise its load event reads it. Unrelated
   * changes to the content are ignored unless forced.
   */
  checkSource(force = false) {
    const img = this.findSource();
    const changed = img !== this.source;
    if (changed) {
      this.source = img;
      this.finishedSrc = void 0;
    }
    if (!changed && !force) return;
    if (!img) {
      this.runId++;
      this.reset();
    } else if (img.complete) {
      this.extract(img);
    }
  }
  /** Runs the callback unless this image source already finished, so each load emits one event. */
  finish(src, callback) {
    if (src === this.finishedSrc) return;
    this.finishedSrc = src;
    callback();
  }
  async extract(img) {
    const runId = ++this.runId;
    await img.decode().catch(() => {
    });
    if (runId !== this.runId || !this.isConnected || img !== this.source || !img.complete) return;
    this.finish(img.currentSrc, () => {
      if (img.currentSrc) {
        this.read(img);
      } else {
        this.reset();
      }
    });
  }
  read(img) {
    if (isCrossOriginWithoutCors(img)) {
      this.fail();
      return;
    }
    let colors = null;
    try {
      const pixels = readPixels(img);
      if (!hasOpaquePixels(pixels)) {
        this.reset();
        return;
      }
      colors = getPaletteSync(pixels, {
        colorCount: 16,
        quality: 1,
        colorSpace: "oklch",
        ignoreWhite: false
      });
    } catch {
    }
    if (!colors?.length) {
      this.fail();
      return;
    }
    colors = mergeSimilar(colors);
    const candidates = colors.filter((color) => color.proportion >= MIN_PROPORTION);
    const maxChroma = Math.max(...candidates.map((color) => color.oklch().c));
    const vivid = candidates.find((color) => color.oklch().c >= maxChroma * ACCENT_TIE_RATIO);
    const accent = vivid.oklch().c >= MIN_ACCENT_CHROMA ? vivid : colors[0];
    const byLightness = colors.filter((color) => color.proportion >= MIN_EXTREME_PROPORTION).sort((a, b) => a.oklch().l - b.oklch().l);
    const top = colors.slice(0, 5);
    const slots = [0, 1, 2, 3, 4].map((index) => top[Math.min(index, top.length - 1)]);
    const lightest = byLightness[byLightness.length - 1];
    const darkest = byLightness[0];
    [...slots, accent, lightest, darkest].forEach((color, index) => {
      this.style.setProperty(`--ambiance-${PROPERTY_NAMES[index]}`, color.hex());
      this.style.setProperty(`--ambiance-on-${PROPERTY_NAMES[index]}`, color.textColor);
    });
    this.colors = top.map(toEntry);
    this.named = { accent: toEntry(accent), lightest: toEntry(lightest), darkest: toEntry(darkest) };
    this.customStates.set("error", false);
    this.customStates.set("loaded", true);
    this.dispatchEvent(new WaLoadEvent());
  }
  /** Removes extracted colors so the defaults return. */
  reset() {
    for (const name of PROPERTY_NAMES) {
      this.style.removeProperty(`--ambiance-${name}`);
      this.style.removeProperty(`--ambiance-on-${name}`);
    }
    this.colors = [];
    this.named = null;
    this.customStates.set("loaded", false);
    this.customStates.set("error", false);
  }
  fail() {
    this.reset();
    this.customStates.set("error", true);
    this.dispatchEvent(new WaErrorEvent());
  }
  render() {
    return x`<slot></slot>`;
  }
};
WaAmbiance.css = ambiance_styles_default;
__decorateClass([
  n({ reflect: true })
], WaAmbiance.prototype, "recolor", 2);
WaAmbiance = __decorateClass([
  t("wa-ambiance")
], WaAmbiance);

export {
  WaAmbiance
};
