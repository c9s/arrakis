import {
  BufferAttribute,
  Color,
  DataTexture,
  DoubleSide,
  FloatType,
  GLSL3,
  Group,
  InstancedBufferGeometry,
  LineBasicMaterial,
  LineSegments,
  BufferGeometry,
  Mesh,
  MeshBasicMaterial,
  NearestFilter,
  PerspectiveCamera,
  PlaneGeometry,
  RawShaderMaterial,
  Raycaster,
  RedFormat,
  Scene,
  Vector2,
  Vector3,
  WebGLRenderer,
} from "three";
import { OrbitControls } from "three/addons/controls/OrbitControls.js";

import { scaled, type LiquidityView, type Scale } from "./liquidity";

// The liquidity wave in WebGL. World axes: x is time, 0 now and -WIDTH the
// oldest column; z is price, the trades' lane around 0, asks behind it and
// bids in front; y is amount. Bars are one instanced box each for books and
// trades: the vertex shader looks its height up in the view's ring texture,
// so sliding costs one uniform a frame and new data one small upload.

const WIDTH = 14;
const SIDE = 3.4;
const LANE = 1.4;
const HEIGHT = 1.7;
const EDGE = LANE / 2 + SIDE;
/** Where the price axis is written, right of the bars. */
const AXIS = 1.5;

/** Matches globals.css: --bg, --down, --up; trades are apart from both. */
export const COLORS = { ask: "#ff6b6b", bid: "#3fd68f", buy: "#4c9aff", sell: "#ffb454", unknown: "#2a3340" } as const;

const SCALE_CODE: Record<Scale, number> = { linear: 0, sqrt: 1, log: 2 };

const VERTEX = /* glsl */ `
precision highp float;
precision highp int;
precision highp sampler2D;
in vec3 position;   // unit box: x, z in 0..1, y 0 or 1
in float shade;     // per face
uniform mat4 projectionMatrix, modelViewMatrix;
uniform sampler2D data;
uniform int columns, rows, newest, scaling;
uniform float phase, peak, rowDepth, rowFill, rowStart;
uniform ivec2 hover;
uniform vec3 colorA, colorB, unknownColor;
out vec3 vColor;

float scaled(float s) {
  s = clamp(s, 0.0, 1.0);
  if (scaling == 0) return s;
  if (scaling == 1) return sqrt(s);
  return log(1.0 + 999.0 * s) / log(1000.0);
}

void main() {
  int row = gl_InstanceID % (rows * 2);
  int slot = gl_InstanceID / (rows * 2);
  float value = texelFetch(data, ivec2(row, slot), 0).r;
  if (value < -1.5 || value == 0.0) { gl_Position = vec4(2.0, 2.0, 2.0, 1.0); vColor = vec3(0.0); return; }

  int age = (newest - slot + columns) % columns;
  float dx = ${WIDTH.toFixed(1)} / float(columns);
  // The column being filled is as wide as the time it has seen, up to now.
  float x0 = min(-(phase + float(age)) * dx, 0.0);
  float x1 = min(-(phase + float(age)) * dx + dx * 0.88, 0.0);
  x0 = max(x0, -${WIDTH.toFixed(1)});
  x1 = max(x1, x0);

  bool second = row >= rows;
  float r = float(second ? row - rows : row);
  float z0 = rowStart + (r + (1.0 - rowFill) * 0.5) * rowDepth;
  float z = z0 + (second ? position.z : 1.0 - position.z) * rowDepth * rowFill;

  float share = value < 0.0 ? 0.0 : scaled(value / max(peak, 1e-9));
  // A new column rises into place.
  float rise = age == 0 ? smoothstep(0.0, 0.7, phase) : 1.0;
  float h = value < 0.0 ? 0.004 : max(share * ${HEIGHT.toFixed(1)} * rise, 0.006);

  vec3 base = second ? colorB : colorA;
  vec3 color = value < 0.0 ? unknownColor : mix(base * 0.3, base, smoothstep(0.0, 0.75, share));
  color = mix(color, vec3(1.0), 0.45 * smoothstep(0.6, 1.0, share));
  if (hover == ivec2(row, slot)) color = vec3(1.0);
  vColor = color * shade * mix(0.72, 1.0, position.y);
  gl_Position = projectionMatrix * modelViewMatrix * vec4(mix(x0, x1, position.x), h * position.y, second ? z : -z, 1.0);
}
`;

export const FRAGMENT = /* glsl */ `
precision highp float;
in vec3 vColor;
out vec4 color;
void main() { color = vec4(vColor, 1.0); }
`;

/** A unit box without its bottom, a shade per face. */
export function box(instances: number): InstancedBufferGeometry {
  const faces: { shade: number; corners: [number, number, number][] }[] = [
    { shade: 1, corners: [[0, 1, 0], [0, 1, 1], [1, 1, 1], [1, 1, 0]] },
    { shade: 0.78, corners: [[0, 0, 1], [1, 0, 1], [1, 1, 1], [0, 1, 1]] },
    { shade: 0.6, corners: [[0, 0, 0], [0, 1, 0], [1, 1, 0], [1, 0, 0]] },
    { shade: 0.62, corners: [[1, 0, 0], [1, 1, 0], [1, 1, 1], [1, 0, 1]] },
    { shade: 0.5, corners: [[0, 0, 0], [0, 0, 1], [0, 1, 1], [0, 1, 0]] },
  ];
  const position: number[] = [];
  const shade: number[] = [];
  const index: number[] = [];
  faces.forEach((f, i) => {
    for (const c of f.corners) position.push(...c);
    shade.push(f.shade, f.shade, f.shade, f.shade);
    index.push(i * 4, i * 4 + 1, i * 4 + 2, i * 4, i * 4 + 2, i * 4 + 3);
  });
  const g = new InstancedBufferGeometry();
  g.setAttribute("position", new BufferAttribute(new Float32Array(position), 3));
  g.setAttribute("shade", new BufferAttribute(new Float32Array(shade), 1));
  g.setIndex(index);
  g.instanceCount = instances;
  return g;
}

interface Bars {
  mesh: Mesh<InstancedBufferGeometry, RawShaderMaterial>;
  texture: DataTexture;
}

function bars(
  data: Float32Array<ArrayBuffer>,
  columns: number,
  rows: number,
  layout: { rowDepth: number; rowFill: number; rowStart: number; a: string; b: string },
): Bars {
  const texture = new DataTexture(data, rows * 2, columns, RedFormat, FloatType);
  texture.minFilter = texture.magFilter = NearestFilter;
  texture.unpackAlignment = 4;
  texture.needsUpdate = true;
  // Raw sRGB values: this shader writes to the canvas as they are.
  const rgb = (hex: string) => new Color().setStyle(hex, "srgb-linear");
  const material = new RawShaderMaterial({
    glslVersion: GLSL3,
    vertexShader: VERTEX,
    fragmentShader: FRAGMENT,
    side: DoubleSide,
    uniforms: {
      data: { value: texture },
      columns: { value: columns },
      rows: { value: rows },
      newest: { value: 0 },
      scaling: { value: 1 },
      phase: { value: 0 },
      peak: { value: 1 },
      rowDepth: { value: layout.rowDepth },
      rowFill: { value: layout.rowFill },
      rowStart: { value: layout.rowStart },
      hover: { value: new Vector2(-1, -1) },
      colorA: { value: rgb(layout.a) },
      colorB: { value: rgb(layout.b) },
      unknownColor: { value: rgb(COLORS.unknown) },
    },
  });
  const mesh = new Mesh(box(columns * rows * 2), material);
  mesh.frustumCulled = false;
  return { mesh, texture };
}

/** What the pointer is on: a book row or a trade bar of one column. */
export type Hit =
  | { kind: "book"; side: "ask" | "bid"; row: number; group: number; amount: number }
  | { kind: "trade"; side: "buy" | "sell"; group: number; amount: number };

/** Text pinned to a point of the scene. */
interface Label {
  element: HTMLElement;
  at: Vector3;
}

/** The prices written on the price axis: the range's ends, the best ask and bid, the mid. */
export type PriceMark = "high" | "ask" | "mid" | "bid" | "low";

export class LiquidityScene {
  private readonly renderer: WebGLRenderer;
  private readonly scene = new Scene();
  private readonly camera = new PerspectiveCamera(32, 1, 0.1, 200);
  private readonly controls: OrbitControls;
  private readonly raycaster = new Raycaster();
  private view?: LiquidityView;
  private book?: Bars;
  private trades?: Bars;
  private marks = new Group();
  private labels: Label[] = [];
  /** Where the prices on the price axis are written. */
  private readonly prices = new Map<PriceMark, HTMLElement>();
  private scale: Scale = "sqrt";
  /** Eased towards the view's peaks, so a big order leaving does not make every bar jump. */
  private peak = 0;
  private tradePeak = 0;
  private phase = 0;
  private lastFrame = 0;
  private touched = false;
  private width = 0;
  private height = 0;

  constructor(
    canvas: HTMLCanvasElement,
    private readonly overlay: HTMLElement,
    maxPixelRatio: number,
  ) {
    this.renderer = new WebGLRenderer({ canvas, antialias: true, powerPreference: "high-performance" });
    this.renderer.setPixelRatio(Math.min(window.devicePixelRatio, maxPixelRatio));
    this.renderer.setClearColor("#0a0e13");
    this.controls = new OrbitControls(this.camera, canvas);
    this.controls.enableDamping = true;
    this.controls.dampingFactor = 0.12;
    this.controls.maxPolarAngle = Math.PI * 0.49; // never from below the floor
    this.controls.minDistance = 3;
    this.controls.maxDistance = 60;
    this.controls.addEventListener("start", () => (this.touched = true));
    this.floor();
    this.scene.add(this.marks);
  }

  private floor(): void {
    const plane = (z: number, depth: number, color: string) => {
      const mesh = new Mesh(new PlaneGeometry(WIDTH, depth), new MeshBasicMaterial({ color }));
      mesh.rotation.x = -Math.PI / 2;
      mesh.position.set(-WIDTH / 2, -0.012, z);
      this.scene.add(mesh);
    };
    plane(-(LANE + SIDE) / 2, SIDE, "#151118");
    plane((LANE + SIDE) / 2, SIDE, "#0f1719");
    plane(0, LANE, "#11161d");
  }

  /** Shows a view `seconds` long: new textures, grid and labels. */
  setView(view: LiquidityView, seconds: number): void {
    for (const b of [this.book, this.trades]) this.drop(b);
    const { columns, rows, bps } = view.options;
    this.view = view;
    this.book = bars(view.book, columns, rows, {
      rowDepth: SIDE / rows,
      rowFill: 0.86,
      rowStart: LANE / 2,
      a: COLORS.ask,
      b: COLORS.bid,
    });
    this.trades = bars(view.trades, columns, 1, { rowDepth: LANE / 2, rowFill: 0.5, rowStart: 0, a: COLORS.buy, b: COLORS.sell });
    this.scene.add(this.book.mesh, this.trades.mesh);
    this.peak = view.peak;
    this.tradePeak = view.tradePeak;
    this.axes(seconds, bps);
  }

  setScale(scale: Scale): void {
    this.scale = scale;
  }

  private axes(seconds: number, bps: number): void {
    this.marks.traverse((o) => {
      if (o instanceof LineSegments) {
        o.geometry.dispose();
        (o.material as LineBasicMaterial).dispose();
      }
    });
    this.marks.clear();
    this.overlay.replaceChildren();
    this.labels = [];
    this.prices.clear();
    const points: number[] = [];
    const steps = seconds >= 300 ? 5 : seconds >= 120 ? 4 : 6;
    for (let i = 0; i <= steps; i++) {
      const x = -(WIDTH * i) / steps;
      points.push(x, 0, -EDGE, x, 0, EDGE);
      const ago = (seconds * i) / steps;
      this.label(i === 0 ? "now" : ago % 60 === 0 ? `−${ago / 60} min` : `−${ago} s`, new Vector3(x, 0, EDGE + 0.4));
    }
    for (const sign of [-1, 1])
      for (const part of [0, 0.5, 1]) {
        const z = sign * (LANE / 2 + SIDE * part);
        points.push(-WIDTH, 0, z, 0, 0, z);
        if (part === 0) continue;
        const element = this.label(`${sign < 0 ? "+" : "−"}${bps * part} bps`, new Vector3(AXIS, 0, z), "start");
        if (part === 1) this.priceUnder(element, sign < 0 ? "high" : "low");
      }
    const geometry = new BufferGeometry();
    geometry.setAttribute("position", new BufferAttribute(new Float32Array(points), 3));
    this.marks.add(new LineSegments(geometry, new LineBasicMaterial({ color: "#2b3646" })));
    this.priceUnder(this.label("ASK", new Vector3(AXIS, 0, -(LANE / 2 + SIDE * 0.2)), "start", COLORS.ask), "ask");
    this.priceUnder(this.label("TRADES", new Vector3(AXIS, 0, 0), "start", COLORS.buy), "mid", "Mid ");
    this.priceUnder(this.label("BID", new Vector3(AXIS, 0, LANE / 2 + SIDE * 0.2), "start", COLORS.bid), "bid");
  }

  private label(text: string, at: Vector3, align: "middle" | "start" = "middle", color?: string): HTMLElement {
    const element = document.createElement("span");
    const title = document.createElement("span");
    title.textContent = text;
    element.append(title);
    element.dataset.align = align;
    if (color) element.style.color = color;
    this.overlay.append(element);
    this.labels.push({ element, at });
    return element;
  }

  /** A second line in a label, for a price that `setPrices` fills in. */
  private priceUnder(label: HTMLElement, mark: PriceMark, name = ""): void {
    const line = document.createElement("div");
    const price = document.createElement("b");
    price.className = "mono";
    price.textContent = "—";
    line.append(name, price);
    label.append(line);
    label.dataset.price = mark;
    this.prices.set(mark, price);
  }

  setPrices(prices: Record<PriceMark, string>): void {
    for (const [mark, element] of this.prices) if (element.textContent !== prices[mark]) element.textContent = prices[mark];
  }

  /** New data is in the view. */
  upload(): void {
    if (this.book) this.book.texture.needsUpdate = true;
    if (this.trades) this.trades.texture.needsUpdate = true;
  }

  /** The view was redone in place: its heights fit at once, as easing stands still while paused. */
  refit(): void {
    this.peak = this.view?.peak ?? 0;
    this.upload();
  }

  /** The starting camera: the whole wave in frame, from the bids' side, a little to the right. */
  resetCamera(): void {
    this.touched = false;
    const narrow = this.width < 700;
    const target = new Vector3(-WIDTH / 2 + (narrow ? 1.7 : 0.95), 0, 0.6);
    const half = Math.tan((this.camera.fov * Math.PI) / 360);
    // Room for the price labels, which take a larger part of a narrow screen.
    const margin = narrow ? 3.3 : 1.65;
    const wide = (WIDTH / 2 + margin) / (half * this.camera.aspect);
    const tall = 4.3 / half;
    const direction = new Vector3(0.1, 1.05, 1).normalize();
    this.camera.position.copy(target).addScaledVector(direction, Math.max(wide, tall * 0.62) + EDGE * 0.6);
    this.controls.target.copy(target);
    this.controls.update();
  }

  private resize(): void {
    const { clientWidth: width, clientHeight: height } = this.renderer.domElement;
    if (!width || !height || (width === this.width && height === this.height)) return;
    this.width = width;
    this.height = height;
    this.renderer.setSize(width, height, false);
    this.camera.aspect = width / height;
    this.camera.updateProjectionMatrix();
    if (!this.touched) this.resetCamera();
  }

  /** Draws the view as it is at `now` (the clock its columns were recorded by). */
  render(now: number, hover: Hit | undefined): void {
    this.resize();
    const { view, book, trades } = this;
    if (!view || !book || !trades || !this.width) return;
    const elapsed = Math.min(0.1, (now - this.lastFrame) / 1000);
    this.lastFrame = now;
    // Below 0 while the newest column has not begun yet at `now`: it has no width then.
    this.phase = Math.min(1, Math.max(-1, now / view.columnMs - view.newest));
    const ease = 1 - Math.exp(-elapsed * 6);
    // Up at once (a bar must not pass full height), down gently.
    this.peak = view.peak >= this.peak ? view.peak : this.peak + (view.peak - this.peak) * ease;
    this.tradePeak = view.tradePeak >= this.tradePeak ? view.tradePeak : this.tradePeak + (view.tradePeak - this.tradePeak) * ease;
    const slot = hover ? view.slot(hover.group) : -1;
    for (const [b, peak, row] of [
      [book, this.peak, hover?.kind === "book" ? hover.row + (hover.side === "bid" ? view.options.rows : 0) : -1],
      [trades, this.tradePeak, hover?.kind === "trade" ? (hover.side === "buy" ? 0 : 1) : -1],
    ] as const) {
      const u = b.mesh.material.uniforms;
      u.newest!.value = view.slot(Math.max(0, view.newest));
      u.phase!.value = this.phase;
      u.peak!.value = peak;
      u.scaling!.value = SCALE_CODE[this.scale];
      (u.hover!.value as Vector2).set(row, slot);
    }
    this.controls.update();
    this.renderer.render(this.scene, this.camera);
    this.place();
  }

  private place(): void {
    const p = new Vector3();
    for (const { element, at } of this.labels) {
      p.copy(at).project(this.camera);
      const hidden = p.z > 1;
      const x = ((p.x + 1) / 2) * this.width;
      const y = ((1 - p.y) / 2) * this.height;
      element.style.transform = `translate(${x.toFixed(1)}px, ${y.toFixed(1)}px)`;
      element.style.visibility = hidden ? "hidden" : "";
    }
  }

  /** The first bar along the ray through a point of the canvas (pixels). */
  pick(x: number, y: number): Hit | undefined {
    const view = this.view;
    if (!view || view.newest < 0 || !this.width) return undefined;
    this.raycaster.setFromCamera(new Vector2((x / this.width) * 2 - 1, 1 - (y / this.height) * 2), this.camera);
    const { origin, direction } = this.raycaster.ray;
    if (direction.y >= 0) return undefined;
    // Walk down from the top of the tallest bar to the floor.
    const start = Math.max(0, (HEIGHT - origin.y) / direction.y);
    const end = -origin.y / direction.y;
    const { rows, columns } = view.options;
    const dx = WIDTH / columns;
    const steps = Math.ceil(((end - start) * Math.hypot(direction.x, direction.z)) / Math.min(dx, SIDE / rows) / 0.5) + 60;
    for (let i = 0; i <= steps; i++) {
      const t = start + ((end - start) * i) / steps;
      const px = origin.x + direction.x * t;
      const pz = origin.z + direction.z * t;
      if (px > 0 || px < -WIDTH || Math.abs(pz) > EDGE) continue;
      const py = origin.y + direction.y * t;
      const group = view.newest - Math.ceil(-px / dx - this.phase);
      if (!view.has(group)) continue;
      const slot = view.slot(group);
      const tall = (amount: number, peak: number) => amount > 0 && py <= scaled(amount / Math.max(peak, 1e-9), this.scale) * HEIGHT;
      if (Math.abs(pz) < LANE / 2) {
        const side = pz < 0 ? "buy" : "sell";
        const amount = view.trades[slot * 2 + (side === "buy" ? 0 : 1)]!;
        const across = Math.abs(pz) / (LANE / 2);
        if (across > 0.25 && across < 0.75 && tall(amount, this.tradePeak)) return { kind: "trade", side, group, amount };
        continue;
      }
      const side = pz < 0 ? "ask" : "bid";
      const row = Math.min(rows - 1, Math.floor((Math.abs(pz) - LANE / 2) / (SIDE / rows)));
      const amount = view.book[slot * rows * 2 + (side === "ask" ? 0 : rows) + row]!;
      if (tall(amount, this.peak) || (i === steps && amount > -2)) return { kind: "book", side, row, group, amount };
    }
    return undefined;
  }

  private drop(b: Bars | undefined): void {
    if (!b) return;
    this.scene.remove(b.mesh);
    b.mesh.geometry.dispose();
    b.mesh.material.dispose();
    b.texture.dispose();
  }

  dispose(): void {
    this.controls.dispose();
    for (const b of [this.book, this.trades]) this.drop(b);
    this.scene.traverse((o) => {
      if (o instanceof Mesh || o instanceof LineSegments) {
        o.geometry.dispose();
        (o.material as MeshBasicMaterial).dispose();
      }
    });
    this.overlay.replaceChildren();
    this.renderer.dispose();
  }
}
