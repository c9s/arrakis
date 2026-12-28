import {
  BufferAttribute,
  BufferGeometry,
  Color,
  DataTexture,
  DoubleSide,
  DynamicDrawUsage,
  FloatType,
  GLSL3,
  Group,
  type InstancedBufferGeometry,
  LineBasicMaterial,
  LineSegments,
  Mesh,
  MeshBasicMaterial,
  NearestFilter,
  PerspectiveCamera,
  PlaneGeometry,
  RawShaderMaterial,
  Raycaster,
  RedFormat,
  RingGeometry,
  Scene,
  Vector2,
  Vector3,
  WebGLRenderer,
} from "three";
import { OrbitControls } from "three/addons/controls/OrbitControls.js";

import { HEAT_COLORS } from "@/dashboards/liquidity/heat.gl";
import { box, FRAGMENT } from "@/dashboards/liquidity/scene";

import { type Bar, heightOf, type HeightScale, type Skyline } from "./skyline";

// The skyline in WebGL. World axes: x is time, 0 now and -WIDTH the oldest;
// z is the lane, the first (largest) at the back; y is dollars. The index
// price is drawn on a wall behind, above the tallest bar so none covers it.

const WIDTH = 14;
const HEIGHT = 2.2;
/** Where the price is on the wall. */
const PRICE_LOW = HEIGHT + 0.3;
const PRICE_HIGH = PRICE_LOW + 0.9;
const WALL = PRICE_HIGH + 0.2;
/** The part of a lane each side's bar takes, and where it starts. */
const FILL = 0.36;
const SIDE_START = [0.1, 0.52] as const;
/** Prices drawn on the wall. */
export const PRICE_STEPS = 240;
/** Bars that may be labelled, and rings at once. */
export const LABELS = 14;
export const RINGS = 12;
export const RING_MS = 1400;

const VERTEX = /* glsl */ `
precision highp float;
precision highp int;
precision highp sampler2D;
in vec3 position;   // unit box: x, z in 0..1, y 0 or 1
in float shade;     // per face
uniform mat4 projectionMatrix, modelViewMatrix;
uniform sampler2D data;
uniform int columns, lanes, newest;
uniform float phase, peak, back, laneDepth;
uniform bool linear;
uniform ivec2 hover;
uniform vec3 buy, sell, missing;
out vec3 vColor;

void main() {
  int row = gl_InstanceID % (lanes * 2);
  int slot = gl_InstanceID / (lanes * 2);
  float value = texelFetch(data, ivec2(row, slot), 0).r;
  if (value == 0.0) { gl_Position = vec4(2.0, 2.0, 2.0, 1.0); vColor = vec3(0.0); return; }
  int age = (newest - slot + columns) % columns;
  float dx = ${WIDTH.toFixed(1)} / float(columns);
  // The column being filled is as wide as the time it has seen, up to now.
  float x0 = -(phase + float(age)) * dx;
  float x1 = min(x0 + dx * 0.86, 0.0);
  x0 = max(x0, -${WIDTH.toFixed(1)});
  x1 = max(x1, x0);
  bool second = row >= lanes;
  float z = back + (float(second ? row - lanes : row) + (second ? ${SIDE_START[1].toFixed(2)} : ${SIDE_START[0].toFixed(2)}) + position.z * ${FILL.toFixed(2)}) * laneDepth;
  float share = clamp(value / max(peak, 1e-9), 0.0, 1.0);
  if (!linear) share = sqrt(share);
  float h = value < 0.0 ? 0.004 : max(share * ${HEIGHT.toFixed(1)}, 0.012);
  vec3 base = second ? sell : buy;
  vec3 color = value < 0.0 ? missing : mix(base * 0.42, base, smoothstep(0.0, 0.5, share));
  if (hover == ivec2(row, slot)) color = vec3(1.0);
  vColor = color * shade * mix(0.7, 1.0, position.y);
  gl_Position = projectionMatrix * modelViewMatrix * vec4(mix(x0, x1, position.x), h * position.y, z, 1.0);
}
`;

interface Label {
  element: HTMLElement;
  at: Vector3;
}

/** A large trade just made: a ring on the floor. */
export interface Ring {
  time: number;
  row: number;
}

const rgb = (hex: string) => new Color().setStyle(hex, "srgb-linear");

export class SkylineScene {
  private readonly renderer: WebGLRenderer;
  private readonly scene = new Scene();
  private readonly camera = new PerspectiveCamera(30, 1, 0.1, 200);
  private readonly controls: OrbitControls;
  private readonly raycaster = new Raycaster();
  /** Edge of the back lane. */
  private readonly back: number;
  /** Each lane's depth: more on a phone, whose narrow picture would press the names together. */
  private readonly lane: number;
  private view?: Skyline;
  private mesh?: Mesh<InstancedBufferGeometry, RawShaderMaterial>;
  private texture?: DataTexture;
  private seconds = 60;
  private scale: HeightScale = "sqrt";
  private readonly marks = new Group();
  private times: Label[] = [];
  private readonly lanes: Label[];
  private readonly prices: Label[];
  private readonly tops: Label[] = [];
  private top: Bar[] = [];
  private readonly line: Mesh<BufferGeometry, MeshBasicMaterial>;
  private lineEdge = 0;
  private readonly rings: Mesh<RingGeometry, MeshBasicMaterial>[] = [];
  private ringing: Ring[] = [];
  private peak = 0;
  private last = 0;
  private touched = false;
  private width = 0;
  private height = 0;

  constructor(
    canvas: HTMLCanvasElement,
    private readonly overlay: HTMLElement,
    names: readonly string[],
    maxPixelRatio: number,
  ) {
    this.renderer = new WebGLRenderer({ canvas, antialias: true, powerPreference: "high-performance" });
    this.renderer.setPixelRatio(Math.min(window.devicePixelRatio, maxPixelRatio));
    this.renderer.setClearColor("#0a0e13");
    this.controls = new OrbitControls(this.camera, canvas);
    this.controls.enableDamping = true;
    this.controls.dampingFactor = 0.12;
    this.controls.maxPolarAngle = Math.PI * 0.49; // never from below the floor
    // Nor from behind the wall, where time would run the other way.
    this.controls.minAzimuthAngle = -Math.PI * 0.42;
    this.controls.maxAzimuthAngle = Math.PI * 0.42;
    this.controls.minDistance = 3;
    this.controls.maxDistance = 70;
    this.controls.addEventListener("start", () => (this.touched = true));

    this.lane = canvas.clientWidth < 700 ? 1.15 : 0.6;
    const depth = names.length * this.lane;
    this.back = -depth / 2;
    names.forEach((_, i) => {
      const floor = new Mesh(new PlaneGeometry(WIDTH, this.lane), new MeshBasicMaterial({ color: i % 2 ? "#0d1218" : "#121922" }));
      floor.rotation.x = -Math.PI / 2;
      floor.position.set(-WIDTH / 2, -0.012, this.back + (i + 0.5) * this.lane);
      this.scene.add(floor);
    });
    const wall = new Mesh(new PlaneGeometry(WIDTH, WALL), new MeshBasicMaterial({ color: "#0d131b" }));
    wall.position.set(-WIDTH / 2, WALL / 2, this.back - 0.02);
    this.scene.add(wall, this.marks);

    const geometry = new BufferGeometry();
    // Two rectangles a step: along, and up or down to the next.
    geometry.setAttribute("position", new BufferAttribute(new Float32Array((PRICE_STEPS + 2) * 8 * 3), 3).setUsage(DynamicDrawUsage));
    const corners: number[] = [];
    for (let i = 0; i < (PRICE_STEPS + 2) * 2; i++) corners.push(...[0, 1, 2, 0, 2, 3].map((k) => i * 4 + k));
    geometry.setIndex(corners);
    geometry.setDrawRange(0, 0);
    this.line = new Mesh(geometry, new MeshBasicMaterial({ color: "#e7ecf2", side: DoubleSide }));
    this.line.frustumCulled = false;
    this.scene.add(this.line);
    for (let i = 0; i < RINGS; i++) {
      const ring = new Mesh(new RingGeometry(0.93, 1, 48), new MeshBasicMaterial({ transparent: true, depthWrite: false }));
      ring.rotation.x = -Math.PI / 2;
      ring.visible = false;
      this.rings.push(ring);
      this.scene.add(ring);
    }

    overlay.replaceChildren();
    this.lanes = names.map((name, i) => this.label(name, new Vector3(0.25, 0, this.back + (i + 0.5) * this.lane), "start"));
    this.prices = [PRICE_HIGH, PRICE_LOW].map((y) => this.label("", new Vector3(0.25, y, this.back), "start"));
    for (let i = 0; i < LABELS; i++) {
      const label = this.label("", new Vector3(), "middle", "#e7ecf2");
      label.element.style.visibility = "hidden";
      this.tops.push(label);
    }
  }

  /** Shows a view `seconds` long. */
  setView(view: Skyline, seconds: number): void {
    this.drop();
    const { columns, lanes } = view.options;
    this.view = view;
    this.seconds = seconds;
    this.top = [];
    this.ringing = [];
    this.peak = view.peak;
    const texture = new DataTexture(view.usd, lanes * 2, columns, RedFormat, FloatType);
    texture.minFilter = texture.magFilter = NearestFilter;
    texture.needsUpdate = true;
    this.texture = texture;
    this.mesh = new Mesh(
      box(columns * lanes * 2),
      new RawShaderMaterial({
        glslVersion: GLSL3,
        vertexShader: VERTEX,
        fragmentShader: FRAGMENT,
        side: DoubleSide,
        uniforms: {
          data: { value: texture },
          columns: { value: columns },
          lanes: { value: lanes },
          newest: { value: 0 },
          phase: { value: 0 },
          peak: { value: 1 },
          back: { value: this.back },
          laneDepth: { value: this.lane },
          linear: { value: false },
          hover: { value: new Vector2(-1, -1) },
          buy: { value: rgb(HEAT_COLORS.buy) },
          sell: { value: rgb(HEAT_COLORS.sell) },
          missing: { value: rgb(HEAT_COLORS.unknown) },
        },
      }),
    );
    this.mesh.frustumCulled = false;
    this.scene.add(this.mesh);
    this.axes();
  }

  setScale(scale: HeightScale): void {
    this.scale = scale;
  }

  private axes(): void {
    this.clearMarks();
    for (const { element } of this.times) element.remove();
    this.times = [];
    const { seconds } = this;
    const steps = seconds >= 300 ? 5 : 6;
    const points: number[] = [];
    for (let i = 0; i <= steps; i++) {
      const x = -(WIDTH * i) / steps;
      points.push(x, 0, this.back, x, 0, -this.back, x, 0, this.back, x, WALL, this.back);
      const ago = (seconds * i) / steps;
      this.times.push(this.label(i === 0 ? "now" : ago % 60 === 0 ? `−${ago / 60} min` : `−${ago} s`, new Vector3(x, 0, -this.back + 0.3)));
    }
    points.push(-WIDTH, PRICE_LOW - 0.15, this.back, 0, PRICE_LOW - 0.15, this.back);
    const geometry = new BufferGeometry();
    geometry.setAttribute("position", new BufferAttribute(new Float32Array(points), 3));
    this.marks.add(new LineSegments(geometry, new LineBasicMaterial({ color: "#253040" })));
  }

  private clearMarks(): void {
    for (const o of this.marks.children as LineSegments<BufferGeometry, LineBasicMaterial>[]) {
      o.geometry.dispose();
      o.material.dispose();
    }
    this.marks.clear();
  }

  private label(text: string, at: Vector3, align: "middle" | "start" = "middle", color?: string): Label {
    const element = document.createElement("span");
    element.textContent = text;
    element.dataset.align = align;
    if (color) element.style.color = color;
    this.overlay.append(element);
    return { element, at };
  }

  private say(label: Label, text: string): void {
    if (label.element.textContent !== text) label.element.textContent = text;
  }

  setLaneText(texts: readonly string[]): void {
    texts.forEach((text, i) => this.say(this.lanes[i]!, text));
  }

  /** New data is in the view: the bars to name, tallest first, and the large trades just made. */
  upload(top: Bar[], names: readonly string[], rings: Ring[]): void {
    if (this.texture) this.texture.needsUpdate = true;
    this.top = top;
    this.ringing = rings;
    names.forEach((name, i) => this.say(this.tops[i]!, name));
  }

  /** The index price as sampled up to `edge`. */
  setPrice(line: { times: number[]; prices: number[]; low: number; high: number }, edge: number, high: string, low: string): void {
    const { geometry } = this.line;
    const position = geometry.attributes.position as BufferAttribute;
    const out = position.array as Float32Array;
    const thick = 0.017;
    const z = this.back + 0.01;
    const x = (t: number) => Math.max(-WIDTH, -((edge - t) / 1000 / this.seconds) * WIDTH);
    const y = (p: number) => (line.high > line.low ? PRICE_LOW + ((p - line.low) / (line.high - line.low)) * (PRICE_HIGH - PRICE_LOW) : (PRICE_LOW + PRICE_HIGH) / 2);
    let n = 0;
    const rectangle = (x0: number, y0: number, x1: number, y1: number) => {
      out.set([x0, y0, z, x1, y0, z, x1, y1, z, x0, y1, z], n * 12);
      n++;
    };
    const count = Math.min(line.times.length, PRICE_STEPS + 2);
    for (let i = 0; i < count; i++) {
      const here = y(line.prices[i]!);
      if (Number.isNaN(here)) continue;
      const right = i + 1 < count ? x(line.times[i + 1]!) : 0;
      rectangle(x(line.times[i]!), here - thick, right, here + thick);
      const next = i + 1 < count ? y(line.prices[i + 1]!) : NaN;
      if (!Number.isNaN(next) && next !== here) rectangle(right - thick, Math.min(here, next) - thick, right + thick, Math.max(here, next) + thick);
    }
    geometry.setDrawRange(0, n * 6);
    position.needsUpdate = true;
    this.lineEdge = edge;
    this.say(this.prices[0]!, high);
    this.say(this.prices[1]!, low);
  }

  /** The starting camera: every lane in frame, from the front, a little to the right. */
  resetCamera(): void {
    this.touched = false;
    const small = this.width < 700;
    const target = new Vector3(-WIDTH / 2 + (small ? 1.5 : 0.9), 0.9, 0.2);
    const half = Math.tan((this.camera.fov * Math.PI) / 360);
    const wide = (WIDTH / 2 + (small ? 3.2 : 1.7)) / (half * this.camera.aspect);
    const direction = new Vector3(small ? 0.03 : 0.1, small ? 1 : 0.72, 1).normalize();
    // Tall enough for the floor and the wall, as they are seen from there.
    const tall = (-this.back * direction.y + WALL * 0.45 + 0.6) / half;
    this.camera.position.copy(target).addScaledVector(direction, Math.max(wide, tall) - this.back * (small ? 0.35 : 0.55));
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

  private phase(edge: number): number {
    const { newest, options } = this.view!;
    return Math.min(1, Math.max(0, edge / options.columnMs - newest));
  }

  /** Middle of a row's bars. */
  private rowZ(row: number): number {
    const lanes = this.view!.options.lanes;
    const side = row >= lanes ? 1 : 0;
    return this.back + ((row % lanes) + SIDE_START[side] + FILL / 2) * this.lane;
  }

  /** Draws the view with `edge` (trade time, ms) at the right. */
  render(edge: number, time: number, hover: Bar | undefined): void {
    this.resize();
    const { view, mesh } = this;
    if (!view || !mesh || !this.width) return;
    const elapsed = Math.min(0.1, (time - this.last) / 1000);
    this.last = time;
    // Up at once (a bar must not pass full height), down gently.
    this.peak = view.peak >= this.peak ? view.peak : this.peak + (view.peak - this.peak) * (1 - Math.exp(-elapsed * 3));
    const { columns, columnMs } = view.options;
    const phase = this.phase(edge);
    const u = mesh.material.uniforms;
    u.newest!.value = Math.max(0, view.newest) % columns;
    u.phase!.value = phase;
    u.peak!.value = this.peak;
    u.linear!.value = this.scale === "linear";
    (u.hover!.value as Vector2).set(hover ? hover.row : -1, hover ? hover.group % columns : -1);

    const perMs = WIDTH / (this.seconds * 1000);
    this.line.position.x = -(edge - this.lineEdge) * perMs;
    this.rings.forEach((ring, i) => {
      const r = this.ringing[i];
      const age = r ? (edge - r.time) / RING_MS : 2;
      ring.visible = age >= 0 && age < 1;
      if (!ring.visible) return;
      ring.position.set(-(edge - r!.time) * perMs, 0.004, this.rowZ(r!.row));
      ring.scale.setScalar(0.12 + 0.95 * age);
      ring.material.opacity = 0.9 * (1 - age);
      ring.material.color.set(r!.row < view.options.lanes ? HEAT_COLORS.buy : HEAT_COLORS.sell);
    });
    this.tops.forEach(({ at }, i) => {
      const bar = this.top[i];
      if (!bar) return;
      const x = -(phase + view.newest - bar.group - 0.43) * (WIDTH / columns);
      at.set(Math.min(0, x), heightOf(bar.usd, this.peak, this.scale) * HEIGHT, this.rowZ(bar.row));
    });
    this.controls.update();
    this.renderer.render(this.scene, this.camera);
    this.place(edge, columnMs);
  }

  private place(edge: number, columnMs: number): void {
    const p = new Vector3();
    const put = ({ element, at }: Label, up: number): { x: number; y: number } | undefined => {
      p.copy(at).project(this.camera);
      if (p.z > 1) {
        element.style.visibility = "hidden";
        return undefined;
      }
      const [x, y] = [((p.x + 1) / 2) * this.width, ((1 - p.y) / 2) * this.height - up];
      element.style.transform = `translate(${x.toFixed(1)}px, ${y.toFixed(1)}px)`;
      element.style.visibility = "";
      return { x, y };
    };
    for (const label of this.prices) put(label, 0);
    // Seen from low or from the side the names close up: those with no room are left out.
    for (const [labels, wide] of [[this.lanes, 135], [this.times, 44]] as const) {
      let before: { x: number; y: number } | undefined;
      for (const label of labels) {
        const at = put(label, 0);
        if (at && before && Math.abs(at.x - before.x) < wide && Math.abs(at.y - before.y) < 10) label.element.style.visibility = "hidden";
        else before = at ?? before;
      }
    }
    // Bars' amounts, where there is room: the tallest first.
    const taken: { x: number; y: number }[] = [];
    this.tops.forEach((label, i) => {
      const bar = this.top[i];
      const gone = !bar || (edge - bar.group * columnMs) / 1000 > this.seconds;
      const at = gone ? undefined : put(label, 18);
      if (!at) label.element.style.visibility = "hidden";
      else if (taken.some((o) => Math.abs(o.x - at.x) < 52 && Math.abs(o.y - at.y) < 15)) label.element.style.visibility = "hidden";
      else taken.push(at);
    });
  }

  /** The first bar along the ray through a point of the canvas (pixels). */
  pick(x: number, y: number, edge: number): Bar | undefined {
    const view = this.view;
    if (!view || view.newest < 0 || !this.width) return undefined;
    this.raycaster.setFromCamera(new Vector2((x / this.width) * 2 - 1, 1 - (y / this.height) * 2), this.camera);
    const { origin, direction } = this.raycaster.ray;
    if (direction.y >= 0) return undefined;
    // Walk down from the top of the tallest bar to the floor.
    const start = Math.max(0, (HEIGHT - origin.y) / direction.y);
    const end = -origin.y / direction.y;
    const { lanes, columns } = view.options;
    const dx = WIDTH / columns;
    const phase = this.phase(edge);
    const steps = Math.ceil(((end - start) * Math.hypot(direction.x, direction.z)) / (dx * 0.4)) + 60;
    for (let i = 0; i <= steps; i++) {
      const t = start + ((end - start) * i) / steps;
      const px = origin.x + direction.x * t;
      const across = (origin.z + direction.z * t - this.back) / this.lane;
      if (px > 0 || px < -WIDTH || across < 0 || across >= lanes) continue;
      const lane = Math.floor(across);
      const part = across - lane;
      const side = SIDE_START.findIndex((s) => part >= s && part <= s + FILL);
      if (side < 0) continue;
      const group = view.newest - Math.max(0, Math.ceil(-px / dx - phase));
      if (!view.has(group)) continue;
      const row = lane + side * lanes;
      const usd = view.usd[view.index(group, row)]!;
      const tall = usd > 0 && origin.y + direction.y * t <= Math.max(0.012, heightOf(usd, this.peak, this.scale) * HEIGHT);
      if (tall || (i === steps && usd < 0)) return { group, row, usd };
    }
    return undefined;
  }

  private drop(): void {
    if (this.mesh) {
      this.scene.remove(this.mesh);
      this.mesh.geometry.dispose();
      this.mesh.material.dispose();
    }
    this.texture?.dispose();
    this.mesh = this.texture = undefined;
  }

  dispose(): void {
    this.controls.dispose();
    this.drop();
    this.clearMarks();
    this.scene.traverse((o) => {
      if (o instanceof Mesh) {
        o.geometry.dispose();
        (o.material as MeshBasicMaterial).dispose();
      }
    });
    this.overlay.replaceChildren();
    this.renderer.dispose();
  }
}
