import { CIRCLE, type Circles, COLUMNS, type HeatStore, PRICES } from "./heatmap";

// The heatmap in plain WebGL 2 (no three.js: it is one rectangle and some
// circles). The whole hour sits in a ring texture, one row a second, and the
// fragment shader finds each pixel's column and price in it, so sliding,
// panning and zooming change uniforms only and a new second uploads 4 KB.

/** Resting amounts, dark to bright: one hue. The legend's gradient is the same. */
export const RAMP = ["#0a0e13", "#0d2a52", "#1c5fb8", "#5aa9ff", "#e2f1ff"] as const;
/** Brightness is the share of the ceiling to this power: near linear, so ordinary depth stays dark and walls stand out. */
const GAMMA = 0.8;
const STOPS = [0, 0.25, 0.55, 0.8, 1];
/** The ramp as a CSS gradient over amounts. */
export const RAMP_CSS = `linear-gradient(90deg, ${RAMP.map((c, i) => `${c} ${Math.round(100 * STOPS[i]! ** (1 / GAMMA))}%`).join(", ")})`;
export const HEAT_COLORS = { buy: "#3fd68f", sell: "#ff6b6b", unknown: "#2a3340" } as const;

const rgb = (hex: string): [number, number, number] => [1, 3, 5].map((i) => parseInt(hex.slice(i, i + 2), 16) / 255) as [number, number, number];
export const vec3 = (hex: string) => `vec3(${rgb(hex).map((c) => c.toFixed(4)).join(", ")})`;

/** Where the plot is in the record. */
export interface Window {
  /** Column at the right edge, with its fraction. */
  end: number;
  /** Bin at the bottom edge, with its fraction. */
  low: number;
  columnsPerPx: number;
  binsPerPx: number;
  /** Amount drawn brightest. */
  ceiling: number;
  /** Amount of the largest circle. */
  circlePeak: number;
  /** Its radius in device pixels. */
  radius: number;
}

const FULL_VERTEX = `#version 300 es
void main() { gl_Position = vec4(vec2(gl_VertexID % 2, gl_VertexID / 2) * 4.0 - 1.0, 0.0, 1.0); }
`;

const HEAT_FRAGMENT = `#version 300 es
precision highp float;
precision highp int;
precision highp sampler2D;
uniform sampler2D amounts, meta;
uniform vec2 size;
uniform float right, low, columnsPerPx, binsPerPx, ceiling;
uniform int newest;
out vec4 color;
const int COLUMNS = ${COLUMNS};

vec3 ramp(float x) {
  vec3 c = mix(${vec3(RAMP[0])}, ${vec3(RAMP[1])}, clamp(x / 0.25, 0.0, 1.0));
  c = mix(c, ${vec3(RAMP[2])}, clamp((x - 0.25) / 0.3, 0.0, 1.0));
  c = mix(c, ${vec3(RAMP[3])}, clamp((x - 0.55) / 0.25, 0.0, 1.0));
  return mix(c, ${vec3(RAMP[4])}, clamp((x - 0.8) / 0.2, 0.0, 1.0));
}

void main() {
  // Columns from the newest one's start: small numbers, so floats stay exact.
  float x = right - (size.x - gl_FragCoord.x + 0.5) * columnsPerPx;
  float y = low + (gl_FragCoord.y - 0.5) * binsPerPx;
  // Several seconds in a pixel: their average. Several prices: the largest, so a one-price wall never fades.
  int across = clamp(int(ceil(columnsPerPx)), 1, 6);
  int up = clamp(int(ceil(binsPerPx)), 1, 12);
  float sum = 0.0;
  float known = 0.0;
  bool gap = false;
  for (int i = 0; i < across; i++) {
    int offset = int(floor(x + float(i) * columnsPerPx / float(across)));
    if (offset > 0 || offset <= -COLUMNS) continue;
    int slot = (newest + offset + COLUMNS) % COLUMNS;
    vec4 m = texelFetch(meta, ivec2(0, slot), 0);
    if (m.w < 0.5) continue;
    if (m.w < 1.5) { gap = true; continue; }
    float best = -1.0;
    for (int j = 0; j < up; j++) {
      float bin = floor(y + float(j) * binsPerPx / float(up)) - m.x;
      if (bin < m.y || bin > m.z) continue;
      best = max(best, texelFetch(amounts, ivec2(int(bin), slot), 0).r);
    }
    if (best < 0.0) { gap = true; continue; }
    sum += best;
    known += 1.0;
  }
  if (known > 0.0) color = vec4(ramp(pow(clamp(sum / known / ceiling, 0.0, 1.0), ${GAMMA})), 1.0);
  else if (gap) {
    // Hatched, so "no data" is not taken for a shade of blue.
    float stripe = mod(gl_FragCoord.x + gl_FragCoord.y, 12.0) < 2.0 ? 1.0 : 0.55;
    color = vec4(${vec3(HEAT_COLORS.unknown)} * stripe, 1.0);
  } else color = vec4(${vec3(RAMP[0])}, 1.0);
}
`;

const CIRCLE_VERTEX = `#version 300 es
precision highp float;
layout(location = 0) in vec3 circle; // column, bin, amount (sells negative)
uniform vec2 size;
uniform float right, low, columnsPerPx, binsPerPx, peak, radius;
out vec2 at;
out float r;
flat out float side;
void main() {
  r = max(1.5, radius * sqrt(min(1.0, abs(circle.z) / peak)));
  at = (vec2(gl_VertexID % 2, gl_VertexID / 2) * 2.0 - 1.0) * (r + 1.0);
  vec2 center = vec2(size.x - (right - circle.x) / columnsPerPx, (circle.y - low) / binsPerPx);
  side = sign(circle.z);
  gl_Position = vec4((center + at) / size * 2.0 - 1.0, 0.0, 1.0);
}
`;

const CIRCLE_FRAGMENT = `#version 300 es
precision highp float;
in vec2 at;
in float r;
flat in float side;
out vec4 color;
void main() {
  float d = length(at);
  float cover = clamp(r + 0.5 - d, 0.0, 1.0);
  if (cover <= 0.0) discard;
  vec3 fill = side > 0.0 ? ${vec3(HEAT_COLORS.buy)} : ${vec3(HEAT_COLORS.sell)};
  // A dark rim, so circles stay apart from each other and from a bright wall.
  float rim = r > 4.0 ? smoothstep(r - 1.8, r - 0.8, d) : 0.0;
  color = vec4(mix(fill, vec3(0.04, 0.055, 0.075), rim), cover * mix(0.78, 0.9, rim));
}
`;

export function program(gl: WebGL2RenderingContext, vertex: string, fragment: string): WebGLProgram {
  const p = gl.createProgram();
  for (const [type, source] of [[gl.VERTEX_SHADER, vertex], [gl.FRAGMENT_SHADER, fragment]] as const) {
    const s = gl.createShader(type)!;
    gl.shaderSource(s, source);
    gl.compileShader(s);
    gl.attachShader(p, s);
    gl.deleteShader(s);
  }
  gl.linkProgram(p);
  if (!gl.getProgramParameter(p, gl.LINK_STATUS)) throw new Error(`shader: ${gl.getProgramInfoLog(p) || "did not compile"}`);
  return p;
}

export class HeatRenderer {
  private readonly gl: WebGL2RenderingContext;
  private readonly heat: WebGLProgram;
  private readonly circle: WebGLProgram;
  private readonly amounts: WebGLTexture;
  private readonly meta: WebGLTexture;
  private readonly instances: WebGLBuffer;
  private readonly plain: WebGLVertexArrayObject;
  private readonly circled: WebGLVertexArrayObject;
  private readonly places = new Map<WebGLProgram, Map<string, WebGLUniformLocation | null>>();
  /** Newest column uploaded. */
  private uploaded = -1;

  constructor(private readonly canvas: HTMLCanvasElement) {
    const gl = canvas.getContext("webgl2", { antialias: false, alpha: false, powerPreference: "high-performance" });
    if (!gl || gl.getParameter(gl.MAX_TEXTURE_SIZE) < COLUMNS) throw new Error("WebGL 2 is not available");
    this.gl = gl;
    this.heat = program(gl, FULL_VERTEX, HEAT_FRAGMENT);
    this.circle = program(gl, CIRCLE_VERTEX, CIRCLE_FRAGMENT);
    const texture = (width: number, format: number) => {
      const t = gl.createTexture();
      gl.bindTexture(gl.TEXTURE_2D, t);
      gl.texStorage2D(gl.TEXTURE_2D, 1, format, width, COLUMNS);
      for (const p of [gl.TEXTURE_MIN_FILTER, gl.TEXTURE_MAG_FILTER]) gl.texParameteri(gl.TEXTURE_2D, p, gl.NEAREST);
      return t;
    };
    this.amounts = texture(PRICES, gl.R32F);
    this.meta = texture(1, gl.RGBA32F);
    this.plain = gl.createVertexArray();
    this.circled = gl.createVertexArray();
    this.instances = gl.createBuffer();
    gl.bindVertexArray(this.circled);
    gl.bindBuffer(gl.ARRAY_BUFFER, this.instances);
    gl.enableVertexAttribArray(0);
    gl.vertexAttribPointer(0, 3, gl.FLOAT, false, 0, 0);
    gl.vertexAttribDivisor(0, 1);
    gl.enable(gl.BLEND);
    gl.blendFunc(gl.SRC_ALPHA, gl.ONE_MINUS_SRC_ALPHA);
  }

  resize(width: number, height: number): void {
    if (this.canvas.width === width && this.canvas.height === height) return;
    this.canvas.width = width;
    this.canvas.height = height;
  }

  /** Sends the columns recorded since the last call; the newest one again, as it fills. */
  upload(store: HeatStore): void {
    if (store.last < 0) return;
    const { gl } = this;
    const from = Math.max(this.uploaded, store.first, store.last - COLUMNS + 1);
    this.uploaded = store.last;
    let slot = from % COLUMNS;
    let left = store.last - from + 1;
    while (left > 0) {
      const rows = Math.min(left, COLUMNS - slot);
      gl.bindTexture(gl.TEXTURE_2D, this.amounts);
      gl.texSubImage2D(gl.TEXTURE_2D, 0, 0, slot, PRICES, rows, gl.RED, gl.FLOAT, store.amounts, slot * PRICES);
      gl.bindTexture(gl.TEXTURE_2D, this.meta);
      gl.texSubImage2D(gl.TEXTURE_2D, 0, 0, slot, 1, rows, gl.RGBA, gl.FLOAT, store.meta, slot * 4);
      left -= rows;
      slot = 0;
    }
  }

  setCircles(circles: Circles): void {
    const { gl } = this;
    gl.bindBuffer(gl.ARRAY_BUFFER, this.instances);
    gl.bufferData(gl.ARRAY_BUFFER, circles.data, gl.DYNAMIC_DRAW, 0, circles.count * CIRCLE);
  }

  draw(newest: number, w: Window, circles: Circles): void {
    const { gl } = this;
    const { width, height } = this.canvas;
    gl.viewport(0, 0, width, height);
    if (newest < 0) {
      gl.clearColor(...rgb(RAMP[0]), 1);
      gl.clear(gl.COLOR_BUFFER_BIT);
      return;
    }
    const shared = (p: WebGLProgram, origin: number) => {
      gl.useProgram(p);
      gl.uniform2f(this.at(p, "size"), width, height);
      gl.uniform1f(this.at(p, "right"), w.end - origin);
      gl.uniform1f(this.at(p, "low"), w.low);
      gl.uniform1f(this.at(p, "columnsPerPx"), w.columnsPerPx);
      gl.uniform1f(this.at(p, "binsPerPx"), w.binsPerPx);
    };
    shared(this.heat, newest);
    gl.uniform1i(this.at(this.heat, "newest"), newest % COLUMNS);
    gl.uniform1f(this.at(this.heat, "ceiling"), Math.max(w.ceiling, 1e-9));
    gl.uniform1i(this.at(this.heat, "amounts"), 0);
    gl.uniform1i(this.at(this.heat, "meta"), 1);
    gl.activeTexture(gl.TEXTURE1);
    gl.bindTexture(gl.TEXTURE_2D, this.meta);
    gl.activeTexture(gl.TEXTURE0);
    gl.bindTexture(gl.TEXTURE_2D, this.amounts);
    gl.bindVertexArray(this.plain);
    gl.drawArrays(gl.TRIANGLES, 0, 3);
    if (circles.count === 0) return;
    shared(this.circle, circles.origin);
    gl.uniform1f(this.at(this.circle, "peak"), Math.max(w.circlePeak, 1e-9));
    gl.uniform1f(this.at(this.circle, "radius"), w.radius);
    gl.bindVertexArray(this.circled);
    gl.drawArraysInstanced(gl.TRIANGLE_STRIP, 0, 4, circles.count);
  }

  private at(p: WebGLProgram, name: string): WebGLUniformLocation | null {
    let known = this.places.get(p);
    if (!known) this.places.set(p, (known = new Map()));
    if (!known.has(name)) known.set(name, this.gl.getUniformLocation(p, name));
    return known.get(name)!;
  }

  dispose(): void {
    const { gl } = this;
    for (const t of [this.amounts, this.meta]) gl.deleteTexture(t);
    for (const p of [this.heat, this.circle]) gl.deleteProgram(p);
    for (const v of [this.plain, this.circled]) gl.deleteVertexArray(v);
    gl.deleteBuffer(this.instances);
  }
}
