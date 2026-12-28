import { HEAT_COLORS, program, vec3 } from "@/dashboards/liquidity/heat.gl";

import { CAPACITY, DOT, FARTHEST_USD, type FlowStore, type View } from "./flow";

// Every trade kept is one instance; the vertex shader finds its place from
// the time at the right edge, so moving changes a uniform and only new
// trades are uploaded.

const VERTEX = `#version 300 es
precision highp float;
layout(location = 0) in vec3 trade; // seconds since the origin, lane from 1 (sells negative), dollars
uniform vec2 size;
uniform float edge, pxPerSecond, right, top, laneHeight, radius, peak, least, large, ratio;
out vec2 at;
out float r;
flat out float side, ring, fade;
void main() {
  float age = edge - trade.x;
  float x = right - age * pxPerSecond;
  if (trade.z < least || age < 0.0 || x < -60.0 * ratio) {
    gl_Position = vec4(2.0, 2.0, 0.0, 1.0);
    return;
  }
  // As place() in flow.ts.
  float full = max(ratio, radius * sqrt(min(1.0, trade.z / peak)));
  float away = clamp(log(trade.z) / log(${FARTHEST_USD.toFixed(1)}), 0.0, 1.0);
  side = sign(trade.y);
  float y = top + laneHeight * (abs(trade.y) - 0.5) - side * (ratio + full + (laneHeight / 2.0 - 2.0 * full - 2.0 * ratio) * away);
  // Grows out of the edge; a large one also sends a ring out.
  r = full * smoothstep(-0.05, 0.12, age);
  float spread = age / 1.4;
  ring = trade.z >= large && spread < 1.0 ? r + (4.0 + 26.0 * spread) * ratio : 0.0;
  fade = 1.0 - spread;
  at = (vec2(gl_VertexID % 2, gl_VertexID / 2) * 2.0 - 1.0) * (max(r, ring) + 2.0 * ratio);
  gl_Position = vec4((x + at.x) / size.x * 2.0 - 1.0, 1.0 - (y + at.y) / size.y * 2.0, 0.0, 1.0);
}
`;

const FRAGMENT = `#version 300 es
precision highp float;
in vec2 at;
in float r;
flat in float side, ring, fade;
uniform float ratio;
out vec4 color;
void main() {
  float d = length(at);
  float cover = clamp(r + 0.5 - d, 0.0, 1.0);
  vec3 fill = side > 0.0 ? ${vec3(HEAT_COLORS.buy)} : ${vec3(HEAT_COLORS.sell)};
  // A dark rim keeps large dots apart; small ones are see-through, so a crowd reads brighter.
  float rim = r > 4.0 * ratio ? smoothstep(r - 1.6 * ratio, r - 0.6 * ratio, d) : 0.0;
  float alpha = cover * mix(0.55, 0.92, clamp(r / (4.0 * ratio), 0.0, 1.0));
  vec3 c = mix(fill, vec3(0.04, 0.055, 0.075), rim);
  if (ring > 0.0) {
    float wave = clamp(1.6 * ratio - abs(d - ring), 0.0, 1.0) * fade * 0.8;
    if (wave > alpha) { alpha = wave; c = fill; }
  }
  if (alpha <= 0.0) discard;
  color = vec4(c, alpha);
}
`;

const UNIFORMS = ["size", "edge", "pxPerSecond", "right", "top", "laneHeight", "radius", "peak", "least", "large", "ratio"] as const;
/** Times are sent as 32-bit seconds since an origin, moved up this often so they stay exact. */
const REBASE_MS = 3_600_000;

export class FlowRenderer {
  private readonly gl: WebGL2RenderingContext;
  private readonly program: WebGLProgram;
  private readonly buffer: WebGLBuffer;
  private readonly array: WebGLVertexArrayObject;
  private readonly at = {} as Record<(typeof UNIFORMS)[number], WebGLUniformLocation | null>;
  private readonly data = new Float32Array(CAPACITY * DOT);
  private origin = 0;
  private uploaded = 0;

  constructor(private readonly canvas: HTMLCanvasElement) {
    const gl = canvas.getContext("webgl2", { antialias: false, alpha: false, powerPreference: "high-performance" });
    if (!gl) throw new Error("WebGL 2 is not available");
    this.gl = gl;
    this.program = program(gl, VERTEX, FRAGMENT);
    for (const name of UNIFORMS) this.at[name] = gl.getUniformLocation(this.program, name);
    this.buffer = gl.createBuffer();
    this.array = gl.createVertexArray();
    gl.bindVertexArray(this.array);
    gl.bindBuffer(gl.ARRAY_BUFFER, this.buffer);
    gl.bufferData(gl.ARRAY_BUFFER, this.data.byteLength, gl.DYNAMIC_DRAW);
    gl.enableVertexAttribArray(0);
    gl.vertexAttribPointer(0, DOT, gl.FLOAT, false, 0, 0);
    gl.vertexAttribDivisor(0, 1);
    gl.enable(gl.BLEND);
    gl.blendFunc(gl.SRC_ALPHA, gl.ONE_MINUS_SRC_ALPHA);
    gl.clearColor(10 / 255, 14 / 255, 19 / 255, 1);
  }

  resize(width: number, height: number): void {
    if (this.canvas.width === width && this.canvas.height === height) return;
    this.canvas.width = width;
    this.canvas.height = height;
  }

  /** Sends the dots added or grown since the last call. */
  private upload(store: FlowStore, edge: number): void {
    const { gl, data } = this;
    if (Math.abs(edge - this.origin) > REBASE_MS) {
      this.origin = edge;
      this.uploaded = 0;
    }
    const from = Math.max(store.first, Math.min(store.touched, this.uploaded));
    if (from === store.count) return;
    for (let i = from; i < store.count; i++) {
      const s = i % CAPACITY;
      data[s * DOT] = (store.time[s]! - this.origin) / 1000;
      data[s * DOT + 1] = store.code[s]!;
      data[s * DOT + 2] = store.usd[s]!;
    }
    let slot = from % CAPACITY;
    let left = store.count - from;
    while (left > 0) {
      const n = Math.min(left, CAPACITY - slot);
      gl.bufferSubData(gl.ARRAY_BUFFER, slot * DOT * 4, data, slot * DOT, n * DOT);
      left -= n;
      slot = 0;
    }
    store.touched = this.uploaded = store.count;
  }

  /** `v` in device pixels. */
  draw(store: FlowStore, v: View, least: number, large: number, ratio: number): void {
    const { gl, at } = this;
    const { width, height } = this.canvas;
    gl.viewport(0, 0, width, height);
    gl.clear(gl.COLOR_BUFFER_BIT);
    this.upload(store, v.edge);
    if (store.count === 0) return;
    gl.useProgram(this.program);
    gl.uniform2f(at.size, width, height);
    gl.uniform1f(at.edge, (v.edge - this.origin) / 1000);
    gl.uniform1f(at.pxPerSecond, v.pxPerMs * 1000);
    gl.uniform1f(at.right, v.right);
    gl.uniform1f(at.top, v.top);
    gl.uniform1f(at.laneHeight, v.laneHeight);
    gl.uniform1f(at.radius, v.radius);
    gl.uniform1f(at.peak, v.peak);
    gl.uniform1f(at.least, least);
    gl.uniform1f(at.large, large);
    gl.uniform1f(at.ratio, ratio);
    gl.drawArraysInstanced(gl.TRIANGLE_STRIP, 0, 4, Math.min(store.count, CAPACITY));
  }

  dispose(): void {
    const { gl } = this;
    gl.deleteProgram(this.program);
    gl.deleteVertexArray(this.array);
    gl.deleteBuffer(this.buffer);
  }
}
