/* Hero scene: low-poly Caucasus ridges + Vainakh battle towers.
   Performance: one draw call per object group, DPR cap, renders only while visible,
   pauses on hidden tab, single static frame with prefers-reduced-motion. */
import * as THREE from './vendor/three.module.min.js';

const PALETTES = {
  light: {
    skyTop: 0x8cbfe0, skyMid: 0xd6e6ee, skyLow: 0xf6d7b8, sun: 0xfff1dc, sunGlow: 0xffc890,
    fog: 0xe9dccd, rockLow: 0x5f7487, rockHigh: 0x8aa0b2, snow: 0xf7fbff, grass: 0x6f8f72,
    tower: 0xc9b597, roof: 0x8f7a5e, light: 0xfff0dd, amb: 0xbfd4e6, ground: 0x7c6a58, stars: 0xffffff, starsOpacity: 0.0, window: 0x3b2f22,
  },
  dark: {
    skyTop: 0x040812, skyMid: 0x0c1730, skyLow: 0x243559, sun: 0xdce6ff, sunGlow: 0x6f8cff,
    fog: 0x16223d, rockLow: 0x1a2440, rockHigh: 0x2c3a5f, snow: 0xc6d3f2, grass: 0x1c2a3a,
    tower: 0x535d80, roof: 0x363e5a, light: 0x9fb4ff, amb: 0x2a3a66, ground: 0x111827, stars: 0xffffff, starsOpacity: 0.9, window: 0xffc46b,
  },
};

/* --- noise (value noise + fbm, deterministic) */
function mulberry(a) { return () => { a |= 0; a = (a + 0x6d2b79f5) | 0; let t = Math.imul(a ^ (a >>> 15), 1 | a); t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t; return ((t ^ (t >>> 14)) >>> 0) / 4294967296; }; }
const rnd = mulberry(20261209);
const P = new Uint8Array(512); { const p = [...Array(256).keys()]; for (let i = 255; i > 0; i--) { const j = Math.floor(rnd() * (i + 1)); [p[i], p[j]] = [p[j], p[i]]; } for (let i = 0; i < 512; i++) P[i] = p[i & 255]; }
const G = Array.from({ length: 256 }, () => { const a = rnd() * Math.PI * 2; return [Math.cos(a), Math.sin(a)]; });
const fade = (t) => t * t * t * (t * (t * 6 - 15) + 10);
function perlin(x, y) {
  const xi = Math.floor(x), yi = Math.floor(y), xf = x - xi, yf = y - yi;
  const g = (ix, iy, dx, dy) => { const v = G[P[(P[ix & 255] + iy) & 255]]; return v[0] * dx + v[1] * dy; };
  const u = fade(xf), v = fade(yf);
  const a = g(xi, yi, xf, yf), b = g(xi + 1, yi, xf - 1, yf), c = g(xi, yi + 1, xf, yf - 1), d = g(xi + 1, yi + 1, xf - 1, yf - 1);
  return (a + u * (b - a)) + v * ((c + u * (d - c)) - (a + u * (b - a)));
}
function ridged(x, y, oct = 5) {
  let s = 0, amp = 0.5, f = 1, w = 1;
  for (let i = 0; i < oct; i++) {
    let n = 1 - Math.abs(perlin(x * f, y * f));
    n *= n; n *= w; w = Math.min(1, Math.max(0, n * 1.6));
    s += n * amp; f *= 2.03; amp *= 0.5;
  }
  return s;
}
function fbm(x, y, oct = 4) { let s = 0, a = 0.5, f = 1; for (let i = 0; i < oct; i++) { s += perlin(x * f, y * f) * a; f *= 2; a *= 0.5; } return s; }
const smooth = (a, b, x) => { const t = Math.min(1, Math.max(0, (x - a) / (b - a))); return t * t * (3 - 2 * t); };

function heightAt(x, z) {
  const far = smooth(-20, -190, z);                       // 0 near camera → 1 far
  const valley = 1 - Math.exp(-Math.pow(x / 70, 2)) * 0.55 * (1 - far * 0.6);
  const peaks = ridged(x * 0.0105 + 3.1, z * 0.0105 + 7.7) * 118 * far * valley;
  const hills = (fbm(x * 0.02, z * 0.02) * 0.5 + 0.5) * 16 * (1 - far * 0.5);
  return peaks + hills - 6;
}

export function mountHero(container, { dark = false, mobile = false, reduceMotion = false } = {}) {
  const renderer = new THREE.WebGLRenderer({ antialias: !mobile, alpha: true, powerPreference: 'low-power' });
  const maxDpr = mobile ? 1.25 : 1.6;
  renderer.setPixelRatio(Math.min(devicePixelRatio || 1, maxDpr));
  renderer.outputColorSpace = THREE.SRGBColorSpace;
  container.appendChild(renderer.domElement);

  const scene = new THREE.Scene();
  const camera = new THREE.PerspectiveCamera(mobile ? 62 : 48, 1, 0.5, 900);
  const camBase = new THREE.Vector3(0, 13, 46);
  camera.position.copy(camBase);
  const look = new THREE.Vector3(0, 24, -120);

  /* sky dome with gradient + sun glow (shader, 1 draw call) */
  const skyU = {
    top: { value: new THREE.Color() }, mid: { value: new THREE.Color() }, low: { value: new THREE.Color() },
    sunDir: { value: new THREE.Vector3(0.35, 0.22, -1).normalize() }, sunCol: { value: new THREE.Color() }, glowCol: { value: new THREE.Color() },
  };
  const sky = new THREE.Mesh(
    new THREE.SphereGeometry(600, 32, 16),
    new THREE.ShaderMaterial({
      side: THREE.BackSide, depthWrite: false, uniforms: skyU,
      vertexShader: 'varying vec3 vP; void main(){ vP = normalize(position); gl_Position = projectionMatrix * modelViewMatrix * vec4(position,1.0); }',
      fragmentShader: `uniform vec3 top, mid, low, sunCol, glowCol, sunDir; varying vec3 vP;
        void main(){
          float h = vP.y;
          vec3 c = mix(low, mid, smoothstep(-0.02, 0.18, h));
          c = mix(c, top, smoothstep(0.18, 0.75, h));
          float d = max(dot(normalize(vP), sunDir), 0.0);
          c += glowCol * pow(d, 9.0) * 0.55 + sunCol * pow(d, 900.0) * 1.4;
          gl_FragColor = vec4(c, 1.0);
          #include <colorspace_fragment>
        }`,
    }),
  );
  scene.add(sky);

  /* terrain */
  const segX = mobile ? 110 : 190, segZ = mobile ? 60 : 100;
  const W = 520, D = 330;
  const geo = new THREE.PlaneGeometry(W, D, segX, segZ);
  geo.rotateX(-Math.PI / 2);
  geo.translate(0, 0, -D / 2 + 30);
  const pos = geo.attributes.position;
  for (let i = 0; i < pos.count; i++) pos.setY(i, heightAt(pos.getX(i), pos.getZ(i)));
  const terrainGeo = geo.toNonIndexed();
  terrainGeo.computeVertexNormals();
  const colors = new Float32Array(terrainGeo.attributes.position.count * 3);
  terrainGeo.setAttribute('color', new THREE.BufferAttribute(colors, 3));
  const terrain = new THREE.Mesh(terrainGeo, new THREE.MeshLambertMaterial({ vertexColors: true, flatShading: true }));
  scene.add(terrain);

  function paintTerrain(pal) {
    const p = terrainGeo.attributes.position, n = terrainGeo.attributes.normal;
    const cLow = new THREE.Color(pal.rockLow), cHigh = new THREE.Color(pal.rockHigh), cSnow = new THREE.Color(pal.snow), cGrass = new THREE.Color(pal.grass);
    const c = new THREE.Color();
    for (let i = 0; i < p.count; i += 3) {
      const y = (p.getY(i) + p.getY(i + 1) + p.getY(i + 2)) / 3;
      const ny = (n.getY(i) + n.getY(i + 1) + n.getY(i + 2)) / 3;
      const z = (p.getZ(i) + p.getZ(i + 1) + p.getZ(i + 2)) / 3;
      const snowLine = 44 + Math.sin(i * 0.37) * 5;
      if (y > snowLine && ny > 0.55) c.copy(cSnow);
      else if (y < 8 && z > -90) c.copy(cGrass).lerp(cLow, Math.max(0, y) / 10);
      else c.copy(cLow).lerp(cHigh, Math.min(1, Math.max(0, y / 60)));
      const jitter = 1 + (Math.sin(i * 12.9898) * 43758.5453 % 1) * 0.05;
      for (let k = 0; k < 3; k++) colors.set([c.r * jitter, c.g * jitter, c.b * jitter], (i + k) * 3);
    }
    terrainGeo.attributes.color.needsUpdate = true;
  }

  /* Vainakh towers: tapered stone shaft + stepped pyramid roof, merged into 3 meshes */
  const towers = new THREE.Group();
  const shaftGeo = new THREE.CylinderGeometry(1.3, 1.85, 15, 4, 1);
  shaftGeo.rotateY(Math.PI / 4); shaftGeo.translate(0, 7.5, 0);
  const roofGeo = new THREE.CylinderGeometry(0.14, 1.42, 2.9, 4, 1);
  roofGeo.rotateY(Math.PI / 4); roofGeo.translate(0, 16.45, 0);
  const winGeo = new THREE.PlaneGeometry(0.42, 0.75);
  const spots = mobile
    ? [[13, -40, 0.95], [18, -45, 0.78], [-26, -62, 0.8]]
    : [[36, -44, 1.08], [42, -50, 0.86], [47.5, -43, 0.72], [-58, -66, 0.9], [-52, -71, 0.7]];
  const shaftMat = new THREE.MeshLambertMaterial({ flatShading: true });
  const roofMat = new THREE.MeshLambertMaterial({ flatShading: true });
  const winMat = new THREE.MeshBasicMaterial({ toneMapped: false });
  const shaftI = new THREE.InstancedMesh(shaftGeo, shaftMat, spots.length);
  const roofI = new THREE.InstancedMesh(roofGeo, roofMat, spots.length);
  const winI = new THREE.InstancedMesh(winGeo, winMat, spots.length * 3);
  const m4 = new THREE.Matrix4(), q = new THREE.Quaternion(), s3 = new THREE.Vector3();
  spots.forEach(([x, z, s], i) => {
    const y = heightAt(x, z) - 0.6;
    q.setFromAxisAngle(new THREE.Vector3(0, 1, 0), (i * 0.7) % 1);
    m4.compose(new THREE.Vector3(x, y, z), q, s3.set(s, s, s));
    shaftI.setMatrixAt(i, m4); roofI.setMatrixAt(i, m4);
    [[9.5, 0], [12.4, 0.5], [5.8, -0.35]].forEach(([wy, wx], k) => {
      const face = (1.85 - 0.55 * wy / 15) * Math.SQRT1_2; // distance from axis to the stone face at this height
      const local = new THREE.Vector3(wx * s, wy * s, (face + 0.03) * s);
      local.applyQuaternion(q);
      m4.compose(new THREE.Vector3(x, y, z).add(local), q, s3.set(s, s, s));
      winI.setMatrixAt(i * 3 + k, m4);
    });
  });
  towers.add(shaftI, roofI, winI);
  scene.add(towers);

  /* stars / snow particles */
  const nStars = mobile ? 380 : 900;
  const sp = new Float32Array(nStars * 3);
  for (let i = 0; i < nStars; i++) {
    const th = rnd() * Math.PI * 2, ph = rnd() * 0.45 + 0.08, r = 520;
    sp[i * 3] = Math.cos(th) * Math.cos(ph) * r; sp[i * 3 + 1] = Math.sin(ph) * r; sp[i * 3 + 2] = -Math.abs(Math.sin(th) * Math.cos(ph) * r);
  }
  const starGeo = new THREE.BufferGeometry(); starGeo.setAttribute('position', new THREE.BufferAttribute(sp, 3));
  const starMat = new THREE.PointsMaterial({ size: 1.6, sizeAttenuation: false, transparent: true, depthWrite: false });
  const stars = new THREE.Points(starGeo, starMat);
  scene.add(stars);

  const nDust = mobile ? 140 : 320;
  const dp = new Float32Array(nDust * 3), dv = new Float32Array(nDust);
  for (let i = 0; i < nDust; i++) { dp[i * 3] = (rnd() - 0.5) * 160; dp[i * 3 + 1] = rnd() * 60; dp[i * 3 + 2] = -rnd() * 120 + 30; dv[i] = 0.4 + rnd(); }
  const dustGeo = new THREE.BufferGeometry(); dustGeo.setAttribute('position', new THREE.BufferAttribute(dp, 3));
  const dustMat = new THREE.PointsMaterial({ size: mobile ? 0.5 : 0.42, transparent: true, opacity: 0.7, depthWrite: false });
  const dust = new THREE.Points(dustGeo, dustMat);
  scene.add(dust);

  /* lights */
  const sun = new THREE.DirectionalLight(0xffffff, 2.2); sun.position.set(120, 90, -160);
  const hemi = new THREE.HemisphereLight(0xffffff, 0x444444, 1.1);
  scene.add(sun, hemi);
  scene.fog = new THREE.Fog(0xffffff, 120, 520);

  function setTheme(isDark) {
    const pal = PALETTES[isDark ? 'dark' : 'light'];
    skyU.top.value.set(pal.skyTop); skyU.mid.value.set(pal.skyMid); skyU.low.value.set(pal.skyLow);
    skyU.sunCol.value.set(pal.sun); skyU.glowCol.value.set(pal.sunGlow);
    skyU.sunDir.value.set(isDark ? -0.4 : 0.35, isDark ? 0.32 : 0.16, -1).normalize();
    scene.fog.color.set(pal.fog);
    scene.fog.near = isDark ? 90 : 120; scene.fog.far = isDark ? 470 : 560;
    sun.color.set(pal.light); sun.intensity = isDark ? 1.25 : 2.4;
    sun.position.set(isDark ? -140 : 140, isDark ? 120 : 70, -170);
    hemi.color.set(pal.amb); hemi.groundColor.set(pal.ground); hemi.intensity = isDark ? 0.9 : 1.15;
    shaftMat.color.set(pal.tower); roofMat.color.set(pal.roof); winMat.color.set(pal.window);
    starMat.color.set(pal.stars); starMat.opacity = pal.starsOpacity;
    dustMat.color.set(isDark ? 0xc8d6ff : 0xffffff); dustMat.opacity = isDark ? 0.55 : 0.75;
    paintTerrain(pal);
    if (!running) renderOnce();
  }

  /* sizing */
  function resize() {
    const w = container.clientWidth, h = container.clientHeight;
    if (!w || !h) return;
    renderer.setSize(w, h, false);
    camera.aspect = w / h;
    const portrait = w / h < 0.8;
    camera.fov = portrait ? 64 : w / h < 1.3 ? 56 : 46;
    look.y = portrait ? 6 : 24;               // phones: tilt down so the peaks sit above the text block
    camera.updateProjectionMatrix();
    if (!running) renderOnce();
  }
  const ro = new ResizeObserver(resize);
  ro.observe(container);

  /* interaction */
  const target = { x: 0, y: 0 }, cur = { x: 0, y: 0 };
  const onMove = (e) => { target.x = (e.clientX / innerWidth - 0.5) * 2; target.y = (e.clientY / innerHeight - 0.5) * 2; };
  if (!mobile) addEventListener('pointermove', onMove, { passive: true });

  /* loop */
  let running = false, visible = true, raf = 0, last = performance.now(), t = 0;
  function renderOnce() { camera.lookAt(look); renderer.render(scene, camera); }
  function frame(now) {
    raf = requestAnimationFrame(frame);
    const dt = Math.min(0.05, (now - last) / 1000); last = now; t += dt;
    cur.x += (target.x - cur.x) * 0.04; cur.y += (target.y - cur.y) * 0.04;
    camera.position.set(camBase.x + Math.sin(t * 0.07) * 6 + cur.x * 5, camBase.y + Math.sin(t * 0.11) * 1.2 - cur.y * 2, camBase.z + Math.sin(t * 0.05) * 4);
    look.x = Math.sin(t * 0.05) * 10 + cur.x * 8;
    const a = dustGeo.attributes.position.array;
    for (let i = 0; i < nDust; i++) {
      a[i * 3 + 1] -= dv[i] * dt * 2.2;
      a[i * 3] += Math.sin(t * 0.6 + i) * dt * 0.8;
      if (a[i * 3 + 1] < -2) a[i * 3 + 1] = 60;
    }
    dustGeo.attributes.position.needsUpdate = true;
    stars.rotation.y = Math.sin(t * 0.02) * 0.04;
    renderOnce();
  }
  function play() { if (running || reduceMotion || !visible || document.hidden) return; running = true; last = performance.now(); raf = requestAnimationFrame(frame); }
  function pause() { running = false; cancelAnimationFrame(raf); }
  const io = new IntersectionObserver(([e]) => { visible = e.isIntersecting; visible ? play() : pause(); }, { threshold: 0 });
  io.observe(container);
  const onVis = () => (document.hidden ? pause() : play());
  document.addEventListener('visibilitychange', onVis);

  setTheme(dark);
  resize();
  renderOnce();
  play();

  return {
    setTheme,
    dispose() {
      pause(); io.disconnect(); ro.disconnect();
      removeEventListener('pointermove', onMove);
      document.removeEventListener('visibilitychange', onVis);
      scene.traverse((o) => { o.geometry?.dispose(); (Array.isArray(o.material) ? o.material : [o.material]).forEach((m) => m?.dispose()); });
      renderer.dispose(); renderer.forceContextLoss?.(); renderer.domElement.remove();
    },
  };
}
