/* «Ахмед» — помощник по поиску объявлений Беркат Нью.
   Грузится только по нажатию на кнопку. Ответы — /api/assistant (FAQ без затрат + поиск по сайту). */

export const AHMED_SVG = `<svg viewBox="0 0 96 96" aria-hidden="true">
  <defs>
    <linearGradient id="ah-bg" x1="0" y1="0" x2="1" y2="1"><stop offset="0" stop-color="#16b48c"/><stop offset="1" stop-color="#075e4c"/></linearGradient>
    <linearGradient id="ah-hat" x1="0" y1="0" x2="0" y2="1"><stop offset="0" stop-color="#3b3f46"/><stop offset="1" stop-color="#16181c"/></linearGradient>
    <linearGradient id="ah-coat" x1="0" y1="0" x2="0" y2="1"><stop offset="0" stop-color="#2a3a52"/><stop offset="1" stop-color="#141d2b"/></linearGradient>
    <radialGradient id="ah-skin" cx=".5" cy=".42" r=".6"><stop offset="0" stop-color="#f3c9a4"/><stop offset="1" stop-color="#d9a07a"/></radialGradient>
    <clipPath id="ah-clip"><circle cx="48" cy="48" r="48"/></clipPath>
  </defs>
  <g clip-path="url(#ah-clip)">
    <rect width="96" height="96" fill="url(#ah-bg)"/>
    <path d="M0 70 18 52l12 10 16-20 16 16 10-8 24 20v26H0z" fill="#0b6b56" opacity=".55"/>
    <path d="M10 96c2-16 16-24 38-24s36 8 38 24z" fill="url(#ah-coat)"/>
    <path d="M38 73l10 14 10-14-4-2-6 8-6-8z" fill="#f4efe6"/>
    <g fill="#c9a44a"><rect x="20" y="80" width="3" height="10" rx="1.2"/><rect x="25" y="79" width="3" height="11" rx="1.2"/><rect x="30" y="78" width="3" height="12" rx="1.2"/>
      <rect x="63" y="78" width="3" height="12" rx="1.2"/><rect x="68" y="79" width="3" height="11" rx="1.2"/><rect x="73" y="80" width="3" height="10" rx="1.2"/></g>
    <rect x="42" y="60" width="12" height="12" rx="4" fill="#d9a07a"/>
    <ellipse cx="48" cy="47" rx="17" ry="19" fill="url(#ah-skin)"/>
    <ellipse cx="31.5" cy="48" rx="3" ry="4.5" fill="#d9a07a"/><ellipse cx="64.5" cy="48" rx="3" ry="4.5" fill="#d9a07a"/>
    <path d="M31 50c1 12 8 20 17 20s16-8 17-20c-3 5-7 7-9 6-2-2-5-3-8-3s-6 1-8 3c-2 1-6-1-9-6z" fill="#2b2420"/>
    <path d="M40 57c2-2 5-2.6 8-2.6s6 .6 8 2.6c-2 .6-5 1-8 1s-6-.4-8-1z" fill="#1b1613"/>
    <path class="ah-mouth" d="M43.5 60.5c1.4 1.6 2.9 2.2 4.5 2.2s3.1-.6 4.5-2.2" stroke="#f6e3d3" stroke-width="1.6" fill="none" stroke-linecap="round"/>
    <path d="M37 40.5c2-1.6 4.4-2 6.6-1.2M52.4 39.3c2.2-.8 4.6-.4 6.6 1.2" stroke="#2b2420" stroke-width="2.2" fill="none" stroke-linecap="round"/>
    <g class="ah-eyes"><ellipse cx="41" cy="46" rx="2.1" ry="2.5" fill="#1d1a18"/><ellipse cx="55" cy="46" rx="2.1" ry="2.5" fill="#1d1a18"/>
      <circle cx="41.7" cy="45.2" r=".7" fill="#fff"/><circle cx="55.7" cy="45.2" r=".7" fill="#fff"/></g>
    <path d="M46 47.5c-.4 3 .2 5 2 5.4 1.8-.4 2.4-2.4 2-5.4" fill="#cf916b"/>
    <path d="M27 35c0-14 9-24 21-24s21 10 21 24c-6 2-14 3-21 3s-15-1-21-3z" fill="url(#ah-hat)"/>
    <g fill="none" stroke="#5a5f68" stroke-width="1.6" stroke-linecap="round" opacity=".9">
      <path d="M31 30c2-2 4-2 6 0s4 2 6 0"/><path d="M45 28c2-2 4-2 6 0s4 2 6 0"/><path d="M33 22c2-2 4-2 6 0s4 2 6 0"/><path d="M47 20c2-2 4-2 6 0s4 2 6 0"/>
      <path d="M57 30c2-2 4-2 6 0"/><path d="M40 15c2-1.6 4-1.6 6 0s4 1.6 6 0"/></g>
    <path d="M27 35c6 2 14 3 21 3s15-1 21-3v3.5c-6 2-14 3-21 3s-15-1-21-3z" fill="#0f1114"/>
  </g>
</svg>`;

const STORE = 'ahmed_chat_v1';
const FAQ_CHIPS = [
  ['🚗', 'Приора до 300 тысяч в Назрани'],
  ['🏠', 'Квартира в Магасе'],
  ['💼', 'Свежие вакансии'],
  ['🐄', 'Корова до 150 тысяч'],
  ['📱', 'Айфон 13'],
  ['☎️', 'Как связаться с продавцом?'],
  ['➕', 'Как подать объявление?'],
  ['❔', 'Что такое Беркат Нью?'],
];
const GREETING = 'Ассаламу алайкум! 🤝 Я Ахмед — помогу найти нужное среди объявлений Ингушетии. Напишите своими словами, что ищете: машину, дом, работу, скот… Можно с городом и ценой.';

const CSS = `
.ah-panel { position: fixed; z-index: 160; right: 20px; bottom: 20px; width: min(410px, calc(100vw - 40px)); height: min(640px, calc(100vh - 110px));
  display: flex; flex-direction: column; background: var(--surface); border: 1px solid var(--line, rgba(0,0,0,.08)); border-radius: 26px;
  box-shadow: var(--shadow-l); overflow: hidden; transform-origin: bottom right; animation: ah-in .32s cubic-bezier(.2,.9,.3,1.2); }
@keyframes ah-in { from { opacity: 0; transform: translateY(16px) scale(.94); } }
.ah-panel.closing { animation: ah-out .2s ease forwards; }
@keyframes ah-out { to { opacity: 0; transform: translateY(16px) scale(.96); } }
.ah-head { position: relative; display: flex; align-items: center; gap: 12px; padding: 14px 14px 14px 16px; color: #fff;
  background: radial-gradient(120% 140% at 0% 0%, #1fcf9f 0%, #0b7a62 45%, #063f34 100%); }
.ah-head::after { content: ""; position: absolute; inset: auto 0 0 0; height: 14px; opacity: .35;
  background: url("data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 40 14'%3E%3Cpath d='M0 14 10 3l10 11L30 3l10 11' fill='none' stroke='%23fff' stroke-width='1.6'/%3E%3C/svg%3E") repeat-x bottom / 40px 14px; }
.ah-ava { width: 48px; height: 48px; flex: none; border-radius: 50%; box-shadow: 0 0 0 3px rgba(255,255,255,.25); }
.ah-ava svg, .ah-mini svg { width: 100%; height: 100%; display: block; border-radius: 50%; }
.ah-ttl { flex: 1; min-width: 0; line-height: 1.2; }
.ah-ttl b { font-size: 17px; font-weight: 800; display: block; }
.ah-ttl small { font-size: 12.5px; opacity: .85; display: inline-flex; align-items: center; gap: 6px; }
.ah-ttl small::before { content: ""; width: 7px; height: 7px; border-radius: 50%; background: #7dffcf; box-shadow: 0 0 0 3px rgba(125,255,207,.25); }
.ah-x { width: 38px; height: 38px; border-radius: 12px; border: 0; background: rgba(255,255,255,.14); color: #fff; display: grid; place-items: center; cursor: pointer; }
.ah-x svg { width: 18px; height: 18px; stroke: currentColor; stroke-width: 2.4; fill: none; }
.ah-x:hover { background: rgba(255,255,255,.24); }
.ah-log { flex: 1; overflow-y: auto; padding: 16px 14px 8px; display: flex; flex-direction: column; gap: 10px; overscroll-behavior: contain; scroll-behavior: smooth;
  background: radial-gradient(80% 50% at 100% 0%, color-mix(in srgb, var(--accent) 8%, transparent), transparent 70%); }
.ah-row { display: flex; gap: 8px; align-items: flex-end; animation: ah-msg .28s ease both; }
@keyframes ah-msg { from { opacity: 0; transform: translateY(8px); } }
.ah-row.me { justify-content: flex-end; }
.ah-mini { width: 30px; height: 30px; flex: none; border-radius: 50%; }
.ah-b { max-width: 84%; padding: 10px 14px; border-radius: 18px 18px 18px 6px; background: var(--bg-2, #eee); color: var(--text); font-size: 15px; line-height: 1.45; white-space: pre-wrap; overflow-wrap: anywhere; }
.ah-row.me .ah-b { border-radius: 18px 18px 6px 18px; background: linear-gradient(135deg, var(--accent), var(--accent-d)); color: #fff; }
.ah-typing { display: inline-flex; gap: 4px; padding: 14px 16px; }
.ah-typing i { width: 7px; height: 7px; border-radius: 50%; background: var(--muted, #888); animation: ah-dot 1s infinite; }
.ah-typing i:nth-child(2) { animation-delay: .15s; } .ah-typing i:nth-child(3) { animation-delay: .3s; }
@keyframes ah-dot { 50% { transform: translateY(-5px); opacity: .5; } }
.ah-res { display: flex; flex-direction: column; gap: 6px; margin: 2px 0 2px 38px; }
.ah-item { display: flex; gap: 10px; align-items: center; padding: 7px; border-radius: 14px; background: var(--surface); border: 1px solid var(--line, rgba(0,0,0,.08));
  color: inherit; text-decoration: none; transition: transform .15s, border-color .15s; }
.ah-item:hover { transform: translateX(3px); border-color: var(--accent); }
.ah-item img, .ah-item .ah-noimg { width: 58px; height: 58px; flex: none; border-radius: 10px; object-fit: cover; background: var(--bg-2, #eee); }
.ah-item div { min-width: 0; }
.ah-item b { display: block; font-size: 14px; font-weight: 800; }
.ah-item span { display: block; font-size: 13.5px; line-height: 1.3; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.ah-item small { display: block; font-size: 12px; color: var(--muted, #888); }
.ah-all { align-self: flex-start; margin: 2px 0 4px 38px; display: inline-flex; gap: 6px; align-items: center; padding: 9px 14px; border-radius: 99px;
  background: color-mix(in srgb, var(--accent) 12%, transparent); color: var(--accent-d); font-weight: 800; font-size: 14px; text-decoration: none; }
[data-theme="dark"] .ah-all { color: var(--accent); }
.ah-chips { display: flex; gap: 8px; padding: 4px 14px 10px; overflow-x: auto; scrollbar-width: none; flex: none; }
.ah-chips::-webkit-scrollbar { display: none; }
.ah-chip { flex: none; padding: 8px 13px; border-radius: 99px; border: 1px solid var(--line, rgba(0,0,0,.1)); background: var(--surface); color: var(--text);
  font: inherit; font-size: 13.5px; font-weight: 600; cursor: pointer; white-space: nowrap; transition: background .15s, border-color .15s; }
.ah-chip:hover { border-color: var(--accent); background: color-mix(in srgb, var(--accent) 8%, transparent); }
.ah-form { display: flex; gap: 8px; padding: 10px 12px calc(12px + env(safe-area-inset-bottom)); border-top: 1px solid var(--line, rgba(0,0,0,.08)); flex: none; background: var(--surface); }
.ah-form input { flex: 1; min-width: 0; height: 48px; padding: 0 16px; border-radius: 16px; border: 1.5px solid var(--line-2, rgba(0,0,0,.12)); background: var(--bg, #f5f3ee);
  color: var(--text); font: inherit; font-size: 16px; outline: none; transition: border-color .15s; }
.ah-form input:focus { border-color: var(--accent); }
.ah-send { width: 48px; height: 48px; flex: none; border: 0; border-radius: 16px; background: linear-gradient(135deg, var(--accent), var(--accent-d)); color: #fff; display: grid; place-items: center; cursor: pointer; }
.ah-send svg { width: 20px; height: 20px; fill: currentColor; }
.ah-send:disabled { opacity: .5; }
.ah-note { text-align: center; font-size: 11.5px; color: var(--muted, #888); padding: 0 12px 6px; }
.ah-bg { display: none; }
@media (max-width: 720px) {
  .ah-bg { display: block; position: fixed; inset: 0; z-index: 159; background: rgba(5, 8, 14, .5); animation: ah-fade .2s; }
  @keyframes ah-fade { from { opacity: 0; } }
  .ah-panel { left: 0; right: 0; bottom: 0; width: auto; height: 88vh; height: 88dvh; border-radius: 26px 26px 0 0; border: 0; animation: ah-up .34s cubic-bezier(.2,.9,.3,1); }
  @keyframes ah-up { from { transform: translateY(100%); } }
  .ah-panel.closing { animation: ah-down .22s ease forwards; }
  @keyframes ah-down { to { transform: translateY(100%); } }
  .ah-head::before { content: ""; position: absolute; top: 6px; left: 50%; width: 40px; height: 4px; margin-left: -20px; border-radius: 4px; background: rgba(255,255,255,.4); }
}
@media (prefers-reduced-motion: reduce) { .ah-panel, .ah-row, .ah-bg { animation: none !important; } }
`;

let ui = null;
let H = null; // helpers from app.js
let busy = false;

const load = () => { try { return JSON.parse(sessionStorage.getItem(STORE)) || []; } catch { return []; } };
const save = (log) => { try { sessionStorage.setItem(STORE, JSON.stringify(log.slice(-30))); } catch {} };

function priceText(a) {
  if (a.price && a.price >= 100) {
    const raw = (a.price_raw || '').toLowerCase();
    const cur = raw.includes('$') || raw.includes('дол') ? ' $' : raw.includes('€') || raw.includes('евро') ? ' €' : ' ₽';
    return H.num(a.price) + cur;
  }
  return 'Цена договорная';
}

function itemHTML(a) {
  const ph = a.photo ? `<img src="${H.img(a.photo, 240)}" alt="" loading="lazy" decoding="async" referrerpolicy="no-referrer">` : '<i class="ah-noimg"></i>';
  return `<a class="ah-item" href="/ad/${a.id}">${ph}<div><b>${H.esc(priceText(a))}</b><span>${H.esc(a.title)}</span><small>${H.esc([a.city || a.sub_name, H.when(a.ts)].filter(Boolean).join(' · '))}</small></div></a>`;
}

function rowHTML(m) {
  if (m.me) return `<div class="ah-row me"><div class="ah-b">${H.esc(m.text)}</div></div>`;
  let out = `<div class="ah-row"><span class="ah-mini">${AHMED_SVG}</span><div class="ah-b">${H.esc(m.text)}</div></div>`;
  if (m.items?.length) out += `<div class="ah-res">${m.items.map(itemHTML).join('')}</div>`;
  if (m.link && m.total > (m.items?.length || 0)) out += `<a class="ah-all" href="${H.esc(m.link)}">Показать все ${H.num(m.total)} →</a>`;
  return out;
}

function scrollDown() { const l = ui.log; requestAnimationFrame(() => { l.scrollTop = l.scrollHeight; }); }

function render() {
  const log = load();
  ui.log.innerHTML = rowHTML({ text: GREETING }) + log.map(rowHTML).join('');
  scrollDown();
}

async function ask(text) {
  text = text.trim();
  if (!text || busy) return;
  busy = true;
  ui.send.disabled = true;
  const log = load();
  log.push({ me: true, text });
  save(log);
  ui.log.insertAdjacentHTML('beforeend', rowHTML({ me: true, text }) +
    `<div class="ah-row" id="ah-typing"><span class="ah-mini">${AHMED_SVG}</span><div class="ah-b ah-typing"><i></i><i></i><i></i></div></div>`);
  scrollDown();
  let m;
  try {
    const [r] = await Promise.all([
      fetch('/api/assistant', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ q: text }) }).then((x) => x.json()),
      new Promise((res) => setTimeout(res, 450)), // a short «typing» pause feels more natural
    ]);
    m = { text: r.reply || 'Не понял вас 🙏 Скажите иначе?', items: (r.items || []).slice(0, 6), link: r.link, total: r.total || 0 };
  } catch {
    m = { text: 'Ой, связь пропала 😔 Попробуйте ещё раз.' };
  }
  document.getElementById('ah-typing')?.remove();
  const l2 = load();
  l2.push(m);
  save(l2);
  ui.log.insertAdjacentHTML('beforeend', rowHTML(m));
  scrollDown();
  busy = false;
  ui.send.disabled = false;
}

function close() {
  if (!ui) return;
  const { panel, bg } = ui;
  panel.classList.add('closing');
  bg.remove();
  setTimeout(() => panel.remove(), 220);
  document.documentElement.style.overflow = '';
  removeEventListener('keydown', onKey);
  ui = null;
  H.onClose?.();
}
function onKey(e) { if (e.key === 'Escape') close(); }

export function open(helpers, preset) {
  H = helpers;
  if (ui) { ui.input.focus(); return; }
  if (!document.getElementById('ah-css')) document.head.insertAdjacentHTML('beforeend', `<style id="ah-css">${CSS}</style>`);
  const bg = document.createElement('div');
  bg.className = 'ah-bg';
  const panel = document.createElement('section');
  panel.className = 'ah-panel';
  panel.setAttribute('role', 'dialog');
  panel.setAttribute('aria-label', 'Помощник Ахмед');
  panel.innerHTML = `
    <header class="ah-head"><span class="ah-ava">${AHMED_SVG}</span>
      <div class="ah-ttl"><b>Ахмед</b><small>помощник Беркат Нью · онлайн</small></div>
      <button class="ah-x" type="button" aria-label="Закрыть"><svg viewBox="0 0 24 24"><path d="M6 6l12 12M18 6 6 18"/></svg></button></header>
    <div class="ah-log" aria-live="polite"></div>
    <div class="ah-chips">${FAQ_CHIPS.map(([i, t]) => `<button class="ah-chip" type="button" data-q="${H.esc(t)}">${i} ${H.esc(t)}</button>`).join('')}</div>
    <form class="ah-form" autocomplete="off"><input name="q" placeholder="Что ищете? Например: Камри в Назрани" aria-label="Сообщение" enterkeyhint="send" maxlength="300">
      <button class="ah-send" type="submit" aria-label="Отправить"><svg viewBox="0 0 24 24"><path d="M3.4 20.4 21 12 3.4 3.6 3.3 10l12.5 2-12.5 2z"/></svg></button></form>
    <div class="ah-note">Ахмед ищет только по объявлениям этого сайта</div>`;
  document.body.append(bg, panel);
  ui = { panel, bg, log: panel.querySelector('.ah-log'), input: panel.querySelector('input'), send: panel.querySelector('.ah-send') };
  if (matchMedia('(max-width: 720px)').matches) document.documentElement.style.overflow = 'hidden';
  bg.addEventListener('click', close);
  panel.querySelector('.ah-x').addEventListener('click', close);
  panel.querySelector('.ah-chips').addEventListener('click', (e) => { const b = e.target.closest('[data-q]'); if (b) ask(b.dataset.q); });
  panel.querySelector('form').addEventListener('submit', (e) => { e.preventDefault(); const v = ui.input.value; ui.input.value = ''; ask(v); });
  panel.addEventListener('click', (e) => { if (e.target.closest('a[href^="/"]')) setTimeout(close, 0); }); // app.js router handles the link
  addEventListener('keydown', onKey);
  render();
  if (preset) ask(preset);
  else if (!matchMedia('(pointer: coarse)').matches) ui.input.focus();
}

export { close };
