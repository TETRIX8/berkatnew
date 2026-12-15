/* Berkat New — single page app (no build step) */
const V = new URL(import.meta.url).search;
const app = document.getElementById('app');
const reduceMotion = matchMedia('(prefers-reduced-motion: reduce)').matches;
const isMobile = () => matchMedia('(max-width: 720px)').matches;

/* ------------------------------------------------------------ helpers */
const $ = (s, r = document) => r.querySelector(s);
const $$ = (s, r = document) => [...r.querySelectorAll(s)];
const esc = (s) => String(s ?? '').replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
const nf = new Intl.NumberFormat('ru-RU');
const num = (n) => nf.format(n || 0);
const plural = (n, one, few, many) => {
  const m10 = n % 10, m100 = n % 100;
  return m10 === 1 && m100 !== 11 ? one : m10 >= 2 && m10 <= 4 && (m100 < 12 || m100 > 14) ? few : many;
};
const img = (path, w = 400) => path ? `/img/${path.replace(/^\//, '')}?w=${w}` : '';

function price(ad, big = false) {
  if (ad.price && ad.price >= 100) { // sellers often put 1-99 ₽ as a placeholder
    const raw = (ad.price_raw || '').toLowerCase();
    const cur = raw.includes('$') || raw.includes('дол') ? ' $' : raw.includes('€') || raw.includes('евро') ? ' €' : ' ₽';
    return `<div class="${big ? 'ad-price' : 'price'}">${num(ad.price)}${cur}</div>`;
  }
  return `<div class="${big ? 'ad-price' : 'price none'}">${big ? 'Цена не указана' : 'Цена договорная'}</div>`;
}

const MONTHS = ['янв', 'фев', 'мар', 'апр', 'мая', 'июн', 'июл', 'авг', 'сен', 'окт', 'ноя', 'дек'];
function when(ts, long = false) {
  if (!ts) return '';
  const d = new Date(ts * 1000), now = new Date();
  const diff = (now - d) / 1000;
  const hm = d.toLocaleTimeString('ru-RU', { hour: '2-digit', minute: '2-digit' });
  if (diff < 60) return 'только что';
  if (diff < 3600) return `${Math.floor(diff / 60)} мин назад`;
  const day = (x) => new Date(x.getFullYear(), x.getMonth(), x.getDate()).getTime();
  const dd = Math.round((day(now) - day(d)) / 86400000);
  if (dd === 0) return long ? `сегодня в ${hm}` : `сегодня, ${hm}`;
  if (dd === 1) return long ? `вчера в ${hm}` : `вчера, ${hm}`;
  const s = `${d.getDate()} ${MONTHS[d.getMonth()]}${d.getFullYear() !== now.getFullYear() ? ' ' + d.getFullYear() : ''}`;
  return long ? `${s} в ${hm}` : s;
}
const ago = (ts) => {
  if (!ts) return '';
  const m = Math.max(0, Math.floor((Date.now() / 1000 - ts) / 60));
  return m < 1 ? 'только что' : m < 60 ? `${m} ${plural(m, 'минуту', 'минуты', 'минут')} назад` : when(ts, true);
};

const cache = new Map();
const SSR_TITLE = { url: location.pathname + location.search, title: document.title };
const setTitle = (t) => { document.title = location.pathname + location.search === SSR_TITLE.url && SSR_TITLE.title ? SSR_TITLE.title : t; };
const SSR = window.__SSR || {};
async function api(url, ttl = 30000) {
  if (SSR[url]) { const d = SSR[url]; delete SSR[url]; cache.set(url, { t: Date.now(), d }); return d; }
  const hit = cache.get(url);
  if (hit && Date.now() - hit.t < ttl) return hit.d;
  const r = await fetch(url);
  if (!r.ok) { const e = new Error('HTTP ' + r.status); e.status = r.status; throw e; }
  const d = await r.json();
  cache.set(url, { t: Date.now(), d });
  if (cache.size > 120) cache.delete(cache.keys().next().value);
  return d;
}

function toast(text) {
  const t = document.createElement('div');
  t.className = 'toast'; t.textContent = text;
  $('#toasts').append(t);
  setTimeout(() => { t.style.transition = 'opacity .3s'; t.style.opacity = '0'; setTimeout(() => t.remove(), 300); }, 2200);
}

/* ------------------------------------------------------------ icons */
const IC = {
  avto: '<path d="M5 17h14M3.5 13.5l1.7-4.6A2 2 0 0 1 7.1 7.5h9.8a2 2 0 0 1 1.9 1.4l1.7 4.6M3.5 13.5V17a1 1 0 0 0 1 1h1.5M20.5 13.5V17a1 1 0 0 1-1 1H18M3.5 13.5h17"/><circle cx="7.5" cy="15.5" r="1.3"/><circle cx="16.5" cy="15.5" r="1.3"/>',
  nedvizhimost: '<path d="M3.5 10.5 12 3.5l8.5 7V20a1 1 0 0 1-1 1h-15a1 1 0 0 1-1-1z"/><path d="M9.5 21v-6h5v6"/>',
  telefony: '<rect x="6.5" y="2.5" width="11" height="19" rx="2.5"/><path d="M10.5 18.5h3"/>',
  'stroitelstvo-remont': '<path d="M14.5 6.5 18 3l3 3-3.5 3.5M14.5 6.5l3 3M14.5 6.5l-9.8 9.8a2 2 0 0 0 0 2.8l.2.2a2 2 0 0 0 2.8 0l9.8-9.8"/><path d="M3 21h7"/>',
  rabota: '<rect x="3" y="7.5" width="18" height="13" rx="2.5"/><path d="M8.5 7.5V5.5a2 2 0 0 1 2-2h3a2 2 0 0 1 2 2v2M3 13h18"/>',
  uslugi: '<path d="M14.7 6.3a4 4 0 0 0-5.4 5.2L3.5 17.3a1.7 1.7 0 0 0 2.4 2.4l5.8-5.8a4 4 0 0 0 5.2-5.4l-2.5 2.5-2.4-.4-.4-2.4z"/>',
  kompyuter: '<rect x="3" y="4" width="18" height="12" rx="2"/><path d="M8 20h8M12 16v4"/>',
  'bytovaja-elektronika': '<rect x="4.5" y="2.5" width="15" height="19" rx="2.5"/><circle cx="12" cy="13" r="4.5"/><path d="M8 6h.01M11 6h.01"/>',
  mebel: '<path d="M4 11V8a3 3 0 0 1 3-3h10a3 3 0 0 1 3 3v3"/><path d="M2.5 13a2 2 0 0 1 4 0v1.5h11V13a2 2 0 0 1 4 0v4a1.5 1.5 0 0 1-1.5 1.5h-16A1.5 1.5 0 0 1 2.5 17zM5 18.5V21M19 18.5V21"/>',
  'lichnye-veschi': '<path d="M8 3.5 3.5 6l1.5 4 2-.7V20.5h10V9.3l2 .7 1.5-4L16 3.5a4 4 0 0 1-8 0z"/>',
  'selskoe-hozjaistvo': '<path d="M12 21V11M12 11c0-4 2.5-6.5 7-7 0 4.5-2.5 7-7 7zM12 14c0-3-2-5-6-5.5.2 3.6 2.2 5.5 6 5.5z"/><path d="M5 21h14"/>',
  biznes: '<path d="M3.5 20.5h17M6 16.5v-4M10.5 16.5v-8M15 16.5V10M19.5 16.5v-11"/>',
  'sport-otdyh-hobbi': '<circle cx="5.5" cy="16.5" r="3.5"/><circle cx="18.5" cy="16.5" r="3.5"/><path d="M5.5 16.5 9 9h6l3.5 7.5M9 9 7.5 6H6M12 16.5 15 9M13.5 6H16"/>',
  'ohota-i-rybalka': '<path d="M2.5 12s3.5-5 9-5c4 0 6.8 2.4 8 5-1.2 2.6-4 5-8 5-5.5 0-9-5-9-5z"/><path d="M19.5 12l2-2.5v5z"/><circle cx="15.5" cy="11" r=".6"/>',
  'medicina-krasota': '<path d="M12 3c-1 3.5-5.5 6-5.5 10.5a5.5 5.5 0 0 0 11 0C17.5 9 13 6.5 12 3z"/><path d="M9.5 14a2.5 2.5 0 0 0 2.5 2.5"/>',
  prodovolstvie: '<path d="M3.5 9h17l-1.6 9.4a2 2 0 0 1-2 1.6H7.1a2 2 0 0 1-2-1.6z"/><path d="m8 9 3-5.5M16 9l-3-5.5"/>',
  besplatno: '<rect x="3.5" y="8" width="17" height="4" rx="1"/><path d="M5 12v7.5a1 1 0 0 0 1 1h12a1 1 0 0 0 1-1V12M12 8v12.5M12 8S10.5 3.5 7.8 4.3C5.5 5 7.5 8 12 8zM12 8s1.5-4.5 4.2-3.7C18.5 5 16.5 8 12 8z"/>',
  'poisk-lyudei-vstrechi': '<circle cx="9" cy="8" r="3.5"/><path d="M2.5 20a6.5 6.5 0 0 1 13 0"/><circle cx="17.5" cy="15.5" r="2.5"/><path d="m21.5 19.5-2.2-2.2"/>',
  islam: '<path d="M14.5 3.5a8.5 8.5 0 1 0 6 14.5 7 7 0 1 1-6-14.5z"/><path d="m18 7 .7 1.6 1.8.2-1.3 1.2.4 1.8-1.6-.9-1.6.9.4-1.8-1.3-1.2 1.8-.2z"/>',
  raznoe: '<path d="M21 8.5 12 3.5 3 8.5v7l9 5 9-5z"/><path d="M3 8.5l9 5 9-5M12 13.5v7"/>',
};
const CAT_COLORS = {
  avto: ['#e8f1ff', '#2f6bd8'], nedvizhimost: ['#e6f6ef', '#11936f'], telefony: ['#f3ecff', '#7848d6'],
  'stroitelstvo-remont': ['#fff2e3', '#d9781c'], rabota: ['#e8f5fb', '#1a86b8'], uslugi: ['#fdeef0', '#d4465b'],
  kompyuter: ['#ecf0ff', '#4a5bd6'], 'bytovaja-elektronika': ['#e9f7f7', '#17908f'], mebel: ['#f8efe6', '#a8662b'],
  'lichnye-veschi': ['#fdedf6', '#c43d8b'], 'selskoe-hozjaistvo': ['#eef7e4', '#5a9a1f'], biznes: ['#eef1f5', '#44546c'],
  'sport-otdyh-hobbi': ['#e6f7fb', '#1593b5'], 'ohota-i-rybalka': ['#edf3ea', '#4f7a3a'], 'medicina-krasota': ['#fdecef', '#d6436a'],
  prodovolstvie: ['#fff5df', '#c58a10'], besplatno: ['#ffecec', '#e14b4b'], 'poisk-lyudei-vstrechi': ['#f0edfb', '#6b55c9'],
  islam: ['#e7f5ef', '#178a63'], raznoe: ['#f1f1f4', '#5c6275'],
};
const catIcon = (slug) => {
  const [bg, fg] = CAT_COLORS[slug] || ['', ''];
  const dark = document.documentElement.dataset.theme === 'dark';
  const style = bg ? `style="--c:${dark ? fg + '26' : bg};--ci:${fg}"` : '';
  return { style, svg: `<span class="cat-ic" ${style}><svg viewBox="0 0 24 24">${IC[slug] || IC.raznoe}</svg></span>` };
};
const SVG = {
  heart: '<svg viewBox="0 0 24 24"><path d="M12 20.5s-7.5-4.6-9.2-9.4C1.6 7.6 3.8 4 7.4 4c2 0 3.6 1.1 4.6 2.6C13 5.1 14.6 4 16.6 4c3.6 0 5.8 3.6 4.6 7.1-1.7 4.8-9.2 9.4-9.2 9.4z"/></svg>',
  cam: '<svg viewBox="0 0 24 24"><path d="M3 8.5a2 2 0 0 1 2-2h2l1.5-2h7l1.5 2h2a2 2 0 0 1 2 2V18a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2z"/><circle cx="12" cy="13" r="3.5"/></svg>',
  pin: '<svg viewBox="0 0 24 24"><path d="M12 21s-7-6.1-7-11.5a7 7 0 0 1 14 0C19 14.9 12 21 12 21z"/><circle cx="12" cy="9.5" r="2.5"/></svg>',
  eye: '<svg viewBox="0 0 24 24"><path d="M2 12s3.6-7 10-7 10 7 10 7-3.6 7-10 7S2 12 2 12z"/><circle cx="12" cy="12" r="3"/></svg>',
  clock: '<svg viewBox="0 0 24 24"><circle cx="12" cy="12" r="9"/><path d="M12 7v5l3 2"/></svg>',
  hash: '<svg viewBox="0 0 24 24"><path d="M5 9h14M5 15h14M10 4 8 20M16 4l-2 16"/></svg>',
  phone: '<svg viewBox="0 0 24 24"><path d="M5 3.5h3.2l1.6 4.2-2.2 1.4a11 11 0 0 0 7.3 7.3l1.4-2.2 4.2 1.6V19a1.5 1.5 0 0 1-1.6 1.5A16.5 16.5 0 0 1 3.5 5.1 1.5 1.5 0 0 1 5 3.5z"/></svg>',
  wa: '<svg viewBox="0 0 24 24"><path d="M3.5 20.5l1.3-4.4A8.5 8.5 0 1 1 8 19.3z"/><path d="M9 8.5c0 3.5 3 6.5 6.5 6.5l1-1.6-2-1-1 .9a4.5 4.5 0 0 1-2.3-2.3l.9-1-1-2z"/></svg>',
  share: '<svg viewBox="0 0 24 24"><circle cx="18" cy="5.5" r="2.5"/><circle cx="6" cy="12" r="2.5"/><circle cx="18" cy="18.5" r="2.5"/><path d="m8.2 10.8 7.6-4.1M8.2 13.2l7.6 4.1"/></svg>',
  ext: '<svg viewBox="0 0 24 24"><path d="M14 4h6v6M20 4l-9 9M18 14v5a1 1 0 0 1-1 1H5a1 1 0 0 1-1-1V7a1 1 0 0 1 1-1h5"/></svg>',
  l: '<svg viewBox="0 0 24 24"><path d="m15 5-7 7 7 7"/></svg>',
  r: '<svg viewBox="0 0 24 24"><path d="m9 5 7 7-7 7"/></svg>',
  x: '<svg viewBox="0 0 24 24"><path d="M6 6l12 12M18 6 6 18"/></svg>',
  arrow: '<svg viewBox="0 0 24 24" class="i" style="width:18px;height:18px"><path d="M5 12h14M13 6l6 6-6 6"/></svg>',
  search: '<svg class="i" viewBox="0 0 24 24"><circle cx="11" cy="11" r="7"/><path d="m20 20-3.5-3.5"/></svg>',
  filter: '<svg viewBox="0 0 24 24"><path d="M4 6h16M7 12h10M10 18h4"/></svg>',
  info: '<svg viewBox="0 0 24 24"><circle cx="12" cy="12" r="9"/><path d="M12 8h.01M11 12h1v4h1"/></svg>',
  img: '<svg viewBox="0 0 24 24"><rect x="3" y="4" width="18" height="16" rx="3"/><circle cx="9" cy="10" r="2"/><path d="m21 16-5-5-9 9"/></svg>',
  bolt: '<path d="M13 2.5 4.5 13.5H12l-1 8 8.5-11H12z"/>',
  shield: '<path d="M12 3 4.5 6v6c0 4.5 3.2 7.8 7.5 9 4.3-1.2 7.5-4.5 7.5-9V6z"/><path d="m9 12 2 2 4-4"/>',
  sparkle: '<path d="M12 3v4M12 17v4M3 12h4M17 12h4M5.6 5.6l2.8 2.8M15.6 15.6l2.8 2.8M5.6 18.4l2.8-2.8M15.6 8.4l2.8-2.8"/>',
  phoneIc: '<rect x="6.5" y="2.5" width="11" height="19" rx="2.5"/><path d="M10.5 18.5h3"/>',
};

/* ------------------------------------------------------------ favorites */
const FAV_KEY = 'fav:v1';
let favs = (() => { try { return JSON.parse(localStorage.getItem(FAV_KEY)) || {}; } catch { return {}; } })();
const isFav = (id) => !!favs[id];
function saveFavs() {
  localStorage.setItem(FAV_KEY, JSON.stringify(favs));
  const n = Object.keys(favs).length;
  $$('[data-favcount]').forEach((b) => { b.hidden = !n; b.textContent = n; });
}
function toggleFav(ad) {
  if (favs[ad.id]) { delete favs[ad.id]; toast('Удалено из избранного'); }
  else { favs[ad.id] = { ...ad, saved: Date.now() }; toast('Добавлено в избранное'); }
  saveFavs();
  $$(`[data-fav="${ad.id}"]`).forEach((b) => b.classList.toggle('on', isFav(ad.id)));
}
const cardStore = new Map();

/* ------------------------------------------------------------ cards */
function cardHTML(ad, i = 0) {
  cardStore.set(ad.id, ad);
  const fresh = ad.ts && Date.now() / 1000 - ad.ts < 3 * 3600;
  const photo = ad.photo
    ? `<img src="${img(ad.photo, 400)}" srcset="${img(ad.photo, 240)} 240w, ${img(ad.photo, 400)} 400w, ${img(ad.photo, 640)} 640w" sizes="(max-width:720px) 48vw, (max-width:1100px) 30vw, 260px" alt="${esc(ad.title)}" loading="${i < 4 ? 'eager' : 'lazy'}" decoding="async" referrerpolicy="no-referrer">`
    : `<div class="noimg">${SVG.img}</div>`;
  return `<article class="card" style="animation-delay:${Math.min(i, 12) * 30}ms">
    <div class="card-img${ad.photo ? '' : ' ok'}">${photo}
      <div class="card-tags">${ad.pinned ? '<span class="tag gold">VIP</span>' : fresh ? '<span class="tag new">Новое</span>' : ''}${ad.nphotos > 1 ? `<span class="tag">${SVG.cam}${ad.nphotos}</span>` : ''}</div>
    </div>
    <button class="fav-btn${isFav(ad.id) ? ' on' : ''}" data-fav="${ad.id}" aria-label="В избранное">${SVG.heart}</button>
    <div class="card-b">
      ${price(ad)}
      <a class="card-t stretch" href="/ad/${ad.id}">${esc(ad.title)}</a>
      <div class="card-m"><span>${esc(ad.city || ad.sub_name || '')}</span>${ad.city || ad.sub_name ? '<i class="dot"></i>' : ''}<span>${when(ad.ts)}</span></div>
    </div>
  </article>`;
}
const skelCards = (n = 8) => Array.from({ length: n }, () => '<div class="card skel"><div class="card-img"></div><div class="line" style="width:45%"></div><div class="line"></div><div class="line" style="width:70%"></div></div>').join('');
function hydrateImages(root = app) {
  $$('.card-img img, .gal-track img, .thumbs img', root).forEach((im) => {
    const done = () => im.closest('.card-img')?.classList.add('ok');
    if (im.complete && im.naturalWidth) done();
    else {
      im.addEventListener('load', done, { once: true });
      im.addEventListener('error', () => {
        const box = im.closest('.card-img');
        if (box) { box.classList.add('ok'); im.replaceWith(Object.assign(document.createElement('div'), { className: 'noimg', innerHTML: SVG.img })); }
      }, { once: true });
    }
  });
}

/* ------------------------------------------------------------ meta */
let META = null;
const metaReady = api('/api/meta', 60000).then((m) => { META = m; renderFooter(); return m; });
const catName = (slug) => META?.categories.find((c) => c.slug === slug)?.name || slug;
function renderFooter() {
  $('#ftr-cats').innerHTML = META.categories.map((c) => `<a href="/c/${c.slug}">${esc(c.name)}</a>`).join('');
  $('#ftr-upd').textContent = META.updated_at ? `Обновлено ${ago(META.updated_at)} · ${num(META.total)} объявлений` : '';
  $('#year').textContent = new Date().getFullYear();
}

/* ------------------------------------------------------------ router */
let cleanup = [];
const onLeave = (fn) => cleanup.push(fn);
const scrollPos = new Map();
let navId = 0;

function go(url, { replace = false } = {}) {
  const u = new URL(url, location.origin);
  if (u.origin !== location.origin) { location.href = url; return; }
  scrollPos.set(history.state?.k, scrollY);
  const k = Math.random().toString(36).slice(2);
  history[replace ? 'replaceState' : 'pushState']({ k }, '', u.pathname + u.search + u.hash);
  render(true);
}
addEventListener('popstate', () => render(false));
document.addEventListener('click', (e) => {
  const fav = e.target.closest('[data-fav]');
  if (fav) {
    e.preventDefault(); e.stopPropagation();
    const id = +fav.dataset.fav;
    toggleFav(cardStore.get(id) || favs[id] || { id });
    return;
  }
  const a = e.target.closest('a[href]');
  if (!a || a.target || e.metaKey || e.ctrlKey || e.shiftKey || e.button) return;
  const href = a.getAttribute('href');
  if (!href.startsWith('/') || href.startsWith('//') || href.startsWith('/img/')) return;
  e.preventDefault();
  go(href);
});

async function render(isPush) {
  const id = ++navId;
  cleanup.forEach((f) => { try { f(); } catch {} });
  cleanup = [];
  document.body.classList.remove('has-cta', 'at-hero');
  const { pathname, searchParams } = new URL(location.href);
  const parts = pathname.split('/').filter(Boolean);
  const nav = parts[0] === 'cats' ? 'cats' : parts[0] === 'fav' ? 'fav' : parts[0] === 'search' ? 'search' : !parts.length ? 'home' : '';
  $$('.bnav a').forEach((a) => a.classList.toggle('on', a.dataset.nav === nav));
  const q = searchParams.get('q') || '';
  $('#hsearch input').value = parts[0] === 'search' || parts[0] === 'c' ? q : '';

  const swap = async () => {
    try {
      if (!parts.length) await pageHome(id);
      else if (parts[0] === 'c' && parts[1]) await pageList(id, { cat: parts[1], sub: parts[2] });
      else if (parts[0] === 'search') await pageList(id, {});
      else if (parts[0] === 'ad' && parts[1]) await pageAd(id, +parts[1]);
      else if (parts[0] === 'fav') await pageFav(id);
      else if (parts[0] === 'cats') await pageCats(id);
      else if (parts[0] === 'rights') pageRights();
      else page404();
    } catch (err) {
      if (id !== navId) return;
      console.error(err);
      app.innerHTML = emptyHTML('Что-то пошло не так', err.status === 404 || err.status === 410 ? 'Объявление не найдено или уже снято с публикации.' : 'Не удалось загрузить данные. Проверьте соединение и попробуйте ещё раз.', '<a class="btn btn-p" href="/">На главную</a>');
    }
  };
  await swap();
  if (id !== navId) return;
  const saved = !isPush && scrollPos.get(history.state?.k);
  requestAnimationFrame(() => scrollTo({ top: saved || 0, behavior: 'instant' }));
}

function emptyHTML(title, text, actions = '', icon = SVG.search) {
  return `<div class="wrap empty"><div class="em">${icon}</div><h3>${title}</h3><p>${text}</p>${actions}</div>`;
}
function page404() {
  setTitle('Страница не найдена — Беркат Нью');
  app.innerHTML = emptyHTML('Страница не найдена', 'Возможно, ссылка устарела. Загляните в каталог — там тысячи свежих объявлений.', '<a class="btn btn-p" href="/cats">Открыть каталог</a>');
}

/* ------------------------------------------------------------ search box */
function bindSearch(form, { onSubmit } = {}) {
  const input = $('input', form), box = $('.suggest', form);
  let t, active = -1, items = [], lastQ = '';
  const close = () => { box.hidden = true; active = -1; };
  const paint = () => {
    const q = input.value.trim();
    box.innerHTML = items.map((it, i) => `<a href="/ad/${it.id}" class="${i === active ? 'on' : ''}">${SVG.search}<span>${esc(it.title)}</span><small>${it.price ? num(it.price) + ' ₽' : ''}</small></a>`).join('')
      + `<a href="/search?q=${encodeURIComponent(q)}" class="all ${active === items.length ? 'on' : ''}">${SVG.arrow}<span>Все результаты по «${esc(q)}»</span></a>`;
    box.hidden = false;
  };
  input.addEventListener('input', () => {
    clearTimeout(t);
    const q = input.value.trim();
    if (q.length < 2) { close(); return; }
    t = setTimeout(async () => {
      lastQ = q;
      try {
        const d = await api('/api/suggest?q=' + encodeURIComponent(q), 60000);
        if (lastQ !== q || document.activeElement !== input) return;
        items = d.items; active = -1; paint();
      } catch {}
    }, 160);
  });
  input.addEventListener('keydown', (e) => {
    if (box.hidden) return;
    if (e.key === 'ArrowDown') { active = Math.min(items.length, active + 1); paint(); e.preventDefault(); }
    else if (e.key === 'ArrowUp') { active = Math.max(-1, active - 1); paint(); e.preventDefault(); }
    else if (e.key === 'Escape') close();
    else if (e.key === 'Enter' && active >= 0) { e.preventDefault(); $$('a', box)[active]?.click(); close(); }
  });
  input.addEventListener('blur', () => setTimeout(close, 150));
  box.addEventListener('click', () => { close(); input.blur(); });
  form.addEventListener('submit', (e) => {
    e.preventDefault(); close(); input.blur();
    const q = input.value.trim();
    if (onSubmit) onSubmit(q); else go('/search' + (q ? '?q=' + encodeURIComponent(q) : ''));
  });
}
bindSearch($('#hsearch'), {
  onSubmit(q) {
    const p = new URL(location.href);
    if (p.pathname.startsWith('/c/') || p.pathname === '/search') {
      if (q) p.searchParams.set('q', q); else p.searchParams.delete('q');
      go(p.pathname + p.search);
    } else go('/search' + (q ? '?q=' + encodeURIComponent(q) : ''));
  },
});
addEventListener('keydown', (e) => {
  if (e.key === '/' && !/INPUT|TEXTAREA|SELECT/.test(document.activeElement.tagName)) { e.preventDefault(); $('#hsearch input').focus(); }
});

/* ------------------------------------------------------------ rails */
function railHTML(items, id) {
  return `<div class="rail-wrap"><button class="rail-nav l" data-rail="${id}" data-dir="-1" aria-label="Назад">${SVG.l}</button><div class="rail" id="${id}">${items.map(cardHTML).join('')}</div><button class="rail-nav r" data-rail="${id}" data-dir="1" aria-label="Вперёд">${SVG.r}</button></div>`;
}
document.addEventListener('click', (e) => {
  const b = e.target.closest('[data-rail]');
  if (!b) return;
  const r = document.getElementById(b.dataset.rail);
  r.scrollBy({ left: r.clientWidth * 0.9 * +b.dataset.dir, behavior: 'smooth' });
});

/* ------------------------------------------------------------ home */
let hero3d = null;
async function pageHome(id) {
  setTitle('Беркат Нью — свежие объявления Ингушетии: авто, работа, недвижимость');
  const meta = await metaReady;
  if (id !== navId) return;
  document.body.classList.add('at-hero');
  const chips = [['Автомобили', '/c/avto/legkovye-avtomobili'], ['Квартиры', '/c/nedvizhimost/kvartira'], ['Дома', '/c/nedvizhimost/dom'], ['Вакансии', '/c/rabota/vakansii'], ['iPhone', '/search?q=iphone'], ['Шины и диски', '/c/avto/shiny-i-diski'], ['Животные', '/c/selskoe-hozjaistvo/zhivotnye'], ['Бесплатно', '/c/besplatno']];
  app.innerHTML = `
  <section class="hero">
    <div class="hero-canvas" id="hero3d"></div>
    <div class="hero-in">
      <div class="hero-kicker"><span class="pulse"></span>Обновлено ${esc(ago(meta.updated_at) || 'недавно')}</div>
      <h1>Свежие объявления <em>Ингушетии</em></h1>
      <p class="hero-sub">Доска объявлений Ингушетии: ${num(meta.total)} ${plural(meta.total, 'объявление', 'объявления', 'объявлений')} — авто, дома, работа и услуги. Быстрый поиск, удобные фильтры и новые предложения каждый день.</p>
      <form class="hero-search" id="hero-search" role="search" autocomplete="off">
        ${SVG.search}
        <input type="search" name="q" placeholder="Например: Приора, квартира в Магасе, сварщик…" aria-label="Что ищете?" enterkeyhint="search">
        <button class="btn btn-p" type="submit">${SVG.search.replace('class="i"', '')}<span>Найти</span></button>
        <div class="suggest" hidden></div>
      </form>
      <div class="chips">${chips.map(([t, h]) => `<a class="chip" href="${h}">${t}</a>`).join('')}</div>
      <div class="hero-stats">
        <div><b data-count="${meta.total}">0</b><span>объявлений</span></div>
        <div><b data-count="${meta.fresh24h}">0</b><span>новых за сутки</span></div>
        <div><b data-count="${meta.categories.filter((c) => c.count).length}">0</b><span>категорий</span></div>
      </div>
    </div>
  </section>
  <section class="wrap sec">
    <div class="sec-h"><div><h2>Категории</h2></div><a class="more" href="/cats">Весь каталог ${SVG.arrow}</a></div>
    <div class="cats">${meta.categories.filter((c) => c.count).map((c) => { const ic = catIcon(c.slug); return `<a class="cat" href="/c/${c.slug}" ${ic.style}>${ic.svg}<div><b>${esc(c.name)}</b><br><small>${num(c.count)}</small></div></a>`; }).join('')}</div>
  </section>
  <div id="home-feed">
    <section class="wrap sec"><div class="sec-h"><h2>Популярное</h2></div><div class="grid">${skelCards(isMobile() ? 4 : 5)}</div></section>
  </div>
  <section class="wrap features">
    ${[['bolt', 'Всегда свежее', 'Новые объявления появляются каждый день — автоматически.'], ['sparkle', 'Красиво и быстро', 'Сжатые фото, мгновенный поиск и удобные фильтры.'], ['shield', 'Без регистрации', 'Сохраняйте понравившееся в избранное прямо в браузере.'], ['phoneIc', 'Звонок в одно касание', 'Телефон и WhatsApp продавца — на странице объявления.']]
      .map(([ic, t, p]) => `<div class="feat"><span class="cat-ic"><svg viewBox="0 0 24 24">${SVG[ic]}</svg></span><b>${t}</b><p>${p}</p></div>`).join('')}
  </section>`;
  bindSearch($('#hero-search'));
  countUp();
  mountHero3d();
  heroHeaderObserver();

  const feed = await api('/api/home', 60000);
  if (id !== navId) return;
  const sec = (title, sub, items, more, railId) => items.length ? `<section class="wrap sec"><div class="sec-h"><div><h2>${title}</h2>${sub ? `<p>${sub}</p>` : ''}</div>${more ? `<a class="more" href="${more}">Смотреть все ${SVG.arrow}</a>` : ''}</div>${railId ? railHTML(items, railId) : `<div class="grid">${items.map(cardHTML).join('')}</div>`}</section>` : '';
  $('#home-feed').innerHTML =
    sec('Популярное', 'Самые просматриваемые за последние 3 дня', feed.popular, null, 'r-pop') +
    sec('Автомобили', 'Свежие предложения от владельцев и дилеров', feed.cars, '/c/avto/legkovye-avtomobili', 'r-cars') +
    sec('Недвижимость', 'Квартиры, дома и участки', feed.realty, '/c/nedvizhimost', 'r-realty') +
    sec('Свежие объявления', 'Только что опубликованные', feed.latest, '/search', null) +
    `<div class="wrap" style="display:flex;justify-content:center;padding-top:26px"><a class="btn btn-l" href="/search">Смотреть все объявления ${SVG.arrow}</a></div>`;
  hydrateImages();
}

function countUp() {
  $$('[data-count]').forEach((el) => {
    const to = +el.dataset.count;
    if (reduceMotion) { el.textContent = num(to); return; }
    const t0 = performance.now(), dur = 1400;
    const step = (t) => {
      const k = Math.min(1, (t - t0) / dur), e = 1 - Math.pow(1 - k, 4);
      el.textContent = num(Math.round(to * e));
      if (k < 1 && el.isConnected) requestAnimationFrame(step);
    };
    requestAnimationFrame(step);
  });
}

function heroHeaderObserver() {
  const hero = $('.hero');
  if (!hero) return;
  const io = new IntersectionObserver(([en]) => document.body.classList.toggle('at-hero', en.intersectionRatio > 0.15), { threshold: [0, 0.15, 0.3] });
  io.observe(hero);
  onLeave(() => io.disconnect());
}

function mountHero3d() {
  const box = $('#hero3d');
  if (!box) return;
  let disposed = false;
  onLeave(() => { disposed = true; hero3d?.dispose(); hero3d = null; });
  if (isMobile() || navigator.connection?.saveData || (navigator.hardwareConcurrency || 8) <= 4) return; // static gradient instead
  const start = () => import('./hero3d.js' + V).then((m) => {
    if (disposed || !box.isConnected) return;
    hero3d = m.mountHero(box, { dark: document.documentElement.dataset.theme === 'dark', mobile: isMobile(), reduceMotion });
    requestAnimationFrame(() => box.classList.add('on'));
  }).catch((e) => console.warn('3D disabled', e));
  const idle = () => ('requestIdleCallback' in window) ? requestIdleCallback(start, { timeout: 4000 }) : setTimeout(start, 1500);
  const later = () => setTimeout(idle, 2500);
  document.readyState === 'complete' ? later() : addEventListener('load', later, { once: true });
}

/* ------------------------------------------------------------ listing */
const SORT_LABELS = { new: 'Сначала новые', cheap: 'Сначала дешёвые', expensive: 'Сначала дорогие', popular: 'Популярные' };
const listCache = new Map();

function filtersHTML(p, meta) {
  const cities = meta.cities.slice(0, 30);
  return `<div class="filters">
    <h3>Фильтры <button type="button" data-reset>Сбросить</button></h3>
    <div class="fld"><label for="f-city">Город</label>
      <select class="sel" id="f-city" name="city"><option value="">Все города</option>${cities.map((c) => `<option ${p.city === c.name ? 'selected' : ''} value="${esc(c.name)}">${esc(c.name)} (${num(c.count)})</option>`).join('')}</select></div>
    <div class="fld"><span>Цена, ₽</span><div class="row2">
      <input class="inp" name="min" inputmode="numeric" placeholder="от" value="${esc(p.min || '')}">
      <input class="inp" name="max" inputmode="numeric" placeholder="до" value="${esc(p.max || '')}"></div></div>
    <div class="fld"><span>Период</span><div class="seg" data-seg="days">
      ${[['', 'Все'], ['1', 'Сутки'], ['3', '3 дня'], ['7', 'Неделя']].map(([v, t]) => `<button type="button" data-v="${v}" class="${(p.days || '') === v ? 'on' : ''}">${t}</button>`).join('')}</div></div>
    <label class="sw">Только с фото <input type="checkbox" name="photo" ${p.photo === '1' ? 'checked' : ''}></label>
    <div class="fld"><label for="f-sort">Сортировка</label>
      <select class="sel" id="f-sort" name="sort">${Object.entries(SORT_LABELS).map(([k, v]) => `<option value="${k}" ${p.sort === k ? 'selected' : ''}>${v}</option>`).join('')}${p.q ? `<option value="rank" ${!p.sort || p.sort === 'rank' ? 'selected' : ''}>По релевантности</option>` : ''}</select></div>
  </div>`;
}

async function pageList(id, { cat, sub }) {
  const meta = await metaReady;
  if (id !== navId) return;
  const url = new URL(location.href);
  const p = Object.fromEntries(url.searchParams);
  const c = cat ? meta.categories.find((x) => x.slug === cat) : null;
  if (cat && !c) return page404();
  const subObj = c && sub ? c.subs.find((s) => s.slug === sub) : null;
  const seo = c && !p.q ? (meta.seo || {})[subObj ? `${c.slug}/${subObj.slug}` : c.slug] : null;
  const title = p.q && !c ? `«${p.q}»` : seo ? seo : subObj ? `${subObj.name} в Ингушетии` : c ? `${c.name} в Ингушетии` : 'Все объявления';
  setTitle(`${title} — Беркат Нью`);

  app.innerHTML = `
  <div class="wrap page-h">
    <div class="crumbs"><a href="/">Главная</a>${c ? `<i>/</i><a href="/c/${c.slug}">${esc(c.name)}</a>` : '<i>/</i><span>Поиск</span>'}${subObj ? `<i>/</i><span>${esc(subObj.name)}</span>` : ''}</div>
    <h1>${esc(title)}${p.q && c ? ` <small>по запросу «${esc(p.q)}»</small>` : ''}</h1>
    ${c && c.subs.length ? `<div class="subs"><a class="chip ${!sub ? 'on' : ''}" href="/c/${c.slug}${url.search}">Все <small>${num(c.count)}</small></a>${c.subs.map((s) => `<a class="chip ${s.slug === sub ? 'on' : ''}" href="/c/${c.slug}/${s.slug}${url.search}">${esc(s.name)} <small>${num(s.count)}</small></a>`).join('')}</div>` : ''}
    ${!c ? `<div class="subs">${meta.categories.filter((x) => x.count).map((x) => `<a class="chip" href="/c/${x.slug}${url.search}">${esc(x.name)}</a>`).join('')}</div>` : ''}
  </div>
  <div class="wrap lst">
    ${filtersHTML(p, meta)}
    <div>
      <div class="toolbar"><span class="count" id="count">&nbsp;</span>
        <div class="tb-r"><button class="btn fbtn" id="fbtn">${SVG.filter}Фильтры</button>
        <select class="sel hide-m" id="sort2" aria-label="Сортировка">${Object.entries(SORT_LABELS).map(([k, v]) => `<option value="${k}" ${p.sort === k ? 'selected' : ''}>${v}</option>`).join('')}${p.q ? `<option value="rank" ${!p.sort || p.sort === 'rank' ? 'selected' : ''}>По релевантности</option>` : ''}</select></div></div>
      <div class="grid" id="grid">${skelCards(12)}</div>
      <div class="loadmore" id="more"></div>
    </div>
  </div>`;

  const apply = (patch) => {
    const u = new URL(location.href);
    for (const [k, v] of Object.entries(patch)) { if (v === '' || v == null || v === false) u.searchParams.delete(k); else u.searchParams.set(k, v); }
    go(u.pathname + u.search, { replace: true });
  };
  const bindFilters = (root, onDone) => {
    $('[name=city]', root).onchange = (e) => { apply({ city: e.target.value }); onDone?.(); };
    $('[name=sort]', root).onchange = (e) => { apply({ sort: e.target.value }); onDone?.(); };
    $('[name=photo]', root).onchange = (e) => { apply({ photo: e.target.checked ? '1' : '' }); onDone?.(); };
    $$('[data-seg] button', root).forEach((b) => (b.onclick = () => { apply({ days: b.dataset.v }); onDone?.(); }));
    let pt;
    $$('[name=min],[name=max]', root).forEach((inp) => (inp.oninput = () => {
      inp.value = inp.value.replace(/\D/g, '');
      clearTimeout(pt); pt = setTimeout(() => apply({ [inp.name]: inp.value }), 700);
    }));
    $('[data-reset]', root).onclick = () => { const u = new URL(location.href); go(u.pathname + (p.q ? '?q=' + encodeURIComponent(p.q) : ''), { replace: true }); onDone?.(); };
  };
  bindFilters($('.lst > .filters'));
  $('#sort2').onchange = (e) => apply({ sort: e.target.value });
  $('#fbtn').onclick = () => openSheet(filtersHTML(p, meta), (root, close) => bindFilters(root, close));

  // data
  const key = url.pathname + url.search;
  const base = new URLSearchParams({ ...p, limit: 24 });
  if (cat) base.set('cat', cat);
  if (sub) base.set('sub', sub);
  const st = listCache.get(key) || { items: [], page: 0, total: null, done: false };
  listCache.set(key, st);
  const grid = $('#grid'), more = $('#more');
  const setCount = () => { $('#count').textContent = st.total == null ? '' : `${num(st.total)} ${plural(st.total, 'объявление', 'объявления', 'объявлений')}`; };
  let loading = false;
  async function loadNext() {
    if (loading || st.done) return;
    loading = true;
    more.innerHTML = st.page ? '<div class="spinner"></div>' : '';
    try {
      base.set('page', st.page + 1);
      const d = await api('/api/ads?' + base, 30000);
      if (id !== navId) return;
      if (st.page === 0) grid.innerHTML = '';
      st.page++; st.total = d.total;
      st.items.push(...d.items);
      st.done = d.items.length < d.limit || st.items.length >= d.total;
      grid.insertAdjacentHTML('beforeend', d.items.map((a, i) => cardHTML(a, i)).join(''));
      hydrateImages(grid);
      setCount();
      if (!st.items.length) {
        grid.outerHTML = emptyHTML('Ничего не нашлось', 'Попробуйте изменить запрос или сбросить фильтры — объявлений у нас много.', `<a class="btn btn-p" href="${c ? '/c/' + c.slug : '/search'}">Сбросить фильтры</a>`);
      }
    } catch (e) {
      more.innerHTML = '<button class="btn" id="retry">Повторить загрузку</button>';
      $('#retry').onclick = () => loadNext();
    } finally {
      loading = false;
      if (more.querySelector('.spinner')) more.innerHTML = '';
    }
  }
  if (st.items.length) {
    grid.innerHTML = st.items.map((a) => cardHTML(a, 99)).join('');
    hydrateImages(grid); setCount();
  } else await loadNext();
  const io = new IntersectionObserver((en) => { if (en[0].isIntersecting) loadNext(); }, { rootMargin: '900px 0px' });
  io.observe(more);
  onLeave(() => io.disconnect());
}

function openSheet(html, bind) {
  const bg = document.createElement('div'); bg.className = 'sheet-bg';
  const sh = document.createElement('div'); sh.className = 'sheet'; sh.innerHTML = html + '<button class="btn btn-p btn-block" style="margin-top:18px" data-close>Показать</button>';
  document.body.append(bg, sh);
  document.documentElement.style.overflow = 'hidden';
  const close = () => { bg.remove(); sh.remove(); document.documentElement.style.overflow = ''; };
  bg.onclick = close; $('[data-close]', sh).onclick = close;
  bind(sh, close);
  onLeave(close);
}

/* ------------------------------------------------------------ ad page */
function linkify(text) {
  let s = esc(text);
  s = s.replace(/(https?:\/\/[^\s<]+)/g, '<a href="$1" target="_blank" rel="noopener nofollow ugc">$1</a>');
  s = s.replace(/(?<![\d\w])((?:\+7|8)[\s(-]*\d{3}[\s)-]*\d{3}[\s-]*\d{2}[\s-]*\d{2})(?!\d)/g, (m) => `<a href="tel:${telDigits(m)}">${m}</a>`);
  return s;
}
function telDigits(p) {
  let d = String(p || '').replace(/\D/g, '');
  if (d.length === 11 && d[0] === '8') d = '7' + d.slice(1);
  if (d.length === 10) d = '7' + d;
  return '+' + d;
}

async function pageAd(id, adId) {
  app.innerHTML = `<div class="wrap" style="padding-top:20px"><div class="ad"><div><div class="card skel"><div class="card-img" style="aspect-ratio:4/3;border-radius:24px"></div></div></div><div class="panel"><div class="skel"><div class="line" style="width:50%;height:30px"></div><div class="line"></div><div class="line" style="width:80%"></div></div></div></div></div>`;
  const [data] = await Promise.all([api('/api/ad/' + adId, 60000), metaReady]);
  if (id !== navId) return;
  renderAd(id, data);
  if (data.ad.pending) {
    // details (properties, full description, all photos) are being fetched from the source right now
    try {
      cache.delete('/api/ad/' + adId);
      const full = await api(`/api/ad/${adId}?wait=1`, 0);
      if (id !== navId) return;
      cache.set('/api/ad/' + adId, { t: Date.now(), d: full });
      const changed = full.ad.full_text !== data.ad.full_text || full.ad.props.length || full.ad.photos.length !== data.ad.photos.length;
      if (changed) {
        const y = scrollY, gi = $('#gal') ? Math.round($('#gal').scrollLeft / $('#gal').clientWidth) : 0;
        cleanup.forEach((f) => { try { f(); } catch {} }); cleanup = [];
        renderAd(id, full);
        scrollTo({ top: y, behavior: 'instant' });
        const g = $('#gal'); if (g && gi) g.scrollLeft = g.clientWidth * gi;
      }
    } catch (e) {
      if (e.status === 410 && id === navId) toast('Объявление снято с публикации');
    }
  }
}

function renderAd(id, { ad, similar, same_author: same }) {
  cardStore.set(ad.id, { id: ad.id, title: ad.title, price: ad.price, price_raw: ad.price_raw, city: ad.city, ts: ad.ts, photo: ad.photos[0]?.[1], nphotos: ad.nphotos, sub_name: ad.sub_name, pinned: ad.pinned });
  setTitle(`${ad.title} — Беркат Нью`);
  const photos = ad.photos.map((p) => p[1]);
  const text = ad.full_text || ad.text || '';
  const tel = ad.phone ? telDigits(ad.phone) : '';
  const wa = tel ? `https://wa.me/${tel.slice(1)}?text=${encodeURIComponent('Здравствуйте! Пишу по объявлению «' + ad.title + '»')}` : '';
  const c = META.categories.find((x) => x.slug === ad.cat);
  const author = ad.author && !/^\+?\d[\d\s()-]+$/.test(ad.author) ? ad.author : 'Продавец';
  const actions = tel ? `<a class="btn btn-p btn-l" href="tel:${tel}" data-phone>${SVG.phone}<span>${esc(ad.phone)}</span></a>
      <div class="row2"><a class="btn btn-wa" href="${wa}" target="_blank" rel="noopener">${SVG.wa}WhatsApp</a><button class="btn" data-share>${SVG.share}Поделиться</button></div>` :
    `<button class="btn" data-share>${SVG.share}Поделиться</button>`;

  app.innerHTML = `
  <div class="wrap page-h" style="padding-bottom:12px">
    <div class="crumbs"><a href="/">Главная</a><i>/</i><a href="/c/${ad.cat}">${esc(c?.name || ad.cat)}</a>${ad.sub ? `<i>/</i><a href="/c/${ad.cat}/${ad.sub}">${esc(ad.sub_name)}</a>` : ''}</div>
  </div>
  <div class="wrap ad">
    <div class="ad-gal">
      ${photos.length ? `<div class="gal">
        <div class="gal-track" id="gal">${photos.map((p, i) => `<figure data-i="${i}"><div class="bg" style="background-image:url('${img(p, 240)}')"></div><img src="${img(p, isMobile() ? 640 : 960)}" alt="${esc(ad.title)} — фото ${i + 1}" ${i ? 'loading="lazy"' : 'fetchpriority="high"'} decoding="async"></figure>`).join('')}</div>
        ${photos.length > 1 ? `<button class="gal-nav l" data-g="-1" aria-label="Предыдущее фото">${SVG.l}</button><button class="gal-nav r" data-g="1" aria-label="Следующее фото">${SVG.r}</button>` : ''}
        <span class="tag gal-count" id="gcount">${SVG.cam}1 / ${photos.length}</span>
        <button class="fav-btn${isFav(ad.id) ? ' on' : ''}" data-fav="${ad.id}" aria-label="В избранное" style="top:14px;right:14px;width:44px;height:44px">${SVG.heart}</button>
      </div>
      ${photos.length > 1 ? `<div class="thumbs" id="thumbs">${photos.map((p, i) => `<button data-t="${i}" class="${i ? '' : 'on'}" aria-label="Фото ${i + 1}"><img src="${img(p, 240)}" alt="" loading="lazy"></button>`).join('')}</div>` : ''}`
      : `<div class="gal-empty"><div style="text-align:center">${SVG.img.replace('<svg', '<svg style="width:54px;height:54px;fill:none;stroke:currentColor;stroke-width:1.3"')}<p>Автор не добавил фотографии</p></div></div>`}
    </div>
    <div class="ad-body">
      ${ad.props.length ? `<h2>Характеристики</h2><div class="props">${ad.props.map(([k, v]) => `<div class="prop"><span>${esc(k)}</span><b>${esc(v)}</b></div>`).join('')}</div>` : ''}
      ${text ? `<h2>Описание</h2><div class="desc">${linkify(text)}</div>` : ''}
    </div>
    <aside class="ad-side">
      <div class="panel">
        ${price(ad, true)}
        <h1 class="ad-title">${esc(ad.title)}</h1>
        <div class="ad-meta">
          ${ad.city ? `<span class="meta-i">${SVG.pin}${esc(ad.city)}</span>` : ''}
          <span class="meta-i">${SVG.clock}${when(ad.ts, true)}</span>
          <span class="meta-i">${SVG.eye}${num(ad.views)}</span>
        </div>
        <div class="ad-actions">${actions}</div>
      </div>
      <div class="panel">
        <div class="seller"><div class="ava">${esc(author[0].toUpperCase())}</div><div><b>${esc(author)}</b><span>${same.length ? `Ещё ${same.length} ${plural(same.length, 'объявление', 'объявления', 'объявлений')}` : 'Частное лицо'}</span></div></div>
      </div>
      <div class="note">${SVG.info}<span>Не переводите предоплату незнакомым продавцам. Встречайтесь в людных местах и проверяйте товар до оплаты.</span></div>
      <div class="ad-meta" style="padding:0 6px"><span class="meta-i">${SVG.hash}ID ${ad.id}</span>${ad.expires ? `<span class="meta-i">До ${new Date(ad.expires * 1000).toLocaleDateString('ru-RU')}</span>` : ''}<a class="meta-i" href="${esc(ad.url)}" target="_blank" rel="noopener nofollow" style="color:var(--accent)">${SVG.ext}Оригинал на berkat.ru</a><a class="meta-i" href="mailto:tetrixuno@gmail.com?subject=${encodeURIComponent('Жалоба на объявление ID ' + ad.id)}">${SVG.info}Пожаловаться</a></div>
    </aside>
  </div>
  ${same.length ? `<section class="wrap sec"><div class="sec-h"><h2>Другие объявления продавца</h2></div>${railHTML(same, 'r-same')}</section>` : ''}
  ${similar.length ? `<section class="wrap sec"><div class="sec-h"><h2>Похожие объявления</h2>${ad.sub ? `<a class="more" href="/c/${ad.cat}/${ad.sub}">Смотреть все ${SVG.arrow}</a>` : ''}</div>${railHTML(similar, 'r-sim')}</section>` : ''}
  ${tel ? `<div class="mobile-cta"><a class="btn btn-p" href="tel:${tel}">${SVG.phone}Позвонить</a><a class="btn btn-wa" href="${wa}" target="_blank" rel="noopener">${SVG.wa}WhatsApp</a></div>` : ''}`;
  if (tel) document.body.classList.add('has-cta');
  hydrateImages();

  $$('[data-share]').forEach((b) => (b.onclick = async () => {
    const data = { title: ad.title, url: location.href };
    try {
      if (navigator.share) await navigator.share(data);
      else { await navigator.clipboard.writeText(location.href); toast('Ссылка скопирована'); }
    } catch {}
  }));

  const gal = $('#gal');
  if (!gal) return;
  const count = $('#gcount'), thumbs = $$('#thumbs button');
  const cur = () => Math.round(gal.scrollLeft / gal.clientWidth);
  const goTo = (i) => gal.scrollTo({ left: gal.clientWidth * Math.max(0, Math.min(photos.length - 1, i)), behavior: reduceMotion ? 'auto' : 'smooth' });
  gal.addEventListener('scroll', () => {
    const i = cur();
    count.innerHTML = `${SVG.cam}${i + 1} / ${photos.length}`;
    thumbs.forEach((t, k) => t.classList.toggle('on', k === i));
  }, { passive: true });
  $$('[data-g]').forEach((b) => (b.onclick = () => goTo(cur() + +b.dataset.g)));
  thumbs.forEach((t) => (t.onclick = () => goTo(+t.dataset.t)));
  gal.addEventListener('click', (e) => { const f = e.target.closest('figure'); if (f) openLightbox(photos, +f.dataset.i, ad.title); });
  const keys = (e) => { if (!$('#lb').hidden) return; if (e.key === 'ArrowRight') goTo(cur() + 1); if (e.key === 'ArrowLeft') goTo(cur() - 1); };
  addEventListener('keydown', keys);
  onLeave(() => removeEventListener('keydown', keys));
}

function openLightbox(photos, start, title) {
  const lb = $('#lb');
  lb.innerHTML = `<div class="lb-top"><span id="lbc">${start + 1} / ${photos.length}</span><button aria-label="Закрыть" data-x>${SVG.x}</button></div>
    <div class="gal-track" id="lbt">${photos.map((p, i) => `<figure><img src="${img(p, 960)}" alt="${esc(title)} — фото ${i + 1}" loading="${Math.abs(i - start) < 2 ? 'eager' : 'lazy'}"></figure>`).join('')}</div>`;
  lb.hidden = false;
  document.documentElement.style.overflow = 'hidden';
  const t = $('#lbt');
  requestAnimationFrame(() => (t.scrollLeft = t.clientWidth * start));
  t.addEventListener('scroll', () => ($('#lbc').textContent = `${Math.round(t.scrollLeft / t.clientWidth) + 1} / ${photos.length}`), { passive: true });
  const close = () => { lb.hidden = true; lb.innerHTML = ''; document.documentElement.style.overflow = ''; removeEventListener('keydown', key); };
  const key = (e) => {
    if (e.key === 'Escape') close();
    if (e.key === 'ArrowRight') t.scrollBy({ left: t.clientWidth, behavior: 'smooth' });
    if (e.key === 'ArrowLeft') t.scrollBy({ left: -t.clientWidth, behavior: 'smooth' });
  };
  addEventListener('keydown', key);
  $('[data-x]', lb).onclick = close;
  onLeave(close);
}

/* ------------------------------------------------------------ favorites */
async function pageFav(id) {
  setTitle('Избранное — Беркат Нью');
  const ids = Object.keys(favs);
  const head = `<div class="wrap page-h"><div class="crumbs"><a href="/">Главная</a><i>/</i><span>Избранное</span></div><h1>Избранное${ids.length ? ` <small>${ids.length}</small>` : ''}</h1></div>`;
  if (!ids.length) {
    app.innerHTML = head + emptyHTML('Здесь пока пусто', 'Нажимайте на сердечко на карточке объявления — оно сохранится здесь, даже без регистрации.', '<a class="btn btn-p" href="/search">Смотреть объявления</a>', SVG.heart);
    return;
  }
  const local = Object.values(favs).sort((a, b) => b.saved - a.saved);
  app.innerHTML = head + `<div class="wrap" style="padding:18px 0 40px"><div class="grid" id="grid">${local.map(cardHTML).join('')}</div></div>`;
  hydrateImages();
  try {
    const d = await api('/api/ads?limit=60&sort=new&ids=' + ids.slice(0, 200).join(','), 0);
    if (id !== navId) return;
    const fresh = new Map(d.items.map((x) => [x.id, x]));
    let changed = false;
    for (const k of ids) {
      if (fresh.has(+k)) { favs[k] = { ...fresh.get(+k), saved: favs[k].saved }; }
    }
    saveFavs();
    const gone = local.filter((x) => !fresh.has(x.id)).length;
    if (gone && d.items.length) toast(`${gone} ${plural(gone, 'объявление снято', 'объявления сняты', 'объявлений сняты')} с публикации`);
    if (changed) render(false);
  } catch {}
}

/* ------------------------------------------------------------ catalog */
async function pageCats(id) {
  setTitle('Каталог — Беркат Нью');
  const meta = await metaReady;
  if (id !== navId) return;
  app.innerHTML = `<div class="wrap page-h"><div class="crumbs"><a href="/">Главная</a><i>/</i><span>Каталог</span></div><h1>Каталог <small>${num(meta.total)}</small></h1></div>
  <div class="wrap allcats">${meta.categories.filter((c) => c.count).map((c) => { const ic = catIcon(c.slug); return `<div class="allcat">
    <a class="allcat-h" href="/c/${c.slug}">${ic.svg}<div><b>${esc(c.name)}</b><small>${num(c.count)} ${plural(c.count, 'объявление', 'объявления', 'объявлений')}</small></div></a>
    ${c.subs.length ? `<ul>${c.subs.slice(0, 12).map((s) => `<li><a href="/c/${c.slug}/${s.slug}"><span>${esc(s.name)}</span><small>${num(s.count)}</small></a></li>`).join('')}</ul>` : ''}
  </div>`; }).join('')}</div>`;
}

function pageRights() {
  setTitle('Правообладателям и контакты — Беркат Нью');
  const m = 'tetrixuno@gmail.com';
  app.innerHTML = `<div class="wrap page-h"><div class="crumbs"><a href="/">Главная</a><i>/</i><span>Правообладателям</span></div><h1>Правообладателям и контакты</h1></div>
  <div class="wrap prose">
    <p>Berkat New — информационный агрегатор объявлений Ингушетии. Объявления автоматически собираются из открытых источников (сайт <a href="https://berkat.ru" target="_blank" rel="noopener nofollow">berkat.ru</a>), у каждого объявления есть ссылка на оригинал. Ответственность за содержание объявлений несут их авторы.</p>
    <h2>Как удалить материал</h2>
    <p>Если вы правообладатель или автор объявления и считаете, что материал нарушает ваши права, напишите нам на <a href="mailto:${m}"><b>${m}</b></a>. В письме укажите:</p>
    <ul><li>ссылку на страницу Berkat New (например, <code>${esc(location.origin)}/ad/123456</code>);</li><li>какой материал нарушает права (текст, фотографии, контакты);</li><li>документ или иное подтверждение ваших прав на материал;</li><li>ваши контактные данные для ответа.</li></ul>
    <p>Мы рассмотрим обращение и удалим материал, если права подтвердятся. Объявления, снятые с публикации на источнике, удаляются с сайта автоматически при следующем обновлении.</p>
    <h2>Контакты</h2>
    <p>Электронная почта: <a href="mailto:${m}">${m}</a></p>
    <p><a class="btn btn-p" href="mailto:${m}?subject=${encodeURIComponent('Обращение правообладателя')}">Написать правообладателю</a></p>
  </div>`;
}

/* ------------------------------------------------------------ chrome */
$('#theme').addEventListener('click', () => {
  const t = document.documentElement.dataset.theme === 'dark' ? 'light' : 'dark';
  const applyT = () => {
    document.documentElement.dataset.theme = t;
    localStorage.setItem('theme', t);
    hero3d?.setTheme(t === 'dark');
    $$('.cat, .cat-ic').forEach((el) => {
      const a = el.closest('a.cat, .allcat-h, .feat');
      const slug = a?.getAttribute('href')?.split('/')[2];
      if (slug && CAT_COLORS[slug]) { const ic = catIcon(slug); const m = ic.style.match(/--c:([^;]+);--ci:([^"]+)/); if (m) { el.style.setProperty('--c', m[1]); el.style.setProperty('--ci', m[2]); } }
    });
  };
  if (document.startViewTransition && !reduceMotion) document.startViewTransition(applyT); else applyT();
});
const hdr = $('#hdr');
let ticking = false;
addEventListener('scroll', () => {
  if (ticking) return;
  ticking = true;
  requestAnimationFrame(() => { hdr.classList.toggle('scrolled', scrollY > 8); ticking = false; });
}, { passive: true });
if ('scrollRestoration' in history) history.scrollRestoration = 'manual';
if (!history.state?.k) history.replaceState({ k: 'root' }, '', location.href);

/* ---------- помощник «Ахмед» (модуль грузится по первому нажатию) */
(function assistantFab() {
  const fab = document.createElement('button');
  fab.className = 'ah-fab';
  fab.type = 'button';
  fab.setAttribute('aria-label', 'Помощник Ахмед — поможет найти объявление');
  fab.innerHTML = '<img src="/assets/ahmed.svg" alt="" width="60" height="60" decoding="async"><span class="ah-tip" hidden>Ассалам! Помочь найти? 🙂</span>';
  document.body.append(fab);
  const tip = fab.querySelector('.ah-tip');
  const helpers = { esc, num, img, when, onClose: () => fab.classList.remove('hide') };
  const openIt = (preset) => {
    tip.hidden = true;
    fab.classList.add('hide');
    try { sessionStorage.setItem('ah_tip', '1'); } catch {}
    import('./assistant.js' + V).then((m) => m.open(helpers, preset)).catch(() => fab.classList.remove('hide'));
  };
  fab.addEventListener('click', () => openIt());
  window.openAhmed = openIt;
  let seen = false;
  try { seen = !!sessionStorage.getItem('ah_tip'); } catch {}
  if (!seen) setTimeout(() => { if (!fab.classList.contains('hide')) { tip.hidden = false; setTimeout(() => { tip.hidden = true; }, 7000); } }, 6000);
})();

saveFavs();
render(false);
