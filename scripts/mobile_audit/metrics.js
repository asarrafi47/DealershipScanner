() => {
  const vw = document.documentElement.clientWidth;
  const vh = window.innerHeight;
  const de = document.documentElement;
  const cssPath = (el) => {
    const parts = [];
    let n = el;
    for (let i = 0; n && n.nodeType === 1 && i < 4; i++, n = n.parentElement) {
      let s = n.tagName.toLowerCase();
      if (n.id) { s += '#' + n.id; parts.unshift(s); break; }
      const c = (typeof n.className === 'string' ? n.className : '').trim().split(/\s+/).filter(Boolean).slice(0, 2);
      if (c.length) s += '.' + c.join('.');
      parts.unshift(s);
    }
    return parts.join(' > ');
  };
  const isVisible = (el) => {
    const r = el.getBoundingClientRect();
    if (r.width <= 0 || r.height <= 0) return false;
    const cs = getComputedStyle(el);
    return cs.visibility !== 'hidden' && cs.display !== 'none' && parseFloat(cs.opacity) > 0.02;
  };
  const rectOf = (el) => { const r = el.getBoundingClientRect(); return {x: Math.round(r.left), y: Math.round(r.top + window.scrollY), w: Math.round(r.width), h: Math.round(r.height)}; };
  let uid = 0;
  const mark = (el, kind) => { el.setAttribute('data-audit-' + kind, '1'); };
  const out = {vw, vh, scrollW: de.scrollWidth, scrollH: de.scrollHeight, bodyScrollW: document.body ? document.body.scrollWidth : 0};
  const vp = document.querySelector('meta[name=viewport]');
  out.viewportMeta = vp ? vp.getAttribute('content') : null;

  // ---- horizontal overflow: elements whose box leaves the viewport while their parent does not
  const clippedByAncestor = (el) => {
    for (let a = el.parentElement; a && a !== document.body && a !== de; a = a.parentElement) {
      const cs = getComputedStyle(a);
      if (cs.overflowX !== 'visible') { const r = a.getBoundingClientRect(); if (r.right <= vw + 1 && r.left >= -1) return true; }
    }
    return false;
  };
  const underFixed = (el) => {
    for (let a = el; a && a !== document.body; a = a.parentElement) { if (getComputedStyle(a).position === 'fixed') return true; }
    return false;
  };
  // A very large page (the dev manifest lists every dealer) would take minutes in the loops below: look at the first 4000 elements.
  const everything = Array.from(document.body ? document.body.querySelectorAll('*') : []);
  out.elements = everything.length;
  out.truncated = everything.length > 4000;
  const all = everything.slice(0, 4000);
  const overflow = [];
  if (de.scrollWidth > vw + 1) {
    for (const el of all) {
      if (!isVisible(el) || underFixed(el)) continue;
      const r = el.getBoundingClientRect();
      if (r.right <= vw + 1 && r.left >= -1) continue;
      const p = el.parentElement;
      const pr = p ? p.getBoundingClientRect() : null;
      if (pr && p !== document.body && (pr.right > vw + 1 || pr.left < -1)) continue;
      if (clippedByAncestor(el)) continue;
      overflow.push({sel: cssPath(el), over: Math.round(Math.max(r.right - vw, -r.left)), rect: rectOf(el)});
      mark(el, 'overflow');
    }
    overflow.sort((a, b) => b.over - a.over);
  }
  out.overflow = overflow.slice(0, 12);
  out.overflowCount = overflow.length;

  // ---- tap targets
  const taps = [];
  const q = 'a[href],button,input:not([type=hidden]),select,textarea,summary,[role=button],[role=tab],[role=link],[role=menuitem],[onclick]';
  const seen = new Set();
  for (const el of Array.from(document.querySelectorAll(q)).slice(0, 1500)) {
    if (!isVisible(el) || underFixed(el) && false) continue;
    let target = el;
    if (el.tagName === 'INPUT' && (el.type === 'checkbox' || el.type === 'radio')) {
      const lab = el.closest('label') || (el.id && document.querySelector('label[for="' + CSS.escape(el.id) + '"]'));
      if (lab && isVisible(lab)) target = lab;
    }
    const r = target.getBoundingClientRect();
    if (r.bottom < 0 || r.right < 0 || r.left > vw + 2) continue;
    // an inline text link inside a sentence is exempt (WCAG 2.5.8 inline exception)
    if (el.tagName === 'A') {
      const cs = getComputedStyle(el);
      const par = el.parentElement;
      const parTxt = par ? (par.textContent || '').trim().length : 0;
      if (cs.display === 'inline' && par && parTxt > (el.textContent || '').trim().length + 12) continue;
    }
    const w = Math.round(r.width), h = Math.round(r.height);
    if (w >= 44 && h >= 44) continue;
    const key = cssPath(target) + w + 'x' + h;
    if (seen.has(key)) continue;
    seen.add(key);
    taps.push({sel: cssPath(target), w, h, text: (target.getAttribute('aria-label') || target.textContent || target.value || '').trim().slice(0, 40), severity: Math.min(w, h) < 24 ? 'fail' : 'warn', rect: rectOf(target)});
    mark(target, 'tap');
  }
  out.tapSmall = taps.filter(t => t.severity === 'fail').length;
  out.tapWarn = taps.filter(t => t.severity === 'warn').length;
  out.tap = taps.sort((a, b) => Math.min(a.w, a.h) - Math.min(b.w, b.h)).slice(0, 25);

  // ---- text size
  const small = {};
  const walker = document.createTreeWalker(document.body, NodeFilter.SHOW_TEXT);
  let tn, nodes = 0;
  while ((tn = walker.nextNode()) && nodes < 4000) {
    nodes++;
    const t = tn.nodeValue.trim();
    if (t.length < 2) continue;
    const el = tn.parentElement;
    if (!el || ['SCRIPT', 'STYLE', 'NOSCRIPT'].includes(el.tagName) || !isVisible(el)) continue;
    const fs = parseFloat(getComputedStyle(el).fontSize);
    if (fs >= 12) continue;
    const k = cssPath(el) + '|' + fs;
    if (!small[k]) { small[k] = {sel: cssPath(el), px: fs, n: 0, sample: t.slice(0, 40), rect: rectOf(el)}; mark(el, 'text'); }
    small[k].n++;
  }
  const smallList = Object.values(small).sort((a, b) => a.px - b.px);
  out.smallTextCount = smallList.length;
  out.smallText = smallList.slice(0, 20);
  const zoom = [];
  for (const el of document.querySelectorAll('input:not([type=hidden]):not([type=checkbox]):not([type=radio]):not([type=range]):not([type=submit]):not([type=button]),select,textarea')) {
    if (!isVisible(el)) continue;
    const fs = parseFloat(getComputedStyle(el).fontSize);
    if (fs < 16) zoom.push({sel: cssPath(el), px: fs, rect: rectOf(el)});
  }
  out.iosZoomInputs = zoom.slice(0, 15);
  out.iosZoomCount = zoom.length;

  // ---- text covered by a fixed/sticky element in the first screen
  const covered = [];
  window.scrollTo(0, 0);
  const leaves = all.filter(el => {
    if (!isVisible(el)) return false;
    let own = '';
    for (const c of el.childNodes) if (c.nodeType === 3) own += c.nodeValue;
    return own.trim().length > 1;
  });
  for (const el of leaves) {
    const r = el.getBoundingClientRect();
    if (r.bottom < 0 || r.top > vh || r.right < 0 || r.left > vw) continue;
    const cy = Math.min(Math.max(r.top + r.height / 2, 1), vh - 1);
    let top = null, hit = false;
    for (const px of [r.left + 3, r.left + r.width / 2, r.right - 3]) {
      const cx = Math.min(Math.max(px, 1), vw - 1);
      top = document.elementFromPoint(cx, cy);
      if (top && top !== el && !el.contains(top) && !top.contains(el)) { hit = true; break; }
    }
    if (!hit) continue;
    let fixed = null;
    for (let a = top; a && a !== document.body; a = a.parentElement) {
      const pos = getComputedStyle(a).position;
      if (pos === 'fixed' || pos === 'sticky') { fixed = a; break; }
    }
    if (!fixed || fixed.contains(el)) continue;
    covered.push({sel: cssPath(el), by: cssPath(fixed), text: (el.textContent || '').trim().slice(0, 50), rect: rectOf(el)});
    mark(el, 'covered');
    if (covered.length >= 10) break;
  }
  out.covered = covered;

  // ---- clipped text
  const clipped = [];
  for (const el of leaves) {
    const cs = getComputedStyle(el);
    if ((cs.overflowX === 'hidden' || cs.overflow === 'hidden') && el.scrollWidth > el.clientWidth + 2 && cs.textOverflow !== 'ellipsis' && el.clientWidth > 0) {
      clipped.push({sel: cssPath(el), text: (el.textContent || '').trim().slice(0, 50), sw: el.scrollWidth, cw: el.clientWidth, rect: rectOf(el)});
      mark(el, 'clipped');
      if (clipped.length >= 10) break;
    }
  }
  out.clipped = clipped;
  return out;
}
