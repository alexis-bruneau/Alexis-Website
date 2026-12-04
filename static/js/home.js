/* Portfolio home page (templates/index.html), loaded in <head> without defer so the two classes below are on <html>
   before anything is drawn: "js" (collapse role details, use the phone menu button) and "motion" (reveals, counters,
   the animated graph), the latter only when the visitor has not asked for reduced motion. Without a script, home.css
   shows everything as plain static content. */
(function () {
  'use strict';
  var root = document.documentElement;
  var motion = !matchMedia('(prefers-reduced-motion: reduce)').matches;
  root.classList.add('js');
  root.classList.toggle('motion', motion);

  document.addEventListener('DOMContentLoaded', function () {
    var $ = function (s) { return Array.prototype.slice.call(document.querySelectorAll(s)); };
    var canHover = matchMedia('(hover: hover)').matches;
    var nav = document.getElementById('nav');

    /* project cards: play on hover or keyboard focus, or when in view on touch screens. Reduced motion: still images
       (the robot arm detection, the colourized photo) still swap in, the animated GIFs never load. */
    function play(card, on) {
      card.classList.toggle('live', on);
      var g = card.querySelector('[data-gif]');
      if (!g) return;
      if (on && motion) g.src = g.dataset.gif;
      else g.removeAttribute('src');
    }
    $('.pcard').forEach(function (c) {
      if (canHover) {
        c.addEventListener('mouseenter', function () { play(c, true); });
        c.addEventListener('mouseleave', function () { play(c, c.contains(document.activeElement)); });
      }
      c.addEventListener('focusin', function () { play(c, true); });
      c.addEventListener('focusout', function (e) { if (!c.contains(e.relatedTarget)) play(c, false); });
    });
    if (!canHover && motion && 'IntersectionObserver' in window) {
      var inView = new IntersectionObserver(function (es) {
        es.forEach(function (e) { play(e.target, e.isIntersecting); });
      }, { threshold: 0.7 });
      $('.pcard').forEach(function (c) { inView.observe(c); });
    }

    /* filters */
    var count = document.getElementById('count');
    $('.filters button').forEach(function (b) {
      b.addEventListener('click', function () {
        $('.filters button').forEach(function (x) {
          x.classList.toggle('on', x === b);
          x.setAttribute('aria-pressed', String(x === b));
        });
        var n = 0;
        $('.pcard').forEach(function (c) {
          var show = b.dataset.f === 'all' || c.dataset.cat === b.dataset.f;
          c.classList.remove('pop', 'reveal');
          c.classList.toggle('hide', !show);
          if (show) {
            void c.offsetWidth;  // restart the animation
            c.style.animationDelay = (n++ * 70) + 'ms';
            c.classList.add('pop');
          }
        });
        count.textContent = n + (n === 1 ? ' project' : ' projects') + ' shown';
      });
    });
    document.addEventListener('animationend', function (e) {
      if (e.animationName === 'pop') e.target.classList.remove('pop');
    });

    /* scroll reveal and counters. A jump (nav link, End key) can carry an element from below the screen to above it
       without it ever crossing the observer's threshold: onScroll reveals those (revealPassed). */
    var pending = [];
    function reveal(el, delay) {
      el.style.transitionDelay = delay + 'ms';
      el.classList.add('in');
      setTimeout(function () { el.style.transitionDelay = ''; }, 1200);
      var n = el.querySelector('[data-count]');
      if (n) countUp(n);
      var at = pending.indexOf(el);
      if (at >= 0) pending.splice(at, 1);
      if (seen) seen.unobserve(el);
    }
    function revealPassed() {
      pending.slice().forEach(function (el) { if (el.getBoundingClientRect().bottom < 0) reveal(el, 0); });
    }
    function countUp(el) {
      var end = +el.dataset.count, dec = +(el.dataset.dec || 0), pre = el.dataset.pre || '', suf = el.dataset.suf || '';
      var t0 = performance.now();
      (function step(t) {
        var p = Math.max(0, Math.min(1, (t - t0) / 1400));
        el.textContent = pre + (end * (1 - Math.pow(1 - p, 3))).toFixed(dec) + suf;
        if (p < 1) requestAnimationFrame(step);
      })(t0);
    }
    var seen = null;
    if (motion && 'IntersectionObserver' in window) {
      seen = new IntersectionObserver(function (es) {
        es.filter(function (e) { return e.isIntersecting; }).forEach(function (e, i) { reveal(e.target, i * 90); });
      }, { threshold: 0.15 });
      $('.reveal').forEach(function (el) { pending.push(el); seen.observe(el); });
    } else {
      $('.reveal').forEach(function (el) { el.classList.add('in'); });
    }

    /* timeline details */
    $('.toggle').forEach(function (b) {
      b.addEventListener('click', function () {
        var open = b.closest('.job').classList.toggle('open');
        b.textContent = open ? 'Show less' : 'Show more';
        b.setAttribute('aria-expanded', String(open));
      });
    });

    /* phone menu: opens under the bar; closes on a link, Escape or a click elsewhere */
    var menuBtn = nav.querySelector('.menu-btn');
    function setMenu(open) {
      nav.classList.toggle('open', open);
      menuBtn.setAttribute('aria-expanded', String(open));
    }
    menuBtn.addEventListener('click', function () { setMenu(!nav.classList.contains('open')); });
    $('#navlinks a').forEach(function (a) { a.addEventListener('click', function () { setMenu(false); }); });
    document.addEventListener('keydown', function (e) {
      if (e.key === 'Escape' && nav.classList.contains('open')) { setMenu(false); menuBtn.focus(); }
    });
    document.addEventListener('click', function (e) {
      if (nav.classList.contains('open') && !nav.contains(e.target)) setMenu(false);
    });

    /* nav background, progress bar, timeline fill, active section */
    var progress = document.getElementById('progress'), timeline = document.getElementById('timeline');
    var fill = document.getElementById('fill'), jobs = $('.job'), links = $('#navlinks a');
    var sections = $('section[id], footer[id]');
    function onScroll() {
      if (pending.length) revealPassed();
      nav.classList.toggle('scrolled', scrollY > 20);
      var max = document.documentElement.scrollHeight - innerHeight;
      progress.style.transform = 'scaleX(' + (max > 0 ? Math.min(1, scrollY / max) : 0) + ')';
      var tl = timeline.getBoundingClientRect(), mark = innerHeight * 0.6;
      fill.style.transform = 'scaleY(' + Math.max(0, Math.min(1, (mark - tl.top) / tl.height)) + ')';
      jobs.forEach(function (j) { j.classList.toggle('lit', j.getBoundingClientRect().top + 24 < mark); });
      var cur = '';
      sections.forEach(function (s) { if (s.getBoundingClientRect().top < innerHeight * 0.4) cur = s.id; });
      if (max > 0 && scrollY >= max - 2) cur = 'contact';
      links.forEach(function (a) {
        var on = a.hash === '#' + cur;
        a.classList.toggle('on', on);
        if (on) a.setAttribute('aria-current', 'location'); else a.removeAttribute('aria-current');
      });
    }
    addEventListener('scroll', onScroll, { passive: true });

    /* hero: a data lineage graph, sources -> bronze -> silver -> gold -> dashboards. Reduced motion: one still frame,
       redrawn only to highlight the nodes under the pointer. */
    var cv = document.getElementById('graph'), cx = cv.getContext && cv.getContext('2d');
    var nodes = [], edges = [], pulses = [], W = 0, H = 0, mouse = { x: -999, y: -999 };
    function build() {
      var r = cv.getBoundingClientRect(), d = Math.min(window.devicePixelRatio || 1, 2);
      W = r.width; H = r.height; cv.width = W * d; cv.height = H * d; cx.setTransform(d, 0, 0, d, 0, 0);
      var cols = [5, 4, 4, 3, 3];
      var x0 = W > 820 ? W * 0.42 : W * 0.05;
      nodes = []; edges = [];
      cols.forEach(function (n, c) {
        for (var i = 0; i < n; i++) nodes.push({
          c: c, x: x0 + c * (W * 0.96 - x0) / (cols.length - 1),
          y: H * 0.14 + (i + 0.5) * H * 0.76 / n + (c % 2 ? 16 : -10), phase: Math.random() * 6.3
        });
      });
      nodes.forEach(function (a) {
        nodes.filter(function (b) { return b.c === a.c + 1; })
          .sort(function (p, q) { return Math.abs(p.y - a.y) - Math.abs(q.y - a.y); })
          .slice(0, 2).forEach(function (b) { edges.push([a, b]); });
      });
      pulses = [];
      for (var k = 0; k < 16; k++) pulses.push({ e: Math.random() * edges.length | 0, t: Math.random(), v: 0.002 + Math.random() * 0.003 });
    }
    function bez(a, b, t) {
      var m = (a.px + b.px) / 2, u = 1 - t;
      return [u * u * u * a.px + 3 * u * u * t * m + 3 * u * t * t * m + t * t * t * b.px,
              u * u * u * a.py + 3 * u * u * t * a.py + 3 * u * t * t * b.py + t * t * t * b.py];
    }
    function box(x, y, w, h, r) {
      cx.beginPath();
      if (cx.roundRect) cx.roundRect(x, y, w, h, r); else cx.rect(x, y, w, h);
    }
    function draw(t) {
      cx.clearRect(0, 0, W, H);
      nodes.forEach(function (n) {
        n.px = n.x + (motion ? Math.sin(t / 1800 + n.phase) * 6 : 0);
        n.py = n.y + (motion ? Math.cos(t / 2100 + n.phase) * 8 : 0);
        n.near = Math.max(0, 1 - Math.hypot(n.px - mouse.x, n.py - mouse.y) / 160);
      });
      edges.forEach(function (e) {
        var a = e[0], b = e[1], m = (a.px + b.px) / 2;
        cx.strokeStyle = 'rgba(160,200,230,' + (0.17 + Math.max(a.near, b.near) * 0.6) + ')'; cx.lineWidth = 1;
        cx.beginPath(); cx.moveTo(a.px, a.py); cx.bezierCurveTo(m, a.py, m, b.py, b.px, b.py); cx.stroke();
      });
      pulses.forEach(function (p) {
        if (motion) { p.t += p.v; if (p.t > 1) { p.t = 0; p.e = Math.random() * edges.length | 0; } }
        for (var k = 0; k < 6; k++) {
          var xy = bez(edges[p.e][0], edges[p.e][1], Math.max(0, p.t - k * 0.025));
          cx.fillStyle = 'rgba(111,211,187,' + (0.9 - k * 0.15) + ')';
          cx.beginPath(); cx.arc(xy[0], xy[1], 2.6 - k * 0.3, 0, 7); cx.fill();
        }
      });
      nodes.forEach(function (n) {
        cx.fillStyle = '#10233a'; cx.strokeStyle = n.near ? '#6fd3bb' : 'rgba(180,215,240,.65)'; cx.lineWidth = 1.6;
        box(n.px - 9 - n.near * 4, n.py - 6 - n.near * 3, 18 + n.near * 8, 12 + n.near * 6, 4); cx.fill(); cx.stroke();
      });
    }
    var hero = document.querySelector('.hero');
    if (cx) {
      build();
      if (motion) {
        (function loop(t) { if (scrollY < innerHeight) draw(t || 0); requestAnimationFrame(loop); })();
      } else {
        draw(0);
      }
      hero.addEventListener('pointermove', function (e) {
        var r = cv.getBoundingClientRect();
        mouse = { x: e.clientX - r.left, y: e.clientY - r.top };
        if (!motion) draw(0);
      });
      hero.addEventListener('pointerleave', function () { mouse = { x: -999, y: -999 }; if (!motion) draw(0); });
    }
    addEventListener('resize', function () { if (cx) { build(); if (!motion) draw(0); } onScroll(); });
    onScroll();
  });
})();
