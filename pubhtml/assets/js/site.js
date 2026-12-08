/* Sanzu docs: theme toggle, navigation drawer, copy buttons, contents highlight, search.
   Everything here is an enhancement; pages read fully without it. */
(function () {
  "use strict";
  var root = document.documentElement;

  /* one polite live region for copy results and search counts */
  var status = document.createElement("p");
  status.className = "visually-hidden";
  status.setAttribute("role", "status");
  status.setAttribute("aria-live", "polite");
  document.body.appendChild(status);
  function announce(msg) { status.textContent = ""; setTimeout(function () { status.textContent = msg; }, 50); }

  /* ---- theme toggle: system -> opposite -> back to system */
  var themeBtn = document.querySelector(".theme-toggle");
  function systemDark() { return window.matchMedia && window.matchMedia("(prefers-color-scheme: dark)").matches; }
  function currentTheme() { return root.getAttribute("data-theme") || (systemDark() ? "dark" : "light"); }
  function labelTheme() {
    if (!themeBtn) return;
    var next = currentTheme() === "dark" ? "light" : "dark";
    themeBtn.setAttribute("aria-label", "Switch to " + next + " theme");
    themeBtn.setAttribute("title", "Switch to " + next + " theme");
  }
  if (themeBtn) {
    labelTheme();
    themeBtn.addEventListener("click", function () {
      var next = currentTheme() === "dark" ? "light" : "dark";
      if ((next === "dark") === systemDark()) {
        root.removeAttribute("data-theme");
        try { localStorage.removeItem("sanzu-theme"); } catch (e) {}
      } else {
        root.setAttribute("data-theme", next);
        try { localStorage.setItem("sanzu-theme", next); } catch (e) {}
      }
      labelTheme();
    });
  }

  /* ---- navigation drawer (narrow screens) */
  var navBtn = document.querySelector(".nav-toggle");
  var sidebar = document.getElementById("sidebar");
  function setNav(open) {
    root.classList.toggle("nav-open", open);
    Array.prototype.forEach.call(document.querySelectorAll("main, .site-footer"), function (el) {
      if (open) el.setAttribute("inert", ""); else el.removeAttribute("inert");
    });
    if (navBtn) navBtn.setAttribute("aria-expanded", String(open));
    if (open && sidebar) {
      var cur = sidebar.querySelector('[aria-current="page"]') || sidebar.querySelector("a");
      if (cur) cur.focus();
    }
  }
  if (navBtn && sidebar) {
    navBtn.addEventListener("click", function () { setNav(!root.classList.contains("nav-open")); });
    document.addEventListener("keydown", function (e) {
      if (e.key === "Escape" && root.classList.contains("nav-open")) { setNav(false); navBtn.focus(); }
    });
    document.addEventListener("click", function (e) {
      if (root.classList.contains("nav-open") && !sidebar.contains(e.target) && !navBtn.contains(e.target)) setNav(false);
    });
    var cur = sidebar.querySelector('[aria-current="page"]');
    if (cur && window.innerWidth > 959) { var rail = cur.closest(".sidebar"); if (rail) rail.scrollTop = Math.max(0, rail.scrollTop + cur.getBoundingClientRect().top - rail.getBoundingClientRect().top - rail.clientHeight / 3); }
  }

  /* ---- copy buttons on code blocks */
  function copyText(text) {
    if (navigator.clipboard && window.isSecureContext) return navigator.clipboard.writeText(text);
    return new Promise(function (resolve, reject) {
      var ta = document.createElement("textarea");
      ta.value = text; ta.setAttribute("readonly", ""); ta.className = "visually-hidden";
      document.body.appendChild(ta); ta.select();
      var ok = false;
      try { ok = document.execCommand("copy"); } catch (e) {}
      document.body.removeChild(ta);
      ok ? resolve() : reject(new Error("copy failed"));
    });
  }
  Array.prototype.forEach.call(document.querySelectorAll("main pre"), function (pre) {
    var wrap = document.createElement("div");
    wrap.className = "code-wrap";
    pre.parentNode.insertBefore(wrap, pre);
    wrap.appendChild(pre);
    var btn = document.createElement("button");
    btn.type = "button"; btn.className = "copy-btn"; btn.textContent = "Copy";
    btn.title = "Copy this code";
    wrap.appendChild(btn);
    btn.addEventListener("click", function () {
      var code = pre.querySelector("code") || pre;
      var text = code.innerText.replace(/\n$/, "");
      copyText(text).then(function () {
        btn.textContent = "Copied"; btn.setAttribute("data-state", "done"); announce("Code copied to the clipboard");
      }, function () {
        btn.textContent = "Select and copy"; btn.setAttribute("data-state", "error"); announce("Copy failed: select the code and copy it by hand");
      }).then(function () {
        setTimeout(function () { btn.textContent = "Copy"; btn.removeAttribute("data-state"); }, 1800);
      });
    });
  });

  /* ---- heading anchors */
  Array.prototype.forEach.call(document.querySelectorAll(".doc h2[id], .doc h3[id]"), function (h) {
    var a = document.createElement("a");
    a.className = "heading-anchor"; a.href = "#" + h.id; a.textContent = "#";
    a.setAttribute("aria-hidden", "true"); a.tabIndex = -1; a.title = "Link to this section";
    h.appendChild(a);
  });

  /* ---- contents for narrow screens: a collapsible copy at the top of the page */
  var asideToc = document.querySelector(".toc > ol");
  var tblock = document.querySelector(".doc > .titleblock");
  if (asideToc && tblock) {
    var det = document.createElement("details");
    det.className = "toc-inline";
    var sum = document.createElement("summary");
    sum.textContent = "On this sheet";
    det.appendChild(sum);
    det.appendChild(asideToc.cloneNode(true));
    tblock.parentNode.insertBefore(det, tblock.nextSibling);
    det.addEventListener("click", function (e) { if (e.target.tagName === "A") det.open = false; });
  }

  /* ---- contents: mark the section being read */
  var tocLinks = Array.prototype.slice.call(document.querySelectorAll(".toc a"));
  if (tocLinks.length && "IntersectionObserver" in window) {
    var byId = {};
    tocLinks.forEach(function (a) { byId[decodeURIComponent(a.hash.slice(1))] = a; });
    var heads = Array.prototype.filter.call(document.querySelectorAll(".doc h2[id], .doc h3[id]"), function (h) { return byId[h.id]; });
    var visible = {};
    var io = new IntersectionObserver(function (entries) {
      entries.forEach(function (en) { visible[en.target.id] = en.isIntersecting; });
      var current = null;
      for (var i = 0; i < heads.length; i++) {
        if (visible[heads[i].id]) { current = heads[i]; break; }
        if (heads[i].getBoundingClientRect().top < 120) current = heads[i];
      }
      tocLinks.forEach(function (a) { a.classList.remove("is-current"); a.removeAttribute("aria-current"); });
      if (current && byId[current.id]) { byId[current.id].classList.add("is-current"); byId[current.id].setAttribute("aria-current", "location"); }
    }, { rootMargin: "-70px 0px -60% 0px" });
    heads.forEach(function (h) { io.observe(h); });
  }

  /* ---- search over the prebuilt index (search-index.json) */
  var input = document.getElementById("search-input");
  var panel = document.getElementById("search-results");
  if (!input || !panel) return;
  var indexUrl = input.getAttribute("data-index");
  var siteRoot = input.getAttribute("data-root") || "";
  var index = null, loading = null, active = -1, results = [];

  function load() {
    if (index) return Promise.resolve(index);
    if (!loading) {
      loading = fetch(indexUrl, { credentials: "same-origin" })
        .then(function (r) { if (!r.ok) throw new Error(r.status); return r.json(); })
        .then(function (d) {
          index = d.map(function (p) {
            return { p: p, t: p.t.toLowerCase(), d: p.d.toLowerCase(), x: p.x.toLowerCase(),
                     h: p.h.map(function (h) { return [h[0], h[1], h[1].toLowerCase()]; }) };
          });
          return index;
        });
    }
    return loading;
  }
  function escHtml(s) { return s.replace(/[&<>"]/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;" }[c]; }); }
  function highlight(text, terms) {
    var out = escHtml(text);
    terms.forEach(function (t) {
      if (t.length < 2) return;
      out = out.replace(new RegExp("(" + t.replace(/[.*+?^${}()|[\]\\]/g, "\\$&") + ")", "ig"), "<mark>$1</mark>");
    });
    return out;
  }
  function search(q) {
    var terms = q.toLowerCase().split(/\s+/).filter(Boolean);
    if (!terms.length) return [];
    var out = [];
    index.forEach(function (e) {
      var score = 0, anchor = null, ok = true;
      terms.forEach(function (t) {
        var s = 0;
        if (e.t.indexOf(t) >= 0) s += 12;
        e.h.forEach(function (h) { if (h[2].indexOf(t) >= 0) { s += 6; if (!anchor) anchor = h; } });
        if (e.d.indexOf(t) >= 0) s += 3;
        var n = 0, i = e.x.indexOf(t);
        while (i >= 0 && n < 20) { n++; i = e.x.indexOf(t, i + t.length); }
        s += Math.min(n, 10);
        if (!s) ok = false;
        score += s;
      });
      if (!ok) return;
      var pos = e.x.indexOf(terms[0]), snippet = e.p.d;
      if (pos >= 0) {
        var start = Math.max(0, pos - 60);
        snippet = (start ? "… " : "") + e.p.x.slice(start, pos + 120) + " …";
      }
      out.push({ e: e, score: score, anchor: anchor, snippet: snippet });
    });
    out.sort(function (a, b) { return b.score - a.score; });
    return out.slice(0, 8).map(function (r) { r.terms = terms; return r; });
  }
  function render(q) {
    results = search(q);
    active = results.length ? 0 : -1;
    if (!results.length) {
      panel.innerHTML = '<p class="search-empty">No sheet mentions “' + escHtml(q) + '”. Try a component name such as Kafka, or a file such as schema.md.</p>';
    } else {
      panel.innerHTML = results.map(function (r, i) {
        var href = siteRoot + r.e.p.u + (r.anchor ? "#" + r.anchor[0] : "");
        var where = r.e.p.s + (r.anchor ? " · " + escHtml(r.anchor[1]) : "");
        return '<a class="search-result" role="option" id="sr-' + i + '" href="' + href + '" aria-selected="' + (i === active) + '">' +
          '<span class="search-result-title">' + highlight(r.e.p.t, r.terms) + "</span>" +
          '<span class="search-result-where">' + where + "</span>" +
          '<span class="search-result-snippet">' + highlight(r.snippet, r.terms) + "</span></a>";
      }).join("");
    }
    open(true);
    updateActive();
    announce(results.length ? results.length + (results.length === 1 ? " result" : " results") : "No results");
  }
  function open(on) {
    panel.hidden = !on;
    input.setAttribute("aria-expanded", String(on));
    if (!on) input.removeAttribute("aria-activedescendant");
  }
  function updateActive() {
    Array.prototype.forEach.call(panel.querySelectorAll(".search-result"), function (el, i) {
      el.setAttribute("aria-selected", String(i === active));
      if (i === active) { input.setAttribute("aria-activedescendant", el.id); el.scrollIntoView({ block: "nearest" }); }
    });
  }
  var timer = null;
  input.addEventListener("focus", function () { load().catch(function () {}); });
  input.addEventListener("input", function () {
    var q = input.value.trim();
    clearTimeout(timer);
    if (q.length < 2) { open(false); return; }
    timer = setTimeout(function () {
      load().then(function () { render(q); }, function () {
        panel.innerHTML = '<p class="search-empty">The search index could not be loaded. Opened from a file? Serve the folder (python3 -m http.server) to search, or use the navigation.</p>';
        open(true);
      });
    }, 90);
  });
  input.addEventListener("keydown", function (e) {
    if (e.key === "ArrowDown" && results.length) { e.preventDefault(); active = (active + 1) % results.length; updateActive(); }
    else if (e.key === "ArrowUp" && results.length) { e.preventDefault(); active = (active - 1 + results.length) % results.length; updateActive(); }
    else if (e.key === "Enter" && active >= 0 && !panel.hidden) {
      e.preventDefault();
      var el = panel.querySelectorAll(".search-result")[active];
      if (el) window.location.href = el.href;
    } else if (e.key === "Escape") { open(false); input.blur(); }
  });
  document.addEventListener("click", function (e) {
    if (!panel.hidden && !panel.contains(e.target) && e.target !== input) open(false);
  });
  document.addEventListener("keydown", function (e) {
    if (e.key === "/" && document.activeElement !== input && !/^(INPUT|TEXTAREA|SELECT)$/.test(document.activeElement.tagName) && !document.activeElement.isContentEditable) {
      e.preventDefault(); input.focus();
    }
  });
})();
