// static_site dashboard: tiles over one dataset, a filter bar, cross-filtering (click a bar, slice or table row),
// per-tile controls, CSV/PNG, and every setting kept in the URL so a link reopens the same view.
(function () {
  "use strict";
  var C = JSON.parse(document.getElementById("dashcfg").textContent);
  var D = JSON.parse(document.getElementById("dashdata").textContent);
  var root = document.getElementById("dash");
  var CLICK = C.cross_filter !== false || !!C.drill;  // chart clicks do something: cross-filter, or open the drill menu
  var PALETTE = window.SITE_COLORS || ["#4f43dd", "#e2603f", "#1f9d8b", "#d4a017", "#8e44ad", "#2c7be5", "#c0392b", "#16a085", "#e67e22", "#34495e", "#7f8c8d", "#95a5a6"];
  var RAMP = window.SITE_RAMP || ["#ecebfb", "#a7a1ef", PALETTE[0], "#2a2190"];  // light to dark, for heat maps
  // black or white words, whichever can be read on that color
  function wordsOn(c) { return [1, 3, 5].reduce(function (sum, at, n) { return sum + Math.pow(parseInt(c.substr(at, 2), 16) / 255, 2.2) * [0.2126, 0.7152, 0.0722][n]; }, 0) > 0.3 ? "#0b0b0b" : "#fff"; }
  var col, T, N, times, dataEpoch = 0;
  function setData(d) {  // the rows embedded in the page, or (live mode) the rows api/dash just returned
    D = d; col = {}; D.columns.forEach(function (c, i) { col[c] = i; });
    T = D.types || {}; N = D.rows.length; times = {}; dataEpoch++;
    D.columns.forEach(function (c) {
      if (T[c] === "time") times[c] = D.rows.map(function (r) { var v = r[col[c]]; return v == null ? NaN : (typeof v === "number" ? (v < 1e12 ? v * 1000 : v) : Date.parse(v)); });
    });
  }
  setData(D);
  function cell(i, c) { return D.rows[i][col[c]]; }
  function key(v) { return v == null || v === "" ? "(empty)" : String(v); }
  function esc(s) { return String(s).replace(/[&<>"']/g, function (ch) { return {"&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;"}[ch]; }); }
  var WD = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"], MO = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
  var HOURS = []; for (var h = 0; h < 24; h++) HOURS.push((h < 10 ? "0" : "") + h + ":00");
  var DERIVED = {weekday: WD, hour_of_day: HOURS, month_of_year: MO};  // buckets that fold time into a repeating category
  var LISTS = {path: 1, rows: 1, cols: 1, columns: 1, sets: 1, bands: 1};  // tile settings that hold several columns (comma-separated in the URL)
  function listOf(v) { return v == null || v === "" ? [] : Array.isArray(v) ? v : String(v).split(",").filter(Boolean); }
  function el(tag, cls, text) { var e = document.createElement(tag); if (cls) e.className = cls; if (text != null) e.textContent = text; return e; }

  // ---- state <-> URL: f.<col>=a|b (values), from, to, q.<col> (search), r.<col>=lo~hi (range), t<i>.<setting>
  var S = {f: {}, q: {}, r: {}, from: "", to: "", tiles: {}, tab: ""};
  (function load() {
    var p = new URLSearchParams(location.search);
    p.forEach(function (v, k) {
      if (k.indexOf("f.") === 0) S.f[k.slice(2)] = v.split("|");
      else if (k.indexOf("q.") === 0) S.q[k.slice(2)] = v;
      else if (k.indexOf("r.") === 0) S.r[k.slice(2)] = v.split("~").map(function (x) { return x === "" ? null : Number(x); });
      else if (k === "from" || k === "to" || k === "tab") S[k] = v;
      else { var m = /^t(\d+)\.(\w+)$/.exec(k); if (m) { (S.tiles[m[1]] = S.tiles[m[1]] || {})[m[2]] = v; } }
    });
    if (!p.has("from") && !p.has("to") && C.default_range) S.from = presetFrom(C.default_range);
    if (C.editable && p.get("L")) {  // an edited layout (edit mode): the whole tiles list, base64url JSON
      var t = null; try { t = JSON.parse(decodeURIComponent(escape(atob(p.get("L").replace(/-/g, "+").replace(/_/g, "/"))))); } catch (e) {}
      if (Array.isArray(t)) { C.tiles = t.map(cleanTile).filter(Boolean); S.layout = p.get("L"); }
    }
    S.edit = !!C.editable && p.get("edit") === "1";
  })();
  // a tile that didn't come from YAML (a URL layout, edit mode, Ask): only known settings, a known kind
  function cleanTile(t) {
    if (!t || typeof t !== "object" || Array.isArray(t)) return null;
    var out = {title: String(t.title == null ? "" : t.title)};
    Object.keys(t).forEach(function (k) { if ((C.tile_keys || []).indexOf(k) >= 0 && k !== "title" && t[k] != null && t[k] !== "") out[k] = t[k]; });
    if ((C.tile_kinds || []).indexOf(out.kind) < 0) out.kind = "bar";
    out.width = Math.max(1, Math.min(4, Number(out.width) || 2));
    return out;
  }
  function save() {
    var p = new URLSearchParams();
    Object.keys(S.f).forEach(function (c) { if (S.f[c].length) p.set("f." + c, S.f[c].join("|")); });
    Object.keys(S.q).forEach(function (c) { if (S.q[c]) p.set("q." + c, S.q[c]); });
    Object.keys(S.r).forEach(function (c) { var r = S.r[c]; if (r && (r[0] != null || r[1] != null)) p.set("r." + c, (r[0] == null ? "" : r[0]) + "~" + (r[1] == null ? "" : r[1])); });
    if (S.from) p.set("from", S.from);
    if (S.to) p.set("to", S.to);
    if (S.tab && S.tab !== TABS[0]) p.set("tab", S.tab);
    if (S.layout) p.set("L", S.layout);
    if (S.edit) p.set("edit", "1");
    if (!S.from && !S.to && C.default_range) p.set("from", "");
    Object.keys(S.tiles).forEach(function (i) { var o = S.tiles[i]; Object.keys(o).forEach(function (k) { if (o[k] !== undefined && o[k] !== null) p.set("t" + i + "." + k, o[k]); }); });
    var qs = p.toString();
    try { history.replaceState(null, "", location.pathname + (qs ? "?" + qs : "") + location.hash); } catch (e) {}  // sandboxed previews (srcdoc iframes) refuse URL changes
  }
  // A link into the workbook page (site_type pages / dashboard.workbook_url) that opens the rows these filters (and a
  // tile's where) select. The workbook reads its view from #v=<base64 JSON>; q holds its filters.
  function workbookHref(where, ranges) {
    var q = {};
    Object.keys(S.f).forEach(function (c) { if (S.f[c] && S.f[c].length) q[c] = {v: S.f[c].map(function (v) { return v === "(empty)" ? null : v; })}; });
    Object.keys(S.q).forEach(function (c) { if (S.q[c]) q[c] = {s: S.q[c]}; });
    Object.keys(S.r).forEach(function (c) { var r = S.r[c]; if (r && (r[0] != null || r[1] != null)) q[c] = {lo: r[0] == null ? "" : r[0], hi: r[1] == null ? "" : r[1]}; });
    if (C.time_column && (S.from || S.to)) q[C.time_column] = {from: S.from || "", to: S.to || ""};
    Object.keys(where || {}).forEach(function (c) {
      if (col[c] === undefined) return; var v = where[c];
      if (v && typeof v === "object" && !Array.isArray(v)) {  // a comparison: its bounds as the workbook's range (!= isn't carried)
        var lo = v[">="] != null ? v[">="] : v[">"], hi = v["<="] != null ? v["<="] : v["<"];
        if (lo != null || hi != null) q[c] = T[c] === "time" ? {from: lo == null ? "" : String(lo).slice(0, 10), to: hi == null ? "" : String(hi).slice(0, 10)} : {lo: lo == null ? "" : lo, hi: hi == null ? "" : hi};
        return;
      }
      q[c] = {v: (Array.isArray(v) ? v : [v]).map(function (x) { return x == null ? null : String(x); })};
    });
    Object.keys(ranges || {}).forEach(function (c) { q[c] = {from: ranges[c][0], to: ranges[c][1]}; });
    var v = btoa(unescape(encodeURIComponent(JSON.stringify({q: q})))).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/, "");
    return String(C.workbook_url).replace(/#.*$/, "") + "#v=" + v;
  }
  function presetFrom(preset) {
    var m = /^(\d+)([dwmy])$/.exec(preset || ""); if (!m) return "";
    var d = new Date(), n = Number(m[1]);
    if (m[2] === "d") d.setUTCDate(d.getUTCDate() - n); else if (m[2] === "w") d.setUTCDate(d.getUTCDate() - 7 * n);
    else if (m[2] === "m") d.setUTCMonth(d.getUTCMonth() - n); else d.setUTCFullYear(d.getUTCFullYear() - n);
    return d.toISOString().slice(0, 10);
  }

  // ---- filtering. A tile ignores value filters on its own x column, so the bars you clicked stay visible (highlighted).
  function rowsFor(skipCol, win) {  // win [lo, hi] (ms) replaces the date range: period-over-period reads an earlier window
    var skip = [].concat(skipCol || []);
    var tc = C.time_column, lo = win ? win[0] : S.from ? Date.parse(S.from) : null, hi = win ? win[1] : S.to ? Date.parse(S.to) + 86399999 : null;
    var fcols = Object.keys(S.f).filter(function (c) { return skip.indexOf(c) < 0 && S.f[c].length && col[c] !== undefined; });
    var fsets = fcols.map(function (c) { var s = {}; S.f[c].forEach(function (v) { s[v] = 1; }); return s; });
    var qcols = Object.keys(S.q).filter(function (c) { return S.q[c] && col[c] !== undefined; });
    var qs = qcols.map(function (c) { return S.q[c].toLowerCase(); });
    var rcols = Object.keys(S.r).filter(function (c) { return S.r[c] && col[c] !== undefined; });
    var out = [];
    for (var i = 0; i < N; i++) {
      if (tc && (lo !== null || hi !== null)) { var t = times[tc][i]; if (isNaN(t) || (lo !== null && t < lo) || (hi !== null && t > hi)) continue; }
      var ok = true, j;
      for (j = 0; ok && j < fcols.length; j++) ok = !!fsets[j][key(cell(i, fcols[j]))];
      for (j = 0; ok && j < qcols.length; j++) ok = String(cell(i, qcols[j]) == null ? "" : cell(i, qcols[j])).toLowerCase().indexOf(qs[j]) >= 0;
      for (j = 0; ok && j < rcols.length; j++) { var v = Number(cell(i, rcols[j])), r = S.r[rcols[j]]; ok = !isNaN(v) && (r[0] == null || v >= r[0]) && (r[1] == null || v <= r[1]); }
      if (ok) out.push(i);
    }
    return out;
  }

  // ---- period over period (tile compare): the window a tile shows and the same window earlier, either the period of the same
  // length just before (previous_period) or an offset (7d, 4w, 1m, 1y). On 'All time' a number compares its last compare_window
  // (7 days by default, ending at the newest row) with the one before, like the summary page.
  var DAY = 86400e3, UNIT = {d: "day", w: "week", m: "month", y: "year"};
  function shiftT(t, n, u) { if (u === "d") return t + n * DAY; if (u === "w") return t + 7 * n * DAY; var d = new Date(t); if (u === "m") d.setUTCMonth(d.getUTCMonth() + n); else d.setUTCFullYear(d.getUTCFullYear() + n); return d.getTime(); }
  function timeSpan(c) { var lo = Infinity, hi = -Infinity, ts = times[c] || []; for (var i = 0; i < ts.length; i++) { if (ts[i] < lo) lo = ts[i]; if (ts[i] > hi) hi = ts[i]; } return lo === Infinity ? null : [lo, hi]; }
  var WINDOWS = {day: [1, "last day"], week: [7, "last 7 days"], month: [30, "last 30 days"], quarter: [90, "last 90 days"]};
  function compareOf(s, chart) {
    var tc = C.time_column;
    if (!s.compare || s.compare === "off" || !tc || !times[tc]) return null;
    var span = timeSpan(tc); if (!span) return null;
    var cur, label = "", windowed = !S.from && !S.to && !chart;
    if (windowed) { var w = WINDOWS[s.compare_window] || WINDOWS.week; cur = [span[1] + 1 - w[0] * DAY, span[1]]; label = w[1]; }
    else cur = [S.from ? Date.parse(S.from) : span[0], S.to ? Date.parse(S.to) + DAY - 1 : Math.max(span[1], Date.now())];
    var m = /^(\d+)([dwmy])$/.exec(s.compare), back, fwd, what;
    if (m) { var n = Number(m[1]); back = function (t) { return shiftT(t, -n, m[2]); }; fwd = function (t) { return shiftT(t, n, m[2]); }; what = (n === 1 ? "a " + UNIT[m[2]] : n + " " + UNIT[m[2]] + "s") + " earlier"; }
    else { var len = cur[1] - cur[0] + 1; back = function (t) { return t - len; }; fwd = function (t) { return t + len; }; what = "previous period"; }
    return {cur: cur, prev: [back(cur[0]), back(cur[1])], fwd: fwd, windowed: windowed, label: label, what: what};
  }
  // the change from prev to cur, as the summary page writes it: +12% (or +1.5 pts for a percent), colored by which way is good
  function changeOf(cur, prev, s) {
    if (cur == null) return {text: "–", tone: "flat"};
    var change = prev == null || prev === 0 ? null : (cur - prev) / Math.abs(prev), moved = prev != null && cur !== prev, text;
    if (s.format === "percent" && prev != null) { var d = (cur - prev) * 100; text = (d >= 0 ? "+" : "−") + Math.abs(d).toFixed(1) + " pts"; }
    else if (change !== null) text = (change >= 0 ? "+" : "−") + (Math.abs(change) * 100).toFixed(Math.abs(change) < 0.1 ? 1 : 0) + "%";
    else text = cur && !prev ? "new" : "±0%";
    if (change !== null && Math.abs(change) < 0.0005) { moved = false; if (s.format !== "percent") text = "±0%"; }
    var good = s.good || "up", tone = !moved || good === "none" ? "flat" : (cur > prev) === (good === "up") ? "good" : "bad";
    return {text: (moved ? (cur > prev ? "▲ " : "▼ ") : "") + text, tone: tone};
  }
  // ---- conditional formatting (tile format_rules): the first rule a value matches gives its text and background color
  var TONE = {good: "#17803d", bad: "#b42318", warn: "#b45309", muted: "#6b7280"}, TONEBG = {good: "#dcf5e3", bad: "#fde2e1", warn: "#fef3c7", muted: "rgba(127,127,127,.15)"};
  function cssColor(v, names) { return names[v] || (/^#[0-9a-f]{3,8}$/i.test(v || "") ? v : ""); }
  function ruleFor(s, c, v) {
    var rules = Array.isArray(s.format_rules) ? s.format_rules : [];
    if (!rules.length || v == null || v === "") return "";
    for (var n = 0; n < rules.length; n++) {
      var r = rules[n] || {}, x = Number(v), t = Number(r.value), ok;
      if (r.column ? r.column !== c : typeof v !== "number") continue;
      if (r.op === "=" || r.op === "!=") { ok = typeof r.value === "number" ? x === t : String(v) === String(r.value); if (r.op === "!=") ok = !ok; }
      else { if (isNaN(x) || isNaN(t)) continue; var op = r.op || ">"; ok = op === ">" ? x > t : op === ">=" ? x >= t : op === "<" ? x < t : op === "<=" ? x <= t : x >= t && x <= Number(r.value2); }
      if (ok) { var fg = cssColor(r.color, TONE), bg = cssColor(r.background, TONEBG); return (fg ? "color:" + fg + ";" : "") + (bg ? "background:" + bg + ";" : ""); }
    }
    return "";
  }
  // ---- top N + Other: the categories past top_n fold into one "Other (n)" entry, which clicks don't filter by
  var OTHERS = {};
  function otherLabel(n) { var l = "Other (" + n + ")"; OTHERS[l] = 1; return l; }
  // ---- text tiles: a small markdown (headings, paragraphs, - lists, **bold**, *italic*, `code`, [links](https://...)), escaped first
  function mdInline(t) {
    return esc(t).replace(/`([^`]+)`/g, "<code>$1</code>").replace(/\*\*([^*]+)\*\*/g, "<b>$1</b>").replace(/\*([^*]+)\*/g, "<i>$1</i>")
      .replace(/\[([^\]]+)\]\((https?:\/\/[^)\s]+)\)/g, '<a class="dlink" href="$2" target="_blank" rel="noopener noreferrer">$1</a>');
  }
  function mdHtml(src) {
    var out = [], list = null, para = [];
    function flushPara() { if (para.length) { out.push("<p>" + mdInline(para.join(" ")) + "</p>"); para = []; } }
    function flush() { flushPara(); if (list) { out.push("<ul>" + list.join("") + "</ul>"); list = null; } }
    String(src || "").split(/\r?\n/).forEach(function (line) {
      var h = /^(#{1,3})\s+(.*)$/.exec(line), li = /^\s*[-*]\s+(.*)$/.exec(line);
      if (h) { flush(); var lv = h[1].length + 3; out.push("<h" + lv + ">" + mdInline(h[2]) + "</h" + lv + ">"); }
      else if (li) { flushPara(); (list = list || []).push("<li>" + mdInline(li[1]) + "</li>"); }
      else if (!line.trim()) flush();
      else { if (list) flush(); para.push(line.trim()); }
    });
    flush(); return out.join("");
  }

  // ---- aggregation: count, count_distinct, sum, avg, min, max, median and percentiles (p90: the 90th, linear between the
  // two nearest values like pandas' quantile; those keep every value in v)
  var QUANT = {};
  function quant(agg) {
    if (!(agg in QUANT)) { var m = /^p(\d{1,2})$/.exec(agg || ""); QUANT[agg] = agg === "median" ? 0.5 : m ? Number(m[1]) / 100 : null; }
    return QUANT[agg];
  }
  function pctl(v, q) {
    var a = v.slice().sort(function (x, y) { return x - y; }), p = (a.length - 1) * q, lo = Math.floor(p);
    return lo + 1 < a.length ? a[lo] + (a[lo + 1] - a[lo]) * (p - lo) : a[lo];
  }
  function acc() { return {n: 0, s: 0, lo: Infinity, hi: -Infinity, d: null}; }
  function add(a, v, agg) {
    if (agg === "count") { a.n++; return; }
    if (agg === "count_distinct") { (a.d = a.d || {})[key(v)] = 1; return; }
    var x = Number(v); if (v == null || v === "" || isNaN(x)) return;
    a.n++; a.s += x; if (x < a.lo) a.lo = x; if (x > a.hi) a.hi = x;
    if (quant(agg) !== null) (a.v = a.v || []).push(x);
  }
  function merge(a, b) { a.n += b.n; a.s += b.s; a.lo = Math.min(a.lo, b.lo); a.hi = Math.max(a.hi, b.hi); if (b.d) { a.d = a.d || {}; for (var k in b.d) a.d[k] = 1; } if (b.v) a.v = (a.v || []).concat(b.v); return a; }
  function result(a, agg) {
    if (!a) return agg === "count" || agg === "count_distinct" || agg === "sum" ? 0 : null;
    if (agg === "count") return a.n;
    if (agg === "count_distinct") return a.d ? Object.keys(a.d).length : 0;
    if (agg === "sum") return a.s;
    if (!a.n) return null;
    if (quant(agg) !== null) return a.v ? pctl(a.v, quant(agg)) : null;
    return agg === "avg" ? a.s / a.n : agg === "min" ? a.lo : a.hi;
  }
  var MINUTES = {minute: 1, "5min": 5, "15min": 15};  // sub-hour buckets
  function floorT(t, b) {
    if (MINUTES[b]) { var ms = MINUTES[b] * 60e3; return Math.floor(t / ms) * ms; }
    var d = new Date(t); d.setUTCMinutes(0, 0, 0);
    if (b !== "hour") d.setUTCHours(0);
    if (b === "week") d.setUTCDate(d.getUTCDate() - ((d.getUTCDay() + 6) % 7));
    if (b === "month") d.setUTCDate(1);
    return d.getTime();
  }
  function nextT(t, b) { if (MINUTES[b]) return t + MINUTES[b] * 60e3; var d = new Date(t); if (b === "month") { d.setUTCMonth(d.getUTCMonth() + 1); return d.getTime(); } return t + (b === "hour" ? 3600e3 : b === "week" ? 7 * 86400e3 : 86400e3); }
  // a row's value of column c as a category: time columns are bucketed (by period, or folded into weekday/hour/month)
  function axisKey(i, c, b) {
    if (T[c] !== "time") return key(cell(i, c));
    var t = times[c][i]; if (isNaN(t)) return null;
    var d = new Date(t);
    if (b === "weekday") return WD[(d.getUTCDay() + 6) % 7];
    if (b === "hour_of_day") return HOURS[d.getUTCHours()];
    if (b === "month_of_year") return MO[d.getUTCMonth()];
    return fmtT(floorT(t, b || "day"), b || "day");
  }
  // order of an axis's categories: fixed for weekday/hour/month, ascending for time and numbers, biggest first otherwise
  function axisOrder(c, b, keys, total, s) {  // s: the tile, for x_sort / sort (keys then come in first-seen order)
    var how = s && s.x_sort;
    if (how === "label") return labelSort(keys, s.sort);
    if (how === "none") return keys.slice();
    if (how === "value") return keys.slice().sort(function (a, z) { return ((total[z] || 0) - (total[a] || 0)) * (s.sort === "asc" ? -1 : 1) || (a < z ? -1 : 1); });
    if (T[c] === "time" && DERIVED[b]) return DERIVED[b].filter(function (k) { return keys.indexOf(k) >= 0; });
    if (T[c] === "time") return keys.slice().sort();
    if (T[c] === "number") return keys.slice().sort(function (a, z) { return Number(a) - Number(z); });
    return keys.slice().sort(function (a, z) { return (total[z] || 0) - (total[a] || 0) || (a < z ? -1 : 1); });
  }
  // x_sort label: A to Z with digit runs compared as numbers (09:00 < 10:00, 2-Med < 10-Low); sort desc reverses
  var COLLATE = typeof Intl !== "undefined" && Intl.Collator ? new Intl.Collator(undefined, {numeric: true, sensitivity: "base"}) : null;
  function labelCmp(a, z) { a = String(a); z = String(z); return COLLATE ? COLLATE.compare(a, z) : a < z ? -1 : a > z ? 1 : 0; }
  function labelSort(keys, dir) {
    var out = keys.slice().sort(labelCmp);
    return dir === "desc" ? out.reverse() : out;
  }
  function fmtT(t, b) { var s = new Date(t).toISOString(); return MINUTES[b] ? s.slice(0, 16).replace("T", " ") : b === "hour" ? s.slice(0, 13).replace("T", " ") + ":00" : b === "month" ? s.slice(0, 7) : s.slice(0, 10); }

  // A tile's spec with its URL overrides applied (and its drill-by steps: each narrows to what was clicked and re-splits by a column).
  function spec(i) { var t = C.tiles[i], o = S.tiles[i] || {}, s = {}; for (var k in t) s[k] = t[k]; for (var k2 in o) s[k2] = o[k2] === "" ? null : o[k2];
    for (var l in LISTS) if (o[l] !== undefined) s[l] = listOf(o[l]);
    delete s.drill; if (o.drill) applyDrill(s, drillSteps(o.drill));
    return s; }
  function drillSteps(v) { try { var st = typeof v === "string" ? JSON.parse(v) : v; return Array.isArray(st) ? st : []; } catch (e) { return []; } }
  function pairKey(p) { return p[2] ? p[0] + "@" + p[2] : p[0]; }  // a time bucket matches by its label: "ordered_at@month" = "2026-10"
  function applyDrill(s, steps) {
    steps.forEach(function (st) {
      if (!st || !st.x || col[st.x] === undefined) return;
      var w = {}, k; for (k in s.where || {}) w[k] = s.where[k];
      (st.where || []).forEach(function (p) { w[pairKey(p)] = p[1]; if (p[0] === s.group) s.group = null; });
      s.where = w; s.x = st.x; s.compare = null; s.facet = null;
      if ((s.kind === "line" || s.kind === "area") && T[st.x] !== "time") s.kind = "bar";
    });
  }
  // rows whose column equals a value or one of a list ({status: FAILURE}); a "col@bucket" key matches a time bucket's label.
  // {col: {">=": 60, "<": 300}} compares (numbers, or dates on a time column); {col: {"!=": x or [x, y]}} leaves those out.
  // On a time column an ISO string matches that instant and a date alone (2026-12-01) the whole UTC day.
  var DATE_ONLY = /^\d{4}-\d{2}-\d{2}$/;
  function timeMatcher(want) {
    var spans = want.map(function (w) { var t = Date.parse(w); return isNaN(t) ? null : [t, t + (DATE_ONLY.test(w) ? 86400e3 : 1)]; }).filter(Boolean);
    return function (t) { return !isNaN(t) && spans.some(function (r) { return t >= r[0] && t < r[1]; }); };
  }
  function whereFilter(idx, where) {
    function strs(v) { return [].concat(v).map(function (x) { return x === true ? "true" : x === false ? "false" : String(x); }); }
    function matcher(cc, bk, want) {  // row n -> whether column cc equals one of want
      if (bk) return function (n) { return want.indexOf(axisKey(n, cc, bk)) >= 0; };
      var tm = T[cc] === "time" && times[cc] ? timeMatcher(want) : null;
      return function (n) { return want.indexOf(key(cell(n, cc))) >= 0 || (tm !== null && tm(times[cc][n])); };
    }
    Object.keys(where || {}).forEach(function (c) {
      var at = c.lastIndexOf("@"), bk = col[c] === undefined && at > 0 && col[c.slice(0, at)] !== undefined ? c.slice(at + 1) : null, cc = bk ? c.slice(0, at) : c;
      var w = where[c];
      if (w && typeof w === "object" && !Array.isArray(w)) {
        if (col[cc] === undefined) return;
        Object.keys(w).forEach(function (op) {
          if (op === "!=") { var is = matcher(cc, null, strs(w[op])); idx = idx.filter(function (n) { return !is(n); }); return; }
          var tm = T[cc] === "time", ref = tm ? Date.parse(w[op]) : Number(w[op]);
          if (isNaN(ref) || [">", ">=", "<", "<="].indexOf(op) < 0) return;
          if (tm && DATE_ONLY.test(String(w[op])) && (op === "<=" || op === ">")) { ref += 86400e3; op = op === "<=" ? "<" : ">="; }  // a date alone is its whole day
          idx = idx.filter(function (n) {
            var raw = tm ? null : cell(n, cc), x = tm ? times[cc][n] : (raw == null || raw === "" ? NaN : Number(raw));
            return !isNaN(x) && (op === ">" ? x > ref : op === ">=" ? x >= ref : op === "<" ? x < ref : x <= ref);
          });
        });
        return;
      }
      var is = matcher(cc, bk, strs(w));
      idx = idx.filter(is);
    });
    return idx;
  }
  function measureOf(s, i, c) { return s.value ? cell(i, s.value) : (aggOf(s) === "count_distinct" ? cell(i, c) : 1); }
  function aggOf(s) { return s.agg || (s.value ? "sum" : "count"); }

  // {labels, keys, series[{name, values}]} for a chart tile; keys are the raw x values (for clicks).
  function series(s, idx, shift) {  // shift(t): move each row's time first (an earlier period laid over this one)
    var b = s.bucket || "day", derived = s.x && T[s.x] === "time" && DERIVED[b];
    var agg = aggOf(s), isTime = s.x && T[s.x] === "time" && !derived;
    var groups = {}, totals = {}, xs = {}, seen = [], lo = Infinity, hi = -Infinity;
    for (var n = 0; n < idx.length; n++) {
      var i = idx[n], x;
      if (isTime) { var t = times[s.x][i]; if (isNaN(t)) continue; x = floorT(shift ? shift(t) : t, b); if (x < lo) lo = x; if (x > hi) hi = x; }
      else { x = axisKey(i, s.x, b); if (x == null) continue; }
      var g = s.group ? key(cell(i, s.group)) : (s.value ? s.value : "count");
      var gm = groups[g] || (groups[g] = {}), a = gm[x] || (gm[x] = acc());
      add(a, s.value ? cell(i, s.value) : (agg === "count_distinct" ? cell(i, s.x) : 1), agg);
      if (!xs[x]) { xs[x] = 1; seen.push(x); }
    }
    var keys;
    if (isTime) {
      if (lo === Infinity) return {labels: [], keys: [], series: []};
      if (S.from && C.time_column === s.x) lo = Math.min(lo, floorT(Date.parse(S.from), b));
      if (S.to && C.time_column === s.x && Date.parse(S.to) <= Date.now()) hi = Math.max(hi, floorT(Date.parse(S.to), b));
      var cap = MINUTES[b] ? 1440 : 1000;  // a day of minutes
      keys = []; for (var k = lo; k <= hi && keys.length < cap; k = nextT(k, b)) keys.push(k);
    } else if (derived) {
      keys = derived.slice();
    } else {
      var tot = {};
      Object.keys(groups).forEach(function (g) { Object.keys(groups[g]).forEach(function (x) { var a = tot[x] || (tot[x] = acc()); merge(a, groups[g][x]); }); });
      keys = Object.keys(xs);
      var byValue = function (a, c) { var d = (result(tot[c], agg) || 0) - (result(tot[a], agg) || 0); return s.sort === "asc" ? -d : d; };
      if (s.x_sort === "value") keys.sort(byValue);
      else if (s.x_sort === "label" || s.x_sort === "none") keys = seen.slice();
      else if (T[s.x] === "number" && !s.sort) keys.sort(function (a, c) { return Number(a) - Number(c); });
      else keys.sort(byValue);
      var topN = Number(s.top_n) || 0;
      if (topN && keys.length > topN) {
        var big = s.x_sort === "label" || s.x_sort === "none" ? keys.slice().sort(byValue) : keys, keep = {};
        big.slice(0, topN).forEach(function (x) { keep[x] = 1; });
        var rest = keys.filter(function (x) { return !keep[x]; }), ol = otherLabel(rest.length);
        keys = keys.filter(function (x) { return keep[x]; }); if (s.x_sort === "label") keys = labelSort(keys, s.sort); keys = keys.concat([ol]);
        Object.keys(groups).forEach(function (g) { var o = null; rest.forEach(function (x) { if (groups[g][x]) o = merge(o || acc(), groups[g][x]); }); if (o) groups[g][ol] = o; });
      } else { if (s.x_sort === "label") keys = labelSort(keys, s.sort); keys = keys.slice(0, Number(s.limit) || 25); }
    }
    var names = Object.keys(groups);
    names.forEach(function (g) { totals[g] = 0; keys.forEach(function (x) { totals[g] += Math.abs(result(groups[g][x], agg) || 0); }); });
    names.sort(function (a, c) { return totals[c] - totals[a]; });
    if (names.length > 12) {
      var other = {};
      names.slice(11).forEach(function (g) { keys.forEach(function (x) { if (groups[g][x]) { other[x] = merge(other[x] || acc(), groups[g][x]); } }); });
      groups["other"] = other; names = names.slice(0, 11).concat(["other"]);
    }
    return {labels: keys.map(function (x) { return isTime ? fmtT(x, b) : x; }), keys: keys,
            series: names.map(function (g) { return {name: g, values: keys.map(function (x) { return result(groups[g][x], agg); })}; })};
  }

  function fmtNum(v, f) {
    if (v == null || isNaN(v)) return "–";
    if (f === "percent") return (v * 100).toLocaleString(undefined, {maximumFractionDigits: 1}) + "%";
    if (f === "currency") return v.toLocaleString(undefined, {style: "currency", currency: C.currency || "USD", maximumFractionDigits: Math.abs(v) >= 100 ? 0 : 2});
    if (f === "duration") { var s = Math.round(v); return s >= 3600 ? (s / 3600).toFixed(1) + " h" : s >= 60 ? (s / 60).toFixed(1) + " min" : s + " s"; }
    if (f === "compact") return v.toLocaleString(undefined, {notation: "compact", maximumFractionDigits: 1});
    return v.toLocaleString(undefined, {maximumFractionDigits: Math.abs(v) >= 100 ? 0 : 2});
  }

  // ---- libraries, loaded once and only when a tile needs them
  var libs = {};
  function load(name, src, css) {
    if (!libs[name]) libs[name] = new Promise(function (ok, bad) {
      [].concat(css || []).forEach(function (href) { var l = document.createElement("link"); l.rel = "stylesheet"; l.href = href; document.head.appendChild(l); });
      var s = document.createElement("script"); s.crossOrigin = "anonymous"; s.src = src; s.onload = function () { ok(); }; s.onerror = bad; document.head.appendChild(s);
    });
    return libs[name];
  }
  var chartLib = function () { return load("chart", "https://cdn.jsdelivr.net/npm/chart.js@4.4.4/dist/chart.umd.min.js"); };
  var ecLib = function () { return load("echarts", "https://cdn.jsdelivr.net/npm/echarts@6.1.0/dist/echarts.min.js"); };
  var heatLib = function () { return mapLib().then(function () { return load("heat", "https://cdn.jsdelivr.net/npm/leaflet.heat@0.2.0/dist/leaflet-heat.js"); }); };
  var clusterLib = function () {
    return mapLib().then(function () {
      return load("cluster", "https://cdn.jsdelivr.net/npm/leaflet.markercluster@1.5.3/dist/leaflet.markercluster.js",
                  ["https://cdn.jsdelivr.net/npm/leaflet.markercluster@1.5.3/dist/MarkerCluster.css", "https://cdn.jsdelivr.net/npm/leaflet.markercluster@1.5.3/dist/MarkerCluster.Default.css"]);
    });
  };
  var GEO = {world: "https://cdn.jsdelivr.net/gh/nvkelso/natural-earth-vector@v5.1.2/geojson/ne_110m_admin_0_countries.geojson",
             us_states: "https://cdn.jsdelivr.net/gh/PublicaMundi/MappingAPI@master/data/geojson/us-states.json"};
  var geoCache = {};
  function geojson(src) { var u = GEO[src] || src; return geoCache[u] || (geoCache[u] = fetch(u).then(function (r) { if (!r.ok) throw new Error("GeoJSON " + r.status); return r.json(); })); }
  var mapLib = function () { return load("leaflet", "https://unpkg.com/leaflet@1.9.4/dist/leaflet.js", "https://unpkg.com/leaflet@1.9.4/dist/leaflet.css"); };

  // ---- filter bar
  var bar = el("div", "dfilters"); root.appendChild(bar);
  var chipsRow = el("div", "dchips"); root.appendChild(chipsRow);
  // tabs: tiles with a tab name show on that tab; tiles without one show on every tab. Filters apply across tabs.
  var TABS = []; C.tiles.forEach(function (t) { if (t.tab && TABS.indexOf(t.tab) < 0) TABS.push(t.tab); });
  var tabBar = el("div", "dtabs"); tabBar.setAttribute("role", "tablist");
  if (TABS.length) root.appendChild(tabBar);
  function activeTab() { return TABS.indexOf(S.tab) >= 0 ? S.tab : TABS[0]; }
  function drawTabs() {
    tabBar.innerHTML = "";
    TABS.forEach(function (name) {
      var b = el("button", "dtab", name); b.type = "button"; b.setAttribute("role", "tab"); b.setAttribute("aria-selected", String(name === activeTab()));
      b.addEventListener("click", function () { S.tab = name; refresh(); });
      tabBar.appendChild(b);
    });
  }
  var editBar = el("div", "deditbar"); editBar.hidden = true; if (C.editable) root.appendChild(editBar);
  var grid = el("div", "dgrid"); root.appendChild(grid);
  function distinct(c) {
    var cnt = {}; for (var i = 0; i < N; i++) { var k = key(cell(i, c)); cnt[k] = (cnt[k] || 0) + 1; }
    return Object.keys(cnt).sort(function (a, b) { return cnt[b] - cnt[a] || (a < b ? -1 : 1); }).slice(0, 500);
  }
  // a cascading filter (depends_on) lists the values left by the filters it depends on, with counts; picked values stay listed
  function cascadeValues(c, deps) {
    var skip = Object.keys(S.f).concat(Object.keys(S.q), Object.keys(S.r)).filter(function (k) { return deps.indexOf(k) < 0; }).concat([c]);
    var idx = rowsFor(skip, deps.indexOf(C.time_column) >= 0 ? null : [null, null]), cnt = {};
    idx.forEach(function (n) { var k = key(cell(n, c)); cnt[k] = (cnt[k] || 0) + 1; });
    var out = Object.keys(cnt).sort(function (a, b) { return cnt[b] - cnt[a] || (a < b ? -1 : 1); }).slice(0, 500);
    (S.f[c] || []).forEach(function (v) { if (!cnt[v]) { out.unshift(v); cnt[v] = 0; } });
    return {vals: out, cnt: cnt};
  }
  function filterType(f) { if (f.type) return f.type; var t = T[f.column]; return t === "time" ? "date_range" : t === "number" ? "range" : "multiselect"; }
  var filterUi = [];
  function buildFilters() {
    var fs = (C.filters || []).slice();
    if (C.time_column && !fs.some(function (f) { return f.column === C.time_column; })) fs.unshift({column: C.time_column, type: "date_range"});
    fs.forEach(function (f) {
      var type = filterType(f), lab = el("div", "dfilter"), name = el("span", "dflabel", f.label || (f.column.charAt(0).toUpperCase() + f.column.slice(1)).replace(/_+/g, " ")); lab.appendChild(name);
      if (type === "date_range") {
        var preset = el("select"), from = el("input"), to = el("input");
        [["", "All time"], ["7d", "Last 7 days"], ["30d", "Last 30 days"], ["90d", "Last 90 days"], ["1y", "Last year"], ["custom", "Custom"]].forEach(function (o) { var op = el("option", null, o[1]); op.value = o[0]; preset.appendChild(op); });
        from.type = to.type = "date"; from.setAttribute("aria-label", "From"); to.setAttribute("aria-label", "To");
        lab.appendChild(preset); lab.appendChild(from); lab.appendChild(to);
        var sync = function () {
          from.value = S.from; to.value = S.to;
          var match = ["7d", "30d", "90d", "1y"].filter(function (p) { return presetFrom(p) === S.from && !S.to; })[0];
          preset.value = !S.from && !S.to ? "" : match || "custom";
        };
        preset.addEventListener("change", function () { if (preset.value !== "custom") { S.from = presetFrom(preset.value); S.to = ""; } refresh(); });
        from.addEventListener("change", function () { S.from = from.value; refresh(); });
        to.addEventListener("change", function () { S.to = to.value; refresh(); });
        filterUi.push(sync);
      } else if (type === "range") {
        var lo = el("input"), hi = el("input"); lo.type = hi.type = "number"; lo.placeholder = "min"; hi.placeholder = "max";
        lab.appendChild(lo); lab.appendChild(hi);
        var setR = function () { S.r[f.column] = [lo.value === "" ? null : Number(lo.value), hi.value === "" ? null : Number(hi.value)]; refresh(); };
        lo.addEventListener("change", setR); hi.addEventListener("change", setR);
        filterUi.push(function () { var r = S.r[f.column] || [null, null]; lo.value = r[0] == null ? "" : r[0]; hi.value = r[1] == null ? "" : r[1]; });
      } else if (type === "search") {
        var q = el("input"); q.type = "search"; q.placeholder = "contains…"; lab.appendChild(q);
        var timer = null;
        q.addEventListener("input", function () { clearTimeout(timer); timer = setTimeout(function () { S.q[f.column] = q.value; refresh(); }, 250); });
        filterUi.push(function () { if (document.activeElement !== q) q.value = S.q[f.column] || ""; });
      } else {  // multiselect / select: a dropdown of values, most common first
        var dd = el("details", "ddrop"), sum = el("summary"), panel = el("div", "ddpanel"), find = el("input"), list = el("div", "ddlist");
        find.type = "search"; find.placeholder = "Find…"; panel.appendChild(find); panel.appendChild(list); dd.appendChild(sum); dd.appendChild(panel); lab.appendChild(dd);
        var vals = null, valsEpoch = -1, single = type === "select", deps = listOf(f.depends_on), counts = null;
        var draw = function () {
          if (deps.length) { var cv = cascadeValues(f.column, deps); vals = cv.vals; counts = cv.cnt; }
          else if (valsEpoch !== dataEpoch) { vals = distinct(f.column); valsEpoch = dataEpoch; }
          var sel = S.f[f.column] || [], needle = find.value.toLowerCase();
          list.innerHTML = "";
          vals.filter(function (v) { return !needle || v.toLowerCase().indexOf(needle) >= 0; }).slice(0, 200).forEach(function (v) {
            var row = el("label", "ddopt"), box = el("input"); box.type = single ? "radio" : "checkbox"; box.name = "f-" + f.column; box.checked = sel.indexOf(v) >= 0;
            box.addEventListener("change", function () {
              var cur = (S.f[f.column] || []).slice();
              if (single) cur = box.checked ? [v] : []; else if (box.checked) cur.push(v); else cur = cur.filter(function (x) { return x !== v; });
              S.f[f.column] = cur; refresh();
            });
            row.appendChild(box); row.appendChild(document.createTextNode(" " + v)); if (counts) row.appendChild(el("span", "ddn", counts[v].toLocaleString())); list.appendChild(row);
          });
        };
        dd.addEventListener("toggle", function () { if (dd.open) { draw(); find.focus(); } });
        find.addEventListener("input", draw);
        filterUi.push(function () { var sel = S.f[f.column] || []; sum.textContent = !sel.length ? "All" : sel.length === 1 ? sel[0] : sel.length + " selected"; if (dd.open) draw(); });
      }
      bar.appendChild(lab);
    });
    if (C.workbook_url) {  // the same rows in the workbook, with these filters applied there
      var wbl = el("a", "dbtn dwb", "Open in workbook ↗"); wbl.href = C.workbook_url;
      ["mouseenter", "focus", "mousedown", "click"].forEach(function (e) { wbl.addEventListener(e, function () { wbl.href = workbookHref(); }); });  // hover, middle-click and Copy link address get the filtered view too
      bar.appendChild(wbl);
    }
    if (C.editable) {
      var edit = el("button", "dbtn dedbtn", S.edit ? "Done editing" : "Edit"); edit.type = "button";
      edit.addEventListener("click", function () { setEditing(!S.edit); edit.textContent = S.edit ? "Done editing" : "Edit"; });
      bar.appendChild(edit);
    }
    if (C.ask) {  // a question in plain English -> a tile, written by api/dash_ask (Claude, with the host's key) and added in edit mode
      var askF = el("form", "dask"), askIn = el("input"), askGo = el("button", "dbtn", "Ask"), askSay = el("span", "dcount");
      askIn.type = "text"; askIn.placeholder = C.ask.placeholder || "Ask for a chart"; askIn.maxLength = C.ask.max_question_chars || 500;
      askIn.setAttribute("aria-label", "Ask for a tile"); askGo.type = "submit";
      askF.appendChild(askIn); askF.appendChild(askGo); askF.appendChild(askSay);
      askF.addEventListener("submit", function (ev) {
        ev.preventDefault();
        var q = askIn.value.trim(); if (!q || askGo.disabled) return;
        askGo.disabled = askIn.disabled = true; askSay.className = "dcount"; askSay.textContent = "Thinking…";
        fetch(C.ask.endpoint || "api/dash_ask", {method: "POST", headers: {"content-type": "application/json"}, body: JSON.stringify({question: q})})
          .then(function (r) { return r.json().catch(function () { return {error: "HTTP " + r.status}; }).then(function (j) { if (!r.ok || !j.tile) throw new Error(j.error || "HTTP " + r.status); return j.tile; }); })
          .then(function (t) {
            var tile = cleanTile(t); if (!tile) throw new Error("No tile came back");
            if (!S.edit) { setEditing(true); if (edit) edit.textContent = "Done editing"; }
            addTile(tile); askIn.value = ""; askSay.textContent = "Added “" + tile.title + "”: adjust it with ⋯, or Export YAML to keep it.";
          })
          .catch(function (e) { askSay.className = "dcount dbad"; askSay.textContent = "Couldn't make a tile: " + e.message; })
          .then(function () { askGo.disabled = askIn.disabled = false; askIn.focus(); });
      });
      bar.appendChild(askF);
    }
    var reset = el("button", "dbtn", "Reset"); reset.type = "button";
    reset.addEventListener("click", function () { S = {f: {}, q: {}, r: {}, from: C.default_range ? presetFrom(C.default_range) : "", to: "", tiles: {}, tab: S.tab, layout: S.layout, edit: S.edit}; tiles.forEach(function (t) { t.rebuild(); }); refresh(); });
    var count = el("span", "dcount"); bar.appendChild(reset); bar.appendChild(count);
    filterUi.push(function () {
      var n = rowsFor(null).length; count.textContent = n.toLocaleString() + " of " + N.toLocaleString() + " rows";
      if (C.live) {
        count.textContent += live.at ? " · live, " + new Date(live.at).toLocaleTimeString([], {hour: "2-digit", minute: "2-digit"}) : " · loading…";
        count.title = live.truncated ? "Only the newest " + N.toLocaleString() + " rows in this date range were loaded: narrow the range to see all of them." : "Queried from the database when the page loaded" + (C.live.refresh_seconds ? " and every " + C.live.refresh_seconds + "s" : "") + ".";
        count.classList.toggle("dtrunc", !!live.truncated);
      }
    });
  }
  function drawChips() {
    chipsRow.innerHTML = "";
    var barCols = (C.filters || []).map(function (f) { return f.column; });
    Object.keys(S.f).forEach(function (c) {
      if (!S.f[c].length || barCols.indexOf(c) >= 0) return;  // cross-filters on columns that aren't in the bar
      var chip = el("button", "dchip", c + ": " + S.f[c].join(", ") + "  ×"); chip.type = "button";
      chip.addEventListener("click", function () { delete S.f[c]; refresh(); });
      chipsRow.appendChild(chip);
    });
  }

  // ---- tiles
  var tiles = [];
  function toggleValue(c, v) {
    if (OTHERS[v]) return;
    if (C.drill && clickTile >= 0) return drillMenu(clickTile, [[c, v]], function () { applyToggle(c, v); });
    applyToggle(c, v);
  }
  function applyToggle(c, v) {
    if (C.cross_filter === false) return;
    var cur = (S.f[c] || []).slice(), at = cur.indexOf(v);
    if (at >= 0) cur.splice(at, 1); else cur.push(v);
    S.f[c] = cur; refresh();
  }
  function csvOf(head, rows) {
    var q = function (t) { t = t == null ? "" : String(t); return /[",\n]/.test(t) ? '"' + t.replace(/"/g, '""') + '"' : t; };
    return [head].concat(rows).map(function (r) { return r.map(q).join(","); }).join("\n") + "\n";
  }
  function download(name, href) { var a = document.createElement("a"); a.href = href; a.download = name; document.body.appendChild(a); a.click(); a.remove(); }
  // ---- drill (dashboard.drill): a click on a bar, slice, point or row opens a menu: filter by it, Show rows, or Drill by a column
  var lastXY = [0, 0], clickTile = -1, menu = null, modal = null;
  var DRILLABLE = {line: 1, bar: 1, area: 1, pie: 1, table: 1, rose: 1, polar: 1, funnel: 1, waffle: 1, waterfall: 1};
  document.addEventListener("pointerdown", function (e) {
    lastXY = [e.clientX, e.clientY];
    if (menu && !menu.contains(e.target)) closeMenu();
    var b = e.target.closest ? e.target.closest(".dtile") : null; clickTile = -1;
    tiles.forEach(function (t, n) { if (t.box === b) clickTile = n; });
  }, true);
  document.addEventListener("keydown", function (e) { if (e.key === "Escape") { if (menu) closeMenu(); else closeModal(); } });
  function closeMenu() { if (menu) { menu.remove(); menu = null; } }
  function closeModal() { if (modal) { modal.remove(); modal = null; } }
  function pairText(pairs) { return pairs.map(function (p) { return p[0] + ": " + p[1]; }).join(" · "); }
  function drillMenu(n, pairs, apply) {
    closeMenu();
    pairs = pairs.filter(function (p) { return p[0] && p[1] != null && !OTHERS[p[1]]; });
    if (!pairs.length) return;
    menu = el("div", "ddrill"); menu.setAttribute("role", "menu");
    menu.appendChild(el("div", "ddh", pairText(pairs)));
    var item = function (label, fn, cls) {
      var b = el("button", "ddi" + (cls ? " " + cls : ""), label); b.type = "button"; b.setAttribute("role", "menuitem");
      b.addEventListener("click", function () { closeMenu(); fn(); }); menu.appendChild(b); return b;
    };
    if (apply && C.cross_filter !== false) item("Filter the dashboard by this", apply);
    item("Show rows", function () { showRows(n, pairs); });
    var s = spec(n), used = pairs.map(function (p) { return p[0]; }).concat([s.x]);
    var by = DRILLABLE[s.kind] ? D.columns.filter(function (c) { return used.indexOf(c) < 0 && T[c] !== "number"; }) : [];
    if (by.length) { menu.appendChild(el("div", "ddh2", "Drill by")); by.slice(0, 12).forEach(function (c) { item(c + (T[c] === "time" ? " (time)" : ""), function () { drillBy(n, pairs, c); }, "ddsub"); }); }
    document.body.appendChild(menu);
    menu.style.left = Math.max(4, Math.min(lastXY[0], innerWidth - menu.offsetWidth - 8)) + "px";
    menu.style.top = Math.max(4, Math.min(lastXY[1], innerHeight - menu.offsetHeight - 8)) + "px";
    menu.querySelector("button").focus();
  }
  function drillBy(n, pairs, c) {
    var o = S.tiles[n] = S.tiles[n] || {}, st = drillSteps(o.drill);
    st.push({where: pairs, x: c}); o.drill = JSON.stringify(st);
    tiles[n].rebuild(); refresh();
  }
  function popDrill(n, depth) {
    var o = S.tiles[n] || {}, st = drillSteps(o.drill).slice(0, depth);
    if (st.length) o.drill = JSON.stringify(st); else delete o.drill;
    tiles[n].rebuild(); refresh();
  }
  // the rows behind a click: every filter (not just the ones the tile doesn't skip), the tile's where and drill steps, and the click
  function drillRows(n, pairs) {
    var w = {}, s = spec(n), k; for (k in s.where || {}) w[k] = s.where[k];
    pairs.forEach(function (p) { w[pairKey(p)] = p[1]; });
    return {idx: whereFilter(rowsFor(null), w), where: w};
  }
  function showRows(n, pairs) {
    closeModal();
    var r = drillRows(n, pairs), idx = r.idx, cols = D.columns, MAXR = 500, s = spec(n);
    modal = el("div", "dmodal"); modal.setAttribute("role", "dialog"); modal.setAttribute("aria-modal", "true");
    var card = el("div", "dmcard"), head = el("div", "dmhead"), h = el("h3", null, (s.title ? s.title + " · " : "") + pairText(pairs));
    head.appendChild(h); head.appendChild(el("span", "dcount", idx.length.toLocaleString() + " rows" + (idx.length > MAXR ? " (first " + MAXR + " shown)" : "")));
    var csv = el("button", "dbtn", "CSV"); csv.type = "button"; head.appendChild(csv);
    csv.addEventListener("click", function () { download(fileName({title: (s.title || "rows") + " rows"}, "csv"), URL.createObjectURL(new Blob([csvOf(cols, idx.map(function (n2) { return cols.map(function (c) { return cell(n2, c); }); }))], {type: "text/csv"}))); });
    if (C.workbook_url) {  // the same rows in the workbook: value filters, plus a time bucket as a date range
      var ranges = {}, all = drillSteps((S.tiles[n] || {}).drill).reduce(function (a, st) { return a.concat(st.where || []); }, []).concat(pairs);
      all.forEach(function (p) { if (p[2] && p[3] != null && !DERIVED[p[2]]) ranges[p[0]] = [new Date(p[3]).toISOString().slice(0, 10), new Date(nextT(p[3], p[2]) - 1).toISOString().slice(0, 10)]; });
      var wb = el("a", "dbtn", "Open in workbook ↗"); wb.href = workbookHref(r.where, ranges); wb.target = "_blank"; wb.rel = "noopener"; head.appendChild(wb);
    }
    var x = el("button", "dbtn", "Close"); x.type = "button"; x.addEventListener("click", closeModal); head.appendChild(x);
    var bodyEl = el("div", "dmbody");
    var fmt = function (v, c) { return v == null ? "" : typeof v === "number" ? v.toLocaleString(undefined, {maximumFractionDigits: 2}) : T[c] === "time" && typeof v === "string" ? v.replace("T", " ").replace(/(:\d\d)?(\.\d+)?Z$/, "") : String(v); };
    bodyEl.innerHTML = idx.length ? "<table><thead><tr>" + cols.map(function (c) { return "<th>" + esc(c) + "</th>"; }).join("") + "</tr></thead><tbody>" +
      idx.slice(0, MAXR).map(function (n2) { return "<tr>" + cols.map(function (c) { return "<td>" + esc(fmt(cell(n2, c), c)) + "</td>"; }).join("") + "</tr>"; }).join("") + "</tbody></table>"
      : '<div class="dempty">No rows.</div>';
    card.appendChild(head); card.appendChild(bodyEl); modal.appendChild(card);
    modal.addEventListener("click", function (e) { if (e.target === modal) closeModal(); });
    document.body.appendChild(modal); x.focus();
  }
  function fileName(s, ext) { return ((s.title || "tile").toLowerCase().replace(/[^a-z0-9]+/g, "-").replace(/^-|-$/g, "") || "tile") + "." + ext; }

  // one tooltip look for every library: Chart.js, ECharts and Leaflet (the .leaflet-tooltip CSS matches it)
  var TIP = {bg: "rgba(17,24,39,.94)", fg: "#f9fafb", radius: 6, pad: 8, size: 12};
  function styleChartJs(Chart) {
    var t = Chart.defaults.plugins.tooltip;
    t.backgroundColor = TIP.bg; t.titleColor = TIP.fg; t.bodyColor = TIP.fg; t.footerColor = TIP.fg; t.cornerRadius = TIP.radius; t.padding = TIP.pad;
    t.titleFont = {size: TIP.size, weight: "600"}; t.bodyFont = {size: TIP.size}; t.borderWidth = 0; t.boxPadding = 4; t.caretSize = 5;
  }
  function styleEchartsTip(tip) {
    return Object.assign({backgroundColor: TIP.bg, borderWidth: 0, padding: [TIP.pad - 2, TIP.pad], textStyle: {color: TIP.fg, fontSize: TIP.size},
                          extraCssText: "border-radius:" + TIP.radius + "px;box-shadow:0 4px 14px rgba(0,0,0,.25);font-family:inherit;line-height:1.45"}, tip || {});
  }
  var KINDS = [["line", "line"], ["bar", "bar"], ["area", "area"], ["pie", "pie"], ["scatter", "scatter"], ["bubble", "bubble"],
               ["heatmap", "heatmap"], ["number", "big number"], ["table", "table"], ["pivot", "pivot table"], ["sankey", "sankey"],
               ["graph", "network graph"], ["chord", "chord"], ["tree", "tree"], ["treemap", "treemap"], ["sunburst", "sunburst"],
               ["rose", "nightingale rose"], ["polar", "polar bar"], ["radar", "radar"], ["gauge", "gauge"], ["bullet", "bullet"],
               ["spiral", "spiral"], ["windrose", "wind rose"], ["venn", "Venn"], ["gantt", "Gantt"], ["fan", "fan (percentile bands)"],
               ["histogram", "histogram"], ["density", "density"], ["box", "box plot"], ["violin", "violin"], ["candlestick", "candlestick"],
               ["stream", "stream graph"], ["waterfall", "waterfall"], ["funnel", "funnel"], ["waffle", "waffle (square area)"], ["marimekko", "marimekko"],
               ["parallel", "parallel coordinates"], ["arc", "arc diagram"], ["org", "org chart"]];
  var CHARTJS = {line: 1, bar: 1, area: 1, pie: 1, scatter: 1, bubble: 1, gantt: 1, fan: 1, histogram: 1, density: 1};
  var ECH = {heatmap: 1, sankey: 1, graph: 1, chord: 1, tree: 1, treemap: 1, sunburst: 1, rose: 1, polar: 1, radar: 1, gauge: 1, bullet: 1, spiral: 1, windrose: 1, box: 1, violin: 1, candlestick: 1, stream: 1, waterfall: 1, funnel: 1, marimekko: 1, parallel: 1, arc: 1, org: 1};
  function isText(k) { return k === "text" || k === "markdown"; }
  function family(kind) { return CHARTJS[kind] ? "chartjs" : ECH[kind] ? "ec" : kind === "map" ? "map" : "html"; }
  function pathOf(s) { var p = listOf(s.path); return p.length ? p : s.source && s.target ? [s.source, s.target] : []; }
  // a color between the surface and the accent, for heat shading (t in 0..1)
  function shade(t) { return "rgba(" + [1, 3, 5].map(function (at) { return parseInt(PALETTE[0].substr(at, 2), 16); }).join(",") + "," + (0.08 + 0.82 * Math.max(0, Math.min(1, t))).toFixed(3) + ")"; }

  function makeTile(i) {
    var box = el("section", "dtile w" + (C.tiles[i].width || 2) + " h-" + (C.tiles[i].height || (C.tiles[i].kind === "number" ? "s" : isText(C.tiles[i].kind) ? "auto" : "m")));
    var head = el("div", "dthead"), title = el("h3"), menuBtn = el("button", "dbtn dmenu", "⋯"), desc = el("p", "dtdesc");
    menuBtn.type = "button"; menuBtn.title = "Tile settings and downloads"; menuBtn.setAttribute("aria-label", "Tile settings");
    head.appendChild(title); head.appendChild(menuBtn);
    var edbar = null;
    if (C.editable) { edbar = el("div", "dedbar"); edbar.hidden = true; box.appendChild(edbar); }
    box.appendChild(head);
    if (C.tiles[i].description) { desc.textContent = C.tiles[i].description; box.appendChild(desc); }
    var crumb = el("div", "dcrumb"); crumb.hidden = true; box.appendChild(crumb);  // drill-by steps, each a link back
    var ctl = el("div", "dctl"); ctl.hidden = true; box.appendChild(ctl);
    var body = el("div", "dtbody"); box.appendChild(body); grid.appendChild(box);
    menuBtn.addEventListener("click", function () { ctl.hidden = !ctl.hidden; });
    var minis = [], chart = null, ec = null, ecEpoch = -1, map = null, layer = null, mapExtras = [], mode = null, last = null, drawId = 0;

    function teardown() {
      minis.forEach(function (m) { m.destroy(); }); minis = [];
      if (chart) { chart.destroy(); chart = null; }
      if (ec) { ec.dispose(); ec = null; }
      if (map) { map.remove(); map = null; layer = null; mapExtras = []; }
      body.innerHTML = "";
    }
    function empty(msg) { teardown(); mode = null; body.innerHTML = '<div class="dempty">' + esc(msg) + "</div>"; last = null; }
    function isDark() { var c = (getComputedStyle(box).backgroundColor.match(/\d+/g) || [255, 255, 255]).map(Number); return 0.299 * c[0] + 0.587 * c[1] + 0.114 * c[2] < 128; }

    // ---- settings menu
    function setOpts(o) { var t = S.tiles[i] = S.tiles[i] || {}; for (var k in o) t[k] = o[k]; rebuild(); refresh(); }
    function setOpt(k, v) { var o = {}; o[k] = v; setOpts(o); }
    function sel(label, k, opts, cur) {
      var l = el("label", null, label + " "), s = el("select");
      opts.forEach(function (o) { var op = el("option", null, o[1]); op.value = o[0]; if (String(cur == null ? "" : cur) === o[0]) op.selected = true; s.appendChild(op); });
      s.addEventListener("change", function () { setOpt(k, s.value); }); l.appendChild(s); ctl.appendChild(l); return l;
    }
    var dragging = null;  // {col, from}: a column chip being dragged between zones
    function zone(label, k, cur, others) {
      var z = el("div", "dzone"); z.appendChild(el("span", "dzl", label));
      cur.forEach(function (c) {
        var chip = el("span", "dzchip", c), x = el("button", "dzx", "×"); x.type = "button"; x.setAttribute("aria-label", "Remove " + c);
        chip.draggable = true;
        chip.addEventListener("dragstart", function (e) { dragging = {col: c, from: k}; e.dataTransfer.setData("text/plain", c); });
        x.addEventListener("click", function () { setOpt(k, cur.filter(function (v) { return v !== c; }).join(",")); });
        chip.appendChild(x); z.appendChild(chip);
      });
      var add = el("select"); add.setAttribute("aria-label", "Add a column to " + label);
      [["", "+ add"]].concat(D.columns.filter(function (c) { return cur.indexOf(c) < 0; }).map(function (c) { return [c, c]; })).forEach(function (o) { var op = el("option", null, o[1]); op.value = o[0]; add.appendChild(op); });
      add.addEventListener("change", function () { if (add.value) setOpt(k, cur.concat([add.value]).join(",")); });
      z.appendChild(add);
      z.addEventListener("dragover", function (e) { e.preventDefault(); z.classList.add("over"); });
      z.addEventListener("dragleave", function () { z.classList.remove("over"); });
      z.addEventListener("drop", function (e) {
        e.preventDefault(); z.classList.remove("over");
        var c = (dragging && dragging.col) || e.dataTransfer.getData("text/plain"); if (!c || col[c] === undefined) return;
        var o = {}; o[k] = cur.filter(function (v) { return v !== c; }).concat([c]).join(",");
        if (dragging && dragging.from && dragging.from !== k && others[dragging.from]) o[dragging.from] = others[dragging.from].filter(function (v) { return v !== c; }).join(",");
        dragging = null; setOpts(o);
      });
      ctl.appendChild(z);
    }
    function palette() {  // every column as a chip to drag into a zone
      var p = el("div", "dzone dzpal"); p.appendChild(el("span", "dzl", "Columns"));
      D.columns.forEach(function (c) {
        var chip = el("span", "dzchip", c); chip.draggable = true;
        chip.addEventListener("dragstart", function (e) { dragging = {col: c, from: null}; e.dataTransfer.setData("text/plain", c); });
        p.appendChild(chip);
      });
      ctl.appendChild(p);
    }
    function measure(s) {
      sel("Measure", "agg", [["count", "count of rows"], ["count_distinct", "distinct " + (s.value || s.x || "values")], ["sum", "sum"], ["avg", "average"], ["min", "min"], ["max", "max"],
        ["median", "median"], ["p5", "5th percentile"], ["p10", "10th percentile"], ["p25", "25th percentile"], ["p75", "75th percentile"], ["p90", "90th percentile"], ["p95", "95th percentile"], ["p99", "99th percentile"]], aggOf(s));
      var nums = D.columns.filter(function (c) { return T[c] === "number"; });
      if (aggOf(s) !== "count") sel("of", "value", [["", "(none)"]].concat(D.columns.filter(function (c) { return aggOf(s) === "count_distinct" || nums.indexOf(c) >= 0; }).map(function (c) { return [c, c]; })), s.value);
    }
    function colOpts(filter, none) { return (none ? [["", none]] : []).concat(D.columns.filter(filter || function () { return true; }).map(function (c) { return [c, c + (T[c] === "time" ? " (time)" : "")]; })); }
    var PERIODS = [["minute", "minute"], ["5min", "5 minutes"], ["15min", "15 minutes"], ["hour", "hour"], ["day", "day"], ["week", "week"], ["month", "month"]];
    var BUCKETS = PERIODS.concat([["weekday", "day of week"], ["hour_of_day", "hour of day"], ["month_of_year", "month of year"]]);
    function rebuild() {
      ctl.innerHTML = "";
      var s = spec(i), k = s.kind, isNum = function (c) { return T[c] === "number"; };
      if (!isText(k)) sel("Type", "kind", KINDS.concat(C.tiles[i].kind === "map" ? [["map", "map"]] : []), k);
      else if (C.editable) {  // edit a note's markdown in place
        var ta = el("textarea", "dtext"); ta.value = s.text || ""; ta.setAttribute("aria-label", "Note text (markdown)");
        ta.addEventListener("change", function () { setOpt("text", ta.value); }); ctl.appendChild(ta);
      }
      if (k === "line" || k === "bar" || k === "area" || k === "pie" || k === "table") {
        sel("X", "x", colOpts(null, "(none)"), s.x);
        if (s.x && T[s.x] === "time") sel("Per", "bucket", BUCKETS, s.bucket || "day");
        sel("Split by", "group", colOpts(function (c) { return T[c] !== "time" && c !== s.x; }, "nothing"), s.group);
        measure(s);
        topSel(s);
        if (k !== "pie" && k !== "table" && C.time_column && s.x === C.time_column) compareSel(s);
      } else if (k === "scatter" || k === "bubble") {
        sel("X", "x", colOpts(function (c) { return T[c] !== "text"; }, "(pick)"), s.x);
        sel("Y", "y", colOpts(isNum, "(pick)"), s.y);
        if (k === "bubble") sel("Size", "size", colOpts(isNum, "(pick)"), s.size);
        sel("Color by", "group", colOpts(function (c) { return T[c] === "text"; }, "nothing"), s.group);
      } else if (k === "heatmap") {
        sel("X", "x", colOpts(null, "(pick)"), s.x);
        if (s.x && T[s.x] === "time") sel("Per", "bucket", BUCKETS, s.bucket || "day");
        sel("Y", "y", colOpts(null, "(pick)"), s.y);
        if (s.y && T[s.y] === "time") sel("Y per", "y_bucket", BUCKETS, s.y_bucket || "day");
        measure(s);
      } else if (k === "pivot") {
        var others = {rows: listOf(s.rows), cols: listOf(s.cols)};
        palette(); zone("Rows", "rows", others.rows, others); zone("Columns", "cols", others.cols, others);
        if (others.rows.concat(others.cols).some(function (c) { return T[c] === "time"; })) sel("Per", "bucket", BUCKETS, s.bucket || "day");
        measure(s);
      } else if (k === "sankey" || k === "tree" || k === "treemap" || k === "sunburst") {
        var p = pathOf(s); palette(); zone(k === "sankey" ? "Stages" : "Levels", "path", p, {path: p});
        measure(s);
      } else if (k === "graph" || k === "chord") {
        sel("Source", "source", colOpts(null, "(pick)"), s.source); sel("Target", "target", colOpts(null, "(pick)"), s.target);
        measure(s);
      } else if (k === "rose" || k === "polar" || k === "bullet") {
        sel("X", "x", colOpts(null, k === "bullet" ? "(one bar)" : "(pick)"), s.x);
        if (s.x && T[s.x] === "time") sel("Per", "bucket", BUCKETS, s.bucket || "day");
        measure(s);
        if (k !== "bullet") topSel(s);
      } else if (k === "radar") {
        sel("Spokes", "x", colOpts(null, "(columns)"), s.x);
        sel("Series", "group", colOpts(function (c) { return T[c] === "text"; }, "one"), s.group);
        measure(s);
      } else if (k === "spiral") {
        sel("Time", "x", colOpts(function (c) { return T[c] === "time"; }, "(dashboard time)"), s.x);
        sel("One turn per", "cycle", [["day", "day"], ["week", "week"], ["year", "year"]], s.cycle || "week");
        sel("Per", "bucket", PERIODS, s.bucket || (s.cycle === "day" ? "hour" : "day"));
        measure(s);
      } else if (k === "windrose") {
        sel("Direction", "x", colOpts(null, "(pick)"), s.x); sel("Stack by", "group", colOpts(null, "nothing"), s.group); measure(s);
      } else if (k === "venn") {
        var sv = listOf(s.sets); palette(); zone("Sets", "sets", sv, {sets: sv});
        if (!sv.length) { sel("Set", "x", colOpts(function (c) { return T[c] === "text"; }, "(pick)"), s.x); sel("Item", "item", colOpts(null, "(pick)"), s.item); }
      } else if (k === "gantt") {
        sel("Start", "x", colOpts(function (c) { return T[c] !== "text"; }, "(pick)"), s.x); sel("End", "end", colOpts(function (c) { return T[c] !== "text"; }, "(pick)"), s.end);
        sel("Row", "y", colOpts(null, "(pick)"), s.y); sel("Color by", "group", colOpts(function (c) { return T[c] === "text"; }, "nothing"), s.group);
      } else if (k === "fan") {
        sel("Time", "x", colOpts(function (c) { return T[c] === "time"; }, "(pick)"), s.x); sel("Per", "bucket", PERIODS, s.bucket || "day");
        sel("Value", "value", colOpts(function (c) { return T[c] === "number"; }, "(pick)"), s.value);
      } else if (k === "histogram" || k === "density" || k === "box" || k === "violin") {
        sel("Value", "value", colOpts(function (c) { return T[c] === "number"; }, "(pick)"), s.value || (k === "histogram" || k === "density" ? s.x : null));
        if (k === "box" || k === "violin") sel("Compare by", "x", colOpts(function (c) { return T[c] !== "time"; }, "nothing"), s.x);
        else sel("Split by", "group", colOpts(function (c) { return T[c] === "text"; }, "nothing"), s.group);
        if (k === "histogram") sel("Bins", "bins", [["", "auto"], ["10", "10"], ["20", "20"], ["40", "40"], ["80", "80"]], s.bins);
      } else if (k === "candlestick" || k === "stream") {
        sel("Time", "x", colOpts(function (c) { return T[c] === "time"; }, "(dashboard time)"), s.x); sel("Per", "bucket", PERIODS, s.bucket || "day");
        if (k === "stream") { sel("Split by", "group", colOpts(function (c) { return T[c] === "text"; }, "(pick)"), s.group); measure(s); }
        else sel("Value", "value", colOpts(function (c) { return T[c] === "number"; }, "(pick)"), s.value);
      } else if (k === "waterfall" || k === "funnel" || k === "waffle" || k === "marimekko") {
        sel(k === "funnel" ? "Stage" : "X", "x", colOpts(null, "(pick)"), s.x);
        if (s.x && T[s.x] === "time") sel("Per", "bucket", BUCKETS, s.bucket || "day");
        if (k === "marimekko") sel("Split by", "group", colOpts(function (c) { return T[c] !== "time" && c !== s.x; }, "(pick)"), s.group);
        measure(s);
        if (k === "funnel" || k === "waffle") topSel(s);
      } else if (k === "parallel") {
        var ax = listOf(s.columns); palette(); zone("Axes", "columns", ax, {columns: ax}); sel("Color by", "group", colOpts(function (c) { return T[c] === "text"; }, "nothing"), s.group);
      } else if (k === "arc") {
        sel("Source", "source", colOpts(null, "(pick)"), s.source); sel("Target", "target", colOpts(null, "(pick)"), s.target); measure(s);
      } else if (k === "org") {
        sel("Item", "item", colOpts(null, "(pick)"), s.item); sel("Parent", "parent", colOpts(null, "(pick)"), s.parent); sel("Subtitle", "y", colOpts(null, "nothing"), s.y);
      } else if (k === "number" || k === "gauge") { measure(s); if (k === "number" && C.time_column) compareSel(s); if (k === "gauge") sel("One dial per", "group", colOpts(function (c) { return T[c] === "text"; }, "nothing"), s.group); }
      else if (k === "map") {
        sel("Style", "map_style", [["points", "points"], ["cluster", "clustered points"], ["heat", "heat"]].concat(s.region ? [["choropleth", "shaded regions"]] : []).concat(s.lat2 ? [["flows", "flows"]] : []), mapStyle(s));
        if (mapStyle(s) !== "choropleth") sel("Color by", "group", colOpts(function (c) { return T[c] === "text"; }, "nothing"), s.group);
        if (mapStyle(s) === "choropleth" || mapStyle(s) === "heat") measure(s);
      }
      var csv = el("button", "dbtn", "CSV"), png = el("button", "dbtn", "PNG"), undo = el("button", "dbtn", "Reset tile");
      csv.type = png.type = undo.type = "button"; ctl.appendChild(csv); ctl.appendChild(png); ctl.appendChild(undo);
      if (C.workbook_url) {
        var wbt = el("a", "dbtn", "Rows in workbook ↗"); wbt.href = C.workbook_url; wbt.title = "Open the rows behind this tile in the workbook";
        ["mouseenter", "focus", "mousedown", "click"].forEach(function (e) { wbt.addEventListener(e, function () { wbt.href = workbookHref(spec(i).where); }); });
        ctl.appendChild(wbt);
      }
      csv.addEventListener("click", function () { if (last) download(fileName(spec(i), "csv"), URL.createObjectURL(new Blob([csvOf(last.head, last.rows)], {type: "text/csv"}))); });
      png.addEventListener("click", function () {
        var bg = getComputedStyle(box).backgroundColor || "#fff";
        if (ec) return download(fileName(spec(i), "png"), ec.getDataURL({type: "png", pixelRatio: 2, backgroundColor: bg}));
        var cv = body.querySelector("canvas"); if (!cv) return;
        var out = document.createElement("canvas"); out.width = cv.width; out.height = cv.height;
        var g = out.getContext("2d"); g.fillStyle = bg; g.fillRect(0, 0, out.width, out.height); g.drawImage(cv, 0, 0);
        download(fileName(spec(i), "png"), out.toDataURL("image/png"));
      });
      png.hidden = family(k) === "html" || k === "map"; csv.hidden = isText(k);
      undo.addEventListener("click", function () { delete S.tiles[i]; rebuild(); refresh(); });
    }
    function topSel(s) {  // top N + Other, for a category x
      if (!s.x || T[s.x] === "time") return;
      var o = [["", "all"], ["5", "top 5 + Other"], ["10", "top 10 + Other"], ["20", "top 20 + Other"]];
      if (s.top_n && !o.some(function (x) { return x[0] === String(s.top_n); })) o.push([String(s.top_n), "top " + s.top_n + " + Other"]);
      sel("Show", "top_n", o, s.top_n);
      sel("Order", "x_sort", [["", "default"], ["value", "biggest first"], ["label", "by label (A to Z)"], ["none", "as in the data"]], s.x_sort);
    }
    function compareSel(s) {
      var o = [["", "off"], ["previous_period", "previous period"], ["7d", "a week earlier"], ["1m", "a month earlier"], ["1y", "a year earlier"]];
      if (s.compare && !o.some(function (x) { return x[0] === s.compare; })) o.push([s.compare, s.compare + " earlier"]);
      sel("Compare to", "compare", o, s.compare);
    }
    function mapStyle(s) { return s.map_style || (s.region && !(s.lat && s.lon) ? "choropleth" : "points"); }

    // ---- render
    function skipCols(s) {  // the tile's own columns: filters on them highlight instead of hiding
      var k = s.kind;
      if (k === "number" || k === "gauge" || k === "spiral" || k === "windrose" || k === "venn" || k === "fan" || isText(k)) return [];
      if (k === "radar" || k === "gantt" || k === "stream" || k === "parallel") return [s.group];
      if (k === "histogram" || k === "density") return [];
      if (k === "arc") return [s.source, s.target];
      if (k === "org" || k === "candlestick") return [];
      if (k === "map") return mapStyle(s) === "choropleth" ? [s.region] : [];
      if (k === "scatter" || k === "bubble") return [s.group];
      if (k === "heatmap") return [s.x, s.y];
      if (k === "pivot") return listOf(s.rows).concat(listOf(s.cols));
      if (k === "graph" || k === "chord") return [s.source, s.target];
      if (k === "sankey" || k === "tree" || k === "treemap" || k === "sunburst") return pathOf(s);
      return [s.x];
    }
    function tileRows(s, win) {  // the rows a tile draws: the filters (win replaces the date range) and its own where
      return whereFilter(rowsFor(skipCols(s), win), s.where);
    }
    function drawCrumb() {
      var st = drillSteps((S.tiles[i] || {}).drill);
      crumb.hidden = !st.length; crumb.innerHTML = ""; if (!st.length) return;
      var back = function (label, depth) { var b = el("button", null, label); b.type = "button"; b.addEventListener("click", function () { popDrill(i, depth); }); crumb.appendChild(b); };
      back(C.tiles[i].x ? "by " + C.tiles[i].x : "All", 0);
      st.forEach(function (x, n) {
        crumb.appendChild(document.createTextNode(" › " + (x.where || []).map(function (p) { return p[1]; }).join(", ") + " › "));
        if (n < st.length - 1) back("by " + x.x, n + 1); else crumb.appendChild(el("b", null, "by " + x.x));
      });
    }
    function render() {
      var s = spec(i), idx = tileRows(s);
      title.textContent = s.title || ""; drawCrumb(); drawEdbar();
      var fam = family(s.kind);
      if (fam !== mode) { teardown(); mode = fam; }
      drawId++;
      var k = s.kind;
      if (isText(k)) { body.innerHTML = '<div class="dmd">' + mdHtml(s.text) + "</div>"; last = null; return; }
      if (k === "number") return number(s, idx);
      if (k === "table") return table(s, idx);
      if (k === "pivot") return pivot(s, idx);
      if (k === "map") return drawMap(s, idx);
      if (k === "scatter" || k === "bubble") return drawScatter(s, idx);
      if (k === "heatmap") return heatmap(s, idx);
      if (k === "sankey") return sankey(s, idx);
      if (k === "graph" || k === "chord") return network(s, idx);
      if (k === "tree" || k === "treemap" || k === "sunburst") return hierarchy(s, idx);
      if (k === "rose") return rose(s, idx);
      if (k === "polar") return polarBar(s, idx);
      if (k === "radar") return radar(s, idx);
      if (k === "gauge") return gauge(s, idx);
      if (k === "bullet") return bullet(s, idx);
      if (k === "spiral") return spiral(s, idx);
      if (k === "windrose") return windrose(s, idx);
      if (k === "venn") return venn(s, idx);
      if (k === "gantt") return gantt(s, idx);
      if (k === "fan") return fan(s, idx);
      if (k === "histogram") return histogram(s, idx);
      if (k === "density") return density(s, idx);
      if (k === "box" || k === "violin") return boxplot(s, idx);
      if (k === "candlestick") return candlestick(s, idx);
      if (k === "stream") return stream(s, idx);
      if (k === "waterfall") return waterfall(s, idx);
      if (k === "funnel") return funnel(s, idx);
      if (k === "waffle") return waffle(s, idx);
      if (k === "marimekko") return marimekko(s, idx);
      if (k === "parallel") return parallel(s, idx);
      if (k === "arc") return arc(s, idx);
      if (k === "org") return org(s, idx);
      return drawChart(s, idx);
    }
    function number(s, idx) {
      var agg = aggOf(s), a = acc();
      idx.forEach(function (r) { add(a, measureOf(s, r, s.x), agg); });
      var v = result(a, agg), cmp = compareOf(s, false), delta = "";
      if (chart) { chart.destroy(); chart = null; }
      last = {head: [s.title || "value"], rows: [[v]]};
      if (cmp) {  // the change against the earlier period
        var val = function (win) { var a2 = acc(); tileRows(s, win).forEach(function (r) { add(a2, measureOf(s, r, s.x), agg); }); return result(a2, agg); };
        var now = cmp.windowed ? val(cmp.cur) : v, pv = val(cmp.prev), ch = changeOf(now, pv, s);
        delta = '<div class="ddelta dd-' + ch.tone + '"><b>' + esc(ch.text) + "</b> " + esc((cmp.windowed ? cmp.label + " " + fmtNum(now, s.format) + " " : "") + "vs " + fmtNum(pv, s.format) + " " + cmp.what) + "</div>";
        last.head.push(cmp.what); last.rows[0].push(pv);
      }
      var rs = ruleFor(s, null, v);
      body.innerHTML = '<div class="dbig' + (rs ? " drule" : "") + '"' + (rs ? ' style="' + esc(rs) + '"' : "") + ">" + esc(fmtNum(v, s.format)) + "</div>" + delta + (s.subtitle ? '<div class="dsub">' + esc(s.subtitle) + "</div>" : "");
      if (s.trend && C.time_column) {
        var tr = series({x: C.time_column, bucket: s.bucket && !DERIVED[s.bucket] ? s.bucket : "day", value: s.value, agg: agg}, idx);
        var cv = el("canvas"); var w = el("div", "dspark"); w.appendChild(cv); body.appendChild(w);
        chartLib().then(function () {
          styleChartJs(window.Chart);
          if (chart) chart.destroy();
          chart = new window.Chart(cv, {type: "line", data: {labels: tr.labels, datasets: [{data: tr.series[0] ? tr.series[0].values : [], borderColor: PALETTE[0], backgroundColor: PALETTE[0] + "33", fill: true, pointRadius: 0, tension: 0.3}]},
            options: {responsive: true, maintainAspectRatio: false, animation: false, interaction: {mode: "index", intersect: false}, plugins: {legend: {display: false}, tooltip: {enabled: true}}, scales: {x: {display: false}, y: {display: false, beginAtZero: true}}}});
        });
      }
    }
    function cellText(v, s, c) { return typeof v === "number" ? fmtNum(v, s.format) : v == null ? "" : T[c] === "time" && typeof v === "string" ? v.replace("T", " ").replace(/(:\d\d)?(\.\d+)?Z$/, "") : v; }
    function table(s, idx) {
      var head, rows, clickCol = null, rowIdx = null;
      // A column with a links template: {name} -> that row's value (raw rows: any column; grouped: the x column only).
      function linkFor(c, i, r) {
        var t = s.links && s.links[c]; if (!t) return null;
        var whole = /^\{([^{}]+)\}$/.exec(String(t));  // {url}: the column already holds the link
        if (whole) {
          var w = rowIdx ? cell(rowIdx[i], whole[1]) : (whole[1] === s.x ? r[0] : null);
          w = w == null ? "" : String(w); return /^https?:\/\//i.test(w) ? w : null;
        }
        var ok = true, u = String(t).replace(/\{([^{}]+)\}/g, function (_, k) {
          var v = rowIdx ? cell(rowIdx[i], k) : (k === s.x ? r[0] : null);
          if (v == null || v === "") { ok = false; return ""; }
          return encodeURIComponent(v);
        });
        return ok && /^https?:\/\//i.test(u) ? u : null;
      }
      if (s.x) {
        var r = series(s, idx); clickCol = T[s.x] === "time" ? null : s.x;
        head = [s.x].concat(r.series.map(function (x) { return x.name; }));
        rows = r.labels.map(function (l, n) { return [l].concat(r.series.map(function (x) { return x.values[n]; })); });
        var sc = s.sort_by ? head.indexOf(s.sort_by) : -1;  // sort_by: the x column or a measure column; sort asc|desc (desc)
        if (sc >= 0) {
          var dir = s.sort === "asc" ? 1 : -1;
          rows.sort(function (a, z) {
            if (sc === 0) return labelCmp(a[0], z[0]) * dir;
            var x = a[sc], y = z[sc]; if (x == null || y == null) return x == null ? (y == null ? 0 : 1) : -1;  // empty last
            return (x - y) * dir;
          });
        }
      } else {
        var cols = s.columns && s.columns.length ? listOf(s.columns) : D.columns, sortCol = s.sort_by, desc = s.sort !== "asc";
        var sorted = idx.slice();
        if (sortCol && col[sortCol] !== undefined) sorted.sort(function (a, b) {
          var x = T[sortCol] === "time" ? times[sortCol][a] : cell(a, sortCol), y = T[sortCol] === "time" ? times[sortCol][b] : cell(b, sortCol);
          return (x < y ? -1 : x > y ? 1 : 0) * (desc ? -1 : 1);
        });
        var shown = sorted.slice(0, Number(s.limit) || 100); rowIdx = shown;
        head = cols; rows = shown.map(function (n) { return cols.map(function (c) { return cell(n, c); }); });
      }
      last = {head: head, rows: rows};
      var sel = clickCol ? (S.f[clickCol] || []) : [];
      body.innerHTML = '<div class="dtable"><table><thead><tr>' + head.map(function (h) { return "<th>" + esc(h) + "</th>"; }).join("") + "</tr></thead><tbody>" +
        rows.map(function (r, i) {
          return '<tr' + (clickCol ? ' class="click' + (sel.indexOf(String(r[0])) >= 0 ? " on" : "") + '" data-v="' + esc(r[0]) + '"' : "") + ">" +
            r.map(function (v, k) {
              var txt = esc(cellText(v, s, head[k])), href = linkFor(head[k], i, r), rs = ruleFor(s, head[k], v);
              return "<td" + (rs ? ' class="drule" style="' + esc(rs) + '"' : "") + ">" + (href ? '<a class="dlink" href="' + esc(href) + '" target="_blank" rel="noopener noreferrer">' + txt + "</a>" : txt) + "</td>";
            }).join("") + "</tr>";
        }).join("") + "</tbody></table></div>";
      if (clickCol && CLICK) body.querySelectorAll("tr.click").forEach(function (tr) { tr.addEventListener("click", function (e) { if (e.target.closest("a")) return; toggleValue(clickCol, tr.getAttribute("data-v")); }); });
    }
    // Set several column filters at once (a heatmap cell, a pivot cell, a treemap block); the same click again clears them.
    function pickAll(pairs) {
      pairs = pairs.filter(function (p) { return p[0] && T[p[0]] !== "time" && p[1] != null && !OTHERS[p[1]]; });
      if (!pairs.length || !CLICK) return;
      if (C.drill && clickTile >= 0) return drillMenu(clickTile, pairs, function () { applyPairs(pairs); });
      applyPairs(pairs);
    }
    function applyPairs(pairs) {
      if (C.cross_filter === false) return;
      var on = pairs.every(function (p) { var f = S.f[p[0]] || []; return f.length === 1 && f[0] === String(p[1]); });
      pairs.forEach(function (p) { if (on) delete S.f[p[0]]; else S.f[p[0]] = [String(p[1])]; });
      refresh();
    }
    function picked(c, v) { var f = S.f[c]; return !f || !f.length || f.indexOf(String(v)) >= 0; }

    // ---- pivot table: rows x columns, any number of levels each, totals, shaded cells
    function pivot(s, idx) {
      var R = listOf(s.rows), K = listOf(s.cols), agg = aggOf(s), b = s.bucket || "day";
      if (!R.length && !K.length) return empty("Drag columns onto Rows or Columns in this tile's settings (⋯).");
      var cells = {}, rowT = {}, colT = {}, grand = acc(), rpre = {}, cpre = {};
      var SEP = "\u0001";
      idx.forEach(function (n) {
        var rk = R.map(function (c) { return axisKey(n, c, b); }), ck = K.map(function (c) { return axisKey(n, c, b); });
        if (rk.indexOf(null) >= 0 || ck.indexOf(null) >= 0) return;
        var v = measureOf(s, n, R[0] || K[0]), rkey = rk.join(SEP), ckey = ck.join(SEP);
        add(cells[rkey + "\u0002" + ckey] = cells[rkey + "\u0002" + ckey] || acc(), v, agg);
        add(rowT[rkey] = rowT[rkey] || acc(), v, agg); add(colT[ckey] = colT[ckey] || acc(), v, agg); add(grand, v, agg);
        for (var l = 1; l <= rk.length; l++) { var p = rk.slice(0, l).join(SEP); add(rpre[p] = rpre[p] || acc(), v, agg); }
        for (var m = 1; m <= ck.length; m++) { var q = ck.slice(0, m).join(SEP); add(cpre[q] = cpre[q] || acc(), v, agg); }
      });
      // order level by level: each level by its own natural order (time, numbers) or by its subtotal, biggest first
      function order(keys, cols, pre) {
        return keys.sort(function (a, z) {
          var A = a.split(SEP), Z = z.split(SEP);
          for (var l = 0; l < cols.length; l++) {
            if (A[l] === Z[l]) continue;
            var c = cols[l];
            if (T[c] === "time" && DERIVED[b]) return DERIVED[b].indexOf(A[l]) - DERIVED[b].indexOf(Z[l]);
            if (T[c] === "time") return A[l] < Z[l] ? -1 : 1;
            if (T[c] === "number") return Number(A[l]) - Number(Z[l]);
            var pa = A.slice(0, l + 1).join(SEP), pz = Z.slice(0, l + 1).join(SEP);
            return (result(pre[pz], agg) || 0) - (result(pre[pa], agg) || 0) || (A[l] < Z[l] ? -1 : 1);
          }
          return 0;
        });
      }
      var rows = order(Object.keys(rowT), R, rpre).slice(0, Number(s.limit) || 200), cols = order(Object.keys(colT), K, cpre).slice(0, 60);
      if (!K.length) cols = [""];
      if (!R.length) rows = [""];
      var vals = [], lo = Infinity, hi = -Infinity;
      rows.forEach(function (r) { cols.forEach(function (c) { var v = result(cells[r + "\u0002" + c], agg); if (v != null && cells[r + "\u0002" + c]) { if (v < lo) lo = v; if (v > hi) hi = v; } }); });
      var totals = s.totals !== false && s.totals !== "false", h = [];
      // header: one row per column level, cells spanning equal prefixes
      var levels = Math.max(K.length, 1);
      for (var lv = 0; lv < levels; lv++) {
        h.push("<tr>");
        R.forEach(function (rc, n) { h.push(lv === levels - 1 ? '<th class="prh">' + esc(rc) + "</th>" : '<th class="prh"></th>'); });
        if (!R.length) h.push('<th class="prh"></th>');
        if (!K.length) h.push("<th>" + esc(s.value ? agg + " of " + s.value : agg) + "</th>");
        else for (var c = 0; c < cols.length;) {
          var parts = cols[c].split(SEP), pre = parts.slice(0, lv + 1).join(SEP), span = 1;
          while (c + span < cols.length && cols[c + span].split(SEP).slice(0, lv + 1).join(SEP) === pre) span++;
          h.push('<th colspan="' + span + '" class="pch">' + esc(lv === 0 ? K[0] + ": " : "") + esc(cellText(parts[lv], s, K[lv])) + "</th>");
          c += span;
        }
        if (totals && K.length) h.push(lv === 0 ? '<th rowspan="' + levels + '" class="ptot">Total</th>' : "");
        h.push("</tr>");
      }
      var bodyRows = rows.map(function (r, rn) {
        var parts = r === "" ? [] : r.split(SEP), out = ["<tr>"];
        parts.forEach(function (p, l) {
          var prev = rn ? rows[rn - 1].split(SEP) : null;
          var same = prev && prev.slice(0, l + 1).join(SEP) === parts.slice(0, l + 1).join(SEP);
          out.push('<th class="prh' + (same ? " rep" : "") + (picked(R[l], p) ? "" : " dim") + '" data-c="' + esc(R[l]) + '" data-v="' + esc(p) + '">' + (same ? "" : esc(cellText(p, s, R[l]))) + "</th>");
        });
        if (!R.length) out.push('<th class="prh">' + esc(s.value ? agg + " of " + s.value : agg) + "</th>");
        cols.forEach(function (c, cn) {
          var a = cells[r + "\u0002" + c], v = a ? result(a, agg) : null;
          var t = hi > lo ? (v - lo) / (hi - lo) : 1;
          var dim = !parts.every(function (p, l) { return picked(R[l], p); }) || !(c === "" ? [] : c.split(SEP)).every(function (p, l) { return picked(K[l], p); });
          out.push('<td class="pc' + (dim ? " dim" : "") + '" data-r="' + rn + '" data-k="' + cn + '"' + (v != null ? ' style="background:' + shade(t) + (t > 0.6 ? ";color:" + wordsOn(PALETTE[0]) : "") + '"' : "") + ">" + esc(v == null ? "" : fmtNum(v, s.format)) + "</td>");
        });
        if (totals && K.length) out.push('<td class="ptot">' + esc(fmtNum(result(rowT[r], agg), s.format)) + "</td>");
        return out.join("") + "</tr>";
      });
      if (totals && R.length) {
        var tr = ['<tr class="ptotr"><th class="prh" colspan="' + R.length + '">Total</th>'];
        cols.forEach(function (c) { tr.push('<td class="ptot">' + esc(K.length ? fmtNum(result(colT[c], agg), s.format) : fmtNum(result(grand, agg), s.format)) + "</td>"); });
        if (K.length) tr.push('<td class="ptot">' + esc(fmtNum(result(grand, agg), s.format)) + "</td>");
        bodyRows.push(tr.join("") + "</tr>");
      }
      body.innerHTML = '<div class="dtable dpivot"><table><thead>' + h.join("") + "</thead><tbody>" + bodyRows.join("") + "</tbody></table></div>";
      last = {head: R.concat(K.length ? cols.map(function (c) { return c.split(SEP).join(" / "); }) : [s.value ? agg + " of " + s.value : agg]).concat(totals && K.length ? ["Total"] : []),
              rows: rows.map(function (r) { return (r === "" ? [] : r.split(SEP)).concat(cols.map(function (c) { var a = cells[r + "\u0002" + c]; return a ? result(a, agg) : null; })).concat(totals && K.length ? [result(rowT[r], agg)] : []); })};
      body.querySelectorAll("td.pc").forEach(function (td) {
        td.addEventListener("click", function () {
          var r = rows[+td.getAttribute("data-r")], c = cols[+td.getAttribute("data-k")];
          var pairs = (r === "" ? [] : r.split(SEP)).map(function (v, l) { return [R[l], v]; }).concat((c === "" ? [] : c.split(SEP)).map(function (v, l) { return [K[l], v]; }));
          pickAll(pairs);
        });
      });
      body.querySelectorAll("th.prh[data-c]").forEach(function (th) { th.addEventListener("click", function () { if (T[th.getAttribute("data-c")] !== "time" && CLICK) toggleValue(th.getAttribute("data-c"), th.getAttribute("data-v")); }); });
    }

    // ---- Chart.js: line, bar, area, pie, scatter, bubble
    function useChart(type, data, options, keys) {
      if (!body.querySelector("canvas")) { body.innerHTML = ""; var wrap = el("div", "dcanvas"); wrap.appendChild(el("canvas")); body.appendChild(wrap); }
      var cv = body.querySelector("canvas"), my = drawId;
      return chartLib().then(function () {
        if (my !== drawId) return;
        var Chart = window.Chart;
        styleChartJs(Chart); Chart.defaults.color = getComputedStyle(document.body).color; Chart.defaults.borderColor = getComputedStyle(document.body).getPropertyValue("--border") || "#e2e8f0";
        var sig = JSON.stringify(spec(i));  // a changed tile setting redraws; a changed filter only swaps the data
        if (chart && chart.config.type === type && chart.__epoch === themeEpoch && chart.__sig === sig) { chart.data = data; chart.options.plugins.tooltip = options.plugins.tooltip || chart.options.plugins.tooltip;
          if (chart.tooltip) chart.tooltip.setActiveElements([], {x: 0, y: 0});  // a tooltip from before a filter click would show stale numbers
          chart.update("none"); }
        else { if (chart) chart.destroy(); chart = new Chart(cv, {type: type, data: data, options: options}); chart.__epoch = themeEpoch; chart.__sig = sig; }
        chart.__keys = keys;
      });
    }
    // The group value a dataset stands for (not the merged "other", empty values or the value2 line).
    function groupOf(ds) { return ds && !ds.yAxisID && !ds.__prev && ds.label !== "other" && ds.label !== "(empty)" ? String(ds.label) : null; }
    function drawChart(s, idx) {
      if (!s.x) return empty("Pick an X column in this tile's settings (⋯).");
      if (s.facet && s.kind !== "pie") return facets(s, idx);
      if (body.querySelector(".dfacets")) teardown();
      var r = series(s, idx), isTime = T[s.x] === "time" && !DERIVED[s.bucket || "day"], derived = T[s.x] === "time" && DERIVED[s.bucket || "day"], selected = T[s.x] === "time" ? [] : (S.f[s.x] || []);
      last = {head: [s.x].concat(r.series.map(function (x) { return x.name; })), rows: r.labels.map(function (l, n) { return [l].concat(r.series.map(function (x) { return x.values[n]; })); })};
      if (!r.labels.length) return empty("No rows match the filters.");
      var pie = s.kind === "pie";
      var dim = function (c, n) { return selected.length && selected.indexOf(String(r.keys[n])) < 0 ? c + "40" : c; };
      var data = {labels: r.labels, datasets: r.series.map(function (x, n) {
        var c = PALETTE[n % PALETTE.length];
        return {label: x.name, data: x.values, borderColor: pie ? "transparent" : c, tension: 0.25, pointRadius: r.labels.length > 60 ? 0 : 2,
                fill: s.kind === "area", spanGaps: true, stack: s.stacked ? "s" : undefined,
                backgroundColor: pie ? r.labels.map(function (_, k) { return dim(PALETTE[k % PALETTE.length], k); }) : (s.kind === "area" ? c + "55" : r.labels.map(function (_, k) { return dim(c, k); }))};
      })};
      if (s.value2 && !pie) {  // dual axis: a second measure, drawn as a line on a right-hand axis
        var s2 = {x: s.x, bucket: s.bucket, value: s.value2, agg: s.agg2 || "sum", limit: s.limit, sort: s.sort}, r2 = series(s2, idx), at = {};
        r2.keys.forEach(function (k, n) { at[k] = r2.series[0] ? r2.series[0].values[n] : null; });
        var c2 = PALETTE[(r.series.length) % PALETTE.length];
        data.datasets.push({label: (s.label2 || (s2.agg + " of " + s.value2)), data: r.keys.map(function (k) { return at[k] === undefined ? null : at[k]; }), type: "line", yAxisID: "y2",
                            borderColor: c2, backgroundColor: c2, pointRadius: r.labels.length > 60 ? 0 : 2, tension: 0.25, spanGaps: true, order: -1});
        last.head.push(s.label2 || s.value2); last.rows.forEach(function (row, n) { row.push(at[r.keys[n]]); });
      }
      var cmp = !pie && !s.horizontal && isTime && s.x === C.time_column && (!s.group || s.stacked) ? compareOf(s, true) : null;
      if (cmp) {  // the earlier period, moved forward onto this one's time axis, as a dashed line (the total when split)
        var rp = series(Object.assign({}, s, {group: null}), tileRows(s, cmp.prev), cmp.fwd), pat = {};
        rp.keys.forEach(function (k, n) { pat[k] = rp.series[0] ? rp.series[0].values[n] : null; });
        data.datasets.push({label: cmp.what, data: r.keys.map(function (k) { return pat[k] === undefined ? null : pat[k]; }), type: "line", stack: "__prev", __prev: true,
                            borderColor: "#9ca3af", backgroundColor: "#9ca3af", borderDash: [5, 4], borderWidth: 1.5, pointRadius: 0, tension: 0.25, spanGaps: true, fill: false, order: -2});
        last.head.push(cmp.what); last.rows.forEach(function (row, n) { row.push(pat[r.keys[n]]); });
      }
      var scales = pie ? {} : {x: {stacked: !!s.stacked, ticks: {maxRotation: isTime ? 0 : 45, autoSkip: isTime || r.labels.length > 30}}, y: {stacked: !!s.stacked, beginAtZero: true, ticks: {callback: function (v) { return fmtNum(v, s.format); }}}};
      if (s.value2 && !pie) scales.y2 = {position: "right", beginAtZero: true, grid: {drawOnChartArea: false}, ticks: {callback: function (v) { return fmtNum(v, s.format2); }}};
      if (s.horizontal && s.kind === "bar") { scales = {y: scales.x, x: scales.y}; scales.y.ticks = {autoSkip: r.labels.length > 40}; }
      useChart(pie ? (s.donut ? "doughnut" : "pie") : s.kind === "area" ? "line" : s.kind, data, {responsive: true, maintainAspectRatio: false, animation: false, indexAxis: s.horizontal && s.kind === "bar" ? "y" : "x",
        interaction: pie ? {mode: "nearest", intersect: true} : {mode: s.horizontal ? "nearest" : "index", intersect: false, axis: s.horizontal ? "y" : "x"},  // hover anywhere in a column
        plugins: {legend: {display: pie || data.datasets.length > 1, position: "bottom", labels: {boxWidth: 12},
          onClick: function (e, item, legend) {  // with a group, a legend entry filters to it (like clicking its bars); else show/hide
            var cur = spec(i), ds = legend.chart.data.datasets[item.datasetIndex], g = !pie && cur.group && ds && groupOf(ds);
            if (g && CLICK) toggleValue(cur.group, g);
            else window.Chart.defaults.plugins.legend.onClick.call(this, e, item, legend);
          }}, tooltip: {}},
        scales: scales,
        onClick: function (evt, els) {
          var cur = spec(i); if (!CLICK || !chart) return;
          if (cur.group && !pie) {  // a stacked / grouped bar segment (or a line's point) filters to its group, e.g. status FAILURE
            var hit = chart.getElementsAtEventForMode(evt, "nearest", {intersect: true}, false), g = hit.length && groupOf(chart.data.datasets[hit[0].datasetIndex]);
            if (g) return toggleValue(cur.group, g);
          }
          if (!els.length || !cur.x) return;
          var k = chart.__keys[els[0].index];
          if (T[cur.x] === "time") {  // a time bucket narrows the date range to it
            var b = cur.bucket || "day";
            var narrow = cur.x !== C.time_column || DERIVED[b] ? null : function () {
              S.from = new Date(k).toISOString().slice(0, 10); S.to = new Date(nextT(k, b) - 86400000).toISOString().slice(0, 10);
              if (b === "hour" || MINUTES[b]) S.to = S.from;
              refresh();
            };
            if (C.drill && clickTile >= 0) return drillMenu(clickTile, [[cur.x, chart.data.labels[els[0].index], b, DERIVED[b] ? null : k]], narrow);
            if (narrow && C.cross_filter !== false) narrow();
          } else toggleValue(cur.x, String(k));
        },
        onHover: function (evt, els) { evt.native.target.style.cursor = els.length && CLICK && !derived ? "pointer" : "default"; }}, r.keys);
    }
    // small multiples: one mini chart per value of facet (12 at most), sharing the x categories and the y scale
    function facets(s, idx) {
      teardown();
      var cnt = {}; idx.forEach(function (n) { var k = key(cell(n, s.facet)); cnt[k] = (cnt[k] || 0) + 1; });
      var vals = Object.keys(cnt).sort(function (a, b) { return cnt[b] - cnt[a]; }).slice(0, 12);
      if (!vals.length) return empty("No rows match the filters.");
      var all = series(s, idx), at = {}; all.keys.forEach(function (k, n) { at[k] = n; });
      var per = vals.map(function (v) { var r = series(s, idx.filter(function (n) { return key(cell(n, s.facet)) === v; })), out = r.series.map(function (x) { var a = all.keys.map(function () { return null; }); r.keys.forEach(function (k, n) { if (at[k] !== undefined) a[at[k]] = x.values[n]; }); return {name: x.name, values: a}; }); return out; });
      var ymax = 0; per.forEach(function (ss) { all.keys.forEach(function (_, j) { var t = 0; ss.forEach(function (x) { var v = x.values[j] || 0; if (s.stacked) t += v; else t = Math.max(t, v); }); ymax = Math.max(ymax, t); }); });
      var names = all.series.map(function (x) { return x.name; });
      last = {head: [s.facet, s.x].concat(names), rows: [].concat.apply([], vals.map(function (v, f) { return all.labels.map(function (l, j) { return [v, l].concat(names.map(function (nm) { var x = per[f].filter(function (y) { return y.name === nm; })[0]; return x ? x.values[j] : null; })); }); }))};
      var wrap = el("div", "dfacets"); body.appendChild(wrap);
      var sel = S.f[s.facet] || [];
      chartLib().then(function () {
        styleChartJs(window.Chart);
        vals.forEach(function (v, f) {
          var cellBox = el("div", "dfacet" + (sel.length && sel.indexOf(v) < 0 ? " dim" : "")), h = el("div", "dfh", v + " (" + cnt[v].toLocaleString() + ")"), cw = el("div", "dfc"), cv = el("canvas");
          cw.appendChild(cv); cellBox.appendChild(h); cellBox.appendChild(cw); wrap.appendChild(cellBox);
          h.addEventListener("click", function () { if (CLICK && T[s.facet] !== "time") toggleValue(s.facet, v); });
          minis.push(new window.Chart(cv, {type: s.kind === "area" ? "line" : s.kind, data: {labels: all.labels, datasets: names.map(function (nm, n) {
              var x = per[f].filter(function (y) { return y.name === nm; })[0], c = PALETTE[n % PALETTE.length];
              return {label: nm, data: x ? x.values : [], borderColor: c, backgroundColor: s.kind === "area" ? c + "55" : c, fill: s.kind === "area", pointRadius: 0, borderWidth: s.kind === "bar" ? 0 : 1.5, tension: 0.25, spanGaps: true, stack: s.stacked ? "s" : undefined};
            })},
            options: {responsive: true, maintainAspectRatio: false, animation: false, interaction: {mode: "index", intersect: false}, plugins: {legend: {display: false}},
                      scales: {x: {stacked: !!s.stacked, ticks: {display: false}, grid: {display: false}}, y: {stacked: !!s.stacked, beginAtZero: true, max: ymax * 1.05 || undefined, ticks: {maxTicksLimit: 3, font: {size: 9}, callback: function (q) { return fmtNum(q, "compact"); }}}}}}));
        });
      });
    }
    function drawScatter(s, idx) {
      var bubble = s.kind === "bubble";
      if (!s.x || !s.y || (bubble && !s.size)) return empty("Pick X, Y" + (bubble ? " and Size" : "") + " in this tile's settings (⋯).");
      var xt = T[s.x] === "time", lim = Number(s.limit) || 5000, groups = {}, names = [], smax = 0, rows = [];
      for (var n = 0; n < idx.length && rows.length < lim; n++) {
        var r = idx[n], x = xt ? times[s.x][r] : Number(cell(r, s.x)), y = Number(cell(r, s.y)), z = bubble ? Number(cell(r, s.size)) : null;
        if (cell(r, s.x) == null || cell(r, s.y) == null || isNaN(x) || isNaN(y) || (bubble && (cell(r, s.size) == null || isNaN(z)))) continue;
        var g = s.group ? key(cell(r, s.group)) : s.y;
        if (!groups[g]) { groups[g] = []; names.push(g); }
        groups[g].push({x: x, y: y, z: z}); if (bubble && Math.abs(z) > smax) smax = Math.abs(z);
        rows.push([xt ? new Date(x).toISOString() : x, y].concat(bubble ? [z] : []).concat(s.group ? [g] : []));
      }
      last = {head: [s.x, s.y].concat(bubble ? [s.size] : []).concat(s.group ? [s.group] : []), rows: rows};
      if (!rows.length) return empty("No rows with numbers in " + s.x + " and " + s.y + ".");
      names.sort(function (a, b) { return groups[b].length - groups[a].length; });
      if (names.length > 12) { groups.other = []; names.slice(11).forEach(function (g) { groups.other = groups.other.concat(groups[g]); }); names = names.slice(0, 11).concat(["other"]); }
      var selected = s.group ? (S.f[s.group] || []) : [];
      var data = {datasets: names.map(function (g, n) {
        var c = PALETTE[n % PALETTE.length], off = selected.length && selected.indexOf(g) < 0;
        return {label: g, data: groups[g].map(function (p) { return bubble ? {x: p.x, y: p.y, r: 3 + 17 * Math.sqrt(Math.abs(p.z) / (smax || 1)), z: p.z} : {x: p.x, y: p.y}; }),
                backgroundColor: c + (off ? "1a" : bubble ? "88" : "bb"), borderColor: c + (off ? "33" : ""), pointRadius: bubble ? undefined : (rows.length > 2000 ? 2 : 3)};
      })};
      var fx = function (v) { return xt ? new Date(v).toISOString().slice(0, 10) : fmtNum(v); };
      useChart(bubble ? "bubble" : "scatter", data, {responsive: true, maintainAspectRatio: false, animation: false,
        interaction: {mode: "nearest", intersect: true},
        plugins: {legend: {display: names.length > 1, position: "bottom", labels: {boxWidth: 12}},
                  tooltip: {callbacks: {label: function (c) { var p = c.raw; return (names.length > 1 ? c.dataset.label + ": " : "") + s.x + " " + fx(p.x) + ", " + s.y + " " + fmtNum(p.y, s.format) + (bubble ? ", " + s.size + " " + fmtNum(p.z) : ""); }}}},
        scales: {x: {type: "linear", title: {display: true, text: s.x}, ticks: {callback: fx}}, y: {title: {display: true, text: s.y}, ticks: {callback: function (v) { return fmtNum(v, s.format); }}}},
        onClick: function (evt, els) { var cur = spec(i); if (els.length && cur.group && CLICK && chart) toggleValue(cur.group, chart.data.datasets[els[0].datasetIndex].label); },
        onHover: function (evt, els) { evt.native.target.style.cursor = els.length && s.group && CLICK ? "pointer" : "default"; }}, null);
    }

    // ---- ECharts: heatmap, sankey, network graph, chord, tree, treemap, sunburst
    function echart(option, onClick) {
      var my = drawId;
      ecLib().then(function () {
        if (my !== drawId) return;
        if (ec && ecEpoch !== themeEpoch) { ec.dispose(); ec = null; }
        if (!ec) {
          body.innerHTML = ""; var d = el("div", "dec"); body.appendChild(d);
          ec = window.echarts.init(d, isDark() ? "dark" : null); ecEpoch = themeEpoch;
          if (window.ResizeObserver) new ResizeObserver(function () { if (ec && d.clientWidth > 0 && d.clientHeight > 0) ec.resize(); }).observe(d);  // not while on a hidden tab
        }
        option.backgroundColor = "transparent"; option.color = PALETTE; option.animation = false;
        option.textStyle = {fontFamily: getComputedStyle(document.body).fontFamily};
        option.tooltip = styleEchartsTip(option.tooltip || {trigger: "item"});
        ec.setOption(option, true);
        ec.off("click"); if (onClick) ec.on("click", onClick);
      });
    }
    var tipFmt = function (s) { return function (v) { return fmtNum(v, s.format); }; };
    function heatmap(s, idx) {
      if (!s.x || !s.y) return empty("Pick X and Y in this tile's settings (⋯).");
      var agg = aggOf(s), cells = {}, xt = {}, yt = {}, xo = [];
      idx.forEach(function (n) {
        var xk = axisKey(n, s.x, s.bucket), yk = axisKey(n, s.y, s.y_bucket); if (xk == null || yk == null) return;
        if (!xt[xk]) xo.push(xk);
        var v = measureOf(s, n, s.x);
        add(cells[xk + "\u0001" + yk] = cells[xk + "\u0001" + yk] || acc(), v, agg);
        add(xt[xk] = xt[xk] || acc(), v, agg); add(yt[yk] = yt[yk] || acc(), v, agg);
      });
      var tot = function (m) { var o = {}; for (var k in m) o[k] = result(m[k], agg) || 0; return o; };
      var lim = Number(s.limit) || 40;
      var xs = axisOrder(s.x, s.bucket, xo, tot(xt), s).slice(0, lim), ys = axisOrder(s.y, s.y_bucket, Object.keys(yt), tot(yt)).slice(0, lim);
      if (!xs.length) return empty("No rows match the filters.");
      if (T[s.y] !== "time" && T[s.y] !== "number") ys.reverse();  // biggest at the top
      var data = [], lo = Infinity, hi = -Infinity;
      ys.forEach(function (y, yi) { xs.forEach(function (x, xi) { var a = cells[x + "\u0001" + y]; if (!a) return; var v = result(a, agg); if (v == null) return; data.push([xi, yi, v]); lo = Math.min(lo, v); hi = Math.max(hi, v); }); });
      last = {head: [s.y + " \\ " + s.x].concat(xs), rows: ys.slice().reverse().map(function (y) { return [y].concat(xs.map(function (x) { var a = cells[x + "\u0001" + y]; return a ? result(a, agg) : null; })); })};
      var fx = S.f[s.x] || [], fy = S.f[s.y] || [];
      echart({
        tooltip: {position: "top", formatter: function (p) { return esc(s.y) + ": " + esc(ys[p.value[1]]) + "<br>" + esc(s.x) + ": " + esc(xs[p.value[0]]) + "<br><b>" + esc(fmtNum(p.value[2], s.format)) + "</b>"; }},
        grid: {left: 8, right: 12, top: 8, bottom: 52, containLabel: true},
        xAxis: {type: "category", data: xs, splitArea: {show: true}, axisLabel: {hideOverlap: true}},
        yAxis: {type: "category", data: ys, splitArea: {show: true}},
        visualMap: {min: lo === Infinity ? 0 : lo, max: hi === -Infinity ? 1 : hi, calculable: true, orient: "horizontal", left: "center", bottom: 0, itemHeight: 120, itemWidth: 10,
                    inRange: {color: RAMP}, formatter: tipFmt(s), textStyle: {fontSize: 11}},
        series: [{type: "heatmap", data: data.map(function (d) {
          var off = (fx.length && fx.indexOf(xs[d[0]]) < 0) || (fy.length && fy.indexOf(ys[d[1]]) < 0);
          return off ? {value: d, itemStyle: {opacity: 0.25}} : d;
        }), label: {show: xs.length * ys.length <= 120, formatter: function (p) { return fmtNum(p.value[2], s.format === "percent" ? "percent" : "compact"); }, fontSize: 10},
          emphasis: {itemStyle: {borderColor: "#111", borderWidth: 1}}}]
      }, function (p) { if (p.value) pickAll([[s.x, xs[p.value[0]]], [s.y, ys[p.value[1]]]]); });
    }
    function sankey(s, idx) {
      var p = pathOf(s), agg = aggOf(s);
      if (p.length < 2) return empty("Add two or more columns under Stages in this tile's settings (⋯).");
      var links = {}, SEP = "\u0002";
      idx.forEach(function (n) {
        var vals = p.map(function (c) { return axisKey(n, c, s.bucket); }), v = measureOf(s, n, p[0]);
        for (var l = 0; l < p.length - 1; l++) {
          if (vals[l] == null || vals[l + 1] == null) continue;
          var k = l + SEP + vals[l] + "\u0001" + (l + 1) + SEP + vals[l + 1];
          add(links[k] = links[k] || acc(), v, agg);
        }
      });
      var list = Object.keys(links).map(function (k) { var ab = k.split("\u0001"); return {source: ab[0], target: ab[1], value: result(links[k], agg)}; })
        .filter(function (l) { return l.value > 0; }).sort(function (a, b) { return b.value - a.value; }).slice(0, Number(s.limit) || 300);
      if (!list.length) return empty("No flows match the filters.");
      var nodes = {}; list.forEach(function (l) { nodes[l.source] = 1; nodes[l.target] = 1; });
      var name = function (id) { return id.split(SEP)[1]; }, level = function (id) { return Number(id.split(SEP)[0]); };
      last = {head: ["from_column", "from", "to_column", "to", s.value ? agg + " of " + s.value : agg],
              rows: list.map(function (l) { return [p[level(l.source)], name(l.source), p[level(l.target)], name(l.target), l.value]; })};
      echart({
        tooltip: {trigger: "item", formatter: function (q) { return q.dataType === "edge" ? esc(name(q.data.source)) + " → " + esc(name(q.data.target)) + ": <b>" + esc(fmtNum(q.data.value, s.format)) + "</b>" : esc(p[level(q.name)]) + ": " + esc(name(q.name)) + " <b>" + esc(fmtNum(q.value, s.format)) + "</b>"; }},
        series: [{type: "sankey", left: 8, right: 90, top: 8, bottom: 8, nodeGap: 8, emphasis: {focus: "adjacency"}, draggable: true,
          data: Object.keys(nodes).map(function (id) { return {name: id, depth: level(id), itemStyle: picked(p[level(id)], name(id)) ? undefined : {opacity: 0.25}}; }),
          links: list, lineStyle: {color: "gradient", opacity: 0.35}, label: {formatter: function (q) { return name(q.name); }, fontSize: 11}}]
      }, function (q) {
        if (q.dataType === "edge") pickAll([[p[level(q.data.source)], name(q.data.source)], [p[level(q.data.target)], name(q.data.target)]]);
        else if (CLICK && T[p[level(q.name)]] !== "time") toggleValue(p[level(q.name)], name(q.name));
      });
    }
    function network(s, idx) {
      if (!s.source || !s.target) return empty("Pick Source and Target columns in this tile's settings (⋯).");
      var agg = aggOf(s), edges = {}, chord = s.kind === "chord";
      idx.forEach(function (n) {
        var a = key(cell(n, s.source)), b = key(cell(n, s.target)); if (a === b && chord) return;
        add(edges[a + "\u0001" + b] = edges[a + "\u0001" + b] || acc(), measureOf(s, n, s.source), agg);
      });
      var list = Object.keys(edges).map(function (k) { var ab = k.split("\u0001"); return {source: ab[0], target: ab[1], value: result(edges[k], agg)}; })
        .filter(function (e) { return e.value > 0; }).sort(function (a, b) { return b.value - a.value; }).slice(0, Number(s.limit) || (chord ? 150 : 400));
      if (!list.length) return empty("No connections match the filters.");
      var w = {}, asSrc = {}, wmax = 0, emax = list[0].value;
      list.forEach(function (e) { w[e.source] = (w[e.source] || 0) + e.value; w[e.target] = (w[e.target] || 0) + e.value; asSrc[e.source] = 1; });
      for (var k in w) wmax = Math.max(wmax, w[k]);
      var names = Object.keys(w).sort(function (a, b) { return w[b] - w[a]; });
      var cat = function (nm) { return s.source === s.target ? 0 : asSrc[nm] ? 0 : 1; };
      var colOf = function (nm) { return asSrc[nm] ? s.source : s.target; };
      last = {head: [s.source, s.target, s.value ? agg + " of " + s.value : agg], rows: list.map(function (e) { return [e.source, e.target, e.value]; })};
      var dimmed = function (nm) { return !(picked(s.source, nm) || picked(s.target, nm)) || (S.f[s.source] && S.f[s.source].length && S.f[s.target] && S.f[s.target].length && !(picked(s.source, nm) && picked(s.target, nm))); };
      var nodeData = names.map(function (nm) {
        return {name: nm, value: w[nm], category: cat(nm), symbolSize: chord ? undefined : 8 + 30 * Math.sqrt(w[nm] / (wmax || 1)), itemStyle: dimmed(nm) ? {opacity: 0.25} : undefined};
      });
      var tip = {trigger: "item", formatter: function (q) { return q.dataType === "edge" ? esc(q.data.source) + " → " + esc(q.data.target) + ": <b>" + esc(fmtNum(q.data.value, s.format)) + "</b>" : esc(q.name) + ": <b>" + esc(fmtNum(q.value, s.format)) + "</b>"; }};
      var opt = chord ? {tooltip: tip, legend: {show: false},
          series: [{type: "chord", center: ["50%", "50%"], radius: ["68%", "76%"], padAngle: 2, clockwise: false, label: {show: true, fontSize: 11}, lineStyle: {color: "source", opacity: 0.45},
                    emphasis: {focus: "adjacency"}, data: nodeData.map(function (d) { return {name: d.name, itemStyle: d.itemStyle}; }), links: list}]}
        : {tooltip: tip, legend: s.source !== s.target ? {data: [s.source, s.target], bottom: 0} : {show: false},
          series: [{type: "graph", layout: "force", roam: true, draggable: true, data: nodeData, links: list.map(function (e) { return {source: e.source, target: e.target, value: e.value, lineStyle: {width: 1 + 5 * e.value / emax}}; }),
                    categories: [{name: s.source}, {name: s.target}], edgeSymbol: ["none", "arrow"], edgeSymbolSize: 6,
                    force: {repulsion: 160, edgeLength: [40, 140], gravity: 0.08}, label: {show: names.length <= 40, position: "right", fontSize: 11},
                    lineStyle: {opacity: 0.5, curveness: 0.12, color: "source"}, emphasis: {focus: "adjacency"}}]};
      echart(opt, function (q) {
        if (!CLICK) return;
        if (q.dataType === "edge") pickAll([[s.source, q.data.source], [s.target, q.data.target]]);
        else if (q.dataType === "node" || q.name) toggleValue(colOf(q.name), q.name);
      });
    }
    function hierarchy(s, idx) {
      var p = pathOf(s), agg = aggOf(s), kind = s.kind;
      if (!p.length) return empty("Add columns under Levels in this tile's settings (⋯).");
      var root = {children: {}, a: acc()};
      idx.forEach(function (n) {
        var v = measureOf(s, n, p[p.length - 1]), node = root; add(root.a, v, agg);
        for (var l = 0; l < p.length; l++) {
          var k = axisKey(n, p[l], s.bucket); if (k == null) break;
          node = node.children[k] || (node.children[k] = {name: k, children: {}, a: acc()});
          add(node.a, v, agg);
        }
      });
      var lim = Number(s.limit) || 50, rows = [];
      function out(nd, depth, vals) {
        var kids = Object.keys(nd.children).map(function (k) { return nd.children[k]; })
          .map(function (c) { c.v = result(c.a, agg) || 0; return c; }).filter(function (c) { return kind === "tree" || c.v > 0; })
          .sort(function (a, b) { return b.v - a.v; }).slice(0, lim);
        return kids.map(function (c) {
          var pv = vals.concat([c.name]), ok = pv.every(function (v, l) { return picked(p[l], v); });
          if (depth === p.length - 1) rows.push(pv.concat([c.v]));
          var o = {name: c.name, value: c.v, path: pv, itemStyle: ok ? undefined : {opacity: 0.3}};
          var ch = depth < p.length - 1 ? out(c, depth + 1, pv) : [];
          if (ch.length) o.children = ch;
          return o;
        });
      }
      var data = out(root, 0, []);
      last = {head: p.concat([s.value ? agg + " of " + s.value : agg]), rows: rows};
      if (!data.length) return empty("No rows match the filters.");
      var tip = {formatter: function (q) { var d = q.data || {}; return esc((d.path || [q.name]).join(" › ")) + ": <b>" + esc(fmtNum(q.value, s.format)) + "</b>"; }};
      var click = function (q) { var d = q.data; if (d && d.path) pickAll(d.path.map(function (v, l) { return [p[l], v]; })); };
      if (kind === "tree") {
        var top = {name: s.title || "all", value: result(root.a, agg), children: data};
        echart({tooltip: tip, series: [{type: "tree", data: [top], left: 60, right: 140, top: 10, bottom: 10, orient: "LR", initialTreeDepth: 2, expandAndCollapse: true, roam: true,
          symbolSize: 8, label: {position: "left", verticalAlign: "middle", align: "right", fontSize: 11, formatter: function (q) { return q.name + "  " + fmtNum(q.value, s.format === "percent" ? "percent" : "compact"); }},
          leaves: {label: {position: "right", align: "left"}}, lineStyle: {width: 1.2}}]});
        return;
      }
      if (kind === "treemap") echart({tooltip: tip, series: [{type: "treemap", data: data, nodeClick: false, roam: false, breadcrumb: {show: false}, left: 0, right: 0, top: 0, bottom: 0,
        leafDepth: p.length, upperLabel: {show: p.length > 1, height: 18, fontSize: 11}, label: {fontSize: 11},
        levels: [{itemStyle: {borderWidth: 2, gapWidth: 2}}, {colorSaturation: [0.35, 0.6], itemStyle: {gapWidth: 1, borderColorSaturation: 0.6}}]}]}, click);
      else echart({tooltip: tip, series: [{type: "sunburst", data: data, nodeClick: false, radius: [0, "94%"], sort: null, itemStyle: {borderWidth: 1, borderColor: isDark() ? "#111827" : "#fff"},
        label: {rotate: "radial", fontSize: 10, minAngle: 8}, emphasis: {focus: "ancestor"}}]}, click);
    }

    // ---- one category axis aggregated: [{k, v}] biggest first (or natural order), for rose / polar / radar / bullet
    function cats(s, idx, valueCol, agg) {
      var m = {}, b = s.bucket || "day", order = [];
      idx.forEach(function (n) { var k = s.x ? axisKey(n, s.x, b) : "all"; if (k == null) return; if (!m[k]) order.push(k); add(m[k] = m[k] || acc(), valueCol ? cell(n, valueCol) : (agg === "count_distinct" ? cell(n, s.x) : 1), agg); });
      var tot = {}; for (var k in m) tot[k] = result(m[k], agg) || 0;
      var keys = s.x ? axisOrder(s.x, b, order, tot, s) : order, topN = Number(s.top_n) || 0;
      if (topN && s.x && keys.length > topN) { var rest = keys.slice(topN), o = acc(), ol = otherLabel(rest.length); rest.forEach(function (k) { merge(o, m[k]); }); m[ol] = o; keys = keys.slice(0, topN).concat([ol]); }
      else keys = keys.slice(0, Number(s.limit) || 25);
      return keys.map(function (k) { return {k: k, v: result(m[k], agg)}; });
    }
    function rose(s, idx) {
      if (!s.x) return empty("Pick an X column in this tile's settings (⋯).");
      var agg = aggOf(s), r = cats(s, idx, s.value, agg), sel = S.f[s.x] || [];
      last = {head: [s.x, s.value ? agg + " of " + s.value : agg], rows: r.map(function (d) { return [d.k, d.v]; })};
      if (!r.length) return empty("No rows match the filters.");
      echart({tooltip: {trigger: "item", formatter: function (q) { return esc(q.name) + ": <b>" + esc(fmtNum(q.value, s.format)) + "</b> (" + q.percent + "%)"; }},
        legend: {bottom: 0, type: "scroll"},
        series: [{type: "pie", roseType: "area", radius: ["12%", "78%"], center: ["50%", "46%"], itemStyle: {borderRadius: 4},
          label: {fontSize: 11}, data: r.map(function (d) { return {name: d.k, value: d.v, itemStyle: sel.length && sel.indexOf(d.k) < 0 ? {opacity: 0.3} : undefined}; })}]},
        function (q) { if (CLICK && T[s.x] !== "time") toggleValue(s.x, q.name); });
    }
    function polarBar(s, idx) {
      if (!s.x) return empty("Pick an X column in this tile's settings (⋯).");
      var agg = aggOf(s), r = cats(s, idx, s.value, agg), sel = S.f[s.x] || [];
      last = {head: [s.x, s.value ? agg + " of " + s.value : agg], rows: r.map(function (d) { return [d.k, d.v]; })};
      if (!r.length) return empty("No rows match the filters.");
      echart({tooltip: {formatter: function (q) { return esc(q.name) + ": <b>" + esc(fmtNum(q.value, s.format)) + "</b>"; }},
        polar: {radius: ["12%", "78%"]}, angleAxis: {type: "category", data: r.map(function (d) { return d.k; }), startAngle: 90, axisLabel: {fontSize: 10, interval: 0}},
        radiusAxis: {axisLabel: {formatter: tipFmt(s), fontSize: 9}, splitLine: {lineStyle: {opacity: 0.25}}},
        series: [{type: "bar", coordinateSystem: "polar", barWidth: "80%",
          data: r.map(function (d, n) { return {value: d.v, name: d.k, itemStyle: {color: PALETTE[n % PALETTE.length], opacity: sel.length && sel.indexOf(d.k) < 0 ? 0.3 : 1}}; })}]},
        function (q) { if (CLICK && T[s.x] !== "time") toggleValue(s.x, q.name); });
    }
    function radar(s, idx) {
      var agg = aggOf(s), axes = listOf(s.columns), byCol = axes.length > 0;
      if (!byCol && !s.x) return empty("Pick X (the spokes), or list numeric columns as the spokes, in this tile's settings (⋯).");
      var groups = {}, names = [];
      idx.forEach(function (n) {
        var g = s.group ? key(cell(n, s.group)) : (s.value || "all"); if (!groups[g]) { groups[g] = {}; names.push(g); }
        if (byCol) axes.forEach(function (c) { add(groups[g][c] = groups[g][c] || acc(), cell(n, c), agg === "count" ? "avg" : agg); });
        else { var k = axisKey(n, s.x, s.bucket); if (k != null) add(groups[g][k] = groups[g][k] || acc(), measureOf(s, n, s.x), agg); }
      });
      if (!byCol) { var tot = {}; names.forEach(function (g) { for (var k in groups[g]) tot[k] = (tot[k] || 0) + (result(groups[g][k], agg) || 0); }); axes = axisOrder(s.x, s.bucket, Object.keys(tot), tot).slice(0, Number(s.limit) || 12); }
      names.sort(function (a, b) { return Object.keys(groups[b]).length - Object.keys(groups[a]).length; }); names = names.slice(0, 8);
      var a2 = byCol && agg === "count" ? "avg" : agg;
      var vals = names.map(function (g) { return axes.map(function (c) { return result(groups[g][c], a2) || 0; }); });
      if (!axes.length || !names.length) return empty("No rows match the filters.");
      var mx = axes.map(function (_, j) { return Math.max.apply(null, vals.map(function (v) { return v[j]; })) * 1.1 || 1; });
      last = {head: [s.group || "series"].concat(axes), rows: names.map(function (g, n) { return [g].concat(vals[n]); })};
      echart({tooltip: {trigger: "item"}, legend: {bottom: 0, type: "scroll", show: names.length > 1},
        radar: {indicator: axes.map(function (c, j) { return {name: c, max: mx[j]}; }), radius: "64%", center: ["50%", "48%"], axisName: {fontSize: 11}},
        series: [{type: "radar", areaStyle: {opacity: 0.15}, symbolSize: 4,
          data: names.map(function (g, n) { return {name: g, value: vals[n], lineStyle: {opacity: s.group && (S.f[s.group] || []).length && S.f[s.group].indexOf(g) < 0 ? 0.25 : 1}}; })}]},
        function (q) { if (s.group && CLICK) toggleValue(s.group, q.name); });
    }
    function gauge(s, idx) {
      if (s.group) return multiGauge(s, idx);
      var agg = aggOf(s), a = acc(); idx.forEach(function (n) { add(a, measureOf(s, n, s.x), agg); });
      var v = result(a, agg), pct = s.format === "percent", lo = s.min != null ? Number(s.min) : 0;
      var bands = (s.bands || []).map(Number), hi = s.max != null ? Number(s.max) : pct ? 1 : Math.max(v || 0, bands[bands.length - 1] || 0) * 1.25 || 1;
      last = {head: [s.title || "value"], rows: [[v]]};
      var stops = bands.length ? bands.map(function (b, n) { return [(b - lo) / (hi - lo), ["#1f9d8b", "#d4a017", "#e2603f", "#c0392b"][n % 4]]; }).concat([[1, ["#1f9d8b", "#d4a017", "#e2603f", "#c0392b"][bands.length % 4]]]) : [[1, PALETTE[0]]];
      if (s.invert && bands.length) stops = stops.map(function (st, n) { return [st[0], stops[stops.length - 1 - n][1]]; });
      echart({series: [{type: "gauge", min: lo, max: hi, radius: "92%", center: ["50%", "60%"], startAngle: 200, endAngle: -20, progress: {show: !bands.length, width: 14},
        axisLine: {lineStyle: {width: 14, color: bands.length ? stops : [[1, "rgba(127,127,127,.18)"]]}}, pointer: {show: !!bands.length, width: 5},
        axisTick: {show: false}, splitLine: {length: 8, lineStyle: {width: 1}}, axisLabel: {distance: 18, fontSize: 10, formatter: tipFmt(s)},
        detail: {valueAnimation: false, offsetCenter: [0, "38%"], fontSize: 26, fontWeight: 800, formatter: tipFmt(s)}, data: [{value: v == null ? 0 : v}]}]});
    }
    // several values on one dial: concentric rings, one per group value
    function multiGauge(s, idx) {
      var r = cats({x: s.group, limit: s.limit || 5}, idx, s.value, aggOf(s)), pct = s.format === "percent";
      var hi = s.max != null ? Number(s.max) : pct ? 1 : Math.max.apply(null, r.map(function (d) { return d.v || 0; })) * 1.15 || 1, lo = s.min != null ? Number(s.min) : 0;
      last = {head: [s.group, s.title || "value"], rows: r.map(function (d) { return [d.k, d.v]; })};
      if (!r.length) return empty("No rows match the filters.");
      var step = 64 / Math.max(r.length, 1);
      echart({tooltip: {formatter: function (q) { return esc(q.name) + ": <b>" + esc(fmtNum(q.value, s.format)) + "</b>"; }}, legend: {bottom: 0, type: "scroll", data: r.map(function (d) { return d.k; })},
        series: r.map(function (d, n) { return {type: "gauge", name: d.k, min: lo, max: hi, startAngle: 90, endAngle: -270, center: ["50%", "46%"], radius: (88 - n * step) + "%",
          pointer: {show: false}, progress: {show: true, roundCap: true, width: Math.max(6, step * 0.9), itemStyle: {color: PALETTE[n % PALETTE.length]}},
          axisLine: {lineStyle: {width: Math.max(6, step * 0.9), color: [[1, "rgba(127,127,127,.14)"]]}}, splitLine: {show: false}, axisTick: {show: false}, axisLabel: {show: false},
          title: {show: false}, detail: {show: n === 0, offsetCenter: [0, 0], fontSize: 13, formatter: function () { return r.map(function (x) { return x.k + " " + fmtNum(x.v, s.format); }).slice(0, 3).join("\n"); }},
          data: [{name: d.k, value: d.v || 0}]}; })});
    }
    function bullet(s, idx) {
      var agg = aggOf(s), r = cats(s, idx, s.value, agg), goals = {}, bands = (s.bands || []).map(Number);
      var goalCol = s.goal_value != null && s.goal_value !== "" && col[s.goal_value] !== undefined ? s.goal_value : null;
      var goal = s.goal != null && s.goal !== "" ? Number(s.goal) : !goalCol && s.goal_value != null && s.goal_value !== "" && !isNaN(Number(s.goal_value)) ? Number(s.goal_value) : null;  // goal_value: 200 is a fixed goal
      if (goalCol) { var g = cats(s, idx, goalCol, s.agg2 || agg); g.forEach(function (d) { goals[d.k] = d.v; }); }
      r.forEach(function (d) { d.g = goalCol ? goals[d.k] : goal; });
      if (!r.length) return empty("No rows match the filters.");
      last = {head: [s.x || "", s.value ? agg + " of " + s.value : agg, "goal"], rows: r.map(function (d) { return [d.k, d.v, d.g]; })};
      var mx = Math.max.apply(null, r.map(function (d) { return Math.max(d.v || 0, d.g || 0); }).concat(bands)) * 1.08 || 1;
      var labels = r.map(function (d) { return d.k; }), edges = [0].concat(bands.filter(function (b) { return b < mx; })).concat([mx]);
      var grey = isDark() ? ["#374151", "#2b3442", "#202834", "#1a2029"] : ["#d6d9df", "#e3e6ea", "#eef0f3", "#f6f7f9"];
      var series = edges.slice(1).map(function (e, n) { return {type: "bar", stack: "bands", silent: true, barWidth: "70%", itemStyle: {color: grey[n % 4]}, data: labels.map(function () { return e - edges[n]; }), z: 1}; });
      series.push({type: "bar", barWidth: "28%", barGap: "-70%", z: 3, data: r.map(function (d) { var off = s.x && (S.f[s.x] || []).length && S.f[s.x].indexOf(d.k) < 0; return {value: d.v, itemStyle: {color: off ? PALETTE[0] + "55" : (d.g != null && d.v >= d.g) !== !!s.invert ? "#1f9d8b" : PALETTE[0]}}; }), name: "actual"});
      series.push({type: "scatter", z: 4, symbol: "rect", symbolSize: [3, 22], itemStyle: {color: isDark() ? "#f9fafb" : "#111827"}, data: r.map(function (d) { return d.g; }), name: "goal"});
      echart({grid: {left: 8, right: 24, top: 8, bottom: 8, containLabel: true}, tooltip: {trigger: "axis", axisPointer: {type: "shadow"},
          formatter: function (ps) { var d = r[ps[0].dataIndex]; return esc(d.k) + "<br>actual <b>" + esc(fmtNum(d.v, s.format)) + "</b>" + (d.g != null ? "<br>goal " + esc(fmtNum(d.g, s.format)) : ""); }},
        xAxis: {type: "value", max: mx, axisLabel: {formatter: tipFmt(s)}, splitLine: {show: false}}, yAxis: {type: "category", data: labels, inverse: true, axisTick: {show: false}},
        series: series}, function (q) { if (s.x && T[s.x] !== "time" && CLICK && q.seriesName === "actual") toggleValue(s.x, labels[q.dataIndex]); });
    }
    function spiral(s, idx) {
      var tc = s.x || C.time_column; if (!tc || T[tc] !== "time") return empty("A spiral needs a time column as X.");
      var cyc = s.cycle || "week", b = s.bucket && !DERIVED[s.bucket] ? s.bucket : cyc === "day" ? "hour" : "day";
      var r = series({x: tc, bucket: b, value: s.value, agg: s.agg}, idx); if (!r.keys.length) return empty("No rows match the filters.");
      var period = cyc === "day" ? 86400e3 : cyc === "year" ? 365.2425 * 86400e3 : 7 * 86400e3;
      var origin = cyc === "week" ? floorT(r.keys[0], "week") : cyc === "year" ? Date.UTC(new Date(r.keys[0]).getUTCFullYear(), 0, 1) : floorT(r.keys[0], "day");
      var vals = r.series[0] ? r.series[0].values : [], lo = Infinity, hi = -Infinity;
      var pts = r.keys.map(function (k, n) { var f = (k - origin) / period, v = vals[n] || 0; lo = Math.min(lo, v); hi = Math.max(hi, v); return [f + 1, (f % 1) * 360, v, r.labels[n]]; });  // polar points are [radius, angle]
      last = {head: [tc + " (" + b + ")", s.value ? aggOf(s) + " of " + s.value : aggOf(s)], rows: r.labels.map(function (l, n) { return [l, vals[n]]; })};
      var ticks = cyc === "day" ? HOURS.filter(function (_, h) { return h % 3 === 0; }) : cyc === "week" ? WD : MO;
      echart({tooltip: {formatter: function (q) { return esc(q.value[3]) + ": <b>" + esc(fmtNum(q.value[2], s.format)) + "</b>"; }},
        polar: {radius: ["6%", "80%"]}, angleAxis: {type: "value", min: 0, max: 360, interval: 360 / ticks.length, startAngle: 90, clockwise: true,
          axisLabel: {formatter: function (v) { return ticks[Math.round(v / (360 / ticks.length)) % ticks.length]; }, fontSize: 10}, splitLine: {show: true, lineStyle: {opacity: 0.3}}},
        radiusAxis: {type: "value", min: 0, axisLabel: {show: false}, splitLine: {lineStyle: {opacity: 0.2}}},
        visualMap: {show: true, dimension: 2, min: lo, max: hi, orient: "horizontal", left: "center", bottom: 0, itemHeight: 110, itemWidth: 10, calculable: true,
          inRange: {color: RAMP}, formatter: tipFmt(s), textStyle: {fontSize: 10}},
        series: [{type: "line", coordinateSystem: "polar", showSymbol: false, lineStyle: {width: 1, opacity: 0.35, color: "#888"}, data: pts, silent: true},
                 {type: "scatter", coordinateSystem: "polar", symbolSize: Math.max(3, Math.min(10, 1400 / pts.length)), data: pts}]});
    }
    var COMPASS = ["N", "NNE", "NE", "ENE", "E", "ESE", "SE", "SSE", "S", "SSW", "SW", "WSW", "W", "WNW", "NW", "NNW"];
    function windrose(s, idx) {
      if (!s.x) return empty("Pick the direction column (degrees or N/NE/...) as X in this tile's settings (⋯).");
      var agg = aggOf(s), bands = (s.bands || []).map(Number).sort(function (a, b) { return a - b; }), cells = {}, groups = {};
      var band = function (v) { if (!bands.length) return "all"; var x = Number(v); if (v == null || isNaN(x)) return null; for (var n = 0; n < bands.length; n++) if (x < bands[n]) return (n ? bands[n - 1] : 0) + "–" + bands[n]; return bands[bands.length - 1] + "+"; };
      var labelsInOrder = bands.length ? bands.map(function (b, n) { return (n ? bands[n - 1] : 0) + "–" + b; }).concat([bands[bands.length - 1] + "+"]) : ["all"];
      idx.forEach(function (n) {
        var d = cell(n, s.x), sec;
        if (typeof d === "number") sec = COMPASS[Math.round((((d % 360) + 360) % 360) / 22.5) % 16];
        else { sec = String(d == null ? "" : d).trim().toUpperCase(); if (COMPASS.indexOf(sec) < 0) return; }
        var g = s.group ? (T[s.group] === "number" && bands.length ? band(cell(n, s.group)) : key(cell(n, s.group))) : "all"; if (g == null) return;
        groups[g] = 1; add(cells[sec + "\u0001" + g] = cells[sec + "\u0001" + g] || acc(), measureOf(s, n, s.x), agg);
      });
      var gnames = s.group && T[s.group] === "number" && bands.length ? labelsInOrder.filter(function (g) { return groups[g]; }) : Object.keys(groups).sort();
      if (!gnames.length) return empty("No directions match the filters.");
      var pct = agg === "count" && s.format !== "number", total = 0;
      gnames.forEach(function (g) { COMPASS.forEach(function (c) { total += result(cells[c + "\u0001" + g], agg) || 0; }); });
      var val = function (c, g) { var v = result(cells[c + "\u0001" + g], agg) || 0; return pct ? v / (total || 1) : v; };
      last = {head: ["direction"].concat(gnames), rows: COMPASS.map(function (c) { return [c].concat(gnames.map(function (g) { return val(c, g); })); })};
      var f = pct ? function (v) { return fmtNum(v, "percent"); } : tipFmt(s);
      echart({tooltip: {trigger: "item", formatter: function (q) { return esc(q.name) + " · " + esc(q.seriesName) + ": <b>" + esc(f(q.value)) + "</b>"; }},
        legend: {bottom: 0, show: gnames.length > 1, type: "scroll"}, polar: {radius: ["4%", "76%"], center: ["50%", "47%"]},
        angleAxis: {type: "category", data: COMPASS, startAngle: 90 + 360 / 32, clockwise: true, axisLabel: {fontSize: 10}},
        radiusAxis: {axisLabel: {formatter: f, fontSize: 9}, splitLine: {lineStyle: {opacity: 0.3}}},
        series: gnames.map(function (g, n) { return {type: "bar", name: g, coordinateSystem: "polar", stack: "w", data: COMPASS.map(function (c) { return val(c, g); }), itemStyle: {color: PALETTE[n % PALETTE.length]}}; })});
    }
    // Venn: 2-3 sets, from true/false columns (sets) or from a set-name column (x) and an item id column (item)
    function venn(s, idx) {
      var names = [], members = [];
      var truthy = function (v) { return v === true || v === 1 || /^(true|yes|y|1)$/i.test(String(v == null ? "" : v)); };
      if (listOf(s.sets).length) {
        names = listOf(s.sets).slice(0, 3);
        idx.forEach(function (n) { members.push(names.map(function (c) { return truthy(cell(n, c)); })); });
      } else if (s.x && s.item) {
        var by = {}, cnt = {};
        idx.forEach(function (n) { var it = key(cell(n, s.item)), st = key(cell(n, s.x)); (by[it] = by[it] || {})[st] = 1; cnt[st] = (cnt[st] || 0) + 1; });
        names = Object.keys(cnt).sort(function (a, b) { return cnt[b] - cnt[a]; }).slice(0, 3);
        Object.keys(by).forEach(function (it) { members.push(names.map(function (st) { return !!by[it][st]; })); });
      } else return empty("List 2-3 true/false columns as sets, or pick a set column (X) and an item column, in this tile's settings (⋯).");
      if (names.length < 2) return empty("A Venn diagram needs at least two sets.");
      var region = {}, sizes = names.map(function () { return 0; });
      members.forEach(function (m) { var k = m.map(function (b) { return b ? 1 : 0; }).join(""); if (k.indexOf("1") < 0) return; region[k] = (region[k] || 0) + 1; m.forEach(function (b, j) { if (b) sizes[j]++; }); });
      var three = names.length === 3, W = 360, H = 240, R = 78;
      var cx = three ? [140, 220, 180] : [145, 215], cy = three ? [100, 100, 165] : [120, 120];
      var col = function (j) { return PALETTE[j]; }, txt = getComputedStyle(document.body).color;
      var svg = ['<svg viewBox="0 0 ' + W + " " + H + '" class="dvenn" role="img" aria-label="Venn diagram of ' + esc(names.join(", ")) + '">'];
      names.forEach(function (nm, j) { svg.push('<circle cx="' + cx[j] + '" cy="' + cy[j] + '" r="' + R + '" fill="' + col(j) + '" fill-opacity=".22" stroke="' + col(j) + '" stroke-width="1.5"/>'); });
      var lab = three ? {"100": [105, 80], "010": [255, 80], "001": [180, 205], "110": [180, 72], "101": [140, 150], "011": [220, 150], "111": [180, 122]}
                      : {"10": [110, 124], "01": [250, 124], "11": [180, 124]};
      Object.keys(lab).forEach(function (k) { svg.push('<text x="' + lab[k][0] + '" y="' + lab[k][1] + '" text-anchor="middle" font-size="15" font-weight="700" fill="' + txt + '">' + esc(fmtNum(region[k] || 0)) + "</text>"); });
      var nl = three ? [[60, 22, "start"], [300, 22, "end"], [180, 238, "middle"]] : [[70, 30, "start"], [290, 30, "end"]];
      names.forEach(function (nm, j) { svg.push('<text x="' + nl[j][0] + '" y="' + nl[j][1] + '" text-anchor="' + nl[j][2] + '" font-size="12" font-weight="600" fill="' + col(j) + '">' + esc(nm) + " (" + esc(fmtNum(sizes[j])) + ")</text>"); });
      svg.push("</svg>");
      body.innerHTML = '<div class="dvennwrap">' + svg.join("") + "</div>";
      last = {head: names.concat(["count"]), rows: Object.keys(region).sort().reverse().map(function (k) { return k.split("").map(function (b) { return b === "1" ? "yes" : "no"; }).concat([region[k]]); })};
    }
    function gantt(s, idx) {
      if (!s.x || !s.end || !s.y) return empty("Pick Start (X), End and the row label (Y) in this tile's settings (⋯).");
      var lim = Number(s.limit) || 200, rows = [], groups = {}, names = [];
      var tv = function (n, c) { return T[c] === "time" ? times[c][n] : Number(cell(n, c)); };
      var sorted = idx.filter(function (n) { return !isNaN(tv(n, s.x)) && !isNaN(tv(n, s.end)) && cell(n, s.x) != null && cell(n, s.end) != null; })
        .sort(function (a, b) { return tv(a, s.x) - tv(b, s.x); }).slice(0, lim);
      if (!sorted.length) return empty("No rows with both a start and an end.");
      var ylabels = []; sorted.forEach(function (n) { var y = key(cell(n, s.y)); if (ylabels.indexOf(y) < 0) ylabels.push(y); });
      sorted.forEach(function (n) {
        var g = s.group ? key(cell(n, s.group)) : "task"; if (!groups[g]) { groups[g] = []; names.push(g); }
        groups[g].push({x: [tv(n, s.x), tv(n, s.end)], y: key(cell(n, s.y))});
        rows.push([key(cell(n, s.y)), cell(n, s.x), cell(n, s.end)].concat(s.group ? [g] : []));
      });
      last = {head: [s.y, s.x, s.end].concat(s.group ? [s.group] : []), rows: rows};
      var xt = T[s.x] === "time", fx = function (v) { if (!xt) return fmtNum(v); var d = new Date(v).toISOString(); return d.slice(0, 10) + (d.slice(11, 16) !== "00:00" ? " " + d.slice(11, 16) : ""); };
      var sel = s.group ? (S.f[s.group] || []) : [];
      useChart("bar", {labels: ylabels, datasets: names.map(function (g, n) { return {label: g, data: groups[g], backgroundColor: PALETTE[n % PALETTE.length] + (sel.length && sel.indexOf(g) < 0 ? "40" : ""), borderRadius: 3, borderSkipped: false, barPercentage: 0.8, categoryPercentage: 0.9, grouped: false}; })},
        {indexAxis: "y", responsive: true, maintainAspectRatio: false, animation: false, interaction: {mode: "nearest", intersect: true},
         plugins: {legend: {display: names.length > 1, position: "bottom", labels: {boxWidth: 12}},
                   tooltip: {callbacks: {label: function (c) { var p = c.raw; return (names.length > 1 ? c.dataset.label + ": " : "") + fx(p.x[0]) + " → " + fx(p.x[1]) + (xt ? " (" + fmtNum((p.x[1] - p.x[0]) / 1000, "duration") + ")" : ""); }}}},
         scales: {x: {type: "linear", min: Math.min.apply(null, sorted.map(function (n) { return tv(n, s.x); })), ticks: {callback: fx, maxRotation: 0, autoSkip: true}},
                  y: {type: "category", ticks: {autoSkip: ylabels.length > 40}}},
         onClick: function (evt, els) { if (els.length && s.group && CLICK && chart) toggleValue(s.group, chart.data.datasets[els[0].datasetIndex].label); }}, null);
    }
    function quantile(sorted, q) { if (!sorted.length) return null; var p = (sorted.length - 1) * q, lo = Math.floor(p), hi = Math.ceil(p); return sorted[lo] + (sorted[hi] - sorted[lo]) * (p - lo); }
    // Fan: per time bucket, the median with 25-75% and 10-90% bands of value (or given lower/upper columns around value)
    function fan(s, idx) {
      if (!s.x || T[s.x] !== "time" || !s.value) return empty("A fan chart needs a time X and a numeric value.");
      var b = s.bucket && !DERIVED[s.bucket] ? s.bucket : "day", by = {}, lohi = s.lower && s.upper;
      idx.forEach(function (n) {
        var t = times[s.x][n], v = Number(cell(n, s.value)); if (isNaN(t) || cell(n, s.value) == null || isNaN(v)) return;
        var k = floorT(t, b), e = by[k] = by[k] || {v: [], lo: [], hi: []};
        e.v.push(v); if (lohi) { e.lo.push(Number(cell(n, s.lower))); e.hi.push(Number(cell(n, s.upper))); }
      });
      var keys = Object.keys(by).map(Number).sort(function (a, c) { return a - c; });
      if (!keys.length) return empty("No rows match the filters.");
      var labels = keys.map(function (k) { return fmtT(k, b); }), mean = function (a) { var t = 0, c = 0; a.forEach(function (x) { if (!isNaN(x)) { t += x; c++; } }); return c ? t / c : null; };
      var ds, head;
      if (lohi) {
        var mid = keys.map(function (k) { return mean(by[k].v); }), lo = keys.map(function (k) { return mean(by[k].lo); }), hi = keys.map(function (k) { return mean(by[k].hi); });
        ds = [{label: s.lower, data: lo, borderWidth: 0, pointRadius: 0, fill: false}, {label: s.lower + "–" + s.upper, data: hi, borderWidth: 0, pointRadius: 0, fill: "-1", backgroundColor: PALETTE[0] + "33"},
              {label: s.value, data: mid, borderColor: PALETTE[0], pointRadius: 0, borderWidth: 2, fill: false}];
        head = [s.x, s.lower, s.value, s.upper]; last = {head: head, rows: labels.map(function (l, n) { return [l, lo[n], mid[n], hi[n]]; })};
      } else {
        var q = keys.map(function (k) { var a = by[k].v.slice().sort(function (x, y) { return x - y; }); return [0.1, 0.25, 0.5, 0.75, 0.9].map(function (p) { return quantile(a, p); }); });
        var line = function (j) { return q.map(function (r) { return r[j]; }); };
        ds = [{label: "p10", data: line(0), borderWidth: 0, pointRadius: 0, fill: false}, {label: "p10–p90", data: line(4), borderWidth: 0, pointRadius: 0, fill: "-1", backgroundColor: PALETTE[0] + "22"},
              {label: "p25", data: line(1), borderWidth: 0, pointRadius: 0, fill: false}, {label: "p25–p75", data: line(3), borderWidth: 0, pointRadius: 0, fill: "-1", backgroundColor: PALETTE[0] + "44"},
              {label: "median", data: line(2), borderColor: PALETTE[0], borderWidth: 2, pointRadius: 0, fill: false}];
        last = {head: [s.x, "p10", "p25", "median", "p75", "p90"], rows: labels.map(function (l, n) { return [l].concat(q[n]); })};
      }
      ds.forEach(function (d) { d.tension = 0.3; d.spanGaps = true; if (!d.borderColor) d.borderColor = "transparent"; });
      useChart("line", {labels: labels, datasets: ds}, {responsive: true, maintainAspectRatio: false, animation: false, interaction: {mode: "index", intersect: false},
        plugins: {legend: {display: true, position: "bottom", labels: {boxWidth: 12, filter: function (it) { return it.text.indexOf("–") >= 0 || it.text === "median" || it.text === s.value; }}},
                  tooltip: {callbacks: {label: function (c) { return c.dataset.label.replace(/–.*/, "") === c.dataset.label ? c.dataset.label + ": " + fmtNum(c.raw, s.format) : c.dataset.label.split("–")[1] + ": " + fmtNum(c.raw, s.format); }}}},
        scales: {x: {ticks: {maxRotation: 0, autoSkip: true}}, y: {ticks: {callback: function (v) { return fmtNum(v, s.format); }}}}}, null);
    }

    // ---- distributions: histogram, box plot, violin, density
    function numsBy(s, idx, c) {  // {group: [numbers]} for column c
      var out = {}, names = [];
      idx.forEach(function (n) { var v = Number(cell(n, c)); if (cell(n, c) == null || isNaN(v)) return; var g = s.group ? key(cell(n, s.group)) : (s.x && s.kind !== "histogram" && s.kind !== "density" ? key(cell(n, s.x)) : c); if (!out[g]) { out[g] = []; names.push(g); } out[g].push(v); });
      names.sort(function (a, b) { return out[b].length - out[a].length; });
      return {groups: out, names: names.slice(0, Number(s.limit) || 12)};
    }
    function niceStep(span, n) { var raw = span / n, p = Math.pow(10, Math.floor(Math.log10(raw))), m = raw / p; return (m < 1.5 ? 1 : m < 3 ? 2 : m < 7 ? 5 : 10) * p; }
    function histogram(s, idx) {
      var c = s.value || s.x; if (!c || T[c] !== "number") return empty("Pick a numeric Value in this tile's settings (⋯).");
      var g = numsBy(s, idx, c), all = []; g.names.forEach(function (k) { all = all.concat(g.groups[k]); });
      if (!all.length) return empty("No numbers match the filters.");
      all.sort(function (a, b) { return a - b; });
      var lo = s.min != null ? Number(s.min) : all[0], hi = s.max != null ? Number(s.max) : all[all.length - 1];
      var step = s.bin_width ? Number(s.bin_width) : niceStep((hi - lo) || 1, Number(s.bins) || Math.min(40, Math.max(8, Math.ceil(Math.log2(all.length) + 1) * 2)));
      var start = Math.floor(lo / step) * step, nb = Math.max(1, Math.ceil((hi - start) / step + 1e-9)); if (start + nb * step <= hi) nb++;
      nb = Math.min(nb, 200);
      var edges = []; for (var b = 0; b <= nb; b++) edges.push(+(start + b * step).toPrecision(12));
      var counts = g.names.map(function (k) { var a = edges.slice(1).map(function () { return 0; }); g.groups[k].forEach(function (v) { if (v < lo || v > hi) return; var j = Math.min(nb - 1, Math.floor((v - start) / step)); a[j]++; }); return a; });
      var labels = edges.slice(1).map(function (e, j) { return fmtNum(edges[j], s.format) + "–" + fmtNum(e, s.format); });
      last = {head: ["from", "to"].concat(g.names), rows: labels.map(function (_, j) { return [edges[j], edges[j + 1]].concat(counts.map(function (a) { return a[j]; })); })};
      var rng = S.r[c] || [null, null];
      useChart("bar", {labels: labels, datasets: g.names.map(function (k, n) { var col0 = PALETTE[n % PALETTE.length]; return {label: k, data: counts[n], backgroundColor: edges.slice(1).map(function (e, j) { return (rng[0] != null || rng[1] != null) && (edges[j] < (rng[0] == null ? -Infinity : rng[0]) || e > (rng[1] == null ? Infinity : rng[1]) + step / 2) ? col0 + "40" : col0 + (g.names.length > 1 ? "aa" : ""); }), barPercentage: 1, categoryPercentage: 1, borderWidth: 0, stack: "h"}; })},
        {responsive: true, maintainAspectRatio: false, animation: false, interaction: {mode: "index", intersect: false},
         plugins: {legend: {display: g.names.length > 1, position: "bottom", labels: {boxWidth: 12}}, tooltip: {}},
         scales: {x: {stacked: true, ticks: {maxRotation: 0, autoSkip: true}}, y: {stacked: true, beginAtZero: true, title: {display: true, text: "rows"}}},
         onClick: function (evt, els) {  // a bin sets a range filter on the column
           if (!els.length || !CLICK) return; var j = els[0].index, cur = S.r[c];
           S.r[c] = cur && cur[0] === edges[j] && cur[1] === edges[j + 1] ? [null, null] : [edges[j], edges[j + 1]]; refresh();
         }}, null);
    }
    function kde(vals, grid) {
      var n = vals.length, mean = vals.reduce(function (a, b) { return a + b; }, 0) / n, sd = Math.sqrt(vals.reduce(function (a, b) { return a + (b - mean) * (b - mean); }, 0) / Math.max(1, n - 1)) || 1;
      var h = 1.06 * sd * Math.pow(n, -0.2), k = 1 / (n * h * Math.sqrt(2 * Math.PI));
      return grid.map(function (x) { var t = 0; for (var i = 0; i < n; i++) { var u = (x - vals[i]) / h; t += Math.exp(-0.5 * u * u); } return t * k; });
    }
    function sample(a, m) { if (a.length <= m) return a; var out = [], st = a.length / m; for (var i = 0; i < m; i++) out.push(a[Math.floor(i * st)]); return out; }
    function density(s, idx) {
      var c = s.value || s.x; if (!c || T[c] !== "number") return empty("Pick a numeric Value in this tile's settings (⋯).");
      var g = numsBy(s, idx, c), all = []; g.names.forEach(function (k) { all = all.concat(g.groups[k]); });
      if (all.length < 2) return empty("Not enough numbers for a density curve.");
      all.sort(function (a, b) { return a - b; });
      var lo = s.min != null ? Number(s.min) : quantile(all, 0.005), hi = s.max != null ? Number(s.max) : quantile(all, 0.995), grid = [];
      for (var j = 0; j <= 120; j++) grid.push(lo + (hi - lo) * j / 120);
      var curves = g.names.map(function (k) { return kde(sample(g.groups[k].slice().sort(function (a, b) { return a - b; }), 3000), grid); });
      last = {head: [c].concat(g.names), rows: grid.map(function (x, j) { return [x].concat(curves.map(function (cv) { return cv[j]; })); })};
      useChart("line", {labels: grid.map(function (x) { return fmtNum(x, s.format); }), datasets: g.names.map(function (k, n) { var col0 = PALETTE[n % PALETTE.length]; return {label: k, data: curves[n], borderColor: col0, backgroundColor: col0 + "30", fill: true, pointRadius: 0, tension: 0.3}; })},
        {responsive: true, maintainAspectRatio: false, animation: false, interaction: {mode: "index", intersect: false},
         plugins: {legend: {display: g.names.length > 1, position: "bottom", labels: {boxWidth: 12}}, tooltip: {callbacks: {label: function (q) { return q.dataset.label + ": " + q.raw.toPrecision(3); }}}},
         scales: {x: {ticks: {maxRotation: 0, autoSkip: true, maxTicksLimit: 8}}, y: {beginAtZero: true, ticks: {display: false}, title: {display: true, text: "density"}}}}, null);
    }
    function boxStats(a) { a = a.slice().sort(function (x, y) { return x - y; }); var q1 = quantile(a, 0.25), q3 = quantile(a, 0.75), iqr = q3 - q1, lo = q1 - 1.5 * iqr, hi = q3 + 1.5 * iqr;
      var inside = a.filter(function (v) { return v >= lo && v <= hi; }); return {box: [inside[0], q1, quantile(a, 0.5), q3, inside[inside.length - 1]], out: a.filter(function (v) { return v < lo || v > hi; }), n: a.length}; }
    function boxplot(s, idx) {
      var c = s.value; if (!c || T[c] !== "number") return empty("Pick a numeric Value (and optionally X to compare groups) in this tile's settings (⋯).");
      var g = numsBy(s, idx, c); if (!g.names.length) return empty("No numbers match the filters.");
      if (s.x && T[s.x] === "number") g.names.sort(function (a, b) { return Number(a) - Number(b); });
      var st = g.names.map(function (k) { return boxStats(g.groups[k]); }), violin = s.kind === "violin";
      last = {head: [s.x || s.group || "", "n", "min (whisker)", "q1", "median", "q3", "max (whisker)", "outliers"], rows: g.names.map(function (k, n) { return [k, st[n].n].concat(st[n].box).concat([st[n].out.length]); })};
      var sel = s.x ? (S.f[s.x] || []) : [];
      var series = [];
      if (violin) {
        var all = []; g.names.forEach(function (k) { all = all.concat(g.groups[k]); }); all.sort(function (a, b) { return a - b; });
        var lo = quantile(all, 0.005), hi = quantile(all, 0.995), grid = []; for (var j = 0; j <= 60; j++) grid.push(lo + (hi - lo) * j / 60);
        var dens = g.names.map(function (k) { return kde(sample(g.groups[k].slice().sort(function (a, b) { return a - b; }), 2000), grid); }), dmax = Math.max.apply(null, dens.map(function (d) { return Math.max.apply(null, d); }));
        series.push({type: "custom", silent: true, data: g.names.map(function (_, n) { return n; }), renderItem: function (params, api) {
          var n = api.value(0), w = api.size([1, 0])[0] * 0.42, d = dens[n], pts = [], back = [];
          grid.forEach(function (y, j) { var p = api.coord([n, y]), dx = w * d[j] / (dmax || 1); pts.push([p[0] - dx, p[1]]); back.unshift([p[0] + dx, p[1]]); });
          return {type: "polygon", shape: {points: pts.concat(back)}, style: {fill: PALETTE[n % PALETTE.length] + (sel.length && sel.indexOf(g.names[n]) < 0 ? "22" : "66"), stroke: PALETTE[n % PALETTE.length]}};
        }});
      }
      series.push({type: "boxplot", name: c, boxWidth: violin ? [4, 10] : [8, 60], data: st.map(function (x, n) { return {value: x.box, itemStyle: {color: violin ? "#fff" : PALETTE[0] + "33", borderColor: violin ? "#333" : PALETTE[0], opacity: sel.length && sel.indexOf(g.names[n]) < 0 ? 0.3 : 1}}; }),
        tooltip: {formatter: function (q) { var b = q.data.value || q.data, k = g.names[q.dataIndex]; return esc(k) + " (" + st[q.dataIndex].n + " rows)<br>max " + esc(fmtNum(b[b.length - 1], s.format)) + "<br>q3 " + esc(fmtNum(b[b.length - 2], s.format)) + "<br><b>median " + esc(fmtNum(b[b.length - 3], s.format)) + "</b><br>q1 " + esc(fmtNum(b[b.length - 4], s.format)) + "<br>min " + esc(fmtNum(b[b.length - 5], s.format)); }}});
      if (!violin) series.push({type: "scatter", name: "outliers", symbolSize: 4, itemStyle: {color: PALETTE[1], opacity: 0.6}, data: [].concat.apply([], st.map(function (x, n) { return sample(x.out, 200).map(function (v) { return [n, v]; }); }))});
      echart({tooltip: {trigger: "item"}, grid: {left: 8, right: 12, top: 12, bottom: 8, containLabel: true},
        xAxis: {type: "category", data: g.names, axisLabel: {interval: 0, rotate: g.names.length > 6 ? 30 : 0}}, yAxis: {type: "value", scale: true, axisLabel: {formatter: tipFmt(s)}, splitLine: {lineStyle: {opacity: 0.3}}},
        series: series}, function (q) { var k = g.names[q.dataIndex]; if (s.x && T[s.x] !== "time" && CLICK && k != null && q.seriesType === "boxplot") toggleValue(s.x, k); });
    }
    // ---- time: candlestick, stream graph
    function candlestick(s, idx) {
      var tc = s.x || C.time_column; if (!tc || T[tc] !== "time") return empty("A candlestick needs a time X.");
      var ohlc = s.open && s.high && s.low && s.close;
      if (!ohlc && !s.value) return empty("Pick a Value (or open/high/low/close columns) in this tile's settings (⋯).");
      var b = s.bucket && !DERIVED[s.bucket] ? s.bucket : "day", by = {};
      idx.forEach(function (n) {
        var t = times[tc][n]; if (isNaN(t)) return; var k = floorT(t, b);
        var o = ohlc ? Number(cell(n, s.open)) : Number(cell(n, s.value)), c = ohlc ? Number(cell(n, s.close)) : o, h = ohlc ? Number(cell(n, s.high)) : o, l = ohlc ? Number(cell(n, s.low)) : o;
        if ([o, c, h, l].some(function (x) { return isNaN(x); })) return;
        var e = by[k]; if (!e) e = by[k] = {ot: t, o: o, ct: t, c: c, h: h, l: l};
        if (t < e.ot) { e.ot = t; e.o = o; } if (t >= e.ct) { e.ct = t; e.c = c; } e.h = Math.max(e.h, h); e.l = Math.min(e.l, l);
      });
      var keys = Object.keys(by).map(Number).sort(function (a, c) { return a - c; }); if (!keys.length) return empty("No rows match the filters.");
      var labels = keys.map(function (k) { return fmtT(k, b); });
      last = {head: [tc, "open", "high", "low", "close"], rows: keys.map(function (k, n) { var e = by[k]; return [labels[n], e.o, e.h, e.l, e.c]; })};
      echart({tooltip: {trigger: "axis", axisPointer: {type: "cross"}}, grid: {left: 8, right: 12, top: 12, bottom: 40, containLabel: true},
        xAxis: {type: "category", data: labels, boundaryGap: true}, yAxis: {scale: true, axisLabel: {formatter: tipFmt(s)}, splitLine: {lineStyle: {opacity: 0.3}}},
        dataZoom: [{type: "inside"}, {type: "slider", height: 16, bottom: 6}],
        series: [{type: "candlestick", name: s.value || s.close, data: keys.map(function (k) { var e = by[k]; return [e.o, e.c, e.l, e.h]; }),
          itemStyle: {color: "#1f9d8b", color0: "#e2603f", borderColor: "#1f9d8b", borderColor0: "#e2603f"}}]});
    }
    function stream(s, idx) {
      var tc = s.x || C.time_column; if (!tc || T[tc] !== "time" || !s.group) return empty("A stream graph needs a time X and a Split by column.");
      var r = series({x: tc, bucket: s.bucket && !DERIVED[s.bucket] ? s.bucket : "day", group: s.group, value: s.value, agg: s.agg}, idx);
      if (!r.labels.length) return empty("No rows match the filters.");
      last = {head: [tc].concat(r.series.map(function (x) { return x.name; })), rows: r.labels.map(function (l, n) { return [l].concat(r.series.map(function (x) { return x.values[n]; })); })};
      var data = []; r.series.forEach(function (x) { r.labels.forEach(function (l, n) { data.push([l, x.values[n] || 0, x.name]); }); });
      echart({tooltip: {trigger: "axis", axisPointer: {type: "line"}}, legend: {bottom: 0, type: "scroll", data: r.series.map(function (x) { return x.name; })},
        singleAxis: {type: "time", top: 10, bottom: 50, axisLabel: {hideOverlap: true}}, series: [{type: "themeRiver", data: data, label: {show: false}, emphasis: {focus: "self"}}]},
        function (q) { if (q.data && CLICK) toggleValue(s.group, q.data[2]); });
    }
    // ---- parts of a whole: waterfall, funnel, waffle, marimekko
    function waterfall(s, idx) {
      if (!s.x) return empty("Pick an X column in this tile's settings (⋯).");
      var agg = aggOf(s), keep = Object.assign({}, s); if (!s.sort && T[s.x] === "text") keep.sort = "desc";
      var r = cats(keep, idx, s.value, agg); if (!r.length) return empty("No rows match the filters.");
      var base = [], up = [], down = [], run = 0;
      r.forEach(function (d) { var v = d.v || 0; if (v >= 0) { base.push(run); up.push(v); down.push(null); } else { base.push(run + v); up.push(null); down.push(-v); } run += v; });
      var labels = r.map(function (d) { return d.k; }).concat(["Total"]); base.push(0); up.push(run >= 0 ? run : null); down.push(run < 0 ? -run : null);
      last = {head: [s.x, "change", "running total"], rows: r.map(function (d, n) { var t = 0; for (var j = 0; j <= n; j++) t += r[j].v || 0; return [d.k, d.v, t]; }).concat([["Total", run, run]])};
      var sel = S.f[s.x] || [], tot = labels.length - 1;
      echart({tooltip: {trigger: "axis", axisPointer: {type: "shadow"}, formatter: function (ps) { var n = ps[0].dataIndex; return esc(labels[n]) + ": <b>" + esc(fmtNum(n === tot ? run : r[n].v, s.format)) + "</b>" + (n < tot ? "<br>running total " + esc(fmtNum(last.rows[n][2], s.format)) : ""); }},
        grid: {left: 8, right: 12, top: 12, bottom: 8, containLabel: true}, xAxis: {type: "category", data: labels, axisLabel: {interval: 0, rotate: labels.length > 8 ? 30 : 0}},
        yAxis: {type: "value", axisLabel: {formatter: tipFmt(s)}, splitLine: {lineStyle: {opacity: 0.3}}},
        series: [{type: "bar", stack: "w", silent: true, itemStyle: {color: "transparent"}, data: base},
                 {type: "bar", stack: "w", name: "increase", data: up.map(function (v, n) { return {value: v, itemStyle: {color: n === tot ? PALETTE[0] : "#1f9d8b", opacity: sel.length && n < tot && sel.indexOf(labels[n]) < 0 ? 0.3 : 1}}; })},
                 {type: "bar", stack: "w", name: "decrease", data: down.map(function (v, n) { return {value: v, itemStyle: {color: n === tot ? PALETTE[0] : "#e2603f", opacity: sel.length && n < tot && sel.indexOf(labels[n]) < 0 ? 0.3 : 1}}; })}]},
        function (q) { if (q.dataIndex < tot && T[s.x] !== "time" && CLICK) toggleValue(s.x, labels[q.dataIndex]); });
    }
    function funnel(s, idx) {
      if (!s.x) return empty("Pick the stage column as X in this tile's settings (⋯).");
      var agg = aggOf(s), r = cats(s, idx, s.value, agg); if (!r.length) return empty("No rows match the filters.");
      var order = listOf(s.columns); if (order.length) r.sort(function (a, b) { var ia = order.indexOf(a.k), ib = order.indexOf(b.k); return (ia < 0 ? 999 : ia) - (ib < 0 ? 999 : ib); });
      var top = r[0].v || 1, sel = S.f[s.x] || [];
      last = {head: [s.x, s.value ? agg + " of " + s.value : agg, "of first stage"], rows: r.map(function (d) { return [d.k, d.v, (d.v || 0) / top]; })};
      echart({tooltip: {trigger: "item", formatter: function (q) { return esc(q.name) + ": <b>" + esc(fmtNum(q.value, s.format)) + "</b> (" + esc(fmtNum((q.value || 0) / top, "percent")) + " of " + esc(r[0].k) + ")"; }},
        series: [{type: "funnel", sort: order.length ? "none" : "descending", left: "8%", width: "84%", top: 8, bottom: 8, gap: 2, minSize: "8%",
          label: {position: "inside", formatter: function (q) { return q.name + "  " + fmtNum(q.value, s.format === "percent" ? "percent" : "compact"); }, fontSize: 11},
          data: r.map(function (d) { return {name: d.k, value: d.v, itemStyle: sel.length && sel.indexOf(d.k) < 0 ? {opacity: 0.3} : undefined}; })}]},
        function (q) { if (T[s.x] !== "time" && CLICK) toggleValue(s.x, q.name); });
    }
    function waffle(s, idx) {
      if (!s.x) return empty("Pick an X column in this tile's settings (⋯).");
      var agg = aggOf(s), r = cats(s, idx, s.value, agg).filter(function (d) { return (d.v || 0) > 0; }); if (!r.length) return empty("No rows match the filters.");
      if (r.length > 9) { var rest = r.slice(8).reduce(function (a, d) { return a + d.v; }, 0); r = r.slice(0, 8).concat([{k: "other", v: rest}]); }
      var tot = r.reduce(function (a, d) { return a + d.v; }, 0), cellsN = r.map(function (d) { return Math.floor(100 * d.v / tot); }), left = 100 - cellsN.reduce(function (a, b) { return a + b; }, 0);
      r.map(function (d, n) { return [n, 100 * d.v / tot - cellsN[n]]; }).sort(function (a, b) { return b[1] - a[1]; }).slice(0, left).forEach(function (p) { cellsN[p[0]]++; });  // largest remainders
      var sq = [], sel = S.f[s.x] || [];
      r.forEach(function (d, n) { for (var j = 0; j < cellsN[n]; j++) sq.push('<i title="' + esc(d.k) + ": " + esc(fmtNum(d.v, s.format)) + '" data-v="' + esc(d.k) + '" style="background:' + PALETTE[n % PALETTE.length] + (sel.length && sel.indexOf(d.k) < 0 ? "40" : "") + '"></i>'); });
      body.innerHTML = '<div class="dwaffle"><div class="dwgrid">' + sq.join("") + '</div><div class="dwleg">' + r.map(function (d, n) { return '<span data-v="' + esc(d.k) + '"><i style="background:' + PALETTE[n % PALETTE.length] + '"></i>' + esc(d.k) + " <b>" + cellsN[n] + "%</b></span>"; }).join("") + "</div></div>";
      last = {head: [s.x, s.value ? agg + " of " + s.value : agg, "squares (of 100)"], rows: r.map(function (d, n) { return [d.k, d.v, cellsN[n]]; })};
      if (T[s.x] !== "time" && CLICK) body.querySelectorAll("[data-v]").forEach(function (e) { e.addEventListener("click", function () { if (e.getAttribute("data-v") !== "other") toggleValue(s.x, e.getAttribute("data-v")); }); });
    }
    function marimekko(s, idx) {
      if (!s.x || !s.group) return empty("Pick X (column widths) and Split by (segments) in this tile's settings (⋯).");
      var r = series(Object.assign({}, s, {kind: "bar"}), idx); if (!r.labels.length) return empty("No rows match the filters.");
      var colTot = r.labels.map(function (_, j) { return r.series.reduce(function (a, x) { return a + Math.max(0, x.values[j] || 0); }, 0); }), grand = colTot.reduce(function (a, b) { return a + b; }, 0) || 1;
      var rects = [], x0 = 0;
      r.labels.forEach(function (l, j) {
        var w = colTot[j] / grand, y0 = 0;
        r.series.forEach(function (x, n) { var v = Math.max(0, x.values[j] || 0), h = colTot[j] ? v / colTot[j] : 0; if (h > 0) rects.push([x0, x0 + w, y0, y0 + h, n, j, v]); y0 += h; });
        x0 += w;
      });
      last = {head: [s.x].concat(r.series.map(function (x) { return x.name; })).concat(["total"]), rows: r.labels.map(function (l, j) { return [l].concat(r.series.map(function (x) { return x.values[j]; })).concat([colTot[j]]); })};
      var sel = S.f[s.x] || [];
      echart({tooltip: {formatter: function (q) { var d = q.value; return esc(r.labels[d[5]]) + " · " + esc(r.series[d[4]].name) + ": <b>" + esc(fmtNum(d[6], s.format)) + "</b> (" + esc(fmtNum(d[3] - d[2], "percent")) + " of " + esc(r.labels[d[5]]) + ", which is " + esc(fmtNum(colTot[d[5]] / grand, "percent")) + " of all)"; }},
        legend: {bottom: 0, type: "scroll", data: r.series.map(function (x) { return x.name; })}, grid: {left: 8, right: 12, top: 8, bottom: 34, containLabel: true},
        xAxis: {type: "value", min: 0, max: 1, axisLabel: {formatter: function (v) { return Math.round(v * 100) + "%"; }}}, yAxis: {type: "value", min: 0, max: 1, axisLabel: {formatter: function (v) { return Math.round(v * 100) + "%"; }}},
        series: r.series.map(function (x, n) { return {type: "custom", name: x.name, itemStyle: {color: PALETTE[n % PALETTE.length]}, encode: {x: [0, 1], y: [2, 3], tooltip: 6},
          data: rects.filter(function (q) { return q[4] === n; }),
          renderItem: function (params, api) {
            var a = api.coord([api.value(0), api.value(3)]), b = api.coord([api.value(1), api.value(2)]), j = api.value(5), w = b[0] - a[0], h = b[1] - a[1];
            var lab = w > 40 && h > 14 ? (api.value(2) === 0 || h > 26 ? r.labels[j] + "" : "") : "";
            return {type: "rect", shape: {x: a[0] + 1, y: a[1] + 1, width: Math.max(0, w - 2), height: Math.max(0, h - 2)},
                    style: {fill: PALETTE[n % PALETTE.length], opacity: sel.length && sel.indexOf(String(r.keys[j])) < 0 ? 0.3 : 0.9, text: n === 0 ? lab : "", textFill: wordsOn(PALETTE[n % PALETTE.length]), fontSize: 10}};
          }}; })},
        function (q) { var j = q.value && q.value[5]; if (j != null && T[s.x] !== "time" && CLICK) toggleValue(s.x, String(r.keys[j])); });
    }
    // ---- relations: parallel coordinates, arc diagram, org chart
    function parallel(s, idx) {
      var cols = listOf(s.columns); if (cols.length < 2) return empty("Add two or more columns under Axes in this tile's settings (⋯).");
      var rows = sample(idx, Number(s.limit) || 1500), cats0 = {};
      cols.forEach(function (c) { if (T[c] !== "number") { var seen = {}; rows.forEach(function (n) { seen[key(cell(n, c))] = 1; }); cats0[c] = Object.keys(seen).sort(); } });
      var names = [], groups = {};
      rows.forEach(function (n) { var g = s.group ? key(cell(n, s.group)) : "rows"; if (!groups[g]) { groups[g] = []; names.push(g); } groups[g].push(cols.map(function (c) { return T[c] === "number" ? cell(n, c) : key(cell(n, c)); })); });
      last = {head: cols.concat(s.group ? [s.group] : []), rows: [].concat.apply([], names.map(function (g) { return groups[g].map(function (r) { return r.concat(s.group ? [g] : []); }); }))};
      echart({tooltip: {}, legend: {bottom: 0, type: "scroll", show: names.length > 1}, parallel: {left: 40, right: 60, top: 26, bottom: names.length > 1 ? 40 : 16},
        parallelAxis: cols.map(function (c, d) { return cats0[c] ? {dim: d, name: c, type: "category", data: cats0[c]} : {dim: d, name: c, scale: true, axisLabel: {formatter: function (v) { return fmtNum(v, "compact"); }}}; }),
        series: names.slice(0, 12).map(function (g, n) { return {type: "parallel", name: g, data: groups[g], lineStyle: {width: 1, opacity: rows.length > 500 ? 0.15 : 0.4, color: PALETTE[n % PALETTE.length]}, smooth: true}; })});
    }
    function arc(s, idx) {
      if (!s.source || !s.target) return empty("Pick Source and Target columns in this tile's settings (⋯).");
      var agg = aggOf(s), edges = {};
      idx.forEach(function (n) { var a = key(cell(n, s.source)), b = key(cell(n, s.target)); if (a === b) return; add(edges[a + "\u0001" + b] = edges[a + "\u0001" + b] || acc(), measureOf(s, n, s.source), agg); });
      var list = Object.keys(edges).map(function (k) { var ab = k.split("\u0001"); return {source: ab[0], target: ab[1], value: result(edges[k], agg)}; }).filter(function (e) { return e.value > 0; })
        .sort(function (a, b) { return b.value - a.value; }).slice(0, Number(s.limit) || 300);
      if (!list.length) return empty("No connections match the filters.");
      var w = {}; list.forEach(function (e) { w[e.source] = (w[e.source] || 0) + e.value; w[e.target] = (w[e.target] || 0) + e.value; });
      var names = Object.keys(w).sort(), wmax = Math.max.apply(null, names.map(function (k) { return w[k]; })), emax = list[0].value;
      last = {head: [s.source, s.target, s.value ? agg + " of " + s.value : agg], rows: list.map(function (e) { return [e.source, e.target, e.value]; })};
      echart({tooltip: {formatter: function (q) { return q.dataType === "edge" ? esc(q.data.source) + " → " + esc(q.data.target) + ": <b>" + esc(fmtNum(q.data.value, s.format)) + "</b>" : esc(q.name) + ": <b>" + esc(fmtNum(q.value, s.format)) + "</b>"; }},
        series: [{type: "graph", layout: "none", top: 20, bottom: 70, left: 30, right: 30, data: names.map(function (k, n) { return {name: k, value: w[k], x: n * 100, y: 0, symbolSize: 6 + 16 * Math.sqrt(w[k] / wmax), itemStyle: {color: PALETTE[n % PALETTE.length]},
            label: {show: true, position: "bottom", rotate: names.length > 8 ? 45 : 0, fontSize: 10, align: names.length > 8 ? "right" : "center"}}; }),
          links: list.map(function (e) { var i = names.indexOf(e.source), j = names.indexOf(e.target); return {source: e.source, target: e.target, value: e.value, lineStyle: {width: 1 + 6 * e.value / emax, curveness: i < j ? 0.6 : -0.6}}; }),
          lineStyle: {color: "source", opacity: 0.45}, emphasis: {focus: "adjacency"}, edgeSymbol: ["none", "arrow"], edgeSymbolSize: 5}]},
        function (q) { if (!CLICK) return; if (q.dataType === "edge") pickAll([[s.source, q.data.source], [s.target, q.data.target]]); else toggleValue(s.source, q.name); });
    }
    function org(s, idx) {
      if (!s.item || !s.parent) return empty("Pick the Item (each box) and its Parent column in this tile's settings (⋯).");
      var nodes = {}, kids = {}, agg = aggOf(s);
      idx.forEach(function (n) { var it = key(cell(n, s.item)), p = cell(n, s.parent); var nd = nodes[it] = nodes[it] || {name: it, a: acc(), parent: null, sub: s.y ? cell(n, s.y) : null}; add(nd.a, measureOf(s, n, s.item), agg); if (p != null && p !== "") nd.parent = String(p); });
      Object.keys(nodes).forEach(function (k) { var p = nodes[k].parent; if (p && nodes[p] && p !== k) (kids[p] = kids[p] || []).push(k); else nodes[k].parent = null; });
      var roots = Object.keys(nodes).filter(function (k) { return !nodes[k].parent; });
      if (!roots.length) return empty("No top of the tree: every row has a parent (a loop?).");
      var seen = {};
      function build(k) { if (seen[k]) return null; seen[k] = 1; var nd = nodes[k]; return {name: k, value: result(nd.a, agg), sub: nd.sub, children: (kids[k] || []).map(build).filter(Boolean)}; }
      var tree = roots.length === 1 ? build(roots[0]) : {name: s.title || "all", children: roots.map(build)};
      last = {head: [s.item, s.parent].concat(s.y ? [s.y] : []), rows: Object.keys(nodes).map(function (k) { return [k, nodes[k].parent].concat(s.y ? [nodes[k].sub] : []); })};
      var dark = isDark();
      echart({tooltip: {formatter: function (q) { return esc(q.name) + (q.data.sub ? "<br>" + esc(q.data.sub) : "") + (s.value ? "<br>" + esc(fmtNum(q.value, s.format)) : ""); }},
        series: [{type: "tree", data: [tree], orient: "TB", top: 30, bottom: 50, left: 20, right: 20, roam: true, initialTreeDepth: 3, expandAndCollapse: true, edgeShape: "polyline",
          symbol: "rect", symbolSize: [96, 32], itemStyle: {color: dark ? "#1f2937" : "#fff", borderColor: PALETTE[0], borderWidth: 1.5},
          label: {position: "inside", fontSize: 10, color: dark ? "#f3f4f6" : "#111827", formatter: function (q) { return q.name + (q.data.sub ? "\n" + q.data.sub : ""); }, overflow: "truncate", width: 90},
          leaves: {label: {position: "inside"}}, lineStyle: {color: "#9ca3af", width: 1}}]});
    }

    // ---- maps: points, clustered points, heat, shaded regions (choropleth)
    function drawMap(s, idx) {
      var style = mapStyle(s), my = drawId;
      if (style !== "choropleth" && style !== "flows" && (!s.lat || !s.lon)) return empty("Map tiles need lat and lon columns (or region for shaded regions).");
      var ready = style === "heat" ? heatLib() : style === "cluster" ? clusterLib() : mapLib();
      ready.then(function () {
        if (my !== drawId) return;
        var L = window.L;
        if (!map) { body.innerHTML = ""; var d = el("div", "dmap"); body.appendChild(d); map = L.map(d, {scrollWheelZoom: false}); L.tileLayer("https://{s}.tile.openstreetmap.org/{z}/{x}/{y}.png", {maxZoom: 18, attribution: "&copy; OpenStreetMap"}).addTo(map); }
        map.invalidateSize();  // the tile may have been on a hidden tab
        if (layer) { layer.remove(); layer = null; }
        mapExtras.forEach(function (x) { x.remove(); }); mapExtras = [];
        if (style === "choropleth") return choropleth(s, idx, L, my);
        var colors = {}, nc = 0, rows = [], pts = [], wmax = 0;
        var popupCols = listOf(s.columns), agg = aggOf(s);
        var group = style === "cluster" ? L.markerClusterGroup({showCoverageOnHover: false}) : L.featureGroup();
        var sizeMax = 0; if (s.size) idx.forEach(function (n) { var z = Math.abs(Number(cell(n, s.size))); if (!isNaN(z) && z > sizeMax) sizeMax = z; });
        if (style === "flows") return flows(s, idx, L);
        idx.slice(0, Number(s.limit) || (style === "points" ? 5000 : 50000)).forEach(function (n) {
          var la = Number(cell(n, s.lat)), lo = Number(cell(n, s.lon)); if (cell(n, s.lat) == null || isNaN(la) || isNaN(lo)) return;
          var g = s.group ? key(cell(n, s.group)) : "";
          rows.push([la, lo].concat(s.group ? [g] : []));
          if (style === "heat") { var wv = s.value ? Number(cell(n, s.value)) : 1; if (!isNaN(wv)) { pts.push([la, lo, wv]); wmax = Math.max(wmax, wv); } return; }
          var c = s.group ? (colors[g] = colors[g] || PALETTE[nc++ % PALETTE.length]) : PALETTE[0];
          var rad = 5;
          if (s.size) { var z = Number(cell(n, s.size)); rad = isNaN(z) ? 2 : 3 + 22 * Math.sqrt(Math.abs(z) / (sizeMax || 1)); }
          var m = L.circleMarker([la, lo], {radius: rad, color: c, fillColor: c, fillOpacity: s.size ? 0.45 : 0.7, weight: 1});
          if (popupCols.length) m.bindPopup(popupCols.map(function (pc) { return "<b>" + esc(pc) + "</b>: " + esc(cell(n, pc) == null ? "" : cell(n, pc)); }).join("<br>"));
          m.addTo(group);
        });
        last = {head: [s.lat, s.lon].concat(s.group ? [s.group] : []), rows: rows};
        if (style === "heat") {
          layer = L.heatLayer(pts, {radius: 22, blur: 18, maxZoom: 10, max: wmax || 1}).addTo(map);
          if (rows.length) map.fitBounds(L.latLngBounds(rows.map(function (r) { return [r[0], r[1]]; })).pad(0.1), {maxZoom: 10}); else map.setView([20, 0], 2);
          return;
        }
        layer = group.addTo(map);
        if (rows.length) map.fitBounds(L.latLngBounds(rows.map(function (r) { return [r[0], r[1]]; })).pad(0.1), {maxZoom: 10}); else map.setView([20, 0], 2);
        if (s.group && nc > 1) {
          var legend = L.control({position: "bottomleft"});
          legend.onAdd = function () { var dv = el("div", "dlegend"); dv.innerHTML = Object.keys(colors).map(function (g) { return '<span><i style="background:' + colors[g] + '"></i>' + esc(g) + "</span>"; }).join(""); return dv; };
          legend.addTo(map); mapExtras.push(legend);
        }
      });
    }
    // connection / flow map: a line from (lat, lon) to (lat2, lon2) per pair, thicker for bigger values
    function flows(s, idx, L) {
      if (!s.lat2 || !s.lon2) return empty("A flow map needs lat2 and lon2 (where each row goes).");
      var agg = aggOf(s), pairs = {};
      idx.forEach(function (n) {
        var p = [s.lat, s.lon, s.lat2, s.lon2].map(function (c) { return Number(cell(n, c)); }); if (p.some(isNaN)) return;
        var k = p.map(function (v) { return v.toFixed(3); }).join(","), e = pairs[k] = pairs[k] || {p: p, a: acc(), label: s.group ? key(cell(n, s.group)) : ""};
        add(e.a, measureOf(s, n, s.lat), agg);
      });
      var list = Object.keys(pairs).map(function (k) { var e = pairs[k]; e.v = result(e.a, agg) || 0; return e; }).sort(function (a, b) { return b.v - a.v; }).slice(0, Number(s.limit) || 500);
      var vmax = list.length ? list[0].v : 1, g = L.featureGroup(), pts = [];
      list.forEach(function (e) {
        var a = [e.p[0], e.p[1]], b = [e.p[2], e.p[3]], mid = [(a[0] + b[0]) / 2 + (b[1] - a[1]) * 0.15, (a[1] + b[1]) / 2 - (b[0] - a[0]) * 0.15], line = [];
        for (var t = 0; t <= 1.0001; t += 0.1) line.push([(1 - t) * (1 - t) * a[0] + 2 * (1 - t) * t * mid[0] + t * t * b[0], (1 - t) * (1 - t) * a[1] + 2 * (1 - t) * t * mid[1] + t * t * b[1]]);
        L.polyline(line, {color: PALETTE[0], weight: 1 + 7 * e.v / (vmax || 1), opacity: 0.55}).bindTooltip((e.label ? esc(e.label) + ": " : "") + "<b>" + esc(fmtNum(e.v, s.format)) + "</b>", {sticky: true}).addTo(g);
        L.circleMarker(b, {radius: 3, color: PALETTE[1], fillOpacity: 1, weight: 1}).addTo(g); pts.push(a, b);
      });
      layer = g.addTo(map);
      if (pts.length) map.fitBounds(L.latLngBounds(pts).pad(0.1), {maxZoom: 8}); else map.setView([20, 0], 2);
      last = {head: [s.lat, s.lon, s.lat2, s.lon2, s.value ? agg + " of " + s.value : agg], rows: list.map(function (e) { return e.p.concat([e.v]); })};
    }
    function choropleth(s, idx, L, my) {
      var agg = aggOf(s), byRegion = {}, raw = {};
      idx.forEach(function (n) { var r = cell(n, s.region); if (r == null || r === "") return; var k = String(r).trim().toLowerCase(); raw[k] = String(r); add(byRegion[k] = byRegion[k] || acc(), measureOf(s, n, s.region), agg); });
      geojson(s.geojson || "world").then(function (gj) {
        if (my !== drawId || !map) return;
        var vals = {}, lo = Infinity, hi = -Infinity;
        Object.keys(byRegion).forEach(function (k) { var v = result(byRegion[k], agg); vals[k] = v; if (v != null) { lo = Math.min(lo, v); hi = Math.max(hi, v); } });
        // a feature matches a region by geo_key, or by any of its short text properties (name, ISO codes...)
        var matched = {};
        var regionOf = function (f) {
          var pr = f.properties || {}, cands = s.geo_key ? [pr[s.geo_key]] : Object.keys(pr).map(function (k) { return pr[k]; }).concat([f.id]);
          for (var n = 0; n < cands.length; n++) { var c = cands[n]; if (c == null || typeof c === "object") continue; var k = String(c).trim().toLowerCase(); if (vals[k] !== undefined) { matched[k] = 1; return k; } }
          return null;
        };
        var sel = S.f[s.region] || [], lower = sel.map(function (v) { return v.toLowerCase(); });
        var nameOf = function (f) { var pr = f.properties || {}; return pr.name || pr.NAME || pr.ADMIN || pr.NAME_LONG || f.id || ""; };
        layer = L.geoJSON(gj, {
          style: function (f) {
            var k = regionOf(f), v = k ? vals[k] : null, t = hi > lo ? (v - lo) / (hi - lo) : 1, on = !lower.length || (k && lower.indexOf(k) >= 0);
            return {weight: k && lower.indexOf(k) >= 0 ? 2.5 : 0.6, color: k && lower.indexOf(k) >= 0 ? "#111" : "#888", fillOpacity: v == null ? 0.05 : on ? 0.8 : 0.25, fillColor: v == null ? "#999" : shade(t)};
          },
          onEachFeature: function (f, lyr) {
            var k = regionOf(f);
            lyr.bindTooltip(esc(nameOf(f)) + (k ? ": <b>" + esc(fmtNum(vals[k], s.format)) + "</b>" : ": no data"), {sticky: true});
            if (k) lyr.on("click", function () { if (CLICK) toggleValue(s.region, raw[k]); });
          }
        }).addTo(map);
        var hit = L.featureGroup(); layer.eachLayer(function (l) { if (regionOf(l.feature)) hit.addLayer(L.geoJSON(l.feature)); });
        if (hit.getLayers().length) map.fitBounds(hit.getBounds().pad(0.05), {maxZoom: 6}); else map.fitBounds(layer.getBounds());
        var missing = Object.keys(vals).filter(function (k) { return !matched[k]; });
        last = {head: [s.region, s.value ? agg + " of " + s.value : agg, "on_map"], rows: Object.keys(vals).map(function (k) { return [raw[k], vals[k], matched[k] ? "yes" : "no"]; })};
        var legend = L.control({position: "bottomleft"});
        legend.onAdd = function () {
          var dv = el("div", "dlegend");
          dv.innerHTML = (lo !== Infinity ? '<span>' + esc(fmtNum(lo, s.format)) + '</span><b class="dgrad"></b><span>' + esc(fmtNum(hi, s.format)) + "</span>" : "") +
            (missing.length ? '<div class="dmiss">Not on the map: ' + esc(missing.slice(0, 6).map(function (k) { return raw[k]; }).join(", ") + (missing.length > 6 ? " +" + (missing.length - 6) : "")) + "</div>" : "");
          return dv;
        };
        legend.addTo(map); mapExtras.push(legend);
      }).catch(function (e) { if (my === drawId) empty("Couldn't load the region shapes (" + e.message + ")."); });
    }
    // the edit bar: drag handle, title, width, height, tab, move, remove (edit mode only)
    function drawEdbar() {
      if (!edbar) return;
      edbar.hidden = !S.edit; if (!S.edit) { edbar.innerHTML = ""; return; }
      if (edbar.childNodes.length) return;
      var t = bake(i), mk = function (tag, cls, text) { var e = el(tag, cls, text); edbar.appendChild(e); return e; };
      var h = mk("span", "dhandle", "⠿"); h.title = "Drag to reorder";
      h.addEventListener("pointerdown", function (e) {  // pointer events, so it works with a mouse, a pen or a finger
        e.preventDefault(); box.classList.add("ddragging");
        var over = null;
        var move = function (ev) {
          var t = document.elementFromPoint(ev.clientX, ev.clientY), b = t && t.closest ? t.closest(".dtile") : null;
          if (over && over !== b) over.classList.remove("ddropto");
          over = b && b !== box ? b : null; if (over) over.classList.add("ddropto");
        };
        var up = function () {
          document.removeEventListener("pointermove", move); document.removeEventListener("pointerup", up); box.classList.remove("ddragging");
          if (!over) return; over.classList.remove("ddropto");
          var to = -1; tiles.forEach(function (t, n) { if (t.box === over) to = n; }); if (to >= 0) moveTile(i, to);
        };
        document.addEventListener("pointermove", move); document.addEventListener("pointerup", up);
      });
      var ti = mk("input"); ti.value = t.title || ""; ti.setAttribute("aria-label", "Tile title");
      ti.addEventListener("change", function () { editTile(i, {title: ti.value}); });
      var pick = function (label, k, opts, cur) {
        var s = el("select"); s.setAttribute("aria-label", label); s.title = label;
        opts.forEach(function (o) { var op = el("option", null, o[1]); op.value = o[0]; if (String(cur) === o[0]) op.selected = true; s.appendChild(op); });
        s.addEventListener("change", function () { var o = {}; o[k] = k === "width" ? Number(s.value) : s.value || null; editTile(i, o); });
        edbar.appendChild(s);
      };
      pick("Width", "width", [["1", "¼ width"], ["2", "½ width"], ["3", "¾ width"], ["4", "full width"]], t.width || 2);
      pick("Height", "height", [["", "default height"], ["s", "small"], ["m", "medium"], ["l", "large"]], t.height || "");
      if (TABS.length) pick("Tab", "tab", [["", "every tab"]].concat(TABS.map(function (x) { return [x, x]; })), t.tab || "");
      var mv = function (label, aria, fn) { var b = mk("button", "dbtn", label); b.type = "button"; b.setAttribute("aria-label", aria); b.addEventListener("click", fn); };
      mv("◀", "Move earlier", function () { moveTile(i, i - 1); }); mv("▶", "Move later", function () { moveTile(i, i + 1); });
      mv("✕", "Remove tile", function () { removeTile(i); });
    }
    function destroy() { teardown(); box.remove(); }
    rebuild();
    return {render: render, rebuild: rebuild, box: box, destroy: destroy, drawEdbar: drawEdbar, openMenu: function () { ctl.hidden = false; }};
  }

  // charts take their text and grid colors from the theme: redraw them when it changes
  var themeEpoch = 0;
  new MutationObserver(function () { themeEpoch++; refresh(); }).observe(document.documentElement, {attributes: true, attributeFilter: ["data-theme"]});
  if (window.matchMedia) window.matchMedia("(prefers-color-scheme: dark)").addEventListener("change", function () { themeEpoch++; refresh(); });
  // ---- live mode: rows come from api/dash (a serverless function next to the page that queries the database), refetched when
  // the date range changes and every refresh_seconds. The date range is applied in SQL; every other filter stays in the page.
  var live = {range: null, at: 0, truncated: false, busy: false, started: false};
  function liveFetch(force) {
    var range = (S.from || "") + "~" + (S.to || "");
    if (live.busy || (!force && range === live.range)) return;
    live.busy = true;
    var u = (C.live.endpoint || "api/dash") + "?from=" + encodeURIComponent(S.from || "") + "&to=" + encodeURIComponent(S.to || "");
    fetch(u, {headers: {accept: "application/json"}}).then(function (r) {
      return r.json().catch(function () { return {error: "api/dash returned " + r.status + " (it runs on Vercel or Netlify, not on a plain file host)"}; });
    }).then(function (d) {
      live.busy = false;
      if (d.error) throw new Error(d.error);
      live.range = range; live.at = Date.now(); live.truncated = !!d.truncated;
      setData(d);
      if (!live.started) { live.started = true; start(); } else refresh();
    }).catch(function (e) {
      live.busy = false;
      if (!live.started) { root.insertBefore(el("p", "dempty dliveerr", "Couldn't load live data: " + e.message), root.firstChild); }
      else console.warn("live refresh failed:", e.message);
    });
  }
  // ---- edit mode (dashboard.editable): add, remove, resize, reorder and re-configure tiles. Each change "bakes" the tile menu
  // settings into the tiles list, which goes into the URL (L=); Export YAML writes that list as the dashboard's tiles block.
  function bake(n) {  // tile n as YAML would say it: its settings plus the menu's, without drill steps or empty values
    var t = C.tiles[n], o = S.tiles[n] || {}, s = {title: t.title, kind: t.kind}, k;
    for (k in t) s[k] = t[k];
    for (k in o) if (k !== "drill") s[k] = o[k] === "" ? null : (LISTS[k] ? listOf(o[k]) : o[k]);
    ["width", "top_n", "bins", "limit"].forEach(function (f) { if (s[f] != null && !isNaN(Number(s[f]))) s[f] = Number(s[f]); });
    for (k in s) if (s[k] == null || (Array.isArray(s[k]) && !s[k].length)) delete s[k];
    return s;
  }
  function bakeAll() { return C.tiles.map(function (_, n) { return bake(n); }); }
  function b64(o) { return btoa(unescape(encodeURIComponent(JSON.stringify(o)))).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/, ""); }
  function commitLayout(list) {
    C.tiles = list.map(cleanTile).filter(Boolean); S.tiles = {}; S.layout = b64(C.tiles);
    rebuildGrid(); refresh();
  }
  function rebuildGrid() {
    closeMenu(); tiles.forEach(function (t) { t.destroy(); }); tiles = [];
    TABS.length = 0; C.tiles.forEach(function (t) { if (t.tab && TABS.indexOf(t.tab) < 0) TABS.push(t.tab); });
    if (TABS.length && !tabBar.parentNode) root.insertBefore(tabBar, C.editable ? editBar : grid);
    if (!TABS.length && tabBar.parentNode) tabBar.remove();
    C.tiles.forEach(function (_, n) { tiles.push(makeTile(n)); });
  }
  function editTile(n, o) { var list = bakeAll(); for (var k in o) { if (o[k] == null) delete list[n][k]; else list[n][k] = o[k]; } commitLayout(list); }
  function moveTile(from, to) { if (to < 0 || to >= C.tiles.length || from === to) return; var list = bakeAll(), t = list.splice(from, 1)[0]; list.splice(to, 0, t); commitLayout(list); }
  function removeTile(n) { var list = bakeAll(); list.splice(n, 1); commitLayout(list); }
  function addTile(t) {
    if (TABS.length && !t.tab) t.tab = activeTab();
    var list = bakeAll(); list.push(t); commitLayout(list);
    var last = tiles[tiles.length - 1]; if (last) { last.openMenu(); last.box.scrollIntoView({behavior: "smooth", block: "center"}); }
  }
  function firstCol(test) { return D.columns.filter(test)[0] || null; }
  function setEditing(on) {
    S.edit = !!on; root.classList.toggle("dedit", S.edit); editBar.hidden = !S.edit;
    if (S.edit && !editBar.childNodes.length) {
      editBar.appendChild(el("span", null, "Editing: drag ⠿ to reorder, size and remove from each tile's bar, configure with ⋯."));
      var btn = function (label, fn, cls) { var b = el("button", "dbtn" + (cls ? " " + cls : ""), label); b.type = "button"; b.addEventListener("click", fn); editBar.appendChild(b); return b; };
      btn("+ Chart", function () { var x = firstCol(function (c) { return T[c] === "text"; }) || D.columns[0]; addTile({title: "New chart", kind: "bar", x: x, width: 2}); });
      btn("+ Number", function () { addTile({title: "New number", kind: "number", width: 1}); });
      btn("+ Text", function () { addTile({title: "Notes", kind: "text", text: "Write **markdown** here.", width: 2}); });
      btn("Export YAML", exportYaml);
      if (S.layout) btn("Discard edits", function () { S.layout = ""; S.tiles = {}; save(); location.reload(); });
    }
    if (!S.edit) editBar.innerHTML = "";
    save(); tiles.forEach(function (t) { t.drawEdbar(); });
  }
  // ---- Export YAML: the tiles block, ready to paste under dashboard: in the component's YAML
  function yScalar(v) {
    if (v === null || v === undefined) return "null";
    if (typeof v === "number" || typeof v === "boolean") return String(v);
    var s = String(v);
    return /^[A-Za-z_][\w .\/()-]*$/.test(s) && !/^(true|false|yes|no|on|off|null|y|n)$/i.test(s) && !/\s$/.test(s) ? s : JSON.stringify(s);
  }
  function yFlow(v) {
    if (Array.isArray(v)) return "[" + v.map(yFlow).join(", ") + "]";
    if (v && typeof v === "object") return "{" + Object.keys(v).map(function (k) { return yScalar(k) + ": " + yFlow(v[k]); }).join(", ") + "}";
    return yScalar(v);
  }
  function tilesYaml(list) {
    var out = ["tiles:"], dflt = C.tile_defaults || {};
    list.forEach(function (t) {
      var first = true;
      Object.keys(t).forEach(function (k) {
        var v = t[k]; if (v == null || v === "" || (k !== "kind" && dflt[k] === v)) return;
        var pre = first ? "  - " : "    "; first = false;
        if (typeof v === "string" && v.indexOf("\n") >= 0) out.push(pre + k + ": |-\n" + v.replace(/\s+$/, "").split("\n").map(function (l) { return "      " + l; }).join("\n"));
        else if (Array.isArray(v) && v.some(function (x) { return x && typeof x === "object"; })) { out.push(pre + k + ":"); v.forEach(function (x) { out.push("      - " + yFlow(x)); }); }
        else out.push(pre + k + ": " + yFlow(v));
      });
      if (first) out.push("  - {}");
    });
    return out.join("\n") + "\n";
  }
  function exportYaml() {
    closeModal();
    var yaml = tilesYaml(bakeAll());
    modal = el("div", "dmodal"); modal.setAttribute("role", "dialog"); modal.setAttribute("aria-modal", "true");
    var card = el("div", "dmcard"), head = el("div", "dmhead"), ta = el("textarea", "dyaml"), note = el("span", "dcount", "");
    head.appendChild(el("h3", null, "Export YAML: paste under dashboard: in the component's YAML"));
    var copy = el("button", "dbtn", "Copy"), x = el("button", "dbtn", "Close"); copy.type = x.type = "button";
    head.appendChild(note); head.appendChild(copy); head.appendChild(x);
    ta.value = yaml; ta.readOnly = true; ta.setAttribute("aria-label", "Tiles YAML");
    var doCopy = function () {
      var done = function () { note.textContent = "Copied"; }, fallback = function () { ta.select(); try { document.execCommand("copy"); done(); } catch (e) { note.textContent = "Select and copy"; } };
      if (navigator.clipboard && navigator.clipboard.writeText) navigator.clipboard.writeText(yaml).then(done, fallback); else fallback();
    };
    copy.addEventListener("click", doCopy); x.addEventListener("click", closeModal);
    var bodyEl = el("div", "dmbody"); bodyEl.appendChild(ta);
    card.appendChild(head); card.appendChild(bodyEl); modal.appendChild(card);
    modal.addEventListener("click", function (e) { if (e.target === modal) closeModal(); });
    document.body.appendChild(modal); doCopy();
  }
  function refresh() {
    if (C.live && live.started) liveFetch(false);
    save();
    filterUi.forEach(function (f) { f(); });
    drawChips();
    if (TABS.length) drawTabs();
    var tab = activeTab();
    tiles.forEach(function (t, n) { var show = !C.tiles[n].tab || C.tiles[n].tab === tab; t.box.hidden = !show; if (show) t.render(); });
  }
  function start() {
    buildFilters();
    C.tiles.forEach(function (_, i) { tiles.push(makeTile(i)); });
    if (S.edit) setEditing(true);
    refresh();
  }
  if (!C.live) start();
  else {
    liveFetch(true);
    if (C.live.refresh_seconds) setInterval(function () { if (!document.hidden && live.started) liveFetch(true); }, C.live.refresh_seconds * 1000);
  }
  window.addEventListener("popstate", function () { location.reload(); });
})();
