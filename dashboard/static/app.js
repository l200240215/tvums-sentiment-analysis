(() => {
  "use strict";
  const S = ["positif", "netral", "negatif"];
  const LABEL = { positif: "Positif", netral: "Netral", negatif: "Negatif" };
  const css = (v) => getComputedStyle(document.documentElement).getPropertyValue(v).trim();
  const color = (s) => css({ positif: "--pos", netral: "--neu", negatif: "--neg" }[s]);
  const $ = (id) => document.getElementById(id);
  const esc = (t) => String(t ?? "").replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
  const fmt = new Intl.NumberFormat("id-ID");
  const pct = (x) => (x * 100).toLocaleString("id-ID", { minimumFractionDigits: 1, maximumFractionDigits: 1 });
  const MONTHS = ["Jan", "Feb", "Mar", "Apr", "Mei", "Jun", "Jul", "Agu", "Sep", "Okt", "Nov", "Des"];
  const monthLabel = (m) => `${MONTHS[+m.slice(5, 7) - 1]} ${m.slice(2, 4)}`;

  const state = { video: "", start: "", end: "", range: "all", bounds: null, last: null };

  // ---------------------------------------------------------------- filters
  function applyRange(range) {
    state.range = range;
    document.querySelectorAll(".seg button").forEach((b) => b.classList.toggle("on", b.dataset.range === range));
    if (range === "all" || !state.bounds?.max) { state.start = ""; state.end = ""; }
    else {
      const end = new Date(); const start = new Date(end.getTime() - (+range) * 864e5);
      state.start = start.toISOString().slice(0, 10); state.end = end.toISOString().slice(0, 10);
    }
    $("f-start").value = state.start; $("f-end").value = state.end;
    load();
  }
  document.querySelectorAll(".seg button").forEach((b) => b.addEventListener("click", () => applyRange(b.dataset.range)));
  $("f-video").addEventListener("change", (e) => { state.video = e.target.value; load(); });
  ["f-start", "f-end"].forEach((id) => $(id).addEventListener("change", () => {
    state.start = $("f-start").value; state.end = $("f-end").value; state.range = "custom";
    document.querySelectorAll(".seg button").forEach((b) => b.classList.remove("on"));
    load();
  }));
  $("toggle-table").addEventListener("click", (e) => {
    const show = $("trend-table").hidden;
    $("trend-table").hidden = !show; $("trend").hidden = show;
    e.target.textContent = show ? "Lihat grafik" : "Lihat tabel";
    e.target.setAttribute("aria-pressed", String(show));
  });

  async function load() {
    const q = new URLSearchParams();
    if (state.video) q.set("video", state.video);
    if (state.start) q.set("start", state.start);
    if (state.end) q.set("end", state.end);
    try {
      const res = await fetch(`/api/summary?${q}`);
      if (!res.ok) throw new Error(`HTTP ${res.status}`);
      render(await res.json());
    } catch (err) {
      $("freshness").innerHTML = `<strong>Data gagal dimuat</strong>${esc(err.message)}`;
    }
  }

  // ---------------------------------------------------------------- render
  function render(d) {
    state.last = d; state.bounds = d.date_bounds;
    const sel = $("f-video");
    if (sel.options.length <= 1) {
      d.video_options.forEach((o) => sel.add(new Option(`${o.title} (${o.video_id})`, o.video_id)));
    }
    const b = d.batch;
    $("freshness").innerHTML = b
      ? `<strong>Batch ${esc(b.run_id)}</strong>Diambil ${esc(wib(b.fetched_at))} WIB`
      : "<strong>Belum ada batch</strong>Jalankan pipeline terlebih dahulu";

    const k = d.kpi;
    $("kpis").innerHTML = [
      kpi("Komentar", fmt.format(k.komentar), "", "komentar sampel terambil"),
      kpi("Video", fmt.format(k.video), "", "video yang berkomentar"),
      ...S.map((s) => kpi(LABEL[s], pct(k[`pct_${s}`]), "%", `${fmt.format(k[`n_${s}`])} komentar`, color(s))),
    ].join("");

    $("legend").innerHTML = S.map((s) => `<span><i style="background:${color(s)}"></i>${LABEL[s]}</span>`).join("");
    drawTrend(d.trend);
    $("trend-table").innerHTML = table(["Bulan", ...S.map((s) => LABEL[s]), "Total"],
      d.trend.map((r) => [monthLabel(r.month), ...S.map((s) => r[s]), S.reduce((a, s) => a + r[s], 0)]), [1, 2, 3, 4]);

    fillBody("insights", d.insights.map((r, i) =>
      `<tr><td class="nowrap">${i + 1} · ${esc(r.fokus)}</td><td>${esc(r.temuan)}</td><td>${esc(r.langkah)}</td></tr>`), 3);
    fillBody("neg", d.negative_videos.map((v) =>
      `<tr><td class="title">${vlink(v)}</td><td><code>${esc(v.video_id)}</code></td><td class="num">${fmt.format(v.total)}</td><td class="num">${fmt.format(v.negatif)}</td></tr>`), 4,
      "Tidak ada komentar berlabel negatif pada filter ini.");
    fillBody("top", d.top_videos.map((v) =>
      `<tr><td class="title">${vlink(v)}</td><td><code>${esc(v.video_id)}</code></td><td class="num">${fmt.format(v.total)}</td><td>${bar100(v)}</td></tr>`), 4);
    renderQuality(b);
    renderAudit(d.audit[0]);
  }

  const kpi = (label, value, unit, foot, dot) => `<div class="kpi"><div class="label">${dot ? `<i class="dot" style="background:${dot}"></i>` : ""}${label}</div><div class="value">${value}${unit ? `<small>${unit}</small>` : ""}</div><div class="foot">${foot}</div></div>`;
  const vlink = (v) => `<a href="${esc(v.url)}" title="${esc(v.title)}" target="_blank" rel="noopener">${esc(v.title)}</a>`;
  const bar100 = (v) => `<div class="bar100" title="${S.map((s) => `${LABEL[s]} ${v[s]}`).join(" · ")}">${S.filter((s) => v[s] > 0).map((s) => `<span style="flex:${v[s]};background:${color(s)}"></span>`).join("")}</div>`;
  function fillBody(id, rows, cols, emptyMsg = "Tidak ada data pada filter ini.") {
    $(id).querySelector("tbody").innerHTML = rows.length ? rows.join("") : `<tr><td class="empty" colspan="${cols}">${emptyMsg}</td></tr>`;
  }
  function table(head, rows, numCols = []) {
    return `<table><thead><tr>${head.map((h, i) => `<th class="${numCols.includes(i) ? "num" : ""}">${h}</th>`).join("")}</tr></thead><tbody>${rows.map((r) => `<tr>${r.map((c, i) => `<td class="${numCols.includes(i) ? "num" : ""}">${esc(c)}</td>`).join("")}</tr>`).join("")}</tbody></table>`;
  }
  function wib(ts) {
    if (!ts) return "-";
    const t = new Date(ts);
    return isNaN(t) ? ts : t.toLocaleString("id-ID", { timeZone: "Asia/Jakarta", dateStyle: "medium", timeStyle: "short" });
  }

  function renderQuality(b) {
    if (!b) return fillBody("quality", [], 3);
    const rows = [
      ["Sumber", `YouTube ${b.channel} · ${b.source === "ytdlp" ? "yt-dlp" : "YouTube Data API"}`, "Komentar publik tingkat atas, tanpa balasan"],
      ["Terakhir diambil", `${wib(b.fetched_at)} WIB`, "Waktu ingestion batch terbaru"],
      ["Video dipindai / berhasil diproses", `${b.videos_seen} / ${b.videos_processed}`, "Batas sampel, bukan seluruh video kanal"],
      ["Video dengan komentar", b.videos_with_comments, "Video yang berkontribusi pada agregat"],
      ["Rentang tanggal komentar", `${b.earliest_comment_date ?? "-"} s.d. ${b.latest_comment_date ?? "-"}`, "Tanggal publikasi komentar, bukan tanggal ambil"],
      ["Batas per video / galat ingestion", `${b.max_comments_per_video} / ${b.ingest_errors}`, "Sampling dapat melewatkan komentar lain"],
      ["Model", b.model, "Belum dibandingkan dengan label manusia"],
    ];
    fillBody("quality", rows.map((r) => `<tr><td>${esc(r[0])}</td><td>${esc(r[1])}</td><td class="muted">${esc(r[2])}</td></tr>`), 3);
  }

  function renderAudit(a) {
    if (!a) { $("checkpoints").innerHTML = ""; $("audit-note").textContent = "Belum ada hasil verifikasi."; return; }
    const pts = [["Sumber", "source-summary", a.source_n], ["Mentah", "baris bronze JSONL", a.raw_lines],
      ["Bersih", "ID unik silver", a.cleaned_unique], ["Agregat", "SUM(count) CSV gold", a.csv_total],
      ["Saji", "SUM(count) BigQuery", a.serving_total]];
    $("checkpoints").innerHTML = pts.map(([t, l, n]) => {
      const ok = n === a.source_n;
      return `<li><div class="lbl"><strong>${t}</strong><br>${l}</div><div class="n">${n ?? "-"}</div><div class="st ${ok ? "ok" : "bad"}">${ok ? "✓ cocok" : "✕ beda"}</div></li>`;
    }).join("");
    $("audit-note").textContent = `Run ${a.run_id} · status ${a.status} · ditolak pembersih: ${a.rejected ?? 0}. Kecocokan jumlah membuktikan tidak ada komentar hilang atau ganda, bukan bahwa labelnya benar.`;
  }

  // ------------------------------------------------------- stacked bar chart
  function drawTrend(rows) {
    const el = $("trend");
    if (!rows.length) { el.innerHTML = `<p class="empty">Tidak ada komentar pada periode ini.</p>`; return; }
    const W = Math.max(320, el.clientWidth || 640), H = 260, m = { t: 8, r: 8, b: 26, l: 36 };
    const iw = W - m.l - m.r, ih = H - m.t - m.b;
    const totals = rows.map((r) => S.reduce((a, s) => a + r[s], 0));
    const tickStep = niceStep(Math.max(...totals) / 4);
    const max = tickStep * 4;
    const step = iw / rows.length, bw = Math.max(3, Math.min(36, step * 0.62));
    const y = (v) => m.t + ih - (v / max) * ih;
    const ticks = [0, 1, 2, 3, 4].map((i) => i * tickStep);
    const labelEvery = Math.ceil(rows.length / Math.max(1, Math.floor(iw / 56)));
    let svg = `<svg viewBox="0 0 ${W} ${H}" xmlns="http://www.w3.org/2000/svg"><g class="axis">`;
    ticks.forEach((t) => { svg += `<line class="gridline" x1="${m.l}" x2="${W - m.r}" y1="${y(t)}" y2="${y(t)}"/><text x="${m.l - 6}" y="${y(t) + 4}" text-anchor="end">${fmt.format(t)}</text>`; });
    rows.forEach((r, i) => { if (i % labelEvery === 0) svg += `<text x="${m.l + step * i + step / 2}" y="${H - 6}" text-anchor="middle">${monthLabel(r.month)}</text>`; });
    svg += `</g>`;
    let hits = "";
    rows.forEach((r, i) => {
      const x = m.l + step * i + (step - bw) / 2;
      let acc = 0; let g = `<g class="col">`;
      const segs = S.filter((s) => r[s] > 0);
      segs.forEach((s, j) => {
        const y0 = y(acc), y1 = y(acc + r[s]); acc += r[s];
        const gap = j < segs.length - 1 ? 2 : 0; // 2px surface gap between stacked fills
        const h = Math.max(1, y0 - y1 - gap);
        const top = j === segs.length - 1;
        g += top ? roundedTop(x, y1, bw, h, Math.min(4, h, bw / 2), color(s)) : `<rect x="${x}" y="${y1 + gap}" width="${bw}" height="${h}" fill="${color(s)}"/>`;
      });
      g += `</g>`;
      svg += g;
      hits += `<rect class="hit" data-i="${i}" x="${m.l + step * i}" y="${m.t}" width="${step}" height="${ih}"/>`;
    });
    el.innerHTML = svg + hits + `</svg>`; // area hover di atas batang
    el.querySelectorAll(".hit").forEach((h) => {
      h.addEventListener("mousemove", (e) => tip(e, rows[+h.dataset.i]));
      h.addEventListener("mouseleave", hideTip);
    });
  }
  function roundedTop(x, yTop, w, h, r, fill) {
    return `<path fill="${fill}" d="M${x},${yTop + h} V${yTop + r} Q${x},${yTop} ${x + r},${yTop} H${x + w - r} Q${x + w},${yTop} ${x + w},${yTop + r} V${yTop + h} Z"/>`;
  }
  function niceStep(v) {
    if (v <= 1) return 1;
    const p = Math.pow(10, Math.floor(Math.log10(v))); const n = v / p;
    return Math.max(1, (n <= 1 ? 1 : n <= 2 ? 2 : n <= 2.5 ? 2.5 : n <= 5 ? 5 : 10) * p);
  }
  function tip(e, r) {
    const t = $("tooltip"); const total = S.reduce((a, s) => a + r[s], 0);
    t.innerHTML = `<strong>${monthLabel(r.month)} · ${fmt.format(total)} komentar</strong>` +
      S.map((s) => `<div class="row"><span><i style="background:${color(s)}"></i>${LABEL[s]}</span><span>${fmt.format(r[s])}</span></div>`).join("");
    t.hidden = false;
    const x = Math.min(e.clientX + 14, window.innerWidth - t.offsetWidth - 8);
    t.style.left = `${x}px`; t.style.top = `${e.clientY + 14}px`;
  }
  function hideTip() { $("tooltip").hidden = true; }
  window.addEventListener("resize", () => state.last && drawTrend(state.last.trend));

  load();
})();
