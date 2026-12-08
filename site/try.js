
/* Try it: the in-browser search over the released snapshot.
 *
 * It mirrors the command line on purpose. A title or author query is SQLite
 * LIKE '%query%' (a substring that ignores ASCII case only), rows keep the
 * CLI's order, and a BibTeX download is the CLI's export for the same query,
 * byte for byte. site/search_index.py writes the data; a test checks parity.
 */
(function () {
  "use strict";
  var form = document.querySelector("[data-try]");
  if (!form) return;
  var root = document.documentElement;
  var out = document.querySelector("[data-try-out]");
  var PAGE = 30;
  var index = null, bibtex = null, loading = null, matches = [], shown = 0;

  function lang() { return root.getAttribute("data-lang") === "pt" ? "pt" : "en"; }
  function T(en, pt) { return lang() === "pt" ? pt : en; }
  function number(value) { return value.toLocaleString(lang() === "pt" ? "pt-BR" : "en-US"); }
  function el(tag, cls, text) {
    var node = document.createElement(tag);
    if (cls) node.className = cls;
    if (text !== undefined) node.textContent = text;
    return node;
  }
  function asciiLower(text) { return text.replace(/[A-Z]/g, function (c) { return c.toLowerCase(); }); }
  function displayName(name) { return name.replace(/\s\d{4}$/, ""); }
  function field(name) { return form.elements[name]; }

  var Y0 = Number(form.getAttribute("data-y0")), Y1 = Number(form.getAttribute("data-y1"));
  for (var year = Y0; year <= Y1; year++) {
    field("from").appendChild(new Option(String(year), String(year)));
    field("to").appendChild(new Option(String(year), String(year)));
  }
  field("from").value = String(Y0);
  field("to").value = String(Y1);

  function load() {
    if (loading) return loading;
    status(T("Loading the snapshot…", "Carregando o snapshot…"));
    loading = fetch(form.getAttribute("data-records"))
      .then(function (response) {
        if (!response.ok) throw new Error(response.status + " " + response.statusText);
        return response.json();
      })
      .then(function (data) {
        index = data;
        index.lower = data.rows.map(function (row) { return [asciiLower(row[0]), asciiLower(row[1])]; });
        index.top4set = {};
        data.top4.forEach(function (position) { index.top4set[position] = true; });
        var venue = field("venue");
        data.venues.forEach(function (name, position) { venue.appendChild(new Option(name, String(position))); });
        return index;
      })
      .catch(function (error) {
        loading = null;
        status(T("Could not load the search data: ", "Não foi possível carregar os dados da busca: ") + error.message);
        throw error;
      });
    return loading;
  }

  function status(text) {
    var line = out.querySelector("[data-try-status]");
    line.hidden = false;
    line.textContent = text;
  }

  function query() {
    return {
      q: field("q").value.trim(),
      field: field("field").value,
      scope: form.querySelector('input[name="scope"]:checked').value,
      venue: field("venue").value,
      from: Number(field("from").value),
      to: Number(field("to").value),
      award: field("award").checked
    };
  }

  function isEmpty(q) {
    return !q.q && !q.award && q.scope === "all" && q.from === Y0 && q.to === Y1;
  }

  function run() {
    var q = query();
    field("venue").hidden = q.scope !== "one";
    remember(q);
    if (isEmpty(q)) {
      out.querySelector("[data-try-summary]").hidden = true;
      status(T("Type a term or pick an example.", "Digite um termo ou escolha um exemplo."));
      return;
    }
    load().then(function () { search(q); });
  }

  function search(q) {
    var needle = asciiLower(q.q), column = q.field === "authors" ? 1 : 0;
    var low = Math.min(q.from, q.to), high = Math.max(q.from, q.to);
    matches = [];
    index.rows.forEach(function (row, position) {
      if (needle && index.lower[position][column].indexOf(needle) === -1) return;
      if (q.scope === "top4" && !index.top4set[row[2]]) return;
      if (q.scope === "one" && String(row[2]) !== q.venue) return;
      if (row[3] < low || row[3] > high) return;
      if (q.award && !row[6]) return;
      matches.push(position);
    });
    render(q);
  }

  function render(q) {
    out.querySelector("[data-try-status]").hidden = true;
    out.querySelector("[data-try-summary]").hidden = false;
    var count = out.querySelector("[data-try-count]");
    count.textContent = "";
    count.appendChild(el("strong", "", number(matches.length)));
    count.appendChild(document.createTextNode(
      T(" of ", " de ") + number(index.records) + T(" records · ", " registros · ") + index.profile
    ));
    renderYears();
    renderVenues();
    renderCommand(q);
    var list = out.querySelector("[data-try-list]");
    list.textContent = "";
    shown = 0;
    more();
  }

  function renderYears() {
    var counts = {}, peak = 1;
    for (var y = Y0; y <= Y1; y++) counts[y] = 0;
    matches.forEach(function (position) { counts[index.rows[position][3]] += 1; });
    Object.keys(counts).forEach(function (y) { peak = Math.max(peak, counts[y]); });
    var box = out.querySelector("[data-try-years]");
    box.textContent = "";
    var bars = el("div", "bars");
    Object.keys(counts).forEach(function (y) {
      var bar = el("div", "bar");
      bar.title = y + ": " + number(counts[y]);
      var fill = el("span", "fill");
      fill.style.height = (100 * counts[y] / peak).toFixed(1) + "%";
      bar.appendChild(el("span", "v", counts[y] ? number(counts[y]) : ""));
      bar.appendChild(fill);
      bar.appendChild(el("span", "y", "’" + String(y).slice(2)));
      bars.appendChild(bar);
    });
    box.appendChild(bars);
  }

  function tally(positions, keys) {
    var counts = {};
    positions.forEach(function (position) {
      keys(index.rows[position]).forEach(function (key) { counts[key] = (counts[key] || 0) + 1; });
    });
    return Object.keys(counts).map(function (key) { return [key, counts[key]]; })
      .sort(function (a, b) { return b[1] - a[1] || (a[0] < b[0] ? -1 : 1); });
  }

  function renderVenues() {
    var box = out.querySelector("[data-try-venues]");
    box.textContent = "";
    var venues = tally(matches, function (row) { return [index.venues[row[2]]]; }).slice(0, 6);
    var peak = venues.length ? venues[0][1] : 1;
    venues.forEach(function (entry) {
      var item = el("li");
      item.appendChild(el("span", "name", entry[0]));
      var meter = el("span", "meter");
      var fill = el("span", "fill");
      fill.style.width = (100 * entry[1] / peak).toFixed(1) + "%";
      meter.appendChild(fill);
      item.appendChild(meter);
      item.appendChild(el("span", "n", number(entry[1])));
      box.appendChild(item);
    });
    var authors = tally(matches, function (row) {
      return row[1] ? row[1].split(", ") : [];
    }).slice(0, 8);
    if (authors.length && authors[0][1] > 1) {
      var heading = el("li", "authors-h", T("Most frequent authors in these results", "Autores mais frequentes nestes resultados"));
      box.appendChild(heading);
      var names = el("li", "authors");
      names.textContent = authors.map(function (entry) {
        return displayName(entry[0]) + " (" + entry[1] + ")";
      }).join(" · ");
      box.appendChild(names);
    }
  }

  function quote(text) { return '"' + text.replace(/(["\\$`])/g, "\\$1") + '"'; }

  function renderCommand(q) {
    var base = "python -m src.cli --profile " + index.profile + " ";
    var parts = [];
    if (q.q) parts.push((q.field === "authors" ? "-A " : "-t ") + quote(q.q));
    if (q.scope === "top4") parts.push('--tier-scope "Security top-4"');
    if (q.scope === "one") parts.push("-e " + quote(index.venues[Number(q.venue)]));
    var single = q.from === q.to;
    var fullRange = Math.min(q.from, q.to) === Y0 && Math.max(q.from, q.to) === Y1;
    if (single) parts.push("-y " + q.from);
    var command = q.award
      ? base + "search --award " + parts.join(" ") + " --limit " + Math.max(matches.length, 1)
      : base + "export --format bibtex " + parts.join(" ") + " -o results.bib";
    out.querySelector("[data-try-command]").textContent = command;
    var notes = [];
    if (!single && !fullRange) notes.push(T(
      "The command line filters one year at a time (-y); without it, the export covers every year.",
      "A linha de comando filtra um ano por vez (-y); sem ele, a exportação cobre todos os anos."));
    if (q.award) notes.push(T(
      "export has no award filter; search --award lists the same papers.",
      "o export não tem filtro de prêmio; o search --award lista os mesmos artigos."));
    notes.push(T(
      "In the tool, -T searches titles and abstracts and usually finds more.",
      "Na ferramenta, -T busca em títulos e resumos e costuma achar mais."));
    out.querySelector("[data-try-cli-note]").textContent = notes.join(" ");
  }

  function highlight(target, text, needle) {
    if (!needle) { target.textContent = text; return; }
    var lower = asciiLower(text), at = 0, hit;
    while ((hit = lower.indexOf(needle, at)) !== -1) {
      target.appendChild(document.createTextNode(text.slice(at, hit)));
      target.appendChild(el("mark", "", text.slice(hit, hit + needle.length)));
      at = hit + needle.length;
    }
    target.appendChild(document.createTextNode(text.slice(at)));
  }

  function link(row) {
    if (!row[4]) return "https://dblp.org/rec/" + row[5];
    return row[4].indexOf("http") === 0 ? row[4] : "https://doi.org/" + row[4];
  }

  function more() {
    var q = query(), needle = asciiLower(q.q);
    var list = out.querySelector("[data-try-list]");
    matches.slice(shown, shown + PAGE).forEach(function (position) {
      var row = index.rows[position];
      var item = el("li");
      var title = el("a", "t");
      title.href = link(row);
      title.rel = "noopener";
      highlight(title, row[0].replace(/\.$/, ""), q.field === "title" ? needle : "");
      item.appendChild(title);
      var names = row[1] ? row[1].split(", ").map(displayName) : [];
      var authors = el("p", "a");
      highlight(authors, names.slice(0, 6).join(", ") + (names.length > 6 ? " et al." : ""), q.field === "authors" ? needle : "");
      item.appendChild(authors);
      var meta = el("p", "m");
      meta.appendChild(document.createTextNode(index.venues[row[2]] + " · " + row[3]));
      if (row[6]) meta.appendChild(el("span", "award", row[6]));
      var dblp = el("a", "", "DBLP");
      dblp.href = "https://dblp.org/rec/" + row[5];
      dblp.rel = "noopener";
      meta.appendChild(document.createTextNode(" · "));
      meta.appendChild(dblp);
      item.appendChild(meta);
      list.appendChild(item);
    });
    shown = Math.min(shown + PAGE, matches.length);
    var button = out.querySelector("[data-try-more]");
    button.hidden = shown >= matches.length;
    button.textContent = T("Show more", "Mostrar mais") + " (" + number(matches.length - shown) + ")";
  }

  function slug(q) {
    return (q.q || (q.award ? "awards" : "selection")).toLowerCase().replace(/[^a-z0-9]+/g, "-").replace(/^-|-$/g, "") || "selection";
  }

  function save(text, name, type) {
    var blob = new Blob([text], { type: type });
    var anchor = document.createElement("a");
    anchor.href = URL.createObjectURL(blob);
    anchor.download = name;
    document.body.appendChild(anchor);
    anchor.click();
    setTimeout(function () { URL.revokeObjectURL(anchor.href); anchor.remove(); }, 0);
  }

  function downloadBibtex(button) {
    var q = query();
    var original = button.innerHTML;
    button.disabled = true;
    button.textContent = T("Preparing…", "Preparando…");
    var ready = bibtex ? Promise.resolve(bibtex) : fetch(form.getAttribute("data-bibtex"))
      .then(function (response) {
        if (!response.ok) throw new Error(response.status + " " + response.statusText);
        return response.json();
      })
      .then(function (data) { bibtex = data; return data; });
    ready.then(function (entries) {
      var text = matches.map(function (position) { return entries[position]; })
        .filter(function (entry) { return entry; }).join("\n\n");
      save(text, "topvenues-" + slug(q) + ".bib", "application/x-bibtex;charset=utf-8");
    }).catch(function (error) {
      status(T("Could not load BibTeX: ", "Não foi possível carregar o BibTeX: ") + error.message);
    }).then(function () { button.disabled = false; button.innerHTML = original; });
  }

  function csvCell(value) {
    var text = String(value === undefined || value === null ? "" : value);
    return /[",\n]/.test(text) ? '"' + text.replace(/"/g, '""') + '"' : text;
  }

  function downloadCsv() {
    var header = ["title", "authors", "venue", "year", "link", "dblp_key", "award"];
    var lines = [header.join(",")];
    matches.forEach(function (position) {
      var row = index.rows[position];
      lines.push([row[0], row[1], index.venues[row[2]], row[3], link(row), row[5], row[6]].map(csvCell).join(","));
    });
    save(lines.join("\n") + "\n", "topvenues-" + slug(query()) + ".csv", "text/csv;charset=utf-8");
  }

  function methodSentence() {
    var q = query(), sha = form.getAttribute("data-sha");
    var today = new Date().toISOString().slice(0, 10);
    var low = Math.min(q.from, q.to), high = Math.max(q.from, q.to);
    var scopeEn = q.scope === "top4" ? ", published at the Security top-4 (ACM CCS, IEEE S&P, USENIX Security, NDSS)"
      : q.scope === "one" ? ", published at " + index.venues[Number(q.venue)] : "";
    var scopePt = q.scope === "top4" ? ", publicados no top-4 de segurança (ACM CCS, IEEE S&P, USENIX Security, NDSS)"
      : q.scope === "one" ? ", publicados no " + index.venues[Number(q.venue)] : "";
    var yearsEn = low === Y0 && high === Y1 ? "" : ", from " + low + " to " + high;
    var yearsPt = low === Y0 && high === Y1 ? "" : ", de " + low + " a " + high;
    var whatEn = q.q ? "whose " + (q.field === "authors" ? "author list" : "title") + " contains “" + q.q + "”" : "";
    var whatPt = q.q ? "cujo " + (q.field === "authors" ? "campo de autores" : "título") + " contém “" + q.q + "”" : "";
    if (lang() === "pt") {
      return "Em " + today + ", consultamos o TopVenues v" + form.getAttribute("data-version") +
        " (perfil " + index.profile + "; snapshot SHA-256 " + sha + "), que reúne " + number(index.records) +
        " registros de " + index.venues.length + " veículos de " + Y0 + " a " + Y1 + ". Selecionamos os registros " +
        (whatPt || "") + scopePt + yearsPt + (q.award ? ", com prêmio de artigo registrado" : "") +
        ", o que resultou em " + number(matches.length) + " registros.";
    }
    return "On " + today + ", we queried TopVenues v" + form.getAttribute("data-version") +
      " (profile " + index.profile + "; snapshot SHA-256 " + sha + "), which holds " + number(index.records) +
      " records from " + index.venues.length + " venues, " + Y0 + " to " + Y1 + ". We selected the records " +
      (whatEn || "") + scopeEn + yearsEn + (q.award ? ", with a recorded paper award" : "") +
      ", which returned " + number(matches.length) + " records.";
  }

  function flash(button, text) {
    var original = button.innerHTML;
    button.textContent = text;
    setTimeout(function () { button.innerHTML = original; }, 1600);
  }

  function copy(text) {
    if (navigator.clipboard && window.isSecureContext) return navigator.clipboard.writeText(text);
    return Promise.reject(new Error("clipboard unavailable"));
  }

  function remember(q) {
    if (!window.history || !history.replaceState) return;
    var params = new URLSearchParams(location.search);
    ["q", "in", "scope", "venue", "from", "to", "award"].forEach(function (key) { params.delete(key); });
    if (!isEmpty(q)) {
      if (q.q) params.set("q", q.q);
      if (q.field !== "title") params.set("in", q.field);
      if (q.scope !== "all") params.set("scope", q.scope);
      if (q.scope === "one" && index) params.set("venue", index.venues[Number(q.venue)]);
      if (q.from !== Y0) params.set("from", q.from);
      if (q.to !== Y1) params.set("to", q.to);
      if (q.award) params.set("award", "1");
    }
    var search = params.toString();
    history.replaceState(null, "", location.pathname + (search ? "?" + search : "") + location.hash);
  }

  function apply(example) {
    field("q").value = example.q || "";
    field("field").value = example.field === "authors" ? "authors" : "title";
    form.querySelector('input[name="scope"][value="' + (example.scope || "all") + '"]').checked = true;
    field("from").value = String(example.from || Y0);
    field("to").value = String(example.to || Y1);
    field("award").checked = !!example.award;
    if (example.venue) {
      load().then(function () {
        var position = index.venues.indexOf(example.venue);
        if (position >= 0) field("venue").value = String(position);
        run();
      });
      return;
    }
    run();
  }

  function fromUrl() {
    var params = new URLSearchParams(location.search);
    if (!["q", "scope", "award", "from", "to", "venue"].some(function (key) { return params.has(key); })) return;
    apply({
      q: params.get("q") || "",
      field: params.get("in") || "title",
      scope: params.get("scope") || "all",
      venue: params.get("venue"),
      from: Number(params.get("from")) || Y0,
      to: Number(params.get("to")) || Y1,
      award: params.get("award") === "1"
    });
  }

  function localize() {
    var input = field("q");
    input.placeholder = input.getAttribute("data-ph-" + lang());
    Array.prototype.forEach.call(field("field").options, function (option) {
      option.textContent = option.getAttribute("data-" + lang());
    });
    if (index && !out.querySelector("[data-try-summary]").hidden) render(query());
  }

  var timer = null;
  form.addEventListener("input", function (event) {
    clearTimeout(timer);
    timer = setTimeout(run, event.target.name === "q" ? 220 : 0);
  });
  form.addEventListener("change", run);
  field("q").addEventListener("focus", function () { load().catch(function () {}); }, { once: true });
  document.querySelectorAll("[data-example]").forEach(function (button) {
    button.addEventListener("click", function () {
      apply(JSON.parse(button.getAttribute("data-example")));
      if (button.hasAttribute("data-go-try")) {
        document.getElementById("try").scrollIntoView({ behavior: "smooth", block: "start" });
      }
    });
  });
  out.querySelector("[data-try-more]").addEventListener("click", more);
  out.querySelector("[data-try-bib]").addEventListener("click", function (event) { downloadBibtex(event.currentTarget); });
  out.querySelector("[data-try-csv]").addEventListener("click", downloadCsv);
  out.querySelector("[data-try-method]").addEventListener("click", function (event) {
    var button = event.currentTarget, sentence = methodSentence();
    copy(sentence).then(function () { flash(button, T("Copied", "Copiado")); }, function () { window.prompt(T("Copy this sentence:", "Copie esta frase:"), sentence); });
  });
  document.addEventListener("tv-lang", localize);
  localize();
  fromUrl();
})();

/* Recipe clips: load and play only while visible; never autoplay for reduced motion. */
(function () {
  "use strict";
  var clips = document.querySelectorAll("video.clip");
  if (!clips.length) return;
  var still = window.matchMedia("(prefers-reduced-motion: reduce)").matches;
  function prime(video) {
    if (!video.src) { video.src = video.getAttribute("data-src"); }
  }
  if (still || !("IntersectionObserver" in window)) {
    clips.forEach(function (video) { video.controls = true; video.preload = "none"; video.addEventListener("play", function () { prime(video); }, { once: true }); prime(video); });
    return;
  }
  var observer = new IntersectionObserver(function (entries) {
    entries.forEach(function (entry) {
      var video = entry.target;
      if (entry.isIntersecting && video.offsetParent !== null) {
        prime(video);
        video.play().catch(function () { video.controls = true; });
      } else {
        video.pause();
      }
    });
  }, { threshold: 0.35 });
  clips.forEach(function (video) { observer.observe(video); });
  document.addEventListener("tv-lang", function () {
    clips.forEach(function (video) { observer.unobserve(video); observer.observe(video); });
  });
})();
