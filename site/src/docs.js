function rank(docs, query) {
  const terms = query.toLowerCase().trim().split(/\s+/);
  if (!terms[0]) return docs.slice(0, 6).map(({ path, label }) => ({ path, label }));
  const matches = [];
  for (const { label, path, sections } of docs) {
    for (const { id, heading, text } of sections) {
      const title = label.toLowerCase(),
        subtitle = heading.toLowerCase(),
        body = text.toLowerCase();
      let weight = 0;
      for (const term of terms) {
        if (!id && title.includes(term)) weight += title === term ? 20 : 12;
        else if (subtitle.includes(term)) weight += 8;
        else if (body.includes(term)) weight += 2;
        else if (title.includes(term)) weight++;
        else {
          weight = 0;
          break;
        }
      }
      if (!weight) continue;
      const start = Math.max(0, body.indexOf(terms[0]) - 32);
      const snippet = (start ? "…" : "") + text.slice(start, start + 130);
      matches.push({ path: path + (id ? "#" + id : ""), label, heading, snippet, weight });
    }
  }
  return matches.sort((a, b) => b.weight - a.weight).slice(0, 24);
}

export function setupDocs(zh) {
  if (!/Mac|iPhone|iPad/.test(navigator.platform)) {
    document.querySelectorAll(".search kbd").forEach((key) => (key.textContent = "Ctrl K"));
  }
  const dialog = document.querySelector(".finder");
  const input = dialog.querySelector("input");
  const results = dialog.querySelector(".results");
  let docs, selected;
  function show() {
    if (!docs) return;
    const matches = rank(docs, input.value);
    results.replaceChildren();
    if (!matches.length)
      results.textContent = zh
        ? "没有匹配的内容，请换个关键词。"
        : "No matches. Try another keyword.";
    for (const match of matches) {
      const link = document.createElement("a");
      link.href = match.path;
      const heading = document.createElement("strong");
      heading.textContent = match.label + (match.heading ? "  ›  " + match.heading : "");
      link.append(heading);
      if (match.snippet) {
        const text = document.createElement("small");
        text.textContent = match.snippet;
        link.append(text);
      }
      results.append(link);
    }
    selected = results.firstElementChild;
    selected?.classList.add("chosen");
    results.scrollTop = 0;
  }

  async function open() {
    if (dialog.open) return;
    input.value = "";
    dialog.showModal();
    input.focus();
    if (!docs) {
      results.textContent = zh ? "正在加载文档…" : "Loading docs…";
      try {
        const url = import.meta.env.BASE_URL + (zh ? "zh/" : "") + "docs/search.json";
        const response = await fetch(url);
        if (!response.ok) throw new Error("Search index unavailable");
        docs = await response.json();
      } catch {
        results.textContent = zh
          ? "暂时无法加载文档，请关闭后重试。"
          : "Could not load docs. Close and retry.";
        return;
      }
    }
    show();
  }
  document
    .querySelectorAll("[data-search]")
    .forEach((button) => button.addEventListener("click", open));
  document.addEventListener("keydown", (e) => {
    if ((e.metaKey || e.ctrlKey) && e.key.toLowerCase() === "k") {
      e.preventDefault();
      open();
    }
  });
  dialog.querySelector("button").onclick = () => dialog.close();
  dialog.addEventListener("click", (e) => {
    if (e.target === dialog || e.target.closest("a")) dialog.close();
  });
  input.addEventListener("input", show);
  input.addEventListener("keydown", (e) => {
    if (e.isComposing || !selected) return;
    if (e.key === "Enter") selected.click();
    if (!["ArrowDown", "ArrowUp"].includes(e.key)) return;
    e.preventDefault();
    selected.classList.remove("chosen");
    selected =
      e.key === "ArrowDown"
        ? selected.nextElementSibling || results.firstElementChild
        : selected.previousElementSibling || results.lastElementChild;
    selected.classList.add("chosen");
    selected.scrollIntoView({ block: "nearest" });
  });

  const current = document.querySelector(".sidebar [aria-current]");
  if (!current) return;
  const side = document.querySelector(".sidebar");
  side.scrollTop = Math.max(0, current.offsetTop - side.clientHeight * 0.4);
  const outline = document.querySelector(".outline");
  const links = [...outline.querySelectorAll("a:not(.back)")];
  const headings = links.map((link) =>
    document.getElementById(decodeURIComponent(link.hash.slice(1))),
  );
  let last;
  function markSection() {
    const index = headings.findLastIndex((node) => node?.getBoundingClientRect().top < 160);
    const next = links[index];
    if (next === last) return;
    last?.removeAttribute("aria-current");
    next?.setAttribute("aria-current", "location");
    if (
      next &&
      outline.clientHeight &&
      (next.offsetTop < outline.scrollTop ||
        next.offsetTop + next.clientHeight > outline.scrollTop + outline.clientHeight)
    ) {
      outline.scrollTop = next.offsetTop - outline.clientHeight * 0.3;
    }
    last = next;
  }
  markSection();
  window.addEventListener("scroll", markSection, { passive: true });
}
