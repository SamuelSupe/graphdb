import "./styles.css";
import { drawNetwork } from "./network.js";
import { setupDocs } from "./docs.js";

const zh = document.documentElement.lang === "zh-CN";
const graph = document.querySelector(".network");
if (graph) drawNetwork(graph);
const switcher = document.querySelector("[data-version-link]");
const destination = switcher.href;
const sections = switcher.dataset.versionLink.split(" ");
function keepSection() {
  const hash = location.hash;
  switcher.href = destination;
  if (hash && sections.some((id) => "#" + encodeURIComponent(id) === hash || "#" + id === hash))
    switcher.href += hash;
}
keepSection();
window.addEventListener("hashchange", keepSection);

const theme = document.querySelector(".theme");
const root = document.documentElement;
const media = window.matchMedia("(prefers-color-scheme: dark)");
function applyTheme(value) {
  root.dataset.theme = value;
  theme.setAttribute("aria-pressed", String(value === "dark"));
}
function systemTheme() {
  try {
    if (localStorage.getItem("ggraphdb-theme")) return;
  } catch {}
  applyTheme(media.matches ? "dark" : "light");
}
if (root.dataset.theme) applyTheme(root.dataset.theme);
else systemTheme();
media.addEventListener("change", systemTheme);
theme.addEventListener("click", () => {
  applyTheme(root.dataset.theme === "dark" ? "light" : "dark");
  try {
    localStorage.setItem("ggraphdb-theme", root.dataset.theme);
  } catch {}
});

function closeMenus() {
  document.querySelectorAll("[aria-expanded=true]").forEach((button) => {
    button.setAttribute("aria-expanded", "false");
    document.getElementById(button.getAttribute("aria-controls")).classList.remove("open");
  });
}
document.addEventListener("click", (event) => {
  const button = event.target.closest("button[aria-expanded]");
  const wasOpen = button?.getAttribute("aria-expanded") === "true";
  if (event.target.closest(".sidebar summary")) return;
  closeMenus();
  if (button && !wasOpen) {
    button.setAttribute("aria-expanded", "true");
    document.getElementById(button.getAttribute("aria-controls")).classList.add("open");
  }
});
document.addEventListener("keydown", (e) => {
  if (e.key === "Escape") closeMenus();
});

const tabs = document.querySelectorAll(".query-options button");
tabs.forEach((tab) =>
  tab.addEventListener("click", () => {
    tabs.forEach((button) => {
      button.setAttribute("aria-pressed", String(button === tab));
      document.getElementById(button.getAttribute("aria-controls")).hidden = button !== tab;
    });
  }),
);

const notice = document.createElement("div");
notice.setAttribute("role", "status");
document.body.append(notice);
let timeout;
document.addEventListener("click", async (e) => {
  const button = e.target.closest(".copy");
  if (!button) return;
  const code = button.closest(".workbench,.code-block").querySelector("pre:not([hidden] *) code");
  try {
    await navigator.clipboard.writeText(code.textContent);
    button.classList.add("copied");
    setTimeout(() => button.classList.remove("copied"), 1800);
    notice.textContent = zh ? "已复制代码" : "Code copied";
  } catch {
    window.getSelection().selectAllChildren(code);
    notice.textContent = zh ? "已选中代码，请手动复制" : "Code selected. Copy it manually.";
  }
  notice.className = "notice";
  clearTimeout(timeout);
  timeout = setTimeout(() => {
    notice.textContent = "";
    notice.className = "";
  }, 2000);
});

if (document.querySelector(".finder")) setupDocs(zh);
