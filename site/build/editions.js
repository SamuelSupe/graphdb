import { execFileSync } from "node:child_process";
import { readFileSync } from "node:fs";

export const base = "/graphdb/";
export const origin = "https://samuelsupe.github.io";
export const repo = "https://github.com/SamuelSupe/graphdb";

// Read published material without changing the developer's checkout.
export function snapshot(ref, file) {
  return execFileSync("git", ["show", ref + ":" + file], {
    encoding: "utf8",
    maxBuffer: 4 * 1024 * 1024,
  });
}

export function entry(zh, prefix = "") {
  return base + prefix + (zh ? "zh/" : "");
}

function edition(ref, prefix, names, docsPrefix = prefix) {
  const read =
    ref === "main" ? (file) => readFileSync("../" + file, "utf8") : (file) => snapshot(ref, file);
  const version = read("VERSION").trim();
  const home = (zh) => entry(zh, prefix);
  return {
    ref,
    version,
    read,
    home,
    major: version.split(".")[0] + ".x",
    name: (zh) => names[+zh],
    help: (zh) => home(zh) + "docs/",
    // Keep existing deep links independent of the version shown at the directory URL.
    docsRoot: (zh) => entry(zh, docsPrefix) + "docs/",
    release: repo + "/releases/tag/v" + version,
  };
}

export const local = edition("main", "v2/", ["Local disk", "本地磁盘版"], "");
export const object = edition("v3.3.0", "v3/", ["Object storage", "对象存储版"]);
export const editions = [local, object];
export const other = (current) => (current === object ? local : object);
