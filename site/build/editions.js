import { execFileSync } from "node:child_process";
import { readFileSync } from "node:fs";

export const base = "/graphdb/";
export const repo = "https://github.com/SamuelSupe/graphdb";

// Read published material without changing the developer's checkout.
export function snapshot(ref, file) {
  return execFileSync("git", ["show", ref + ":" + file], {
    encoding: "utf8",
    maxBuffer: 4 * 1024 * 1024,
  });
}

function edition(ref, prefix, names) {
  const read =
    ref === "main" ? (file) => readFileSync("../" + file, "utf8") : (file) => snapshot(ref, file);
  const version = read("VERSION").trim();
  const home = (zh) => base + prefix + (zh ? "zh/" : "");
  return {
    ref,
    version,
    read,
    home,
    major: version.split(".")[0] + ".x",
    name: (zh) => names[+zh],
    help: (zh) => home(zh) + "docs/",
    release: repo + "/releases/tag/v" + version,
  };
}

export const local = edition("main", "", ["Local disk", "本地磁盘版"]);
export const object = edition("v3.3.0", "v3/", ["Object storage", "对象存储版"]);
export const editions = [local, object];
export const other = (current) => (current === object ? local : object);
