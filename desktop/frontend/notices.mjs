import { readFileSync, writeFileSync } from "node:fs";

const notices = ["katex", "mermaid"].map((name) => {
  const notice = readFileSync(`node_modules/${name}/LICENSE`, "utf8");
  return `${name}\n\n${notice}`;
});
writeFileSync("bundle/renderer-licenses.txt", notices.join("\n"));
