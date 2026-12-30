// oxlint-disable effecttsgo/node-builtin-import -- Static CSP hash computed once for the fixed page.
import * as NodeCrypto from "node:crypto";

const script = `const p=new URLSearchParams(location.hash.slice(1)),title=p.get("title"),name=p.get("name"),secret=p.get("secret");
if(title!==null&&name&&name.length<=80&&title.length<=256&&/^[0-9a-f]{32}$/.test(secret)){
document.querySelector("h1").textContent=title?name+" shared “"+title+"” with you":name+" shared a thread with you";
const a=document.querySelector("#open");
a.href="noli://join#"+new URLSearchParams({address:location.hostname,title,name,secret});
a.hidden=false;
}`;
const hash = NodeCrypto.createHash("sha256").update(script).digest("base64");
export const inviteHeaders = {
  "content-type": "text/html; charset=utf-8",
  "cache-control": "no-store, no-transform",
  "x-noli-friends": "1",
  "referrer-policy": "no-referrer",
  "content-security-policy":
    "default-src 'none'; frame-ancestors 'none'; base-uri 'none'; form-action 'none'; style-src 'unsafe-inline'; script-src 'sha256-" +
    hash +
    "'",
};
export const invitation = `<!doctype html><html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1"><title>Shared thread · Noli</title>
<style>body{color-scheme:light dark;background:Canvas;color:CanvasText;font:16px/1.5 system-ui;margin:0;display:grid;min-height:100svh;place-items:center}main{width:min(88vw,32rem);overflow-wrap:anywhere}h1{font-size:1.75rem;line-height:1.25}a{color:inherit}#open{background:CanvasText;color:Canvas;padding:.6em 1em;border-radius:8px;text-decoration:none;margin-right:1em}p{margin:2em 0}</style>
<main><strong>Noli</strong><h1>Open the full invitation link</h1><p>You can read the thread and suggest messages. The owner decides what to send.</p><a id="open" hidden>Open in Noli</a><a href="https://github.com/Noli-HQ/noli/releases/latest">Get Noli</a></main><script>${script}</script></html>`;
