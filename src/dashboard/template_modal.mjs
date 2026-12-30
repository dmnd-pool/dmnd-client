import assert from "node:assert/strict";

const original = {
  template_id: 418,
  height: 942560,
  received_at: 100,
  transactions: [{ txid: "a".repeat(64), weight: 800, vsize: 200 }],
};
const next = { template_id: 419, height: 942561, received_at: 105 };
let recent = { templates: [original], active_declaration: 418 };
let detailRequests = 0;
let now = 100;
Date.now = () => now * 1000;

globalThis.fetch = async (path) => {
  // Keep dashboard startup pending. Only run the template actions.
  if (path === "/api/capabilities") return new Promise(() => {});
  if (path === "/api/templates/recent") {
    if (!recent) return new Response(null, { status: 503 });
    return Response.json({ success: true, data: recent });
  }
  assert.equal(path, "/api/templates/418");
  detailRequests++;
  return Response.json({ success: true, data: original });
};

let click;
const modal = {};
const description = {};
const warning = { hidden: true };
globalThis.localStorage = { getItem: () => "sample" };
globalThis.window = {
  location: { pathname: "/dashboard/overview" },
  addEventListener() {},
  setTimeout() {},
};
globalThis.requestAnimationFrame = () => {};
globalThis.document = {
  documentElement: { dataset: {} },
  addEventListener(type, listener) {
    if (type === "click") click = listener;
  },
  createElement: () => ({}),
  querySelectorAll: () => [],
  querySelector(selector) {
    if (selector === "#toast-root") return { append() {} };
    if (selector === "#modal-root") return modal;
    if (selector === "#modal-root .modal-description") return description;
    if (
      selector === "#template-stale" &&
      modal.innerHTML?.includes('id="template-stale"')
    )
      return warning;
    return null;
  },
};

await import("../../frontend/app.js");
function press(selector, dataset) {
  return click({
    target: { closest: (key) => (key === selector ? { dataset } : null) },
  });
}
const refresh = () => press("[data-action]", { action: "refresh-templates" });
await refresh();
await press("[data-template-open]", { templateOpen: "418" });
await new Promise(setImmediate);
assert.ok(modal.innerHTML.includes(original.transactions[0].txid));
assert.equal(warning.hidden, true);

// Either the candidate list or the active declaration can keep it current.
recent = { templates: [], active_declaration: 418 };
await refresh();
assert.equal(warning.hidden, true);
recent = { templates: [original], active_declaration: null };
await refresh();
assert.equal(warning.hidden, true);
recent = null;
await refresh();
assert.equal(warning.hidden, true);

now += 5;
recent = { templates: [next], active_declaration: 419 };
await refresh();
assert.equal(warning.hidden, false, "The previous template needs a warning");
assert.match(description.textContent, /received 5s ago/);

now += 5;
await refresh();
assert.equal(warning.hidden, false);
assert.match(description.textContent, /received 10s ago/);
recent = null;
await refresh();
assert.equal(warning.hidden, false);
assert.ok(modal.innerHTML.includes(original.transactions[0].txid));
assert.equal(detailRequests, 1);
