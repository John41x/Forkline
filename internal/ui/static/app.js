"use strict";

const $ = (id) => document.getElementById(id);

// Builds elements with textContent, so names from the server are never
// interpreted as HTML.
function el(tag, text, className) {
  const node = document.createElement(tag);
  if (text !== undefined) node.textContent = text;
  if (className) node.className = className;
  return node;
}

async function request(path, options) {
  let response;
  try {
    response = await fetch(path, options);
  } catch {
    throw new Error("The server is not responding.");
  }
  const body = response.status === 204 ? null : await response.json().catch(() => null);
  if (!response.ok) throw new Error(body?.error ?? `Request failed (${response.status}).`);
  return body;
}

const HISTORY_LIMIT = 50; // Matches the server.

let products = [];
// Open histories by branch key. They outlive the elements that show them.
const histories = new Map();
let rendered = "";

const historyKey = (product, branch) => JSON.stringify([product, branch]);

// Never throws. A failure keeps the commits already shown.
async function loadHistory(key, history) {
  const [product, branch] = JSON.parse(key).map(encodeURIComponent);
  const attempt = ++history.attempt;
  try {
    const { commits } = await request(`/v1/products/${product}/branches/${branch}/commits`);
    if (attempt !== history.attempt) return; // A newer request has taken over.
    history.commits = commits;
    history.error = "";
  } catch (err) {
    if (attempt !== history.attempt) return;
    history.error = `Could not load history: ${err.message}`;
  }
}

async function toggleHistory(key) {
  if (histories.delete(key)) {
    render();
    return;
  }
  const history = { commits: null, error: "", attempt: 0 };
  histories.set(key, history);
  render();
  await loadHistory(key, history);
  render();
}

function table(titles) {
  const node = el("table");
  const head = node.createTHead().insertRow();
  for (const title of titles) head.append(el("th", title));
  node.createTBody();
  return node;
}

function historyView({ commits, error }) {
  const view = el("div", undefined, "history");
  if (error) view.append(el("p", error, "error"));
  if (!commits) {
    if (!error) view.append(el("p", "Loading history"));
    return view;
  }
  const list = table(["Commit", "Parent", "Message", "Created"]);
  for (const commit of commits) {
    list.tBodies[0].insertRow().append(
      el("td", String(commit.id)),
      el("td", String(commit.parent_id ?? "none")),
      el("td", commit.message, "commit-message"),
      el("td", new Date(commit.created_at).toLocaleString()),
    );
  }
  view.append(list);
  if (commits.length === HISTORY_LIMIT) view.append(el("p", `Showing the latest ${HISTORY_LIMIT} commits.`));
  return view;
}

function branchTable(product, branches) {
  const node = table(["Branch", "Head commit", "Updated", ""]);
  const rows = node.tBodies[0];
  for (const branch of branches) {
    const key = historyKey(product, branch.name);
    const history = histories.get(key);

    const button = el("button", "History", "toggle");
    button.type = "button";
    button.dataset.key = key;
    button.setAttribute("aria-expanded", String(Boolean(history)));
    button.setAttribute("aria-label", `History of ${branch.name} in ${product}`);
    button.addEventListener("click", () => toggleHistory(key));

    const action = el("td");
    action.append(button);
    rows.insertRow().append(
      el("td", branch.name, "branch-name"),
      el("td", String(branch.head_commit_id)),
      el("td", new Date(branch.updated_at).toLocaleString()),
      action,
    );
    if (history) {
      const cell = rows.insertRow().insertCell();
      cell.colSpan = 4;
      cell.append(historyView(history));
    }
  }
  return node;
}

function render() {
  // Leaving an unchanged page alone avoids flicker and keeps text selections.
  const state = JSON.stringify([products, [...histories].map(([key, h]) => [key, h.commits, h.error])]);
  if (state === rendered) return;
  rendered = state;

  const focused = document.activeElement;
  const focusedKey = focused?.dataset.key;
  const focusVisible = focused?.matches(":focus-visible");
  renderProducts();
  if (focusedKey) {
    [...$("products").querySelectorAll("button[data-key]")]
      .find((button) => button.dataset.key === focusedKey)
      ?.focus({ preventScroll: true, focusVisible });
  }
}

function renderProducts() {
  if (products.length === 0) {
    $("products").replaceChildren(el("p", "No products yet. Create one to get started.", "empty"));
    return;
  }
  $("products").replaceChildren(...products.map((product) => {
    const section = el("section", undefined, "product");
    section.append(
      el("h3", product.name),
      product.branches.length ? branchTable(product.name, product.branches) : el("p", "No branches yet."),
    );
    return section;
  }));
}

async function refresh() {
  try {
    await request("/readyz");
    ({ products } = await request("/v1/products"));
    // Load before rendering, so the page changes once.
    await Promise.all([...histories].map(([key, history]) => loadHistory(key, history)));
    render();
    $("status").textContent = "Server and database connected";
    $("status").className = "ok";
  } catch (err) {
    $("status").textContent = `Problem: ${err.message}`;
    $("status").className = "bad";
  }
}

$("create").addEventListener("submit", async (event) => {
  event.preventDefault();
  const button = event.target.querySelector("button");
  button.disabled = true;
  $("message").textContent = "";
  try {
    await request("/v1/products", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ name: $("name").value.trim() }),
    });
    event.target.reset();
    await refresh();
  } catch (err) {
    $("message").textContent = err.message;
  } finally {
    button.disabled = false;
  }
});

async function poll() {
  await refresh();
  setTimeout(poll, 5000);
}
poll();
