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

const postJSON = (path, body) => request(path, {
  method: "POST",
  headers: { "Content-Type": "application/json" },
  body: JSON.stringify(body),
});

const HISTORY_LIMIT = 50; // Matches the server.

let products = [];
// Open histories by branch key. They outlive the elements that show them.
const histories = new Map();
// "New branch" forms by product. The same elements are reused on every render,
// so a half-typed name survives an update.
const branchForms = new Map();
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

function newBranchForm(product) {
  const name = el("input");
  name.name = "name";
  name.required = true;
  name.autocomplete = "off";
  name.spellcheck = false;
  const from = el("select");
  from.name = "from";
  const button = el("button", "Create");
  const message = el("p", undefined, "error");
  message.setAttribute("role", "alert");

  const nameLabel = el("label", "Branch name");
  nameLabel.append(name);
  const fromLabel = el("label", "Start from");
  fromLabel.append(from);
  const form = el("form", undefined, "field");
  form.append(nameLabel, fromLabel, button);

  form.addEventListener("submit", async (event) => {
    event.preventDefault();
    button.disabled = true;
    message.textContent = "";
    try {
      const body = { name: name.value.trim() };
      if (from.value) body.from = from.value;
      await postJSON(`/v1/products/${encodeURIComponent(product)}/branches`, body);
      name.value = "";
      await refresh();
    } catch (err) {
      message.textContent = err.message;
    } finally {
      button.disabled = false;
    }
  });

  const view = el("details", undefined, "new-branch");
  view.append(el("summary", "New branch"), form, message);
  return { view, from };
}

function branchForm(product) {
  if (!branchForms.has(product.name)) branchForms.set(product.name, newBranchForm(product.name));
  const { view, from } = branchForms.get(product.name);
  const names = product.branches.map((branch) => branch.name);
  const chosen = from.value;
  const options = [...names, ""];
  // Rebuilding would close an open list, so do it only when the branches change.
  if (JSON.stringify([...from.options].map((option) => option.value)) !== JSON.stringify(options)) {
    from.replaceChildren(...options.map((name) => new Option(name || "nothing (empty)", name)));
    from.value = names.includes(chosen) ? chosen : names[0] ?? "";
  }
  return view;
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
  if (focused?.isConnected) {
    focused.focus({ preventScroll: true, focusVisible });
  } else if (focusedKey) {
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
      branchForm(product),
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
    await postJSON("/v1/products", { name: $("name").value.trim() });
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
