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

function branchTable(branches) {
  const table = el("table");
  const head = table.createTHead().insertRow();
  for (const title of ["Branch", "Head commit", "Updated"]) head.append(el("th", title));
  const rows = table.createTBody();
  for (const branch of branches) {
    const row = rows.insertRow();
    row.append(
      el("td", branch.name),
      el("td", String(branch.head_commit_id)),
      el("td", new Date(branch.updated_at).toLocaleString()),
    );
  }
  return table;
}

function renderProducts(products) {
  if (products.length === 0) {
    $("products").replaceChildren(el("p", "No products yet. Create one to get started.", "empty"));
    return;
  }
  $("products").replaceChildren(...products.map((product) => {
    const section = el("section", undefined, "product");
    section.append(
      el("h3", product.name),
      product.branches.length ? branchTable(product.branches) : el("p", "No branches yet."),
    );
    return section;
  }));
}

async function refresh() {
  try {
    await request("/readyz");
    const { products } = await request("/v1/products");
    renderProducts(products);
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
