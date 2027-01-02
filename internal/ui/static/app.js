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
let loads = [];
// Open histories by branch key. They outlive the elements that show them.
const histories = new Map();
// "New branch" forms by product. The same elements are reused on every render,
// so a half-typed name survives an update.
const branchForms = new Map();
// The same goes for the contract and load forms.
const contractForms = new Map();
const loadForms = new Map();
const sendForms = new Map();
const getForms = new Map();
const compareForms = new Map();
const promoteForms = new Map();
const inputForms = new Map();
const releaseForms = new Map();
// What each product is made from.
let lineage = [];
// Quarantine details by load. A finished load does not change, so each is fetched once.
const quarantines = new Map();
// What caused the breach of a load, by load.
const causes = new Map();
let rendered = "";
let renderedLoads = "";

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

  const view = el("details", undefined, "panel");
  view.append(el("summary", "New branch"), form, message);
  return { view, from };
}

// Rebuilding would close an open list, so do it only when the branches change.
function setBranches(select, names, extra = []) {
  const values = [...names, ...extra];
  if (JSON.stringify([...select.options].map((option) => option.value)) === JSON.stringify(values)) return;
  const chosen = select.value;
  // An extra was only chosen if there was something else to choose.
  const kept = select.options.length > 1 ? values : names;
  select.replaceChildren(...values.map((name) => new Option(name || "nothing (empty)", name)));
  select.value = kept.includes(chosen) ? chosen : names[0] ?? "";
}

function branchForm(product) {
  if (!branchForms.has(product.name)) branchForms.set(product.name, newBranchForm(product.name));
  const { view, from } = branchForms.get(product.name);
  setBranches(from, product.branches.map((branch) => branch.name), [""]);
  return view;
}

const pretty = (contract) => JSON.stringify(contract, null, 2);

function newContractForm(product) {
  const path = `/v1/products/${encodeURIComponent(product)}/contract`;
  const summary = el("summary");
  const text = el("textarea");
  text.rows = 14;
  text.spellcheck = false;
  text.autocomplete = "off";
  const save = el("button", "Save contract");
  const example = el("button", "Use the shipment example", "toggle");
  example.type = "button";
  const message = el("p");
  message.setAttribute("role", "status");
  const say = (words, className = "") => {
    message.textContent = words;
    message.className = className;
  };

  const label = el("label", "Contract JSON");
  label.append(text);
  const buttons = el("div", undefined, "buttons");
  buttons.append(save, example);
  const help = el("p", '"quarantine_limit" sets the share of bad records in a batch that counts as ' +
    "a breach, e.g. 0.05 for 5%. It is 10% if left out.");
  const form = el("form");
  form.append(label, help, buttons);
  const view = el("details", undefined, "panel");
  view.append(summary, form, message);

  // id is the product's current contract, shown is the one the text came from.
  const state = { view, summary, text, id: null, shown: null, edited: false };

  state.load = async () => {
    if (!view.open || state.edited || state.id === null || state.id === state.shown) return;
    try {
      const version = await request(path);
      // The user may have typed, or saved a newer one, while this was on its way.
      if (state.edited || version.id < state.shown) return;
      text.value = pretty(version.contract);
      state.shown = version.id;
      say("");
    } catch (err) {
      say(`Could not load the contract: ${err.message}`, "error");
    }
  };
  view.addEventListener("toggle", state.load);
  text.addEventListener("input", () => {
    state.edited = true;
    say("");
  });

  example.addEventListener("click", async () => {
    example.disabled = true;
    try {
      text.value = pretty(await request("/v1/examples/shipment-contract"));
      state.edited = true;
      say("Example filled in. It is not saved yet.");
    } catch (err) {
      say(err.message, "error");
    } finally {
      example.disabled = false;
    }
  });

  form.addEventListener("submit", async (event) => {
    event.preventDefault();
    save.disabled = true;
    say("");
    try {
      const sent = text.value;
      const version = await request(path, {
        method: "PUT",
        headers: { "Content-Type": "application/json" },
        body: sent,
      });
      state.shown = version.id;
      if (text.value === sent) {
        text.value = pretty(version.contract);
        state.edited = false;
      }
      const switched = version.running_loads === 0 ? ""
        : ` Running loads that use it from their next batch: ${version.running_loads}.`;
      say(`Saved as contract ${version.id}.${switched}`, "ok");
      await refresh();
    } catch (err) {
      say(err.message, "error");
    } finally {
      save.disabled = false;
    }
  });

  return state;
}

function contractForm(product) {
  if (!contractForms.has(product.name)) contractForms.set(product.name, newContractForm(product.name));
  const form = contractForms.get(product.name);
  form.id = product.contract_id;
  form.summary.textContent = form.id === null ? "Contract (none yet)" : `Contract ${form.id}`;
  form.load();
  return form.view;
}

function numberInput(value, min, max, step = "1") {
  const input = el("input");
  input.type = "number";
  input.required = true;
  input.min = min;
  if (max !== undefined) input.max = max;
  input.step = step;
  input.value = value;
  return input;
}

function labelled(text, control) {
  const label = el("label", text);
  label.append(control);
  return label;
}

// Changes that no single record shows, for trying the drift check.
const DRIFTS = [
  ["", "none"],
  ["weight_converted_twice", "weights converted from pounds twice"],
  ["delivery_dates_lost", "half of the delivery dates missing"],
  ["one_carrier", "one carrier only"],
];

function newLoadForm(product) {
  const branch = el("select");
  const records = numberInput(100000, 1, 10000000);
  // Larger seeds would be rounded on their way into JSON.
  const seed = numberInput(1, 0, Number.MAX_SAFE_INTEGER);
  const percent = numberInput(5, 0, 100, "any");
  const drift = el("select");
  drift.append(...DRIFTS.map(([value, text]) => new Option(text, value)));
  const button = el("button", "Start load");
  const message = el("p", undefined, "error");
  message.setAttribute("role", "alert");

  const form = el("form", undefined, "field");
  form.append(
    labelled("Branch", branch),
    labelled("Records", records),
    labelled("Seed", seed),
    labelled("Records with faults (%)", percent),
    labelled("Drift", drift),
    button,
  );
  form.addEventListener("submit", async (event) => {
    event.preventDefault();
    button.disabled = true;
    message.textContent = "";
    try {
      const path = `/v1/products/${encodeURIComponent(product)}/branches/${encodeURIComponent(branch.value)}/loads`;
      await postJSON(path, {
        records: Number(records.value),
        seed: Number(seed.value),
        fault_rate: Number(percent.value) / 100,
        drift: drift.value,
      });
      await poll();
    } catch (err) {
      message.textContent = err.message;
    } finally {
      button.disabled = false;
    }
  });

  const view = el("details", undefined, "panel");
  view.append(el("summary", "Load sample data"), form, message);
  return { view, branch };
}

function loadForm(product) {
  if (!loadForms.has(product.name)) loadForms.set(product.name, newLoadForm(product.name));
  const { view, branch } = loadForms.get(product.name);
  setBranches(branch, product.branches.map((b) => b.name));
  return view;
}

function newSendForm(product) {
  const branch = el("select");
  const file = el("input");
  file.type = "file";
  file.required = true;
  file.accept = ".ndjson,.jsonl,.json,.txt";
  const button = el("button", "Send file");
  const message = el("p", undefined, "error");
  message.setAttribute("role", "alert");

  const form = el("form", undefined, "field");
  form.append(labelled("Branch", branch), labelled("File", file), button);
  form.addEventListener("submit", async (event) => {
    event.preventDefault();
    button.disabled = true;
    message.textContent = "";
    try {
      const path = `/v1/products/${encodeURIComponent(product)}/branches/${encodeURIComponent(branch.value)}/records`;
      // The file itself is the body, so it is not read into memory first.
      await request(path, { method: "POST", body: file.files[0] });
      file.value = "";
      await poll();
    } catch (err) {
      message.textContent = err.message;
    } finally {
      button.disabled = false;
    }
  });

  const view = el("details", undefined, "panel");
  view.append(
    el("summary", "Send your own data"),
    el("p", "One JSON record per line, checked against the contract."),
    form,
    message,
  );
  return { view, branch };
}

function sendForm(product) {
  if (!sendForms.has(product.name)) sendForms.set(product.name, newSendForm(product.name));
  const { view, branch } = sendForms.get(product.name);
  setBranches(branch, product.branches.map((b) => b.name));
  return view;
}

function fileSize(bytes) {
  if (bytes < 1024) return `${bytes} B`;
  const [unit, factor] = bytes < 1024 ** 2 ? ["KiB", 1024] : ["MiB", 1024 ** 2];
  return `${(bytes / factor).toLocaleString(undefined, { maximumFractionDigits: 1 })} ${unit}`;
}

function filesView({ commit_id, rows, files }) {
  const view = el("div", undefined, "history");
  view.append(el("p", `Commit ${commit_id}, rows: ${rows.toLocaleString()}.`));
  if (files.length === 0) return view;
  const list = table(["File", "Rows", "Size", ""]);
  for (const file of files) {
    const name = el("td", file.hash.slice(0, 12));
    name.title = file.hash;
    const link = el("a", "Download");
    link.href = file.url;
    link.download = `${file.hash}.parquet`;
    link.setAttribute("aria-label", `Download file ${file.hash.slice(0, 12)}`);
    const action = el("td");
    action.append(link);
    list.tBodies[0].insertRow().append(
      name,
      el("td", file.rows.toLocaleString()),
      el("td", fileSize(file.size_bytes)),
      action,
    );
  }
  view.append(list);
  return view;
}

function newGetForm(product) {
  const branch = el("select");
  const button = el("button", "List files");
  const message = el("p", undefined, "error");
  message.setAttribute("role", "alert");
  const output = el("div");

  const form = el("form", undefined, "field");
  form.append(labelled("Branch", branch), button);
  form.addEventListener("submit", async (event) => {
    event.preventDefault();
    // Both disabled, so the answer is always for the branch that is shown.
    button.disabled = branch.disabled = true;
    message.textContent = "";
    output.replaceChildren();
    try {
      const path = `/v1/products/${encodeURIComponent(product)}/branches/${encodeURIComponent(branch.value)}/files`;
      output.append(filesView(await request(path)));
    } catch (err) {
      message.textContent = err.message;
    } finally {
      button.disabled = branch.disabled = false;
    }
  });
  branch.addEventListener("change", () => {
    output.replaceChildren();
    message.textContent = "";
  });

  const view = el("details", undefined, "panel");
  view.append(el("summary", "Get data"), form, message, output);
  return { view, branch };
}

function getForm(product) {
  if (!getForms.has(product.name)) getForms.set(product.name, newGetForm(product.name));
  const { view, branch } = getForms.get(product.name);
  setBranches(branch, product.branches.map((b) => b.name));
  return view;
}

const count = (n) => n.toLocaleString();

function rowList(title, rows, total) {
  const view = el("div");
  view.append(el("h4", title));
  const list = el("ul", undefined, "rows");
  for (const row of rows) {
    const text = row.map((v) => `${v.column}: ${v.text}${v.truncated ? " (cut short)" : ""}`).join(", ");
    list.append(el("li", text || "every value is empty"));
  }
  view.append(list);
  if (total > rows.length) view.append(el("p", `Showing ${rows.length} of ${count(total)}.`));
  return view;
}

function comparisonView(result) {
  const view = el("div", undefined, "history");
  const { from, to, files, columns } = result;
  view.append(el("p", `${from.branch} (commit ${from.commit_id}) compared with ${to.branch} (commit ${to.commit_id})`));
  const changed = files.removed + files.added > 0;
  view.append(el("p", `Files: ${count(files.shared)} shared, ${count(files.removed)} removed, ${count(files.added)} added.` +
    (changed ? " Only rows of the changed files were read." : "")));
  if (result.rows_removed + result.rows_added + columns.length === 0) {
    view.append(el("p", "No differences."));
    return view;
  }
  view.append(el("p", `Rows removed: ${count(result.rows_removed)}. Rows added: ${count(result.rows_added)}.`));
  if (columns.length > 0) {
    const list = table(["Column", "Before", "After"]);
    const types = (names) => names.join(", ") || "not there";
    for (const column of columns) {
      list.tBodies[0].insertRow().append(
        el("td", column.name, "branch-name"),
        el("td", types(column.before)),
        el("td", types(column.after)),
      );
    }
    view.append(list);
  }
  if (result.removed.length > 0) view.append(rowList("Removed rows", result.removed, result.rows_removed));
  if (result.added.length > 0) view.append(rowList("Added rows", result.added, result.rows_added));
  return view;
}

const DRIFT_TEXT = {
  nulls: "empty values",
  distinct: "number of different values",
  distribution: "spread of values",
};

const decimal = (n, digits = 1) => n.toLocaleString(undefined, { maximumFractionDigits: digits });
const percentage = (share) => `${decimal(100 * share)}%`;

// What one column looks like on one side, one fact per line.
function statsCell(column, stats) {
  const cell = el("td");
  const line = (text) => cell.append(el("div", text));
  line(`Empty: ${stats.rows ? percentage(stats.nulls / stats.rows) : "no rows"}`);
  if (column.sample_rows) line(`Different values: ${decimal(stats.distinct)}`);
  // Whole numbers stay text, as large ones would be rounded.
  const shown = (text) => (column.type === "int64" ? text : decimal(Number(text), 3));
  if (stats.quantiles.length) line(`5% / middle / 95%: ${stats.quantiles.map(shown).join(" / ")}`);
  if (stats.true_share !== null) line(`True: ${percentage(stats.true_share)}`);
  return cell;
}

function driftView(result) {
  const view = el("div", undefined, "history");
  const { from, to, columns, unmatched } = result;
  if (result.rows_new === 0) {
    view.append(el("p", `${to.branch} has no files that ${from.branch} lacks, so there is nothing to check.`));
    return view;
  }
  if (result.rows_before === 0) {
    view.append(el("p", `${from.branch} has no rows, so there is nothing to compare the new data with.`));
    return view;
  }
  view.append(el("p", `${count(result.rows_new)} new rows in ${to.branch} (commit ${to.commit_id}) ` +
    `checked against all ${count(result.rows_before)} rows of ${from.branch} (commit ${from.commit_id}).`));
  const drifted = columns.filter((column) => column.drift.length > 0);
  view.append(drifted.length === 0 ? el("p", "No drift found.", "ok")
    : el("p", `Drift in ${drifted.map((column) => column.name).join(", ")}.`, "error"));
  if (unmatched.length > 0) {
    view.append(el("p", `Not checked, as only one side has them: ${unmatched
      .map(({ name, type, new: isNew }) => `${name} (${type}, ${isNew ? "new" : "old"} data)`).join(", ")}.`));
  }
  if (columns.length === 0) return view;
  const list = table(["Column", "Result", "Before", "New data"]);
  // Drifted columns first. Sorting keeps the order by name otherwise.
  for (const column of columns.toSorted((a, b) => (b.drift.length > 0) - (a.drift.length > 0))) {
    const outcome = el("td");
    for (const kind of column.drift) outcome.append(el("div", `Changed: ${DRIFT_TEXT[kind] ?? kind}`, "error"));
    if (column.drift.length === 0) outcome.append("same");
    if (column.gap !== null) outcome.append(el("div", `Largest gap: ${percentage(column.gap)}`));
    if (column.sample_rows) outcome.append(el("div", `Different values per ${count(column.sample_rows)} rows`));
    list.tBodies[0].insertRow().append(
      el("td", column.name, "branch-name"),
      outcome,
      statsCell(column, column.before),
      statsCell(column, column.new),
    );
  }
  const scroll = el("div", undefined, "scroll");
  scroll.tabIndex = 0;
  scroll.setAttribute("role", "group");
  scroll.setAttribute("aria-label", "Drift by column");
  scroll.append(list);
  view.append(scroll);
  return view;
}

function newCompareForm(product) {
  const before = el("select");
  const after = el("select");
  const button = el("button", "Compare rows");
  const driftButton = el("button", "Check for drift");
  const message = el("p");
  message.setAttribute("role", "status");
  const output = el("div");

  const form = el("form", undefined, "field");
  form.append(labelled("Before", before), labelled("After", after), button, driftButton);
  form.addEventListener("submit", async (event) => {
    event.preventDefault();
    const [route, show] = event.submitter === driftButton ? ["drift", driftView] : ["diff", comparisonView];
    // Disabled until the answer is here, so answers cannot arrive out of order.
    button.disabled = driftButton.disabled = true;
    message.className = "";
    message.textContent = "Comparing";
    output.replaceChildren();
    try {
      const query = new URLSearchParams({ from: before.value, to: after.value });
      output.append(show(await request(`/v1/products/${encodeURIComponent(product)}/${route}?${query}`)));
      message.textContent = "";
    } catch (err) {
      message.className = "error";
      message.textContent = err.message;
    } finally {
      button.disabled = driftButton.disabled = false;
    }
  });

  const view = el("details", undefined, "panel");
  view.append(el("summary", "Compare branches"), form, message, output);
  return { view, before, after, untouched: true };
}

function compareForm(product) {
  if (!compareForms.has(product.name)) compareForms.set(product.name, newCompareForm(product.name));
  const form = compareForms.get(product.name);
  const names = product.branches.map((b) => b.name);
  setBranches(form.before, names);
  setBranches(form.after, names);
  // Comparing a branch with itself is no use, so start with two different ones.
  if (form.untouched && names.length > 1) {
    form.after.value = names[1];
    form.untouched = false;
  }
  return form.view;
}

const STAGES = ["dev", "uat", "prod"]; // Matches the server.

const CHECKS = {
  history: "Nothing in the target is lost",
  breaches: "No load with a breach",
  columns: "Columns kept",
  drift: "No drift",
  releases: "No release that caused a breach",
};

function checksTable(checks) {
  const list = table(["Check", "Result", "Details"]);
  for (const check of checks) {
    const details = el("td");
    details.append(...check.details.map((text) => el("div", text)));
    list.tBodies[0].insertRow().append(
      el("td", CHECKS[check.name] ?? check.name),
      el("td", check.status, check.status === "failed" ? "error" : ""),
      details,
    );
  }
  return list;
}

function promotionsView(promotions) {
  const view = el("div");
  if (promotions.length === 0) return view;
  view.append(el("h4", "Past promotions"));
  const list = table(["When", "Move", "Commits", "Went ahead because"]);
  for (const promotion of promotions) {
    const why = el("td", promotion.reason || "all checks passed or had nothing to compare", "commit-message");
    const failed = promotion.checks.filter((check) => check.status === "failed");
    if (failed.length > 0) why.append(el("div", `Overruled: ${failed.map((check) => check.name).join(", ")}`, "error"));
    list.tBodies[0].insertRow().append(
      el("td", new Date(promotion.created_at).toLocaleString()),
      el("td", `${promotion.source} to ${promotion.target}`),
      el("td", `${promotion.from_commit} to ${promotion.to_commit}`),
      why,
    );
  }
  view.append(list);
  return view;
}

function newPromoteForm(product) {
  const path = `/v1/products/${encodeURIComponent(product)}`;
  const source = el("select");
  const button = el("button", "Check");
  const message = el("p");
  message.setAttribute("role", "status");
  const say = (words, className = "") => {
    message.textContent = words;
    message.className = className;
  };
  const output = el("div");
  const past = el("div");
  const hint = el("p", "Data goes from dev to uat to prod. Create branches with these names to promote.");
  const form = el("form", undefined, "field");
  form.append(labelled("Promote from", source), button);
  const view = el("details", undefined, "panel");
  view.append(el("summary", "Promote"), hint, form, message, output, past);

  const loadPast = async () => {
    try {
      past.replaceChildren(promotionsView((await request(`${path}/promotions`)).promotions));
    } catch (err) {
      past.replaceChildren(el("p", `Could not load past promotions: ${err.message}`, "error"));
    }
  };
  view.addEventListener("toggle", () => {
    if (view.open) loadPast();
  });

  // Sends the commits that were shown, so the server refuses if either branch has moved since.
  const promoteForm = (plan) => {
    const failed = plan.checks.filter((check) => check.status === "failed");
    if (failed.some((check) => check.required)) {
      return el("p", `This cannot be promoted: ${plan.target} would lose data.`, "error");
    }
    const reason = el("input");
    reason.required = true;
    reason.maxLength = 500;
    reason.autocomplete = "off";
    const go = el("button", failed.length ? "Promote anyway" : `Promote to ${plan.target}`);
    const confirm = el("form", undefined, "field");
    if (failed.length) confirm.append(labelled("Reason to go ahead", reason));
    confirm.append(go);
    confirm.addEventListener("submit", async (event) => {
      event.preventDefault();
      go.disabled = button.disabled = true;
      say("Checking again and promoting");
      try {
        const done = await postJSON(`${path}/promotions`, {
          source: plan.source,
          source_commit: plan.source_commit,
          target_commit: plan.target_commit,
          reason: failed.length ? reason.value : "",
        });
        output.replaceChildren();
        say(`${done.target} is now at commit ${done.to_commit}.`, "ok");
        await Promise.all([loadPast(), refresh()]);
      } catch (err) {
        say(err.message, "error");
      } finally {
        go.disabled = button.disabled = false;
      }
    });
    return confirm;
  };

  form.addEventListener("submit", async (event) => {
    event.preventDefault();
    button.disabled = true;
    say("Checking");
    output.replaceChildren();
    try {
      const plan = await request(`${path}/promotion-plan?${new URLSearchParams({ source: source.value })}`);
      say("");
      if (plan.up_to_date) {
        output.append(el("p", `${plan.target} already has everything in ${plan.source}.`));
        return;
      }
      const list = el("ul", undefined, "rows");
      for (const commit of plan.commits) list.append(el("li", `${commit.id}: ${commit.message}`));
      const plain = el("div", undefined, "history");
      plain.append(
        el("p", `${plan.source} (commit ${plan.source_commit}) to ${plan.target} (commit ${plan.target_commit}): ` +
          `new rows: ${count(plan.rows_added)}, new files: ${count(plan.files_added)}.`),
        checksTable(plan.checks),
        el("h4", plan.commit_count > plan.commits.length
          ? `Newest ${plan.commits.length} of ${count(plan.commit_count)} commits` : "Commits"),
        list,
        promoteForm(plan),
      );
      output.append(plain);
    } catch (err) {
      say(err.message, "error");
    } finally {
      button.disabled = false;
    }
  });
  // A plan for another branch must not stay beside the new choice.
  source.addEventListener("change", () => {
    output.replaceChildren();
    say("");
  });
  return { view, source, form, hint };
}

function promoteForm(product) {
  if (!promoteForms.has(product.name)) promoteForms.set(product.name, newPromoteForm(product.name));
  const { view, source, form, hint } = promoteForms.get(product.name);
  const names = product.branches.map((b) => b.name);
  const sources = STAGES.slice(0, -1).filter((stage, i) => names.includes(stage) && names.includes(STAGES[i + 1]));
  setBranches(source, sources);
  form.hidden = sources.length === 0;
  hint.hidden = sources.length > 0;
  return view;
}

// "total: weight, pieces; id: key" as columns by column. The server says what is wrong with it.
function parseColumns(text) {
  const columns = new Map();
  for (const part of text.split(";")) {
    if (!part.trim()) continue;
    const colon = part.indexOf(":");
    const name = (colon < 0 ? part : part.slice(0, colon)).trim();
    const from = colon < 0 ? [] : part.slice(colon + 1).split(",").map((s) => s.trim()).filter(Boolean);
    columns.set(name, [...(columns.get(name) ?? []), ...from]);
  }
  return Object.fromEntries(columns);
}

const columnsText = (columns) => Object.entries(columns ?? {})
  .map(([column, from]) => `${column} from ${from.join(", ")}`)
  .join("; ") || "all columns";

function newInputsForm(product) {
  const list = el("div");
  const upstream = el("select");
  upstream.required = true;
  const columns = el("input");
  columns.autocomplete = "off";
  columns.placeholder = "total_weight: weight_kg, pieces; id: shipment_id";
  const button = el("button", "Add input");
  const message = el("p", undefined, "error");
  message.setAttribute("role", "alert");
  const form = el("form", undefined, "field");
  form.append(labelled("Made from", upstream), labelled("Columns", columns), button);
  const help = el("p", "Columns are written as column: upstream columns; leave empty if not known.");
  const view = el("details", undefined, "panel");
  view.append(el("summary", "Inputs"), list, form, help, message);
  const state = { view, upstream, form, help, list, inputs: [], shown: "" };

  // Sends the whole new list. One change at a time, so that none undoes another.
  const save = async (inputs) => {
    const buttons = () => [button, ...list.querySelectorAll("button")];
    if (button.disabled) return false;
    for (const b of buttons()) b.disabled = true;
    message.textContent = "";
    try {
      const saved = await request(`/v1/products/${encodeURIComponent(product)}/inputs`, {
        method: "PUT",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ inputs }),
      });
      state.inputs = saved.inputs;
      await refresh();
      return true;
    } catch (err) {
      message.textContent = err.message;
      return false;
    } finally {
      for (const b of buttons()) b.disabled = false;
    }
  };
  state.remove = (name) => save(state.inputs.filter((input) => input.product !== name));

  form.addEventListener("submit", async (event) => {
    event.preventDefault();
    const added = { product: upstream.value, columns: parseColumns(columns.value) };
    if (await save([...state.inputs, added])) columns.value = "";
  });
  return state;
}

function inputsForm(product) {
  if (!inputForms.has(product.name)) inputForms.set(product.name, newInputsForm(product.name));
  const state = inputForms.get(product.name);
  state.inputs = lineage.find((p) => p.name === product.name)?.inputs ?? [];
  const shown = JSON.stringify(state.inputs);
  if (shown !== state.shown) {
    state.shown = shown;
    const rows = table(["Made from", "Columns", ""]);
    for (const input of state.inputs) {
      const remove = el("button", "Remove", "toggle");
      remove.type = "button";
      remove.setAttribute("aria-label", `Remove input ${input.product}`);
      remove.addEventListener("click", () => state.remove(input.product));
      const action = el("td");
      action.append(remove);
      rows.tBodies[0].insertRow().append(
        el("td", input.product, "branch-name"),
        el("td", columnsText(input.columns), "commit-message"),
        action,
      );
    }
    state.list.replaceChildren(state.inputs.length ? rows : el("p", "No inputs."));
  }
  const others = products.map((p) => p.name)
    .filter((name) => name !== product.name && !state.inputs.some((input) => input.product === name));
  setBranches(state.upstream, others);
  state.form.hidden = state.help.hidden = others.length === 0;
  return state.view;
}

const releaseColumns = (columns) => columns?.join(", ") ?? "not said";

function newReleaseForm(product) {
  const path = `/v1/products/${encodeURIComponent(product)}/deployments`;
  const branch = el("select");
  branch.required = true;
  const version = el("input");
  version.required = true;
  version.maxLength = 200;
  version.autocomplete = "off";
  const columns = el("input");
  columns.autocomplete = "off";
  columns.placeholder = "weight_kg, pieces";
  const button = el("button", "Record release");
  const message = el("p");
  message.setAttribute("role", "status");
  const list = el("div");
  const form = el("form", undefined, "field");
  form.append(labelled("Branch", branch), labelled("Version", version), labelled("Columns it changes", columns), button);
  const view = el("details", undefined, "panel");
  view.append(
    el("summary", "Releases"),
    el("p", "Record each release of the code that makes this data. Loads started after it count as made by it. " +
      "Leave the columns empty if you are not sure what it changes."),
    form, message, list,
  );

  const showList = async () => {
    try {
      const { deployments } = await request(path);
      const rows = table(["When", "Branch", "Version", "Columns it changes"]);
      for (const d of deployments) {
        rows.tBodies[0].insertRow().append(
          el("td", new Date(d.created_at).toLocaleString()),
          el("td", d.branch),
          el("td", d.version, "commit-message"),
          el("td", releaseColumns(d.columns), "commit-message"),
        );
      }
      list.replaceChildren(deployments.length ? rows : el("p", "No releases."));
    } catch (err) {
      list.replaceChildren(el("p", `Could not load the releases: ${err.message}`, "error"));
    }
  };
  view.addEventListener("toggle", () => {
    if (view.open) showList();
  });
  form.addEventListener("submit", async (event) => {
    event.preventDefault();
    button.disabled = true;
    const names = columns.value.split(",").map((name) => name.trim()).filter(Boolean);
    try {
      const done = await postJSON(path, {
        branch: branch.value, version: version.value, ...(names.length ? { columns: names } : {}),
      });
      message.textContent = `Recorded ${done.version} on ${done.branch}.`;
      message.className = "ok";
      version.value = columns.value = "";
      await showList();
    } catch (err) {
      message.textContent = err.message;
      message.className = "error";
    } finally {
      button.disabled = false;
    }
  });
  return { view, branch };
}

function releaseForm(product) {
  if (!releaseForms.has(product.name)) releaseForms.set(product.name, newReleaseForm(product.name));
  const { view, branch } = releaseForms.get(product.name);
  setBranches(branch, product.branches.map((b) => b.name));
  return view;
}

function newRows(load) {
  if (load.state === "running") return "pending";
  const added = load.added.toLocaleString();
  return load.state === "succeeded" && load.added < load.valid ? `${added} (rest was there)` : added;
}

function timeTaken({ started_at, finished_at }) {
  if (!finished_at) return "pending";
  const seconds = (new Date(finished_at) - new Date(started_at)) / 1000;
  return `${seconds.toLocaleString(undefined, { maximumFractionDigits: 2 })} s`;
}

const RULES = {
  malformed: "not valid JSON",
  unexpected: "column not in the contract",
  missing: "missing",
  null: "empty (null)",
  type: "wrong type",
  range: "out of range",
  not_allowed: "value not allowed",
};

// Unknown columns past a limit are counted together, under no name.
const columnName = ({ column, rule }) => column || (rule === "unexpected" ? "other columns" : "whole record");

const violationText = (violation) => `${columnName(violation)}: ${RULES[violation.rule] ?? violation.rule}`;

// The contracts a load used, with where each began and the first bad batch under it.
function contractsCell(load) {
  const cell = el("td", undefined, "contracts");
  if (load.contracts.length === 0) cell.append(String(load.contract_id));
  for (const [i, use] of load.contracts.entries()) {
    const from = i === 0 ? "" : ` from record ${(use.first_record + 1).toLocaleString()}`;
    cell.append(el("div", `${use.contract_id}${from}`));
    if (!use.breach) continue;
    const { first_record, read, quarantined } = use.breach;
    const percent = (100 * quarantined / read).toLocaleString(undefined, { maximumFractionDigits: 1 });
    cell.append(el("div", `Breach at record ${(first_record + 1).toLocaleString()}: ` +
      `${percent}% of the batch quarantined, mostly ${violationText(use.breach)}`, "error"));
  }
  if (load.state === "succeeded" && load.contracts.some((use) => use.breach)) {
    const button = el("button", "Find cause", "toggle");
    button.type = "button";
    button.dataset.load = `cause-${load.id}`;
    button.setAttribute("aria-expanded", String(Boolean(causes.get(load.id)?.open)));
    button.setAttribute("aria-label", `Find the cause of the breach of load ${load.id}`);
    button.addEventListener("click", () => toggleCause(load.id));
    cell.append(button);
  }
  return cell;
}

const OUTCOMES = {
  cause: "Changed first",
  followed: "Changed because of its input",
  unchanged: "No change",
  unrelated: "Cannot matter here",
  unknown: "Cannot tell",
};

function causeView({ data, error }) {
  const view = el("div", undefined, "detail");
  if (error) view.append(el("p", `Could not find the cause: ${error}`, "error"));
  if (!data) {
    if (!error) view.append(el("p", "Looking for the cause"));
    return view;
  }
  const { release } = data;
  view.append(el("h4", {
    found: release && `Caused by release ${release.version} of ${release.product}`,
    ambiguous: "More than one possible cause, so no release is blamed",
    none: "No release explains this",
  }[data.status]));
  view.append(el("p", (data.last_good_load_id
    ? `The last good load was ${data.last_good_load_id}, and the first bad one ${data.onset_load_id}.`
    : `The first bad load was ${data.onset_load_id}, with no good one before it.`)));
  if (data.contract_changes.length > 0) {
    view.append(el("p", "The contract changed in between, which can also be the cause."));
  }
  const list = table(["Product", "Release", "Result", "Why"]);
  for (const finding of data.findings) {
    const why = el("td", undefined, "commit-message");
    why.append(...finding.details.map((text) => el("div", text)));
    list.tBodies[0].insertRow().append(
      el("td", finding.product),
      el("td", finding.release?.version ?? "no new release", "commit-message"),
      el("td", OUTCOMES[finding.outcome] ?? finding.outcome),
      why,
    );
  }
  view.append(list);
  return view;
}

// Looks afresh each time it is opened, as the inputs of the products may have been corrected.
async function toggleCause(id) {
  const detail = { open: !causes.get(id)?.open, data: null, error: "" };
  causes.set(id, detail);
  renderLoads();
  if (!detail.open) return;
  try {
    detail.data = await request(`/v1/loads/${id}/blame`, { method: "POST" });
  } catch (err) {
    detail.error = err.message;
  }
  renderLoads();
}

function quarantineView({ data, error }) {
  const view = el("div", undefined, "detail");
  if (error) view.append(el("p", `Could not load the records: ${error}`, "error"));
  if (!data) {
    if (!error) view.append(el("p", "Loading records"));
    return view;
  }
  const reasons = table(["Column", "Problem", "Records"]);
  for (const reason of data.reasons) {
    reasons.tBodies[0].insertRow().append(
      el("td", columnName(reason)),
      el("td", RULES[reason.rule] ?? reason.rule),
      el("td", reason.records.toLocaleString()),
    );
  }
  const records = table(["Record", "Problems", "Content"]);
  records.className = "records";
  for (const record of data.records) {
    const problems = el("td");
    problems.append(...record.violations.map((v) => el("div", violationText(v))));
    records.tBodies[0].insertRow().append(
      el("td", (record.position + 1).toLocaleString()),
      problems,
      el("td", record.truncated ? `${record.text} (cut short)` : record.text, "content"),
    );
  }
  view.append(reasons, records);
  if (data.quarantined > data.records.length) {
    view.append(el("p", `Showing the first ${data.records.length} of ${data.quarantined.toLocaleString()}.`));
  }
  return view;
}

async function toggleQuarantine(id) {
  if (!quarantines.has(id)) quarantines.set(id, { open: false, loading: false, data: null, error: "" });
  const detail = quarantines.get(id);
  detail.open = !detail.open;
  const fetchNow = detail.open && !detail.data && !detail.loading;
  if (fetchNow) {
    detail.loading = true;
    detail.error = "";
  }
  renderLoads();
  if (!fetchNow) return;
  try {
    detail.data = await request(`/v1/loads/${id}/quarantine`);
  } catch (err) {
    detail.error = err.message;
  }
  detail.loading = false;
  renderLoads();
}

function quarantinedCell(load) {
  const cell = el("td", load.quarantined.toLocaleString());
  if (load.state !== "succeeded" || load.quarantined === 0) return cell;
  const button = el("button", "View", "toggle");
  button.type = "button";
  button.dataset.load = load.id;
  button.setAttribute("aria-expanded", String(Boolean(quarantines.get(load.id)?.open)));
  button.setAttribute("aria-label", `Quarantined records of load ${load.id}`);
  button.addEventListener("click", () => toggleQuarantine(load.id));
  cell.append(" ", button);
  return cell;
}

// Separate from render(), so that a running load does not rebuild the products and their forms.
function renderLoads() {
  const state = JSON.stringify([loads, [...quarantines].map(([id, q]) => [id, q.open, Boolean(q.data), q.error]), [...causes]]);
  if (state === renderedLoads) return;
  renderedLoads = state;

  const focusedLoad = document.activeElement?.dataset.load;
  const focusVisible = document.activeElement?.matches(":focus-visible");

  $("loads").hidden = loads.length === 0;
  const list = table(["Load", "Product / branch", "State", "Read", "Valid", "Quarantined", "New rows", "Commit", "Time", "Contract"]);
  for (const load of loads) {
    const status = el("td", load.state, load.state === "failed" ? "state error" : "state");
    if (load.error) status.append(el("p", load.error, "error"));
    list.tBodies[0].insertRow().append(
      el("td", String(load.id)),
      el("td", `${load.product} / ${load.branch}`),
      status,
      el("td", load.read.toLocaleString()),
      el("td", load.valid.toLocaleString()),
      quarantinedCell(load),
      el("td", newRows(load)),
      el("td", String(load.commit_id ?? (load.state === "running" ? "pending" : "none"))),
      el("td", timeTaken(load)),
      contractsCell(load),
    );
    const detail = quarantines.get(load.id);
    if (detail?.open) {
      const cell = list.tBodies[0].insertRow().insertCell();
      cell.colSpan = 10;
      cell.className = "detail-cell";
      cell.append(quarantineView(detail));
    }
    const cause = causes.get(load.id);
    if (cause?.open) {
      const cell = list.tBodies[0].insertRow().insertCell();
      cell.colSpan = 10;
      cell.className = "detail-cell";
      cell.append(causeView(cause));
    }
  }
  // The scrolling container stays, so its position and focus survive an update.
  $("load-list").replaceChildren(list);
  if (focusedLoad) {
    $("load-list").querySelector(`button[data-load="${focusedLoad}"]`)?.focus({ preventScroll: true, focusVisible });
  }
}

function render() {
  // Leaving an unchanged page alone avoids flicker and keeps text selections.
  const state = JSON.stringify([products, lineage, [...histories].map(([key, h]) => [key, h.commits, h.error])]);
  if (state === rendered) return;
  rendered = state;

  const focused = document.activeElement;
  const focusedKey = focused?.dataset.key;
  const focusVisible = focused?.matches(":focus-visible");
  // Moving a textarea to a new section would scroll it back to the top.
  const scrolled = [...contractForms.values()].map(({ text }) => [text, text.scrollTop]);
  renderProducts();
  for (const [text, top] of scrolled) text.scrollTop = top;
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
      contractForm(product),
      inputsForm(product),
    );
    if (product.branches.length) {
      section.append(loadForm(product), sendForm(product), getForm(product), compareForm(product), promoteForm(product),
        releaseForm(product));
    }
    return section;
  }));
}

async function refresh() {
  try {
    await request("/readyz");
    // Loads first: a load seen as finished is then already in the branches read after it.
    ({ loads } = await request("/v1/loads"));
    ({ products } = await request("/v1/products"));
    ({ products: lineage } = await request("/v1/lineage"));
    // Load before rendering, so the page changes once.
    await Promise.all([...histories].map(([key, history]) => loadHistory(key, history)));
    renderLoads();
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

let timer;
let polling = false;
let pollAgain = false;

// Calling this while it runs asks for one more round, so there is only ever one chain.
async function poll() {
  if (polling) {
    pollAgain = true;
    return;
  }
  clearTimeout(timer);
  polling = true;
  do {
    pollAgain = false;
    await refresh();
  } while (pollAgain);
  polling = false;
  timer = setTimeout(poll, loads.some((load) => load.state === "running") ? 500 : 5000);
}
poll();
