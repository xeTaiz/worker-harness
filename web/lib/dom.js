// Small DOM helpers shared by the user and admin pages. Text is always set via
// textContent; nothing here parses HTML.

export function h(tag, props = {}, ...children) {
  const element = document.createElement(tag);
  for (const [key, value] of Object.entries(props)) {
    if (value == null || value === false) continue;
    if (key === "class") element.className = value;
    else if (key === "text") element.textContent = value;
    else if (key.startsWith("on")) element.addEventListener(key.slice(2), value);
    else if (key in element && typeof value !== "string") element[key] = value;
    else element.setAttribute(key, value === true ? "" : value);
  }
  for (const child of children.flat()) {
    if (child == null || child === false) continue;
    element.append(child instanceof Node ? child : document.createTextNode(String(child)));
  }
  return element;
}

export function badge(label, tone) {
  return h("span", { class: `badge ${tone ?? ""}`, text: label });
}

export function section(title, ...children) {
  return h("section", { class: "panel" }, h("h2", { text: title }), ...children);
}

export function muted(text) {
  return h("p", { class: "muted", text });
}

export function table(headings, rows) {
  return h("div", { class: "table-scroll" },
    h("table", { class: "data-table" },
      h("thead", {}, h("tr", {}, headings.map((text) => h("th", { scope: "col", text })))),
      h("tbody", {}, rows.map((row) => h("tr", {}, row.map((cell) => h("td", {}, cell ?? "—")))))));
}

/** Button that disables itself while its async action runs and reports failures. */
export function button(label, action, { kind = "", onError } = {}) {
  const control = h("button", { type: "button", class: `btn ${kind}`, text: label });
  control.addEventListener("click", async () => {
    control.disabled = true;
    try { await action(); }
    catch (error) { (onError ?? showError)(error); }
    finally { control.disabled = false; }
  });
  return control;
}

export function field(label, name, { type = "text", value, required, choices, ...rest } = {}) {
  let input;
  if (choices) {
    input = h("select", { name, required }, choices.map(([key, text]) => h("option", { value: key, text })));
    if (value != null) input.value = value;
  } else if (type === "textarea") {
    input = h("textarea", { name, required, ...rest });
    if (value != null) input.value = value;
  } else {
    input = h("input", { name, type, required, ...rest });
    if (type === "checkbox") input.checked = Boolean(value);
    else if (value != null) input.value = value;
  }
  return h("label", { class: type === "checkbox" ? "field check" : "field" }, h("span", { text: label }), input);
}

/** Form whose submit runs `onSubmit(values, form)`; checkboxes become booleans. */
export function form(fields, submitLabel, onSubmit) {
  const submit = h("button", { type: "submit", class: "btn primary", text: submitLabel });
  const element = h("form", { class: "form-grid" }, fields, submit);
  element.addEventListener("submit", async (event) => {
    event.preventDefault();
    const values = {};
    for (const control of element.elements) {
      if (!control.name) continue;
      values[control.name] = control.type === "checkbox" ? control.checked : control.value;
    }
    submit.disabled = true;
    try { await onSubmit(values, element); }
    catch (error) { showError(error); }
    finally { submit.disabled = false; }
  });
  return element;
}

export async function copyText(text) {
  if (navigator.clipboard && window.isSecureContext) {
    await navigator.clipboard.writeText(text);
    return;
  }
  const area = h("textarea", { readonly: true, style: "position:fixed;opacity:0" });
  area.value = text;
  document.body.append(area);
  area.select();
  const copied = document.execCommand("copy");
  area.remove();
  if (!copied) throw new Error("Copy is unavailable in this browser.");
}

/** Read-only monospace value with a copy button (tokens, commands, codes). */
export function copyBlock(value, { warning } = {}) {
  const status = h("span", { class: "muted", "aria-live": "polite" });
  return h("div", { class: "copy-block" },
    warning ? h("p", { class: "warning", text: warning }) : null,
    h("pre", { class: "mono", text: value }),
    h("div", { class: "row" },
      button("Copy", async () => { await copyText(value); status.textContent = "Copied"; }),
      status));
}

export function showNotice(message, isError = false) {
  const target = document.getElementById("notice");
  target.textContent = message;
  target.classList.toggle("hidden", !message);
  target.classList.toggle("error", isError);
}

export function showError(error) {
  showNotice(error?.message ?? String(error), true);
}
