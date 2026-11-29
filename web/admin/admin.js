// Admin pages: users, groups, storages. Needs an admin web session.
// Pages load on mount and after each change; they do not poll, so open
// editors and drafts survive.
import { badge, button, copyBlock, field, form, h, muted, section, showNotice, table } from "../lib/dom.js";
import { nowSeconds, relativeTime } from "../lib/format.js";
import { installTokenView, inviteView, STORAGE_NAME_PATTERN, storageMarkerCommand, storagesJsonEntry, USERNAME_MAX_LENGTH, USERNAME_PATTERN, verificationSummary } from "../lib/models.js";
import { startShell } from "../lib/shell.js";

const enc = encodeURIComponent;
const HOUR = 3600;

function checklist(name, items, selected) {
  return h("fieldset", { class: "checklist" },
    items.length ? items.map(([id, label]) => h("label", { class: "check" },
      h("input", { type: "checkbox", name, value: id, checked: selected.has(id) }), h("span", { text: label })))
      : muted("Nothing to choose."));
}

function checkedValues(container, name) {
  return [...container.querySelectorAll(`input[name="${name}"]:checked`)].map((input) => input.value);
}

function userActions(api, user, me, reload, output) {
  const base = `/admin/users/${enc(user.id)}`;
  const patch = async (body) => { await api(base, { method: "PATCH", body }); await reload(); };
  const resetForm = form([
    field("New password", "password", { type: "password", required: true, minlength: 12, maxlength: 1024, autocomplete: "new-password" }),
  ], "Set password", async (values, element) => {
    try { await api(`${base}/password`, { method: "POST", body: { password: values.password } }); }
    finally { element.reset(); }
    showNotice(`Password for ${user.username} reset; their browser sessions were revoked.`);
  });
  const inviteForm = form([
    field("Valid for (hours)", "ttl_hours", { type: "number", value: 24, min: 1, max: 720, required: true }),
  ], "Create invite", async (values) => {
    const invite = inviteView(await api(`${base}/invites`, {
      method: "POST", body: { ttl_seconds: Math.round(Number(values.ttl_hours) * HOUR) },
    }), nowSeconds());
    output.replaceChildren(h("p", { text: `Invite for ${user.username}, ${invite.expires}` }),
      copyBlock(invite.code, { warning: "One-time code, shown once. The user redeems it with the client's enroll command." }));
  });
  const isSelf = user.id === me.id;
  return h("div", { class: "row" },
    button(user.disabled ? "Enable" : "Disable", async () => {
      if (confirm(`${user.disabled ? "Enable" : "Disable"} ${user.username}?`)) await patch({ disabled: !user.disabled });
    }, { kind: user.disabled ? "" : "danger" }),
    isSelf ? null : button(user.is_admin ? "Remove admin" : "Make admin", async () => {
      if (confirm(`Change administrator status of ${user.username}?`)) await patch({ is_admin: !user.is_admin });
    }),
    h("details", {}, h("summary", { text: "Reset password" }), resetForm),
    h("details", {}, h("summary", { text: "Invite" }), inviteForm));
}

function mountUsers({ api, view, session, isCurrent }) {
  const output = h("div");
  const list = h("div", {}, muted("Loading users…"));
  const reload = async () => {
    const users = await api("/admin/users");
    if (!isCurrent()) return;
    const now = nowSeconds();
    list.replaceChildren(table(["User", "Display name", "Role", "State", "Created", "Actions"], users.map((user) => [
      user.username, user.display_name, user.is_admin ? badge("admin", "warn") : "user",
      user.disabled ? badge("disabled", "bad") : badge("active", "ok"), relativeTime(user.created_at, now),
      userActions(api, user, session.user, reload, output),
    ])));
  };
  view.append(section("Users",
    form([
      field("Username", "username", { required: true, maxlength: USERNAME_MAX_LENGTH, pattern: USERNAME_PATTERN, autocomplete: "off" }),
      field("Display name", "display_name", { required: true, maxlength: 100 }),
      field("Initial password (optional; use an invite otherwise)", "password", { type: "password", minlength: 12, maxlength: 1024, autocomplete: "new-password" }),
      field("Administrator", "is_admin", { type: "checkbox" }),
    ], "Create user", async (values, element) => {
      const body = { username: values.username.toLowerCase(), display_name: values.display_name, is_admin: values.is_admin };
      if (values.password) body.password = values.password;
      try { await api("/admin/users", { method: "POST", body }); }
      finally { element.reset(); }
      showNotice(`User ${body.username} created with a personal group.`);
      await reload();
    }),
    output, list));
  return reload().then(() => null);
}

function groupEditor(api, group, users, storages, reload, output) {
  const memberIds = new Set(group.members.map((member) => member.id));
  const storageIds = new Set(group.storages.map((storage) => storage.id));
  const members = checklist("user_ids", users.map((user) => [user.id, user.username]), memberIds);
  const required = checklist("storage_ids", storages.map((storage) => [storage.id, storage.name]), storageIds);
  const base = `/admin/groups/${enc(group.id)}`;
  return h("div", { class: "row" },
    group.kind === "personal" ? null : h("details", {}, h("summary", { text: "Members" }), members,
      button("Save members", async () => {
        await api(`${base}/members`, { method: "PUT", body: { user_ids: checkedValues(members, "user_ids") } });
        await reload();
      })),
    h("details", {}, h("summary", { text: "Required storages" }), required,
      button("Save storages", async () => {
        await api(`${base}/storages`, { method: "PUT", body: { storage_ids: checkedValues(required, "storage_ids") } });
        await reload();
      })),
    group.kind === "personal" ? null : button("Install command", async () => {
      const token = installTokenView(await api(`${base}/install-tokens`, { method: "POST", body: { ttl_seconds: HOUR } }), nowSeconds());
      output.replaceChildren(h("p", { text: `Installer for group ${group.name}, ${token.expires}` }),
        copyBlock(token.command, { warning: "Run on the GPU host as the account that should own the worker. Single-use." }));
    }));
}

function mountGroups({ api, view, isCurrent }) {
  const output = h("div");
  const list = h("div", {}, muted("Loading groups…"));
  const reload = async () => {
    const [groups, users, storages] = await Promise.all([api("/admin/groups"), api("/admin/users"), api("/admin/storages")]);
    if (!isCurrent()) return;
    list.replaceChildren(table(["Group", "Kind", "Tailnet tag", "Members", "Required storages", "Actions"], groups.map((group) => [
      group.name, badge(group.kind, `kind-${group.kind}`), h("code", { text: group.tailnet_tag }),
      group.members.map((member) => member.username).join(", ") || "—",
      group.storages.map((storage) => storage.name).join(", ") || "—",
      groupEditor(api, group, users, storages, reload, output),
    ])));
  };
  view.append(section("Worker groups",
    muted("A named group gets its own Tailnet tag; members may use and reorder its workers."),
    form([field("Name", "name", { required: true, pattern: "[a-z0-9-]{2,32}", maxlength: 32 })], "Create group", async (values, element) => {
      await api("/admin/groups", { method: "POST", body: { name: values.name } });
      element.reset();
      await reload();
    }),
    output, list));
  return reload().then(() => null);
}

function verificationResult(verification) {
  const summary = verificationSummary(verification);
  return h("div", {},
    h("p", { class: summary.ok ? "ok" : "warning", text: summary.verdict }),
    summary.rows.length ? table(["Worker", "Role", "Path", "Result"], summary.rows.map((row) => [
      row.worker, row.role, row.path, badge(row.detail, row.ok ? "ok" : "bad"),
    ])) : null);
}

function storageRow(api, storage) {
  const root = h("input", { type: "text", placeholder: "/mnt/share", "aria-label": `Share root for ${storage.name}` });
  const command = h("pre", { class: "mono", text: storageMarkerCommand(storage.id, "") });
  const entry = h("pre", { class: "mono", text: storagesJsonEntry(storage.name, "") });
  root.addEventListener("input", () => {
    command.textContent = storageMarkerCommand(storage.id, root.value);
    entry.textContent = storagesJsonEntry(storage.name, root.value);
  });
  const result = h("div");
  return [
    h("div", {}, h("strong", { text: storage.name }), muted(storage.description || "")),
    h("code", { text: storage.container_path }),
    h("div", {}, h("code", { text: storage.id }),
      h("details", {}, h("summary", { text: "Marker and mount instructions" }),
        h("p", { text: `On each host, the share root must contain ${storage.marker} whose first line is the storage id:` }),
        root, command,
        h("p", { text: `Workers must see it at ${storage.container_path}: the entry in ~/.config/wh-worker/storages.json needs "name" exactly "${storage.name}" (the installer writes it):` }),
        entry)),
    h("div", {}, button("Verify writes", async () => {
      result.replaceChildren(muted("Writing probe and waiting for readers (up to 30 s)…"));
      try { result.replaceChildren(verificationResult(await api(`/admin/storages/${enc(storage.id)}/verify`, { method: "POST" }))); }
      catch (error) { result.replaceChildren(h("p", { class: "warning", text: error.message })); }
    }), result),
  ];
}

function mountStorages({ api, view, isCurrent }) {
  const list = h("div", {}, muted("Loading storages…"));
  const reload = async () => {
    const storages = await api("/admin/storages");
    if (!isCurrent()) return;
    list.replaceChildren(storages.length ? table(["Storage", "Container path", "Marker", "Write verification"], storages.map((storage) => storageRow(api, storage)))
      : muted("No storages."));
  };
  view.append(section("Storages",
    muted("A storage is a shared filesystem identified by a marker file at its root. Every worker sees it at /data/<name>, whatever the host mount path."),
    form([
      field("Name", "name", { required: true, pattern: STORAGE_NAME_PATTERN, maxlength: 64, title: "lowercase letters, digits, _ and -; becomes /data/<name> on workers" }),
      field("Description", "description", { maxlength: 200 }),
    ], "Create storage", async (values, element) => {
      await api("/admin/storages", { method: "POST", body: { name: values.name, description: values.description } });
      element.reset();
      await reload();
    }),
    list));
  return reload().then(() => null);
}

startShell({
  fallback: "users",
  signedInFallback: "users",
  routes: {
    users: { label: "Users", auth: "admin", mount: mountUsers },
    groups: { label: "Groups", auth: "admin", mount: mountGroups },
    storages: { label: "Storages", auth: "admin", mount: mountStorages },
  },
});
