// Drawings of the screens a person meets on the way. The numbers match the instructions beside them.

const dot = (n) => `<i class="dot">${n}</i>`;
const phone = (inside, kind = "") => `<div class="phone ${kind}"><div class="glass">${inside}</div></div>`;
const scene = (...parts) => `<div class="scene">${parts.join("")}</div>`;

function computer(system, title, side, pane) {
  const lights = system === "mac" ? "<i></i><i></i><i></i>" : "";
  return scene(`<div class="window ${system === "mac" ? "" : "pc"}"><header>${lights}<span>${title}</span></header>
    <div class="cols"><div class="side">${side}</div><div class="pane">${pane}</div></div></div>`);
}

const program = (system) => (system === "mac" ? "Finder" : "Apple Devices");
const tabs = (system) => (system === "mac" ? `<p class="tabs"><span>General</span><span>Music</span><span>Photos</span></p>` : "");
const sidebar = (system) => (system === "mac" ? `<p>Desktop</p><p>Downloads</p><p class="hit">iPhone${dot(1)}</p>` : `<p class="hit">iPhone${dot(1)}</p><p>General</p><p>Music</p><p>Photos</p>`);

export const pictures = {
  app: () => scene(`<div class="qr"><img src="app-qr.svg" alt=""><p>f-droid.org/packages/<br>com.github.tmo1.sms_ie</p></div>`),

  save: () => scene(
    phone(`<b>SMS Import / Export</b><div class="tight"><p class="pill hit">Export Messages${dot(2)}</p><p class="pill">Import Messages</p>
      <p class="pill">Export Call Log</p><p class="pill">Import Call Log</p><p class="pill">Export Contacts</p><p class="pill">Import Contacts</p>
      <p class="pill no">Wipe Messages</p></div>`, "two"),
    phone(`<b>Downloads</b><p class="entry" style="margin-top:150px">messages.zip</p><p class="pill hit">Save${dot(3)}</p>`, "two")),

  file: () => scene(laptop("<b>messages.zip</b>")),

  airdrop: () => scene(
    phone(`<b>Files</b><p class="pill">messages.zip${dot(1)}</p><p class="pill">Share</p><p class="pill hit">Quick Share${dot(2)}</p><p class="pill">Your Mac${dot(3)}</p>`, "two"),
    laptop("messages.zip")),

  stick: () => scene(
    phone(`<b>Save to</b><p class="pill">Downloads</p><p class="pill hit">USB drive${dot(2)}</p><p class="pill">Save</p>`, "two"),
    laptop("messages.zip")),

  cable: () => scene(
    phone(`<b>Use USB for</b><p class="pill hit">File Transfer${dot(2)}</p><p class="pill">USB tethering</p><p class="pill">No data transfer</p>`, "two"),
    laptop("Internal storage<br>Download<br><b>messages.zip</b>")),

  backup: ({ system }) => computer(system, program(system), sidebar(system), `${tabs(system)}
    <p><b>Backups</b></p><p class="pick">Back up all of the data on your iPhone to this ${system === "mac" ? "Mac" : "computer"}</p>
    <p class="tick">Encrypt local backup${dot(2)}</p><p class="keys"><span class="key hit">Back Up Now${dot(3)}</span><span class="key">Restore Backup…</span></p>`),

  access: () => computer("mac", "Privacy &amp; Security", `<p>General</p><p>Privacy</p>`, `<p>Files &amp; Folders</p>
    <p class="entry"><b>Full Disk Access</b>${dot(1)}</p><p class="row">green2blue <i class="on"></i>${dot(2)}</p>`),

  before: () => crossing(full, "", ""),
  crossing: () => crossing(full, "", `<i class="fly"></i>`.repeat(4)),
  arrived: () => crossing(full, full, ""),

  findmy: () => scene(phone(`<b>Find My</b><p class="row">Find My iPhone <i class="off"></i>${dot(3)}</p><p class="row">Find My network</p>
    <p class="row">Send Last Location</p>`, "iphone")),

  restore: ({ system, name }) => computer(system, program(system), sidebar(system), `${tabs(system)}
    <p class="keys"><span class="key">Back Up Now</span><span class="key hit">Restore Backup…${dot(2)}</span></p>
    <div class="sheet"><p>Backup</p><p class="entry">${name}${dot(3)}</p><p>Password</p><p class="entry">••••••</p>
    <p class="keys end"><span class="key">Cancel</span><span class="key hit">Restore${dot(4)}</span></p></div>`),

  messages: () => scene(phone(`<b>Messages</b><div class="talk"><p>Did you feed the cat?</p><p class="me">Yes, twice!</p>
    <p>🐈 thank you</p><p class="me">Dinner on Friday?</p><p>Gladly. At seven?</p></div>`, "iphone")),
};

const full = `<div class="talk"><p></p><p class="me"></p><p></p><p></p><p class="me"></p><p></p></div>`;
const crossing = (old, backup, between) => `<div class="crossing">${phone(old, "old")}${between}<div class="new">${laptop(backup)}<p>Backup of the iPhone</p></div></div>`;

function laptop(text) {
  return `<div class="laptop"><div class="lid"><div><span>${text}</span></div></div></div>`;
}
