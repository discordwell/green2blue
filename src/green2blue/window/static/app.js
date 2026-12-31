import { pictures } from "./pictures.js";

const token = new URLSearchParams(location.search).get("t");
const field = document.getElementById("field");
const words = document.getElementById("words");
const steps = document.getElementById("steps");
const DAY = 86400;

// What the person chose. Everything else comes from the program.
const chosen = { screen: "app", way: null, export: null, backup: null, unlocked: false, leaveOut: new Set(), find: "", locked: false, file: null };
let world = { system: "mac", exports: [], backups: [], job: { state: "idle" }, access: "ok" };
let problem = null;
let busy = false;

const COUNTRIES = { US: "United States, Canada", GB: "United Kingdom", IE: "Ireland", AU: "Australia", NZ: "New Zealand", IN: "India",
  DE: "Germany", AT: "Austria", CH: "Switzerland", FR: "France", BE: "Belgium", NL: "Netherlands", LU: "Luxembourg", ES: "Spain",
  PT: "Portugal", IT: "Italy", DK: "Denmark", SE: "Sweden", NO: "Norway", FI: "Finland", PL: "Poland", BR: "Brazil", MX: "Mexico",
  AR: "Argentina", ZA: "South Africa", IL: "Israel", TR: "Türkiye", JP: "Japan", KR: "South Korea", SG: "Singapore", PH: "Philippines" };

const text = (value) => String(value ?? "").replace(/[&<>"']/g, (c) => `&#${c.charCodeAt(0)};`);
const number = (n) => Number(n).toLocaleString("en-US");
const some = (n, one, many = `${one}s`) => `${number(n)} ${n === 1 ? one : many}`;
const program = () => (world.system === "mac" ? "Finder" : "Apple Devices");
const size = (bytes) => (bytes >= 1e9 ? `${(bytes / 1e9).toFixed(1)} GB` : `${Math.max(1, Math.round(bytes / 1e6))} MB`);
const month = (unix) => new Date(unix * 1000).toLocaleDateString("en-US", { month: "long", year: "numeric" });

function when(unix) {
  const day = new Date(unix * 1000);
  const time = day.toLocaleTimeString("en-US", { hour: "numeric", minute: "2-digit" });
  const nights = Math.round((new Date().setHours(0, 0, 0, 0) - new Date(day).setHours(0, 0, 0, 0)) / 864e5);
  if (nights === 0) return `today at ${time}`;
  if (nights === 1) return `yesterday at ${time}`;
  return day.toLocaleDateString("en-US", { month: "long", day: "numeric", year: "numeric" });
}

const madeAt = (backup) => Date.parse(`${backup.made.replace(" ", "T")}Z`) / 1000;
const backup = () => world.backups.find((b) => b.path === chosen.backup) ?? world.backups[0];
const go = (label, act, extra = "") => `<button class="go" data-act="${act}" ${extra}>${label}</button>`;
const link = (label, act) => `<button class="link" data-act="${act}">${label}</button>`;
const list = (...items) => `<ol class="do">${items.map((i) => `<li>${i}</li>`).join("")}</ol>`;
const actions = (...parts) => `<div class="actions">${parts.join("")}</div>`;

// One entry for each screen: its step, its picture and its words.
const screens = {
  app: { step: 1, picture: "app", next: "save", words: () => `
    <h1>Get the free app on the old phone</h1>
    ${list("Point the old phone’s camera at the square and open the page.", "Tap <b>Download APK</b>, open the file and tap <b>Install</b>.", "If the phone asks, allow installing from this source.")}
    ${actions(go("The app is installed", "next"), link("I already have the file", "to:bring"))}` },

  save: { step: 1, picture: "save", next: "bring", words: () => `
    <h1>Save the messages on the old phone</h1>
    ${list("Open <b>SMS Import / Export</b>. Allow messages and contacts.", "Tap <b>Export Messages</b>.", "Choose <b>Downloads</b> and tap <b>Save</b>. Wait until it says <b>exported</b>.")}
    <details><summary>The app warns about restricted messages</summary>
      <p>The phone hides encrypted chats from other apps. Let the app be the messaging app for a moment:</p>
      ${list("Turn on airplane mode, so that no text is missed.", "In the app, tap <b>Set default SMS app</b> and choose <b>SMS Import / Export</b>.", "Tap <b>Export Messages</b> again.", "Set <b>Messages</b> back as the SMS app. Turn off airplane mode.")}
    </details>
    ${actions(go("It says exported", "next"), link("Back", "to:app"))}` },

  bring: { step: 1, picture: () => ways()[chosen.way ?? Object.keys(ways())[0]].picture, words: () => {
    const way = chosen.way ?? Object.keys(ways())[0];
    const how = `<div class="ways">${Object.entries(ways()).map(([key, w]) => `<button class="second" data-act="way:${key}" aria-pressed="${key === way}">${w.name}</button>`).join("")}</div>
    ${list(...ways()[way].steps)}`;
    if (!chosen.export && world.exports.length) return `<h1>Is this the file from the old phone?</h1>
    ${foundExports()}
    <details><summary>How to bring the file here</summary>${how}</details>
    ${actions(link("Back", "to:save"))}`;
    return `<h1>${chosen.export ? "The file is here" : "Bring the file to this computer"}</h1>
    ${chosen.export ? "" : how}
    ${foundExports()}
    ${chosen.export ? actions(go("Go on", "to:backup"), link("Take another file", "other")) : actions(link("Back", "to:save"))}`; } },

  access: { step: 2, picture: "access", words: () => `
    <h1>Let green2blue read the backups</h1>
    <p>The Mac protects iPhone backups. It asks you first.</p>
    ${list("Open the settings and scroll down to <b>Full Disk Access</b>.", "Turn on <b>green2blue</b>. If it is missing, click <b>+</b> and choose it.", "Quit green2blue and open it again.")}
    ${actions(`<button class="go" data-act="open:access">Open the settings</button>`, link("Back", "to:bring"))}` },

  backup: { step: 2, picture: "backup", words: () => `
    <h1>Back up the iPhone</h1>
    ${list(`Connect the iPhone by cable. Open <b>${program()}</b> and click the iPhone.`, "Tick <b>Encrypt local backup</b>. Think of a password and write it down.", "Click <b>Back Up Now</b>. The iPhone asks for its code.")}
    ${foundBackup()}
    ${actions(`<button class="second" data-act="open:phone">Open ${program()}</button>`, link("Back", "to:bring"))}` },

  ready: { step: 3, picture: "before", words: () => {
    const file = chosen.export, to = backup();
    const left = file.chats.filter((c) => chosen.leaveOut.has(c.key));
    const messages = file.account.messages - sum(left, "messages"), pictures = filesIn(file.account) - sum(left, "pictures");
    return `<h1>${some(messages, "message")} and ${some(pictures, "picture")} go into the backup of ${text(to.name)}</h1>
    <p>You can put the backup back as it was at any time.</p>
    ${to.moved ? `<div class="box warn"><p>This backup already holds ${some(to.moved.messages, "message")} from the old phone. They are not added twice.</p></div>` : ""}
    <details><summary>Leave conversations out</summary>
      ${file.chats.length > 8 ? `<p class="find"><input type="search" name="find" placeholder="Find a name" aria-label="Find a name" value="${text(chosen.find)}">${link("Take none", "keep:none")}${link("Take all", "keep:all")}</p>` : ""}
      <ul class="chats">${file.chats.map((c, i) => !c.name.toLowerCase().includes(chosen.find.toLowerCase()) ? "" : `<li><label><input type="checkbox" name="chat${i}" data-chat="${i}" ${chosen.leaveOut.has(c.key) ? "" : "checked"}><span dir="auto">${text(c.name)}</span><span class="quiet">${number(c.messages)}</span></label></li>`).join("")}</ul>
    </details>
    <details><summary>Country of the numbers: ${text(COUNTRIES[file.country] ?? file.country)}</summary>
      <label>Numbers saved without a country belong to
      <select data-country>${Object.entries({ [file.country]: file.country, ...COUNTRIES }).map(([code, name]) => `<option value="${code}" ${code === file.country ? "selected" : ""}>${text(name)}</option>`).join("")}</select></label>
    </details>
    ${actions(go("Move the messages", "move", messages ? "" : "disabled"), link("Back", "to:backup"))}`; } },

  moving: { step: 3, picture: "crossing", words: () => {
    const job = world.job;
    const part = job.total ? job.done / job.total : 0;
    return `<h1>Moving the messages</h1>
    <progress max="1" ${job.pictures ? `value="${part}"` : 'value="0.03"'}></progress>
    <p role="status">${text(job.step)}${job.pictures && job.pictures < job.pictures_total ? `: ${number(job.pictures)} of ${number(job.pictures_total)}` : ""}</p>
    <p class="quiet">${timeLeft(job)}</p>
    ${actions(`<button class="second" data-act="stop">Stop</button>`)}`; } },

  stopped: { step: 3, picture: "before", words: () => {
    const failed = world.job.state === "failed";
    return `<h1>${failed ? "The messages were not moved" : "Stopped"}</h1>
    ${failed ? `<p class="bad">${text(world.job.error)}</p><p>${text(world.job.hint)}</p>` : ""}
    <p>The backup is as it was before.</p>
    ${actions(go("Try again", "to:ready"))}`; } },

  moved: { step: 3, picture: "arrived", next: "findmy", words: () => {
    const a = world.job.account?.messages === undefined ? backup().moved : world.job.account;
    return `<h1>${some(a.messages, "message")} are in the backup</h1>
    <table class="count"><tbody>
      <tr><td>Conversations</td><td>${number(a.chats)}</td></tr>
      <tr><td>Groups among them</td><td>${number(a.groups)}</td></tr>
      <tr><td>Pictures</td><td>${number(a.photos)}</td></tr>
      ${a.videos ? `<tr><td>Videos</td><td>${number(a.videos)}</td></tr>` : ""}
      ${a.files ? `<tr><td>Other files</td><td>${number(a.files)}</td></tr>` : ""}
    </tbody></table>
    ${notTaken(a)}
    ${actions(go("Go on to the iPhone", "next"), link("Undo", "undo"))}`; } },

  findmy: { step: 3, picture: "findmy", next: "restore", words: () => `
    <h1>Turn off Find My on the iPhone</h1>
    ${list("Open <b>Settings</b> and tap your name.", "Tap <b>Find My</b>, then <b>Find My iPhone</b>.", "Turn it off. You turn it on again afterwards.")}
    <details><summary>It cannot be turned off</summary>
      <p>Turn off the theft protection first: <b>Settings</b>, <b>Face ID &amp; Passcode</b>, <b>Stolen Device Protection</b>. Away from home the iPhone makes you wait an hour.</p>
    </details>
    ${actions(go("Find My is off", "next"), link("Back", "to:moved"))}` },

  restore: { step: 3, picture: "restore", next: "after", words: () => {
    const old = Date.now() / 1000 - madeAt(backup()) > 2 * DAY;
    return `<h1>Restore the backup to the iPhone</h1>
    ${old ? `<p class="box warn">This backup is from ${when(madeAt(backup()))}. What came to the iPhone since then will be gone.</p>` : ""}
    ${list(`Open <b>${program()}</b> and click the iPhone.`, "Click <b>Restore Backup</b>.", `Choose <b>${text(backup().name)}</b>, the newest one, and type the password of the backup.`, "Click <b>Restore</b>. Leave the cable in until the iPhone has started again and the sync has ended.")}
    ${actions(go("The iPhone has started again", "next"), `<button class="second" data-act="open:phone">Open ${program()}</button>`, link("Back", "to:findmy"))}`; } },

  after: { step: 3, picture: "messages", words: () => `
    <h1>Open Messages on the iPhone</h1>
    ${list("The old conversations are there. A large history takes a while to appear.", "Turn <b>Find My iPhone</b> on again.", "Names are missing? Add the account of the old phone: <b>Settings</b>, <b>Apps</b>, <b>Contacts</b>, <b>Contacts Accounts</b>.")}
    <details><summary>The old messages disappear again</summary>
      <p>iCloud has replaced them. Open <b>Settings</b>, your name, <b>iCloud</b>, <b>Messages</b> and turn it off. Then restore the backup once more.</p>
    </details>
    ${actions(link("Back", "to:restore"), link("Start again", "again"))}` },
};

const sum = (rows, key) => rows.reduce((n, row) => n + row[key], 0);
const filesIn = (a) => a.photos + a.videos + a.files;

function ways() {
  const stick = { name: "USB stick", picture: "stick", steps: ["Plug the stick into the old phone and export once more.", "Choose the stick instead of Downloads.", "Plug the stick into this computer and copy the file to the desktop."] };
  if (world.system === "mac") return {
    airdrop: { name: "Without a cable", picture: "airdrop", steps: ["On the old phone open <b>Files</b> and hold your finger on the file.", "Tap <b>Share</b>, then <b>Quick Share</b>.", "Choose this Mac. If it is missing, set AirDrop on the Mac to <b>Everyone</b>."] },
    stick,
  };
  return {
    cable: { name: "Cable", picture: "cable", steps: ["Connect the old phone and unlock it.", "Tap <b>Charging this device via USB</b>, then <b>File Transfer</b>.", "On this computer open the phone, then <b>Internal storage</b>, <b>Download</b>. Drag the file to the desktop."] },
    stick,
  };
}

function foundExports() {
  const file = chosen.export;
  if (file) return `<div class="box"><p><strong>${text(file.name)}</strong></p>
    <p>${some(file.account.messages, "message")} and ${some(filesIn(file.account), "picture")} from ${month(file.first)} to ${month(file.last)}, in ${some(file.account.chats, "conversation")}.</p></div>`;
  if (busy) return `<p class="wait" role="status">Reading the file</p>`;
  if (chosen.locked) {
    const locked = world.exports.find((e) => e.path === chosen.file) ?? world.exports[0];
    return `<div class="box"><p><strong>${text(locked?.name)}</strong><br>This file is locked. The passphrase was chosen in the app on the old phone.</p>
    <form data-form="passphrase"><label>Passphrase of the file<input type="password" name="passphrase" required autocomplete="off"></label><button class="go">Open</button>${problem ? `<p class="bad" role="alert">${text(problem.message)}</p>` : ""}</form>
    <div>${link("Take another file", "other")}</div></div>`;
  }
  const choose = `<label class="file">Choose the file<input type="file" accept=".zip,.ssef"></label>`;
  if (!world.exports.length) return `<div class="box"><p class="wait" role="status">Waiting for the file in Downloads or on the desktop</p>${choose}</div>`;
  return world.exports.slice(0, 3).map((e, i) => `<div class="box"><p>Found: <strong>${text(e.name)}</strong><br><span class="quiet">${e.size ? `${size(e.size)}, ` : ""}${text(e.folder)}, ${when(e.modified)}</span></p>
    <div><button class="${i ? "second" : "go"}" data-act="look:${i}">Use this file</button></div></div>`).join("") + `<p>${choose}</p>`;
}

function foundBackup() {
  const b = backup();
  if (!b) return `<p class="box"><span class="wait" role="status">Waiting for the backup</span></p>`;
  const about = `<p><strong>${text(b.name)}</strong><br><span class="quiet">iOS ${text(b.ios)}, backed up ${when(madeAt(b))}</span></p>`;
  if (!b.finished) return `<div class="box">${about}<p class="wait" role="status">The backup is still running</p></div>`;
  if (!b.encrypted) return `<div class="box warn">${about}<p>This backup is not encrypted. The iPhone would leave the messages out. Tick <b>Encrypt local backup</b> and back up again.</p></div>`;
  const old = Date.now() / 1000 - madeAt(b) > 2 * DAY;
  const others = world.backups.length > 1 ? `<label>Backup<select data-backup>${world.backups.map((o) => `<option value="${text(o.path)}" ${o === b ? "selected" : ""}>${text(o.name)}, ${when(madeAt(o))}</option>`).join("")}</select></label>` : "";
  return `<div class="box ${old ? "warn" : ""}">${about}${others}
    ${old ? "<p>Better make a new backup now. What came to the iPhone after this one would be gone.</p>" : ""}
    <form data-form="unlock"><label>Password of the backup<input type="password" name="password" required autocomplete="off"></label><button class="go">Go on</button>${problem ? `<p class="bad" role="alert">${text(problem.message)}</p>` : ""}</form></div>`;
}

let began = null;
function timeLeft(job) {
  if (!job.done || job.done >= job.total) { began = null; return ""; }
  began ??= { at: Date.now(), done: job.done };
  const seconds = (Date.now() - began.at) / 1000, copied = job.done - began.done;
  if (seconds < 5 || !copied) return "";
  const minutes = Math.round(((job.total - job.done) / copied) * (seconds / 60));
  return minutes < 1 ? "Less than a minute left" : `About ${some(minutes, "minute")} left`;
}

function notTaken(a) {
  const rows = a.left_out.map((r) => `<tr><td>${text(r.reason)}</td><td>${number(r.count)}</td></tr>`);
  if (a.files_missing) rows.push(`<tr><td>Pictures the old phone did not save</td><td>${number(a.files_missing)}</td></tr>`);
  if (!rows.length) return `<p>Nothing was left out.</p>`;
  return `<details><summary>${some(sum(a.left_out, "count") + a.files_missing, "item")} not taken, and why</summary><table class="count"><tbody>${rows.join("")}</tbody></table></details>`;
}

async function ask(path, body) {
  const response = await fetch(`/api/${path}`, { method: body === undefined ? "GET" : "POST", headers: { "X-Token": token }, body: body instanceof Blob ? body : body && JSON.stringify(body) });
  const answer = await response.json();
  if (!response.ok) throw Object.assign(new Error(answer.error), { hint: answer.hint, kind: answer.kind });
  return answer;
}

async function attempt(work) {
  problem = null;
  try { await work(); } catch (error) { problem = error; }
  busy = false;
  await refresh();
}

let shown = "";
function draw(move = false) {
  const screen = screens[chosen.screen];
  document.body.dataset.step = screen.step;
  const names = ["Old phone", "New phone", "Move"];
  steps.innerHTML = names.map((name, i) => `<button ${i + 1 === screen.step ? 'aria-current="step"' : ""} ${i + 1 < screen.step && world.job.state !== "running" ? `data-act="step:${i + 1}"` : "disabled"}>${i + 1} ${name}</button>`).join("");
  const picture = typeof screen.picture === "function" ? screen.picture() : screen.picture;
  if (field.dataset.picture !== picture) {
    field.dataset.picture = picture;
    field.innerHTML = pictures[picture]({ system: world.system, name: text(backup()?.name ?? "iPhone") });
  }
  const html = screen.words() + (problem && chosen.screen !== "backup" && !chosen.locked ? `<div role="alert"><p class="bad">${text(problem.message)}</p>${problem.hint ? `<p>${text(problem.hint)}</p>` : ""}</div>` : "");
  if (html === shown) return;
  // Keep what the person is typing or has opened while the page refreshes itself.
  const typed = words.querySelector("input[type=password]")?.value;
  const open = [...words.querySelectorAll("details")].map((d) => d.open);
  const scroll = words.querySelector(".chats")?.scrollTop ?? 0;
  const focused = document.activeElement?.name;
  shown = html;
  words.innerHTML = html;
  if (move) { words.focus(); scrollTo(0, 0); return; }
  words.querySelectorAll("details").forEach((d, i) => { d.open = open[i] ?? d.open; });
  if (words.querySelector(".chats")) words.querySelector(".chats").scrollTop = scroll;
  const field2 = words.querySelector("input[type=password]");
  if (field2 && typed) field2.value = typed;
  const again = focused && words.querySelector(`[name=${focused}]`);
  if (again) { again.focus(); if (again.type === "search") again.setSelectionRange(again.value.length, again.value.length); }
}

function show(screen) {
  if (screen === "backup" && world.access === "denied") screen = "access";
  if (screen === "ready" && !chosen.export) screen = "bring";
  problem = null;
  chosen.screen = screen;
  shown = "";
  draw(true);
}

async function refresh() {
  try { world = await ask("state"); } catch { return; }
  const state = world.job.state;
  if (state === "running" && chosen.screen !== "moving") return show("moving");
  if (chosen.screen === "moving" && state !== "running") return show(state === "done" ? "moved" : "stopped");
  if (chosen.screen === "access" && world.access === "ok") return show("backup");
  draw();
}

// A file that the app locked is asked about again with its passphrase.
const take = (work) => attempt(async () => {
  busy = true;
  draw();
  try { chosen.export = await work(); } catch (error) {
    if (error.kind === "PassphraseNeededError") { chosen.locked = true; return; }
    throw error;
  }
  chosen.locked = false;
  chosen.leaveOut.clear();
  chosen.find = "";
});

const acts = {
  next: () => show(screens[chosen.screen].next),
  to: (screen) => show(screen),
  step: (n) => show(n === "1" ? "bring" : "backup"),
  way: (way) => { chosen.way = way; draw(); },
  look: (i) => { chosen.file = world.exports[i].path; take(() => ask("look", { path: chosen.file })); },
  other: () => { chosen.export = null; chosen.locked = false; draw(); },
  open: (what) => ask("open", { what }),
  move: () => attempt(() => ask("start", { export: chosen.export.path, backup: backup().path, country: chosen.export.country, leave_out: [...chosen.leaveOut] })),
  stop: () => ask("stop", {}),
  undo: () => attempt(async () => { await ask("undo", { backup: backup().path }); chosen.screen = "ready"; shown = ""; }),
  keep: (which) => { chosen.leaveOut = new Set(which === "none" ? chosen.export.chats.map((c) => c.key) : []); draw(); },
  again: () => { chosen.export = null; show("app"); },
};

document.addEventListener("click", (event) => {
  const act = event.target.closest("[data-act]")?.dataset.act;
  if (!act) return;
  const [name, ...rest] = act.split(":");
  acts[name](rest.join(":"));
});

document.addEventListener("submit", (event) => {
  event.preventDefault();
  const given = Object.fromEntries(new FormData(event.target));
  if (given.passphrase) return take(() => ask("look", { path: chosen.file ?? world.exports[0].path, passphrase: given.passphrase }));
  attempt(async () => { await ask("unlock", { backup: backup().path, password: given.password }); show("ready"); });
});

document.addEventListener("input", (event) => {
  if (event.target.name === "find") { chosen.find = event.target.value; draw(); }
});

document.addEventListener("change", (event) => {
  const { chat, country, backup: other } = event.target.dataset;
  if (chat !== undefined) {
    const key = chosen.export.chats[chat].key;
    event.target.checked ? chosen.leaveOut.delete(key) : chosen.leaveOut.add(key);
    draw();
  } else if (country !== undefined) {
    take(() => ask("look", { path: chosen.export.path, country: event.target.value }));
  } else if (other !== undefined) {
    chosen.backup = event.target.value;
    draw();
  } else if (event.target.type === "file") drop(event.target.files[0]);
});

function drop(file) {
  if (!file) return;
  chosen.file = null;
  take(() => ask(`drop?name=${encodeURIComponent(file.name)}`, file));
}

document.addEventListener("dragover", (event) => { event.preventDefault(); words.classList.toggle("drop", chosen.screen === "bring"); });
document.addEventListener("dragleave", () => words.classList.remove("drop"));
document.addEventListener("drop", (event) => { event.preventDefault(); words.classList.remove("drop"); if (chosen.screen === "bring") drop(event.dataTransfer.files[0]); });

await refresh();
show(world.backups[0]?.moved ? "moved" : world.exports.length && !world.demo ? "bring" : "app");
setInterval(() => { if (!busy) refresh(); }, 1000);
