// Energy Guardian dashboard: draws whatever snapshot the server last pushed over /ws.
// The server holds the state; this file only renders. Text from the feed is always set with
// textContent, never as HTML.

const $ = (id) => document.getElementById(id);
const BAR_SCALE = 1.25; // the busbar track runs to 125% of the sanctioned load
const LABELS = { IGNORE: "Ignored", NOTIFY_HOUSEHOLD: "Notify household", FLAG_UTILITY: "Flag to utility" };
const SIGNAL_LABELS = {
  SPIKE: "Spike",
  SUSTAINED_LOAD: "Sustained load",
  NEAR_OR_OVER_SANCTIONED_LOAD: "Near or over limit",
  POWER_MISMATCH: "Power mismatch",
};

function el(tag, className, text) {
  const node = document.createElement(tag);
  if (className) node.className = className;
  if (text !== undefined && text !== null) node.textContent = text;
  return node;
}

const watts = (value) => (value === null || value === undefined ? "–" : Math.round(value).toLocaleString("en-IN"));
const kw = (value) => `${(value / 1000).toLocaleString("en-IN", { maximumFractionDigits: 1 })} kW`;

function badge(decision) {
  const node = el("span", "badge", LABELS[decision] || decision || "No decision");
  if (decision) node.dataset.decision = decision;
  return node;
}

// ---- houses ---------------------------------------------------------------

const cards = new Map();

function buildCard(meterId) {
  const card = el("article", "house");
  card.innerHTML = `
    <div class="house-head"><h3 class="house-name"></h3><span class="house-meter"></span></div>
    <div class="house-power"><span class="house-watts">–</span><span class="house-unit">W</span><span class="house-share"></span></div>
    <div class="busbar"><div class="busbar-fill"></div><div class="busbar-mark warn"></div><div class="busbar-mark limit"></div></div>
    <div class="busbar-caption"><span>0</span><span class="limit-label"></span></div>
    <svg class="spark" viewBox="0 0 100 40" preserveAspectRatio="none" aria-hidden="true">
      <line class="spark-limit" x1="0" x2="100" y1="0" y2="0"></line><polyline class="spark-line" points=""></polyline>
    </svg>
    <dl class="house-facts">
      <dt>Power ratio</dt><dd class="ratio">–</dd>
      <dt>Appliances</dt><dd class="appliances">–</dd>
    </dl>
    <div class="house-decision"></div>`;
  const refs = {};
  for (const name of ["house-name", "house-meter", "house-watts", "house-share", "busbar-fill", "limit-label", "spark-limit", "spark-line", "ratio", "appliances", "house-decision"]) {
    refs[name] = card.querySelector(`.${name}`);
  }
  card.refs = refs;
  card.querySelector(".house-meter").textContent = meterId;
  return card;
}

function renderHouse(card, house) {
  const r = card.refs;
  const profile = house.profile || {};
  const reading = house.reading || {};
  const limit = profile.sanctioned_load_w;
  const power = reading.power_w;

  r["house-name"].textContent = profile.household_name || house.meter_id;
  r["house-meter"].textContent = profile.city ? `${house.meter_id}, ${profile.city}` : house.meter_id;
  r["house-watts"].textContent = watts(power);

  if (limit && power !== undefined && power !== null) {
    const share = power / limit;
    r["house-share"].textContent = `${Math.round(share * 100)}% of limit`;
    r["house-share"].classList.toggle("over", share >= 0.9);
    r["busbar-fill"].style.width = `${Math.min(100, (share / BAR_SCALE) * 100)}%`;
    r["busbar-fill"].classList.toggle("over", share >= 1);
    r["limit-label"].textContent = `Sanctioned ${kw(limit)}`;
  } else {
    r["house-share"].textContent = "";
    r["limit-label"].textContent = limit ? `Sanctioned ${kw(limit)}` : "";
  }

  // Sparkline: recent reported power, on the same scale as the busbar when the limit is known.
  const history = house.history || [];
  const top = Math.max(limit ? limit * BAR_SCALE : 0, ...history, 500);
  const y = (value) => (40 - (Math.min(value, top) / top) * 38 - 1).toFixed(1);
  if (history.length > 1) {
    const step = 100 / (history.length - 1);
    r["spark-line"].setAttribute("points", history.map((value, i) => `${(i * step).toFixed(1)},${y(value)}`).join(" "));
  }
  if (limit) {
    r["spark-limit"].setAttribute("y1", y(limit));
    r["spark-limit"].setAttribute("y2", y(limit));
    r["spark-limit"].style.display = "";
  } else {
    r["spark-limit"].style.display = "none";
  }

  // Power ratio: from the last 5-minute window when the pipeline runs, else from the raw reading.
  let ratio = house.features && house.features.pf_ratio;
  if ((ratio === null || ratio === undefined) && reading.voltage_v && reading.current_a) {
    ratio = power / (reading.voltage_v * reading.current_a);
  }
  if (ratio !== null && ratio !== undefined) {
    r.ratio.textContent = ratio < 0.5 ? `${ratio.toFixed(2)}, should be about 0.95` : ratio.toFixed(2);
    r.ratio.classList.toggle("bad", ratio < 0.5);
  }
  r.appliances.textContent = profile.known_appliances || "–";
  r.appliances.title = profile.known_appliances || "";

  const action = house.latest_action;
  const decision = action ? action.decision : "";
  if (card.dataset.decisionKey !== `${decision}|${action ? action.household_clock : ""}`) {
    card.dataset.decisionKey = `${decision}|${action ? action.household_clock : ""}`;
    if (decision) card.dataset.decision = decision; else delete card.dataset.decision;
    r["house-decision"].replaceChildren();
    if (action) {
      r["house-decision"].append(badge(decision), el("span", "when", `at ${action.household_clock}`));
    } else {
      const none = badge("");
      none.classList.add("none");
      none.textContent = "No signal raised";
      r["house-decision"].append(none);
    }
  }
}

function renderHouses(houses) {
  const container = $("houses");
  $("houses-empty").hidden = houses.length > 0;
  for (const house of houses) {
    let card = cards.get(house.meter_id);
    if (!card) {
      card = buildCard(house.meter_id);
      cards.set(house.meter_id, card);
      container.append(card);
    }
    renderHouse(card, house);
  }
}

// ---- anomaly detection -----------------------------------------------------

let signalsKey = "";

function renderSignals(snapshot) {
  const unlocked = snapshot.reveal.detection;
  $("detect-locked").hidden = unlocked;
  const signals = snapshot.signals;
  $("signals").hidden = !unlocked || signals.length === 0;
  $("signals-quiet").hidden = !unlocked || signals.length > 0;
  const key = signals.length ? `${signals.length}|${signals[0].meter_id}|${signals[0].window_start}` : "";
  if (key === signalsKey) return;
  signalsKey = key;
  const rows = signals.map((signal) => {
    const row = el("tr");
    row.append(el("td", "", signal.household_clock), el("td", "", signal.meter_id));
    const chips = el("td");
    for (const name of String(signal.signals || "").split(",").map((s) => s.trim()).filter(Boolean)) {
      chips.append(el("span", `chip ${name}`, SIGNAL_LABELS[name] || name));
    }
    row.append(chips, el("td", "num", `${watts(signal.avg_power_w)} W`));
    row.append(el("td", "num", signal.expected_max_power_w === null || signal.expected_max_power_w === undefined ? "–" : `${watts(signal.expected_max_power_w)} W`));
    return row;
  });
  $("signals-rows").replaceChildren(...rows);
}

// ---- agent -------------------------------------------------------------------

let actionsKey = "";

function renderTally(tally) {
  const ignored = tally.IGNORE || 0;
  const notified = tally.NOTIFY_HOUSEHOLD || 0;
  const flagged = tally.FLAG_UTILITY || 0;
  const total = ignored + notified + flagged;
  $("n-ignore").textContent = ignored;
  $("n-notify").textContent = notified;
  $("n-flag").textContent = flagged;
  const bar = $("tally-bar");
  if (!bar.firstChild) {
    for (const name of ["ignore", "notify", "flag"]) bar.append(el("span", `seg-${name}`));
  }
  [ignored, notified, flagged].forEach((count, i) => { bar.children[i].style.flexGrow = count; });
  $("tally-note").textContent = total
    ? `${ignored} of ${total} signals needed nobody's attention. A fixed threshold would have alerted on all ${total}.`
    : "";
}

function renderActions(snapshot) {
  const unlocked = snapshot.reveal.actions;
  $("agent-locked").hidden = unlocked;
  $("decisions").hidden = !unlocked;
  $("tally").hidden = !unlocked;
  renderTally(snapshot.tally);
  const actions = snapshot.actions;
  const total = Object.values(snapshot.tally).reduce((a, b) => a + b, 0);
  const key = actions.length ? `${total}|${actions[0].meter_id}|${actions[0].household_clock}|${actions[0].decision}` : "";
  if (key === actionsKey) return;
  actionsKey = key;
  const items = actions.map((action) => {
    const item = el("li", "decision");
    if (action.decision) item.dataset.decision = action.decision;
    const head = el("div", "decision-head");
    head.append(badge(action.decision), el("span", "decision-who", `${action.household_name || ""} (${action.meter_id})`.trim()));
    head.append(el("span", "decision-when", `${action.household_clock}, ${watts(action.avg_power_w)} W`));
    item.append(head);
    item.append(el("p", "decision-reason", action.reason || action.raw_response || "The agent gave no reason."));
    if (action.household_message) {
      const sms = el("div", "sms");
      sms.append(el("span", "sms-label", "SMS to the household"), document.createTextNode(action.household_message));
      item.append(sms);
    }
    return item;
  });
  $("decisions").replaceChildren(...items);
}

// ---- header and connection ----------------------------------------------------

function renderHeader(snapshot) {
  $("clock").textContent = snapshot.household_clock || "--:--";
  const feed = $("feed");
  if (snapshot.live) {
    feed.dataset.state = "live";
    $("feed-text").textContent = snapshot.mock ? "Live (mock feed)" : "Live";
  } else {
    feed.dataset.state = snapshot.connection_error ? "offline" : "waiting";
    $("feed-text").textContent = snapshot.connection_error ? "Not connected" : "Waiting for readings";
  }
  const alert = $("alert");
  if (snapshot.connection_error && !snapshot.live) {
    alert.hidden = false;
    alert.textContent = snapshot.connection_error.detail;
  } else {
    alert.hidden = true;
  }
}

function render(snapshot) {
  renderHeader(snapshot);
  renderHouses(snapshot.houses);
  renderSignals(snapshot);
  renderActions(snapshot);
}

function connect() {
  const socket = new WebSocket(`${location.protocol === "https:" ? "wss" : "ws"}://${location.host}/ws`);
  socket.onmessage = (event) => render(JSON.parse(event.data));
  socket.onclose = () => {
    $("feed").dataset.state = "offline";
    $("feed-text").textContent = "Dashboard stopped. Reconnecting";
    setTimeout(connect, 1500);
  };
}

connect();
