// ui_monitor.js
// asks web_server.py for the latest data every 3 seconds and fills in the dashboard.

// resident panel -> subscriber ID used by web_server.py
const SUBSCRIBERS = {
  a: "web-jaro-resident",
  b: "web-la-paz-resident",
  c: "web-city-volunteer",
};

const PUBLISHER_AREAS = ["jaro", "lapaz", "citywide"];

// 1. match the HTML element IDs with the backend data names. fields the backend doesn't send yet just stay as blank "—".
const monitorFields = {
  "online-clients": "online_clients",
  "disconnected-clients": "disconnected_clients",
  "queued-messages": "queued_messages",
  "published-messages": "published_messages",
  "delivered-messages": "delivered_messages",
  "ack-rate": "ack_rate",
  "delivery-latency": "delivery_latency",
  "duplicates-dropped": "duplicates_dropped",
  "failed-deliveries": "failed_deliveries",
  "rejected-publications": "rejected_publications",
  "read-confirmations": "read_confirmations",
  "broker-uptime": "broker_uptime",
};

// helpers. textContent is used everywhere so alert text can't inject HTML.
function setText(id, value) {
  document.getElementById(id).textContent = value;
}

function addRow(tbody, values) {
  const row = tbody.insertRow();
  for (const value of values) {
    row.insertCell().textContent = value;
  }
}

function showEmptyRow(tbody, columns, text) {
  tbody.innerHTML = "";
  const cell = tbody.insertRow().insertCell();
  cell.colSpan = columns;
  cell.className = "empty-message";
  cell.textContent = text;
}

// the server builds bodies as "[WARNING] Title\n\nMessage", so split them back apart
function splitBody(body) {
  const match = body.match(/^\[(\w+)\] (.*)\n\n([\s\S]*)$/);
  if (!match) {
    return { priority: "", title: body, message: "" };
  }
  return { priority: match[1], title: match[2], message: match[3] };
}

// 2. the published alerts table under each publisher
function displayPublications(publications) {
  for (const area of PUBLISHER_AREAS) {
    const mine = publications.filter((p) => p.area === area);
    const tbody = document.getElementById(area + "-published");
    setText(area + "-published-count", mine.length);

    if (mine.length === 0) {
      showEmptyRow(tbody, 3, "No alerts published yet.");
      continue;
    }
    tbody.innerHTML = "";
    for (const p of mine) {
      addRow(tbody, [
        p.message_id.slice(0, 8),
        splitBody(p.body).title,
        "Sent to " + p.recipients,
      ]);
    }
  }
}

// 3. one alert card in a resident's inbox
function notificationCard(message) {
  const { priority, title, message: text } = splitBody(message.body);

  const card = document.createElement("article");
  card.className = "notification";
  card.innerHTML =
    '<div class="notification-top"><span class="severity"></span><strong></strong></div>' +
    "<p></p><small></small>";

  const badge = card.querySelector(".severity");
  if (priority) {
    badge.textContent = priority;
    badge.classList.add(priority.toLowerCase());
  } else {
    badge.remove();
  }
  card.querySelector("strong").textContent = title;
  card.querySelector("p").textContent = text;
  card.querySelector("small").textContent =
    message.publisher +
    " · " +
    message.topic +
    " · " +
    new Date(message.created_at).toLocaleTimeString();
  return card;
}

async function updateResidentSubscription(key, topic, box, options) {
  const subscribed = box.checked;
  const notice = document.getElementById(`resident-${key}-subscription-notice`);
  options.disabled = true;
  notice.textContent = "Saving subscription…";
  try {
    const response = await fetch("/api/resident-subscriptions", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ resident: key, topic, subscribed }),
    });
    const result = await response.json();
    if (!response.ok) throw new Error(result.error);
    notice.textContent =
      (subscribed ? "Subscribed to " : "Unsubscribed from ") + topic;
  } catch (error) {
    box.checked = !subscribed;
    notice.textContent = "Subscription change failed: " + error.message;
  } finally {
    options.disabled = false;
    refreshMonitor();
  }
}

function displayResidentSubscriptions(key, subscriberId, routing, defaults) {
  const options = document.getElementById(
    `resident-${key}-subscription-options`,
  );
  const chips = document.getElementById(`resident-${key}-topics`);
  const topics = Object.keys(routing);

  // build the checkboxes once, so the 3-second refresh doesn't redraw them while someone is clicking
  if (options.childElementCount === 0) {
    for (const topic of topics) {
      const row = document.createElement("label");
      const box = document.createElement("input");
      const name = document.createElement("code");
      box.type = "checkbox";
      box.value = topic;
      name.textContent = topic;
      row.append(box, name);
      // the default badge stays even when the resident unchecks that topic
      if (defaults.includes(topic)) {
        const badge = document.createElement("span");
        badge.className = "subscription-default";
        badge.textContent = "Default";
        row.append(badge);
      }
      box.addEventListener("change", () =>
        updateResidentSubscription(key, topic, box, options),
      );
      options.append(row);
    }
  }

  const subscribed = topics.filter((topic) =>
    routing[topic].includes(subscriberId),
  );
  if (!options.disabled) {
    for (const box of options.querySelectorAll("input")) {
      box.checked = subscribed.includes(box.value);
    }
  }
  chips.replaceChildren();
  for (const topic of subscribed) {
    const chip = document.createElement("span");
    chip.className = "subscription-chip";
    chip.classList.toggle(
      "subscription-chip-default",
      defaults.includes(topic),
    );
    chip.textContent = topic;
    chips.append(chip);
  }
  if (subscribed.length === 0) chips.textContent = "No topics";
}

// 4. resident panels: status, counts, topics, queue and inbox
function displayResidents(data) {
  for (const [key, subscriberId] of Object.entries(SUBSCRIBERS)) {
    const messages = data.inbox[key];

    const paused = data.paused && data.paused[key];
    setText(
      `resident-${key}-status`,
      data.subscribers[key] ? "Online" : paused ? "Disconnected" : "Offline",
    );

    // the disconnect / reconnect button follows the server's state
    const connButton = document.getElementById(`resident-${key}-connection`);
    if (connButton && !connButton.disabled) {
      connButton.dataset.paused = paused ? "true" : "false";
      connButton.textContent = paused ? "Reconnect" : "Disconnect";
    }

    // messages still stored at the broker for this resident (not ACKed yet)
    const queue = (data.queue_items && data.queue_items[key]) || [];
    const inInbox = new Set(messages.map((m) => m.message_id));
    const list = document.getElementById(`resident-${key}-queue`);
    setText(`resident-${key}-queue-count`, data.queued_by_subscriber[key]);
    list.innerHTML = "";
    if (queue.length === 0) {
      const empty = document.createElement("li");
      empty.className = "queue-empty";
      empty.textContent = "Queue is empty.";
      list.append(empty);
    }
    for (const item of queue) {
      const li = document.createElement("li");
      // delivered but not ACKed (drop ACKs) vs never delivered (resident offline)
      const state = inInbox.has(item.message_id)
        ? "delivered, waiting for ACK"
        : "not delivered yet";
      li.textContent =
        item.message_id.slice(0, 8) +
        " · " +
        splitBody(item.body).title +
        " · " +
        new Date(item.created_at).toLocaleTimeString() +
        " — " +
        state;
      list.append(li);
    }
    setText(`resident-${key}-received`, data.received_by_subscriber[key]);
    setText(`resident-${key}-queued`, data.queued_by_subscriber[key]);

    // keep the drop ACKs box in step with the server (e.g. after a page reload)
    const dropBox = document.getElementById(`resident-${key}-drop-acks`);
    if (dropBox && !dropBox.disabled && data.drop_acks) {
      dropBox.checked = data.drop_acks[key];
    }

    displayResidentSubscriptions(
      key,
      subscriberId,
      data.routing,
      data.subscription_defaults?.[key] || [],
    );

    // redraw the inbox but keep the scroll position
    const inbox = document.getElementById(`resident-${key}-notifications`);
    const scroll = inbox.scrollTop;
    inbox.innerHTML = "";
    if (messages.length === 0) {
      inbox.innerHTML = '<p class="inbox-empty">No notifications yet.</p>';
    }
    for (const message of messages) {
      inbox.append(notificationCard(message));
    }
    inbox.scrollTop = scroll;
  }
}

// 5a. routing table: which resident is subscribed to each topic
function displayRouting(routing) {
  const tbody = document.getElementById("routing-table");
  tbody.innerHTML = "";
  for (const [topic, subscribers] of Object.entries(routing)) {
    addRow(tbody, [
      topic,
      ...Object.values(SUBSCRIBERS).map((id) =>
        subscribers.includes(id) ? "✓" : "",
      ),
    ]);
  }
}

// 5b. terminal clients: subscribers and publishers started with subscriber.py / publisher.py
function displayTerminalClients(data) {
  const subscribers = data.terminal_subscribers || [];
  const subBody = document.getElementById("terminal-subscribers");
  setText("terminal-subscriber-count", subscribers.length);
  if (subscribers.length === 0) {
    showEmptyRow(
      subBody,
      4,
      "No terminal subscribers yet. Run python backend/subscriber.py jaro-resident",
    );
  } else {
    subBody.innerHTML = "";
    for (const s of subscribers) {
      const status = s.online
        ? "Online"
        : "Offline" +
          (s.last_seen
            ? " since " + new Date(s.last_seen).toLocaleTimeString()
            : "");
      addRow(subBody, [
        s.subscriber_id,
        status,
        s.topics.join(", ") || "none",
        s.queued,
      ]);
    }
  }

  const alerts = data.terminal_publications || [];
  const pubBody = document.getElementById("terminal-publications");
  setText("terminal-publication-count", alerts.length);
  if (alerts.length === 0) {
    showEmptyRow(pubBody, 5, "No terminal alerts yet.");
    return;
  }
  pubBody.innerHTML = "";
  for (const p of alerts) {
    const sent = p.sent ?? 0;
    addRow(pubBody, [
      p.message_id.slice(0, 8),
      p.publisher,
      p.topic,
      splitBody(p.body).title,
      "Sent to " +
        sent +
        (p.recipients > sent ? ", queued " + (p.recipients - sent) : ""),
    ]);
  }
}

// 6. show everything the backend sent
function displayMonitor(data) {
  setText("broker-status", "Broker: " + (data.running ? "Running" : "Stopped"));

  for (const [elementId, field] of Object.entries(monitorFields)) {
    if (data[field] !== undefined && data[field] !== null) {
      setText(elementId, data[field]);
    }
  }

  displayPublications(data.publications);
  displayResidents(data);
  displayRouting(data.routing);
  displayTerminalClients(data);

  setText("broker-log", data.logs.join("\n") || "No broker events yet.");
}

// 7. ask the web server for the latest data
let latestMonitorRequest = 0;
async function refreshMonitor() {
  const request = ++latestMonitorRequest;
  try {
    const response = await fetch("/api/monitor");
    if (!response.ok) {
      throw new Error("Monitoring API unavailable");
    }
    const data = await response.json();
    if (request === latestMonitorRequest) displayMonitor(data);
  } catch (error) {
    if (request === latestMonitorRequest) {
      setText("broker-status", "Broker: Monitoring API unavailable");
    }
  }
}

// 8. get the data when the page opens, then every 3 seconds
refreshMonitor();
setInterval(refreshMonitor, 3000);
