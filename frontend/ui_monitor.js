/* Iloilo ReliefConnect - Broker Monitoring */
// Asks web_server.py for the latest broker data every 3 seconds and fills in the dashboard.

// Resident panel -> subscriber ID used by web_server.py
const SUBSCRIBERS = {
  a: "web-jaro-resident",
  b: "web-la-paz-resident",
  c: "web-city-volunteer",
};

const PUBLISHER_AREAS = ["jaro", "lapaz", "citywide"];

// 1. Match the HTML element IDs with the backend data names.Fields the backend doesn't send yet just stay as blank "—".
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

// Helpers. textContent is used everywhere so alert text can't inject HTML.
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

// The server builds bodies as "[WARNING] Title\n\nMessage", so split them back apart.
function splitBody(body) {
  const match = body.match(/^\[(\w+)\] (.*)\n\n([\s\S]*)$/);
  if (!match) {
    return { priority: "", title: body, message: "" };
  }
  return { priority: match[1], title: match[2], message: match[3] };
}

// 2. Published Alerts table under each publisher.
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

// 3. One notification card in a resident's inbox.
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

// 4. Resident panels: status, counts, subscribed topics and inbox.
function displayResidents(data) {
  for (const [key, subscriberId] of Object.entries(SUBSCRIBERS)) {
    const messages = data.inbox[key];

    const paused = data.paused && data.paused[key];
    setText(
      `resident-${key}-status`,
      data.subscribers[key] ? "Online" : paused ? "Disconnected" : "Offline",
    );

    // Disconnect / Reconnect button follows the server's state.
    const connButton = document.getElementById(`resident-${key}-connection`);
    if (connButton && !connButton.disabled) {
      connButton.dataset.paused = paused ? "true" : "false";
      connButton.textContent = paused ? "Reconnect" : "Disconnect";
    }

    // Messages still stored at the broker for this resident (not yet ACKed).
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
      // Delivered but not ACKed (Drop ACKs) vs. never delivered (resident offline).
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

    // Keep the Drop ACKs box in step with the server (e.g. after a page reload).
    const dropBox = document.getElementById(`resident-${key}-drop-acks`);
    if (dropBox && !dropBox.disabled && data.drop_acks) {
      dropBox.checked = data.drop_acks[key];
    }

    // Subscribed topics come from the broker's routing table.
    const chips = document.getElementById(`resident-${key}-topics`);
    chips.innerHTML = "";
    for (const [topic, subscribers] of Object.entries(data.routing)) {
      if (subscribers.includes(subscriberId)) {
        const chip = document.createElement("span");
        chip.className = "subscription-chip";
        chip.textContent = topic;
        chips.append(chip);
      }
    }

    // Redraw the inbox but keep the scroll position.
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

// 5. Routing table: which resident is subscribed to each topic.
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

// 6. Display everything the backend sent.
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

  setText("broker-log", data.logs.join("\n") || "No broker events yet.");
}

// 7. Request monitoring information from the Python web server.
async function refreshMonitor() {
  try {
    const response = await fetch("/api/monitor");
    if (!response.ok) {
      throw new Error("Monitoring API unavailable");
    }
    displayMonitor(await response.json());
  } catch (error) {
    setText("broker-status", "Broker: Monitoring API unavailable");
  }
}

// 8. Get monitoring data when the page opens, then every 3 seconds.
refreshMonitor();
setInterval(refreshMonitor, 3000);
