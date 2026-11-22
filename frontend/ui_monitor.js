
/* Iloilo ReliefConnect - Broker Monitoring */

// 1. Match the HTML element IDs with the backend data names.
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
    "broker-uptime": "broker_uptime"
};

// 2. Display the broker information on the dashboard.
function displayMonitor(data) {

    // Update the broker connection status.
    document.getElementById("broker-status").textContent =
        "Broker: " + (data.running ? "Running" : "Stopped");

    // Update the delivery statistics.
    for (const [elementId, field] of Object.entries(monitorFields)) {
        if (data[field] !== undefined && data[field] !== null) {
            document.getElementById(elementId).textContent = data[field];
        }
    }

    // Update the broker logs.
    if (Array.isArray(data.logs)) {
        document.getElementById("broker-log").textContent =
            data.logs.join("\n") || "No broker events yet.";
    }
}

// 3. Request monitoring information from the Python web server.
async function refreshMonitor() {
    try {
        const response = await fetch("/api/monitor");

        if (!response.ok) {
            throw new Error("Monitoring API unavailable");
        }

        const data = await response.json();

        // Display the information received.
        displayMonitor(data);

    } catch (error) {
        // Show this if the monitoring API is unavailable.
        document.getElementById("broker-status").textContent =
            "Broker: Monitoring API unavailable";
    }
}

// 4. Get monitoring data when the page opens.
refreshMonitor();

// 5. Refresh the monitoring information every 3 seconds.
setInterval(refreshMonitor, 3000);
