"""Terminal commands for the web dashboard.

web_server.py reads commands typed in its terminal and runs them here. They call the same
Dashboard methods as the buttons, so a command typed here shows up on the dashboard and vice versa.
"""

import shlex

from subscription_preferences import TOPICS

# Short names accepted in commands, alongside the full names
RESIDENT_NAMES = {"a": "a", "jaro": "a", "b": "b", "lapaz": "b", "la-paz": "b",
                  "c": "c", "volunteer": "c", "city": "c"}
PUBLISHER_NAMES = {"jaro": "jaro", "lapaz": "lapaz", "la-paz": "lapaz",
                   "citywide": "citywide", "cdrrmo": "citywide", "city": "citywide"}
TOPIC_NAMES = {"jaro": "alerts.jaro.tabuc_suba", "tabuc_suba": "alerts.jaro.tabuc_suba",
               "lapaz": "alerts.lapaz.nabitasan", "nabitasan": "alerts.lapaz.nabitasan",
               "citywide": "alerts.citywide", "city": "alerts.citywide"}

HELP = """Commands (residents: a/jaro, b/lapaz, c/volunteer; topics: jaro, lapaz, citywide or the full name)
  publish <publisher> <topic> "<title>" "<message>" [CRITICAL|WARNING|ADVISORY]
        publisher: jaro, lapaz or citywide (Iloilo CDRRMO)
        e.g. publish citywide jaro "Flood warning" "Water levels are rising" CRITICAL
  subscribe <resident> <topic>      unsubscribe <resident> <topic>
  disconnect <resident>             reconnect <resident>
  dropacks <resident> on|off
  status                            show each resident's connection, queue and topics
  queue <resident>                  list the messages waiting in that resident's broker queue
  help                              show this list
  quit                              stop the web server (Ctrl+C also works)"""


def pick(names, value, kind):
    value = value.lower()
    if value in names:
        return names[value]
    if value in names.values():
        return value
    raise ValueError(f"Unknown {kind}: {value}")


def pick_topic(value):
    return value if value in TOPICS else pick(TOPIC_NAMES, value, "topic")


def on_off(value):
    if value.lower() not in ("on", "off"):
        raise ValueError("Use on or off")
    return value.lower() == "on"


def show_status(dashboard):
    data = dashboard.snapshot()
    for key, resident in dashboard.residents.items():
        state = "online" if data["subscribers"][key] else (
            "disconnected" if data["paused"][key] else "offline")
        topics = [t for t, subs in data["routing"].items() if resident.subscriber_id in subs]
        print(f"  {key.upper()}  {resident.subscriber_id:<22} {state:<12} "
              f"queued: {data['queued_by_subscriber'][key]:<3} received: "
              f"{data['received_by_subscriber'][key]:<3} drop ACKs: "
              f"{'on' if data['drop_acks'][key] else 'off'}")
        print(f"     topics: {', '.join(topics) or 'none'}")


def show_queue(dashboard, key):
    items = dashboard.snapshot()["queue_items"][key]
    if not items:
        print("  Queue is empty.")
    for item in items:
        title = item["body"].split("\n", 1)[0]
        print(f"  {item['message_id'][:8]}  {item['topic']:<24} {title}")


def run_command(dashboard, line):
    words = shlex.split(line)
    if not words:
        return
    command, args = words[0].lower(), words[1:]

    def need(count, usage):
        if len(args) < count:
            raise ValueError(f"Usage: {usage}")

    def resident():
        return pick(RESIDENT_NAMES, args[0], "resident")

    if command == "help":
        print(HELP)
    elif command == "publish":
        need(4, 'publish <publisher> <topic> "<title>" "<message>" [priority]')
        priority = args[4].upper() if len(args) > 4 else "WARNING"
        result = dashboard.publish(pick(PUBLISHER_NAMES, args[0], "publisher"),
                                   pick_topic(args[1]), args[2], args[3], priority)
        print(f"  Published {result['message_id'][:8]} to {result['recipients']} subscriber(s).")
    elif command in ("subscribe", "unsubscribe"):
        need(2, f"{command} <resident> <topic>")
        dashboard.set_subscription(resident(), pick_topic(args[1]), command == "subscribe")
    elif command in ("disconnect", "reconnect"):
        need(1, f"{command} <resident>")
        dashboard.set_connection(resident(), command == "reconnect")
    elif command == "dropacks":
        need(2, "dropacks <resident> on|off")
        dashboard.set_drop_acks(resident(), on_off(args[1]))
    elif command == "status":
        show_status(dashboard)
    elif command == "queue":
        need(1, "queue <resident>")
        show_queue(dashboard, resident())
    elif command in ("quit", "exit"):
        raise KeyboardInterrupt
    else:
        raise ValueError(f"Unknown command: {command}. Type help for the list.")


def run(dashboard):
    """Read commands typed in the terminal while the dashboard keeps running."""
    while True:
        line = input()  # no prompt text, so log lines printing meanwhile stay readable
        try:
            run_command(dashboard, line)
        except (ValueError, AttributeError) as error:  # bad input, or the broker replied ERROR
            print(f"  Error: {error}")
        except OSError as error:
            print(f"  Broker unavailable: {error}")