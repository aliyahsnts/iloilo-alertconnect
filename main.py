"""Start a resident subscriber that prints announcements."""

from protocol import DEFAULT_HOST, DEFAULT_PORT
from subscriber import listen_for_announcements

def show(message):
    print(f"[{message['topic']}] from {message['publisher']}: {message['body']}")

if __name__ == "__main__":
    subscriber_id = input("Your ID (e.g. resident1): ").strip()
    topics = [t.strip() for t in input("Barangay topics, separated by commas: ").split(",")]
    try:
        listen_for_announcements(
            DEFAULT_HOST, DEFAULT_PORT, subscriber_id, topics,
            on_connected=lambda sid: print(f"{sid} connected. Waiting for announcements..."),
            on_announcement=show,
        )
    except (OSError, ValueError, ConnectionError) as error:
        print(f"Subscriber error: {error}")
    except KeyboardInterrupt:
        print("\nSubscriber stopped.")