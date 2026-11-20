"""Resident dashboard for the Iloilo ReliefConnect demo."""

import argparse
import sqlite3
from contextlib import closing
from queue import Empty, Queue
from threading import Thread

import customtkinter as ctk

from shared.protocol import DEFAULT_HOST, DEFAULT_PORT
from subscriber.notification_manager import get_notifications, open_inbox, save_notification
from subscriber.subscriber_client import listen_for_announcements
from subscriber.subscription_preferences import PROFILES, TOPICS, build_topic_filters


class ResidentApp(ctk.CTk):
    def __init__(self, args):
        super().__init__()
        self.args = args
        self.topics = build_topic_filters(args.profile, args.topic)
        self.subscriber_id = args.id or args.profile
        self.events = Queue()

        profile_name, _ = PROFILES[args.profile]
        self.title(f"Iloilo ReliefConnect - {profile_name}")
        self.geometry("640x520")
        self.minsize(500, 400)
        self.columnconfigure(0, weight=1)
        self.rowconfigure(6, weight=1)

        ctk.CTkLabel(self, text=profile_name, font=ctk.CTkFont(size=22, weight="bold")).grid(
            row=0, column=0, sticky="w", padx=20, pady=(16, 0)
        )
        self.status = ctk.CTkLabel(self, text="", wraplength=440, justify="left")
        self.status.grid(row=1, column=0, sticky="w", padx=20, pady=(4, 0))
        self.connect_button = ctk.CTkButton(self, text="Connect", command=self.connect)
        self.connect_button.grid(row=2, column=0, sticky="w", padx=20, pady=(4, 10))
        ctk.CTkLabel(self, text="Requested topics", anchor="w").grid(
            row=3, column=0, sticky="ew", padx=20
        )
        ctk.CTkLabel(self, text=", ".join(self.topics), wraplength=440, justify="left").grid(
            row=4, column=0, sticky="w", padx=20, pady=(0, 10)
        )
        ctk.CTkLabel(self, text="Announcements").grid(row=5, column=0, sticky="w", padx=20)
        self.inbox = ctk.CTkTextbox(self, wrap="word", state="disabled")
        self.inbox.grid(row=6, column=0, sticky="nsew", padx=20, pady=(0, 20))

        self.connect()
        self.after(100, self.process_events)

    def connect(self):
        self.connect_button.configure(state="disabled")
        self.status.configure(text=f"Connecting as {self.subscriber_id}...")
        Thread(target=self.listen, daemon=True).start()

    def listen(self):
        # The worker owns its socket and SQLite connection. The main thread
        # owns the widgets (Coulouris et al., 2012, §7.4, on threads).
        try:
            with closing(open_inbox(self.args.inbox)) as inbox:
                self.events.put(("history", get_notifications(inbox, self.subscriber_id)))

                def on_announcement(message):
                    if save_notification(inbox, self.subscriber_id, message):
                        self.events.put(("announcement", message))

                # Indirect communication (§6.1): residents connect to the
                # broker and can receive notices published while they were away.
                listen_for_announcements(
                    self.args.host, self.args.port, self.subscriber_id, self.topics,
                    on_connected=lambda identity: self.events.put(("connected", identity)),
                    on_announcement=on_announcement,
                )
        except (OSError, ValueError, sqlite3.Error) as error:
            self.events.put(("disconnected", str(error)))

    def process_events(self):
        # Process a bounded batch so a burst of announcements leaves the UI responsive.
        for _ in range(50):
            try:
                event, data = self.events.get_nowait()
            except Empty:
                break
            if event == "connected":
                self.status.configure(text=f"Connected as {data}")
            elif event == "disconnected":
                self.status.configure(text=f"Offline: {data}")
                self.connect_button.configure(state="normal")
            elif event == "history":
                self.show_notifications(data, replace=True)
            elif event == "announcement":
                self.show_notifications([data])
        self.after(100, self.process_events)

    def show_notifications(self, notifications, *, replace=False):
        self.inbox.configure(state="normal")
        if replace:
            self.inbox.delete("1.0", "end")
        for item in notifications:
            self.inbox.insert(
                "end",
                f"{item['topic']}  |  {item['created_at']}\n"
                f"From: {item['publisher']}\n{item['body']}\n\n",
            )
        self.inbox.see("end")
        self.inbox.configure(state="disabled")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("profile", choices=PROFILES, help="Choose a demo subscription profile")
    parser.add_argument("--id", help="Override the profile's stable subscriber ID")
    parser.add_argument("--topic", choices=TOPICS, action="append", default=[],
                        help="Add a topic to the profile defaults. Repeat to add more.")
    parser.add_argument("--host", default=DEFAULT_HOST)
    parser.add_argument("--port", type=int, default=DEFAULT_PORT)
    parser.add_argument("--inbox", default="resident_notifications.db", help="Local inbox file")
    args = parser.parse_args()
    if not 1 <= args.port <= 65535:
        parser.error("--port must be between 1 and 65535")
    if args.id is not None:
        args.id = args.id.strip()
        if not args.id or len(args.id) > 200:
            parser.error("--id must contain 1 to 200 characters")
    ResidentApp(args).mainloop()


if __name__ == "__main__":
    main()
