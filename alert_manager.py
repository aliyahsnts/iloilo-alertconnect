
"""Validates topics and announcement information."""

VALID_TOPICS = {
    "relief.jaro.tabuc_suba",
    "alerts.jaro.tabuc_suba",
    "relief.lapaz.nabitasan",
    "alerts.lapaz.nabitasan",
    "alerts.citywide",
}


def validate_topic(topic):
    """Check whether the topic exists in the approved topic list."""

    if topic not in VALID_TOPICS:
        raise ValueError("Invalid announcement topic")

    return topic

def validate_announcement(title, message):
    """Check whether an announcement has a valid title and message."""

    if not isinstance(title, str) or not title.strip():
        raise ValueError("Announcement title cannot be empty")

    if not isinstance(message, str) or not message.strip():
        raise ValueError("Announcement message cannot be empty")

    if len(message.strip()) > 1000:
        raise ValueError("Announcement message cannot exceed 1000 characters")

    return title.strip(), message.strip()

# Prepare the announcement that will be sent
# No parameter identifying which BDRRMC the publisher belongs to and allows any publisher using it to prepare announcements for all five approved topics.
def create_announcement(topic, title, message): 
    """Create an announcement after validating its information."""

    topic = validate_topic(topic)

    title, message = validate_announcement(title, message)

    body = f"{title}\n\n{message}"

    if len(body) > 1000:
        raise ValueError("Complete announcement cannot exceed 1000 characters")

    announcement = {
        "type": "PUBLISH",
        "topic": topic,
        "body": body
    }

    return announcement


