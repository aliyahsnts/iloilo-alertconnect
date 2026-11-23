"""Default topic subscriptions for the three classroom demo profiles."""

# These three alert keys are the full catalog used by the broker and dashboards.
JARO_TOPICS = ("alerts.jaro.tabuc_suba",)
LA_PAZ_TOPICS = ("alerts.lapaz.nabitasan",)
CITYWIDE_TOPICS = ("alerts.citywide",)
TOPICS = JARO_TOPICS + LA_PAZ_TOPICS + CITYWIDE_TOPICS

# The subscription matrix defines where each resident starts.
PROFILES = {
    "jaro-resident": ("Jaro Resident", JARO_TOPICS + CITYWIDE_TOPICS),
    "la-paz-resident": ("La Paz Resident", LA_PAZ_TOPICS + CITYWIDE_TOPICS),
    "city-volunteer": ("City Volunteer", TOPICS),
}


def build_topic_filters(profile, extra_topics=()):
    """Return the profile defaults plus any explicitly selected topics."""
    # Coulouris et al. (2012, §6.3): the broker matches exact topic keys.
    # Dots group related topics by name. Every key is registered individually.
    _, default_topics = PROFILES[profile]
    topics = dict.fromkeys(default_topics)
    for topic in extra_topics:
        if topic not in TOPICS:
            raise ValueError(f"Unknown topic: {topic}")
        topics[topic] = None
    return list(topics)
