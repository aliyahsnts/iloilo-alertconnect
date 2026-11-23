# subscription_preferences.py
# the topic list and the default topics for each resident profile in the demo.

# these three alert topics are the full list used by the broker and the dashboards
JARO_TOPICS = ("alerts.jaro.tabuc_suba",)
LA_PAZ_TOPICS = ("alerts.lapaz.nabitasan",)
CITYWIDE_TOPICS = ("alerts.citywide",)
TOPICS = JARO_TOPICS + LA_PAZ_TOPICS + CITYWIDE_TOPICS

# short names the terminal commands accept, besides the full topic names
TOPIC_ALIASES = {"jaro": "alerts.jaro.tabuc_suba", "tabuc_suba": "alerts.jaro.tabuc_suba",
                 "lapaz": "alerts.lapaz.nabitasan", "la-paz": "alerts.lapaz.nabitasan",
                 "nabitasan": "alerts.lapaz.nabitasan",
                 "citywide": "alerts.citywide", "city": "alerts.citywide"}


# resolve_topic - turn a full topic name or a short name (jaro, lapaz, citywide) into the full topic
def resolve_topic(name):
    key = name.lower()
    if key in TOPICS:
        return key
    if key in TOPIC_ALIASES:
        return TOPIC_ALIASES[key]
    raise ValueError(f"Unknown topic: {name}")

# the subscription matrix: where each resident starts
PROFILES = {
    "jaro-resident": ("Jaro Resident", JARO_TOPICS + CITYWIDE_TOPICS),
    "la-paz-resident": ("La Paz Resident", LA_PAZ_TOPICS + CITYWIDE_TOPICS),
    "city-volunteer": ("City Volunteer", TOPICS),
}

# build_topic_filters - the profile's default topics plus any extra ones picked.
# the broker matches exact topic keys (Coulouris et al., 2012, S6.3). the dots just group related topics by name, and every key is registered on its own.
def build_topic_filters(profile, extra_topics=()):
    _, default_topics = PROFILES[profile]
    topics = dict.fromkeys(default_topics)
    for topic in extra_topics:
        if topic not in TOPICS:
            raise ValueError(f"Unknown topic: {topic}")
        topics[topic] = None
    return list(topics)