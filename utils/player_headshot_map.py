"""Helpers for resolving player headshots from sources with clear priority."""


def merge_headshot_maps(*sources):
    """Merge name-keyed maps from highest to lowest priority.

    Each source should already use the same normalized player-name keys. A URL
    from an earlier source is retained when lower-priority sources contain the
    same key.
    """
    merged = {}
    for source in sources:
        for key, url in (source or {}).items():
            if key and url:
                merged.setdefault(key, url)
    return merged
