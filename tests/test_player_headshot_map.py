from utils.player_headshot_map import merge_headshot_maps


def test_current_espn_cutout_wins_over_stored_and_static_portraits():
    merged = merge_headshot_maps(
        {"lu dort": "https://a.espncdn.com/i/headshots/nba/players/full/4397020.png"},
        {"lu dort": "https://example.test/old-stored.jpg"},
        {"lu dort": "https://example.test/old-static.jpg"},
    )

    assert merged["lu dort"] == (
        "https://a.espncdn.com/i/headshots/nba/players/full/4397020.png"
    )


def test_lower_priority_source_fills_missing_players():
    merged = merge_headshot_maps(
        {"player one": "https://example.test/one.png"},
        {"player two": "https://example.test/two.png"},
        {"player three": "https://example.test/three.jpg"},
    )

    assert merged == {
        "player one": "https://example.test/one.png",
        "player two": "https://example.test/two.png",
        "player three": "https://example.test/three.jpg",
    }


def test_empty_keys_and_urls_are_ignored():
    assert merge_headshot_maps(
        {"": "https://example.test/no-name.png", "missing-url": ""},
        None,
    ) == {}
