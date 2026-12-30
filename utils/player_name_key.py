"""Canonical NBA player-name key for joining data feeds."""

from functools import lru_cache

from utils.name_normalize import normalize_player_name


_NICKNAME_MAP = {
    "ronald": "ron",
    "william": "will",
    "robert": "rob",
    "kenneth": "ken",
    "nicholas": "nick",
    "christopher": "chris",
    "timothy": "tim",
    "matthew": "matt",
    "daniel": "dan",
    "michael": "mike",
    "joseph": "joe",
    "edward": "ed",
    "anthony": "tony",
    "richard": "rich",
    "thomas": "tom",
    "benjamin": "ben",
    "gregory": "greg",
    "gerald": "gerry",
    "patrick": "pat",
    "jeffrey": "jeff",
    "cameron": "cam",
}

_PLAYER_NAME_ALIASES = {
    "greg jackson": "gg jackson",
    "alex sarr": "alexandre sarr",
    "nicolas claxton": "nic claxton",
    "nicolas batum": "nic batum",
    "patty mills": "pat mills",
    "egor dmin": "egor demin",
    "moe wagner": "moritz wagner",
    "lu dort": "luguentz dort",
    "carlton carrington": "bub carrington",
}

_CYRILLIC_MAP = {
    "а": "a", "б": "b", "в": "v", "г": "g", "д": "d", "е": "e",
    "ё": "e", "ж": "zh", "з": "z", "и": "i", "й": "y", "к": "k",
    "л": "l", "м": "m", "н": "n", "о": "o", "п": "p", "р": "r",
    "с": "s", "т": "t", "у": "u", "ф": "f", "х": "kh", "ц": "ts",
    "ч": "ch", "ш": "sh", "щ": "shch", "ъ": "", "ы": "y", "ь": "",
    "э": "e", "ю": "yu", "я": "ya",
}


def nba_player_name_key(name):
    """Normalize punctuation, encoding, accents, and common suffixes."""
    if not isinstance(name, str) or not name:
        return ""

    return _string_key(name)


@lru_cache(maxsize=8192)
def _string_key(name):
    fixed = name
    for _ in range(2):
        try:
            fixed = fixed.encode("latin-1").decode("utf-8")
        except (UnicodeDecodeError, UnicodeEncodeError):
            break

    fixed = "".join(
        _CYRILLIC_MAP.get(char, _CYRILLIC_MAP.get(char.lower(), char))
        for char in fixed
    )
    key = normalize_player_name(fixed)

    parts = key.split(" ", 1)
    if len(parts) == 2 and parts[0] in _NICKNAME_MAP:
        key = f"{_NICKNAME_MAP[parts[0]]} {parts[1]}"
    return _PLAYER_NAME_ALIASES.get(key, key)
