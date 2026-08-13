"""Tolerance for firmware-corrupted bucket keys.

Some Gen2/v3 firmware can append a suffix such as " ._sync" or
" .$version" to a bucket's normal object key, then send that corrupted
key back in later requests.

A valid Nest bucket key never contains a space, so everything from the
first space onward can safely be treated as firmware-added corruption.
"""


def is_corrupted_key(object_key: str) -> bool:
    """Return True when a bucket key contains a firmware corruption suffix."""
    return " " in object_key


def canonical_object_key(object_key: str) -> str:
    """Strip a firmware-added suffix and return the real bucket key."""
    return object_key.split(" ", 1)[0] if object_key else object_key