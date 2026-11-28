CHANNEL_PREFIX = "build-mcp://channels/"
CHANNEL_RESOURCE = CHANNEL_PREFIX + "{key}"


def channel_uri(channel: str) -> str:
    """Encode arbitrary channel names as a single URI path segment."""
    return CHANNEL_RESOURCE.format(key=channel.encode("utf-8").hex())


def channel_from_uri(uri: str) -> str:
    try:
        channel = bytes.fromhex(uri.removeprefix(CHANNEL_PREFIX)).decode("utf-8")
    except ValueError:
        raise ValueError("Invalid channel resource URI.") from None
    if not channel.strip() or channel_uri(channel) != uri:
        raise ValueError("Invalid channel resource URI.")
    return channel
