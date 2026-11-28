CHANNEL_RESOURCE = "build-mcp://channels/{key}"


def channel_uri(channel: str) -> str:
    """Encode arbitrary channel names as a single URI path segment."""
    return CHANNEL_RESOURCE.format(key=channel.encode("utf-8").hex())
