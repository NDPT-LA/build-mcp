import os
import signal
import sys
from threading import Thread


def watch_workflow_parent() -> None:
    if os.getenv("BUILD_MCP_WATCH_PARENT") != "1":
        return

    def stop_on_parent_exit() -> None:
        # The workflow owns the write end of stdin. Even SIGKILL closes that end.
        while os.read(sys.stdin.fileno(), 4096):
            pass
        os.kill(os.getpid(), signal.SIGTERM)

    Thread(target=stop_on_parent_exit, daemon=True).start()
