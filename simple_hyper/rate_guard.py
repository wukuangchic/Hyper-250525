"""Shared handling for consecutive HTTP 429 responses."""

import threading
import time


class RateGuard:
    def __init__(self, limit=3, pause=60, clock=time.monotonic):
        self.limit = limit
        self.pause = pause
        self.clock = clock
        self.lock = threading.Lock()
        self.consecutive = 0
        self.until = 0.0
        self.tripped = False

    def record(self, limited):
        with self.lock:
            if limited:
                self.consecutive += 1
                if self.consecutive >= self.limit:
                    self.tripped = True
                    self.until = max(self.until, self.clock() + self.pause)
                    return True
            else:
                self.consecutive = 0
            return False

    def remaining(self):
        with self.lock:
            if self.until and self.clock() >= self.until:
                self.until = 0
                self.consecutive = 0
            return max(0.0, self.until - self.clock())
