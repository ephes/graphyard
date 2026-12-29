"""Expire an exchange deadline in a chosen phase, however busy the machine is."""

import asyncio

from graphyard import influx


class ExchangeDeadline:
    """Hold back the ``asyncio.timeout`` of an exchange until a fake starts it.

    A short real deadline would also count client start-up, so a loaded machine
    could reach it before the phase under test.
    """

    def __init__(self, monkeypatch):
        self.delays = []
        self._timeouts = []
        original = asyncio.timeout

        def timeout(delay):
            self.delays.append(delay)
            self._timeouts.append(original(None))
            return self._timeouts[-1]

        monkeypatch.setattr(influx.asyncio, "timeout", timeout)

    def start(self):
        (timeout,) = self._timeouts
        if timeout.when() is None:
            timeout.reschedule(asyncio.get_running_loop().time() + 0.05)
