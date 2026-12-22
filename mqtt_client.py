"""
The MQTT client of the Kraken logger.
"""

from types import TracebackType
from typing import Any

import aiomqtt
from paho.mqtt.client import Client as PahoClient

__all__ = ["MqttClient"]


class MqttClient(aiomqtt.Client):
    """
    An aiomqtt client, that does not make asyncio log a traceback, if the broker closes the connection at a bad moment.
    The errors, that matter, are raised as usual. See https://github.com/empicano/aiomqtt/issues/410.
    """

    def _on_socket_register_write(self, client: PahoClient, userdata: Any, sock: Any) -> None:
        """
        Called by paho-mqtt, when it has data to send. aiomqtt lets the event loop watch the socket a moment later, but
        the socket may be closed by then. This checks it first.
        """

        def write() -> None:
            try:
                client.loop_write()
            except Exception as exc:  # pylint: disable=broad-exception-caught
                # The connection is broken. This raises the error, where the client is used.
                if not self._disconnected.done():
                    self._disconnected.set_exception(exc)

        def watch_socket() -> None:
            if sock.fileno() > -1:
                self._loop.add_writer(sock.fileno(), write)

        # paho-mqtt may call this from the thread, that opens the connection
        self._loop.call_soon_threadsafe(watch_socket)

    async def __aexit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, tb: TracebackType | None
    ) -> None:
        """
        Disconnect from the broker. If the connection was lost before, aiomqtt does not look at the reason, and asyncio
        reports it as an exception, that was never retrieved.
        """
        if self._disconnected.done():
            self._disconnected.exception()  # Mark the reason as seen
        await super().__aexit__(exc_type, exc, tb)
