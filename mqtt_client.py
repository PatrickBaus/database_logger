"""
The MQTT client of the Kraken logger.
"""

import asyncio
from types import TracebackType
from typing import Any

import aiomqtt
from aiomqtt.client import MessagesIterator
from paho.mqtt.client import Client as PahoClient
from paho.mqtt.client import MQTTMessage

__all__ = ["MqttClient"]


class ReceivedMessages(MessagesIterator):  # pylint: disable=too-few-public-methods
    """
    The messages received by an `MqttClient`. A message is either returned or left in the queue of the client. The
    iterator of aiomqtt drops the message, that it has just taken from the queue, if it is cancelled. If the connection
    is lost, the messages received before are returned first.
    """

    _client: "MqttClient"

    async def __anext__(self) -> aiomqtt.Message:
        # pylint: disable=protected-access
        queue = self._client._queue
        disconnected: asyncio.Future[Any] = self._client._disconnected
        while queue.empty():
            if disconnected.done():
                raise aiomqtt.MqttError("Disconnected during message iteration") from disconnected.exception()
            self._client.message_received.clear()
            message_received = asyncio.create_task(self._client.message_received.wait())
            try:
                await asyncio.wait({message_received, disconnected}, return_when=asyncio.FIRST_COMPLETED)
            finally:
                message_received.cancel()
        return queue.get_nowait()


class MqttClient(aiomqtt.Client):
    """
    An aiomqtt client, that does not make asyncio log a traceback, if the broker closes the connection at a bad moment.
    The errors, that matter, are raised as usual. See https://github.com/empicano/aiomqtt/issues/410. It also does not
    lose the messages it has received, when it is stopped.
    """

    def __init__(self, *args: Any, **kwargs: Any):
        super().__init__(*args, **kwargs)
        self.message_received = asyncio.Event()

    @property
    def messages(self) -> ReceivedMessages:
        """The messages received from the broker."""
        return ReceivedMessages(self)

    def take_messages(self) -> list[aiomqtt.Message]:
        """
        Return the messages, that were received, but not read from `messages`, and forget them. The broker does not send
        them again, because paho-mqtt has already acknowledged them.
        """
        return [self._queue.get_nowait() for _ in range(self._queue.qsize())]

    def _on_message(self, client: PahoClient, userdata: Any, message: MQTTMessage) -> None:
        """
        Called by paho-mqtt, when a message was received.
        """
        super()._on_message(client, userdata, message)
        self.message_received.set()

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

    def _on_disconnect(self, *args: Any, **kwargs: Any) -> None:
        """
        Called by paho-mqtt, when the connection is lost. aiomqtt drops the reason, if this happens while connecting.
        """
        super()._on_disconnect(*args, **kwargs)
        self._mark_reason_as_seen()

    async def __aexit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, tb: TracebackType | None
    ) -> None:
        """
        Disconnect from the broker. aiomqtt does not look at the reason, if the connection was lost before.
        """
        self._mark_reason_as_seen()
        await super().__aexit__(exc_type, exc, tb)

    def _mark_reason_as_seen(self) -> None:
        """
        Look at the reason of a lost connection, so that asyncio does not report it as an exception, that was never
        retrieved. It is still raised, where the client is used. There is no reason, if waiting for the end of the
        connection was cancelled.
        """
        if self._disconnected.done() and not self._disconnected.cancelled():
            self._disconnected.exception()
