"""
Tests for the MQTT client against a fake broker, that closes the connection at a bad moment.
"""

import asyncio
import gc
import socket
from unittest.mock import Mock

import aiomqtt
import pytest
from paho.mqtt.packettypes import PacketTypes
from paho.mqtt.reasoncodes import ReasonCode

from mqtt_client import MqttClient
from tests.helpers import TEST_TIMEOUT

CONNACK = b"\x20\x02\x00\x00"


async def reject_subscription(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    """Accept the connection, reject the subscription and close the connection right away, like RabbitMQ."""
    await reader.read(1024)
    writer.write(CONNACK)
    subscribe = await reader.read(1024)
    writer.write(b"\x90\x03" + subscribe[2:4] + b"\x80")
    writer.close()


async def drop_connection(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    """Accept the connection and close it right away."""
    await reader.read(1024)
    writer.write(CONNACK)
    writer.close()


async def accept_connection(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    """Accept the connection and keep it, until the client disconnects."""
    await reader.read(1024)
    writer.write(CONNACK)
    await reader.read(1024)
    writer.close()


def asyncio_errors(caplog) -> list[str]:
    """Return the errors, that asyncio reports, because nobody has handled them."""
    return [record.getMessage() for record in caplog.records if record.name == "asyncio"]


def run_with_broker(broker, session) -> None:
    """Run the session with a client connected to the broker, then let asyncio report the errors nobody looked at."""

    async def scenario() -> None:
        async with asyncio.timeout(TEST_TIMEOUT):
            async with await asyncio.start_server(broker, "127.0.0.1", 0) as server:
                await session(MqttClient("127.0.0.1", server.sockets[0].getsockname()[1]))
                gc.collect()
                await asyncio.sleep(0)

    asyncio.run(scenario())


def test_the_broker_closes_the_connection_while_the_client_disconnects(caplog):
    """No traceback is logged, if the socket is closed, before the event loop can watch it."""

    async def session(client: MqttClient) -> None:
        async with client:
            await client.subscribe("sensors/#")

    run_with_broker(reject_subscription, session)

    assert not asyncio_errors(caplog)


def test_the_socket_is_closed_before_it_is_watched(caplog):
    """A socket, that is closed before the event loop gets to it, is not watched."""

    async def scenario() -> None:
        ours, theirs = socket.socketpair()
        with ours, theirs:
            MqttClient("broker.example")._on_socket_register_write(  # pylint: disable=protected-access
                Mock(), None, ours
            )
        await asyncio.sleep(0)

    asyncio.run(scenario())

    assert not asyncio_errors(caplog)


def test_the_connection_is_lost_before_the_client_disconnects(caplog):
    """The reason of a lost connection is not reported by asyncio as an exception, that was never retrieved."""

    async def session(client: MqttClient) -> None:
        async with client:
            while client._client.is_connected():  # pylint: disable=protected-access
                await asyncio.sleep(0.01)
            with pytest.raises(aiomqtt.MqttCodeError):
                await client.subscribe("sensors/#")

    run_with_broker(drop_connection, session)

    assert not asyncio_errors(caplog)


def test_the_connection_is_lost_while_the_client_connects(caplog):
    """aiomqtt drops the reason, if the connection is lost, before the client is ready. asyncio does not report it."""

    async def scenario() -> None:
        client = MqttClient("broker.example")
        client._connected.set_result(None)  # pylint: disable=protected-access
        reason = ReasonCode(PacketTypes.DISCONNECT, "Unspecified error")
        client._on_disconnect(Mock(), None, Mock(), reason)  # pylint: disable=protected-access
        client._disconnected = asyncio.Future()  # pylint: disable=protected-access
        gc.collect()
        await asyncio.sleep(0)

    asyncio.run(scenario())

    assert not asyncio_errors(caplog)


def test_the_client_is_cancelled_while_it_disconnects(caplog):
    """A task, that is cancelled again while its client disconnects, does not make asyncio log an error."""

    async def session(client: MqttClient) -> None:
        connected = asyncio.Event()

        async def work() -> None:
            async with client:
                connected.set()
                await asyncio.Event().wait()

        task = asyncio.create_task(work())
        await connected.wait()
        task.cancel()
        await asyncio.sleep(0)  # The client starts to disconnect
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert client._disconnected.cancelled()  # pylint: disable=protected-access
        while client._client.socket() is not None:  # pylint: disable=protected-access
            await asyncio.sleep(0.01)

    run_with_broker(accept_connection, session)

    assert not asyncio_errors(caplog)


def test_an_error_when_sending_is_raised(caplog):
    """If sending fails, the client raises the error, where it waits for messages. Only the first error counts."""

    async def scenario() -> None:
        client = MqttClient("broker.example")
        paho = Mock()
        paho.loop_write.side_effect = [BrokenPipeError("first"), BrokenPipeError("second")]
        ours, theirs = socket.socketpair()
        with ours, theirs:
            client._on_socket_register_write(paho, None, ours)  # pylint: disable=protected-access
            async with asyncio.timeout(TEST_TIMEOUT):
                while paho.loop_write.call_count < 2:
                    await asyncio.sleep(0)
                with pytest.raises(aiomqtt.MqttError) as error:
                    await anext(client.messages)
            asyncio.get_running_loop().remove_writer(ours)
        assert str(error.value.__cause__) == "first"

    asyncio.run(scenario())

    assert not asyncio_errors(caplog)


def publish(number: int) -> bytes:
    """Create the packet of a message with QoS 0, that has the number as its payload."""
    payload = b"%03d" % number
    return b"\x30\x06\x00\x01s" + payload


@pytest.mark.parametrize("steps", range(12))
def test_no_message_is_lost_when_reading_is_cancelled(steps):
    """
    A message is either read or still there, no matter at which step of the event loop the reader is cancelled. The
    messages, that were received before the connection was lost, can still be read.
    """
    count = 20

    async def send_messages(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        await reader.read(1024)
        writer.write(CONNACK + b"".join(publish(i) for i in range(count)))
        writer.close()

    async def session(client: MqttClient) -> None:
        received = []

        async def read() -> None:
            async for message in client.messages:
                received.append(message)
                await asyncio.sleep(0)

        async with client:
            reader = asyncio.create_task(read())
            for _ in range(steps):
                await asyncio.sleep(0)
            reader.cancel()
            with pytest.raises(asyncio.CancelledError):
                await reader
            with pytest.raises(aiomqtt.MqttError, match="Disconnected during message iteration"):
                while len(received) < count // 2:
                    received.append(await anext(client.messages))
                while client._client.is_connected():  # pylint: disable=protected-access
                    await asyncio.sleep(0.001)
                received.extend(client.take_messages())
                await anext(client.messages)
        assert [message.payload for message in received] == [b"%03d" % i for i in range(count)]

    run_with_broker(send_messages, session)
