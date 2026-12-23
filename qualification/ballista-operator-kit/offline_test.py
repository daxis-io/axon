"""Fail the test process on any attempted network connection, even loopback."""

import socket
import sys


def deny(event, _):
    if event.startswith("socket."):
        raise AssertionError("real network operation attempted: " + event)


sys.addaudithook(deny)


def connection_must_fail():
    socket.create_connection(("127.0.0.1", 9), timeout=0.1)
