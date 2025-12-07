import struct
import socket

CHUNK_SIZE = 1024
ACK_TIMEOUT = 1.0
MAX_RETRIES = 5

MSG_OFFER = b"O"
MSG_REQUEST = b"R"
MSG_TRANSFER = b"T"
MSG_ACK = b"A"

UINT32 = struct.Struct("!I")  


def send_all(sock: socket.socket, data: bytes) -> None:
    """Send all bytes on a TCP socket."""
    view = memoryview(data)
    total_sent = 0
    while total_sent < len(data):
        sent = sock.send(view[total_sent:])
        if sent == 0:
            raise ConnectionError("Socket connection broken")
        total_sent += sent


def recv_exact(sock: socket.socket, n: int) -> bytes:
    """Receive exactly n bytes or raise."""
    chunks = []
    bytes_recd = 0
    while bytes_recd < n:
        chunk = sock.recv(n - bytes_recd)
        if chunk == b"":
            raise ConnectionError("Socket connection broken")
        chunks.append(chunk)
        bytes_recd += len(chunk)
    return b"".join(chunks)


def send_uint32(sock: socket.socket, value: int) -> None:
    send_all(sock, UINT32.pack(value))


def recv_uint32(sock: socket.socket) -> int:
    data = recv_exact(sock, UINT32.size)
    return UINT32.unpack(data)[0]


def send_string(sock: socket.socket, text: str) -> None:
    """Send length-prefixed UTF-8 string."""
    encoded = text.encode("utf-8")
    send_uint32(sock, len(encoded))
    send_all(sock, encoded)


def recv_string(sock: socket.socket) -> str:
    """Receive length-prefixed UTF-8 string."""
    length = recv_uint32(sock)
    data = recv_exact(sock, length)
    return data.decode("utf-8")
