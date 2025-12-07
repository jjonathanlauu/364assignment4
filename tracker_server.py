import socket
import threading
import struct

MSG_JOIN = b'J'    
MSG_LIST = b'L'   
MSG_PEERS = b'P'   

def send_uint32(sock, n: int):
    sock.sendall(struct.pack("!I", n))

def recv_uint32(sock) -> int:
    data = sock.recv(4)
    if len(data) < 4:
        raise ConnectionError("short recv")
    return struct.unpack("!I", data)[0]

def send_string(sock, s: str):
    b = s.encode()
    send_uint32(sock, len(b))
    sock.sendall(b)

def recv_string(sock) -> str:
    length = recv_uint32(sock)
    b = sock.recv(length)
    if len(b) < length:
        raise ConnectionError("short recv")
    return b.decode()

class TrackerServer:
    def __init__(self, host="127.0.0.1", port=6000):
        self.host = host
        self.port = port
        self.peers = []
        self.lock = threading.Lock()

    def start(self):
        print(f"[Tracker] Running on {self.host}:{self.port}")
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        s.bind((self.host, self.port))
        s.listen()

        while True:
            client, addr = s.accept()
            threading.Thread(
                target=self.handle_connection,
                args=(client, addr),
                daemon=True
            ).start()

    def handle_connection(self, sock, addr):
        try:
            msg_type = sock.recv(1)

            if msg_type == MSG_JOIN:
                self.handle_join(sock)

            elif msg_type == MSG_LIST:
                self.handle_list(sock)

        except Exception as e:
            print("[Tracker] Error:", e)
        finally:
            sock.close()

    def handle_join(self, sock):
        host = recv_string(sock)
        port = recv_uint32(sock)

        with self.lock:
            if (host, port) not in self.peers:
                self.peers.append((host, port))

        print(f"[Tracker] Registered peer {(host, port)}")

    def handle_list(self, sock):
        with self.lock:
            peers = list(self.peers)

        sock.sendall(MSG_PEERS)
        send_uint32(sock, len(peers))

        for h, p in peers:
            send_string(sock, h)
            send_uint32(sock, p)

if __name__ == "__main__":
    TrackerServer().start()
