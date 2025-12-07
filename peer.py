import os
import threading
import socket
import argparse
import time
from typing import List, Tuple, Dict, Set
from common import (
    MSG_OFFER,
    MSG_REQUEST,
    MSG_TRANSFER,
    MSG_ACK,
    CHUNK_SIZE,
    ACK_TIMEOUT,
    MAX_RETRIES,
    send_all,
    recv_exact,
    send_uint32,
    recv_uint32,
    send_string,
    recv_string,
)

class Peer:
    def __init__(self, peer_id: int, host: str, port: int, shared_dir: str, known_peers: List[Tuple[str, int]]):
        self.peer_id = peer_id
        self.host = host
        self.port = port
        self.shared_dir = shared_dir
        self.known_peers = known_peers
        self.shared_files = self.scan_shared_dir()
        self.available_files: Dict[str, Set[Tuple[str, int]]] = {}
        self.server_sock = None
        self.stop_event = threading.Event()

    def scan_shared_dir(self) -> List[str]:
        files = []
        if not os.path.isdir(self.shared_dir):
            return files
        for name in os.listdir(self.shared_dir):
            if os.path.isfile(os.path.join(self.shared_dir, name)):
                files.append(name)
        return files

    def start_server(self) -> None:
        self.server_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.server_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.server_sock.bind((self.host, self.port))
        self.server_sock.listen()
        print(f"[Peer {self.peer_id}] Listening on {self.host}:{self.port}")
        threading.Thread(target=self._accept_loop, daemon=True).start()

    def _accept_loop(self) -> None:
        while not self.stop_event.is_set():
            try:
                client, addr = self.server_sock.accept()
            except OSError:
                break
            threading.Thread(target=self._handle_connection, args=(client, addr), daemon=True).start()

    def _handle_connection(self, sock: socket.socket, addr) -> None:
        try:
            msg = recv_exact(sock, 1)
            if msg == MSG_OFFER:
                self._handle_offer(sock, addr)
            elif msg == MSG_REQUEST:
                self._handle_request(sock, addr)
        except Exception:
            pass
        finally:
            sock.close()

    def _handle_offer(self, sock: socket.socket, addr) -> None:
        pid = recv_uint32(sock)
        listen_port = recv_uint32(sock)
        filename = recv_string(sock)
        key = (addr[0], listen_port)
        already = key in self.available_files.get(filename, set())
        self.available_files.setdefault(filename, set()).add(key)
        if not already:
            print(f"[Peer {self.peer_id}] OFFER: peer {pid} at {key} offers '{filename}'")

    def _handle_request(self, sock: socket.socket, addr) -> None:
        filename = recv_string(sock)
        print(f"[Peer {self.peer_id}] REQUEST: '{filename}' from {addr}")
        path = os.path.join(self.shared_dir, filename)
        if not os.path.isfile(path):
            return
        self._send_file(sock, path)

    def broadcast_offers(self) -> None:
        self.shared_files = self.scan_shared_dir()
        for host, port in self.known_peers:
            for filename in self.shared_files:
                try:
                    self._send_offer_to_peer(host, port, filename)
                except Exception:
                    pass

    def _send_offer_to_peer(self, host: str, port: int, filename: str) -> None:
        with socket.create_connection((host, port), timeout=3) as sock:
            send_all(sock, MSG_OFFER)
            send_uint32(sock, self.peer_id)
            send_uint32(sock, self.port)
            send_string(sock, filename)
        print(f"[Peer {self.peer_id}] Sent OFFER for '{filename}' to {host}:{port}")

    def start_periodic_offers(self, interval: int = 10) -> None:
        def loop():
            while not self.stop_event.is_set():
                self.broadcast_offers()
                for _ in range(interval):
                    if self.stop_event.is_set():
                        break
                    time.sleep(1)
        threading.Thread(target=loop, daemon=True).start()

    def request_file(self, filename: str) -> None:
        peers = list(self.available_files.get(filename, []))
        if not peers:
            print(f"[Peer {self.peer_id}] No known peers offering '{filename}'")
            return
        host, port = peers[0]
        print(f"[Peer {self.peer_id}] Requesting '{filename}' from {host}:{port}")
        with socket.create_connection((host, port), timeout=3) as sock:
            send_all(sock, MSG_REQUEST)
            send_string(sock, filename)
            self._receive_file(sock, filename)

    def _send_file(self, sock: socket.socket, path: str) -> None:
        print(f"[Peer {self.peer_id}] Start transfer: {path}")
        sock.settimeout(ACK_TIMEOUT)
        with open(path, "rb") as f:
            while True:
                if self.stop_event.is_set():
                    return
                chunk = f.read(CHUNK_SIZE)
                if not chunk:
                    break
                sent = False
                retries = 0
                while not sent and retries < MAX_RETRIES and not self.stop_event.is_set():
                    try:
                        send_all(sock, MSG_TRANSFER)
                        send_uint32(sock, len(chunk))
                        send_all(sock, chunk)
                        ack = recv_exact(sock, 1)
                        if ack != MSG_ACK:
                            raise ValueError
                        _ = recv_uint32(sock)
                        sent = True
                    except Exception:
                        retries += 1
                if not sent:
                    print(f"[Peer {self.peer_id}] Transfer failed")
                    return
        print(f"[Peer {self.peer_id}] Completed transfer: {path}")

    def _receive_file(self, sock: socket.socket, filename: str) -> None:
        dest = os.path.join(self.shared_dir, filename)
        print(f"[Peer {self.peer_id}] Saving to {dest}")
        with open(dest, "wb") as f:
            sock.settimeout(ACK_TIMEOUT)
            while not self.stop_event.is_set():
                try:
                    msg = recv_exact(sock, 1)
                except Exception:
                    break
                if msg != MSG_TRANSFER:
                    break
                length = recv_uint32(sock)
                data = recv_exact(sock, length)
                f.write(data)
                send_all(sock, MSG_ACK)
                send_uint32(sock, self.peer_id)
        print(f"[Peer {self.peer_id}] Finished receiving '{filename}'")

    def register_with_tracker(self, tracker_host, tracker_port):
        try:
            with socket.create_connection((tracker_host, tracker_port), timeout=3) as sock:
                sock.sendall(b'J')
                send_string(sock, self.host)
                send_uint32(sock, self.port)
            print(f"[Peer {self.peer_id}] Registered with tracker")
        except Exception:
            print(f"[Peer {self.peer_id}] Tracker registration failed")

    def fetch_peers_from_tracker(self, tracker_host, tracker_port):
        try:
            with socket.create_connection((tracker_host, tracker_port), timeout=3) as sock:
                sock.sendall(b'L')
                msg = sock.recv(1)
                if msg != b'P':
                    return
                count = recv_uint32(sock)
                peers = []
                for _ in range(count):
                    h = recv_string(sock)
                    p = recv_uint32(sock)
                    peers.append((h, p))
            s = set(self.known_peers)
            s.update(peers)
            s.discard((self.host, self.port))
            self.known_peers = list(s)
            print(f"[Peer {self.peer_id}] Updated known peers: {self.known_peers}")
        except Exception:
            print(f"[Peer {self.peer_id}] Tracker fetch failed")

    def shutdown(self) -> None:
        print(f"[Peer {self.peer_id}] Shutting down...")
        self.stop_event.set()
        if self.server_sock:
            try:
                self.server_sock.close()
            except Exception:
                pass
        time.sleep(0.2)

def parse_known_peers(raw: str) -> List[Tuple[str, int]]:
    if not raw:
        return []
    out = []
    for part in raw.split(","):
        if ":" in part:
            h, p = part.split(":")
            out.append((h.strip(), int(p)))
    return out

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--peer-id", type=int, required=True)
    parser.add_argument("--host", type=str, default="127.0.0.1")
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--shared-dir", type=str, default="shared")
    parser.add_argument("--known-peers", type=str, default="")
    parser.add_argument("--offer-interval", type=int, default=10)
    parser.add_argument("--tracker-host", type=str, default="")
    parser.add_argument("--tracker-port", type=int, default=0)
    args = parser.parse_args()

    os.makedirs(args.shared_dir, exist_ok=True)
    known_peers = parse_known_peers(args.known_peers)

    peer = Peer(args.peer_id, args.host, args.port, args.shared_dir, known_peers)
    peer.start_server()

    if args.tracker_host and args.tracker_port:
        peer.register_with_tracker(args.tracker_host, args.tracker_port)
        peer.fetch_peers_from_tracker(args.tracker_host, args.tracker_port)

    if args.offer_interval > 0:
        peer.start_periodic_offers(args.offer_interval)
    else:
        peer.broadcast_offers()

    print(f"[Peer {peer.peer_id}] Ready. Shared: {peer.shared_files}. Known peers: {peer.known_peers}")

    try:
        while True:
            cmd = input("> ").strip()
            if cmd == "quit":
                break
            elif cmd == "offer":
                peer.broadcast_offers()
            elif cmd.startswith("get "):
                _, filename = cmd.split(" ", 1)
                peer.request_file(filename)
            elif cmd == "list":
                peer.shared_files = peer.scan_shared_dir()
                print("Local shared files:", peer.shared_files)
                print("Known available files:", peer.available_files)
            else:
                print("Commands: offer, get <filename>, list, quit")
    except:
        print("\n[Peer] Shutdown requested...")
    finally:
        peer.shutdown()

if __name__ == "__main__":
    main()
