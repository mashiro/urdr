"""Wait for all app replicas and release generators together."""

import os
import socket
import time


def connect(address, deadline):
    while time.monotonic() < deadline:
        try:
            return socket.create_connection(address, timeout=2)
        except OSError:
            time.sleep(1)
    raise TimeoutError(address)


def wait():
    deadline = time.monotonic() + 1200
    for host in os.environ["APP_IPS"].split():
        connect((host, 8080), deadline).close()
    peers = os.environ["SKYPILOT_NODE_IPS"].split()
    address = (peers[0], 17654)
    if int(os.environ["GENERATOR"]):
        with connect(address, deadline) as client:
            client.settimeout(1200)
            if client.recv(1) != b"1":
                raise RuntimeError("generator barrier failed")
        return
    with socket.socket() as server:
        server.bind(address)
        server.listen(len(peers))
        missing = set(peers[1:])
        clients = []
        while missing:
            server.settimeout(max(0.1, deadline - time.monotonic()))
            client, addr = server.accept()
            if addr[0] not in missing:
                client.close()
                continue
            missing.remove(addr[0])
            clients.append(client)
        for client in clients:
            client.sendall(b"1")
            client.close()


if __name__ == "__main__":
    wait()
