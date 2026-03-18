#!/usr/bin/env python3
import json
import os
import socket
import struct
import sys
import threading

HOST = "127.0.0.1"
PORT = 8080


def send_msg(sock, msg_dict):
    """Encodes a dictionary as JSON, frames it with a 4-byte big-endian length, and sends it."""
    json_bytes = json.dumps(msg_dict).encode("utf-8")
    # 4-byte big-endian unsigned int for length
    header = struct.pack(">I", len(json_bytes))
    sock.sendall(header + json_bytes)


def recv_loop(sock):
    """Continuously reads framed messages from the socket and prints them."""
    buffer = b""
    while True:
        try:
            # We need at least 4 bytes to read the length
            while len(buffer) < 4:
                chunk = sock.recv(4096)
                if not chunk:
                    print("\nConnection closed by server.")
                    os._exit(0)
                buffer += chunk

            # Read length
            length = struct.unpack(">I", buffer[:4])[0]
            buffer = buffer[4:]

            # Read payload
            while len(buffer) < length:
                chunk = sock.recv(4096)
                if not chunk:
                    print("\nConnection closed during payload read.")
                    os._exit(0)
                buffer += chunk

            payload = buffer[:length]
            buffer = buffer[length:]

            # Parse and print
            try:
                msg_str = payload.decode("utf-8")
                parsed = json.loads(msg_str)
                print(f"\n<< RECV: {json.dumps(parsed, indent=2)}")
                print("> ", end="", flush=True)  # Reprompt
            except json.JSONDecodeError:
                print(f"\n<< RECV (raw): {payload}")
                print("> ", end="", flush=True)

        except OSError as e:
            # Socket closed or error
            # If the main thread closes socket, this might trigger.
            break


def print_usage():
    print("""Commands:
  create <topic_name>                - create topic (and subscribe server-side)
  subscribe <topic_id>               - send subscribe request
  desub <topic_id>                   - send desubscribe request
  publish <topic_id> <message...>    - publish message to topic
  quit | exit                        - exit
""")


def main():
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        sock.connect((HOST, PORT))
    except ConnectionRefusedError:
        print(f"Could not connect to {HOST}:{PORT}")
        sys.exit(1)

    print(f"Connected to {HOST}:{PORT}")

    # Start receiver thread
    t = threading.Thread(target=recv_loop, args=(sock,), daemon=True)
    t.start()

    print_usage()

    while True:
        try:
            # Python's input() can be interrupted by signals, handling EOF cleanly
            line = input("> ")
            line = line.strip()
            if not line:
                continue

            parts = line.split()
            cmd = parts[0].lower()

            if cmd in ("quit", "exit"):
                break

            elif cmd == "create":
                if len(parts) < 2:
                    print("Usage: create <topic_name>")
                    continue
                name = " ".join(parts[1:])
                # Rust enum variant: CreateRequest
                msg = {"CreateRequest": {"topic_name": name}}
                send_msg(sock, msg)
                print(f'Sent CreateRequest {{ topic_name: "{name}" }}')

            elif cmd == "subscribe":
                if len(parts) < 2:
                    print("Usage: subscribe <topic_id>")
                    continue
                try:
                    tid = int(parts[1])
                    # Rust enum variant: SubcribeReq (typo preserved from backend)
                    msg = {"SubcribeReq": {"topic_id": tid}}
                    send_msg(sock, msg)
                    print(f"Sent SubcribeReq {{ topic_id: {tid} }}")
                except ValueError:
                    print("topic_id must be an integer")

            elif cmd == "desub":
                if len(parts) < 2:
                    print("Usage: desub <topic_id>")
                    continue
                try:
                    tid = int(parts[1])
                    # Rust enum variant: DesubReq
                    msg = {"DesubReq": {"topic_id": tid}}
                    send_msg(sock, msg)
                    print(f"Sent DesubReq {{ topic_id: {tid} }}")
                except ValueError:
                    print("topic_id must be an integer")

            elif cmd == "publish":
                if len(parts) < 3:
                    print("Usage: publish <topic_id> <message...>")
                    continue
                try:
                    tid = int(parts[1])
                    data = " ".join(parts[2:])
                    # Rust enum variant: Message
                    msg = {"Message": {"topic_id": tid, "data": data}}
                    send_msg(sock, msg)
                    print(f'Sent Message {{ topic_id: {tid}, data: "{data}" }}')
                except ValueError:
                    print("topic_id must be an integer")

            elif cmd == "help":
                print_usage()

            else:
                print("Unknown command. Type 'help' for usage.")

        except (EOFError, KeyboardInterrupt):
            print("\nExiting...")
            break
        except Exception as e:
            print(f"Error processing command: {e}")

    try:
        sock.shutdown(socket.SHUT_RDWR)
    except OSError:
        pass
    sock.close()


if __name__ == "__main__":
    main()
