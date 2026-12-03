import asyncio
import json
import os
import signal
from multiprocessing import Process

HOST = "127.0.0.1"
BASE_PORT = 6000
STUDENTS = range(1, 6)


def pid_path(k):
    return f"student_{k}.pid"


async def send_message(k, payload):
    _, writer = await asyncio.open_connection(HOST, BASE_PORT + k)
    writer.write(json.dumps(payload).encode())
    await writer.drain()
    writer.close()
    await writer.wait_closed()


def propose_song(k, song, op):
    asyncio.run(send_message(k, {"op": op, "song": song}))


def pause(k):
    asyncio.run(send_message(k, {"op": "pause"}))


def resume(k):
    asyncio.run(send_message(k, {"op": "resume"}))


def killall():
    for k in STUDENTS:
        path = pid_path(k)
        if not os.path.exists(path):
            continue
        with open(path) as f:
            pid = int(f.read().strip())
        try:
            os.kill(pid, signal.SIGTERM)
        except ProcessLookupError:
            pass
        os.remove(path)


async def setup(k):
    playlist = set()
    log_index = 0
    ballot_num = 0
    accept_num = 0
    accept_val = 0

    with open(pid_path(k), "w") as f:
        f.write(str(os.getpid()))

    print(f"Setting up student {k}")
    paused = False

    async def handle(reader, writer):
        nonlocal paused
        data = json.loads(await reader.read())
        writer.close()

        if paused:
            return
        elif data["op"] == "pause":
            paused = True
            return
        elif data["op"] == "resume":
            paused = False
            return
        elif data["op"] == "add":
            song = data["song"]
            if song in playlist:
                return
            

    server = await asyncio.start_server(handle, HOST, BASE_PORT + k)
    await server.serve_forever()


def run_setup(k):
    asyncio.run(setup(k))


if __name__ == "__main__":
    import sys

    c = None
    if len(sys.argv) > 1:
        c = sys.argv[1]

    if c in ["add", "delete"]:
        propose_song(int(sys.argv[2]), sys.argv[3], c)
    elif c == "pause":
        pause(int(sys.argv[2]))
    elif c == "resume":
        resume(int(sys.argv[2]))
    elif c == "killall":
        killall()
    else:
        procs = []
        for k in STUDENTS:
            p = Process(target=run_setup, args=(k,), daemon=False)
            p.start()
            procs.append(p)
        for p in procs:
            p.join()