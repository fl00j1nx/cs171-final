import asyncio
import json
import random

HOST = "127.0.0.1"
BASE_PORT = 6000


def pid_path(k):
    return f"student_{k}.pid"


def make_O(op, song):
    return f"{op.upper()} {song}"


def parse_O(O):
    kind, _, song = O.partition(" ")
    return kind.upper(), song


def accept_val_to_op(accept_val):
    if not accept_val:
        return None
    return make_O(*accept_val)


async def send_message(dest_k, sender, payload):
    extra = dict(payload)
    op = extra.pop("op", "")
    if op:
        op = op.upper()
    msg = extra.pop("msg", None)
    song = extra.pop("song", None)
    wire = {"op": op, "msg": msg, "sender": sender, "payload": extra}
    if song is not None:
        wire["song"] = song

    # random 2-3 sec delay
    await asyncio.sleep(random.uniform(2, 3))
    
    _, writer = await asyncio.open_connection(HOST, BASE_PORT + dest_k)
    writer.write(json.dumps(wire).encode())
    await writer.drain()
    writer.close()
    await writer.wait_closed()