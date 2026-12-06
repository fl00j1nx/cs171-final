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


def can_propose(k, song, op):
    op = op.upper()
    song_digit = int(str(song)[k - 1])
    dislike = song_digit == 3 or song_digit == 4
    like = song_digit == 1 or song_digit == 2

    # students who dislike song cannot add, students who like song cannot delete
    if (op == "ADD" and dislike) or (op == "DELETE" and like):
        return False

    # indifferent students cannot propose
    if song_digit == 0 or song_digit > 4:
        return False
    return True


def accept_val_to_op(accept_val):
    if not accept_val:
        return None
    return make_O(*accept_val)


def ensure_log_slot(paxos_state, log_index):
    if log_index not in paxos_state:
        paxos_state[log_index] = {
            "ballot_num": None,
            "accept_num": None,
            "accept_val": None,
        }
    return paxos_state[log_index]


def next_ballot(ballot_num, student_id):
    return ((ballot_num if ballot_num is not None else 0) + 1, student_id)


def incoming_ballot_wins(incoming, promised_ballot_num):
    promised = promised_ballot_num if promised_ballot_num is not None else -1
    return incoming > promised


def promised_blocks_accept(promised_ballot_num, accept_ballot_num):
    if promised_ballot_num is None:
        return False
    return promised_ballot_num > accept_ballot_num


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