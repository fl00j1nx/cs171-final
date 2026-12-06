import asyncio
import json
import random
from datetime import datetime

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


def normalize_ballot(ballot, sender):
    """Coerce wire/test ballots to (round, proposer_id). JSON uses lists; legacy tests may use ints."""
    if ballot is None:
        return None
    if isinstance(ballot, int):
        return (ballot, sender)
    return tuple(ballot)


def next_ballot(ballot_num, student_id):
    round_num = ballot_num[0] if ballot_num is not None else 0
    return (round_num + 1, student_id)


def incoming_ballot_wins(incoming, promised_ballot_num):
    if promised_ballot_num is None:
        return True
    incoming = normalize_ballot(incoming, 0)
    promised = normalize_ballot(promised_ballot_num, 0)
    return incoming > promised


def promised_blocks_accept(promised_ballot_num, accept_ballot_num):
    if promised_ballot_num is None:
        return False
    promised = normalize_ballot(promised_ballot_num, 0)
    accept = normalize_ballot(accept_ballot_num, 0)
    return promised > accept


def playlist_path(k):
    return f"playlist_{k}.txt"


def changes_path(k):
    return f"changes_{k}.log"


def messages_path(k):
    return f"messages_{k}.log"


def init_student_files(k):
    for path in (playlist_path(k), changes_path(k), messages_path(k)):
        open(path, "w").close()


def write_playlist(k, playlist):
    with open(playlist_path(k), "w") as f:
        for song in sorted(playlist, key=lambda s: int(str(s))):
            f.write(f"{song}\n")


def append_changelog(k, log_index, op, song):
    with open(changes_path(k), "a", buffering=1) as f:
        f.write(f"{log_index} {op} {song}\n")


def format_message_log_line(direction, wire, dest=None):
    pl = wire.get("payload") or {}
    msg = wire.get("msg")
    api_op = (wire.get("op") or "").upper()
    if msg:
        label = msg.upper()
    elif api_op:
        label = api_op
    else:
        label = "MESSAGE"

    dir_label = "SENT" if direction == "SEND" else "RECEIVED"
    ts = datetime.now().strftime("%H:%M:%S")
    line = f"[{ts}] {dir_label:<9}{label:<14}"

    parts = []
    if direction == "SEND" and dest is not None:
        parts.append(f"to={dest}")
    if direction != "SEND":
        parts.append(f"from={wire.get('sender')}")

    if "ballot_num" in pl:
        parts.append(f"ballot={pl['ballot_num']}")
    if "log_index" in pl:
        parts.append(f"index={pl['log_index']}")

    if "accept_num" in pl or "accept_op" in pl:
        accept_num = pl.get("accept_num")
        parts.append(f"accept_num={-1 if accept_num is None else accept_num}")
        accept_op = pl.get("accept_op")
        parts.append(f"accept_op={'NULL' if accept_op is None else accept_op}")

    if pl.get("O"):
        op, song = parse_O(pl["O"])
        parts.append(f"op={op}")
        parts.append(f"song={song}")
    elif wire.get("song") is not None and not msg and api_op in ("ADD", "DELETE"):
        parts.append(f"op={api_op}")
        parts.append(f"song={wire['song']}")

    if "vote" in pl:
        parts.append(f"vote={pl['vote']}")

    if parts:
        line += " " + " ".join(parts)
    return line


def log_message_event(k, direction, wire, dest=None):
    with open(messages_path(k), "a", buffering=1) as f:
        f.write(format_message_log_line(direction, wire, dest) + "\n")


def wire_paxos_state(paxos_state):
    return {
        str(i): {
            "ballot_num": slot["ballot_num"],
            "accept_num": slot["accept_num"],
            "accept_val": list(slot["accept_val"]) if slot["accept_val"] else None,
        }
        for i, slot in paxos_state.items()
    }


def make_wire(sender, payload):
    extra = dict(payload)
    op = extra.pop("op", "")
    if op:
        op = op.upper()
    msg = extra.pop("msg", None)
    song = extra.pop("song", None)
    wire = {"op": op, "msg": msg, "sender": sender, "payload": extra}
    if song is not None:
        wire["song"] = song
    return wire


async def send_message(dest_k, sender, payload, paxos_state=None):
    wire = make_wire(sender, payload)
    if paxos_state is not None:
        wire["paxos_state"] = wire_paxos_state(paxos_state)

    # random 2-3 sec delay
    await asyncio.sleep(random.uniform(2, 3))

    _, writer = await asyncio.open_connection(HOST, BASE_PORT + dest_k)
    writer.write(json.dumps(wire).encode())
    await writer.drain()
    writer.close()
    await writer.wait_closed()