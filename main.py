import asyncio
import json
import os
import signal
from multiprocessing import Process

HOST = "127.0.0.1"
BASE_PORT = 6000
STUDENTS = range(1, 6)

playlist = set()
paxos_state = {
    0: {
        "ballot_num": None,
        "accept_num": None,
        "accept_val": None
    }
}
smallest_log_index = 0
paused = False


def pid_path(k):
    return f"student_{k}.pid"


async def send_message(dest_k, sender, payload):
    extra = dict(payload)
    op = extra.pop("op", "").upper()
    msg = extra.pop("msg", None)
    song = extra.pop("song", None)
    log_index = extra.pop("log_index", None)
    wire = {
        "op": op,
        "msg": msg,
        "sender": sender,
        "log_index": log_index,
        "song": song,
        "payload": extra,
    }
    _, writer = await asyncio.open_connection(HOST, BASE_PORT + dest_k)
    writer.write(json.dumps(wire).encode())
    await writer.drain()
    writer.close()
    await writer.wait_closed()


def propose_song(k, song, op):
    if op == "ADD" and song in playlist or op == "DELETE" and song not in playlist:
        return
    ballot_num = paxos_state[smallest_log_index]["ballot_num"] + 1
    if op == "ADD":
        asyncio.run(send_message(k, k, {"op": "ADD", "msg": "PREPARE", "song": song, "ballot_num": ballot_num, "log_index": smallest_log_index}))
    else:
        asyncio.run(send_message(k, k, {"op": "DELETE", "msg": "PREPARE", "song": song, "ballot_num": ballot_num, "log_index": smallest_log_index}))


def pause(k):
    asyncio.run(send_message(k, k, {"op": "PAUSE"}))


def resume(k):
    asyncio.run(send_message(k, k, {"op": "RESUME"}))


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
    global playlist, smallest_log_index, paused, paxos_state

    promises = {}
    curr_votes = {}

    with open(pid_path(k), "w") as f:
        f.write(str(os.getpid()))

    print(f"Setting up student {k}")

    async def handle(reader, writer):
        global playlist, paxos_state, smallest_log_index, paused

        data = json.loads(await reader.read())
        op = data["op"]
        sender = data["sender"]
        msg = data.get("msg")
        log_index = data.get("log_index")
        song = data.get("song")
        pl = data.get("payload", {})
        writer.close()

        if paused:
            return
        elif op == "PAUSE":
            paused = True
            return
        elif op == "RESUME":
            paused = False
            return
      
        # students receive PREPARE message
        if msg == "PREPARE":
            sender_ballot_num = pl["ballot_num"]
            if sender_ballot_num > paxos_state[log_index]["ballot_num"]:
                paxos_state[log_index] = {
                    "ballot_num": sender_ballot_num,
                    "accept_num": None,
                    "accept_val": None
                }
                payload = {
                    "ballot_num": sender_ballot_num,
                    "log_index": log_index,
                    "accept_num": paxos_state[log_index]["accept_num"],
                    "accept_val": paxos_state[log_index]["accept_val"]
                }
                await send_message(sender, k, {"op": op, "msg": "PROMISE", "song": song, **payload})

        # proposer waits for all promise messages
        if msg == "PROMISE":

            sender_ballot_num = pl["ballot_num"]
            if (log_index, sender_ballot_num) not in promises:
                promises[(log_index, sender_ballot_num)] = {}
            responses = promises[(log_index, sender_ballot_num)]

            # Reached quorum
            if len(responses) >= 2 and k in responses:
                return
            # Still waiting for quorum
            responses[sender] = (pl["accept_num"], pl["accept_val"])
            if len(responses) < 2 or k not in responses:
                return

            # Reached quorum

            accept_vals = []

            for accept_num, accept_val in responses.values():
                if accept_num is not None:
                    accept_vals.append((accept_num, accept_val))

            if len(accept_vals) > 0:
                highest_ballot, (op, song) = accept_vals[0]

                for ballot, (accepted_op, accepted_song) in accept_vals[1:]:
                    if ballot > highest_ballot:
                        highest_ballot = ballot
                        op = accepted_op
                        song = accepted_song
                        
                next_msg = "ACCEPT"
            else:
                next_msg = "VOTE_REQUEST"

                curr_votes[(log_index, sender_ballot_num)] = (
                    op, song, asyncio.get_running_loop().time() + 21, {}
                )

            payload = {"op": op, "msg": next_msg, "song": song, "log_index": log_index, "ballot_num": sender_ballot_num}

            for student in STUDENTS:
                await send_message(student, k, payload)

        # students receive VOTE REQUEST message
        if msg == "VOTE_REQUEST":
            sender_ballot_num = pl["ballot_num"]
            song_digit = int(str(song)[k-1])
            dislike = song_digit == 3 or song_digit == 4
            like = song_digit == 1 or song_digit == 2
            payload = {"ballot_num": sender_ballot_num,}
            # student either dislikes proposed song or likes song that is being deleted
            if ((op == "ADD" and (song_digit==3 or song_digit==4))
                or (op == "DELETE" and (song_digit==1 or song_digit==2))):
                payload["vote"] = "NO"
                await send_message(sender, k, {"op": op, "msg": "VOTE_REPLY", "song": song, "log_index": log_index, **payload})
            else:
                payload["vote"] = "YES"
                await send_message(sender, k, {"op": op, "msg": "VOTE_REPLY", "song": song, "log_index": log_index, **payload})
        
        # if 2 other students send YES VOTE REPLY --> proceed with operation O
        if msg == "VOTE_REPLY":
            sender_ballot_num = pl["ballot_num"]
            is_voting = (curr_votes.get((log_index, sender_ballot_num))!=None)

            if not is_voting:
                return

            expected_op, expected_song, deadline, responses = curr_votes.get((log_index, sender_ballot_num))

            if (op, song) != (expected_op, expected_song):
                return

            if asyncio.get_running_loop().time() >= deadline:
                curr_votes.pop((log_index, sender_ballot_num))
                return

            responses[sender] = pl["vote"]

            yes = 0
            no = 0

            for vote in responses.values():
                if vote == "YES":
                    yes+=1
                if vote == "NO":
                    no+=1

            if no >= 3:
                curr_votes.pop((log_index,sender_ballot_num), None)
                return
            elif yes >= 3 and responses.get(k) == "YES":
                curr_votes.pop((log_index,sender_ballot_num))

                payload = {
                    "op": op,
                    "msg": "ACCEPT",
                    "song": song,
                    "log_index": log_index,
                    "ballot_num": sender_ballot_num,
                }

                for student in STUDENTS:
                    await send_message(student, k, payload)
        
        # proposer sends ACCEPT message to students
        if msg == "ACCEPT":
            pass
        
        # if 3 other students send ACCEPT, broadcast DECIDE
        if msg == "ACCEPTED":
            pass

        # students receive DECIDE message
        if msg == "DECIDE":
            accept_val = (op, song)
            if op == "ADD":
                playlist.add(song)
            elif op == "DELETE":
                playlist.remove(song)
            paxos_state[log_index] = {
                "ballot_num": pl["ballot_num"],
                "accept_num": pl["ballot_num"],
                "accept_val": accept_val,
            }
            if log_index == smallest_log_index:
                smallest_log_index += 1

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