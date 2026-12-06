import asyncio
import json
import os
import signal
from multiprocessing import Process

from utilities import (
    BASE_PORT,
    HOST,
    accept_val_to_op,
    append_changelog,
    can_propose,
    ensure_log_slot,
    init_student_files,
    log_message_event,
    make_O,
    make_wire,
    normalize_ballot,
    parse_O,
    pid_path,
    promised_blocks_accept,
    send_message,
    wire_paxos_state,
    write_playlist,
)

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

def propose_song(k, song, op):
    if not can_propose(k, song, op):
        return
    op = op.upper()
    asyncio.run(send_message(k, k, {"op": op, "song": song}))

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

    import subprocess

    for k in STUDENTS:
        port = BASE_PORT + k
        try:
            pids = subprocess.check_output(
                ["lsof", "-ti", f":{port}"],
                stderr=subprocess.DEVNULL,
                text=True,
            )
        except (subprocess.CalledProcessError, FileNotFoundError):
            continue
        for line in pids.split():
            try:
                os.kill(int(line), signal.SIGTERM)
            except (ProcessLookupError, ValueError):
                pass

async def setup(k):
    global playlist, smallest_log_index, paused, paxos_state

    promises = {}
    proposals = {}
    curr_votes = {}
    accepts = {}
    decisions = {}
    round = 0

    with open(pid_path(k), "w") as f:
        f.write(str(os.getpid()))

    init_student_files(k)
    print(f"Setting up student {k}")

    async def send(dest, sender, payload, log_dest=None):
        wire = make_wire(sender, payload)
        wire["paxos_state"] = wire_paxos_state(paxos_state)
        log_message_event(k, "SEND", wire, dest=log_dest if log_dest is not None else dest)
        await send_message(dest, sender, payload, paxos_state)

    def apply_log_index(index):
        global smallest_log_index, playlist

        # if multiple DECIDE messages are received for the same log index, only apply once
        if index != smallest_log_index or index not in paxos_state:
            return
            
        accept_val = paxos_state[index]["accept_val"]
        if accept_val is None:
            return
        op, song = accept_val
        if op == "ADD" and song not in playlist:
            playlist.add(song)
        elif op == "DELETE" and song in playlist:
            playlist.remove(song)
        append_changelog(k, index, op, song)
        smallest_log_index += 1
        write_playlist(k, playlist)

    def apply_from_smallest():
        global smallest_log_index, playlist
        while (
            smallest_log_index in paxos_state
            and paxos_state[smallest_log_index]["accept_val"] is not None
        ):
            apply_log_index(smallest_log_index)
        write_playlist(k, playlist)

    async def handle(reader, writer):
        global playlist, paxos_state, smallest_log_index, paused
        nonlocal round

        data = json.loads(await reader.read())
        api_op = data.get("op", "").upper()
        sender = data["sender"]
        msg = data.get("msg")
        pl = data.get("payload", {})
        for field in ("ballot_num", "accept_num"):
            if pl.get(field) is not None:
                pl[field] = normalize_ballot(pl[field], sender)
        writer.close()

        if not paused:
            log_message_event(k, "RECV", data)

        if api_op == "PAUSE":
            paused = True
            return
        if api_op == "RESUME":
            paused = False
            return
        if paused:
            return
        if (api_op == "ADD" or api_op == "DELETE") and not msg:
            song = data.get("song")
            if not can_propose(k, song, api_op):
                return
            if api_op == "ADD" and song in playlist or api_op == "DELETE" and song not in playlist:
                return
            # only propose if student is sender
            if sender == k:
                log_index = smallest_log_index
                slot = ensure_log_slot(paxos_state, smallest_log_index)
                promised_ballot = normalize_ballot(slot["ballot_num"], 0)
                promised_round = promised_ballot[0] if promised_ballot is not None else 0
                round = max(round, promised_round) + 1
                ballot_num = (round, k)
                # broadcast PREPARE message to all students
                for student in STUDENTS:
                    await send(
                        student,
                        k,
                        {
                            "op": api_op,
                            "msg": "PREPARE",
                            "song": song,
                            "ballot_num": ballot_num,
                            "log_index": log_index,
                        },
                        log_dest="ALL",
                    )
            return

        log_index = pl["log_index"]

        # recovery mechanism after student failure
        if log_index > smallest_log_index:
            for i in range(smallest_log_index, log_index):
                sender_paxos_state = data.get("paxos_state", {}).get(str(i), {})
                if sender_paxos_state:
                    paxos_state[i] = sender_paxos_state
            apply_from_smallest()

        O = pl.get("O")
        op = song = None

        # O is structured like "ADD song" or "DELETE song"
        if O:
            op, song = parse_O(O)

        # students receive PREPARE message
        if msg == "PREPARE":
            sender_ballot_num = pl["ballot_num"]
            if sender == k and data.get("song"):
                proposals[(log_index, sender_ballot_num)] = make_O(api_op, data["song"])

            slot = ensure_log_slot(paxos_state, log_index)
            # if sender ballot number is higher than current promised, reply with PROMISE
            promised = slot["ballot_num"]
            if promised is None or sender_ballot_num > promised:
                promised_num = slot["accept_num"]
                promised_op = accept_val_to_op(slot["accept_val"])
                paxos_state[log_index] = {
                    "ballot_num": sender_ballot_num,
                    "accept_num": promised_num,
                    "accept_val": slot["accept_val"]
                }
                # include promised num and op in PROMISE message to inform sender of accepted value
                await send(
                    sender,
                    k,
                    {
                        "msg": "PROMISE",
                        "ballot_num": sender_ballot_num,
                        "log_index": log_index,
                        "accept_num": promised_num,
                        "accept_op": promised_op,
                    },
                )

        # proposer waits for all promise messages
        if msg == "PROMISE":
            sender_ballot_num = pl["ballot_num"]
            if (log_index, sender_ballot_num) not in promises:
                promises[(log_index, sender_ballot_num)] = {}
            responses = promises[(log_index, sender_ballot_num)]

            # already reached quorum
            if len(responses) >= 2 and k in responses:
                return

            # add student's response to responses, still waiting for quorum
            responses[sender] = (pl["accept_num"], pl.get("accept_op"))
            if len(responses) < 2 or k not in responses:
                return

            # first reached quorum
            accept_vals = []

            # get highest ballot number and accepted value
            for accept_num, accept_op in responses.values():
                if accept_num is not None and accept_op:
                    accept_vals.append((accept_num, accept_op))

            # if at least one accepted value, then use that value instead
            if len(accept_vals) > 0:
                highest_ballot, O = accept_vals[0]
                for ballot, accepted_O in accept_vals[1:]:
                    if ballot > highest_ballot:
                        highest_ballot = ballot
                        O = accepted_O
                next_msg = "ACCEPT"

            # propose new value
            else:
                next_msg = "VOTE_REQUEST"
                O = proposals.get((log_index, sender_ballot_num))
                if not O and data.get("song"):
                    O = make_O(api_op, data["song"])

                # proposing new value: [O, deadline, responses]
                curr_votes[(log_index, sender_ballot_num)] = (
                    O,
                    asyncio.get_running_loop().time() + 21,
                    {k: "YES"},
                )

            payload = {
                "ballot_num": sender_ballot_num,
                "log_index": log_index,
                "O": O,
            }

            for student in STUDENTS:
                await send(student, k, {"msg": next_msg, **payload}, log_dest="ALL")

        # students receive VOTE REQUEST message
        if msg == "VOTE_REQUEST":
            sender_ballot_num = pl["ballot_num"]
            O = pl["O"]
            op, song = parse_O(O)
            song_digit = int(str(song)[k - 1])
            dislike = song_digit == 3 or song_digit == 4
            like = song_digit == 1 or song_digit == 2

            payload = {
                "ballot_num": sender_ballot_num,
                "log_index": log_index,
                "O": O,
            }
            # student either dislikes proposed song or likes song that is being deleted
            if (op == "ADD" and dislike) or (op == "DELETE" and like):
                payload["vote"] = "NO"
            else:
                payload["vote"] = "YES"

            await send(sender, k, {"msg": "VOTE_REPLY", **payload})

        # if 2 other students send YES VOTE REPLY --> proceed with operation O
        if msg == "VOTE_REPLY":
            sender_ballot_num = pl["ballot_num"]
            O = pl["O"]

            # check if student has sent VOTE_REQUEST for this proposal
            if curr_votes.get((log_index, sender_ballot_num)) is None:
                return

            # get proposal details
            expected_O, deadline, responses = curr_votes.get((log_index, sender_ballot_num))

            # check if student sent vote for correct O
            if O != expected_O:
                return

            # if deadline has passed, then remove proposal from current votes
            if asyncio.get_running_loop().time() >= deadline:
                curr_votes.pop((log_index, sender_ballot_num))
                return

            # add student's vote to responses
            responses[sender] = pl["vote"]

            # need at least 3 responses for 2 YES votes to be possible
            if len(responses) < 3:
                return

            # count YES and NO votes
            yes = sum(v == "YES" for v in responses.values())
            no = sum(v == "NO" for v in responses.values())

            # if majority votes no, remove proposal from current votes
            if no >= 3:
                curr_votes.pop((log_index, sender_ballot_num), None)
                return
            # if majority votes yes, send ACCEPT message to all students
            elif yes >= 3 and responses.get(k) == "YES":
                curr_votes.pop((log_index, sender_ballot_num))
                payload = {
                    "ballot_num": sender_ballot_num,
                    "log_index": log_index,
                    "O": O,
                }
                for student in STUDENTS:
                    await send(student, k, {"msg": "ACCEPT", **payload}, log_dest="ALL")

        # proposer sends ACCEPT message to students
        if msg == "ACCEPT":
            sender_ballot_num = pl["ballot_num"]
            O = pl["O"]

            slot = ensure_log_slot(paxos_state, log_index)

            # if student has promised to higher ballot number for current log index, ignore
            if promised_blocks_accept(slot["ballot_num"], sender_ballot_num):
                return

            paxos_state[log_index]["ballot_num"] = sender_ballot_num
            paxos_state[log_index]["accept_num"] = sender_ballot_num
            paxos_state[log_index]["accept_val"] = parse_O(O)

            await send(
                sender,
                k,
                {
                    "msg": "ACCEPTED",
                    "ballot_num": sender_ballot_num,
                    "log_index": log_index,
                    "O": O,
                },
            )

        # if 3 other students send ACCEPT, broadcast DECIDE
        if msg == "ACCEPTED":
            sender_ballot_num = pl["ballot_num"]
            O = pl["O"]

            # initialize accept responses for this proposal
            if (log_index, sender_ballot_num, O) not in accepts:
                accepts[(log_index, sender_ballot_num, O)] = set()
            
            accept_responses = accepts[(log_index, sender_ballot_num, O)]

            # already reached quorum
            if len(accept_responses) >= 4 and k in accept_responses:
                return

            # add student's acceptance to responses, still waiting for quorum
            accept_responses.add(sender)
            if len(accept_responses) < 4 or k not in accept_responses:
                return

            # first reached quorum
            payload = {
                "ballot_num": sender_ballot_num,
                "log_index": log_index,
                "O": O,
            }
            for student in STUDENTS:
                await send(student, k, {"msg": "DECIDE", **payload}, log_dest="ALL")

        # students receive DECIDE message
        if msg == "DECIDE":
            O = pl["O"]
            op, song = parse_O(O)
            accept_val = (op, song)

            slot = ensure_log_slot(paxos_state, log_index)
            if slot["accept_val"] is None:
                paxos_state[log_index] = {
                    "ballot_num": pl["ballot_num"],
                    "accept_num": pl["ballot_num"],
                    "accept_val": accept_val,
                }
            apply_log_index(log_index)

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
