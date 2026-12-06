"""Assignment regression tests. Run with python3 -m unittest discover -s tests -v."""

import asyncio
import copy
from contextlib import contextmanager
import io
import json
import os
from pathlib import Path
import runpy
import sys
import tempfile
import unittest
from unittest.mock import AsyncMock, patch

import main


ROOT = Path(__file__).resolve().parents[1]
EMPTY_SLOT = {"ballot_num": None, "accept_num": None, "accept_val": None}


@contextmanager
def chdir(directory):
    previous = Path.cwd()
    os.chdir(directory)
    try:
        yield
    finally:
        os.chdir(previous)


class CommandTests(unittest.TestCase):
    def test_valid_add_command_sends_proposal(self):
        argv = [str(ROOT / "main.py"), "add", "1", "15555"]
        with patch.object(sys, "argv", argv):
            with patch("utilities.send_message", new_callable=AsyncMock) as send:
                runpy.run_path(argv[0], run_name="__main__")
        send.assert_awaited_once()
        self.assertEqual(1, send.await_args.args[0])

    def test_delete_command_reaches_running_node_for_validation(self):
        with patch.object(main, "send_message", new_callable=AsyncMock) as send:
            main.propose_song(2, "13555", "DELETE")
            send.assert_awaited_once()


class ProtocolTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        for name, value in {
            "playlist": set(),
            "paxos_state": {0: copy.copy(EMPTY_SLOT)},
            "smallest_log_index": 0,
            "paused": False,
        }.items():
            replacement = patch.object(main, name, value)
            replacement.start()
            self.addCleanup(replacement.stop)

        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.directory = Path(directory.name)
        pid_path = patch.object(main, "pid_path", lambda k: self.directory / f"student_{k}.pid")
        pid_path.start()
        self.addCleanup(pid_path.stop)

        outgoing = patch.object(main, "send_message", new_callable=AsyncMock)
        self.send = outgoing.start()
        self.addCleanup(outgoing.stop)

        server = AsyncMock()
        with patch.object(main.asyncio, "start_server", return_value=server) as start:
            with patch("sys.stdout", new_callable=io.StringIO):
                with chdir(self.directory):
                    await main.setup(1)
        self.handle = start.call_args.args[0]

    async def receive(self, msg=None, sender=2, *, op="", song=None, **payload):
        reader = asyncio.StreamReader()
        data = {"sender": sender, "op": op, "msg": msg, "payload": payload}
        if song is not None:
            data["song"] = song
        reader.feed_data(json.dumps(data).encode())
        reader.feed_eof()
        with chdir(self.directory):
            await self.handle(reader, io.BytesIO())

    def messages(self, kind):
        return [
            (call.args[0], call.args[2])
            for call in self.send.await_args_list
            if call.args[2].get("msg") == kind
        ]

    async def local_request(self, op, song, sender=1):
        await self.receive(sender=sender, op=op, song=song)

    async def prepare(self, sender=2, ballot=1, index=0, **kwargs):
        await self.receive("PREPARE", sender, ballot_num=ballot, log_index=index, **kwargs)

    async def accept(self, ballot=(1, 1), index=0, operation="ADD 15555"):
        await self.receive("ACCEPT", ballot_num=ballot, log_index=index, O=operation)

    async def accepted(self, sender, operation="ADD 15555"):
        await self.receive("ACCEPTED", sender, ballot_num=(1, 1), log_index=0, O=operation)

    async def decide(self, index, operation, ballot=(1, 1)):
        await self.receive("DECIDE", ballot_num=ballot, log_index=index, O=operation)

    async def test_first_prepare_gets_promise(self):
        await self.prepare()
        self.assertEqual([2], [destination for destination, _ in self.messages("PROMISE")])

    async def test_local_request_broadcasts_prepare(self):
        main.paxos_state[0]["ballot_num"] = 0
        await self.local_request("ADD", "15555", sender=1)
        self.assertEqual(set(range(2, 6)), {k for k, _ in self.messages("PREPARE")} - {1})

    async def test_node_rejects_ineligible_proposals(self):
        cases = [
            ("ADD", "35555", set()),
            ("ADD", "55555", set()),
            ("ADD", "15555", {"15555"}),
            ("DELETE", "15555", {"15555"}),
            ("DELETE", "35555", set()),
        ]
        for op, song, playlist in cases:
            with self.subTest(op=op, song=song, playlist=playlist):
                self.send.reset_mock()
                main.playlist = set(playlist)
                main.paxos_state[0]["ballot_num"] = 0
                await self.local_request(op, song, sender=1)
                self.send.assert_not_awaited()

    async def test_playlist_file_contains_sorted_songs(self):
        await self.decide(0, "ADD 25555")
        await self.decide(1, "ADD 15555")
        self.assertEqual(
            ["15555", "25555"],
            (self.directory / "playlist_1.txt").read_text().splitlines(),
        )

    async def test_changelog_records_operations_in_log_order(self):
        await self.decide(0, "ADD 13555")
        await self.decide(1, "DELETE 13555")
        self.assertEqual(
            ["0 ADD 13555", "1 DELETE 13555"],
            (self.directory / "changes_1.log").read_text().splitlines(),
        )

    async def test_message_log_records_prepare_and_promise(self):
        await self.prepare()
        log = (self.directory / "messages_1.log").read_text()
        self.assertIn("PREPARE", log)
        self.assertIn("PROMISE", log)

    async def test_lower_prepare_is_ignored(self):
        main.paxos_state[0]["ballot_num"] = (2, 1)
        await self.prepare(ballot=(1, 1))
        self.assertEqual([], self.messages("PROMISE"))

    async def test_fresh_log_slot_accepts_prepare(self):
        await self.decide(0, "ADD 15555")
        await self.prepare(index=1)
        self.assertEqual(1, len(self.messages("PROMISE")))

    async def test_promise_quorum_includes_proposer_and_adopts_highest_acceptance(self):
        for sender, number, operation in [(2, 1, "ADD 15555"), (1, 2, "ADD 25555")]:
            await self.receive(
                "PROMISE", sender, ballot_num=(3, 1), log_index=0,
                accept_num=(number, 1), accept_op=operation,
            )
            if sender == 2:
                self.assertEqual([], self.messages("ACCEPT"))
        self.assertEqual(["ADD 25555"] * 5, [p["O"] for _, p in self.messages("ACCEPT")])

    async def test_vote_preferences(self):
        cases = [
            ("ADD 15555", "YES"),
            ("ADD 35555", "NO"),
            ("ADD 55555", "YES"),
            ("DELETE 25555", "NO"),
            ("DELETE 45555", "YES"),
            ("DELETE 55555", "YES"),
        ]
        for operation, expected in cases:
            with self.subTest(operation=operation):
                self.send.reset_mock()
                await self.receive("VOTE_REQUEST", ballot_num=(1, 1), log_index=0, O=operation)
                self.assertEqual([expected], [p["vote"] for _, p in self.messages("VOTE_REPLY")])

    async def start_vote(self):
        main.paxos_state[0]["ballot_num"] = 0
        await self.local_request("ADD", "15555", sender=1)
        await self.receive(
            "PREPARE", 1, op="ADD", song="15555", ballot_num=1, log_index=0,
        )
        for sender in (1, 2):
            await self.receive(
                "PROMISE", sender, ballot_num=(1, 1), log_index=0, accept_num=None,
            )
        self.assertEqual(5, len(self.messages("VOTE_REQUEST")))

    async def vote(self, sender, vote):
        await self.receive("VOTE_REPLY", sender, ballot_num=(1, 1), log_index=0, O="ADD 15555", vote=vote)

    async def test_vote_broadcast_reaches_live_nodes_when_one_is_down(self):
        async def send_to_live_node(destination, sender, payload, *_, **__):
            if destination == 2:
                return

        self.send.side_effect = send_to_live_node
        main.paxos_state[0]["ballot_num"] = 0
        await self.local_request("ADD", "15555", sender=1)
        await self.receive(
            "PREPARE", 1, op="ADD", song="15555", ballot_num=1, log_index=0,
        )
        for sender in (1, 3):
            await self.receive(
                "PROMISE", sender, ballot_num=(1, 1), log_index=0, accept_num=None,
            )
        self.assertTrue({1, 3, 4, 5}.issubset({k for k, _ in self.messages("VOTE_REQUEST")}))

    async def test_three_yes_votes_trigger_accept(self):
        await self.start_vote()
        await self.vote(2, "YES")
        self.assertEqual([], self.messages("ACCEPT"))
        await self.vote(3, "YES")
        self.assertEqual(5, len(self.messages("ACCEPT")))

    async def test_three_no_votes_end_proposal(self):
        await self.start_vote()
        for sender in (2, 3, 4):
            await self.vote(sender, "NO")
        for sender in (2, 3, 4, 5):
            await self.vote(sender, "YES")
        self.assertEqual([], self.messages("ACCEPT"))

    async def test_late_votes_cannot_trigger_accept(self):
        loop = asyncio.get_running_loop()
        with patch.object(loop, "time", return_value=100):
            await self.start_vote()
        with patch.object(loop, "time", return_value=122):
            await self.vote(2, "YES")
            await self.vote(3, "YES")
        self.assertEqual([], self.messages("ACCEPT"))

    async def test_accept_below_promise_is_ignored(self):
        main.paxos_state[0]["ballot_num"] = (1, 2)
        await self.accept()
        self.assertEqual([], self.messages("ACCEPTED"))

    async def test_undecided_acceptance_is_reported_in_next_promise(self):
        main.paxos_state[0]["ballot_num"] = (1, 1)
        await self.accept()
        self.assertEqual(1, len(self.messages("ACCEPTED")))
        await self.prepare(ballot=(2, 1))
        _, promise = self.messages("PROMISE")[0]
        self.assertEqual(((1, 1), "ADD 15555"), (promise["accept_num"], promise["accept_op"]))

    async def test_repeated_prepare_preserves_accepted_value(self):
        main.paxos_state[0].update(ballot_num=(1, 1), accept_num=(1, 1), accept_val=("ADD", "15555"))
        await self.prepare(ballot=(2, 1))
        await self.prepare(ballot=(3, 1))
        self.assertEqual(
            ["ADD 15555", "ADD 15555"],
            [p["accept_op"] for _, p in self.messages("PROMISE")],
        )

    async def test_three_distinct_acceptances_do_not_decide(self):
        for sender in (1, 2, 3):
            await self.accepted(sender)
        self.assertEqual([], self.messages("DECIDE"))

    async def test_four_distinct_acceptances_including_proposer_decide(self):
        for sender in (1, 2, 3, 4):
            await self.accepted(sender)
        self.assertEqual(5, len(self.messages("DECIDE")))

    async def test_four_acceptances_without_proposer_do_not_decide(self):
        for sender in (2, 3, 4, 5):
            await self.accepted(sender)
        self.assertEqual([], self.messages("DECIDE"))

    async def test_duplicate_acceptances_do_not_inflate_quorum(self):
        for sender in (1, 2, 2, 2):
            await self.accepted(sender)
        self.assertEqual([], self.messages("DECIDE"))

    async def test_competing_decide_cannot_overwrite_committed_slot(self):
        await self.decide(0, "ADD 15555")
        await self.decide(0, "ADD 25555", ballot=(2, 1))
        self.assertNotIn("25555", {str(song) for song in main.playlist})
        self.assertEqual("15555", str(main.paxos_state[0]["accept_val"][1]))

    async def test_duplicate_delete_is_idempotent(self):
        await self.decide(0, "ADD 13555")
        await self.decide(1, "DELETE 13555")
        await self.decide(1, "DELETE 13555")
        self.assertEqual(set(), main.playlist)

    async def test_later_decision_cannot_apply_before_missing_entry(self):
        await self.decide(1, "ADD 25555")
        self.assertEqual(set(), main.playlist)
        await self.decide(0, "ADD 15555")
        self.assertEqual({"15555"}, {str(song) for song in main.playlist})
        self.assertEqual(1, main.smallest_log_index)
        await self.decide(1, "ADD 25555")
        self.assertEqual({"15555", "25555"}, {str(song) for song in main.playlist})
        self.assertEqual(2, main.smallest_log_index)

    async def test_pause_ignores_protocol_messages(self):
        await self.receive(sender=1, op="PAUSE")
        await self.decide(0, "ADD 15555")
        self.assertEqual(set(), main.playlist)

    async def test_resume_allows_protocol_messages(self):
        await self.receive(sender=1, op="PAUSE")
        await self.receive(sender=1, op="RESUME")
        await self.decide(0, "ADD 15555")
        self.assertIn("15555", {str(song) for song in main.playlist})

