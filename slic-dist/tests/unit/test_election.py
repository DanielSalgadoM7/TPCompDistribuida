from __future__ import annotations

from election import Election
from lamport import LamportClock


def test_persisted_term_rejects_old_leader_announcements(tmp_path):
    term_file = tmp_path / "term.json"
    election = Election(1, {2: object(), 3: object()}, LamportClock(), lambda *_a, **_k: None,
                        term_path=term_file)
    assert election.on_coordinator(2, 5)
    assert election.current_term == 5
    assert not election.on_coordinator(3, 4)
    assert election.current_leader == 2

    restarted = Election(1, {2: object(), 3: object()}, LamportClock(), lambda *_a, **_k: None,
                         term_path=term_file)
    assert restarted.current_term == 5
    assert not restarted.on_coordinator(2, 4)
    assert restarted.on_coordinator(3, 6)
    assert restarted.current_leader == 3


def test_unknown_leader_and_zero_term_are_rejected():
    election = Election(1, {2: object()}, LamportClock(), lambda *_a, **_k: None)
    assert not election.on_coordinator(99, 1)
    assert not election.on_coordinator(2, 0)


def test_stale_lower_id_election_and_announcement_do_not_depose_current_leader():
    election = Election(3, {1: object(), 2: object()}, LamportClock(),
                        lambda *_a, **_k: None)
    assert election.on_coordinator(3, 5)
    assert election.on_coordinator(3, 5)  # idempotent heartbeat/announcement
    assert not election.on_coordinator(1, 5)
    election.on_election(from_id=1, term=5)
    assert election.current_leader == 3
    assert election.current_term == 5
