from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor

from lamport import LamportClock


def test_tick_send_and_receive_follow_lamport_rule():
    clock = LamportClock()
    assert clock.tick() == 1
    assert clock.send() == 2
    assert clock.receive(10) == 11
    assert clock.receive(4) == 12


def test_clock_updates_are_thread_safe():
    clock = LamportClock()
    with ThreadPoolExecutor(max_workers=12) as executor:
        values = list(executor.map(lambda _: clock.tick(), range(1200)))
    assert len(set(values)) == 1200
    assert clock.t == 1200
