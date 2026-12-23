from __future__ import annotations 

import sqlite3
import sys 
from pathlib import Path

import pytest 

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

from audit_hash_chain import (
    AuditHashChain,
    AuditRecord,
    DuplicateAuditEventError,
    GENESIS_HASH,
    InvalidAuditEntryError,
    TamperReason,
    compute_entry_hash,
)

T0 = 1_766_140_000

def _drop_triggers(conn: sqlite3.Connection) -> None:
    conn.execute("DROP TRIGGER IF EXISTS trg_audit_no_update")
    conn.execute("DROP TRIGGER IF EXISTS trg_audit_no_delete")

def _seed_three(chain: AuditHashChain, t0: int = T0) -> list[AuditRecord]:
    return [
        chain.append(
            event_id="AUD-001",
            actor="svc-ledger",
            action="account.created",
            resource_id="alice",
            payload={"currency": "KES", "initial_minor": 100_000},
            timestamp=t0,
        ),
        chain.append(
            event_id="AUD-002",
            actor="svc-ledger",
            action="transfer.settled",
            resource_id="TX-0001",
            payload={"from": "alice", "to": "bob", "amount_minor": 15_000},
            timestamp=t0 + 5,
        ),
        chain.append(
            event_id="AUD-003",
            actor="svc-webhook",
            action="webhook.delivered",
            resource_id="EVT-TX-0001",
            payload={"status_code": 200, "attempt": 1},
            timestamp=t0 + 7,
        ),
    ]

@pytest.fixture
def chain() -> AuditHashChain:
    with AuditHashChain() as c:
        yield c

def test_append_genesis_and_post_checkpoint(chain: AuditHashChain) -> None:
    recs = _seed_three(chain)
    assert recs[0].seq == 1 and recs[0].prev_hash == GENESIS_HASH
    assert recs[1].prev_hash == recs[0].entry_hash
    assert recs[2].prev_hash == recs[1].entry_hash

    cp = chain.get_checkpoint()
    assert cp.seq == 3 and cp.record_count == 3
    assert chain.assert_integrity(checkpoint=cp).checked_count == 3

    chain.append(
        event_id="AUD-004",
        actor="admin",
        action="policy.reviewed",
        resource_id="POL-9",
        payload={"approved": True},
        timestamp=T0 + 10,
    )
    assert chain.assert_integrity(checkpoint=cp).checked_count == 4

@pytest.mark.parametrize(
    "bad_kwargs",
    [
        dict(event_id="DUP", actor="", action="x", resource_id="r", payload={}, timestamp=T0),
        dict(event_id="BAD-TS", actor="a", action="x", resource_id="r", payload={}, timestamp=True),
        dict(event_id="BAD-NAN", actor="a", action="x", resource_id="r", payload={"x": float("nan")}, timestamp=T0),
    ],
    ids=["empty-actor", "bool-timestamp", "nan-payload"],
)
def test_invalid_entry_validation(chain: AuditHashChain, bad_kwargs: dict) -> None:
    _seed_three(chain)
    with pytest.raises(InvalidAuditEntryError):
        chain.append(**bad_kwargs)

def test_duplicate_event_id_rejected(chain: AuditHashChain) -> None:
    _seed_three(chain)
    with pytest.raises(DuplicateAuditEventError):
        chain.append(
            event_id="AUD-001",
            actor="a", 
            action="x",
            resource_id="r",
            payload={},
            timestamp=T0,
        )

def test_triggers_block_update_and_delete(chain: AuditHashChain) -> None:
    _seed_three(chain)
    with pytest.raises(sqlite3.IntegrityError):
        chain.conn.execute("UPDATE audit_log SET actor='mallory' WHERE seq=2")
    with pytest.raises(sqlite3.IntegrityError):
        chain.conn.execute("DELETE FROM audit_log WHERE seq=2")

def test_tamper_a_in_place_edit(chain: AuditHashChain) -> None:
    _seed_three(chain)
    _drop_triggers(chain.conn)
    chain.conn.execute(
        "UPDATE audit_log SET payload_json=? WHERE seq=2",
        ('{"amount_minor":1}',),
    )
    res = chain.verify_chain()
    assert not res.valid and res.first_bad_seq == 2
    assert len(res.issues) == 1
    assert res.issues[0].reason == TamperReason.ENTRY_HASH_MISMATCH

def test_tamper_b_rehashed_row(chain: AuditHashChain) -> None:
    recs = _seed_three(chain)
    _drop_triggers(chain.conn)
    new_payload = '{"amount_minor":1,"from":"alice","to":"bob"}'
    forged_h = compute_entry_hash(
        seq=2,
        event_id=recs[1].event_id,
        actor=recs[1].actor,
        action=recs[1].action,
        resource_id=recs[1].resource_id,
        payload_json=new_payload,
        timestamp=recs[1].timestamp,
        prev_hash=recs[1].prev_hash,
    )
    chain.conn.execute(
        "UPDATE audit_log SET payload_json=?, entry_hash=? WHERE seq=2",
        (new_payload, forged_h),
    )
    res = chain.verify_chain()
    assert not res.valid and res.first_bad_seq == 3
    assert len(res.issues) == 1
    assert res.issues[0].reason == TamperReason.PREV_HASH_MISMATCH

def test_tamper_c_deleted_middle_row(chain: AuditHashChain) -> None:
    _seed_three(chain)
    _drop_triggers(chain.conn)
    chain.conn.execute("DELETE FROM audit_log WHERE seq=2")
    res = chain.verify_chain()
    reasons = {i.reason for i in res.issues}
    assert not res.valid and res.first_bad_seq == 3
    assert TamperReason.SEQUENCE_GAP in reasons 
    assert TamperReason.PREV_HASH_MISMATCH in reasons

def test_tamper_d_reordered_rows(chain: AuditHashChain) -> None:
    _seed_three(chain)
    _drop_triggers(chain.conn)
    chain.conn.execute("UPDATE audit_log SET seq=99 WHERE seq=2")
    chain.conn.execute("UPDATE audit_log SET seq=2 WHERE seq=3")
    chain.conn.execute("UPDATE audit_log SET seq=3 WHERE seq=99")
    res = chain.verify_chain()
    assert not res.valid and res.first_bad_seq == 2
    assert any(i.reason == TamperReason.PREV_HASH_MISMATCH for i in res.issues)
    assert any(i.reason == TamperReason.ENTRY_HASH_MISMATCH for i in res.issues)

def test_tamper_e_altered_genesis_prev_hash(chain: AuditHashChain) -> None:
    _seed_three(chain)
    cp = chain.get_checkpoint()
    _drop_triggers(chain.conn)
    chain.conn.execute("UPDATE audit_log SET prev_hash=? WHERE seq=1", ("f" * 64,))
    res = chain.verify_chain()
    assert not res.valid and res.first_bad_seq == 1
    assert res.issues[0].reason == TamperReason.GENESIS_HASH_MISMATCH

def test_tamper_f_tail_truncation(chain: AuditHashChain) -> None:
    _seed_three(chain)
    cp = chain.get_checkpoint()
    _drop_triggers(chain.conn)
    chain.conn.execute("DELETE FROM audit_log WHERE seq=3")
    res = chain.verify_chain(checkpoint=cp)
    assert not res.valid
    assert res.issues[0].reason == TamperReason.ROW_COUNT_MISMATCH

def test_tamper_f_full_rewrite(chain: AuditHashChain) -> None:
    _seed_three(chain)
    cp = chain.get_checkpoint()
    _drop_triggers(chain.conn)
    chain.conn.execute("DELETE FROM audit_log")
    for idx in (1, 2, 3):
        chain.append(
            event_id=f"FAKE-{idx}",
            actor="mallory",
            action="clean",
            resource_id="x",
            payload={"i": idx},
            timestamp=T0 + idx,
        )
    assert chain.verify_chain().valid is True 
    res = chain.verify_chain(checkpoint=cp)
    assert not res.valid 
    assert any(i.reason == TamperReason.CHECKPOINT_HASH_MISMATCH for i in res.issues)

def test_delimiter_collision_resistance() -> None:
    h1 = compute_entry_hash(
        seq=1, event_id="E1", actor="a|b", action="c",
        resource_id="r", payload_json="{}", timestamp=T0, prev_hash=GENESIS_HASH,
    )
    h2 = compute_entry_hash(
        seq=1,event_id="E1", actor="a", action="b|c",
        resource_id="r", payload_json="{}", timestamp=T0, prev_hash=GENESIS_HASH, 
    )
    assert h1 != h2 

def test_file_reopen_and_1000_rows(tmp_path: Path) -> None:
    db_file = str(tmp_path / "audit.db")
    with AuditHashChain(db_file) as c:
        for i in range(1, 1001):
            c.append(
                event_id=f"EVT-{i:05d}",
                actor="bench-worker",
                action="record.written",
                resource_id=f"RES-{i:05d}",
                payload={"seq": i, "ok": True},
                timestamp=T0 + 1,
            )
        saved_cp = c.get_checkpoint()

    with AuditHashChain(db_file) as reopened:
        res = reopened.assert_integrity(checkpoint=saved_cp)
        assert res.checked_count == 1000
        row = reopened.get_by_event_id("EVT-00500")
        assert row is not None and row.seq == 500
