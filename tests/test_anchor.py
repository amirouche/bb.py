"""
Tests for bb anchor stamp: OpenTimestamps proofs next to the records.

The proofs are read by bb itself (anchor_parse, anchor_state); the client
that makes them is replaced here by a stand-in writing the same format.
"""
import hashlib
import re
import json
import sys

import pytest

import bb

# A proof made by `ots stamp` (opentimestamps-client 0.8.0) for a file holding "a\n":
# four calendars have it, no Bitcoin block yet
REAL_PENDING_PROOF = bytes.fromhex(
    '004f70656e54696d657374616d7073000050726f6f6600bf89e2e884e89294010887428fc522803d31065e7bce3cf03fe475'
    '096631e5e07bbd7a0fde60c4cf25c7f0109436ab5fb1d518daf6cb317db280c62308f02068655f5ca5d78402b0b369ebec79'
    '12e2c3952cc8ff2da15e63aee1a7beda29f808fff0108664e3272b9b0cf7796633cadc5f3df308f1202325421fd0a03b662b'
    'c46739256e69bb73ba2668cd0c6bb19c327318a1264c9a08f1205cfe6bac62fee1498e7fda403b2ab8de06569fa3a1035c37'
    '5ff0378cb58e20e808f1204f3407ca5231c5dc8ba5a18a4fecb562378657b6ea6df03043775de8602c6ffa08f0208df6f2cf'
    'f50048fb5133bf35ef0a11846100b6bae1aba08090c2e40483b2628308f1046b04b5daf008b96a234d6f4f4ba50083dfe30d'
    '2ef90c8e292868747470733a2f2f66696e6e65792e63616c656e6461722e657465726e69747977616c6c2e636f6dfff0108a'
    'dfc00e62629207eca26c57279ac7e108f12046a2a8bfc40ed894743b9e4986a4a48bbc48fb5776205ac82fc2db33ba064904'
    '08f120297a4a62aca4520fd45d64773f617db05b1372dc2a50d6081c831427bed4e03108f020e856a281272f213b986a5bbb'
    '9ce08f93d8e1dd8d2a3c4de69db00818d3031efe08f1046b04b5dbf0084ffec1d34cb1205b0083dfe30d2ef90c8e23226874'
    '7470733a2f2f6274632e63616c656e6461722e636174616c6c6178792e636f6dfff008c119c5ae72b7403e08f020c4495a93'
    'f2dbbeae0d1c326939344a8f09c1b180f6468f66dc01a8abaa19448108f010385321a99389b0ccd3707007d50900d008f120'
    '6b8974a9094cdcb83cd2970c9b1ed227485c00a4e5fcc3b3f1164083f2015ff708f1202ad54ad3bdce3629d511d73b96ac31'
    '9383be0ad11b5f36bd1a55dff34d21012d08f020887b6b830dc41d9d824c47423003d4c272d5987fc7bc810b6e0c835528d3'
    '119608f1046b04b5dbf0085171118dba20c2d00083dfe30d2ef90c8e2c2b68747470733a2f2f626f622e6274632e63616c65'
    '6e6461722e6f70656e74696d657374616d70732e6f7267f008ec6f1f6c88f721ad08f010b5eb2062263cf34b446bcb02952c'
    '21f408f1205b8943d30a3f43c33132cc716a709c48cec8e924ddcf9f9492a037ef0a9b3daa08f120ad5af8348cbc4eae2246'
    '28d8174ba4a01c741e5d063100df0377583350d1f8e508f020de69f075c0c45f9ef2ae54819358c828e45471ef6158233ca2'
    '95b6fabdbc870e08f1046b04b5dbf0083a9e15cc6b5485a80083dfe30d2ef90c8e2e2d68747470733a2f2f616c6963652e62'
    '74632e63616c656e6461722e6f70656e74696d657374616d70732e6f7267'
)

HEADER = bb.ANCHOR_MAGIC + b'\x01\x08'
PENDING = b'\x00' + bb.ANCHOR_ATTESTATION_PENDING + b'\x19\x18https://calendar.example'

STAND_IN = '''
import hashlib, os, sys
HEADER = bytes.fromhex(%r)
PENDING = bytes.fromhex(%r)
def proof(path, attestation):
    with open(path, 'rb') as f:
        return HEADER + hashlib.sha256(f.read()).digest() + attestation
command, paths = sys.argv[1], [a for a in sys.argv[2:] if not a.startswith('-')]
if command == 'stamp':
    for path in paths:
        with open(path + '.ots', 'xb') as f:
            f.write(proof(path, PENDING))
elif command == 'upgrade':
    for path in paths:
        with open(path, 'rb') as f:
            digest = f.read()[len(HEADER):len(HEADER) + 32]
        os.replace(path, path + '.bak')
        with open(path, 'wb') as f:
            f.write(HEADER + digest + bytes.fromhex('000588960d73d7190103f08c35'))
    print("Success! Timestamp complete", file=sys.stderr)
elif command == 'verify':
    if os.environ.get('STAND_IN_REFUSES'):
        sys.exit("Could not connect to local Bitcoin node")
    print("Success! Bitcoin block 870000 attests existence as of 2026-11-23 UTC", file=sys.stderr)
''' % (HEADER.hex(), PENDING.hex())


def bitcoin(height_varuint: bytes) -> bytes:
    """A Bitcoin attestation of the block whose height is given as a varuint."""
    return b'\x00' + bb.ANCHOR_ATTESTATION_BITCOIN + bytes([len(height_varuint)]) + height_varuint


@pytest.fixture
def stand_in(tmp_path, monkeypatch):
    """Have bb run a stand-in for the OpenTimestamps client."""
    script = tmp_path / 'ots_stand_in.py'
    script.write_text(STAND_IN, encoding='utf-8')
    monkeypatch.setenv('BB_OTS', f"{sys.executable} {script}")


def _add(tmp_path, source="def one():\n    return 1\n", name='one.py'):
    path = tmp_path / name
    path.write_text(source, encoding='utf-8')
    bb.code_add(f"{path}@eng")


def _put(path, kind, proof):
    """Write a proof next to a file, under the name bb gives it."""
    target = bb.anchor_new_proof_path(path, kind, proof)
    target.write_bytes(proof)
    return target


def _drop(path, kind):
    for proof in bb.anchor_proofs(path, kind):
        proof.unlink()


def _kinds(paths):
    """The names of proof files without their ids."""
    return sorted(re.sub(r'\.[0-9a-f]{16}\.(?=(anchored|pending)\.ots$)', '.', path.name) for path in paths)


def _states():
    return sorted(bb.anchor_state(path)[0] for path in bb.anchor_list_files())


def test_anchor_parse_reads_a_real_proof():
    digest, heights, pending = bb.anchor_parse(REAL_PENDING_PROOF)
    assert digest == hashlib.sha256(b"a\n").digest()
    assert (heights, pending) == ([], 4)


def test_anchor_parse_reads_block_heights_through_operations_and_forks():
    digest = bytes(32)
    # sha256, then a fork: append 2 bytes then block 870000; prepend 1 byte, keccak, then block 5, and a pending one
    proof = (HEADER + digest + b'\x08' + b'\xff' + b'\xf0\x02ab' + bitcoin(b'\xf0\x8c\x35')
             + b'\xff' + b'\xf1\x01c' + b'\x67' + bitcoin(b'\x05') + PENDING[:])
    assert bb.anchor_parse(proof) == (digest, [5, 870000], 1)


@pytest.mark.parametrize('data', [
    b'',
    b'not a proof',
    REAL_PENDING_PROOF[:-1],                      # truncated
    REAL_PENDING_PROOF + b'\x00',                 # trailing bytes
    HEADER + bytes(32) + b'\x42' + PENDING,       # unknown operation
    HEADER[:-1] + b'\x02' + bytes(20) + PENDING,  # a SHA1 proof: bb anchors SHA256 only
    HEADER + bytes(32) + b'\x00' + bb.ANCHOR_ATTESTATION_BITCOIN + b'\x01\xf0\x8c\x35',  # payload too short
])
def test_anchor_parse_refuses_what_is_not_a_proof(data):
    assert bb.anchor_parse(data) is None


def test_anchor_state_tells_pending_complete_and_stale(tmp_path):
    record = tmp_path / 'record.json'
    record.write_bytes(b"a\n")
    assert bb.anchor_state(record) == ('none', None)
    _put(record, 'pending', REAL_PENDING_PROOF)
    assert bb.anchor_state(record) == ('pending', None)
    assert _kinds([bb.anchor_proof_path(record)]) == ['record.json.pending.ots']
    # The anchored proof speaks once there is one, the pending one stays
    complete = HEADER + hashlib.sha256(b"a\n").digest() + bitcoin(b'\xf0\x8c\x35')
    _put(record, 'anchored', complete)
    assert bb.anchor_state(record) == ('complete', 870000)
    assert bb.anchor_describe(record) == "Bitcoin block 870000"
    assert _kinds([bb.anchor_proof_path(record)]) == ['record.json.anchored.ots']
    record.write_bytes(b"b\n")
    assert bb.anchor_state(record) == ('stale', None)
    _drop(record, 'anchored')
    _put(record, 'anchored', b'garbage')
    assert bb.anchor_state(record) == ('unreadable', None)
    # An anchored proof no block attests is not one
    record.write_bytes(b"a\n")
    _drop(record, 'anchored')
    _put(record, 'anchored', REAL_PENDING_PROOF)
    assert bb.anchor_state(record) == ('unreadable', None)
    # A pending proof alone is read for what it holds
    _drop(record, 'anchored')
    _drop(record, 'pending')
    _put(record, 'pending', complete)
    # Of two proofs, the one saying the most speaks
    _put(record, 'pending', REAL_PENDING_PROOF)
    assert bb.anchor_state(record) == ('complete', 870000)


def test_anchor_stamps_only_what_has_no_proof(mock_bb_dir, tmp_path, stand_in, capsys):
    _add(tmp_path)
    assert _states() == ['none'] * 4  # function source, mapping, creation claim and lineage step
    bb.command_anchor()
    assert "Anchored: 4 files" in capsys.readouterr().out
    assert _states() == ['pending'] * 4
    proofs = {path: bb.anchor_proof_path(path).read_bytes() for path in bb.anchor_list_files()}
    # The client's FILE.ots became FILE.<id>.pending.ots: nothing else is left
    covered = bb.anchor_list_files() + [bb.snapshot_path(i) for i in sorted(bb.snapshot_scan()[0])]
    assert set(_kinds(bb.storage_get_bb_directory().rglob('*.ots'))) == {
        f'{path.name}.pending.ots' for path in covered
    }

    bb.command_anchor()
    assert "Nothing to anchor." in capsys.readouterr().out
    _add(tmp_path, "def two():\n    return 2\n", 'two.py')
    bb.command_anchor()
    assert "Anchored: 4 files" in capsys.readouterr().out
    assert all(bb.anchor_proof_path(path).read_bytes() == proof for path, proof in proofs.items())


def test_anchor_one_function_only(mock_bb_dir, tmp_path, stand_in, capsys):
    _add(tmp_path)
    _add(tmp_path, "def two():\n    return 2\n", 'two.py')
    bb.command_anchor('one@eng')
    assert "Anchored: 4 files" in capsys.readouterr().out
    assert _states() == ['none'] * 4 + ['pending'] * 4


def _proofs():
    """Every proof file of the store: its bytes and when it was last written."""
    return {path: (path.read_bytes(), path.stat().st_mtime_ns)
            for path in bb.storage_get_bb_directory().rglob('*.ots')}


def test_anchor_upgrade_adds_the_anchored_proof_and_leaves_the_pending_one(mock_bb_dir, tmp_path, stand_in, capsys):
    _add(tmp_path)
    bb.command_anchor()
    stamped = _proofs()
    assert len(stamped) == 5  # four records and the snapshot
    bb.command_anchor(upgrade=True)
    out = capsys.readouterr()
    assert "Completed: 4" in out.out and "Still pending: 0" in out.out and out.err == ""
    assert {bb.anchor_state(path) for path in bb.anchor_list_files()} == {('complete', 870000)}

    # Nothing was written over: the pending proofs are as they were, the anchored ones are new files
    upgraded = _proofs()
    assert all(upgraded[path] == proof for path, proof in stamped.items())
    covered = bb.anchor_list_files() + [bb.snapshot_path(i) for i in sorted(bb.snapshot_scan()[0])]
    assert sorted(set(upgraded) - set(stamped)) == sorted(p for path in covered for p in bb.anchor_proofs(path, 'anchored'))
    assert all(len(bb.anchor_proofs(path, 'pending')) == 1 for path in bb.anchor_list_files())
    assert not list(bb.storage_get_bb_directory().rglob('*.bak'))
    assert not list(bb.storage_get_bb_directory().rglob('*.json.ots'))

    # Upgrading again writes nothing
    bb.command_anchor(upgrade=True)
    assert "Completed: 0" in capsys.readouterr().out
    assert _proofs() == upgraded

    bb.command_anchor(status=True)
    assert "Complete: 4 (Bitcoin block 870000)" in capsys.readouterr().out
    bb.command_history()
    assert capsys.readouterr().out.count("Anchored: Bitcoin block 870000") == 4  # function, mapping, step, snapshot
    bb.code_show('one@eng')
    notes = [line for line in capsys.readouterr().out.splitlines() if line.startswith('# bb:')]
    assert [note.split()[2] for note in notes] == ['function', 'mapping', 'step']
    assert all(note.endswith("anchored: Bitcoin block 870000") for note in notes)


def test_anchor_verify_relays_the_client(mock_bb_dir, tmp_path, stand_in, capsys, monkeypatch):
    _add(tmp_path)
    bb.command_anchor()
    bb.command_anchor(verify=True)
    assert capsys.readouterr().out.count(": pending") == 5  # four records and the snapshot
    bb.command_anchor(upgrade=True)
    bb.command_anchor(verify=True)
    assert capsys.readouterr().out.count("attests existence as of 2026-11-23") == 5

    monkeypatch.setenv('STAND_IN_REFUSES', '1')
    with pytest.raises(SystemExit) as failure:
        bb.command_anchor(verify=True)
    assert failure.value.code == 1
    assert "Could not connect to local Bitcoin node" in capsys.readouterr().out


def test_anchor_reports_a_file_changed_since(mock_bb_dir, tmp_path, stand_in, capsys):
    _add(tmp_path)
    bb.command_anchor()
    mapping = next(bb.storage_get_mappings_directory().rglob('mapping.json'))
    mapping.write_text(mapping.read_text(encoding='utf-8').replace('one', 'won'), encoding='utf-8')
    capsys.readouterr()
    for mode in ({'status': True}, {'verify': True}, {'upgrade': True}, {}):
        with pytest.raises(SystemExit) as failure:
            bb.command_anchor(**mode)
        assert failure.value.code == 1
        assert "the file changed since it was anchored" in capsys.readouterr().err
    # The changed file is not stamped again: its proof stays, and stays wrong
    assert bb.anchor_state(mapping) == ('stale', None)


def test_anchor_without_the_client_explains(mock_bb_dir, tmp_path, monkeypatch, capsys):
    _add(tmp_path)
    monkeypatch.setenv('BB_OTS', str(tmp_path / 'no-such-client'))
    with pytest.raises(SystemExit) as failure:
        bb.command_anchor()
    assert failure.value.code == 1
    assert "OpenTimestamps client not found" in capsys.readouterr().err
    assert _states() == ['none'] * 4
    bb.command_anchor(status=True)  # needs no client
    assert "Not anchored: 4" in capsys.readouterr().out


def test_anchor_client_failure_is_an_error(mock_bb_dir, tmp_path, monkeypatch, capsys):
    _add(tmp_path)
    script = tmp_path / 'failing.py'
    script.write_text("import sys\nsys.exit('no calendar answered')\n", encoding='utf-8')
    monkeypatch.setenv('BB_OTS', f"{sys.executable} {script}")
    with pytest.raises(SystemExit) as failure:
        bb.command_anchor()
    err = capsys.readouterr().err
    assert failure.value.code == 1
    assert "ots: no calendar answered" in err and "5 file(s) not anchored" in err  # the snapshot too


def test_removing_a_name_keeps_its_proofs_and_the_remove_step_is_anchored_next(mock_bb_dir, tmp_path, stand_in, capsys):
    _add(tmp_path)
    bb.command_anchor()
    before = sorted(bb.storage_get_pool_directory().rglob('*.ots'))
    bb.command_remove('one@eng', comment='')
    assert sorted(bb.storage_get_pool_directory().rglob('*.ots')) == before  # nothing is deleted
    capsys.readouterr()
    bb.command_anchor(status=True)
    assert capsys.readouterr().out.splitlines()[:3] == ['Complete: 0', 'Pending: 4', 'Not anchored: 1']  # the remove step


# ----------------------------------------------------------------------------
# Snapshots: the list of every anchored file, so that a removal is seen
# ----------------------------------------------------------------------------

def _snapshots():
    snapshots, broken = bb.snapshot_scan()
    assert broken == []
    return snapshots


def test_anchor_takes_a_snapshot_of_every_file(mock_bb_dir, tmp_path, stand_in, capsys):
    _add(tmp_path)
    bb.command_anchor(status=True)
    assert "Snapshot: none" in capsys.readouterr().out
    bb.command_anchor()
    assert "of 4 files (+4 -0), pending" in capsys.readouterr().out
    [(snapshot_id, record)] = _snapshots().items()
    assert record['previous'] == [] and record['removed'] == [] and record['count'] == 4
    assert record['added'] == bb.snapshot_current_listing()
    assert all(path.startswith('sha256/') for path in record['added'])
    assert record['root'] == bb.snapshot_compute_root(record['added'])
    assert bb.anchor_state(bb.snapshot_path(snapshot_id))[0] == 'pending'

    bb.command_anchor()  # nothing changed: no second snapshot
    assert "Nothing to anchor." in capsys.readouterr().out
    assert len(_snapshots()) == 1


def test_snapshot_holds_what_changed_since_the_one_before(mock_bb_dir, tmp_path, stand_in, capsys):
    _add(tmp_path)
    bb.command_anchor()
    [first] = _snapshots()
    _add(tmp_path, "def two():\n    return 2\n", 'two.py')
    bb.command_anchor(status=True)
    assert "Since then: 4 added, 0 changed, 0 removed" in capsys.readouterr().out
    bb.command_anchor()
    snapshots = _snapshots()
    [second] = bb.snapshot_heads(snapshots)
    assert snapshots[second]['previous'] == [first]
    assert len(snapshots[second]['added']) == 4 and snapshots[second]['count'] == 8
    assert bb.snapshot_listing(snapshots, second) == bb.snapshot_current_listing()
    assert len(bb.snapshot_listing(snapshots, first)) == 4


def test_a_removed_record_is_seen(mock_bb_dir, tmp_path, stand_in, capsys):
    """Before the next snapshot --status lists it; after, the snapshot says 'removed' for good"""
    _add(tmp_path)
    bb.command_anchor()
    step = next(bb.storage_get_lineage_directory().rglob('lineage.json'))
    gone = step.relative_to(bb.storage_get_bb_directory()).as_posix()
    proof = bb.anchor_proof_path(step)
    assert proof is not None
    step.unlink()
    proof.unlink()  # someone removes a record and its proof: nothing in the pool is stale
    bb.storage_cache_clear()
    capsys.readouterr()

    bb.command_anchor(status=True)
    out = capsys.readouterr().out
    assert "Since then: 0 added, 0 changed, 1 removed" in out and f"  removed: {gone}" in out

    bb.command_anchor()
    snapshots = _snapshots()
    [head] = bb.snapshot_heads(snapshots)
    assert snapshots[head]['removed'] == [gone] and snapshots[head]['count'] == 3
    capsys.readouterr()
    bb.command_anchor(status=True)
    assert "Since then" not in capsys.readouterr().out
    bb.command_anchor(snapshots=True)
    out = capsys.readouterr().out
    assert out.index("(+4 -0)") < out.index("(+0 -1)") and f"  removed: {gone}" in out


def test_a_changed_file_is_in_the_next_snapshot(mock_bb_dir, tmp_path, stand_in, capsys):
    """A function removed and added again by someone else: the same path, another content"""
    _add(tmp_path)
    bb.command_anchor()
    function_path = next(bb.storage_get_functions_directory().rglob('function.py'))
    bb.anchor_proof_path(function_path).unlink()
    function_path.write_text(function_path.read_text(encoding='utf-8') + '\n', encoding='utf-8')
    capsys.readouterr()
    bb.command_anchor(status=True)
    assert "Since then: 0 added, 1 changed, 0 removed" in capsys.readouterr().out
    bb.command_anchor()
    snapshots = _snapshots()
    [head] = bb.snapshot_heads(snapshots)
    assert list(snapshots[head]['added']) == [function_path.relative_to(bb.storage_get_bb_directory()).as_posix()]
    assert bb.snapshot_listing(snapshots, head) == bb.snapshot_current_listing()


def test_an_altered_or_missing_snapshot_is_an_error(mock_bb_dir, tmp_path, stand_in, capsys):
    _add(tmp_path)
    bb.command_anchor()
    _add(tmp_path, "def two():\n    return 2\n", 'two.py')
    bb.command_anchor()
    snapshots = _snapshots()
    [head] = bb.snapshot_heads(snapshots)
    [first] = snapshots[head]['previous']
    path = bb.snapshot_path(first)
    original = path.read_text(encoding='utf-8')
    capsys.readouterr()

    # Rewriting history: the first snapshot never listed that step
    record = json.loads(original)
    record['added'].pop(next(p for p in record['added'] if p.startswith('sha256/') and p.endswith('/lineage.json')))
    path.write_text(json.dumps(record, indent=2, ensure_ascii=False), encoding='utf-8')
    with pytest.raises(SystemExit):
        bb.command_anchor(status=True)
    err = capsys.readouterr().err
    assert "not the snapshot its name says" in err and "cannot be told" in err
    assert bb.snapshot_save() is None  # nothing is built on a history that cannot be read

    path.unlink()
    with pytest.raises(SystemExit):
        bb.command_anchor(status=True)
    assert "a snapshot before it is missing or was altered" in capsys.readouterr().err

    path.write_text(original, encoding='utf-8')
    bb.command_anchor(status=True)
    assert capsys.readouterr().err == ""


def test_snapshots_taken_apart_are_joined(mock_bb_dir, tmp_path, stand_in, capsys):
    """Two people anchored before merging: the next snapshot names both ends and continues the first"""
    _add(tmp_path)
    bb.command_anchor()
    [first] = _snapshots()
    _add(tmp_path, "def two():\n    return 2\n", 'two.py')
    bb.command_anchor()
    [mine] = bb.snapshot_heads(_snapshots())
    # Someone else's snapshot, also taken after the first: it arrives with a merge
    other = {'schema_version': 1, 'previous': [first], 'added': {}, 'removed': [], 'count': 4,
             'root': _snapshots()[first]['root'], 'metadata': {'created': '2026-01-01T00:00:00Z', 'name': 'bob'}}
    other_id = bb.record_hash('snapshot', other)
    other_path = bb.snapshot_path(other_id)
    other_path.parent.mkdir(parents=True, exist_ok=True)
    other_path.write_text(json.dumps(other, indent=2), encoding='utf-8')
    snapshots = _snapshots()
    assert sorted(bb.snapshot_heads(snapshots)) == sorted([mine, other_id])
    capsys.readouterr()
    bb.command_anchor(status=True)
    assert "Snapshots to join: 2" in capsys.readouterr().out

    bb.command_anchor()
    snapshots = _snapshots()
    [head] = bb.snapshot_heads(snapshots)
    assert snapshots[head]['previous'] == sorted([mine, other_id])
    assert bb.snapshot_listing(snapshots, head) == bb.snapshot_current_listing()


def test_anchoring_one_function_takes_no_snapshot(mock_bb_dir, tmp_path, stand_in):
    _add(tmp_path)
    bb.command_anchor('one@eng')
    assert _snapshots() == {}


def _hand_snapshot(listing, previous=(), added=None, removed=(), **metadata):
    """Write a snapshot as someone else's bb would have: what it adds, removes and the list it ends with."""
    record = {'schema_version': 1, 'previous': list(previous), 'added': listing if added is None else added,
              'removed': list(removed), 'count': len(listing), 'root': bb.snapshot_compute_root(listing)}
    if metadata:
        record['metadata'] = metadata
    snapshot_id = bb.record_hash('snapshot', record)
    path = bb.snapshot_path(snapshot_id)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(record, indent=2, ensure_ascii=False), encoding='utf-8')
    return snapshot_id


def test_the_snapshot_line_counts_its_files_and_says_what_it_added_and_removed(mock_bb_dir, capsys):
    one = _hand_snapshot({'sha256/a.json': '11' * 32}, created='2026-01-01T00:00:00Z')
    bb.snapshot_report()
    assert capsys.readouterr().out.splitlines() == [
        f'Snapshot: {bb.hash_short(one, 12)}... of 1 file (+1 -0), not anchored',
        'Since then: 0 added, 0 changed, 1 removed', '  removed: sha256/a.json']
    bb.snapshot_path(one).unlink()

    none = _hand_snapshot({}, created='2026-01-01T00:00:00Z')
    bb.snapshot_report()
    assert capsys.readouterr().out.splitlines() == [f'Snapshot: {bb.hash_short(none, 12)}... of 0 files (+0 -0), not anchored']
    bb.snapshot_path(none).unlink()

    two = _hand_snapshot({'sha256/a.json': '11' * 32, 'sha256/b.json': '22' * 32}, created='2026-01-01T00:00:00Z')
    bb.snapshot_report()
    assert capsys.readouterr().out.splitlines()[0] == f'Snapshot: {bb.hash_short(two, 12)}... of 2 files (+2 -0), not anchored'


def test_every_snapshot_is_listed_oldest_first_with_its_date_and_what_it_removed(mock_bb_dir, capsys):
    a, b = {'sha256/a.json': '11' * 32}, {'sha256/b.json': '22' * 32}
    # chains whose order is not the order of their ids: the oldest has the greatest id, and so on
    for nonce in range(200):
        first = _hand_snapshot(a, created='2026-01-01T00:00:00Z', nonce=nonce)
        second = _hand_snapshot({**a, **b}, [first], b, created='2026-01-02T00:00:00Z', nonce=nonce)
        third = _hand_snapshot(b, [second], {}, ['sha256/a.json'], created='2026-01-03T00:00:00Z', nonce=nonce)
        if not first > second > third:
            for snapshot_id in (first, second, third):
                bb.snapshot_path(snapshot_id).unlink()
            continue
        break
    else:
        raise AssertionError('no nonce put the ids in reverse order')
    no_date = _hand_snapshot({}, [third], {}, ['sha256/b.json'])
    capsys.readouterr()

    bb.snapshot_report(every=True)

    assert capsys.readouterr().out.splitlines() == [
        f'Snapshot: {bb.hash_short(first, 12)}... of 1 file (+1 -0), not anchored', '  Date: 2026-01-01T00:00:00Z',
        f'Snapshot: {bb.hash_short(second, 12)}... of 2 files (+1 -0), not anchored', '  Date: 2026-01-02T00:00:00Z',
        f'Snapshot: {bb.hash_short(third, 12)}... of 1 file (+0 -1), not anchored', '  Date: 2026-01-03T00:00:00Z',
        '  removed: sha256/a.json',
        f'Snapshot: {bb.hash_short(no_date, 12)}... of 0 files (+0 -1), not anchored', '  Date: unknown', '  removed: sha256/b.json']


def test_snapshots_to_join_are_counted_and_the_first_is_the_one_continued(mock_bb_dir, capsys):
    one = _hand_snapshot({'sha256/a.json': '11' * 32}, created='2026-01-01T00:00:00Z')
    other = _hand_snapshot({'sha256/b.json': '22' * 32}, created='2026-01-02T00:00:00Z')
    third = _hand_snapshot({'sha256/c.json': '33' * 32}, created='2026-01-03T00:00:00Z')
    heads = bb.snapshot_heads(bb.snapshot_scan()[0])
    assert sorted(heads) == sorted([one, other, third])

    bb.snapshot_report()

    out = capsys.readouterr().out.splitlines()
    assert out[0].startswith(f'Snapshot: {bb.hash_short(heads[0], 12)}... of 1 file (+1 -0)')
    assert out[1] == (f'Snapshots to join: 3 (the next bb anchor stamp continues {bb.hash_short(heads[0], 12)}... '
                      f'and names them all)')
    assert out[2].startswith('Since then:')


def test_a_snapshot_whose_predecessor_is_missing_is_an_error_naming_it(mock_bb_dir, capsys):
    lost = bb.hash_format_id('ab' * 32)
    orphan = _hand_snapshot({'sha256/a.json': '11' * 32}, [lost], created='2026-01-01T00:00:00Z')

    assert bb.snapshot_report() is False

    captured = capsys.readouterr()
    assert captured.err == (f'Error: the list of files at snapshot {bb.hash_short(orphan, 12)}... cannot be told: '
                            f'a snapshot before it is missing or was altered\n')
    assert captured.out == f'Snapshot: {bb.hash_short(orphan, 12)}... of 1 file (+1 -0), not anchored\n'


def test_what_changed_since_the_snapshot_is_listed_in_order_of_path(mock_bb_dir, tmp_path, capsys):
    _add(tmp_path)
    assert bb.snapshot_save() is not None
    base = bb.storage_get_bb_directory()
    touched = sorted(p for p in base.rglob('*') if p.is_file() and p.name in {'function.py', 'mapping.json', 'lineage.json'})
    assert len(touched) >= 3
    for path in touched:
        path.write_text(path.read_text(encoding='utf-8') + '\n', encoding='utf-8')
    capsys.readouterr()

    bb.snapshot_report()

    out = capsys.readouterr().out.splitlines()
    assert out[1] == f'Since then: 0 added, {len(touched)} changed, 0 removed'
    assert out[2:] == [f'  changed: {p.relative_to(base).as_posix()}' for p in touched]
