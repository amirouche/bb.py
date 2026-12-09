"""bb anchor: what each form prints, in which order, and what it hands the client."""
import ast
import sys

import pytest

import bb
from tests.test_anchor import HEADER, STAND_IN, _add, _put, bitcoin  # noqa: F401

SUCCESS = 'Success! Bitcoin block 870000 attests existence as of 2026-11-23 UTC'


@pytest.fixture
def client(tmp_path, monkeypatch):
    """A stand-in client that logs each call (one list of arguments per line) and never touches the network."""
    log = tmp_path / 'client.log'
    script = tmp_path / 'ots_logging.py'
    script.write_text("import os, sys\nopen(os.environ['STAND_LOG'], 'a').write(repr(sys.argv[1:]) + '\\n')\n" + STAND_IN,
                      encoding='utf-8')
    monkeypatch.setenv('BB_OTS', f'{sys.executable} {script}')
    monkeypatch.setenv('STAND_LOG', str(log))

    def calls():
        return [ast.literal_eval(line) for line in log.read_text(encoding='utf-8').splitlines()] if log.exists() else []
    return calls


def listing():
    """The files bb anchor covers, in its order, as it names them: the records, then the snapshots."""
    base = bb.storage_get_bb_directory()
    paths = bb.anchor_list_files() + [bb.snapshot_path(i) for i in sorted(bb.snapshot_scan()[0])]
    return paths, [str(path.relative_to(base)) for path in paths]


def snapshot_line(tail):
    [snapshot] = bb.snapshot_scan()[0]
    return f'Snapshot: {bb.hash_short(snapshot, 12)}... of 4 files (+4 -0), {tail}\n'


def anchored_pool(tmp_path, capsys, client, upgrade=False):
    _add(tmp_path)
    bb.command_anchor()
    if upgrade:
        bb.command_anchor(upgrade=True)
    capsys.readouterr()


def test_stamping_says_how_many_files_it_anchored_and_the_snapshot(mock_bb_dir, tmp_path, client, capsys):
    _add(tmp_path)
    capsys.readouterr()

    bb.command_anchor()

    captured = capsys.readouterr()
    assert captured.out == ('Anchored: 4 files, pending until a Bitcoin block holds them (in a few hours: bb anchor upgrade)\n'
                            + snapshot_line('pending (bb anchor upgrade)'))
    assert captured.err == ''
    _, names = listing()
    assert len(names) == 5
    [stamp] = client()
    assert stamp[0] == 'stamp' and len(stamp) == 6  # the four records and the snapshot, one request


def test_stamping_one_file_says_file_and_it_not_files_and_them(mock_bb_dir, tmp_path, client, capsys):
    anchored_pool(tmp_path, capsys, client, upgrade=True)
    paths, _ = listing()
    for proof in bb.anchor_proofs(paths[0], 'pending') + bb.anchor_proofs(paths[0], 'anchored'):
        proof.unlink()

    bb.command_anchor()

    assert capsys.readouterr().out == (
        'Anchored: 1 file, pending until a Bitcoin block holds it (in a few hours: bb anchor upgrade)\n'
        + snapshot_line('Bitcoin block 870000'))
    assert client()[-1] == ['stamp', str(paths[0])]


def test_stamping_goes_by_batches_in_the_order_of_the_files(mock_bb_dir, tmp_path, client, capsys, monkeypatch):
    monkeypatch.setattr(bb, 'ANCHOR_BATCH', 2)
    _add(tmp_path)
    capsys.readouterr()

    bb.command_anchor()

    paths, _ = listing()
    assert [call[0] for call in client()] == ['stamp'] * 3
    assert [call[1:] for call in client()] == [[str(p) for p in paths[0:2]], [str(p) for p in paths[2:4]], [str(paths[4])]]


def test_status_counts_each_state_and_says_which_blocks_hold_the_complete_ones(mock_bb_dir, tmp_path, client, capsys):
    anchored_pool(tmp_path, capsys, client)
    bb.command_anchor(status=True)
    assert capsys.readouterr().out == (
        'Complete: 0\nPending: 4\nNot anchored: 0\n' + snapshot_line('pending (bb anchor upgrade)'))

    records = bb.anchor_list_files()
    digest = __import__('hashlib')
    for path, height in zip(records, (b'\x05', b'\x07', b'\x07', b'\x05'), strict=True):
        _put(path, 'anchored', HEADER + digest.sha256(path.read_bytes()).digest() + bitcoin(height))
    bb.command_anchor(status=True)
    assert capsys.readouterr().out.splitlines()[:3] == ['Complete: 4 (Bitcoin blocks 5 to 7)', 'Pending: 0', 'Not anchored: 0']

    _put(records[1], 'anchored', HEADER + digest.sha256(records[1].read_bytes()).digest() + bitcoin(b'\x05'))
    _put(records[2], 'anchored', HEADER + digest.sha256(records[2].read_bytes()).digest() + bitcoin(b'\x05'))
    bb.command_anchor(status=True)
    assert capsys.readouterr().out.splitlines()[:3] == ['Complete: 4 (Bitcoin block 5)', 'Pending: 0', 'Not anchored: 0']


def test_status_of_one_function_says_nothing_of_snapshots(mock_bb_dir, tmp_path, client, capsys):
    anchored_pool(tmp_path, capsys, client)

    bb.command_anchor('one@eng', status=True)

    assert capsys.readouterr().out == 'Complete: 0\nPending: 4\nNot anchored: 0\n'


def test_a_pool_nothing_is_stamped_in_says_so_for_each_state(mock_bb_dir, tmp_path, client, capsys):
    _add(tmp_path)
    capsys.readouterr()

    bb.command_anchor(status=True)

    assert capsys.readouterr().out == 'Complete: 0\nPending: 0\nNot anchored: 4\nSnapshot: none (bb anchor stamp takes one)\n'
    bb.command_anchor()
    assert 'Nothing to anchor.' not in capsys.readouterr().out
    bb.command_anchor()
    assert capsys.readouterr().out == 'Nothing to anchor.\n' + snapshot_line('pending (bb anchor upgrade)')


def test_verify_names_each_file_in_order_and_what_the_client_said_of_it(mock_bb_dir, tmp_path, client, capsys):
    anchored_pool(tmp_path, capsys, client)
    bb.command_anchor(verify=True)
    paths, names = listing()
    assert capsys.readouterr().out == ''.join(f'{name}: pending\n' for name in names)

    bb.command_anchor(upgrade=True)
    capsys.readouterr()
    bb.command_anchor(verify=True)

    assert capsys.readouterr().out == ''.join(f'{name}: Bitcoin block 870000: {SUCCESS}\n' for name in names)
    verified = [call for call in client() if call[0] == 'verify']
    assert verified == [['verify', '-f', str(path), str(bb.anchor_proof_path(path))] for path in paths]


def test_verify_says_how_many_files_have_no_proof_and_stays_silent_when_all_have(mock_bb_dir, tmp_path, client, capsys):
    _add(tmp_path)
    capsys.readouterr()

    bb.command_anchor(verify=True)

    assert capsys.readouterr().out == 'Not anchored: 4\n'
    bb.command_anchor()
    capsys.readouterr()
    bb.command_anchor(verify=True)
    assert 'Not anchored' not in capsys.readouterr().out


def test_verify_with_no_answer_says_so_and_fails_when_the_client_does(mock_bb_dir, tmp_path, monkeypatch, capsys):
    script = tmp_path / 'quiet.py'
    script.write_text(STAND_IN.replace('print("Success! Bitcoin block 870000 attests existence as of 2026-11-23 UTC", file=sys.stderr)',
                                       'sys.exit(3)'), encoding='utf-8')
    monkeypatch.setenv('BB_OTS', f'{sys.executable} {script}')
    anchored_pool(tmp_path, capsys, lambda: None, upgrade=True)
    _, names = listing()

    with pytest.raises(SystemExit) as failure:
        bb.command_anchor(verify=True)

    assert failure.value.code == 1
    assert capsys.readouterr().out == ''.join(f'{name}: Bitcoin block 870000: no answer\n' for name in names)


def test_upgrade_says_how_many_it_completed_and_how_many_wait(mock_bb_dir, tmp_path, client, capsys):
    anchored_pool(tmp_path, capsys, client)

    bb.command_anchor(upgrade=True)

    assert capsys.readouterr().out == 'Completed: 4\nStill pending: 0\n' + snapshot_line('Bitcoin block 870000')
    bb.command_anchor(upgrade=True)
    assert capsys.readouterr().out == 'Completed: 0\nStill pending: 0\n' + snapshot_line('Bitcoin block 870000')


def test_upgrading_one_function_counts_its_records_and_says_nothing_of_snapshots(mock_bb_dir, tmp_path, client, capsys):
    anchored_pool(tmp_path, capsys, client)

    bb.command_anchor('one@eng', upgrade=True)

    assert capsys.readouterr().out == 'Completed: 4\nStill pending: 0\n'
    [upgrade] = [call for call in client() if call[0] == 'upgrade']
    assert len(upgrade) == 5


def test_a_proof_the_calendars_have_not_completed_stays_pending_and_is_counted(mock_bb_dir, tmp_path, monkeypatch, capsys):
    script = tmp_path / 'slow.py'
    script.write_text(STAND_IN.replace("    for path in paths:\n        with open(path, 'rb') as f:\n            digest",
                                       "    sys.exit(0)\n    for path in paths:\n        with open(path, 'rb') as f:\n            digest"),
                      encoding='utf-8')
    monkeypatch.setenv('BB_OTS', f'{sys.executable} {script}')
    anchored_pool(tmp_path, capsys, lambda: None)

    bb.command_anchor('one@eng', upgrade=True)

    assert capsys.readouterr().out == 'Completed: 0\nStill pending: 4\n'


def test_upgrade_goes_by_batches_each_given_copies_in_order(mock_bb_dir, tmp_path, client, capsys, monkeypatch):
    anchored_pool(tmp_path, capsys, client)
    monkeypatch.setattr(bb, 'ANCHOR_BATCH', 2)

    bb.command_anchor(upgrade=True)

    upgrades = [call for call in client() if call[0] == 'upgrade']
    assert [len(call) - 1 for call in upgrades] == [2, 2, 1]
    assert all(arg.endswith(f'{index}.ots') for call in upgrades for index, arg in enumerate(call[1:]))


def test_a_changed_file_is_named_with_why_and_a_proof_nobody_can_read_too(mock_bb_dir, tmp_path, client, capsys):
    anchored_pool(tmp_path, capsys, client)
    paths, names = listing()
    paths[0].write_text(paths[0].read_text(encoding='utf-8') + ' ', encoding='utf-8')
    for proof in bb.anchor_proofs(paths[3], 'pending'):
        proof.write_bytes(b'garbage')
    capsys.readouterr()

    for mode in ({'status': True}, {'verify': True}, {'upgrade': True}, {}):
        with pytest.raises(SystemExit) as failure:
            bb.command_anchor(**mode)
        assert failure.value.code == 1
        assert capsys.readouterr().err == (
            f'Error: {names[0]}: the proof is for other content: the file changed since it was anchored\n'
            f'Error: {names[3]}: the proof cannot be read\n')


def test_upgrading_does_not_hand_the_client_what_is_broken_or_complete(mock_bb_dir, tmp_path, client, capsys):
    anchored_pool(tmp_path, capsys, client)
    paths, names = listing()
    paths[0].write_text(paths[0].read_text(encoding='utf-8') + ' ', encoding='utf-8')
    capsys.readouterr()

    with pytest.raises(SystemExit):
        bb.command_anchor(upgrade=True)

    assert capsys.readouterr().out.startswith('Completed: 3\nStill pending: 0\n')
    [upgrade] = [call for call in client() if call[0] == 'upgrade']
    assert len(upgrade) == 1 + 4  # three records and the snapshot


def test_when_the_client_fails_to_stamp_the_files_not_anchored_are_counted_and_the_snapshot_is_one(mock_bb_dir, tmp_path, monkeypatch, capsys):
    script = tmp_path / 'failing.py'
    script.write_text("import sys\nsys.exit('no calendar answered')\n", encoding='utf-8')
    monkeypatch.setenv('BB_OTS', f'{sys.executable} {script}')
    _add(tmp_path)
    capsys.readouterr()

    with pytest.raises(SystemExit) as failure:
        bb.command_anchor()

    captured = capsys.readouterr()
    assert failure.value.code == 1
    assert captured.out == snapshot_line('not anchored')
    assert captured.err == 'ots: no calendar answered\nError: the OpenTimestamps client failed; 5 file(s) not anchored.\n'


def test_what_the_calendars_completed_and_what_they_did_not_are_counted_apart(mock_bb_dir, tmp_path, monkeypatch, capsys):
    script = tmp_path / 'some.py'
    script.write_text(STAND_IN.replace("    for path in paths:\n        with open(path, 'rb') as f:\n            digest",
                                       "    for path in [p for p in paths if p.endswith('0.ots')]:\n        with open(path, 'rb') as f:\n            digest"),
                      encoding='utf-8')
    monkeypatch.setenv('BB_OTS', f'{sys.executable} {script}')
    anchored_pool(tmp_path, capsys, lambda: None)

    bb.command_anchor('one@eng', upgrade=True)

    assert capsys.readouterr().out == 'Completed: 1\nStill pending: 3\n'
