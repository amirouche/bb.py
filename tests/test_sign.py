"""bb sign: signing a record that was saved unsigned."""
import json
import subprocess
import sys

import bb

from tests.test_anchor import STAND_IN
from tests.test_hash_prefix import ECHO_CODE, saved
from tests.test_import_by_name import Pool
from tests.test_internals import needs_ssh_keygen


def steps(tmp_path):
    """Every lineage step, with routing fields derived from its mapping."""
    root = tmp_path / 'bb' / 'sha256'
    mappings = {}
    for path in root.glob('*/*/*/*/*/mapping.json'):
        func_hash, lang, mapping_hash = bb.storage_mapping_identity(path)
        mappings[mapping_hash] = (func_hash, lang, json.loads(path.read_text(encoding='utf-8')))
    records = {}
    for path in root.glob('*/*/lineage.json'):
        record = json.loads(path.read_text(encoding='utf-8'))
        context = mappings.get(record.get('mapping'))
        if context is not None:
            func_hash, lang, mapping = context
            record.update(function=func_hash, lang=lang,
                          name=mapping.get('name_mapping', {}).get('_bb_v_0', ''))
        records[bb.storage_id_from_path(path)] = record
    return records


def record_path(tmp_path, record_id, marker):
    return tmp_path / 'bb' / bb.hash_path(record_id) / marker


def worklog_link_path(tmp_path, worklog_id, message_hash, lang):
    link = {'worklog': worklog_id, 'message': message_hash, 'language': lang}
    return record_path(tmp_path, bb.record_hash('worklog_message', link), 'worklog_message.json')


def worklog_message_path(tmp_path, worklog_path):
    data = json.loads(worklog_path.read_text(encoding='utf-8'))
    return record_path(tmp_path, data['message'], 'message.json')


def make_legacy_worklog(tmp_path, worklog_id, path):
    """Put a schema-1-shaped worklog and its original link at valid flat IDs."""
    data = json.loads(path.read_text(encoding='utf-8'))
    message_hash = data.pop('message')
    data['schema_version'] = 1
    legacy_id = bb.worklog_compute_id(data)
    legacy_path = record_path(tmp_path, legacy_id, 'worklog.json')
    legacy_path.parent.mkdir(parents=True, exist_ok=True)
    if legacy_path != path:
        path.rename(legacy_path)
    legacy_path.write_text(json.dumps(data), encoding='utf-8')

    old_link = worklog_link_path(tmp_path, worklog_id, message_hash, data['language'])
    new_link = worklog_link_path(tmp_path, legacy_id, message_hash, data['language'])
    link = json.loads(old_link.read_text(encoding='utf-8'))
    link['worklog'] = legacy_id
    new_link.parent.mkdir(parents=True, exist_ok=True)
    new_link.write_text(json.dumps(link), encoding='utf-8')
    if old_link != new_link:
        old_link.unlink()
    return legacy_id, legacy_path, message_hash


def broken_key(tmp_path):
    """A signing key that ssh-keygen cannot use: a .pub file next to nothing."""
    key = tmp_path / 'broken'
    key.write_text('not a key\n', encoding='utf-8')
    (tmp_path / 'broken.pub').write_text('ssh-ed25519 AAAAbroken\n', encoding='utf-8')
    return key


def unsigned_echo(tmp_path, email='a@example.org'):
    """A pool with echo saved while you had an email and no signing key: (pool, function, mapping, step)."""
    pool = Pool(tmp_path)
    assert pool.bb('whoami', 'email', email).returncode == 0
    full_hash, mapping = saved(pool.add('echo', ECHO_CODE))
    (step,) = steps(tmp_path)
    return pool, full_hash, mapping, step


def test_sign_needs_a_key_and_an_email(tmp_path):
    pool, _, mapping, _ = unsigned_echo(tmp_path)
    res = pool.bb('sign', mapping)
    assert res.returncode == 1
    assert 'set a signing key and an email first' in res.stderr


def test_a_failed_signature_writes_nothing(tmp_path):
    pool, _, mapping, step = unsigned_echo(tmp_path)
    assert pool.bb('whoami', 'signing-key', str(broken_key(tmp_path))).returncode == 0
    before = sorted(p for p in (tmp_path / 'bb').rglob('*') if p.is_file())

    for written in (mapping, step):
        res = pool.bb('sign', written)
        assert res.returncode == 1, res.stdout
        assert 'could not sign' in res.stderr
    assert sorted(p for p in (tmp_path / 'bb').rglob('*') if p.is_file()) == before


def test_a_step_by_someone_else_is_not_signed(tmp_path):
    pool, _, _, step = unsigned_echo(tmp_path, 'a@example.org')
    assert pool.bb('whoami', 'email', 'b@example.org').returncode == 0
    assert pool.bb('whoami', 'signing-key', str(broken_key(tmp_path))).returncode == 0

    res = pool.bb('sign', step)
    assert res.returncode == 1
    assert 'not by b@example.org' in res.stderr
    assert list(steps(tmp_path)) == [step]


def test_a_function_and_a_review_are_not_signed(tmp_path):
    pool, full_hash, _, _ = unsigned_echo(tmp_path)
    assert pool.bb('whoami', 'signing-key', str(broken_key(tmp_path))).returncode == 0

    res = pool.bb('sign', full_hash)
    assert res.returncode == 1
    assert 'a function names no author' in res.stderr


def test_sign_is_in_the_help(tmp_path):
    res = Pool(tmp_path).bb('sign', '--help')
    assert res.returncode == 0
    assert 'bb sign HASH' in res.stdout


@needs_ssh_keygen
def test_sign_adds_the_missing_signatures(tmp_path):
    pool, full_hash, mapping, step = unsigned_echo(tmp_path)
    key = tmp_path / 'key'
    subprocess.run(['ssh-keygen', '-q', '-t', 'ed25519', '-N', '', '-f', str(key)], check=True)
    assert pool.bb('whoami', 'signing-key', str(key)).returncode == 0
    assert 'Signed:' not in pool.bb('history', mapping).stdout

    # A mapping gets a signature next to its file; signing again is a no-op
    res = pool.bb('sign', mapping)
    assert res.returncode == 0, res.stderr
    assert 'Signed: by your key' in res.stdout
    assert 'Signed: trusted' in pool.bb('history', mapping).stdout
    assert 'already signed' in pool.bb('sign', mapping).stdout

    # A step gets a signed step after it: same function, same mapping, the function hash unchanged
    res = pool.bb('sign', step)
    assert res.returncode == 0, res.stderr
    (new,) = set(steps(tmp_path)) - {step}
    record = steps(tmp_path)[new]
    assert (record['from'], record['relation'], record['function'], record['mapping']) == (step, 'sign', full_hash, mapping)
    assert 'Signed: trusted' in pool.bb('history', new).stdout
    assert pool.bb('show', 'echo@eng').returncode == 0
    # It is no longer current to sign the first step
    assert pool.bb('sign', step).returncode == 1


def unsigned_worklog(tmp_path, email='a@example.org'):
    """A worklog saved while you had an email and no signing key: (pool, id, worklog.json path)."""
    pool = Pool(tmp_path)
    assert pool.bb('whoami', 'email', email).returncode == 0
    assert pool.bb('worklog', 'new', '--message=a note').returncode == 0
    (path,) = (tmp_path / 'bb' / 'sha256').glob('*/*/worklog.json')
    return pool, bb.storage_id_from_path(path), path


def with_key(pool, tmp_path):
    """Give the pool's user a working signing key."""
    key = tmp_path / 'key'
    subprocess.run(['ssh-keygen', '-q', '-t', 'ed25519', '-N', '', '-f', str(key)], check=True)
    assert pool.bb('whoami', 'signing-key', str(key)).returncode == 0


def worklog_files(tmp_path):
    """Every file in the flat record namespace, {path: bytes}."""
    return {p: p.read_bytes() for p in (tmp_path / 'bb' / 'sha256').rglob('*') if p.is_file()}


@needs_ssh_keygen
def test_sign_a_worklog_and_its_original_message(tmp_path):
    pool, worklog_id, path = unsigned_worklog(tmp_path)
    before = json.loads(path.read_text(encoding='utf-8'))
    assert pool.bb('worklog', 'translate', worklog_id, 'fra', '--message=une note').returncode == 0
    with_key(pool, tmp_path)
    assert 'igned:' not in pool.bb('worklog', 'show', worklog_id).stdout

    res = pool.bb('sign')
    assert res.returncode == 0, res.stderr
    assert res.stderr == ''
    after = json.loads(path.read_text(encoding='utf-8'))
    assert after.pop('public_key').startswith('ssh-ed25519 ')
    assert after == before
    shown = pool.bb('worklog', 'show', f'{worklog_id}@eng').stdout
    assert 'Signed: trusted' in shown and 'Message signed: trusted' in shown
    assert 'Message signed:' not in pool.bb('worklog', 'show', f'{worklog_id}@fra').stdout

    # Signing again changes nothing
    files = worklog_files(tmp_path)
    res = pool.bb('sign')
    assert res.returncode == 0 and 'Worklogs signed: 0' in res.stdout
    assert worklog_files(tmp_path) == files


def test_a_worklog_whose_signature_fails_is_unchanged(tmp_path):
    pool, worklog_id, _ = unsigned_worklog(tmp_path)
    assert pool.bb('whoami', 'signing-key', str(broken_key(tmp_path))).returncode == 0
    files = worklog_files(tmp_path)
    res = pool.bb('sign')
    assert res.returncode == 1
    assert 'could not sign' in res.stderr
    assert worklog_files(tmp_path) == files


def test_a_worklog_by_someone_else_is_not_signed(tmp_path):
    pool, worklog_id, _ = unsigned_worklog(tmp_path)
    assert pool.bb('whoami', 'email', 'b@example.org').returncode == 0
    assert pool.bb('whoami', 'signing-key', str(broken_key(tmp_path))).returncode == 0
    files = worklog_files(tmp_path)
    res = pool.bb('sign')
    assert res.returncode == 0
    assert 'Worklogs signed: 0 (1 unsigned not by b@example.org, left alone)' in res.stdout
    assert worklog_files(tmp_path) == files


@needs_ssh_keygen
def test_signing_an_old_worklog_names_its_original_message(tmp_path):
    pool, worklog_id, path = unsigned_worklog(tmp_path)
    worklog_id, path, message_hash = make_legacy_worklog(tmp_path, worklog_id, path)
    with_key(pool, tmp_path)

    # Two messages in its language: nothing says which is the original
    second = bb.worklog_compute_message_hash('eng', 'another')
    other = record_path(tmp_path, second, 'message.json')
    other.parent.mkdir(parents=True, exist_ok=True)
    other.write_text(json.dumps({'language': 'eng', 'message': 'another'}), encoding='utf-8')
    other_link = worklog_link_path(tmp_path, worklog_id, second, 'eng')
    other_link.parent.mkdir(parents=True, exist_ok=True)
    other_link.write_text(json.dumps({'worklog': worklog_id, 'message': second, 'language': 'eng'}),
                          encoding='utf-8')
    files = worklog_files(tmp_path)
    res = pool.bb('sign')
    assert res.returncode == 1 and 'does not say which message' in res.stderr
    assert worklog_files(tmp_path) == files

    other.unlink()
    other_link.unlink()
    res = pool.bb('sign')
    assert res.returncode == 0, res.stderr
    signed = json.loads(path.read_text(encoding='utf-8'))
    assert signed['message'] == message_hash and 'schema_version' not in signed
    assert 'Signed: trusted' in pool.bb('worklog', 'show', worklog_id).stdout


@needs_ssh_keygen
def test_a_worklog_with_an_altered_message_is_not_signed(tmp_path):
    pool, worklog_id, path = unsigned_worklog(tmp_path)
    with_key(pool, tmp_path)
    message = worklog_message_path(tmp_path, path)
    message.write_text(json.dumps({'language': 'eng', 'message': 'forged'}), encoding='utf-8')
    files = worklog_files(tmp_path)
    res = pool.bb('sign')
    assert res.returncode == 1 and 'missing or altered' in res.stderr
    assert worklog_files(tmp_path) == files


@needs_ssh_keygen
def test_signing_an_anchored_worklog_warns_that_its_proof_no_longer_matches(tmp_path):
    pool, worklog_id, path = unsigned_worklog(tmp_path)
    with_key(pool, tmp_path)
    script = tmp_path / 'ots_stand_in.py'
    script.write_text(STAND_IN, encoding='utf-8')
    pool.env['BB_OTS'] = f'{sys.executable} {script}'
    res = pool.bb('anchor', 'stamp')
    assert res.returncode == 0, res.stderr
    assert bb.anchor_state(path)[0] == 'pending'

    res = pool.bb('sign')
    assert res.returncode == 0, res.stderr
    assert 'its proof is now of other content' in res.stderr
    assert bb.anchor_state(path)[0] == 'stale'
    assert 'Signed: trusted' in pool.bb('worklog', 'show', worklog_id).stdout


@needs_ssh_keygen
def test_sign_signs_every_worklog_of_yours(tmp_path):
    pool, _, theirs = unsigned_worklog(tmp_path, 'b@example.org')
    before = theirs.read_bytes()
    assert pool.bb('whoami', 'email', 'a@example.org').returncode == 0
    for note in ('one', 'two', 'three'):
        assert pool.bb('worklog', 'new', f'--message={note}').returncode == 0
    with_key(pool, tmp_path)
    mine = [p for p in (tmp_path / 'bb' / 'sha256').glob('*/*/worklog.json') if p != theirs]

    # One that cannot be signed does not stop the others, and is an error
    message = worklog_message_path(tmp_path, mine[0])
    original = message.read_bytes()
    message.write_text(json.dumps({'language': 'eng', 'message': 'forged'}), encoding='utf-8')
    res = pool.bb('sign')
    assert res.returncode == 1
    assert 'Worklogs signed: 2 (1 unsigned' in res.stdout

    message.write_bytes(original)
    res = pool.bb('sign')
    assert res.returncode == 0 and 'Worklogs signed: 1 (1 unsigned' in res.stdout
    for path in mine:
        assert 'Signed: trusted' in pool.bb('worklog', 'show', bb.storage_id_from_path(path)).stdout
    assert theirs.read_bytes() == before
