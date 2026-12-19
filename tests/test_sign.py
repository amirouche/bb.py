"""bb sign: signing a record that was saved unsigned."""
import json
import subprocess

import bb

from tests.test_hash_prefix import ECHO_CODE, saved
from tests.test_import_by_name import Pool
from tests.test_internals import needs_ssh_keygen


def steps(tmp_path):
    """Every lineage step file of the pool, {id: record}."""
    return {bb.hash_from_path(p.parts[-3], p.parts[-2], p.stem): json.loads(p.read_text(encoding='utf-8'))
            for p in (tmp_path / 'bb' / 'pool' / 'lineage').glob('*/*/*.json')}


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
