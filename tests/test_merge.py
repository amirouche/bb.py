"""Two people who work apart and merge their pools with git get no conflict (issue #109)."""
import json
import shutil
import subprocess
import sys

from tests.test_anchor import STAND_IN
from tests.test_import_by_name import BB, Pool

DOUBLE = 'def double(n):\n    """Twice n."""\n    return 2 * n\n'


def person(tmp_path, name, key=False, **env):
    """A pool of its own, with its author and, when key, its signing key."""
    (tmp_path / name).mkdir()
    pool = Pool(tmp_path / name)
    pool.env.update(env)
    assert pool.bb('whoami', 'name', name).returncode == 0
    assert pool.bb('whoami', 'email', f'{name}@example.org').returncode == 0
    if key:
        path = tmp_path / name / 'key'
        subprocess.run(['ssh-keygen', '-q', '-t', 'ed25519', '-N', '', '-f', str(path)], check=True)
        assert pool.bb('whoami', 'signing-key', str(path)).returncode == 0
    return pool


def merge(tmp_path, one, two):
    """
    Merge what two pools hold with git, from a common empty commit.

    Fails on a conflict. Returns a pool on the merged directory, with the
    private state of the first.
    """
    repository = tmp_path / 'merged'
    repository.mkdir()

    def git(*args):
        result = subprocess.run(['git', '-C', str(repository), '-c', 'user.name=t', '-c', 'user.email=t@example.org',
                                 '-c', 'commit.gpgsign=false', '-c', 'core.autocrlf=false', *args],
                                capture_output=True, text=True)
        assert result.returncode == 0, result.stdout + result.stderr

    git('init', '-q', '-b', 'main')
    git('commit', '-q', '--allow-empty', '-m', 'empty')
    for branch, pool in (('one', one), ('two', two)):
        git('checkout', '-q', '-b', branch, 'main')
        shutil.copytree(pool.tmp / 'bb', repository, dirs_exist_ok=True)
        git('add', '-A')
        git('commit', '-q', '-m', branch)
    git('merge', '-q', '--no-edit', 'one')
    merged = Pool(one.tmp)
    merged.env = {**one.env, 'BB_DIRECTORY': str(repository)}
    return merged


def validate(pool):
    result = pool.bb('validate')
    assert result.returncode == 0, result.stdout + result.stderr


def test_two_people_publishing_their_key_merge(tmp_path):
    pools = [person(tmp_path, name, key=True) for name in ('alice', 'bob')]
    for pool in pools:
        assert pool.add('double', DOUBLE.replace('double', f'double_{pool.tmp.name}')
                        .replace('2 * n', f'{len(pool.tmp.name)} * n')).returncode == 0
        assert pool.bb('trust', 'publish').returncode == 0
    merged = merge(tmp_path, *pools)
    validate(merged)
    imported = subprocess.run([sys.executable, str(BB), 'trust', 'import'], input='y\ny\n', capture_output=True,
                              text=True, env=merged.env)
    assert 'Trusted: bob@example.org' in imported.stdout


def same_function(tmp_path, **kwargs):
    """Two people who each add the same function, as the same code."""
    pools = [person(tmp_path, name, **kwargs) for name in ('alice', 'bob')]
    for pool in pools:
        result = pool.add('double', DOUBLE)
        assert result.returncode == 0, result.stderr
    return pools


def test_two_people_adding_the_same_function_merge(tmp_path):
    merged = merge(tmp_path, *same_function(tmp_path))
    validate(merged)
    out = merged.bb('history', 'double@eng').stdout
    assert 'alice@example.org' in out and 'bob@example.org' in out


def functions_without_a_step(pool):
    root = pool.tmp / 'bb' / 'pool'
    functions = {path.parent.parent.name + path.parent.name for path in root.glob('functions/*/*/object.json')}
    stepped = {json.loads(path.read_text(encoding='utf-8'))['function'] for path in root.glob('lineage/*/*.json')}
    return functions - stepped


def test_every_function_saved_has_a_step_saying_who_and_when(tmp_path):
    """The object names no author: a step does, however the function was saved"""
    pool = person(tmp_path, 'alice')
    assert pool.add('double', DOUBLE).returncode == 0
    saved = pool.edit('quadruple', 'import bb\ndouble = bb.resolve("double")\n\n\ndef quadruple(n):\n'
                      '    """Four times n."""\n    return double(double(n))\n')
    assert saved.returncode == 0, saved.stderr
    assert pool.edit('double', 'def double(n):\n    """Twice n."""\n    return n + n\n').returncode == 0
    updated = pool.bb('update', 'quadruple@eng', '--comment=catch up')
    assert updated.returncode == 0, updated.stderr
    assert len(list((pool.tmp / 'bb' / 'pool').glob('functions/*/*/object.json'))) == 4
    assert functions_without_a_step(pool) == set()


def test_one_mapping_written_from_two_orders_merges(tmp_path):
    """A mapping is named by its content: its bytes must not depend on the order of the source"""
    pools = [person(tmp_path, name) for name in ('alice', 'bob')]
    bindings = ['one = bb.resolve("one")', 'two = bb.resolve("two")']
    for pool, ordered in zip(pools, (bindings, bindings[::-1])):
        assert pool.add('one', 'def one():\n    return 1\n').returncode == 0
        assert pool.add('two', 'def two():\n    return 2\n').returncode == 0
        result = pool.add('both', 'import bb\n' + '\n'.join(ordered) + '\n\n\ndef both():\n'
                          '    return one() + two()\n')
        assert result.returncode == 0, result.stderr
    validate(merge(tmp_path, *pools))


# The real client puts a nonce of its own in each proof: so does this stand-in, so that two stamps differ
NONCE_STAND_IN = (STAND_IN
                  .replace("proof(path, PENDING)", "proof(path, b'\\xf0\\x10' + os.urandom(16) + PENDING)")
                  .replace("digest = f.read()[len(HEADER):len(HEADER) + 32]", "old = f.read()")
                  .replace("f.write(HEADER + digest + ", "f.write(old[:-len(PENDING)] + "))


def test_two_people_anchoring_the_same_files_merge(tmp_path):
    stand_in = tmp_path / 'ots.py'
    stand_in.write_text(NONCE_STAND_IN)
    pools = same_function(tmp_path, BB_OTS=f'{sys.executable} {stand_in}')
    for pool in pools:
        for step in ('stamp', 'upgrade'):
            result = pool.bb('anchor', step)
            assert result.returncode == 0, result.stderr
    merged = merge(tmp_path, *pools)
    validate(merged)
    status = merged.bb('anchor', 'status')
    assert status.returncode == 0, status.stdout + status.stderr
    assert 'Pending: 0' in status.stdout


def test_two_people_signing_the_same_records_merge(tmp_path):
    pools = same_function(tmp_path, key=True)
    for pool in pools:
        assert pool.bb('glossary', 'new', 'double@eng', 'twice a number').returncode == 0
    merged = merge(tmp_path, *pools)
    validate(merged)
    # Both signatures are there, the one trusted (alice reads: her own) first
    shown = merged.bb('show', 'double@eng').stdout
    [mapping] = [line for line in shown.splitlines() if line.startswith('# bb: mapping')]
    assert 'signed: trusted (alice@example.org), untrusted' in mapping
    [sense] = [line for line in merged.bb('history', 'double@eng').stdout.split('\n\n') if line.startswith('Mapping:')]
    assert sense.index('Signed: trusted') < sense.index('Signed: untrusted')


def test_a_junk_signature_is_reported_and_hides_none(tmp_path):
    pool = person(tmp_path, 'alice', key=True)
    assert pool.add('double', DOUBLE).returncode == 0
    for record in ('mappings/*/*/eng/*.json', 'lineage/*/*.json'):
        [path] = (pool.tmp / 'bb' / 'pool').glob(record)
        (path.parent / f"{path.name}.{'0' * 16}.sig").write_text('junk\n', encoding='utf-8')
    for line in pool.bb('show', 'double@eng').stdout.splitlines():
        if line.startswith('# bb:'):
            assert 'signed: trusted (alice@example.org), INVALID' in line
