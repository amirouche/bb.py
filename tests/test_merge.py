"""Two people who work apart and merge their pools with git get no conflict (issue #109)."""
import json
import shutil
import subprocess
import sys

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
