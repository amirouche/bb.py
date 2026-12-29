"""bb history: every record at its own date, the dates of content-addressed records being files that merge."""
import json
import shutil
import subprocess
import sys

import bb

from tests.test_anchor import STAND_IN
from tests.test_import_by_name import Pool

DOUBLE = 'def double(n):\n    """Twice n."""\n    return 2 * n\n'


def prepared(tmp_path, name):
    (tmp_path / name).mkdir()
    return Pool(tmp_path / name)


def save(pool):
    assert pool.add('double', DOUBLE).returncode == 0
    assert pool.bb('glossary', 'new', 'double@eng', 'twice a number').returncode == 0
    assert pool.bb('worklog', 'new', '--message=note').returncode == 0


def pool_directory(pool):
    return pool.tmp / 'bb'


def dates(pool):
    return sorted((pool_directory(pool) / 'sha256').glob('*/*/created.json'))


def date_files(pool):
    """Creation claims and any anchor proofs, at their flat-store paths."""
    return [path for date in dates(pool) for path in (date, *bb.anchor_proofs(date))]


def test_every_record_is_listed_with_its_date(tmp_path):
    pool = prepared(tmp_path, 'one')
    save(pool)
    out = pool.bb('history').stdout
    for kind in ('Hash:', 'Mapping:', 'Step:', 'Sense:', 'Worklog:', 'Message:'):
        assert kind in out, kind
    assert 'Date: unknown' not in out
    assert len(dates(pool)) == 3  # the mapping, the sense, the message


def test_saving_again_adds_no_date(tmp_path):
    pool = prepared(tmp_path, 'one')
    save(pool)
    before = dates(pool)
    assert pool.add('double', DOUBLE).returncode == 0
    assert pool.bb('glossary', 'new', 'double@eng', 'twice a number').returncode == 0
    assert dates(pool) == before


def test_an_altered_date_is_ignored(tmp_path):
    pool = prepared(tmp_path, 'one')
    assert pool.add('double', DOUBLE).returncode == 0
    [path] = dates(pool)
    claim = json.loads(path.read_text())
    path.write_text(json.dumps({**claim, 'created': '1970-01-01T00:00:00Z'}))
    out = pool.bb('history').stdout
    assert '1970' not in out and 'Date: unknown' in out


def test_removing_a_function_keeps_the_dates_of_its_mappings(tmp_path):
    pool = prepared(tmp_path, 'one')
    assert pool.add('double', DOUBLE).returncode == 0
    before = dates(pool)
    assert before
    assert pool.bb('remove', 'double@eng', '--message=x').returncode == 0
    assert dates(pool) == before


def test_two_pools_saving_and_anchoring_the_same_records_never_share_a_date_file(tmp_path):
    stand_in = tmp_path / 'ots.py'
    stand_in.write_text(STAND_IN)
    pools = [prepared(tmp_path, name) for name in ('one', 'two')]
    for pool in pools:
        pool.env['BB_OTS'] = f'{sys.executable} {stand_in}'
        save(pool)
        assert pool.bb('anchor', 'stamp').returncode == 0
    # git conflicts on a path both sides add with different content: no date file or proof is such a path
    one, two = [{path.relative_to(pool_directory(pool)) for path in date_files(pool)} for pool in pools]
    assert one and two and not one & two


def test_dates_of_two_pools_merge_with_git(tmp_path):
    pools = [prepared(tmp_path, name) for name in ('one', 'two')]
    for pool in pools:
        save(pool)
    repository = tmp_path / 'repository'
    repository.mkdir()

    def git(*args):
        subprocess.run(['git', '-C', str(repository), '-c', 'user.name=t', '-c', 'user.email=t@example.org',
                        '-c', 'commit.gpgsign=false', *args], check=True, capture_output=True)

    git('init', '-q', '-b', 'main')
    git('commit', '-q', '--allow-empty', '-m', 'empty')
    for branch, pool in zip(('one', 'two'), pools, strict=True):
        git('checkout', '-q', '-b', branch, 'main')
        for path in date_files(pool):
            target = repository / path.relative_to(pool_directory(pool))
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(path, target)
        git('add', '.')
        git('commit', '-q', '-m', branch)
    git('merge', '-q', '--no-edit', 'one')
    assert len(list((repository / 'sha256').glob('*/*/created.json'))) == 6


def test_history_of_an_altered_mapping_says_it_is_invalid(tmp_path):
    """A mapping file naming another function is reported INVALID, not a traceback"""
    pool = Pool(tmp_path)
    assert pool.add('double', 'def double(x):\n    return x * 2\n').returncode == 0
    [path] = (tmp_path / 'bb' / 'sha256').glob('*/*/*/*/*/mapping.json')
    mapping_hash = bb.storage_id_from_path(path)
    data = json.loads(path.read_text(encoding='utf-8'))
    data['function'] = bb.hash_format_id('0' * 64)
    path.write_text(json.dumps(data), encoding='utf-8')

    result = pool.bb('history', mapping_hash)

    assert result.returncode == 0, result.stderr
    assert 'Signed: INVALID' in result.stdout
