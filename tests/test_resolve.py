"""bb resolve: an exact name resolves to its one current version; forks point to bb search name."""
import json

from tests.test_import_by_name import Pool, hash_of

GREET = 'def greet(name):\n    """Greet someone."""\n    print("hello " + name)\n'
GREET_HI = GREET.replace('hello', 'hi')


def test_resolve_prints_the_id_of_the_current_version_of_an_exact_name(tmp_path):
    pool = Pool(tmp_path)
    func = hash_of(pool.add('greet', GREET))
    result = pool.bb('resolve', 'greet')
    assert result.returncode == 0
    assert result.stdout.strip() == func
    # json shape
    result = pool.bb('resolve', 'greet@eng', '--json')
    assert json.loads(result.stdout) == {'name': 'greet', 'lang': 'eng', 'id': func}


def test_resolve_follows_an_edit_to_the_latest(tmp_path):
    pool = Pool(tmp_path)
    pool.add('greet', GREET)
    latest = hash_of(pool.edit('greet', GREET_HI))
    result = pool.bb('resolve', 'greet')
    assert result.stdout.strip() == latest


def test_resolve_a_hash_prefix_gives_the_whole_id(tmp_path):
    pool = Pool(tmp_path)
    func = hash_of(pool.add('greet', GREET))
    result = pool.bb('resolve', func[:16])  # 0xsha256x + hex prefix
    assert result.returncode == 0
    assert result.stdout.strip() == func


def test_resolve_on_a_fork_refuses_and_points_to_search_name(tmp_path):
    pool = Pool(tmp_path)
    pool.add('greet', GREET)
    pool.add('greet', GREET_HI)  # add semantics: a second current version of the name
    result = pool.bb('resolve', 'greet')
    assert result.returncode == 1
    assert 'bb search name greet' in result.stderr
    assert result.stderr.count('0xsha256x') == 2  # both heads listed


def test_resolve_an_unknown_name_says_search_name(tmp_path):
    pool = Pool(tmp_path)
    result = pool.bb('resolve', 'nope')
    assert result.returncode == 1
    assert 'bb search name' in result.stderr
