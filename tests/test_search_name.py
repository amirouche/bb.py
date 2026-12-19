"""bb search name: the current names of one language that start with a prefix."""
import json

from tests.test_import_by_name import Pool, hash_of

FUNCTIONS = (
    ('request_fetch', 'eng', 1), ('request_parse', 'eng', 2), ('request_fetch_all', 'eng', 3), ('response_make', 'eng', 4),
    ('requete_recuperer', 'fra', 1), ('requete_analyser', 'fra', 2), ('reponse_faire', 'fra', 5),
)


def make_pool(tmp_path):
    pool = Pool(tmp_path)
    hashes = {}
    for name, lang, number in FUNCTIONS:
        source = tmp_path / f'{name}.py'
        source.write_text(f'def {name}(x):\n    """Doc."""\n    return x + {number}\n')
        added = pool.bb('add', f'{source}@{lang}')
        assert added.returncode == 0, added.stderr
        hashes[name] = hash_of(added)
    return pool, hashes


def test_prefix_lists_current_names_of_the_language_sorted(tmp_path):
    pool, hashes = make_pool(tmp_path)
    done = pool.bb('search', 'name', 'request@eng')
    assert done.returncode == 0 and done.stderr == '', done.stderr
    assert [line.split() for line in done.stdout.splitlines()] == [
        ['request_fetch', hashes['request_fetch']], ['request_fetch_all', hashes['request_fetch_all']],
        ['request_parse', hashes['request_parse']]]
    french = pool.bb('search', 'name', 'requete@fra').stdout
    assert [line.split()[0] for line in french.splitlines()] == ['requete_analyser', 'requete_recuperer']


def test_a_full_name_lists_the_longer_names_and_nothing_crosses_languages(tmp_path):
    pool, _ = make_pool(tmp_path)
    assert [line.split()[0] for line in pool.bb('search', 'name', 'request_fetch@eng').stdout.splitlines()] == [
        'request_fetch', 'request_fetch_all']
    empty = pool.bb('search', 'name', 'request@fra')
    assert empty.returncode == 1 and "No current name starts with 'request' in fra" in empty.stderr


def test_without_a_language_your_first_one_is_used(tmp_path):
    pool, _ = make_pool(tmp_path)
    refused = pool.bb('search', 'name', 'requete')
    assert refused.returncode == 1 and 'bb whoami language' in refused.stderr
    pool.bb('whoami', 'language', 'fra', 'eng')
    assert [line.split()[0] for line in pool.bb('search', 'name', 'requete').stdout.splitlines()] == [
        'requete_analyser', 'requete_recuperer']
    bad = pool.bb('search', 'name', 'requete@fr')
    assert bad.returncode == 1 and '3 letters' in bad.stderr


def test_json_output_and_a_missing_prefix(tmp_path):
    pool, hashes = make_pool(tmp_path)
    [row] = json.loads(pool.bb('search', 'name', 'response@eng', '--json').stdout)
    assert row == {'name': 'response_make', 'lang': 'eng', 'hash': hashes['response_make']}
    assert json.loads(pool.bb('search', 'name', 'zzz@eng', '--json').stdout) == []
    refused = pool.bb('search', 'name')
    assert refused.returncode == 1
