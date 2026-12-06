"""bb tree and bb caller: the tree as it is drawn and as JSON, in each language, with what is out of date."""
import json

from tests.test_import_by_name import Pool
from tests.test_refactor_stale import french_tree


def test_the_tree_is_drawn_in_the_language_asked_with_what_is_out_of_date_or_waiting(tmp_path):
    pool = Pool(tmp_path)
    french_tree(pool, tmp_path)

    english = pool.bb('tree', 'main@eng')
    french = pool.bb('tree', 'principal@fra')

    assert english.stdout == 'main — Main.\n└── mid — Mid.  [out of date]\n    └── leaf — Leaf.\n'
    assert french.stdout == ('principal — Fr.\n└── milieu — Fr.  [not yet translated to fra (newer in eng)]\n'
                             '    └── feuille — Fr.\n')
    assert english.stderr == french.stderr == ''


def test_the_tree_as_json_nests_each_dependency_with_its_own_name_and_marks(tmp_path):
    pool = Pool(tmp_path)
    leaf, other, mid1, mid2, main = french_tree(pool, tmp_path)

    tree = json.loads(pool.bb('tree', 'main@eng', '--json').stdout)
    by_hash = json.loads(pool.bb('tree', f'0x{main[:8]}', '--json').stdout)

    assert tree == by_hash
    assert tree == {
        'hash': f'0x{main}', 'name': 'main', 'lang': 'eng', 'description': 'Main.', 'found': True, 'marks': [],
        'dependencies': [{
            'hash': f'0x{mid1}', 'name': 'mid', 'lang': 'eng', 'description': 'Mid.', 'found': True,
            'marks': ['out of date'],
            'dependencies': [{'hash': f'0x{leaf}', 'name': 'leaf', 'lang': 'eng', 'description': 'Leaf.', 'found': True,
                              'marks': [], 'dependencies': []}]}]}
    french = json.loads(pool.bb('tree', 'principal@fra', '--json').stdout)
    assert [french['name'], french['lang'], french['dependencies'][0]['name'],
            french['dependencies'][0]['dependencies'][0]['name']] == ['principal', 'fra', 'milieu', 'feuille']
    assert french['dependencies'][0]['marks'] == ['not yet translated to fra (newer in eng)']


def test_a_function_missing_from_the_pool_is_drawn_as_not_found(tmp_path):
    pool = Pool(tmp_path)
    leaf, other, mid1, mid2, main = french_tree(pool, tmp_path)
    (tmp_path / 'bb' / 'pool' / 'functions' / leaf[:2] / leaf[2:] / 'object.json').unlink()

    tree = json.loads(pool.bb('tree', 'main@eng', '--json').stdout)

    gone = tree['dependencies'][0]['dependencies'][0]
    assert gone == {'hash': f'0x{leaf}', 'name': None, 'description': '', 'found': False, 'marks': [], 'dependencies': []}


def test_callers_lists_who_uses_a_function(tmp_path):
    pool = Pool(tmp_path)
    leaf, other, mid1, mid2, main = french_tree(pool, tmp_path)

    callers = pool.bb('caller', 'leaf@eng')

    assert callers.returncode == 0
    assert sorted(callers.stdout.splitlines()) == sorted([f'bb show 0x{mid2}', f'bb show 0x{mid1}'])
