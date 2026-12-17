"""bb tree --complexity: figures per function from the stored code, totals over everything it uses."""
import json

import bb

from tests.test_edit_file import set_code
from tests.test_import_by_name import Pool, hash_of
from tests.test_refactor_stale import translate

LEAF = ('def leaf(n):\n    """Leaf."""\n    if n > 1 and n < 5:\n        return n\n'
        '    return [x for x in range(n) if x]\n')
MID = 'import bb\nleaf = bb.resolve("leaf")\n\n\ndef mid(n):\n    """Mid."""\n    return leaf(n) + leaf(n + 1)\n'
TOP = ('import bb\nleaf = bb.resolve("leaf")\nmid = bb.resolve("mid")\n\n\n'
       'def top(n):\n    """Top."""\n    return mid(n) + leaf(n)\n')


def diamond(pool):
    return [hash_of(pool.edit(name, code)) for name, code in (('leaf', LEAF), ('mid', MID), ('top', TOP))]


def audit(pool, *arguments):
    done = pool.bb('tree', *arguments, '--complexity', '--json')
    assert done.returncode == 0, done.stderr
    return json.loads(done.stdout)


def test_a_leaf_function_is_measured_from_its_code_alone(tmp_path):
    pool = Pool(tmp_path)
    leaf = hash_of(pool.edit('leaf', LEAF))

    result = audit(pool, 'leaf@eng')

    [only] = result['functions']
    assert (only['hash'], only['name'], only['lang']) == (leaf, 'leaf', 'eng')
    assert (only['branches'], only['depth'], only['dependencies'], only['recursive']) == (4, 1, 0, False)
    assert only['nodes'] > 10  # the docstring is not counted
    assert result['edges'] == []
    assert result['totals'] == {'functions': 1, 'chain': 1, 'nodes': only['nodes'], 'branches': 4, 'largest': [leaf]}
    text = pool.bb('tree', 'leaf@eng', '--complexity').stdout
    assert text.startswith(f"leaf  [nodes {only['nodes']}, branches 4, depth 1, uses 0]\n")


def test_recursion_and_nesting_are_seen(tmp_path):
    pool = Pool(tmp_path)
    pool.edit('count', 'def count(n):\n    """Down to zero."""\n    for i in range(n):\n        while i:\n'
                       '            i -= 1\n    return count(n - 1) if n else 0\n')

    [only] = audit(pool, 'count@eng')['functions']

    assert only['recursive'] is True and only['depth'] == 2 and only['branches'] == 3


def test_a_shared_dependency_is_counted_once_and_drawn_once(tmp_path):
    pool = Pool(tmp_path)
    leaf, mid, top = diamond(pool)

    result = audit(pool, 'top@eng')

    by_hash = {item['hash']: item for item in result['functions']}
    assert [item['hash'] for item in result['functions']] == [top, mid, leaf]
    assert sorted((e['from'], e['to']) for e in result['edges']) == sorted([(top, mid), (top, leaf), (mid, leaf)])
    assert result['totals']['functions'] == 3 and result['totals']['chain'] == 3
    assert result['totals']['nodes'] == sum(item['nodes'] for item in by_hash.values())
    assert result['totals']['branches'] == 4  # leaf's, once, though two functions use it
    assert result['totals']['largest'][0] == leaf
    text = pool.bb('tree', 'top@eng', '--complexity').stdout
    assert text.count('leaf  [') == 2 and text.count('(shown above)') == 1
    assert '├── mid' in text and '└── leaf' in text and 'Functions: 3\nLongest chain: 3\n' in text


def test_a_hash_a_name_and_name_at_lang_read_alike_and_two_languages_share_the_figures(tmp_path):
    pool = Pool(tmp_path)
    leaf, mid, top = diamond(pool)
    translate(pool, tmp_path, 'leaf@eng', 'leaf.fra.md', {'leaf': 'feuille', 'n': 'nombre', 'x': 'ix'})
    translate(pool, tmp_path, 'mid@eng', 'mid.fra.md', {'mid': 'milieu', 'n': 'nombre', 'leaf': 'feuille'})
    translate(pool, tmp_path, 'top@eng', 'top.fra.md', {'top': 'haut', 'n': 'nombre', 'mid': 'milieu', 'leaf': 'feuille'})

    english = audit(pool, 'top@eng')

    assert audit(pool, 'top') == audit(pool, top) == audit(pool, bb.hash_short(top, 12)) == english
    french = audit(pool, f'{top}@fra')
    assert [item['name'] for item in french['functions']] == ['haut', 'milieu', 'feuille']
    figures = [{k: v for k, v in item.items() if k not in ('name', 'lang')} for item in english['functions']]
    assert figures == [{k: v for k, v in item.items() if k not in ('name', 'lang')} for item in french['functions']]
    assert french['totals'] == english['totals'] and french['edges'] == english['edges']
    assert pool.bb('tree', 'haut@fra', '--complexity').stdout.startswith('haut  [')


def test_the_version_stored_in_the_code_is_audited_not_the_current_one(tmp_path):
    pool = Pool(tmp_path)
    leaf, mid, top = diamond(pool)
    pool.edit('leaf', 'def leaf(n):\n    """Leaf."""\n    return n\n')

    result = audit(pool, 'top@eng')

    assert result['totals']['branches'] == 4 and result['functions'][-1]['hash'] == leaf


def test_checks_are_audited_only_when_asked(tmp_path):
    pool = Pool(tmp_path)
    draft = tmp_path / 'weekend.md'
    pool.bb('edit', 'is_weekend@eng', str(draft))
    set_code(draft, 'def is_weekend(day):\n    """A day of rest."""\n    return day in (5, 6)\n')
    draft.write_text(draft.read_text() + '\n### saturday\n\n```python def\ndef saturday(f):\n'
                     '    """Saturday rests."""\n    assert f(5)\n```\n')
    saved = pool.bb('edit', 'is_weekend@eng', str(draft), '--comment=with a check')
    assert saved.returncode == 0, saved.stderr
    check = pool.bb('search', 'resolve', 'saturday@eng', '--hash').stdout.split()[0]

    without = audit(pool, 'is_weekend@eng')
    with_checks = audit(pool, 'is_weekend@eng', '--checks')

    assert [item['hash'] for item in without['functions']] == [hash_of(saved)]
    assert [(item['hash'], item['check']) for item in with_checks['functions']] == [(hash_of(saved), False), (check, True)]
    assert with_checks['edges'] == [{'from': hash_of(saved), 'to': check}]
    assert with_checks['totals']['functions'] == 2
    assert '(check)' in pool.bb('tree', 'is_weekend@eng', '--complexity', '--checks').stdout


def test_without_complexity_the_tree_is_as_before(tmp_path):
    pool = Pool(tmp_path)
    diamond(pool)

    assert pool.bb('tree', 'top@eng').stdout == ('top — Top.\n├── mid — Mid.\n│   └── leaf — Leaf.\n└── leaf — Leaf.\n')


def test_each_error_is_one_line_and_exit_status_1(tmp_path):
    pool = Pool(tmp_path)
    leaf, mid, top = diamond(pool)

    unknown = pool.bb('tree', 'nobody@eng', '--complexity')
    short = pool.bb('tree', '0xabc', '--complexity')
    unmatched = pool.bb('tree', '0xffffffff', '--complexity')
    lonely = pool.bb('tree', 'top@eng', '--checks')
    (tmp_path / 'bb' / 'pool' / 'functions' / bb.hash_path(leaf) / 'object.json').unlink()
    missing = pool.bb('tree', 'top@eng', '--complexity')

    for refused in (unknown, short, unmatched, lonely, missing):
        assert refused.returncode == 1 and refused.stdout == '' and refused.stderr.strip(), refused
    assert '--checks only applies to --complexity' in lonely.stderr
    assert f'Function missing from the pool: {leaf} (used by' in missing.stderr


def test_a_function_stored_by_an_older_bb_is_refused_not_undercounted(tmp_path):
    pool = Pool(tmp_path)
    leaf, mid, top = diamond(pool)
    path = tmp_path / 'bb' / 'pool' / 'functions' / bb.hash_path(mid) / 'object.json'
    data = json.loads(path.read_text())
    data['normalized_code'] = data['normalized_code'].replace(f"bb.ref('{leaf}')", "bb.ref('0XABC')")
    path.write_text(json.dumps(data))

    refused = pool.bb('tree', 'top@eng', '--complexity')

    assert refused.returncode == 1 and 'older bb' in refused.stderr and len(refused.stderr.splitlines()) == 1
