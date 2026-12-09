"""Pool functions are stored as bb.ref("0xsha256x<hash>"); their dependencies load and swap."""
import ast

import bb
from tests.test_import_by_name import Pool, hash_of
from tests.test_internals import _pool_add


def test_refs_are_loaded_and_swapped(mock_bb_dir):
    leaf = _pool_add("def leaf(n):\n    return 2 * n\n")
    caller = _pool_add(f"import bb\nleaf = bb.ref('{leaf}')\n\ndef caller(n):\n    return leaf(n) + 1\n")
    code = bb.object_load(caller)['normalized_code']
    assert f"bb.ref('{leaf}')" in code and 'bb.pool' not in code
    assert bb.code_load_normalized(caller)(3) == 7
    other = _pool_add("def leaf(n):\n    return 3 * n\n")
    assert f"bb.ref('{other}')" in ast.unparse(bb.code_swap_refs(ast.parse(code), {leaf: other}))


def test_a_function_named_object_something_imports_by_name(tmp_path):
    pool = Pool(tmp_path)
    page = hash_of(pool.edit('object_page', 'def object_page(n):\n    """A page."""\n    return n + 1\n'))
    saved = pool.edit('app', 'import bb\nobject_page = bb.latest("object_page")\n\n\ndef app(n):\n    """The app."""\n'
                      '    return object_page(n)\n')
    assert saved.returncode == 0, saved.stderr
    assert f'Import: object_page -> {page}' in saved.stdout
    assert pool.run(hash_of(saved), 1) == '2'


def test_from_bb_pool_import_is_refused(tmp_path):
    pool = Pool(tmp_path)
    pool.edit('double', 'def double(n):\n    """Twice n."""\n    return 2 * n\n')
    saved = pool.edit('app', 'from bb.pool import double\n\n\ndef app(n):\n    """The app."""\n    return double(n)\n')
    assert saved.returncode == 1 and '`from bb.pool import ...` is gone' in saved.stderr


def test_a_bare_hash_in_bb_ref_is_refused(tmp_path):
    pool = Pool(tmp_path)
    leaf = hash_of(pool.add('leaf', 'def leaf(n):\n    return n\n'))
    for bare in (bb.hash_split(leaf)[1], leaf.removeprefix('0x')):  # the digits alone, and without the 0x only
        inline = f'import bb\n\n\ndef app(n):\n    return bb.ref("{bare}")(n)\n'
        bound = f'import bb\nleaf = bb.ref("{bare}")\n\n\ndef app(n):\n    return leaf(n)\n'
        for source, line in ((bound, 2), (inline, 5)):
            refused = pool.add('app', source)
            assert refused.returncode == 1
            assert f'line {line}: write bb.ref("{leaf}")' in refused.stderr, refused.stderr
