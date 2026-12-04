"""Only the function's docstring is kept out of the hash: other free-standing strings are refused."""
import pytest

import bb
from tests.test_import_by_name import Pool

CASES = {
    'nested function': ('def f(x):\n    """Top."""\n    def g(y):\n        """Same."""\n        return y\n    return g(x)\n',
                        'line 4: """Same."""'),
    'method': ('def f(x):\n    class Box:\n        def get(self):\n            """The value."""\n'
               '            return x\n    return Box().get()\n', 'line 4: """The value."""'),
    'class': ('def f(x):\n    class Box:\n        """A box."""\n        value = x\n    return Box.value\n',
              'line 3: """A box."""'),
    'mid-body': ('def f(x):\n    """Top."""\n    y = x\n    "step two"\n    return y\n', 'line 4: "step two"'),
    'second docstring': ('def f(x):\n    """Top."""\n    """More."""\n    return x\n', 'line 3: """More."""'),
    'nested block': ('def f(x):\n    if x:\n        "yes"\n    return x\n', 'line 3: "yes"'),
    'f-string': ('def f(x):\n    f"got {x}"\n    return x\n', 'line 2: f"got {x}"'),
}


def current(pool):
    return pool.bb('search', 'resolve', 'f@eng', '--hash').stdout.strip()


@pytest.mark.parametrize('source, shown', CASES.values(), ids=CASES.keys())
def test_add_refuses_with_the_line_and_saves_nothing(tmp_path, source, shown):
    pool = Pool(tmp_path)
    result = pool.add('f', source)
    assert result.returncode == 1
    assert shown in result.stderr and '# comments are not saved' in result.stderr
    assert not list((tmp_path / 'bb').rglob('object.json'))


def test_edit_refuses_in_the_implementation(tmp_path):
    pool = Pool(tmp_path)
    result = pool.edit('f', CASES['mid-body'][0])
    assert result.returncode == 1 and 'line 4: "step two"' in result.stderr
    assert not current(pool)


def test_edit_refuses_in_a_check_whose_own_docstring_is_fine(tmp_path):
    pool = Pool(tmp_path)
    assert pool.edit('f', 'def f(x):\n    """Top."""\n    return x\n').returncode == 0
    before = current(pool)
    check = ('\n### identity\n\n```python def\ndef check_identity(f):\n    """One is one."""\n'
             '    assert f(1) == 1\n{}```\n')
    pool.bb('edit', 'f@eng', editor=f'sh -c \'cp "$0" {pool.draft}\'')
    draft = pool.draft.read_text()

    pool.draft.write_text(draft + check.format('    "and done"\n'))
    result = pool.bb('edit', 'f@eng', '--comment=check', editor=f'cp {pool.draft}')
    assert result.returncode == 1
    assert "check 'identity'" in result.stderr and 'line 4: "and done"' in result.stderr
    assert current(pool) == before

    pool.draft.write_text(draft + check.format(''))
    result = pool.bb('edit', 'f@eng', '--fork', '--comment=check', editor=f'cp {pool.draft}')
    assert result.returncode == 0, result.stderr


def test_scratchpad_refuses(tmp_path):
    pool = Pool(tmp_path)
    pad = tmp_path / 'pad.md'
    pad.write_text(f'# f\n\n## Implementation\n\n```python def\n{CASES["nested function"][0]}```\n')
    result = pool.bb('scratchpad', 'f@eng', str(pad), '--comment=new')
    assert result.returncode == 1 and 'line 4: """Same."""' in result.stderr
    assert not current(pool)


def test_strings_used_as_values_are_accepted():
    source = 'def f(x):\n    """Top."""\n    y = "hello"\n    print("world", y)\n    return x or "none"\n'
    assert bb.code_prepare_source(source, 'eng')['hash']


def test_translations_of_a_documented_function_share_one_hash():
    english = bb.code_prepare_source('def double(n):\n    """Twice n."""\n    # add it to itself\n    return n + n\n', 'eng')
    french = bb.code_prepare_source('def double(n):\n    """Deux fois n."""\n    # on l\'ajoute\n    return n + n\n', 'fra')
    assert english['hash'] == french['hash']
