"""bb refactor after an edit: everything between the root and the edited function moves."""
from tests.test_import_by_name import Pool, hash_of


def chain(pool):
    pool.edit('double', 'def double(n):\n    """Twice n."""\n    return 2 * n\n')
    pool.edit('quadruple', 'import bb\ndouble = bb.latest("double")\n\n\ndef quadruple(n):\n    """Four times n."""\n'
              '    return double(double(n))\n')
    return hash_of(pool.edit('app', 'import bb\nquadruple = bb.latest("quadruple")\n\n\ndef app(n):\n    """The app."""\n'
                             '    return quadruple(n) + 1\n'))


def test_refactor_updates_everything_between_the_root_and_the_edited_function(tmp_path):
    pool = Pool(tmp_path)
    old_app = chain(pool)
    assert pool.run(old_app, 1) == '5'
    old = pool.bb('search', 'resolve', 'double@eng', '--hash').stdout.strip().removeprefix('0x')
    new = hash_of(pool.edit('double', 'def double(n):\n    """Twice n, plus ten."""\n    return 2 * n + 10\n'))
    changed = pool.bb('refactor', f'0x{old_app}', f'0x{old}', f'0x{new}', '--comment=plus ten')
    assert changed.returncode == 0, changed.stderr
    latest = pool.bb('search', 'resolve', 'app@eng')
    assert "Current versions of 'app@eng': 1" in latest.stdout and old_app not in latest.stdout.split('Hash:')[1].split()[0].removeprefix('0x')
    new_app = latest.stdout.split('Hash:')[1].split()[0].removeprefix('0x')
    # double(1) = 12, double(12) = 34, + 1
    assert pool.run(new_app, 1) == '35'
    assert pool.run(old_app, 1) == '5'  # the old app keeps its versions
