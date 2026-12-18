"""bb show --tree: a function and everything it uses, as a scratchpad would open them, nothing saved."""
from tests.conftest import LEAF, user
from tests.test_import_by_name import Pool, hash_of


def test_show_tree_prints_the_scratchpad_without_an_editor_and_saves_nothing(tmp_path):
    pool = Pool(tmp_path)
    leaf = hash_of(pool.edit('leaf', LEAF))
    pool.edit('app', user('app', 'leaf', 'leaf(n)'))

    shown = pool.bb('show', '--tree', 'app@eng', editor='false')  # no editor runs

    assert shown.returncode == 0, shown.stderr
    assert shown.stdout.index('# app\n') < shown.stdout.index('# leaf\n')  # top down
    assert "leaf = bb.resolve('leaf')" in shown.stdout and f'{leaf[:20]}' in shown.stdout
    assert 'Nothing saved (--preview).' in shown.stderr
    assert pool.bb('search', 'resolve', 'leaf@eng').stdout.count('Hash:') == 1


def test_show_tree_takes_a_language_and_options_only_with_it(tmp_path):
    pool = Pool(tmp_path)
    pool.edit('leaf', LEAF)

    no_lang = pool.bb('show', '--tree', 'leaf')
    assert no_lang.returncode == 1 and 'with its language' in no_lang.stderr
    lone_pick = pool.bb('show', 'leaf@eng', '--pick=zzz=0xabcdef')
    assert lone_pick.returncode == 1 and 'go with --tree' in lone_pick.stderr
    wrong = pool.bb('show', '--tree', 'leaf@eng', '--pick=zzz=0xabcdef')
    assert wrong.returncode == 1 and 'Nothing saved' in wrong.stderr
