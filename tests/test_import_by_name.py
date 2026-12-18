"""Pool imports by name resolve by lineage to one current version, at save time."""
import bb
import os
import subprocess
import sys
from pathlib import Path

BB = Path(__file__).parent.parent / 'bb.py'


class Pool:
    def __init__(self, tmp_path):
        self.tmp = tmp_path
        self.draft = tmp_path / 'draft.md'
        self.env = {**os.environ, 'BB_DIRECTORY': str(tmp_path / 'bb'), 'BB_STATE_DIRECTORY': str(tmp_path / 'state'),
                    'EDITOR': 'true'}  # never a real editor: bb edit --preview opens one

    def bb(self, *args, editor=None):
        if args[:1] == ('edit',):
            files = [a for a in args[2:] if not a.startswith('--')]
            if files:
                return self.bb_edit_file(args[1], files[0], *[a for a in args[2:] if a != files[0]])
        env = {**self.env, 'EDITOR': editor} if editor else self.env
        return subprocess.run([sys.executable, str(BB), *args], capture_output=True, text=True, env=env,
                              stdin=subprocess.DEVNULL)

    def bb_edit_file(self, identifier, file, *args):
        """
        The way an agent edits with `bb edit` (it takes no FILE): FILE is read through EDITOR. A FILE
        that is missing is first written, from the draft bb opens (nothing is saved); one that
        exists is saved, then written again from the version just saved so that editing can go on in it.
        """
        write = f'sh -c \'cp "$0" {file}; exit 1\''  # the editor fails: the draft is written, nothing is saved
        if not Path(file).exists():
            done = self.bb('edit', identifier, *args, editor=write)
            if Path(file).exists() and 'Error: --fork' not in done.stderr:
                done.returncode, done.stdout, done.stderr = 0, f'Wrote {file}. Change it, then run the same command again to save it.\n', ''
            return done
        saved = self.bb('edit', identifier, *args, editor=f'cp {file}')
        if saved.returncode == 0 and '--preview' not in args:
            self.bb('edit', identifier, editor=write)
        return saved

    def edit(self, name, code, *args):
        """bb edit name@eng with the implementation replaced by code (a new name or a change)."""
        self.bb('edit', f'{name}@eng', editor=f'sh -c \'cp "$0" {self.draft}; exit 1\'')
        text = self.draft.read_text()
        start = text.index('```python def\n') + len('```python def\n')
        end = text.index('```', start)
        self.draft.write_text(text[:start] + code + text[end:])
        return self.bb('edit', f'{name}@eng', '--message=change', *args, editor=f'cp {self.draft}')

    def pad(self, *args, text=None):
        """
        bb scratchpad ARGS with an editor that records what it is given (self.shown) and, if text is
        given, replaces it with text: the editor window of a person who changes the scratchpad.
        """
        self.shown_file = self.tmp / 'pad-shown.md'
        self.shown_file.unlink(missing_ok=True)
        replace = self.tmp / 'pad-text.md'
        replace.unlink(missing_ok=True)
        if text is not None:
            replace.write_text(text)
        done = self.bb('scratchpad', *args, editor=f'sh -c \'cp "$0" {self.shown_file}; '
                                                     f'if [ -f {replace} ]; then cp {replace} "$0"; fi\'')
        return done

    def shown(self, *args):
        """The scratchpad bb would open in the editor for these names (nothing is saved)."""
        self.bb('scratchpad', *args, editor=f'sh -c \'cp "$0" {self.tmp / "pad-view.md"}; exit 1\'')
        return (self.tmp / 'pad-view.md').read_text()

    def add(self, name, code):
        source = self.tmp / f'{name}_eng.py'
        source.write_text(code)
        return self.bb('add', f'{source}@eng')

    def run(self, func_hash, *args):
        code = f'import bb; print(bb.code_load_normalized("{func_hash}")(*{args!r}))'
        return subprocess.run([sys.executable, '-c', code], capture_output=True, text=True, env=self.env,
                              cwd=str(BB.parent)).stdout.strip()


def hash_of(result):
    return result.stdout.split('Hash:')[1].split()[0]


def test_a_name_resolves_to_its_one_current_version_and_follows_edits(tmp_path):
    pool = Pool(tmp_path)
    first = hash_of(pool.edit('double', 'def double(n):\n    """Twice n."""\n    return 2 * n\n'))

    saved = pool.edit('quadruple', 'import bb\ndouble = bb.latest("double")\n\n\ndef quadruple(n):\n    """Four times n."""\n'
                      '    return double(double(n))\n')
    assert saved.returncode == 0, saved.stderr
    assert f'Import: double -> {first}' in saved.stdout
    four_times = hash_of(saved)
    assert pool.run(four_times, 3) == '12'
    stored = (tmp_path / 'bb' / 'pool' / 'functions' / bb.hash_path(four_times) / 'object.json').read_text()
    assert f"bb.ref('{first}')" in stored  # stored by hash
    assert "double = bb.resolve('double')" in pool.bb('show', 'quadruple@eng').stdout  # shown by name

    # A new version of double: the name now resolves to it; quadruple keeps the version it was saved with
    second = hash_of(pool.edit('double', 'def double(n):\n    """Twice n."""\n    return n + n + 0\n'))
    again = pool.edit('octuple', 'import bb\ntwice = bb.latest("double")\n\n\ndef octuple(n):\n    """Eight times n."""\n'
                      '    return twice(twice(twice(n)))\n')
    assert f'Import: double -> {second}' in again.stdout and pool.run(hash_of(again), 1) == '8'
    # double now names another version: quadruple still uses the first, shown as debt
    shown = pool.bb('show', 'quadruple@eng').stdout
    assert f"# bb: out of date: uses {bb.hash_short(first, 12)}..., saving picks {bb.hash_short(second, 12)}..." in shown
    assert "double = bb.resolve('double')" in shown


def test_two_unrelated_functions_with_one_name_are_refused_with_both_listed(tmp_path):
    pool = Pool(tmp_path)
    one = hash_of(pool.add('helper', 'def helper(n):\n    """Plus one."""\n    return n + 1\n'))
    two = hash_of(pool.add('helper', 'def helper(n):\n    """Times ten."""\n    return n * 10\n'))
    refused = pool.edit('user', 'import bb\nhelper = bb.latest("helper")\n\n\ndef user(n):\n    """Use helper."""\n'
                        '    return helper(n)\n')
    assert refused.returncode == 1
    assert "2 functions answer to 'helper'" in refused.stderr
    assert f'--pick=helper={bb.hash_short(one, 12)}' in refused.stderr and f'--pick=helper={bb.hash_short(two, 12)}' in refused.stderr
    chosen = pool.edit('user', f'import bb\nhelper = bb.ref("{two}")\n\n\ndef user(n):\n    """Use helper."""\n'
                       '    return helper(n)\n')
    assert chosen.returncode == 0 and pool.run(hash_of(chosen), 4) == '40'


def test_an_unknown_name_is_refused_by_add_and_edit(tmp_path):
    pool = Pool(tmp_path)
    added = pool.add('user', 'import bb\nnowhere = bb.latest("nowhere")\n\n\ndef user(n):\n    """Use nowhere."""\n    return nowhere(n)\n')
    assert added.returncode == 1 and "no function called 'nowhere' in eng" in added.stderr
    edited = pool.edit('user', 'import bb\nnowhere = bb.latest("nowhere")\n\n\ndef user(n):\n    """Use nowhere."""\n'
                       '    return nowhere(n)\n')
    assert edited.returncode == 1 and "no function called 'nowhere'" in edited.stderr
