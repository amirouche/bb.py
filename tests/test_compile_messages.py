"""bb compile: what it prints, what the file it writes holds, and when it refuses."""
import pytest

import bb
from tests.conftest import normalize_code_for_test
from tests.test_import_by_name import Pool, hash_of
from tests.test_internals import _pool_add
from tests.test_translate_tree import tree


def compiled(pool, tmp_path, *args):
    out = tmp_path / 'out.py'
    done = pool.bb('compile', *args, f'--output={out}')
    return done, out


def test_compiling_by_name_and_language_names_the_functions_and_says_how_to_run_the_file(tmp_path):
    pool, hashes = tree(tmp_path)

    done, out = compiled(pool, tmp_path, 'app@eng')

    assert done.returncode == 0 and done.stderr == ''
    assert done.stdout == (
        f'Compiling function 0x{hashes["app"][:8]}...@eng\nResolving dependencies...\n  Found 3 function(s) to bundle\n'
        f'Generating Python file...\nPython file created: {out}\nRun with: python3 {out} [args...]\n'
        f'Or compile separately with: nuitka --onefile {out}\nCompilation complete!\n')
    assert out.read_text() == (
        '#!/usr/bin/env python3\n"""\n'
        f'Compiled bb function: 0x{hashes["app"]}\n"""\n\n\n'
        'def money(cents):\n    """Cents as dollars."""\n    return f\'${cents / 100:.2f}\'\n\n\n'
        'def label(cents):\n    """A price label."""\n    return \'Price: \' + money(cents)\n\n\n'
        'def app(cents):\n    """The app."""\n    return label(cents) + \' / \' + money(cents)\n\n\n'
        'if __name__ == "__main__":\n    import sys\n    app(*sys.argv[1:])\n')


def test_compiling_a_hash_keeps_the_normalized_code_under_names_made_of_the_hash(tmp_path):
    pool, hashes = tree(tmp_path)

    done, out = compiled(pool, tmp_path, f'0x{hashes["app"]}')

    assert done.stdout.startswith(f'Compiling function 0x{hashes["app"][:8]}...\nResolving dependencies...\n')
    money, label, app = (f'_bb_{hashes[name][:8]}' for name in ('money', 'label', 'app'))
    assert out.read_text() == (
        '#!/usr/bin/env python3\n"""\n'
        f'Compiled bb function: 0x{hashes["app"]}\n"""\n\n\n'
        + ''.join(normalize_code_for_test(code) + '\n\n\n' for code in (
            f"def {money}(_bb_v_1): return f'${{_bb_v_1 / 100:.2f}}'",
            f"def {label}(_bb_v_1): return 'Price: ' + {money}(_bb_v_1)",
            f"def {app}(_bb_v_1): return {label}(_bb_v_1) + ' / ' + {money}(_bb_v_1)")) +
        f'if __name__ == "__main__":\n    import sys\n    {app}(*sys.argv[1:])\n')
    # a hash with a language is still a hash: the names stay the hash's, but the language is said
    done, out = compiled(pool, tmp_path, f'0x{hashes["app"]}@eng')
    assert done.stdout.startswith(f'Compiling function 0x{hashes["app"][:8]}...@eng\n')
    assert f'def {money}(' in out.read_text() and 'def money(' not in out.read_text()
    # --debug on a hash with a language writes the names of that language
    done, out = compiled(pool, tmp_path, f'0x{hashes["app"]}@eng', '--debug')
    assert 'def money(cents):' in out.read_text()


def test_debug_needs_a_language_and_every_function_in_it(tmp_path):
    pool, hashes = tree(tmp_path)
    refused, out = compiled(pool, tmp_path, f'0x{hashes["app"]}', '--debug')
    assert (refused.returncode, refused.stdout) == (1, '')
    assert refused.stderr == 'Error: --debug requires @lang suffix. Use format: identifier@lang\n'
    assert not out.exists()

    missing, out = compiled(pool, tmp_path, f'0x{hashes["app"]}@fra', '--debug')

    assert missing.returncode == 1
    assert missing.stdout == (f'Compiling function 0x{hashes["app"][:8]}...@fra\nResolving dependencies...\n'
                              '  Found 3 function(s) to bundle\nGenerating Python file...\n')
    assert missing.stderr == (
        "Error generating Python file: The following functions are not available in 'fra':\n"
        + ''.join(f'  - 0x{hashes[n][:16]}... (available: eng)\n' for n in ('money', 'label', 'app'))
        + '\nPlease add translations for these functions first:\n'
        + ''.join(f'  bb translate 0x{hashes[n]}@eng fra\n' for n in ('money', 'label', 'app')))
    assert not out.exists()


def test_debug_mode_needs_a_language_and_says_which_functions_have_no_language_at_all(mock_bb_dir):
    func = _pool_add('def one(n):\n    return n\n')

    with pytest.raises(ValueError, match='^debug_mode requires lang parameter$'):
        bb.compile_generate_python(func, None, debug_mode=True)

    for path in (bb.storage_mapping_directory(func) / 'eng').glob('*.json'):
        path.unlink()
    bb.storage_cache_clear()
    with pytest.raises(ValueError) as refused:
        bb.compile_generate_python(func, 'eng', debug_mode=True)
    assert str(refused.value) == (
        "The following functions are not available in 'eng':\n"
        f'  - 0x{func[:16]}... (no languages available)\n\nPlease add translations for these functions first:')
    # without debug a language is not needed
    assert 'def _bb_' in bb.compile_generate_python(func, None)


def pool_with(tmp_path, *sources):
    pool = Pool(tmp_path)
    return pool, [hash_of(pool.edit(name, code)) for name, code in sources]


def test_imports_are_gathered_sorted_and_written_once_above_the_functions(tmp_path):
    pool, _ = pool_with(tmp_path, ('left', 'import math\nfrom collections import Counter\n\n\ndef left(n):\n'
                                           '    """L."""\n    return math.floor(n) + len(Counter([n]))\n'),
                        ('right', 'import math\nimport json\n\n\ndef right(n):\n    """R."""\n'
                                  '    return json.dumps(math.ceil(n))\n'))
    pool.edit('both', 'import bb\nleft = bb.resolve("left")\nright = bb.resolve("right")\n\n\ndef both(n):\n'
              '    """B."""\n    return left(n), right(n)\n')

    done, out = compiled(pool, tmp_path, 'both@eng')

    text = out.read_text()
    head = text.split('def ', 1)[0]
    assert head.endswith('"""\n\nfrom collections import Counter\nimport json\nimport math\n\n\n'), head
    assert text.count('import math') == 1 and text.count('import json') == 1
    assert text.endswith('if __name__ == "__main__":\n    import sys\n    both(*sys.argv[1:])\n')
    compile(text, str(out), 'exec')  # a program Python can read


def test_a_file_without_imports_has_no_blank_line_for_them(tmp_path):
    pool, hashes = tree(tmp_path)
    done, out = compiled(pool, tmp_path, 'money@eng')
    assert out.read_text().startswith('#!/usr/bin/env python3\n"""\n' f'Compiled bb function: 0x{hashes["money"]}\n"""\n\n\ndef money(')


def test_names_that_would_clash_get_the_start_of_their_hash_and_the_others_keep_theirs(tmp_path):
    pool, hashes = pool_with(
        tmp_path, ('leaf', 'def leaf(n):\n    """One."""\n    return n + 1\n'),
        ('json', 'def json(n):\n    """Not the module."""\n    return n\n'),
        ('print', 'def print(n):\n    """Not the builtin."""\n    return n * 2\n'))
    leaf, json_function, print_function = hashes
    forked = tmp_path / 'fork.md'
    pool.bb('edit', 'leaf@eng', str(forked))
    text = forked.read_text().replace('return n + 1', 'return n + 2')
    forked.write_text(text)
    other = hash_of(pool.bb('edit', 'leaf@eng', str(forked), '--fork', '--comment=two'))
    saved = pool.edit('entry', ('import bb\nimport json as stdjson\nfirst = bb.ref("0x{}")\nsecond = bb.ref("0x{}")\n'
                      'jsn = bb.ref("0x{}")\nprt = bb.ref("0x{}")\n\n\ndef entry(n):\n    """All."""\n'
                      '    return first(n) + second(n) + jsn(n) + prt(n)\n').format(leaf, other, json_function, print_function))

    assert saved.returncode == 0, saved.stderr
    done, out = compiled(pool, tmp_path, 'entry@eng')

    assert done.returncode == 0, done.stderr
    names = [line.split('(')[0].removeprefix('def ') for line in out.read_text().splitlines() if line.startswith('def ')]
    assert sorted(names) == sorted([f'leaf_{leaf[:8]}', f'leaf_{other[:8]}', 'json', f'print_{print_function[:8]}', 'entry'])
    assert 'import json as stdjson' in out.read_text()


def test_imports_stand_in_the_way_of_a_function_of_the_same_name(tmp_path):
    pool, hashes = pool_with(tmp_path, ('json', 'def json(n):\n    """Not the module."""\n    return n\n'),
                             ('dumper', 'import json\n\n\ndef dumper(n):\n    """D."""\n    return json.dumps(n)\n'))
    pool.edit('top', 'import bb\njsn = bb.resolve("json")\ndumper = bb.resolve("dumper")\n\n\ndef top(n):\n'
              '    """T."""\n    return jsn(n), dumper(n)\n')

    done, out = compiled(pool, tmp_path, 'top@eng')

    assert f'def json_{hashes[0][:8]}(' in out.read_text() and 'def json(' not in out.read_text()
    # the entry point imports sys: a function called sys would shadow it
    sys_function = hash_of(pool.edit('sys', 'def sys(n):\n    """Not the module."""\n    return n\n'))
    done, out = compiled(pool, tmp_path, 'sys@eng')
    assert f'def sys_{sys_function[:8]}(' in out.read_text()
    assert f'sys_{sys_function[:8]}(*sys.argv[1:])' in out.read_text()


def test_an_object_that_does_not_match_its_hash_is_not_compiled(tmp_path):
    import json
    pool, hashes = tree(tmp_path)
    path = tmp_path / 'bb' / 'pool' / 'functions' / hashes['money'][:2] / hashes['money'][2:] / 'object.json'
    data = json.loads(path.read_text(encoding='utf-8'))
    data['normalized_code'] += '\n'
    path.write_text(json.dumps(data), encoding='utf-8')

    done, out = compiled(pool, tmp_path, 'app@eng')

    assert done.returncode == 1
    assert done.stdout == (f'Compiling function 0x{hashes["app"][:8]}...@eng\nResolving dependencies...\n'
                           '  Found 3 function(s) to bundle\n')
    assert done.stderr.startswith('Error: ') and done.stderr.endswith('; refusing to compile.\n')
    assert not out.exists()
