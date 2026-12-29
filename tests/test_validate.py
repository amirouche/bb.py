"""bb validate: what it counts and says about the directory, and about one function."""
import json
import shutil

import bb
from tests.test_import_by_name import Pool, hash_of

DOUBLE = 'def double(n):\n    """Twice n."""\n    return n * 2\n'
TWICE = 'def twice(n):\n    """Twice n."""\n    return n * 2\n'
TRIPLE = 'def triple(n):\n    """Three times n."""\n    return n * 3\n'
FRENCH = 'def doubler(n):\n    """Deux fois n."""\n    return n * 2\n'
CALLER = 'import bb\ndouble = bb.latest("double")\n\n\ndef quadruple(n):\n    """Four times n."""\n    return double(double(n))\n'


def add(pool, tmp_path, code, lang='eng'):
    source = tmp_path / f'source_{lang}_{code.split()[1].split("(")[0]}.py'
    source.write_text(code)
    added = pool.bb('add', f'{source}@{lang}')
    assert added.returncode == 0, added.stderr
    return hash_of(added)


def object_path(tmp_path, func):
    return tmp_path / 'bb' / bb.hash_path(func) / 'function.py'


def mapping_file_path(tmp_path, func, lang, mapping_hash):
    return (tmp_path / 'bb' / bb.hash_path(func) / lang
            / bb.hash_relative_path(mapping_hash) / 'mapping.json')


def mapping_paths(tmp_path, func, lang='eng'):
    return sorted((tmp_path / 'bb' / bb.hash_path(func) / lang).glob('*/*/mapping.json'))


def counts(output):
    """The numbers of `bb validate` as {label: text}."""
    pairs = (line.split(':', 1) for line in output.splitlines() if ': ' in line)
    return {label: text.strip() for label, text in pairs}


def test_a_valid_directory_is_counted_function_by_function_and_language_by_language(tmp_path):
    pool = Pool(tmp_path)
    double = add(pool, tmp_path, DOUBLE)
    add(pool, tmp_path, TRIPLE)
    add(pool, tmp_path, FRENCH, 'fra')
    add(pool, tmp_path, CALLER)

    validated = pool.bb('validate')

    assert validated.returncode == 0, validated.stderr
    assert counts(validated.stdout) == {'Functions total': '3', 'Functions valid': '3', 'Functions invalid': '0',
                                        'Languages found': '2', 'Missing deps': '0'}
    assert '✓ BB directory is valid' in validated.stdout
    assert f'✓ Function {double} is valid' in pool.bb('validate', f'{double}').stdout


def test_an_altered_function_is_invalid_and_its_languages_are_not_counted(tmp_path):
    pool = Pool(tmp_path)
    add(pool, tmp_path, TRIPLE)
    double = add(pool, tmp_path, DOUBLE)
    add(pool, tmp_path, FRENCH, 'fra')
    path = object_path(tmp_path, double)
    path.write_text(path.read_text(encoding='utf-8').replace('* 2', '* 3'), encoding='utf-8')

    validated = pool.bb('validate')

    assert validated.returncode == 1 and 'Traceback' not in validated.stderr, validated.stderr
    assert counts(validated.stdout) == {'Functions total': '2', 'Functions valid': '1', 'Functions invalid': '1',
                                        'Languages found': '1', 'Missing deps': '0'}
    assert '✗ Validation errors found:' in validated.stderr
    assert f'  - [{bb.hash_short(double, 12)}...] Stored code does not match its hash (the function was altered)' in validated.stderr
    assert validated.stderr.count('  - ') == 1


def test_a_dependency_missing_from_the_pool_is_reported_with_the_function_that_needs_it(tmp_path):
    pool = Pool(tmp_path)
    double = add(pool, tmp_path, DOUBLE)
    quadruple = add(pool, tmp_path, CALLER)
    object_path(tmp_path, double).unlink()  # keep its nested mappings for the lineage checks

    validated = pool.bb('validate')

    assert validated.returncode == 1, validated.stdout
    assert counts(validated.stdout)['Missing deps'] == '1'
    assert f'  - [{bb.hash_short(quadruple, 12)}...] Missing dependency: {bb.hash_short(double, 12)}...' in validated.stderr


def test_a_step_whose_mapping_or_predecessor_is_gone_is_reported(tmp_path):
    pool = Pool(tmp_path)
    double = hash_of(pool.add('double', DOUBLE))
    steps = tmp_path / 'bb' / 'sha256'
    [first] = steps.glob('*/*/lineage.json')
    first_id = bb.storage_id_from_path(first)
    edited = pool.edit('double', DOUBLE.replace('* 2', '+ n'))
    assert edited.returncode == 0, edited.stderr
    second = [p for p in steps.glob('*/*/lineage.json') if p != first][0]
    second_id = bb.storage_id_from_path(second)
    first.unlink()

    after_a_step_is_lost = pool.bb('validate')

    assert after_a_step_is_lost.returncode == 1
    assert (f'[step {bb.hash_short(second_id, 12)}...] comes after a step not in the pool: {bb.hash_short(first_id, 12)}...'
            in after_a_step_is_lost.stderr)
    assert 'its mapping is not in the pool' not in after_a_step_is_lost.stderr

    [mapping] = mapping_paths(tmp_path, hash_of(edited))
    mapping.unlink()

    after_a_mapping_is_lost = pool.bb('validate')

    assert f'[step {bb.hash_short(second_id, 12)}...] its mapping is not in the pool' in after_a_mapping_is_lost.stderr
    assert double != hash_of(edited)


def test_a_directory_that_is_not_there_or_a_broken_config_is_reported(tmp_path):
    pool = Pool(tmp_path)
    missing = pool.bb('validate')
    assert missing.returncode == 1 and 'Traceback' not in missing.stderr, missing.stderr
    assert f'BB directory does not exist: {tmp_path / "bb"}' in missing.stderr
    assert counts(missing.stdout)['Functions total'] == '0'

    (tmp_path / 'bb').mkdir()
    no_pool = pool.bb('validate')
    assert f'SHA256 directory does not exist: {tmp_path / "bb" / "sha256"}' in no_pool.stderr

    (tmp_path / 'state').mkdir()
    (tmp_path / 'state' / 'config.json').write_text('{not json', encoding='utf-8')
    (tmp_path / 'bb' / 'sha256').mkdir()
    broken = pool.bb('validate')
    assert broken.returncode == 1 and 'Config file is invalid JSON:' in broken.stderr

    (tmp_path / 'state' / 'config.json').write_text('[1]', encoding='utf-8')
    assert 'Config file is not a valid JSON object' in pool.bb('validate').stderr

    (tmp_path / 'state' / 'config.json').write_text('{}', encoding='utf-8')
    empty = pool.bb('validate')
    assert empty.returncode == 0 and '✓ BB directory is valid' in empty.stdout


def rewrite(path, change):
    data = json.loads(path.read_text(encoding='utf-8'))
    path.write_text(json.dumps(change(data)), encoding='utf-8')


def rewrite_mapping(tmp_path, path, change):
    """Write a changed mapping under its new content hash, returning the new path."""
    stored = json.loads(path.read_text(encoding='utf-8'))
    func, lang, _ = bb.storage_mapping_identity(path)
    data = dict(stored, function=stored.get('function', func), lang=stored.get('lang', lang))
    changed = change(data)
    mapping_hash = bb.record_hash('mapping', changed)
    new_path = mapping_file_path(tmp_path, func, lang, mapping_hash)
    new_path.parent.mkdir(parents=True, exist_ok=True)
    new_path.write_text(json.dumps({k: v for k, v in changed.items() if k not in {'function', 'lang'}}),
                        encoding='utf-8')
    path.unlink()
    return new_path


def test_one_function_is_invalid_when_its_source_is_wrong(tmp_path):
    pool = Pool(tmp_path)
    func = hash_of(pool.add('double', DOUBLE))
    path = object_path(tmp_path, func)
    original = path.read_text(encoding='utf-8')

    def invalid(text):
        path.write_text(text, encoding='utf-8')
        return pool.bb('validate', f'{func}')

    altered = invalid(original + '\n')
    assert altered.returncode == 1
    assert '  - Stored code does not match its hash (the function was altered)' in altered.stderr

    path.unlink()
    gone = pool.bb('validate', f'{func}')
    assert gone.returncode == 1 and 'Traceback' not in gone.stderr

    path.write_text(original, encoding='utf-8')
    assert pool.bb('validate', f'{func}').returncode == 0


def test_every_damaged_mapping_of_a_function_is_reported_not_only_the_first(tmp_path):
    pool = Pool(tmp_path)
    func = add(pool, tmp_path, DOUBLE)
    add(pool, tmp_path, TWICE)
    first, second = mapping_paths(tmp_path, func)
    first.write_text('{not json', encoding='utf-8')
    rewrite(second, lambda data: dict(data, name_mapping=['x']))

    validated = pool.bb('validate', f'{func}')

    assert validated.returncode == 1 and 'Traceback' not in validated.stderr, validated.stderr
    errors = [line for line in validated.stderr.splitlines() if line.startswith('  - ')]
    assert len(errors) == 2, errors
    assert errors[0].startswith(f'  - Failed to parse mapping eng/{first.name}: ')
    assert errors[1].startswith(f'  - Mapping eng/{second.name}: ') and len(errors[1]) > len(f'  - Mapping eng/{second.name}: ')


def test_a_mapping_that_names_another_function_or_language_is_reported(tmp_path):
    pool = Pool(tmp_path)
    func = hash_of(pool.add('double', DOUBLE))
    [path] = mapping_paths(tmp_path, func)
    rewrite(path, lambda data: dict(data, lang='fra'))

    validated = pool.bb('validate', f'{func}')

    assert validated.returncode == 1
    assert f'  - Mapping eng/{path.name} names another function or language' in validated.stderr


def test_a_function_without_any_mapping_is_reported(tmp_path):
    pool = Pool(tmp_path)
    func = hash_of(pool.add('double', DOUBLE))
    shutil.rmtree(tmp_path / 'bb' / bb.hash_path(func) / 'eng')

    validated = pool.bb('validate', f'{func}')

    assert validated.returncode == 1
    assert '  - No language mappings found' in validated.stderr


def test_a_term_may_be_on_a_name_the_function_calls_a_pool_function_by(tmp_path):
    pool = Pool(tmp_path)
    assert pool.add('double', DOUBLE).returncode == 0
    sense = pool.bb('glossary', 'new', 'double@eng', 'Twice a number.')
    assert sense.returncode == 0, sense.stderr
    sense_hash = sense.stdout.split('Sense: ')[1].split()[0]
    source = tmp_path / 'caller_eng.py'
    source.write_text(CALLER)
    # `double` is an alias: a name the mapping shows, so a term may be on it.
    saved = pool.bb('add', f'{source}@eng', '--no-glossary', f'--term=double={sense_hash}')
    assert saved.returncode == 0, saved.stderr
    func = hash_of(saved)
    assert pool.bb('validate', f'{func}').returncode == 0

    [path] = mapping_paths(tmp_path, func)
    path = rewrite_mapping(tmp_path, path, lambda data: dict(data, terms={'nothing': sense_hash}))
    unknown = pool.bb('validate', f'{func}')
    assert unknown.returncode == 1
    assert 'term nothing: no such name in the mapping' in unknown.stderr
    assert 'does not match its hash' not in unknown.stderr


def test_a_function_whose_source_is_missing_is_reported_by_name(mock_bb_dir):
    missing = bb.hash_format_id('ab' * 32)
    errors = bb.schema_validate(missing)
    assert errors == (False, [f"function.py not found for function {missing}"])


def test_store_schema_version_must_be_the_one_there_is(tmp_path):
    pool = Pool(tmp_path)
    assert pool.add('double', DOUBLE).returncode == 0
    path = tmp_path / 'bb' / 'store.json'
    original = path.read_text(encoding='utf-8')
    for version in (0, 2, None):
        rewrite(path, lambda data, version=version: dict(data, schema_version=version))
        validated = pool.bb('validate')
        assert validated.returncode == 1
        assert f'Unsupported store schema in {path}; expected 1' in validated.stderr, validated.stderr
    rewrite(path, lambda data: {k: v for k, v in data.items() if k != 'schema_version'})
    missing = pool.bb('validate')
    assert f'Unsupported store schema in {path}; expected 1' in missing.stderr

    path.write_text(original, encoding='utf-8')
    assert pool.bb('validate').returncode == 0


def test_a_name_that_is_not_an_identifier_is_reported_for_a_variable_and_for_an_alias(tmp_path):
    pool = Pool(tmp_path)
    double = hash_of(pool.add('double', DOUBLE))
    func = hash_of(pool.add('quadruple', CALLER))
    [path] = mapping_paths(tmp_path, func)
    path = rewrite_mapping(tmp_path, path, lambda data: dict(data, alias_mapping={double: 'not an identifier'}))

    validated = pool.bb('validate', f'{func}')

    assert validated.returncode == 1 and 'Traceback' not in validated.stderr, validated.stderr
    assert f"  - Mapping eng/{path.name}: Mapping altered: alias 'not an identifier' (for {bb.hash_short(double, 12)})" in validated.stderr


def test_errors_come_in_the_order_of_the_languages_and_the_functions(tmp_path):
    pool = Pool(tmp_path)
    functions = {name: add(pool, tmp_path, f'def {name}(n):\n    """Add {value}."""\n    return n + {value}\n')
                 for value, name in enumerate(('alpha', 'beta', 'gamma', 'delta'), 1)}
    # both languages of one function are damaged
    double = add(pool, tmp_path, DOUBLE)
    add(pool, tmp_path, FRENCH, 'fra')
    for lang in ('eng', 'fra'):
        for path in mapping_paths(tmp_path, double, lang):
            path.write_text('{not json', encoding='utf-8')
    validated = pool.bb('validate', f'{double}')
    failed = [line.split('Failed to parse mapping ')[1].split('/')[0] for line in validated.stderr.splitlines()
              if 'Failed to parse mapping' in line]
    assert failed == ['eng', 'fra'], validated.stderr

    # several functions are altered: they are reported by hash
    altered = sorted(functions.values())[:3]
    for func in altered:
        path = object_path(tmp_path, func)
        path.write_text(path.read_text(encoding='utf-8') + '\n', encoding='utf-8')
    reported = [line.split('[')[1][:21] for line in pool.bb('validate').stderr.splitlines() if 'altered' in line]
    assert reported == [bb.hash_short(func, 12) for func in altered]


def test_missing_dependencies_and_lost_steps_are_reported_in_the_order_they_come(tmp_path):
    pool = Pool(tmp_path)
    names = ('one', 'two', 'three', 'four')
    used = {name: add(pool, tmp_path, f'def {name}(n):\n    """Add {value}."""\n    return n + {value}\n')
            for value, name in enumerate(names, 1)}
    # the caller names them from the greatest hash to the smallest: the order sorting would not give
    by_hash = sorted(names, key=lambda name: used[name], reverse=True)
    code = ('import bb\n' + ''.join(f'{name} = bb.latest("{name}")\n' for name in names)
            + '\n\ndef total(n):\n    """All."""\n    return [' + ', '.join(f'{name}(n)' for name in by_hash) + ']\n')
    caller = add(pool, tmp_path, code)
    for func in used.values():
        object_path(tmp_path, func).unlink()  # leave their mappings in place

    errors = pool.bb('validate').stderr.splitlines()

    missing = [line.split('Missing dependency: ')[1][:21] for line in errors if 'Missing dependency' in line]
    assert missing == [bb.hash_short(used[name], 12) for name in by_hash]
    assert all(f'[{bb.hash_short(caller, 12)}...]' in line for line in errors if 'Missing' in line)

    for func in used.values():
        for path in mapping_paths(tmp_path, func):
            path.unlink()
    lost = [line.split('[step ')[1][:21] for line in pool.bb('validate').stderr.splitlines()
            if 'its mapping is not in the pool' in line]
    steps = sorted(bb.storage_id_from_path(p) for p in (tmp_path / 'bb' / 'sha256').glob('*/*/lineage.json'))
    assert len(lost) == 4 and lost == sorted(lost) and set(lost) <= {bb.hash_short(step, 12) for step in steps}
