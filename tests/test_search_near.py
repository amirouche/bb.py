"""bb search --near and bb audit: functions close by structure, words and shared dependencies."""
import json

import bb
from tests.test_import_by_name import Pool, hash_of


def test_words_split_identifiers_and_keep_marks():
    assert bb.search_words_split('count_words countWords HTTPServer') == [
        'count', 'words', 'count', 'words', 'http', 'server']
    # Vowel signs are marks: they stay in their word (Hindi)
    assert bb.search_words_split('शब्द गिनो') == ['शब्द', 'गिनो']
    assert bb.search_words_trigrams('word') == ['wor', 'ord']
    assert bb.search_words_trigrams('単語') == ['単語']


def test_rank_fuses_signals_and_drops_unrelated():
    code = "def _bb_v_0(_bb_v_1):\n    return len(_bb_v_1)"

    def profile(name, dependencies=()):
        return bb.search_near_profile(code, [{'name_mapping': {'_bb_v_0': name}}], dependencies)

    query = profile('単語を数える', ['a' * 64])
    corpus = {'1' * 64: profile('単語を数', ['a' * 64]), '2' * 64: profile('単語を数'),
              '3' * 64: bb.search_near_profile("def _bb_v_0():\n    return 7", [{}], [])}
    ranked = bb.search_near_rank(query, corpus)
    assert [r['hash'][0] for r in ranked] == ['1', '2']
    assert ranked[0]['shared_dependencies'] == 1
    assert ranked[0]['structure'] is None  # too small to compare


TOTAL = ('def {name}({items}):\n    """{doc}"""\n    {total} = 0\n    for {item} in {items}:\n'
         '        if {item}.get("price") and {item}.get("count", 0) > 0:\n'
         '            {total} += {item}["price"] * {item}["count"]\n    return round({total}, 2)\n')
ENGLISH = TOTAL.format(name='order_total', items='lines', total='total', item='line', doc='Total price of an order.')
FRENCH = TOTAL.format(name='somme_commande', items='lignes', total='somme', item='ligne',
                      doc='Prix total d\'une commande.').replace('round(somme, 2)', 'round(somme, 3)')
OTHER = 'def shout(text):\n    """Uppercase a message."""\n    return text.upper() + "!"\n'


def pool_with(tmp_path):
    pool = Pool(tmp_path)
    hashes = {}
    for name, lang, code in (('order_total', 'eng', ENGLISH), ('somme_commande', 'fra', FRENCH),
                             ('shout', 'eng', OTHER)):
        source = tmp_path / f'{name}.py'
        source.write_text(code)
        added = pool.bb('add', f'{source}@{lang}')
        assert added.returncode == 0, added.stderr
        hashes[name] = hash_of(added)
    return pool, hashes


def snapshot(directory):
    return {str(p): p.read_bytes() for p in directory.rglob('*') if p.is_file()}


def test_near_by_name_finds_the_french_twin_first(tmp_path):
    pool, hashes = pool_with(tmp_path)
    out = pool.bb('search', '--near', 'order_total@eng')
    assert out.returncode == 0, out.stderr
    names = [line for line in out.stdout.splitlines() if line.startswith('Name: ')]
    assert names[0] == 'Name: somme_commande (fra)'
    assert 'Name: order_total' not in out.stdout
    assert 'structure ' in out.stdout and 'words ' in out.stdout
    [first] = json.loads(pool.bb('search', '--near', 'order_total@eng', '--limit', '1', '--json').stdout)
    assert first['hash'] == f"0x{hashes['somme_commande']}" and first['structure'] > 0.5


def test_near_a_file_reads_only_and_takes_your_language(tmp_path):
    pool, hashes = pool_with(tmp_path)
    draft = tmp_path / 'draft.py'
    draft.write_text('import bb\nhelper = bb.resolve("nobody")\n\n\n'
                     + ENGLISH.replace('round(total, 2)', 'helper(total)'))
    refused = pool.bb('search', '--near', str(draft))
    assert refused.returncode == 1 and 'bb whoami language' in refused.stderr
    before = snapshot(tmp_path / 'bb')
    out = pool.bb('search', '--near', f'{draft}@eng')
    assert out.returncode == 0, out.stderr
    assert "no function called 'nobody'" in out.stderr
    assert 'Name: order_total (eng)' in out.stdout and 'Name: somme_commande (fra)' in out.stdout
    assert snapshot(tmp_path / 'bb') == before
    pool.bb('whoami', 'language', 'eng')
    assert pool.bb('search', '--near', str(draft)).returncode == 0
    draft.write_text(ENGLISH)
    assert 'Near: same code' in pool.bb('search', '--near', str(draft)).stdout


def test_near_takes_no_words_or_filters(tmp_path):
    pool, _ = pool_with(tmp_path)
    for args in (('price', '--near', 'shout@eng'), ('--near', 'shout@eng', '--unused'),
                 ('--limit', '3'), ('--near', 'shout@eng', '--limit', '0')):
        refused = pool.bb('search', *args)
        assert refused.returncode == 1 and 'Error' in refused.stderr, args


def test_audit_pairs_your_functions_with_any_language(tmp_path):
    pool, hashes = pool_with(tmp_path)
    refused = pool.bb('audit')
    assert refused.returncode == 1 and 'bb whoami language' in refused.stderr
    pool.bb('whoami', 'language', 'eng')
    found = json.loads(pool.bb('audit', '--json').stdout)
    [pair] = found['pairs']
    assert {f['hash'] for f in pair['functions']} == {f"0x{hashes['order_total']}", f"0x{hashes['somme_commande']}"}
    assert pair['structure'] >= 0.5 and found['same_code'] == []
    pool.bb('whoami', 'language', 'swh')
    assert json.loads(pool.bb('audit', '--json').stdout)['pairs'] == []
    assert pool.bb('search', '--similar').returncode != 0
