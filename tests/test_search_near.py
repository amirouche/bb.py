"""bb search near and bb audit: functions close by structure, words and shared dependencies."""
import json
import math
import random
from collections import Counter

import pytest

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

    query = profile('単語を数える', [bb.hash_format_id('a' * 64)])
    corpus = {bb.hash_format_id('1' * 64): profile('単語を数', [bb.hash_format_id('a' * 64)]), bb.hash_format_id('2' * 64): profile('単語を数'),
              bb.hash_format_id('3' * 64): bb.search_near_profile("def _bb_v_0():\n    return 7", [{}], [])}
    ranked = bb.search_near_rank(query, corpus)
    assert [r['hash'] for r in ranked] == [bb.hash_format_id('1' * 64), bb.hash_format_id('2' * 64)]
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
    out = pool.bb('search', 'near', 'order_total@eng')
    assert out.returncode == 0, out.stderr
    names = [line for line in out.stdout.splitlines() if line.startswith('Name: ')]
    assert names[0] == 'Name: somme_commande (fra)'
    assert 'Name: order_total' not in out.stdout
    assert 'structure ' in out.stdout and 'words ' in out.stdout
    [first] = json.loads(pool.bb('search', 'near', 'order_total@eng', '--limit=1', '--json').stdout)
    assert first['hash'] == f"{hashes['somme_commande']}" and first['structure'] > 0.5


def test_near_a_file_reads_only_and_takes_your_language(tmp_path):
    pool, hashes = pool_with(tmp_path)
    draft = tmp_path / 'draft.py'
    draft.write_text('import bb\nhelper = bb.resolve("nobody")\n\n\n'
                     + ENGLISH.replace('round(total, 2)', 'helper(total)'))
    refused = pool.bb('search', 'near', str(draft))
    assert refused.returncode == 1 and 'bb whoami language' in refused.stderr
    before = snapshot(tmp_path / 'bb')
    out = pool.bb('search', 'near', f'{draft}@eng')
    assert out.returncode == 0, out.stderr
    assert "no function called 'nobody'" in out.stderr
    assert 'Name: order_total (eng)' in out.stdout and 'Name: somme_commande (fra)' in out.stdout
    assert snapshot(tmp_path / 'bb') == before
    pool.bb('whoami', 'language', 'eng')
    assert pool.bb('search', 'near', str(draft)).returncode == 0
    draft.write_text(ENGLISH)
    assert 'Near: same code' in pool.bb('search', 'near', str(draft)).stdout


def test_near_takes_no_words_or_filters(tmp_path):
    pool, _ = pool_with(tmp_path)
    for args in (('near', 'shout@eng', 'price'), ('near', 'shout@eng', '--unused'),
                 ('query', '--limit=3'), ('near', 'shout@eng', '--limit=0')):
        refused = pool.bb('search', *args)
        assert refused.returncode == 1 and 'Error' in refused.stderr, args


def test_audit_pairs_your_functions_with_any_language(tmp_path):
    pool, hashes = pool_with(tmp_path)
    refused = pool.bb('audit')
    assert refused.returncode == 1 and 'bb whoami language' in refused.stderr
    pool.bb('whoami', 'language', 'eng')
    found = json.loads(pool.bb('audit', '--json').stdout)
    [pair] = found['pairs']
    assert {f['hash'] for f in pair['functions']} == {f"{hashes['order_total']}", f"{hashes['somme_commande']}"}
    assert pair['structure'] >= 0.5 and found['same_code'] == []
    pool.bb('whoami', 'language', 'swh')
    assert json.loads(pool.bb('audit', '--json').stdout)['pairs'] == []
    assert pool.bb('search', 'query', '--similar').returncode != 0


def add(pool, tmp_path, name, code):
    source = tmp_path / f'{name}.py'
    source.write_text(code)
    added = pool.bb('add', f'{source}@eng')
    assert added.returncode == 0, added.stderr
    return hash_of(added)


def test_audit_lists_the_most_alike_pair_first(tmp_path):
    pool = Pool(tmp_path)
    pool.bb('whoami', 'language', 'eng')
    add(pool, tmp_path, 'order_total', ENGLISH)
    add(pool, tmp_path, 'basket_total', ENGLISH.replace('order_total', 'basket_total').replace(', 2)', ', 3)'))
    loop = ('def {name}(rows):\n    """{name}."""\n    seen = {{}}\n    for row in rows:\n'
            '        key = row.split(",")[0].strip().lower()\n        if key:\n'
            '            seen[key] = seen.get(key, 0) + 1\n    return sorted(seen.items())\n')
    add(pool, tmp_path, 'tally', loop.format(name='tally'))
    add(pool, tmp_path, 'count_keys', loop.format(name='count_keys').replace('if key:', 'if len(key) > 1:'))
    scores = [p['structure'] for p in json.loads(pool.bb('audit', '--json').stdout)['pairs']]
    assert len(scores) == 2 and scores == sorted(scores, reverse=True) and scores[0] > scores[1]


def test_near_and_audit_leave_out_a_fork_and_its_origin(tmp_path):
    pool = Pool(tmp_path)
    pool.bb('whoami', 'language', 'eng')
    first = hash_of(pool.edit('order_total', ENGLISH))
    forked = pool.edit('order_total', ENGLISH.replace('order_total', 'net_total').replace(', 2)', ', 3)')
                       .replace('def net_total', 'def order_total'), '--fork')
    assert forked.returncode == 0, forked.stderr
    fork = hash_of(forked)
    assert len(json.loads(pool.bb('search', 'query', '--json').stdout)) == 2  # both current
    for one, other in ((first, fork), (fork, first)):
        found = json.loads(pool.bb('search', 'near', f'{one}', '--json').stdout)
        assert f'{other}' not in [r['hash'] for r in found]
    assert json.loads(pool.bb('audit', '--json').stdout)['pairs'] == []


def test_near_a_file_counts_every_function_an_ambiguous_name_means(tmp_path):
    pool = Pool(tmp_path)
    caller_of = 'import bb\nrate = bb.ref("{}")\n\n\ndef {}(x):\n    """{}."""\n    return rate(x)\n'
    one = add(pool, tmp_path, 'rate', 'def rate(x):\n    """One."""\n    return x * 2\n')
    other_source = tmp_path / 'other' / 'rate.py'
    other_source.parent.mkdir()
    other_source.write_text('def rate(x):\n    """Other."""\n    return x * 3\n')
    two = hash_of(pool.bb('add', f'{other_source}@eng'))
    add(pool, tmp_path, 'uses_one', caller_of.format(one, 'uses_one', 'A'))
    add(pool, tmp_path, 'uses_two', caller_of.format(two, 'uses_two', 'B'))
    draft = tmp_path / 'draft.py'
    draft.write_text('import bb\nrate = bb.resolve("rate")\n\n\ndef mine(x):\n    return rate(x)\n')
    out = pool.bb('search', 'near', f'{draft}@eng', '--json')
    assert out.returncode == 0, out.stderr
    assert "2 functions answer to 'rate'" in out.stderr
    shared = {r['name']: r['shared_dependencies'] for r in json.loads(out.stdout)}
    assert shared['uses_one'] == 1 and shared['uses_two'] == 1


def near_profile(terms=(), shingles=None, dependencies=(), words=()):
    """A profile as search_near_profile builds it, from the pieces the ranking reads."""
    counted = Counter(terms)
    return {'terms': counted, 'length': sum(counted.values()), 'shingles': shingles, 'dependencies': set(dependencies),
            'words': list(words)}


def test_bm25_scores_what_the_formula_says_for_every_shared_trigram():
    """Okapi BM25 with k1 and b of bb: each trigram weighs by how few functions hold it"""
    k1, b = bb.NEAR_BM25_K1, bb.NEAR_BM25_B
    query = near_profile({'abc': 1, 'bcd': 1, 'cde': 1, 'zzz': 1})
    corpus = {'h1': near_profile({'abc': 3, 'bcd': 1}),
              'h2': near_profile({'abc': 1, 'cde': 2, 'xyz': 5}),
              'h3': near_profile({'bcd': 2, 'abc': 1, 'cde': 1, 'qqq': 1, 'rrr': 3}),
              'h4': near_profile({'xyz': 4})}
    average = sum(p['length'] for p in corpus.values()) / len(corpus)
    expected: dict = {}
    for gram in sorted(query['terms']):
        holders = [h for h, p in corpus.items() if gram in p['terms']]
        idf = math.log(1 + (len(corpus) - len(holders) + 0.5) / (len(holders) + 0.5))
        for h in holders:
            count = corpus[h]['terms'][gram]
            norm = k1 * (1 - b + b * corpus[h]['length'] / average)
            expected[h] = expected.get(h, 0.0) + idf * count * (k1 + 1) / (count + norm)

    scores = bb.search_near_bm25(query, corpus)

    assert sorted(scores) == ['h1', 'h2', 'h3']  # h4 shares no trigram, 'zzz' is held by nobody
    assert scores == expected  # exactly: the sum is taken in one order, so equal functions tie exactly
    assert scores['h3'] > scores['h1'] > scores['h2'] > 0


def test_bm25_has_a_known_value_for_one_function_holding_one_trigram():
    query = near_profile({'abc': 1})
    scores = bb.search_near_bm25(query, {'h': near_profile({'abc': 2})})
    idf = math.log(1 + 0.5 / 1.5)  # one function of one holds it
    norm = bb.NEAR_BM25_K1  # its length is the average
    assert scores == {'h': pytest.approx(idf * 2 * (bb.NEAR_BM25_K1 + 1) / (2 + norm), rel=1e-12)}
    assert bb.search_near_bm25(query, {}) == {}
    assert bb.search_near_bm25(query, {'h': near_profile({'xyz': 1})}) == {}


def test_bm25_prefers_the_shorter_function_and_the_rarer_trigram():
    query = near_profile({'abc': 1, 'bcd': 1})
    short = near_profile({'abc': 1})
    long = near_profile({'abc': 1, 'xyz': 20})
    assert bb.search_near_bm25(query, {'s': short, 'l': long})['s'] > bb.search_near_bm25(query, {'s': short, 'l': long})['l']
    rare = near_profile({'bcd': 1})
    common_a, common_b = near_profile({'abc': 1}), near_profile({'abc': 1})
    scores = bb.search_near_bm25(query, {'r': rare, 'a': common_a, 'b': common_b})
    assert scores['r'] > scores['a'] == scores['b']


def test_rank_adds_one_over_sixty_plus_rank_for_each_signal_and_says_why():
    k = bb.NEAR_RRF_K
    query = near_profile({'abc': 1, 'bcd': 1, 'cde': 1}, shingles=set(range(10)), dependencies={'d1', 'd2'},
                         words=['abcde', 'xyzzy'])
    corpus = {'1': near_profile({'abc': 1, 'bcd': 1, 'cde': 1}, shingles=set(range(10)), dependencies={'d1', 'd2'}),
              '2': near_profile({'abc': 1, 'bcd': 1}, shingles=set(range(5)), dependencies={'d1'}),
              '3': near_profile({'cde': 1}, shingles=set(range(7, 20)), dependencies={'d9'}),
              '4': near_profile({'abc': 1}, shingles=None, dependencies=set()),
              '5': near_profile({'qqq': 1}, shingles=set(range(40, 50)), dependencies=set())}
    bm25 = bb.search_near_bm25(query, corpus)
    assert sorted(bm25) == ['1', '2', '3', '4']
    by_text = sorted(bm25, key=lambda h: -bm25[h])
    structure_rank = {'1': 1, '2': 2, '3': 3}  # Jaccard 1, 1/2, 3/20; '4' has no shingles, '5' none in common
    dependency_rank = {'1': 1, '2': 2}  # Jaccard 1, 1/2; '3' has an unrelated one, so no rank
    expected = {}
    for ranks in (structure_rank, {h: 1 + by_text.index(h) for h in by_text}, dependency_rank):
        for h, rank in ranks.items():
            expected[h] = expected.get(h, 0.0) + 1 / (k + rank)

    ranked = bb.search_near_rank(query, corpus)

    assert [r['hash'] for r in ranked] == sorted(expected, key=lambda h: (-expected[h], h))
    assert {r['hash']: r['score'] for r in ranked} == expected
    first = ranked[0]
    assert first['hash'] == '1' and set(first) == {'hash', 'score', 'structure', 'words', 'shared_dependencies'}
    assert first['score'] == pytest.approx(3 / (k + 1))
    assert (first['structure'], first['shared_dependencies']) == (1.0, 2)
    by_hash = {r['hash']: r for r in ranked}
    assert by_hash['3']['structure'] == 0.15 and by_hash['3']['shared_dependencies'] == 0
    assert by_hash['4']['structure'] is None  # nothing to compare: too small
    assert '5' not in by_hash  # no signal scores it above zero


def test_rank_gives_equal_scores_the_same_rank_and_the_next_one_its_position():
    k = bb.NEAR_RRF_K
    query = near_profile(shingles=set(range(10)))
    corpus = {'a': near_profile(shingles=set(range(5))), 'b': near_profile(shingles=set(range(5, 10))),
              'c': near_profile(shingles=set(range(3)))}
    ranked = bb.search_near_rank(query, corpus)
    assert [(r['hash'], r['score']) for r in ranked] == [('a', 1 / (k + 1)), ('b', 1 / (k + 1)), ('c', 1 / (k + 3))]
    assert [r['structure'] for r in ranked] == [0.5, 0.5, 0.3]


def test_rank_counts_a_query_word_found_when_half_its_trigrams_are():
    query = near_profile(words=['abcde', 'abcdef', 'xy'])  # 3, 4 and 1 trigrams (a short word is one)
    corpus = {'one': near_profile({'abc': 1}), 'two': near_profile({'abc': 1, 'bcd': 1}), 'none': near_profile({'zzz': 1})}
    query['terms'] = Counter({'abc': 1, 'bcd': 1, 'xyz': 1})
    words = {r['hash']: r['words'] for r in bb.search_near_rank(query, corpus)}
    # 'one' holds 1 of 3, 1 of 4 and not 'xy': none reaches half; 'two' holds 2 of 3 and 2 of 4
    assert words == {'one': [0, 3], 'two': [2, 3]}


def test_rank_rounds_what_it_shows_to_two_digits():
    query = near_profile(shingles={1, 2})
    ranked = bb.search_near_rank(query, {'a': near_profile(shingles={1, 3})})  # one shared of three: 1/3
    assert ranked[0]['structure'] == 0.33


def test_rank_ties_scores_that_differ_only_by_float_noise(monkeypatch):
    k = bb.NEAR_RRF_K
    scores = {'a': 0.5, 'b': 0.5 + 1e-12, 'c': 0.25}
    monkeypatch.setattr(bb, 'search_near_bm25', lambda query, corpus: scores)
    corpus = {h: near_profile({'abc': 1}) for h in scores}
    ranked = bb.search_near_rank(near_profile({'abc': 1}), corpus)
    assert [(r['hash'], r['score']) for r in ranked] == [('a', 1 / (k + 1)), ('b', 1 / (k + 1)), ('c', 1 / (k + 3))]


def test_bm25_adds_the_trigrams_in_sorted_order_so_equal_functions_tie_exactly():
    rng = random.Random(5)
    grams = [''.join(rng.choice('abcdefgh') for _ in range(3)) for _ in range(60)]
    query = near_profile({gram: 1 for gram in grams})
    corpus = {f'h{n}': near_profile({gram: rng.randint(1, 4) for gram in rng.sample(grams, 40)}) for n in range(8)}
    k1, b = bb.NEAR_BM25_K1, bb.NEAR_BM25_B
    average = sum(p['length'] for p in corpus.values()) / len(corpus)
    expected: dict = {}
    for gram in sorted(query['terms']):
        holders = [h for h, p in corpus.items() if gram in p['terms']]
        idf = math.log(1 + (len(corpus) - len(holders) + 0.5) / (len(holders) + 0.5))
        for h in holders:
            count = corpus[h]['terms'][gram]
            norm = k1 * (1 - b + b * corpus[h]['length'] / average)
            expected[h] = expected.get(h, 0.0) + idf * count * (k1 + 1) / (count + norm)
    assert bb.search_near_bm25(query, corpus) == expected


def test_rank_adds_the_signals_in_the_same_order_for_every_function():
    """Structure, then words, then dependencies: a sum in another order may differ in its last bits"""
    rng = random.Random(11)
    k = bb.NEAR_RRF_K
    universe = list(range(60))
    query = near_profile({'abc': 1, 'bcd': 1, 'cde': 1, 'def': 1}, shingles=set(universe[:30]),
                         dependencies={f'd{n}' for n in range(8)})
    corpus = {f'h{n:02}': near_profile(rng.sample(['abc', 'bcd', 'cde', 'def', 'efg', 'fgh'], rng.randint(1, 4)),
                                       shingles=set(rng.sample(universe, rng.randint(15, 45))),
                                       dependencies={f'd{m}' for m in rng.sample(range(12), rng.randint(0, 8))})
              for n in range(40)}
    signals = [{h: bb.code_jaccard(query['shingles'], p['shingles']) for h, p in corpus.items()},
               bb.search_near_bm25(query, corpus),
               {h: bb.code_jaccard(query['dependencies'], p['dependencies']) for h, p in corpus.items()}]
    expected: dict = {}
    for scores in signals:
        ordered = sorted(((round(s, 9), h) for h, s in scores.items() if s > 0), reverse=True)
        rank, previous = 0, None
        for position, (score, h) in enumerate(ordered, 1):
            if score != previous:
                rank, previous = position, score
            expected[h] = expected.get(h, 0.0) + 1 / (k + rank)
    ranked = bb.search_near_rank(query, corpus)
    assert {r['hash']: r['score'] for r in ranked} == expected
    assert len({round(score, 12) for score in expected.values()}) > 20  # the ranks are varied enough to tell orders apart


def test_a_name_weighs_three_times_a_word_of_the_code_and_a_docstring_twice():
    code = 'def _bb_v_0(_bb_v_1):\n    return _bb_v_1'
    mappings = [{'name_mapping': {'_bb_v_0': 'alpha', '_bb_v_1': 'delta'}, 'docstring': 'gamma'}]

    profile = bb.search_near_profile(code, mappings, [])

    assert dict(profile['terms']) == {'alp': 3, 'lph': 3, 'pha': 3, 'gam': 2, 'amm': 2, 'mma': 2,
                                      'del': 1, 'elt': 1, 'lta': 1}
    assert profile['length'] == 18


def test_a_signal_adds_one_over_sixty_plus_the_rank_to_the_function_it_ranks_first():
    ranked = bb.search_near_rank(near_profile(shingles={1, 2}), {'a': near_profile(shingles={1, 3})})
    assert ranked[0]['score'] == 1 / 61
