"""bb search --near and bb audit: functions close by structure, words and shared dependencies."""
import bb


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
