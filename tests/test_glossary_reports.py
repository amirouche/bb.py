"""bb glossary homonyms: one identifier with several senses, who uses which."""
import bb
from tests.test_glossary import CHARGE, add, entry, sense
from tests.test_import_by_name import Pool, hash_of


def line(sense_hash, text):
    return f'  {bb.hash_short(sense_hash, 12)}...  {text}'


def test_homonyms_list_each_sense_with_the_functions_using_it_in_a_fixed_order(tmp_path):
    pool = Pool(tmp_path)
    money = sense(pool, 'amount@eng', 'A sum of money.')
    charge = hash_of(add(pool, tmp_path, CHARGE, f'--term=amount={money}'))
    other = hash_of(add(pool, tmp_path, 'def charge2(amount):\n    """C2."""\n    return amount + 2\n', f'--term=amount={money}'))
    count = sense(pool, 'amount@eng', 'How many there are.')
    counted = hash_of(add(pool, tmp_path, 'def count(amount):\n    """Count."""\n    return amount + 1\n', f'--term=amount={count}'))
    sense(pool, 'montant@fra', 'Une somme.')
    sense(pool, 'montant@fra', 'Un nombre.')

    done = pool.bb('glossary', 'homonyms')

    assert done.returncode == 0 and done.stderr == ''
    senses = {
        money: ('A sum of money.', [f'amount in charge@eng ({bb.hash_short(charge, 12)}...)', f'amount in charge2@eng ({bb.hash_short(other, 12)}...)']),
        count: ('How many there are.', [f'amount in count@eng ({bb.hash_short(counted, 12)}...)']),
    }
    out = done.stdout.splitlines()
    assert out[0] == 'amount@eng'
    position = 1
    for sense_hash in sorted(senses):
        text, users = senses[sense_hash]
        assert out[position] == line(sense_hash, f'amount@eng: {text}')
        shown = out[position + 1:position + 1 + len(users)]
        assert sorted(shown) == sorted(f'      {u}' for u in users)
        position += 1 + len(users)
    assert out[position] == 'montant@fra'
    rest = out[position + 1:]
    assert len(rest) == 2 and sorted(r.split('  ')[-1] for r in rest) == ['montant@fra: Un nombre.', 'montant@fra: Une somme.']

    only_french = pool.bb('glossary', 'homonyms', 'fra').stdout.splitlines()
    assert only_french[0] == 'montant@fra' and 'amount@eng' not in only_french
    assert pool.bb('glossary', 'homonyms', 'spa').stdout == 'No homonyms.\n'


def test_a_use_of_a_sense_that_is_gone_does_not_make_a_homonym(tmp_path):
    pool = Pool(tmp_path)
    money = sense(pool, 'amount@eng', 'A sum of money.')
    add(pool, tmp_path, CHARGE, f'--term=amount={money}')
    count = sense(pool, 'amount@eng', 'How many there are.')
    add(pool, tmp_path, 'def count(amount):\n    \"\"\"Count.\"\"\"\n    return amount + 1\n', f'--term=amount={count}')
    assert pool.bb('glossary', 'homonyms').stdout.startswith('amount@eng\n')

    entry(tmp_path, count).unlink()  # the sense is gone, the mapping still links to it

    assert pool.bb('glossary', 'homonyms').stdout == 'No homonyms.\n'
    assert pool.bb('glossary', 'homonyms', 'eng').stdout == 'No homonyms.\n'
