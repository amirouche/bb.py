"""The id format 0x<algorithm>x<hex>: the one place that writes and reads it."""
import hashlib

import pytest

import bb

DIGITS = hashlib.sha256(b'bb').hexdigest()


def test_id_is_written_with_the_algorithm_between_0x_and_the_digits():
    assert bb.hash_format_id(DIGITS) == f'0xsha256x{DIGITS}'
    assert bb.hash_compute_id(b'bb') == f'0xsha256x{DIGITS}'


def test_id_is_never_an_identifier_and_is_one_word():
    written = bb.hash_format_id(DIGITS)
    assert not written.isidentifier()
    assert written.isalnum()  # a double click selects all of it


def test_format_refuses_an_unknown_algorithm_and_a_wrong_digest():
    with pytest.raises(ValueError):
        bb.hash_format_id(DIGITS, 'md5')
    with pytest.raises(ValueError):
        bb.hash_format_id(DIGITS[:-1])
    with pytest.raises(ValueError):
        bb.hash_format_id(DIGITS.upper())
    with pytest.raises(ValueError):
        bb.hash_compute_id(b'bb', 'md5')


def test_parse_id_reads_only_a_whole_tagged_id():
    assert bb.hash_parse_id(f'0xsha256x{DIGITS}') == ('sha256', DIGITS)
    assert bb.hash_parse_id(f'0XSHA256X{DIGITS.upper()}') == ('sha256', DIGITS)
    for refused in (f'0x{DIGITS}', DIGITS, f'sha256x{DIGITS}', f'0xsha256x{DIGITS[:12]}',
                    f'0xmd5x{DIGITS}', f'0xsha256x{DIGITS}0', '0xsha256x', ''):
        assert bb.hash_parse_id(refused) is None, refused


def test_parse_prefix_reads_a_tagged_prefix_and_the_shorthand():
    assert bb.hash_parse_prefix(f'0xsha256x{DIGITS[:6]}') == ('sha256', DIGITS[:6])
    assert bb.hash_parse_prefix(f'0xsha256x{DIGITS}') == ('sha256', DIGITS)
    assert bb.hash_parse_prefix(f'0x{DIGITS[:6]}') == (None, DIGITS[:6])
    assert bb.hash_parse_prefix(f'0x{DIGITS}') == (None, DIGITS)


def test_parse_prefix_refuses_what_names_nothing():
    for refused in (f'0xsha256x{DIGITS[:5]}', f'0x{DIGITS[:5]}', f'0xsha256x{DIGITS}0', f'0x{DIGITS}0',
                    f'0xmd5x{DIGITS[:6]}', DIGITS, DIGITS[:6], f'sha256x{DIGITS[:6]}', '0x', '0xsha256x',
                    'sha256', '0xsha25'):
        assert bb.hash_parse_prefix(refused) is None, refused


def test_bare_hash_is_a_whole_id_or_digest_without_0x():
    assert bb.hash_is_bare(DIGITS)
    assert bb.hash_is_bare(f'sha256x{DIGITS}')
    for fine in (f'0xsha256x{DIGITS}', f'0x{DIGITS}', DIGITS[:12], 'helper', 'sha256', f'sha256x{DIGITS[:12]}'):
        assert not bb.hash_is_bare(fine), fine
