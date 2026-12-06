"""code_pretty: how long statements are broken over lines, layout by layout."""
import ast

import pytest

import bb

CASES = {
    'call': ("result = function_name(first_argument, *rest_arguments, key=value_of_key, **more_options)\n",
             "result = function_name(\n    first_argument,\n    *rest_arguments,\n    key=value_of_key,\n    **more_options,\n)\n"),
    'subscript tuple': ("x = data_frame[first_column_name, second_column_name, third_column_name]\n",
                        "x = data_frame[\n    first_column_name,\n    second_column_name,\n    third_column_name,\n]\n"),
    'lone subscript': ("x = data_frame[some_function_returning_a_key(first_argument, second_argument, third)]\n",
                       "x = data_frame[\n    some_function_returning_a_key(\n        first_argument,\n        second_argument,\n"
                       "        third,\n    )\n]\n"),
    'short subscript': ("x = a_rather_long_container_name_for_testing_purposes_only_here_yes[index + 1] + other_thing_here_x\n",
                        "x = (\n    a_rather_long_container_name_for_testing_purposes_only_here_yes[\n        index + 1\n    ]\n"
                        "    + other_thing_here_x\n)\n"),
    'list': ("values = [first_element_of_list, second_element_of_list, third_element_of_list, fourth]\n",
             "values = [\n    first_element_of_list,\n    second_element_of_list,\n    third_element_of_list,\n    fourth,\n]\n"),
    'set': ("values = {first_element_of_list, second_element_of_list, third_element_of_list, fourth}\n",
            "values = {\n    first_element_of_list,\n    second_element_of_list,\n    third_element_of_list,\n    fourth,\n}\n"),
    'list with a star stays': ("values = [first_element_of_list, *second_element_of_list, third_element_of_list, fourth]\n",
                               "values = [first_element_of_list, *second_element_of_list, third_element_of_list, fourth]\n"),
    'tuple': ("values = (first_element_of_list, second_element_of_list, third_element_of_list, fourth)\n",
              "values = (\n    first_element_of_list,\n    second_element_of_list,\n    third_element_of_list,\n    fourth,\n)\n"),
    'dict': ("values = {'first': first_element_of_list, 'second': second_element_of_list, **third_mapping}\n",
             "values = {\n    'first': first_element_of_list,\n    'second': second_element_of_list,\n    **third_mapping,\n}\n"),
    'list comprehension': ("values = [transform(element) for element in some_long_collection_name if element.ok and other]\n",
                           "values = [\n    transform(element)\n    for element in some_long_collection_name\n    if (element.ok and other)\n]\n"),
    'set comprehension': ("values = {transform(element) for element in some_long_collection_name if element.ok and other}\n",
                          "values = {\n    transform(element)\n    for element in some_long_collection_name\n    if (element.ok and other)\n}\n"),
    'generator': ("total = sum(transform(element) for element in some_long_collection_name if element.ok and other)\n",
                  "total = sum(\n    (\n        transform(element)\n        for element in some_long_collection_name\n"
                  "        if (element.ok and other)\n    ),\n)\n"),
    'dict comprehension': ("values = {key_function(item): value_function(item) for item in some_long_collection_name}\n",
                           "values = {\n    key_function(item): value_function(item)\n    for item in some_long_collection_name\n}\n"),
    'async comprehension': ("values = [transform(element) async for element in some_long_collection_name if element.ok_x]\n",
                            "values = [\n    transform(element)\n    async for element in some_long_collection_name\n    if element.ok_x\n]\n"),
    'conditional': ("label = first_long_value_name_here if some_long_condition_name_here else other_long_value_name\n",
                    "label = (\n    first_long_value_name_here\n    if some_long_condition_name_here\n    else other_long_value_name\n)\n"),
    'and': ("ok = first_long_condition_name_here and second_long_condition_name_here and third_condition\n",
            "ok = (\n    first_long_condition_name_here\n    and second_long_condition_name_here\n    and third_condition\n)\n"),
    'or': ("ok = first_long_condition_name_here or second_long_condition_name_here or third_condition_x\n",
           "ok = (\n    first_long_condition_name_here\n    or second_long_condition_name_here\n    or third_condition_x\n)\n"),
    'plus chain': ("text = first_long_string_name_here + second_long_string_name_here + third_string_name_here\n",
                   "text = (\n    first_long_string_name_here\n    + second_long_string_name_here\n    + third_string_name_here\n)\n"),
    'plus chain with looser operands': (
        "text = (first_long_name if cond_x else other_name) + (not second_long_name_here) + (a - b) + (c * d) + (e or f)\n",
        "text = (\n    (first_long_name if cond_x else other_name)\n    + (not second_long_name_here)\n    + (a - b)\n    + c * d\n    + (e or f)\n)\n"),
    'minus first in a plus chain': ("text = a_name_that_is_long - another_name_that_is_long + third_name_that_is_long_enough_x\n",
                                    "text = (\n    a_name_that_is_long - another_name_that_is_long\n    + third_name_that_is_long_enough_x\n)\n"),
    'called lambda': ("result = (lambda argument_name: argument_name + 1)(first_argument_value, second_argument_value, third_xx)\n",
                      "result = (lambda argument_name: argument_name + 1)(\n    first_argument_value,\n    second_argument_value,\n    third_xx,\n)\n"),
    'called boolean': ("result = (first_function_name or second_function_name)(first_argument_value, second_argument_value)\n",
                       "result = (first_function_name or second_function_name)(\n    first_argument_value,\n    second_argument_value,\n)\n"),
    'augmented': ("total += some_function_name(first_argument_value, second_argument_value, third_argument_value)\n",
                  "total += some_function_name(\n    first_argument_value,\n    second_argument_value,\n    third_argument_value,\n)\n"),
    'annotated': ("total: int = some_function_name(first_argument_value, second_argument_value, third_argument_x)\n",
                  "total: int = some_function_name(\n    first_argument_value,\n    second_argument_value,\n    third_argument_x,\n)\n"),
    'expression statement': ("print(some_function_name(first_argument_value), second_argument_value, third_argument_value_x)\n",
                             "print(\n    some_function_name(first_argument_value),\n    second_argument_value,\n    third_argument_value_x,\n)\n"),
    'attribute chain stays': ("value = some.very.long.attribute.chain.that.keeps.going.on.then.on.forever.method()\n",
                              "value = some.very.long.attribute.chain.that.keeps.going.on.then.on.forever.method()\n"),
    'multibyte text before': ("total = f('éééé', first_argument_value_long_enough, second_argument_value, third_argument_val)\n",
                              "total = f(\n    'éééé',\n    first_argument_value_long_enough,\n    second_argument_value,\n    third_argument_val,\n)\n"),
    'something after the value stays': (
        "total = f(first_argument_value_long_enough, second_argument_value, third_argument_val); x = 1\n",
        "total = f(first_argument_value_long_enough, second_argument_value, third_argument_val); x = 1\n"),
}


@pytest.mark.parametrize('name', CASES)
def test_a_statement_longer_than_the_width_is_broken_the_way_its_shape_says(name):
    source, expected = CASES[name]

    assert bb.code_pretty(source, 60) == expected
    assert ast.dump(ast.parse(bb.code_pretty(source, 60))) == ast.dump(ast.parse(source))


def test_return_inside_a_function_is_indented_with_it_and_a_short_line_is_left_alone():
    source = ('def f():\n    """A docstring that is much longer than the width of sixty characters, and so is kept."""\n'
              '    return some_function_name(first_argument_value, second_argument_value, third_argument_value)\n'
              '    return short(1)\n')

    assert bb.code_pretty(source, 60) == (
        'def f():\n    """A docstring that is much longer than the width of sixty characters, and so is kept."""\n'
        '    return some_function_name(\n        first_argument_value,\n        second_argument_value,\n'
        '        third_argument_value,\n    )\n    return short(1)\n')


def test_a_line_exactly_as_wide_as_the_width_is_not_broken_and_one_more_is():
    exact = 'x = f(' + 'a' * 20 + ', ' + 'b' * 20 + ')'
    assert len(exact) == 49
    assert bb.code_pretty(exact + '\n', 49) == exact + '\n'
    assert bb.code_pretty(exact + '\n', 48) == 'x = f(\n    ' + 'a' * 20 + ',\n    ' + 'b' * 20 + ',\n)\n'


def test_several_long_statements_are_all_broken_and_a_multiline_one_is_left_as_it_is():
    long = 'f(' + ', '.join(f'argument_number_{i}' for i in range(4)) + ')'
    source = f'first = {long}\nsecond = {long}\nthird = [\n    {long},\n]\n'

    pretty = bb.code_pretty(source, 60)

    assert pretty.count('\n') == 2 * 6 + 3 + 0 and pretty.endswith('third = [\n    ' + long + ',\n]\n')
    assert pretty.startswith('first = f(\n    argument_number_0,\n')
    assert '\nsecond = f(\n    argument_number_0,\n' in pretty


def test_source_that_does_not_parse_is_returned_as_it_was():
    broken = 'def f(:\n    return some_function_name(first_argument_value, second_argument_value, third_argument)\n'
    assert bb.code_pretty(broken, 60) == broken


def test_a_long_string_statement_is_a_docstring_and_a_bare_return_is_left_alone():
    assert bb.code_pretty('"""' + 'long ' * 30 + '"""\n', 60) == '"""' + 'long ' * 30 + '"""\n'
    assert bb.code_pretty('def f():\n    return   ' + ' ' * 70 + '\n', 60) == 'def f():\n    return   ' + ' ' * 70 + '\n'


def test_an_expression_is_measured_from_the_column_where_it_starts():
    node = ast.parse('f(aaaaaaaaaa, bbbbbbbbbb)').body[0].value  # 25 characters

    assert bb.code_pretty_expression(node, 0, 30) == 'f(aaaaaaaaaa, bbbbbbbbbb)'
    assert bb.code_pretty_expression(node, 0, 30, start=5) == 'f(aaaaaaaaaa, bbbbbbbbbb)'
    assert bb.code_pretty_expression(node, 0, 30, start=6) == 'f(\n    aaaaaaaaaa,\n    bbbbbbbbbb,\n)'
    assert bb.code_pretty_expression(node, 4, 30) == 'f(aaaaaaaaaa, bbbbbbbbbb)'
    assert bb.code_pretty_expression(node, 6, 30) == 'f(\n          aaaaaaaaaa,\n          bbbbbbbbbb,\n      )'
    assert bb.code_pretty_expression(node, 6, 30, start=0) == 'f(aaaaaaaaaa, bbbbbbbbbb)'
    assert bb.code_pretty_expression(node, 0, 25) == 'f(aaaaaaaaaa, bbbbbbbbbb)'
    assert bb.code_pretty_expression(node, 0, 24).startswith('f(\n')


def test_the_default_width_is_the_display_width():
    node = ast.parse('f(' + ', '.join(['a' * 20] * 4) + ')').body[0].value
    assert bb.code_pretty_expression(node, 0) == ast.unparse(node)
    wide = ast.parse('f(' + ', '.join(['a' * 20] * 5) + ')').body[0].value
    assert bb.code_pretty_expression(wide, 0) == 'f(\n' + ''.join(f"    {'a' * 20},\n" for _ in range(5)) + ')'
    assert bb.CODE_DISPLAY_WIDTH == 100


def test_empty_brackets_and_a_multiline_string_inside_stay_whole():
    long_name = 'n' * 70
    assert bb.code_pretty(f'x = {long_name}(), [], {{}}\n', 40) == f'x = (\n    {long_name}(),\n    [],\n    {{}},\n)\n'


def test_a_lone_subscript_child_gets_no_comma_and_stays_on_the_line_when_it_fits():
    base = 'table_with_a_long_name'
    lone = ast.parse(f"{base}[some_function_name(first_argument_value, second_argument_value)]").body[0].value
    assert bb.code_pretty_expression(lone, 0, 40) == (
        f'{base}[\n    some_function_name(\n        first_argument_value,\n        second_argument_value,\n    )\n]')
    tight = ast.parse(f'{base}[index_value_xy]').body[0].value  # 38 characters
    assert bb.code_pretty_expression(tight, 0, 38) == f'{base}[index_value_xy]'
    # starting far right the whole does not fit, but the child still fits after the name: kept on its line
    assert bb.code_pretty_expression(tight, 0, 38, start=5) == f'{base}[index_value_xy]'
    assert bb.code_pretty_expression(tight, 0, 37, start=5) == f'{base}[\n    index_value_xy\n]'


def test_a_statement_over_several_lines_is_left_as_written_even_when_its_first_line_is_long():
    source = 'x = some_function_name(first_argument_value, second_argument_value,\n                       third_argument_value)\n'
    assert bb.code_pretty(source, 40) == source


def test_a_bare_return_with_a_long_comment_is_left_alone():
    source = 'def f():\n    return  # ' + 'c' * 80 + '\n'
    assert bb.code_pretty(source, 40) == source
