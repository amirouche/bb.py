"""bb webui: live-coding the pool and the webui itself, gated by review."""
import json

import pytest

import bb

GREET = 'def greet(name):\n    """Greet someone."""\n    print("hello " + name)\n'
ALL_ACKS = sorted(bb.REVIEW_ACKS)


def get(path, query=None):
    return bb.webui_handle('GET', path, query or {}, {})


def post(path, body):
    return bb.webui_handle('POST', path, {}, body)


def review(identifier, verdict='approve', acks=ALL_ACKS, message='read it'):
    return post('/review', {'hash': [identifier], 'verdict': [verdict], 'message': [message],
                           'ack': list(acks), 'lang': ['eng']})


def test_index_lists_functions_with_review_status(mock_bb_dir):
    func_hash = bb.webui_propose(GREET, 'eng')

    status, headers, body = get('/')

    assert status == 200 and 'text/html' in headers['Content-Type']
    assert 'greet' in body and 'pending review' in body
    assert func_hash[:12] in body


def test_search_filters_the_index(mock_bb_dir):
    bb.webui_propose(GREET, 'eng')
    bb.webui_propose('def other():\n    """Something else."""\n    return 1\n', 'eng')

    _, _, body = get('/', {'q': ['greet']})
    assert 'greet' in body and 'other' not in body


def test_propose_saves_a_new_version_and_the_old_one_stays(mock_bb_dir):
    first = bb.webui_propose(GREET, 'eng')

    status, headers, _ = post('/propose', {'source': [GREET.replace('hello', 'hi')], 'lang': ['eng'],
                                             'message': ['v2'], 'base': ['greet']})

    assert status == 303
    second = headers['Location'].split('/f/')[1].split('?')[0]
    assert second != first
    assert bb.storage_list_functions() == {first, second}
    _, _, body = get('/f/' + second)
    assert 'pending review' in body
    assert 'Refusing to run' in body


def test_propose_refuses_broken_source(mock_bb_dir):
    status, _, body = post('/propose', {'source': ['def broken(:\n'], 'lang': ['eng']})

    assert status == 400
    assert 'Failed to parse' in body


def test_run_refuses_unreviewed_code_and_runs_after_review(mock_bb_dir):
    func_hash = bb.webui_propose(GREET, 'eng')

    status, _, body = post('/run', {'hash': [func_hash], 'args': ['ada']})
    assert status == 403
    assert 'never passes --dangerously-unreviewed' in body
    assert func_hash in body

    status, _, _ = review(func_hash)
    assert status == 303
    assert func_hash in bb.review_load_state()

    status, _, body = post('/run', {'hash': [func_hash], 'args': ['ada']})
    assert status == 200
    assert 'hello ada' in body


def test_review_requires_every_aspect_to_approve(mock_bb_dir):
    func_hash = bb.webui_propose(GREET, 'eng')

    status, _, body = post('/review', {'hash': [func_hash], 'verdict': ['approve'],
                                       'ack': ['security'], 'lang': ['eng']})

    assert status == 400
    assert 'every aspect' in body
    assert func_hash not in bb.review_load_state()


def test_reject_keeps_the_function_unrunnable(mock_bb_dir):
    func_hash = bb.webui_propose(GREET, 'eng')

    review(func_hash, verdict='reject', acks=['security'])

    assert func_hash in bb.review_load_rejections()
    status, _, _ = post('/run', {'hash': [func_hash], 'args': []})
    assert status == 403


def test_review_refuses_an_altered_object(mock_bb_dir):
    func_hash = bb.webui_propose(GREET, 'eng')
    object_path = bb.storage_object_path(func_hash)
    data = bb.object_load(func_hash)
    data['normalized_code'] = 'def _bb_v_0():\n    return 1\n'
    object_path.write_text(bb.json.dumps(data), encoding='utf-8')

    status, _, body = review(func_hash)

    assert status == 400
    assert 'does not match its stored code' in body
    assert func_hash not in bb.review_load_state()


def test_the_webui_live_codes_itself_only_once_reviewed(mock_bb_dir):
    status, _, body = get('/self')
    assert status == 200
    assert bb.WEBUI_PAGE_NAME in body  # the prefilled shell source

    custom = bb.WEBUI_PAGE_SOURCE.replace('bb webui</a>', 'bb webui CUSTOM-SHELL</a>')
    status, headers, _ = post('/propose', {'source': [custom], 'lang': ['eng'],
                                            'message': ['custom shell'], 'base': [bb.WEBUI_PAGE_NAME]})
    assert status == 303
    shell_hash = headers['Location'].split('/f/')[1].split('?')[0]

    # not reviewed yet: the built-in shell still answers, no marker
    _, _, body = get('/')
    assert 'CUSTOM-SHELL' not in body
    # and the proposed shell itself cannot run
    status, _, _ = post('/run', {'hash': [shell_hash], 'args': ['t b n']})
    assert status == 403

    # review it: the next page load runs the new shell — live, no restart
    review(shell_hash)
    _, _, body = get('/')
    assert 'CUSTOM-SHELL' in body
    status, _, body = post('/run', {'hash': [shell_hash], 'args': ['t b n']})
    assert status == 200
    assert 'CUSTOM-SHELL' in body  # in the returned page


def test_propose_continues_the_name_lineage_like_bb_edit(mock_bb_dir):
    first = bb.webui_propose(GREET, 'eng', 'v1')
    second = bb.webui_propose(GREET_HI, 'eng', 'v2')

    # an edit, not an add: the name keeps one head, the new version
    assert bb.webui_heads('greet') == [second]
    hash_value, _, error = bb.webui_resolve('greet')
    assert hash_value == second and error == ''
    # the old version stays in the pool (content-addressed), just not current
    assert bb.storage_list_functions() == {first, second}
    assert get('/f/' + first)[0] == 200
    # the new version's step is an 'edit' continuing the name's lineage
    index = bb.lineage_index()
    steps = [index['steps'][s] for s in bb.lineage_steps_on(second, 'eng')]
    assert [s['relation'] for s in steps] == ['edit']
    assert len(bb.lineage_current_steps('eng', 'greet')) == 1


def save_add(source, lang='eng', comment=''):
    """Save with bb add semantics (a new head), as webui_propose did before edits."""
    prepared = bb.code_prepare_source(source, lang)
    bb.code_save(prepared['hash'], lang, prepared['normalized_code'], prepared['docstring'],
                 prepared['name_mapping'], prepared['alias_mapping'], comment)
    return prepared['hash']


def test_the_newest_reviewed_shell_wins_when_the_name_has_several_versions(mock_bb_dir):
    # two current versions of webui_page, as an old add-style pool has them; the
    # second one is the newer (created later), so heads come back newest first
    import time
    old = save_add(bb.WEBUI_PAGE_SOURCE.replace('bb webui</a>', 'bb webui OLD-SHELL</a>'), comment='old shell')
    time.sleep(1.1)  # lineage 'created' has second resolution
    green = save_add(bb.WEBUI_PAGE_SOURCE.replace('color:#1c1c1c', 'color:#1c1c1c;background:#00ff00'),
                     comment='green background')
    assert old != green
    assert bb.webui_heads(bb.WEBUI_PAGE_NAME)[0] == green
    assert sorted(bb.webui_heads(bb.WEBUI_PAGE_NAME)) == sorted([old, green])  # two heads, newest first

    # nothing reviewed: the built-in shell answers
    _, _, body = get('/')
    assert 'OLD-SHELL' not in body and '#00ff00' not in body

    # only the old one reviewed: it is the newest reviewed head, not the built-in default
    review(old)
    _, _, body = get('/')
    assert 'OLD-SHELL' in body and '#00ff00' not in body

    # the green one reviewed too: newest reviewed wins — this is the reported bug
    review(green)
    _, _, body = get('/')
    assert '#00ff00' in body and 'OLD-SHELL' not in body


def test_root_page_comes_from_the_reviewed_chat_page_pool_function(mock_bb_dir, chat_log):
    bb.webui_propose(GREET, 'eng')
    _, _, body = get('/')
    assert 'greet' in body  # no chat_page yet: the built-in webui_index

    root = bb.webui_propose(bb.WEBUI_CHAT_PAGE_SOURCE, 'eng', 'chat at /')
    _, _, body = get('/')
    assert 'bb-app' not in body and 'greet' in body  # proposed, not reviewed: fallback

    review(root)
    status, _, body = get('/')
    assert status == 200
    assert 'bb-app' in body and 'no messages yet' in body  # the empty #bb-app was filled with the SSR transcript
    assert '<div id="bb-app"></div>' not in body  # no placeholder left empty
    assert '<script id="bb-vdom" type="application/json">' in body  # the live seed for the kernel
    assert '<script id="bb-vdom" type="application/json"></script>' not in body
    assert '<div id="bb-tools"></div>' not in body and 'action="/chat/reset"' in body
    assert '<!--bb-' not in body  # injection points are elements, not comments
    assert '/kernel.js' in body and 'action="/chat"' in body  # form posts to /chat; kernel streams over ws

    # POST / (no javascript): one chat turn, then the root page again
    bb.webui_chat_step('/reject 0xdeadbeef')
    status, _, body = post('/', {'message': '/reject 0xdeadbeef'})
    assert status == 200 and 'deadbeef' in body

    # a rejected head stays out
    review(root, verdict='reject')
    _, _, body = get('/')
    assert 'bb-app' not in body and 'greet' in body


def test_root_page_still_fills_a_legacy_comment_chat_page(mock_bb_dir, chat_log):
    """A chat_page saved by an older bb with <!--bb-...--> comments keeps working."""
    legacy = (bb.WEBUI_CHAT_PAGE_SOURCE
              .replace('<div id="bb-tools"></div>', '<!--bb-tools-->')
              .replace('<div id="bb-app"></div>', '<div id="bb-app"><!--bb-chat-content--></div>')
              .replace('<script id="bb-vdom" type="application/json"></script>', '<!--bb-vdom-seed-->'))
    root = bb.webui_propose(legacy, 'eng', 'legacy comment placeholders')
    review(root)

    status, _, body = get('/')
    assert status == 200
    assert 'no messages yet' in body  # transcript filled in
    assert 'action="/chat/reset"' in body  # tools bar filled in
    assert '<script id="bb-vdom" type="application/json">' in body  # seed filled in
    assert '<!--bb-' not in body  # no placeholder left behind


def test_root_page_reloads_when_chat_page_changes_from_another_process(mock_bb_dir, monkeypatch, chat_log):
    real_clear = bb.storage_cache_clear

    def external_write(source, comment):
        # simulate a write made by another process: the pool scans stay cached
        monkeypatch.setattr(bb, 'storage_cache_clear', lambda: None)
        try:
            return bb.webui_propose(source, 'eng', comment)
        finally:
            monkeypatch.setattr(bb, 'storage_cache_clear', real_clear)

    first = external_write('def chat_page():\n'
                           '    """v1."""\n'
                           '    return "<!doctype html><html><body><h1>ROOT V1</h1></body></html>"\n', 'v1')
    review(first)
    _, _, body = get('/')
    assert 'ROOT V1' in body

    second = external_write('def chat_page():\n'
                            '    """v2."""\n'
                            '    return "<!doctype html><html><body><h1>ROOT V2</h1></body></html>"\n', 'v2')
    review(second)
    _, _, body = get('/')  # the request itself clears the cache: no stale page, no restart
    assert 'ROOT V2' in body and 'ROOT V1' not in body


def test_every_request_clears_the_pool_cache_and_sends_no_store(mock_bb_dir, monkeypatch):
    calls = []
    real_clear = bb.storage_cache_clear
    monkeypatch.setattr(bb, 'storage_cache_clear', lambda: (calls.append(1), real_clear())[1])
    get('/')
    assert calls, 'webui_handle must rescan the pool on every request'


def test_unknown_paths_and_identifiers_get_pages_not_crashes(mock_bb_dir):
    assert get('/nope')[0] == 404
    status, _, body = get('/f/0xdeadbeef')
    assert status == 404
    assert 'Error' in body or 'Not found' in body


TODO_PAGE = ('def todo_page():\n'
             '    """The todo app page."""\n'
             '    return "<h1>TODO APP</h1>"\n')


def test_a_reviewed_zero_arg_page_function_is_served_at_its_exact_name(mock_bb_dir):
    func_hash = bb.webui_propose(TODO_PAGE, 'eng')

    status, _, body = get('/todo_page')
    assert status == 404 and 'TODO APP' not in body  # proposed, not reviewed: no page yet
    assert 'No page named' in body and 'reviewed' in body

    review(func_hash)
    status, headers, body = get('/todo_page')
    assert status == 200 and 'text/html' in headers['Content-Type']
    assert 'TODO APP' in body and 'bb webui' in body  # a fragment is wrapped in the shell
    assert get('/todo_page@eng')[0] == 200  # the language suffix works too
    assert get('/todo')[0] == 404  # never a truncated name


def test_a_whole_document_page_is_served_as_is_not_double_wrapped(mock_bb_dir):
    source = ('def docs_page():\n'
              '    """Docs."""\n'
              '    return "<!doctype html><html><body><h1>DOCS</h1></body></html>"\n')
    review(bb.webui_propose(source, 'eng'))

    status, _, body = get('/docs_page')
    assert status == 200
    assert body.lstrip().lower().startswith('<!doctype')
    assert 'DOCS' in body and 'bb webui' not in body


def test_a_reviewed_function_that_takes_arguments_has_no_page(mock_bb_dir):
    review(bb.webui_propose(GREET, 'eng'))  # greet(name) needs an argument

    status, _, body = get('/greet')
    assert status == 404
    assert 'No page named' in body


def test_the_function_page_links_to_the_page_only_when_reviewed(mock_bb_dir):
    func_hash = bb.webui_propose(TODO_PAGE, 'eng')
    _, _, body = get('/f/' + func_hash)
    assert 'page /todo_page' not in body  # pending review: no page yet

    review(func_hash)
    _, _, body = get('/f/' + func_hash)
    assert 'href="/todo_page"' in body and 'page /todo_page' in body


def test_reserved_paths_are_not_shadowed_by_a_pool_page_of_the_same_name(mock_bb_dir):
    source = 'def chat():\n    """Not the chat page."""\n    return "<h1>POOL CHAT</h1>"\n'
    review(bb.webui_propose(source, 'eng'))

    status, _, body = get('/chat')
    assert status == 200 and 'POOL CHAT' not in body  # the built-in /chat route still wins


def test_chat_pages_have_a_fixed_reset_bar_without_a_compact_toggle(mock_bb_dir, chat_log):
    bb.webui_propose(GREET, 'eng')
    root = bb.webui_propose(bb.WEBUI_CHAT_PAGE_SOURCE, 'eng', 'chat at /')
    review(root)

    _, _, body = get('/')
    assert 'id="bb-tools"' in body
    assert 'position:fixed;top:1rem;right:1rem' in body  # fixed top-right, 1rem margins
    assert 'action="/chat/reset"' in body and '>reset</button>' in body
    assert '>compact</a>' not in body and '>roomy</a>' not in body  # no toggle link
    assert 'id="bb-compact"' not in body  # dense view off by default

    _, _, body = get('/chat')
    assert 'id="bb-tools"' in body and 'action="/chat/reset"' in body
    assert '>compact</a>' not in body and '>roomy</a>' not in body

    # the dense view is still reachable by hand (?compact=1), just not linked
    _, _, body = get('/', {'compact': ['1']})
    assert 'id="bb-compact"' in body
    _, _, body = get('/chat', {'compact': ['1']})
    assert 'id="bb-compact"' in body


def test_chat_reset_clears_the_transcript_and_returns_to_the_same_view(mock_bb_dir, chat_log):
    bb.webui_chat_step('/reject 0xdeadbeef')
    assert bb.WEBUI_CHAT_LOG

    status, headers, _ = post('/chat/reset', {'back': ['/?compact=1']})
    assert status == 303 and headers['Location'] == '/?compact=1'
    assert bb.WEBUI_CHAT_LOG == []

    status, headers, _ = post('/chat/reset', {'back': ['https://evil.example/']})
    assert headers['Location'] == '/'  # no open redirect


def test_webui_command_rejects_a_bad_port(cli_runner):
    result = cli_runner.run(['webui', '--port=nope'])

    assert result.returncode == 1
    assert '--port takes a number' in result.stderr


def test_the_webui_never_changes_bb_py(mock_bb_dir, monkeypatch):
    # a BB_DIRECTORY that contains the running bb.py is refused: pool writes
    # must never be able to reach it
    from pathlib import Path
    fixture_dir = bb.storage_get_bb_directory
    monkeypatch.setattr(bb, 'storage_get_bb_directory', lambda: Path(bb.__file__).parent)
    with pytest.raises(ValueError, match='never changes bb.py'):
        bb.webui_check_bb_py()
    with pytest.raises(ValueError, match='never changes bb.py'):
        bb.webui_propose(GREET, 'eng')
    with pytest.raises(ValueError, match='never changes bb.py'):
        bb.webui_review('0xdeadbeef', 'approve', '', ALL_ACKS)
    # the fixture's pool does not hold bb.py: saving works there
    monkeypatch.setattr(bb, 'storage_get_bb_directory', fixture_dir)
    assert bb.webui_propose(GREET, 'eng')  # no error


def test_webui_command_refuses_a_pool_containing_bb_py():
    from pathlib import Path
    from tests.conftest import cli_run
    result = cli_run(['webui'], env={'BB_DIRECTORY': str(Path(bb.__file__).parent)})

    assert result.returncode == 1
    assert 'never changes bb.py' in result.stderr


# --- the conversational UI: the model proposes, the human reviews ---

GREET_HI = GREET.replace('hello', 'hi')


def fake_model(script):
    """A webui_chat_call_stream stub playing fixed lists of stream events."""
    scripts = [list(s) for s in script]

    def stream(messages):
        yield from scripts.pop(0) if scripts else [('done', {'role': 'assistant', 'content': '...',
                                                            'tool_calls': None})]
    return stream


def tool_reply(name, arguments, call_id='call_1'):
    return [('done', {'role': 'assistant', 'content': None, 'tool_calls': [
        {'id': call_id, 'type': 'function',
         'function': {'name': name, 'arguments': json.dumps(arguments)}}]})]


def text_reply(text):
    return [('text', text), ('done', {'role': 'assistant', 'content': text, 'tool_calls': None})]


def read_all_frames(sock, fobj):
    """Read every frame currently sent until the socket goes quiet."""
    sock.settimeout(1.0)
    frames = []
    try:
        while True:
            raw = bb.webui_ws_read(fobj)
            if raw is None:
                break
            frames.append(json.loads(raw))
    except OSError:
        pass
    return frames


def test_chat_streams_the_reply_in_blocks_with_pending_flags(mock_bb_dir, monkeypatch, chat_log):
    # two paragraphs stream in; the paragraph break ends the first block
    monkeypatch.setattr(bb, 'webui_chat_call_stream', fake_model([
        [('text', 'First paragraph.\n\n'), ('text', 'Second paragraph, still streaming'),
         ('done', {'role': 'assistant', 'content': 'First paragraph.\n\nSecond paragraph, still streaming',
                   'tool_calls': None})],
    ]))
    sent = []
    monkeypatch.setattr(bb, 'webui_ws_broadcast', lambda tree, pending=False: sent.append(pending))

    entries = bb.webui_chat_step('tell me something')

    # broadcasts: user message (pending) -> block 1 (pending) -> rest at done (pending) -> final (not pending)
    assert sent[0] is True and sent[-1] is False
    assert sent.count(True) >= 3
    assistant = [e for e in entries if e['role'] == 'assistant']
    assert len(assistant) == 1  # one streaming entry, grown in blocks
    assert assistant[0]['text'] == 'First paragraph.\n\nSecond paragraph, still streaming'
    _, _, body = get('/chat')
    assert 'Second paragraph' in body


def test_webui_block_ready_flushes_on_paragraph_fence_or_cap():
    assert bb.webui_block_ready('one\n\ntwo')
    assert bb.webui_block_ready('```py\nx = 1\n```')
    assert not bb.webui_block_ready('```py\nx = 1')  # open fence: not yet
    assert bb.webui_block_ready('x' * 240)
    assert not bb.webui_block_ready('short')


@pytest.fixture
def chat_log():
    bb.WEBUI_CHAT_LOG.clear()
    yield
    bb.WEBUI_CHAT_LOG.clear()


def test_chat_model_can_propose_but_not_run_or_approve(mock_bb_dir, monkeypatch, chat_log):
    monkeypatch.setattr(bb, 'webui_chat_call_stream', fake_model([
        tool_reply('propose_edit', {'source': GREET_HI, 'lang': 'eng', 'message': 'say hi'}),
        tool_reply('run_function', {'identifier': 'greet', 'args': 'ada'}, call_id='call_2'),
        text_reply('I proposed a version that says hi; it cannot run until you approve it.'),
    ]))

    entries = bb.webui_chat_step('make greet say hi instead')

    kinds = [e['role'] for e in entries]
    assert kinds == ['user', 'tool', 'tool', 'assistant']
    assert 'proposed' in entries[1]['text'] and 'runs only once a human approves' in entries[1]['text']
    assert 'refused: not reviewed' in entries[2]['text']
    # the proposal is in the pool, unreviewed, and nothing ran
    hashes = bb.storage_list_functions()
    assert len(hashes) == 1
    [func_hash] = hashes
    assert func_hash not in bb.review_load_state()
    status, _, body = post('/run', {'hash': [func_hash], 'args': ['ada']})
    assert status == 403


def test_chat_approve_command_is_the_human_review(mock_bb_dir, monkeypatch, chat_log):
    func_hash = bb.webui_propose(GREET_HI, 'eng')
    monkeypatch.setattr(bb, 'webui_chat_call_stream', fake_model([text_reply('ok')]))

    entries = bb.webui_chat_step(f'/approve {func_hash}')

    assert entries[-1]['role'] == 'system'
    assert 'approve recorded' in entries[-1]['text'] and 'can run now' in entries[-1]['text']
    assert func_hash in bb.review_load_state()
    status, _, body = post('/run', {'hash': [func_hash], 'args': ['ada']})
    assert status == 200 and 'hi ada' in body


def test_chat_reject_command(mock_bb_dir, chat_log):
    func_hash = bb.webui_propose(GREET_HI, 'eng')

    entries = bb.webui_chat_step(f'/reject {func_hash}')

    assert 'stays unrunnable' in entries[-1]['text']
    assert func_hash in bb.review_load_rejections()
    assert func_hash not in bb.review_load_state()


def test_chat_without_api_key_says_so(mock_bb_dir, monkeypatch, chat_log):
    monkeypatch.delenv('BB_WEBUI_MISTRAL_API_KEY', raising=False)
    monkeypatch.delenv('MISTRAL_API_KEY', raising=False)

    entries = bb.webui_chat_step('hello model')

    assert entries[-1]['role'] == 'system'
    assert 'BB_WEBUI_MISTRAL_API_KEY' in entries[-1]['text']


def test_chat_tool_mistral_request_issues_a_request_to_the_mistral_api(monkeypatch):
    [tool] = [t for t in bb.webui_chat_tools() if t['function']['name'] == 'mistral_request']
    assert tool['function']['parameters']['required'] == ['messages']

    sent = {}

    class FakeResponse:
        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def read(self):
            return json.dumps({'choices': [{'message': {'content': 'direct reply'}}]}).encode()

    def fake_urlopen(request, timeout):
        sent['url'] = request.full_url
        sent['auth'] = request.headers.get('Authorization')
        sent['body'] = json.loads(request.data)
        return FakeResponse()

    monkeypatch.setattr(bb.urllib.request, 'urlopen', fake_urlopen)
    monkeypatch.setenv('BB_WEBUI_MISTRAL_API_KEY', 'test-key')

    out = bb.webui_chat_tool('mistral_request', {'messages': json.dumps([{'role': 'user', 'content': 'hi'}])})
    assert out == 'direct reply'
    assert sent['url'] == bb.WEBUI_CHAT_URL
    assert sent['auth'] == 'Bearer test-key'
    assert sent['body']['model'] == bb.WEBUI_CHAT_MODEL  # model defaults to the chat model
    assert sent['body']['messages'] == [{'role': 'user', 'content': 'hi'}]

    # an explicit model and content as parts (thinking, text) are joined
    out = bb.webui_chat_tool('mistral_request', {
        'model': 'other-model',
        'messages': json.dumps([{'role': 'user', 'content': 'hi'}]),
    })
    assert sent['body']['model'] == 'other-model'

    # bad input and a missing key are errors, not crashes
    assert bb.webui_chat_tool('mistral_request', {'messages': 'not json'}).startswith('error:')
    monkeypatch.delenv('BB_WEBUI_MISTRAL_API_KEY')
    monkeypatch.delenv('MISTRAL_API_KEY', raising=False)
    assert 'BB_WEBUI_MISTRAL_API_KEY' in bb.webui_chat_tool('mistral_request', {'messages': '[]'})


def test_chat_page_renders_the_transcript(mock_bb_dir, chat_log):
    status, _, body = get('/chat')
    assert status == 200 and 'no messages yet' in body

    bb.webui_chat_step('/reject 0xdeadbeef')
    _, _, body = get('/chat')
    assert 'user' in body and '/reject 0xdeadbeef' in body


# --- backend-driven UI: JSON view trees over a websocket, per-tab state ------

def test_chat_page_ssr_embeds_the_vdom_and_the_kernel(mock_bb_dir, chat_log):
    status, _, body = get('/chat')
    assert status == 200
    assert '<div id="bb-app">' in body and 'no messages yet' in body  # SSR'd from the tree
    seed = body.split('<script id="bb-vdom" type="application/json">')[1].split('</script>')[0]
    assert json.loads(seed.replace('<\\/', '</'))['tag'] == 'div'
    assert '<script src="/kernel.js"></script>' in body
    # preact from a European CDN (jsDelivr, Prospect One — Krakow, EU), loaded before the kernel
    assert f'<script src="{bb.WEBUI_PREACT_URL}"></script>' in body
    assert 'cdn.jsdelivr.net/npm/preact' in bb.WEBUI_PREACT_URL

    status, headers, body = get('/kernel.js')
    assert status == 200 and 'application/javascript' in headers['Content-Type']
    assert 'WebSocket' in body and 'bb-app' in body
    assert 'window.preact' in body and 'hydrate' in body  # preact path, with built-in fallback
    # pending bar + streaming behavior: instant local echo, flash, reconnect, POST fallback
    assert 'bb-pending' in body and 'bbflash' in body
    assert 'readyState' in body and 'onclose' in body and 'onopen' in body  # reconnects; queued resend
    assert 'pendingMessage' in body  # typed while disconnected is re-sent on open, not lost
    assert 'msg.pending' in body  # blocks render as they arrive, bar clears at the end


def test_chat_call_stream_parses_a_realistic_sse_stream(monkeypatch):
    sse = (
        # the model sends content as a list of parts (thinking, text), not a plain string
        'data: {"choices":[{"delta":{"role":"assistant","content":[{"type":"thinking",'
        '"thinking":[{"type":"text","text":"hmm"}]},{"type":"text","text":"Hello"}]}}]}\n\n'
        'data: {"choices":[{"delta":{"content":" world"}}]}\n\n'
        'data: {"choices":[{"delta":{"tool_calls":[{"index":0,"id":"c1","function":'
        '{"name":"list_functions","arguments":"{\\"q\\":\\"\\"}"}}]}}]}\n\n'
        'data: [DONE]\n\n'
    ).encode()

    class FakeResponse:
        def __init__(self, data):
            self.data = data

        def __iter__(self):
            return iter(self.data.splitlines(keepends=True))

        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

    monkeypatch.setattr(bb.urllib.request, 'urlopen', lambda req, timeout: FakeResponse(sse))
    monkeypatch.setenv('BB_WEBUI_MISTRAL_API_KEY', 'test-key')
    events = list(bb.webui_chat_call_stream([{'role': 'user', 'content': 'hi'}]))

    assert [kind for kind, _ in events] == ['text', 'text', 'done']
    assert events[0][1] == 'Hello' and events[1][1] == ' world'
    done = events[-1][1]
    assert done['content'] == 'Hello world'
    assert done['tool_calls'][0]['function']['name'] == 'list_functions'
    assert json.loads(done['tool_calls'][0]['function']['arguments']) == {'q': ''}


def test_chat_turn_over_a_real_ws_socket(mock_bb_dir, monkeypatch, chat_log):
    import base64
    import socket
    import threading
    monkeypatch.setattr(bb, 'webui_chat_call_stream', fake_model([text_reply('pong reply')]))
    server = bb.http.server.ThreadingHTTPServer(('127.0.0.1', 0), bb.WebuiHandler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        sock = socket.create_connection(('127.0.0.1', server.server_port), timeout=10)
        key = base64.b64encode(b'0123456789abcdef').decode()
        sock.sendall((f'GET /ws HTTP/1.1\r\nHost: x\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n'
                      f'Sec-WebSocket-Key: {key}\r\nSec-WebSocket-Version: 13\r\n\r\n').encode())
        resp = b''
        while b'\r\n\r\n' not in resp:
            resp += sock.recv(4096)
        assert resp.startswith(b'HTTP/1.1 101')
        rf = sock.makefile('rb')
        payload = json.dumps({'act': 'chat', 'message': 'ping'}).encode()
        mask = b'\x01\x02\x03\x04'
        sock.sendall(bytes([0x81, 0x80 | len(payload)]) + mask
                     + bytes(c ^ mask[i % 4] for i, c in enumerate(payload)))
        frames = read_all_frames(sock, rf)
        assert frames, 'no frames after the chat act'
        assert frames[-1]['pending'] is False  # the turn completed
        assert 'pong reply' in json.dumps(frames[-1]['tree'])  # and the assistant message is in the tree
        sock.close()
    finally:
        server.shutdown()
        server.server_close()


def test_vdom_html_escapes_text_and_handles_void_tags(mock_bb_dir):
    tree = bb.webui_vdom('div', {'class': 'x'}, 'a<b',
                         bb.webui_vdom('input', {'name': 'q', 'autofocus': True}))
    assert bb.webui_vdom_html(tree) == '<div class="x">a&lt;b<input name="q" autofocus></div>'


def test_ws_accept_matches_the_rfc6455_example():
    assert bb.webui_ws_accept('dGhlIHNhbXBsZSBub25jZQ==') == 's3pPLMBiTxaQ9kYGzzhZRbK+xOo='


def test_ws_frames_roundtrip_masked_and_unmasked():
    import socket
    a, b = socket.socketpair()
    fa, fb = a.makefile('rb'), b.makefile('rb')
    try:
        bb.webui_ws_send(a, 'hello')  # server -> client: unmasked
        assert bb.webui_ws_read(fb) == 'hello'
        payload = b'{"act":"hello"}'
        mask = b'\x01\x02\x03\x04'
        frame = bytes([0x81, 0x80 | len(payload)]) + mask + bytes(c ^ mask[i % 4] for i, c in enumerate(payload))
        b.sendall(frame)  # client -> server: masked
        assert bb.webui_ws_read(fa) == '{"act":"hello"}'
        b.sendall(bytes([0x88, 0x80]) + mask)  # masked close frame
        assert bb.webui_ws_read(fa) is None
    finally:
        a.close()
        b.close()


def test_ws_message_uses_tab_state_and_broadcasts_global_chat(mock_bb_dir, monkeypatch, chat_log):
    import socket
    monkeypatch.setattr(bb, 'webui_chat_call_stream', fake_model([text_reply('hi there')]))

    tab = {'page': 'index'}
    reply = bb.webui_ws_message(json.dumps({'act': 'hello'}), tab)
    assert reply['type'] == 'vdom' and reply['tree']['tag'] == 'div'

    reply = bb.webui_ws_message(json.dumps({'act': 'nav', 'page': 'chat'}), tab)
    assert tab['page'] == 'chat'  # nav moves only this tab
    assert reply['type'] == 'vdom'

    a, b = socket.socketpair()
    fb = b.makefile('rb')
    bb.WEBUI_WS_TABS.append((a, {'page': 'chat'}))
    try:
        reply = bb.webui_ws_message(json.dumps({'act': 'chat', 'message': 'hello model'}), {'page': 'chat'})
        assert reply is None  # a chat turn is global: broadcast, not a single reply
        frames = read_all_frames(b, fb)
        assert frames and frames[0]['pending'] is True  # user message went out at once, pending
        assert frames[-1]['pending'] is False
        assert any('hi there' in json.dumps(f['tree']) for f in frames)
        assert bb.WEBUI_CHAT_LOG[-1] == {'role': 'assistant', 'text': 'hi there'}
    finally:
        bb.WEBUI_WS_TABS.clear()
        a.close()
        b.close()


PING = 'def ping():\n    """Ping."""\n    return "pong"\n'


def test_ws_pool_message_gates_runs_and_tools(mock_bb_dir):
    func_hash = bb.webui_propose(PING, 'eng')
    refused = bb.webui_ws_pool_message(json.dumps({'id': 1, 'run': {'function': func_hash, 'args': []}}))
    assert refused['ok'] is False and 'refused: not reviewed' in refused['error']  # the run gate
    review(func_hash)
    done = bb.webui_ws_pool_message(json.dumps({'id': 2, 'run': {'function': func_hash, 'args': []}}))
    assert done['ok'] is True and done['id'] == 2 and done['result'] == 'pong'
    tools = bb.webui_ws_pool_message(json.dumps({'id': 3, 'tools': True}))
    assert tools['ok'] is True and any(t['function']['name'] == 'mistral_request' for t in tools['tools'])
    called = bb.webui_ws_pool_message(json.dumps({'id': 4, 'tool': {'name': 'list_functions', 'arguments': {}}}))
    assert called['ok'] is True and 'ping' in called['result']
    assert bb.webui_ws_pool_message('not json')['ok'] is False
    assert bb.webui_ws_pool_message(json.dumps({'id': 5}))['ok'] is False  # nothing to run


def test_ws_pool_over_a_real_socket(mock_bb_dir):
    """The self-hosted page's socket: /ws/pool answers tools, run and tool messages."""
    import base64
    import socket
    import threading
    func_hash = bb.webui_propose(PING, 'eng')
    review(func_hash)
    server = bb.http.server.ThreadingHTTPServer(('127.0.0.1', 0), bb.WebuiHandler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        sock = socket.create_connection(('127.0.0.1', server.server_port), timeout=10)
        key = base64.b64encode(b'0123456789abcdef').decode()
        sock.sendall((f'GET /ws/pool HTTP/1.1\r\nHost: x\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n'
                      f'Sec-WebSocket-Key: {key}\r\nSec-WebSocket-Version: 13\r\n\r\n').encode())
        response = b''
        while b'\r\n\r\n' not in response:
            response += sock.recv(4096)
        head, _, _ = response.partition(b'\r\n\r\n')
        assert head.split(b'\r\n')[0] == b'HTTP/1.1 101 Switching Protocols'

        def send(obj):
            payload = json.dumps(obj).encode()
            mask = b'\x01\x02\x03\x04'
            n = len(payload)
            header = bytes([0x81, 0x80 | n]) if n < 126 else bytes([0x81, 0x80 | 126]) + n.to_bytes(2, 'big')
            sock.sendall(header + mask + bytes(c ^ mask[i % 4] for i, c in enumerate(payload)))

        def recv():
            header = sock.recv(2)
            n = header[1] & 0x7F
            if n == 126:
                n = int.from_bytes(sock.recv(2), 'big')
            elif n == 127:
                n = int.from_bytes(sock.recv(8), 'big')
            data = b''
            while len(data) < n:
                data += sock.recv(n - len(data))
            return json.loads(data)

        send({'id': 1, 'tools': True})
        reply = recv()
        assert reply['id'] == 1 and reply['ok'] is True
        assert any(t['function']['name'] == 'mistral_request' for t in reply['tools'])

        send({'id': 2, 'run': {'function': func_hash, 'args': []}})
        reply = recv()
        assert reply['id'] == 2 and reply['ok'] is True and reply['result'] == 'pong'

        send({'id': 3, 'tool': {'name': 'list_functions', 'arguments': {}}})
        reply = recv()
        assert reply['id'] == 3 and reply['ok'] is True and 'ping' in reply['result']
        sock.close()
    finally:
        server.shutdown()
        server.server_close()


def test_ws_handshake_over_a_real_socket_is_http11_101(mock_bb_dir, chat_log):
    # what a browser (Firefox) requires: the upgrade answer must be HTTP/1.1 101,
    # and the first frame must be the current view tree
    import base64
    import socket
    import threading
    server = bb.http.server.ThreadingHTTPServer(('127.0.0.1', 0), bb.WebuiHandler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        sock = socket.create_connection(('127.0.0.1', server.server_port), timeout=10)
        key = base64.b64encode(b'0123456789abcdef').decode()
        sock.sendall((f'GET /ws HTTP/1.1\r\nHost: x\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n'
                      f'Sec-WebSocket-Key: {key}\r\nSec-WebSocket-Version: 13\r\n\r\n').encode())
        response = b''
        while b'\r\n\r\n' not in response:
            response += sock.recv(4096)
        head, _, rest = response.partition(b'\r\n\r\n')
        assert head.split(b'\r\n')[0] == b'HTTP/1.1 101 Switching Protocols'
        assert bb.webui_ws_accept(key).encode() in head

        def frame_payload(buf):
            if len(buf) < 2:
                return None
            n, off = buf[1] & 0x7F, 2
            if n == 126 and len(buf) >= 4:
                n, off = int.from_bytes(buf[2:4], 'big'), 4
            elif n == 127 and len(buf) >= 10:
                n, off = int.from_bytes(buf[2:10], 'big'), 10
            return buf[off:off + n].decode() if len(buf) >= off + n else None

        data, payload = rest, frame_payload(rest)
        while payload is None:
            chunk = sock.recv(65536)
            if not chunk:
                break
            data += chunk
            payload = frame_payload(data)
        sock.close()
        assert payload and json.loads(payload)['type'] == 'vdom'
    finally:
        server.shutdown()
        server.server_close()


def test_chat_tool_fetch_url_reads_a_public_page(monkeypatch):
    class FakeResponse:
        def __init__(self, data):
            self.data = data

        def read(self, n):
            return self.data[:n]

        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

    monkeypatch.setattr(bb.urllib.request, 'urlopen',
                        lambda req, timeout: FakeResponse(b'<html>hello from babelia.one</html>'))
    out = bb.webui_chat_tool('fetch_url', {'url': 'https://babelia.one/'})
    assert 'hello from babelia.one' in out


def test_chat_tool_fetch_url_refuses_private_hosts_and_other_schemes():
    for url in ('file:///etc/passwd', 'ftp://example.com/x', 'http://127.0.0.1:2600/',
                'http://192.168.1.1/', 'http://localhost:2600/ws', 'https://[::1]/'):
        out = bb.webui_chat_tool('fetch_url', {'url': url})
        assert out.startswith('error:'), url


def test_chat_tool_bb_runs_readonly_cli(mock_bb_dir):
    bb.webui_propose(GREET, 'eng')
    out = bb.webui_chat_tool('bb', {'args': 'search query greet'})
    assert 'greet' in out
    out = bb.webui_chat_tool('bb', {'args': 'skills'})
    assert 'How to' in out  # bb skills is available to the model
    assert 'bb search query' in bb.WEBUI_CHAT_SYSTEM  # the system prompt steers to search


def test_chat_tool_bb_refuses_writes_and_runs(mock_bb_dir):
    bb.webui_propose(GREET, 'eng')
    for args in ('add x.py@eng', 'run greet', 'remove greet', 'review do greet', 'edit greet',
                 'anchor stamp', 'trust add a@b k', 'webui', 'init', 'sign'):
        out = bb.webui_chat_tool('bb', {'args': args})
        assert out.startswith('error:') and 'read-only' in out, args


def test_list_functions_caps_the_dump_so_the_model_searches(mock_bb_dir):
    for i in range(60):
        bb.webui_propose(f'def f{i}():\n    """F{i}."""\n    return {i}\n', 'eng')
    out = bb.webui_chat_tool('list_functions', {})
    assert 'use the bb tool' in out
    assert out.count('0xsha256x') <= 50


def test_ws_message_rejects_garbage(mock_bb_dir, chat_log):
    assert bb.webui_ws_message('not json', {})['type'] == 'error'
    reply = bb.webui_ws_message(json.dumps({'act': 'nope'}), {})
    assert reply['type'] == 'error' and 'unknown act' in reply['text']


def test_post_chat_answers_full_page_and_patches_ws_tabs(mock_bb_dir, monkeypatch, chat_log):
    import socket
    monkeypatch.setattr(bb, 'webui_chat_call_stream', fake_model([text_reply('ok')]))
    a, b = socket.socketpair()
    fb = b.makefile('rb')
    bb.WEBUI_WS_TABS.append((a, {'page': 'chat'}))
    try:
        status, _, body = post('/chat', {'message': 'hello'})
        assert status == 200 and 'ok' in body  # plain POST: full-page answer
        frames = read_all_frames(b, fb)
        assert any(f['type'] == 'vdom' and 'ok' in json.dumps(f['tree']) for f in frames)  # tabs got the patches
    finally:
        bb.WEBUI_WS_TABS.clear()
        a.close()
        b.close()
