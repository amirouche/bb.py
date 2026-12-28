# fbbg, Teil 7: ein Markdown-Konverter, drei Implementierungen

Die Spezifikation war für alle drei Builder identisch; nur die Sprache unterschied sich. Dieser Beitrag vergleicht die drei Markdown-zu-HTML-Konverter im Pool — gleiche Aufgabe, unterschiedlicher Code — nach Hash, Checks, Komplexität und Semantik. (In den Code-Ausschnitten steht `···` für drei Backticks, maskiert, damit sie den Code-Fence dieses Beitrags nicht schließt.)

## Hashes, Checks, Komplexität

1. **eng** — `markdown_to_html`, Hash `0xsha256xfaf93935863d87b43ffe3e9729d69791fc9a9517bbef79f76b794ca62c4f4703`, 3 Checks, 359 Knoten / 8 Branches

2. **fra** — `markdown_vers_html`, Hash `0xsha256x2afd6f16dca1bf496bacc7e1b7f27b89b215bcb3ebaf644d98fa1d1c2f0bddd7`, 3 Checks, 319 Knoten / 5 Branches

3. **deu** — `markdown_zu_html`, Hash `0xsha256xd0daa1f2068450d56721b02f48d48b3b5877ab665e8c84ef49d2e2fcadbf2edc`, 4 Checks, 323 Knoten / 5 Branches

Die Checks sind Teil des Funktions-Hashs — deshalb haben drei fast identische Konverter drei verschiedene Hashes. `bb audit` bewertet die beiden englischen Versionen (vor/nach Checks) mit 53 % Struktur; die sprachübergreifenden Versionen teilen 7/7 Wörter.

Komplexitäts-Ausgabe (`bb tree --complexity --checks`):

```
$ bb tree 0xfaf93935 --complexity --checks   # eng
markdown_to_html  [nodes 359, branches 8, depth 3, uses 0]
├── check_inline_and_escape  [nodes 20, branches 0, depth 0, uses 0]  (check)
├── check_fenced_code  [nodes 72, branches 1, depth 0, uses 0]  (check)
└── check_headings_and_hr  [nodes 36, branches 0, depth 0, uses 0]  (check)

Functions: 4
Longest chain: 1
Nodes: 487
Branches: 9
Largest:
  markdown_to_html  nodes 359, branches 8  0xsha256xfaf93935863d87b43ffe3e9729d69791fc9a9517bbef79f76b794ca62c4f4703
  check_fenced_code  nodes 72, branches 1  0xsha256xd6ff692ae6efb448495971a3a95788db6bc24e57d8e62e9d1d618c9f9ae8cfb8
  check_headings_and_hr  nodes 36, branches 0  0xsha256xfdeabf82307f916821b92427834a601f72000b2b0505db95f3fae2f655a0cc0f
  check_inline_and_escape  nodes 20, branches 0  0xsha256xcbcc64c40df28893403561f8792bb557cdf9488db53aff7b2970a7e5cee8a7ec

$ bb tree 0x2afd6f16 --complexity --checks   # fra
markdown_vers_html  [nodes 319, branches 5, depth 3, uses 0]
├── check_bloc_fence  [nodes 37, branches 0, depth 0, uses 0]  (check)
├── check_entetes_hr_et_blocs  [nodes 44, branches 0, depth 0, uses 0]  (check)
└── check_inline_et_echappement  [nodes 41, branches 0, depth 0, uses 0]  (check)

Functions: 4
Longest chain: 1
Nodes: 441
Branches: 5
Largest:
  markdown_vers_html  nodes 319, branches 5  0xsha256x2afd6f16dca1bf496bacc7e1b7f27b89b215bcb3ebaf644d98fa1d1c2f0bddd7
  check_entetes_hr_et_blocs  nodes 44, branches 0  0xsha256x49c684f33388f0542c62a48025517ed26fbe31ae516c1bbbb1691dc72cf64ea9
  check_inline_et_echappement  nodes 41, branches 0  0xsha256xba762b6a9b2ed99016be85864da2849662bf08709d27005475c7ee6771bcb086
  check_bloc_fence  nodes 37, branches 0  0xsha256x19e66bd74815b9655be345b35804400f6d6fc0b328d8c7bc869fcf0a461810e5

$ bb tree 0xd0daa1f2 --complexity --checks   # deu
markdown_zu_html  [nodes 323, branches 5, depth 3, uses 0]
├── check_fenced_code_block  [nodes 79, branches 0, depth 0, uses 0]  (check)
├── check_absatz_inline_escaping  [nodes 17, branches 0, depth 0, uses 0]  (check)
├── check_ueberschriften_hr_leerzeilen  [nodes 52, branches 0, depth 0, uses 0]  (check)
└── check_utf8_durchgereicht  [nodes 31, branches 0, depth 0, uses 0]  (check)

Functions: 5
Longest chain: 1
Nodes: 502
Branches: 5
Largest:
  markdown_zu_html  nodes 323, branches 5  0xsha256xd0daa1f2068450d56721b02f48d48b3b5877ab665e8c84ef49d2e2fcadbf2edc
  check_fenced_code_block  nodes 79, branches 0  0xsha256x1ce3672dd60b12b4b39d339f370ec8960c1854dcbc0ced70ebbdd1c48b88c9ec
  check_ueberschriften_hr_leerzeilen  nodes 52, branches 0  0xsha256xbcf41c33158b73a411359db96afc9bf331a3dda51cb5bd3d316f7995f06e041b
  check_utf8_durchgereicht  nodes 31, branches 0  0xsha256xf53164205180556a8ce0d8ae8135683fa6132816d9038df2d3d2b80949fee68f
  check_absatz_inline_escaping  nodes 17, branches 0  0xsha256x6c12f9df8e000532ba644bf2a182f845c170ecb838d6ff5a5b3b3f2c0677745a

```

## Quellen (`bb show`)

### eng — `bb show 0xfaf93935@eng`

```
# bb: mapping 0xsha256xb823a39fc619... signed: trusted (azul@amirouche.dev)
# bb: step 0xsha256xbf587e8d1030... signed: trusted (azul@amirouche.dev)
import html
import re

def markdown_to_html(text):
    """Convert a markdown text into an HTML fragment, with fenced code blocks."""
    fences = []

    def store(match):
        fences.append(match.group(1))
        return '__CODE_FENCE_' + str(len(fences) - 1) + '__'
    fence = '`' * 3
    text = re.sub(fence + """[a-z]*
(.*?)
""" + fence, store, text, flags=re.DOTALL)
    rendered = []
    for block in text.split('\n\n'):
        if block.strip() == '':
            continue
        marks = 0
        while marks < len(block) and block[marks] == '#':
            marks += 1
        if 1 <= marks <= 5 and block[marks:marks + 1] == ' ':
            inner = block[marks + 1:]
            rendered.append('<h' + str(marks) + '>' + inner + '</h' + str(marks) + '>')
        elif block == '---':
            rendered.append('<hr/>')
        else:
            chunk = html.escape(block.replace('\n', ' '))
            chunk = re.sub('\\*\\*(.+?)\\*\\*', '<strong>\\1</strong>', chunk)
            chunk = re.sub('\\*(.+?)\\*', '<em>\\1</em>', chunk)
            chunk = re.sub('`([^`]+)`', '<code>\\1</code>', chunk)
            chunk = re.sub('\\[([^\\]]+)\\]\\(([^)]+)\\)', '<a href="\\2">\\1</a>', chunk)
            rendered.append('<p>' + chunk + '</p>')
    result = '\n'.join(rendered)
    for index in range(len(fences)):
        placeholder = '__CODE_FENCE_' + str(index) + '__'
        result = result.replace(
            placeholder,
            '<pre><code>' + html.escape(fences[index]) + '</code></pre>',
        )
    return result

```

### fra — `bb show 0x2afd6f16@fra`

```
# bb: mapping 0xsha256x8da4fd462218... signed: trusted (azul@amirouche.dev)
# bb: step 0xsha256x6edd5ddc1b4e... signed: trusted (azul@amirouche.dev)
import html
import re

def markdown_vers_html(texte):
    """Convertit un fragment de markdown en un fragment HTML, blocs fence compris."""
    codes = []

    def store(correspondance):
        codes.append(correspondance.group(1))
        return '__CODE_FENCE_' + str(len(codes) - 1) + '__'
    texte_propre = re.sub("""···[a-z]*
(.*?)
···""", store, texte, flags=re.DOTALL)
    blocs = []
    for bloc in texte_propre.split('\n\n'):
        if not bloc.strip():
            continue
        entete = re.match('(#{1,5}) (.*)', bloc, re.DOTALL)
        if entete:
            niveau = len(entete.group(1))
            contenu = entete.group(2).replace('\n', ' ')
            blocs.append('<h' + str(niveau) + '>' + contenu + '</h' + str(niveau) + '>')
        elif bloc == '---':
            blocs.append('<hr/>')
        else:
            ligne = bloc.replace('\n', ' ')
            echappe = html.escape(ligne)
            echappe = re.sub('\\*\\*(.+?)\\*\\*', '<strong>\\1</strong>', echappe)
            echappe = re.sub('\\*(.+?)\\*', '<em>\\1</em>', echappe)
            echappe = re.sub('`(.+?)`', '<code>\\1</code>', echappe)
            echappe = re.sub('\\[([^\\]]+)\\]\\(([^)]+)\\)', '<a href="\\2">\\1</a>', echappe)
            blocs.append('<p>' + echappe + '</p>')
    resultat = '\n'.join(blocs)
    for i in range(len(codes)):
        resultat = resultat.replace(
            '__CODE_FENCE_' + str(i) + '__',
            '<pre><code>' + html.escape(codes[i]) + '</code></pre>',
        )
    return resultat

```

### deu — `bb show 0xd0daa1f2@deu`

```
# bb: mapping 0xsha256x7bb531c72b64... signed: trusted (azul@amirouche.dev)
# bb: step 0xsha256x9e772e8535e6... signed: trusted (azul@amirouche.dev)
from html import escape
import re

def markdown_zu_html(text):
    """Wandelt Markdown in ein HTML-Fragment um: Bloecke an doppelten Newlines, Ueberschriften, hr, Absaetze mit Inline-Regeln und fenced code blocks."""
    code_fetzen = []

    def store(match):
        code_fetzen.append(match.group(1))
        return '__CODE_FENCE_' + str(len(code_fetzen) - 1) + '__'
    text = re.sub(chr(96) * 3 + """[a-z]*
(.*?)
""" + chr(96) * 3, store, text, flags=re.DOTALL)
    teile = []
    for block in text.split('\n\n'):
        if not block.strip():
            continue
        ueberschrift = re.match('^(#{1,5}) (.*)$', block, re.DOTALL)
        if ueberschrift:
            stufe = len(ueberschrift.group(1))
            teile.append('<h' + str(stufe) + '>' + ueberschrift.group(2) + '</h' + str(stufe) + '>')
        elif block == '---':
            teile.append('<hr/>')
        else:
            flach = block.replace('\n', ' ')
            sicher = escape(flach)
            sicher = re.sub('\\*\\*(.+?)\\*\\*', '<strong>\\1</strong>', sicher)
            sicher = re.sub('\\*(.+?)\\*', '<em>\\1</em>', sicher)
            sicher = re.sub('`([^`]+)`', '<code>\\1</code>', sicher)
            sicher = re.sub('\\[([^\\]]+)\\]\\(([^)]+)\\)', '<a href="\\2">\\1</a>', sicher)
            teile.append('<p>' + sicher + '</p>')
    html = '\n'.join(teile)
    for i in range(len(code_fetzen)):
        html = html.replace(
            '__CODE_FENCE_' + str(i) + '__',
            '<pre><code>' + escape(code_fetzen[i]) + '</code></pre>',
        )
    return html

```

## Semantische Unterschiede

- **Überschriften-Erkennung.** eng zählt führende `#` in einer `while`-Schleife und verlangt ein Leerzeichen danach, Newlines im Titel bleiben erhalten; fra nutzt einen Regex-Match auf `(#{1,5}) (.*)` und flacht Newlines im Titel ab; deu verankert das Muster mit `^...$` und DOTALL: der ganze Block muss matchen. Dieselbe Regel, drei verschiedene Parser — daher 319-359 Knoten und 5-8 Branches.
- **Inline-Code-Muster.** eng matcht einen Code-Span ohne Backtick innen, fra/deu matchen beliebigen Inhalt (lazy). Escaping passiert in allen dreien vor den Inline-Substitutionen, daher wird `<` im Code überall korrekt zu `&lt;`.
- **Fence-Literal.** eng baut die Fence mit `'`' * 3`, deu mit `chr(96) * 3` — beide vermeiden literale Triple-Backticks in der Quelle, weil bb Edit-Entwürfe neu rendert; fra schrieb das Literal `···` in einen Triple-Quote-String, was parst, aber beim Re-Edit Sorgfalt braucht.
- **Imports/Namen.** deu importiert `escape` direkt und nutzt `html` als *Variablennamen* für das Ergebnis (Shadowing); eng/fra machen `import html` und rufen `html.escape` auf. Gleiche Semantik, andere Oberfläche.
- **Checks.** jede Sprache pinnt eigene Checks (eng: Fence-Block, Headings/hr, Inline/Escape; fra: dieselben drei; deu: dieselben plus UTF-8-Passthrough) — 3 Checks eng/fra, 4 deu.

Gleicher Inhalt, gleiches Verhalten auf den Beiträgen — drei Hashes, drei Sprach-Mappings, ein Pool. Konvergenz im Verhalten, Divergenz im Code, genau das, was das Audit meldet.
