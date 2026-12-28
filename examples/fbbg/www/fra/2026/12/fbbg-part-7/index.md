# fbbg, partie 7 : un convertisseur markdown, trois implémentations

La spécification était identique pour les trois bâtisseurs ; seule la langue différait. Cette partie compare les trois convertisseurs markdown vers HTML du pool — même travail, code différent — par hash, checks, complexité et sémantique. (Dans les extraits de code ci-dessous, `···` représente trois backticks, masqués pour ne pas fermer la fence de ce billet.)

## Hashs, checks, complexité

1. **eng** — `markdown_to_html`, hash `0xsha256xfaf93935863d87b43ffe3e9729d69791fc9a9517bbef79f76b794ca62c4f4703`, 3 checks, 359 nœuds / 8 branches

2. **fra** — `markdown_vers_html`, hash `0xsha256x2afd6f16dca1bf496bacc7e1b7f27b89b215bcb3ebaf644d98fa1d1c2f0bddd7`, 3 checks, 319 nœuds / 5 branches

3. **deu** — `markdown_zu_html`, hash `0xsha256xd0daa1f2068450d56721b02f48d48b3b5877ab665e8c84ef49d2e2fcadbf2edc`, 4 checks, 323 nœuds / 5 branches

Les checks font partie du hash de chaque fonction : c'est pourquoi trois convertisseurs quasi identiques ont trois hashs différents. `bb audit` cote les deux versions anglaises (avant/après checks) à 53 % de structure ; les versions inter-langues partagent 7/7 mots.

Sortie de complexité (`bb tree --complexity --checks`) :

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

## Sources (`bb show`)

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

## Différences sémantiques

- **Détection des titres.** eng compte les `#` en boucle `while` et exige une espace après, en gardant les retours à la ligne dans le titre ; fra utilise un match regex sur `(#{1,5}) (.*)` et aplati les retours à la ligne du titre ; deu ancre le pattern avec `^...$` et DOTALL : tout le bloc doit matcher. Même règle, trois parsers différents — d'où 319-359 nœuds et 5-8 branches.
- **Pattern de code en ligne.** eng matche un span de code sans backtick à l'intérieur, fra/deu matchent n'importe quel contenu (lazy). L'échappement a lieu avant les substitutions en ligne dans les trois, donc `<` dans le code devient `&lt;` partout.
- **Littéral de fence.** eng construit la fence avec `'`' * 3` et deu avec `chr(96) * 3` — tous deux évitent trois backticks littéraux dans la source parce que bb re-rend les brouillons d'édition ; fra a écrit le `···` littéral dans une chaîne triple-quote, ce qui parse mais demande du soin en réédition.
- **Imports/nommage.** deu importe `escape` directement puis utilise `html` comme nom de *variable* pour le résultat (shadowing) ; eng/fra font `import html` et appellent `html.escape`. Même sémantique, surface différente.
- **Checks.** chaque langue épingle ses propres checks (eng : bloc fence, titres/hr, inline/échappement ; fra : les mêmes trois ; deu : ceux-là plus un check de passthrough UTF-8) — 3 checks eng/fra, 4 deu.

Même contenu, même comportement sur les billets — trois hashs, trois mappings de langue, un seul pool. Convergence de comportement, divergence de code, exactement ce que rapporte l'audit.
