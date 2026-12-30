# bb.py

![Tests](https://github.com/amirouche/bb.py/actions/workflows/test.yml/badge.svg)

[தமிழில் படிக்க](README.tam.md)

**La diversité comme force, rendue vérifiable.**

Écris une fonction dans ta langue ; si une autre personne, humaine ou machine, a eu la même idée, le hash la révélera.

> **Expérimental** : ce logiciel de recherche est en développement actif.
>
> **Attention** : il n’existe aucune garantie de rétrocompatibilité et aucune migration avant la v1. Une nouvelle version peut ne pas lire un pool écrit par une ancienne version.

La convergence est détectée, la divergence est préservée. Lorsque deux auteurs écrivent la même logique, ils obtiennent le même hash, et aucune langue commune n’a été nécessaire pour se trouver. Lorsqu’ils écrivent des logiques différentes, ils obtiennent des hash différents, et les deux sont conservés. Rien n’est aplati en une seule version anglaise.

```python
# Français
def additionner(premier, second):
    """Additionner deux nombres."""
    somme = premier + second
    return somme
```

```python
# العربية
def اجمع(الأول, الثاني):
    """اجمع عددين."""
    الناتج = الأول + الثاني
    return الناتج
```

```python
# Español
def sumar(primero, segundo):
    """Sumar dos números."""
    suma = primero + segundo
    return suma
```

```bash
bb add additionner.py@fra   # → un hash
bb add اجمع.py@ara          # → le même hash
bb add sumar.py@spa         # → le même hash à nouveau
```

Trois personnes, ou deux personnes et un modèle auquel on a donné une consigne en arabe. Personne n’a traduit ; chacun a écrit une œuvre originale. Les noms et la docstring restent dans leur langue, et le hash est calculé à partir de la logique seule.

## Pourquoi

Les étudiants apprennent à coder en anglais tout en pensant dans leur propre langue, et chaque nom qu’ils choisissent est une pensée traduite avant d’être écrite. Les langues utilisant une écriture arabe coûtent aussi souvent plus de tokens aux LLM pour la même signification, une taxe silencieuse pour ceux qui la paient déjà.

Le côté machine est la même question vue de l’extérieur. Lorsque plusieurs agents LLM travaillent sur un même problème, quelqu’un doit déterminer si deux d’entre eux sont réellement d’accord, ou seulement semblables en apparence. Un hash partagé est une réponse peu coûteuse et honnête lorsque la logique est identique, et un « non » honnête lorsqu’elle ne l’est pas.

Le projet est encore jeune. La correspondance exacte en est la fondation ; la recherche de quasi-correspondances reste une question de recherche (voir `LIMITS.md`).

## Ce que cela permet

bb.py est un outil de partage de connaissances adressées par contenu, vérifiables, maintenables, qui préservent la paternité et la lignée.

- **Pense dans ta langue** — noms de variables et documentation dans ta langue maternelle, sans pénalité
- **Partage entre langues** — retrouve n’importe quelle fonction dans n’importe quelle langue avec `bb show 0x<hash>@lang` (un hash ou un préfixe s’écrit toujours avec `0x`)
- **Vérifie l’identité** — la même logique produit toujours le même hash, quel que soit son auteur ou sa langue
- **Préserve la lignée** — chaque fonction est traçable ; qui a fait quoi, qui a construit sur quoi
- **Prouve quand** — `bb anchor stamp` ancre chaque enregistrement dans Bitcoin avec OpenTimestamps : une date qui est une preuve, pas une affirmation
- **Donne un sens aux noms** — `bb glossary` enregistre la signification des identifiants dans chaque langue ; les mappings indiquent le sens utilisé, et bb signale les synonymes et homonymes
- **Compose et construis** — les fonctions importent d’autres fonctions du pool ; les dépendances sont suivies, compilées et exécutables
- **Un seul fichier, zéro dépendance** — l’outil entier tient dans un seul fichier Python

## Fonctionnement

```
Code source → Analyse AST → Normalisation → Hash → Stockage
```

La normalisation renomme toutes les variables locales sous une forme canonique, trie les imports et supprime les docstrings avant le hash. Les noms built-in et les imports ne sont jamais renommés. Résultat : toute fonction ayant la même structure logique produit le même hash SHA-256, quels que soient les noms choisis par l’auteur.

Les noms originaux, les docstrings et les métadonnées de langue sont stockés avec le hash — un mapping par langue. Cela sépare l’identité (la logique) de la présentation (la langue).

La correspondance exacte est la fondation — le cas idéal où deux personnes écrivent indépendamment la même logique et où le hash la prouve. Pour le cas réaliste où deux personnes résolvent le même problème différemment, `bb search near` classe les quasi-correspondances selon leur structure similaire, les mots partagés et les dépendances communes, et explique pourquoi chacune est proche ; `bb audit` liste les fonctions écrites dans tes langues dont la structure duplique presque une autre, dans n’importe quelle langue. La convergence n’est pas forcée. Elle est découverte. Le hash est le point de rencontre — des équipes indépendantes qui résolvent le même problème se trouvent par identité, pas par coordination.

## Installation

```bash
# Avec pip
pip install beyondbabel

# Avec uv
uv tool install beyondbabel
```

Python 3.11 ou supérieur est requis. Aucune dépendance d’exécution.

## Premier jour

Place une fonction dans `hello.py` :

```python
def hello(who):
    """Greet who."""
    print("hello", who)
```

```bash
bb init                        # crée ton pool
bb whoami name Ada             # aussi : email, langue
bb add hello.py@eng            # enregistre-la
bb show hello@eng              # la relit
bb review do hello@eng         # l’approuve : écris un message, puis réponds y quatre fois
bb run hello@eng world         # hello world
```

`bb run` refuse le code que tu n’as pas revu, le tien compris. `bb --help` liste chaque commande par tâche, avec les termes utilisés par bb. Une valeur s’écrit `--option=VALUE`, comme dans `--message="why"`.

`bb tree top@eng` dessine ce qu’une fonction utilise. `bb tree top@eng --complexity` ajoute ce qu’il y a à comprendre : nœuds, branches, profondeur d’imbrication et dépendances directes de chaque fonction, lus dans son code stocké, puis les totaux de tout ce qu’elle utilise (une fonction partagée ne compte qu’une fois). `--checks` inclut ses contrôles, `--json` est pour les programmes. Voir `transcripts/16-complexity.md`.

### Lequel choisir ?

| Vous voulez | Utilisez |
|---|---|
| Mettre à jour tout ce que `app` utilise | `bb update app@eng` |
| Faire passer `app` à une seule nouvelle version, par hash | `bb refactor 0xAPP 0xOLD 0xNEW` |

## À propos

Nourrir une société qui reconnaît la diversité comme une force grâce au partage vérifiable des connaissances.

L’adressage par contenu donne à chaque fonction une empreinte. La paternité est préservée. La lignée est traçable. Les connaissances sont partagées sans perdre trace de qui a fait quoi.

## Vision

bb.py est une étape vers Möbius — un langage adressé par contenu où les horodatages rendent la lignée visible, et où les noms sont des vues dans un registre multilingue. Qui a fait quoi, qui a construit sur quoi, qui a absorbé le travail de qui sans le créditer. Le miroir ne prescrit aucune norme et n’impose aucune justice. Il refuse l’amnésie.

## Travaux connexes

- **[Unison](https://www.unison-lang.org/)** — code adressable par contenu où le hash est l’identité
- **[Abstract Wikipedia](https://meta.wikimedia.org/wiki/Abstract_Wikipedia)** — représentation multilingue des connaissances qui sépare le sens de la langue
- **[Situational application](https://en.wikipedia.org/wiki/Situational_application)** — solutions locales et contextuelles (aussi appelées Situated Software)
- **Langages de programmation non basés sur l’anglais** — [Vue d’ensemble Wikipedia](https://en.wikipedia.org/wiki/Non-English-based_programming_languages)
- **Stockage adressé par contenu** — Git, IPFS, Nix
- **Programmation multilingue** — le système `#lang` de Racket, la programmation babylonienne

## Voir aussi

- [`transcripts/`](transcripts/) — sessions de démonstration montrant Beyond Babel en action
- [`LIMITS.md`](LIMITS.md) — limitations connues et questions de recherche

---

*« Les limites de ma langue sont les limites de mon monde. »* — Ludwig Wittgenstein
