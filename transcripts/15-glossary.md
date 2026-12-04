# Transcript: One word, one meaning, a shared vocabulary

## Metadata
- ID: 15
- Feature: bb glossary (senses, --term, --synonyms, --homonyms)
- Date: 2026-12-04
- Status: draft
- Complexity: intermediate

## Overview
Mappings give each function its own names, so the same thing can be `price` here and `amount` there. A sense records what an identifier means; a function links its names to senses when it is saved.

## Prerequisites
- `bb` installed and in PATH
- `BB_DIRECTORY` configured (or using default `~/.local/bb/`)

---

# Chapter 1: Two Names for Money

## Source Files

### Charge `charge_eng.py`
```python
def charge(amount):
    """Charge a customer."""
    return amount
```

### Refund `refund_eng.py`
```python
def refund(price):
    """Give money back."""
    return -price
```

## Workflow

### Step 1: Say what amount means, then add a function using it
A new name with exactly one sense is linked.
```bash
$ MONEY=$(bb glossary new amount@eng "A sum of money." | awk '{print $2}')
$ bb add charge_eng.py@eng > /dev/null
```

### Step 2: Another name for the same thing
```bash
$ bb add refund_eng.py@eng --term price=$MONEY > /dev/null
```

### Step 3: See where the naming has not converged
```bash
$ bb glossary --synonyms eng
$ bb glossary amount@eng
```
