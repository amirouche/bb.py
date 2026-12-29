# Transcript: Anchoring the records in Bitcoin

## Metadata
- ID: 14
- Feature: bb anchor stamp/upgrade/status/verify/snapshots, Anchored: in bb history, anchored: in bb show
- Date: 2026-11-23
- Status: draft
- Complexity: intermediate

## Overview
The date of a record is what its author says. `bb anchor stamp` has it attested: every JSON file of the pool, the worklogs and the reviews gets an OpenTimestamps proof next to it that these exact bytes existed when a given Bitcoin block was mined: first `FILE.<id>.pending.ots`, what the calendars promised, then `FILE.<id>.anchored.ots`, the complete proof, once a block holds it. Each is written once and the pending one stays. The proofs are tracked with git like everything else, and `ots verify -f FILE FILE.<id>.anchored.ots` checks one without bb. `<id>` comes from the proof's bytes, so two people anchoring one file never write one name. Each `bb anchor stamp` also anchors a snapshot, the list of every file with its hash, so that a record removed later is seen.

bb runs the OpenTimestamps client for this: `ots`, or the command in `$BB_OTS`. So that this transcript needs neither the network nor a few hours of waiting, `$BB_OTS` names a stand-in that writes the same files as the client and answers at once.

## Prerequisites
- `bb` installed and in PATH
- For real use: the OpenTimestamps client (`pip install opentimestamps-client`)

---

# Chapter 1: Stamping

## Source Files

### Greeting `greet_eng.py`
```python
def greet(name):
    """Greet someone by name."""
    return f"Hello, {name}!"
```

### Stand-in for the OpenTimestamps client `ots_stand_in.py`
```python
"""A stand-in for the OpenTimestamps client: the same files, no network."""
import hashlib
import os
import sys

HEADER = b'\x00OpenTimestamps\x00\x00Proof\x00\xbf\x89\xe2\xe8\x84\xe8\x92\x94\x01\x08'
CALENDAR = b'https://calendar.example'
PENDING = bytes.fromhex('83dfe30d2ef90c8e') + bytes([len(CALENDAR) + 1, len(CALENDAR)]) + CALENDAR
BLOCK_870000 = bytes.fromhex('0588960d73d71901') + b'\x03\xf0\x8c\x35'


def proof(path, attestation):
    with open(path, 'rb') as f:
        return HEADER + hashlib.sha256(f.read()).digest() + b'\x00' + attestation


command, paths = sys.argv[1], [a for a in sys.argv[2:] if not a.startswith('-')]
if command == 'stamp':
    for path in paths:
        with open(path + '.ots', 'xb') as f:
            f.write(proof(path, PENDING))
elif command == 'upgrade':
    for path in paths:
        with open(path, 'rb') as f:
            digest = f.read()[len(HEADER):len(HEADER) + 32]
        os.replace(path, path + '.bak')
        with open(path, 'wb') as f:
            f.write(HEADER + digest + b'\x00' + BLOCK_870000)
elif command == 'verify':
    print("Success! Bitcoin block 870000 attests existence as of 2026-11-23 UTC")
```

## Workflow

### Step 1: Alice adds a function
Four records are written: the function, its English mapping, its creation
claim and the lineage step saying `greet@eng` starts here. Saving never
reaches the network, so nothing is anchored yet.

```bash
$ bb whoami name Alice
Set name: Alice
$ bb whoami language eng
Set language: eng
$ bb add greet_eng.py@eng
Hash: 0xsha256xb22535783f095b33ce8e09e26041b3e8ff9825902ecc51f9fc63674532cdccfc
Mapping hash: 0xsha256x211380211c76b33b0182e5fa08cb8897ebe5a280f2180b5656163329fc44d309
$ bb anchor status
Complete: 0
Pending: 0
Not anchored: 4
Snapshot: none (bb anchor stamp takes one)
```

### Step 2: Anchor them
One request to the calendars covers every file. Each gets its proof next
to it (hashes left out here). The last line is the snapshot: the list of
these four files and their hashes, anchored with them.

```bash
$ env BB_OTS="python3 ots_stand_in.py" bb anchor stamp | sed -E 's/0xsha256x[0-9a-f]{12}\.\.\./<id>/'
Anchored: 4 files, pending until a Bitcoin block holds them (in a few hours: bb anchor upgrade)
Snapshot: <id> of 4 files (+4 -0), pending (bb anchor upgrade)
$ (cd $BB_DIRECTORY && find ./sha256 -name '*.ots' ! -name 'snapshot.json.*' | sed -E 's/sha256\/[0-9a-f]{2}\/[0-9a-f]{62}/<hash>/; s#/[0-9a-f]{2}/[0-9a-f]{62}/mapping.json#/<hash>/mapping.json#; s/0xsha256x[0-9a-f]{64}/<hash>/; s/[0-9a-f]{16}\./<proof>./' | sort)
./<hash>/created.json.<proof>.pending.ots
./<hash>/eng/<hash>/mapping.json.<proof>.pending.ots
./<hash>/function.py.<proof>.pending.ots
./<hash>/lineage.json.<proof>.pending.ots
```

### Step 3: Only what is new is stamped
A proof is made once. Later records are anchored when you next run
`bb anchor stamp`: here a worklog, its message, the message's creation
claim and the worklog/message link.

```bash
$ env BB_OTS="python3 ots_stand_in.py" bb anchor stamp | head -1
Nothing to anchor.
$ bb worklog new greet@eng --message="Wrote a first greeting" | grep -c '^Worklog:'
1
$ env BB_OTS="python3 ots_stand_in.py" bb anchor stamp | sed -E 's/0xsha256x[0-9a-f]{12}\.\.\./<id>/'
Anchored: 4 files, pending until a Bitcoin block holds them (in a few hours: bb anchor upgrade)
Snapshot: <id> of 8 files (+4 -0), pending (bb anchor upgrade)
```

A snapshot holds what changed since the one before it: this second one
lists three files and names the first.

---

# Chapter 2: From Pending to a Block

A calendar answers at once with a promise; the proof is complete when a
Bitcoin block holds it, a few hours later.

## Workflow

### Step 4: The log says where each record stands
The function, its mapping, its lineage step, the worklog and its message
each carry an `Anchored:` line under their date.

```bash
$ bb anchor status | head -3
Complete: 0
Pending: 8
Not anchored: 0
$ bb history greet | grep -c '^Anchored: pending'
5
```

### Step 5: Complete the proofs
```bash
$ env BB_OTS="python3 ots_stand_in.py" bb anchor upgrade | sed -E 's/0xsha256x[0-9a-f]{12}\.\.\./<id>/'
Completed: 8
Still pending: 0
Snapshot: <id> of 8 files (+4 -0), Bitcoin block 870000
$ bb anchor status | head -3
Complete: 8 (Bitcoin block 870000)
Pending: 0
Not anchored: 0
$ (cd $BB_DIRECTORY && find ./sha256 -name 'function.py.*.ots' | sed -E 's/sha256\/[0-9a-f]{2}\/[0-9a-f]{62}/<hash>/; s/[0-9a-f]{16}\./<proof>./' | sort)
./<hash>/function.py.<proof>.anchored.ots
./<hash>/function.py.<proof>.pending.ots
$ bb history greet | grep '^Anchored' | sort -u
Anchored: Bitcoin block 870000
```

`bb show` says it too, in `# bb:` comment lines above the code: of the
function, of the mapping shown and of the step that made it current (the
leading `# ` is cut here).

```bash
$ bb show greet@eng | head -3 | sed -E 's/0xsha256x[0-9a-f]{12}\.\.\./<id>/; s/^# //'
bb: function <id> anchored: Bitcoin block 870000
bb: mapping <id> anchored: Bitcoin block 870000
bb: step <id> anchored: Bitcoin block 870000
```

### Step 6: Verify
bb reads the block's height from the proof; whether that block really
commits to it is for the client to check against Bitcoin (the real
client asks a Bitcoin node).

```bash
$ env BB_OTS="python3 ots_stand_in.py" bb anchor verify greet@eng | cut -d: -f2- | sort -u
 Bitcoin block 870000: Success! Bitcoin block 870000 attests existence as of 2026-11-23 UTC
```

---

# Chapter 3: A Record Changed After the Fact

A proof is about bytes. Someone rewrites the documentation of `greet` in
place: the proof next to it is now about other content, and bb says so
without asking anyone.

## Workflow

### Step 7: Edit an anchored file
```bash
$ sed -i 's/Greet someone/Greet anyone/' $BB_DIRECTORY/sha256/*/*/eng/*/*/mapping.json
$ (bb anchor status 2>&1 || true) | grep -c 'the file changed since it was anchored'
1
$ bb anchor status > /dev/null 2>&1 || echo "exit status 1"
exit status 1
```

---

# Chapter 4: A Record Removed

A proof says a file existed. It cannot say that a file is missing: remove
a record with its proof and nothing in the pool is wrong. The snapshot is
what remembers.

## Workflow

### Step 8: Remove the worklog and its proofs
Whether by mistake or to hide it, by hand or through git: the pool holds
no trace of the worklog, but the last snapshot listed it.

```bash
$ find $BB_DIRECTORY/sha256 -type f \( -name 'worklog.json*' -o -name 'message.json*' -o -name 'worklog_message.json*' \) -delete && find $BB_DIRECTORY/sha256 -name created.json -exec grep -L '0xsha256x211380211c76' {} + | while read f; do rm -r "$(dirname "$f")"; done
$ (bb anchor status 2>/dev/null || true) | grep -A5 '^Since then' | sed -E 's/sha256\/[0-9a-f]{2}\/[0-9a-f]{62}/<hash>/; s#/[0-9a-f]{2}/[0-9a-f]{62}/mapping.json#/<hash>/mapping.json#' | awk '/^  removed:/ {removed = removed $0 ORS; next} {print} END {printf "%s", removed | "sort"}'
Since then: 0 added, 1 changed, 4 removed
  changed: <hash>/eng/<hash>/mapping.json
  removed: <hash>/created.json
  removed: <hash>/message.json
  removed: <hash>/worklog.json
  removed: <hash>/worklog_message.json
```

The mapping edited in Chapter 3 is there too, as changed.

### Step 9: The next snapshot says so for good
Every snapshot names the one before it, so the removal is now part of
what later snapshots are anchored with.

```bash
$ (env BB_OTS="python3 ots_stand_in.py" bb anchor stamp 2>/dev/null || true) | sed -E 's/0xsha256x[0-9a-f]{12}\.\.\./<id>/'
Snapshot: <id> of 4 files (+1 -4), pending (bb anchor upgrade)
$ (bb anchor snapshots 2>/dev/null || true) | grep -v 'Date:' | sed -E 's/0xsha256x[0-9a-f]{12}\.\.\./<id>/; s/sha256\/[0-9a-f]{2}\/[0-9a-f]{62}/<hash>/; s#/[0-9a-f]{2}/[0-9a-f]{62}/mapping.json#/<hash>/mapping.json#' | awk '/^  removed:/ {removed = removed $0 ORS; next} {print} END {printf "%s", removed | "sort"}'
Snapshot: <id> of 4 files (+4 -0), Bitcoin block 870000
Snapshot: <id> of 8 files (+4 -0), Bitcoin block 870000
Snapshot: <id> of 4 files (+1 -4), pending (bb anchor upgrade)
  removed: <hash>/created.json
  removed: <hash>/message.json
  removed: <hash>/worklog.json
  removed: <hash>/worklog_message.json
```

---

## Summary

| Command | Purpose |
|---------|---------|
| `bb anchor stamp [X]` | Stamp every file with no proof yet (of function X only) |
| `bb anchor status` | Count complete, pending and missing proofs, and what changed since the last snapshot; no network |
| `bb anchor upgrade` | Complete the pending proofs once a block holds them |
| `bb anchor verify [X]` | Have the client check each complete proof against Bitcoin |
| `bb anchor snapshots` | Every snapshot of the pool, and what each removed |
| `bb history` | `Anchored:` under the date of each anchored record |
| `bb show X@lang` | `# bb:` lines above the code: what is anchored (and signed) |

## Key Insights

1. **`created` is a claim, a proof is evidence**: an anchored record existed, byte for byte, by the time of its block. It may be older; it cannot be newer.

2. **Only `bb anchor` reaches the network**: saving, editing and reviewing stay offline. What the calendars receive is one hash for the whole batch, never the records.

3. **Proofs are ordinary OpenTimestamps files**: `FILE.<id>.pending.ots` and then `FILE.<id>.anchored.ots` next to `FILE`, kept in git with it, checked by `ots verify` without bb. bb creates each once and never writes over one.

4. **A snapshot says what else existed**: the list of every file, anchored with them, each naming the one before. A record removed since is listed by `bb anchor status`, and the next snapshot records the removal.

5. **Records are written once, so a proof is forever**: a file that no longer matches its proof was changed after being anchored, and is reported rather than stamped again.
