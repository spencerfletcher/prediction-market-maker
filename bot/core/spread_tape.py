"""bot/core/spread_tape.py

THE SPREAD/TRADE TAPE SEAM — row schemas, status vocabulary, rotation and the folded read.

⛔ ONE SCHEMA, ONE OBJECT. `HDR`, `TRADE_HDR` and `MOAT_HDR` are the tapes real headers and the `STATUS_*` vocabulary is closed; a reader that hand-rolls either drifts from the writer silently.
Nothing here constructs a client, opens a socket or reads a file at import time.
"""
from __future__ import annotations

import csv
import glob
import itertools
import os
import shutil
import stat
import sys
import tempfile
import time
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Callable, Iterable, NamedTuple, Optional, Sequence

from bot.core import progress, tape_cache
from bot.core.archive_open import (
    ARCHIVE_SUFFIXES,
    TapeVanished,
    UnreadableArchive,
    archive_stem,
    one_representation,
    open_csv,
)
from bot.core.tape_paths import archives_in_window

#: ⛔ `venue_ts`, `self_seat`/`self_touch` (tag `selfmark`) and `bid_qty`/`ask_qty` (tag `qty`) are
#: APPENDED, never inserted — a positional reader of the old shape still lands on the right field.
HDR = ["ts", "slug", "bid", "ask", "tick", "spread_ticks", "status", "venue_ts",
       "self_seat", "self_touch", "bid_qty", "ask_qty"]


STATUS_TRANSITION = "transition"
STATUS_HEARTBEAT = "heartbeat"
STATUS_WS_DOWN = "ws_down"


#: ⛔ A START-OF-PROCESS hole, and NOT a `ws_down` — the distinction is the reader's. A `ws_down`
#: is stamped when the feed died, so the span closes AT the marker; a restarting process cannot know
#: when its predecessor stopped, so a `restart` censors RETROACTIVELY, back to the previous row.
STATUS_RESTART = "restart"


#: The two statuses that OPEN A HOLE. Readers must test membership here, never `== STATUS_WS_DOWN`:
#: a single-value test silently re-admits the phantom coverage across a restart.
GAP_STATUSES = frozenset({STATUS_WS_DOWN, STATUS_RESTART})


#: ⛔ PER-SLUG SUBSCRIPTION STATE (2026-09-01, audit block C-8). Without these, coverage was a
#: property of the TAPE and never of a BOOK: a slug this process never subscribed to read exactly
#: like a live seat over a quiet market — the reading that de-seats an earner. They are STATUS ROWS,
#: not a new column, so there is NO schema bump; every price column is BLANK on all three.
#: `subscribed` = in the resolved set at startup, AFTER the ring trim. `adopted` = added mid-run.
#: `trimmed` = dropped at `TRADE_SUB_CAP` and therefore NEVER watched — it opens no coverage.
STATUS_SUBSCRIBED = "subscribed"
STATUS_ADOPTED = "adopted"
STATUS_TRIMMED = "trimmed"


#: Every subscription-state row kind. A reader that switches on `status` must accept all three —
#: the touch reader is FAIL-CLOSED on the vocabulary, so an untaught reader raises, not degrades.
SUB_STATUSES = frozenset({STATUS_SUBSCRIBED, STATUS_ADOPTED, STATUS_TRIMMED})


#: The TRADE tape's own row kind. `heartbeat`/`ws_down` are shared with the touch tape.
STATUS_TRADE = "trade"


#: ⛔ Byte-compatible with `scripts/poly_trade_flow_probe._HDR` through `maker_intent`, then two
#: appended columns. `marker_ts` is NOT redundant with `recv_ts` — see `TradeTap._marker`.
#: ⛔ `venue_ts` is APPENDED after `marker_ts`, preserving that compatibility. NOT redundant with
#: `trade_time` (the venue stamp VERBATIM, ns-ISO): this is the same instant in epoch seconds.
#: ⛔ `self_print` is APPENDED after `venue_ts` (tag `selfprint`, 2026-09-08): `Y` = matched one of
#: OUR fills under `bot.core.self_print`'s proxy rule, `N` = evaluated against the fills tape and
#: absent, BLANK = not evaluable (no fills tape was reachable at write time, or a pre-era row).
TRADE_HDR = ["recv_ts", "trade_time", "slug", "price", "quantity",
             "taker_side", "taker_intent", "maker_side", "maker_intent",
             "status", "marker_ts", "venue_ts", "self_print"]


#: The MOAT tape's own row kind. `heartbeat`/`ws_down` are shared with the other two tapes.
STATUS_MOAT = "moat"


#: ⛔ The two score columns are APPENDED, never inserted: a positional reader of the old shape
#: still lands on the right field, and the schema bump below covers name-mapped readers.
MOAT_HDR = ["ts", "slug", "side", "depth_better_than_touch", "depth_at_touch",
            "target_size", "status", "marker_ts", "side_score_total", "discount_bps"]


#: The QUEUE tape's own row kind. `heartbeat`/`ws_down` are shared with the other tapes.
STATUS_QUEUE = "queue"


DEFAULT_TRADES_OUT = "logs/spread_watch_trades.csv"


#: Where a rotated tape lands. The repo's one archive directory — `logs/rotated/README.md` owns
#: its provenance rules and every population read in this repo already globs it.
ROTATED_DIR = "logs/rotated"


#: Rotate a tape past this size. 50 MB, derived: ~14,000 rows per `--heartbeat-s` per tape at
#: ~70 B/row ≈ 1 MB per beat, so 50 MB is roughly half a day at the 300 s default.
ROTATE_MAX_BYTES = 50 * 1024 * 1024


#: How often the drain loop STATs the live tapes. A `stat` is cheap but not free at four tapes ×
#: 2 Hz; once a minute bounds the overshoot past `ROTATE_MAX_BYTES` to one minute of writing.
ROTATE_CHECK_S = 60.0


#: Bound on rows buffered between the WS receive path and the drain, PER CHANNEL. Past it rows are
#: DROPPED and COUNTED — never by growing the buffer (a lag incident becomes an OOM kill).
MAX_PENDING_ROWS = 200_000


# ─────────────────────────────────────────────────────────────────────────────
# tape rotation + the readers' fold-in glob
# ─────────────────────────────────────────────────────────────────────────────
def _archive_dir(path: str) -> Path:
    """The archive directory belonging to the tape at `path` — DERIVED FROM ITS PARENT.

    ⛔ NOT the module-level `ROTATED_DIR` string, which is RELATIVE [I-TAPE-2 #2]: that globbed the
    **CURRENT WORKING DIRECTORY's** archives, folding a DIFFERENT POPULATION into the read silently.
    A tape at `X/foo.csv` folds `X/rotated/foo.upto-*.csv`, always.
    """
    return Path(path).parent / Path(ROTATED_DIR).name


def warn_vanished(exc: TapeVanished, label: str) -> None:
    """The ONE warning a vanished tape gets, shared by both read seams so they cannot drift.

    ⛔ LOUD, and NAMING THE FILE. A silently dropped file is a truncated population wearing a
    complete read's name.
    """
    print(f"SKIPPING {label} {exc.path}: vanished between listing and read (rotation/gzip race) "
          f"— not read; this pass omits its rows", file=sys.stderr)


def _archive_matches(pattern: str) -> list[str]:
    """`glob.glob` restricted to `ARCHIVE_SUFFIXES` — the narrow filter behind the wide glob.

    ⛔ `logs/rotated/` ALREADY holds non-archive `.csv*` files (`…csv.prebackfill-*`, and `.csv.tmp`
    / `.csv.part` from a mid-`gzip` pass). The wide glob makes gz visible; this filter is the only
    thing keeping the rest out, and it is ALSO widened for a pattern ENDING `.csv` [2026-08-27].
    """
    found = set(glob.glob(pattern))
    if pattern.endswith(".csv"):
        found.update(glob.glob(pattern + ".gz"))
    return sorted(p for p in found if p.endswith(ARCHIVE_SUFFIXES))


def _csv_shaped(pattern: str) -> bool:
    """Does this pattern's own spelling NAME a CSV? Then `_archive_matches` may narrow it.

    ⛔ The narrowing is applied by SPELLING, not to everything `expand_deduped` is handed: a pattern
    that says `.csv` is asking for CSV tapes; one that does NOT is left alone, since narrowing there
    would silently empty a legitimate read. ⚠️ RESIDUAL: a pattern whose NAME COMPONENT omits `.csv`
    still folds `…csv.tmp` silently. **Glob `…*.csv*`, or call `rotated_matches(path)`.**
    """
    return ".csv" in Path(pattern).name


def rotated_glob(path: str) -> str:
    """The glob that matches every SIZE-ROTATED archive (`.upto-<stamp>.csv[.gz]`) of the tape.

    Exported because it is the READERS' half of rotation: a read that globs only the live file is
    truncated at the last rotation, this repo's most-repeated log error
    (`logs/poly_live_mm_fills.csv` held 59% of its own tape). `fold_rotated` is built on this glob
    and folds BY DEFAULT; the archive directory comes from the TAPE's parent (`_archive_dir`).

    ⛔ **NOT SAFE TO `glob.glob` DIRECTLY — USE `rotated_matches(path)`.** It ends `.csv*`, so it
    also matches `…csv.prebackfill-*`, `.csv.tmp`, `.csv.part`, and returns BOTH members of a
    `.csv`/`.csv.gz` pair. It survives as the STRING for tests and error messages.
    """
    return str(_archive_dir(path) / f"{Path(path).stem}.upto-*.csv*")


def rotated_matches(path: str) -> list[str]:
    """The SIZE-ROTATED archives of the tape at `path` — filtered and pair-resolved. THE PUBLIC API.

    `rotated_glob` returns a deliberately WIDE glob and two rules must be applied before its matches
    are a population: `ARCHIVE_SUFFIXES` and `one_representation` (a `.csv`/`.csv.gz` pair is one
    archive). Sorted by archive STEM, so a compressed archive sorts where its plaintext did.
    """
    return one_representation(sorted(_archive_matches(rotated_glob(path)), key=_stem_order))


def _stem_order(path: str) -> tuple[str, int, str, str]:
    """Sort key: archive STEM first, full path as the tiebreak within a pair.

    ⛔ SORTING BY STEM FIXES a pre-existing wrong order: under a plain path sort
    `x.pre-venuets-1.csv` precedes `x.pre-venuets.csv` (`-` 0x2d before `.` 0x2e), i.e. the COLLISION
    archive — by definition the LATER file — was folded ahead of the original. Filename order is
    documented as chronological for this family (data_dictionary §3f). The path tiebreak keeps a
    `.csv`/`.csv.gz` pair adjacent and plaintext-first.

    ⛔ A FROZEN ERA'S SIZE MEMBERS (`<stem>.pre-<tag>.upto-<stamp>`, moved there by
    `rotate_schema`) are OLDER than that freeze's main file: they sort by stamp just before it.
    """
    stem = archive_stem(path)
    base, sep, stamp = stem.partition(".upto-")
    if sep and ".pre-" in os.path.basename(base):
        return (base, 0, stamp, path)
    return (stem, 1, "", path)


def schema_tag_glob(path: str, tag: str) -> str:
    """The glob matching the `.pre-<tag>` SCHEMA-VERSION archives of the tape at `path`.

    ⛔ SEPARATE FROM `rotated_glob`, NOT FOLDED BY DEFAULT, AND TAKEN ONE TAG AT A TIME. A
    `.pre-<tag>` archive was frozen because the header CHANGED, so folding one by default is how one
    column comes to mean two things. A reader opts in by NAMING the tags it has checked.

    ⛔ **A BLANKET "fold every `.pre-*`" IS WHAT THIS SIGNATURE EXISTS TO PREVENT.** The per-archive
    header check is a PRESENCE gate: it sees that a column exists, never that it still MEANS the
    same thing. The allowlist is `SCHEMA_TAGS_APPEND_ONLY`. A `.pre-t.csv`/`.csv.gz` pair is ONE.
    """
    return str(_archive_dir(path) / f"{Path(path).stem}.pre-{tag}*.csv*")


#: ⛔ THE ALLOWLIST — schema tags whose bump was verified APPEND-ONLY, so an older archive's
#: existing columns still mean exactly what they meant. One entry, one reason:
#:   · `venuets` (2026-08-19) — `venue_ts` APPENDED to the touch and trade tapes; nothing renamed
#:     or re-based. Excluding it dropped real prints from every arrival count.
#:   · `hb300` (2026-08-20) — a SEMANTIC era boundary, IDENTICAL header on all four tapes: heartbeat
#:     cadence 600 s → 300 s. Excluding it dropped 396,789 trade rows (73,520 real prints) and
#:     halved 08-20/21 arrival counts [I-HB300-FOLD]. ⚠️ **A heartbeat-cadence/hole read must NOT
#:     cross this boundary at one cadence** — pre-era books re-confirm at 600 s.
#:   · `hbstamp` (2026-08-21) — SEMANTIC, IDENTICAL header: heartbeat rows began carrying a
#:     carried-forward `venue_ts`. ⚠️ **A VENUE-STALENESS read must NOT cross it.**
#:   · `selfmark` (2026-08-23) — `self_seat`/`self_touch` APPENDED; pre-era rows read BLANK =
#:     UNKNOWN. Excluding it made `poly_room_reopen` read a whole hour as `collector_silent`.
#:   · `qty` (2026-09-02) — `bid_qty`/`ask_qty` APPENDED; pre-era rows read BLANK = UNREAD. ⛔ The
#:     ROW POPULATION is identical here, so span-density/duty-cycle/hole statistics pool safely.
#:     ⚠️ **A book-IMBALANCE / OBI read must NOT cross it.**
#:   · `selfprint` (2026-09-08) — `self_print` APPENDED to the TRADE tape; pre-era rows read
#:     BLANK = NOT EVALUABLE, which is the column's own third value, so folding is safe. ⚠️ **An
#:     own-print / leakage read must NOT treat a pre-era blank as `N`.**
#: ⚠️ Adding a tag is a claim about MEANING, which no code can check — the header check only proves
#: the columns are PRESENT.
SCHEMA_TAGS_APPEND_ONLY = ("venuets", "hb300", "hbstamp", "selfmark", "qty", "selfprint")


#: Archives already announced by `fold_rotated` in THIS process — the warning is per
#: archive, not per call, so a reader that folds one tape twice does not report two.
_ANNOUNCED_SCHEMA_ARCHIVES: set[str] = set()


def missing_columns(path: str, required: Sequence[str]) -> list[str]:
    """Which of `required` the CSV at `path` does NOT carry. Unreadable ⇒ `UnreadableArchive`.

    ⚠️ The header is read ONCE into a local. Re-reading `csv.DictReader(fh).fieldnames` inside a
    comprehension checks the second column against the tape's FIRST DATA ROW, so every archive reads
    as incompatible. ⛔ Reads `.csv.gz` through `open_csv` [I-TAPE-1]: parsed as plain text a gzipped
    archive yields a garbage header, so every required column reads missing — wrong blame, silent
    truncation.
    """
    try:
        with open_csv(path) as fh:
            header = csv.DictReader(fh).fieldnames or []
    except TapeVanished:
                # ⛔ NOT an `UnreadableArchive`: the file is GONE, not unreadable. Re-raised ahead
                # of the `OSError` branch because `FileNotFoundError` is an `OSError`.
        raise
    except OSError as exc:
        raise UnreadableArchive(
            f"{path}: rotated archive exists but cannot be read ({exc}) — refusing to report a "
            f"population that silently omits it") from exc
    return [c for c in required if c not in header]


def expand_deduped(patterns: Sequence[str], *, label: str) -> list[str]:
    """Expand globs to real files, DEDUPED ON `realpath`, order-stable. Unmatched pattern → raise.

    ⛔ ONE RULE FOR THE WHOLE TAPE FAMILY. Every reader grew its own `sorted(glob.glob(p)) or [p]`
    loop, and each re-reads a file two patterns both point at. Measured on the real trade tape, the
    double read leaves ARRIVAL COUNTS unchanged while CONTRACTS DOUBLE — it lands on every
    shares/hour, size and volume number and not on the count printed beside it.

    A non-glob pattern that matches nothing is passed through so the CALLER raises its own
    `no <label> matched`.

    ⛔ **PAIR-RESOLVED ON THE ARCHIVE STEM AS WELL AS THE REALPATH** [I-TAPE-1]: realpath identity
    cannot see the `.csv`/`.csv.gz` pair. The rule is applied at BOTH layers — `fold_rotated`
    resolves archives it DISCOVERED, this resolves what the CALLER handed it. ⚠️ ONE
    `one_representation` call, at the END, over everything: the only form that gets the preference
    right across patterns. ⛔ `.csv`-SPELLED PATTERNS ARE NARROWED TO `ARCHIVE_SUFFIXES` here too.
    """
    out: list[str] = []
    seen: set[str] = set()
    for pattern in patterns:
        expand = _archive_matches if _csv_shaped(pattern) else glob.glob
        matched = sorted(expand(pattern)) or ([pattern] if "*" not in pattern else [])
        if not matched:
            raise FileNotFoundError(f"no {label} matched {pattern!r}")
        for path in matched:
            real = os.path.realpath(path)
            if real in seen:
                continue
            seen.add(real)
            out.append(path)
    return one_representation(out)


def frozen_archive_stems(members: Iterable[str], *, newer_than: float) -> frozenset[str]:
    """Archive STEMS among `members` with NO member written at/after `newer_than`.

    ⛔ NOTHING IS OPENED — a glob result and `os.path.getmtime`, nothing else. It exists because
    `fold_rotated` opens every candidate before it returns (`one_representation` reads the gzip
    trailer of both members of a `.csv`/`.csv.gz` pair, `required=` reads each header), so a
    reader that folds first and drops old archives by mtime afterwards has ALREADY paid those
    opens for archives its window cannot need: measured 262 touch-family and 189 trade-family
    opens on ONE pick event, 110 s and a 198 MB resident plateau [I-PICK-MEMORY 2026-09-11].

    A frozen archive is not written after it rotates, so the NEWEST member's mtime bounds its
    newest row. The unit is the STEM because both members of a pair are the same archive, and
    dropping only the older member would silently change which representation is read. An
    unreadable mtime is never frozen — the reader decides.
    """
    newest: dict[str, float] = {}
    for member in members:
        try:
            mtime = os.path.getmtime(member)
        except OSError:
            mtime = float("inf")
        stem = archive_stem(member)
        newest[stem] = max(newest.get(stem, float("-inf")), mtime)
    return frozenset(stem for stem, mtime in newest.items() if mtime < newer_than)


#: The default operator line for `fold_rotated(newer_than=…)`. ⛔ **NOT `""`**
#: nit 1]: this function's own contract is that a dropped archive is named LOUDLY, and an
#: opt-in-to-report default would let the next `newer_than` caller truncate its population in
#: silence. A caller with a better noun overrides it; nobody has to ask to be told.
FROZEN_LABEL_DEFAULT = "%d rotated archive(s)"


def _count_label(label: str, count: int) -> str:
    """`label % count`, or `"<label> (<count>)"` when the caller's string carries no `%d`.

    ⛔ A DIAGNOSTIC STRING MAY NOT KILL THE READ. `%`-formatting a label
    without a placeholder raises `TypeError` from inside the fold, i.e. a wrong operator line would
    surface as a crashed pick rather than as a wrong word.
    """
    try:
        return label % count
    except (TypeError, ValueError):
        return f"{label} ({count})"


def fold_rotated(patterns: Sequence[str], *, schema_tags: Sequence[str] = (),
                 required: Sequence[str] = (), newer_than: Optional[float] = None,
                 frozen_label: str = FROZEN_LABEL_DEFAULT) -> list[str]:
    """Every pattern, with its ROTATED ARCHIVES folded in ahead of it — the default input set.

    `newer_than` drops — WITHOUT OPENING — every archive whose stem has no member written at or
    after that epoch second (`frozen_archive_stems`). ⛔ AND SAYS SO: `frozen_label` is a `%d`
    format string reporting the dropped count on stderr, defaulted (`FROZEN_LABEL_DEFAULT`) rather
    than blank so the LOUD-SKIP contract below holds for the mtime floor too. A label carrying no
    `%d` still prints — the count is appended — because a malformed operator string must not raise
    mid-read. The pattern the caller NAMED is never dropped by it.
    ⛔ A FROZEN STEM IS NOT PAIR-CHECKED, on purpose: `_assert_pair_agrees` is the reason the
    filter has to run before the fold, and every row in a frozen archive is outside the window.

    ⛔ THIS IS THE DEFAULT, NOT AN OPTION: a live-file-only read is truncated at the last rotation.
    `logs/poly_live_mm_fills.csv` held 1,418 of its own 2,420 rows and every fill-hazard number
    before 2026-08-09 was computed on that 58%. It bit AGAIN on 2026-08-20 — a live-tail read of
    `usho-dem` counted 9 arrivals against the folded 86 (9.6×).

    Only archives that EXIST are added, the result is deduped, and a pattern already pointing into
    `logs/rotated/` is passed through untouched.

    `schema_tags` NAMES the `.pre-<tag>` archives to fold as well — an ALLOWLIST, never a blanket
    opt-in (`SCHEMA_TAGS_APPEND_ONLY`). Pass `required=` with it; each archive is verified against
    that header, and every folded schema archive is ANNOUNCED on stderr, because a reader joining on
    a post-bump column will find it blank on those rows and must know which rows they are.

    `required` drops any ARCHIVE missing one of those columns, naming it on stderr. ⛔ SKIPPED
    **LOUDLY**: a silently dropped archive is a truncated population wearing a folded read's name.
    The pattern the caller NAMED is never dropped here. ⛔ An archive that cannot be OPENED raises
    `UnreadableArchive` — a hole in the population, not a rotation state.

    ✅ `.gz` ARCHIVES FOLD [I-TAPE-1]: `_archive_matches` narrows the `.csv*` glob back to
    `ARCHIVE_SUFFIXES`, `open_csv` decompresses at read time, and `one_representation` picks exactly
    ONE file per archive stem — plaintext preferred — so a directory holding both members folds
    those rows ONCE, instead of doubling every contract and volume figure.
    """
    archive_name = Path(ROTATED_DIR).name
    out: list[str] = []
    for pattern in patterns:
        if archive_name not in Path(pattern).parts:
            tagged = {p: tag for tag in schema_tags
                      for p in _archive_matches(schema_tag_glob(pattern, tag))}
            # ⛔ `_archive_matches`, NOT `rotated_matches`: the latter pair-resolves (and so OPENS)
            # every member before the `newer_than` filter could drop it. `one_representation` below
            # resolves the surviving pairs, which is where it ran anyway.
            members = set(_archive_matches(rotated_glob(pattern))) | set(tagged)
            frozen = (frozenset() if newer_than is None
                      else frozen_archive_stems(members, newer_than=newer_than))
            if frozen:
                print(f"{_count_label(frozen_label, len(frozen))} frozen before the read floor "
                      f"— not opened (they cannot hold a row this window needs)", file=sys.stderr)
            for archive in one_representation(
                    sorted((m for m in members if archive_stem(m) not in frozen),
                           key=_stem_order)):
                if archive in out:
                    continue
                try:
                    absent = missing_columns(archive, required) if required else []
                except TapeVanished as exc:
                    # The rotation race one layer up: the archive was globbed a moment ago and is
                    # gone before its header could be read. Skip it, loudly — see `open_csv`.
                    warn_vanished(exc, "archive")
                    continue
                if absent:
                    print(f"SKIPPING archive {archive}: missing {', '.join(absent)} "
                          f"— not folded into this read", file=sys.stderr)
                    continue
                # ⛔ Keyed on REALPATH, not the pattern's spelling — the same identity rule
                # `expand_deduped` uses.
                if archive in tagged and os.path.realpath(archive) not in _ANNOUNCED_SCHEMA_ARCHIVES:
                    # ONCE per archive per process: `poly_spread_report --trades-tape` folds the
                    # same tape twice in one run.
                    _ANNOUNCED_SCHEMA_ARCHIVES.add(os.path.realpath(archive))
                    print(f"FOLDING schema archive {archive} (tag {tagged[archive]!r}, verified "
                          f"append-only): columns added at that bump are BLANK on its rows",
                          file=sys.stderr)
                out.append(archive)
        if pattern not in out:
            out.append(pattern)
    return out


def window_fold(patterns: Sequence[str], first_ts: Optional[Decimal],
                last_ts: Optional[Decimal], *, label: str, schema_tags: Sequence[str] = (),
                required: Sequence[str] = ()) -> list[str]:
    """`fold_rotated` + `expand_deduped`, minus archives that cannot hold a row in
    `[first_ts, last_ts]`, by `upto-` stamp, keeping one archive either side
    (`tape_paths.archives_in_window`). Read the result with `fold=False`; the caller's row filter
    still applies the bounds, so a bounded read is unchanged by the prune."""
    expanded = expand_deduped(
        fold_rotated(list(patterns), schema_tags=schema_tags, required=required), label=label)
    kept = archives_in_window(
        expanded, lo=float("-inf") if first_ts is None else float(first_ts),
        hi=float("inf") if last_ts is None else float(last_ts), keep_prior=True,
        keep_next=True)
    print(f"# window fold: kept {len(kept)}/{len(expanded)} sources ({label})", file=sys.stderr)
    return kept


def rotate_oversized(path: str, *, max_bytes: int = ROTATE_MAX_BYTES,
                     stamp: Optional[str] = None) -> Optional[str]:
    """RENAME `path` to `<tape dir>/rotated/<stem>.upto-<stamp>.csv` when it exceeds `max_bytes`.

    Returns the archive path, or None when the file is absent or still under the cap.

    ⛔ RENAME, NOT GZIP — a gzip copy blocks. This collector rotates MID-RUN, so the operation must be O(1).

    The caller must CLOSE its handle first: an open handle follows the renamed inode and keeps
    appending rows into the archive, where the next reader finds them out of order.
    """
    if not (os.path.exists(path) and os.path.getsize(path) > max_bytes):
        return None
    # ⛔ THE WRITER AND THE READER MUST NAME THE SAME DIRECTORY. Writing to the CWD-relative
    # `ROTATED_DIR` while `rotated_glob` reads `_archive_dir(path)` means an absolute `--out`
    # archives where nothing folds from — the 9.6x undercount, through the other half of rotation.
    archive_dir = _archive_dir(path)
    os.makedirs(archive_dir, exist_ok=True)
    stamp = stamp or time.strftime("%Y%m%dT%H%M%S", time.gmtime())
    stem = Path(path).stem
    dest = str(archive_dir / f"{stem}.upto-{stamp}.csv")
    n = 1
    while os.path.exists(dest):        # two rotations inside one second, or a re-run of one
        dest = str(archive_dir / f"{stem}.upto-{stamp}-{n}.csv")
        n += 1
    os.replace(path, dest)
    return dest


def rotate_schema(path: str, header: Sequence[str], *, tag: str,
                  semantic: bool = False) -> Optional[str]:
    """Freeze a tape whose ON-DISK header differs from `header` to
    `<tape dir>/rotated/<stem>.pre-<tag>.csv`, so a fresh header can be opened. Returns the archive path,
    or None when the file is absent, empty, or already carries the current header.

    ⛔ `semantic=True` freezes on a MEANING change with an IDENTICAL header — the case the header
    check cannot see and the reader cannot recover per-row (a blank heartbeat `venue_ts` is both
    "pre-era" and "in-era, nothing to date yet"). Idempotent by the ARCHIVE'S EXISTENCE rather than
    the header, or a semantic tag would split the tape at every restart.

    ⛔ THE REPO'S STANDING SCHEMA-VERSION RULE (CLAUDE.md § ROTATION): appending wider rows under a
    narrower header does not fail — `csv.DictReader` files the overflow under one `None` key and
    every reader silently gets the OLD column set. Narrower rows under a wider header are worse: the
    trailing columns read as blanks a careless reader books as zeros.

    SIZE rotation produces `.upto-<stamp>.csv`, folded back by default; a `.pre-<tag>.csv` is not.
    ⛔ SO THE OLD ERA'S `.upto-*` MEMBERS ARE FROZEN WITH IT, renamed (mtime kept) to
    `<freeze stem>.upto-<stamp>…`: left in place they fold under the NEW header.
    """
    p = Path(path)
    if not p.exists() or p.stat().st_size == 0:
        return None
    if semantic:
        # Already bumped iff the MAIN freeze exists; do not re-split on every restart. ⛔ Its
        # moved `.upto-*` members do NOT count: they move first, so a crash before the main
        # `os.replace` leaves only them, and the restart must still freeze the live file.
        if any(".upto-" not in Path(m).name for m in glob.glob(schema_tag_glob(path, tag))):
            return None
    else:
        with open(path, newline="") as fh:
            on_disk = next(csv.reader(fh), None)
        if on_disk is None or [c.strip() for c in on_disk] == list(header):
            return None
    archive_dir = _archive_dir(path)   # the tape's own, not the CWD's — see `rotate_oversized`
    os.makedirs(archive_dir, exist_ok=True)
    dest = str(archive_dir / f"{p.stem}.pre-{tag}.csv")
    n = 1
    while os.path.exists(dest):        # a second bump reusing a tag, or a re-run of one
        dest = str(archive_dir / f"{p.stem}.pre-{tag}-{n}.csv")
        n += 1
    for member in _archive_matches(rotated_glob(path)):
        name = Path(member).name
        os.replace(member, str(archive_dir / f"{Path(dest).stem}{name[len(p.stem):]}"))
    os.replace(path, dest)
    return dest


#: `append_atomic`'s copy chunk — bounds the memory the old tape costs to one piece.
APPEND_COPY_CHUNK = 1 << 20


def append_atomic(path: str, header: Sequence[str], rows: Iterable[dict]) -> int:
    """APPEND `rows` to `path` under `header`, ATOMICALLY. Returns the rows written.

    ⛔ ONE IMPLEMENTATION for the snapshot tapes a BOUNDED CHILD writes (`poly_seat_risk`'s risk
    table, `poly_size_response`'s ledger): the old bytes and the new rows go to a temp file in the
    tape's OWN directory, are fsynced, and `os.replace` swaps it in. A plain append interrupted
    mid-row (SIGINT on a cycle overrun) leaves a HALF LINE that every later reader carries — either
    the batch is wholly there or the file is byte-identical to before.
    ⚠️ **SIGINT-SAFE, NOT POWER-LOSS-SAFE**: the file's bytes are fsynced, its DIRECTORY entry is
    not, so a crash between the fsync and the rename can still lose the replace.
    ⛔ The temp file inherits the tape's own `st_mode` (`mkstemp` is 0600, which would narrow a live
    tape out from under the mirror rsync); a tape that does not exist yet gets 0644.
    ⛔ Callers rotate on a schema bump FIRST (`rotate_schema`) — this writes the header only when
    the file is absent, and never inspects the on-disk one.
    ⛔ STREAMED: the old bytes are copied into the temp in `APPEND_COPY_CHUNK` pieces and the new
    rows are serialized straight into it, so neither the tape nor the batch is held in memory. It
    still rewrites the whole tape per call.
    """
    existed = os.path.exists(path)
    # The temp file must share the target's DIRECTORY, or `os.replace` is a cross-device move and
    # stops being atomic.
    fd, tmp = tempfile.mkstemp(dir=os.path.dirname(path) or ".",
                               prefix=f".{os.path.basename(path)}.", suffix=".tmp")
    try:
        # utf-8 and `newline=""`: the bytes `StringIO(newline="")` + `str.encode()` produced.
        with os.fdopen(fd, "w", encoding="utf-8", newline="") as fh:
            if existed:
                with open(path, "rb") as src:
                    shutil.copyfileobj(src, fh.buffer, APPEND_COPY_CHUNK)
            writer = csv.DictWriter(fh, fieldnames=list(header))
            if not existed:
                writer.writeheader()
            written = 0
            for row in rows:
                writer.writerow({f: ("" if row.get(f) is None else row.get(f)) for f in header})
                written += 1
            fh.flush()
            os.fsync(fh.fileno())
        os.chmod(tmp, stat.S_IMODE(os.stat(path).st_mode) if os.path.exists(path) else 0o644)
        os.replace(tmp, path)
    except BaseException:
        # ⛔ Only the temp file THIS call created, and only when the swap never happened.
        if os.path.exists(tmp):
            os.unlink(tmp)
        raise
    return written


class TapeWriter:
    """One append-only CSV tape: header on creation, flush per write, size rotation on a cadence.

    All four tapes go through this rather than four copies of the same open/emit pair.

    `schema_tag` opts the tape into SCHEMA-version rotation at open: an on-disk header that is not
    `header` is frozen to `.pre-<tag>.csv` before the first row is written. Opt-in, so an unrelated
    difference cannot rotate a tape and lose its live tail.
    """

    def __init__(self, path: str, header: Sequence[str], *,
                 max_bytes: int = ROTATE_MAX_BYTES, check_s: float = ROTATE_CHECK_S,
                 schema_tag: Optional[str] = None,
                 semantic_tag: Optional[str] = None) -> None:
        self.path = path
        self.header = list(header)
        self.max_bytes = max_bytes
        self.check_s = check_s
        self.rows = 0
        self.rotations: list[str] = []
        #: Rotation failures, surfaced by `main` into the degraded list and the heartbeat beat. A
        #: list, not a flag: failed once and failing every minute are different problems.
        self.rotate_errors: list[str] = []
        #: The `.pre-<tag>.csv` archive this open froze, if any — printed in the run summary so a
        #: schema bump is visible in the operator's terminal, not only on disk.
        self.schema_archive = (rotate_schema(path, self.header, tag=schema_tag)
                               if schema_tag else None)
        #: A SEMANTIC era freeze (identical header, changed meaning) — see `rotate_schema`. Applied
        #: AFTER the header freeze so a tape needing both produces the header archive first.
        if semantic_tag and self.schema_archive is None:
            self.schema_archive = rotate_schema(path, self.header, tag=semantic_tag, semantic=True)
        #: -inf so the FIRST check is due immediately: a restart inheriting an oversized tape
        #: should rotate at once rather than after one `check_s` of writing into it.
        self._checked = float("-inf")
        self._open()

    def _open(self) -> None:
        p = Path(self.path)
        p.parent.mkdir(parents=True, exist_ok=True)
        fresh = not p.exists()
        self._fh = open(self.path, "a", newline="")
        self._writer = csv.writer(self._fh)
        if fresh:
            self._writer.writerow(self.header)
            self._fh.flush()

    def write(self, rows: Sequence[Sequence[str]]) -> int:
        if not rows:
            return 0
        self._writer.writerows(rows)
        self._fh.flush()               # flush per write: a killed collector loses no row
        self.rows += len(rows)
        return len(rows)

    def maybe_rotate(self, wall: float) -> Optional[str]:
        """Rotate if oversized, at most once per `check_s`. Returns the archive path or None.

        ⛔ **A ROTATION FAILURE DEGRADES; IT MUST NOT KILL THE COLLECTOR.** An OSError from the
        rename (full disk, read-only `logs/rotated/`, EPERM) used to take **all four tapes** down at
        once — and a tape that stops looks exactly like a market that went quiet.

        The recovery is to keep writing to the OVERSIZED tape and retry on the next check; the
        handle is REOPENED whatever happened, since a closed handle silently drops every row.
        """
        if wall - self._checked < self.check_s:
            return None
        self._checked = wall
        try:
            if os.path.getsize(self.path) <= self.max_bytes:
                return None
        except OSError:
            return None
        self._fh.close()               # close BEFORE the rename — see `rotate_oversized`
        try:
            dest = rotate_oversized(self.path, max_bytes=self.max_bytes)
        except OSError as exc:
            self.rotate_errors.append(f"{self.path}: rotation failed ({exc})")
            print(f"⚠ DEGRADED: {self.rotate_errors[-1]} — still writing to the OVERSIZED tape; "
                  f"retrying at the next check. NOT dying: a dead collector loses data forever, "
                  f"an over-cap file does not.", file=sys.stderr, flush=True)
            dest = None
        finally:
            self._open()               # ALWAYS reopen: a closed handle silently drops every row
        if dest:
            self.rotations.append(dest)
        return dest

    def close(self) -> None:
        self._fh.close()


def stash_bounded(buffer: list, rows: Sequence, max_rows: int = MAX_PENDING_ROWS) -> int:
    """Append `rows` to a BOUNDED receive-path buffer. Returns how many were DROPPED.

    ⛔ Drop, never grow: an unbounded buffer turns a lag incident into an OOM kill on a 1.9 GB box
    the live maker outranks. Dropping is the lesser failure ONLY because it is counted and printed.
    """
    if not rows:
        return 0
    room = max_rows - len(buffer)
    if room <= 0:
        return len(rows)
    if len(rows) > room:
        buffer.extend(rows[:room])
        return len(rows) - room
    buffer.extend(rows)
    return 0


def newest_match(pattern: str) -> Optional[str]:
    """Newest path matching a glob, or None. Filename-ordered — every producer in this repo
    stamps a sortable UTC timestamp into the name. A plain path with no magic characters matches
    itself when it exists, so callers may pass either."""
    got = sorted(glob.glob(pattern))
    return got[-1] if got else None


#: ⛔ A file carrying this on its FIRST line is a `poly_slate_screen` DISCOVERY RING — books the
#: screen REFUSED — and `load_slugs_file` refuses it. Without this marker, pointing
#: `--slugs-from-screen` at a ring would silently start a standing tap on the refused set and look
#: healthy. Duplicated in `poly_slate_screen.DISCOVERY_RING_MARKER` and PINNED equal by a test.
DISCOVERY_RING_MARKER = "#!poly-discovery-ring"


def load_slugs_file(path: str) -> list[str]:
    """One slug per line; `#` comments and blanks ignored. A DISCOVERY RING is REFUSED."""
    text = Path(path).read_text()
    first = next((ln.strip() for ln in text.splitlines() if ln.strip()), "")
    if first == DISCOVERY_RING_MARKER:
        raise ValueError(
            f"REFUSING: {path} is a poly_slate_screen DISCOVERY RING, not a slug list — every "
            f"book on it was REFUSED by the screen's gates. It exists to be read and decided "
            f"on, never to be collected as a slate. Point --slugs-from-screen at an "
            f"--out-slugs PASS list.")
    return _slug_lines(text)


def _slug_lines(text: str) -> list[str]:
    """One slug per line, `#` comments and blanks dropped, order-stable and deduped."""
    out, seen = [], set()
    for line in text.splitlines():
        s = line.strip()
        if s and not s.startswith("#") and s not in seen:
            seen.add(s)
            out.append(s)
    return out


class RunSlate(NamedTuple):
    """What the run tape says right now. `slugs` empty ⇒ there is nothing to add, and `reason`
    says WHY in the tape's own words."""

    run_id: str
    slugs: list[str]
    #: `started_ts + seconds`, or 0.0 when there is no run or the run declared no duration
    #: (`seconds` 0 = "until killed"). Only ever used to LABEL the log line — never to drop a book.
    ends_ts: float
    #: Blank when a run was read. Otherwise the underlying refusal's own message: four causes
    #: (absent tape, no rows, unparseable `slugs`, empty slate) collapse into one indistinguishable
    #: silence without it.
    reason: str
    #: The subset of `slugs` present ONLY because of the post-run GRACE window — books the newest run
    #: SUPERSEDED less than `--run-slug-grace-s` ago. Empty at grace 0. Reported, never subtracted.
    lingering: tuple[str, ...] = ()


def load_tick_file(path: str) -> dict[str, Decimal]:
    """`slug,tick` CSV (header optional) → ticks. Parsed from the STRING form."""
    ticks: dict[str, Decimal] = {}
    with open(path, newline="") as fh:
        for row in csv.reader(fh):
            if len(row) < 2:
                continue
            slug, raw = row[0].strip(), row[1].strip()
            if not slug or slug.lower() == "slug":
                continue
            try:
                tick = Decimal(raw)
            except InvalidOperation:
                raise ValueError(f"{path}: unparseable tick {raw!r} for {slug}")
            if tick <= 0:
                raise ValueError(f"{path}: non-positive tick {raw!r} for {slug}")
            ticks[slug] = tick
    return ticks


#: The column every tape in this family keys a market on. ⛔ ONE NAME: the pre-dict filter and the
#: cache must agree about a row's identity, or the filter drops rows the cache thinks it kept.
SLUG_COLUMN = "slug"


def _dict_row(header: Sequence[str], row: Sequence[str]) -> dict:
    """A `csv.reader` list → the dict `csv.DictReader` would have produced. Byte-identical, ragged
    rows included: short rows fill with `None` (`restval`), long rows put the remainder under the
    `None` key (`restkey`). ⛔ Getting this wrong makes the fast path a second, different reader."""
    out = dict(zip(header, row))
    if len(row) < len(header):
        for name in header[len(row):]:
            out[name] = None
    elif len(row) > len(header):
        out[None] = list(row[len(header):])
    return out


#: Silence longer than this many heartbeat intervals is a HOLE. 2× and not 1×: the drain runs on a
#: poll, so one beat can land late, and 1× would manufacture a gap on every slow drain.
GAP_FACTOR = Decimal("2")


#: Must match `poly_spread_watch`'s `--heartbeat-s` default. A tape collected at a different
#: interval MUST be read with the matching `--heartbeat-s` — too small invents gaps, too large hides
#: them.
DEFAULT_HEARTBEAT_S = Decimal("300")


#: Below this, a book's row is flagged: its duty cycle is measured over a minority of the window.
COVERAGE_WARN = Decimal("0.80")


def parse_decimal(raw: object) -> Optional[Decimal]:
    """A tape string → Decimal, parsed from its STRING form. None on blank — never 0.

    ⛔ PUBLIC — this is the repo's tape-string parser and a dozen readers import it. `_decimal`
    stays as an alias so no call site has to move."""
    if raw is None:
        return None
    text = str(raw).strip()
    if not text:
        return None
    try:
        return Decimal(text)
    except (InvalidOperation, ValueError):
        return None


#: The pre-promotion name, kept so every existing call site reads the same function object.
_decimal = parse_decimal


def _observation(payload) -> bool:
    """Is this payload a FULL observation of the state? A tuple payload (`(bid, ask)`, the moat's
    5-tuple) must have EVERY component populated.

    ⛔ `all`, NEVER `any`. A moat marker row is NOT blank: the
    writer populates `target_size` and `discount_bps` on every beat (they are OFFLINE program
    constants, known whether or not a frame arrived), so `any` reads a moat beat as an observation
    and opens a fabricated KNOWN span with no depth in it — `moat_stats.coverage` inflates and
    `scored_frac` silently drops. The one case `all` gives up is a ONE-SIDED touch beat after a
    hole, which stays uncovered exactly as it is today.
    """
    if payload is None:
        return False
    if isinstance(payload, tuple):
        return bool(payload) and all(v is not None for v in payload)
    return True


class SpanMachine:
    """ONE key's timeline, driven a row at a time — the per-key half of `_spans_by_key`.

    ⛔ **THIS IS THE STATE MACHINE. There is exactly one.** `_spans_by_key` drives one instance per
    key after grouping; `poly_room_reopen.tap_series` drives one per slug off a streaming pass. What
    a heartbeat does, what a `ws_down` does, why a `restart` is retroactive and when silence becomes
    a hole are stated once, here.

    A heartbeat EXTENDS an open KNOWN state. Carrying a full payload with no state open — or only
    an UNKNOWN one — it OPENS a known state at its own `ts` (a beat on this tape reports the whole
    current touch, so it is an observation); carrying a blank payload it stays inert.

    ⚠️ **ROWS MUST ARRIVE IN ASCENDING `ts` FOR THIS KEY.** The machine holds one `prev_ts`, so a row
    from the past reads as an enormous negative gap and silently mis-segments.

    `emit` receives each CLOSED span as `(start, end, payload_or_None, known)`; nothing is buffered.
    """

    __slots__ = ("_gap", "_emit", "_start", "_payload", "_known", "_prev_ts")

    def __init__(self, *, gap_threshold: Decimal, emit: Callable[[tuple], None]) -> None:
        self._gap = gap_threshold
        self._emit = emit
        self._start: Optional[Decimal] = None
        self._payload = None
        self._known = True
        self._prev_ts: Optional[Decimal] = None

    def _close(self, at: Decimal) -> None:
        # Zero-duration spans are dropped (they measure nothing).
        if self._start is not None and at > self._start:
            self._emit((self._start, at, self._payload, self._known))

    def feed(self, ts: Decimal, status: str, payload=None) -> None:
        prev_ts = self._prev_ts
        # A hole is detected from SILENCE, independently of any ws_down row: a collector that
        # was SIGKILLed writes no marker at all, and that silence must still read as a hole.
        if prev_ts is not None and (ts - prev_ts) > self._gap:
            self._close(prev_ts)
            self._start, self._payload, self._known = prev_ts, None, False
        if status == STATUS_RESTART:
            # ⛔ RETROACTIVE, and this is the whole difference from `ws_down`, which is stamped at
            # the instant the feed died. A `restart` is stamped when a NEW PROCESS started and
            # nobody observed the interval since the last row — that interval is a HOLE. Treating
            # the two alike credits an entire restart gap as covered: a hole that closes itself.
            at = prev_ts if prev_ts is not None else ts
            self._close(at)
            self._start, self._payload, self._known = at, None, False
        elif status == STATUS_WS_DOWN:
            self._close(ts)
            self._start, self._payload, self._known = ts, None, False
        elif status in SUB_STATUSES:
            # ⛔ INERT, LIKE A HEARTBEAT [C-8]. A `subscribed`/`adopted`/`trimmed` row says what the
            # COLLECTOR did, not what the book did, and carries no prices: reaching the sample
            # branch would open a `(None, None)` state marked KNOWN — a fabricated touch — and close
            # the real one early. It still advances `_prev_ts`: the writer was alive at that instant.
            pass
        elif status != STATUS_HEARTBEAT:
            # A sample row (`transition` / `moat`) opens a new state.
            self._close(ts)
            self._start, self._payload, self._known = ts, payload, True
        elif (self._start is None or not self._known) and _observation(payload):
            # ⛔ A HEARTBEAT CARRYING A FULL STATE IS AN OBSERVATION, NOT JUST A LIVENESS MARKER.
            # With a KNOWN state open it only EXTENDS it (below). With NO state open, or an
            # UNKNOWN one (a silence hole, a `ws_down`, a `restart`), it OPENS a known state at
            # its own `ts` and the hole closes there: the writer is observed again WITH the book,
            # so the unmeasured era ends at this row. Without this, a book whose touch never
            # moved (only heartbeats inside the window) measured ZERO covered seconds and read as
            # unwatched — it refused two fixed seats at the 2026-09-11 13:00Z launch.
            self._close(ts)
            self._start, self._payload, self._known = ts, payload, True
        # A heartbeat whose payload is not a FULL observation stays INERT — the touch tape beats a
        # never-seen (or one-sided) book with blank prices, and a moat beat carries the program's
        # target with NO depth. Opening a KNOWN state off one fabricates a state nobody observed.
        # It still extends an open state.
        self._prev_ts = ts

    def finish(self) -> None:
        """Close the timeline at the LAST ROW. The tail state is not extrapolated — doing so would
        credit the book with wall time nobody watched."""
        if self._prev_ts is not None:
            self._close(self._prev_ts)


def _spans_by_key(rows: Iterable[tuple], *, gap_threshold: Decimal) -> dict:
    """The SHARED state machine behind every tape's timeline: `(key, ts, status, payload)` rows in,
    `key -> [(start, end, payload_or_None, known)]` out.

    ⛔ **`Iterable`, NOT `Sequence` — IT IS CONSUMED EXACTLY ONCE** [PERF-2 F1]. As a Sequence every
    caller had to materialise a full-family list first (`moat_segments` built 8 M fresh 3-tuples,
    ~2.0 GB of transient). ⚠️ If you need a second pass over `rows`, group first.

    One implementation on purpose: the touch and moat tapes must agree on what a heartbeat does,
    what a `ws_down` does and when silence becomes a hole. Zero-duration spans are dropped, and the
    state after the LAST row is not extrapolated — that would credit wall time nobody watched.
    """
    grouped: dict = {}
    for key, ts, status, payload in rows:
        grouped.setdefault(key, []).append((ts, status, payload))

    out: dict = {}
    # ⛔ EACH KEY'S ROWS ARE DROPPED AS SOON AS THEY ARE CONSUMED [PERF-3]: `grouped` holds one
    # 3-tuple per row for the WHOLE family and used to stand beside `out` at full size. ⛔ The key
    # ORDER is taken first and the pop is by key, never `popitem()`: `out`'s insertion order is
    # `moat_by_key`'s iteration order downstream.
    for key in list(grouped):
        key_rows = grouped.pop(key)
        spans: list[tuple] = []
        machine = SpanMachine(gap_threshold=gap_threshold, emit=spans.append)
        for ts, status, load in key_rows:
            machine.feed(ts, status, load)
        machine.finish()
        out[key] = spans
    return out


def _iter_csv(patterns: Sequence[str], required: Sequence[str], label: str,
              slugs: Optional[frozenset] = None,
              first_ts: Optional[Decimal] = None) -> Iterable[dict]:
    """STREAM one or more CSVs as raw dict rows, mapping by header NAME (never positionally — the
    header has drifted on every other tape family in this repo). Fail-closed on a missing column.

    ⛔ Opens through `open_csv`, so a `.csv.gz` archive streams TRANSPARENTLY [I-TAPE-1]. One of the
    family's two read seams (`poly_arrivals.iter_prints` is the other); readers routed through it
    inherit gz support rather than re-implementing it."""
    # ⛔ ONE expansion rule for the family — deduped on `realpath`, so a glob and the explicit tape it
    # also matches are read ONCE. The duplicate read is invisible in row counts and doubles sums.
    # ⛔ **THE CACHE SITS UNDER THIS SEAM, NOT BESIDE IT.** `bot.core.tape_cache` stores exactly what
    # `DictReader` yielded, keyed on `(realpath, mtime_ns, size)`, and only when a SLUG SET bounds
    # it. With `slugs=None` it is a pure pass-through, unchanged.
    paths = expand_deduped(patterns, label=label)
    progress.phase(f"read:{label}")
    for index, path in enumerate(paths, 1):
        progress.tick(index, len(paths))
        try:
            if first_ts is not None:
                # ⛔ A HEAD-SKIPPED READ NEVER TOUCHES THE CACHE: its rows are not the whole file,
                # and the cache keys on the file alone.
                yield from _read_one(path, required, label, slugs, first_ts=first_ts)
                continue
            yield from tape_cache.file_rows(
                path, required=required, label=label, slugs=slugs, open_fn=open_csv,
                read_fn=lambda p: _read_one(p, required, label, slugs))
        except TapeVanished as exc:
            # ⛔ THE ROTATION RACE — the file was listed at enumeration and gzipped-then-unlinked
            # before this pass reached it; reaching here means BOTH are gone. Skip loudly rather
            # than kill a nine-minute pass. No rows can have been yielded: the open is first.
            warn_vanished(exc, label)


#: How far OUT OF ORDER a quote-tape row may sit before the seek can miss it. The tape is
#: append-only and only APPROXIMATELY chronological (rows are written per cycle by concurrent
#: books, so a row's `ts` can trail its neighbours by seconds), so the byte-bisection lands
#: `SLACK` seconds EARLY and the row filter — unchanged, and still the correctness rule — drops
#: the surplus. 600 s is ~10 min of jitter against a tape whose real disorder is seconds.
QUOTE_TS_SLACK_S = Decimal("600")


def _seek_to_ts(fh, first_ts: Decimal, *, start: int = 0,
                status_index: Optional[int] = None,
                unsteerable: frozenset = frozenset()) -> int:
    """Byte offset of the first LINE START at/after `start` whose `ts` (first column) may be
    `>= first_ts`. Bisection over byte offsets on a BINARY handle; the caller has already
    subtracted the slack from `first_ts`.

    At each probe we land mid-line, discard that partial line and STEER on the next STEERABLE
    line: a parsable `ts` and, when `status_index` is given, a status outside `unsteerable`.
    Non-steerable lines are stepped over, never steered on. ⛔ WHY: `lo` only ever moves past a
    steerable line stamped below the target, and a row stamped at WRITE time bounds every row
    written before it (their stamps are ≤ its write instant ≤ its stamp + write lag). A backdated
    row — the touch tape's `ws_down`, stamped at the socket drop and written after the outage —
    or a blank stamp bounds nothing, so it may never advance `lo`. Safe while the steerable rows'
    write lag is below the caller's slack. No steerable line after `mid` shrinks `hi` (reads more).
    """
    fh.seek(0, os.SEEK_END)
    lo, hi = start, fh.tell()
    while lo < hi:
        mid = (lo + hi) // 2
        fh.seek(mid)
        if mid > start:
            fh.readline()                      # drop the partial line we landed inside
        ts = None
        while True:
            line = fh.readline()
            if not line:
                break
            ts = _decimal(line.split(b",", 1)[0].decode("utf-8", "replace"))
            if ts is not None and status_index is not None:
                fields = line.rstrip(b"\r\n").split(b",")
                status = (fields[status_index].decode("utf-8", "replace").strip()
                          if len(fields) > status_index else "")
                if status in unsteerable:
                    ts = None
            if ts is not None:
                break
        if ts is None or ts >= first_ts:       # EOF without a steerable line, or at/after target
            hi = mid                           # ⛔ `mid`, never the probed line's own offset:
        else:                                  #    `hi` must SHRINK or the search never ends.
            lo = fh.tell()                     # past the steering line — a line start past `mid`
    return lo


def _seek_head(path: str, handle, first_ts: Decimal, *,
               unsteerable: frozenset = frozenset()) -> bool:
    """Position an already-header-consumed text `handle` at the window's first line. False when
    the file is not byte-seekable (a `.csv.gz`, or a `.csv` that rotated out from under us and
    `open_csv` served from its `.gz` sibling) — those keep the full scan.
    """
    if path.endswith(".gz"):
        return False
    try:
        with open(path, "rb") as raw:
            # ⛔ The path must still BE the open file: a live tape renamed away at rotation leaves
            # a fresh file under the name, and its offsets mean nothing in the old handle.
            if not os.path.samestat(os.fstat(handle.fileno()), os.fstat(raw.fileno())):
                return False
            header = next(csv.reader([raw.readline().decode("utf-8", "replace")]), [])
            status_index = None
            if unsteerable:
                if "status" not in header:
                    return False               # cannot tell a backdated marker: full scan
                status_index = header.index("status")
            offset = _seek_to_ts(raw, first_ts - QUOTE_TS_SLACK_S, start=raw.tell(),
                                 status_index=status_index, unsteerable=unsteerable)
    except OSError:
        return False
    handle.seek(offset)
    return True


def _read_one(path: str, required: Sequence[str], label: str,
              slugs: Optional[frozenset] = None, *,
              first_ts: Optional[Decimal] = None) -> Iterable[dict]:
    """ONE file → raw dicts. The owner's rules (gz seam, fail-closed column check) live here and
    are what the cache calls on a miss — it never re-implements them.

    ⛔⛔ **THE SLUG FILTER RUNS BEFORE THE DICT IS BUILT** [profile-driven]. A 24 h pass constructed
    **583.8 M** `DictReader` rows — 898 s, 58% of a 1,533 s profile — for a ~100-book slate. A
    discarded row now costs one list and one `str.strip`; kept rows are built EXACTLY as
    `DictReader` would (`_dict_row`). With `slugs=None` the original path is used unchanged.

    `first_ts` is a SKIP, never a filter — `_seek_head`'s byte bisection, landing
    `QUOTE_TS_SLACK_S` early, on an approximately-chronological plain CSV; `.csv.gz` and a file
    that moved under the handle keep the full scan. The caller's row filter still decides. Gap
    markers (`ws_down` is BACKDATED to the drop) never steer the bisection. ⚠️ Rows in the skipped
    head are never parsed, so a malformed one there no longer raises.
    """
    with open_csv(path) as handle:
        fh = handle
        if first_ts is not None:
            header_line = handle.readline()
            if header_line:
                _seek_head(path, handle, first_ts, unsteerable=GAP_STATUSES)
                fh = itertools.chain([header_line], handle)
        if slugs is None:
            reader = csv.DictReader(fh)
            missing = [c for c in required if c not in (reader.fieldnames or [])]
            if missing:
                raise ValueError(f"{path}: {label} is missing {', '.join(missing)} "
                                 f"(got {reader.fieldnames})")
            yield from reader
            return
        raw = csv.reader(fh)
        header = next(raw, None)
        if header is None:
            return
        missing = [c for c in required if c not in header]
        if missing:
            raise ValueError(f"{path}: {label} is missing {', '.join(missing)} "
                             f"(got {header})")
        if SLUG_COLUMN not in header:       # nothing to filter on ⇒ behave as before
            for row in raw:
                if row:
                    yield _dict_row(header, row)
            return
        index = header.index(SLUG_COLUMN)
        for row in raw:
            if not row or len(row) <= index or row[index].strip() not in slugs:
                continue
            yield _dict_row(header, row)
