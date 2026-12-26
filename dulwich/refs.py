# refs.py -- For dealing with git refs
# Copyright (C) 2008-2013 Jelmer Vernooij <jelmer@jelmer.uk>
#
# SPDX-License-Identifier: Apache-2.0 OR GPL-2.0-or-later
# Dulwich is dual-licensed under the Apache License, Version 2.0 and the GNU
# General Public License as published by the Free Software Foundation; version 2.0
# or (at your option) any later version. You can redistribute it and/or
# modify it under the terms of either of these two licenses.
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#
# You should have received a copy of the licenses; if not, see
# <http://www.gnu.org/licenses/> for a copy of the GNU General Public License
# and <http://www.apache.org/licenses/LICENSE-2.0> for a copy of the Apache
# License, Version 2.0.
#


"""Ref handling."""

__all__ = [
    "BAD_REF_CHARS",
    "HEADREF",
    "LOCAL_BRANCH_PREFIX",
    "LOCAL_NOTES_PREFIX",
    "LOCAL_REMOTE_PREFIX",
    "LOCAL_REPLACE_PREFIX",
    "LOCAL_TAG_PREFIX",
    "SYMREF",
    "DictRefsContainer",
    "DiskRefsContainer",
    "NamespacedRefsContainer",
    "Ref",
    "RefsContainer",
    "SymrefLoop",
    "check_ref_format",
    "extract_branch_name",
    "extract_tag_name",
    "filter_ref_prefix",
    "is_local_branch",
    "is_per_worktree_ref",
    "local_branch_name",
    "local_replace_name",
    "local_tag_name",
    "locked_ref",
    "parse_remote_ref",
    "parse_symref_value",
    "read_info_refs",
    "read_packed_refs",
    "read_packed_refs_with_peeled",
    "refname_is_safe",
    "set_ref_from_raw",
    "shorten_ref_name",
    "write_packed_refs",
]

import os
import sys
import time
import types
import warnings
from collections.abc import Callable, Iterable, Iterator, Mapping
from contextlib import suppress
from typing import (
    IO,
    TYPE_CHECKING,
    Any,
    BinaryIO,
    NewType,
    Self,
    overload,
)

if TYPE_CHECKING:
    from .config import ConfigFile
    from .file import _GitFile

from .errors import PackedRefsException, RefFormatError
from .file import FileLocked, GitFile, ensure_dir_exists
from .objects import ZERO_SHA, ObjectID, git_line, valid_hexsha

Ref = NewType("Ref", bytes)

HEADREF = Ref(b"HEAD")
SYMREF = b"ref: "
LOCAL_BRANCH_PREFIX = b"refs/heads/"
LOCAL_TAG_PREFIX = b"refs/tags/"
LOCAL_REMOTE_PREFIX = b"refs/remotes/"
LOCAL_NOTES_PREFIX = b"refs/notes/"
LOCAL_REPLACE_PREFIX = b"refs/replace/"
BAD_REF_CHARS: set[int] = set(b"\177 ~^:?*[")


class SymrefLoop(Exception):
    """There is a loop between one or more symrefs."""

    def __init__(self, ref: bytes, depth: int) -> None:
        """Initialize SymrefLoop exception."""
        self.ref = ref
        self.depth = depth


def parse_symref_value(contents: bytes) -> bytes:
    """Parse a symref value.

    Args:
      contents: Contents to parse
    Returns: Destination
    """
    if contents.startswith(SYMREF):
        return contents[len(SYMREF) :].rstrip(b"\r\n")
    raise ValueError(contents)


def check_ref_format(refname: Ref) -> bool:
    """Check if a refname is correctly formatted.

    Implements all the same rules as git-check-ref-format[1].

    [1]
    http://www.kernel.org/pub/software/scm/git/docs/git-check-ref-format.html

    Args:
      refname: The refname to check
    Returns: True if refname is valid, False otherwise
    """
    # These could be combined into one big expression, but are listed
    # separately to parallel [1].
    if refname == b"@":
        return False
    if b"/" not in refname:  # type: ignore[comparison-overlap]
        return False
    if b".." in refname:  # type: ignore[comparison-overlap]
        return False
    for i, c in enumerate(refname):
        if ord(refname[i : i + 1]) < 0o40 or c in BAD_REF_CHARS:
            return False
    if refname[-1] in b"/.":
        return False
    if b"@{" in refname:  # type: ignore[comparison-overlap]
        return False
    if b"\\" in refname:  # type: ignore[comparison-overlap]
        return False
    for component in refname.split(b"/"):
        if not component:
            return False
        if component.startswith(b"."):
            return False
        if component.endswith(b".lock"):
            return False
    return True


def _collapse_slashes(refname: bytes) -> bytes:
    """Collapse runs of consecutive slashes in a ref name into a single slash."""
    return b"/".join(component for component in refname.split(b"/") if component)


# git's isupper() is ASCII-only, so non-ASCII (e.g. UTF-8) bytes never match.
_PSEUDOREF_CHARS = frozenset(b"ABCDEFGHIJKLMNOPQRSTUVWXYZ_")


def refname_is_safe(refname: bytes) -> bool:
    """Check if a refname is safe to use as a path within the ref store.

    This is the equivalent of git's ``refname_is_safe()``: a weaker check than
    :func:`check_ref_format`, meant for refnames that have already been
    resolved (such as the target of a symref read from disk) and only
    establishes that turning the name into a path cannot escape the ref store.

    A name under ``refs/`` must already be normalized, so that neither
    ``refs/../x`` nor ``refs/heads/../../x`` is accepted. Any other name must
    be a pseudoref, i.e. consist only of uppercase letters and underscores
    (e.g. ``HEAD`` or ``MERGE_HEAD``).

    Args:
      refname: The refname to check
    Returns: True if the refname is safe, False otherwise
    """
    if refname.startswith(b"refs/"):
        rest = refname[len(b"refs/") :]
        # rest must not be empty or end with "/"
        if not rest or rest.endswith(b"/"):
            return False
        # refpath() maps "/" onto os.sep, so on Windows a backslash would act
        # as a second separator; check_ref_format rejects it as well.
        if b"\\" in rest:
            return False
        # Unlike git, repeated slashes are tolerated here rather than treated
        # as a denormalized name, because _check_refname still only deprecates
        # them; only "." and ".." components make a name unsafe.
        return not any(c in (b".", b"..") for c in rest.split(b"/"))
    return bool(refname) and set(refname) <= _PSEUDOREF_CHARS


def parse_remote_ref(ref: bytes) -> tuple[bytes, bytes]:
    """Parse a remote ref into remote name and branch name.

    Args:
      ref: Remote ref like b"refs/remotes/origin/main"

    Returns:
      Tuple of (remote_name, branch_name)

    Raises:
      ValueError: If ref is not a valid remote ref
    """
    if not ref.startswith(LOCAL_REMOTE_PREFIX):
        raise ValueError(f"Not a remote ref: {ref!r}")

    # Remove the prefix
    remainder = ref[len(LOCAL_REMOTE_PREFIX) :]

    # Split into remote name and branch name
    parts = remainder.split(b"/", 1)
    if len(parts) != 2:
        raise ValueError(f"Invalid remote ref format: {ref!r}")

    remote_name, branch_name = parts
    return (remote_name, branch_name)


def set_ref_from_raw(refs: "RefsContainer", name: Ref, raw_ref: bytes) -> None:
    """Set a reference from a raw ref value.

    This handles both symbolic refs (starting with 'ref: ') and direct ObjectID refs.

    Args:
      refs: The RefsContainer to set the ref in
      name: The ref name to set
      raw_ref: The raw ref value (either a symbolic ref or an ObjectID)
    """
    if raw_ref.startswith(SYMREF):
        # It's a symbolic ref
        target = Ref(raw_ref[len(SYMREF) :])
        refs.set_symbolic_ref(name, target)
    else:
        # It's a direct ObjectID
        refs[name] = ObjectID(raw_ref)


class RefsContainer:
    """A container for refs."""

    def __init__(
        self,
        logger: Callable[
            [bytes, bytes, bytes, bytes | None, int | None, int | None, bytes], None
        ]
        | None = None,
    ) -> None:
        """Initialize RefsContainer with optional logger function."""
        self._logger = logger

    def _log(
        self,
        ref: bytes,
        old_sha: bytes | None,
        new_sha: bytes | None,
        committer: bytes | None = None,
        timestamp: int | None = None,
        timezone: int | None = None,
        message: bytes | None = None,
    ) -> None:
        if self._logger is None:
            return
        if message is None:
            return
        # Use ZERO_SHA for None values, matching git behavior
        if old_sha is None:
            old_sha = ZERO_SHA
        if new_sha is None:
            new_sha = ZERO_SHA
        self._logger(ref, old_sha, new_sha, committer, timestamp, timezone, message)

    def set_symbolic_ref(
        self,
        name: Ref,
        other: Ref,
        committer: bytes | None = None,
        timestamp: int | None = None,
        timezone: int | None = None,
        message: bytes | None = None,
    ) -> None:
        """Make a ref point at another ref.

        Args:
          name: Name of the ref to set
          other: Name of the ref to point at
          committer: Optional committer name/email
          timestamp: Optional timestamp
          timezone: Optional timezone
          message: Optional message
        """
        raise NotImplementedError(self.set_symbolic_ref)

    def get_packed_refs(self) -> dict[Ref, ObjectID]:
        """Get contents of the packed-refs file.

        Returns: Dictionary mapping ref names to SHA1s

        Note: Will return an empty dictionary when no packed-refs file is
            present.
        """
        raise NotImplementedError(self.get_packed_refs)

    def add_packed_refs(self, new_refs: Mapping[Ref, ObjectID | None]) -> None:
        """Add the given refs as packed refs.

        Args:
          new_refs: A mapping of ref names to targets; if a target is None that
            means remove the ref
        """
        raise NotImplementedError(self.add_packed_refs)

    def get_peeled(self, name: Ref) -> ObjectID | None:
        """Return the cached peeled value of a ref, if available.

        Args:
          name: Name of the ref to peel
        Returns: The peeled value of the ref. If the ref is known not point to
            a tag, this will be the SHA the ref refers to. If the ref may point
            to a tag, but no cached information is available, None is returned.
        """
        return None

    def import_refs(
        self,
        base: Ref,
        other: Mapping[Ref, ObjectID | None],
        committer: bytes | None = None,
        timestamp: bytes | None = None,
        timezone: bytes | None = None,
        message: bytes | None = None,
        prune: bool = False,
    ) -> None:
        """Import refs from another repository.

        Args:
          base: Base ref to import into (e.g., b'refs/remotes/origin')
          other: Dictionary of refs to import
          committer: Optional committer for reflog
          timestamp: Optional timestamp for reflog
          timezone: Optional timezone for reflog
          message: Optional message for reflog
          prune: If True, remove refs not in other
        """
        # Strip a trailing slash so joining ``base`` with a ref name below
        # does not produce a malformed ref with an empty path component
        # (e.g. b'refs/tags/' + b'/' + b'v1.0' -> b'refs/tags//v1.0').
        base = Ref(base.rstrip(b"/"))
        if prune:
            to_delete = set(self.subkeys(base))
        else:
            to_delete = set()
        for name, value in other.items():
            if value is None:
                to_delete.add(name)
            else:
                self.set_if_equals(
                    Ref(b"/".join((base, name))), None, value, message=message
                )
            if to_delete:
                try:
                    to_delete.remove(name)
                except KeyError:
                    pass
        for ref in to_delete:
            self.remove_if_equals(Ref(b"/".join((base, ref))), None, message=message)

    def allkeys(self) -> set[Ref]:
        """All refs present in this container."""
        raise NotImplementedError(self.allkeys)

    def __iter__(self) -> Iterator[Ref]:
        """Iterate over all reference keys."""
        return iter(self.allkeys())

    def keys(self, base: Ref | None = None) -> set[Ref]:
        """Refs present in this container.

        Args:
          base: An optional base to return refs under.
        Returns: An unsorted set of valid refs in this container, including
            packed refs.
        """
        if base is not None:
            return self.subkeys(base)
        else:
            return self.allkeys()

    def subkeys(self, base: Ref) -> set[Ref]:
        """Refs present in this container under a base.

        Args:
          base: The base to return refs under.
        Returns: A set of valid refs in this container under the base; the base
            prefix is stripped from the ref names returned.
        """
        keys: set[Ref] = set()
        base_len = len(base) + 1
        for refname in self.allkeys():
            if refname.startswith(base):
                keys.add(Ref(refname[base_len:]))
        return keys

    def as_dict(self, base: Ref | None = None) -> dict[Ref, ObjectID]:
        """Return the contents of this container as a dictionary."""
        ret: dict[Ref, ObjectID] = {}
        keys = self.keys(base)
        base_bytes: bytes
        if base is None:
            base_bytes = b""
        else:
            base_bytes = base.rstrip(b"/")
        for key in keys:
            try:
                ret[key] = self[Ref((base_bytes + b"/" + key).strip(b"/"))]
            except (SymrefLoop, KeyError):
                continue  # Unable to resolve

        return ret

    def _check_refname(self, name: Ref) -> None:
        """Ensure a refname is valid and lives in refs or is HEAD.

        HEAD is not a valid refname according to git-check-ref-format, but this
        class needs to be able to touch HEAD. Also, check_ref_format expects
        refnames without the leading 'refs/', but this class requires that
        so it cannot touch anything outside the refs dir (or HEAD).

        Args:
          name: The name of the reference.

        Raises:
          KeyError: if a refname is not HEAD or is otherwise not valid.
        """
        if name in (HEADREF, Ref(b"refs/stash")):
            return
        if not name.startswith(b"refs/"):
            raise RefFormatError(name)
        rest = Ref(name[5:])
        if check_ref_format(rest):
            return
        # As of Dulwich 1.2.3 check_ref_format rejects empty path components
        # (e.g. b'refs/tags//v1.0'). Such names were silently accepted before,
        # and some callers (e.g. older Poetry releases) still construct them.
        # Warn rather than raise for now if collapsing repeated slashes would
        # make the name valid, so the only defect is empty components.
        if (
            b"//" in name  # type: ignore[comparison-overlap]
            and check_ref_format(Ref(_collapse_slashes(rest)))
        ):
            warnings.warn(
                f"Ref name {name!r} contains empty path components; "
                "this will be rejected in a future version of Dulwich.",
                DeprecationWarning,
                stacklevel=3,
            )
            return
        raise RefFormatError(name)

    def _check_ref_value(self, ref: ObjectID) -> None:
        """Ensure a ref value is a valid object id or a symref.

        Args:
          ref: The value a ref is being set to.

        Raises:
          ValueError: if the value is neither a valid sha nor a symref.
        """
        if not (valid_hexsha(ref) or ref.startswith(SYMREF)):
            raise ValueError(f"{ref!r} must be a valid sha or a symref")

    def read_ref(self, refname: Ref) -> bytes | None:
        """Read a reference without following any references.

        Args:
          refname: The name of the reference
        Returns: The contents of the ref file, or None if it does
            not exist.
        """
        contents = self.read_loose_ref(refname)
        if not contents:
            contents = self.get_packed_refs().get(refname, None)
        return contents

    def read_loose_ref(self, name: Ref) -> bytes | None:
        """Read a loose reference and return its contents.

        Args:
          name: the refname to read
        Returns: The contents of the ref file, or None if it does
            not exist.
        """
        raise NotImplementedError(self.read_loose_ref)

    def follow(self, name: Ref) -> tuple[list[Ref], ObjectID | None]:
        """Follow a reference name.

        Returns: a tuple of (refnames, sha), wheres refnames are the names of
            references in the chain
        """
        contents: bytes | None = SYMREF + name
        depth = 0
        refnames: list[Ref] = []
        while contents and contents.startswith(SYMREF):
            refname = Ref(contents[len(SYMREF) :])
            refnames.append(refname)
            contents = self.read_ref(refname)
            if not contents:
                break
            depth += 1
            if depth > 5:
                raise SymrefLoop(name, depth)
        return refnames, ObjectID(contents) if contents else None

    def __contains__(self, refname: Ref) -> bool:
        """Check if a reference exists."""
        if self.read_ref(refname):
            return True
        return False

    def __getitem__(self, name: Ref) -> ObjectID:
        """Get the SHA1 for a reference name.

        This method follows all symbolic references.
        """
        _, sha = self.follow(name)
        if sha is None:
            raise KeyError(name)
        return sha

    def set_if_equals(
        self,
        name: Ref,
        old_ref: ObjectID | None,
        new_ref: ObjectID,
        committer: bytes | None = None,
        timestamp: int | None = None,
        timezone: int | None = None,
        message: bytes | None = None,
    ) -> bool:
        """Set a refname to new_ref only if it currently equals old_ref.

        This method follows all symbolic references if applicable for the
        subclass, and can be used to perform an atomic compare-and-swap
        operation.

        Args:
          name: The refname to set.
          old_ref: The old sha the refname must refer to, or None to set
            unconditionally.
          new_ref: The new sha the refname will refer to.
          committer: Optional committer name/email
          timestamp: Optional timestamp
          timezone: Optional timezone
          message: Message for reflog
        Returns: True if the set was successful, False otherwise.
        """
        raise NotImplementedError(self.set_if_equals)

    def add_if_new(
        self,
        name: Ref,
        ref: ObjectID,
        committer: bytes | None = None,
        timestamp: int | None = None,
        timezone: int | None = None,
        message: bytes | None = None,
    ) -> bool:
        """Add a new reference only if it does not already exist.

        Args:
          name: Ref name
          ref: Ref value
          committer: Optional committer name/email
          timestamp: Optional timestamp
          timezone: Optional timezone
          message: Optional message for reflog
        """
        raise NotImplementedError(self.add_if_new)

    def __setitem__(self, name: Ref, ref: ObjectID) -> None:
        """Set a reference name to point to the given SHA1.

        This method follows all symbolic references if applicable for the
        subclass.

        Note: This method unconditionally overwrites the contents of a
            reference. To update atomically only if the reference has not
            changed, use set_if_equals().

        Args:
          name: The refname to set.
          ref: The new sha the refname will refer to.
        """
        self._check_ref_value(ref)
        self.set_if_equals(name, None, ref)

    def remove_if_equals(
        self,
        name: Ref,
        old_ref: ObjectID | None,
        committer: bytes | None = None,
        timestamp: int | None = None,
        timezone: int | None = None,
        message: bytes | None = None,
    ) -> bool:
        """Remove a refname only if it currently equals old_ref.

        This method does not follow symbolic references, even if applicable for
        the subclass. It can be used to perform an atomic compare-and-delete
        operation.

        Args:
          name: The refname to delete.
          old_ref: The old sha the refname must refer to, or None to
            delete unconditionally.
          committer: Optional committer name/email
          timestamp: Optional timestamp
          timezone: Optional timezone
          message: Message for reflog
        Returns: True if the delete was successful, False otherwise.
        """
        raise NotImplementedError(self.remove_if_equals)

    def __delitem__(self, name: Ref) -> None:
        """Remove a refname.

        This method does not follow symbolic references, even if applicable for
        the subclass.

        Note: This method unconditionally deletes the contents of a reference.
            To delete atomically only if the reference has not changed, use
            remove_if_equals().

        Args:
          name: The refname to delete.
        """
        self.remove_if_equals(name, None)

    def get_symrefs(self) -> dict[Ref, Ref]:
        """Get a dict with all symrefs in this container.

        Returns: Dictionary mapping source ref to target ref
        """
        ret: dict[Ref, Ref] = {}
        for src in self.allkeys():
            try:
                ref_value = self.read_ref(src)
                assert ref_value is not None
                dst = parse_symref_value(ref_value)
            except ValueError:
                pass
            else:
                ret[src] = Ref(dst)
        return ret

    def pack_refs(self, all: bool = False) -> None:
        """Pack loose refs into packed-refs file.

        Args:
            all: If True, pack all refs. If False, only pack tags.
        """
        raise NotImplementedError(self.pack_refs)


class DictRefsContainer(RefsContainer):
    """RefsContainer backed by a simple dict.

    This container does not support symbolic or packed references and is not
    threadsafe.
    """

    def __init__(
        self,
        refs: dict[Ref, bytes],
        logger: Callable[
            [
                bytes,
                bytes | None,
                bytes | None,
                bytes | None,
                int | None,
                int | None,
                bytes | None,
            ],
            None,
        ]
        | None = None,
    ) -> None:
        """Initialize DictRefsContainer with refs dictionary and optional logger."""
        super().__init__(logger=logger)
        self._refs = refs
        self._peeled: dict[Ref, ObjectID] = {}
        self._watchers: set[Any] = set()

    def allkeys(self) -> set[Ref]:
        """Return all reference keys."""
        return set(self._refs.keys())

    def read_loose_ref(self, name: Ref) -> bytes | None:
        """Read a loose reference."""
        return self._refs.get(name, None)

    def get_packed_refs(self) -> dict[Ref, ObjectID]:
        """Get packed references."""
        return {}

    def _notify(self, ref: bytes, newsha: bytes | None) -> None:
        for watcher in self._watchers:
            watcher._notify((ref, newsha))

    def set_symbolic_ref(
        self,
        name: Ref,
        other: Ref,
        committer: bytes | None = None,
        timestamp: int | None = None,
        timezone: int | None = None,
        message: bytes | None = None,
    ) -> None:
        """Make a ref point at another ref.

        Args:
          name: Name of the ref to set
          other: Name of the ref to point at
          committer: Optional committer name for reflog
          timestamp: Optional timestamp for reflog
          timezone: Optional timezone for reflog
          message: Optional message for reflog
        """
        old = self.follow(name)[-1]
        new = SYMREF + other
        self._refs[name] = new
        self._notify(name, new)
        self._log(
            name,
            old,
            new,
            committer=committer,
            timestamp=timestamp,
            timezone=timezone,
            message=message,
        )

    def set_if_equals(
        self,
        name: Ref,
        old_ref: ObjectID | None,
        new_ref: ObjectID,
        committer: bytes | None = None,
        timestamp: int | None = None,
        timezone: int | None = None,
        message: bytes | None = None,
    ) -> bool:
        """Set a refname to new_ref only if it currently equals old_ref.

        This method follows all symbolic references, and can be used to perform
        an atomic compare-and-swap operation.

        Args:
          name: The refname to set.
          old_ref: The old sha the refname must refer to, or None to set
            unconditionally.
          new_ref: The new sha the refname will refer to.
          committer: Optional committer name for reflog
          timestamp: Optional timestamp for reflog
          timezone: Optional timezone for reflog
          message: Optional message for reflog

        Returns:
          True if the set was successful, False otherwise.
        """
        self._check_ref_value(new_ref)
        if old_ref is not None and self._refs.get(name, ZERO_SHA) != old_ref:
            return False
        # Only update the specific ref requested, not the whole chain
        self._check_refname(name)
        old = self._refs.get(name)
        self._refs[name] = new_ref
        self._notify(name, new_ref)
        self._log(
            name,
            old,
            new_ref,
            committer=committer,
            timestamp=timestamp,
            timezone=timezone,
            message=message,
        )
        return True

    def add_if_new(
        self,
        name: Ref,
        ref: ObjectID,
        committer: bytes | None = None,
        timestamp: int | None = None,
        timezone: int | None = None,
        message: bytes | None = None,
    ) -> bool:
        """Add a new reference only if it does not already exist.

        Args:
          name: Ref name
          ref: Ref value
          committer: Optional committer name for reflog
          timestamp: Optional timestamp for reflog
          timezone: Optional timezone for reflog
          message: Optional message for reflog

        Returns:
          True if the add was successful, False otherwise.
        """
        self._check_ref_value(ref)
        if name in self._refs:
            return False
        self._refs[name] = ref
        self._notify(name, ref)
        self._log(
            name,
            None,
            ref,
            committer=committer,
            timestamp=timestamp,
            timezone=timezone,
            message=message,
        )
        return True

    def remove_if_equals(
        self,
        name: Ref,
        old_ref: ObjectID | None,
        committer: bytes | None = None,
        timestamp: int | None = None,
        timezone: int | None = None,
        message: bytes | None = None,
    ) -> bool:
        """Remove a refname only if it currently equals old_ref.

        This method does not follow symbolic references. It can be used to
        perform an atomic compare-and-delete operation.

        Args:
          name: The refname to delete.
          old_ref: The old sha the refname must refer to, or None to
            delete unconditionally.
          committer: Optional committer name for reflog
          timestamp: Optional timestamp for reflog
          timezone: Optional timezone for reflog
          message: Optional message for reflog

        Returns:
          True if the delete was successful, False otherwise.
        """
        if old_ref is not None and self._refs.get(name, ZERO_SHA) != old_ref:
            return False
        try:
            old = self._refs.pop(name)
        except KeyError:
            pass
        else:
            self._notify(name, None)
            self._log(
                name,
                old,
                None,
                committer=committer,
                timestamp=timestamp,
                timezone=timezone,
                message=message,
            )
        return True

    def get_peeled(self, name: Ref) -> ObjectID | None:
        """Get peeled version of a reference."""
        return self._peeled.get(name)

    def _update(self, refs: Mapping[Ref, ObjectID]) -> None:
        """Update multiple refs; intended only for testing."""
        # TODO(dborowitz): replace this with a public function that uses
        # set_if_equal.
        for ref, sha in refs.items():
            self.set_if_equals(ref, None, sha)

    def _update_peeled(self, peeled: Mapping[Ref, ObjectID]) -> None:
        """Update cached peeled refs; intended only for testing."""
        self._peeled.update(peeled)


#: Identity of a particular packed-refs file, used to detect that the file a
#: cache was populated from has since been replaced.
_PackedRefsKey = tuple[int, ...]


def _packed_refs_key(st: os.stat_result) -> _PackedRefsKey:
    """Build a key identifying the packed-refs file described by ``st``.

    The fields mirror those git compares in ``match_stat_data()`` when
    deciding whether a file it has cached has been replaced. Size alone is a
    weak signal here, since repacking refs often produces a file of identical
    length, so the inode and timestamps do most of the work.

    Args:
      st: Stat result for a packed-refs file.
    Returns: An opaque, comparable key.
    """
    if sys.platform == "win32":
        # os.stat() reports the creation time as st_ctime and os.fstat() the
        # change time, so keys for the same file would never compare equal.
        return (st.st_ino, st.st_dev, st.st_size, st.st_mtime_ns)
    else:
        return (st.st_ino, st.st_dev, st.st_size, st.st_mtime_ns, st.st_ctime_ns)


class DiskRefsContainer(RefsContainer):
    """Refs container that reads refs from disk."""

    def __init__(
        self,
        path: str | bytes | os.PathLike[str],
        worktree_path: str | bytes | os.PathLike[str] | None = None,
        logger: Callable[
            [bytes, bytes, bytes, bytes | None, int | None, int | None, bytes], None
        ]
        | None = None,
        packed_refs_lock_timeout: float = 1.0,
    ) -> None:
        """Initialize DiskRefsContainer.

        Args:
          path: Path to the repository's common directory
          worktree_path: Path to the worktree's control directory, if any
          logger: Optional reflog writer
          packed_refs_lock_timeout: How long to keep retrying to take
            packed-refs.lock, in seconds (git's core.packedRefsTimeout).
            A negative value retries forever.
        """
        super().__init__(logger=logger)
        self.packed_refs_lock_timeout = packed_refs_lock_timeout
        # Convert path-like objects to strings, then to bytes for Git compatibility
        self.path = os.fsencode(os.fspath(path))
        if worktree_path is None:
            self.worktree_path = self.path
        else:
            self.worktree_path = os.fsencode(os.fspath(worktree_path))
        self._packed_refs: dict[Ref, ObjectID] | None = None
        self._peeled_refs: dict[Ref, ObjectID] | None = None
        self._packed_refs_key: _PackedRefsKey | None = None

    def __repr__(self) -> str:
        """Return string representation of DiskRefsContainer."""
        return f"{self.__class__.__name__}({self.path!r})"

    def _iter_dir(
        self,
        path: bytes,
        base: bytes,
        dir_filter: Callable[[bytes], bool] | None = None,
    ) -> Iterator[Ref]:
        refspath = os.path.join(path, base.rstrip(b"/"))
        prefix_len = len(os.path.join(path, b""))

        for root, dirs, files in os.walk(refspath):
            directory = root[prefix_len:]
            if os.path.sep != "/":
                directory = directory.replace(os.fsencode(os.path.sep), b"/")
            if dir_filter is not None:
                dirs[:] = [
                    d for d in dirs if dir_filter(b"/".join([directory, d, b""]))
                ]

            for filename in files:
                refname = b"/".join([directory, filename])
                if check_ref_format(Ref(refname)):
                    yield Ref(refname)

    def _iter_loose_refs(self, base: bytes = b"refs/") -> Iterator[Ref]:
        base = base.rstrip(b"/") + b"/"
        search_paths: list[tuple[bytes, Callable[[bytes], bool] | None]] = []
        if base != b"refs/":
            path = self.worktree_path if is_per_worktree_ref(base) else self.path
            search_paths.append((path, None))
        elif self.worktree_path == self.path:
            # Iterate through all the refs from the main worktree
            search_paths.append((self.path, None))
        else:
            # Iterate through all the shared refs from the commondir, excluding per-worktree refs
            search_paths.append((self.path, lambda r: not is_per_worktree_ref(r)))
            # Iterate through all the per-worktree refs from the worktree's gitdir
            search_paths.append((self.worktree_path, is_per_worktree_ref))

        for path, dir_filter in search_paths:
            yield from self._iter_dir(path, base, dir_filter=dir_filter)

    def subkeys(self, base: Ref) -> set[Ref]:
        """Return subkeys under a given base reference path."""
        subkeys: set[Ref] = set()

        for key in self._iter_loose_refs(base):
            if key.startswith(base):
                subkeys.add(Ref(key[len(base) :].strip(b"/")))

        for key in self.get_packed_refs():
            if key.startswith(base):
                subkeys.add(Ref(key[len(base) :].strip(b"/")))
        return subkeys

    def allkeys(self) -> set[Ref]:
        """Return all reference keys."""
        allkeys: set[Ref] = set()
        if os.path.exists(self.refpath(HEADREF)):
            allkeys.add(Ref(HEADREF))

        allkeys.update(self._iter_loose_refs())
        allkeys.update(self.get_packed_refs())
        return allkeys

    def refpath(self, name: bytes) -> bytes:
        """Return the disk path of a ref."""
        path = name
        if os.path.sep != "/":
            path = path.replace(b"/", os.fsencode(os.path.sep))

        root_dir = self.worktree_path if is_per_worktree_ref(name) else self.path
        return os.path.join(root_dir, path)

    def _current_packed_refs_key(self) -> _PackedRefsKey | None:
        """Identify the packed-refs file currently on disk.

        Returns: An opaque key for the current packed-refs file, or None if
            no packed-refs file is present.
        """
        try:
            st = os.stat(os.path.join(self.path, b"packed-refs"))
        except FileNotFoundError:
            return None
        return _packed_refs_key(st)

    def _invalidate_packed_refs_cache(self) -> None:
        """Discard cached packed and peeled refs."""
        self._packed_refs = None
        self._peeled_refs = None
        self._packed_refs_key = None

    def get_packed_refs(self) -> dict[Ref, ObjectID]:
        """Get contents of the packed-refs file.

        Returns: Dictionary mapping ref names to SHA1s

        Note: Will return an empty dictionary when no packed-refs file is
            present.
        """
        if (
            self._packed_refs is not None
            and self._packed_refs_key != self._current_packed_refs_key()
        ):
            # The packed-refs file was replaced underneath us, most likely by
            # another process packing or unpacking refs. Drop the stale cache
            # so that it is reloaded below.
            self._invalidate_packed_refs_cache()

        if self._packed_refs is None:
            # set both to empty because we want _peeled_refs to be
            # None if and only if _packed_refs is also None.
            self._packed_refs = {}
            self._peeled_refs = {}
            self._packed_refs_key = None
            path = os.path.join(self.path, b"packed-refs")
            try:
                f = GitFile(path, "rb")
            except FileNotFoundError:
                return {}
            with f:
                first_line = next(iter(f)).rstrip()
                if first_line.startswith(b"# pack-refs") and b" peeled" in first_line:
                    for sha, name, peeled in read_packed_refs_with_peeled(f):
                        self._packed_refs[name] = sha
                        if peeled:
                            self._peeled_refs[name] = peeled
                else:
                    f.seek(0)
                    for sha, name in read_packed_refs(f):
                        self._packed_refs[name] = sha
                # Record which file the cache was populated from, so that a
                # later replacement of it can be detected. Stat the open file
                # rather than the path to avoid picking up a newer file that
                # was renamed into place while we were reading.
                self._packed_refs_key = _packed_refs_key(os.fstat(f.fileno()))
        return self._packed_refs

    def add_packed_refs(self, new_refs: Mapping[Ref, ObjectID | None]) -> None:
        """Add the given refs as packed refs.

        Args:
          new_refs: A mapping of ref names to targets; if a target is None that
            means remove the ref
        """
        if not new_refs:
            return

        path = os.path.join(self.path, b"packed-refs")

        try:
            with GitFile(path, "wb") as f:
                # reread cached refs from disk, while holding the lock
                packed_refs = self.get_packed_refs().copy()

                for ref, target in new_refs.items():
                    # sanity check
                    if ref == HEADREF:
                        raise ValueError("cannot pack HEAD")

                    # remove any loose refs pointing to this one -- please
                    # note that this bypasses remove_if_equals as we don't
                    # want to affect packed refs in here
                    with suppress(OSError):
                        os.remove(self.refpath(ref))

                    if target is not None:
                        packed_refs[ref] = target
                    else:
                        packed_refs.pop(ref, None)

                write_packed_refs(f, packed_refs, self._peeled_refs)
        finally:
            # Do not stat the path and associate that identity with the data
            # just written: another writer can replace packed-refs after the
            # lock is released but before the stat. Reload on the next access
            # instead.
            self._invalidate_packed_refs_cache()

    def get_peeled(self, name: Ref) -> ObjectID | None:
        """Return the cached peeled value of a ref, if available.

        Args:
          name: Name of the ref to peel
        Returns: The peeled value of the ref. If the ref is known not point to
            a tag, this will be the SHA the ref refers to. If the ref may point
            to a tag, but no cached information is available, None is returned.
        """
        self.get_packed_refs()
        if (
            self._peeled_refs is None
            or self._packed_refs is None
            or name not in self._packed_refs
        ):
            # No cache: no peeled refs were read, or this ref is loose
            return None
        if name in self._peeled_refs:
            return self._peeled_refs[name]
        else:
            # Known not peelable
            return self[name]

    def read_loose_ref(self, name: Ref) -> bytes | None:
        """Read a reference file and return its contents.

        If the reference file a symbolic reference, only read the first line of
        the file. Otherwise, read the hash (40 bytes for SHA1, 64 bytes for SHA256).

        Args:
          name: the refname to read, relative to refpath
        Returns: The contents of the ref file, or None if the file does not
            exist.

        Raises:
          IOError: if any other error occurs
        """
        # Validate the name before turning it into a path.
        try:
            self._check_refname(name)
        except RefFormatError:
            return None
        return self._read_loose_ref_file(name)

    def _read_loose_ref_file(self, name: Ref) -> bytes | None:
        """Read a reference file without validating its name.

        Callers must have checked the name with :func:`refname_is_safe`.
        """
        filename = self.refpath(name)
        try:
            with GitFile(filename, "rb") as f:
                header = f.read(len(SYMREF))
                if header == SYMREF:
                    # Read only the first line
                    return header + next(iter(f)).rstrip(b"\r\n")
                else:
                    # Read the entire line to get the full hash (handles both SHA1 and SHA256)
                    f.seek(0)
                    line = f.readline().rstrip(b"\r\n")
                    return line
        except (OSError, UnicodeError):
            # don't assume anything specific about the error; in
            # particular, invalid or forbidden paths can raise weird
            # errors depending on the specific operating system
            return None

    def _lock_packed_refs(self) -> "_GitFile":
        """Take packed-refs.lock, retrying for a short while if it is held.

        Returns: The lock file. The caller must abort it when done.

        Raises:
          FileLocked: if the lock is still held when the timeout expires.
        """
        path = os.path.join(self.path, b"packed-refs")
        timeout = self.packed_refs_lock_timeout
        deadline = time.monotonic() + (timeout if timeout >= 0 else float("inf"))
        delay = 0.001
        while True:
            try:
                return GitFile(path, "wb")
            except FileLocked:
                if time.monotonic() >= deadline:
                    raise
                time.sleep(delay)
                delay = min(delay * 2, 0.1)

    def _delete_ref_under_locks(self, name: Ref, filename: bytes) -> None:
        """Delete a ref from packed-refs and then its loose file.

        The caller must hold both the loose ref lock and packed-refs.lock,
        and keep holding them until this returns. The packed entry is removed
        first, by writing packed-refs.new and renaming it into place, so that
        a failure leaves both representations untouched and the lock is never
        released while the loose file still exists.

        Args:
          name: The ref to delete.
          filename: Path of the loose ref file.
        """
        # While we hold packed-refs.lock the file can only change by being
        # renamed into place, which the stat check in get_packed_refs()
        # notices, so the cache does not need to be invalidated here.
        packed_refs = self.get_packed_refs()
        if name in packed_refs:
            packed_refs = packed_refs.copy()
            del packed_refs[name]
            peeled_refs = (
                self._peeled_refs.copy() if self._peeled_refs is not None else None
            )
            if peeled_refs is not None:
                peeled_refs.pop(name, None)
            packed_path = os.path.join(self.path, b"packed-refs")
            new_path = packed_path + b".new"
            # A leftover from an interrupted delete; nobody else can be
            # using it while we hold the lock.
            with suppress(FileNotFoundError):
                os.remove(new_path)
            try:
                fd = os.open(
                    new_path,
                    os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_BINARY", 0),
                    0o644,
                )
                with os.fdopen(fd, "wb") as f:
                    write_packed_refs(f, packed_refs, peeled_refs)
                    f.flush()
                    os.fsync(f.fileno())
                os.replace(new_path, packed_path)
            except BaseException:
                with suppress(OSError):
                    os.remove(new_path)
                raise
            finally:
                self._invalidate_packed_refs_cache()

        # The loose ref goes last, still under both locks.
        with suppress(FileNotFoundError):
            os.remove(filename)

    def set_symbolic_ref(
        self,
        name: Ref,
        other: Ref,
        committer: bytes | None = None,
        timestamp: int | None = None,
        timezone: int | None = None,
        message: bytes | None = None,
    ) -> None:
        """Make a ref point at another ref.

        Args:
          name: Name of the ref to set
          other: Name of the ref to point at
          committer: Optional committer name
          timestamp: Optional timestamp
          timezone: Optional timezone
          message: Optional message to describe the change
        """
        self._check_refname(name)
        self._check_refname(other)
        filename = self.refpath(name)
        f = GitFile(filename, "wb")
        try:
            f.write(SYMREF + other + b"\n")
            sha = self.follow(name)[-1]
            self._log(
                name,
                sha,
                sha,
                committer=committer,
                timestamp=timestamp,
                timezone=timezone,
                message=message,
            )
        except BaseException:
            f.abort()
            raise
        else:
            f.close()

    def set_if_equals(
        self,
        name: Ref,
        old_ref: ObjectID | None,
        new_ref: ObjectID,
        committer: bytes | None = None,
        timestamp: int | None = None,
        timezone: int | None = None,
        message: bytes | None = None,
    ) -> bool:
        """Set a refname to new_ref only if it currently equals old_ref.

        This method follows all symbolic references, and can be used to perform
        an atomic compare-and-swap operation.

        Args:
          name: The refname to set.
          old_ref: The old sha the refname must refer to, or None to set
            unconditionally.
          new_ref: The new sha the refname will refer to.
          committer: Optional committer name
          timestamp: Optional timestamp
          timezone: Optional timezone
          message: Set message for reflog
        Returns: True if the set was successful, False otherwise.
        """
        self._check_refname(name)
        self._check_ref_value(new_ref)
        try:
            realnames, _ = self.follow(name)
            realname = realnames[-1]
        except (KeyError, IndexError, SymrefLoop):
            realname = name
        # The resolved symref target may escape the ref store.
        if not refname_is_safe(realname):
            raise RefFormatError(realname)
        filename = self.refpath(realname)

        # make sure none of the ancestor folders is in packed refs
        probe_ref = Ref(os.path.dirname(realname))
        packed_refs = self.get_packed_refs()
        while probe_ref:
            if packed_refs.get(probe_ref, None) is not None:
                raise NotADirectoryError(filename)
            probe_ref = Ref(os.path.dirname(probe_ref))

        ensure_dir_exists(os.path.dirname(filename))
        with GitFile(filename, "wb") as f:
            if old_ref is not None:
                try:
                    # read again while holding the lock to handle race conditions
                    orig_ref = self._read_loose_ref_file(realname)
                    if orig_ref is None:
                        orig_ref = self.get_packed_refs().get(realname, ZERO_SHA)
                    if orig_ref != old_ref:
                        f.abort()
                        return False
                except OSError:
                    f.abort()
                    raise

            # Check if ref already has the desired value while holding the lock
            # This avoids fsync when ref is unchanged but still detects lock conflicts
            current_ref = self._read_loose_ref_file(realname)
            if current_ref is None:
                current_ref = packed_refs.get(realname, None)

            if current_ref is not None and current_ref == new_ref:
                # Ref already has desired value, abort write to avoid fsync
                f.abort()
                return True

            try:
                f.write(new_ref + b"\n")
            except OSError:
                f.abort()
                raise
            self._log(
                realname,
                old_ref,
                new_ref,
                committer=committer,
                timestamp=timestamp,
                timezone=timezone,
                message=message,
            )
        return True

    def add_if_new(
        self,
        name: Ref,
        ref: ObjectID,
        committer: bytes | None = None,
        timestamp: int | None = None,
        timezone: int | None = None,
        message: bytes | None = None,
    ) -> bool:
        """Add a new reference only if it does not already exist.

        This method follows symrefs, and only ensures that the last ref in the
        chain does not exist.

        Args:
          name: The refname to set.
          ref: The new sha the refname will refer to.
          committer: Optional committer name
          timestamp: Optional timestamp
          timezone: Optional timezone
          message: Optional message for reflog
        Returns: True if the add was successful, False otherwise.
        """
        self._check_refname(name)
        self._check_ref_value(ref)
        try:
            realnames, contents = self.follow(name)
            if contents is not None:
                return False
            realname = realnames[-1]
        except (KeyError, IndexError):
            realname = name
        if not refname_is_safe(realname):
            raise RefFormatError(realname)
        filename = self.refpath(realname)
        ensure_dir_exists(os.path.dirname(filename))
        with GitFile(filename, "wb") as f:
            if os.path.exists(filename) or name in self.get_packed_refs():
                f.abort()
                return False
            try:
                f.write(ref + b"\n")
            except OSError:
                f.abort()
                raise
            else:
                self._log(
                    name,
                    None,
                    ref,
                    committer=committer,
                    timestamp=timestamp,
                    timezone=timezone,
                    message=message,
                )
        return True

    def remove_if_equals(
        self,
        name: Ref,
        old_ref: ObjectID | None,
        committer: bytes | None = None,
        timestamp: int | None = None,
        timezone: int | None = None,
        message: bytes | None = None,
    ) -> bool:
        """Remove a refname only if it currently equals old_ref.

        This method does not follow symbolic references. It can be used to
        perform an atomic compare-and-delete operation.

        Args:
          name: The refname to delete.
          old_ref: The old sha the refname must refer to, or None to
            delete unconditionally.
          committer: Optional committer name
          timestamp: Optional timestamp
          timezone: Optional timezone
          message: Optional message
        Returns: True if the delete was successful, False otherwise.
        """
        self._check_refname(name)
        filename = self.refpath(name)
        ensure_dir_exists(os.path.dirname(filename))
        f = GitFile(filename, "wb")
        try:
            packed_lock = self._lock_packed_refs()
            try:
                if old_ref is not None:
                    orig_ref = self.read_loose_ref(name)
                    if orig_ref is None:
                        orig_ref = self.get_packed_refs().get(name)
                        if orig_ref is None:
                            orig_ref = ZERO_SHA
                    if orig_ref != old_ref:
                        return False

                self._delete_ref_under_locks(name, filename)
            finally:
                # never committed, we only wanted the lock
                packed_lock.abort()
            self._log(
                name,
                old_ref,
                None,
                committer=committer,
                timestamp=timestamp,
                timezone=timezone,
                message=message,
            )
        finally:
            # never write, we just wanted the lock
            f.abort()

        # outside of the lock, clean-up any parent directory that might now
        # be empty. this ensures that re-creating a reference of the same
        # name of what was previously a directory works as expected
        parent = name
        while True:
            try:
                parent_bytes, _ = parent.rsplit(b"/", 1)
                parent = Ref(parent_bytes)
            except ValueError:
                break

            if parent == b"refs":
                break
            parent_filename = self.refpath(parent)
            try:
                os.rmdir(parent_filename)
            except OSError:
                # this can be caused by the parent directory being
                # removed by another process, being not empty, etc.
                # in any case, this is non fatal because we already
                # removed the reference, just ignore it
                break

        return True

    def pack_refs(self, all: bool = False) -> None:
        """Pack loose refs into packed-refs file.

        Args:
            all: If True, pack all refs. If False, only pack tags.
        """
        refs_to_pack: dict[Ref, ObjectID | None] = {}
        for ref in self.allkeys():
            if ref == HEADREF:
                # Never pack HEAD
                continue
            if all or ref.startswith(LOCAL_TAG_PREFIX):
                try:
                    sha = self[ref]
                    if sha:
                        refs_to_pack[ref] = sha
                except KeyError:
                    # Broken ref, skip it
                    pass

        if refs_to_pack:
            self.add_packed_refs(refs_to_pack)


def _split_ref_line(line: bytes) -> tuple[ObjectID, Ref]:
    """Split a single ref line into a tuple of SHA1 and name."""
    fields = line.rstrip(b"\n\r").split(b" ")
    if len(fields) != 2:
        raise PackedRefsException(f"invalid ref line {line!r}")
    sha, name = fields
    if not valid_hexsha(sha):
        raise PackedRefsException(f"Invalid hex sha {sha!r}")
    if not check_ref_format(Ref(name)):
        raise PackedRefsException(f"invalid ref name {name!r}")
    return (ObjectID(sha), Ref(name))


def read_packed_refs(f: IO[bytes]) -> Iterator[tuple[ObjectID, Ref]]:
    """Read a packed refs file.

    Args:
      f: file-like object to read from
    Returns: Iterator over tuples with SHA1s and ref names.
    """
    for line in f:
        if line.startswith(b"#"):
            # Comment
            continue
        if line.startswith(b"^"):
            raise PackedRefsException("found peeled ref in packed-refs without peeled")
        yield _split_ref_line(line)


def read_packed_refs_with_peeled(
    f: IO[bytes],
) -> Iterator[tuple[ObjectID, Ref, ObjectID | None]]:
    """Read a packed refs file including peeled refs.

    Assumes the "# pack-refs with: peeled" line was already read. Yields tuples
    with ref names, SHA1s, and peeled SHA1s (or None).

    Args:
      f: file-like object to read from, seek'ed to the second line
    """
    last = None
    for line in f:
        if line.startswith(b"#"):
            continue
        line = line.rstrip(b"\r\n")
        if line.startswith(b"^"):
            if not last:
                raise PackedRefsException("unexpected peeled ref line")
            if not valid_hexsha(line[1:]):
                raise PackedRefsException(f"Invalid hex sha {line[1:]!r}")
            sha, name = _split_ref_line(last)
            last = None
            yield (sha, name, ObjectID(line[1:]))
        else:
            if last:
                sha, name = _split_ref_line(last)
                yield (sha, name, None)
            last = line
    if last:
        sha, name = _split_ref_line(last)
        yield (sha, name, None)


def write_packed_refs(
    f: IO[bytes],
    packed_refs: Mapping[Ref, ObjectID],
    peeled_refs: Mapping[Ref, ObjectID] | None = None,
) -> None:
    """Write a packed refs file.

    Args:
      f: empty file-like object to write to
      packed_refs: dict of refname to sha of packed refs to write
      peeled_refs: dict of refname to peeled value of sha
    """
    if peeled_refs is None:
        peeled_refs = {}
    else:
        f.write(b"# pack-refs with: peeled\n")
    for refname in sorted(packed_refs.keys()):
        f.write(git_line(packed_refs[refname], refname))
        if refname in peeled_refs:
            f.write(b"^" + peeled_refs[refname] + b"\n")


def read_info_refs(f: BinaryIO) -> dict[Ref, ObjectID]:
    """Read info/refs file.

    Args:
      f: File-like object to read from

    Returns:
      Dictionary mapping ref names to SHA1s
    """
    ret: dict[Ref, ObjectID] = {}
    for line_no, line in enumerate(f.readlines(), 1):
        stripped = line.rstrip(b"\r\n")
        parts = stripped.split(b"\t", 1)
        if len(parts) != 2:
            raise ValueError(
                f"Invalid info/refs format at line {line_no}: "
                f"expected '<sha>\\t<refname>', got {stripped[:100]!r}"
            )
        (sha, name) = parts
        ret[Ref(name)] = ObjectID(sha)
    return ret


def is_local_branch(x: bytes) -> bool:
    """Check if a ref name is a local branch."""
    return x.startswith(LOCAL_BRANCH_PREFIX)


def _strip_leading_slash(name: bytes, kind: str) -> bytes:
    """Strip a leading slash from a short ref name, warning if one is present.

    A leading slash here means the caller stripped a ref prefix incorrectly
    (e.g. used ``ref[len(b"refs/tags"):]`` instead of ``len(b"refs/tags/")``).
    Joining such a name with a prefix would produce a malformed ref with an
    empty path component. Warn rather than raise for now; this will become an
    error in a future release.
    """
    if not name.startswith(b"/"):
        return name
    warnings.warn(
        f"{kind} name must not start with a slash: {name!r}; "
        "this will be rejected in a future version of Dulwich.",
        DeprecationWarning,
        stacklevel=3,
    )
    return name.lstrip(b"/")


def local_branch_name(name: bytes) -> Ref:
    """Build a full branch ref from a short name.

    Args:
      name: Short branch name (e.g., b"master") or full ref

    Returns:
      Full branch ref name (e.g., b"refs/heads/master")

    Examples:
      >>> local_branch_name(b"master")
      b'refs/heads/master'
      >>> local_branch_name(b"refs/heads/master")
      b'refs/heads/master'
    """
    if name.startswith(LOCAL_BRANCH_PREFIX):
        return Ref(name)
    return Ref(LOCAL_BRANCH_PREFIX + _strip_leading_slash(name, "Branch"))


def local_tag_name(name: bytes) -> Ref:
    """Build a full tag ref from a short name.

    Args:
      name: Short tag name (e.g., b"v1.0") or full ref

    Returns:
      Full tag ref name (e.g., b"refs/tags/v1.0")

    Examples:
      >>> local_tag_name(b"v1.0")
      b'refs/tags/v1.0'
      >>> local_tag_name(b"refs/tags/v1.0")
      b'refs/tags/v1.0'
    """
    if name.startswith(LOCAL_TAG_PREFIX):
        return Ref(name)
    return Ref(LOCAL_TAG_PREFIX + _strip_leading_slash(name, "Tag"))


def local_replace_name(name: bytes) -> Ref:
    """Build a full replace ref from a short name.

    Args:
      name: Short replace name (object SHA) or full ref

    Returns:
      Full replace ref name (e.g., b"refs/replace/<sha>")

    Examples:
      >>> local_replace_name(b"abc123")
      b'refs/replace/abc123'
      >>> local_replace_name(b"refs/replace/abc123")
      b'refs/replace/abc123'
    """
    if name.startswith(LOCAL_REPLACE_PREFIX):
        return Ref(name)
    return Ref(LOCAL_REPLACE_PREFIX + _strip_leading_slash(name, "Replace"))


def extract_branch_name(ref: bytes) -> bytes:
    """Extract branch name from a full branch ref.

    Args:
      ref: Full branch ref (e.g., b"refs/heads/master")

    Returns:
      Short branch name (e.g., b"master")

    Raises:
      ValueError: If ref is not a local branch

    Examples:
      >>> extract_branch_name(b"refs/heads/master")
      b'master'
      >>> extract_branch_name(b"refs/heads/feature/foo")
      b'feature/foo'
    """
    if not ref.startswith(LOCAL_BRANCH_PREFIX):
        raise ValueError(f"Not a local branch ref: {ref!r}")
    return ref[len(LOCAL_BRANCH_PREFIX) :]


def extract_tag_name(ref: bytes) -> bytes:
    """Extract tag name from a full tag ref.

    Args:
      ref: Full tag ref (e.g., b"refs/tags/v1.0")

    Returns:
      Short tag name (e.g., b"v1.0")

    Raises:
      ValueError: If ref is not a local tag

    Examples:
      >>> extract_tag_name(b"refs/tags/v1.0")
      b'v1.0'
    """
    if not ref.startswith(LOCAL_TAG_PREFIX):
        raise ValueError(f"Not a local tag ref: {ref!r}")
    return ref[len(LOCAL_TAG_PREFIX) :]


def shorten_ref_name(ref: bytes) -> bytes:
    """Convert a full ref name to its short form.

    Args:
      ref: Full ref name (e.g., b"refs/heads/master")

    Returns:
      Short ref name (e.g., b"master")

    Examples:
      >>> shorten_ref_name(b"refs/heads/master")
      b'master'
      >>> shorten_ref_name(b"refs/remotes/origin/main")
      b'origin/main'
      >>> shorten_ref_name(b"refs/tags/v1.0")
      b'v1.0'
      >>> shorten_ref_name(b"HEAD")
      b'HEAD'
    """
    if ref.startswith(LOCAL_BRANCH_PREFIX):
        return ref[len(LOCAL_BRANCH_PREFIX) :]
    elif ref.startswith(LOCAL_REMOTE_PREFIX):
        return ref[len(LOCAL_REMOTE_PREFIX) :]
    elif ref.startswith(LOCAL_TAG_PREFIX):
        return ref[len(LOCAL_TAG_PREFIX) :]
    return ref


def _set_origin_head(
    refs: RefsContainer, origin: bytes, origin_head: bytes | None
) -> None:
    # set refs/remotes/origin/HEAD
    origin_base = b"refs/remotes/" + origin + b"/"
    if origin_head and origin_head.startswith(LOCAL_BRANCH_PREFIX):
        origin_ref = Ref(origin_base + HEADREF)
        target_ref = Ref(origin_base + extract_branch_name(origin_head))
        if target_ref in refs:
            refs.set_symbolic_ref(origin_ref, target_ref)


def _set_default_branch(
    refs: RefsContainer,
    origin: bytes,
    origin_head: bytes | None,
    branch: bytes | None,
    ref_message: bytes | None,
) -> bytes:
    """Set the default branch."""
    origin_base = b"refs/remotes/" + origin + b"/"
    if branch:
        origin_ref = Ref(origin_base + branch)
        if origin_ref in refs:
            local_ref = Ref(local_branch_name(branch))
            refs.add_if_new(local_ref, refs[origin_ref], ref_message)
            head_ref = local_ref
        elif Ref(local_tag_name(branch)) in refs:
            head_ref = Ref(local_tag_name(branch))
        else:
            raise ValueError(f"{os.fsencode(branch)!r} is not a valid branch or tag")
    elif origin_head:
        head_ref = Ref(origin_head)
        if origin_head.startswith(LOCAL_BRANCH_PREFIX):
            origin_ref = Ref(origin_base + extract_branch_name(origin_head))
        else:
            origin_ref = Ref(origin_head)
        try:
            refs.add_if_new(head_ref, refs[origin_ref], ref_message)
        except KeyError:
            pass
    else:
        raise ValueError("neither origin_head nor branch are provided")
    return head_ref


def _set_head(
    refs: RefsContainer, head_ref: bytes, ref_message: bytes | None
) -> ObjectID | None:
    if head_ref.startswith(LOCAL_TAG_PREFIX):
        # detach HEAD at specified tag
        head = refs[Ref(head_ref)]
        del refs[HEADREF]
        refs.set_if_equals(HEADREF, None, head, message=ref_message)
    else:
        # set HEAD to specific branch
        try:
            head = refs[Ref(head_ref)]
            refs.set_symbolic_ref(HEADREF, Ref(head_ref))
            refs.set_if_equals(HEADREF, None, head, message=ref_message)
        except KeyError:
            head = None
    return head


def _set_branch_tracking(config: "ConfigFile", head_ref: bytes, remote: bytes) -> None:
    """Point the branch a clone checked out at its counterpart on the remote.

    This is what lets a subsequent "git pull" with no arguments know what to
    merge. Like git clone, nothing is written when HEAD ended up detached at a
    tag rather than on a branch.

    Args:
      config: Config of the freshly cloned repository
      head_ref: Local ref HEAD was pointed at, e.g. refs/heads/master
      remote: Name of the remote the clone came from
    """
    if not head_ref.startswith(LOCAL_BRANCH_PREFIX):
        return
    branch = extract_branch_name(Ref(head_ref))
    config.set((b"branch", branch), b"remote", remote)
    config.set((b"branch", branch), b"merge", head_ref)
    config.write_to_path()


def _import_remote_refs(
    refs_container: RefsContainer,
    remote_name: str,
    refs: Mapping[Ref, ObjectID | None],
    message: bytes | None = None,
    prune: bool = False,
    prune_tags: bool = False,
) -> None:
    from .protocol import PEELED_TAG_SUFFIX, strip_peeled_refs

    stripped_refs = strip_peeled_refs(refs)
    branches: dict[Ref, ObjectID | None] = {
        Ref(extract_branch_name(n)): v
        for (n, v) in stripped_refs.items()
        if n.startswith(LOCAL_BRANCH_PREFIX)
    }
    refs_container.import_refs(
        Ref(b"refs/remotes/" + remote_name.encode()),
        branches,
        message=message,
        prune=prune,
    )
    tags: dict[Ref, ObjectID | None] = {
        Ref(extract_tag_name(n)): v
        for (n, v) in stripped_refs.items()
        if n.startswith(LOCAL_TAG_PREFIX) and not n.endswith(PEELED_TAG_SUFFIX)
    }
    refs_container.import_refs(
        Ref(b"refs/tags"), tags, message=message, prune=prune_tags
    )


class locked_ref:
    """Lock a ref while making modifications.

    Works as a context manager.
    """

    def __init__(self, refs_container: DiskRefsContainer, refname: Ref) -> None:
        """Initialize a locked ref.

        Args:
          refs_container: The DiskRefsContainer to lock the ref in
          refname: The ref name to lock
        """
        self._refs_container = refs_container
        self._refname = refname
        self._file: _GitFile | None = None
        self._realname: Ref | None = None
        self._deleted = False

    def __enter__(self) -> Self:
        """Enter the context manager and acquire the lock.

        Returns:
          This locked_ref instance

        Raises:
          OSError: If the lock cannot be acquired
        """
        self._refs_container._check_refname(self._refname)
        try:
            realnames, _ = self._refs_container.follow(self._refname)
            self._realname = realnames[-1]
        except (KeyError, IndexError, SymrefLoop):
            self._realname = self._refname

        # The resolved symref target may escape the ref store.
        if not refname_is_safe(self._realname):
            raise RefFormatError(self._realname)
        filename = self._refs_container.refpath(self._realname)
        ensure_dir_exists(os.path.dirname(filename))
        f = GitFile(filename, "wb")
        self._file = f
        return self

    def __exit__(
        self,
        exc_type: type | None,
        exc_value: BaseException | None,
        traceback: types.TracebackType | None,
    ) -> None:
        """Exit the context manager and release the lock.

        Args:
          exc_type: Type of exception if one occurred
          exc_value: Exception instance if one occurred
          traceback: Traceback if an exception occurred
        """
        if self._file:
            if exc_type is not None or self._deleted:
                self._file.abort()
            else:
                self._file.close()

    def get(self) -> bytes | None:
        """Get the current value of the ref."""
        if not self._file:
            raise RuntimeError("locked_ref not in context")

        assert self._realname is not None
        current_ref = self._refs_container._read_loose_ref_file(self._realname)
        if current_ref is None:
            current_ref = self._refs_container.get_packed_refs().get(
                self._realname, None
            )
        return current_ref

    def ensure_equals(self, expected_value: bytes | None) -> bool:
        """Ensure the ref currently equals the expected value.

        Args:
            expected_value: The expected current value of the ref
        Returns:
            True if the ref equals the expected value, False otherwise
        """
        current_value = self.get()
        return current_value == expected_value

    def set(self, new_ref: bytes) -> None:
        """Set the ref to a new value.

        Args:
            new_ref: The new SHA1 or symbolic ref value
        """
        if not self._file:
            raise RuntimeError("locked_ref not in context")

        if not (valid_hexsha(new_ref) or new_ref.startswith(SYMREF)):
            raise ValueError(f"{new_ref!r} must be a valid sha or a symref")

        self._file.seek(0)
        self._file.truncate()
        self._file.write(new_ref + b"\n")
        self._deleted = False

    def set_symbolic_ref(self, target: Ref) -> None:
        """Make this ref point at another ref.

        Args:
            target: Name of the ref to point at
        """
        if not self._file:
            raise RuntimeError("locked_ref not in context")

        self._refs_container._check_refname(target)
        self._file.seek(0)
        self._file.truncate()
        self._file.write(SYMREF + target + b"\n")
        self._deleted = False

    def delete(self) -> None:
        """Delete the ref file while holding the lock."""
        if not self._file:
            raise RuntimeError("locked_ref not in context")

        # Delete the actual ref file while holding the lock
        if self._realname:
            container = self._refs_container
            filename = container.refpath(self._realname)
            packed_lock = container._lock_packed_refs()
            try:
                container._delete_ref_under_locks(self._realname, filename)
            finally:
                packed_lock.abort()

        self._deleted = True


class NamespacedRefsContainer(RefsContainer):
    """Wrapper that adds namespace prefix to all ref operations.

    This implements Git's GIT_NAMESPACE feature, which stores refs under
    refs/namespaces/<namespace>/ and filters operations to only show refs
    within that namespace.

    Example:
        With namespace "foo", a ref "refs/heads/master" is stored as
        "refs/namespaces/foo/refs/heads/master" in the underlying container.
    """

    def __init__(self, refs: RefsContainer, namespace: bytes) -> None:
        """Initialize NamespacedRefsContainer.

        Args:
          refs: The underlying refs container to wrap
          namespace: The namespace prefix (e.g., b"foo" or b"foo/bar")
        """
        super().__init__(logger=refs._logger)
        self._refs = refs
        # Build namespace prefix: refs/namespaces/<namespace>/
        # Support nested namespaces: foo/bar -> refs/namespaces/foo/refs/namespaces/bar/
        namespace_parts = namespace.split(b"/")
        self._namespace_prefix = b""
        for part in namespace_parts:
            self._namespace_prefix += b"refs/namespaces/" + part + b"/"

    def _apply_namespace(self, name: bytes) -> bytes:
        """Apply namespace prefix to a ref name."""
        # HEAD and other special refs are not namespaced
        if name == HEADREF or not name.startswith(b"refs/"):
            return name
        return self._namespace_prefix + name

    def _strip_namespace(self, name: bytes) -> bytes | None:
        """Remove namespace prefix from a ref name.

        Returns None if the ref is not in our namespace.
        """
        # HEAD and other special refs are not namespaced
        if name == HEADREF or not name.startswith(b"refs/"):
            return name
        if name.startswith(self._namespace_prefix):
            return name[len(self._namespace_prefix) :]
        return None

    def allkeys(self) -> set[Ref]:
        """Return all reference keys in this namespace."""
        keys: set[Ref] = set()
        for key in self._refs.allkeys():
            stripped = self._strip_namespace(key)
            if stripped is not None:
                keys.add(Ref(stripped))
        return keys

    def read_loose_ref(self, name: Ref) -> bytes | None:
        """Read a loose reference."""
        return self._refs.read_loose_ref(Ref(self._apply_namespace(name)))

    def get_packed_refs(self) -> dict[Ref, ObjectID]:
        """Get packed refs within this namespace."""
        packed: dict[Ref, ObjectID] = {}
        for name, value in self._refs.get_packed_refs().items():
            stripped = self._strip_namespace(name)
            if stripped is not None:
                packed[Ref(stripped)] = value
        return packed

    def add_packed_refs(self, new_refs: Mapping[Ref, ObjectID | None]) -> None:
        """Add packed refs with namespace prefix."""
        namespaced_refs: dict[Ref, ObjectID | None] = {
            Ref(self._apply_namespace(name)): value for name, value in new_refs.items()
        }
        self._refs.add_packed_refs(namespaced_refs)

    def get_peeled(self, name: Ref) -> ObjectID | None:
        """Return the cached peeled value of a ref."""
        return self._refs.get_peeled(Ref(self._apply_namespace(name)))

    def set_symbolic_ref(
        self,
        name: Ref,
        other: Ref,
        committer: bytes | None = None,
        timestamp: int | None = None,
        timezone: int | None = None,
        message: bytes | None = None,
    ) -> None:
        """Make a ref point at another ref."""
        self._refs.set_symbolic_ref(
            Ref(self._apply_namespace(name)),
            Ref(self._apply_namespace(other)),
            committer=committer,
            timestamp=timestamp,
            timezone=timezone,
            message=message,
        )

    def set_if_equals(
        self,
        name: Ref,
        old_ref: ObjectID | None,
        new_ref: ObjectID,
        committer: bytes | None = None,
        timestamp: int | None = None,
        timezone: int | None = None,
        message: bytes | None = None,
    ) -> bool:
        """Set a refname to new_ref only if it currently equals old_ref."""
        return self._refs.set_if_equals(
            Ref(self._apply_namespace(name)),
            old_ref,
            new_ref,
            committer=committer,
            timestamp=timestamp,
            timezone=timezone,
            message=message,
        )

    def add_if_new(
        self,
        name: Ref,
        ref: ObjectID,
        committer: bytes | None = None,
        timestamp: int | None = None,
        timezone: int | None = None,
        message: bytes | None = None,
    ) -> bool:
        """Add a new reference only if it does not already exist."""
        return self._refs.add_if_new(
            Ref(self._apply_namespace(name)),
            ref,
            committer=committer,
            timestamp=timestamp,
            timezone=timezone,
            message=message,
        )

    def remove_if_equals(
        self,
        name: Ref,
        old_ref: ObjectID | None,
        committer: bytes | None = None,
        timestamp: int | None = None,
        timezone: int | None = None,
        message: bytes | None = None,
    ) -> bool:
        """Remove a refname only if it currently equals old_ref."""
        return self._refs.remove_if_equals(
            Ref(self._apply_namespace(name)),
            old_ref,
            committer=committer,
            timestamp=timestamp,
            timezone=timezone,
            message=message,
        )

    def pack_refs(self, all: bool = False) -> None:
        """Pack loose refs into packed-refs file.

        Note: This packs all refs in the underlying container, not just
        those in the namespace.
        """
        self._refs.pack_refs(all=all)


@overload
def filter_ref_prefix(
    refs: dict[Ref, ObjectID], prefixes: Iterable[bytes]
) -> dict[Ref, ObjectID]: ...


@overload
def filter_ref_prefix(
    refs: dict[Ref, ObjectID | None], prefixes: Iterable[bytes]
) -> dict[Ref, ObjectID | None]: ...


def filter_ref_prefix(
    refs: dict[Ref, ObjectID] | dict[Ref, ObjectID | None],
    prefixes: Iterable[bytes],
) -> dict[Ref, ObjectID] | dict[Ref, ObjectID | None]:
    """Filter refs to only include those with a given prefix.

    Args:
      refs: A dictionary of refs.
      prefixes: The prefixes to filter by.
    """
    return {k: v for k, v in refs.items() if any(k.startswith(p) for p in prefixes)}


def is_per_worktree_ref(ref: bytes) -> bool:
    """Returns whether a reference is stored per worktree or not.

    Per-worktree references are:
    - all pseudorefs, e.g. HEAD
    - all references stored inside "refs/bisect/", "refs/worktree/" and "refs/rewritten/"

    All refs starting with "refs/" are shared, except for the ones listed above.

    See https://git-scm.com/docs/git-worktree#_refs.
    """
    return not ref.startswith(b"refs/") or ref.startswith(
        (b"refs/bisect/", b"refs/worktree/", b"refs/rewritten/")
    )
