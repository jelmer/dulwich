# submodule.py -- Submodule porcelain
# Copyright (C) 2013 Jelmer Vernooij <jelmer@jelmer.uk>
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

"""Porcelain functions for working with submodules."""

__all__ = [
    "submodule_add",
    "submodule_init",
    "submodule_list",
    "submodule_update",
]

import os
import stat
from collections.abc import Callable, Iterator, Sequence
from typing import TYPE_CHECKING, BinaryIO

from ..config import ConfigFile, read_submodules
from ..objects import Commit
from ..repo import Repo

if TYPE_CHECKING:
    from . import RepoPath


def submodule_add(
    repo: str | os.PathLike[str] | Repo | None,
    url: str,
    path: str | os.PathLike[str] | None = None,
    name: str | None = None,
) -> None:
    """Add a new submodule.

    Args:
      repo: Path to repository
      url: URL of repository to add as submodule
      path: Path where submodule should live
      name: Name for the submodule
    """
    from . import Error, _canonical_part, open_repo_closing

    with open_repo_closing(repo) as r:
        if path is None:
            path = _canonical_part(url)
        if name is None:
            name = os.fsdecode(path) if path is not None else None

        if name is None:
            raise Error("Submodule name must be specified or derivable from path")

        # TODO(jelmer): Move this logic to dulwich.submodule
        gitmodules_path = os.path.join(r.path, ".gitmodules")
        try:
            config = ConfigFile.from_path(gitmodules_path, expand_includes=False)
        except FileNotFoundError:
            config = ConfigFile()
            config.path = gitmodules_path
        config.set(("submodule", name), "url", url)
        config.set(("submodule", name), "path", os.fsdecode(path))
        config.write_to_path()


def submodule_init(repo: str | os.PathLike[str] | Repo | None = None) -> None:
    """Initialize submodules.

    Args:
      repo: Path to repository
    """
    from . import open_repo_closing

    with open_repo_closing(repo) as r:
        config = r.get_config()
        gitmodules_path = os.path.join(r.path, ".gitmodules")
        for path, url, name in read_submodules(gitmodules_path):
            config.set((b"submodule", name), b"active", True)
            config.set((b"submodule", name), b"url", url)
        config.write_to_path()


def _check_submodule_path(path: bytes, validator: Callable[[bytes], bool]) -> None:
    """Reject submodule paths that would escape the working tree.

    Args:
      path: Submodule path as it appears in the tree gitlink entry.
      validator: Path-element validator selected for this repository.

    Raises:
      Error: If the path is absolute or carries a component (e.g. ``.git`` or
        ``..``) that the validator rejects. This is the same bar git applies
        to submodule paths, not a stricter one.
    """
    from ..index import validate_path
    from . import Error

    # Tree paths always use "/" as the separator; a leading "/" or "\\" would
    # make os.path.join discard the repository root, so treat it as absolute.
    if path.startswith((b"/", b"\\")):
        raise Error(f"refusing submodule with absolute path: {path!r}")
    if not validate_path(path, validator):
        raise Error(f"refusing submodule with unsafe path: {path!r}")


def _check_submodule_worktree_path(repo_path: str, path: bytes) -> None:
    """Refuse a submodule path whose parent or leaf is already a symlink.

    ``submodule_update`` writes files (including executables and the ``.git``
    file) under the submodule path. If a parent component is a symlink, or if
    the submodule path itself is a symlink, those writes follow the link and
    land outside the work tree. Mirrors the leading-symlink refusal that
    checkout, restore, patch-apply, and sparse checkout already apply.

    Args:
      repo_path: Filesystem path to the superproject work tree.
      path: Submodule path in tree form (``/``-separated).

    Raises:
      Error: If any leading component resolves through a symlink, or if the
        submodule path itself exists and is a symlink.
    """
    from ..index import InvalidPathError, verify_leading_dirs
    from . import Error

    repo_path_bytes = os.fsencode(repo_path)
    try:
        verify_leading_dirs(path, [], repo_path_bytes)
    except InvalidPathError:
        raise Error(f"refusing to write submodule through symlink: {path!r}")

    full_path = os.path.join(repo_path_bytes, path)
    try:
        st = os.lstat(full_path)
    except FileNotFoundError:
        return
    if stat.S_ISLNK(st.st_mode):
        raise Error(f"refusing to write submodule through symlink: {path!r}")


def submodule_list(repo: "RepoPath | None" = None) -> Iterator[tuple[str, str]]:
    """List submodules.

    Args:
      repo: Path to repository
    """
    from ..submodule import iter_cached_submodules
    from . import DEFAULT_ENCODING, open_repo_closing

    with open_repo_closing(repo) as r:
        head_commit = r[r.head()]
        assert isinstance(head_commit, Commit)
        for path, sha in iter_cached_submodules(r.object_store, head_commit.tree):
            yield path.decode(DEFAULT_ENCODING), sha.decode(DEFAULT_ENCODING)


def _check_submodule_worktree_empty(submodule_path: str) -> None:
    """Refuse to populate a submodule directory that already has content.

    On NTFS the first ``.git``-like entry created in a directory claims the
    ``GIT~1`` short name, which is the only alias of ``.git`` that tree paths
    are checked for. If another entry got there first, ``.git`` would end up
    as ``GIT~2`` and a tree entry of that name could overwrite it.

    A lone ``.git`` file, as left by a checkout of the gitlink, is fine.

    Args:
      submodule_path: Filesystem path to the submodule work tree.

    Raises:
      Error: If the directory contains anything but a ``.git`` file.
    """
    from . import Error

    try:
        entries = os.listdir(submodule_path)
    except FileNotFoundError:
        return
    if not entries:
        return
    if entries == [".git"]:
        st = os.lstat(os.path.join(submodule_path, ".git"))
        if stat.S_ISREG(st.st_mode):
            return
    raise Error(f"directory not empty: {submodule_path!r}")


def submodule_update(
    repo: str | os.PathLike[str] | Repo,
    paths: Sequence[str | bytes | os.PathLike[str]] | None = None,
    init: bool = False,
    force: bool = False,
    recursive: bool = False,
    errstream: BinaryIO | None = None,
) -> None:
    """Update submodules.

    Args:
      repo: Path to repository
      paths: Optional list of specific submodule paths to update. If None, updates all.
      init: If True, initialize submodules first
      force: Force update even if local changes exist
      recursive: If True, recursively update nested submodules
      errstream: Error stream for error messages
    """
    from ..client import check_transport_allowed, get_transport_and_path
    from ..index import build_index_from_tree, get_path_element_validator
    from ..refs import HEADREF
    from ..submodule import iter_cached_submodules
    from . import (
        DEFAULT_ENCODING,
        clone,
        open_repo_closing,
        reset,
    )

    with open_repo_closing(repo) as r:
        if init:
            submodule_init(r)

        config = r.get_config()
        protocol_config = r.get_config_stack()
        gitmodules_path = os.path.join(r.path, ".gitmodules")
        path_validator = get_path_element_validator(config)

        # Get list of submodules to update
        submodules_to_update = []
        head_commit = r[r.head()]
        assert isinstance(head_commit, Commit)
        for path, sha in iter_cached_submodules(r.object_store, head_commit.tree):
            _check_submodule_path(path, path_validator)
            path_str = (
                path.decode(DEFAULT_ENCODING) if isinstance(path, bytes) else path
            )
            if paths is None or path_str in paths:
                submodules_to_update.append((path, sha))

        # Read submodule configuration
        for path, target_sha in submodules_to_update:
            path_str = (
                path.decode(DEFAULT_ENCODING) if isinstance(path, bytes) else path
            )

            # Find the submodule name from ..gitmodules
            submodule_name: bytes | None = None
            for sm_path, sm_url, sm_name in read_submodules(gitmodules_path):
                if sm_path == path:
                    submodule_name = sm_name
                    break

            if not submodule_name:
                continue

            # Get the URL from config
            section = (
                b"submodule",
                submodule_name
                if isinstance(submodule_name, bytes)
                else submodule_name.encode(),
            )
            try:
                url_value = config.get(section, b"url")
                if isinstance(url_value, bytes):
                    url = url_value.decode(DEFAULT_ENCODING)
                else:
                    url = url_value
            except KeyError:
                # URL not in config, skip this submodule
                continue

            # The URL comes from the tree's .gitmodules rather than from the
            # caller, so this transport is not user-initiated.
            client, _ = get_transport_and_path(url, config=protocol_config)
            check_transport_allowed(client, config=protocol_config, from_user=False)

            # Refuse to write through a symlink at or above the submodule
            # path. A worktree-preserving HEAD move can leave such a symlink
            # in place; without this check the clone or fetch below would
            # write the submodule content (including the ``.git`` file) into
            # the link target, outside the work tree.
            path_bytes = (
                path if isinstance(path, bytes) else path.encode(DEFAULT_ENCODING)
            )
            _check_submodule_worktree_path(r.path, path_bytes)

            # Get or create the submodule repository paths
            submodule_path = os.path.join(r.path, path_str)
            submodule_git_dir = os.path.join(r.controldir(), "modules", path_str)

            # Clone or fetch the submodule
            if not os.path.exists(submodule_git_dir):
                _check_submodule_worktree_empty(submodule_path)

                # Clone the submodule as bare repository
                os.makedirs(os.path.dirname(submodule_git_dir), exist_ok=True)

                # Clone to the git directory
                sub_repo = clone(url, submodule_git_dir, bare=True, checkout=False)
                sub_repo.close()

                os.makedirs(submodule_path, exist_ok=True)

                # Create .git file in the submodule directory. Recreate a
                # placeholder rather than rewriting it, so that it is the
                # first entry in the directory.
                relative_git_dir = os.path.relpath(submodule_git_dir, submodule_path)
                git_file_path = os.path.join(submodule_path, ".git")
                try:
                    os.unlink(git_file_path)
                except FileNotFoundError:
                    pass
                with open(git_file_path, "w") as f:
                    f.write(f"gitdir: {relative_git_dir}\n")

                # Set up working directory configuration. The submodule was
                # cloned bare to keep its control directory separate from the
                # checkout, but it does have a working tree, so clear core.bare
                # as git does: the two are incompatible.
                with open_repo_closing(submodule_git_dir) as sub_repo:
                    sub_config = sub_repo.get_config()
                    sub_config.set((b"core",), b"bare", False)
                    sub_config.set(
                        (b"core",),
                        b"worktree",
                        os.path.abspath(submodule_path).encode(),
                    )
                    sub_config.write_to_path()

                    # Checkout the target commit
                    sub_repo.refs[HEADREF] = target_sha

                    # Build the index and checkout files
                    tree = sub_repo[target_sha]
                    if isinstance(tree, Commit):  # If it's a commit, get the tree
                        tree_id = tree.tree
                    else:
                        tree_id = target_sha

                    build_index_from_tree(
                        submodule_path,
                        sub_repo.index_path(),
                        sub_repo.object_store,
                        tree_id,
                        validate_path_element=path_validator,
                    )
            else:
                # Fetch and checkout in existing submodule
                with open_repo_closing(submodule_git_dir) as sub_repo:
                    # Fetch from remote
                    client, path_segments = get_transport_and_path(url)
                    client.fetch(path_segments.encode(), sub_repo)

                    # Update to the target commit
                    sub_repo.refs[HEADREF] = target_sha

                    # Reset the working directory
                    reset(sub_repo, "hard", target_sha)

            # Recursively update nested submodules if requested
            if recursive:
                submodule_gitmodules = os.path.join(submodule_path, ".gitmodules")
                if os.path.exists(submodule_gitmodules):
                    submodule_update(
                        submodule_path,
                        paths=None,
                        init=True,  # Always initialize nested submodules
                        force=force,
                        recursive=True,
                        errstream=errstream,
                    )
