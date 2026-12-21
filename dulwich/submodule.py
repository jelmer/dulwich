# config.py - Reading and writing Git config files
# Copyright (C) 2011-2013 Jelmer Vernooij <jelmer@jelmer.uk>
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

"""Working with Git submodules."""

__all__ = [
    "ensure_submodule_placeholder",
    "iter_cached_submodules",
]

import os
import stat
from collections.abc import Iterator
from typing import TYPE_CHECKING

from .objects import S_ISGITLINK

if TYPE_CHECKING:
    from .objects import ObjectID
    from .pack import ObjectContainer
    from .repo import Repo


def iter_cached_submodules(
    store: "ObjectContainer", root_tree_id: "ObjectID"
) -> Iterator[tuple[bytes, "ObjectID"]]:
    """Iterate over cached submodules.

    Args:
      store: Object store to iterate
      root_tree_id: SHA of root tree

    Returns:
      Iterator over over (path, sha) tuples
    """
    for entry in store.iter_tree_contents(root_tree_id):
        assert entry.mode is not None
        if S_ISGITLINK(entry.mode):
            assert entry.path is not None
            assert entry.sha is not None
            yield entry.path, entry.sha


def ensure_submodule_placeholder(
    repo: "Repo",
    submodule_path: str | bytes,
) -> None:
    """Create a submodule placeholder directory with .git file.

    This creates the minimal structure needed for a submodule:
    - The submodule directory
    - A .git file pointing to the submodule's git directory

    An existing directory that is not empty is left alone.

    Args:
      repo: Parent repository
      submodule_path: Path to the submodule relative to repo root
    """
    from .index import InvalidPathError, verify_leading_dirs

    # Ensure path is bytes
    if isinstance(submodule_path, str):
        submodule_path = submodule_path.encode()

    # Get repo path as bytes
    repo_path = repo.path if isinstance(repo.path, bytes) else repo.path.encode()

    # Refuse to materialize the placeholder through a symlinked parent or
    # a symlink at the submodule path itself: either would anchor the
    # ``.git`` file outside the work tree.
    verify_leading_dirs(submodule_path, [], repo_path)

    # Create full path to submodule
    full_path = os.path.join(repo_path, submodule_path)

    try:
        st: os.stat_result | None = os.lstat(full_path)
    except FileNotFoundError:
        st = None
    if st is not None and stat.S_ISLNK(st.st_mode):
        raise InvalidPathError(submodule_path)

    if st is None:
        os.makedirs(full_path)
    elif os.listdir(full_path):
        # Either the placeholder is already there, or the directory has
        # other content. On NTFS the first ``.git``-like entry created in a
        # directory claims the ``GIT~1`` short name, the only alias that
        # tree paths are checked for, so ``.git`` must not be added later.
        return

    # Submodule git directories are typically stored in .git/modules/<name>
    # The relative path from the submodule to the parent's .git directory
    # depends on the submodule's depth
    depth = submodule_path.count(b"/") + 1
    relative_git_dir = b"../" * depth + b".git/modules/" + submodule_path

    git_file_path = os.path.join(full_path, b".git")
    with open(git_file_path, "wb") as f:
        f.write(b"gitdir: " + relative_git_dir + b"\n")
