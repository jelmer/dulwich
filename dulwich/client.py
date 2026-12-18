# client.py -- Implementation of the client side git protocols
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

"""Client side support for the Git protocol.

The Dulwich client supports the following capabilities:

 * thin-pack
 * multi_ack_detailed
 * multi_ack
 * side-band-64k
 * ofs-delta
 * quiet
 * report-status
 * delete-refs
 * shallow

Known capabilities that are not supported:

 * no-progress
 * include-tag
"""

__all__ = [
    "COMMON_CAPABILITIES",
    "DEFAULT_GIT_CREDENTIALS_PATHS",
    "DEFAULT_POST_BUFFER_SIZE",
    "DEFAULT_REF_PREFIX",
    "MAX_IN_VAIN",
    "RECEIVE_CAPABILITIES",
    "UPLOAD_CAPABILITIES",
    "AbstractHttpGitClient",
    "AuthCallbackPoolManager",
    "BundleClient",
    "BundleURIError",
    "FetchPackResult",
    "GitClient",
    "HTTPProxyUnauthorized",
    "HTTPUnauthorized",
    "HttpGitClient",
    "InvalidWants",
    "LocalGitClient",
    "LsRemoteResult",
    "PLinkSSHVendor",
    "PackDataProgressWrapper",
    "ReportStatusParser",
    "SSHGitClient",
    "SSHVendor",
    "SendPackResult",
    "StrangeHostname",
    "SubprocessGitClient",
    "SubprocessSSHVendor",
    "SubprocessWrapper",
    "TCPGitClient",
    "TraditionalGitClient",
    "TransportNotAllowed",
    "Urllib3HttpGitClient",
    "apply_bundle_uri",
    "build_fetch_request_v2",
    "build_ls_refs_request_v2",
    "check_for_proxy_bypass",
    "check_transport_allowed",
    "check_wants",
    "default_local_git_client_cls",
    "default_urllib3_manager",
    "default_user_agent_string",
    "extract_object_format_from_capabilities",
    "find_capability",
    "find_git_command",
    "get_credentials_from_store",
    "get_ssh_vendor",
    "get_transport_and_path",
    "get_transport_and_path_from_url",
    "negotiate_protocol_version",
    "parse_rsync_url",
    "read_pkt_refs_v1",
    "read_pkt_refs_v2",
    "read_server_capabilities",
]

import copy
import functools
import logging
import os
import re
import select
import socket
import subprocess
import sys
import time
import types
from collections.abc import (
    Callable,
    Iterable,
    Iterator,
    Mapping,
    MutableMapping,
    Sequence,
    Set,
)
from contextlib import closing, suppress
from io import BufferedReader, BytesIO
from struct import unpack_from
from typing import (
    IO,
    TYPE_CHECKING,
    Any,
    ClassVar,
    cast,
)
from urllib.parse import ParseResult, urljoin, urlparse, urlunparse, urlunsplit
from urllib.parse import quote as urlquote

if TYPE_CHECKING:
    import urllib3

import dulwich

if TYPE_CHECKING:
    from collections.abc import Mapping
    from typing import Protocol as TypingProtocol

    from .objects import ObjectID
    from .pack import UnpackedObject
    from .refs import Ref

    class HTTPResponse(TypingProtocol):
        """Protocol for HTTP response objects (matches urllib3.response.HTTPResponse)."""

        status: int
        headers: Mapping[str, str]
        content_type: str | None
        redirect_location: str

        def close(self) -> None: ...

        def read(self, amt: int | None = None) -> bytes: ...

        def geturl(self) -> str | None: ...

    class GeneratePackDataFunc(TypingProtocol):
        """Protocol for generate_pack_data functions."""

        def __call__(
            self,
            have: Set[ObjectID],
            want: Set[ObjectID],
            *,
            ofs_delta: bool = False,
            progress: Callable[[bytes], None] | None = None,
        ) -> tuple[int, Iterator[UnpackedObject]]:
            """Generate pack data for the given have and want sets."""
            ...

    class DetermineWantsFunc(TypingProtocol):
        """Protocol for determine_wants functions."""

        def __call__(
            self,
            refs: Mapping[Ref, ObjectID],
            depth: int | None = None,
        ) -> list[ObjectID]:
            """Determine the objects to fetch from the given refs."""
            ...


from . import _deprecated_aliases
from .bundle import Bundle
from .bundle_uri import BundleURIError, apply_bundle_uri
from .config import (
    Config,
    apply_instead_of,
    get_git_proxy_command,
    get_xdg_config_home_path,
)
from .credentials import match_partial_url, match_urls
from .errors import GitProtocolError, HangupException, NotGitRepository, SendPackError
from .object_format import DEFAULT_OBJECT_FORMAT
from .object_store import GraphWalker
from .objects import ObjectID, valid_hexsha
from .pack import (
    PACK_SPOOL_FILE_MAX_SIZE,
    PackChunkGenerator,
    PackData,
    verify_and_read,
    write_pack_from_container,
)
from .protocol import (
    _RBUFSIZE,
    CAPABILITIES_REF,
    CAPABILITY_AGENT,
    CAPABILITY_ATOMIC,
    CAPABILITY_DELETE_REFS,
    CAPABILITY_FETCH,
    CAPABILITY_FILTER,
    CAPABILITY_INCLUDE_TAG,
    CAPABILITY_MULTI_ACK,
    CAPABILITY_MULTI_ACK_DETAILED,
    CAPABILITY_OFS_DELTA,
    CAPABILITY_PACKFILE_URIS,
    CAPABILITY_PUSH_OPTIONS,
    CAPABILITY_QUIET,
    CAPABILITY_REPORT_STATUS,
    CAPABILITY_SHALLOW,
    CAPABILITY_SIDE_BAND_64K,
    CAPABILITY_SYMREF,
    CAPABILITY_THIN_PACK,
    COMMAND_DEEPEN,
    COMMAND_DEEPEN_NOT,
    COMMAND_DEEPEN_SINCE,
    COMMAND_DONE,
    COMMAND_HAVE,
    COMMAND_SHALLOW,
    COMMAND_UNSHALLOW,
    COMMAND_WANT,
    DEFAULT_GIT_PROTOCOL_VERSION_FETCH,
    DEFAULT_GIT_PROTOCOL_VERSION_SEND,
    GIT_PROTOCOL_VERSIONS,
    KNOWN_RECEIVE_CAPABILITIES,
    KNOWN_UPLOAD_CAPABILITIES,
    PEELED_TAG_SUFFIX,
    SIDE_BAND_CHANNEL_DATA,
    SIDE_BAND_CHANNEL_FATAL,
    SIDE_BAND_CHANNEL_PROGRESS,
    TCP_GIT_PORT,
    ZERO_SHA,
    PktLineParser,
    Protocol,
    agent_string,
    capability_agent,
    extract_capabilities,
    extract_capability_names,
    parse_capability,
    pkt_line,
    split_peeled_refs,
)
from .refs import (
    HEADREF,
    SYMREF,
    Ref,
    _import_remote_refs,
    _set_branch_tracking,
    _set_default_branch,
    _set_head,
    _set_origin_head,
    filter_ref_prefix,
    read_info_refs,
)
from .repo import BaseRepo, Repo

# Default ref prefix, used if none is specified.
# GitHub defaults to just sending HEAD if no ref-prefix is
# specified, so explicitly request all refs to match
# behaviour with v1 when no ref-prefix is specified.
DEFAULT_REF_PREFIX = [b"HEAD", b"refs/"]

# Stop negotiation after this many "have" lines without an ACK. This matches
# MAX_IN_VAIN in C Git's fetch-pack.c.
MAX_IN_VAIN = 256


logger = logging.getLogger(__name__)


__getattr__ = _deprecated_aliases(
    __name__,
    {
        "BundleList": "dulwich.bundle_uri.BundleList",
        "fetch_bundle_uri": "dulwich.bundle_uri.fetch_bundle_uri",
        "parse_bundle_list": "dulwich.bundle_uri.parse_bundle_list",
    },
)


class InvalidWants(Exception):
    """Invalid wants."""

    def __init__(self, wants: Set[bytes]) -> None:
        """Initialize InvalidWants exception.

        Args:
            wants: List of invalid wants
        """
        Exception.__init__(
            self, f"requested wants not in server provided refs: {wants!r}"
        )


class HTTPUnauthorized(Exception):
    """Raised when authentication fails."""

    def __init__(self, www_authenticate: str | None, url: str) -> None:
        """Initialize HTTPUnauthorized exception.

        Args:
            www_authenticate: WWW-Authenticate header value
            url: URL that requires authentication
        """
        Exception.__init__(self, "No valid credentials provided")
        self.www_authenticate = www_authenticate
        self.url = url


def _to_optional_dict(refs: Mapping[Ref, ObjectID]) -> dict[Ref, ObjectID | None]:
    """Convert a dict[Ref, ObjectID] to dict[Ref, Optional[ObjectID]].

    This is needed for compatibility with result types that expect Optional values.
    """
    return {k: v for k, v in refs.items()}


class HTTPProxyUnauthorized(Exception):
    """Raised when proxy authentication fails."""

    def __init__(self, proxy_authenticate: str | None, url: str) -> None:
        """Initialize HTTPProxyUnauthorized exception.

        Args:
            proxy_authenticate: Proxy-Authenticate header value
            url: URL that requires proxy authentication
        """
        Exception.__init__(self, "No valid proxy credentials provided")
        self.proxy_authenticate = proxy_authenticate
        self.url = url


def _fileno_can_read(fileno: int) -> bool:
    """Check if a file descriptor is readable."""
    return len(select.select([fileno], [], [], 0)[0]) > 0


def _win32_peek_avail(handle: int) -> int:
    """Wrapper around PeekNamedPipe to check how many bytes are available."""
    from ctypes import (  # type: ignore[attr-defined,unused-ignore]
        byref,
        windll,
        wintypes,
    )

    c_avail = wintypes.DWORD()
    c_message = wintypes.DWORD()
    success = windll.kernel32.PeekNamedPipe(
        handle, None, 0, None, byref(c_avail), byref(c_message)
    )
    if not success:
        from ctypes import GetLastError  # type: ignore[attr-defined,unused-ignore]

        raise OSError(GetLastError())
    return c_avail.value


COMMON_CAPABILITIES = [CAPABILITY_OFS_DELTA, CAPABILITY_SIDE_BAND_64K]
UPLOAD_CAPABILITIES = [
    CAPABILITY_THIN_PACK,
    CAPABILITY_MULTI_ACK,
    CAPABILITY_MULTI_ACK_DETAILED,
    CAPABILITY_SHALLOW,
    *COMMON_CAPABILITIES,
]
RECEIVE_CAPABILITIES = [
    CAPABILITY_REPORT_STATUS,
    CAPABILITY_DELETE_REFS,
    CAPABILITY_ATOMIC,
    CAPABILITY_PUSH_OPTIONS,
    *COMMON_CAPABILITIES,
]


class ReportStatusParser:
    """Handle status as reported by servers with 'report-status' capability."""

    def __init__(self) -> None:
        """Initialize ReportStatusParser."""
        self._done = False
        self._pack_status: bytes | None = None
        self._ref_statuses: list[bytes] = []

    def check(self) -> Iterator[tuple[bytes, str | None]]:
        """Check if there were any errors and, if so, raise exceptions.

        Raises:
          SendPackError: Raised when the server could not unpack
        Returns:
          iterator over refs
        """
        if self._pack_status not in (b"unpack ok", None):
            raise SendPackError(self._pack_status)
        for status in self._ref_statuses:
            try:
                status, rest = status.split(b" ", 1)
            except ValueError:
                # malformed response, move on to the next one
                continue
            if status == b"ng":
                ref, error = rest.split(b" ", 1)
                yield ref, error.decode("utf-8")
            elif status == b"ok":
                yield rest, None
            else:
                raise GitProtocolError(f"invalid ref status {status!r}")

    def handle_packet(self, pkt: bytes | None) -> None:
        """Handle a packet.

        Raises:
          GitProtocolError: Raised when packets are received after a flush
          packet.
        """
        if self._done:
            raise GitProtocolError("received more data after status report")
        if pkt is None:
            self._done = True
            return
        if self._pack_status is None:
            self._pack_status = pkt.strip()
        else:
            ref_status = pkt.strip()
            self._ref_statuses.append(ref_status)


def negotiate_protocol_version(proto: Protocol) -> int:
    """Negotiate protocol version with the server."""
    pkt = proto.read_pkt_line()
    if pkt is not None and pkt.strip() == b"version 2":
        return 2
    proto.unread_pkt_line(pkt)
    return 0


def read_server_capabilities(pkt_seq: Iterable[bytes]) -> set[bytes]:
    """Read server capabilities from packet sequence."""
    server_capabilities = []
    for pkt in pkt_seq:
        server_capabilities.append(pkt)
    return set(server_capabilities)


def extract_object_format_from_capabilities(
    capabilities: set[bytes],
) -> str | None:
    """Extract object format from server capabilities.

    Args:
        capabilities: Server capabilities

    Returns:
        Object format name as string (e.g., "sha1", "sha256"), or None if not specified
    """
    for capability in capabilities:
        k, v = parse_capability(capability)
        if k == b"object-format" and v is not None:
            return v.decode("ascii").strip()
    return None


def build_ls_refs_request_v2(
    server_capabilities: set[bytes],
    object_format: str | None,
    ref_prefix: Sequence[bytes] | None = None,
) -> tuple[list[bytes], list[bytes]]:
    """Build ls-refs command packet lists for protocol v2.

    Args:
        server_capabilities: Capabilities advertised by the server
        object_format: Object format to use (e.g., "sha1", "sha256"), or None
        ref_prefix: List of ref prefixes to request, or None for default

    Returns:
        Tuple of (command packets before delimiter, argument packets after delimiter)
    """
    if ref_prefix is None:
        ref_prefix = DEFAULT_REF_PREFIX

    # Check if server supports unborn refs
    supports_unborn = any(b"ls-refs=unborn" in cap for cap in server_capabilities)

    # Command packets (before delimiter)
    cmd_packets = [b"command=ls-refs\n", b"agent=" + agent_string()]
    if object_format is not None:
        cmd_packets.append(f"object-format={object_format}".encode("ascii"))

    # Argument packets (after delimiter)
    arg_packets = [b"peel", b"symrefs"]
    if supports_unborn:
        arg_packets.append(b"unborn")
    for prefix in ref_prefix:
        arg_packets.append(b"ref-prefix " + prefix)

    return cmd_packets, arg_packets


def build_fetch_request_v2(
    object_format: str | None,
) -> list[bytes]:
    """Build fetch command packet list for protocol v2 (before delimiter).

    Args:
        object_format: Object format to use (e.g., "sha1", "sha256"), or None

    Returns:
        List of command packets to send before the delimiter
    """
    # Build packet list (before delimiter)
    packets = [b"command=fetch\n", b"agent=" + agent_string()]
    if object_format is not None:
        packets.append(f"object-format={object_format}".encode("ascii"))

    return packets


def read_pkt_refs_v2(
    pkt_seq: Iterable[bytes],
) -> tuple[dict[Ref, ObjectID | None], dict[Ref, Ref], dict[Ref, ObjectID]]:
    """Read references using protocol version 2."""
    refs: dict[Ref, ObjectID | None] = {}
    symrefs: dict[Ref, Ref] = {}
    peeled: dict[Ref, ObjectID] = {}
    # Receive refs from server
    for pkt in pkt_seq:
        parts = pkt.rstrip(b"\n").split(b" ")
        sha_bytes = parts[0]
        sha: ObjectID | None
        if sha_bytes == b"ERR":
            raise GitProtocolError(b" ".join(parts[1:]).decode("utf-8", "replace"))
        elif sha_bytes == b"unborn":
            sha = None
        else:
            sha = ObjectID(sha_bytes)
        ref = Ref(parts[1])
        for part in parts[2:]:
            if part.startswith(b"peeled:"):
                peeled[ref] = ObjectID(part[7:])
            elif part.startswith(b"symref-target:"):
                symrefs[ref] = Ref(part[14:])
            else:
                logger.warning("unknown part in pkt-ref: %s", part)
        refs[ref] = sha

    return refs, symrefs, peeled


def read_pkt_refs_v1(
    pkt_seq: Iterable[bytes],
) -> tuple[dict[Ref, ObjectID], set[bytes]]:
    """Read references using protocol version 1."""
    server_capabilities = None
    refs: dict[Ref, ObjectID] = {}
    # Receive refs from server
    for pkt in pkt_seq:
        (sha, ref) = pkt.rstrip(b"\n").split(None, 1)
        if sha == b"ERR":
            raise GitProtocolError(ref.decode("utf-8", "replace"))
        if server_capabilities is None:
            (ref, server_capabilities) = extract_capabilities(ref)
        refs[Ref(ref)] = ObjectID(sha)

    if len(refs) == 0:
        return {}, set()
    if refs == {CAPABILITIES_REF: ZERO_SHA}:
        refs = {}
    assert server_capabilities is not None
    return refs, set(server_capabilities)


class _DeprecatedDictProxy:
    """Base class for result objects that provide deprecated dict-like interface."""

    refs: dict[Ref, ObjectID | None]  # To be overridden by subclasses

    _FORWARDED_ATTRS: ClassVar[set[str]] = {
        "clear",
        "copy",
        "fromkeys",
        "get",
        "items",
        "keys",
        "pop",
        "popitem",
        "setdefault",
        "update",
        "values",
        "viewitems",
        "viewkeys",
        "viewvalues",
    }

    def _warn_deprecated(self) -> None:
        import warnings

        warnings.warn(
            f"Use {self.__class__.__name__}.refs instead.",
            DeprecationWarning,
            stacklevel=3,
        )

    def __contains__(self, name: Ref) -> bool:
        self._warn_deprecated()
        return name in self.refs

    def __getitem__(self, name: Ref) -> ObjectID | None:
        self._warn_deprecated()
        return self.refs[name]

    def __len__(self) -> int:
        self._warn_deprecated()
        return len(self.refs)

    def __iter__(self) -> Iterator[Ref]:
        self._warn_deprecated()
        return iter(self.refs)

    def __getattribute__(self, name: str) -> object:
        # Avoid infinite recursion by checking against class variable directly
        if name != "_FORWARDED_ATTRS" and name in type(self)._FORWARDED_ATTRS:
            self._warn_deprecated()
            # Direct attribute access to avoid recursion
            refs = object.__getattribute__(self, "refs")
            return getattr(refs, name)
        return super().__getattribute__(name)


class FetchPackResult(_DeprecatedDictProxy):
    """Result of a fetch-pack operation.

    Attributes:
      refs: Dictionary with all remote refs
      symrefs: Dictionary with remote symrefs
      agent: User agent string
      object_format: Object format name (e.g., "sha1", "sha256") used by the remote, or None if not specified
    """

    refs: dict[Ref, ObjectID | None]
    symrefs: dict[Ref, Ref]
    agent: bytes | None
    object_format: str | None

    def __init__(
        self,
        refs: dict[Ref, ObjectID | None],
        symrefs: dict[Ref, Ref],
        agent: bytes | None,
        new_shallow: set[ObjectID] | None = None,
        new_unshallow: set[ObjectID] | None = None,
        object_format: str | None = None,
    ) -> None:
        """Initialize FetchPackResult.

        Args:
            refs: Dictionary with all remote refs
            symrefs: Dictionary with remote symrefs
            agent: User agent string
            new_shallow: New shallow commits
            new_unshallow: New unshallow commits
            object_format: Object format name (e.g., "sha1", "sha256") used by the remote
        """
        self.refs = refs
        self.symrefs = symrefs
        self.agent = agent
        self.new_shallow = new_shallow
        self.new_unshallow = new_unshallow
        self.object_format = object_format

    def __eq__(self, other: object) -> bool:
        """Check equality with another object."""
        if isinstance(other, dict):
            self._warn_deprecated()
            return self.refs == other
        if not isinstance(other, FetchPackResult):
            return False
        return (
            self.refs == other.refs
            and self.symrefs == other.symrefs
            and self.agent == other.agent
        )

    def __repr__(self) -> str:
        """Return string representation of FetchPackResult."""
        return f"{self.__class__.__name__}({self.refs!r}, {self.symrefs!r}, {self.agent!r})"


class LsRemoteResult(_DeprecatedDictProxy):
    """Result of a ls-remote operation.

    Attributes:
      refs: Dictionary with all remote refs
      symrefs: Dictionary with remote symrefs
      object_format: Object format name (e.g., "sha1", "sha256") used by the remote, or None if not specified
    """

    symrefs: dict[Ref, Ref]
    object_format: str | None

    def __init__(
        self,
        refs: dict[Ref, ObjectID | None],
        symrefs: dict[Ref, Ref],
        object_format: str | None = None,
    ) -> None:
        """Initialize LsRemoteResult.

        Args:
            refs: Dictionary with all remote refs
            symrefs: Dictionary with remote symrefs
            object_format: Object format name (e.g., "sha1", "sha256") used by the remote
        """
        self.refs = refs
        self.symrefs = symrefs
        self.object_format = object_format

    def _warn_deprecated(self) -> None:
        import warnings

        warnings.warn(
            "Treating LsRemoteResult as a dictionary is deprecated. "
            "Use result.refs instead.",
            DeprecationWarning,
            stacklevel=3,
        )

    def __eq__(self, other: object) -> bool:
        """Check equality with another object."""
        if isinstance(other, dict):
            self._warn_deprecated()
            return self.refs == other
        if not isinstance(other, LsRemoteResult):
            return False
        return self.refs == other.refs and self.symrefs == other.symrefs

    def __repr__(self) -> str:
        """Return string representation of LsRemoteResult."""
        return f"{self.__class__.__name__}({self.refs!r}, {self.symrefs!r})"


class SendPackResult(_DeprecatedDictProxy):
    """Result of a upload-pack operation.

    Attributes:
      refs: Dictionary with all remote refs
      agent: User agent string
      ref_status: Optional dictionary mapping ref name to error message (if it
        failed to update), or None if it was updated successfully
    """

    def __init__(
        self,
        refs: dict[Ref, ObjectID | None],
        agent: bytes | None = None,
        ref_status: dict[bytes, str | None] | None = None,
    ) -> None:
        """Initialize SendPackResult.

        Args:
            refs: Dictionary with all remote refs
            agent: User agent string
            ref_status: Optional dictionary mapping ref name to error message
        """
        self.refs = refs
        self.agent = agent
        self.ref_status = ref_status

    def __eq__(self, other: object) -> bool:
        """Check equality with another object."""
        if isinstance(other, dict):
            self._warn_deprecated()
            return self.refs == other
        if not isinstance(other, SendPackResult):
            return False
        return self.refs == other.refs and self.agent == other.agent

    def __repr__(self) -> str:
        """Return string representation of SendPackResult."""
        return f"{self.__class__.__name__}({self.refs!r}, {self.agent!r})"


def _read_shallow_updates(
    pkt_seq: Iterable[bytes],
) -> tuple[set[ObjectID], set[ObjectID]]:
    new_shallow: set[ObjectID] = set()
    new_unshallow: set[ObjectID] = set()
    for pkt in pkt_seq:
        if pkt == b"shallow-info\n":  # Git-protocol v2
            continue
        try:
            cmd, sha = pkt.split(b" ", 1)
        except ValueError:
            raise GitProtocolError(f"unknown command {pkt!r}")
        if cmd not in (COMMAND_SHALLOW, COMMAND_UNSHALLOW):
            raise GitProtocolError(f"unknown command {pkt!r}")
        sha = sha.strip()
        if not valid_hexsha(sha):
            raise GitProtocolError(f"invalid shallow line {pkt!r}")
        if cmd == COMMAND_SHALLOW:
            new_shallow.add(ObjectID(sha))
        else:
            new_unshallow.add(ObjectID(sha))
    return (new_shallow, new_unshallow)


def _read_shallow_updates_v2(
    proto: Protocol,
) -> tuple[set[ObjectID], set[ObjectID]]:
    """Consume a protocol-v2 shallow-info section if the server sent one.

    The section is not only sent in response to a deepen request: servers
    also send one when the client announced shallow commits or when the
    serving repository is itself shallow, so peek for the section header and
    leave the stream untouched if it is absent.
    """
    pkt = proto.read_pkt_line()
    if pkt is None or pkt.rstrip(b"\n") != b"shallow-info":
        proto.unread_pkt_line(pkt)
        return (set(), set())
    return _read_shallow_updates(proto.read_pkt_seq())


class _v1ReceivePackHeader:
    def __init__(
        self,
        capabilities: Sequence[bytes],
        old_refs: Mapping[Ref, ObjectID],
        new_refs: Mapping[Ref, ObjectID],
        push_options: Sequence[bytes] | None = None,
    ) -> None:
        self.want: set[ObjectID] = set()
        self.have: set[ObjectID] = set()
        self._it = self._handle_receive_pack_head(
            capabilities, old_refs, new_refs, push_options
        )
        self.sent_capabilities = False

    def __iter__(self) -> Iterator[bytes | None]:
        return self._it

    def _handle_receive_pack_head(
        self,
        capabilities: Sequence[bytes],
        old_refs: Mapping[Ref, ObjectID],
        new_refs: Mapping[Ref, ObjectID],
        push_options: Sequence[bytes] | None = None,
    ) -> Iterator[bytes | None]:
        """Handle the head of a 'git-receive-pack' request.

        Args:
          capabilities: List of negotiated capabilities
          old_refs: Old refs, as received from the server
          new_refs: Refs to change
          push_options: Optional list of push options to send to the server

        Returns:
          (have, want) tuple
        """
        self.have = {x for x in old_refs.values() if not x == ZERO_SHA}

        for refname in new_refs:
            if not isinstance(refname, bytes):
                raise TypeError(f"refname is not a bytestring: {refname!r}")
            old_sha1 = old_refs.get(refname, ZERO_SHA)
            if not isinstance(old_sha1, bytes):
                raise TypeError(
                    f"old sha1 for {refname!r} is not a bytestring: {old_sha1!r}"
                )
            new_sha1 = new_refs.get(refname, ZERO_SHA)
            if not isinstance(new_sha1, bytes):
                raise TypeError(
                    f"old sha1 for {refname!r} is not a bytestring {new_sha1!r}"
                )

            if old_sha1 != new_sha1:
                logger.debug(
                    "Sending updated ref %r: %r -> %r", refname, old_sha1, new_sha1
                )
                if self.sent_capabilities:
                    yield old_sha1 + b" " + new_sha1 + b" " + refname
                else:
                    yield (
                        old_sha1
                        + b" "
                        + new_sha1
                        + b" "
                        + refname
                        + b"\0"
                        + b" ".join(sorted(capabilities))
                    )
                    self.sent_capabilities = True
            if new_sha1 not in self.have and new_sha1 != ZERO_SHA:
                self.want.add(new_sha1)
        # flush-pkt after ref commands
        yield None
        # If push-options capability was negotiated and options were provided,
        # send each option followed by a flush-pkt.
        if CAPABILITY_PUSH_OPTIONS in capabilities and push_options:
            for option in push_options:
                if isinstance(option, str):
                    option = option.encode()
                yield option
            yield None


# Match C0 and C1 controls and DEL, allowing BS, TAB, LF, and CR for progress
# formatting. Surrogateescape maps malformed UTF-8 bytes to U+DC80..U+DCFF.
_SIDEBAND_UNSAFE_CHARS = re.compile(
    "[\x00-\x07\x0b\x0c\x0e-\x1f\x7f-\x9f\udc80-\udcff]"
)


def _sanitize_sideband_message(data: bytes) -> bytes:
    """Replace terminal controls and malformed UTF-8 bytes with ``?``.

    Decode before filtering so UTF-8 continuation bytes are interpreted as
    part of their character.
    """
    message = data.decode("utf-8", "surrogateescape")
    return _SIDEBAND_UNSAFE_CHARS.sub("?", message).encode("utf-8")


def _read_side_band64k_data(pkt_seq: Iterable[bytes]) -> Iterator[tuple[int, bytes]]:
    """Read per-channel data.

    This requires the side-band-64k capability. Data on the progress and
    fatal-error channels is passed through :func:`_sanitize_sideband_message`
    so a hostile remote cannot inject terminal control sequences into
    whatever a caller writes the bytes to.

    Args:
      pkt_seq: Sequence of packets to read
    """
    for pkt in pkt_seq:
        channel = ord(pkt[:1])
        data = pkt[1:]
        if channel in (SIDE_BAND_CHANNEL_PROGRESS, SIDE_BAND_CHANNEL_FATAL):
            data = _sanitize_sideband_message(data)
        yield channel, data


def find_capability(
    capabilities: Iterable[bytes], key: bytes, value: bytes | None
) -> bytes | None:
    """Find a capability with a specific key and value."""
    for capability in capabilities:
        k, v = parse_capability(capability)
        if k != key:
            continue
        if value and v and value not in v.split(b" "):
            continue
        return capability
    return None


def _handle_upload_pack_head(
    proto: Protocol,
    capabilities: Iterable[bytes],
    graph_walker: GraphWalker,
    wants: list[ObjectID],
    can_read: Callable[[], bool] | None,
    depth: int | None,
    protocol_version: int | None,
    shallow_since: str | None = None,
    shallow_exclude: list[str] | None = None,
) -> tuple[set[ObjectID] | None, set[ObjectID] | None]:
    """Handle the head of a 'git-upload-pack' request.

    Args:
      proto: Protocol object to read from
      capabilities: List of negotiated capabilities
      graph_walker: GraphWalker instance to call .ack() on
      wants: List of commits to fetch
      can_read: function that returns a boolean that indicates
    whether there is extra graph data to read on proto
      depth: Depth for request
      protocol_version: Neogiated Git protocol version.
      shallow_since: Deepen the history to include commits after this date
      shallow_exclude: Deepen the history to exclude commits reachable from these refs
    """
    new_shallow: set[ObjectID] | None
    new_unshallow: set[ObjectID] | None
    assert isinstance(wants, list) and isinstance(wants[0], bytes)
    wantcmd = COMMAND_WANT + b" " + wants[0]
    if protocol_version is None:
        protocol_version = DEFAULT_GIT_PROTOCOL_VERSION_SEND
    if protocol_version != 2:
        wantcmd += b" " + b" ".join(sorted(capabilities))
    wantcmd += b"\n"
    proto.write_pkt_line(wantcmd)
    for want in wants[1:]:
        proto.write_pkt_line(COMMAND_WANT + b" " + want + b"\n")
    walker_shallow = getattr(graph_walker, "shallow", None)
    if (
        depth not in (0, None)
        or shallow_since is not None
        or shallow_exclude
        or walker_shallow
    ):
        if protocol_version == 2:
            if not find_capability(capabilities, CAPABILITY_FETCH, CAPABILITY_SHALLOW):
                raise GitProtocolError(
                    "server does not support shallow capability required for depth"
                )
        elif CAPABILITY_SHALLOW not in capabilities:
            raise GitProtocolError(
                "server does not support shallow capability required for depth"
            )
        if walker_shallow is not None:
            for sha in walker_shallow:
                proto.write_pkt_line(COMMAND_SHALLOW + b" " + sha + b"\n")
        if depth is not None:
            proto.write_pkt_line(
                COMMAND_DEEPEN + b" " + str(depth).encode("ascii") + b"\n"
            )
        if shallow_since is not None:
            proto.write_pkt_line(
                COMMAND_DEEPEN_SINCE + b" " + shallow_since.encode("ascii") + b"\n"
            )
        if shallow_exclude:
            for ref in shallow_exclude:
                proto.write_pkt_line(
                    COMMAND_DEEPEN_NOT + b" " + ref.encode("ascii") + b"\n"
                )
    if protocol_version != 2:
        proto.write_pkt_line(None)

    have = next(graph_walker)
    in_vain = 0
    got_ack = False
    while have:
        proto.write_pkt_line(COMMAND_HAVE + b" " + have + b"\n")
        in_vain += 1
        if can_read is not None and can_read():
            pkt = proto.read_pkt_line()
            assert pkt is not None
            parts = pkt.rstrip(b"\n").split(b" ")
            if parts[0] == b"ACK":
                graph_walker.ack(ObjectID(parts[1]))
                in_vain = 0
                got_ack = True
                if parts[2] in (b"continue", b"common"):
                    pass
                elif parts[2] == b"ready":
                    break
                else:
                    raise AssertionError(
                        f"{parts[2]!r} not in ('continue', 'ready', 'common)"
                    )
        # Once the server has ACKed something, stop if negotiation makes no
        # progress for MAX_IN_VAIN haves. Stateless transports cannot read
        # ACKs while building the request, so apply the limit from the start.
        if in_vain >= MAX_IN_VAIN and (got_ack or can_read is None):
            break
        have = next(graph_walker)
    proto.write_pkt_line(COMMAND_DONE + b"\n")
    if protocol_version == 2:
        proto.write_pkt_line(None)

    if protocol_version == 2:
        # The response may carry a shallow-info section even when no depth
        # change was requested, e.g. for a fetch from an already-shallow
        # repository, so it has to be consumed from the response rather than
        # predicted from the request.
        if can_read is not None:
            (new_shallow, new_unshallow) = _read_shallow_updates_v2(proto)
        else:
            new_shallow = None
            new_unshallow = None
    elif depth not in (0, None) or shallow_since is not None or shallow_exclude:
        if can_read is not None:
            (new_shallow, new_unshallow) = _read_shallow_updates(proto.read_pkt_seq())
        else:
            new_shallow = None
            new_unshallow = None
    else:
        new_shallow = new_unshallow = set[ObjectID]()

    return (new_shallow, new_unshallow)


def _download_packfile_from_uri(
    uri: str,
    expected_hash: bytes,
    hash_algo: str,
    pack_data: Callable[[bytes], int],
    progress: Callable[[bytes], None] | None,
    http_request: Callable[[str], tuple["HTTPResponse", Callable[[int], bytes]]],
) -> None:
    """Download a packfile from a URI and verify its hash.

    This function downloads data, verifies the hash matches expected_hash,
    and only then writes data to the repository. This prevents corrupted
    or malicious data from being written.

    Args:
        uri: URI to download packfile from
        expected_hash: Expected hash of the packfile
        hash_algo: Hash algorithm to use (e.g., 'sha1', 'sha256')
        pack_data: Callback to send pack data to
        progress: Optional progress callback
        http_request: Function to perform HTTP requests

    Raises:
        GitProtocolError: If URI scheme is not HTTPS, hash doesn't match,
            or download fails
    """
    if progress:
        progress(f"Downloading packfile from {uri}\n".encode())

    # Only support HTTPS URIs for security
    if not uri.startswith("https://"):
        raise GitProtocolError(f"Only HTTPS URIs are supported, got: {uri}")

    # Download and verify packfile
    resp, read = http_request(uri)
    try:
        # Use verify_and_read to ensure hash verification before writing
        try:
            for chunk in verify_and_read(read, expected_hash, hash_algo, progress):
                pack_data(chunk)
        except ValueError as e:
            # Convert pack module ValueError to GitProtocolError
            raise GitProtocolError(f"Packfile verification failed for {uri}: {e}")

        if progress:
            progress(
                f"Successfully downloaded and verified packfile from {uri}\n".encode()
            )
    finally:
        resp.close()


class PackDataProgressWrapper:
    """Wrapper that reports progress during pack data reception.

    This wrapper tracks bytes received during pack file download and periodically
    reports progress to match Git's behavior of showing:
    "Receiving objects: X% (current/total), Y MiB | Z MiB/s"

    Args:
        file_write: The underlying write function to call with received data
        progress: Optional progress callback to report progress messages to
        report_interval: Minimum time between progress reports in seconds (default 0.5)
        report_byte_threshold: Minimum bytes between progress reports (default 1 MiB)
    """

    def __init__(
        self,
        file_write: Callable[[bytes], int],
        progress: Callable[[bytes], None] | None,
        report_interval: float = 0.5,
        report_byte_threshold: int = 1024 * 1024,
    ) -> None:
        """Initialize PackDataProgressWrapper."""
        self.file_write = file_write
        self.progress = progress
        self.report_interval = report_interval
        self.report_byte_threshold = report_byte_threshold

        self.bytes_received = 0
        self.total_objects: int | None = None
        self.start_time = time.time()
        self.last_report_time = self.start_time
        self.last_report_bytes = 0
        self.header_buffer = b""
        self.header_parsed = False

    def __call__(self, data: bytes) -> int:
        """Called with each chunk of pack data."""
        # Write the data to the file
        result = self.file_write(data)
        self.bytes_received += len(data)

        # Try to parse the header if we haven't yet
        if not self.header_parsed and len(self.header_buffer) < 12:
            self.header_buffer += data
            if len(self.header_buffer) >= 12:
                self._parse_header()

        # Report progress periodically if progress callback is set
        if self.progress and self.header_parsed:
            current_time = time.time()
            bytes_since_last_report = self.bytes_received - self.last_report_bytes
            time_since_last_report = current_time - self.last_report_time

            # Report if enough time has passed or enough bytes have been received
            if (
                time_since_last_report >= self.report_interval
                or bytes_since_last_report >= self.report_byte_threshold
            ):
                self._report_progress()
                self.last_report_time = current_time
                self.last_report_bytes = self.bytes_received

        return result

    def _parse_header(self) -> None:
        """Parse the pack file header to extract the total object count."""
        try:
            header = self.header_buffer[:12]
            if header[:4] != b"PACK":
                # Not a valid pack header, skip progress reporting
                return

            # Extract the number of objects from the header
            (self.total_objects,) = unpack_from(b">L", header, 8)
            self.header_parsed = True
        except Exception:
            # If we can't parse the header, just skip progress reporting
            pass

    def _report_progress(self) -> None:
        """Generate and send a progress message."""
        if not self.progress:
            return

        elapsed = time.time() - self.start_time
        mb_received = self.bytes_received / (1024 * 1024)

        # Calculate transfer speed, handling case where elapsed time is 0
        if elapsed > 0:
            speed = self.bytes_received / elapsed
            mb_per_sec = speed / (1024 * 1024)
        else:
            mb_per_sec = 0.0

        # Format the progress message
        # Note: We can't easily count objects as they arrive since the pack is compressed
        # and deltified, so we just report bytes. Git counts objects during indexing phase.
        if self.total_objects:
            message = (
                f"Receiving objects:   {self.total_objects} (delta 0), "
                f"{mb_received:.2f} MiB | {mb_per_sec:.2f} MiB/s\r"
            )
        else:
            message = (
                f"Receiving objects: {mb_received:.2f} MiB | {mb_per_sec:.2f} MiB/s\r"
            )

        self.progress(message.encode())

    def finalize(self) -> None:
        """Report final progress with a newline."""
        if self.progress and self.header_parsed and self.bytes_received > 0:
            elapsed = time.time() - self.start_time
            mb_received = self.bytes_received / (1024 * 1024)

            # Calculate speed, handling case where elapsed time is 0
            if elapsed > 0:
                speed = self.bytes_received / elapsed
                mb_per_sec = speed / (1024 * 1024)
            else:
                mb_per_sec = 0.0

            if self.total_objects:
                message = (
                    f"Receiving objects: 100% ({self.total_objects}/{self.total_objects}), "
                    f"{mb_received:.2f} MiB | {mb_per_sec:.2f} MiB/s, done.\n"
                )
            else:
                message = f"Receiving objects: {mb_received:.2f} MiB | {mb_per_sec:.2f} MiB/s, done.\n"

            self.progress(message.encode())


def _handle_upload_pack_tail(
    proto: "Protocol",
    capabilities: Set[bytes],
    graph_walker: "GraphWalker",
    pack_data: Callable[[bytes], int],
    progress: Callable[[bytes], None] | None = None,
    rbufsize: int = _RBUFSIZE,
    protocol_version: int = 0,
    http_request: Callable[[str], tuple["HTTPResponse", Callable[[int], bytes]]]
    | None = None,
) -> None:
    """Handle the tail of a 'git-upload-pack' request.

    Args:
      proto: Protocol object to read from
      capabilities: List of negotiated capabilities
      graph_walker: GraphWalker instance to call .ack() on
      pack_data: Function to call with pack data
      progress: Optional progress reporting function
      rbufsize: Read buffer size
      protocol_version: Neogiated Git protocol version.
      http_request: Optional HTTP request function for downloading packfile URIs
    """
    pkt = proto.read_pkt_line()
    while pkt:
        parts = pkt.rstrip(b"\n").split(b" ")
        if protocol_version == 2:
            # Check for packfile-uris response
            if parts[0] == b"packfile-uris":
                if http_request is None:
                    raise GitProtocolError(
                        "Server sent packfile-uris but client does not support URI downloads"
                    )

                # Parse packfile URIs
                packfile_uris = []
                pkt = proto.read_pkt_line()
                while pkt and pkt.rstrip(b"\n") != b"packfile":
                    uri_parts = pkt.rstrip(b"\n").split(b" ")
                    if len(uri_parts) >= 3:
                        uri = uri_parts[0].decode("utf-8")
                        hash_algo = uri_parts[1].decode("utf-8")
                        expected_hash = uri_parts[2]
                        packfile_uris.append((uri, hash_algo, expected_hash))
                    pkt = proto.read_pkt_line()

                # Download packfiles from URIs
                # Like Git, we fail completely if any URI download fails
                for uri, hash_algo, expected_hash in packfile_uris:
                    _download_packfile_from_uri(
                        uri, expected_hash, hash_algo, pack_data, progress, http_request
                    )

            # In protocol v2, break after handling first response packet
            # (either packfile-uris or packfile)
            break
        else:
            if parts[0] == b"ACK":
                graph_walker.ack(ObjectID(parts[1]))
            if parts[0] == b"NAK":
                graph_walker.nak()
            if len(parts) < 3 or parts[2] not in (
                b"ready",
                b"continue",
                b"common",
            ):
                break
        pkt = proto.read_pkt_line()
    if CAPABILITY_SIDE_BAND_64K in capabilities or protocol_version == 2:
        _progress: Callable[[bytes], None] = (
            progress if progress is not None else lambda _x: None
        )

        for chan, data in _read_side_band64k_data(proto.read_pkt_seq()):
            if chan == SIDE_BAND_CHANNEL_DATA:
                pack_data(data)
            elif chan == SIDE_BAND_CHANNEL_PROGRESS:
                _progress(data)
            elif chan == SIDE_BAND_CHANNEL_FATAL:
                raise GitProtocolError(data.decode("utf-8", "replace"))
            else:
                raise AssertionError(f"Invalid sideband channel {chan}")
    else:
        while True:
            data = proto.read(rbufsize)
            if data == b"":
                break
            pack_data(data)


def _extract_symrefs_and_agent(
    capabilities: Iterable[bytes],
) -> tuple[dict[Ref, Ref], bytes | None]:
    """Extract symrefs and agent from capabilities.

    Args:
     capabilities: List of capabilities
    Returns:
     (symrefs, agent) tuple
    """
    symrefs: dict[Ref, Ref] = {}
    agent = None
    for capability in capabilities:
        k, v = parse_capability(capability)
        if k == CAPABILITY_SYMREF:
            assert v is not None
            (src, dst) = v.split(b":", 1)
            symrefs[Ref(src)] = Ref(dst)
        if k == CAPABILITY_AGENT:
            agent = v
    return (symrefs, agent)


# TODO(durin42): this doesn't correctly degrade if the server doesn't
# support some capabilities. This should work properly with servers
# that don't support multi_ack.
class GitClient:
    """Git smart server client."""

    def __init__(
        self,
        thin_packs: bool = True,
        report_activity: Callable[[int, str], None] | None = None,
        quiet: bool = False,
        include_tags: bool = False,
    ) -> None:
        """Create a new GitClient instance.

        Args:
          thin_packs: Whether or not thin packs should be retrieved
          report_activity: Optional callback for reporting transport
            activity.
          quiet: Whether to suppress output
          include_tags: send annotated tags when sending the objects they point
            to
        """
        self._report_activity = report_activity
        self._report_status_parser: ReportStatusParser | None = None
        self._fetch_capabilities = set(UPLOAD_CAPABILITIES)
        self._fetch_capabilities.add(capability_agent())
        self._send_capabilities = set(RECEIVE_CAPABILITIES)
        self._send_capabilities.add(capability_agent())
        if quiet:
            self._send_capabilities.add(CAPABILITY_QUIET)
        if not thin_packs:
            self._fetch_capabilities.remove(CAPABILITY_THIN_PACK)
        if include_tags:
            self._fetch_capabilities.add(CAPABILITY_INCLUDE_TAG)
        self.protocol_version = 0  # will be overridden later

    def close(self) -> None:
        """Close the client and release any resources.

        Default implementation does nothing as most clients don't maintain
        persistent connections. Subclasses that hold resources should override
        this method to properly clean them up.
        """

    def get_url(self, path: str) -> str:
        """Retrieves full url to given path.

        Args:
          path: Repository path (as string)

        Returns:
          Url to path (as string)

        """
        raise NotImplementedError(self.get_url)

    @classmethod
    def from_parsedurl(
        cls,
        parsedurl: ParseResult,
        thin_packs: bool = True,
        report_activity: Callable[[int, str], None] | None = None,
        quiet: bool = False,
        include_tags: bool = False,
        dumb: bool = False,
        username: str | None = None,
        password: str | None = None,
        config: Config | None = None,
    ) -> "GitClient":
        """Create an instance of this client from a urlparse.parsed object.

        Args:
          parsedurl: Result of urlparse()
          thin_packs: Whether or not thin packs should be retrieved
          report_activity: Optional callback for reporting transport activity
          quiet: Whether to suppress progress output
          include_tags: Whether to include tags
          dumb: Whether to use dumb HTTP transport (only for HTTP)
          username: Optional username for authentication (only for HTTP)
          password: Optional password for authentication (only for HTTP)
          config: Optional configuration object

        Returns:
          A `GitClient` object
        """
        raise NotImplementedError(cls.from_parsedurl)

    def send_pack(
        self,
        path: bytes,
        update_refs: Callable[[dict[Ref, ObjectID]], dict[Ref, ObjectID]],
        generate_pack_data: "GeneratePackDataFunc",
        progress: Callable[[bytes], None] | None = None,
        push_options: Sequence[bytes] | None = None,
        atomic: bool = False,
    ) -> SendPackResult:
        """Upload a pack to a remote repository.

        Args:
          path: Repository path (as bytestring)
          update_refs: Function to determine changes to remote refs. Receive
            dict with existing remote refs, returns dict with
            changed refs (name -> sha, where sha=ZERO_SHA for deletions)
          generate_pack_data: Function that can return a tuple
            with number of objects and list of pack data to include
          progress: Optional progress function
          push_options: Optional list of push options to send to the server
          atomic: If True, request atomic push (all refs update or none do)

        Returns:
          SendPackResult object

        Raises:
          SendPackError: if server rejects the pack data
          GitProtocolError: if atomic push is requested but server doesn't
            support it

        """
        raise NotImplementedError(self.send_pack)

    def clone(
        self,
        path: str,
        target_path: str,
        mkdir: bool = True,
        bare: bool = False,
        origin: str | None = "origin",
        checkout: bool | None = None,
        branch: str | None = None,
        progress: Callable[[bytes], None] | None = None,
        depth: int | None = None,
        ref_prefix: Sequence[bytes] | None = None,
        filter_spec: bytes | None = None,
        protocol_version: int | None = None,
        bundle_uri: str | None = None,
        origin_url: str | bytes | None = None,
    ) -> Repo:
        """Clone a repository.

        Args:
          path: Path to clone from
          target_path: Local path to clone to
          mkdir: Whether to create the target directory
          bare: Whether to create a bare repository
          origin: Name for the origin remote (default: "origin")
          checkout: Whether to checkout HEAD after cloning
          branch: Branch to checkout (default: remote HEAD)
          progress: Optional callback for progress reporting
          depth: Shallow clone depth
          ref_prefix: List of ref prefixes to fetch
          filter_spec: Partial clone filter specification
          protocol_version: Git protocol version to use
          bundle_uri: Optional bundle URI to bootstrap the clone from.
            This can be a URL to a bundle file or a bundle list.
            Using a bundle URI can speed up the clone by downloading
            pre-computed pack data.
          origin_url: Optional original URL or location for the remote
            configuration (defaults to synthesized URL from path).

        Returns:
          The newly created Repo object
        """
        if mkdir:
            os.mkdir(target_path)

        target: Repo | None = None
        try:
            # For network clones, create repository with default SHA-1 format initially.
            # If remote uses a different format, fetch() will auto-change the repo's format
            # (since repo is empty at this point).
            # Subclasses (e.g., LocalGitClient) override to detect format first for efficiency.
            if not bare:
                target = Repo.init(target_path)
                if checkout is None:
                    checkout = True
            else:
                if checkout:
                    raise ValueError("checkout and bare are incompatible")
                target = Repo.init_bare(target_path)

            # TODO(jelmer): abstract method for get_location?
            if origin_url is not None:
                encoded_path = (
                    origin_url.encode("utf-8")
                    if isinstance(origin_url, str)
                    else origin_url
                )
            elif isinstance(self, LocalGitClient | SubprocessGitClient):
                encoded_path = path.encode("utf-8")
            else:
                encoded_path = self.get_url(path).encode("utf-8")

            assert target is not None
            if origin is not None:
                target_config = target.get_config()
                target_config.set(
                    (b"remote", origin.encode("utf-8")), b"url", encoded_path
                )
                target_config.set(
                    (b"remote", origin.encode("utf-8")),
                    b"fetch",
                    b"+refs/heads/*:refs/remotes/" + origin.encode("utf-8") + b"/*",
                )
                target_config.write_to_path()

            # Apply bundle URI if provided (bootstrap before fetch)
            if bundle_uri is not None:
                from urllib.parse import urlparse

                parsed = urlparse(bundle_uri)
                if not parsed.scheme or parsed.scheme not in ("http", "https"):
                    raise BundleURIError(
                        f"Invalid bundle URI: {bundle_uri} "
                        f"(must be http:// or https:// URL)"
                    )

                try:
                    filter_str = filter_spec.decode("utf-8") if filter_spec else None
                    _, bundle_refs = apply_bundle_uri(
                        target,
                        bundle_uri,
                        filter_spec=filter_str,
                        progress=progress,
                    )
                    if progress and bundle_refs:
                        progress(
                            f"Bundle URI applied {len(bundle_refs)} refs, "
                            f"fetching remaining objects...".encode()
                        )
                    elif progress:
                        progress(b"Bundle URI applied, fetching remaining objects...")
                except BundleURIError as e:
                    if progress:
                        progress(
                            f"Bundle URI failed: {e}, continuing with regular fetch".encode()
                        )

            ref_message = b"clone: from " + encoded_path
            result = self.fetch(
                path.encode("utf-8"),
                target,
                progress=progress,
                depth=depth,
                ref_prefix=ref_prefix,
                filter_spec=filter_spec,
                protocol_version=protocol_version,
            )

            if origin is not None:
                _import_remote_refs(
                    target.refs, origin, result.refs, message=ref_message
                )

            origin_head = result.symrefs.get(HEADREF)
            origin_sha = result.refs.get(HEADREF)
            if origin is None or (origin_sha and not origin_head):
                # set detached HEAD
                if origin_sha is not None:
                    target.refs[HEADREF] = origin_sha
                    head = origin_sha
                else:
                    head = None
            else:
                _set_origin_head(target.refs, origin.encode("utf-8"), origin_head)

                # If origin_head is None (missing HEAD), fall back to configured default branch
                default_branch: bytes | None = None
                if origin_head is None:
                    target_config = target.get_config()
                    try:
                        default_branch_name = target_config.get(
                            (b"init",), b"defaultBranch"
                        )
                    except KeyError:
                        # Git's default is "master"
                        default_branch_name = b"master"

                    default_ref = Ref(b"refs/remotes/origin/" + default_branch_name)
                    if default_ref in target.refs:
                        default_branch = default_branch_name

                head_ref = _set_default_branch(
                    target.refs,
                    origin.encode("utf-8"),
                    origin_head,
                    (branch.encode("utf-8") if branch is not None else default_branch),
                    ref_message,
                )

                # Update target head
                if head_ref:
                    head = _set_head(target.refs, head_ref, ref_message)
                    if not bare:
                        _set_branch_tracking(
                            target.get_config(), head_ref, origin.encode("utf-8")
                        )
                else:
                    head = None

        except BaseException:
            if target is not None:
                target.close()
            if mkdir:
                import shutil

                shutil.rmtree(target_path)
            raise

        # Checkout runs after the clone is complete, so a checkout failure
        # leaves the fetched repository in place rather than deleting it.
        if checkout and head is not None:
            try:
                target.get_worktree().reset_index(config=target.get_config_stack())
            except BaseException:
                # Release file handles on the kept repository so callers can
                # still remove or reopen it (notably on Windows).
                target.close()
                raise
        return target

    def fetch(
        self,
        path: bytes | str,
        target: BaseRepo,
        determine_wants: "DetermineWantsFunc | None" = None,
        progress: Callable[[bytes], None] | None = None,
        depth: int | None = None,
        ref_prefix: Sequence[bytes] | None = None,
        filter_spec: bytes | None = None,
        protocol_version: int | None = None,
        shallow_since: str | None = None,
        shallow_exclude: list[str] | None = None,
    ) -> FetchPackResult:
        """Fetch into a target repository.

        Args:
          path: Path to fetch from (as bytestring)
          target: Target repository to fetch into
          determine_wants: Optional function to determine what refs to fetch.
            Receives dictionary of name->sha, should return
            list of shas to fetch. Defaults to all shas.
          progress: Optional progress function
          depth: Depth to fetch at
          ref_prefix: List of prefixes of desired references, as a list of
            bytestrings. Filtering is done by the server if supported, and
            client side otherwise.
          filter_spec: A git-rev-list-style object filter spec, as bytestring.
            Only used if the server supports the Git protocol-v2 'filter'
            feature, and ignored otherwise.
          protocol_version: Desired Git protocol version. By default the highest
            mutually supported protocol version will be used.
          shallow_since: Deepen the history to include commits after this date
          shallow_exclude: Deepen the history to exclude commits reachable from these refs

        Returns:
          Dictionary with all remote refs (not just those fetched)

        """
        if determine_wants is None:
            determine_wants = target.object_store.determine_wants_all
        if CAPABILITY_THIN_PACK in self._fetch_capabilities:
            from tempfile import SpooledTemporaryFile

            f: IO[bytes] = SpooledTemporaryFile(
                max_size=PACK_SPOOL_FILE_MAX_SIZE,
                prefix="incoming-",
                dir=getattr(target.object_store, "path", None),
            )

            def commit() -> None:
                if f.tell():
                    f.seek(0)
                    target.object_store.add_thin_pack(f.read, None, progress=progress)  # type: ignore
                f.close()

            def abort() -> None:
                f.close()

        else:
            f, commit, abort = target.object_store.add_pack()

        # Wrap the write function with progress tracking
        progress_wrapper = PackDataProgressWrapper(f.write, progress)

        try:
            result = self.fetch_pack(
                path,
                determine_wants,
                target.get_graph_walker(),
                progress_wrapper,
                progress=progress,
                depth=depth,
                ref_prefix=ref_prefix,
                filter_spec=filter_spec,
                protocol_version=protocol_version,
                shallow_since=shallow_since,
                shallow_exclude=shallow_exclude,
            )

            # Report final progress
            progress_wrapper.finalize()

            # Fix object format if needed
            if (
                result.object_format
                and result.object_format != target.object_format.name
            ):
                # Change the target repo's format if it's empty
                target._change_object_format(result.object_format)
        except BaseException:
            abort()
            raise
        else:
            commit()
        target.update_shallow(result.new_shallow, result.new_unshallow)
        return result

    def fetch_with_bundle_uri(
        self,
        path: bytes | str,
        target: "BaseRepo",
        bundle_uri: str,
        determine_wants: "DetermineWantsFunc | None" = None,
        progress: Callable[[bytes], None] | None = None,
        depth: int | None = None,
        ref_prefix: Sequence[bytes] | None = None,
        filter_spec: bytes | None = None,
        protocol_version: int | None = None,
        shallow_since: str | None = None,
        shallow_exclude: list[str] | None = None,
        stored_creation_token: int | None = None,
    ) -> tuple[FetchPackResult, int | None]:
        """Fetch into a target repository, using bundle URIs for bootstrap.

        This method first applies any available bundles from the bundle URI,
        then fetches remaining objects from the remote server. This can
        significantly speed up clones and fetches for large repositories.

        If bundle URI fetch fails (e.g., network error, invalid bundle), the
        error is reported via the progress callback and the method continues
        with a regular fetch from the remote. The fetch will still succeed
        as long as the remote fetch completes successfully.

        Args:
          path: Path to fetch from (as bytestring)
          target: Target repository to fetch into
          bundle_uri: Bundle URI to fetch from (URL to bundle or bundle list)
          determine_wants: Optional function to determine what refs to fetch.
            Receives dictionary of name->sha, should return
            list of shas to fetch. Defaults to all shas.
          progress: Optional progress function
          depth: Depth to fetch at
          ref_prefix: List of prefixes of desired references
          filter_spec: A git-rev-list-style object filter spec
          protocol_version: Desired Git protocol version
          shallow_since: Deepen the history to include commits after this date
          shallow_exclude: Deepen the history to exclude commits reachable from these refs
          stored_creation_token: Previously stored creation token to skip
            already-applied bundles (for incremental fetches)

        Returns:
          A tuple of (``FetchPackResult``, ``creation_token``) where:
          - ``FetchPackResult`` contains refs and other fetch metadata
          - ``creation_token`` is the highest creation token seen (for
            storing and skipping in future fetches), or None if not available
            or if bundle fetch failed
        """
        # First, try to apply bundles from the bundle URI
        latest_token = stored_creation_token
        try:
            filter_str = filter_spec.decode("utf-8") if filter_spec else None
            latest_token, bundle_refs = apply_bundle_uri(
                target,
                bundle_uri,
                filter_spec=filter_str,
                stored_creation_token=stored_creation_token,
                progress=progress,
            )
            if progress and bundle_refs:
                progress(f"Applied {len(bundle_refs)} refs from bundle URI".encode())
        except BundleURIError as e:
            if progress:
                progress(f"Bundle URI fetch failed: {e}".encode())

        # Then fetch remaining objects from the remote
        result = self.fetch(
            path,
            target,
            determine_wants=determine_wants,
            progress=progress,
            depth=depth,
            ref_prefix=ref_prefix,
            filter_spec=filter_spec,
            protocol_version=protocol_version,
            shallow_since=shallow_since,
            shallow_exclude=shallow_exclude,
        )

        return result, latest_token

    def fetch_pack(
        self,
        path: bytes | str,
        determine_wants: "DetermineWantsFunc",
        graph_walker: GraphWalker,
        pack_data: Callable[[bytes], int],
        progress: Callable[[bytes], None] | None = None,
        depth: int | None = None,
        ref_prefix: Sequence[bytes] | None = None,
        filter_spec: bytes | None = None,
        protocol_version: int | None = None,
        shallow_since: str | None = None,
        shallow_exclude: list[str] | None = None,
    ) -> FetchPackResult:
        """Retrieve a pack from a git smart server.

        Args:
          path: Remote path to fetch from
          determine_wants: Function determine what refs
            to fetch. Receives dictionary of name->sha, should return
            list of shas to fetch.
          graph_walker: Object with next() and ack().
          pack_data: Callback called for each bit of data in the pack
          progress: Callback for progress reports (strings)
          depth: Shallow fetch depth
          ref_prefix: List of prefixes of desired references, as a list of
            bytestrings. Filtering is done by the server if supported, and
            client side otherwise.
          filter_spec: A git-rev-list-style object filter spec, as bytestring.
            Only used if the server supports the Git protocol-v2 'filter'
            feature, and ignored otherwise.
          protocol_version: Desired Git protocol version. By default the highest
            mutually supported protocol version will be used.
          shallow_since: Deepen the history to include commits after this date
          shallow_exclude: Deepen the history to exclude commits reachable from these refs

        Returns:
          FetchPackResult object

        """
        raise NotImplementedError(self.fetch_pack)

    def get_refs(
        self,
        path: bytes,
        protocol_version: int | None = None,
        ref_prefix: Sequence[bytes] | None = None,
    ) -> LsRemoteResult:
        """Retrieve the current refs from a git smart server.

        Args:
          path: Path to the repo to fetch from. (as bytestring)
          protocol_version: Desired Git protocol version.
          ref_prefix: Prefix filter for refs.

        Returns:
          LsRemoteResult object with refs and symrefs
        """
        raise NotImplementedError(self.get_refs)

    @staticmethod
    def _should_send_pack(
        old_refs: Mapping[Ref, ObjectID], new_refs: Mapping[Ref, ObjectID]
    ) -> bool:
        # The packfile MUST NOT be sent if the only command used is delete.
        # Only refs whose value actually changes result in a command, so
        # unchanged refs must not be considered here.
        return any(
            new_sha != ZERO_SHA and old_refs.get(refname, ZERO_SHA) != new_sha
            for refname, new_sha in new_refs.items()
        )

    def _negotiate_receive_pack_capabilities(
        self, server_capabilities: set[bytes]
    ) -> tuple[set[bytes], bytes | None]:
        negotiated_capabilities = self._send_capabilities & server_capabilities
        (_symrefs, agent) = _extract_symrefs_and_agent(server_capabilities)
        (extract_capability_names(server_capabilities) - KNOWN_RECEIVE_CAPABILITIES)
        # TODO(jelmer): warn about unknown capabilities
        return (negotiated_capabilities, agent)

    def _handle_receive_pack_tail(
        self,
        proto: Protocol,
        capabilities: Set[bytes],
        progress: Callable[[bytes], None] | None = None,
    ) -> dict[bytes, str | None] | None:
        """Handle the tail of a 'git-receive-pack' request.

        Args:
          proto: Protocol object to read from
          capabilities: List of negotiated capabilities
          progress: Optional progress reporting function

        Returns:
          dict mapping ref name to:
            error message if the ref failed to update
            None if it was updated successfully
        """
        if CAPABILITY_SIDE_BAND_64K in capabilities or self.protocol_version == 2:
            _progress: Callable[[bytes], None] = (
                progress if progress is not None else lambda _x: None
            )

            pktline_parser: PktLineParser | None
            if CAPABILITY_REPORT_STATUS in capabilities:
                assert self._report_status_parser is not None
                pktline_parser = PktLineParser(self._report_status_parser.handle_packet)
            else:
                pktline_parser = None
            for chan, data in _read_side_band64k_data(proto.read_pkt_seq()):
                if chan == SIDE_BAND_CHANNEL_DATA:
                    if CAPABILITY_REPORT_STATUS in capabilities:
                        assert pktline_parser is not None
                        pktline_parser.parse(data)
                elif chan == SIDE_BAND_CHANNEL_PROGRESS:
                    _progress(data)
                elif chan == SIDE_BAND_CHANNEL_FATAL:
                    raise GitProtocolError(data.decode("utf-8", "replace"))
                else:
                    raise AssertionError(f"Invalid sideband channel {chan}")
        else:
            if CAPABILITY_REPORT_STATUS in capabilities:
                assert self._report_status_parser
                for pkt in proto.read_pkt_seq():
                    self._report_status_parser.handle_packet(pkt)
        if self._report_status_parser is not None:
            return dict(self._report_status_parser.check())

        return None

    def _negotiate_upload_pack_capabilities(
        self, server_capabilities: set[bytes]
    ) -> tuple[set[bytes], dict[Ref, Ref], bytes | None]:
        (extract_capability_names(server_capabilities) - KNOWN_UPLOAD_CAPABILITIES)
        # TODO(jelmer): warn about unknown capabilities
        fetch_capa = None
        for capability in server_capabilities:
            k, v = parse_capability(capability)
            if self.protocol_version == 2 and k == CAPABILITY_FETCH:
                fetch_capa = CAPABILITY_FETCH
                fetch_features = []
                assert v is not None
                v_list = v.strip().split(b" ")
                if b"shallow" in v_list:
                    fetch_features.append(CAPABILITY_SHALLOW)
                if b"filter" in v_list:
                    fetch_features.append(CAPABILITY_FILTER)
                for i in range(len(fetch_features)):
                    if i == 0:
                        fetch_capa += b"="
                    else:
                        fetch_capa += b" "
                    fetch_capa += fetch_features[i]

        (symrefs, agent) = _extract_symrefs_and_agent(server_capabilities)

        negotiated_capabilities = self._fetch_capabilities & server_capabilities
        if fetch_capa:
            negotiated_capabilities.add(fetch_capa)
        return (negotiated_capabilities, symrefs, agent)

    def archive(
        self,
        path: bytes,
        committish: bytes,
        write_data: Callable[[bytes], None],
        progress: Callable[[bytes], None] | None = None,
        write_error: Callable[[bytes], None] | None = None,
        format: bytes | None = None,
        subdirs: Sequence[bytes] | None = None,
        prefix: bytes | None = None,
    ) -> None:
        """Retrieve an archive of the specified tree."""
        raise NotImplementedError(self.archive)

    @staticmethod
    def _warn_filter_objects() -> None:
        logger.warning("object filtering not recognized by server, ignoring")


def check_wants(wants: Set[bytes], refs: Mapping[bytes, bytes]) -> None:
    """Check that a set of wants is valid.

    Args:
      wants: Set of object SHAs to fetch
      refs: Refs dictionary to check against
    """
    missing = set(wants) - {
        v for (k, v) in refs.items() if not k.endswith(PEELED_TAG_SUFFIX)
    }
    if missing:
        raise InvalidWants(missing)


def _remote_error_from_stderr(stderr: IO[bytes] | None) -> Exception:
    if stderr is None:
        return HangupException()
    lines = [line.rstrip(b"\n") for line in stderr.readlines()]
    for line in lines:
        if line.startswith(b"ERROR: "):
            return GitProtocolError(line[len(b"ERROR: ") :].decode("utf-8", "replace"))
    return HangupException(lines)


class TraditionalGitClient(GitClient):
    """Traditional Git client."""

    DEFAULT_ENCODING = "utf-8"

    def __init__(
        self,
        path_encoding: str = DEFAULT_ENCODING,
        thin_packs: bool = True,
        report_activity: Callable[[int, str], None] | None = None,
        quiet: bool = False,
        include_tags: bool = False,
    ) -> None:
        """Initialize a TraditionalGitClient.

        Args:
            path_encoding: Encoding for paths (default: utf-8)
            thin_packs: Whether or not thin packs should be retrieved
            report_activity: Optional callback for reporting transport activity
            quiet: Whether to suppress progress output
            include_tags: Whether to include tags
        """
        self._remote_path_encoding = path_encoding
        super().__init__(
            thin_packs=thin_packs,
            report_activity=report_activity,
            quiet=quiet,
            include_tags=include_tags,
        )

    def _connect(
        self,
        cmd: bytes,
        path: str | bytes,
        protocol_version: int | None = None,
    ) -> tuple[Protocol, Callable[[], bool], IO[bytes] | None]:
        """Create a connection to the server.

        This method is abstract - concrete implementations should
        implement their own variant which connects to the server and
        returns an initialized Protocol object with the service ready
        for use and a can_read function which may be used to see if
        reads would block.

        Args:
          cmd: The git service name to which we should connect.
          path: The path we should pass to the service. (as bytestirng)
          protocol_version: Desired Git protocol version. By default the highest
            mutually supported protocol version will be used.
        """
        raise NotImplementedError

    def send_pack(
        self,
        path: bytes,
        update_refs: Callable[[dict[Ref, ObjectID]], dict[Ref, ObjectID]],
        generate_pack_data: "GeneratePackDataFunc",
        progress: Callable[[bytes], None] | None = None,
        push_options: Sequence[bytes] | None = None,
        atomic: bool = False,
    ) -> SendPackResult:
        """Upload a pack to a remote repository.

        Args:
          path: Repository path (as bytestring)
          update_refs: Function to determine changes to remote refs.
            Receive dict with existing remote refs, returns dict with
            changed refs (name -> sha, where sha=ZERO_SHA for deletions)
          generate_pack_data: Function that can return a tuple with
            number of objects and pack data to upload.
          progress: Optional callback called with progress updates
          push_options: Optional list of push options to send to the server
          atomic: If True, request atomic push (all refs update or none do)

        Returns:
          SendPackResult

        Raises:
          SendPackError: if server rejects the pack data
          GitProtocolError: if atomic push is requested but server doesn't
            support it

        """
        self.protocol_version = DEFAULT_GIT_PROTOCOL_VERSION_SEND
        proto, _unused_can_read, stderr = self._connect(b"receive-pack", path)
        with proto:
            try:
                old_refs, server_capabilities = read_pkt_refs_v1(proto.read_pkt_seq())
            except HangupException as exc:
                raise _remote_error_from_stderr(stderr) from exc
            (
                negotiated_capabilities,
                agent,
            ) = self._negotiate_receive_pack_capabilities(server_capabilities)
            if CAPABILITY_REPORT_STATUS in negotiated_capabilities:
                self._report_status_parser = ReportStatusParser()
            report_status_parser = self._report_status_parser

            # Only advertise push-options if we have options to send and
            # the server supports them.
            if push_options and CAPABILITY_PUSH_OPTIONS in negotiated_capabilities:
                negotiated_capabilities.add(CAPABILITY_PUSH_OPTIONS)
            else:
                negotiated_capabilities.discard(CAPABILITY_PUSH_OPTIONS)

            if atomic:
                if CAPABILITY_ATOMIC not in server_capabilities:
                    raise GitProtocolError("Server does not support atomic push")
                negotiated_capabilities.add(CAPABILITY_ATOMIC)
            else:
                negotiated_capabilities.discard(CAPABILITY_ATOMIC)

            try:
                new_refs = orig_new_refs = update_refs(old_refs)
            except BaseException:
                proto.write_pkt_line(None)
                raise

            if set(new_refs.items()).issubset(set(old_refs.items())):
                proto.write_pkt_line(None)
                # Convert new_refs to match SendPackResult expected type
                return SendPackResult(
                    _to_optional_dict(new_refs), agent=agent, ref_status={}
                )

            if CAPABILITY_DELETE_REFS not in server_capabilities:
                # Server does not support deletions. Fail later.
                new_refs = dict(orig_new_refs)
                for ref, sha in orig_new_refs.items():
                    if sha == ZERO_SHA:
                        if CAPABILITY_REPORT_STATUS in negotiated_capabilities:
                            assert report_status_parser is not None
                            report_status_parser._ref_statuses.append(
                                b"ng " + ref + b" remote does not support deleting refs"
                            )
                        del new_refs[ref]

            if new_refs is None:
                proto.write_pkt_line(None)
                return SendPackResult(
                    _to_optional_dict(old_refs), agent=agent, ref_status={}
                )

            if len(new_refs) == 0 and orig_new_refs:
                # NOOP - Original new refs filtered out by policy
                proto.write_pkt_line(None)
                if report_status_parser is not None:
                    ref_status = dict(report_status_parser.check())
                else:
                    ref_status = None
                # Convert to Optional type for SendPackResult
                return SendPackResult(
                    _to_optional_dict(old_refs), agent=agent, ref_status=ref_status
                )

            header_handler = _v1ReceivePackHeader(
                list(negotiated_capabilities),
                old_refs,
                new_refs,
                push_options=push_options,
            )

            for pkt in header_handler:
                proto.write_pkt_line(pkt)

            pack_data_count, pack_data = generate_pack_data(
                header_handler.have,
                header_handler.want,
                ofs_delta=(CAPABILITY_OFS_DELTA in negotiated_capabilities),
                progress=progress,
            )

            if self._should_send_pack(old_refs, new_refs):
                for chunk in PackChunkGenerator(
                    num_records=pack_data_count,
                    records=pack_data,
                    object_format=DEFAULT_OBJECT_FORMAT,
                ):
                    proto.write(chunk)

            ref_status = self._handle_receive_pack_tail(
                proto, negotiated_capabilities, progress
            )
            return SendPackResult(
                _to_optional_dict(new_refs), agent=agent, ref_status=ref_status
            )

    def fetch_pack(
        self,
        path: bytes | str,
        determine_wants: "DetermineWantsFunc",
        graph_walker: GraphWalker,
        pack_data: Callable[[bytes], int],
        progress: Callable[[bytes], None] | None = None,
        depth: int | None = None,
        ref_prefix: Sequence[bytes] | None = None,
        filter_spec: bytes | None = None,
        protocol_version: int | None = None,
        shallow_since: str | None = None,
        shallow_exclude: list[str] | None = None,
    ) -> FetchPackResult:
        """Retrieve a pack from a git smart server.

        Args:
          path: Remote path to fetch from
          determine_wants: Function determine what refs
            to fetch. Receives dictionary of name->sha, should return
            list of shas to fetch.
          graph_walker: Object with next() and ack().
          pack_data: Callback called for each bit of data in the pack
          progress: Callback for progress reports (strings)
          depth: Shallow fetch depth
          ref_prefix: List of prefixes of desired references, as a list of
            bytestrings. Filtering is done by the server if supported, and
            client side otherwise.
          filter_spec: A git-rev-list-style object filter spec, as bytestring.
            Only used if the server supports the Git protocol-v2 'filter'
            feature, and ignored otherwise.
          protocol_version: Desired Git protocol version. By default the highest
            mutually supported protocol version will be used.
          shallow_since: Deepen the history to include commits after this date
          shallow_exclude: Deepen the history to exclude commits reachable from these refs

        Returns:
          FetchPackResult object

        """
        if (
            protocol_version is not None
            and protocol_version not in GIT_PROTOCOL_VERSIONS
        ):
            raise ValueError(f"unknown Git protocol version {protocol_version}")
        proto, can_read, stderr = self._connect(b"upload-pack", path, protocol_version)
        try:
            server_protocol_version = negotiate_protocol_version(proto)
        except HangupException as exc:
            raise _remote_error_from_stderr(stderr) from exc
        if server_protocol_version not in GIT_PROTOCOL_VERSIONS:
            raise ValueError(
                f"unknown Git protocol version {server_protocol_version} used by server"
            )
        if protocol_version and server_protocol_version > protocol_version:
            raise ValueError(
                f"bad Git protocol version {server_protocol_version} used by server"
            )
        self.protocol_version = server_protocol_version
        with proto:
            # refs may have None values in v2 but not in v1
            refs: dict[Ref, ObjectID | None]
            symrefs: dict[Ref, Ref]
            agent: bytes | None
            object_format: str | None
            if self.protocol_version == 2:
                try:
                    server_capabilities = read_server_capabilities(proto.read_pkt_seq())
                except HangupException as exc:
                    raise _remote_error_from_stderr(stderr) from exc
                (
                    negotiated_capabilities,
                    symrefs,
                    agent,
                ) = self._negotiate_upload_pack_capabilities(server_capabilities)
                object_format = extract_object_format_from_capabilities(
                    server_capabilities
                )

                # Send ls-refs command with protocol v2 structure
                cmd_packets, arg_packets = build_ls_refs_request_v2(
                    server_capabilities, object_format, ref_prefix
                )
                for pkt in cmd_packets:
                    proto.write_pkt_line(pkt)
                proto.write(b"0001")  # delim-pkt
                for pkt in arg_packets:
                    proto.write_pkt_line(pkt)
                proto.write_pkt_line(None)
                refs, symrefs, _peeled = read_pkt_refs_v2(proto.read_pkt_seq())
            else:
                try:
                    refs_v1, server_capabilities = read_pkt_refs_v1(
                        proto.read_pkt_seq()
                    )
                    # v1 refs never have None values, but we need Optional type for compatibility
                    refs = _to_optional_dict(refs_v1)
                except HangupException as exc:
                    raise _remote_error_from_stderr(stderr) from exc
                (
                    negotiated_capabilities,
                    symrefs,
                    agent,
                ) = self._negotiate_upload_pack_capabilities(server_capabilities)
                object_format = extract_object_format_from_capabilities(
                    server_capabilities
                )

                if ref_prefix is not None:
                    refs = filter_ref_prefix(refs, ref_prefix)

            if refs is None:
                proto.write_pkt_line(None)
                return FetchPackResult(
                    refs, symrefs, agent, object_format=object_format
                )

            try:
                # Filter out None values (shouldn't be any in v1 protocol)
                refs_no_none = {k: v for k, v in refs.items() if v is not None}
                # Handle both old and new style determine_wants
                try:
                    wants = determine_wants(refs_no_none, depth)
                except TypeError:
                    # Old-style determine_wants that doesn't accept depth
                    wants = determine_wants(refs_no_none)
            except BaseException:
                proto.write_pkt_line(None)
                raise
            if wants is not None:
                wants = [cid for cid in wants if cid != ZERO_SHA]
            if not wants:
                proto.write_pkt_line(None)
                return FetchPackResult(
                    refs, symrefs, agent, object_format=object_format
                )
            if self.protocol_version == 2:
                # Send fetch command with protocol v2 structure
                cmd_packets = build_fetch_request_v2(object_format)
                for pkt in cmd_packets:
                    proto.write_pkt_line(pkt)
                proto.write(b"0001")  # delim-pkt
                if CAPABILITY_THIN_PACK in self._fetch_capabilities:
                    proto.write(pkt_line(b"thin-pack\n"))
                if (
                    find_capability(
                        list(negotiated_capabilities),
                        CAPABILITY_FETCH,
                        CAPABILITY_FILTER,
                    )
                    and filter_spec
                ):
                    proto.write(pkt_line(b"filter %s\n" % filter_spec))
                elif filter_spec:
                    self._warn_filter_objects()
            elif filter_spec:
                self._warn_filter_objects()
            (new_shallow, new_unshallow) = _handle_upload_pack_head(
                proto,
                list(negotiated_capabilities),
                graph_walker,
                wants,
                can_read,
                depth=depth,
                protocol_version=self.protocol_version,
                shallow_since=shallow_since,
                shallow_exclude=shallow_exclude,
            )
            # Nothing more will be written on a fetch; half-close so the
            # server sees EOF and closes gracefully rather than RST-ing.
            proto.shutdown_write()
            _handle_upload_pack_tail(
                proto,
                negotiated_capabilities,
                graph_walker,
                pack_data,
                progress,
                protocol_version=self.protocol_version,
            )
            return FetchPackResult(
                refs, symrefs, agent, new_shallow, new_unshallow, object_format
            )

    def get_refs(
        self,
        path: bytes,
        protocol_version: int | None = None,
        ref_prefix: Sequence[bytes] | None = None,
    ) -> LsRemoteResult:
        """Retrieve the current refs from a git smart server."""
        # stock `git ls-remote` uses upload-pack
        if (
            protocol_version is not None
            and protocol_version not in GIT_PROTOCOL_VERSIONS
        ):
            raise ValueError(f"unknown Git protocol version {protocol_version}")
        proto, _, stderr = self._connect(b"upload-pack", path, protocol_version)
        try:
            server_protocol_version = negotiate_protocol_version(proto)
        except HangupException as exc:
            raise _remote_error_from_stderr(stderr) from exc
        if server_protocol_version not in GIT_PROTOCOL_VERSIONS:
            raise ValueError(
                f"unknown Git protocol version {server_protocol_version} used by server"
            )
        if protocol_version and server_protocol_version > protocol_version:
            raise ValueError(
                f"bad Git protocol version {server_protocol_version} used by server"
            )
        self.protocol_version = server_protocol_version
        if self.protocol_version == 2:
            try:
                server_capabilities = read_server_capabilities(proto.read_pkt_seq())
            except HangupException as exc:
                raise _remote_error_from_stderr(stderr) from exc
            object_format = extract_object_format_from_capabilities(server_capabilities)

            # Send ls-refs command with protocol v2 structure
            cmd_packets, arg_packets = build_ls_refs_request_v2(
                server_capabilities, object_format, ref_prefix
            )
            for pkt in cmd_packets:
                proto.write_pkt_line(pkt)
            proto.write(b"0001")  # delim-pkt
            for pkt in arg_packets:
                proto.write_pkt_line(pkt)
            proto.write_pkt_line(None)
            with proto:
                try:
                    refs, symrefs, peeled = read_pkt_refs_v2(proto.read_pkt_seq())
                except HangupException as exc:
                    raise _remote_error_from_stderr(stderr) from exc
                proto.write_pkt_line(None)
                for refname, refvalue in peeled.items():
                    refs[Ref(refname + PEELED_TAG_SUFFIX)] = refvalue
                return LsRemoteResult(refs, symrefs, object_format=object_format)
        else:
            with proto:
                try:
                    refs_v1, server_capabilities = read_pkt_refs_v1(
                        proto.read_pkt_seq()
                    )
                    # v1 refs never have None values, but we need Optional type for compatibility
                    refs = _to_optional_dict(refs_v1)
                except HangupException as exc:
                    raise _remote_error_from_stderr(stderr) from exc
                proto.write_pkt_line(None)
                object_format = extract_object_format_from_capabilities(
                    server_capabilities
                )
                (symrefs, _agent) = _extract_symrefs_and_agent(server_capabilities)
                if ref_prefix is not None:
                    refs = filter_ref_prefix(refs, ref_prefix)
                return LsRemoteResult(refs, symrefs, object_format=object_format)

    def archive(
        self,
        path: bytes,
        committish: bytes,
        write_data: Callable[[bytes], None],
        progress: Callable[[bytes], None] | None = None,
        write_error: Callable[[bytes], None] | None = None,
        format: bytes | None = None,
        subdirs: Sequence[bytes] | None = None,
        prefix: bytes | None = None,
    ) -> None:
        """Request an archive of a specific commit.

        Args:
            path: Repository path
            committish: Commit ID or ref to archive
            write_data: Function to write archive data
            progress: Optional progress callback
            write_error: Optional error callback
            format: Optional archive format
            subdirs: Optional subdirectories to include
            prefix: Optional prefix for archived files
        """
        proto, _can_read, stderr = self._connect(b"upload-archive", path)
        with proto:
            if format is not None:
                proto.write_pkt_line(b"argument --format=" + format)
            proto.write_pkt_line(b"argument " + committish)
            if subdirs is not None:
                for subdir in subdirs:
                    proto.write_pkt_line(b"argument " + subdir)
            if prefix is not None:
                proto.write_pkt_line(b"argument --prefix=" + prefix)
            proto.write_pkt_line(None)
            try:
                pkt = proto.read_pkt_line()
            except HangupException as exc:
                raise _remote_error_from_stderr(stderr) from exc
            if pkt == b"NACK\n" or pkt == b"NACK":
                return
            elif pkt == b"ACK\n" or pkt == b"ACK":
                pass
            elif pkt and pkt.startswith(b"ERR "):
                raise GitProtocolError(pkt[4:].rstrip(b"\n").decode("utf-8", "replace"))
            else:
                raise AssertionError(f"invalid response {pkt!r}")
            ret = proto.read_pkt_line()
            if ret is not None:
                raise AssertionError("expected pkt tail")
            for chan, data in _read_side_band64k_data(proto.read_pkt_seq()):
                if chan == SIDE_BAND_CHANNEL_DATA:
                    write_data(data)
                elif chan == SIDE_BAND_CHANNEL_PROGRESS:
                    if progress is not None:
                        progress(data)
                elif chan == SIDE_BAND_CHANNEL_FATAL:
                    if write_error is not None:
                        write_error(data)
                else:
                    raise AssertionError(f"Invalid sideband channel {chan}")


class TCPGitClient(TraditionalGitClient):
    """A Git Client that works over TCP directly (i.e. git://)."""

    def __init__(
        self,
        host: str,
        port: int | None = None,
        thin_packs: bool = True,
        report_activity: Callable[[int, str], None] | None = None,
        quiet: bool = False,
        include_tags: bool = False,
        proxy_command: str | None = None,
        timeout: float | None = None,
    ) -> None:
        """Initialize a TCPGitClient.

        Args:
          host: Hostname or IP address to connect to
          port: Port number (defaults to TCP_GIT_PORT)
          thin_packs: Whether or not thin packs should be retrieved
          report_activity: Optional callback for reporting transport activity
          quiet: Whether to suppress progress output
          include_tags: Whether to include tags
          proxy_command: Optional proxy command (core.gitProxy).
            The command is run with host and port as arguments and
            communicates over stdin/stdout.
          timeout: Optional timeout in seconds for connecting and for
            each socket read or write (None waits forever). Not used
            with proxy_command.
        """
        if port is None:
            port = TCP_GIT_PORT
        self._host = host
        self._port = port
        self._proxy_command = proxy_command
        self._timeout = timeout
        super().__init__(
            thin_packs=thin_packs,
            report_activity=report_activity,
            quiet=quiet,
            include_tags=include_tags,
        )

    @classmethod
    def from_parsedurl(
        cls,
        parsedurl: ParseResult,
        thin_packs: bool = True,
        report_activity: Callable[[int, str], None] | None = None,
        quiet: bool = False,
        include_tags: bool = False,
        dumb: bool = False,
        username: str | None = None,
        password: str | None = None,
        config: Config | None = None,
        timeout: float | None = None,
    ) -> "TCPGitClient":
        """Create an instance of TCPGitClient from a parsed URL.

        Args:
          parsedurl: Result of urlparse()
          thin_packs: Whether or not thin packs should be retrieved
          report_activity: Optional callback for reporting transport activity
          quiet: Whether to suppress progress output
          include_tags: Whether to include tags
          dumb: Whether to use dumb protocol (not used for TCPGitClient)
          username: Username for authentication (not used for TCPGitClient)
          password: Password for authentication (not used for TCPGitClient)
          config: Configuration object
          timeout: Optional timeout in seconds for socket operations

        Returns:
          A TCPGitClient instance
        """
        assert parsedurl.hostname is not None
        proxy_command = None
        if config is not None:
            proxy_command = get_git_proxy_command(config, parsedurl.hostname)
        return cls(
            parsedurl.hostname,
            port=parsedurl.port,
            thin_packs=thin_packs,
            report_activity=report_activity,
            quiet=quiet,
            include_tags=include_tags,
            proxy_command=proxy_command,
            timeout=timeout,
        )

    def get_url(self, path: str) -> str:
        r"""Get the URL for a TCP git connection.

        Args:
          path: Repository path

        Returns:
          ``git://`` URL for the path
        """
        # IPv6 addresses contain colons and need to be wrapped in brackets
        if ":" in self._host:
            netloc = f"[{self._host}]"
        else:
            netloc = self._host

        if self._port is not None and self._port != TCP_GIT_PORT:
            netloc += f":{self._port}"
        return urlunsplit(("git", netloc, path, "", ""))

    def _connect(
        self,
        cmd: bytes,
        path: str | bytes,
        protocol_version: int | None = None,
    ) -> tuple[Protocol, Callable[[], bool], IO[bytes] | None]:
        if not isinstance(cmd, bytes):
            raise TypeError(cmd)
        if not isinstance(path, bytes):
            path = path.encode(self._remote_path_encoding)

        if self._proxy_command is not None:
            return self._connect_via_proxy(cmd, path, protocol_version)

        sockaddrs = socket.getaddrinfo(
            self._host, self._port, socket.AF_UNSPEC, socket.SOCK_STREAM
        )
        s = None
        err = OSError(f"no address found for {self._host}")
        for family, socktype, protof, canonname, sockaddr in sockaddrs:
            s = socket.socket(family, socktype, protof)
            s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            s.settimeout(self._timeout)
            try:
                s.connect(sockaddr)
                break
            except OSError as e:
                err = e
                if s is not None:
                    s.close()
                s = None
        if s is None:
            raise err
        # -1 means system default buffering
        rfile = s.makefile("rb", -1)
        # 0 means unbuffered
        wfile = s.makefile("wb", 0)

        def close() -> None:
            rfile.close()
            wfile.close()
            s.close()

        def shutdown_write() -> None:
            wfile.flush()
            with suppress(OSError):
                s.shutdown(socket.SHUT_WR)

        proto = Protocol(
            rfile.read,
            s.sendall,
            close,
            report_activity=self._report_activity,
            shutdown_write=shutdown_write,
        )
        if path.startswith(b"/~"):
            path = path[1:]
        if cmd == b"upload-pack":
            if protocol_version is None:
                self.protocol_version = DEFAULT_GIT_PROTOCOL_VERSION_FETCH
            else:
                self.protocol_version = protocol_version
        else:
            self.protocol_version = DEFAULT_GIT_PROTOCOL_VERSION_SEND

        if cmd == b"upload-pack" and self.protocol_version == 2:
            # Git protocol version advertisement is hidden behind two NUL bytes
            # for compatibility with older Git server implementations, which
            # would crash if something other than a "host=" header was found
            # after the first NUL byte.
            version_str = b"\0\0version=%d\0" % self.protocol_version
        else:
            version_str = b""
        # TODO(jelmer): Alternative to ascii?
        proto.send_cmd(
            b"git-" + cmd, path, b"host=" + self._host.encode("ascii") + version_str
        )
        return proto, lambda: _fileno_can_read(s.fileno()), None

    def _connect_via_proxy(
        self,
        cmd: bytes,
        path: bytes,
        protocol_version: int | None = None,
    ) -> tuple[Protocol, Callable[[], bool], IO[bytes] | None]:
        """Connect to a git server via a proxy command.

        The proxy command is invoked with the host and port as arguments.
        It communicates with the git server over its stdin/stdout, acting
        as a transparent tunnel.
        """
        assert self._proxy_command is not None
        import shlex

        # The host comes from the URL (e.g. a submodule's git:// URL) and is
        # passed to the proxy command as an argument. Reject a host that looks
        # like a command-line option so the proxy program can't be tricked into
        # interpreting it as one, matching the SubprocessSSHVendor guard.
        if self._host.startswith("-"):
            raise StrangeHostname(hostname=self._host)

        argv = [*shlex.split(self._proxy_command), self._host, str(self._port)]
        p = subprocess.Popen(
            argv,
            bufsize=0,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        pw = SubprocessWrapper(p)
        proto = Protocol(
            pw.read,
            pw.write,
            pw.close,
            report_activity=self._report_activity,
        )
        if path.startswith(b"/~"):
            path = path[1:]
        if cmd == b"upload-pack":
            if protocol_version is None:
                self.protocol_version = DEFAULT_GIT_PROTOCOL_VERSION_FETCH
            else:
                self.protocol_version = protocol_version
        else:
            self.protocol_version = DEFAULT_GIT_PROTOCOL_VERSION_SEND

        if cmd == b"upload-pack" and self.protocol_version == 2:
            version_str = b"\0\0version=%d\0" % self.protocol_version
        else:
            version_str = b""
        proto.send_cmd(
            b"git-" + cmd, path, b"host=" + self._host.encode("ascii") + version_str
        )
        return proto, pw.can_read, p.stderr


class SubprocessWrapper:
    """A socket-like object that talks to a subprocess via pipes."""

    def __init__(self, proc: subprocess.Popen[bytes]) -> None:
        """Initialize a SubprocessWrapper.

        Args:
          proc: Subprocess.Popen instance to wrap
        """
        self.proc = proc
        assert proc.stdout is not None
        assert proc.stdin is not None
        self.read = BufferedReader(proc.stdout).read  # type: ignore[type-var]
        self.write = proc.stdin.write

    @property
    def stderr(self) -> IO[bytes] | None:
        """Return the stderr stream of the subprocess."""
        return self.proc.stderr

    def can_read(self) -> bool:
        """Check if there is data available to read.

        Returns: True if data is available, False otherwise
        """
        if sys.platform == "win32":
            from msvcrt import get_osfhandle

            assert self.proc.stdout is not None
            handle = get_osfhandle(self.proc.stdout.fileno())
            return _win32_peek_avail(handle) != 0
        else:
            assert self.proc.stdout is not None
            return _fileno_can_read(self.proc.stdout.fileno())

    def close(self, timeout: int | None = 60) -> None:
        """Close the subprocess and wait for it to terminate.

        Args:
          timeout: Maximum time to wait for subprocess to terminate (seconds)

        Raises:
          GitProtocolError: If subprocess doesn't terminate within timeout
        """
        if self.proc.stdin:
            self.proc.stdin.close()
        if self.proc.stdout:
            self.proc.stdout.close()
        if self.proc.stderr:
            self.proc.stderr.close()
        try:
            self.proc.wait(timeout=timeout)
        except subprocess.TimeoutExpired as e:
            self.proc.kill()
            self.proc.wait()
            raise GitProtocolError(
                f"Git subprocess did not terminate within {timeout} seconds; killed it."
            ) from e


def find_git_command() -> list[str]:
    """Find command to run for system Git (usually C Git)."""
    if sys.platform == "win32":  # support .exe, .bat and .cmd
        try:  # to avoid overhead
            import pywintypes
            import win32api
        except ImportError:  # run through cmd.exe with some overhead
            return ["cmd", "/c", "git"]
        else:
            try:
                _status, git = win32api.FindExecutable("git")
                return [git]
            except pywintypes.error:
                return ["cmd", "/c", "git"]
    else:
        return ["git"]


class SubprocessGitClient(TraditionalGitClient):
    """Git client that talks to a server using a subprocess."""

    @classmethod
    def from_parsedurl(
        cls,
        parsedurl: ParseResult,
        thin_packs: bool = True,
        report_activity: Callable[[int, str], None] | None = None,
        quiet: bool = False,
        include_tags: bool = False,
        dumb: bool = False,
        username: str | None = None,
        password: str | None = None,
        config: Config | None = None,
    ) -> "SubprocessGitClient":
        """Create an instance of SubprocessGitClient from a parsed URL.

        Args:
          parsedurl: Result of urlparse()
          thin_packs: Whether or not thin packs should be retrieved
          report_activity: Optional callback for reporting transport activity
          quiet: Whether to suppress progress output
          include_tags: Whether to include tags
          dumb: Whether to use dumb protocol (not used for SubprocessGitClient)
          username: Username for authentication (not used for SubprocessGitClient)
          password: Password for authentication (not used for SubprocessGitClient)
          config: Configuration object (not used for SubprocessGitClient)

        Returns:
          A SubprocessGitClient instance
        """
        return cls(
            thin_packs=thin_packs,
            report_activity=report_activity,
            quiet=quiet,
            include_tags=include_tags,
        )

    git_command: list[str] | None = None

    def _connect(
        self,
        cmd: bytes,
        path: bytes | str,
        protocol_version: int | None = None,
    ) -> tuple[Protocol, Callable[[], bool], IO[bytes] | None]:
        if not isinstance(cmd, bytes):
            raise TypeError(cmd)
        if isinstance(path, bytes):
            path = path.decode(self._remote_path_encoding)
        if self.git_command is None:
            git_command = find_git_command()
        else:
            git_command = self.git_command
        argv = [*git_command, cmd.decode("ascii"), path]
        p = subprocess.Popen(
            argv,
            bufsize=0,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        pw = SubprocessWrapper(p)
        return (
            Protocol(
                pw.read,
                pw.write,
                pw.close,
                report_activity=self._report_activity,
            ),
            pw.can_read,
            p.stderr,
        )


class LocalGitClient(GitClient):
    """Git Client that just uses a local on-disk repository."""

    def __init__(
        self,
        thin_packs: bool = True,
        report_activity: Callable[[int, str], None] | None = None,
        config: Config | None = None,
        quiet: bool = False,
        include_tags: bool = False,
    ) -> None:
        """Create a new LocalGitClient instance.

        Args:
          thin_packs: Whether or not thin packs should be retrieved
          report_activity: Optional callback for reporting transport
            activity.
          config: Optional configuration object
          quiet: Whether to suppress progress output
          include_tags: Whether to include tags
        """
        self._report_activity = report_activity
        self._quiet = quiet
        self._include_tags = include_tags
        # Ignore the thin_packs argument

    def get_url(self, path: str) -> str:
        """Get the URL for a local file path.

        Args:
          path: Local file path

        Returns:
          file:// URL for the path
        """
        return urlunsplit(("file", "", path, "", ""))

    @classmethod
    def from_parsedurl(
        cls,
        parsedurl: ParseResult,
        thin_packs: bool = True,
        report_activity: Callable[[int, str], None] | None = None,
        quiet: bool = False,
        include_tags: bool = False,
        dumb: bool = False,
        username: str | None = None,
        password: str | None = None,
        config: Config | None = None,
    ) -> "LocalGitClient":
        """Create an instance of LocalGitClient from a parsed URL.

        Args:
          parsedurl: Result of urlparse()
          thin_packs: Whether or not thin packs should be retrieved
          report_activity: Optional callback for reporting transport activity
          quiet: Whether to suppress progress output
          include_tags: Whether to include tags
          dumb: Whether to use dumb protocol (not used for LocalGitClient)
          username: Username for authentication (not used for LocalGitClient)
          password: Password for authentication (not used for LocalGitClient)
          config: Optional configuration object

        Returns:
          A LocalGitClient instance
        """
        return cls(
            thin_packs=thin_packs,
            report_activity=report_activity,
            quiet=quiet,
            include_tags=include_tags,
            config=config,
        )

    @classmethod
    def _open_repo(cls, path: str | bytes) -> "closing[Repo]":
        """Open a local repository.

        Args:
          path: Repository path (as bytes or str)

        Returns:
          Repo instance wrapped in a closing context manager
        """
        if not isinstance(path, str):
            path = os.fsdecode(path)
        return closing(Repo(path))

    def send_pack(
        self,
        path: str | bytes,
        update_refs: Callable[[dict[Ref, ObjectID]], dict[Ref, ObjectID]],
        generate_pack_data: "GeneratePackDataFunc",
        progress: Callable[[bytes], None] | None = None,
        push_options: Sequence[bytes] | None = None,
        atomic: bool = False,
    ) -> SendPackResult:
        """Upload a pack to a local on-disk repository.

        Args:
          path: Repository path (as bytestring)
          update_refs: Function to determine changes to remote refs.
            Receive dict with existing remote refs, returns dict with
            changed refs (name -> sha, where sha=ZERO_SHA for deletions)
            with number of items and pack data to upload.
          generate_pack_data: Function that generates pack data given
            have and want object sets
          progress: Optional progress function
          push_options: Optional list of push options (not used for local repos)
          atomic: If True, use atomic ref updates (all succeed or all fail)

        Returns:
          SendPackResult

        Raises:
          SendPackError: if server rejects the pack data

        """
        _progress: Callable[[bytes], None] = (
            progress if progress is not None else lambda _x: None
        )

        with self._open_repo(path) as target:
            old_refs = target.get_refs()
            new_refs = update_refs(dict(old_refs))

            have = [sha1 for sha1 in old_refs.values() if sha1 != ZERO_SHA]
            want = []
            for refname, new_sha1 in new_refs.items():
                if (
                    new_sha1 not in have
                    and new_sha1 not in want
                    and new_sha1 != ZERO_SHA
                ):
                    want.append(new_sha1)

            if not want and set(new_refs.items()).issubset(set(old_refs.items())):
                return SendPackResult(_to_optional_dict(new_refs), ref_status={})

            target.object_store.add_pack_data(
                *generate_pack_data(
                    set(have), set(want), ofs_delta=True, progress=progress
                )
            )

            ref_status: dict[bytes, str | None] = {}

            if atomic:
                # Validate all ref updates first before applying any
                for refname, new_sha1 in new_refs.items():
                    old_sha1 = old_refs.get(refname, ZERO_SHA)
                    if new_sha1 != ZERO_SHA:
                        current = target.refs.get_peeled(refname)
                        if current is not None and current != old_sha1:
                            ref_status[refname] = (
                                f"unable to set {refname!r} to {new_sha1!r}"
                            )
                    else:
                        current = target.refs.get_peeled(refname)
                        if current is not None and current != old_sha1:
                            ref_status[refname] = "unable to remove"
                if ref_status:
                    # Atomic push: if any ref would fail, fail them all
                    for refname in new_refs:
                        if refname not in ref_status:
                            ref_status[refname] = "atomic push failed"
                    return SendPackResult(
                        _to_optional_dict(new_refs), ref_status=ref_status
                    )

            for refname, new_sha1 in new_refs.items():
                old_sha1 = old_refs.get(refname, ZERO_SHA)
                if new_sha1 != ZERO_SHA:
                    if not target.refs.set_if_equals(refname, old_sha1, new_sha1):
                        msg = f"unable to set {refname!r} to {new_sha1!r}"
                        _progress(msg.encode())
                        ref_status[refname] = msg
                else:
                    if not target.refs.remove_if_equals(refname, old_sha1):
                        _progress(f"unable to remove {refname!r}".encode())
                        ref_status[refname] = "unable to remove"

        return SendPackResult(_to_optional_dict(new_refs), ref_status=ref_status)

    def fetch(
        self,
        path: bytes | str,
        target: BaseRepo,
        determine_wants: "DetermineWantsFunc | None" = None,
        progress: Callable[[bytes], None] | None = None,
        depth: int | None = None,
        ref_prefix: Sequence[bytes] | None = None,
        filter_spec: bytes | None = None,
        protocol_version: int | None = None,
        shallow_since: str | None = None,
        shallow_exclude: list[str] | None = None,
    ) -> FetchPackResult:
        """Fetch into a target repository.

        Args:
          path: Path to fetch from (as bytestring)
          target: Target repository to fetch into
          determine_wants: Optional function determine what refs
            to fetch. Receives dictionary of name->sha, should return
            list of shas to fetch. Defaults to all shas.
          progress: Optional progress function
          depth: Shallow fetch depth
          ref_prefix: List of prefixes of desired references, as a list of
            bytestrings. Filtering is done by the server if supported, and
            client side otherwise.
          filter_spec: A git-rev-list-style object filter spec, as bytestring.
            Only used if the server supports the Git protocol-v2 'filter'
            feature, and ignored otherwise.
          protocol_version: Optional Git protocol version
          shallow_since: Deepen the history to include commits after this date
          shallow_exclude: Deepen the history to exclude commits reachable from these refs

        Returns:
          FetchPackResult object

        """
        with self._open_repo(path) as r:
            refs = r.fetch(
                target,
                determine_wants=determine_wants,
                progress=progress,
                depth=depth,
            )
            return FetchPackResult(
                _to_optional_dict(refs),
                r.refs.get_symrefs(),
                agent_string(),
                object_format=r.object_format.name,
            )

    def fetch_pack(
        self,
        path: str | bytes,
        determine_wants: "DetermineWantsFunc",
        graph_walker: GraphWalker,
        pack_data: Callable[[bytes], int],
        progress: Callable[[bytes], None] | None = None,
        depth: int | None = None,
        ref_prefix: Sequence[bytes] | None = None,
        filter_spec: bytes | None = None,
        protocol_version: int | None = None,
        shallow_since: str | None = None,
        shallow_exclude: list[str] | None = None,
    ) -> FetchPackResult:
        """Retrieve a pack from a local on-disk repository.

        Args:
          path: Remote path to fetch from
          determine_wants: Function determine what refs
            to fetch. Receives dictionary of name->sha, should return
            list of shas to fetch.
          graph_walker: Object with next() and ack().
          pack_data: Callback called for each bit of data in the pack
          progress: Callback for progress reports (strings)
          depth: Shallow fetch depth
          ref_prefix: List of prefixes of desired references, as a list of
            bytestrings. Filtering is done by the server if supported, and
            client side otherwise.
          filter_spec: A git-rev-list-style object filter spec, as bytestring.
            Only used if the server supports the Git protocol-v2 'filter'
            feature, and ignored otherwise.
          protocol_version: Optional Git protocol version
          shallow_since: Deepen the history to include commits after this date
          shallow_exclude: Deepen the history to exclude commits reachable from these refs

        Returns:
          FetchPackResult object

        """
        with self._open_repo(path) as r:
            missing_objects = r.find_missing_objects(
                determine_wants, graph_walker, progress=progress, depth=depth
            )
            if missing_objects is None:
                other_haves = set()
                object_ids = []
            else:
                other_haves = missing_objects.get_remote_has()
                object_ids = list(missing_objects)
            symrefs = r.refs.get_symrefs()
            agent = agent_string()

            # Did the process short-circuit (e.g. in a stateless RPC call)?
            # Note that the client still expects a 0-object pack in most cases.
            if object_ids is None:
                return FetchPackResult(
                    {}, symrefs, agent, object_format=r.object_format.name
                )
            write_pack_from_container(
                pack_data,  # type: ignore[arg-type]
                r.object_store,
                object_ids,
                other_haves=other_haves,
                object_format=r.object_format,
            )
            # Convert refs to Optional type for FetchPackResult
            return FetchPackResult(
                _to_optional_dict(r.get_refs()),
                symrefs,
                agent,
                object_format=r.object_format.name,
            )

    def get_refs(
        self,
        path: str | bytes,
        protocol_version: int | None = None,
        ref_prefix: Sequence[bytes] | None = None,
    ) -> LsRemoteResult:
        """Retrieve the current refs from a local on-disk repository."""
        with self._open_repo(path) as target:
            refs_dict = target.get_refs()
            refs = _to_optional_dict(refs_dict)
            # Extract symrefs from the local repository
            from dulwich.refs import Ref

            symrefs: dict[Ref, Ref] = {}
            for ref in refs:
                try:
                    # Check if this ref is symbolic by reading it directly
                    ref_value = target.refs.read_ref(ref)
                    if ref_value and ref_value.startswith(SYMREF):
                        # Extract the target from the symref
                        symrefs[ref] = Ref(ref_value[len(SYMREF) :])
                except (KeyError, ValueError):
                    # Not a symbolic ref or error reading it
                    pass
            return LsRemoteResult(
                refs, symrefs, object_format=target.object_format.name
            )

    def clone(
        self,
        path: str,
        target_path: str,
        mkdir: bool = True,
        bare: bool = False,
        origin: str | None = "origin",
        checkout: bool | None = None,
        branch: str | None = None,
        progress: Callable[[bytes], None] | None = None,
        depth: int | None = None,
        ref_prefix: Sequence[bytes] | None = None,
        filter_spec: bytes | None = None,
        protocol_version: int | None = None,
        bundle_uri: str | None = None,
        origin_url: str | bytes | None = None,
    ) -> Repo:
        """Clone a local repository.

        For local clones, we can detect the object format before creating
        the target repository.

        Note: bundle_uri is accepted for API compatibility but ignored for
        local clones since there's no benefit to using bundles for local operations.
        """
        del bundle_uri  # unused for local clones
        # Detect the object format from the source repository
        with self._open_repo(path) as source_repo:
            object_format_name = source_repo.object_format.name

        if mkdir:
            os.mkdir(target_path)

        target: Repo | None = None
        try:
            # Create repository with the correct object format from the start
            if not bare:
                target = Repo.init(target_path, object_format=object_format_name)
                if checkout is None:
                    checkout = True
            else:
                if checkout:
                    raise ValueError("checkout and bare are incompatible")
                target = Repo.init_bare(target_path, object_format=object_format_name)

            if origin_url is not None:
                encoded_path = (
                    origin_url.encode("utf-8")
                    if isinstance(origin_url, str)
                    else origin_url
                )
            else:
                encoded_path = path.encode("utf-8")

            assert target is not None
            if origin is not None:
                target_config = target.get_config()
                target_config.set(
                    (b"remote", origin.encode("utf-8")), b"url", encoded_path
                )
                target_config.set(
                    (b"remote", origin.encode("utf-8")),
                    b"fetch",
                    b"+refs/heads/*:refs/remotes/" + origin.encode("utf-8") + b"/*",
                )
                target_config.write_to_path()

            ref_message = b"clone: from " + encoded_path
            result = self.fetch(
                path.encode("utf-8"),
                target,
                progress=progress,
                depth=depth,
                ref_prefix=ref_prefix,
                filter_spec=filter_spec,
                protocol_version=protocol_version,
            )

            if origin is not None:
                _import_remote_refs(
                    target.refs, origin, result.refs, message=ref_message
                )

            origin_head = result.symrefs.get(HEADREF)
            origin_sha = result.refs.get(HEADREF)
            if origin is None or (origin_sha and not origin_head):
                # set detached HEAD
                if origin_sha is not None:
                    target.refs[HEADREF] = origin_sha
                    head = origin_sha
                else:
                    head = None
            else:
                _set_origin_head(target.refs, origin.encode("utf-8"), origin_head)
                head_ref = _set_default_branch(
                    target.refs,
                    origin.encode("utf-8"),
                    origin_head,
                    branch.encode("utf-8") if branch is not None else None,
                    ref_message,
                )

                # Update target head
                if head_ref:
                    head = _set_head(target.refs, head_ref, ref_message)
                    if not bare:
                        _set_branch_tracking(
                            target.get_config(), head_ref, origin.encode("utf-8")
                        )
                else:
                    head = None

        except BaseException:
            if target is not None:
                target.close()
            if mkdir:
                import shutil

                shutil.rmtree(target_path)
            raise

        # Checkout runs after the clone is complete, so a checkout failure
        # leaves the fetched repository in place rather than deleting it.
        if checkout and head is not None:
            try:
                target.get_worktree().reset_index(config=target.get_config_stack())
            except BaseException:
                # Release file handles on the kept repository so callers can
                # still remove or reopen it (notably on Windows).
                target.close()
                raise
        return target


class BundleClient(GitClient):
    """Git Client that reads from a bundle file."""

    def __init__(
        self,
        thin_packs: bool = True,
        report_activity: Callable[[int, str], None] | None = None,
        config: Config | None = None,
        quiet: bool = False,
        include_tags: bool = False,
    ) -> None:
        """Create a new BundleClient instance.

        Args:
          thin_packs: Whether or not thin packs should be retrieved
          report_activity: Optional callback for reporting transport
            activity.
          config: Optional configuration object
          quiet: Whether to suppress progress output
          include_tags: Whether to include tags
        """
        self._report_activity = report_activity
        self._quiet = quiet
        self._include_tags = include_tags

    def get_url(self, path: str) -> str:
        """Get the URL for a bundle file path.

        Args:
          path: Bundle file path

        Returns:
          The path unchanged (bundle files use local paths)
        """
        return path

    @classmethod
    def from_parsedurl(
        cls,
        parsedurl: ParseResult,
        thin_packs: bool = True,
        report_activity: Callable[[int, str], None] | None = None,
        quiet: bool = False,
        include_tags: bool = False,
        dumb: bool = False,
        username: str | None = None,
        password: str | None = None,
        config: Config | None = None,
    ) -> "BundleClient":
        """Create an instance of BundleClient from a parsed URL.

        Args:
          parsedurl: Result of urlparse()
          thin_packs: Whether or not thin packs should be retrieved
          report_activity: Optional callback for reporting transport activity
          quiet: Whether to suppress progress output
          include_tags: Whether to include tags
          dumb: Whether to use dumb protocol (not used for BundleClient)
          username: Username for authentication (not used for BundleClient)
          password: Password for authentication (not used for BundleClient)
          config: Configuration object (not used for BundleClient)

        Returns:
          A BundleClient instance
        """
        return cls(
            thin_packs=thin_packs,
            report_activity=report_activity,
            quiet=quiet,
            include_tags=include_tags,
        )

    @classmethod
    def _is_bundle_file(cls, path: str) -> bool:
        """Check if a file is a git bundle by reading the first line."""
        try:
            with open(path, "rb") as f:
                first_line = f.readline()
                return first_line in (b"# v2 git bundle\n", b"# v3 git bundle\n")
        except OSError:
            return False

    @classmethod
    def _open_bundle(cls, path: str | bytes) -> "Bundle":
        """Open and parse a bundle file.

        Args:
          path: Path to the bundle file (bytes or str)

        Returns:
          Bundle object with parsed metadata

        Raises:
          AssertionError: If bundle format is unsupported
        """
        if not isinstance(path, str):
            path = os.fsdecode(path)
        # Read bundle metadata without PackData to avoid file handle issues
        with open(path, "rb") as f:
            from dulwich.bundle import Bundle

            version = None
            firstline = f.readline()
            if firstline == b"# v2 git bundle\n":
                version = 2
            elif firstline == b"# v3 git bundle\n":
                version = 3
            else:
                raise AssertionError(f"unsupported bundle format header: {firstline!r}")

            capabilities: dict[str, str | None] = {}
            prerequisites: list[tuple[ObjectID, bytes]] = []
            references: dict[Ref, ObjectID] = {}
            line = f.readline()

            if version >= 3:
                while line.startswith(b"@"):
                    line = line[1:].rstrip(b"\n")
                    try:
                        key, value_bytes = line.split(b"=", 1)
                        value = value_bytes.decode("utf-8")
                    except ValueError:
                        key = line
                        value = None
                    capabilities[key.decode("utf-8")] = value
                    line = f.readline()

            while line.startswith(b"-"):
                (obj_id, comment) = line[1:].rstrip(b"\n").split(b" ", 1)
                prerequisites.append((ObjectID(obj_id), comment))
                line = f.readline()

            while line != b"\n":
                (obj_id, ref) = line.rstrip(b"\n").split(b" ", 1)
                references[Ref(ref)] = ObjectID(obj_id)
                line = f.readline()

            # Don't read PackData here, we'll do it later
            bundle = Bundle()
            bundle.version = version
            bundle.capabilities = capabilities
            bundle.prerequisites = prerequisites
            bundle.references = references
            bundle.pack_data = None  # Will be read on demand

            return bundle

    @staticmethod
    def _skip_to_pack_data(f: IO[bytes], version: int) -> None:
        """Skip to the pack data section in a bundle file.

        Args:
          f: File object positioned at the beginning of the bundle
          version: Bundle format version (2 or 3)

        Raises:
          AssertionError: If bundle header is invalid
        """
        # Skip header
        header = f.readline()
        if header not in (b"# v2 git bundle\n", b"# v3 git bundle\n"):
            raise AssertionError(f"Invalid bundle header: {header!r}")

        line = f.readline()

        # Skip capabilities (v3 only)
        if version >= 3:
            while line.startswith(b"@"):
                line = f.readline()

        # Skip prerequisites
        while line.startswith(b"-"):
            line = f.readline()

        # Skip references
        while line != b"\n":
            line = f.readline()

        # Now at pack data

    def send_pack(
        self,
        path: str | bytes,
        update_refs: Callable[[dict[Ref, ObjectID]], dict[Ref, ObjectID]],
        generate_pack_data: "GeneratePackDataFunc",
        progress: Callable[[bytes], None] | None = None,
        push_options: Sequence[bytes] | None = None,
        atomic: bool = False,
    ) -> SendPackResult:
        """Upload is not supported for bundle files."""
        raise NotImplementedError("Bundle files are read-only")

    def fetch(
        self,
        path: bytes | str,
        target: BaseRepo,
        determine_wants: "DetermineWantsFunc | None" = None,
        progress: Callable[[bytes], None] | None = None,
        depth: int | None = None,
        ref_prefix: Sequence[bytes] | None = None,
        filter_spec: bytes | None = None,
        protocol_version: int | None = None,
        shallow_since: str | None = None,
        shallow_exclude: list[str] | None = None,
    ) -> FetchPackResult:
        """Fetch into a target repository from a bundle file."""
        bundle = self._open_bundle(path)

        # Get references from bundle
        refs = dict(bundle.references)

        # Determine what we want to fetch
        if determine_wants is None:
            _ = list(refs.values())
        else:
            _ = determine_wants(refs, None)

        # Add pack data to target repository
        # Need to reopen the file for pack data access
        with open(path, "rb") as pack_file:
            # Skip to pack data section
            assert bundle.version is not None
            BundleClient._skip_to_pack_data(pack_file, bundle.version)
            # Read pack data into memory to avoid file positioning issues
            pack_bytes = pack_file.read()

        # Create PackData from in-memory bytes
        from io import BytesIO

        pack_io = BytesIO(pack_bytes)
        pack_data = PackData.from_file(pack_io, object_format=DEFAULT_OBJECT_FORMAT)
        try:
            target.object_store.add_pack_data(len(pack_data), pack_data.iter_unpacked())
        finally:
            pack_data.close()

        # Apply ref filtering if specified
        if ref_prefix:
            filtered_refs = {}
            for ref_name, ref_value in refs.items():
                for prefix in ref_prefix:
                    if ref_name.startswith(prefix):
                        filtered_refs[ref_name] = ref_value
                        break
            refs = filtered_refs

        return FetchPackResult(_to_optional_dict(refs), {}, agent_string())

    def fetch_pack(
        self,
        path: str | bytes,
        determine_wants: "DetermineWantsFunc",
        graph_walker: GraphWalker,
        pack_data: Callable[[bytes], int],
        progress: Callable[[bytes], None] | None = None,
        depth: int | None = None,
        ref_prefix: Sequence[bytes] | None = None,
        filter_spec: bytes | None = None,
        protocol_version: int | None = None,
        shallow_since: str | None = None,
        shallow_exclude: list[str] | None = None,
    ) -> FetchPackResult:
        """Retrieve a pack from a bundle file."""
        bundle = self._open_bundle(path)

        # Get references from bundle
        refs = dict(bundle.references)

        # Determine what we want to fetch
        try:
            _ = determine_wants(refs, depth)
        except TypeError:
            # Old-style determine_wants that doesn't accept depth
            _ = determine_wants(refs)

        # Write pack data to the callback
        # Need to reopen the file for pack data access
        with open(path, "rb") as pack_file:
            # Skip to pack data section
            assert bundle.version is not None
            BundleClient._skip_to_pack_data(pack_file, bundle.version)
            # Read pack data and write it to the callback
            pack_bytes = pack_file.read()
            pack_data(pack_bytes)

        # Apply ref filtering if specified
        if ref_prefix:
            filtered_refs = {}
            for ref_name, ref_value in refs.items():
                for prefix in ref_prefix:
                    if ref_name.startswith(prefix):
                        filtered_refs[ref_name] = ref_value
                        break
            refs = filtered_refs

        return FetchPackResult(_to_optional_dict(refs), {}, agent_string())

    def get_refs(
        self,
        path: str | bytes,
        protocol_version: int | None = None,
        ref_prefix: Sequence[bytes] | None = None,
    ) -> LsRemoteResult:
        """Retrieve the current refs from a bundle file."""
        bundle = self._open_bundle(path)

        refs = dict(bundle.references)

        # Apply ref filtering if specified
        if ref_prefix:
            filtered_refs = {}
            for ref_name, ref_value in refs.items():
                for prefix in ref_prefix:
                    if ref_name.startswith(prefix):
                        filtered_refs[ref_name] = ref_value
                        break
            refs = filtered_refs

        # Bundle refs are always concrete (never None), but LsRemoteResult expects Optional
        return LsRemoteResult(_to_optional_dict(refs), {})


# What Git client to use for local access
default_local_git_client_cls = LocalGitClient


class SSHVendor:
    """A client side SSH implementation."""

    def run_command(
        self,
        host: str,
        command: bytes,
        username: str | None = None,
        port: int | None = None,
        password: str | None = None,
        key_filename: str | None = None,
        ssh_command: str | None = None,
        protocol_version: int | None = None,
    ) -> SubprocessWrapper:
        """Connect to an SSH server.

        Run a command remotely and return a file-like object for interaction
        with the remote command.

        Args:
          host: Host name
          command: Command to run (as argv array)
          username: Optional ame of user to log in as
          port: Optional SSH port to use
          password: Optional ssh password for login or private key
          key_filename: Optional path to private keyfile
          ssh_command: Optional SSH command
          protocol_version: Desired Git protocol version. By default the highest
            mutually supported protocol version will be used.
        """
        raise NotImplementedError(self.run_command)


class StrangeHostname(Exception):
    """Refusing to connect to strange SSH hostname."""

    def __init__(self, hostname: str) -> None:
        """Initialize StrangeHostname exception.

        Args:
            hostname: The strange hostname that was rejected
        """
        super().__init__(hostname)


class SubprocessSSHVendor(SSHVendor):
    """SSH vendor that shells out to the local 'ssh' command."""

    def run_command(
        self,
        host: str,
        command: bytes,
        username: str | None = None,
        port: int | None = None,
        password: str | None = None,
        key_filename: str | None = None,
        ssh_command: str | None = None,
        protocol_version: int | None = None,
    ) -> SubprocessWrapper:
        """Run a git command over SSH.

        Args:
            host: SSH host to connect to
            command: Git command to run
            username: Optional username
            port: Optional port number
            password: Optional password (not supported)
            key_filename: Optional SSH key file
            ssh_command: Optional custom SSH command
            protocol_version: Optional Git protocol version

        Returns:
            Tuple of (subprocess.Popen, Protocol, stderr_stream)
        """
        if password is not None:
            raise NotImplementedError(
                "Setting password not supported by SubprocessSSHVendor."
            )

        if ssh_command:
            import shlex

            args = [*shlex.split(ssh_command, posix=sys.platform != "win32"), "-x"]
        else:
            args = ["ssh", "-x"]

        if port:
            args.extend(["-p", str(port)])

        if key_filename:
            args.extend(["-i", str(key_filename)])

        if protocol_version is None:
            protocol_version = DEFAULT_GIT_PROTOCOL_VERSION_FETCH
        if protocol_version > 0:
            args.extend(["-o", f"SetEnv GIT_PROTOCOL=version={protocol_version}"])

        if username:
            host = f"{username}@{host}"
        if host.startswith("-"):
            raise StrangeHostname(hostname=host)
        args.extend(["--", host])

        proc = subprocess.Popen(
            [*args, command],
            bufsize=0,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        return SubprocessWrapper(proc)


class PLinkSSHVendor(SSHVendor):
    """SSH vendor that shells out to the local 'plink' command."""

    def run_command(
        self,
        host: str,
        command: bytes,
        username: str | None = None,
        port: int | None = None,
        password: str | None = None,
        key_filename: str | None = None,
        ssh_command: str | None = None,
        protocol_version: int | None = None,
    ) -> SubprocessWrapper:
        """Run a git command over SSH using PLink.

        Args:
            host: SSH host to connect to
            command: Git command to run
            username: Optional username
            port: Optional port number
            password: Optional password
            key_filename: Optional SSH key file
            ssh_command: Optional custom SSH command
            protocol_version: Optional Git protocol version

        Returns:
            Tuple of (subprocess.Popen, Protocol, stderr_stream)
        """
        if ssh_command:
            import shlex

            args = [*shlex.split(ssh_command, posix=sys.platform != "win32"), "-ssh"]
        elif sys.platform == "win32":
            args = ["plink.exe", "-ssh"]
        else:
            args = ["plink", "-ssh"]

        if password is not None:
            import warnings

            warnings.warn(
                "Invoking PLink with a password exposes the password in the "
                "process list."
            )
            args.extend(["-pw", str(password)])

        if port:
            args.extend(["-P", str(port)])

        if key_filename:
            args.extend(["-i", str(key_filename)])

        if username:
            host = f"{username}@{host}"
        if host.startswith("-"):
            raise StrangeHostname(hostname=host)
        args.append(host)

        # plink.exe does not provide a way to pass environment variables
        # via the command line. The best we can do is set an environment
        # variable and hope that plink will pass it to the server. If this
        # does not work then the server should behave as if we had requested
        # protocol version 0.
        env = copy.deepcopy(os.environ)
        if protocol_version is None:
            protocol_version = DEFAULT_GIT_PROTOCOL_VERSION_FETCH
        if protocol_version > 0:
            env["GIT_PROTOCOL"] = f"version={protocol_version}"

        proc = subprocess.Popen(
            [*args, command],
            bufsize=0,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            env=env,
        )
        return SubprocessWrapper(proc)


# Can be overridden by users
get_ssh_vendor: Callable[[], SSHVendor] = SubprocessSSHVendor


def _quote_remote_path(path: bytes) -> bytes:
    """Quote a remote path the way git's sq_quote() does.

    The path is always wrapped in single quotes, even when it contains no
    characters that are special to a shell. shlex.quote() leaves such paths
    bare, but some servers (notably Bitbucket Server) parse the command line
    themselves rather than handing it to a shell, and only accept git's
    canonical quoted form.
    """
    return b"'" + path.replace(b"'", b"'\\''") + b"'"


class SSHGitClient(TraditionalGitClient):
    """Git client that connects over SSH."""

    def __init__(
        self,
        host: str,
        port: int | None = None,
        username: str | None = None,
        vendor: SSHVendor | None = None,
        config: Config | None = None,
        password: str | None = None,
        key_filename: str | None = None,
        ssh_command: str | None = None,
        path_encoding: str = TraditionalGitClient.DEFAULT_ENCODING,
        thin_packs: bool = True,
        report_activity: Callable[[int, str], None] | None = None,
        quiet: bool = False,
        include_tags: bool = False,
    ) -> None:
        """Initialize SSHGitClient.

        Args:
            host: SSH hostname
            port: Optional SSH port
            username: Optional username
            vendor: Optional SSH vendor
            config: Optional configuration
            password: Optional password
            key_filename: Optional SSH key file
            ssh_command: Optional custom SSH command
            path_encoding: Encoding for paths (default: utf-8)
            thin_packs: Whether or not thin packs should be retrieved
            report_activity: Optional callback for reporting transport activity
            quiet: Whether to suppress output
            include_tags: Send annotated tags when sending the objects they point to
        """
        self.host = host
        self.port = port
        self.username = username
        self.password = password
        self.key_filename = key_filename
        # Priority: ssh_command parameter, then core.sshCommand config.
        # GIT_SSH_COMMAND / GIT_SSH env vars are read in porcelain
        # (see dulwich.porcelain._ssh_command_from_env) so the transport
        # library stays free of process-environment reads.
        if ssh_command:
            self.ssh_command = ssh_command
        elif config is not None:
            try:
                config_ssh_command = config.get((b"core",), b"sshCommand")
                self.ssh_command = (
                    config_ssh_command.decode() if config_ssh_command else "ssh"
                )
            except KeyError:
                self.ssh_command = "ssh"
        else:
            self.ssh_command = "ssh"

        super().__init__(
            path_encoding=path_encoding,
            thin_packs=thin_packs,
            report_activity=report_activity,
            quiet=quiet,
            include_tags=include_tags,
        )
        self.alternative_paths: dict[bytes, bytes] = {}
        if vendor is not None:
            self.ssh_vendor = vendor
        else:
            self.ssh_vendor = get_ssh_vendor()

    def get_url(self, path: str) -> str:
        """Get the SSH URL for a path."""
        netloc = self.host
        if self.port is not None:
            netloc += f":{self.port}"

        if self.username is not None:
            netloc = urlquote(self.username, "@/:") + "@" + netloc

        if not path.startswith("/"):
            # Paths in ssh:// URLs are absolute, but scp-style URLs take a
            # path relative to the home directory. Use git's /~/ form so the
            # URL still refers to the same repository.
            if not path.startswith("~"):
                path = "~/" + path
            path = "/" + path

        return urlunsplit(("ssh", netloc, path, "", ""))

    @classmethod
    def from_parsedurl(
        cls,
        parsedurl: ParseResult,
        thin_packs: bool = True,
        report_activity: Callable[[int, str], None] | None = None,
        quiet: bool = False,
        include_tags: bool = False,
        dumb: bool = False,
        username: str | None = None,
        password: str | None = None,
        config: Config | None = None,
        path_encoding: str = TraditionalGitClient.DEFAULT_ENCODING,
        vendor: SSHVendor | None = None,
        key_filename: str | None = None,
        ssh_command: str | None = None,
    ) -> "SSHGitClient":
        """Create an SSHGitClient from a parsed URL.

        Args:
          parsedurl: Result of urlparse()
          thin_packs: Whether or not thin packs should be retrieved
          report_activity: Optional callback for reporting transport activity
          quiet: Whether to suppress progress output
          include_tags: Whether to include tags
          dumb: Whether to use dumb protocol (not used for SSHGitClient)
          username: SSH username
          password: SSH password
          config: Configuration object
          path_encoding: Encoding for paths
          vendor: SSH implementation to use
          key_filename: Optional SSH key file
          ssh_command: Optional custom SSH command

        Returns:
          An SSHGitClient instance
        """
        if parsedurl.hostname is None:
            raise ValueError("SSH URL must have a hostname")
        return cls(
            host=parsedurl.hostname,
            port=parsedurl.port,
            username=username or parsedurl.username,
            thin_packs=thin_packs,
            report_activity=report_activity,
            quiet=quiet,
            include_tags=include_tags,
            path_encoding=path_encoding,
            vendor=vendor,
            config=config,
            password=password,
            key_filename=key_filename,
            ssh_command=ssh_command,
        )

    def _get_cmd_path(self, cmd: bytes) -> bytes:
        cmd = self.alternative_paths.get(cmd, b"git-" + cmd)
        assert isinstance(cmd, bytes)
        return cmd

    def _connect(
        self,
        cmd: bytes,
        path: str | bytes,
        protocol_version: int | None = None,
    ) -> tuple[Protocol, Callable[[], bool], IO[bytes] | None]:
        if not isinstance(cmd, bytes):
            raise TypeError(cmd)
        if isinstance(path, bytes):
            path = path.decode(self._remote_path_encoding)
        if path.startswith("/~"):
            path = path[1:]
        # The git command is run by the remote login shell, so the path has
        # to be quoted to stop an embedded single quote from closing the
        # quoting and having the remainder interpreted as shell.
        argv = (
            self._get_cmd_path(cmd)
            + b" "
            + _quote_remote_path(path.encode(self._remote_path_encoding))
        )
        kwargs = {}
        if self.password is not None:
            kwargs["password"] = self.password
        if self.key_filename is not None:
            kwargs["key_filename"] = self.key_filename
        # GIT_SSH_COMMAND takes precedence over GIT_SSH
        if self.ssh_command is not None:
            kwargs["ssh_command"] = self.ssh_command
        con = self.ssh_vendor.run_command(
            self.host,
            argv,
            port=self.port,
            username=self.username,
            protocol_version=protocol_version,
            **kwargs,
        )
        return (
            Protocol(
                con.read,
                con.write,
                con.close,
                report_activity=self._report_activity,
            ),
            con.can_read,
            getattr(con, "stderr", None),
        )


def default_user_agent_string() -> str:
    """Return the default user agent string for Dulwich."""
    # Start user agent with "git/", because GitHub requires this. :-( See
    # https://github.com/jelmer/dulwich/issues/562 for details.
    return "git/dulwich/{}".format(".".join([str(x) for x in dulwich.__version__]))


_UNRESERVED_OCTETS = frozenset(
    b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-._~"
)
_DEFAULT_HTTP_PORTS = {"http": 80, "https": 443}
_BAD_PCT_RE = re.compile(r"%(?![0-9A-Fa-f]{2})|%00")
_PCT_HEX_RE = re.compile(r"%([0-9A-Fa-f]{2})")


def _normalize_url_path(path: str) -> str | None:
    """Normalize a URL path like C Git's ``url_normalize`` (RFC 3986)."""
    if _BAD_PCT_RE.search(path):
        return None
    decoded = _PCT_HEX_RE.sub(
        lambda m: chr(b) if (b := int(m[1], 16)) in _UNRESERVED_OCTETS else f"%{b:02X}",
        path or "/",
    )
    segments: list[str] = []
    for seg in decoded.split("/"):
        if seg in ("", "."):
            continue
        if seg == "..":
            if not segments:
                return None
            segments.pop()
        else:
            segments.append(seg)
    return "/" + "/".join(segments)


def _normalize_http_url(parsed: ParseResult) -> ParseResult | None:
    """Normalize scheme, default port, and dot-segments for ``http.<url>`` matching."""
    try:
        port = parsed.port
    except ValueError:
        return None
    if port == 0:
        return None
    norm_path = _normalize_url_path(parsed.path)
    if norm_path is None:
        return None
    scheme = parsed.scheme.lower()
    host = parsed.hostname
    if host is not None:
        netloc = f"[{host}]" if ":" in host else host
        if port is not None and port != _DEFAULT_HTTP_PORTS.get(scheme):
            netloc = f"{netloc}:{port}"
        if parsed.username is not None:
            userinfo = parsed.netloc.rpartition("@")[0]
            netloc = f"{userinfo}@{netloc}"
    else:
        netloc = parsed.netloc
    return parsed._replace(scheme=scheme, netloc=netloc, path=norm_path)


def _match_http_url(url: str, config_url: str) -> bool:
    """Return whether ``url`` matches an ``http.<url>`` config pattern."""
    norm_url = _normalize_http_url(urlparse(url))
    if norm_url is None:
        return False
    parsed_config_url = urlparse(config_url)
    if parsed_config_url.scheme and parsed_config_url.netloc:
        norm_config = _normalize_http_url(parsed_config_url)
        if norm_config is None or not match_urls(norm_url, norm_config):
            return False
        if any(sep in norm_url.path for sep in ("%2F", "%5C", "\\")):
            alt_path = _normalize_url_path(re.sub(r"%2F|%5C|\\", "/", norm_url.path))
            if alt_path is None or not match_urls(
                norm_url._replace(path=alt_path), norm_config
            ):
                return False
        return True
    return match_partial_url(norm_url, config_url)


def _urlmatch_http_sections(
    config: Config, url: str | None
) -> Iterator[tuple[bytes, ...]]:
    """Yield http config sections matching the given URL, ordered by specificity.

    Yields sections from least specific to most specific, so callers can
    apply settings in order with more specific settings overriding less specific ones.

    Args:
      config: Git configuration object
      url: URL to match against config sections (if None, only yields global http section)

    Yields:
      Config section tuples that match the URL, ordered by specificity
    """
    encoding = getattr(config, "encoding", None) or sys.getdefaultencoding()

    # Collect all matching sections with their specificity
    # (specificity is based on URL path length - longer = more specific)
    matching_sections: list[tuple[int, tuple[bytes, ...]]] = []

    for config_section in config.sections():
        if config_section[0] != b"http":
            continue

        if len(config_section) < 2:
            # Global http section (least specific)
            matching_sections.append((0, config_section))
        elif url is not None:
            # URL-specific http section - only match if we have a URL
            config_url = config_section[1].decode(encoding)
            if _match_http_url(url, config_url):
                norm_cfg = _normalize_http_url(urlparse(config_url))
                cfg_path = (
                    norm_cfg.path if norm_cfg is not None else urlparse(config_url).path
                )
                specificity = len(cfg_path.rstrip("/"))
                matching_sections.append((specificity, config_section))

    # Sort by specificity (least specific first)
    matching_sections.sort(key=lambda x: x[0])

    for _, section in matching_sections:
        yield section


class AuthCallbackPoolManager:
    """Pool manager wrapper that handles authentication callbacks."""

    def __init__(
        self,
        pool_manager: "urllib3.PoolManager | urllib3.ProxyManager",
        auth_callback: Callable[[str, str, int], dict[str, str] | None] | None = None,
        proxy_auth_callback: Callable[[str, str, int], dict[str, str] | None]
        | None = None,
    ) -> None:
        """Initialize AuthCallbackPoolManager.

        Args:
          pool_manager: Pool manager to wrap
          auth_callback: Called with (url, www_authenticate, attempt) on a
            401 response; returns credentials or None
          proxy_auth_callback: Like auth_callback, for 407 responses
        """
        self._pool_manager = pool_manager
        self._auth_callback = auth_callback
        self._proxy_auth_callback = proxy_auth_callback
        self._auth_attempts: dict[str, int] = {}

    def __getattr__(self, name: str):  # type: ignore[no-untyped-def]
        """Delegate all other attributes to the wrapped pool manager."""
        return getattr(self._pool_manager, name)

    def request(self, method: str, url: str, *args, **kwargs):  # type: ignore[no-untyped-def]
        """Make HTTP request with authentication callback support."""
        max_attempts = 3
        attempts = self._auth_attempts.get(url, 0)

        response = None  # Will be set in the loop
        while attempts < max_attempts:
            response = self._pool_manager.request(method, url, *args, **kwargs)

            if response.status == 401 and self._auth_callback:
                # HTTP authentication required
                www_authenticate = response.headers.get("WWW-Authenticate", "")
                attempts += 1
                self._auth_attempts[url] = attempts

                # Call the authentication callback
                credentials = self._auth_callback(url, www_authenticate, attempts)
                if credentials:
                    # Update request with new credentials
                    import urllib3.util

                    auth_header = urllib3.util.make_headers(
                        basic_auth=f"{credentials['username']}:{credentials.get('password', '')}"
                    )
                    if "headers" in kwargs:
                        kwargs["headers"].update(auth_header)
                    else:
                        kwargs["headers"] = auth_header
                    # Retry the request
                    continue

            elif response.status == 407 and self._proxy_auth_callback:
                # Proxy authentication required
                proxy_authenticate = response.headers.get("Proxy-Authenticate", "")
                attempts += 1
                self._auth_attempts[url] = attempts

                # Call the proxy authentication callback
                credentials = self._proxy_auth_callback(
                    url, proxy_authenticate, attempts
                )
                if credentials:
                    # Update request with new proxy credentials
                    import urllib3.util

                    proxy_auth_header = urllib3.util.make_headers(
                        proxy_basic_auth=f"{credentials['username']}:{credentials.get('password', '')}"
                    )
                    if "headers" in kwargs:
                        kwargs["headers"].update(proxy_auth_header)
                    else:
                        kwargs["headers"] = proxy_auth_header
                    # Retry the request
                    continue

            # Clear attempts on success or non-auth failure
            if url in self._auth_attempts:
                del self._auth_attempts[url]
            return response

        # Max attempts reached
        return response


# Default for http.postBuffer: request bodies up to this size are buffered and
# sent with a Content-Length header; larger bodies are streamed with
# Transfer-Encoding: chunked. Matches C git's GIT_HTTP_POST_BUFFER_DEFAULT.
DEFAULT_POST_BUFFER_SIZE = 1024 * 1024


def _buffer_or_stream(data: Iterator[bytes], limit: int) -> bytes | Iterator[bytes]:
    """Buffer up to ``limit`` bytes from ``data``.

    If the iterator is exhausted within the limit, the full body is returned as
    a single ``bytes`` object so it can be sent with a Content-Length header.
    Otherwise an iterator is returned that re-yields the buffered prefix
    followed by the remaining chunks, for chunked streaming.
    """
    buffered: list[bytes] = []
    size = 0
    for chunk in data:
        buffered.append(chunk)
        size += len(chunk)
        if size > limit:
            break
    else:
        return b"".join(buffered)

    def stream() -> Iterator[bytes]:
        yield from buffered
        yield from data

    return stream()


def _get_extra_headers(
    config: Config,
    url: str | None,
    *,
    warn: bool = False,
) -> tuple[dict[str, str], dict[str, str]]:
    """Collect matching ``http.extraHeader`` values and their URL scopes."""
    encoding = getattr(config, "encoding", None) or sys.getdefaultencoding()
    headers: dict[str, str] = {}
    scoped_urls: dict[str, str] = {}
    for section in _urlmatch_http_sections(config, url):
        try:
            extra_headers = config.get_multivar(section, b"extraHeader")
        except KeyError:
            continue

        scope = section[1].decode(encoding) if len(section) > 1 else None
        for extra_header in extra_headers:
            if not extra_header:
                if warn:
                    logger.warning("Ignoring empty http.extraHeader value")
                continue
            if b": " not in extra_header:
                if warn:
                    logger.warning(
                        "Ignoring invalid http.extraHeader value %r (missing ': ' separator)",
                        extra_header,
                    )
                continue
            header_name, header_value = extra_header.split(b": ", 1)
            try:
                decoded_name = header_name.decode("utf-8")
                decoded_value = header_value.decode("utf-8")
            except UnicodeDecodeError as e:
                if warn:
                    logger.warning(
                        "Ignoring http.extraHeader with invalid UTF-8: %s", e
                    )
                continue
            for existing in list(headers):
                if (
                    existing.lower() == decoded_name.lower()
                    and existing != decoded_name
                ):
                    del headers[existing]
            headers[decoded_name] = decoded_value
            if scope is not None:
                scoped_urls[decoded_name.lower()] = scope
            else:
                scoped_urls.pop(decoded_name.lower(), None)
    return headers, scoped_urls


def default_urllib3_manager(
    config: Config | None,
    pool_manager_cls: type | None = None,
    proxy_manager_cls: type | None = None,
    base_url: str | None = None,
    timeout: float | None = None,
    cert_reqs: str | None = None,
    auth_callback: Callable[[str, str, int], dict[str, str] | None] | None = None,
    proxy_auth_callback: Callable[[str, str, int], dict[str, str] | None] | None = None,
) -> "urllib3.ProxyManager | urllib3.PoolManager | AuthCallbackPoolManager":
    """Return urllib3 connection pool manager.

    Honour detected proxy configurations.

    Args:
      config: `dulwich.config.ConfigDict` instance with Git configuration.
      pool_manager_cls: Pool manager class to use
      proxy_manager_cls: Proxy manager class to use
      base_url: Base URL for proxy bypass checks
      timeout: Timeout for HTTP requests in seconds
      cert_reqs: SSL certificate requirements (e.g. "CERT_REQUIRED", "CERT_NONE")
      auth_callback: Optional callback for HTTP authentication
      proxy_auth_callback: Optional callback for proxy authentication

    Returns:
      Either pool_manager_cls (defaults to ``urllib3.ProxyManager``) instance for
      proxy configurations, proxy_manager_cls
      (defaults to ``urllib3.PoolManager``) instance otherwise. If auth callbacks
      are provided, returns an AuthCallbackPoolManager wrapper.

    """
    proxy_server: str | None = None
    user_agent: str | None = None
    ca_certs: str | None = None
    ssl_verify: bool | None = None

    if proxy_server is None:
        for proxyname in ("https_proxy", "http_proxy", "all_proxy"):
            proxy_server = os.environ.get(proxyname)
            if proxy_server:
                break

    if proxy_server:
        if check_for_proxy_bypass(base_url):
            proxy_server = None

    if config is not None:
        # Iterate through all matching http sections from least to most specific
        # More specific settings will override less specific ones
        for section in _urlmatch_http_sections(config, base_url):
            if proxy_server is None:
                try:
                    proxy_server_bytes = config.get(section, b"proxy")
                except KeyError:
                    pass
                else:
                    if proxy_server_bytes is not None:
                        proxy_server = proxy_server_bytes.decode("utf-8")

            try:
                user_agent_bytes = config.get(section, b"useragent")
            except KeyError:
                pass
            else:
                if user_agent_bytes is not None:
                    user_agent = user_agent_bytes.decode("utf-8")

            try:
                ssl_verify_value = config.get_boolean(section, b"sslVerify")
            except KeyError:
                pass
            else:
                if ssl_verify_value is not None:
                    ssl_verify = ssl_verify_value

            try:
                ca_certs_bytes = config.get(section, b"sslCAInfo")
            except KeyError:
                pass
            else:
                if ca_certs_bytes is not None:
                    ca_certs = ca_certs_bytes.decode("utf-8")

            if timeout is None:
                try:
                    timeout_bytes = config.get(section, b"timeout")
                except KeyError:
                    pass
                else:
                    if timeout_bytes is not None:
                        timeout = float(timeout_bytes.decode("utf-8"))

        # Default ssl_verify to True if not set
        if ssl_verify is None:
            ssl_verify = True

    if user_agent is None:
        user_agent = default_user_agent_string()

    headers = {"User-agent": user_agent}

    # Check for extra headers in config with URL matching
    if config is not None:
        extra_headers_dict, _ = _get_extra_headers(config, base_url, warn=True)
        headers.update(extra_headers_dict)

    kwargs: dict[str, str | float | None] = {
        "ca_certs": ca_certs,
    }

    # Add timeout if specified
    if timeout is not None:
        kwargs["timeout"] = timeout

    # Handle cert_reqs - allow override from parameter
    if cert_reqs is not None:
        kwargs["cert_reqs"] = cert_reqs
    elif ssl_verify is True:
        kwargs["cert_reqs"] = "CERT_REQUIRED"
    elif ssl_verify is False:
        kwargs["cert_reqs"] = "CERT_NONE"
    else:
        # Default to SSL verification
        kwargs["cert_reqs"] = "CERT_REQUIRED"

    import urllib3

    # Check for proxy authentication method configuration
    proxy_auth_method: str | None = None
    if config is not None:
        try:
            proxy_auth_method_bytes = config.get(b"http", b"proxyAuthMethod")
            if proxy_auth_method_bytes and isinstance(proxy_auth_method_bytes, bytes):
                proxy_auth_method = proxy_auth_method_bytes.decode().lower()
        except KeyError:
            pass

    # Check environment variable override
    env_proxy_auth = os.environ.get("GIT_HTTP_PROXY_AUTHMETHOD")
    if env_proxy_auth:
        proxy_auth_method = env_proxy_auth.lower()

    base_manager: urllib3.ProxyManager | urllib3.PoolManager
    if proxy_server is not None:
        if proxy_manager_cls is None:
            proxy_manager_cls = urllib3.ProxyManager
        if not isinstance(proxy_server, str):
            proxy_server = proxy_server.decode()
        proxy_server_url = urlparse(proxy_server)

        # Validate proxy auth method if specified
        if proxy_auth_method and proxy_auth_method not in ("anyauth", "basic"):
            # Only basic and anyauth are currently supported
            # Other methods like digest, negotiate, ntlm would require additional libraries
            raise NotImplementedError(
                f"Proxy authentication method '{proxy_auth_method}' is not supported. "
                "Only 'basic' and 'anyauth' are currently supported."
            )

        if proxy_server_url.username is not None:
            proxy_headers = urllib3.make_headers(
                proxy_basic_auth=f"{proxy_server_url.username}:{proxy_server_url.password or ''}"
            )
        else:
            proxy_headers = {}
        base_manager = proxy_manager_cls(
            proxy_server, proxy_headers=proxy_headers, headers=headers, **kwargs
        )
    else:
        if pool_manager_cls is None:
            pool_manager_cls = urllib3.PoolManager
        base_manager = pool_manager_cls(headers=headers, **kwargs)

    # Wrap with AuthCallbackPoolManager if callbacks are provided
    if auth_callback is not None or proxy_auth_callback is not None:
        return AuthCallbackPoolManager(
            base_manager,
            auth_callback=auth_callback,
            proxy_auth_callback=proxy_auth_callback,
        )

    return base_manager


def check_for_proxy_bypass(base_url: str | None) -> bool:
    """Check if proxy should be bypassed for the given URL."""
    # Check if a proxy bypass is defined with the no_proxy environment variable
    if base_url:  # only check if base_url is provided
        no_proxy_str = os.environ.get("no_proxy")
        if no_proxy_str:
            # implementation based on curl behavior: https://curl.se/libcurl/c/CURLOPT_NOPROXY.html
            # get hostname of provided parsed url
            parsed_url = urlparse(base_url)
            hostname = parsed_url.hostname

            if hostname:
                import ipaddress

                # check if hostname is an ip address
                try:
                    hostname_ip = ipaddress.ip_address(hostname)
                except ValueError:
                    hostname_ip = None

                no_proxy_values = no_proxy_str.split(",")
                for no_proxy_value in no_proxy_values:
                    no_proxy_value = no_proxy_value.strip()
                    if no_proxy_value:
                        no_proxy_value = no_proxy_value.lower()
                        no_proxy_value = no_proxy_value.lstrip(
                            "."
                        )  # ignore leading dots

                        if hostname_ip:
                            # check if no_proxy_value is a ip network
                            try:
                                no_proxy_value_network = ipaddress.ip_network(
                                    no_proxy_value, strict=False
                                )
                            except ValueError:
                                no_proxy_value_network = None
                            if no_proxy_value_network:
                                # if hostname is a ip address and no_proxy_value is a ip network -> check if ip address is part of network
                                if hostname_ip in no_proxy_value_network:
                                    return True

                        if no_proxy_value == "*":
                            # '*' is special case for always bypass proxy
                            return True
                        if hostname == no_proxy_value:
                            return True
                        no_proxy_value = (
                            "." + no_proxy_value
                        )  # add a dot to only match complete domains
                        if hostname.endswith(no_proxy_value):
                            return True
    return False


class AbstractHttpGitClient(GitClient):
    """Abstract base class for HTTP Git Clients.

    This is agonistic of the actual HTTP implementation.

    Subclasses should provide an implementation of the
    _http_request method.
    """

    def __init__(
        self,
        base_url: str,
        dumb: bool = False,
        thin_packs: bool = True,
        report_activity: Callable[[int, str], None] | None = None,
        quiet: bool = False,
        include_tags: bool = False,
        username: str | None = None,
        password: str | None = None,
    ) -> None:
        """Initialize AbstractHttpGitClient."""
        self._base_url = base_url.rstrip("/") + "/"
        self._username = username
        self._password = password
        # Track original URL with credentials (set by from_parsedurl when credentials come from URL)
        self._url_with_auth: str | None = None
        self.dumb = dumb
        GitClient.__init__(
            self,
            thin_packs=thin_packs,
            report_activity=report_activity,
            quiet=quiet,
            include_tags=include_tags,
        )

    def _http_request(
        self,
        url: str,
        headers: dict[str, str] | None = None,
        data: bytes | Iterator[bytes] | None = None,
        raise_for_status: bool = True,
    ) -> tuple["HTTPResponse", Callable[[int], bytes]]:
        """Perform HTTP request.

        Args:
          url: Request URL.
          headers: Optional custom headers to override defaults.
          data: Request data.
          raise_for_status: Whether to raise an exception for HTTP errors.

        Returns:
          Tuple (response, read), where response is an urllib3
          response object with additional content_type and
          redirect_location properties, and read is a consumable read
          method for the response data.

        Raises:
          GitProtocolError
        """
        raise NotImplementedError(self._http_request)

    def _discover_references(
        self,
        service: bytes,
        base_url: str,
        protocol_version: int | None = None,
        ref_prefix: Sequence[bytes] | None = None,
    ) -> tuple[
        dict[Ref, ObjectID | None],
        set[bytes],
        str,
        dict[Ref, Ref],
        dict[Ref, ObjectID],
    ]:
        if (
            protocol_version is not None
            and protocol_version not in GIT_PROTOCOL_VERSIONS
        ):
            raise ValueError(f"unknown Git protocol version {protocol_version}")
        assert base_url[-1] == "/"
        tail = "info/refs"
        headers = {"Accept": "*/*"}
        if self.dumb is not True:
            tail += "?service={}".format(service.decode("ascii"))
            # Enable protocol v2 only when fetching, not when pushing.
            # Git does not yet implement push over protocol v2, and as of
            # git version 2.37.3 git-http-backend's behaviour is erratic if
            # we try: It responds with a Git-protocol-v1-style ref listing
            # which lacks the "001f# service=git-receive-pack" marker.
            if service == b"git-upload-pack":
                if protocol_version is None:
                    self.protocol_version = DEFAULT_GIT_PROTOCOL_VERSION_FETCH
                else:
                    self.protocol_version = protocol_version
                if self.protocol_version == 2:
                    headers["Git-Protocol"] = "version=2"
            else:
                self.protocol_version = DEFAULT_GIT_PROTOCOL_VERSION_SEND
        url = urljoin(base_url, tail)
        resp, read = self._http_request(url, headers)

        if resp.redirect_location:
            # Something changed (redirect!), so let's update the base URL
            if not resp.redirect_location.endswith(tail):
                raise GitProtocolError(
                    f"Redirected from URL {url} to URL {resp.redirect_location} without {tail}"
                )
            base_url = urljoin(url, resp.redirect_location[: -len(tail)])

        try:
            self.dumb = resp.content_type is None or not resp.content_type.startswith(
                "application/x-git-"
            )
            if not self.dumb:

                def begin_protocol_v2(
                    proto: Protocol,
                ) -> tuple[set[bytes], Any, Callable[[int], bytes], Protocol]:
                    nonlocal ref_prefix
                    server_capabilities = read_server_capabilities(proto.read_pkt_seq())
                    if ref_prefix is None:
                        ref_prefix = DEFAULT_REF_PREFIX

                    # Extract object format from server capabilities
                    object_format = extract_object_format_from_capabilities(
                        server_capabilities
                    )

                    # Build ls-refs command with protocol v2 structure
                    cmd_packets, arg_packets = build_ls_refs_request_v2(
                        server_capabilities, object_format, ref_prefix
                    )

                    body = b"".join(
                        [pkt_line(pkt) for pkt in cmd_packets]
                        + [b"0001"]
                        + [pkt_line(pkt) for pkt in arg_packets]
                        + [b"0000"]  # flush packet
                    )

                    resp, read = self._smart_request(
                        service.decode("ascii"), base_url, body
                    )
                    proto = Protocol(read, lambda data: None)
                    return server_capabilities, resp, read, proto

                proto = Protocol(read, lambda data: None)
                server_protocol_version = negotiate_protocol_version(proto)
                if server_protocol_version not in GIT_PROTOCOL_VERSIONS:
                    raise ValueError(
                        f"unknown Git protocol version {server_protocol_version} used by server"
                    )
                if protocol_version and server_protocol_version > protocol_version:
                    raise ValueError(
                        f"bad Git protocol version {server_protocol_version} used by server"
                    )
                self.protocol_version = server_protocol_version
                if self.protocol_version == 2:
                    server_capabilities, resp, read, proto = begin_protocol_v2(proto)
                    (refs, symrefs, peeled) = read_pkt_refs_v2(proto.read_pkt_seq())
                    return refs, server_capabilities, base_url, symrefs, peeled

                else:
                    try:
                        [pkt] = list(proto.read_pkt_seq())
                    except ValueError as exc:
                        raise GitProtocolError(
                            "unexpected number of packets received"
                        ) from exc
                    if pkt.rstrip(b"\n") != (b"# service=" + service):
                        raise GitProtocolError(
                            f"unexpected first line {pkt!r} from smart server"
                        )
                    # Github sends "version 2" after sending the service name.
                    # Try to negotiate protocol version 2 again.
                    server_protocol_version = negotiate_protocol_version(proto)
                    if server_protocol_version not in GIT_PROTOCOL_VERSIONS:
                        raise ValueError(
                            f"unknown Git protocol version {server_protocol_version} used by server"
                        )
                    if protocol_version and server_protocol_version > protocol_version:
                        raise ValueError(
                            f"bad Git protocol version {server_protocol_version} used by server"
                        )
                    self.protocol_version = server_protocol_version
                    if self.protocol_version == 2:
                        server_capabilities, resp, read, proto = begin_protocol_v2(
                            proto
                        )
                        (refs, symrefs, peeled) = read_pkt_refs_v2(proto.read_pkt_seq())
                    else:
                        (
                            refs_v1,
                            server_capabilities,
                        ) = read_pkt_refs_v1(proto.read_pkt_seq())
                        # Convert v1 refs to Optional type
                        refs = _to_optional_dict(refs_v1)
                        # TODO: split_peeled_refs should accept Optional values
                        (refs, peeled) = split_peeled_refs(refs)  # type: ignore[arg-type,assignment]
                        (symrefs, _agent) = _extract_symrefs_and_agent(
                            server_capabilities
                        )
                        if ref_prefix is not None:
                            refs = filter_ref_prefix(refs, ref_prefix)
                    refs_dict: dict[Ref, ObjectID | None] = dict(refs)
                    return (
                        refs_dict,
                        server_capabilities,
                        base_url,
                        symrefs,
                        peeled,
                    )
            else:
                self.protocol_version = 0  # dumb servers only support protocol v0
                # Read all the response data
                data = b""
                while True:
                    chunk = read(4096)
                    if not chunk:
                        break
                    data += chunk
                info_refs = read_info_refs(BytesIO(data))
                (refs_nonopt, peeled) = split_peeled_refs(info_refs)
                if ref_prefix is not None:
                    refs_nonopt = filter_ref_prefix(refs_nonopt, ref_prefix)
                refs_result: dict[Ref, ObjectID | None] = cast(
                    dict[Ref, ObjectID | None], refs_nonopt
                )
                return refs_result, set(), base_url, {}, peeled
        finally:
            resp.close()

    def _post_buffer_size(self, url: str) -> int:
        """Return the http.postBuffer size in bytes for the given URL.

        Mirrors C git: request bodies up to this size are buffered and sent
        with a Content-Length header, larger bodies are streamed chunked.
        """
        from .object_filters import _parse_size

        config = getattr(self, "config", None)
        if config is None:
            return DEFAULT_POST_BUFFER_SIZE
        size = DEFAULT_POST_BUFFER_SIZE
        for section in _urlmatch_http_sections(config, url):
            try:
                value = config.get(section, b"postBuffer")
            except KeyError:
                continue
            if value is not None:
                size = _parse_size(value.decode("utf-8"))
        return size

    def _smart_request(
        self, service: str, url: str, data: bytes | Iterator[bytes] | None
    ) -> tuple["HTTPResponse", Callable[[int], bytes]]:
        """Send a 'smart' HTTP request.

        This is a simple wrapper around _http_request that sets
        a couple of extra headers.
        """
        assert url[-1] == "/"
        url = urljoin(url, service)
        result_content_type = f"application/x-{service}-result"
        headers = {
            "Content-Type": f"application/x-{service}-request",
            "Accept": result_content_type,
        }
        if self.protocol_version == 2:
            headers["Git-Protocol"] = "version=2"
        if data is not None and not isinstance(data, bytes):
            # Buffer the body up to http.postBuffer bytes. If it fits, send it
            # with a Content-Length header (some servers, notably GitHub's
            # git-receive-pack, reject chunked uploads on large repositories).
            # Larger bodies fall back to chunked streaming so memory stays
            # bounded. See https://github.com/jelmer/dulwich/issues/2248.
            data = _buffer_or_stream(data, self._post_buffer_size(url))
        if isinstance(data, bytes):
            headers["Content-Length"] = str(len(data))
        resp, read = self._http_request(url, headers, data)
        if (
            not resp.content_type
            or resp.content_type.split(";")[0] != result_content_type
        ):
            raise GitProtocolError(
                f"Invalid content-type from server: {resp.content_type}"
            )
        return resp, read

    def send_pack(
        self,
        path: str | bytes,
        update_refs: Callable[[dict[Ref, ObjectID]], dict[Ref, ObjectID]],
        generate_pack_data: "GeneratePackDataFunc",
        progress: Callable[[bytes], None] | None = None,
        push_options: Sequence[bytes] | None = None,
        atomic: bool = False,
    ) -> SendPackResult:
        """Upload a pack to a remote repository.

        Args:
          path: Repository path (as bytestring or string)
          update_refs: Function to determine changes to remote refs.
            Receives dict with existing remote refs, returns dict with
            changed refs (name -> sha, where sha=ZERO_SHA for deletions)
          generate_pack_data: Function that can return a tuple
            with number of elements and pack data to upload.
          progress: Optional progress function
          push_options: Optional list of push options to send to the server
          atomic: If True, request atomic push (all refs update or none do)

        Returns:
          SendPackResult

        Raises:
          SendPackError: if server rejects the pack data
          GitProtocolError: if atomic push is requested but server doesn't
            support it

        """
        url = self._get_url(path)
        old_refs, server_capabilities, url, _symrefs, _peeled = (
            self._discover_references(b"git-receive-pack", url)
        )
        (
            negotiated_capabilities,
            agent,
        ) = self._negotiate_receive_pack_capabilities(server_capabilities)
        negotiated_capabilities.add(capability_agent())

        if CAPABILITY_REPORT_STATUS in negotiated_capabilities:
            self._report_status_parser = ReportStatusParser()

        # Only advertise push-options if we have options to send and
        # the server supports them.
        if push_options and CAPABILITY_PUSH_OPTIONS in negotiated_capabilities:
            negotiated_capabilities.add(CAPABILITY_PUSH_OPTIONS)
        else:
            negotiated_capabilities.discard(CAPABILITY_PUSH_OPTIONS)

        if atomic:
            if CAPABILITY_ATOMIC not in server_capabilities:
                raise GitProtocolError("Server does not support atomic push")
            negotiated_capabilities.add(CAPABILITY_ATOMIC)
        else:
            negotiated_capabilities.discard(CAPABILITY_ATOMIC)

        # Assert that old_refs has no None values
        assert all(v is not None for v in old_refs.values()), (
            "old_refs should not contain None values"
        )
        old_refs_typed: dict[Ref, ObjectID] = old_refs  # type: ignore[assignment]
        new_refs = update_refs(dict(old_refs_typed))
        if new_refs is None:
            # Determine wants function is aborting the push.
            # Convert to Optional type for SendPackResult
            return SendPackResult(
                _to_optional_dict(old_refs_typed), agent=agent, ref_status={}
            )
        if set(new_refs.items()).issubset(set(old_refs_typed.items())):
            # Convert to Optional type for SendPackResult
            return SendPackResult(
                _to_optional_dict(new_refs), agent=agent, ref_status={}
            )
        if self.dumb:
            raise NotImplementedError(self.fetch_pack)

        header_handler = _v1ReceivePackHeader(
            list(negotiated_capabilities),
            old_refs_typed,
            new_refs,
            push_options=push_options,
        )
        header_pkts = [pkt_line(pkt) for pkt in header_handler]

        # Enumerate the objects to send before the request body starts
        # streaming. generate_pack_data runs MissingObjectFinder, which can
        # take several seconds on large repositories. If it ran lazily inside
        # the body generator (after the header pkt-lines were already on the
        # wire) the request would stall mid-body, and some servers (notably
        # GitHub's git-receive-pack) abort such a stalled upload with a timeout
        # or "broken pipe". Running it here keeps the body streaming -- so
        # memory stays bounded -- while ensuring the slow phase happens before
        # any bytes are sent. See https://github.com/jelmer/dulwich/issues/586
        # and https://github.com/jelmer/dulwich/issues/2248.
        pack_data_count, pack_data = generate_pack_data(
            header_handler.have,
            header_handler.want,
            ofs_delta=(CAPABILITY_OFS_DELTA in negotiated_capabilities),
            progress=progress,
        )

        def body_generator() -> Iterator[bytes]:
            yield from header_pkts
            if self._should_send_pack(old_refs_typed, new_refs):
                yield from PackChunkGenerator(
                    # TODO: Don't hardcode object format
                    num_records=pack_data_count,
                    records=pack_data,
                    object_format=DEFAULT_OBJECT_FORMAT,
                )

        resp, read = self._smart_request("git-receive-pack", url, data=body_generator())
        try:
            resp_proto = Protocol(read, lambda data: None)
            ref_status = self._handle_receive_pack_tail(
                resp_proto, negotiated_capabilities, progress
            )
            # Convert to Optional type for SendPackResult
            return SendPackResult(
                _to_optional_dict(new_refs), agent=agent, ref_status=ref_status
            )
        finally:
            resp.close()

    def fetch_pack(
        self,
        path: str | bytes,
        determine_wants: "DetermineWantsFunc",
        graph_walker: GraphWalker,
        pack_data: Callable[[bytes], int],
        progress: Callable[[bytes], None] | None = None,
        depth: int | None = None,
        ref_prefix: Sequence[bytes] | None = None,
        filter_spec: bytes | None = None,
        protocol_version: int | None = None,
        shallow_since: str | None = None,
        shallow_exclude: list[str] | None = None,
    ) -> FetchPackResult:
        """Retrieve a pack from a git smart server.

        Args:
          path: Path to fetch from
          determine_wants: Callback that returns list of commits to fetch
          graph_walker: Object with next() and ack().
          pack_data: Callback called for each bit of data in the pack
          progress: Callback for progress reports (strings)
          depth: Depth for request
          ref_prefix: List of prefixes of desired references, as a list of
            bytestrings. Filtering is done by the server if supported, and
            client side otherwise.
          filter_spec: A git-rev-list-style object filter spec, as bytestring.
            Only used if the server supports the Git protocol-v2 'filter'
            feature, and ignored otherwise.
          protocol_version: Desired Git protocol version. By default the highest
            mutually supported protocol version will be used.
          shallow_since: Deepen the history to include commits after this date
          shallow_exclude: Deepen the history to exclude commits reachable from these refs

        Returns:
          FetchPackResult object

        """
        url = self._get_url(path)
        refs, server_capabilities, url, symrefs, _peeled = self._discover_references(
            b"git-upload-pack",
            url,
            protocol_version=protocol_version,
            ref_prefix=ref_prefix,
        )
        (
            negotiated_capabilities,
            capa_symrefs,
            agent,
        ) = self._negotiate_upload_pack_capabilities(server_capabilities)
        object_format = extract_object_format_from_capabilities(server_capabilities)
        if not symrefs and capa_symrefs:
            symrefs = capa_symrefs
        # Filter out None values from refs for determine_wants
        refs_filtered = {k: v for k, v in refs.items() if v is not None}
        if depth is not None:
            wants = determine_wants(refs_filtered, depth=depth)
        else:
            wants = determine_wants(refs_filtered)
        if wants is not None:
            wants = [cid for cid in wants if cid != ZERO_SHA]
        if not wants and not self.dumb:
            return FetchPackResult(refs, symrefs, agent, object_format=object_format)
        elif self.dumb:
            # Use dumb HTTP protocol
            from .dumb import DumbRemoteHTTPRepo

            # Pass http_request function
            with DumbRemoteHTTPRepo(
                url, functools.partial(self._http_request, raise_for_status=False)
            ) as dumb_repo:
                # Fetch pack data from dumb remote
                pack_data_list = list(
                    dumb_repo.fetch_pack_data(
                        lambda refs, depth: wants,
                        graph_walker,
                        progress=progress,
                        depth=depth,
                    )
                )

                head = dumb_repo.get_head()
                if head is not None:
                    symrefs[HEADREF] = head

            # Write pack data
            if pack_data_list:
                from .pack import write_pack_data

                # Wrap pack_data to match expected signature
                def write_fn(data: bytes) -> None:
                    pack_data(data)

                # Write pack data directly using the unpacked objects
                write_pack_data(
                    write_fn,
                    iter(pack_data_list),
                    num_records=len(pack_data_list),
                    progress=progress,
                    object_format=DEFAULT_OBJECT_FORMAT,
                )

            return FetchPackResult(refs, symrefs, agent, object_format=object_format)
        req_data = BytesIO()
        req_proto = Protocol(None, req_data.write)  # type: ignore
        (new_shallow, new_unshallow) = _handle_upload_pack_head(
            req_proto,
            negotiated_capabilities,
            graph_walker,
            wants,
            can_read=None,
            depth=depth,
            protocol_version=self.protocol_version,
            shallow_since=shallow_since,
            shallow_exclude=shallow_exclude,
        )
        if self.protocol_version == 2:
            # Build protocol v2 fetch command
            cmd_packets = build_fetch_request_v2(object_format)
            data = b"".join(pkt_line(pkt) for pkt in cmd_packets)

            # Delimiter
            data += b"0001"

            # Command arguments (after delimiter)
            if CAPABILITY_THIN_PACK in self._fetch_capabilities:
                data += pkt_line(b"thin-pack\n")
            if (
                find_capability(
                    negotiated_capabilities, CAPABILITY_FETCH, CAPABILITY_FILTER
                )
                and filter_spec
            ):
                data += pkt_line(b"filter %s\n" % filter_spec)
            elif filter_spec:
                self._warn_filter_objects()
            if CAPABILITY_PACKFILE_URIS in negotiated_capabilities:
                data += pkt_line(b"packfile-uris https\n")
            data += req_data.getvalue()
        else:
            if filter_spec:
                self._warn_filter_objects()
            data = req_data.getvalue()
        resp, read = self._smart_request("git-upload-pack", url, data)
        try:
            resp_proto = Protocol(read, None)  # type: ignore
            if self.protocol_version == 2:
                (new_shallow, new_unshallow) = _read_shallow_updates_v2(resp_proto)
            elif new_shallow is None and new_unshallow is None:
                (new_shallow, new_unshallow) = _read_shallow_updates(
                    resp_proto.read_pkt_seq()
                )
            _handle_upload_pack_tail(
                resp_proto,
                negotiated_capabilities,
                graph_walker,
                pack_data,
                progress,
                protocol_version=self.protocol_version,
                http_request=self._http_request,
            )
            return FetchPackResult(
                refs, symrefs, agent, new_shallow, new_unshallow, object_format
            )
        finally:
            resp.close()

    def get_refs(
        self,
        path: str | bytes,
        protocol_version: int | None = None,
        ref_prefix: Sequence[bytes] | None = None,
    ) -> LsRemoteResult:
        """Retrieve the current refs from a git smart server."""
        url = self._get_url(path)
        refs, server_capabilities, _, symrefs, peeled = self._discover_references(
            b"git-upload-pack",
            url,
            protocol_version=protocol_version,
            ref_prefix=ref_prefix,
        )
        object_format = extract_object_format_from_capabilities(server_capabilities)
        for refname, refvalue in peeled.items():
            refs[Ref(refname + PEELED_TAG_SUFFIX)] = refvalue
        return LsRemoteResult(refs, symrefs, object_format=object_format)

    def get_url(self, path: str) -> str:
        """Get the HTTP URL for a path."""
        url = self._get_url(path).rstrip("/")

        # Include credentials in the URL only if they came from a URL (not passed explicitly)
        # This preserves credentials that were in the original URL for git config storage
        if self._url_with_auth is not None:
            from urllib.parse import quote, urlparse, urlunparse

            assert self._username is not None
            parsed = urlparse(url)
            # Construct netloc with credentials
            if self._password is not None:
                netloc = f"{quote(self._username, safe='')}:{quote(self._password, safe='')}@{parsed.hostname}"
            else:
                netloc = f"{quote(self._username, safe='')}@{parsed.hostname}"

            if parsed.port:
                netloc += f":{parsed.port}"

            # Reconstruct URL with credentials
            url = urlunparse(
                (
                    parsed.scheme,
                    netloc,
                    parsed.path,
                    parsed.params,
                    parsed.query,
                    parsed.fragment,
                )
            )

        return url

    def _get_url(self, path: str | bytes) -> str:
        path_str = path if isinstance(path, str) else path.decode("utf-8")
        return urljoin(self._base_url, path_str).rstrip("/") + "/"

    @classmethod
    def from_parsedurl(
        cls,
        parsedurl: ParseResult,
        thin_packs: bool = True,
        report_activity: Callable[[int, str], None] | None = None,
        quiet: bool = False,
        include_tags: bool = False,
        dumb: bool = False,
        username: str | None = None,
        password: str | None = None,
        config: Config | None = None,
        pool_manager: "urllib3.PoolManager | None" = None,
    ) -> "AbstractHttpGitClient":
        """Create an AbstractHttpGitClient from a parsed URL.

        Args:
          parsedurl: Result of urlparse()
          thin_packs: Whether or not thin packs should be retrieved
          report_activity: Optional callback for reporting transport activity
          quiet: Whether to suppress progress output
          include_tags: Whether to include tags
          dumb: Whether to use dumb HTTP transport
          username: Optional username for authentication
          password: Optional password for authentication
          config: Configuration object
          pool_manager: Optional urllib3 PoolManager for HTTP(S) connections

        Returns:
          An AbstractHttpGitClient instance
        """
        # Extract credentials from URL if present
        # ParseResult.username and .password are URL-encoded, need to unquote them
        from urllib.parse import unquote

        url_username = unquote(parsedurl.username) if parsedurl.username else None
        url_password = unquote(parsedurl.password) if parsedurl.password else None

        # Explicit parameters take precedence over URL credentials
        final_username = username if username is not None else url_username
        final_password = password if password is not None else url_password

        # Remove credentials from URL for base_url
        hostname = parsedurl.hostname or ""
        base_parsed = parsedurl._replace(netloc=hostname)
        if parsedurl.port:
            base_parsed = base_parsed._replace(netloc=f"{hostname}:{parsedurl.port}")

        # Pass credentials to constructor if it's a subclass that supports them
        if issubclass(cls, Urllib3HttpGitClient):
            client: AbstractHttpGitClient = cls(
                urlunparse(base_parsed),
                dumb=dumb,
                thin_packs=thin_packs,
                report_activity=report_activity,
                quiet=quiet,
                include_tags=include_tags,
                username=final_username,
                password=final_password,
                config=config,
                pool_manager=pool_manager,
            )
        else:
            # Base class now supports credentials in constructor
            client = cls(
                urlunparse(base_parsed),
                dumb=dumb,
                thin_packs=thin_packs,
                report_activity=report_activity,
                quiet=quiet,
                include_tags=include_tags,
                username=final_username,
                password=final_password,
            )

        # Mark that credentials came from URL (not passed explicitly) if URL had credentials
        if url_username is not None or url_password is not None:
            client._url_with_auth = urlunparse(parsedurl)

        return client

    def __repr__(self) -> str:
        """Return string representation of this client."""
        return f"{type(self).__name__}({self._base_url!r}, dumb={self.dumb!r})"


def _wrap_urllib3_exceptions(
    func: Callable[..., bytes],
) -> Callable[..., bytes]:
    from urllib3.exceptions import ProtocolError

    def wrapper(*args: object, **kwargs: object) -> bytes:
        try:
            return func(*args, **kwargs)
        except ProtocolError as error:
            raise GitProtocolError(str(error)) from error

    return wrapper


class Urllib3HttpGitClient(AbstractHttpGitClient):
    """HTTP Git client using urllib3.

    Supports callback-based authentication for both HTTP and proxy authentication,
    allowing dynamic credential handling without intercepting exceptions.

    Example:
        >>> def auth_callback(url, www_authenticate, attempt):
        ...     # Parse www_authenticate header to determine auth scheme
        ...     # Return credentials or None to cancel
        ...     return {"username": "user", "password": "pass"}
        >>>
        >>> client = Urllib3HttpGitClient(
        ...     "https://github.com/private/repo.git",
        ...     auth_callback=auth_callback
        ... )
    """

    pool_manager: "urllib3.PoolManager | urllib3.ProxyManager | AuthCallbackPoolManager"

    def __init__(
        self,
        base_url: str,
        dumb: bool | None = None,
        pool_manager: "urllib3.PoolManager | urllib3.ProxyManager | AuthCallbackPoolManager | None" = None,
        config: Config | None = None,
        username: str | None = None,
        password: str | None = None,
        timeout: float | None = None,
        extra_headers: dict[str, str] | None = None,
        thin_packs: bool = True,
        report_activity: Callable[[int, str], None] | None = None,
        quiet: bool = False,
        include_tags: bool = False,
        auth_callback: Callable[[str, str, int], dict[str, str] | None] | None = None,
        proxy_auth_callback: Callable[[str, str, int], dict[str, str] | None]
        | None = None,
    ) -> None:
        """Initialize Urllib3HttpGitClient."""
        self._timeout = timeout
        self._extra_headers = extra_headers or {}
        self._auth_callback = auth_callback
        self._proxy_auth_callback = proxy_auth_callback

        if pool_manager is None:
            self.pool_manager = default_urllib3_manager(
                config,
                base_url=base_url,
                timeout=timeout,
                auth_callback=auth_callback,
                proxy_auth_callback=proxy_auth_callback,
            )
        else:
            # Use provided pool manager as-is
            # If you want callbacks with a custom pool manager, wrap it yourself
            self.pool_manager = pool_manager

        # Credentials are scoped to the origin of base_url. They are attached
        # per-request in _http_request rather than stored on the pool manager,
        # so that a redirect to a different origin does not carry them to an
        # origin they were not configured for.
        self._auth_header: str | None = None
        self._auth_origin: tuple[str | None, str | None, int | None] | None = None
        if username is not None:
            # No escaping needed: ":" is not allowed in username:
            # https://tools.ietf.org/html/rfc2617#section-2
            credentials = f"{username}:{password or ''}"
            import urllib3.util

            basic_auth = urllib3.util.make_headers(basic_auth=credentials)
            self._auth_header = basic_auth["authorization"]
            self._auth_origin = self._origin(base_url)

        self.config = config
        self._scoped_extra_headers: dict[str, str] = {}
        if config is not None:
            _, self._scoped_extra_headers = _get_extra_headers(config, base_url)

        super().__init__(
            base_url=base_url,
            dumb=dumb if dumb is not None else False,
            thin_packs=thin_packs,
            report_activity=report_activity,
            quiet=quiet,
            include_tags=include_tags,
            username=username,
            password=password,
        )

    @staticmethod
    def _origin(url: str) -> tuple[str | None, str | None, int | None]:
        """Return the (scheme, host, port) origin of a URL.

        Implicit default ports are resolved to their explicit value so that
        e.g. ``https://example/`` and ``https://example:443/`` compare equal,
        matching urllib3's own same-host check.
        """
        from urllib3.connection import port_by_scheme
        from urllib3.util import parse_url

        parsed = parse_url(url)
        port = parsed.port or port_by_scheme.get(parsed.scheme or "")
        return (parsed.scheme, parsed.host, port)

    def _get_url(self, path: str | bytes) -> str:
        if not isinstance(path, str):
            # urllib3.util.url._encode_invalid_chars() converts the path back
            # to bytes using the utf-8 codec.
            path = path.decode("utf-8")
        return urljoin(self._base_url, path).rstrip("/") + "/"

    def _filter_scoped_headers(
        self, url: str, req_headers: MutableMapping[str, str]
    ) -> MutableMapping[str, str]:
        for key in list(req_headers):
            scope = self._scoped_extra_headers.get(key.lower())
            if scope is not None and not _match_http_url(url, scope):
                del req_headers[key]
        return req_headers

    def _http_request(
        self,
        url: str,
        headers: dict[str, str] | None = None,
        data: bytes | Iterator[bytes] | None = None,
        raise_for_status: bool = True,
    ) -> tuple["HTTPResponse", Callable[[int], bytes]]:
        import urllib3
        import urllib3.exceptions

        req_headers = dict(self.pool_manager.headers)
        if self._scoped_extra_headers:
            self._filter_scoped_headers(url, req_headers)
        if headers is not None:
            req_headers.update(headers)
        req_headers["Pragma"] = "no-cache"
        # Only attach credentials to requests for the origin they were
        # configured for. A redirect can rebase the target URL to a different
        # origin; sending the credentials there would disclose them to a host
        # they were never configured for.
        if self._auth_header is not None:
            if self._origin(url) == self._auth_origin:
                req_headers["authorization"] = self._auth_header
            else:
                req_headers.pop("authorization", None)

        last_url = url
        hooked = False
        manager = self.pool_manager
        if self._scoped_extra_headers:
            base_pm = (
                manager._pool_manager
                if isinstance(manager, AuthCallbackPoolManager)
                else manager
            )
            if isinstance(base_pm, urllib3.PoolManager):
                hooked = True
                scoped_pm = copy.copy(base_pm)

                def urlopen(
                    pm_self: urllib3.PoolManager,
                    method: str,
                    hop_url: str,
                    redirect: bool = True,
                    **kw: object,
                ) -> urllib3.BaseHTTPResponse:
                    nonlocal last_url
                    last_url = hop_url
                    raw_hdrs = kw.get("headers")
                    hdrs: MutableMapping[str, str] = (
                        cast(MutableMapping[str, str], raw_hdrs.copy())  # type: ignore[attr-defined]
                        if isinstance(raw_hdrs, Mapping)
                        else dict(pm_self.headers)
                    )
                    kw["headers"] = self._filter_scoped_headers(hop_url, hdrs)
                    return type(pm_self).urlopen(
                        pm_self,
                        method,
                        hop_url,
                        redirect=redirect,
                        **kw,
                    )

                scoped_pm.urlopen = types.MethodType(urlopen, scoped_pm)  # type: ignore[method-assign]
                if isinstance(manager, AuthCallbackPoolManager):
                    auth_manager = AuthCallbackPoolManager(
                        scoped_pm,
                        auth_callback=manager._auth_callback,
                        proxy_auth_callback=manager._proxy_auth_callback,
                    )
                    auth_manager._auth_attempts = manager._auth_attempts
                    manager = auth_manager
                else:
                    manager = scoped_pm

        try:
            request_kwargs: dict[str, object] = {
                "headers": req_headers,
                "preload_content": False,
            }
            if self._timeout is not None:
                request_kwargs["timeout"] = self._timeout

            if data is None:
                resp = manager.request("GET", url, **request_kwargs)  # type: ignore[arg-type]
            else:
                request_kwargs["body"] = data
                resp = manager.request("POST", url, **request_kwargs)  # type: ignore[arg-type]
        except urllib3.exceptions.HTTPError as e:
            raise GitProtocolError(str(e)) from e
        assert resp is not None

        if raise_for_status:
            if resp.status == 404:
                raise NotGitRepository
            if resp.status == 401:
                raise HTTPUnauthorized(resp.headers.get("WWW-Authenticate"), url)
            if resp.status == 407:
                raise HTTPProxyUnauthorized(resp.headers.get("Proxy-Authenticate"), url)
            if resp.status != 200:
                raise GitProtocolError(f"unexpected http resp {resp.status} for {url}")

        resp.content_type = resp.headers.get("Content-Type")  # type: ignore[union-attr]
        resp_url = last_url if hooked else resp.geturl()
        resp.redirect_location = resp_url if resp_url != url else ""  # type: ignore[union-attr]
        return resp, _wrap_urllib3_exceptions(resp.read)  # type: ignore[return-value]


HttpGitClient = Urllib3HttpGitClient


def _win32_url_to_path(parsed: ParseResult) -> str:
    """Convert a file: URL to a path.

    https://datatracker.ietf.org/doc/html/rfc8089
    """
    assert parsed.scheme == "file"

    _, netloc, path, _, _, _ = parsed

    if netloc == "localhost" or not netloc:
        netloc = ""
    elif (
        netloc
        and len(netloc) >= 2
        and netloc[0].isalpha()
        and netloc[1:2] in (":", ":/")
    ):
        # file://C:/foo.bar/baz or file://C://foo.bar//baz
        netloc = netloc[:2]
    else:
        raise NotImplementedError("Non-local file URLs are not supported")

    from nturl2path import url2pathname

    return url2pathname(netloc + path)


def get_transport_and_path_from_url(
    url: str,
    config: Config | None = None,
    operation: str | None = None,
    thin_packs: bool = True,
    report_activity: Callable[[int, str], None] | None = None,
    quiet: bool = False,
    include_tags: bool = False,
    username: str | None = None,
    password: str | None = None,
    key_filename: str | None = None,
    ssh_command: str | None = None,
    pool_manager: "urllib3.PoolManager | None" = None,
    timeout: float | None = None,
) -> tuple[GitClient, str]:
    """Obtain a git client from a URL.

    Args:
      url: URL to open (a unicode string)
      config: Optional config object
      operation: Kind of operation that'll be performed; "pull" or "push"
      thin_packs: Whether or not thin packs should be retrieved
      report_activity: Optional callback for reporting transport activity
      quiet: Whether to suppress output
      include_tags: Send annotated tags when sending the objects they point to
      username: Optional username for authentication
      password: Optional password for authentication
      key_filename: Optional SSH key file
      ssh_command: Optional custom SSH command
      pool_manager: Optional urllib3 PoolManager for HTTP(S) connections
      timeout: Optional timeout in seconds for git:// connections

    Returns:
      Tuple with client instance and relative path.

    """
    if config is not None:
        url = apply_instead_of(config, url, push=(operation == "push"))

    return _get_transport_and_path_from_url(
        url,
        config=config,
        operation=operation,
        thin_packs=thin_packs,
        report_activity=report_activity,
        quiet=quiet,
        include_tags=include_tags,
        username=username,
        password=password,
        key_filename=key_filename,
        ssh_command=ssh_command,
        pool_manager=pool_manager,
        timeout=timeout,
    )


def _get_transport_and_path_from_url(
    url: str,
    config: Config | None,
    operation: str | None,
    thin_packs: bool = True,
    report_activity: Callable[[int, str], None] | None = None,
    quiet: bool = False,
    include_tags: bool = False,
    username: str | None = None,
    password: str | None = None,
    key_filename: str | None = None,
    ssh_command: str | None = None,
    pool_manager: "urllib3.PoolManager | None" = None,
    timeout: float | None = None,
) -> tuple[GitClient, str]:
    parsed = urlparse(url)
    match parsed.scheme:
        case "git":
            return (
                TCPGitClient.from_parsedurl(
                    parsed,
                    thin_packs=thin_packs,
                    report_activity=report_activity,
                    quiet=quiet,
                    include_tags=include_tags,
                    config=config,
                    timeout=timeout,
                ),
                parsed.path,
            )
        case "git+ssh" | "ssh":
            return SSHGitClient.from_parsedurl(
                parsed,
                config=config,
                username=username,
                password=password,
                thin_packs=thin_packs,
                report_activity=report_activity,
                quiet=quiet,
                include_tags=include_tags,
                key_filename=key_filename,
                ssh_command=ssh_command,
            ), parsed.path
        case "http" | "https":
            return (
                HttpGitClient.from_parsedurl(
                    parsed,
                    config=config,
                    username=username,
                    password=password,
                    thin_packs=thin_packs,
                    report_activity=report_activity,
                    quiet=quiet,
                    include_tags=include_tags,
                    pool_manager=pool_manager,
                ),
                parsed.path,
            )
        case "file":
            if sys.platform == "win32" or os.name == "nt":
                return default_local_git_client_cls(
                    thin_packs=thin_packs,
                    report_activity=report_activity,
                    quiet=quiet,
                    include_tags=include_tags,
                ), _win32_url_to_path(parsed)
            return (
                default_local_git_client_cls.from_parsedurl(
                    parsed,
                    thin_packs=thin_packs,
                    report_activity=report_activity,
                    quiet=quiet,
                    include_tags=include_tags,
                ),
                parsed.path,
            )

    raise ValueError(f"unknown scheme '{parsed.scheme}'")


def parse_rsync_url(location: str) -> tuple[str | None, str, str]:
    """Parse a rsync-style URL."""
    if ":" in location and "@" not in location:
        # SSH with no user@, zero or one leading slash.
        (host, path) = location.split(":", 1)
        user = None
    elif ":" in location:
        # SSH with user@host:foo.
        user_host, path = location.split(":", 1)
        if "@" in user_host:
            user, host = user_host.rsplit("@", 1)
        else:
            user = None
            host = user_host
    else:
        raise ValueError("not a valid rsync-style URL")
    return (user, host, path)


def get_transport_and_path(
    location: str,
    config: Config | None = None,
    operation: str | None = None,
    thin_packs: bool = True,
    report_activity: Callable[[int, str], None] | None = None,
    quiet: bool = False,
    include_tags: bool = False,
    username: str | None = None,
    password: str | None = None,
    key_filename: str | None = None,
    ssh_command: str | None = None,
    pool_manager: "urllib3.PoolManager | None" = None,
    timeout: float | None = None,
) -> tuple[GitClient, str]:
    """Obtain a git client from a URL.

    Args:
      location: URL or path (a string)
      config: Optional config object
      operation: Kind of operation that'll be performed; "pull" or "push"
      thin_packs: Whether or not thin packs should be retrieved
      report_activity: Optional callback for reporting transport activity
      quiet: Whether to suppress output
      include_tags: Send annotated tags when sending the objects they point to
      username: Optional username for authentication
      password: Optional password for authentication
      key_filename: Optional SSH key file
      ssh_command: Optional custom SSH command
      pool_manager: Optional urllib3 PoolManager for HTTP(S) connections
      timeout: Optional timeout in seconds for git:// connections

    Returns:
      Tuple with client instance and relative path.

    """
    if config is not None:
        location = apply_instead_of(config, location, push=(operation == "push"))

    # First, try to parse it as a URL
    try:
        return _get_transport_and_path_from_url(
            location,
            config=config,
            operation=operation,
            thin_packs=thin_packs,
            report_activity=report_activity,
            quiet=quiet,
            include_tags=include_tags,
            username=username,
            password=password,
            key_filename=key_filename,
            ssh_command=ssh_command,
            pool_manager=pool_manager,
            timeout=timeout,
        )
    except ValueError:
        pass

    if sys.platform == "win32" and location[0].isalpha() and location[1:3] == ":\\":
        # Windows local path - but check if it's a bundle file first
        if BundleClient._is_bundle_file(location):
            return BundleClient(
                thin_packs=thin_packs,
                report_activity=report_activity,
                quiet=quiet,
                include_tags=include_tags,
            ), location
        return default_local_git_client_cls(
            thin_packs=thin_packs,
            report_activity=report_activity,
            quiet=quiet,
            include_tags=include_tags,
        ), location

    try:
        (rsync_username, hostname, path) = parse_rsync_url(location)
    except ValueError:
        # Check if it's a bundle file before assuming it's a local path
        if BundleClient._is_bundle_file(location):
            return BundleClient(
                thin_packs=thin_packs,
                report_activity=report_activity,
                quiet=quiet,
                include_tags=include_tags,
            ), location
        # Otherwise, assume it's a local path.
        return default_local_git_client_cls(
            thin_packs=thin_packs,
            report_activity=report_activity,
            quiet=quiet,
            include_tags=include_tags,
        ), location
    else:
        return SSHGitClient(
            hostname,
            username=rsync_username or username,
            config=config,
            password=password,
            key_filename=key_filename,
            ssh_command=ssh_command,
            thin_packs=thin_packs,
            report_activity=report_activity,
            quiet=quiet,
            include_tags=include_tags,
        ), path


class TransportNotAllowed(Exception):
    """Raised when the transport for a location is forbidden by policy."""

    def __init__(self, protocol: str) -> None:
        """Initialize TransportNotAllowed.

        Args:
          protocol: Name of the forbidden transport protocol
        """
        self.protocol = protocol
        super().__init__(f"transport '{protocol}' not allowed")


def _transport_protocol(client: GitClient) -> str:
    """Return the name used in ``protocol.<name>.allow`` for a client."""
    if isinstance(client, TCPGitClient):
        return "git"
    if isinstance(client, SSHGitClient):
        return "ssh"
    if isinstance(client, AbstractHttpGitClient):
        return urlparse(client._base_url).scheme
    return "file"


def check_transport_allowed(
    client: GitClient,
    config: Config | None = None,
    from_user: bool = True,
) -> None:
    """Check that the transport protocol used by a client is allowed.

    ``protocol.<name>.allow`` takes precedence over ``protocol.allow``.
    ``always`` permits the transport, ``never`` refuses it and ``user``
    permits it only when the transport was initiated by the user. The
    default is ``always`` for http, https, git and ssh, and ``user`` for
    everything else, notably the file transport.

    Args:
      client: Client as returned by get_transport_and_path
      config: Optional config to read protocol.*.allow settings from
      from_user: Whether this transport was directly initiated by the
        user (e.g. a URL they passed to clone) rather than by dulwich
        itself (e.g. a submodule URL read from .gitmodules)

    Raises:
      TransportNotAllowed: If policy forbids using this transport
    """
    protocol = _transport_protocol(client)
    policy = None
    if config is not None:
        for section in ((b"protocol", protocol.encode("ascii")), (b"protocol",)):
            try:
                policy = config.get(section, b"allow")
                break
            except KeyError:
                pass
    if policy is None:
        policy = b"always" if protocol in ("http", "https", "git", "ssh") else b"user"
    policy = policy.lower()
    if policy == b"always":
        return
    if policy == b"never":
        raise TransportNotAllowed(protocol)
    if policy == b"user":
        if not from_user:
            raise TransportNotAllowed(protocol)
        return
    raise ValueError(f"unknown value for config protocol.allow: {policy.decode()!r}")


DEFAULT_GIT_CREDENTIALS_PATHS = [
    os.path.expanduser("~/.git-credentials"),
    get_xdg_config_home_path("git", "credentials"),
]


def get_credentials_from_store(
    scheme: str,
    hostname: str,
    username: str | None = None,
    fnames: list[str] = DEFAULT_GIT_CREDENTIALS_PATHS,
) -> Iterator[tuple[str, str]]:
    """Read credentials from a Git credential store."""
    for fname in fnames:
        try:
            with open(fname, "rb") as f:
                for line in f:
                    line_str = line.strip().decode("utf-8")
                    parsed_line = urlparse(line_str)
                    if (
                        parsed_line.scheme == scheme
                        and parsed_line.hostname == hostname
                        and (username is None or parsed_line.username == username)
                    ):
                        if parsed_line.username and parsed_line.password:
                            yield parsed_line.username, parsed_line.password
        except FileNotFoundError:
            # If the file doesn't exist, try the next one.
            continue
