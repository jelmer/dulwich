# test_client.py -- Tests for the git protocol, client side
# Copyright (C) 2009 Jelmer Vernooij <jelmer@jelmer.uk>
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

import base64
import hashlib
import logging
import os
import shutil
import socket
import stat
import sys
import tempfile
import threading
import time
import warnings
import zlib
from http.server import BaseHTTPRequestHandler, HTTPServer
from io import BytesIO
from struct import pack
from typing import NoReturn
from unittest.mock import MagicMock, Mock, patch
from urllib.parse import quote as urlquote
from urllib.parse import unquote, urlparse

import dulwich
from dulwich import client, errors
from dulwich.bundle import create_bundle_from_repo, write_bundle
from dulwich.client import (
    _MAX_REDIRECTS,
    MAX_IN_VAIN,
    AuthCallbackPoolManager,
    BundleClient,
    FetchPackResult,
    HttpGitClient,
    InvalidWants,
    LocalGitClient,
    PackDataProgressWrapper,
    PLinkSSHVendor,
    ReportStatusParser,
    SSHGitClient,
    StrangeHostname,
    SubprocessSSHVendor,
    TCPGitClient,
    TraditionalGitClient,
    TransportNotAllowed,
    Urllib3HttpGitClient,
    _buffer_or_stream,
    _download_packfile_from_uri,
    _extract_symrefs_and_agent,
    _handle_upload_pack_head,
    _handle_upload_pack_tail,
    _read_shallow_updates,
    _read_shallow_updates_v2,
    _read_side_band64k_data,
    _remote_error_from_stderr,
    _win32_url_to_path,
    build_fetch_request_v2,
    build_ls_refs_request_v2,
    check_transport_allowed,
    check_wants,
    default_urllib3_manager,
    default_user_agent_string,
    get_credentials_from_store,
    get_transport_and_path,
    get_transport_and_path_from_url,
    parse_rsync_url,
)
from dulwich.config import ConfigDict, ConfigFile
from dulwich.errors import GitProtocolError, HangupException, SendPackError
from dulwich.index import InvalidPathError
from dulwich.object_format import DEFAULT_OBJECT_FORMAT
from dulwich.objects import ZERO_SHA, Blob, Commit, Tree
from dulwich.pack import (
    pack_objects_to_data,
    verify_and_read,
    write_pack_data,
    write_pack_objects,
)
from dulwich.protocol import (
    CAPABILITY_SIDE_BAND_64K,
    DEFAULT_GIT_PROTOCOL_VERSION_FETCH,
    SIDE_BAND_CHANNEL_DATA,
    SIDE_BAND_CHANNEL_FATAL,
    SIDE_BAND_CHANNEL_PROGRESS,
    TCP_GIT_PORT,
    Protocol,
    agent_string,
    pkt_line,
)
from dulwich.repo import MemoryRepo, Repo
from dulwich.tests.utils import open_repo, setup_warning_catcher, tear_down_repo

from . import TestCase, skipIf


class DeprecatedReexportTests(TestCase):
    def test_bundle_uri_aliases(self) -> None:
        from dulwich import bundle_uri

        for name in ("BundleList", "fetch_bundle_uri", "parse_bundle_list"):
            with self.subTest(name):
                with self.assertWarns(DeprecationWarning):
                    obj = getattr(client, name)
                self.assertIs(getattr(bundle_uri, name), obj)


class SidebandSanitizationTests(TestCase):
    """Tests for terminal-control filtering on sideband progress/fatal data."""

    def _pkt(self, chan: int, data: bytes) -> bytes:
        return bytes([chan]) + data

    def test_progress_strips_ansi(self) -> None:
        payload = b"progress\x1b[2J\x1b]0;hacked\x07 90%"
        pkts = [self._pkt(SIDE_BAND_CHANNEL_PROGRESS, payload)]
        result = list(_read_side_band64k_data(pkts))
        self.assertEqual(
            result,
            [(SIDE_BAND_CHANNEL_PROGRESS, b"progress?[2J?]0;hacked? 90%")],
        )

    def test_fatal_strips_ansi(self) -> None:
        pkts = [self._pkt(SIDE_BAND_CHANNEL_FATAL, b"nope\x1b[31mred")]
        result = list(_read_side_band64k_data(pkts))
        self.assertEqual(result, [(SIDE_BAND_CHANNEL_FATAL, b"nope?[31mred")])

    def test_data_channel_untouched(self) -> None:
        # Pack data on channel 1 is binary; it must not be rewritten.
        payload = b"\x1b\x00\x01\x02binary"
        pkts = [self._pkt(SIDE_BAND_CHANNEL_DATA, payload)]
        result = list(_read_side_band64k_data(pkts))
        self.assertEqual(result, [(SIDE_BAND_CHANNEL_DATA, payload)])

    def test_progress_keeps_cr_lf_bs_tab(self) -> None:
        payload = b"line1\n\rprogress\t50%\x08\x08\x0875%"
        pkts = [self._pkt(SIDE_BAND_CHANNEL_PROGRESS, payload)]
        result = list(_read_side_band64k_data(pkts))
        self.assertEqual(result, [(SIDE_BAND_CHANNEL_PROGRESS, payload)])

    def test_text_channels_keep_utf8_and_filter_controls(self) -> None:
        message = "remote: café.txt, résumé.txt, 日.txt, 😀.txt"
        payload = (message + "\x1b\x7f\u009b").encode("utf-8") + b"\x9b\xff\n"
        expected = message.encode("utf-8") + b"?????\n"
        for channel in (SIDE_BAND_CHANNEL_PROGRESS, SIDE_BAND_CHANNEL_FATAL):
            with self.subTest(channel=channel):
                result = list(_read_side_band64k_data([self._pkt(channel, payload)]))
                self.assertEqual(result, [(channel, expected)])


class DummyClient(TraditionalGitClient):
    def __init__(self, can_read, read, write) -> None:
        self.can_read = can_read
        self.read = read
        self.write = write
        TraditionalGitClient.__init__(self)

    def _connect(self, service, path, protocol_version=None):
        return Protocol(self.read, self.write), self.can_read, None


class DummyPopen:
    def __init__(self, *args, **kwards) -> None:
        self.stdin = BytesIO(b"stdin")
        self.stdout = BytesIO(b"stdout")
        self.stderr = BytesIO(b"stderr")
        self.returncode = 0
        self.args = args
        self.kwargs = kwards

    def communicate(self, *args, **kwards):
        return ("Running", "")

    def wait(self, *args, **kwards) -> bool:
        return False


class CountingGraphWalker:
    """Graph walker yielding a bounded stream of synthetic shas."""

    def __init__(self, limit=None) -> None:
        self.count = 0
        self.limit = limit
        self.acked: list[bytes] = []

    @staticmethod
    def sha(count):
        return f"{count:040x}".encode("ascii")

    def __next__(self):
        self.count += 1
        if self.limit is not None and self.count > self.limit:
            return None
        return self.sha(self.count)

    def ack(self, sha):
        self.acked.append(sha)


# TODO(durin42): add unit-level tests of GitClient
class GitClientTests(TestCase):
    def setUp(self) -> None:
        super().setUp()
        self.rout = BytesIO()
        self.rin = BytesIO()
        self.client = DummyClient(lambda x: True, self.rin.read, self.rout.write)

    def test_caps(self) -> None:
        agent_cap = "agent=dulwich/{}.{}.{}".format(*dulwich.__version__).encode(
            "ascii"
        )
        self.assertEqual(
            {
                b"multi_ack",
                b"side-band-64k",
                b"ofs-delta",
                b"thin-pack",
                b"multi_ack_detailed",
                b"shallow",
                agent_cap,
            },
            set(self.client._fetch_capabilities),
        )
        self.assertEqual(
            {
                b"atomic",
                b"delete-refs",
                b"ofs-delta",
                b"push-options",
                b"report-status",
                b"side-band-64k",
                agent_cap,
            },
            set(self.client._send_capabilities),
        )

    def test_archive_ack(self) -> None:
        self.rin.write(b"0009NACK\n0000")
        self.rin.seek(0)
        self.client.archive(b"bla", b"HEAD", None, None)
        self.assertEqual(self.rout.getvalue(), b"0011argument HEAD0000")

    def test_fetch_empty(self) -> None:
        self.rin.write(b"0000")
        self.rin.seek(0)

        def check_heads(heads, **kwargs):
            self.assertEqual(heads, {})
            return []

        ret = self.client.fetch_pack(b"/", check_heads, None, None)
        self.assertEqual({}, ret.refs)
        self.assertEqual({}, ret.symrefs)

    def test_fetch_pack_ignores_magic_ref(self) -> None:
        self.rin.write(
            b"00000000000000000000000000000000000000000000 capabilities^{}"
            b"\x00 multi_ack "
            b"thin-pack side-band side-band-64k ofs-delta shallow no-progress "
            b"include-tag\n"
            b"0000"
        )
        self.rin.seek(0)

        def check_heads(heads, **kwargs):
            self.assertEqual({}, heads)
            return []

        ret = self.client.fetch_pack(b"bla", check_heads, None, None, None)
        self.assertEqual({}, ret.refs)
        self.assertEqual({}, ret.symrefs)
        self.assertEqual(self.rout.getvalue(), b"0000")

    def test_fetch_pack_none(self) -> None:
        self.rin.write(
            b"008855dcc6bf963f922e1ed5c4bbaaefcfacef57b1d7 HEAD\x00multi_ack "
            b"thin-pack side-band side-band-64k ofs-delta shallow no-progress "
            b"include-tag\n"
            b"0000"
        )
        self.rin.seek(0)
        ret = self.client.fetch_pack(
            b"bla", lambda heads, depth=None: [], None, None, None
        )
        self.assertEqual(
            {b"HEAD": b"55dcc6bf963f922e1ed5c4bbaaefcfacef57b1d7"}, ret.refs
        )
        self.assertEqual({}, ret.symrefs)
        self.assertEqual(self.rout.getvalue(), b"0000")

    def test_handle_upload_pack_head_deepen_since(self) -> None:
        # Test that deepen-since command is properly sent

        self.rin.write(b"0008NAK\n0000")
        self.rin.seek(0)

        class DummyGraphWalker:
            def __iter__(self):
                return self

            def __next__(self):
                return None

        proto = Protocol(self.rin.read, self.rout.write)
        capabilities = [b"shallow", b"deepen-since"]
        wants = [b"55dcc6bf963f922e1ed5c4bbaaefcfacef57b1d7"]
        graph_walker = DummyGraphWalker()

        _handle_upload_pack_head(
            proto=proto,
            capabilities=capabilities,
            graph_walker=graph_walker,
            wants=wants,
            can_read=None,
            depth=None,
            protocol_version=0,
            shallow_since="2023-01-01T00:00:00Z",
        )

        # Verify the deepen-since command was sent
        output = self.rout.getvalue()
        self.assertIn(b"deepen-since 2023-01-01T00:00:00Z\n", output)

    def test_handle_upload_pack_head_deepen_not(self) -> None:
        # Test that deepen-not command is properly sent

        self.rin.write(b"0008NAK\n0000")
        self.rin.seek(0)

        class DummyGraphWalker:
            def __iter__(self):
                return self

            def __next__(self):
                return None

        proto = Protocol(self.rin.read, self.rout.write)
        capabilities = [b"shallow", b"deepen-not"]
        wants = [b"55dcc6bf963f922e1ed5c4bbaaefcfacef57b1d7"]
        graph_walker = DummyGraphWalker()

        _handle_upload_pack_head(
            proto=proto,
            capabilities=capabilities,
            graph_walker=graph_walker,
            wants=wants,
            can_read=None,
            depth=None,
            protocol_version=0,
            shallow_exclude=["refs/heads/excluded"],
        )

        # Verify the deepen-not command was sent
        output = self.rout.getvalue()
        self.assertIn(b"deepen-not refs/heads/excluded\n", output)

    def test_handle_upload_pack_head_deepen_not_multiple(self) -> None:
        # Test that multiple deepen-not commands are properly sent

        self.rin.write(b"0008NAK\n0000")
        self.rin.seek(0)

        class DummyGraphWalker:
            def __iter__(self):
                return self

            def __next__(self):
                return None

        proto = Protocol(self.rin.read, self.rout.write)
        capabilities = [b"shallow", b"deepen-not"]
        wants = [b"55dcc6bf963f922e1ed5c4bbaaefcfacef57b1d7"]
        graph_walker = DummyGraphWalker()

        _handle_upload_pack_head(
            proto=proto,
            capabilities=capabilities,
            graph_walker=graph_walker,
            wants=wants,
            can_read=None,
            depth=None,
            protocol_version=0,
            shallow_exclude=["refs/heads/excluded1", "refs/heads/excluded2"],
        )

        # Verify both deepen-not commands were sent
        output = self.rout.getvalue()
        self.assertIn(b"deepen-not refs/heads/excluded1\n", output)
        self.assertIn(b"deepen-not refs/heads/excluded2\n", output)

    def test_handle_upload_pack_head_deepen_since_and_not(self) -> None:
        # Test that deepen-since and deepen-not can be used together

        self.rin.write(b"0008NAK\n0000")
        self.rin.seek(0)

        class DummyGraphWalker:
            def __iter__(self):
                return self

            def __next__(self):
                return None

        proto = Protocol(self.rin.read, self.rout.write)
        capabilities = [b"shallow", b"deepen-since", b"deepen-not"]
        wants = [b"55dcc6bf963f922e1ed5c4bbaaefcfacef57b1d7"]
        graph_walker = DummyGraphWalker()

        _handle_upload_pack_head(
            proto=proto,
            capabilities=capabilities,
            graph_walker=graph_walker,
            wants=wants,
            can_read=None,
            depth=None,
            protocol_version=0,
            shallow_since="2023-01-01T00:00:00Z",
            shallow_exclude=["refs/heads/excluded"],
        )

        # Verify both deepen-since and deepen-not commands were sent
        output = self.rout.getvalue()
        self.assertIn(b"deepen-since 2023-01-01T00:00:00Z\n", output)
        self.assertIn(b"deepen-not refs/heads/excluded\n", output)

    def test_handle_upload_pack_head_shallow_client_v2(self) -> None:
        # A shallow client fetching without a depth change still gets a
        # shallow-info section in protocol v2. It has to be consumed here so
        # the packfile section that follows is not misread as empty (#2478).
        self.rin.write(pkt_line(b"shallow-info\n") + b"0001" + pkt_line(b"packfile\n"))
        self.rin.seek(0)

        class DummyGraphWalker:
            def __init__(self) -> None:
                self.shallow = {b"2f3dc7a53fb752a6961d3a56683df46d4d3bf262"}

            def __iter__(self):
                return self

            def __next__(self):
                return None

        proto = Protocol(self.rin.read, self.rout.write)
        (new_shallow, new_unshallow) = _handle_upload_pack_head(
            proto=proto,
            capabilities=[b"fetch=shallow"],
            graph_walker=DummyGraphWalker(),
            wants=[b"55dcc6bf963f922e1ed5c4bbaaefcfacef57b1d7"],
            can_read=lambda: False,
            depth=None,
            protocol_version=2,
        )
        self.assertEqual(set(), new_shallow)
        self.assertEqual(set(), new_unshallow)
        # The packfile section header is left for _handle_upload_pack_tail.
        self.assertEqual(b"packfile\n", proto.read_pkt_line())

    def test_handle_upload_pack_head_stateless_bounds_haves(self) -> None:
        # Stateless transports cannot receive ACKs while building the request.
        proto = Protocol(self.rin.read, self.rout.write)
        _handle_upload_pack_head(
            proto=proto,
            capabilities=[b"multi_ack"],
            graph_walker=CountingGraphWalker(),
            wants=[b"55dcc6bf963f922e1ed5c4bbaaefcfacef57b1d7"],
            can_read=None,
            depth=None,
            protocol_version=0,
        )

        output = self.rout.getvalue()
        self.assertEqual(MAX_IN_VAIN, output.count(b"have "))
        self.assertTrue(output.endswith(b"0009done\n"))

    def test_handle_upload_pack_head_no_ack_sends_all_haves(self) -> None:
        # A readable connection waits for the first ACK before applying the limit.
        num_haves = MAX_IN_VAIN + 44
        proto = Protocol(self.rin.read, self.rout.write)
        _handle_upload_pack_head(
            proto=proto,
            capabilities=[b"multi_ack"],
            graph_walker=CountingGraphWalker(limit=num_haves),
            wants=[b"55dcc6bf963f922e1ed5c4bbaaefcfacef57b1d7"],
            can_read=lambda: False,
            depth=None,
            protocol_version=0,
        )

        output = self.rout.getvalue()
        self.assertEqual(num_haves, output.count(b"have "))

    def test_handle_upload_pack_head_gives_up_after_ack(self) -> None:
        # Stop after MAX_IN_VAIN more haves without an ACK.
        first_sha = CountingGraphWalker.sha(1)
        self.rin.write(pkt_line(b"ACK " + first_sha + b" continue\n"))
        self.rin.seek(0)

        reads = iter([True])
        proto = Protocol(self.rin.read, self.rout.write)
        graph_walker = CountingGraphWalker()
        _handle_upload_pack_head(
            proto=proto,
            capabilities=[b"multi_ack"],
            graph_walker=graph_walker,
            wants=[b"55dcc6bf963f922e1ed5c4bbaaefcfacef57b1d7"],
            can_read=lambda: next(reads, False),
            depth=None,
            protocol_version=0,
        )

        self.assertEqual([first_sha], graph_walker.acked)
        output = self.rout.getvalue()
        self.assertEqual(1 + MAX_IN_VAIN, output.count(b"have "))

    def test_send_pack_no_sideband64k_with_update_ref_error(self) -> None:
        # No side-bank-64k reported by server shouldn't try to parse
        # side band data
        pkts = [
            b"55dcc6bf963f922e1ed5c4bbaaefcfacef57b1d7 capabilities^{}"
            b"\x00 report-status delete-refs ofs-delta\n",
            b"",
            b"unpack ok",
            b"ng refs/foo/bar pre-receive hook declined",
            b"",
        ]
        for pkt in pkts:
            if pkt == b"":
                self.rin.write(b"0000")
            else:
                self.rin.write(("%04x" % (len(pkt) + 4)).encode("ascii") + pkt)
        self.rin.seek(0)

        tree = Tree()
        commit = Commit()
        commit.tree = tree
        commit.parents = []
        commit.author = commit.committer = b"test user"
        commit.commit_time = commit.author_time = 1174773719
        commit.commit_timezone = commit.author_timezone = 0
        commit.encoding = b"UTF-8"
        commit.message = b"test message"

        def update_refs(refs):
            return {
                b"refs/foo/bar": commit.id,
            }

        def generate_pack_data(have, want, *, ofs_delta=False, progress=None):
            return pack_objects_to_data(
                [
                    (commit, None),
                    (tree, b""),
                ]
            )

        result = self.client.send_pack("blah", update_refs, generate_pack_data)
        self.assertEqual(
            {b"refs/foo/bar": "pre-receive hook declined"}, result.ref_status
        )
        self.assertEqual({b"refs/foo/bar": commit.id}, result.refs)

    def test_send_pack_none(self) -> None:
        # Set ref to current value
        self.rin.write(
            b"0078310ca9477129b8586fa2afc779c1f57cf64bba6c "
            b"refs/heads/master\x00 report-status delete-refs "
            b"side-band-64k quiet ofs-delta\n"
            b"0000"
        )
        self.rin.seek(0)

        def update_refs(refs):
            return {b"refs/heads/master": b"310ca9477129b8586fa2afc779c1f57cf64bba6c"}

        def generate_pack_data(have, want, *, ofs_delta=False, progress=None):
            return 0, []

        self.client.send_pack(b"/", update_refs, generate_pack_data)
        self.assertEqual(self.rout.getvalue(), b"0000")

    def test_send_pack_keep_and_delete(self) -> None:
        self.rin.write(
            b"0063310ca9477129b8586fa2afc779c1f57cf64bba6c "
            b"refs/heads/master\x00report-status delete-refs ofs-delta\n"
            b"003f310ca9477129b8586fa2afc779c1f57cf64bba6c refs/heads/keepme\n"
            b"0000000eunpack ok\n"
            b"0019ok refs/heads/master\n"
            b"0000"
        )
        self.rin.seek(0)

        def update_refs(refs):
            return {b"refs/heads/master": ZERO_SHA}

        def generate_pack_data(have, want, *, ofs_delta=False, progress=None):
            return 0, []

        self.client.send_pack(b"/", update_refs, generate_pack_data)
        self.assertEqual(
            self.rout.getvalue(),
            b"008b310ca9477129b8586fa2afc779c1f57cf64bba6c "
            b"0000000000000000000000000000000000000000 "
            b"refs/heads/master\x00delete-refs ofs-delta report-status0000",
        )

    def test_send_pack_delete_only(self) -> None:
        self.rin.write(
            b"0063310ca9477129b8586fa2afc779c1f57cf64bba6c "
            b"refs/heads/master\x00report-status delete-refs ofs-delta\n"
            b"0000000eunpack ok\n"
            b"0019ok refs/heads/master\n"
            b"0000"
        )
        self.rin.seek(0)

        def update_refs(refs):
            return {b"refs/heads/master": ZERO_SHA}

        def generate_pack_data(have, want, *, ofs_delta=False, progress=None):
            return 0, []

        self.client.send_pack(b"/", update_refs, generate_pack_data)
        self.assertEqual(
            self.rout.getvalue(),
            b"008b310ca9477129b8586fa2afc779c1f57cf64bba6c "
            b"0000000000000000000000000000000000000000 "
            b"refs/heads/master\x00delete-refs ofs-delta report-status0000",
        )

    def test_send_pack_new_ref_only(self) -> None:
        self.rin.write(
            b"0063310ca9477129b8586fa2afc779c1f57cf64bba6c "
            b"refs/heads/master\x00report-status delete-refs ofs-delta\n"
            b"0000000eunpack ok\n"
            b"0019ok refs/heads/blah12\n"
            b"0000"
        )
        self.rin.seek(0)

        def update_refs(refs):
            return {
                b"refs/heads/blah12": b"310ca9477129b8586fa2afc779c1f57cf64bba6c",
                b"refs/heads/master": b"310ca9477129b8586fa2afc779c1f57cf64bba6c",
            }

        def generate_pack_data(have, want, *, ofs_delta=False, progress=None):
            return 0, []

        f = BytesIO()
        write_pack_objects(f.write, [], object_format=DEFAULT_OBJECT_FORMAT)
        self.client.send_pack("/", update_refs, generate_pack_data)
        self.assertEqual(
            self.rout.getvalue(),
            b"008b0000000000000000000000000000000000000000 "
            b"310ca9477129b8586fa2afc779c1f57cf64bba6c "
            b"refs/heads/blah12\x00delete-refs ofs-delta report-status0000"
            + f.getvalue(),
        )

    def test_send_pack_new_ref(self) -> None:
        self.rin.write(
            b"0064310ca9477129b8586fa2afc779c1f57cf64bba6c "
            b"refs/heads/master\x00 report-status delete-refs ofs-delta\n"
            b"0000000eunpack ok\n"
            b"0019ok refs/heads/blah12\n"
            b"0000"
        )
        self.rin.seek(0)

        tree = Tree()
        commit = Commit()
        commit.tree = tree
        commit.parents = []
        commit.author = commit.committer = b"test user"
        commit.commit_time = commit.author_time = 1174773719
        commit.commit_timezone = commit.author_timezone = 0
        commit.encoding = b"UTF-8"
        commit.message = b"test message"

        def update_refs(refs):
            return {
                b"refs/heads/blah12": commit.id,
                b"refs/heads/master": b"310ca9477129b8586fa2afc779c1f57cf64bba6c",
            }

        def generate_pack_data(have, want, *, ofs_delta=False, progress=None):
            return pack_objects_to_data(
                [
                    (commit, None),
                    (tree, b""),
                ]
            )

        f = BytesIO()
        count, records = generate_pack_data(None, None)
        write_pack_data(
            f.write, records, num_records=count, object_format=DEFAULT_OBJECT_FORMAT
        )
        self.client.send_pack(b"/", update_refs, generate_pack_data)
        self.assertEqual(
            self.rout.getvalue(),
            b"008b0000000000000000000000000000000000000000 "
            + commit.id
            + b" refs/heads/blah12\x00delete-refs ofs-delta report-status0000"
            + f.getvalue(),
        )

    def test_send_pack_no_deleteref_delete_only(self) -> None:
        pkts = [
            b"310ca9477129b8586fa2afc779c1f57cf64bba6c refs/heads/master"
            b"\x00 report-status ofs-delta\n",
            b"",
            b"",
        ]
        for pkt in pkts:
            if pkt == b"":
                self.rin.write(b"0000")
            else:
                self.rin.write(("%04x" % (len(pkt) + 4)).encode("ascii") + pkt)
        self.rin.seek(0)

        def update_refs(refs):
            return {b"refs/heads/master": ZERO_SHA}

        def generate_pack_data(have, want, *, ofs_delta=False, progress=None):
            return 0, []

        result = self.client.send_pack(b"/", update_refs, generate_pack_data)
        self.assertEqual(
            result.ref_status,
            {b"refs/heads/master": "remote does not support deleting refs"},
        )
        self.assertEqual(
            result.refs,
            {b"refs/heads/master": b"310ca9477129b8586fa2afc779c1f57cf64bba6c"},
        )
        self.assertEqual(self.rout.getvalue(), b"0000")

    def test_send_pack_with_push_options(self) -> None:
        # Server advertises push-options capability
        self.rin.write(
            b"0070310ca9477129b8586fa2afc779c1f57cf64bba6c "
            b"refs/heads/master\x00report-status delete-refs ofs-delta push-options\n"
            b"0000000eunpack ok\n"
            b"0019ok refs/heads/blah12\n"
            b"0000"
        )
        self.rin.seek(0)

        def update_refs(refs):
            return {
                b"refs/heads/blah12": b"310ca9477129b8586fa2afc779c1f57cf64bba6c",
                b"refs/heads/master": b"310ca9477129b8586fa2afc779c1f57cf64bba6c",
            }

        def generate_pack_data(have, want, *, ofs_delta=False, progress=None):
            return 0, []

        f = BytesIO()
        write_pack_objects(f.write, [], object_format=DEFAULT_OBJECT_FORMAT)
        self.client.send_pack(
            b"/",
            update_refs,
            generate_pack_data,
            push_options=[b"topic=my-feature", b"title=My PR"],
        )
        out = self.rout.getvalue()
        # Expected wire format:
        # - ref update command with capabilities (including push-options)
        # - flush-pkt (0000)
        # - push option pkt-lines (no trailing newline, per git protocol)
        # - flush-pkt (0000)
        # - pack data
        expected = (
            b"00980000000000000000000000000000000000000000 "
            b"310ca9477129b8586fa2afc779c1f57cf64bba6c "
            b"refs/heads/blah12\x00delete-refs ofs-delta push-options report-status"
            b"0000"
            b"0014topic=my-feature"
            b"000ftitle=My PR"
            b"0000"
        ) + f.getvalue()
        self.assertEqual(out, expected)

    def test_send_pack_atomic(self) -> None:
        # Server advertises atomic capability
        self.rin.write(
            b"006a310ca9477129b8586fa2afc779c1f57cf64bba6c "
            b"refs/heads/master\x00report-status delete-refs ofs-delta atomic\n"
            b"0000000eunpack ok\n"
            b"0019ok refs/heads/blah12\n"
            b"0000"
        )
        self.rin.seek(0)

        def update_refs(refs):
            return {
                b"refs/heads/blah12": b"310ca9477129b8586fa2afc779c1f57cf64bba6c",
                b"refs/heads/master": b"310ca9477129b8586fa2afc779c1f57cf64bba6c",
            }

        def generate_pack_data(have, want, *, ofs_delta=False, progress=None):
            return 0, []

        f = BytesIO()
        write_pack_objects(f.write, [], object_format=DEFAULT_OBJECT_FORMAT)
        self.client.send_pack(
            b"/",
            update_refs,
            generate_pack_data,
            atomic=True,
        )
        out = self.rout.getvalue()
        # The capabilities line should include "atomic"
        self.assertIn(b"atomic", out)

    def test_send_pack_atomic_not_supported(self) -> None:
        # Server does NOT advertise atomic capability
        self.rin.write(
            b"0063310ca9477129b8586fa2afc779c1f57cf64bba6c "
            b"refs/heads/master\x00report-status delete-refs ofs-delta\n"
            b"0000"
        )
        self.rin.seek(0)

        def update_refs(refs):
            return {
                b"refs/heads/master": b"310ca9477129b8586fa2afc779c1f57cf64bba6c",
            }

        def generate_pack_data(have, want, *, ofs_delta=False, progress=None):
            return 0, []

        self.assertRaises(
            GitProtocolError,
            self.client.send_pack,
            b"/",
            update_refs,
            generate_pack_data,
            atomic=True,
        )

    def test_read_pkt_refs_v1_error(self):
        with self.assertRaises(errors.GitProtocolError) as cm:
            client.read_pkt_refs_v1([b"ERR An error occurred on the git server"])
        self.assertEqual("An error occurred on the git server", str(cm.exception))

    def test_read_pkt_refs_v2_error(self):
        with self.assertRaises(errors.GitProtocolError) as cm:
            client.read_pkt_refs_v2([b"ERR An error occurred on the git server"])
        self.assertEqual("An error occurred on the git server", str(cm.exception))


class TestGetTransportAndPath(TestCase):
    def test_tcp(self) -> None:
        c, path = get_transport_and_path("git://foo.com/bar/baz")
        self.assertIsInstance(c, TCPGitClient)
        self.assertEqual("foo.com", c._host)
        self.assertEqual(TCP_GIT_PORT, c._port)
        self.assertEqual("/bar/baz", path)

    def test_tcp_port(self) -> None:
        c, path = get_transport_and_path("git://foo.com:1234/bar/baz")
        self.assertIsInstance(c, TCPGitClient)
        self.assertEqual("foo.com", c._host)
        self.assertEqual(1234, c._port)
        self.assertEqual("/bar/baz", path)

    def test_tcp_ipv6(self) -> None:
        c, path = get_transport_and_path("git://[::1]/bar/baz")
        self.assertIsInstance(c, TCPGitClient)
        self.assertEqual("::1", c._host)
        self.assertEqual(TCP_GIT_PORT, c._port)
        self.assertEqual("/bar/baz", path)

    def test_tcp_ipv6_port(self) -> None:
        c, path = get_transport_and_path("git://[2001:db8::1]:1234/bar/baz")
        self.assertIsInstance(c, TCPGitClient)
        self.assertEqual("2001:db8::1", c._host)
        self.assertEqual(1234, c._port)
        self.assertEqual("/bar/baz", path)

    def test_git_ssh_explicit(self) -> None:
        c, path = get_transport_and_path("git+ssh://foo.com/bar/baz")
        self.assertIsInstance(c, SSHGitClient)
        self.assertEqual("foo.com", c.host)
        self.assertEqual(None, c.port)
        self.assertEqual(None, c.username)
        self.assertEqual("/bar/baz", path)

    def test_ssh_explicit(self) -> None:
        c, path = get_transport_and_path("ssh://foo.com/bar/baz")
        self.assertIsInstance(c, SSHGitClient)
        self.assertEqual("foo.com", c.host)
        self.assertEqual(None, c.port)
        self.assertEqual(None, c.username)
        self.assertEqual("/bar/baz", path)

    def test_ssh_port_explicit(self) -> None:
        c, path = get_transport_and_path("git+ssh://foo.com:1234/bar/baz")
        self.assertIsInstance(c, SSHGitClient)
        self.assertEqual("foo.com", c.host)
        self.assertEqual(1234, c.port)
        self.assertEqual("/bar/baz", path)

    def test_username_and_port_explicit_unknown_scheme(self) -> None:
        c, path = get_transport_and_path("unknown://git@server:7999/dply/stuff.git")
        self.assertIsInstance(c, SSHGitClient)
        self.assertEqual("unknown", c.host)
        self.assertEqual("//git@server:7999/dply/stuff.git", path)

    def test_username_and_port_explicit(self) -> None:
        c, path = get_transport_and_path("ssh://git@server:7999/dply/stuff.git")
        self.assertIsInstance(c, SSHGitClient)
        self.assertEqual("git", c.username)
        self.assertEqual("server", c.host)
        self.assertEqual(7999, c.port)
        self.assertEqual("/dply/stuff.git", path)

    def test_ssh_abspath_doubleslash(self) -> None:
        c, path = get_transport_and_path("git+ssh://foo.com//bar/baz")
        self.assertIsInstance(c, SSHGitClient)
        self.assertEqual("foo.com", c.host)
        self.assertEqual(None, c.port)
        self.assertEqual(None, c.username)
        self.assertEqual("//bar/baz", path)

    def test_ssh_port(self) -> None:
        c, path = get_transport_and_path("git+ssh://foo.com:1234/bar/baz")
        self.assertIsInstance(c, SSHGitClient)
        self.assertEqual("foo.com", c.host)
        self.assertEqual(1234, c.port)
        self.assertEqual("/bar/baz", path)

    def test_ssh_implicit(self) -> None:
        c, path = get_transport_and_path("foo:/bar/baz")
        self.assertIsInstance(c, SSHGitClient)
        self.assertEqual("foo", c.host)
        self.assertEqual(None, c.port)
        self.assertEqual(None, c.username)
        self.assertEqual("/bar/baz", path)

    def test_ssh_host(self) -> None:
        c, path = get_transport_and_path("foo.com:/bar/baz")
        self.assertIsInstance(c, SSHGitClient)
        self.assertEqual("foo.com", c.host)
        self.assertEqual(None, c.port)
        self.assertEqual(None, c.username)
        self.assertEqual("/bar/baz", path)

    def test_ssh_user_host(self) -> None:
        c, path = get_transport_and_path("user@foo.com:/bar/baz")
        self.assertIsInstance(c, SSHGitClient)
        self.assertEqual("foo.com", c.host)
        self.assertEqual(None, c.port)
        self.assertEqual("user", c.username)
        self.assertEqual("/bar/baz", path)

    def test_ssh_relpath(self) -> None:
        c, path = get_transport_and_path("foo:bar/baz")
        self.assertIsInstance(c, SSHGitClient)
        self.assertEqual("foo", c.host)
        self.assertEqual(None, c.port)
        self.assertEqual(None, c.username)
        self.assertEqual("bar/baz", path)

    def test_ssh_host_relpath(self) -> None:
        c, path = get_transport_and_path("foo.com:bar/baz")
        self.assertIsInstance(c, SSHGitClient)
        self.assertEqual("foo.com", c.host)
        self.assertEqual(None, c.port)
        self.assertEqual(None, c.username)
        self.assertEqual("bar/baz", path)

    def test_ssh_user_host_relpath(self) -> None:
        c, path = get_transport_and_path("user@foo.com:bar/baz")
        self.assertIsInstance(c, SSHGitClient)
        self.assertEqual("foo.com", c.host)
        self.assertEqual(None, c.port)
        self.assertEqual("user", c.username)
        self.assertEqual("bar/baz", path)

    def test_local(self) -> None:
        c, path = get_transport_and_path("foo.bar/baz")
        self.assertIsInstance(c, LocalGitClient)
        self.assertEqual("foo.bar/baz", path)

    def test_ssh_with_config(self) -> None:
        # Test that core.sshCommand from config is passed to SSHGitClient

        config = ConfigDict()
        c, _path = get_transport_and_path(
            "ssh://git@github.com/user/repo.git", config=config
        )
        self.assertIsInstance(c, SSHGitClient)
        self.assertEqual(c.ssh_command, "ssh")  # Now defaults to "ssh"

        config.set((b"core",), b"sshCommand", b"custom-ssh -o CustomOption=yes")

        c, _path = get_transport_and_path(
            "ssh://git@github.com/user/repo.git", config=config
        )
        self.assertIsInstance(c, SSHGitClient)
        self.assertEqual("custom-ssh -o CustomOption=yes", c.ssh_command)

        # Test rsync-style URL also gets the config
        c, _path = get_transport_and_path("git@github.com:user/repo.git", config=config)
        self.assertIsInstance(c, SSHGitClient)
        self.assertEqual("custom-ssh -o CustomOption=yes", c.ssh_command)

    @skipIf(sys.platform != "win32", "Behaviour only happens on windows.")
    def test_local_abs_windows_path(self) -> None:
        c, path = get_transport_and_path("C:\\foo.bar\\baz")
        self.assertIsInstance(c, LocalGitClient)
        self.assertEqual("C:\\foo.bar\\baz", path)

    def test_error(self) -> None:
        # Need to use a known urlparse.uses_netloc URL scheme to get the
        # expected parsing of the URL on Python versions less than 2.6.5
        c, _path = get_transport_and_path("prospero://bar/baz")
        self.assertIsInstance(c, SSHGitClient)

    def test_http(self) -> None:
        url = "https://github.com/jelmer/dulwich"
        c, path = get_transport_and_path(url)
        self.assertIsInstance(c, HttpGitClient)
        self.assertEqual("/jelmer/dulwich", path)

    def test_http_auth(self) -> None:
        url = "https://user:passwd@github.com/jelmer/dulwich"

        c, path = get_transport_and_path(url)

        self.assertIsInstance(c, HttpGitClient)
        self.assertEqual("/jelmer/dulwich", path)
        self.assertEqual("user", c._username)
        self.assertEqual("passwd", c._password)

    def test_http_auth_with_username(self) -> None:
        url = "https://github.com/jelmer/dulwich"

        c, path = get_transport_and_path(url, username="user2", password="blah")

        self.assertIsInstance(c, HttpGitClient)
        self.assertEqual("/jelmer/dulwich", path)
        self.assertEqual("user2", c._username)
        self.assertEqual("blah", c._password)

    def test_http_auth_with_username_and_in_url(self) -> None:
        url = "https://user:passwd@github.com/jelmer/dulwich"

        c, path = get_transport_and_path(url, username="user2", password="blah")

        self.assertIsInstance(c, HttpGitClient)
        self.assertEqual("/jelmer/dulwich", path)
        # Explicitly provided credentials should override URL credentials
        self.assertEqual("user2", c._username)
        self.assertEqual("blah", c._password)

    def test_http_no_auth(self) -> None:
        url = "https://github.com/jelmer/dulwich"

        c, path = get_transport_and_path(url)

        self.assertIsInstance(c, HttpGitClient)
        self.assertEqual("/jelmer/dulwich", path)
        self.assertIs(None, c._username)
        self.assertIs(None, c._password)

    def test_ssh_with_key_filename_and_ssh_command(self) -> None:
        # Test that key_filename and ssh_command are passed through to SSHGitClient
        c, path = get_transport_and_path(
            "ssh://git@github.com/user/repo.git",
            key_filename="/path/to/id_rsa",
            ssh_command="custom-ssh -o StrictHostKeyChecking=no",
        )
        self.assertIsInstance(c, SSHGitClient)
        self.assertEqual("/user/repo.git", path)
        self.assertEqual("/path/to/id_rsa", c.key_filename)
        self.assertEqual("custom-ssh -o StrictHostKeyChecking=no", c.ssh_command)


class TestGetTransportAndPathFromUrl(TestCase):
    def test_tcp(self) -> None:
        c, path = get_transport_and_path_from_url("git://foo.com/bar/baz")
        self.assertIsInstance(c, TCPGitClient)
        self.assertEqual("foo.com", c._host)
        self.assertEqual(TCP_GIT_PORT, c._port)
        self.assertEqual("/bar/baz", path)

    def test_tcp_port(self) -> None:
        c, path = get_transport_and_path_from_url("git://foo.com:1234/bar/baz")
        self.assertIsInstance(c, TCPGitClient)
        self.assertEqual("foo.com", c._host)
        self.assertEqual(1234, c._port)
        self.assertEqual("/bar/baz", path)

    def test_ssh_explicit(self) -> None:
        c, path = get_transport_and_path_from_url("git+ssh://foo.com/bar/baz")
        self.assertIsInstance(c, SSHGitClient)
        self.assertEqual("foo.com", c.host)
        self.assertEqual(None, c.port)
        self.assertEqual(None, c.username)
        self.assertEqual("/bar/baz", path)

    def test_ssh_port_explicit(self) -> None:
        c, path = get_transport_and_path_from_url("git+ssh://foo.com:1234/bar/baz")
        self.assertIsInstance(c, SSHGitClient)
        self.assertEqual("foo.com", c.host)
        self.assertEqual(1234, c.port)
        self.assertEqual("/bar/baz", path)

    def test_ssh_homepath(self) -> None:
        c, path = get_transport_and_path_from_url("git+ssh://foo.com/~/bar/baz")
        self.assertIsInstance(c, SSHGitClient)
        self.assertEqual("foo.com", c.host)
        self.assertEqual(None, c.port)
        self.assertEqual(None, c.username)
        self.assertEqual("/~/bar/baz", path)

    def test_ssh_port_homepath(self) -> None:
        c, path = get_transport_and_path_from_url("git+ssh://foo.com:1234/~/bar/baz")
        self.assertIsInstance(c, SSHGitClient)
        self.assertEqual("foo.com", c.host)
        self.assertEqual(1234, c.port)
        self.assertEqual("/~/bar/baz", path)

    def test_ssh_host_relpath(self) -> None:
        self.assertRaises(
            ValueError, get_transport_and_path_from_url, "foo.com:bar/baz"
        )

    def test_ssh_user_host_relpath(self) -> None:
        self.assertRaises(
            ValueError, get_transport_and_path_from_url, "user@foo.com:bar/baz"
        )

    def test_local_path(self) -> None:
        self.assertRaises(ValueError, get_transport_and_path_from_url, "foo.bar/baz")

    def test_error(self) -> None:
        # Need to use a known urlparse.uses_netloc URL scheme to get the
        # expected parsing of the URL on Python versions less than 2.6.5
        self.assertRaises(
            ValueError, get_transport_and_path_from_url, "prospero://bar/baz"
        )

    def test_http(self) -> None:
        url = "https://github.com/jelmer/dulwich"
        c, path = get_transport_and_path_from_url(url)
        self.assertIsInstance(c, HttpGitClient)
        self.assertEqual("https://github.com", c.get_url(b"/"))
        self.assertEqual("/jelmer/dulwich", path)

    def test_http_port(self) -> None:
        url = "https://github.com:9090/jelmer/dulwich"
        c, path = get_transport_and_path_from_url(url)
        self.assertEqual("https://github.com:9090", c.get_url(b"/"))
        self.assertIsInstance(c, HttpGitClient)
        self.assertEqual("/jelmer/dulwich", path)

    @patch("os.name", "posix")
    @patch("sys.platform", "linux")
    def test_file(self) -> None:
        c, path = get_transport_and_path_from_url("file:///home/jelmer/foo")
        self.assertIsInstance(c, LocalGitClient)
        self.assertEqual("/home/jelmer/foo", path)

    def test_win32_url_to_path(self):
        def check(url, expected):
            parsed = urlparse(url)
            self.assertEqual(_win32_url_to_path(parsed), expected)

        check("file:C:/foo.bar/baz", "C:\\foo.bar\\baz")
        check("file:/C:/foo.bar/baz", "C:\\foo.bar\\baz")
        check("file://C:/foo.bar/baz", "C:\\foo.bar\\baz")
        check("file:///C:/foo.bar/baz", "C:\\foo.bar\\baz")

    @patch("os.name", "nt")
    @patch("sys.platform", "win32")
    def test_file_win(self) -> None:
        expected = "C:\\foo.bar\\baz"
        for file_url in [
            "file:C:/foo.bar/baz",
            "file:/C:/foo.bar/baz",
            "file://C:/foo.bar/baz",
            "file:///C:/foo.bar/baz",
        ]:
            c, path = get_transport_and_path(file_url)
            self.assertIsInstance(c, LocalGitClient)
            self.assertEqual(path, expected)

        for remote_url in [
            "file://host.example.com/C:/foo.bar/baz"
            "file://host.example.com/C:/foo.bar/baz"
            "file:////host.example/foo.bar/baz",
        ]:
            with self.assertRaises(NotImplementedError):
                c, path = get_transport_and_path(remote_url)


class TestSSHVendor:
    def __init__(self) -> None:
        self.host = None
        self.command = ""
        self.username = None
        self.port = None
        self.password = None
        self.key_filename = None

    def run_command(
        self,
        host,
        command,
        username=None,
        port=None,
        password=None,
        key_filename=None,
        ssh_command=None,
        protocol_version=None,
    ):
        self.host = host
        self.command = command
        self.username = username
        self.port = port
        self.password = password
        self.key_filename = key_filename
        self.ssh_command = ssh_command
        self.protocol_version = protocol_version

        class Subprocess:
            def read(self, *args):
                return None

            def write(self, *args):
                return None

            def close(self):
                pass

            def can_read(self):
                return None

        return Subprocess()


class SSHGitClientTests(TestCase):
    def setUp(self) -> None:
        super().setUp()

        self.server = TestSSHVendor()
        self.real_vendor = client.get_ssh_vendor
        client.get_ssh_vendor = lambda: self.server

        self.client = SSHGitClient("git.samba.org")

    def tearDown(self) -> None:
        super().tearDown()
        client.get_ssh_vendor = self.real_vendor

    def test_get_url(self) -> None:
        path = "/tmp/repo.git"
        c = SSHGitClient("git.samba.org")

        url = c.get_url(path)
        self.assertEqual("ssh://git.samba.org/tmp/repo.git", url)

    def test_get_url_with_username_and_port(self) -> None:
        path = "/tmp/repo.git"
        c = SSHGitClient("git.samba.org", port=2222, username="user")

        url = c.get_url(path)
        self.assertEqual("ssh://user@git.samba.org:2222/tmp/repo.git", url)

    def test_get_url_relative_path(self) -> None:
        # Relative paths, as used in scp-style URLs, are home directory
        # relative and must not be turned into absolute paths.
        c = SSHGitClient("git.samba.org", username="user")

        self.assertEqual(
            "ssh://user@git.samba.org/~/git/repo.git", c.get_url("git/repo.git")
        )

    def test_get_url_tilde_path(self) -> None:
        c = SSHGitClient("git.samba.org", username="user")

        self.assertEqual(
            "ssh://user@git.samba.org/~/git/repo.git", c.get_url("~/git/repo.git")
        )
        self.assertEqual(
            "ssh://user@git.samba.org/~other/git/repo.git",
            c.get_url("~other/git/repo.git"),
        )

    def test_default_command(self) -> None:
        self.assertEqual(b"git-upload-pack", self.client._get_cmd_path(b"upload-pack"))

    def test_alternative_command_path(self) -> None:
        self.client.alternative_paths[b"upload-pack"] = b"/usr/lib/git/git-upload-pack"
        self.assertEqual(
            b"/usr/lib/git/git-upload-pack",
            self.client._get_cmd_path(b"upload-pack"),
        )

    def test_alternative_command_path_spaces(self) -> None:
        self.client.alternative_paths[b"upload-pack"] = (
            b"/usr/lib/git/git-upload-pack -ibla"
        )
        self.assertEqual(
            b"/usr/lib/git/git-upload-pack -ibla",
            self.client._get_cmd_path(b"upload-pack"),
        )

    def test_connect(self) -> None:
        server = self.server
        client = self.client

        client.username = b"username"
        client.port = 1337

        proto, _, _ = client._connect(b"command", b"/path/to/repo")
        try:
            self.assertEqual(b"username", server.username)
            self.assertEqual(1337, server.port)
            self.assertEqual(b"git-command '/path/to/repo'", server.command)
        finally:
            proto.close()

        proto, _, _ = client._connect(b"relative-command", b"/~/path/to/repo")
        try:
            self.assertEqual(b"git-relative-command '~/path/to/repo'", server.command)
        finally:
            proto.close()

    def test_connect_escapes_quote_in_path(self) -> None:
        # A path containing a single quote must not be able to close the
        # quoting and have the remainder interpreted by the remote shell.
        server = self.server
        client = self.client

        proto, _, _ = client._connect(b"command", b"/repo'; touch pwned; '")
        try:
            self.assertEqual(
                b"git-command '/repo'\\''; touch pwned; '\\'''", server.command
            )
        finally:
            proto.close()

    def test_connect_always_quotes_path(self) -> None:
        # git's sq_quote() wraps the path in single quotes unconditionally,
        # even when it contains nothing a shell would treat specially. Servers
        # that parse the command themselves rather than passing it to a shell
        # (such as Bitbucket Server) reject the unquoted form. The expected
        # values below are what git itself sends for these URLs.
        server = self.server
        client = self.client

        proto, _, _ = client._connect(b"upload-pack", b"/some-project/some-repo.git")
        try:
            self.assertEqual(
                b"git-upload-pack '/some-project/some-repo.git'", server.command
            )
        finally:
            proto.close()

        proto, _, _ = client._connect(b"upload-pack", b"foo/bar.git")
        try:
            self.assertEqual(b"git-upload-pack 'foo/bar.git'", server.command)
        finally:
            proto.close()

    def test_ssh_command_precedence(self) -> None:
        # GIT_SSH / GIT_SSH_COMMAND are read in porcelain
        # (dulwich.porcelain._ssh_command_from_env); SSHGitClient itself should
        # not consult them. Setting the env var should have no effect when
        # no ssh_command parameter is passed.
        self.overrideEnv("GIT_SSH", "/path/to/ssh")
        self.overrideEnv("GIT_SSH_COMMAND", "/path/to/ssh -o Option=Value")
        test_client = SSHGitClient("git.samba.org")
        self.assertEqual(test_client.ssh_command, "ssh")

        test_client = SSHGitClient("git.samba.org", ssh_command="ssh -o Option1=Value1")
        self.assertEqual(test_client.ssh_command, "ssh -o Option1=Value1")

    def test_ssh_command_config(self) -> None:
        # Test core.sshCommand config setting. Env vars are read in porcelain,
        # so this test asserts the config / parameter precedence only.

        # No config, no ssh_command parameter - default to "ssh"
        test_client = SSHGitClient("git.samba.org")
        self.assertEqual(test_client.ssh_command, "ssh")

        # Config with core.sshCommand
        config = ConfigDict()
        config.set((b"core",), b"sshCommand", b"ssh -o StrictHostKeyChecking=no")
        test_client = SSHGitClient("git.samba.org", config=config)
        self.assertEqual(test_client.ssh_command, "ssh -o StrictHostKeyChecking=no")

        # ssh_command parameter takes precedence over config
        test_client = SSHGitClient(
            "git.samba.org", config=config, ssh_command="custom-ssh"
        )
        self.assertEqual(test_client.ssh_command, "custom-ssh")

        # Env vars set in the process do NOT override config at the library
        # layer - porcelain is responsible for translating them into an
        # explicit ssh_command argument.
        self.overrideEnv("GIT_SSH_COMMAND", "/usr/bin/ssh -v")
        test_client = SSHGitClient("git.samba.org", config=config)
        self.assertEqual(test_client.ssh_command, "ssh -o StrictHostKeyChecking=no")

    def test_ssh_kwargs_passed_to_vendor(self) -> None:
        # Test that ssh_command and other kwargs are actually passed to the SSH vendor
        server = self.server
        client = self.client

        # Set custom ssh_command
        client.ssh_command = "custom-ssh-wrapper.sh -o Option=Value"
        client.password = "test-password"
        client.key_filename = "/path/to/key"

        # Connect and verify all kwargs are passed through
        proto, _, _ = client._connect(b"upload-pack", b"/path/to/repo")
        self.addCleanup(proto.close)

        self.assertEqual(server.ssh_command, "custom-ssh-wrapper.sh -o Option=Value")
        self.assertEqual(server.password, "test-password")
        self.assertEqual(server.key_filename, "/path/to/key")


class ReportStatusParserTests(TestCase):
    def test_invalid_pack(self) -> None:
        parser = ReportStatusParser()
        parser.handle_packet(b"unpack error - foo bar")
        parser.handle_packet(b"ok refs/foo/bar")
        parser.handle_packet(None)
        self.assertRaises(SendPackError, list, parser.check())

    def test_update_refs_error(self) -> None:
        parser = ReportStatusParser()
        parser.handle_packet(b"unpack ok")
        parser.handle_packet(b"ng refs/foo/bar need to pull")
        parser.handle_packet(None)
        self.assertEqual([(b"refs/foo/bar", "need to pull")], list(parser.check()))

    def test_ok(self) -> None:
        parser = ReportStatusParser()
        parser.handle_packet(b"unpack ok")
        parser.handle_packet(b"ok refs/foo/bar")
        parser.handle_packet(None)
        self.assertEqual([(b"refs/foo/bar", None)], list(parser.check()))


class LocalGitClientTests(TestCase):
    def test_get_url(self) -> None:
        path = "/tmp/repo.git"
        c = LocalGitClient()

        url = c.get_url(path)
        self.assertEqual("file:///tmp/repo.git", url)

    def test_fetch_into_empty(self) -> None:
        c = LocalGitClient()
        target = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, target)
        t = Repo.init_bare(target)
        self.addCleanup(t.close)
        s = open_repo("a.git")
        self.addCleanup(tear_down_repo, s)
        self.assertEqual(s.get_refs(), c.fetch(s.path, t).refs)

    def test_clone(self) -> None:
        c = LocalGitClient()
        s = open_repo("a.git")
        self.addCleanup(tear_down_repo, s)
        target = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, target)
        result_repo = c.clone(s.path, target, mkdir=False)
        self.addCleanup(result_repo.close)
        expected = dict(s.get_refs())
        expected[b"refs/remotes/origin/HEAD"] = expected[b"HEAD"]
        expected[b"refs/remotes/origin/master"] = expected[b"refs/heads/master"]
        self.assertEqual(expected, result_repo.get_refs())

    def test_clone_origin_url(self) -> None:
        c = LocalGitClient()
        s = open_repo("a.git")
        self.addCleanup(tear_down_repo, s)
        target = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, target)
        result_repo = c.clone(
            s.path, target, mkdir=False, origin_url="user@host:repo.git"
        )
        self.addCleanup(result_repo.close)
        config = result_repo.get_config()
        self.assertEqual(
            b"user@host:repo.git", config.get((b"remote", b"origin"), b"url")
        )

    def test_git_client_clone_origin_url(self) -> None:
        class CustomGitClient(client.GitClient):
            def fetch(self, path, target, **kwargs):
                return FetchPackResult(
                    refs={}, symrefs={b"HEAD": b"refs/heads/master"}, agent=None
                )

            def get_url(self, path: str) -> str:
                return f"ssh://synthesized/{path}"

        c = CustomGitClient()
        target = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, target)
        result_repo = c.clone(
            "some/path",
            target,
            mkdir=False,
            origin_url="git@github.com:owner/repo.git",
            checkout=False,
        )
        self.addCleanup(result_repo.close)
        config = result_repo.get_config()
        self.assertEqual(
            b"git@github.com:owner/repo.git",
            config.get((b"remote", b"origin"), b"url"),
        )

    def test_clone_invalid_path_keeps_repo(self) -> None:
        # A tree entry with an invalid path aborts the checkout, but the
        # clone itself is kept (objects, refs and HEAD), matching git.
        source_path = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, source_path)
        source = Repo.init(source_path)
        self.addCleanup(source.close)
        blob = Blob.from_string(b"payload\n")
        tree = Tree()
        tree.add(b".git/config", stat.S_IFREG | 0o644, blob.id)
        commit = Commit()
        commit.tree = tree.id
        commit.author = commit.committer = b"Test <test@example.com>"
        commit.author_time = commit.commit_time = 0
        commit.author_timezone = commit.commit_timezone = 0
        commit.message = b"evil\n"
        source.object_store.add_objects([(blob, None), (tree, None), (commit, None)])
        source.refs[b"refs/heads/master"] = commit.id
        source.refs.set_symbolic_ref(b"HEAD", b"refs/heads/master")

        target = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, target)
        c = LocalGitClient()
        self.assertRaises(InvalidPathError, c.clone, source.path, target, mkdir=False)

        # The clone is preserved: HEAD resolves and the work tree is empty.
        with Repo(target) as cloned:
            self.assertEqual(commit.id, cloned.head())
        self.assertEqual([".git"], os.listdir(target))

    def test_clone_sha256_local(self) -> None:
        """Test that cloning a SHA-256 local repo creates a SHA-256 clone."""
        client = LocalGitClient()

        # Create a SHA-256 source repository
        source_path = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, source_path)
        source_repo = Repo.init(source_path, object_format="sha256")

        # Verify source is SHA-256
        self.assertEqual("sha256", source_repo.object_format.name)
        source_repo.close()

        # Clone the repository
        target_path = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, target_path)
        cloned_repo = client.clone(source_path, target_path, mkdir=False)
        self.addCleanup(cloned_repo.close)

        # Verify the clone uses SHA-256
        self.assertEqual("sha256", cloned_repo.object_format.name)

        # Verify the config has the correct objectformat extension
        config = cloned_repo.get_config()
        self.assertEqual(b"sha256", config.get((b"extensions",), b"objectformat"))

    def test_clone_sha1_local(self) -> None:
        """Test that cloning a SHA-1 local repo creates a SHA-1 clone."""
        client = LocalGitClient()

        # Create a SHA-1 source repository
        source_path = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, source_path)
        source_repo = Repo.init(source_path, object_format="sha1")

        # Verify source is SHA-1
        self.assertEqual("sha1", source_repo.object_format.name)
        source_repo.close()

        # Clone the repository
        target_path = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, target_path)
        cloned_repo = client.clone(source_path, target_path, mkdir=False)
        self.addCleanup(cloned_repo.close)

        # Verify the clone uses SHA-1
        self.assertEqual("sha1", cloned_repo.object_format.name)

    def test_fetch_empty(self) -> None:
        c = LocalGitClient()
        s = open_repo("a.git")
        self.addCleanup(tear_down_repo, s)
        out = BytesIO()
        walker = {}
        ret = c.fetch_pack(
            s.path,
            lambda heads, depth=None: [],
            graph_walker=walker,
            pack_data=out.write,
        )
        self.assertEqual(
            {
                b"HEAD": b"a90fa2d900a17e99b433217e988c4eb4a2e9a097",
                b"refs/heads/master": b"a90fa2d900a17e99b433217e988c4eb4a2e9a097",
                b"refs/tags/mytag": b"28237f4dc30d0d462658d6b937b08a0f0b6ef55a",
                b"refs/tags/mytag-packed": b"b0931cadc54336e78a1d980420e3268903b57a50",
            },
            ret.refs,
        )
        self.assertEqual({b"HEAD": b"refs/heads/master"}, ret.symrefs)
        self.assertEqual(
            b"PACK\x00\x00\x00\x02\x00\x00\x00\x00\x02\x9d\x08"
            b"\x82;\xd8\xa8\xea\xb5\x10\xadj\xc7\\\x82<\xfd>\xd3\x1e",
            out.getvalue(),
        )

    def test_fetch_pack_none(self) -> None:
        c = LocalGitClient()
        s = open_repo("a.git")
        self.addCleanup(tear_down_repo, s)
        out = BytesIO()
        walker = MemoryRepo().get_graph_walker()
        ret = c.fetch_pack(
            s.path,
            lambda heads, depth=None: [b"a90fa2d900a17e99b433217e988c4eb4a2e9a097"],
            graph_walker=walker,
            pack_data=out.write,
        )
        self.assertEqual({b"HEAD": b"refs/heads/master"}, ret.symrefs)
        self.assertEqual(
            {
                b"HEAD": b"a90fa2d900a17e99b433217e988c4eb4a2e9a097",
                b"refs/heads/master": b"a90fa2d900a17e99b433217e988c4eb4a2e9a097",
                b"refs/tags/mytag": b"28237f4dc30d0d462658d6b937b08a0f0b6ef55a",
                b"refs/tags/mytag-packed": b"b0931cadc54336e78a1d980420e3268903b57a50",
            },
            ret.refs,
        )
        # Hardcoding is not ideal, but we'll fix that some other day..
        self.assertTrue(
            out.getvalue().startswith(b"PACK\x00\x00\x00\x02\x00\x00\x00\x07")
        )

    def test_send_pack_without_changes(self) -> None:
        local = open_repo("a.git")
        self.addCleanup(tear_down_repo, local)

        target = open_repo("a.git")
        self.addCleanup(tear_down_repo, target)

        self.send_and_verify(b"master", local, target)

    def test_send_pack_with_changes(self) -> None:
        local = open_repo("a.git")
        self.addCleanup(tear_down_repo, local)

        target_path = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, target_path)
        with Repo.init_bare(target_path) as target:
            self.send_and_verify(b"master", local, target)

    def test_get_refs(self) -> None:
        local = open_repo("refs.git")
        self.addCleanup(tear_down_repo, local)

        client = LocalGitClient()
        result = client.get_refs(local.path)
        self.assertDictEqual(local.refs.as_dict(), result.refs)
        # Check that symrefs are detected correctly
        self.assertIn(b"HEAD", result.symrefs)

    def test_fetch_object_format_mismatch_sha256_to_sha1(self) -> None:
        """Test that fetching from SHA-256 to non-empty SHA-1 repository fails."""
        client = LocalGitClient()

        # Create SHA-256 source repository
        sha256_path = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, sha256_path)
        sha256_repo = Repo.init(sha256_path, object_format="sha256")
        self.addCleanup(sha256_repo.close)

        # Create SHA-1 target repository with an object (so it can't be auto-changed)
        sha1_path = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, sha1_path)
        sha1_repo = Repo.init(sha1_path, object_format="sha1")
        self.addCleanup(sha1_repo.close)

        # Add an object to make the repo non-empty
        blob = Blob.from_string(b"test content")
        sha1_repo.object_store.add_object(blob)

        # Attempt to fetch should raise AssertionError (repo not empty)
        with self.assertRaises(AssertionError) as cm:
            client.fetch(sha256_path, sha1_repo)

        self.assertIn("Cannot change object format", str(cm.exception))
        self.assertIn("already contains objects", str(cm.exception))

    def test_fetch_object_format_mismatch_sha1_to_sha256(self) -> None:
        """Test that fetching from SHA-1 to non-empty SHA-256 repository fails."""
        client = LocalGitClient()

        # Create SHA-1 source repository
        sha1_path = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, sha1_path)
        sha1_repo = Repo.init(sha1_path, object_format="sha1")
        self.addCleanup(sha1_repo.close)

        # Create SHA-256 target repository with an object (so it can't be auto-changed)
        sha256_path = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, sha256_path)
        sha256_repo = Repo.init(sha256_path, object_format="sha256")
        self.addCleanup(sha256_repo.close)

        # Add an object to make the repo non-empty
        blob = Blob.from_string(b"test content")
        sha256_repo.object_store.add_object(blob)

        # Attempt to fetch should raise AssertionError (repo not empty)
        with self.assertRaises(AssertionError) as cm:
            client.fetch(sha1_path, sha256_repo)

        self.assertIn("Cannot change object format", str(cm.exception))
        self.assertIn("already contains objects", str(cm.exception))

    def test_fetch_object_format_same(self) -> None:
        """Test that fetching between repositories with same object format works."""
        client = LocalGitClient()

        # Create SHA-256 source repository
        sha256_src = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, sha256_src)
        src_repo = Repo.init(sha256_src, object_format="sha256")
        self.addCleanup(src_repo.close)

        # Create SHA-256 target repository
        sha256_dst = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, sha256_dst)
        dst_repo = Repo.init(sha256_dst, object_format="sha256")
        self.addCleanup(dst_repo.close)

        # Fetch should succeed without error
        result = client.fetch(sha256_src, dst_repo)
        self.assertIsNotNone(result)

    def send_and_verify(self, branch, local, target) -> None:
        """Send branch from local to remote repository and verify it worked."""
        client = LocalGitClient()
        ref_name = b"refs/heads/" + branch
        result = client.send_pack(
            target.path,
            lambda _: {ref_name: local.refs[ref_name]},
            local.generate_pack_data,
        )

        self.assertEqual(local.refs[ref_name], result.refs[ref_name])
        self.assertIs(None, result.agent)
        self.assertEqual({}, result.ref_status)

        obj_local = local.get_object(result.refs[ref_name])
        obj_target = target.get_object(result.refs[ref_name])
        self.assertEqual(obj_local, obj_target)


class BundleClientTests(TestCase):
    def setUp(self) -> None:
        super().setUp()
        self.tempdir = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.tempdir)

    def _create_test_bundle(self):
        """Create a test bundle file and return its path."""
        # Create a simple repository
        repo = MemoryRepo()

        # Create some objects
        blob = Blob.from_string(b"Hello world")
        repo.object_store.add_object(blob)

        tree = Tree()
        tree.add(b"hello.txt", 0o100644, blob.id)
        repo.object_store.add_object(tree)

        commit = Commit()
        commit.tree = tree.id
        commit.message = b"Initial commit"
        commit.author = commit.committer = b"Test User <test@example.com>"
        commit.commit_time = commit.author_time = 1234567890
        commit.commit_timezone = commit.author_timezone = 0
        repo.object_store.add_object(commit)

        repo.refs[b"refs/heads/master"] = commit.id

        # Create bundle
        bundle = create_bundle_from_repo(repo)
        self.addCleanup(bundle.close)

        # Write bundle to file
        bundle_path = os.path.join(self.tempdir, "test.bundle")
        with open(bundle_path, "wb") as f:
            write_bundle(f, bundle)

        return bundle_path, repo

    def test_is_bundle_file(self) -> None:
        """Test bundle file detection."""
        bundle_path, _ = self._create_test_bundle()

        # Test positive case
        self.assertTrue(BundleClient._is_bundle_file(bundle_path))

        # Test negative case - regular file
        regular_file = os.path.join(self.tempdir, "regular.txt")
        with open(regular_file, "w") as f:
            f.write("not a bundle")
        self.assertFalse(BundleClient._is_bundle_file(regular_file))

        # Test negative case - non-existent file
        self.assertFalse(BundleClient._is_bundle_file("/non/existent/file"))

    def test_get_refs(self) -> None:
        """Test getting refs from bundle."""
        bundle_path, _ = self._create_test_bundle()

        client = BundleClient()
        result = client.get_refs(bundle_path)

        self.assertIn(b"refs/heads/master", result.refs)
        self.assertEqual(result.symrefs, {})

    def test_fetch_pack(self) -> None:
        """Test fetching pack from bundle."""
        bundle_path, _source_repo = self._create_test_bundle()

        client = BundleClient()
        pack_data = BytesIO()

        def determine_wants(refs):
            return list(refs.values())

        class MockGraphWalker:
            def next(self):
                return None

            def ack(self, sha):
                pass

        result = client.fetch_pack(
            bundle_path, determine_wants, MockGraphWalker(), pack_data.write
        )

        # Verify we got refs back
        self.assertIn(b"refs/heads/master", result.refs)

        # Verify pack data was written
        self.assertGreater(len(pack_data.getvalue()), 0)

    def test_fetch(self) -> None:
        """Test fetching from bundle into target repo."""
        bundle_path, _source_repo = self._create_test_bundle()

        client = BundleClient()
        target_repo = MemoryRepo()
        self.addCleanup(target_repo.close)

        result = client.fetch(bundle_path, target_repo)

        # Verify refs were imported
        self.assertIn(b"refs/heads/master", result.refs)

        # Verify objects were imported
        master_id = result.refs[b"refs/heads/master"]
        self.assertIn(master_id, target_repo.object_store)

        # Verify the commit object is correct
        commit = target_repo.object_store[master_id]
        self.assertEqual(commit.message, b"Initial commit")

    def test_send_pack_not_supported(self) -> None:
        """Test that send_pack raises NotImplementedError."""
        bundle_path, _ = self._create_test_bundle()

        client = BundleClient()

        with self.assertRaises(NotImplementedError):
            client.send_pack(bundle_path, None, None)

    def test_get_transport_and_path_bundle(self) -> None:
        """Test that get_transport_and_path detects bundle files."""
        bundle_path, _ = self._create_test_bundle()

        client, path = get_transport_and_path(bundle_path)

        self.assertIsInstance(client, BundleClient)
        self.assertEqual(path, bundle_path)


class HttpGitClientTests(TestCase):
    def test_get_url(self) -> None:
        base_url = "https://github.com/jelmer/dulwich"
        path = "/jelmer/dulwich"
        c = HttpGitClient(base_url)

        url = c.get_url(path)
        self.assertEqual("https://github.com/jelmer/dulwich", url)

    def test_get_url_bytes_path(self) -> None:
        base_url = "https://github.com/jelmer/dulwich"
        path_bytes = b"/jelmer/dulwich"
        c = HttpGitClient(base_url)

        url = c.get_url(path_bytes)
        self.assertEqual("https://github.com/jelmer/dulwich", url)

    def test_get_url_with_username_and_passwd(self) -> None:
        base_url = "https://github.com/jelmer/dulwich"
        path = "/jelmer/dulwich"
        c = HttpGitClient(base_url, username="USERNAME", password="PASSWD")

        url = c.get_url(path)
        self.assertEqual("https://github.com/jelmer/dulwich", url)

    def test_init_username_passwd_set(self) -> None:
        url = "https://github.com/jelmer/dulwich"

        c = HttpGitClient(url, config=None, username="user", password="passwd")
        self.assertEqual("user", c._username)
        self.assertEqual("passwd", c._password)

        basic_auth = c._auth_header
        auth_string = "{}:{}".format("user", "passwd")
        b64_credentials = base64.b64encode(auth_string.encode("latin1"))
        expected_basic_auth = "Basic {}".format(b64_credentials.decode("latin1"))
        self.assertEqual(basic_auth, expected_basic_auth)

    def test_init_username_set_no_password(self) -> None:
        url = "https://github.com/jelmer/dulwich"

        c = HttpGitClient(url, config=None, username="user")
        self.assertEqual("user", c._username)
        self.assertIsNone(c._password)

        basic_auth = c._auth_header
        auth_string = b"user:"
        b64_credentials = base64.b64encode(auth_string)
        expected_basic_auth = f"Basic {b64_credentials.decode('ascii')}"
        self.assertEqual(basic_auth, expected_basic_auth)

    def test_init_no_username_passwd(self) -> None:
        url = "https://github.com/jelmer/dulwich"

        c = HttpGitClient(url, config=None)
        self.assertIs(None, c._username)
        self.assertIs(None, c._password)
        self.assertNotIn("authorization", c.pool_manager.headers)

    def test_from_parsedurl_username_only(self) -> None:
        username = "user"
        url = f"https://{username}@github.com/jelmer/dulwich"

        c = HttpGitClient.from_parsedurl(urlparse(url))
        self.assertEqual(c._username, username)
        self.assertEqual(c._password, None)

        basic_auth = c._auth_header
        auth_string = username.encode("ascii") + b":"
        b64_credentials = base64.b64encode(auth_string)
        expected_basic_auth = f"Basic {b64_credentials.decode('ascii')}"
        self.assertEqual(basic_auth, expected_basic_auth)

    def test_from_parsedurl_on_url_with_quoted_credentials(self) -> None:
        original_username = "john|the|first"
        quoted_username = urlquote(original_username)

        original_password = "Ya#1$2%3"
        quoted_password = urlquote(original_password)

        url = f"https://{quoted_username}:{quoted_password}@github.com/jelmer/dulwich"

        c = HttpGitClient.from_parsedurl(urlparse(url))
        self.assertEqual(original_username, c._username)
        self.assertEqual(original_password, c._password)

        basic_auth = c._auth_header
        auth_string = f"{original_username}:{original_password}"
        b64_credentials = base64.b64encode(auth_string.encode("latin1"))
        expected_basic_auth = "Basic {}".format(b64_credentials.decode("latin1"))
        self.assertEqual(basic_auth, expected_basic_auth)

    def test_url_redirect_location(self) -> None:
        from urllib3.response import HTTPResponse

        test_data = {
            "https://gitlab.com/inkscape/inkscape/": {
                "location": "https://gitlab.com/inkscape/inkscape.git/",
                "redirect_url": "https://gitlab.com/inkscape/inkscape.git/",
                "refs_data": (
                    b"001e# service=git-upload-pack\n00000032"
                    b"fb2bebf4919a011f0fd7cec085443d0031228e76 "
                    b"HEAD\n0000"
                ),
            },
            "https://github.com/jelmer/dulwich/": {
                "location": "https://github.com/jelmer/dulwich/",
                "redirect_url": "https://github.com/jelmer/dulwich/",
                "refs_data": (
                    b"001e# service=git-upload-pack\n00000032"
                    b"3ff25e09724aa4d86ea5bca7d5dd0399a3c8bfcf "
                    b"HEAD\n0000"
                ),
            },
            # check for absolute-path URI reference as location
            "https://codeberg.org/ashwinvis/radicale-sh.git/": {
                "location": "/ashwinvis/radicale-auth-sh/",
                "redirect_url": "https://codeberg.org/ashwinvis/radicale-auth-sh/",
                "refs_data": (
                    b"001e# service=git-upload-pack\n00000032"
                    b"470f8603768b608fc988675de2fae8f963c21158 "
                    b"HEAD\n0000"
                ),
            },
        }

        tail = "info/refs?service=git-upload-pack"

        # we need to mock urllib3.PoolManager as this test will fail
        # otherwise without an active internet connection
        class PoolManagerMock:
            def __init__(self) -> None:
                self.headers: dict[str, str] = {}

            def request(
                self,
                method,
                url,
                fields=None,
                headers=None,
                redirect=True,
                preload_content=True,
            ):
                base_url = url[: -len(tail)]
                # A request that already targets a redirect destination is
                # answered directly, like a real server would.
                entry = test_data.get(base_url)
                if entry is None:
                    entry = next(
                        v for v in test_data.values() if v["redirect_url"] == base_url
                    )
                    return HTTPResponse(
                        body=BytesIO(entry["refs_data"]),
                        headers={
                            "Content-Type": "application/x-git-upload-pack-advertisement"
                        },
                        request_method=method,
                        request_url=url,
                        preload_content=preload_content,
                        status=200,
                    )
                redirect_base_url = entry["location"]
                redirect_url = redirect_base_url + tail
                headers = {
                    "Content-Type": "application/x-git-upload-pack-advertisement"
                }
                body = entry["refs_data"]
                # urllib3 handles automatic redirection by default
                status = 200
                request_url = redirect_url
                # simulate urllib3 behavior when redirect parameter is False
                if redirect is False:
                    request_url = url
                    if redirect_base_url != base_url:
                        body = b""
                        headers["location"] = redirect_url
                        status = 301

                return HTTPResponse(
                    body=BytesIO(body),
                    headers=headers,
                    request_method=method,
                    request_url=request_url,
                    preload_content=preload_content,
                    status=status,
                )

        pool_manager = PoolManagerMock()

        for base_url in test_data.keys():
            # instantiate HttpGitClient with mocked pool manager
            c = HttpGitClient(base_url, pool_manager=pool_manager, config=None)
            # call method that detects url redirection
            _, _, processed_url, _, _ = c._discover_references(
                b"git-upload-pack", base_url
            )

            # send the same request as the method above without redirection
            resp = c.pool_manager.request("GET", base_url + tail, redirect=False)

            # check expected behavior of urllib3
            redirect_location = resp.get_redirect_location()

            if resp.status == 200:
                self.assertFalse(redirect_location)

            if redirect_location:
                # check that url redirection has been correctly detected
                self.assertEqual(processed_url, test_data[base_url]["redirect_url"])
            else:
                # check also the no redirection case
                self.assertEqual(processed_url, base_url)

    def test_credentials_scoped_to_origin(self) -> None:
        # Credentials configured for the original host must not be sent to a
        # different origin that a redirect rebased the request onto.
        from urllib3.response import HTTPResponse

        tail = "info/refs?service=git-upload-pack"
        refs_data = (
            b"001e# service=git-upload-pack\n00000032"
            b"fb2bebf4919a011f0fd7cec085443d0031228e76 HEAD\n0000"
        )

        class PoolManagerMock:
            def __init__(self, redirect_location) -> None:
                self.headers: dict[str, str] = {}
                self._redirect_location = redirect_location
                self.requests: list[tuple[str, dict]] = []

            def request(
                self,
                method,
                url,
                fields=None,
                headers=None,
                redirect=True,
                preload_content=True,
                **kwargs,
            ):
                self.requests.append((url, dict(headers or {})))
                if method == "POST":
                    body = b"0000"
                    content_type = "application/x-git-upload-pack-result"
                    request_url = url
                else:
                    body = refs_data
                    content_type = "application/x-git-upload-pack-advertisement"
                    # urllib3 follows the redirect itself; the response's URL
                    # reflects the final (redirected) location.
                    request_url = self._redirect_location
                return HTTPResponse(
                    body=BytesIO(body),
                    headers={"Content-Type": content_type},
                    request_method=method,
                    request_url=request_url,
                    preload_content=preload_content,
                    status=200,
                )

        base_url = "https://example.com/repo.git/"

        def auth_header(req_headers):
            for key, value in req_headers.items():
                if key.lower() == "authorization":
                    return value
            return None

        # Cross-origin redirect: the request that lands on the other origin
        # must not carry the credentials.
        pm = PoolManagerMock("https://other.example/repo.git/" + tail)
        c = HttpGitClient(base_url, pool_manager=pm, username="user", password="secret")
        c._discover_references(b"git-upload-pack", base_url)
        # The follow-up smart request POSTs to the rebased origin.
        c._smart_request("git-upload-pack", "https://other.example/repo.git/", b"0000")
        other_origin_requests = [
            (url, hdrs) for url, hdrs in pm.requests if "other.example" in url
        ]
        self.assertNotEqual([], other_origin_requests)
        for url, hdrs in other_origin_requests:
            self.assertIsNone(auth_header(hdrs), url)

        # Same-origin redirect (path only): credentials are retained.
        pm = PoolManagerMock("https://example.com/other.git/" + tail)
        c = HttpGitClient(base_url, pool_manager=pm, username="user", password="secret")
        c._discover_references(b"git-upload-pack", base_url)
        for url, hdrs in pm.requests:
            self.assertEqual("Basic dXNlcjpzZWNyZXQ=", auth_header(hdrs), url)

        # Implicit vs explicit default port is the same origin.
        pm = PoolManagerMock("https://example.com:443/repo.git/" + tail)
        c = HttpGitClient(base_url, pool_manager=pm, username="user", password="secret")
        c._smart_request(
            "git-upload-pack", "https://example.com:443/repo.git/", b"0000"
        )
        for url, hdrs in pm.requests:
            self.assertEqual("Basic dXNlcjpzZWNyZXQ=", auth_header(hdrs), url)

    def test_smart_request_content_type_with_directive_check(self) -> None:
        from urllib3.response import HTTPResponse

        # we need to mock urllib3.PoolManager as this test will fail
        # otherwise without an active internet connection
        class PoolManagerMock:
            def __init__(self) -> None:
                self.headers: dict[str, str] = {}

            def request(
                self,
                method,
                url,
                fields=None,
                headers=None,
                redirect=True,
                preload_content=True,
            ):
                return HTTPResponse(
                    headers={
                        "Content-Type": "application/x-git-upload-pack-result; charset=utf-8"
                    },
                    request_method=method,
                    request_url=url,
                    preload_content=preload_content,
                    status=200,
                )

        clone_url = "https://hacktivis.me/git/blog.git/"
        client = HttpGitClient(clone_url, pool_manager=PoolManagerMock(), config=None)
        self.assertTrue(client._smart_request("git-upload-pack", clone_url, data=None))

    def test_send_pack_enumerates_objects_before_request(self) -> None:
        """generate_pack_data runs before the request body starts streaming.

        On large repositories MissingObjectFinder is slow, and if it ran lazily
        inside the body generator the request would stall mid-body and some
        servers abort the push. See https://github.com/jelmer/dulwich/issues/2248.
        """
        events: list[str] = []

        commit = Commit()
        tree = Tree()
        commit.tree = tree.id
        commit.parents = []
        commit.author = commit.committer = b"test user"
        commit.commit_time = commit.author_time = 1174773719
        commit.commit_timezone = commit.author_timezone = 0
        commit.encoding = b"UTF-8"
        commit.message = b"test message"

        class _Client(HttpGitClient):
            def _discover_references(
                self, service, base_url, protocol_version=None, ref_prefix=None
            ):
                refs = {
                    b"refs/heads/master": (b"310ca9477129b8586fa2afc779c1f57cf64bba6c")
                }
                caps = {b"report-status", b"ofs-delta"}
                return refs, caps, base_url, {}, {}

            def _smart_request(self, service, url, data):
                events.append("smart_request")
                # The body generator must still stream lazily; consuming it
                # here mimics the real HTTP request reading the body.
                for _chunk in data:
                    pass
                read = BytesIO(b"000eunpack ok\n0019ok refs/heads/master\n0000").read
                resp = MagicMock()
                resp.close = lambda: None
                return resp, read

        client = _Client("https://example.com/repo.git/")

        def update_refs(refs):
            return {b"refs/heads/master": commit.id}

        def generate_pack_data(have, want, *, ofs_delta=False, progress=None):
            events.append("generate_pack_data")
            return pack_objects_to_data([(commit, None), (tree, b"")])

        client.send_pack("/", update_refs, generate_pack_data)

        # generate_pack_data must have been called before _smart_request, i.e.
        # the objects are enumerated before the request body starts streaming.
        self.assertEqual(["generate_pack_data", "smart_request"], events)

    def _capture_smart_request(self, client, data):
        """Run _smart_request with a stubbed _http_request and return (headers, body)."""
        from urllib3.response import HTTPResponse

        captured = {}

        def fake_http_request(url, headers=None, data=None, raise_for_status=True):
            captured["headers"] = headers
            captured["data"] = data
            resp = HTTPResponse(
                headers={"Content-Type": "application/x-git-receive-pack-result"},
                request_method="POST",
                request_url=url,
                preload_content=False,
                status=200,
            )
            resp.content_type = "application/x-git-receive-pack-result"
            return resp, resp.read

        client._http_request = fake_http_request
        client._smart_request("git-receive-pack", client._base_url, data=data)
        return captured["headers"], captured["data"]

    def test_smart_request_buffers_small_body(self) -> None:
        client = HttpGitClient("https://example.com/repo.git/", config=None)

        def body():
            yield b"hello "
            yield b"world"

        headers, data = self._capture_smart_request(client, body())
        # Body fits within the default postBuffer, so it is buffered and sent
        # with a Content-Length header rather than chunked.
        self.assertEqual(b"hello world", data)
        self.assertEqual("11", headers["Content-Length"])

    def test_smart_request_streams_large_body(self) -> None:
        config = ConfigDict()
        config.set((b"http",), b"postBuffer", b"8")
        client = HttpGitClient("https://example.com/repo.git/", config=config)

        def body():
            yield b"hello "
            yield b"world"

        headers, data = self._capture_smart_request(client, body())
        # Body exceeds postBuffer, so it stays an iterator (chunked) and no
        # Content-Length is set.
        self.assertNotIn("Content-Length", headers)
        self.assertEqual(b"hello world", b"".join(data))

    def test_post_buffer_size_from_config(self) -> None:
        config = ConfigDict()
        config.set((b"http",), b"postBuffer", b"2m")
        client = HttpGitClient("https://example.com/repo.git/", config=config)
        self.assertEqual(
            2 * 1024 * 1024,
            client._post_buffer_size("https://example.com/repo.git/git-receive-pack"),
        )

    def test_buffer_or_stream_within_limit(self) -> None:
        result = _buffer_or_stream(iter([b"ab", b"cd"]), 8)
        self.assertEqual(b"abcd", result)

    def test_buffer_or_stream_at_limit(self) -> None:
        # A body exactly the size of the limit is still buffered.
        result = _buffer_or_stream(iter([b"abcd"]), 4)
        self.assertEqual(b"abcd", result)

    def test_buffer_or_stream_over_limit(self) -> None:
        result = _buffer_or_stream(iter([b"abc", b"de"]), 4)
        self.assertNotIsInstance(result, bytes)
        self.assertEqual(b"abcde", b"".join(result))

    def test_urllib3_protocol_error(self) -> None:
        from urllib3.exceptions import ProtocolError
        from urllib3.response import HTTPResponse

        error_msg = "protocol error"

        # we need to mock urllib3.PoolManager as this test will fail
        # otherwise without an active internet connection
        class PoolManagerMock:
            def __init__(self) -> None:
                self.headers: dict[str, str] = {}

            def request(
                self,
                method,
                url,
                fields=None,
                headers=None,
                redirect=True,
                preload_content=True,
            ):
                response = HTTPResponse(
                    headers={"Content-Type": "application/x-git-upload-pack-result"},
                    request_method=method,
                    request_url=url,
                    preload_content=preload_content,
                    status=200,
                )

                def read(self) -> NoReturn:
                    raise ProtocolError(error_msg)

                # override HTTPResponse.read to throw urllib3.exceptions.ProtocolError
                response.read = read
                return response

        def check_heads(heads, **kwargs):
            self.assertEqual(heads, {})
            return []

        clone_url = "https://git.example.org/user/project.git/"
        client = HttpGitClient(clone_url, pool_manager=PoolManagerMock(), config=None)
        with self.assertRaises(GitProtocolError, msg=error_msg):
            client.fetch_pack(b"/", check_heads, None, None)

    def test_fetch_pack_dumb_http(self) -> None:
        from urllib3.response import HTTPResponse

        # Mock responses for dumb HTTP
        info_refs_content = (
            b"0123456789abcdef0123456789abcdef01234567\trefs/heads/master\n"
        )
        head_content = b"ref: refs/heads/master"

        # Create a blob object for testing
        blob_content = b"Hello, dumb HTTP!"
        blob_sha = b"0123456789abcdef0123456789abcdef01234567"
        blob_hex = blob_sha.decode("ascii")
        blob_obj_data = (
            b"blob " + str(len(blob_content)).encode() + b"\x00" + blob_content
        )
        blob_compressed = zlib.compress(blob_obj_data)

        responses = {
            "/HEAD": {
                "status": 200,
                "content": head_content,
                "content_type": "text/plain",
            },
            "/git-upload-pack": {
                "status": 404,
                "content": b"Not Found",
                "content_type": "text/plain",
            },
            "/info/refs": {
                "status": 200,
                "content": info_refs_content,
                "content_type": "text/plain",
            },
            f"/objects/{blob_hex[:2]}/{blob_hex[2:]}": {
                "status": 200,
                "content": blob_compressed,
                "content_type": "application/octet-stream",
            },
        }

        class PoolManagerMock:
            def __init__(self) -> None:
                self.headers: dict[str, str] = {}

            def request(
                self,
                method,
                url,
                fields=None,
                headers=None,
                redirect=True,
                preload_content=True,
            ):
                # Extract path from URL
                parsed = urlparse(url)
                path = parsed.path.rstrip("/")

                # Find matching response
                for pattern, resp_data in responses.items():
                    if path.endswith(pattern):
                        return HTTPResponse(
                            body=BytesIO(resp_data["content"]),
                            headers={
                                "Content-Type": resp_data.get(
                                    "content_type", "text/plain"
                                )
                            },
                            request_method=method,
                            request_url=url,
                            preload_content=preload_content,
                            status=resp_data["status"],
                        )

                # Default 404
                return HTTPResponse(
                    body=BytesIO(b"Not Found"),
                    headers={"Content-Type": "text/plain"},
                    request_method=method,
                    request_url=url,
                    preload_content=preload_content,
                    status=404,
                )

        def determine_wants(heads, **kwargs):
            # heads contains the refs with SHA values, just return the SHA we want
            return [heads[b"refs/heads/master"]]

        received_data = []

        def pack_data_handler(data):
            # Collect pack data
            received_data.append(data)

        clone_url = "https://git.example.org/repo.git/"
        client = HttpGitClient(clone_url, pool_manager=PoolManagerMock(), config=None)

        # Mock graph walker that says we don't have anything
        class MockGraphWalker:
            def ack(self, sha):
                return []

        graph_walker = MockGraphWalker()

        result = client.fetch_pack(
            b"/", determine_wants, graph_walker, pack_data_handler
        )

        # Verify we got the refs
        expected_sha = blob_hex.encode("ascii")
        self.assertEqual({b"refs/heads/master": expected_sha}, result.refs)

        # Verify we received pack data
        self.assertTrue(len(received_data) > 0)
        pack_data = b"".join(received_data)
        self.assertTrue(len(pack_data) > 0)

        # The pack should be valid pack format
        self.assertTrue(pack_data.startswith(b"PACK"))
        # Pack header: PACK + version (4 bytes) + num objects (4 bytes)
        self.assertEqual(pack_data[4:8], b"\x00\x00\x00\x02")  # version 2
        self.assertEqual(pack_data[8:12], b"\x00\x00\x00\x01")  # 1 object

    def test_timeout_configuration(self) -> None:
        """Test that timeout parameter is properly configured."""
        url = "https://github.com/jelmer/dulwich"
        timeout = 30

        c = HttpGitClient(url, timeout=timeout)
        self.assertEqual(c._timeout, timeout)

    def test_timeout_from_config(self) -> None:
        """Test that timeout can be configured via git config."""

        url = "https://github.com/jelmer/dulwich"
        config = ConfigDict()
        config.set((b"http",), b"timeout", b"25")

        c = HttpGitClient(url, config=config)
        # The timeout should be set on the pool manager
        # Since we can't easily access the timeout from the pool manager,
        # we just verify the client was created successfully
        self.assertIsNotNone(c.pool_manager)

    def test_timeout_parameter_precedence(self) -> None:
        """Test that explicit timeout parameter takes precedence over config."""

        url = "https://github.com/jelmer/dulwich"
        config = ConfigDict()
        config.set((b"http",), b"timeout", b"25")

        c = HttpGitClient(url, config=config, timeout=15)
        self.assertEqual(c._timeout, 15)

    def test_http_extra_headers_from_config(self) -> None:
        """Test that http.extraHeader config values are applied."""
        url = "https://github.com/jelmer/dulwich"
        config = ConfigDict()
        # Set a single extra header
        config.set((b"http",), b"extraHeader", b"X-Custom-Header: test-value")

        c = HttpGitClient(url, config=config)
        # Check that the header was added to the pool manager
        self.assertIn("X-Custom-Header", c.pool_manager.headers)
        self.assertEqual(c.pool_manager.headers["X-Custom-Header"], "test-value")

    def test_http_multiple_extra_headers_from_config(self) -> None:
        """Test that multiple http.extraHeader config values are applied."""
        url = "https://github.com/jelmer/dulwich"
        config = ConfigDict()
        # Set multiple extra headers
        config.set((b"http",), b"extraHeader", b"X-Header-1: value1")
        config.add((b"http",), b"extraHeader", b"X-Header-2: value2")
        config.add((b"http",), b"extraHeader", b"Authorization: Bearer token123")

        c = HttpGitClient(url, config=config)
        # Check that all headers were added to the pool manager
        self.assertIn("X-Header-1", c.pool_manager.headers)
        self.assertEqual(c.pool_manager.headers["X-Header-1"], "value1")
        self.assertIn("X-Header-2", c.pool_manager.headers)
        self.assertEqual(c.pool_manager.headers["X-Header-2"], "value2")
        self.assertIn("Authorization", c.pool_manager.headers)
        self.assertEqual(c.pool_manager.headers["Authorization"], "Bearer token123")

    def test_http_extra_headers_per_url_config(self) -> None:
        """Test that per-URL http.extraHeader config values are applied (issue #882)."""
        url = "https://github.com/jelmer/dulwich"
        config = ConfigDict()
        # Set URL-specific extra header
        config.set(
            (b"http", b"https://github.com/"),
            b"extraHeader",
            b"Authorization: basic token123",
        )

        c = HttpGitClient(url, config=config)
        # Check that the header was added to the pool manager
        self.assertIn("Authorization", c.pool_manager.headers)
        self.assertEqual(c.pool_manager.headers["Authorization"], "basic token123")

    def test_http_extra_headers_url_specificity(self) -> None:
        """Test that more specific URL configs override less specific ones."""
        url = "https://github.com/jelmer/dulwich"
        config = ConfigDict()
        # Set global header
        config.set((b"http",), b"extraHeader", b"X-Global: global-value")
        # Set host-specific header (overrides global)
        config.set(
            (b"http", b"https://github.com/"), b"extraHeader", b"X-Global: github-value"
        )
        config.add(
            (b"http", b"https://github.com/"),
            b"extraHeader",
            b"Authorization: Bearer token123",
        )

        c = HttpGitClient(url, config=config)
        # More specific setting should win
        self.assertEqual(c.pool_manager.headers["X-Global"], "github-value")
        self.assertEqual(c.pool_manager.headers["Authorization"], "Bearer token123")

    def test_http_extra_headers_multiple_url_configs(self) -> None:
        """Test that different URLs can have different extra headers."""
        config = ConfigDict()
        # Set different headers for different URLs
        config.set(
            (b"http", b"https://github.com/"),
            b"extraHeader",
            b"Authorization: Bearer github-token",
        )
        config.set(
            (b"http", b"https://gitlab.com/"),
            b"extraHeader",
            b"Authorization: Bearer gitlab-token",
        )

        # Test GitHub URL
        c1 = HttpGitClient("https://github.com/user/repo", config=config)
        self.assertEqual(
            c1.pool_manager.headers["Authorization"], "Bearer github-token"
        )

        # Test GitLab URL
        c2 = HttpGitClient("https://gitlab.com/user/repo", config=config)
        self.assertEqual(
            c2.pool_manager.headers["Authorization"], "Bearer gitlab-token"
        )

    def test_http_extra_headers_no_match(self) -> None:
        """Test that non-matching URL configs don't apply."""
        url = "https://example.com/repo"
        config = ConfigDict()
        # Set header only for GitHub
        config.set(
            (b"http", b"https://github.com/"),
            b"extraHeader",
            b"Authorization: Bearer token123",
        )

        c = HttpGitClient(url, config=config)
        # Authorization header should not be present for example.com
        self.assertNotIn("Authorization", c.pool_manager.headers)

    def test_http_extra_headers_invalid_format(self) -> None:
        """Test that invalid extra headers trigger warnings."""
        url = "https://github.com/jelmer/dulwich"
        config = ConfigDict()
        # Set valid header
        config.set((b"http",), b"extraHeader", b"X-Valid: valid-value")
        # Set invalid headers (no colon-space separator)
        config.add((b"http",), b"extraHeader", b"X-Invalid-No-Separator")
        # Set empty header
        config.add((b"http",), b"extraHeader", b"")
        # Set another valid header to verify we continue processing
        config.add((b"http",), b"extraHeader", b"X-Another-Valid: another-value")

        with self.assertLogs("dulwich.client", level=logging.WARNING) as cm:
            c = HttpGitClient(url, config=config)

        # Check that warnings were logged
        self.assertEqual(len(cm.output), 2)
        self.assertIn("missing ': ' separator", cm.output[0])
        self.assertIn("empty http.extraHeader", cm.output[1])

        # Valid headers should still be applied
        self.assertIn("X-Valid", c.pool_manager.headers)
        self.assertEqual(c.pool_manager.headers["X-Valid"], "valid-value")
        self.assertIn("X-Another-Valid", c.pool_manager.headers)
        self.assertEqual(c.pool_manager.headers["X-Another-Valid"], "another-value")
        # Invalid header should not be present
        self.assertNotIn("X-Invalid-No-Separator", c.pool_manager.headers)

    def test_get_url_preserves_credentials_from_url(self) -> None:
        """Test that credentials from URL are preserved in get_url() (issue #1925)."""
        # When credentials come from the URL (not passed explicitly),
        # they should be included in get_url() so they're saved to git config
        username = "ghp_token123"
        url = f"https://{username}@github.com/jelmer/dulwich"
        path = "/jelmer/dulwich"

        c = HttpGitClient.from_parsedurl(urlparse(url))
        reconstructed_url = c.get_url(path)

        # Credentials should be preserved in the URL
        self.assertIn(username, reconstructed_url)
        self.assertEqual(
            f"https://{username}@github.com/jelmer/dulwich", reconstructed_url
        )

    def test_get_url_preserves_credentials_with_password_from_url(self) -> None:
        """Test that username:password from URL are preserved in get_url()."""
        username = "user"
        password = "pass"
        url = f"https://{username}:{password}@github.com/jelmer/dulwich"
        path = "/jelmer/dulwich"

        c = HttpGitClient.from_parsedurl(urlparse(url))
        reconstructed_url = c.get_url(path)

        # Both username and password should be preserved
        self.assertIn(username, reconstructed_url)
        self.assertIn(password, reconstructed_url)
        self.assertEqual(
            f"https://{username}:{password}@github.com/jelmer/dulwich",
            reconstructed_url,
        )

    def test_get_url_preserves_special_chars_in_credentials(self) -> None:
        """Test that special characters in credentials are properly escaped."""
        # URL-encoded credentials with special characters
        original_username = "user@domain"
        original_password = "p@ss:word"
        quoted_username = urlquote(original_username, safe="")
        quoted_password = urlquote(original_password, safe="")

        url = f"https://{quoted_username}:{quoted_password}@github.com/jelmer/dulwich"
        path = "/jelmer/dulwich"

        c = HttpGitClient.from_parsedurl(urlparse(url))
        reconstructed_url = c.get_url(path)

        # The reconstructed URL should have properly escaped credentials
        self.assertIn(quoted_username, reconstructed_url)
        self.assertIn(quoted_password, reconstructed_url)
        # Verify the URL is valid by parsing it back
        parsed = urlparse(reconstructed_url)
        self.assertEqual(unquote(parsed.username), original_username)
        self.assertEqual(unquote(parsed.password), original_password)

    def test_get_url_explicit_credentials_not_in_url(self) -> None:
        """Test that explicitly passed credentials are NOT included in get_url()."""
        # When credentials are passed explicitly (not from URL),
        # they should NOT appear in get_url() for security
        base_url = "https://github.com/jelmer/dulwich"
        path = "/jelmer/dulwich"
        username = "explicit_user"
        password = "explicit_pass"

        c = HttpGitClient(base_url, username=username, password=password)
        url = c.get_url(path)

        # Credentials should NOT be in the URL
        self.assertNotIn(username, url)
        self.assertNotIn(password, url)
        self.assertEqual("https://github.com/jelmer/dulwich", url)

    def test_pool_manager_parameter(self) -> None:
        """Test that pool_manager parameter is properly passed through."""
        import urllib3

        # Create a custom pool manager
        custom_pool_manager = urllib3.PoolManager()

        # Test with get_transport_and_path_from_url
        url = "https://github.com/jelmer/dulwich"
        client, _path = get_transport_and_path_from_url(
            url, pool_manager=custom_pool_manager
        )

        # Verify the client is an HTTP client and has our custom pool manager
        self.assertIsInstance(client, HttpGitClient)
        self.assertIs(client.pool_manager, custom_pool_manager)

        # Test with get_transport_and_path
        client2, _path2 = get_transport_and_path(url, pool_manager=custom_pool_manager)

        # Verify the client is an HTTP client and has our custom pool manager
        self.assertIsInstance(client2, HttpGitClient)
        self.assertIs(client2.pool_manager, custom_pool_manager)

    def test_urllib3_subclass_support(self) -> None:
        """Test that subclasses of Urllib3HttpGitClient are properly supported.

        This test verifies that the bug fix for commit d1f41c5c works correctly.
        Previously, the code used `cls is Urllib3HttpGitClient` which failed for
        subclasses. Now it uses `issubclass(cls, Urllib3HttpGitClient)` which
        correctly handles subclasses.
        """

        # Create a custom subclass of Urllib3HttpGitClient
        class CustomUrllib3HttpGitClient(Urllib3HttpGitClient):
            def __init__(self, *args, **kwargs):
                super().__init__(*args, **kwargs)
                self.custom_attribute = "custom_value"

        # Test with AbstractHttpGitClient.from_parsedurl directly
        # This is how subclasses use the client
        parsed = urlparse("https://github.com/jelmer/dulwich")
        config = ConfigDict()

        client = CustomUrllib3HttpGitClient.from_parsedurl(parsed, config=config)

        # Verify the client is our custom subclass
        self.assertIsInstance(client, CustomUrllib3HttpGitClient)
        self.assertIsInstance(client, Urllib3HttpGitClient)
        self.assertEqual("custom_value", client.custom_attribute)
        # Verify the config was passed through (this was the bug - it wasn't passed to subclasses before)
        self.assertIsNotNone(client.config)

    def test_auth_callbacks(self) -> None:
        url = "https://github.com/jelmer/dulwich"

        def auth_callback(url, www_authenticate, attempt):
            return {"username": "user", "password": "pass"}

        def proxy_auth_callback(url, proxy_authenticate, attempt):
            return {"username": "proxy_user", "password": "proxy_pass"}

        c = HttpGitClient(
            url, auth_callback=auth_callback, proxy_auth_callback=proxy_auth_callback
        )

        # Check that the pool manager is wrapped with AuthCallbackPoolManager
        self.assertIsInstance(c.pool_manager, AuthCallbackPoolManager)
        self.assertEqual(c._auth_callback, auth_callback)
        self.assertEqual(c._proxy_auth_callback, proxy_auth_callback)


class _RedirectTestServer:
    """Local HTTP server that records requests and answers from a route table.

    Routes map a path (without query) to either ``(status, location)`` for a
    redirect or ``None`` for a git response.
    """

    REFS = (
        b"001e# service=git-upload-pack\n00000032"
        b"fb2bebf4919a011f0fd7cec085443d0031228e76 HEAD\n0000"
    )

    def __init__(self, routes=None) -> None:
        self.routes = routes or {}
        self.requests: list[tuple[str, str, dict[str, str], bytes]] = []
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def _handle(self) -> None:
                length = int(self.headers.get("Content-Length") or 0)
                body = self.rfile.read(length) if length else b""
                outer.requests.append(
                    (
                        self.command,
                        self.path,
                        {k.lower(): v for k, v in self.headers.items()},
                        body,
                    )
                )
                route = outer.routes.get(self.path.split("?")[0])
                if route is not None:
                    status, location = route
                    self.send_response(status)
                    self.send_header("Location", location)
                    self.send_header("Content-Length", "0")
                    self.end_headers()
                    return
                if self.command == "POST":
                    payload = b"0000"
                    content_type = "application/x-git-upload-pack-result"
                else:
                    payload = outer.REFS
                    content_type = "application/x-git-upload-pack-advertisement"
                self.send_response(200)
                self.send_header("Content-Type", content_type)
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)

            do_GET = do_POST = _handle

            def log_message(self, format, *args) -> None:
                pass

        self._httpd = HTTPServer(("127.0.0.1", 0), Handler)
        self.port = self._httpd.server_address[1]
        self._thread = threading.Thread(target=self._httpd.serve_forever, daemon=True)
        self._thread.start()

    @property
    def url(self) -> str:
        return f"http://127.0.0.1:{self.port}"

    def close(self) -> None:
        self._httpd.shutdown()
        self._httpd.server_close()
        self._thread.join()


class HttpRedirectHeaderTests(TestCase):
    """Headers that a redirected request really carries, over real sockets."""

    TAIL = "info/refs?service=git-upload-pack"

    def setUp(self) -> None:
        super().setUp()
        # Make sure that the loopback requests do not go through a proxy.
        patcher = patch.dict(os.environ)
        patcher.start()
        self.addCleanup(patcher.stop)
        for name in ("https_proxy", "http_proxy", "all_proxy"):
            os.environ.pop(name, None)

    def server(self, routes=None) -> _RedirectTestServer:
        server = _RedirectTestServer(routes)
        self.addCleanup(server.close)
        return server

    def discover(self, base_url, config, **kwargs):
        client = HttpGitClient(base_url, config=config, **kwargs)
        return client._discover_references(b"git-upload-pack", base_url)[2]

    def assert_no_scoped_headers(self, headers) -> None:
        for name in ("x-private-token", "authorization", "x-other"):
            self.assertNotIn(name, headers)

    def make_config(self, origin: str, other: str | None = None) -> ConfigDict:
        config = ConfigDict()
        config.set((b"http",), b"extraHeader", b"X-Global: global-val")
        scope = (b"http", f"{origin}/org-a/".encode())
        config.set(scope, b"extraHeader", b"Authorization: Bearer org-a-token")
        config.add(scope, b"extraHeader", b"X-Private-Token: secret-token")
        if other is not None:
            config.set((b"http", other.encode()), b"extraHeader", b"X-Other: other-val")
        return config

    def test_scoped_headers_dropped_on_cross_origin_redirect(self) -> None:
        dest = self.server()
        origin = self.server()
        origin.routes["/org-a/repo.git/info/refs"] = (
            302,
            f"{dest.url}/org-a/repo.git/{self.TAIL}",
        )
        config = self.make_config(origin.url, other=dest.url + "/")
        self.discover(f"{origin.url}/org-a/repo.git/", config)

        _, _, first, _ = origin.requests[0]
        self.assertEqual("Bearer org-a-token", first["authorization"])
        self.assertEqual("secret-token", first["x-private-token"])
        self.assertEqual("global-val", first["x-global"])

        # The redirected GET is what has to stay clean. The header that only
        # matches the destination was never selected for the original remote.
        self.assertEqual(1, len(dest.requests))
        _, _, redirected, _ = dest.requests[0]
        self.assert_no_scoped_headers(redirected)
        self.assertEqual("global-val", redirected["x-global"])

    def test_scoped_headers_dropped_outside_path_prefix(self) -> None:
        origin = self.server()
        origin.routes["/org-a/repo.git/info/refs"] = (
            302,
            f"/org-b/repo.git/{self.TAIL}",
        )
        config = self.make_config(origin.url)
        self.discover(f"{origin.url}/org-a/repo.git/", config)

        self.assertEqual(
            ["/org-a/repo.git/" + self.TAIL, "/org-b/repo.git/" + self.TAIL],
            [path for _, path, _, _ in origin.requests],
        )
        _, _, redirected, _ = origin.requests[1]
        self.assert_no_scoped_headers(redirected)
        self.assertEqual("global-val", redirected["x-global"])

    def test_scoped_headers_kept_inside_same_scope(self) -> None:
        origin = self.server()
        origin.routes["/org-a/repo.git/info/refs"] = (
            302,
            f"/org-a/other.git/{self.TAIL}",
        )
        config = self.make_config(origin.url)
        new_base = self.discover(f"{origin.url}/org-a/repo.git/", config)
        # Discovery still rebases the remote onto the redirect destination.
        self.assertEqual(f"{origin.url}/org-a/other.git/", new_base)

        _, path, redirected, _ = origin.requests[1]
        self.assertEqual("/org-a/other.git/" + self.TAIL, path)
        self.assertEqual("Bearer org-a-token", redirected["authorization"])
        self.assertEqual("secret-token", redirected["x-private-token"])

    def test_destination_does_not_select_other_value(self) -> None:
        # The destination only matches a broader section that defines the same
        # header with another value. Neither value may be sent there.
        origin = self.server()
        origin.routes["/org-a/repo.git/info/refs"] = (
            302,
            f"/org-b/repo.git/{self.TAIL}",
        )
        config = ConfigDict()
        config.set(
            (b"http", f"{origin.url}/".encode()), b"extraHeader", b"X-Token: broad"
        )
        config.set(
            (b"http", f"{origin.url}/org-a/".encode()),
            b"extraHeader",
            b"X-Token: narrow",
        )
        self.discover(f"{origin.url}/org-a/repo.git/", config)

        _, _, first, _ = origin.requests[0]
        self.assertEqual("narrow", first["x-token"])
        _, _, redirected, _ = origin.requests[1]
        self.assertNotIn("x-token", redirected)

    def test_caller_supplied_pool_manager(self) -> None:
        import urllib3

        dest = self.server()
        origin = self.server()
        origin.routes["/org-a/repo.git/info/refs"] = (
            302,
            f"{dest.url}/org-a/repo.git/{self.TAIL}",
        )
        config = self.make_config(origin.url)
        base_url = f"{origin.url}/org-a/repo.git/"
        # A manager that does not carry urllib3's redirect header policy.
        manager = urllib3.PoolManager(
            headers=dict(default_urllib3_manager(config, base_url=base_url).headers),
            retries=urllib3.Retry(remove_headers_on_redirect=[]),
        )
        self.discover(base_url, config, pool_manager=manager)

        _, _, first, _ = origin.requests[0]
        self.assertEqual("secret-token", first["x-private-token"])
        _, _, redirected, _ = dest.requests[0]
        self.assert_no_scoped_headers(redirected)

    def test_global_authorization_dropped_on_cross_origin_redirect(self) -> None:
        dest = self.server()
        origin = self.server()
        origin.routes["/repo.git/info/refs"] = (
            302,
            f"{dest.url}/repo.git/{self.TAIL}",
        )
        config = ConfigDict()
        config.set((b"http",), b"extraHeader", b"Authorization: Bearer global-token")
        self.discover(f"{origin.url}/repo.git/", config)

        self.assertEqual("Bearer global-token", origin.requests[0][2]["authorization"])
        self.assertNotIn("authorization", dest.requests[0][2])

    def test_basic_auth_dropped_on_cross_origin_redirect(self) -> None:
        dest = self.server()
        origin = self.server()
        origin.routes["/repo.git/info/refs"] = (
            302,
            f"{dest.url}/repo.git/{self.TAIL}",
        )
        self.discover(
            f"{origin.url}/repo.git/", None, username="user", password="secret"
        )

        self.assertEqual(
            "Basic dXNlcjpzZWNyZXQ=", origin.requests[0][2]["authorization"]
        )
        self.assertNotIn("authorization", dest.requests[0][2])

    def test_post_redirect_303_becomes_get(self) -> None:
        origin = self.server({"/repo.git/git-upload-pack": (303, "/repo.git/result")})
        client = HttpGitClient(f"{origin.url}/repo.git/", config=None)
        resp, _ = client._http_request(
            f"{origin.url}/repo.git/git-upload-pack",
            {"Content-Type": "application/x-git-upload-pack-request"},
            b"0000",
        )
        resp.close()

        self.assertEqual(["POST", "GET"], [m for m, _, _, _ in origin.requests])
        _, _, redirected, body = origin.requests[1]
        self.assertEqual(b"", body)
        self.assertNotIn("content-type", redirected)
        self.assertNotIn("content-length", redirected)

    def test_post_redirect_307_replays_body(self) -> None:
        origin = self.server({"/repo.git/git-upload-pack": (307, "/repo.git/result")})
        client = HttpGitClient(f"{origin.url}/repo.git/", config=None)
        resp, _ = client._http_request(
            f"{origin.url}/repo.git/git-upload-pack", None, b"0000"
        )
        resp.close()

        self.assertEqual(
            [("POST", b"0000"), ("POST", b"0000")],
            [(m, body) for m, _, _, body in origin.requests],
        )

    def test_streamed_body_is_not_replayed_on_redirect(self) -> None:
        origin = self.server({"/repo.git/git-upload-pack": (307, "/repo.git/result")})
        client = HttpGitClient(f"{origin.url}/repo.git/", config=None)
        with self.assertRaises(GitProtocolError):
            client._http_request(
                f"{origin.url}/repo.git/git-upload-pack", None, iter([b"0000"])
            )
        self.assertEqual(1, len(origin.requests))

    def test_redirect_loop_is_bounded(self) -> None:
        origin = self.server({"/loop": (302, "/loop")})
        client = HttpGitClient(f"{origin.url}/", config=None)
        with self.assertRaises(GitProtocolError):
            client._http_request(f"{origin.url}/loop")
        self.assertEqual(_MAX_REDIRECTS + 1, len(origin.requests))

    def test_redirect_to_other_scheme_is_refused(self) -> None:
        origin = self.server({"/repo.git/info/refs": (302, "file:///etc/passwd")})
        client = HttpGitClient(f"{origin.url}/repo.git/", config=None)
        with self.assertRaises(GitProtocolError):
            client._http_request(f"{origin.url}/repo.git/info/refs")
        self.assertEqual(1, len(origin.requests))


class TCPGitClientTests(TestCase):
    def test_timeout(self) -> None:
        server = socket.socket()
        self.addCleanup(server.close)
        server.bind(("127.0.0.1", 0))
        server.listen(1)
        c, path = get_transport_and_path_from_url(
            f"git://127.0.0.1:{server.getsockname()[1]}/repo", timeout=1
        )
        with self.assertRaises(GitProtocolError) as cm:
            c.get_refs(path)
        self.assertEqual("timed out", str(cm.exception))

    def test_get_url(self) -> None:
        host = "github.com"
        path = "/jelmer/dulwich"
        c = TCPGitClient(host)

        url = c.get_url(path)
        self.assertEqual("git://github.com/jelmer/dulwich", url)

    def test_get_url_with_port(self) -> None:
        host = "github.com"
        path = "/jelmer/dulwich"
        port = 9090
        c = TCPGitClient(host, port=port)

        url = c.get_url(path)
        self.assertEqual("git://github.com:9090/jelmer/dulwich", url)

    def test_get_url_with_ipv6(self) -> None:
        host = "::1"
        path = "/jelmer/dulwich"
        c = TCPGitClient(host)

        url = c.get_url(path)
        self.assertEqual("git://[::1]/jelmer/dulwich", url)

    def test_get_url_with_ipv6_and_port(self) -> None:
        host = "2001:db8::1"
        path = "/jelmer/dulwich"
        port = 9090
        c = TCPGitClient(host, port=port)

        url = c.get_url(path)
        self.assertEqual("git://[2001:db8::1]:9090/jelmer/dulwich", url)

    def test_get_url_with_ipv6_default_port(self) -> None:
        host = "2001:db8::1"
        path = "/jelmer/dulwich"
        port = TCP_GIT_PORT  # Default port should not be included in URL
        c = TCPGitClient(host, port=port)

        url = c.get_url(path)
        self.assertEqual("git://[2001:db8::1]/jelmer/dulwich", url)

    def test_connect_shutdown_write_half_closes_socket(self) -> None:
        # shutdown_write must make the server's read side see EOF.
        import socket

        listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        listener.bind(("localhost", 0))
        listener.listen(1)
        self.addCleanup(listener.close)
        port = listener.getsockname()[1]

        c = TCPGitClient("localhost", port=port)
        proto, _, _ = c._connect(b"upload-pack", b"/repo")
        self.addCleanup(proto.close)
        server_conn, _ = listener.accept()
        self.addCleanup(server_conn.close)
        # Drain the git-upload-pack request line _connect just sent.
        self.assertNotEqual(b"", server_conn.recv(4096))

        proto.shutdown_write()

        # With the write side shut down, the server reads to EOF.
        server_conn.settimeout(5)
        self.assertEqual(b"", server_conn.recv(4096))

    def test_proxy_command(self) -> None:
        c = TCPGitClient("example.com", proxy_command="my-proxy")
        self.assertEqual("my-proxy", c._proxy_command)

    def test_connect_via_proxy_rejects_dashed_host(self) -> None:
        c = TCPGitClient("-oProxyCommand=evil", proxy_command="my-proxy")
        with patch.object(
            client.subprocess, "Popen", side_effect=AssertionError("spawned")
        ):
            self.assertRaises(
                StrangeHostname,
                c._connect_via_proxy,
                b"upload-pack",
                b"/repo",
            )

    def test_from_parsedurl_with_proxy_config(self) -> None:
        config = ConfigFile.from_file(
            BytesIO(
                b"[core]\n"
                b"\tgitProxy = proxy-for-kernel for kernel.org\n"
                b"\tgitProxy = default-proxy\n"
            )
        )
        parsed = urlparse("git://kernel.org/pub/linux")
        c = TCPGitClient.from_parsedurl(parsed, config=config)
        self.assertEqual("proxy-for-kernel", c._proxy_command)

        parsed = urlparse("git://example.com/repo")
        c = TCPGitClient.from_parsedurl(parsed, config=config)
        self.assertEqual("default-proxy", c._proxy_command)

    def test_from_parsedurl_no_config(self) -> None:
        parsed = urlparse("git://example.com/repo")
        c = TCPGitClient.from_parsedurl(parsed)
        self.assertIsNone(c._proxy_command)


class AuthCallbackPoolManagerTest(TestCase):
    def test_http_auth_callback(self) -> None:
        # Create a mock pool manager
        mock_pool_manager = Mock()
        mock_response = Mock()

        # First request returns 401
        mock_response.status = 401
        mock_response.headers = {"WWW-Authenticate": 'Basic realm="test"'}

        # Second request (after auth) returns 200
        mock_response_success = Mock()
        mock_response_success.status = 200
        mock_response_success.headers = {}

        mock_pool_manager.request = MagicMock(
            side_effect=[mock_response, mock_response_success]
        )

        # Auth callback that returns credentials
        def auth_callback(url, www_authenticate, attempt):
            if attempt == 1:
                return {"username": "testuser", "password": "testpass"}
            return None

        # Create the wrapper
        auth_manager = AuthCallbackPoolManager(
            mock_pool_manager, auth_callback=auth_callback
        )

        # Make request
        result = auth_manager.request("GET", "https://example.com/test")

        # Verify two requests were made
        self.assertEqual(mock_pool_manager.request.call_count, 2)

        # Verify auth headers were added on second request
        second_call_kwargs = mock_pool_manager.request.call_args_list[1][1]
        self.assertIn("headers", second_call_kwargs)
        # urllib3 returns lowercase header names
        self.assertIn("authorization", second_call_kwargs["headers"])

        # Result should be the successful response
        self.assertEqual(result, mock_response_success)

    def test_proxy_auth_callback(self) -> None:
        # Create a mock pool manager
        mock_pool_manager = Mock()
        mock_response = Mock()

        # First request returns 407
        mock_response.status = 407
        mock_response.headers = {"Proxy-Authenticate": 'Basic realm="proxy"'}

        # Second request (after auth) returns 200
        mock_response_success = Mock()
        mock_response_success.status = 200
        mock_response_success.headers = {}

        mock_pool_manager.request = MagicMock(
            side_effect=[mock_response, mock_response_success]
        )

        # Proxy auth callback that returns credentials
        def proxy_auth_callback(url, proxy_authenticate, attempt):
            if attempt == 1:
                return {"username": "proxyuser", "password": "proxypass"}
            return None

        # Create the wrapper
        auth_manager = AuthCallbackPoolManager(
            mock_pool_manager, proxy_auth_callback=proxy_auth_callback
        )

        # Make request
        result = auth_manager.request("GET", "https://example.com/test")

        # Verify two requests were made
        self.assertEqual(mock_pool_manager.request.call_count, 2)

        # Verify proxy auth headers were added on second request
        second_call_kwargs = mock_pool_manager.request.call_args_list[1][1]
        self.assertIn("headers", second_call_kwargs)
        # urllib3 returns lowercase header names
        self.assertIn("proxy-authorization", second_call_kwargs["headers"])

        # Result should be the successful response
        self.assertEqual(result, mock_response_success)

    def test_max_attempts(self) -> None:
        # Create a mock pool manager that always returns 401
        mock_pool_manager = Mock()
        mock_response = Mock()
        mock_response.status = 401
        mock_response.headers = {"WWW-Authenticate": 'Basic realm="test"'}
        mock_pool_manager.request.return_value = mock_response

        # Auth callback that always returns credentials
        def auth_callback(url, www_authenticate, attempt):
            return {"username": "user", "password": "pass"}

        # Create the wrapper
        auth_manager = AuthCallbackPoolManager(
            mock_pool_manager, auth_callback=auth_callback
        )

        # Make request
        result = auth_manager.request("GET", "https://example.com/test")

        # Should have made 3 attempts (initial + 2 retries)
        self.assertEqual(mock_pool_manager.request.call_count, 3)

        # Result should be the last 401 response
        self.assertEqual(result.status, 401)


class DefaultUrllib3ManagerTest(TestCase):
    def test_no_config(self) -> None:
        manager = default_urllib3_manager(config=None)
        self.assertEqual(manager.connection_pool_kw["cert_reqs"], "CERT_REQUIRED")

    def test_auth_callbacks(self) -> None:
        def auth_callback(url, www_authenticate, attempt):
            return {"username": "user", "password": "pass"}

        def proxy_auth_callback(url, proxy_authenticate, attempt):
            return {"username": "proxy_user", "password": "proxy_pass"}

        manager = default_urllib3_manager(
            config=None,
            auth_callback=auth_callback,
            proxy_auth_callback=proxy_auth_callback,
        )
        self.assertIsInstance(manager, AuthCallbackPoolManager)
        self.assertEqual(manager._auth_callback, auth_callback)
        self.assertEqual(manager._proxy_auth_callback, proxy_auth_callback)

    def test_proxy_auth_method_unsupported(self) -> None:
        # Test with config
        config = ConfigDict()
        config.set((b"http",), b"proxy", b"http://user@proxy.example.com:8080")
        config.set((b"http",), b"proxyAuthMethod", b"digest")

        with self.assertRaises(NotImplementedError) as cm:
            default_urllib3_manager(config=config)

        self.assertIn("digest", str(cm.exception))
        self.assertIn("not supported", str(cm.exception))

        # Test with environment variable
        config = ConfigDict()
        config.set((b"http",), b"proxy", b"http://user@proxy.example.com:8080")

        old_env = os.environ.get("GIT_HTTP_PROXY_AUTHMETHOD")
        try:
            os.environ["GIT_HTTP_PROXY_AUTHMETHOD"] = "ntlm"
            with self.assertRaises(NotImplementedError) as cm:
                default_urllib3_manager(config=config)

            self.assertIn("ntlm", str(cm.exception))
            self.assertIn("not supported", str(cm.exception))
        finally:
            if old_env is None:
                os.environ.pop("GIT_HTTP_PROXY_AUTHMETHOD", None)
            else:
                os.environ["GIT_HTTP_PROXY_AUTHMETHOD"] = old_env

    def test_proxy_auth_method_supported(self) -> None:
        # Test basic auth method
        config = ConfigDict()
        config.set((b"http",), b"proxy", b"http://user@proxy.example.com:8080")
        config.set((b"http",), b"proxyAuthMethod", b"basic")

        # Should not raise
        manager = default_urllib3_manager(config=config)
        self.assertIsNotNone(manager)

        # Test anyauth (default)
        config.set((b"http",), b"proxyAuthMethod", b"anyauth")
        manager = default_urllib3_manager(config=config)
        self.assertIsNotNone(manager)

    def test_config_no_proxy(self) -> None:
        import urllib3

        manager = default_urllib3_manager(config=ConfigDict())
        self.assertNotIsInstance(manager, urllib3.ProxyManager)
        self.assertIsInstance(manager, urllib3.PoolManager)

    def test_config_no_proxy_custom_cls(self) -> None:
        import urllib3

        class CustomPoolManager(urllib3.PoolManager):
            pass

        manager = default_urllib3_manager(
            config=ConfigDict(), pool_manager_cls=CustomPoolManager
        )
        self.assertIsInstance(manager, CustomPoolManager)

    def test_config_ssl(self) -> None:
        config = ConfigDict()
        config.set(b"http", b"sslVerify", b"true")
        manager = default_urllib3_manager(config=config)
        self.assertEqual(manager.connection_pool_kw["cert_reqs"], "CERT_REQUIRED")

    def test_config_no_ssl(self) -> None:
        config = ConfigDict()
        config.set(b"http", b"sslVerify", b"false")
        manager = default_urllib3_manager(config=config)
        self.assertEqual(manager.connection_pool_kw["cert_reqs"], "CERT_NONE")

    def test_config_proxy(self) -> None:
        import urllib3

        config = ConfigDict()
        config.set(b"http", b"proxy", b"http://localhost:3128/")
        manager = default_urllib3_manager(config=config)

        self.assertIsInstance(manager, urllib3.ProxyManager)
        self.assertTrue(hasattr(manager, "proxy"))
        self.assertEqual(manager.proxy.scheme, "http")
        self.assertEqual(manager.proxy.host, "localhost")
        self.assertEqual(manager.proxy.port, 3128)

    def test_environment_proxy(self) -> None:
        import urllib3

        config = ConfigDict()
        self.overrideEnv("http_proxy", "http://myproxy:8080")
        manager = default_urllib3_manager(config=config)
        self.assertIsInstance(manager, urllib3.ProxyManager)
        self.assertTrue(hasattr(manager, "proxy"))
        self.assertEqual(manager.proxy.scheme, "http")
        self.assertEqual(manager.proxy.host, "myproxy")
        self.assertEqual(manager.proxy.port, 8080)

    def test_environment_empty_proxy(self) -> None:
        import urllib3

        config = ConfigDict()
        self.overrideEnv("http_proxy", "")
        manager = default_urllib3_manager(config=config)
        self.assertNotIsInstance(manager, urllib3.ProxyManager)
        self.assertIsInstance(manager, urllib3.PoolManager)

    def test_environment_no_proxy_1(self) -> None:
        import urllib3

        config = ConfigDict()
        self.overrideEnv("http_proxy", "http://myproxy:8080")
        self.overrideEnv("no_proxy", "xyz,abc.def.gh,abc.gh")
        base_url = "http://xyz.abc.def.gh:8080/path/port"
        manager = default_urllib3_manager(config=config, base_url=base_url)
        self.assertNotIsInstance(manager, urllib3.ProxyManager)
        self.assertIsInstance(manager, urllib3.PoolManager)

    def test_environment_no_proxy_2(self) -> None:
        import urllib3

        config = ConfigDict()
        self.overrideEnv("http_proxy", "http://myproxy:8080")
        self.overrideEnv("no_proxy", "xyz,abc.def.gh,abc.gh,ample.com")
        base_url = "http://ample.com/path/port"
        manager = default_urllib3_manager(config=config, base_url=base_url)
        self.assertNotIsInstance(manager, urllib3.ProxyManager)
        self.assertIsInstance(manager, urllib3.PoolManager)

    def test_environment_no_proxy_3(self) -> None:
        import urllib3

        config = ConfigDict()
        self.overrideEnv("http_proxy", "http://myproxy:8080")
        self.overrideEnv("no_proxy", "xyz,abc.def.gh,abc.gh,ample.com")
        base_url = "http://ample.com:80/path/port"
        manager = default_urllib3_manager(config=config, base_url=base_url)
        self.assertNotIsInstance(manager, urllib3.ProxyManager)
        self.assertIsInstance(manager, urllib3.PoolManager)

    def test_environment_no_proxy_4(self) -> None:
        import urllib3

        config = ConfigDict()
        self.overrideEnv("http_proxy", "http://myproxy:8080")
        self.overrideEnv("no_proxy", "xyz,abc.def.gh,abc.gh,ample.com")
        base_url = "http://www.ample.com/path/port"
        manager = default_urllib3_manager(config=config, base_url=base_url)
        self.assertNotIsInstance(manager, urllib3.ProxyManager)
        self.assertIsInstance(manager, urllib3.PoolManager)

    def test_environment_no_proxy_5(self) -> None:
        import urllib3

        config = ConfigDict()
        self.overrideEnv("http_proxy", "http://myproxy:8080")
        self.overrideEnv("no_proxy", "xyz,abc.def.gh,abc.gh,ample.com")
        base_url = "http://www.example.com/path/port"
        manager = default_urllib3_manager(config=config, base_url=base_url)
        self.assertIsInstance(manager, urllib3.ProxyManager)
        self.assertTrue(hasattr(manager, "proxy"))
        self.assertEqual(manager.proxy.scheme, "http")
        self.assertEqual(manager.proxy.host, "myproxy")
        self.assertEqual(manager.proxy.port, 8080)

    def test_environment_no_proxy_6(self) -> None:
        import urllib3

        config = ConfigDict()
        self.overrideEnv("http_proxy", "http://myproxy:8080")
        self.overrideEnv("no_proxy", "xyz,abc.def.gh,abc.gh,ample.com")
        base_url = "http://ample.com.org/path/port"
        manager = default_urllib3_manager(config=config, base_url=base_url)
        self.assertIsInstance(manager, urllib3.ProxyManager)
        self.assertTrue(hasattr(manager, "proxy"))
        self.assertEqual(manager.proxy.scheme, "http")
        self.assertEqual(manager.proxy.host, "myproxy")
        self.assertEqual(manager.proxy.port, 8080)

    def test_environment_no_proxy_ipv4_address_1(self) -> None:
        import urllib3

        config = ConfigDict()
        self.overrideEnv("http_proxy", "http://myproxy:8080")
        self.overrideEnv("no_proxy", "xyz,abc.def.gh,192.168.0.10,ample.com")
        base_url = "http://192.168.0.10/path/port"
        manager = default_urllib3_manager(config=config, base_url=base_url)
        self.assertNotIsInstance(manager, urllib3.ProxyManager)
        self.assertIsInstance(manager, urllib3.PoolManager)

    def test_environment_no_proxy_ipv4_address_2(self) -> None:
        import urllib3

        config = ConfigDict()
        self.overrideEnv("http_proxy", "http://myproxy:8080")
        self.overrideEnv("no_proxy", "xyz,abc.def.gh,192.168.0.10,ample.com")
        base_url = "http://192.168.0.10:8888/path/port"
        manager = default_urllib3_manager(config=config, base_url=base_url)
        self.assertNotIsInstance(manager, urllib3.ProxyManager)
        self.assertIsInstance(manager, urllib3.PoolManager)

    def test_environment_no_proxy_ipv4_address_3(self) -> None:
        import urllib3

        config = ConfigDict()
        self.overrideEnv("http_proxy", "http://myproxy:8080")
        self.overrideEnv(
            "no_proxy", "xyz,abc.def.gh,ff80:1::/64,192.168.0.0/24,ample.com"
        )
        base_url = "http://192.168.0.10/path/port"
        manager = default_urllib3_manager(config=config, base_url=base_url)
        self.assertNotIsInstance(manager, urllib3.ProxyManager)
        self.assertIsInstance(manager, urllib3.PoolManager)

    def test_environment_no_proxy_ipv6_address_1(self) -> None:
        import urllib3

        config = ConfigDict()
        self.overrideEnv("http_proxy", "http://myproxy:8080")
        self.overrideEnv("no_proxy", "xyz,abc.def.gh,ff80:1::affe,ample.com")
        base_url = "http://[ff80:1::affe]/path/port"
        manager = default_urllib3_manager(config=config, base_url=base_url)
        self.assertNotIsInstance(manager, urllib3.ProxyManager)
        self.assertIsInstance(manager, urllib3.PoolManager)

    def test_environment_no_proxy_ipv6_address_2(self) -> None:
        import urllib3

        config = ConfigDict()
        self.overrideEnv("http_proxy", "http://myproxy:8080")
        self.overrideEnv("no_proxy", "xyz,abc.def.gh,ff80:1::affe,ample.com")
        base_url = "http://[ff80:1::affe]:1234/path/port"
        manager = default_urllib3_manager(config=config, base_url=base_url)
        self.assertNotIsInstance(manager, urllib3.ProxyManager)
        self.assertIsInstance(manager, urllib3.PoolManager)

    def test_environment_no_proxy_ipv6_address_3(self) -> None:
        import urllib3

        config = ConfigDict()
        self.overrideEnv("http_proxy", "http://myproxy:8080")
        self.overrideEnv(
            "no_proxy", "xyz,abc.def.gh,192.168.0.0/24,ff80:1::/64,ample.com"
        )
        base_url = "http://[ff80:1::affe]/path/port"
        manager = default_urllib3_manager(config=config, base_url=base_url)
        self.assertNotIsInstance(manager, urllib3.ProxyManager)
        self.assertIsInstance(manager, urllib3.PoolManager)

    def test_config_proxy_custom_cls(self) -> None:
        import urllib3

        class CustomProxyManager(urllib3.ProxyManager):
            pass

        config = ConfigDict()
        config.set(b"http", b"proxy", b"http://localhost:3128/")
        manager = default_urllib3_manager(
            config=config, proxy_manager_cls=CustomProxyManager
        )
        self.assertIsInstance(manager, CustomProxyManager)

    def test_config_proxy_creds(self) -> None:
        import urllib3

        config = ConfigDict()
        config.set(b"http", b"proxy", b"http://jelmer:example@localhost:3128/")
        manager = default_urllib3_manager(config=config)
        assert isinstance(manager, urllib3.ProxyManager)
        self.assertEqual(
            manager.proxy_headers, {"proxy-authorization": "Basic amVsbWVyOmV4YW1wbGU="}
        )

    def test_config_no_verify_ssl(self) -> None:
        manager = default_urllib3_manager(config=None, cert_reqs="CERT_NONE")
        self.assertEqual(manager.connection_pool_kw["cert_reqs"], "CERT_NONE")

    def test_timeout_parameter(self) -> None:
        """Test that timeout parameter is passed to urllib3 manager."""
        timeout = 30
        manager = default_urllib3_manager(config=None, timeout=timeout)
        self.assertEqual(manager.connection_pool_kw["timeout"], timeout)

    def test_timeout_from_config(self) -> None:
        """Test that timeout can be configured via git config."""

        config = ConfigDict()
        config.set((b"http",), b"timeout", b"25")

        manager = default_urllib3_manager(config=config)
        self.assertEqual(manager.connection_pool_kw["timeout"], 25)

    def test_timeout_parameter_precedence(self) -> None:
        """Test that explicit timeout parameter takes precedence over config."""

        config = ConfigDict()
        config.set((b"http",), b"timeout", b"25")

        manager = default_urllib3_manager(config=config, timeout=15)
        self.assertEqual(manager.connection_pool_kw["timeout"], 15)

    def test_user_agent_default(self) -> None:
        """Test that default user agent is used when no config is set."""
        manager = default_urllib3_manager(config=None)
        expected_ua = default_user_agent_string()

        self.assertEqual(manager.headers["User-agent"], expected_ua)
        self.assertTrue(expected_ua.startswith("git/"))
        self.assertIn("dulwich", expected_ua)

    def test_user_agent_from_config(self) -> None:
        """Test that http.userAgent config is respected."""
        config = ConfigDict()
        config.set((b"http",), b"useragent", b"custom-agent/1.0")

        manager = default_urllib3_manager(config=config)
        self.assertEqual(manager.headers["User-agent"], "custom-agent/1.0")

    def test_user_agent_url_specific(self) -> None:
        """Test that URL-specific http.userAgent config is respected."""
        config = ConfigDict()
        config.set((b"http",), b"useragent", b"default-agent/1.0")
        config.set(
            (b"http", b"https://github.com/"),
            b"useragent",
            b"github-specific-agent/2.0",
        )

        # For github.com URL, should use the more specific config
        manager = default_urllib3_manager(
            config=config, base_url="https://github.com/user/repo"
        )
        self.assertEqual(manager.headers["User-agent"], "github-specific-agent/2.0")

        # For other URLs, should use the default config
        manager = default_urllib3_manager(
            config=config, base_url="https://gitlab.com/user/repo"
        )
        self.assertEqual(manager.headers["User-agent"], "default-agent/1.0")


class SubprocessSSHVendorTests(TestCase):
    def setUp(self) -> None:
        super().setUp()
        # Monkey Patch client subprocess popen
        self._orig_popen = dulwich.client.subprocess.Popen
        dulwich.client.subprocess.Popen = DummyPopen

    def tearDown(self) -> None:
        dulwich.client.subprocess.Popen = self._orig_popen

    def test_run_command_dashes(self) -> None:
        vendor = SubprocessSSHVendor()
        self.assertRaises(
            StrangeHostname,
            vendor.run_command,
            "--weird-host",
            "git-clone-url",
        )

    def test_run_command_password(self) -> None:
        vendor = SubprocessSSHVendor()
        self.assertRaises(
            NotImplementedError,
            vendor.run_command,
            "host",
            "git-clone-url",
            password="12345",
        )

    def test_run_command_password_and_privkey(self) -> None:
        vendor = SubprocessSSHVendor()
        self.assertRaises(
            NotImplementedError,
            vendor.run_command,
            "host",
            "git-clone-url",
            password="12345",
            key_filename="/tmp/id_rsa",
        )

    def test_run_command_with_port_username_and_privkey(self) -> None:
        expected = [
            "ssh",
            "-x",
            "-p",
            "2200",
            "-i",
            "/tmp/id_rsa",
        ]
        if DEFAULT_GIT_PROTOCOL_VERSION_FETCH:
            expected += [
                "-o",
                f"SetEnv GIT_PROTOCOL=version={DEFAULT_GIT_PROTOCOL_VERSION_FETCH}",
            ]
        expected += [
            "--",
            "user@host",
            "git-clone-url",
        ]

        vendor = SubprocessSSHVendor()
        command = vendor.run_command(
            "host",
            "git-clone-url",
            username="user",
            port="2200",
            key_filename="/tmp/id_rsa",
        )

        args = command.proc.args

        self.assertListEqual(expected, args[0])

    def test_run_with_ssh_command(self) -> None:
        expected = [
            "/path/to/ssh",
            "-o",
            "Option=Value",
            "-x",
        ]
        if DEFAULT_GIT_PROTOCOL_VERSION_FETCH:
            expected += [
                "-o",
                f"SetEnv GIT_PROTOCOL=version={DEFAULT_GIT_PROTOCOL_VERSION_FETCH}",
            ]
        expected += [
            "--",
            "host",
            "git-clone-url",
        ]

        vendor = SubprocessSSHVendor()
        command = vendor.run_command(
            "host",
            "git-clone-url",
            ssh_command="/path/to/ssh -o Option=Value",
        )

        args = command.proc.args
        self.assertListEqual(expected, args[0])


class PLinkSSHVendorTests(TestCase):
    def setUp(self) -> None:
        super().setUp()
        # Monkey Patch client subprocess popen
        self._orig_popen = dulwich.client.subprocess.Popen
        dulwich.client.subprocess.Popen = DummyPopen

    def tearDown(self) -> None:
        dulwich.client.subprocess.Popen = self._orig_popen

    def test_run_command_dashes(self) -> None:
        vendor = PLinkSSHVendor()
        self.assertRaises(
            StrangeHostname,
            vendor.run_command,
            "--weird-host",
            "git-clone-url",
        )

    def test_run_command_password_and_privkey(self) -> None:
        vendor = PLinkSSHVendor()

        warnings.simplefilter("always", UserWarning)
        self.addCleanup(warnings.resetwarnings)
        warnings_list, restore_warnings = setup_warning_catcher()
        self.addCleanup(restore_warnings)

        command = vendor.run_command(
            "host",
            "git-clone-url",
            password="12345",
            key_filename="/tmp/id_rsa",
        )

        expected_warning = UserWarning(
            "Invoking PLink with a password exposes the password in the process list."
        )

        for w in warnings_list:
            if type(w) is type(expected_warning) and w.args == expected_warning.args:
                break
        else:
            raise AssertionError(
                f"Expected warning {expected_warning!r} not in {warnings_list!r}"
            )

        args = command.proc.args

        if sys.platform == "win32":
            binary = ["plink.exe", "-ssh"]
        else:
            binary = ["plink", "-ssh"]
        expected = [
            *binary,
            "-pw",
            "12345",
            "-i",
            "/tmp/id_rsa",
            "host",
            "git-clone-url",
        ]
        self.assertListEqual(expected, args[0])

    def test_run_command_password(self) -> None:
        if sys.platform == "win32":
            binary = ["plink.exe", "-ssh"]
        else:
            binary = ["plink", "-ssh"]
        expected = [*binary, "-pw", "12345", "host", "git-clone-url"]

        vendor = PLinkSSHVendor()

        warnings.simplefilter("always", UserWarning)
        self.addCleanup(warnings.resetwarnings)
        warnings_list, restore_warnings = setup_warning_catcher()
        self.addCleanup(restore_warnings)

        command = vendor.run_command("host", "git-clone-url", password="12345")

        expected_warning = UserWarning(
            "Invoking PLink with a password exposes the password in the process list."
        )

        for w in warnings_list:
            if type(w) is type(expected_warning) and w.args == expected_warning.args:
                break
        else:
            raise AssertionError(
                f"Expected warning {expected_warning!r} not in {warnings_list!r}"
            )

        args = command.proc.args

        self.assertListEqual(expected, args[0])

    def test_run_command_with_port_username_and_privkey(self) -> None:
        if sys.platform == "win32":
            binary = ["plink.exe", "-ssh"]
        else:
            binary = ["plink", "-ssh"]
        expected = [
            *binary,
            "-P",
            "2200",
            "-i",
            "/tmp/id_rsa",
            "user@host",
            "git-clone-url",
        ]

        vendor = PLinkSSHVendor()
        command = vendor.run_command(
            "host",
            "git-clone-url",
            username="user",
            port="2200",
            key_filename="/tmp/id_rsa",
        )

        args = command.proc.args

        self.assertListEqual(expected, args[0])

    def test_run_with_ssh_command(self) -> None:
        expected = [
            "/path/to/plink",
            "-ssh",
            "host",
            "git-clone-url",
        ]

        vendor = PLinkSSHVendor()
        command = vendor.run_command(
            "host",
            "git-clone-url",
            ssh_command="/path/to/plink",
        )

        args = command.proc.args
        self.assertListEqual(expected, args[0])


class RsyncUrlTests(TestCase):
    def test_simple(self) -> None:
        self.assertEqual(parse_rsync_url("foo:bar/path"), (None, "foo", "bar/path"))
        self.assertEqual(
            parse_rsync_url("user@foo:bar/path"), ("user", "foo", "bar/path")
        )

    def test_path(self) -> None:
        self.assertRaises(ValueError, parse_rsync_url, "/path")


class CheckTransportAllowedTests(TestCase):
    def check(self, location, config=None, from_user=True) -> None:
        client, _ = get_transport_and_path(location, config=config)
        check_transport_allowed(client, config=config, from_user=from_user)

    def test_defaults_from_user(self) -> None:
        for location in (
            "https://example.com/repo.git",
            "http://example.com/repo.git",
            "git://example.com/repo",
            "ssh://example.com/repo",
            "git@example.com:repo.git",
            "/srv/repo",
            "file:///srv/repo",
        ):
            self.check(location, from_user=True)

    def test_defaults_not_from_user(self) -> None:
        for location in (
            "https://example.com/repo.git",
            "http://example.com/repo.git",
            "git://example.com/repo",
            "ssh://example.com/repo",
            "git@example.com:repo.git",
        ):
            self.check(location, from_user=False)
        for location in ("/srv/repo", "file:///srv/repo"):
            self.assertRaises(
                TransportNotAllowed,
                self.check,
                location,
                from_user=False,
            )

    def test_config_file_always(self) -> None:
        config = ConfigFile()
        config.set((b"protocol", b"file"), b"allow", b"always")
        self.check("/srv/repo", config=config, from_user=False)

    def test_config_never(self) -> None:
        config = ConfigFile()
        config.set((b"protocol", b"https"), b"allow", b"never")
        self.assertRaises(
            TransportNotAllowed,
            self.check,
            "https://example.com/repo.git",
            config=config,
            from_user=True,
        )

    def test_config_global_user(self) -> None:
        config = ConfigFile()
        config.set((b"protocol",), b"allow", b"user")
        self.check("https://example.com/repo.git", config=config, from_user=True)
        self.assertRaises(
            TransportNotAllowed,
            self.check,
            "https://example.com/repo.git",
            config=config,
            from_user=False,
        )

    def test_config_protocol_overrides_global(self) -> None:
        config = ConfigFile()
        config.set((b"protocol",), b"allow", b"never")
        config.set((b"protocol", b"file"), b"allow", b"always")
        self.check("/srv/repo", config=config, from_user=False)

        config = ConfigFile()
        config.set((b"protocol",), b"allow", b"always")
        config.set((b"protocol", b"https"), b"allow", b"never")
        self.assertRaises(
            TransportNotAllowed,
            self.check,
            "https://example.com/repo.git",
            config=config,
        )

    def test_config_insteadof(self) -> None:
        config = ConfigFile()
        config.set((b"url", b"/srv/"), b"insteadOf", b"https://example.com/")
        self.assertRaises(
            TransportNotAllowed,
            self.check,
            "https://example.com/repo.git",
            config=config,
            from_user=False,
        )

    def test_config_invalid_value(self) -> None:
        config = ConfigFile()
        config.set((b"protocol",), b"allow", b"sometimes")
        self.assertRaises(
            ValueError,
            self.check,
            "https://example.com/repo.git",
            config=config,
        )


class CheckWantsTests(TestCase):
    def test_fine(self) -> None:
        check_wants(
            [b"2f3dc7a53fb752a6961d3a56683df46d4d3bf262"],
            {b"refs/heads/blah": b"2f3dc7a53fb752a6961d3a56683df46d4d3bf262"},
        )

    def test_missing(self) -> None:
        self.assertRaises(
            InvalidWants,
            check_wants,
            [b"2f3dc7a53fb752a6961d3a56683df46d4d3bf262"],
            {b"refs/heads/blah": b"3f3dc7a53fb752a6961d3a56683df46d4d3bf262"},
        )

    def test_annotated(self) -> None:
        self.assertRaises(
            InvalidWants,
            check_wants,
            [b"2f3dc7a53fb752a6961d3a56683df46d4d3bf262"],
            {
                b"refs/heads/blah": b"3f3dc7a53fb752a6961d3a56683df46d4d3bf262",
                b"refs/heads/blah^{}": b"2f3dc7a53fb752a6961d3a56683df46d4d3bf262",
            },
        )


class ReadShallowUpdatesTests(TestCase):
    def test_fine(self) -> None:
        (new_shallow, new_unshallow) = _read_shallow_updates(
            [
                b"shallow 2f3dc7a53fb752a6961d3a56683df46d4d3bf262\n",
                b"unshallow 3f3dc7a53fb752a6961d3a56683df46d4d3bf262\n",
            ]
        )
        self.assertEqual({b"2f3dc7a53fb752a6961d3a56683df46d4d3bf262"}, new_shallow)
        self.assertEqual({b"3f3dc7a53fb752a6961d3a56683df46d4d3bf262"}, new_unshallow)

    def test_embedded_newline(self) -> None:
        # pkt-lines are length-framed, so a single packet can carry an
        # internal newline that strip() leaves in place
        self.assertRaises(
            GitProtocolError,
            _read_shallow_updates,
            [b"shallow " + b"a" * 40 + b"\n" + b"b" * 40 + b"\n"],
        )

    def test_non_hex(self) -> None:
        self.assertRaises(
            GitProtocolError,
            _read_shallow_updates,
            [b"shallow " + b"z" * 40 + b"\n"],
        )

    def test_unknown_command(self) -> None:
        self.assertRaises(
            GitProtocolError,
            _read_shallow_updates,
            [b"deepen 2f3dc7a53fb752a6961d3a56683df46d4d3bf262\n"],
        )


class ReadShallowUpdatesV2Tests(TestCase):
    def test_section_present(self) -> None:
        rin = BytesIO(
            pkt_line(b"shallow-info\n")
            + pkt_line(b"shallow 2f3dc7a53fb752a6961d3a56683df46d4d3bf262\n")
            + b"0001"
            + pkt_line(b"packfile\n")
        )
        proto = Protocol(rin.read, None)
        (new_shallow, new_unshallow) = _read_shallow_updates_v2(proto)
        self.assertEqual({b"2f3dc7a53fb752a6961d3a56683df46d4d3bf262"}, new_shallow)
        self.assertEqual(set(), new_unshallow)
        self.assertEqual(b"packfile\n", proto.read_pkt_line())

    def test_empty_section(self) -> None:
        # A shallow client fetching without a depth change gets a
        # shallow-info section with no shallow or unshallow lines.
        rin = BytesIO(pkt_line(b"shallow-info\n") + b"0001" + pkt_line(b"packfile\n"))
        proto = Protocol(rin.read, None)
        (new_shallow, new_unshallow) = _read_shallow_updates_v2(proto)
        self.assertEqual(set(), new_shallow)
        self.assertEqual(set(), new_unshallow)
        self.assertEqual(b"packfile\n", proto.read_pkt_line())

    def test_section_absent(self) -> None:
        rin = BytesIO(pkt_line(b"packfile\n"))
        proto = Protocol(rin.read, None)
        (new_shallow, new_unshallow) = _read_shallow_updates_v2(proto)
        self.assertEqual(set(), new_shallow)
        self.assertEqual(set(), new_unshallow)
        self.assertEqual(b"packfile\n", proto.read_pkt_line())


class FetchPackResultTests(TestCase):
    def test_eq(self) -> None:
        self.assertEqual(
            FetchPackResult(
                {b"refs/heads/master": b"2f3dc7a53fb752a6961d3a56683df46d4d3bf262"},
                {},
                b"user/agent",
            ),
            FetchPackResult(
                {b"refs/heads/master": b"2f3dc7a53fb752a6961d3a56683df46d4d3bf262"},
                {},
                b"user/agent",
            ),
        )


class GitCredentialStoreTests(TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        with tempfile.NamedTemporaryFile(delete=False) as f:
            f.write(b"https://user:pass@example.org\n")
        cls.fname = f.name

    @classmethod
    def tearDownClass(cls) -> None:
        os.unlink(cls.fname)

    def test_nonmatching_scheme(self) -> None:
        result = list(
            get_credentials_from_store("http", "example.org", fnames=[self.fname])
        )
        self.assertEqual(result, [])

    def test_nonmatching_hostname(self) -> None:
        result = list(
            get_credentials_from_store("https", "noentry.org", fnames=[self.fname])
        )
        self.assertEqual(result, [])

    def test_match_without_username(self) -> None:
        result = list(
            get_credentials_from_store("https", "example.org", fnames=[self.fname])
        )
        self.assertEqual(result, [("user", "pass")])

    def test_match_with_matching_username(self) -> None:
        result = list(
            get_credentials_from_store(
                "https", "example.org", "user", fnames=[self.fname]
            )
        )
        self.assertEqual(result, [("user", "pass")])

    def test_no_match_with_nonmatching_username(self) -> None:
        result = list(
            get_credentials_from_store(
                "https", "example.org", "otheruser", fnames=[self.fname]
            )
        )
        self.assertEqual(result, [])


class RemoteErrorFromStderrTests(TestCase):
    def test_nothing(self) -> None:
        self.assertEqual(_remote_error_from_stderr(None), HangupException())

    def test_error_line(self) -> None:
        b = BytesIO(
            b"""\
This is some random output.
ERROR: This is the actual error
with a tail
"""
        )
        self.assertEqual(
            _remote_error_from_stderr(b),
            GitProtocolError("This is the actual error"),
        )

    def test_no_error_line(self) -> None:
        b = BytesIO(
            b"""\
This is output without an error line.
And this line is just random noise, too.
"""
        )
        self.assertEqual(
            _remote_error_from_stderr(b),
            HangupException(
                [
                    b"This is output without an error line.",
                    b"And this line is just random noise, too.",
                ]
            ),
        )


class StderrDummyClient(TraditionalGitClient):
    def __init__(self, stdout: bytes, stderr: bytes) -> None:
        self.stdout = BytesIO(stdout)
        self.stderr = BytesIO(stderr)
        TraditionalGitClient.__init__(self)

    def _connect(self, service, path, protocol_version=None):
        return (
            Protocol(self.stdout.read, BytesIO().write),
            lambda: False,
            self.stderr,
        )


class HangupBeforeAdvertisementTests(TestCase):
    def expected(self):
        return HangupException([b"Permission denied (publickey)."])

    def test_get_refs(self) -> None:
        c = StderrDummyClient(b"", b"Permission denied (publickey).\n")
        with self.assertRaises(HangupException) as cm:
            c.get_refs(b"/")
        self.assertEqual(self.expected(), cm.exception)

    def test_get_refs_v2_capabilities(self) -> None:
        c = StderrDummyClient(b"000eversion 2\n", b"Permission denied (publickey).\n")
        with self.assertRaises(HangupException) as cm:
            c.get_refs(b"/", protocol_version=2)
        self.assertEqual(self.expected(), cm.exception)

    def test_fetch_pack(self) -> None:
        c = StderrDummyClient(b"", b"Permission denied (publickey).\n")
        with self.assertRaises(HangupException) as cm:
            c.fetch_pack(b"/", lambda heads, depth=None: [], None, None)
        self.assertEqual(self.expected(), cm.exception)


class TestExtractAgentAndSymrefs(TestCase):
    def test_extract_agent_and_symrefs(self) -> None:
        (symrefs, agent) = _extract_symrefs_and_agent(
            [b"agent=git/2.31.1", b"symref=HEAD:refs/heads/master"]
        )
        self.assertEqual(agent, b"git/2.31.1")
        self.assertEqual(symrefs, {b"HEAD": b"refs/heads/master"})


class TestBuildLsRefsRequestV2(TestCase):
    def test_with_sha256_object_format(self) -> None:
        server_caps = {b"object-format=sha256\n", b"ls-refs=unborn\n"}
        cmd_packets, arg_packets = build_ls_refs_request_v2(server_caps, "sha256", None)

        # Check exact command packets (before delimiter)
        self.assertEqual(
            cmd_packets,
            [b"command=ls-refs\n", b"agent=" + agent_string(), b"object-format=sha256"],
        )

        # Check exact argument packets (after delimiter)
        self.assertEqual(
            arg_packets,
            [b"peel", b"symrefs", b"unborn", b"ref-prefix HEAD", b"ref-prefix refs/"],
        )

    def test_without_object_format(self) -> None:
        server_caps = {b"ls-refs=unborn\n"}
        cmd_packets, arg_packets = build_ls_refs_request_v2(server_caps, None, None)

        # Check exact command packets (before delimiter)
        self.assertEqual(
            cmd_packets,
            [b"command=ls-refs\n", b"agent=" + agent_string()],
        )

        # Check exact argument packets (after delimiter)
        self.assertEqual(
            arg_packets,
            [b"peel", b"symrefs", b"unborn", b"ref-prefix HEAD", b"ref-prefix refs/"],
        )

    def test_custom_ref_prefix(self) -> None:
        server_caps = {b"ls-refs\n"}
        custom_prefixes = [b"refs/heads/main", b"refs/tags/v1.0"]
        cmd_packets, arg_packets = build_ls_refs_request_v2(
            server_caps, None, custom_prefixes
        )

        # Check exact command packets
        self.assertEqual(
            cmd_packets,
            [b"command=ls-refs\n", b"agent=" + agent_string()],
        )

        # Check exact argument packets include custom prefixes
        # Note: ls-refs alone does NOT trigger unborn support
        self.assertEqual(
            arg_packets,
            [
                b"peel",
                b"symrefs",
                b"ref-prefix refs/heads/main",
                b"ref-prefix refs/tags/v1.0",
            ],
        )

    def test_ls_refs_without_unborn(self) -> None:
        # Test case for GitHub issue #2104: Gerrit 3.12.2 advertises ls-refs
        # but not ls-refs=unborn, and should not receive unborn argument
        server_caps = {b"ls-refs\n", b"fetch=shallow\n", b"server-option\n"}
        cmd_packets, arg_packets = build_ls_refs_request_v2(server_caps, None, None)

        # Check exact command packets
        self.assertEqual(
            cmd_packets,
            [b"command=ls-refs\n", b"agent=" + agent_string()],
        )

        # Should not include unborn argument when server only advertises ls-refs
        # without explicitly advertising ls-refs=unborn
        self.assertEqual(
            arg_packets,
            [b"peel", b"symrefs", b"ref-prefix HEAD", b"ref-prefix refs/"],
        )

    def test_no_unborn_support(self) -> None:
        server_caps = {b"fetch=shallow\n"}  # No ls-refs capability
        cmd_packets, arg_packets = build_ls_refs_request_v2(server_caps, None, None)

        # Check exact command packets
        self.assertEqual(
            cmd_packets,
            [b"command=ls-refs\n", b"agent=" + agent_string()],
        )

        # Should not include unborn argument
        self.assertEqual(
            arg_packets,
            [b"peel", b"symrefs", b"ref-prefix HEAD", b"ref-prefix refs/"],
        )


class TestBuildFetchRequestV2(TestCase):
    def test_with_sha256_object_format(self) -> None:
        cmd_packets = build_fetch_request_v2("sha256")

        # Check exact command packets
        self.assertEqual(
            cmd_packets,
            [b"command=fetch\n", b"agent=" + agent_string(), b"object-format=sha256"],
        )

    def test_without_object_format(self) -> None:
        cmd_packets = build_fetch_request_v2(None)

        # Check exact command packets
        self.assertEqual(
            cmd_packets,
            [b"command=fetch\n", b"agent=" + agent_string()],
        )

    def test_with_sha1_object_format(self) -> None:
        cmd_packets = build_fetch_request_v2("sha1")

        # Check exact command packets
        self.assertEqual(
            cmd_packets,
            [b"command=fetch\n", b"agent=" + agent_string(), b"object-format=sha1"],
        )


class TestPackfileUris(TestCase):
    def setUp(self) -> None:
        super().setUp()
        self.rin = BytesIO()
        self.rout = BytesIO()

    def test_download_packfile_from_uri_success(self) -> None:
        # Create a mock packfile content
        packfile_data = b"PACK\x00\x00\x00\x02\x00\x00\x00\x00" + b"test data" * 100
        expected_hash = hashlib.sha1(packfile_data).hexdigest().encode("ascii")

        # Mock HTTP response
        mock_response = Mock()
        mock_response.close = Mock()

        def mock_read(size):
            if mock_read.pos < len(packfile_data):
                chunk = packfile_data[mock_read.pos : mock_read.pos + size]
                mock_read.pos += len(chunk)
                return chunk
            return b""

        mock_read.pos = 0

        def mock_http_request(url):
            return mock_response, mock_read

        collected_data = BytesIO()

        def pack_data_callback(data):
            collected_data.write(data)
            return len(data)

        # Test successful download
        _download_packfile_from_uri(
            "https://example.com/pack.pack",
            expected_hash,
            "sha1",
            pack_data_callback,
            None,
            mock_http_request,
        )

        self.assertEqual(collected_data.getvalue(), packfile_data)
        mock_response.close.assert_called_once()

    def test_download_packfile_from_uri_hash_mismatch(self) -> None:
        packfile_data = b"PACK\x00\x00\x00\x02\x00\x00\x00\x00"
        wrong_hash = b"0000000000000000000000000000000000000000"

        mock_response = Mock()
        mock_response.close = Mock()

        def mock_read(size):
            if mock_read.pos < len(packfile_data):
                chunk = packfile_data[mock_read.pos : mock_read.pos + size]
                mock_read.pos += len(chunk)
                return chunk
            return b""

        mock_read.pos = 0

        def mock_http_request(url):
            return mock_response, mock_read

        def pack_data_callback(data):
            return len(data)

        # Test hash mismatch
        with self.assertRaises(GitProtocolError) as cm:
            _download_packfile_from_uri(
                "https://example.com/pack.pack",
                wrong_hash,
                "sha1",
                pack_data_callback,
                None,
                mock_http_request,
            )

        self.assertIn("hash mismatch", str(cm.exception))
        mock_response.close.assert_called_once()

    def test_download_packfile_from_uri_no_data_written_on_hash_mismatch(
        self,
    ) -> None:
        """Verify that NO data is written when hash verification fails.

        This is the critical security test - we must ensure corrupted data
        never reaches the repository even if downloaded.
        """
        packfile_data = b"MALICIOUS DATA THAT SHOULD NOT BE WRITTEN"
        wrong_hash = b"0000000000000000000000000000000000000000"

        mock_response = Mock()
        mock_response.close = Mock()

        def mock_read(size):
            if mock_read.pos < len(packfile_data):
                chunk = packfile_data[mock_read.pos : mock_read.pos + size]
                mock_read.pos += len(chunk)
                return chunk
            return b""

        mock_read.pos = 0

        def mock_http_request(url):
            return mock_response, mock_read

        # Track what gets written
        written_data = BytesIO()
        write_count = [0]

        def pack_data_callback(data):
            write_count[0] += 1
            written_data.write(data)
            return len(data)

        # Test hash mismatch - should raise error
        with self.assertRaises(GitProtocolError):
            _download_packfile_from_uri(
                "https://example.com/pack.pack",
                wrong_hash,
                "sha1",
                pack_data_callback,
                None,
                mock_http_request,
            )

        # CRITICAL: Verify NO data was written to pack_data callback
        self.assertEqual(
            write_count[0],
            0,
            "pack_data callback should NEVER be called when hash verification fails",
        )
        self.assertEqual(
            written_data.getvalue(),
            b"",
            "NO data should be written when hash verification fails",
        )

    def test_download_packfile_from_uri_non_https(self) -> None:
        def mock_http_request(url):
            pass

        def pack_data_callback(data):
            return len(data)

        # Test non-HTTPS URI rejection
        with self.assertRaises(GitProtocolError) as cm:
            _download_packfile_from_uri(
                "http://example.com/pack.pack",
                b"hash",
                "sha1",
                pack_data_callback,
                None,
                mock_http_request,
            )

        self.assertIn("HTTPS", str(cm.exception))

    def test_handle_upload_pack_tail_with_packfile_uris(self) -> None:
        # Create mock packfile data
        packfile_data = b"PACK\x00\x00\x00\x02\x00\x00\x00\x00"
        expected_hash = hashlib.sha1(packfile_data).hexdigest().encode("ascii")

        # Build protocol response with packfile-uris using proper pkt-line format
        self.rin.write(
            pkt_line(b"packfile-uris\n")
            + pkt_line(
                b"https://cdn.example.com/pack1.pack sha1 " + expected_hash + b"\n"
            )
            + pkt_line(b"packfile\n")
            + b"0000"
        )
        self.rin.seek(0)

        proto = Protocol(self.rin.read, self.rout.write)

        # Mock HTTP request
        mock_response = Mock()
        mock_response.close = Mock()

        def mock_read(size):
            if mock_read.pos < len(packfile_data):
                chunk = packfile_data[mock_read.pos : mock_read.pos + size]
                mock_read.pos += len(chunk)
                return chunk
            return b""

        mock_read.pos = 0

        def mock_http_request(url):
            return mock_response, mock_read

        class DummyGraphWalker:
            def ack(self, sha):
                pass

            def nak(self):
                pass

        collected_data = BytesIO()

        def pack_data_callback(data):
            collected_data.write(data)
            return len(data)

        # Test with packfile-uris
        _handle_upload_pack_tail(
            proto,
            {CAPABILITY_SIDE_BAND_64K},
            DummyGraphWalker(),
            pack_data_callback,
            None,
            protocol_version=2,
            http_request=mock_http_request,
        )

        self.assertEqual(collected_data.getvalue(), packfile_data)
        mock_response.close.assert_called_once()

    def test_handle_upload_pack_tail_packfile_uris_without_http_request(self) -> None:
        # Build protocol response with packfile-uris using proper pkt-line format
        self.rin.write(
            pkt_line(b"packfile-uris\n")
            + pkt_line(b"https://cdn.example.com/pack1.pack sha1 abc123\n")
            + pkt_line(b"packfile\n")
            + b"0000"
        )
        self.rin.seek(0)

        proto = Protocol(self.rin.read, self.rout.write)

        class DummyGraphWalker:
            def ack(self, sha):
                pass

            def nak(self):
                pass

        def pack_data_callback(data):
            return len(data)

        # Test that it raises error when http_request is None
        with self.assertRaises(GitProtocolError) as cm:
            _handle_upload_pack_tail(
                proto,
                {CAPABILITY_SIDE_BAND_64K},
                DummyGraphWalker(),
                pack_data_callback,
                None,
                protocol_version=2,
                http_request=None,
            )

        self.assertIn("does not support URI downloads", str(cm.exception))

    def test_verify_and_read_sha256(self) -> None:
        """Test verify_and_read() with SHA-256 hash algorithm."""
        data = b"test data for sha256"
        expected_hash = hashlib.sha256(data).hexdigest().encode("ascii")

        # Create a read function
        pos = [0]

        def read_func(size):
            if pos[0] < len(data):
                chunk = data[pos[0] : pos[0] + size]
                pos[0] += len(chunk)
                return chunk
            return b""

        # Verify and read
        chunks = list(verify_and_read(read_func, expected_hash, "sha256"))
        result = b"".join(chunks)

        self.assertEqual(result, data)

    def test_verify_and_read_unsupported_algorithm(self) -> None:
        """Test verify_and_read() with unsupported hash algorithm."""

        def read_func(size):
            return b"data"

        # Should raise ValueError for unsupported algorithm
        with self.assertRaises(ValueError) as cm:
            list(verify_and_read(read_func, b"hash", "md5"))

        self.assertIn("Unsupported hash algorithm", str(cm.exception))


class TestPackDataProgressWrapper(TestCase):
    """Tests for PackDataProgressWrapper."""

    def test_integration_with_fetch(self) -> None:
        """Test that progress wrapper is used and called during pack data reception."""
        # Test that the wrapper is correctly invoked with pack data
        mock_write = Mock(return_value=12)
        progress_messages = []

        def progress_callback(msg: bytes) -> None:
            progress_messages.append(msg)

        wrapper = PackDataProgressWrapper(
            mock_write,
            progress_callback,
            report_interval=0.01,
            report_byte_threshold=512,
        )

        # Simulate what happens during fetch: receive pack header
        num_objects = 100
        header = b"PACK" + pack(">L", 2) + pack(">L", num_objects)
        wrapper(header)

        # Verify header was parsed
        self.assertEqual(wrapper.total_objects, num_objects)
        self.assertTrue(wrapper.header_parsed)

        # Simulate receiving data chunks (like during network transfer)
        for i in range(5):
            wrapper(b"data" * 256)  # 1KB chunks
            time.sleep(0.02)  # Allow time-based reporting to trigger

        # Finalize
        wrapper.finalize()

        # Verify write was called for each chunk
        self.assertEqual(mock_write.call_count, 6)  # header + 5 data chunks

        # Verify progress messages were generated
        self.assertGreater(len(progress_messages), 0, "Expected progress messages")

        # Check for "Receiving objects" messages
        receiving_msgs = [
            msg for msg in progress_messages if b"Receiving objects:" in msg
        ]
        self.assertGreater(
            len(receiving_msgs), 0, "Expected 'Receiving objects' messages"
        )

        # Check for final "done" message
        has_done = any(b"done." in msg for msg in progress_messages)
        self.assertTrue(has_done, "Expected final 'done' message")

    def test_basic_progress_tracking(self) -> None:
        """Test that progress wrapper tracks bytes received."""
        output = BytesIO()
        progress_messages = []

        def progress_callback(msg: bytes) -> None:
            progress_messages.append(msg)

        wrapper = PackDataProgressWrapper(output.write, progress_callback)

        # Write some data
        test_data = b"test data chunk"
        result = wrapper(test_data)

        self.assertEqual(result, len(test_data))
        self.assertEqual(output.getvalue(), test_data)
        self.assertEqual(wrapper.bytes_received, len(test_data))

    def test_header_parsing(self) -> None:
        """Test that pack header is correctly parsed."""
        output = BytesIO()
        progress_messages = []

        def progress_callback(msg: bytes) -> None:
            progress_messages.append(msg)

        wrapper = PackDataProgressWrapper(output.write, progress_callback)

        # Create a valid pack header: "PACK" + version (2) + num_objects (100)
        header = b"PACK" + pack(">L", 2) + pack(">L", 100)

        wrapper(header)

        self.assertEqual(wrapper.header_parsed, True)
        self.assertEqual(wrapper.total_objects, 100)

    def test_progress_reporting(self) -> None:
        """Test that progress messages are generated."""
        output = BytesIO()
        progress_messages = []

        def progress_callback(msg: bytes) -> None:
            progress_messages.append(msg)

        # Use a short report interval for testing
        wrapper = PackDataProgressWrapper(
            output.write,
            progress_callback,
            report_interval=0.01,
            report_byte_threshold=1,
        )

        # Write pack header
        header = b"PACK" + pack(">L", 2) + pack(">L", 100)
        wrapper(header)

        # Write more data to trigger progress report
        wrapper(b"x" * 1024)
        time.sleep(0.02)  # Wait for report interval
        wrapper(b"y" * 1024)

        # Should have at least one progress message
        self.assertGreater(len(progress_messages), 0)

        # Check message format
        for msg in progress_messages:
            self.assertIn(b"Receiving objects:", msg)
            self.assertIn(b"MiB", msg)

    def test_finalize(self) -> None:
        """Test that finalize() generates final progress message."""
        output = BytesIO()
        progress_messages = []

        def progress_callback(msg: bytes) -> None:
            progress_messages.append(msg)

        wrapper = PackDataProgressWrapper(output.write, progress_callback)

        # Write pack header and some data
        header = b"PACK" + pack(">L", 2) + pack(">L", 50)
        wrapper(header)
        wrapper(b"x" * 1024)

        # Call finalize
        wrapper.finalize()

        # Should have a final message with newline
        self.assertGreater(len(progress_messages), 0)
        final_msg = progress_messages[-1]
        self.assertIn(b"Receiving objects:", final_msg)
        self.assertIn(b"done.\n", final_msg)

    def test_no_progress_callback(self) -> None:
        """Test that wrapper works without progress callback."""
        output = BytesIO()

        # No progress callback
        wrapper = PackDataProgressWrapper(output.write, None)

        # Should work without errors
        header = b"PACK" + pack(">L", 2) + pack(">L", 100)
        wrapper(header)
        wrapper(b"x" * 1024)
        wrapper.finalize()

        # Data should still be written
        self.assertGreater(len(output.getvalue()), 0)

    def test_invalid_header(self) -> None:
        """Test that wrapper handles invalid pack headers gracefully."""
        output = BytesIO()
        progress_messages = []

        def progress_callback(msg: bytes) -> None:
            progress_messages.append(msg)

        wrapper = PackDataProgressWrapper(output.write, progress_callback)

        # Write invalid header
        wrapper(b"INVALID_HEADER_DATA")

        # Should not have parsed the header
        self.assertEqual(wrapper.header_parsed, False)
        self.assertIsNone(wrapper.total_objects)

        # But data should still be written
        self.assertEqual(output.getvalue(), b"INVALID_HEADER_DATA")

    def test_large_transfer(self) -> None:
        """Test progress reporting with large data transfers."""
        output = BytesIO()
        progress_messages = []

        def progress_callback(msg: bytes) -> None:
            progress_messages.append(msg)

        # Use fast report settings for testing
        wrapper = PackDataProgressWrapper(
            output.write,
            progress_callback,
            report_interval=0.01,
            report_byte_threshold=1024,
        )

        # Write pack header
        header = b"PACK" + pack(">L", 2) + pack(">L", 1000)
        wrapper(header)

        # Simulate large transfer with multiple chunks
        chunk_size = 1024
        num_chunks = 100
        for i in range(num_chunks):
            wrapper(b"x" * chunk_size)

        wrapper.finalize()

        # Should have multiple progress reports
        self.assertGreater(
            len(progress_messages),
            1,
            "Expected multiple progress messages for large transfer",
        )

        # Verify all messages are well-formed
        for msg in progress_messages:
            self.assertIn(b"Receiving objects:", msg)

        # Last message should indicate completion
        self.assertIn(b"done.", progress_messages[-1])

    def test_write_function_failure_propagates(self) -> None:
        """Test that exceptions from write function are propagated."""

        class FailingWriter:
            def write(self, data: bytes) -> int:
                raise OSError("Disk full")

        wrapper = PackDataProgressWrapper(FailingWriter().write, None)

        # Exception should be propagated
        with self.assertRaises(OSError) as cm:
            wrapper(b"test data")

        self.assertIn("Disk full", str(cm.exception))

    def test_multiple_small_chunks(self) -> None:
        """Test that header parsing works when header arrives in small chunks."""
        output = BytesIO()
        wrapper = PackDataProgressWrapper(output.write, None)

        # Send pack header byte by byte
        header = b"PACK" + pack(">L", 2) + pack(">L", 42)
        for byte in header:
            wrapper(bytes([byte]))

        # Header should be parsed after receiving all 12 bytes
        self.assertTrue(wrapper.header_parsed)
        self.assertEqual(wrapper.total_objects, 42)
        self.assertEqual(output.getvalue(), header)

    def test_finalize_zero_elapsed_time(self) -> None:
        """Test that finalize works even when elapsed time is 0 (e.g., on Windows)."""
        output = BytesIO()
        progress_messages = []

        def progress_callback(msg: bytes) -> None:
            progress_messages.append(msg)

        wrapper = PackDataProgressWrapper(output.write, progress_callback)

        # Write pack header and some data
        header = b"PACK" + pack(">L", 2) + pack(">L", 50)
        wrapper(header)
        wrapper(b"x" * 1024)

        # Mock time.time to return the same value as start_time (elapsed = 0)
        with patch("time.time", return_value=wrapper.start_time):
            wrapper.finalize()

        # Should still have a final message even with 0 elapsed time
        self.assertGreater(
            len(progress_messages), 0, "Expected final message even with 0 elapsed time"
        )
        final_msg = progress_messages[-1]
        self.assertIn(b"done.\n", final_msg)
        self.assertIn(b"0.00 MiB/s", final_msg)  # Speed should be 0 when elapsed is 0

    def test_progress_reporting_zero_elapsed_time(self) -> None:
        """Test that progress reports work even when elapsed time is 0 (e.g., on Windows)."""
        output = BytesIO()
        progress_messages = []

        def progress_callback(msg: bytes) -> None:
            progress_messages.append(msg)

        wrapper = PackDataProgressWrapper(
            output.write,
            progress_callback,
            report_interval=0.01,
            report_byte_threshold=1024,
        )

        # Write pack header
        header = b"PACK" + pack(">L", 2) + pack(">L", 100)
        wrapper(header)

        # Mock time.time to always return start_time (elapsed = 0)
        with patch("time.time", return_value=wrapper.start_time):
            # Write chunks that should trigger byte-threshold reports
            wrapper(b"x" * 1024)
            wrapper(b"y" * 1024)

        # Should have progress messages even with 0 elapsed time
        self.assertGreater(
            len(progress_messages),
            0,
            "Expected progress messages even with 0 elapsed time",
        )

        # All messages should contain "0.00 MiB/s" since elapsed time is 0
        for msg in progress_messages:
            self.assertIn(b"Receiving objects:", msg)
            self.assertIn(b"0.00 MiB/s", msg)
