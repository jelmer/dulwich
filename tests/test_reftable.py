# test_reftable.py -- Tests for the reftable refs storage format
# Copyright (C) 2025 Jelmer Vernooij <jelmer@jelmer.uk>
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

"""Tests for the reftable refs storage format."""

import os
import shutil
import tempfile
import unittest
from io import BytesIO

from dulwich.file import FileLocked
from dulwich.reftable import (
    REF_VALUE_REF,
    REF_VALUE_SYMREF,
    RefBlock,
    RefRecord,
    ReftableReader,
    ReftableRefsContainer,
    ReftableWriter,
    decode_varint_from_stream,
    encode_varint,
)


class TestVarintEncoding(unittest.TestCase):
    """Test varint encoding/decoding."""

    def test_encode_decode_small(self):
        """Test encoding/decoding small integers."""
        for i in range(128):
            encoded = encode_varint(i)
            stream = BytesIO(encoded)
            decoded = decode_varint_from_stream(stream)
            self.assertEqual(i, decoded)

    def test_encode_decode_large(self):
        """Test encoding/decoding larger integers."""
        test_values = [127, 128, 255, 256, 16383, 16384, 65535, 65536, 1048576]
        for i in test_values:
            encoded = encode_varint(i)
            stream = BytesIO(encoded)
            decoded = decode_varint_from_stream(stream)
            self.assertEqual(i, decoded)


class TestRefRecord(unittest.TestCase):
    """Test ref record encoding/decoding."""

    def test_encode_decode_ref(self):
        """Test encoding/decoding a direct ref."""
        sha = b"a" * 40
        ref = RefRecord(b"refs/heads/master", REF_VALUE_REF, sha)
        encoded = ref.encode()

        stream = BytesIO(encoded)
        decoded_ref, refname = RefRecord.decode(stream)

        self.assertEqual(ref.refname, decoded_ref.refname)
        self.assertEqual(ref.value_type, decoded_ref.value_type)
        self.assertEqual(ref.value, decoded_ref.value)
        self.assertEqual(b"refs/heads/master", refname)

    def test_encode_decode_symref(self):
        """Test encoding/decoding a symbolic ref."""
        target = b"refs/heads/main"
        ref = RefRecord(b"HEAD", REF_VALUE_SYMREF, target)
        encoded = ref.encode()

        stream = BytesIO(encoded)
        decoded_ref, refname = RefRecord.decode(stream)

        self.assertEqual(ref.refname, decoded_ref.refname)
        self.assertEqual(ref.value_type, decoded_ref.value_type)
        self.assertEqual(ref.value, decoded_ref.value)
        self.assertEqual(b"HEAD", refname)

    def test_prefix_compression(self):
        """Test prefix compression in ref encoding."""
        ref2 = RefRecord(b"refs/heads/main", REF_VALUE_REF, b"b" * 40)

        # Encode ref2 with ref1 as prefix
        encoded = ref2.encode(b"refs/heads/master")

        # Should be shorter due to common prefix
        encoded_no_prefix = ref2.encode()
        self.assertLess(len(encoded), len(encoded_no_prefix))

        # Decode should still work
        stream = BytesIO(encoded)
        _decoded_ref, refname = RefRecord.decode(stream, b"refs/heads/master")
        self.assertEqual(b"refs/heads/main", refname)


class TestRefBlock(unittest.TestCase):
    """Test ref block encoding/decoding."""

    def test_encode_decode_block(self):
        """Test encoding/decoding a ref block."""
        block = RefBlock()
        block.add_ref(b"refs/heads/master", REF_VALUE_REF, b"a" * 40)
        block.add_ref(b"refs/heads/main", REF_VALUE_REF, b"b" * 40)
        block.add_ref(b"HEAD", REF_VALUE_SYMREF, b"refs/heads/master")

        encoded = block.encode()
        decoded_block = RefBlock.decode(encoded)

        self.assertEqual(len(block.refs), len(decoded_block.refs))

        # Check that refs are sorted
        ref_names = [ref.refname for ref in decoded_block.refs]
        self.assertEqual(ref_names, sorted(ref_names))

    def test_decode_value_resembling_restart_table(self):
        """Test that object ids are not mistaken for the restart table."""
        for sha in (b"001c" + b"a" * 36, b"a" * 10 + b"00001c" + b"a" * 24):
            block = RefBlock()
            block.add_ref(b"refs/heads/develop", REF_VALUE_REF, sha, 0)
            block.add_ref(b"refs/heads/master", REF_VALUE_REF, b"b" * 40, 0)

            decoded_block = RefBlock.decode(block.encode())

            self.assertEqual(
                [(b"refs/heads/develop", sha), (b"refs/heads/master", b"b" * 40)],
                [(ref.refname, ref.value) for ref in decoded_block.refs],
            )

    def test_decode_invalid_restart_count(self):
        """Test that a restart table larger than the block is rejected."""
        block = RefBlock()
        block.add_ref(b"refs/heads/master", REF_VALUE_REF, b"a" * 40, 0)
        encoded = bytearray(block.encode())
        encoded[-30:-28] = b"\xff\xff"

        self.assertRaises(ValueError, RefBlock.decode, bytes(encoded))


class TestReftableIO(unittest.TestCase):
    """Test reftable file I/O."""

    def test_write_read_reftable(self):
        """Test writing and reading a reftable file."""
        with tempfile.NamedTemporaryFile() as f:
            # Write reftable
            writer = ReftableWriter(f)
            writer.add_ref(b"refs/heads/master", b"a" * 40)
            writer.add_ref(b"refs/heads/main", b"b" * 40)
            writer.add_symbolic_ref(b"HEAD", b"refs/heads/master")
            writer.write()

            # Read reftable
            f.seek(0)
            reader = ReftableReader(f)

            # Check refs
            master_ref = reader.get_ref(b"refs/heads/master")
            self.assertIsNotNone(master_ref)
            self.assertEqual(master_ref[0], REF_VALUE_REF)
            self.assertEqual(master_ref[1], b"a" * 40)

            main_ref = reader.get_ref(b"refs/heads/main")
            self.assertIsNotNone(main_ref)
            self.assertEqual(main_ref[0], REF_VALUE_REF)
            self.assertEqual(main_ref[1], b"b" * 40)

            head_ref = reader.get_ref(b"HEAD")
            self.assertIsNotNone(head_ref)
            self.assertEqual(head_ref[0], REF_VALUE_SYMREF)
            self.assertEqual(head_ref[1], b"refs/heads/master")


class TestReftableReader(unittest.TestCase):
    """Test reading ref blocks from a reftable."""

    HEADER = b"REFT" + b"\x01\x00\x10\x00" + b"\x00" * 16
    FOOTER = b"\x00" * 68

    def _records(self, name):
        return b"\x00" + bytes([len(name) << 3 | REF_VALUE_REF]) + name + b"\x00"

    def _block(self, name, sha, header_size):
        records = self._records(name) + bytes.fromhex(sha.decode())
        body = records + header_size.to_bytes(3, "big") + b"\x00\x01"
        return b"r" + (header_size + len(body)).to_bytes(3, "big") + body

    def test_multiple_blocks(self):
        first = self.HEADER + self._block(b"refs/heads/a", b"a" * 40, 28)
        second = self._block(b"refs/heads/b", b"b" * 40, 4)
        expected = {
            b"refs/heads/a": (REF_VALUE_REF, b"a" * 40),
            b"refs/heads/b": (REF_VALUE_REF, b"b" * 40),
        }
        for contents in (first + second, first.ljust(4096, b"\x00") + second):
            reader = ReftableReader(BytesIO(contents + self.FOOTER))
            self.assertEqual(expected, reader.all_refs())

    def test_invalid_block_length(self):
        first = self.HEADER + self._block(b"refs/heads/a", b"a" * 40, 28)
        for length in (b"\x00\x00\x00", b"\x00\xff\xff"):
            contents = first + b"r" + length + self.FOOTER
            self.assertRaises(ValueError, ReftableReader, BytesIO(contents))


class TestReftableRefsContainer(unittest.TestCase):
    """Test ReftableRefsContainer functionality."""

    def setUp(self):
        """Set up test environment."""
        self.test_dir = tempfile.mkdtemp()
        self.container = ReftableRefsContainer(self.test_dir)

    def tearDown(self):
        """Clean up test environment."""
        shutil.rmtree(self.test_dir)

    def test_empty_container(self):
        """Test operations on empty container."""
        self.assertEqual(set(), self.container.allkeys())
        with self.assertRaises(KeyError):
            self.container.read_loose_ref(b"refs/heads/master")

    def test_add_ref(self):
        """Test adding a reference."""
        sha = b"a" * 40
        success = self.container.add_if_new(b"refs/heads/master", sha)
        self.assertTrue(success)

        # Check ref exists
        self.assertIn(b"refs/heads/master", self.container.allkeys())
        self.assertEqual(sha, self.container.read_loose_ref(b"refs/heads/master"))

        # Adding again should fail
        success = self.container.add_if_new(b"refs/heads/master", b"b" * 40)
        self.assertFalse(success)

    def test_set_ref(self):
        """Test setting a reference."""
        sha1 = b"a" * 40
        sha2 = b"b" * 40

        # Set initial ref
        success = self.container.set_if_equals(b"refs/heads/master", None, sha1)
        self.assertTrue(success)

        # Update ref
        success = self.container.set_if_equals(b"refs/heads/master", sha1, sha2)
        self.assertTrue(success)
        self.assertEqual(sha2, self.container.read_loose_ref(b"refs/heads/master"))

        # Try to update with wrong old value
        success = self.container.set_if_equals(b"refs/heads/master", sha1, b"c" * 40)
        self.assertFalse(success)
        self.assertEqual(sha2, self.container.read_loose_ref(b"refs/heads/master"))

    def test_remove_ref(self):
        """Test removing a reference."""
        sha = b"a" * 40

        # Add ref
        self.container.add_if_new(b"refs/heads/master", sha)
        self.assertIn(b"refs/heads/master", self.container.allkeys())

        # Remove ref
        success = self.container.remove_if_equals(b"refs/heads/master", sha)
        self.assertTrue(success)
        self.assertNotIn(b"refs/heads/master", self.container.allkeys())

        # Try to remove again
        success = self.container.remove_if_equals(b"refs/heads/master", sha)
        self.assertFalse(success)

    def test_symbolic_ref(self):
        """Test symbolic references."""
        # Add target ref
        sha = b"a" * 40
        self.container.add_if_new(b"refs/heads/master", sha)

        # Add symbolic ref
        self.container.set_symbolic_ref(b"HEAD", b"refs/heads/master")

        # Check symbolic ref is stored correctly
        self.assertEqual(
            b"ref: refs/heads/master", self.container.read_loose_ref(b"HEAD")
        )
        self.assertIn(b"HEAD", self.container.allkeys())

        # Check that following the symref works
        self.assertEqual(sha, self.container[b"HEAD"])

    def test_packed_refs(self):
        """Test packed refs functionality."""
        refs = {
            b"refs/heads/master": b"a" * 40,
            b"refs/heads/main": b"b" * 40,
            b"refs/tags/v1.0": b"c" * 40,
        }

        # Add packed refs
        self.container.add_packed_refs(refs)

        # Check refs exist
        for refname, sha in refs.items():
            self.assertIn(refname, self.container.allkeys())
            self.assertEqual(sha, self.container.read_loose_ref(refname))

        # Get packed refs
        packed = self.container.get_packed_refs()
        for refname, sha in refs.items():
            self.assertEqual(sha, packed[refname])

    def test_multiple_table_files(self):
        """Test with multiple reftable files."""
        # Add some refs
        self.container.add_if_new(b"refs/heads/master", b"a" * 40)
        self.container.add_if_new(b"refs/heads/main", b"b" * 40)

        # Update a ref (creates new table file)
        self.container.set_if_equals(b"refs/heads/master", b"a" * 40, b"c" * 40)

        # Check updated ref
        self.assertEqual(b"c" * 40, self.container.read_loose_ref(b"refs/heads/master"))
        self.assertEqual(b"b" * 40, self.container.read_loose_ref(b"refs/heads/main"))

        # Should have multiple table files
        table_files = self.container._get_table_files()
        self.assertGreaterEqual(len(table_files), 2)

    def _write_tables_list(self, contents):
        tables_list_path = os.path.join(self.container.reftable_dir, "tables.list")
        with open(tables_list_path, "wb") as f:
            f.write(contents)

    def test_get_table_files_rejects_traversal(self):
        """A hostile tables.list must not name paths outside reftable_dir."""
        for bad in (
            b"../../evil.ref\n",
            b"/etc/hostname\n",
            b"..\n",
            b"sub/dir.ref\n",
            b"a\\b.ref\n",
            b"C:evil.ref\n",
        ):
            self._write_tables_list(bad)
            with self.assertRaises(ValueError):
                self.container._get_table_files()

    def test_get_table_files_accepts_basename(self):
        """A well-formed .ref basename is still resolved under reftable_dir."""
        self._write_tables_list(b"0x0000000000000001-0x0000000000000001-deadbeef.ref\n")
        (resolved,) = self.container._get_table_files()
        self.assertEqual(
            os.path.join(
                self.container.reftable_dir,
                "0x0000000000000001-0x0000000000000001-deadbeef.ref",
            ),
            resolved,
        )

    def test_allkeys_rejects_traversal(self):
        """A ref read through a traversing tables.list must not open the target."""
        outside = os.path.join(self.test_dir, "secret_outside.txt")
        with open(outside, "wb") as f:
            f.write(b"secret")
        self._write_tables_list(b"../../secret_outside.txt\n")
        with self.assertRaises(ValueError):
            self.container.allkeys()


class TestReftableLocking(unittest.TestCase):
    """Test the tables.list writer lock."""

    def setUp(self):
        self.test_dir = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.test_dir)
        self.container = ReftableRefsContainer(self.test_dir)

    def _lock_path(self):
        return os.path.join(self.container.reftable_dir, "tables.list.lock")

    def test_lock_held_during_write(self):
        with self.container._lock_tables_list():
            self.assertTrue(os.path.exists(self._lock_path()))
        self.assertFalse(os.path.exists(self._lock_path()))

    def test_write_fails_when_lock_held(self):
        other = ReftableRefsContainer(self.test_dir)
        with other._lock_tables_list():
            self.assertRaises(
                FileLocked,
                self.container.add_if_new,
                b"refs/heads/master",
                b"a" * 40,
            )
        self.assertTrue(self.container.add_if_new(b"refs/heads/master", b"a" * 40))

    def test_compare_and_swap_reads_under_lock(self):
        self.container.add_if_new(b"refs/heads/master", b"a" * 40)
        self.assertTrue(
            self.container.set_if_equals(b"refs/heads/master", b"a" * 40, b"b" * 40)
        )
        self.assertFalse(
            self.container.set_if_equals(b"refs/heads/master", b"a" * 40, b"c" * 40)
        )
        self.assertEqual(b"b" * 40, self.container.read_loose_ref(b"refs/heads/master"))

    def test_failed_write_leaves_tables_list_intact(self):
        self.container.add_if_new(b"refs/heads/master", b"a" * 40)
        before = self.container._get_table_files()

        class Boom(Exception):
            pass

        with self.assertRaises(Boom):
            with self.container._lock_tables_list():
                raise Boom
        self.assertFalse(os.path.exists(self._lock_path()))
        self.assertEqual(before, self.container._get_table_files())


if __name__ == "__main__":
    unittest.main()
