# test_credentials.py -- tests for credentials.py

# Copyright (C) 2022 Daniele Trifirò <daniele@iterative.ai>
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

from urllib.parse import urlparse

from dulwich.config import ConfigDict
from dulwich.credentials import (
    match_partial_url,
    match_urls,
    urlmatch_credential_sections,
)

from . import TestCase


class TestCredentialHelpersUtils(TestCase):
    def test_match_urls(self) -> None:
        url = urlparse("https://github.com/jelmer/dulwich/")
        url_1 = urlparse("https://github.com/jelmer/dulwich")
        url_2 = urlparse("https://github.com/jelmer")
        url_3 = urlparse("https://github.com")
        self.assertTrue(match_urls(url, url_1))
        self.assertTrue(match_urls(url, url_2))
        self.assertTrue(match_urls(url, url_3))

        non_matching = urlparse("https://git.sr.ht/")
        self.assertFalse(match_urls(url, non_matching))

    def test_match_urls_path_boundary(self) -> None:
        prefix = urlparse("https://example.com/private")
        self.assertTrue(match_urls(urlparse("https://example.com/private"), prefix))
        self.assertTrue(
            match_urls(urlparse("https://example.com/private/repo"), prefix)
        )
        # A sibling path that merely shares a string prefix must not match,
        # otherwise path-scoped credentials leak to it.
        self.assertFalse(
            match_urls(urlparse("https://example.com/private-evil"), prefix)
        )
        self.assertFalse(match_urls(urlparse("https://example.com/priv"), prefix))

    def test_match_urls_default_port(self) -> None:
        # An omitted port is the scheme's default port -- the same
        # endpoint -- so spelling it out must not change the match.
        self.assertTrue(
            match_urls(
                urlparse("https://example.com/repo"),
                urlparse("https://example.com:443/repo"),
            )
        )
        self.assertTrue(
            match_urls(
                urlparse("https://example.com:443/repo"),
                urlparse("https://example.com/repo"),
            )
        )
        self.assertTrue(
            match_urls(
                urlparse("http://example.com/repo"),
                urlparse("http://example.com:80/repo"),
            )
        )
        self.assertTrue(
            match_urls(
                urlparse("ssh://example.com/repo"),
                urlparse("ssh://example.com:22/repo"),
            )
        )
        self.assertTrue(
            match_urls(
                urlparse("git+ssh://example.com/repo"),
                urlparse("git+ssh://example.com:22/repo"),
            )
        )
        # Non-default ports still have to match exactly.
        self.assertFalse(
            match_urls(
                urlparse("https://example.com/repo"),
                urlparse("https://example.com:8443/repo"),
            )
        )
        self.assertFalse(
            match_urls(
                urlparse("https://example.com:8443/repo"),
                urlparse("https://example.com/repo"),
            )
        )
        self.assertFalse(
            match_urls(
                urlparse("http://example.com/repo"),
                urlparse("http://example.com:443/repo"),
            )
        )

    def test_match_partial_url(self) -> None:
        url = urlparse("https://github.com/jelmer/dulwich/")
        self.assertTrue(match_partial_url(url, "github.com"))
        self.assertFalse(match_partial_url(url, "github.com/jelmer/"))
        self.assertTrue(match_partial_url(url, "github.com/jelmer/dulwich"))
        self.assertFalse(match_partial_url(url, "github.com/jel"))
        self.assertFalse(match_partial_url(url, "github.com/jel/"))

    def test_match_partial_url_with_scheme(self) -> None:
        """Test match_partial_url with a URL that includes a scheme."""
        url = urlparse("https://github.com/jelmer/dulwich/")

        # Match with same scheme
        self.assertTrue(match_partial_url(url, "https://github.com"))
        self.assertTrue(match_partial_url(url, "https://github.com/jelmer/dulwich"))

        # No match with different scheme
        self.assertFalse(match_partial_url(url, "http://github.com"))
        self.assertFalse(match_partial_url(url, "ssh://github.com"))

    def test_urlmatch_credential_sections(self) -> None:
        config = ConfigDict()
        config.set((b"credential", "https://github.com"), b"helper", "foo")
        config.set((b"credential", "git.sr.ht"), b"helper", "foo")
        config.set(b"credential", b"helper", "bar")

        self.assertEqual(
            list(urlmatch_credential_sections(config, "https://github.com")),
            [
                (b"credential", b"https://github.com"),
                (b"credential",),
            ],
        )

        self.assertEqual(
            list(urlmatch_credential_sections(config, "https://git.sr.ht")),
            [
                (b"credential", b"git.sr.ht"),
                (b"credential",),
            ],
        )

        self.assertEqual(
            list(urlmatch_credential_sections(config, "missing_url")),
            [(b"credential",)],
        )

    def test_urlmatch_credential_sections_with_other_sections(self) -> None:
        """Test that non-credential sections are skipped."""
        config = ConfigDict()
        config.set((b"credential", "https://github.com"), b"helper", "foo")
        config.set(b"credential", b"helper", "bar")
        # Add some non-credential sections
        config.set(b"user", b"name", "Test User")
        config.set(b"core", b"editor", "vim")

        # Should only return credential sections
        result = list(urlmatch_credential_sections(config, "https://github.com"))
        self.assertEqual(
            result,
            [
                (b"credential", b"https://github.com"),
                (b"credential",),
            ],
        )
