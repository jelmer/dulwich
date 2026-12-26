# credentials.py -- support for git credential helpers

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

"""Support for git credential helpers.

https://git-scm.com/book/en/v2/Git-Tools-Credential-Storage

"""

__all__ = [
    "match_partial_url",
    "match_urls",
    "urlmatch_credential_sections",
]

import sys
from collections.abc import Iterator
from urllib.parse import ParseResult, urlparse

from .config import ConfigDict, SectionLike

# Default ports for the network schemes Dulwich can open (see
# _get_transport_and_path_from_url in client.py); file: URLs have no
# port. A URL that omits the port addresses the same endpoint as one
# that spells the default out, so a credential or http config section
# written one way must match a URL written the other -- otherwise the
# configured helper or settings are silently skipped. Ports that are
# not the scheme default still have to match exactly, so credentials
# scoped to one port do not leak to another.
_DEFAULT_PORTS = {
    "git": 9418,
    "git+ssh": 22,
    "http": 80,
    "https": 443,
    "ssh": 22,
}


def _effective_port(url: ParseResult) -> int | None:
    if url.port is not None:
        return url.port
    return _DEFAULT_PORTS.get(url.scheme)


def match_urls(url: ParseResult, url_prefix: ParseResult) -> bool:
    """Check if a URL matches a URL prefix.

    Args:
      url: Parsed URL to check
      url_prefix: Parsed URL prefix to match against

    Returns:
      True if url matches the prefix
    """
    base_match = (
        url.scheme == url_prefix.scheme
        and url.hostname == url_prefix.hostname
        and _effective_port(url) == _effective_port(url_prefix)
    )
    user_match = url.username == url_prefix.username if url_prefix.username else True
    # Match the path on path-segment boundaries, like git's urlmatch: a config
    # path scopes the entry to that path and anything below it, so "/foo"
    # matches "/foo" and "/foo/bar" but not "/foobar".
    prefix_path = url_prefix.path.rstrip("/")
    path_match = url.path == prefix_path or url.path.startswith(prefix_path + "/")
    return base_match and user_match and path_match


def match_partial_url(valid_url: ParseResult, partial_url: str) -> bool:
    """Matches a parsed url with a partial url (no scheme/netloc)."""
    if "://" not in partial_url:
        parsed = urlparse("scheme://" + partial_url)
        # A schemeless partial does not say which scheme its port
        # belongs to, so the port cannot be read as some scheme's
        # default: compare it literally, rather than widening a
        # "host:port" pattern to URLs that never spelled a port out.
        port_match = not parsed.port or valid_url.port == parsed.port
    else:
        parsed = urlparse(partial_url)
        if valid_url.scheme != parsed.scheme:
            return False
        port_match = _effective_port(valid_url) == _effective_port(parsed)

    if any(
        (
            (parsed.hostname and valid_url.hostname != parsed.hostname),
            (parsed.username and valid_url.username != parsed.username),
            not port_match,
            (parsed.path and parsed.path.rstrip("/") != valid_url.path.rstrip("/")),
        ),
    ):
        return False

    return True


def urlmatch_credential_sections(
    config: ConfigDict, url: str | None
) -> Iterator[SectionLike]:
    """Returns credential sections from the config which match the given URL."""
    encoding = config.encoding or sys.getdefaultencoding()
    parsed_url = urlparse(url or "")
    for config_section in config.sections():
        if config_section[0] != b"credential":
            continue

        if len(config_section) < 2:
            yield config_section
            continue

        config_url = config_section[1].decode(encoding)
        parsed_config_url = urlparse(config_url)
        if parsed_config_url.scheme and parsed_config_url.netloc:
            is_match = match_urls(parsed_url, parsed_config_url)
        else:
            is_match = match_partial_url(parsed_url, config_url)

        if is_match:
            yield config_section
