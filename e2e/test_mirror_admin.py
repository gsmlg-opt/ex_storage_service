"""Mirror admin checks use the same initial rows as the React users grid."""
from html import escape
import json
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from e2e import mirror_admin


class MirrorAdminTest(unittest.TestCase):
    user = {"name": "mirror-admin-test", "id": "usr_abcdefghijkl", "href": "/users/usr_abcdefghijkl"}

    def exercise(self, rows):
        pair = SimpleNamespace(admin_endpoint=str, admin_password="test", run_id="test")
        snapshot = escape(json.dumps({"rowId": "id", "rows": rows}))
        pages = {
            "/buckets": "mirror-admin-test",
            "/users": f'<div id="users-grid" data-initial="{snapshot}"></div>',
            self.user["href"]: '<button phx-click="deactivate_key" phx-value-key-id="key"></button>',
        }
        a, b = Mock(), Mock()
        for portal in (a, b):
            portal.request.side_effect = lambda path: (path, pages[path])
        with patch.object(mirror_admin, "Portal", side_effect=[a, b]):
            mirror_admin.check_admin_portals(pair, ("a", "b"), self.assertTrue)
        b.submit.assert_called_with(self.user["href"], "create_key")

    def test_peer_exposes_created_user_in_grid_before_links_are_rendered(self):
        self.exercise([self.user])

    def test_peer_must_show_one_matching_user_and_its_own_detail_link(self):
        for rows in ([], [self.user, self.user], [dict(self.user, name="other")],
                     [dict(self.user, href="/users/other")]):
            with self.subTest(rows=rows), self.assertRaisesRegex(AssertionError, "created IAM user"):
                self.exercise(rows)
