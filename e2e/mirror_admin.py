"""Exercise replicated admin changes through authenticated Phoenix LiveViews."""

from html.parser import HTMLParser
import http.cookiejar
import json
import time
import urllib.parse
import urllib.request


MIRROR_PATH = "/mirror"


class Page(HTMLParser):
    def __init__(self, html):
        super().__init__()
        self.csrf = None
        self.live = None
        self.users = []
        self.key_ids = set()
        self.feed(html)

    def handle_starttag(self, tag, attributes):
        attrs = dict(attributes)
        if tag == "input" and attrs.get("name") == "_csrf_token":
            self.csrf = attrs["value"]
        if tag == "meta" and attrs.get("name") == "csrf-token":
            self.csrf = attrs["content"]
        if "data-phx-main" in attrs:
            self.live = attrs
        # React renders the detail links from this snapshot after the initial GET.
        if attrs.get("id") == "users-grid":
            self.users.extend(json.loads(attrs["data-initial"])["rows"])
        if attrs.get("phx-click") == "deactivate_key":
            self.key_ids.add(attrs["phx-value-key-id"])


class Portal:
    def __init__(self, origin, require):
        self.origin = origin
        self.require = require
        self.http = urllib.request.build_opener(
            urllib.request.ProxyHandler({}),
            urllib.request.HTTPCookieProcessor(http.cookiejar.CookieJar()),
        )

    def request(self, path, data=None, headers=None):
        request = urllib.request.Request(self.origin + path, data=data, headers=headers or {})
        with self.http.open(request, timeout=15) as response:
            return urllib.parse.urlsplit(response.url).path, response.read().decode()

    def login(self, password):
        path, html = self.request("/dashboard")
        self.require(path == "/login", "anonymous admin dashboard was not protected")
        csrf = Page(html).csrf
        self.require(csrf, "admin login form did not issue its CSRF token")
        form = urllib.parse.urlencode(dict(username="admin", password=password, _csrf_token=csrf))
        path, _ = self.request("/login", form.encode())
        self.require(path == "/dashboard", "mirror admin sign-in failed")

    def submit(self, path, event, form=None):
        endpoint, headers, topic, _rendered = self.open_live(path)
        event_data = dict(type="click", event=event, value={})
        if form is not None:
            event_data.update(type="form", value=urllib.parse.urlencode(form))
        self.push(endpoint, headers, ["1", "2", topic, "event", event_data])

    def open_live(self, path):
        actual_path, html = self.request(path)
        self.require(actual_path == path, f"unexpected redirect for authenticated {path}")
        page = Page(html)
        self.require(page.live and page.csrf, "admin page is missing its LiveView session")
        query = urllib.parse.urlencode(dict(vsn="2.0.0", _csrf_token=page.csrf))
        endpoint = "/live/longpoll?" + query
        headers = {"origin": self.origin, "accept": "application/json"}
        _, body = self.request(endpoint, headers=headers)
        opened = json.loads(body)
        self.require(opened.get("status") == 410 and opened.get("token"),
                     "mirror admin LiveView transport did not establish a session")
        headers["x-phoenix-longpoll-token"] = opened["token"]
        topic = "lv:" + page.live["id"]
        join = dict(url=self.origin + path, session=page.live["data-phx-session"],
                    static=page.live["data-phx-static"], params={"_csrf_token": page.csrf, "_mounts": 0})
        reply, messages = self.push(endpoint, headers, ["1", "1", topic, "phx_join", join])
        initial = [reply["rendered"], *rendered_diffs(messages, topic)]
        return endpoint, headers, topic, initial

    def push(self, endpoint, headers, frame):
        _, body = self.request(endpoint, json.dumps(frame).encode(),
                               dict(headers, **{"content-type": "application/x-ndjson"}))
        self.require(json.loads(body).get("status") == 200, "admin LiveView push failed")
        messages = self.poll(endpoint, headers)
        reply = next((message[4] for message in messages
                      if message[:4] == frame[:3] + ["phx_reply"]), None)
        self.require(reply and reply.get("status") == "ok",
                     "admin LiveView did not acknowledge the action")
        return reply["response"], messages

    def poll(self, endpoint, headers):
        _, body = self.request(endpoint, headers=headers)
        envelope = json.loads(body)
        self.require(envelope.get("status") in (200, 204), "admin LiveView long poll disconnected")
        return [json.loads(message) for message in envelope.get("messages", [])]


def rendered_values(rendered):
    """Collect dynamic text from a LiveView render or diff, excluding static HTML."""
    if isinstance(rendered, str):
        yield rendered.strip()
    elif isinstance(rendered, dict):
        for key, value in rendered.items():
            if key != "s":
                yield from rendered_values(value)
    elif isinstance(rendered, list):
        for value in rendered:
            yield from rendered_values(value)


def rendered_diffs(messages, topic):
    return (message[4] for message in messages if message[2:4] == [topic, "diff"])


def wait_for_mirror_update(portal, live, timeout, *expected, initial=False):
    endpoint, headers, topic, rendered = live
    expected = set(expected)
    observed = set(rendered_values(rendered)) if initial else set()
    deadline = time.monotonic() + timeout
    while not expected.issubset(observed):
        portal.require(time.monotonic() < deadline,
                       f"mirror LiveView did not receive expected values {sorted(expected - observed)}")
        # The browser gets the same unsolicited diff. This connection sends no refresh events.
        for diff in rendered_diffs(portal.poll(endpoint, headers), topic):
            observed.update(rendered_values(diff))


def open_mirror_status(pair, node, require):
    portal = Portal(pair.admin_endpoint(node), require)
    require(portal.request(MIRROR_PATH)[0] == "/login", "anonymous mirror status was not protected")
    portal.login(pair.admin_password)
    live = portal.open_live(MIRROR_PATH)
    wait_for_mirror_update(portal, live, pair.timeout, "Mirrored", "Reachable",
                           *pair.names.values(), initial=True)
    return portal, live


def check_admin_portals(pair, nodes, require):
    a, b = (Portal(pair.admin_endpoint(node), require) for node in nodes)
    for portal in (a, b):
        portal.login(pair.admin_password)

    bucket = f"mirror-admin-{pair.run_id}"
    b.submit("/buckets", "create_bucket", {"name": bucket})
    for portal in (a, b):
        _, html = portal.request("/buckets")
        require(bucket in html, "admin bucket was not listed on both mirror nodes")

    username = f"mirror-admin-{pair.run_id}"
    a.submit("/users", "create_user", {"name": username})
    _, html = b.request("/users")
    users = Page(html).users
    require(len(users) == 1 and users[0]["name"] == username
            and users[0]["href"] == f'/users/{users[0]["id"]}',
            "created IAM user was not listed on the peer")
    user_path = users[0]["href"]
    b.submit(user_path, "create_key")
    key_ids = [Page(portal.request(user_path)[1]).key_ids for portal in (a, b)]
    require(len(key_ids[0]) == 1 and key_ids[0] == key_ids[1],
            "admin-created IAM key was not listed on both mirror nodes")
