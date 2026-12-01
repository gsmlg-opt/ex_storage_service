"""Exercise replicated admin changes through authenticated Phoenix LiveViews."""

from html.parser import HTMLParser
import http.cookiejar
import json
import urllib.parse
import urllib.request


class Page(HTMLParser):
    def __init__(self, html):
        super().__init__()
        self.csrf = None
        self.live = None
        self.user_paths = []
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
        if tag == "a" and attrs.get("href", "").startswith("/users/"):
            self.user_paths.append(attrs["href"])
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
        _, html = self.request(path)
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
        self.push(endpoint, headers, ["1", "1", topic, "phx_join", join])
        event_data = dict(type="click", event=event, value={})
        if form is not None:
            event_data.update(type="form", value=urllib.parse.urlencode(form))
        self.push(endpoint, headers, ["1", "2", topic, "event", event_data])

    def push(self, endpoint, headers, frame):
        _, body = self.request(endpoint, json.dumps(frame).encode(),
                               dict(headers, **{"content-type": "application/x-ndjson"}))
        self.require(json.loads(body).get("status") == 200, "admin LiveView push failed")
        _, body = self.request(endpoint, headers=headers)
        messages = [json.loads(message) for message in json.loads(body).get("messages", [])]
        self.require(any(message[:4] == frame[:3] + ["phx_reply"] and message[4].get("status") == "ok"
                         for message in messages), "admin LiveView did not acknowledge the action")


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
    user_paths = Page(html).user_paths
    require(username in html and len(user_paths) == 1, "created IAM user was not listed on the peer")
    user_path = user_paths[0]
    b.submit(user_path, "create_key")
    key_ids = [Page(portal.request(user_path)[1]).key_ids for portal in (a, b)]
    require(len(key_ids[0]) == 1 and key_ids[0] == key_ids[1],
            "admin-created IAM key was not listed on both mirror nodes")
