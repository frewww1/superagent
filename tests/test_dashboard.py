"""Two-layer dashboard contracts use a local service with no coordinator or adapters."""
import json
import sys
import threading
import urllib.error
import urllib.request
import uuid

import pytest

from superagent import cli, mcp_server
from superagent.config import Config
from superagent.http_api import create_server
from superagent.service import SuperagentService


@pytest.fixture
def board(tmp_path, monkeypatch):
    monkeypatch.setenv("NO_PROXY", "127.0.0.1")
    (tmp_path / "agent_runtimes.json").write_text(json.dumps({
        key: {"argv": [sys.executable]} for key in ("dsh", "codebuddy", "codex")}))
    svc = SuperagentService(Config(data_dir=str(tmp_path), cwd=str(tmp_path), port=0,
                                   feishu_adapter_enabled=False, meegle_adapter_enabled=False,
                                   dispatcher_enabled=False, topic_agent_enabled=False,
                                   outbound_enabled=False, recovery_enabled=False))
    try:
        yield svc
    finally:
        svc.close()


def populate(board):
    db, cwd = board.store, board.cfg.cwd
    db.create_super("s-test", "private-name", "private-session", cwd, "private-launcher")
    db.create_ticket("t-test", "s-test", "private-title", "task", "secret-summary", "test",
                     "secret-owner", cwd, status="waiting_human")
    db.create_worker("w-test", "s-test", "secret-worker-title", "secret-prompt",
                     "private-worker-cmd", cwd, status="needs_attention", ticket_id="t-test")
    db.add_event("s-test", "w-test", "worker_completed", "secret-summary", {"x": "secret-payload"})
    peer = board.mail.register("codex", cwd, str(uuid.uuid4()), "private-peer")["agent_id"]
    mid = board.mail.send("w-test", peer, "secret-body", "secret-request")["message_id"]
    db.claim_message(mid)
    db.record_codex_submission(mid, "owner")
    db.bind_codex_turn(mid, "private-turn")
    db.finish_message(peer, mid, "secret-output")
    return mid


def test_links_roles_counts_and_read_only(board):
    mid = populate(board)
    view = board.dashboard()
    assert "secret-" not in json.dumps(view)
    assert "private-launcher" not in json.dumps(view) and "private-worker-cmd" not in json.dumps(view)
    assert view["tickets"][0]["ticket_id"] == view["workers"][0]["ticket_id"]
    assert view["summary"]["business"]["awaiting_workers"] == 1
    assert view["summary"]["business"]["tickets"] == {"waiting_human": 1}
    assert view["summary"]["relay"]["addresses"] == 3
    assert view["summary"]["relay"]["messages"] == {"queued": 1, "done": 1}
    assert view["summary"]["relay"]["events"] == {"pending": 1}
    reply, task = view["deliveries"]
    assert task["id"] == mid == reply["reply_for"]
    assert task["turn_id"] == "private-turn" and task["route"] == "owner"
    assert board.store.count_pending("s-test") == 1
    assert board.store.agent_message(reply["id"])["attempts"] == 0
    summary = board.dashboard(True)
    assert set(summary) == {"ok", "summary"}
    assert "private-" not in json.dumps(summary)
    assert mid not in json.dumps(summary)


def test_no_messages_does_not_hide_events_or_invent_addresses(board):
    board.store.create_super("s-main", "first", "bound", board.cfg.cwd, "buddycn")
    for _ in range(105):
        board.store.add_event("s-main", None, "routing_request", "body")
    view = board.dashboard()
    assert len(view["events"]) == 100 and view["events"][0]["seq"] > view["events"][-1]["seq"]
    assert not view["deliveries"]
    relay = view["summary"]["relay"]
    assert relay["addresses"] == 1 and relay["peers"] == 0
    assert relay["events"] == {"pending": 105} and relay["messages"] == {}
    assert {r["name"]: r["count"] for r in relay["runtimes"]}["codex"] == 0


def test_recent_window_does_not_truncate_totals(board):
    a = board.mail.register("dsh", board.cfg.cwd)["agent_id"]
    b = board.mail.register("codebuddy", board.cfg.cwd)["agent_id"]
    for i in range(205):
        board.mail.send(a, b, "sensitive", str(i))
    data = board.dashboard()
    assert len(data["deliveries"]) == 200
    assert data["summary"]["relay"]["kinds"] == {"task": 205}
    assert data["summary"]["relay"]["messages"] == {"queued": 205}
    assert "sensitive" not in json.dumps(data)


def test_dashboard_http_mcp_cli_and_origin(board, monkeypatch, capsys):
    populate(board)
    server = create_server(board, "127.0.0.1", 0)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    url = "http://127.0.0.1:" + str(server.server_address[1])
    monkeypatch.setattr(mcp_server, "BASE_URL", url)
    monkeypatch.setattr(mcp_server, "_ensure_service", lambda **kw: {"ok": True})

    def request(path, **headers):
        req = urllib.request.Request(url + path, headers=headers)
        with urllib.request.urlopen(req, timeout=5) as response:
            assert response.headers["Cache-Control"] == "no-store"
            return response.read().decode()

    try:
        assert "Agent Relay" in request("/ui")
        assert request("/ui/relay") == request("/ui/superagent")
        assert "topicRows" in request("/ui/tickets?ticket=t-test")
        assert json.loads(request("/api/dashboard"))["tickets"][0]["ticket_id"] == "t-test"
        for path, headers, error in [
            ("/api/dashboard?summary=bad", {}, 400),
            ("/api/dashboard", {"Origin": "https://example.invalid"}, 403),
            ("/api/dashboard", {"Host": "example.invalid"}, 403),
        ]:
            with pytest.raises(urllib.error.HTTPError) as err:
                request(path, **headers)
            assert err.value.code == error
        result = json.loads(mcp_server.get_agent_dashboard())
        assert result["ok"] and result["views"]["relay"] == url + "/ui/relay"
        assert "private-" not in json.dumps(result)
        assert cli.main(["dashboard", "--url", url]) == 0
        other = json.loads(capsys.readouterr().out)
        assert result["views"] == other["views"]
        assert result["summary"]["business"] == other["summary"]["business"]
        assert result["summary"]["relay"] == other["summary"]["relay"]
    finally:
        server.shutdown()
        thread.join(3)
        server.server_close()


def test_dashboard_browser(board):
    """Exercise the local console when the optional browser toolchain is present."""
    from pathlib import Path

    playwright = pytest.importorskip("playwright.sync_api")
    with playwright.sync_playwright() as driver:
        if not Path(driver.chromium.executable_path).is_file():
            pytest.skip("Playwright Chromium not installed")
        browser = driver.chromium.launch(headless=True)
        page = browser.new_page(color_scheme="dark", locale="zh-CN")
        page.set_default_timeout(6000)
        errors = []
        page.on("pageerror", lambda exc: errors.append(str(exc)))
        server = create_server(board, "127.0.0.1", 0)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        base = "http://127.0.0.1:" + str(server.server_address[1])
        try:
            page.goto(base + "/ui/relay")
            page.wait_for_selector("#stage .empty")
            populate(board)
            board.store.create_super("s-second", "private-name", "other", board.cfg.cwd, "buddycn")
            page.locator("#refresh").click()
            page.wait_for_selector(".tree .end")
            assert sorted(page.locator(".ordinal").all_text_contents()) == ["#1", "#2"]
            for width in (320, 495, 920, 1440):
                page.set_viewport_size({"width": width, "height": 840})
                assert page.evaluate("document.documentElement.scrollWidth <= innerWidth")
                assert page.locator(".tree .end").count() == 2
                assert page.locator(".lines path").count() == 5
            page.locator("[data-mode=index]").click()
            page.locator("#agentSearch").fill("w-test")
            page.locator(".address").press("Enter")
            page.locator("[data-mode=map]").click()
            assert page.locator(".end[aria-pressed=true]").count() == 1
            page.locator("#theme").click()
            page.locator('#scope a[href*="ticket="]').click()
            page.wait_for_selector("dialog[open]")
            assert page.locator("html").get_attribute("data-theme") == "light"
            page.locator("#close").press("Escape")
            playwright.expect(page.locator("dialog")).to_be_hidden()
            playwright.expect(page).to_have_url(base + "/ui/superagent")
            page.locator("[data-filter=human]").press("Enter")
            playwright.expect(page.locator("#status")).to_have_value("human")
            playwright.expect(page.locator(".record")).to_have_count(1)
            page.locator("[data-filter=closed]").press("Enter")
            playwright.expect(page.locator("#status")).to_have_value("closed")
            playwright.expect(page.locator("#records .empty")).to_be_visible()
            assert not errors
            assert board.store.count_pending("s-test") == 1
        finally:
            browser.close()
            server.shutdown()
            server.server_close()
            thread.join(3)
