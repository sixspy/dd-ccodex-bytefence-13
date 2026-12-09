"""切口 13 行为测试：双解码器同缓冲争用禁双成正式（甲路径·互斥拒写）。

复现条件 SMP-DUAL-DEC-13：双路同缓冲解码，正式册基线已知。
三面终态：互斥面零双成、正式记录册净增一笔、预览成功面只报一路。
"""

import threading

import pytest

from backend.bytefence.codec.frame import encode_payload_record

RACE_PATH = "/api/fence/stream/dual-decoder/race"
LATENCY_BUDGET_MS = 340.0


def _dual_frame_hex() -> str:
    # 与 fixtures 目录样本 SMP-DUAL-DEC-13 同内容
    return encode_payload_record("REC-DUAL-13", "双路对打样本", "同缓冲争用复现").hex()


def _record_total(client, headers) -> int:
    return client.get("/api/fence/records/stats", headers=headers).json()["record_total"]


def _dual_rows(client, headers):
    rows = client.get("/api/fence/records", headers=headers).json()
    return [r for r in rows if r["record_id"] == "REC-DUAL-13"]


def _rejects_for(client, headers, session_code):
    summary = client.get(f"/api/fence/sessions/{session_code}/summary", headers=headers).json()
    drafts = client.get(f"/api/fence/isolated?session_code={session_code}", headers=headers).json()
    return summary, drafts


@pytest.fixture()
def second_user(client):
    response = client.post(
        "/api/fence/session/enter",
        json={"username": "fence02", "password": "fence02"},
    )
    assert response.status_code == 200, response.text
    return {"Authorization": f"Bearer {response.json()['token']}"}


def test_race_single_winner_loser_visibly_rejected(authed):
    """甲路径：同缓冲争用下正式册最多净增一笔，败方须可见拒绝。"""
    client, headers = authed
    baseline = _record_total(client, headers)

    response = client.post(
        RACE_PATH,
        headers=headers,
        json={
            "session_code": "DEC-2508A",
            "stream_id": "race-t1",
            "hex_body": _dual_frame_hex(),
        },
    )
    assert response.status_code == 200, response.text
    data = response.json()

    # 互斥面：恰一路入册，另一路可见拒绝，零双成
    assert data["pending"] is False
    assert data["raced"] is True
    assert data["double_commit"] is False
    assert data["winner"] is not None
    assert data["loser"] is not None and data["loser"]["rejected"] is True
    assert data["loser"]["reason"] == "同缓冲争用败方拒写"

    # 正式记录册：净增恰一笔
    assert data["net_new_official"] == 1
    assert _record_total(client, headers) == baseline + 1
    assert len(_dual_rows(client, headers)) == 1

    # 预览成功面：只报一路成功，不得显示成两次合法成功
    assert data["preview"]["success_count"] == 1
    assert data["preview"]["reject_count"] == 1

    # 败方拒绝在隔离草稿台可见
    summary, drafts = _rejects_for(client, headers, "DEC-2508A")
    assert summary["reject_count"] >= 1
    assert any(d["reason"] == "同缓冲争用败方拒写" for d in drafts)

    # 延迟预算：平均解码延迟在预算内
    assert data["avg_decode_ms"] <= LATENCY_BUDGET_MS
    assert data["latency_ok"] is True


def test_race_replay_after_ingest_no_double_commit(authed):
    """主链路已入册后，对打台重放同一帧：双路均拒写，正式册不再净增。"""
    client, headers = authed
    frame_hex = _dual_frame_hex()

    ingest = client.post(
        "/api/fence/ingest/chunk",
        headers=headers,
        json={
            "session_code": "DEC-2508A",
            "stream_id": "race-t2",
            "body": frame_hex,
            "encoding": "hex",
        },
    )
    assert ingest.status_code == 200, ingest.text
    assert ingest.json()["frames_ok"] == 1
    baseline = _record_total(client, headers)

    race = client.post(
        RACE_PATH,
        headers=headers,
        json={"session_code": "DEC-2508A", "stream_id": "race-t2", "hex_body": frame_hex},
    )
    assert race.status_code == 200, race.text
    data = race.json()
    assert data["double_commit"] is False
    assert data["winner"] is None
    assert data["net_new_official"] == 0
    assert data["preview"]["success_count"] == 0
    assert data["preview"]["reject_count"] == 2
    assert _record_total(client, headers) == baseline
    assert len(_dual_rows(client, headers)) == 1


def test_two_sessions_same_buffer_content_single_commit(authed, second_user):
    """争用失败现象复现：双会话同时解码同缓冲，不得都返回成功且双成。"""
    client, headers = authed
    frame_hex = _dual_frame_hex()
    baseline = _record_total(client, headers)

    first = client.post(
        "/api/fence/ingest/chunk",
        headers=headers,
        json={"session_code": "DEC-2508A", "stream_id": "dup-a", "body": frame_hex, "encoding": "hex"},
    )
    second = client.post(
        "/api/fence/ingest/chunk",
        headers=second_user,
        json={"session_code": "DEC-2508B", "stream_id": "dup-b", "body": frame_hex, "encoding": "hex"},
    )
    assert first.status_code == 200 and second.status_code == 200
    one, two = first.json(), second.json()

    # 一路入册，另一路 frames_ok=0 且拒收可见
    outcomes = sorted(r["frames_ok"] for r in (one, two))
    assert outcomes == [0, 1]
    loser = one if one["frames_ok"] == 0 else two
    assert any(r["reason"] == "重复帧已在正式册拒写" for r in loser["rejects"])

    assert _record_total(client, headers) == baseline + 1
    assert len(_dual_rows(client, headers)) == 1


def test_concurrent_race_requests_zero_double_commit(authed):
    """多目标压测：多路并发对打同一帧，零双成且平均解码延迟不超预算。"""
    client, headers = authed
    frame_hex = _dual_frame_hex()
    baseline = _record_total(client, headers)
    rounds = 8
    results, errors = [], []

    def fire(idx):
        try:
            resp = client.post(
                RACE_PATH,
                headers=headers,
                json={
                    "session_code": "DEC-2508A",
                    "stream_id": f"race-concurrent-{idx % 2}",
                    "hex_body": frame_hex,
                },
            )
            results.append(resp)
        except Exception as exc:  # pragma: no cover - 失败即断言素材
            errors.append(exc)

    threads = [threading.Thread(target=fire, args=(i,)) for i in range(rounds)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert not errors
    assert all(r.status_code == 200 for r in results)
    payloads = [r.json() for r in results]

    # 互斥面：全局零双成，正式册相对基线净增恰一笔
    assert all(p["double_commit"] is False for p in payloads)
    assert _record_total(client, headers) == baseline + 1
    assert len(_dual_rows(client, headers)) == 1

    # 预览成功面：没有任何一路把争用结果显示成两次合法成功
    assert all(p["preview"]["success_count"] <= 1 for p in payloads)

    # 延迟预算：每路平均解码延迟均在预算内
    assert all(p["avg_decode_ms"] <= LATENCY_BUDGET_MS for p in payloads)


def test_race_empty_buffer_honest_noop(authed):
    client, headers = authed
    baseline = _record_total(client, headers)
    response = client.post(
        RACE_PATH,
        headers=headers,
        json={"session_code": "DEC-2508A", "stream_id": "race-empty"},
    )
    assert response.status_code == 200, response.text
    data = response.json()
    assert data["raced"] is False
    assert data["wrote"] is False
    assert data["net_new_official"] == 0
    assert _record_total(client, headers) == baseline


def test_race_snapshot_visible_on_stability_board(authed):
    """对打后内存与稳定看板有新鲜快照，且齐套绿不掩盖双成。"""
    client, headers = authed
    client.post(
        RACE_PATH,
        headers=headers,
        json={
            "session_code": "DEC-2508A",
            "stream_id": "race-perf",
            "hex_body": _dual_frame_hex(),
        },
    )
    snap = client.get("/api/fence/perf/snapshot", headers=headers).json()
    assert snap["synthetic"] is False
    assert "cut13" in snap["notes"]
    assert snap["ttfb_ms"] <= snap["thresholds"]["ttfb_ms"]
    assert snap["budget"]["heap_ok"] and snap["budget"]["peak_ok"] and snap["budget"]["ttfb_ok"]
