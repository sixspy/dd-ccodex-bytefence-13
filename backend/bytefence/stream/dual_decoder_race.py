"""切口 13：双解码器同缓冲争用禁双成正式。

当班选定「甲路径 · 互斥拒写」，不改口：
同一块缓冲只许一路解码把帧写进正式册（净增至多一笔），
后到/败方一路必须留下可见拒绝（拒收记录 + 隔离草稿 + 回包明示），
预览面只许报一路成功，不得把双成结果显示成两次合法成功。
"""

from __future__ import annotations

import time

from backend.bytefence.codec.frame import PARTIAL_REASONS, body_from_text, decode_stream
from backend.bytefence.db import one
from backend.bytefence.lookup import normalize_stream_id, require_session
from backend.bytefence.perf.snapshot import capture_snapshot, estimate_from_raw
from backend.bytefence.stream.decode_ingest import (
    REASON_DUP_OFFICIAL,
    REASON_RACE_LOSER,
    _isolate,
    _load_buffer,
    _log_reject,
    _save_buffer,
    commit_frame_guarded,
)

CUT_NO = 13
TITLE = "双解码器同缓冲争用禁双成正式"
PATH = "/api/fence/stream/dual-decoder/race"

GOVERNANCE = "甲路径·互斥拒写"
DECODER_JIA = "甲路解码器"
DECODER_YI = "乙路解码器"
LATENCY_BUDGET_MS = 340.0  # 与内存与稳定看板首包阈一致


def _official_total(conn) -> int:
    row = one(conn, "SELECT COUNT(*) AS c FROM official_records")
    return int(row["c"] or 0)


def _decode_pass(conn, session_code: str, stream_id: str, raw: bytes, decoder_label: str) -> dict:
    """单路解码并对每帧尝试认领入册；返回该路的完整战果。"""
    started = time.perf_counter()
    oks, rejects, tail = decode_stream(raw)
    official_ids: list[int] = []
    lost_frames = []
    record_frames = 0
    record_total = 0
    for ok in oks:
        if ok.records:
            record_frames += 1
            record_total += len(ok.records)
        claimed, ids = commit_frame_guarded(conn, ok, session_code, stream_id, decoder_label)
        if claimed:
            official_ids.extend(ids)
        else:
            lost_frames.append(ok)
    latency_ms = (time.perf_counter() - started) * 1000.0
    return {
        "decoder": decoder_label,
        "frames": len(oks),
        "record_frames": record_frames,
        "record_total": record_total,
        "official_ids": official_ids,
        "lost_frames": lost_frames,
        "rejects": rejects,
        "tail": tail,
        "latency_ms": latency_ms,
    }


def _log_decode_rejects(conn, session_code: str, stream_id: str, rejects, raw: bytes) -> int:
    """胜方一路的畸形段按主链路口径登记（半包残留只留缓冲，不计拒收）。"""
    logged = 0
    for reject in rejects:
        if reject.reason in PARTIAL_REASONS:
            continue
        _log_reject(conn, session_code, stream_id, reject.reason, reject.byte_len)
        logged += 1
        if reject.reason not in ("帧前噪声",):
            _isolate(conn, session_code, reject.reason, raw)
    return logged


def race_dual_decoder(
    conn,
    session_code: str,
    stream_id: str,
    hex_body: str = "",
    *,
    operator: str,
) -> dict:
    require_session(conn, session_code)
    stream_id = normalize_stream_id(stream_id)

    # 可选：先把样本字节送上对打台（同一块缓冲），两路解码器再抢
    staged = 0
    if hex_body and hex_body.strip():
        chunk = body_from_text(hex_body, "hex")
        if chunk:
            _save_buffer(conn, session_code, stream_id, _load_buffer(conn, session_code, stream_id) + chunk)
            staged = len(chunk)

    raw = _load_buffer(conn, session_code, stream_id)
    baseline = _official_total(conn)
    base = {
        "pending": False,
        "cut": CUT_NO,
        "title": TITLE,
        "governance": GOVERNANCE,
        "session_code": session_code,
        "stream_id": stream_id,
        "operator": operator,
        "staged_bytes": staged,
        "buffer_bytes": len(raw),
        "baseline_official": baseline,
        "latency_budget_ms": LATENCY_BUDGET_MS,
    }

    if not raw:
        return {
            **base,
            "wrote": False,
            "raced": False,
            "double_commit": False,
            "official_after": baseline,
            "net_new_official": 0,
            "winner": None,
            "loser": None,
            "preview": {"ok": True, "success_count": 0, "reject_count": 0, "lines": []},
            "detail": "缓冲为空：先在样本投喂台追加字节，或载入 SMP-DUAL-DEC-13 后随切口一并送上对打台",
        }

    # 甲乙两路盯着同一块缓冲抢着出正式行；甲先抢，乙后到
    jia = _decode_pass(conn, session_code, stream_id, raw, DECODER_JIA)
    yi = _decode_pass(conn, session_code, stream_id, raw, DECODER_YI)

    # 胜方（若产生）消费缓冲；败方帧一律可见拒绝
    logged_rejects = _log_decode_rejects(conn, session_code, stream_id, jia["rejects"], raw)

    lines = []
    winner = None
    loser = None
    jia_blocked = bool(jia["lost_frames"])

    if jia["official_ids"]:
        winner = {
            "decoder": DECODER_JIA,
            "frames_ok": jia["frames"],
            "official_ids": jia["official_ids"],
            "latency_ms": round(jia["latency_ms"], 2),
        }
        lines.append({"decoder": DECODER_JIA, "outcome": "入册", "official_ids": jia["official_ids"]})
    elif jia_blocked:
        # 该缓冲帧早先已被认领入册，甲路同样不得双成
        _log_reject(conn, session_code, stream_id, REASON_DUP_OFFICIAL, len(raw))
        _isolate(conn, session_code, REASON_DUP_OFFICIAL, raw)
        logged_rejects += 1
        lines.append({"decoder": DECODER_JIA, "outcome": "拒写", "reason": REASON_DUP_OFFICIAL})

    if yi["lost_frames"]:
        # 乙路后到，同缓冲帧已被认领：可见拒绝（拒收记录 + 隔离草稿）
        _log_reject(conn, session_code, stream_id, REASON_RACE_LOSER, len(raw))
        draft_id = _isolate(conn, session_code, REASON_RACE_LOSER, raw)
        logged_rejects += 1
        loser = {
            "decoder": DECODER_YI,
            "rejected": True,
            "reason": REASON_RACE_LOSER,
            "isolated_id": draft_id,
            "frames_blocked": len(yi["lost_frames"]),
            "latency_ms": round(yi["latency_ms"], 2),
        }
        lines.append({"decoder": DECODER_YI, "outcome": "拒写", "reason": REASON_RACE_LOSER})

    # 只有真正处理过载荷帧/畸形段才动缓冲；半包残留与空容器原样留在缓冲
    processed = bool(jia["official_ids"]) or jia_blocked or logged_rejects > 0
    if processed:
        _save_buffer(conn, session_code, stream_id, jia["tail"])

    success_count = sum(1 for line in lines if line["outcome"] == "入册")
    reject_count = sum(1 for line in lines if line["outcome"] == "拒写")
    preview = {
        "ok": True,
        "success_count": success_count,
        "reject_count": reject_count,
        "lines": lines,
    }

    official_after = _official_total(conn)
    net_new = official_after - baseline
    # 双成判定：本席争用出两路成功，或净增超过该缓冲实际载荷笔数
    double_commit = success_count > 1 or net_new > jia["record_total"]

    avg_latency = (jia["latency_ms"] + yi["latency_ms"]) / 2.0
    latency_ok = avg_latency <= LATENCY_BUDGET_MS

    heap = estimate_from_raw(len(raw))
    capture_snapshot(
        conn,
        decode_heap_kb=heap["decode_heap_kb"],
        peak_heap_kb=heap["peak_heap_kb"],
        samples_decoded=jia["frames"] + yi["frames"],
        rejects_count=logged_rejects,
        budget_green=bool(not double_commit and latency_ok),
        ttfb_ms=round(avg_latency, 2),
        notes=f"cut13 双路对打 {session_code}/{stream_id} 净增{net_new}",
    )

    frames_total = jia["record_frames"]
    if winner and loser:
        outcome = (
            f"{DECODER_JIA}认领 {frames_total} 帧入正式册（净增 {net_new} 笔），"
            f"{DECODER_YI}同缓冲争用败方可见拒绝"
        )
    elif winner:
        outcome = f"{DECODER_JIA}认领 {frames_total} 帧入正式册（净增 {net_new} 笔）"
    elif frames_total == 0:
        outcome = "缓冲内无完整载荷帧可入册，半包残留原样留在缓冲"
    else:
        outcome = "该缓冲帧已在正式册，双路均拒写禁双成"

    return {
        **base,
        "wrote": bool(jia["official_ids"]),
        "raced": True,
        "double_commit": double_commit,
        "official_after": official_after,
        "net_new_official": net_new,
        "winner": winner,
        "loser": loser,
        "avg_decode_ms": round(avg_latency, 2),
        "latency_ok": latency_ok,
        "preview": preview,
        "detail": (
            f"{GOVERNANCE}：{outcome}；"
            f"平均解码 {round(avg_latency, 2)}ms ≤ 预算 {LATENCY_BUDGET_MS}ms"
            if latency_ok
            else f"{GOVERNANCE}：{outcome}；平均解码 {round(avg_latency, 2)}ms 超预算 {LATENCY_BUDGET_MS}ms"
        ),
    }
