export function buildCutBody(cut, sessionCode, streamId, hexBody) {
  const base = { session_code: sessionCode, stream_id: streamId || "demo-stream" };
  if (cut === 10 || cut === 15) {
    if (cut === 15) {
      return {};
    }
    return { session_code: sessionCode };
  }
  if (cut === 13) {
    // 双解码器对打台：把当前载入的样本字节随切口送上同一块缓冲
    if (hexBody) {
      return { ...base, hex_body: hexBody };
    }
    return base;
  }
  if (cut === 12) {
    return base;
  }
  if (cut === 14) {
    return { session_code: sessionCode, last_block: 3 };
  }
  if (cut === 2) {
    return { session_code: sessionCode, hex_body: "42414430" };
  }
  return { session_code: sessionCode, hex_body: "424630320100" };
}