// Go/TS 协议一致性向量：与 pkg/ws/protocol/protocol_test.go TestHeaderVector 对应。
import {
  CODEC_NONE,
  FORMAT_JSON,
  MSG_REQUEST,
  MSG_RESPONSE,
  decodeBinary,
  decodeJSONWire,
  encodeBinary,
  encodeJSONWire,
  newEnvelope,
} from './envelope.js'

function hex(bytes: Uint8Array): string {
  return Array.from(bytes, (b) => b.toString(16).padStart(2, '0')).join('')
}

function assertEqual(actual: string, want: string, name: string): void {
  if (actual !== want) {
    throw new Error(`${name}: got ${actual}, want ${want}`)
  }
}

export function runConsistencyVectors(): void {
  // response / json / none / route=1001 / seq=8 / requestSeq=7
  const resp = newEnvelope({
    msgType: MSG_RESPONSE,
    format: FORMAT_JSON,
    codec: CODEC_NONE,
    routeId: 1001,
    seq: 8,
    requestSeq: 7,
  })
  const respBytes = encodeBinary(resp)
  if (respBytes.length !== 14) {
    throw new Error(`response header len: ${respBytes.length}`)
  }
  assertEqual(hex(respBytes.subarray(0, 14)), '000103e900000008000000000007', 'response header')

  const round = decodeBinary(respBytes)
  if (round.routeId !== 1001 || round.seq !== 8 || round.requestSeq !== 7) {
    throw new Error('binary roundtrip mismatch')
  }

  // 分片扩展头：chunkIndex=0/chunkTotal=2/chunkSize=3/totalSize=9/crc=0x01020304
  const frag = newEnvelope({
    msgType: MSG_REQUEST,
    format: FORMAT_JSON,
    codec: CODEC_NONE,
    routeId: 1001,
    seq: 1,
    chunkTotal: 2,
    chunkSize: 3,
    totalSize: 9,
    crc32: 0x01020304,
    payload: new Uint8Array([1, 2, 3]),
  })
  const fragBytes = encodeBinary(frag)
  if (fragBytes.length !== 10 + 12 + 3) {
    throw new Error(`fragment frame len: ${fragBytes.length}`)
  }
  assertEqual(hex(fragBytes.subarray(10, 22)), '000000030000000901020304', 'fragment ext')

  // wire=json 往返
  const jsonText = encodeJSONWire(resp)
  const jsonRound = decodeJSONWire(jsonText)
  if (jsonRound.routeId !== 1001 || jsonRound.requestSeq !== 7) {
    throw new Error('json wire roundtrip mismatch')
  }
}
