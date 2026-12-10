import { RawSocket, SocketFactory, registerAdapter } from './types.js'

// HarmonyOS ArkTS：在应用入口注入
//   (globalThis as any).__OHOS_WEB_SOCKET__ = require('@ohos.net.webSocket').default
// 由该适配器完成事件归一化，避免核心包对 @ohos.net.webSocket 的硬依赖。
export const harmonySocketFactory: SocketFactory = (url, opts, headers) => {
  const ohos = (globalThis as any).__OHOS_WEB_SOCKET__
  if (!ohos || typeof ohos.createWebSocket !== 'function') {
    throw new Error('ws client: inject globalThis.__OHOS_WEB_SOCKET__ from @ohos.net.webSocket')
  }

  const ws = ohos.createWebSocket()

  let openCb: (() => void) | undefined
  let messageCb: ((data: ArrayBuffer | string) => void) | undefined
  let closeCb: ((code: number, reason: string) => void) | undefined
  let errorCb: ((err: unknown) => void) | undefined

  ws.on('open', () => openCb && openCb())
  ws.on('message', (data: any) => messageCb && messageCb(data))
  ws.on('close', (res: any) => closeCb && closeCb(res?.code ?? 1000, res?.reason ?? ''))
  ws.on('error', (err: unknown) => errorCb && errorCb(err))

  // protocol 即 Sec-WebSocket-Protocol，取第一个
  ws.connect(url, {
    header: headers ?? {},
    protocol: opts.protocols[0],
  })

  const socket: RawSocket = {
    send(data) {
      ws.send(data)
    },
    close(code, reason) {
      ws.close({ code, reason }).catch(() => undefined)
    },
    onOpen(cb) {
      openCb = cb
    },
    onMessage(cb) {
      messageCb = cb
    },
    onClose(cb) {
      closeCb = cb
    },
    onError(cb) {
      errorCb = cb
    },
  }
  return socket
}

registerAdapter('harmony', harmonySocketFactory)
