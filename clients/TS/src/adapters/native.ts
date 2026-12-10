import { RawSocket, SocketFactory, registerAdapter } from './types.js'

// Android/iOS JSBridge 注入约定：
// globalThis.__WS_NATIVE__ = {
//   connect(url, protocols, headers, onOpen, onMessage, onClose, onError) -> { send, close }
// }
export const nativeSocketFactory: SocketFactory = (url, opts, headers) => {
  const bridge = (globalThis as any).__WS_NATIVE__
  if (!bridge || typeof bridge.connect !== 'function') {
    throw new Error('ws client: __WS_NATIVE__ bridge is not installed')
  }

  let openCb: (() => void) | undefined
  let messageCb: ((data: ArrayBuffer | string) => void) | undefined
  let closeCb: ((code: number, reason: string) => void) | undefined
  let errorCb: ((err: unknown) => void) | undefined

  const handle = bridge.connect(
    url,
    opts.protocols,
    headers ?? {},
    () => openCb && openCb(),
    (data: ArrayBuffer | string) => messageCb && messageCb(data),
    (code: number, reason: string) => closeCb && closeCb(code, reason),
    (err: unknown) => errorCb && errorCb(err),
  )

  const socket: RawSocket = {
    send(data) {
      handle.send(data)
    },
    close(code, reason) {
      handle.close(code, reason)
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

registerAdapter('native', nativeSocketFactory)
