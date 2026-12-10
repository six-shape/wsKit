import { RawSocket, SocketFactory, registerAdapter } from './types.js'

// 浏览器 / H5 / Cocos：标准 WebSocket
export const webSocketFactory: SocketFactory = (url, opts) => {
  const ws = new WebSocket(url, opts.protocols)
  ws.binaryType = 'arraybuffer'

  let openCb: (() => void) | undefined
  let messageCb: ((data: ArrayBuffer | string) => void) | undefined
  let closeCb: ((code: number, reason: string) => void) | undefined
  let errorCb: ((err: unknown) => void) | undefined

  ws.onopen = () => openCb && openCb()
  ws.onmessage = (ev: MessageEvent) => {
    if (!messageCb) return
    if (typeof ev.data === 'string') {
      messageCb(ev.data)
    } else if (ev.data instanceof ArrayBuffer) {
      messageCb(ev.data)
    } else if (typeof Blob !== 'undefined' && ev.data instanceof Blob) {
      ev.data.arrayBuffer().then((buf) => messageCb!(buf))
    }
  }
  ws.onclose = (ev: CloseEvent) => closeCb && closeCb(ev.code, ev.reason)
  ws.onerror = (ev: Event) => errorCb && errorCb(ev)

  const socket: RawSocket = {
    send(data) {
      ws.send(data)
    },
    close(code, reason) {
      ws.close(code, reason)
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

registerAdapter('web', webSocketFactory)
