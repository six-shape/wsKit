import { RawSocket, SocketFactory } from './types.js'

// 各小程序/小游戏 connectSocket 事件 API 基本一致，用同一个工厂生成适配器。
export function createMiniProgramFactory(globalName: 'wx' | 'tt' | 'ks' | 'my' | 'swan' | 'qq'): SocketFactory {
  return (url, opts, headers) => {
    const api = (globalThis as any)[globalName]
    if (!api || typeof api.connectSocket !== 'function') {
      throw new Error(`ws client: ${globalName}.connectSocket is unavailable`)
    }

    const task = api.connectSocket({
      url,
      protocols: opts.protocols,
      header: headers,
    })

    let openCb: (() => void) | undefined
    let messageCb: ((data: ArrayBuffer | string) => void) | undefined
    let closeCb: ((code: number, reason: string) => void) | undefined
    let errorCb: ((err: unknown) => void) | undefined

    task.onOpen(() => openCb && openCb())
    task.onMessage((res: any) => {
      if (!messageCb) return
      const data = res && res.data !== undefined ? res.data : res
      messageCb(data)
    })
    task.onClose((res: any) => closeCb && closeCb(res?.code ?? 1000, res?.reason ?? ''))
    task.onError((err: unknown) => errorCb && errorCb(err))

    const socket: RawSocket = {
      send(data) {
        task.send({ data })
      },
      close(code, reason) {
        // 部分平台 close 不接受参数
        try {
          task.close({ code, reason })
        } catch {
          task.close()
        }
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
}
