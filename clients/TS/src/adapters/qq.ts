import { createMiniProgramFactory } from './miniprogram.js'
import { registerAdapter } from './types.js'

// QQ 小程序
registerAdapter('qq', createMiniProgramFactory('qq'))

export const qqSocketFactory = createMiniProgramFactory('qq')
