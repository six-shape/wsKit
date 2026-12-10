import { createMiniProgramFactory } from './miniprogram.js'
import { registerAdapter } from './types.js'

// 快手小程序
registerAdapter('ks', createMiniProgramFactory('ks'))

export const ksSocketFactory = createMiniProgramFactory('ks')
