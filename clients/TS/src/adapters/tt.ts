import { createMiniProgramFactory } from './miniprogram.js'
import { registerAdapter } from './types.js'

// 抖音/字节小程序
registerAdapter('tt', createMiniProgramFactory('tt'))

export const ttSocketFactory = createMiniProgramFactory('tt')
