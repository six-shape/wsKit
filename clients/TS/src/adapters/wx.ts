import { createMiniProgramFactory } from './miniprogram.js'
import { registerAdapter } from './types.js'

// 微信小程序
registerAdapter('weapp', createMiniProgramFactory('wx'))

export const weappSocketFactory = createMiniProgramFactory('wx')
