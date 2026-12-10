import { createMiniProgramFactory } from './miniprogram.js'
import { registerAdapter } from './types.js'

// 百度小程序
registerAdapter('baidu', createMiniProgramFactory('swan'))

export const baiduSocketFactory = createMiniProgramFactory('swan')
