import { createMiniProgramFactory } from './miniprogram.js'
import { registerAdapter } from './types.js'

// 支付宝小程序
registerAdapter('alipay', createMiniProgramFactory('my'))

export const alipaySocketFactory = createMiniProgramFactory('my')
