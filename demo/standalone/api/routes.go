// 本文件定义演示用例的 RouteID 契约：服务端与客户端共用同一份定义，避免两侧字面量漂移。

package api

// 客户端 → 服务端方向的业务路由（客户端只具备 request / notify 能力）。
const (
	ClientLogin  uint16 = iota + 1000 // 1000 登录请求/响应
	ClientNotify                      // 1001 单向通知
)

// 服务端 → 客户端方向的业务路由（广播等由服务端主动发起）。
const (
	ServerRequst             uint16 = iota + 2001 // 服务端向客户端请求
	ServerNotify                                  // 服务端向客户端通知（单向）
	ServerBroadcastAll                            // 服务端向所有客户端广播
	ServerBroadcastToUids                         // 服务端向指定客户端ID列表广播
	ServerBroadcastToChannel                      // 服务端向指定频道广播
)
