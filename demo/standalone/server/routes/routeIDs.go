package routes

// 考虑大部分应用路由在1w以下，底层路由类型uint16节省内存带宽；框架保留 <1000，业务1000<=RouteID<=65535
const (
	RouteLogin uint16 = iota + 1000 // 登录请求

)
