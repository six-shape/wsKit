// 本文件定义服务端可注入的日志接口及其内置实现，避免依赖 go-zero。

package server

import "log"

// Logger 是服务端可注入的日志接口，避免依赖 go-zero。
type Logger interface {
	Debugf(format string, args ...any) // 调试日志
	Infof(format string, args ...any)  // 信息日志
	Warnf(format string, args ...any)  // 警告日志
	Errorf(format string, args ...any) // 错误日志
}

// nopLogger 丢弃全部日志，作为默认实现。
type nopLogger struct{}

// Debugf 丢弃调试日志。
func (nopLogger) Debugf(string, ...any) {}

// Infof 丢弃信息日志。
func (nopLogger) Infof(string, ...any) {}

// Warnf 丢弃警告日志。
func (nopLogger) Warnf(string, ...any) {}

// Errorf 丢弃错误日志。
func (nopLogger) Errorf(string, ...any) {}

// StdLogger 基于标准库 log 的简单实现。
type StdLogger struct{}

// Debugf 输出 [ws][debug] 前缀日志。
func (StdLogger) Debugf(format string, args ...any) { log.Printf("[ws][debug] "+format, args...) }

// Infof 输出 [ws][info] 前缀日志。
func (StdLogger) Infof(format string, args ...any) { log.Printf("[ws][info] "+format, args...) }

// Warnf 输出 [ws][warn] 前缀日志。
func (StdLogger) Warnf(format string, args ...any) { log.Printf("[ws][warn] "+format, args...) }

// Errorf 输出 [ws][error] 前缀日志。
func (StdLogger) Errorf(format string, args ...any) { log.Printf("[ws][error] "+format, args...) }
