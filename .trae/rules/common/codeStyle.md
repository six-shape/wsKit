---
alwaysApply: true
scene: code_style,git_message
---
# 项目代码规范

## 1. Git 提交规范

## 1.0 语言要求
- 所有提交消息都必须使用中文

### 1.1 格式要求

遵循 [Conventional Commits](https://www.conventionalcommits.org/) 规范格式如下：

```
<type>[optional scope]: <description>

[optional body]

[optional footer(s)]
```

### 1.2 类型前缀

| 前缀       | 说明                        | 示例                            |
| ---------- | --------------------------- | ------------------------------- |
| `feat`     | 新增功能                    | `feat: 添加用户登录接口`        |
| `fix`      | 修复 Bug                    | `fix: 解决订单状态更新失败问题` |
| `docs`     | 文档变更                    | `docs: 更新 API 接口文档`       |
| `style`    | 代码样式调整（不影响逻辑）  | `style: 调整代码缩进和空格`     |
| `refactor` | 代码重构（非功能/Bug 修改） | `refactor: 优化用户模块结构`    |
| `perf`     | 性能优化                    | `perf: 减少数据库查询次数`      |
| `test`     | 测试相关                    | `test: 添加用户注册单元测试`    |
| `chore`    | 构建/工具变更               | `chore: 更新依赖版本`           |
| `revert`   | 回退提交                    | `revert: 撤销某次错误提交`      |
| `build`    | 构建系统或外部依赖变更      | `build: 调整 Dockerfile`        |
| `ci`       | CI/CD 配置变更              | `ci: 更新 GitHub Actions 配置`  |

### 1.3 书写规范

- 使用**现在时态**："Add" 而非 "Added"
- 使用**祈使语气**："Fix" 而非 "Fixes"
- 首字母**小写**
- 末尾**不加句号**
- 主题不超过 **50 字符**
- 可选正文用空行分隔，描述修改原因和细节

### 1.4 示例

```
feat(user): 新增用户积分查询接口

- 添加 GetUserPoints RPC 方法
- 更新 proto 定义文件

Closes #123
```

***

## 2. 代码书写规范

### 2.1 命名规则汇总

| 元素         | Go                 | Node.js/TypeScript      | Python                 |
| ------------ | ------------------ | ----------------------- | ---------------------- |
| 变量（局部） | camelCase          | camelCase               | snake\_case            |
| 变量（导出） | PascalCase         | -                       | -                      |
| 函数（局部） | camelCase          | camelCase               | snake\_case            |
| 函数（导出） | PascalCase         | -                       | -                      |
| 常量         | PascalCase（导出） | SCREAMING\_SNAKE\_CASE  | SCREAMING\_SNAKE\_CASE |
| 类型/接口/类 | PascalCase         | PascalCase              | PascalCase             |
| 文件         | 小写 + 下划线      | camelCase / snake\_case | snake\_case            |
| 目录         | 小写               | 小写                    | 小写                   |

### 2.2 Go 语言规范

```go
// 变量 - 局部用 camelCase
var userCount int
var isActive bool

// 变量 - 导出用 PascalCase
var UserName string
var DefaultTimeout int

// 函数 - 局部用 camelCase
func fetchUserData(id int) User { ... }

// 函数 - 导出用 PascalCase
func GetUserByID(id int) (*User, error) { ... }

// 常量 - 导出用 PascalCase
const MaxRetryAttempts = 3
const DefaultPageSize = 20

// 类型/结构体 - 用 PascalCase
type User struct {
    ID        int64
    Name      string
    CreatedAt time.Time
}

// 文件名 - 小写 + 下划线
user_controller.go
order_service.go

// 缩略词规则 - 保持一致大小写
apiKey      // 正确
APIKey      // 正确（导出）
ApiKey      // 错误
userID      // 正确
UserId      // 错误
```

### 2.3 Node.js/TypeScript 规范

```typescript
// 变量 - camelCase
let userCount = 0;
let isActive = true;

// 函数 - camelCase
function getUserInfo(userId: number): User { ... }

// 常量 - SCREAMING_SNAKE_CASE
const MAX_RETRY_ATTEMPTS = 3;
const API_BASE_URL = 'https://api.example.com';

// 类/接口 - PascalCase
class UserService { ... }
interface User { ... }

// 文件名 - camelCase 或 snake_case
userController.ts
order_service.ts

// 目录 - 小写
controllers/
services/
models/
```

### 2.4 Python 规范（PEP 8）

```python
# 变量 - snake_case
user_count = 0
is_active = True

# 函数 - snake_case
def get_user_info(user_id):
    pass

# 常量 - SCREAMING_SNAKE_CASE
MAX_RETRY_ATTEMPTS = 3
API_BASE_URL = 'https://api.example.com'

# 类 - PascalCase
class UserService:
    pass

# 文件名 - snake_case
user_controller.py
order_service.py

# 目录 - 小写
controllers/
services/
models/
```

### 2.5 SQL 规范

```sql
-- 表名 - snake_case（复数）
CREATE TABLE users ( ... );
CREATE TABLE orders ( ... );
CREATE TABLE user_points ( ... );

-- 列名 - snake_case
user_id, created_at, total_amount

-- 索引名 - idx_前缀 + 表名 + 列名
CREATE INDEX idx_users_email ON users(email);
CREATE INDEX idx_orders_tenant_id ON orders(tenant_id);
```

***

## 3. 缩进规范

### 3.1 缩进风格

| 语言               | 缩进方式 | 缩进大小 |
| ------------------ | -------- | -------- |
| Go                 | 空格     | 4 空格   |
| Node.js/TypeScript | 空格     | 2 空格   |
| Python             | 空格     | 4 空格   |
| SQL                | 空格     | 2 空格   |

### 3.2 配置建议

```json
// .editorconfig
root = true

[*]
charset = utf-8
end_of_line = lf
trim_trailing_whitespace = true
insert_final_newline = true

[*.go]
indent_style = space
indent_size = 4

[*.ts]
indent_style = space
indent_size = 2

[*.py]
indent_style = space
indent_size = 4

[*.sql]
indent_style = space
indent_size = 2
```

***

## 4. 注释规范

### 4.1 通用规则

- **优先使用中文注释**，便于团队理解
- 注释应描述**为什么**而非**做什么**（代码本身应说明做什么）
- 保持注释与代码同步更新
- 避免冗余注释
- 配置字段、接口、结构体、常量、枚举等必须补充合适的语义说明和备注，明确其用途、取值范围或约束

### 4.2 Go 语言注释

```go
// Package usercenter 提供用户账户管理功能
// 包括用户注册、登录、信息查询等核心服务
package usercenter

// User 定义用户结构体
type User struct {
    ID        int64     // 用户唯一标识
    Name      string    // 用户姓名
    Email     string    // 邮箱地址
    CreatedAt time.Time // 创建时间
}

// GetUserByID 根据用户ID查询用户信息
// 参数:
//   id - 用户ID
// 返回:
//   *User - 用户信息
//   error - 查询错误
func GetUserByID(id int64) (*User, error) {
    // 使用预编译语句防止 SQL 注入
    query := "SELECT * FROM users WHERE id = $1"
    // ...
}
```

### 4.3 Node.js/TypeScript 注释

```typescript
/**
 * 用户服务类
 * 处理用户相关的业务逻辑
 */
class UserService {
    /**
     * 根据用户ID获取用户信息
     * @param userId 用户ID
     * @returns 用户信息对象
     */
    async getUserInfo(userId: number): Promise<User> {
        // 从数据库查询用户
        // ...
    }
}
```

### 4.4 Python 注释

```python
"""用户服务模块

提供用户注册、登录、信息查询等功能
"""

class UserService:
    """用户服务类"""

    def get_user_info(self, user_id):
        """根据用户ID获取用户信息

        Args:
            user_id: 用户ID

        Returns:
            dict: 用户信息字典
        """
        # 查询数据库
        # ...
```

### 4.5 SQL 注释

```sql
-- 查询用户订单统计
-- 按租户分组，统计订单数量和总金额
SELECT 
    tenant_id,
    COUNT(*) AS order_count,
    SUM(amount) AS total_amount
FROM orders
WHERE created_at >= '2024-01-01'
GROUP BY tenant_id;
```

### 4.6 文件头部注释

```go
// Copyright 2024 SixShape. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

// Package usercenter 提供用户账户管理功能
// 支持多租户架构，通过 Schema 路由实现数据隔离
package usercenter
```

