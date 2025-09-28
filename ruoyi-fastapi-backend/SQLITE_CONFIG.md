# SQLite 数据库配置指南

## 概述

RuoYi-Vue3-FastAPI 现在支持 SQLite 数据库，这是一个轻量级的嵌入式数据库，适合开发环境和小型应用部署。

## 配置步骤

### 1. 环境配置

#### 开发环境配置

编辑 `.env.dev` 文件，修改数据库配置：

```bash
# 数据库类型设置为 sqlite
DB_TYPE = 'sqlite'

# SQLite 数据库文件路径
DB_PATH = 'data/ruoyi-fastapi.db'

# 其他数据库配置可以保持默认值，SQLite 不会使用它们
```

#### 生产环境配置

编辑 `.env.prod` 文件，修改数据库配置：

```bash
# 数据库类型设置为 sqlite
DB_TYPE = 'sqlite'

# SQLite 数据库文件路径（建议使用绝对路径）
DB_PATH = '/var/data/ruoyi-fastapi.db'

# 其他数据库配置可以保持默认值，SQLite 不会使用它们
```

#### 使用示例配置文件

可以直接复制或使用 `.env.sqlite` 文件作为模板：

```bash
# 复制 SQLite 配置文件
cp .env.sqlite .env

# 或者直接使用 SQLite 环境
APP_ENV=sqlite python server.py
```

### 2. SQLite 特定配置

以下配置参数专门用于优化 SQLite 性能：

| 参数 | 默认值 | 说明 |
|------|--------|------|
| SQLITE_TIMEOUT | 30 | 连接超时时间（秒） |
| SQLITE_CHECK_SAME_THREAD | false | 是否检查同一线程，多线程访问时设置为 false |
| SQLITE_JOURNAL_MODE | WAL | 日志模式：DELETE、TRUNCATE、PERSIST、MEMORY、WAL、OFF |
| SQLITE_SYNCHRONOUS | NORMAL | 同步模式：OFF、NORMAL、FULL |
| SQLITE_CACHE_SIZE | -64000 | 缓存大小（负值表示 KB，-64000 = 64MB） |
| SQLITE_TEMP_STORE | MEMORY | 临时存储模式：DEFAULT、FILE、MEMORY |
| SQLITE_MMAP_SIZE | 268435456 | 内存映射大小（字节，268435456 = 256MB） |

### 3. 目录权限

确保 SQLite 数据库文件所在目录具有正确的读写权限：

```bash
# 创建数据目录
mkdir -p data

# 设置目录权限
chmod 755 data
```

## 使用方法

### 1. 启动应用

使用 SQLite 配置启动应用：

```bash
# 使用开发环境配置
python server.py

# 或者指定环境
APP_ENV=sqlite python server.py
```

### 2. 数据库初始化

应用启动时会自动检查并创建 SQLite 数据库文件，包括：

- 创建数据库文件
- 初始化表结构
- 导入基础数据

### 3. 数据迁移

如果需要从其他数据库迁移数据到 SQLite，可以使用数据迁移工具：

```bash
# 从 SQL 文件迁移数据
python migrate_data.py

# 或者使用专门的迁移脚本
python data_migration.py
```

## 性能优化建议

### 1. 文件位置

- 将 SQLite 数据库文件放在快速的存储设备上（如 SSD）
- 避免将数据库文件放在网络文件系统上
- 确保数据库文件所在目录有足够的磁盘空间

### 2. 配置优化

- 对于高并发场景，使用 WAL 日志模式
- 根据可用内存调整缓存大小
- 对于只读操作，可以降低同步级别

### 3. 维护建议

- 定期备份数据库文件
- 监控数据库文件大小，必要时进行清理
- 在生产环境中考虑使用连接池

## 故障排除

### 1. 权限问题

如果遇到权限错误，请检查：

- 数据库文件所在目录的读写权限
- 应用进程对数据库文件的访问权限
- 磁盘空间是否充足

### 2. 连接问题

如果遇到连接问题，请检查：

- 数据库文件路径是否正确
- 数据库文件是否被其他进程锁定
- 超时设置是否合理

### 3. 性能问题

如果遇到性能问题，请考虑：

- 调整缓存大小
- 优化查询语句
- 考虑使用索引

## 注意事项

1. SQLite 适合中小型应用，对于高并发、大数据量的场景，建议使用 MySQL 或 PostgreSQL
2. SQLite 数据库文件可以直接复制备份，但请确保在备份时没有写入操作
3. 在多线程环境中使用 SQLite 时，请确保正确配置连接参数
4. 定期检查数据库文件完整性，特别是在异常关闭后

## 向后兼容性

本配置完全向后兼容，现有的 MySQL 和 PostgreSQL 配置不受影响。可以通过简单地修改 `DB_TYPE` 参数来切换数据库类型。