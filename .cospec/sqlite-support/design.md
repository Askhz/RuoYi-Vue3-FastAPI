# 架构设计文档 - SQLite数据库支持

## 1. 架构概述

### 1.1 架构目标

* **可扩展性**: 支持SQLite作为第三种数据库类型，与现有的MySQL和PostgreSQL形成完整的多数据库支持体系
* **高可用性**: 确保SQLite数据库支持与现有功能完全兼容，不影响系统的稳定性和可用性
* **可维护性**: 提供清晰的配置管理和数据迁移机制，便于后续维护和扩展

### 1.2 架构原则

* **单一职责原则**: 每个模块专注于特定的功能，数据库配置、连接管理、数据迁移各司其职
* **开闭原则**: 对扩展开放，对修改关闭，新增SQLite支持不需要修改现有MySQL和PostgreSQL的逻辑
* **里氏替换原则**: SQLite数据库连接可以无缝替换现有的数据库连接
* **接口隔离原则**: 数据库操作接口保持一致，不同数据库类型的实现细节相互隔离
* **依赖倒置原则**: 高层模块不依赖低层模块，都依赖抽象，通过配置实现数据库类型的动态选择

## 2. 系统架构

### 2.1 整体架构图

```mermaid
graph TB
    subgraph 应用层
        A[FastAPI应用]
        B[业务逻辑层]
        C[数据访问层]
    end
    
    subgraph 数据库抽象层
        D[数据库配置管理]
        E[数据库连接工厂]
        F[数据库会话管理]
    end
    
    subgraph 数据库实现层
        G[MySQL支持]
        H[PostgreSQL支持]
        I[SQLite支持]
    end
    
    subgraph 数据存储层
        J[MySQL数据库]
        K[PostgreSQL数据库]
        L[SQLite数据库文件]
    end
    
    subgraph 数据迁移层
        M[数据迁移工具]
        N[SQL转换器]
        O[数据导入器]
    end
    
    A --> B
    B --> C
    C --> D
    D --> E
    E --> F
    F --> G
    F --> H
    F --> I
    G --> J
    H --> K
    I --> L
    M --> N
    N --> O
    O --> L
```

### 2.2 架构分层

#### 2.2.1 应用层

* **FastAPI应用**: 基于FastAPI框架的Web应用，提供RESTful API接口
* **业务逻辑层**: 处理具体的业务逻辑，与数据库类型无关
* **数据访问层**: 通过ORM框架进行数据库操作，支持多种数据库类型

#### 2.2.2 数据库抽象层

* **数据库配置管理**: 统一管理不同数据库类型的配置参数
* **数据库连接工厂**: 根据配置动态创建对应数据库类型的连接
* **数据库会话管理**: 管理数据库会话的生命周期，确保连接的正确释放

#### 2.2.3 数据库实现层

* **MySQL支持**: 基于asyncmy驱动的MySQL数据库支持
* **PostgreSQL支持**: 基于asyncpg驱动的PostgreSQL数据库支持
* **SQLite支持**: 基于aiosqlite驱动的SQLite数据库支持

#### 2.2.4 数据存储层

* **MySQL数据库**: 传统的客户端-服务器数据库
* **PostgreSQL数据库**: 功能强大的关系型数据库
* **SQLite数据库文件**: 嵌入式数据库，以文件形式存储

#### 2.2.5 数据迁移层

* **数据迁移工具**: 提供从MySQL/PostgreSQL数据库和SQL文件到SQLite的数据迁移功能
* **SQL文件解析器**: 解析 `ruoyi-fastapi.sql` 文件，提取表结构和数据
* **SQL转换器**: 将MySQL/PostgreSQL的SQL语法转换为SQLite兼容的语法
* **数据导入器**: 将转换后的数据导入到SQLite数据库中

## 3. 服务设计

### 3.1 服务拆分

| 服务名称 | 职责 | 技术栈 | 数据库 |
|----------|------|--------|--------|
| 数据库配置服务 | 管理数据库配置参数，支持多数据库类型 | Pydantic Settings | 无 |
| 数据库连接服务 | 根据配置创建和管理数据库连接 | SQLAlchemy AsyncIO | 多数据库支持 |
| 数据库初始化服务 | 初始化数据库结构和基础数据 | Alembic | 多数据库支持 |
| 数据迁移服务 | 提供从数据库和SQL文件的数据迁移功能 | SQLGlot + 自定义工具 | 源数据库、SQL文件和SQLite |

### 3.2 服务间通信

#### 3.2.1 同步通信

* **协议**: 基于Python函数调用的同步通信
* **数据流**: 配置参数 → 连接工厂 → 数据库会话 → 业务操作

#### 3.2.2 异步通信

* **异步数据库操作**: 使用SQLAlchemy的异步支持
* **数据迁移**: 异步执行数据迁移任务，避免阻塞主应用

### 3.3 API设计

#### 3.3.1 数据库配置API

* **配置参数**: `db_type`, `db_path`, `db_echo`, `db_pool_size`等
* **配置验证**: 使用Pydantic进行配置参数验证
* **动态切换**: 支持运行时动态切换数据库类型

#### 3.3.2 数据迁移API

* **迁移命令**: 提供命令行工具和API接口两种方式
* **数据源支持**: 支持从MySQL/PostgreSQL数据库和SQL文件进行迁移
* **进度反馈**: 实时反馈迁移进度和状态
* **错误处理**: 完善的错误处理和回滚机制

## 4. 数据架构

### 4.1 数据存储策略

* **关系型数据库**: MySQL、PostgreSQL用于生产环境
* **嵌入式数据库**: SQLite用于开发环境和小型应用
* **数据迁移**: 支持从MySQL/PostgreSQL到SQLite的完整数据迁移

### 4.2 数据一致性

* **强一致性场景**: 在单个数据库操作中保持数据一致性
* **最终一致性场景**: 在数据迁移过程中确保数据的最终一致性

## 5. 技术栈选择

### 5.1 数据库驱动

| 数据库类型 | 驱动选择 | 理由 |
|------------|----------|------|
| MySQL | asyncmy | 高性能的异步MySQL驱动 |
| PostgreSQL | asyncpg | 高性能的异步PostgreSQL驱动 |
| SQLite | aiosqlite | 原生支持的异步SQLite驱动 |

### 5.2 ORM框架

* **SQLAlchemy**: 成熟的Python ORM框架，支持多种数据库和异步操作
* **Alembic**: 数据库迁移工具，支持多种数据库类型

### 5.3 SQL转换工具

* **SQLGlot**: 支持多种SQL方言的转换工具，用于处理不同数据库间的语法差异

## 6. 组件职责划分

### 6.1 配置管理组件

* **职责**: 管理数据库配置参数，支持多数据库类型
* **输入**: 环境变量、配置文件
* **输出**: 标准化的配置对象
* **依赖**: Pydantic Settings

### 6.2 连接管理组件

* **职责**: 根据配置创建和管理数据库连接
* **输入**: 配置对象
* **输出**: 数据库引擎和会话
* **依赖**: SQLAlchemy AsyncIO

### 6.3 数据迁移组件

* **职责**: 提供从数据库和SQL文件的数据迁移功能
* **输入**: 源数据库连接、SQL文件路径、目标数据库连接
* **输出**: 迁移结果和状态
* **依赖**: SQLGlot、SQL解析器、自定义迁移逻辑

## 7. 数据流设计

### 7.1 应用启动数据流

```mermaid
sequenceDiagram
    participant App as 应用启动
    participant Config as 配置管理
    participant DB as 数据库连接
    participant Init as 数据库初始化
    participant Migrate as 数据迁移
    
    App->>Config: 读取数据库配置
    Config->>App: 返回配置对象
    App->>DB: 创建数据库连接
    DB->>App: 返回数据库引擎
    App->>Init: 初始化数据库结构
    Init->>App: 初始化完成
    App->>Migrate: 检查是否需要数据迁移
    Migrate->>App: 迁移完成
```

### 7.2 数据迁移数据流

#### 7.2.1 从数据库迁移数据流

```mermaid
sequenceDiagram
    participant User as 用户
    participant Migrate as 迁移工具
    participant Source as 源数据库
    participant Convert as SQL转换器
    participant Target as 目标数据库
    
    User->>Migrate: 启动数据迁移
    Migrate->>Source: 读取源数据库结构
    Source->>Migrate: 返回表结构信息
    Migrate->>Convert: 转换SQL语法
    Convert->>Migrate: 返回SQLite兼容SQL
    Migrate->>Target: 创建目标表结构
    Target->>Migrate: 表结构创建完成
    Migrate->>Source: 读取源数据
    Source->>Migrate: 返回数据记录
    Migrate->>Target: 写入目标数据
    Target->>Migrate: 数据写入完成
    Migrate->>User: 迁移完成
```

#### 7.2.2 从SQL文件迁移数据流

```mermaid
sequenceDiagram
    participant User as 用户
    participant Migrate as 迁移工具
    participant Parser as SQL文件解析器
    participant Convert as SQL转换器
    participant Target as 目标数据库
    
    User->>Migrate: 指定SQL文件路径启动迁移
    Migrate->>Parser: 读取ruoyi-fastapi.sql文件
    Parser->>Migrate: 返回解析后的表结构和数据
    Migrate->>Convert: 转换MySQL/PostgreSQL语法到SQLite
    Convert->>Migrate: 返回SQLite兼容SQL
    Migrate->>Target: 创建目标表结构
    Target->>Migrate: 表结构创建完成
    Migrate->>Target: 写入数据记录
    Target->>Migrate: 数据写入完成
    Migrate->>User: 迁移完成
```

## 8. 数据库设计

### 8.1 配置表设计

* **配置存储**: 使用环境变量和配置文件相结合的方式
* **配置验证**: 使用Pydantic进行类型检查和验证
* **配置热更新**: 支持配置的动态更新

### 8.2 SQLite文件设计

* **文件位置**: 可配置的数据库文件路径
* **文件权限**: 确保应用有读写权限
* **文件管理**: 自动创建和管理数据库文件

### 8.3 数据迁移设计

#### 8.3.1 数据源支持

* **数据库迁移**: 支持从MySQL/PostgreSQL数据库直接迁移数据
* **SQL文件迁移**: 支持从 `ruoyi-fastapi.sql` 文件迁移表结构和数据

#### 8.3.2 迁移流程设计

* **表结构迁移**: 自动转换MySQL/PostgreSQL表结构到SQLite兼容格式
* **数据迁移**: 保持数据完整性和一致性，支持批量插入优化
* **索引迁移**: 迁移数据库索引和约束，确保数据完整性

#### 8.3.3 SQL文件解析机制

* **文件读取**: 读取 `ruoyi-fastapi.sql` 文件内容
* **语句解析**: 解析SQL语句，区分DDL和DML语句
* **语法转换**: 将MySQL/PostgreSQL特定语法转换为SQLite兼容语法
* **依赖处理**: 按照表依赖关系顺序执行迁移