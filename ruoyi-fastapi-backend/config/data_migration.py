import asyncio
import logging
import re
from typing import Dict, List, Optional, Any, AsyncGenerator, Tuple
from sqlalchemy import text, inspect, MetaData, Table, Column, Integer, String, DateTime, Text, Boolean, Float, Numeric, LargeBinary, JSON
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine, async_sessionmaker
from sqlalchemy.exc import SQLAlchemyError
from datetime import datetime
import json
from pathlib import Path
from config.env import DataBaseConfig
from config.database_abstraction_layer import db_abstraction_layer

logger = logging.getLogger(__name__)


class DataMigrationProgress:
    """数据迁移进度跟踪器"""
    
    def __init__(self):
        self._total_tables = 0
        self._migrated_tables = 0
        self._total_records = 0
        self._migrated_records = 0
        self._current_table = ""
        self._start_time = None
        self._end_time = None
        self._errors = []
        self._status = "pending"  # pending, running, completed, failed
        
    def start_migration(self, total_tables: int):
        """开始迁移"""
        self._total_tables = total_tables
        self._migrated_tables = 0
        self._total_records = 0
        self._migrated_records = 0
        self._current_table = ""
        self._start_time = datetime.now()
        self._end_time = None
        self._errors = []
        self._status = "running"
        
    def start_table_migration(self, table_name: str, total_records: int):
        """开始表迁移"""
        self._current_table = table_name
        self._total_records += total_records
        
    def complete_table_migration(self, migrated_records: int):
        """完成表迁移"""
        self._migrated_tables += 1
        self._migrated_records += migrated_records
        self._current_table = ""
        
    def add_error(self, error: str):
        """添加错误信息"""
        self._errors.append(error)
        
    def complete_migration(self, success: bool = True):
        """完成迁移"""
        self._end_time = datetime.now()
        self._status = "completed" if success else "failed"
        
    def get_progress(self) -> Dict[str, Any]:
        """获取迁移进度"""
        elapsed_time = None
        if self._start_time:
            end_time = self._end_time or datetime.now()
            elapsed_time = (end_time - self._start_time).total_seconds()
            
        table_progress = (self._migrated_tables / self._total_tables * 100) if self._total_tables > 0 else 0
        record_progress = (self._migrated_records / self._total_records * 100) if self._total_records > 0 else 0
        
        return {
            "status": self._status,
            "total_tables": self._total_tables,
            "migrated_tables": self._migrated_tables,
            "table_progress": round(table_progress, 2),
            "total_records": self._total_records,
            "migrated_records": self._migrated_records,
            "record_progress": round(record_progress, 2),
            "current_table": self._current_table,
            "elapsed_time": elapsed_time,
            "errors": self._errors
        }


class DataMigrationManager:
    """数据迁移管理器"""
    
    def __init__(self):
        self.progress = DataMigrationProgress()
        self._sqlglot_available = self._check_sqlglot_availability()
        
    def _check_sqlglot_availability(self) -> bool:
        """检查sqlglot是否可用"""
        try:
            import sqlglot
            return True
        except ImportError:
            logger.warning("sqlglot不可用，将使用基本迁移功能")
            return False
    
    async def migrate_data(
        self,
        source_config: Dict[str, Any],
        target_config: Dict[str, Any],
        tables: Optional[List[str]] = None,
        batch_size: int = 1000
    ) -> AsyncGenerator[Dict[str, Any], None]:
        """
        执行数据迁移
        
        Args:
            source_config: 源数据库配置
            target_config: 目标数据库配置
            tables: 要迁移的表列表，如果为None则迁移所有表
            batch_size: 批量处理大小
            
        Yields:
            Dict[str, Any]: 迁移进度信息
        """
        source_engine = None
        target_engine = None
        try:
            # 创建源数据库和目标数据库连接
            source_engine = create_async_engine(self._build_connection_string(source_config))
            target_engine = create_async_engine(self._build_connection_string(target_config))
            
            async with source_engine.begin() as source_conn:
                async with target_engine.begin() as target_conn:
                    # 获取源数据库中的所有表
                    source_tables = await self._get_tables(source_conn, tables)
                    
                    # 开始迁移
                    self.progress.start_migration(len(source_tables))
                    yield self.progress.get_progress()
                    
                    # 迁移每个表
                    for table_name in source_tables:
                        try:
                            # 在迁移每个表前创建保存点
                            savepoint_name = f"table_migration_{table_name}"
                            await target_conn.execute(text(f"SAVEPOINT {savepoint_name}"))
                            
                            await self._migrate_table(
                                source_conn,
                                target_conn,
                                table_name,
                                batch_size
                            )
                            yield self.progress.get_progress()
                            
                        except Exception as e:
                            error_msg = f"迁移表 {table_name} 失败: {str(e)}"
                            logger.error(error_msg)
                            
                            # 尝试回滚当前表的迁移
                            try:
                                await target_conn.execute(text(f"ROLLBACK TO SAVEPOINT {savepoint_name}"))
                                logger.info(f"已回滚表 {table_name} 的迁移")
                                error_msg += " (已回滚当前表的迁移)"
                            except Exception as rollback_error:
                                logger.error(f"回滚表 {table_name} 失败: {str(rollback_error)}")
                                error_msg += f" (回滚失败: {str(rollback_error)})"
                            
                            self.progress.add_error(error_msg)
                            yield self.progress.get_progress()
                            
                            # 根据错误类型决定是否继续
                            if self._is_critical_error(e):
                                logger.error("遇到严重错误，停止迁移")
                                break
                            else:
                                logger.info(f"跳过表 {table_name}，继续迁移其他表")
                                continue
                    
                    # 完成迁移
                    success = len(self.progress._errors) == 0
                    self.progress.complete_migration(success)
                    yield self.progress.get_progress()
                    
        except Exception as e:
            error_msg = f"数据迁移失败: {str(e)}"
            logger.error(error_msg)
            self.progress.add_error(error_msg)
            self.progress.complete_migration(False)
            yield self.progress.get_progress()
        finally:
            # 清理连接
            if source_engine:
                await source_engine.dispose()
            if target_engine:
                await target_engine.dispose()
    
    def _build_connection_string(self, config: Dict[str, Any]) -> str:
        """构建数据库连接字符串"""
        db_type = config.get('db_type', 'mysql')
        
        if db_type == 'sqlite':
            return f"sqlite+aiosqlite:///{config.get('db_path', 'source.db')}"
        elif db_type == 'postgresql':
            return (
                f"postgresql+asyncpg://{config.get('db_username')}:{config.get('db_password')}@"
                f"{config.get('db_host')}:{config.get('db_port')}/{config.get('db_database')}"
            )
        else:  # mysql
            return (
                f"mysql+asyncmy://{config.get('db_username')}:{config.get('db_password')}@"
                f"{config.get('db_host')}:{config.get('db_port')}/{config.get('db_database')}"
            )
    
    async def _get_tables(self, conn: AsyncSession, tables: Optional[List[str]] = None) -> List[str]:
        """获取数据库中的表列表"""
        try:
            if tables:
                return tables
                
            # 使用SQL查询获取表信息
            # 通过连接字符串判断数据库类型
            connection_string = str(conn.engine.url)
            if 'sqlite' in connection_string:
                # SQLite查询表列表
                result = await conn.execute(text("""
                    SELECT name FROM sqlite_master
                    WHERE type='table' AND name NOT LIKE 'sqlite_%' AND name != 'alembic_version'
                    ORDER BY name
                """))
            elif 'postgresql' in connection_string:
                # PostgreSQL查询表列表
                result = await conn.execute(text("""
                    SELECT tablename FROM pg_tables
                    WHERE schemaname = 'public' AND tablename != 'alembic_version'
                    ORDER BY tablename
                """))
            else:
                # MySQL查询表列表
                result = await conn.execute(text("""
                    SELECT table_name FROM information_schema.tables
                    WHERE table_schema = DATABASE() AND table_name != 'alembic_version'
                    ORDER BY table_name
                """))
            
            table_names = [row[0] for row in result.fetchall()]
            
            logger.info(f"发现 {len(table_names)} 个表需要迁移")
            return table_names
            
        except Exception as e:
            logger.error(f"获取表列表失败: {str(e)}")
            raise
    
    async def _migrate_table(
        self, 
        source_conn: AsyncSession, 
        target_conn: AsyncSession, 
        table_name: str, 
        batch_size: int
    ):
        """迁移单个表"""
        logger.info(f"开始迁移表: {table_name}")
        
        # 检查目标表是否存在
        target_tables = await self._get_tables(target_conn, [table_name])
        if table_name not in target_tables:
            # 创建表结构
            await self._create_table_structure(source_conn, target_conn, table_name)
        
        # 获取记录总数
        total_records = await self._get_table_record_count(source_conn, table_name)
        self.progress.start_table_migration(table_name, total_records)
        
        if total_records == 0:
            logger.info(f"表 {table_name} 没有数据，跳过数据迁移")
            self.progress.complete_table_migration(0)
            return
        
        # 分批迁移数据
        migrated_records = await self._migrate_table_data(
            source_conn, target_conn, table_name, batch_size
        )
        
        self.progress.complete_table_migration(migrated_records)
        logger.info(f"表 {table_name} 迁移完成，迁移了 {migrated_records} 条记录")
    
    async def _create_table_structure(
        self, 
        source_conn: AsyncSession, 
        target_conn: AsyncSession, 
        table_name: str
    ):
        """创建表结构"""
        try:
            # 获取源表结构
            columns = await self._get_table_columns(source_conn, table_name)
            primary_keys = await self._get_table_primary_keys(source_conn, table_name)
            
            # 创建表
            create_table_sql = self._generate_create_table_sql(
                table_name, columns, primary_keys
            )
            
            await target_conn.execute(text(create_table_sql))
            logger.info(f"表 {table_name} 结构创建成功")
            
        except Exception as e:
            logger.error(f"创建表 {table_name} 结构失败: {str(e)}")
            raise
    
    async def _get_table_columns(self, conn: AsyncSession, table_name: str) -> List[Dict]:
        """获取表的列信息"""
        try:
            # 通过连接字符串判断数据库类型
            connection_string = str(conn.engine.url)
            if 'sqlite' in connection_string:
                # SQLite查询列信息
                result = await conn.execute(text(f"PRAGMA table_info({table_name})"))
                columns = []
                for row in result.fetchall():
                    columns.append({
                        'name': row[1],
                        'type': row[2],
                        'nullable': not row[3],
                        'default': row[4]
                    })
                return columns
            elif 'postgresql' in connection_string:
                # PostgreSQL查询列信息
                result = await conn.execute(text("""
                    SELECT column_name, data_type, is_nullable, column_default
                    FROM information_schema.columns
                    WHERE table_name = :table_name AND table_schema = 'public'
                    ORDER BY ordinal_position
                """), {'table_name': table_name})
                columns = []
                for row in result.fetchall():
                    columns.append({
                        'name': row[0],
                        'type': row[1],
                        'nullable': row[2] == 'YES',
                        'default': row[3]
                    })
                return columns
            else:
                # MySQL查询列信息
                result = await conn.execute(text("""
                    SELECT column_name, data_type, is_nullable, column_default
                    FROM information_schema.columns
                    WHERE table_name = :table_name AND table_schema = DATABASE()
                    ORDER BY ordinal_position
                """), {'table_name': table_name})
                columns = []
                for row in result.fetchall():
                    columns.append({
                        'name': row[0],
                        'type': row[1],
                        'nullable': row[2] == 'YES',
                        'default': row[3]
                    })
                return columns
        except Exception as e:
            logger.error(f"获取表 {table_name} 列信息失败: {str(e)}")
            raise
    
    async def _get_table_primary_keys(self, conn: AsyncSession, table_name: str) -> Dict:
        """获取表的主键信息"""
        try:
            # 通过连接字符串判断数据库类型
            connection_string = str(conn.engine.url)
            if 'sqlite' in connection_string:
                # SQLite查询主键信息
                result = await conn.execute(text(f"PRAGMA table_info({table_name})"))
                pk_columns = []
                for row in result.fetchall():
                    if row[5]:  # pk列
                        pk_columns.append(row[1])
                return {'constrained_columns': pk_columns} if pk_columns else {}
            elif 'postgresql' in connection_string:
                # PostgreSQL查询主键信息
                result = await conn.execute(text("""
                    SELECT kcu.column_name
                    FROM information_schema.table_constraints tc
                    JOIN information_schema.key_column_usage kcu
                    ON tc.constraint_name = kcu.constraint_name
                    WHERE tc.table_name = :table_name AND tc.constraint_type = 'PRIMARY KEY'
                    AND tc.table_schema = 'public'
                """), {'table_name': table_name})
                pk_columns = [row[0] for row in result.fetchall()]
                return {'constrained_columns': pk_columns} if pk_columns else {}
            else:
                # MySQL查询主键信息
                result = await conn.execute(text("""
                    SELECT column_name
                    FROM information_schema.key_column_usage
                    WHERE table_name = :table_name AND constraint_name = 'PRIMARY'
                    AND table_schema = DATABASE()
                """), {'table_name': table_name})
                pk_columns = [row[0] for row in result.fetchall()]
                return {'constrained_columns': pk_columns} if pk_columns else {}
        except Exception as e:
            logger.error(f"获取表 {table_name} 主键信息失败: {str(e)}")
            return {}
    
    def _generate_create_table_sql(
        self,
        table_name: str,
        columns: List[Dict],
        primary_keys: Dict
    ) -> str:
        """生成创建表的SQL语句"""
        # 使用sqlglot进行SQL转换（如果可用）
        if self._sqlglot_available:
            try:
                import sqlglot
                # 这里可以添加更复杂的SQL转换逻辑
                pass
            except Exception as e:
                logger.warning(f"sqlglot转换失败，使用基本转换: {str(e)}")
        
        # 基本SQL生成
        column_defs = []
        
        for column in columns:
            col_name = column['name']
            col_type = self._convert_column_type(column['type'])
            nullable = " NOT NULL" if not column.get('nullable', True) else ""
            default = f" DEFAULT {column['default']}" if column.get('default') is not None else ""
            
            column_defs.append(f"{col_name} {col_type}{nullable}{default}")
        
        # 添加主键
        if primary_keys and primary_keys.get('constrained_columns'):
            pk_columns = ', '.join(primary_keys['constrained_columns'])
            column_defs.append(f"PRIMARY KEY ({pk_columns})")
        
        create_sql = f"CREATE TABLE {table_name} (\n    " + ",\n    ".join(column_defs) + "\n)"
        
        return create_sql
    
    def _convert_column_type(self, column_type) -> str:
        """转换列类型到SQLite兼容类型"""
        type_str = str(column_type).upper()
        
        # 数值类型
        if any(t in type_str for t in ['INT', 'INTEGER', 'TINYINT', 'SMALLINT', 'MEDIUMINT', 'BIGINT']):
            return 'INTEGER'
        elif any(t in type_str for t in ['FLOAT', 'DOUBLE', 'REAL', 'DECIMAL', 'NUMERIC']):
            return 'REAL'
        # 日期时间类型
        elif any(t in type_str for t in ['DATE', 'TIME', 'DATETIME', 'TIMESTAMP']):
            return 'TEXT'
        # 布尔类型
        elif 'BOOLEAN' in type_str:
            return 'INTEGER'
        # 二进制类型
        elif any(t in type_str for t in ['BLOB', 'BINARY', 'VARBINARY']):
            return 'BLOB'
        # JSON类型
        elif 'JSON' in type_str:
            return 'TEXT'
        # 文本类型
        else:
            return 'TEXT'
    
    async def _get_table_record_count(self, conn: AsyncSession, table_name: str) -> int:
        """获取表记录总数"""
        try:
            result = await conn.execute(text(f"SELECT COUNT(*) FROM {table_name}"))
            return result.scalar()
        except Exception as e:
            logger.error(f"获取表 {table_name} 记录数失败: {str(e)}")
            return 0
    
    async def _migrate_table_data(
        self, 
        source_conn: AsyncSession, 
        target_conn: AsyncSession, 
        table_name: str, 
        batch_size: int
    ) -> int:
        """迁移表数据"""
        try:
            offset = 0
            total_migrated = 0
            
            while True:
                # 获取一批数据
                query = text(f"SELECT * FROM {table_name} LIMIT {batch_size} OFFSET {offset}")
                result = await source_conn.execute(query)
                rows = result.fetchall()
                
                if not rows:
                    break
                
                # 获取列名
                column_names = list(result.keys())
                
                # 插入数据到目标表
                for row in rows:
                    # 转换数据类型
                    converted_row = self._convert_row_data(row, column_names)
                    
                    # 构建插入语句
                    placeholders = ', '.join(['?' for _ in column_names])
                    insert_sql = f"INSERT INTO {table_name} ({', '.join(column_names)}) VALUES ({placeholders})"
                    
                    await target_conn.execute(text(insert_sql), list(converted_row))
                    total_migrated += 1
                
                offset += batch_size
                logger.info(f"表 {table_name} 已迁移 {total_migrated} 条记录")
            
            return total_migrated
            
        except Exception as e:
            logger.error(f"迁移表 {table_name} 数据失败: {str(e)}")
            raise
    
    def _convert_row_data(self, row, column_names: List[str]) -> tuple:
        """转换行数据以适应SQLite"""
        converted_data = []
        
        for i, value in enumerate(row):
            if value is None:
                converted_data.append(None)
            elif isinstance(value, (datetime,)):
                # 日期时间类型转换为字符串
                converted_data.append(value.isoformat())
            elif isinstance(value, (dict, list)):
                # JSON类型转换为字符串
                converted_data.append(json.dumps(value, ensure_ascii=False))
            elif isinstance(value, bytes):
                # 二进制数据保持不变
                converted_data.append(value)
            else:
                # 其他类型直接使用
                converted_data.append(value)
        
        return tuple(converted_data)
    
    async def migrate_from_sql_file(
        self,
        sql_file_path: str,
        target_config: Dict[str, Any],
        tables: Optional[List[str]] = None,
        batch_size: int = 1000
    ) -> AsyncGenerator[Dict[str, Any], None]:
        """
        从SQL文件迁移数据到SQLite数据库
        
        Args:
            sql_file_path: SQL文件路径
            target_config: 目标数据库配置
            tables: 要迁移的表列表，如果为None则迁移所有表
            batch_size: 批量处理大小
            
        Yields:
            Dict[str, Any]: 迁移进度信息
        """
        target_engine = None
        try:
            # 解析SQL文件
            logger.info(f"开始解析SQL文件: {sql_file_path}")
            sql_statements = await self._parse_sql_file(sql_file_path)
            
            # 创建目标数据库连接
            target_engine = create_async_engine(self._build_connection_string(target_config))
            
            # 使用事务进行迁移
            async with target_engine.begin() as target_conn:
                # 开始迁移
                self.progress.start_migration(len(sql_statements))
                yield self.progress.get_progress()
                
                # 创建保存点用于回滚
                savepoint_name = None
                last_successful_statement = -1
                
                # 按顺序执行SQL语句
                for i, (statement_type, table_name, sql_statement) in enumerate(sql_statements):
                    try:
                        if tables and table_name and table_name not in tables:
                            logger.info(f"跳过表: {table_name}")
                            continue
                            
                        # 在执行每个重要操作前创建保存点
                        if statement_type in ['CREATE_TABLE', 'INSERT_DATA']:
                            savepoint_name = f"migration_savepoint_{i}"
                            await target_conn.execute(text(f"SAVEPOINT {savepoint_name}"))
                        
                        if statement_type == 'CREATE_TABLE':
                            # 转换并执行建表语句
                            converted_sql = await self._convert_sql_to_sqlite(sql_statement)
                            await target_conn.execute(text(converted_sql))
                            logger.info(f"创建表: {table_name}")
                            last_successful_statement = i
                            
                        elif statement_type == 'INSERT_DATA':
                            # 批量处理插入语句
                            await self._batch_insert_data(target_conn, sql_statement, batch_size)
                            logger.info(f"插入数据到表: {table_name}")
                            last_successful_statement = i
                            
                        elif statement_type == 'DROP_TABLE':
                            # SQLite中DROP TABLE语法基本兼容，直接执行
                            await target_conn.execute(text(sql_statement))
                            logger.info(f"删除表: {table_name}")
                            last_successful_statement = i
                            
                        # 更新进度
                        self.progress._migrated_tables = i + 1
                        self.progress._current_table = table_name or ""
                        yield self.progress.get_progress()
                        
                    except Exception as e:
                        error_msg = f"执行SQL语句失败: {str(e)}"
                        logger.error(error_msg)
                        
                        # 尝试回滚到上一个保存点
                        if savepoint_name:
                            try:
                                await target_conn.execute(text(f"ROLLBACK TO SAVEPOINT {savepoint_name}"))
                                logger.info(f"已回滚到保存点: {savepoint_name}")
                                error_msg += " (已回滚到上一个保存点)"
                            except Exception as rollback_error:
                                logger.error(f"回滚保存点失败: {str(rollback_error)}")
                                error_msg += f" (回滚失败: {str(rollback_error)})"
                        
                        self.progress.add_error(error_msg)
                        yield self.progress.get_progress()
                        
                        # 根据错误类型决定是否继续
                        if self._is_critical_error(e):
                            logger.error("遇到严重错误，停止迁移")
                            break
                        else:
                            logger.info("跳过当前语句，继续迁移")
                            continue
                
                # 完成迁移
                success = len(self.progress._errors) == 0
                self.progress.complete_migration(success)
                yield self.progress.get_progress()
                
        except Exception as e:
            error_msg = f"从SQL文件迁移数据失败: {str(e)}"
            logger.error(error_msg)
            self.progress.add_error(error_msg)
            self.progress.complete_migration(False)
            yield self.progress.get_progress()
        finally:
            # 清理连接
            if target_engine:
                await target_engine.dispose()
    
    def _is_critical_error(self, error: Exception) -> bool:
        """
        判断是否为严重错误，需要停止迁移
        
        Args:
            error: 异常对象
            
        Returns:
            bool: 是否为严重错误
        """
        # 定义严重错误类型
        critical_errors = (
            "MemoryError",  # 内存不足
            "DiskFull",  # 磁盘空间不足
            "PermissionError",  # 权限错误
            "DatabaseError",  # 数据库错误
            "OperationalError",  # 操作错误
        )
        
        error_type = type(error).__name__
        return error_type in critical_errors or "connection" in str(error).lower()
    
    async def _parse_sql_file(self, sql_file_path: str) -> List[Tuple[str, str, str]]:
        """
        解析SQL文件，提取SQL语句
        
        Args:
            sql_file_path: SQL文件路径
            
        Returns:
            List[Tuple[str, str, str]]: SQL语句列表，每个元素为(语句类型, 表名, SQL语句)
        """
        try:
            sql_file = Path(sql_file_path)
            if not sql_file.exists():
                raise FileNotFoundError(f"SQL文件不存在: {sql_file_path}")
            
            # 读取文件内容
            content = sql_file.read_text(encoding='utf-8')
            
            # 移除注释
            content = self._remove_sql_comments(content)
            
            # 分割SQL语句
            statements = self._split_sql_statements(content)
            
            # 解析每个语句
            parsed_statements = []
            for statement in statements:
                if not statement.strip():
                    continue
                    
                parsed = self._parse_sql_statement(statement)
                if parsed:
                    parsed_statements.append(parsed)
            
            logger.info(f"解析SQL文件完成，共发现 {len(parsed_statements)} 个SQL语句")
            return parsed_statements
            
        except Exception as e:
            logger.error(f"解析SQL文件失败: {str(e)}")
            raise
    
    def _remove_sql_comments(self, content: str) -> str:
        """移除SQL注释"""
        # 移除单行注释 (-- 注释)
        content = re.sub(r'--.*$', '', content, flags=re.MULTILINE)
        # 移除多行注释 (/* 注释 */)
        content = re.sub(r'/\*.*?\*/', '', content, flags=re.DOTALL)
        return content
    
    def _split_sql_statements(self, content: str) -> List[str]:
        """分割SQL语句"""
        # 按分号分割SQL语句，但考虑字符串中的分号
        statements = []
        current_statement = []
        in_string = False
        string_char = None
        
        for char in content:
            if char in ('"', "'", '`') and not in_string:
                in_string = True
                string_char = char
                current_statement.append(char)
            elif char == string_char and in_string:
                in_string = False
                string_char = None
                current_statement.append(char)
            elif char == ';' and not in_string:
                statements.append(''.join(current_statement).strip())
                current_statement = []
            else:
                current_statement.append(char)
        
        # 添加最后一个语句
        if current_statement:
            statements.append(''.join(current_statement).strip())
        
        return statements
    
    def _parse_sql_statement(self, statement: str) -> Optional[Tuple[str, str, str]]:
        """解析单个SQL语句"""
        statement = statement.strip()
        if not statement:
            return None
        
        # 转换为小写进行分析
        lower_statement = statement.lower()
        
        # 解析DROP TABLE语句
        if lower_statement.startswith('drop table'):
            match = re.search(r'drop table\s+(?:if\s+exists\s+)?(\w+)', lower_statement)
            if match:
                table_name = match.group(1)
                return ('DROP_TABLE', table_name, statement)
        
        # 解析CREATE TABLE语句
        elif lower_statement.startswith('create table'):
            match = re.search(r'create table\s+(?:if\s+not\s+exists\s+)?(\w+)', lower_statement)
            if match:
                table_name = match.group(1)
                return ('CREATE_TABLE', table_name, statement)
        
        # 解析INSERT语句
        elif lower_statement.startswith('insert into'):
            match = re.search(r'insert into\s+(\w+)', lower_statement)
            if match:
                table_name = match.group(1)
                return ('INSERT_DATA', table_name, statement)
        
        # 其他类型的语句暂时不处理
        return None
    
    async def _convert_sql_to_sqlite(self, sql_statement: str) -> str:
        """
        将MySQL/PostgreSQL SQL语句转换为SQLite兼容语句
        
        Args:
            sql_statement: 原始SQL语句
            
        Returns:
            str: 转换后的SQLite兼容SQL语句
        """
        try:
            # 如果sqlglot可用，使用它进行转换
            if self._sqlglot_available:
                try:
                    import sqlglot
                    # 尝试使用sqlglot进行转换
                    converted = self._advanced_sql_conversion(sql_statement)
                    return converted
                except Exception as e:
                    logger.warning(f"sqlglot高级转换失败，使用基本转换: {str(e)}")
            
            # 基本转换逻辑
            return self._basic_sql_conversion(sql_statement)
            
        except Exception as e:
            logger.error(f"SQL转换失败: {str(e)}")
            raise
    
    def _basic_sql_conversion(self, sql_statement: str) -> str:
        """基本的SQL转换逻辑"""
        # 转换为小写进行分析
        lower_statement = sql_statement.lower().strip()
        
        # 处理CREATE TABLE语句
        if lower_statement.startswith('create table'):
            return self._convert_create_table(sql_statement)
        
        # 处理INSERT语句
        elif lower_statement.startswith('insert into'):
            return self._convert_insert(sql_statement)
        
        # 其他语句直接返回
        return sql_statement
    
    def _convert_create_table(self, create_sql: str) -> str:
        """转换CREATE TABLE语句"""
        # 移除ENGINE和AUTO_INCREMENT等MySQL特定语法
        converted = re.sub(r'\s+engine\s*=\s*\w+', '', create_sql, flags=re.IGNORECASE)
        converted = re.sub(r'\s+auto_increment\s*=\s*\d+', '', converted, flags=re.IGNORECASE)
        converted = re.sub(r'\s+auto_increment', '', converted, flags=re.IGNORECASE)
        # 移除COMMENT语法（包括 comment='...' 和 comment '...' 两种格式）
        converted = re.sub(r'\s+comment\s*=\s*\'[^\']*\'', '', converted, flags=re.IGNORECASE)
        converted = re.sub(r'\s+comment\s+\'[^\']*\'', '', converted, flags=re.IGNORECASE)
        converted = re.sub(r'\s+charset\s*=\s*\w+', '', converted, flags=re.IGNORECASE)
        converted = re.sub(r'\s+collate\s*=\s*\w+', '', converted, flags=re.IGNORECASE)
        
        # 移除KEY语法（MySQL中的索引定义）
        # 匹配模式：key 索引名 (字段名)
        converted = re.sub(r'\s+key\s+\w+\s*\([^)]+\)', '', converted, flags=re.IGNORECASE)
        # 匹配模式：key `索引名` (`字段名`)
        converted = re.sub(r'\s+key\s+`[^`]+`\s*\(`[^)]*`\)', '', converted, flags=re.IGNORECASE)
        # 匹配模式：key '索引名' ('字段名')
        converted = re.sub(r'\s+key\s+\'[^\']+\'\s*\(`[^)]*`\)', '', converted, flags=re.IGNORECASE)
        # 匹配模式：key "索引名" ("字段名")
        converted = re.sub(r'\s+key\s+\"[^\"]+\"\s*\(`[^)]*`\)', '', converted, flags=re.IGNORECASE)
        
        # 修复：移除primary key行末尾的逗号
        converted = re.sub(r'primary key\s*\([^)]+\),', lambda m: m.group(0).rstrip(','), converted, flags=re.IGNORECASE)
        
        # 转换数据类型
        converted = self._convert_data_types(converted)
        
        # 移除多余的逗号和空格
        converted = re.sub(r',\s*\)', ')', converted)
        converted = re.sub(r'\s+', ' ', converted).strip()
        
        # 确保没有ENGINE关键字
        if 'ENGINE' in converted.upper():
            # 使用更精确的正则表达式移除ENGINE相关内容
            converted = re.sub(r'\s*ENGINE\s*=\s*[^\s,)]+', '', converted, flags=re.IGNORECASE)
            converted = re.sub(r'\s*ENGINE\s+[^\s,)]+', '', converted, flags=re.IGNORECASE)
            converted = re.sub(r',\s*$', '', converted)  # 移除末尾可能的逗号
            converted = converted.strip()
        
        # 最终检查：如果仍有ENGINE关键字，使用更激进的方法
        if 'ENGINE' in converted.upper():
            # 分割语句并重新组合，排除ENGINE部分
            parts = re.split(r'\s+ENGINE\s*[^)]*', converted, flags=re.IGNORECASE)
            converted = parts[0].strip()
            if converted.endswith(','):
                converted = converted[:-1].strip()
        
        # 最后的检查：确保ENGINE关键字完全被移除
        if 'ENGINE' in converted.upper():
            # 使用最激进的方法：找到右括号的位置，截取到右括号
            closing_paren_pos = converted.rfind(')')
            if closing_paren_pos != -1:
                # 检查右括号前是否有ENGINE关键字
                before_paren = converted[:closing_paren_pos]
                if 'ENGINE' in before_paren.upper():
                    # 找到最后一个非ENGINE的部分
                    engine_pos = before_paren.upper().find('ENGINE')
                    # 向前查找逗号或空格，确定ENGINE的开始位置
                    start_pos = engine_pos
                    while start_pos > 0 and before_paren[start_pos-1] not in [',', ' ']:
                        start_pos -= 1
                    # 移除ENGINE部分
                    converted = before_paren[:start_pos].strip() + converted[closing_paren_pos:]
        
        # 最终处理：确保右括号前没有多余的逗号
        if converted.endswith(',)'):
            converted = converted[:-2] + ')'
        
        return converted
    
    def _convert_insert(self, insert_sql: str) -> str:
        """转换INSERT语句"""
        # 处理MySQL特定的函数和语法
        converted = insert_sql
        
        # 转换sysdate()函数为datetime('now')
        converted = re.sub(r'\bsysdate\(\)', "datetime('now')", converted, flags=re.IGNORECASE)
        converted = re.sub(r'\bnow\(\)', "datetime('now')", converted, flags=re.IGNORECASE)
        
        # 处理TRUE/FALSE关键字
        converted = re.sub(r'\bTRUE\b', '1', converted, flags=re.IGNORECASE)
        converted = re.sub(r'\bFALSE\b', '0', converted, flags=re.IGNORECASE)
        
        return converted
    
    def _convert_data_types(self, sql: str) -> str:
        """转换数据类型到SQLite兼容类型"""
        # 转换数值类型
        sql = re.sub(r'\bbigint\(\d+\)', 'INTEGER', sql, flags=re.IGNORECASE)
        sql = re.sub(r'\bint\(\d+\)', 'INTEGER', sql, flags=re.IGNORECASE)
        sql = re.sub(r'\btinyint\(\d+\)', 'INTEGER', sql, flags=re.IGNORECASE)
        sql = re.sub(r'\bsmallint\(\d+\)', 'INTEGER', sql, flags=re.IGNORECASE)
        sql = re.sub(r'\bmediumint\(\d+\)', 'INTEGER', sql, flags=re.IGNORECASE)
        sql = re.sub(r'\bdecimal\(\d+,\d+\)', 'REAL', sql, flags=re.IGNORECASE)
        sql = re.sub(r'\bnumeric\(\d+,\d+\)', 'REAL', sql, flags=re.IGNORECASE)
        sql = re.sub(r'\bfloat\(\d+,\d+\)', 'REAL', sql, flags=re.IGNORECASE)
        sql = re.sub(r'\bdouble\(\d+,\d+\)', 'REAL', sql, flags=re.IGNORECASE)
        
        # 转换字符串类型
        sql = re.sub(r'\bvarchar\(\d+\)', 'TEXT', sql, flags=re.IGNORECASE)
        sql = re.sub(r'\bchar\(\d+\)', 'TEXT', sql, flags=re.IGNORECASE)
        sql = re.sub(r'\btext\b', 'TEXT', sql, flags=re.IGNORECASE)
        sql = re.sub(r'\blongtext\b', 'TEXT', sql, flags=re.IGNORECASE)
        sql = re.sub(r'\bmediumtext\b', 'TEXT', sql, flags=re.IGNORECASE)
        
        # 转换日期时间类型
        sql = re.sub(r'\bdatetime\b', 'TEXT', sql, flags=re.IGNORECASE)
        sql = re.sub(r'\btimestamp\b', 'TEXT', sql, flags=re.IGNORECASE)
        sql = re.sub(r'\bdate\b', 'TEXT', sql, flags=re.IGNORECASE)
        sql = re.sub(r'\btime\b', 'TEXT', sql, flags=re.IGNORECASE)
        
        # 转换布尔类型
        sql = re.sub(r'\bboolean\b', 'INTEGER', sql, flags=re.IGNORECASE)
        sql = re.sub(r'\btinyint\(1\)', 'INTEGER', sql, flags=re.IGNORECASE)
        
        # 转换二进制类型
        sql = re.sub(r'\bblob\b', 'BLOB', sql, flags=re.IGNORECASE)
        sql = re.sub(r'\blongblob\b', 'BLOB', sql, flags=re.IGNORECASE)
        sql = re.sub(r'\bmediumblob\b', 'BLOB', sql, flags=re.IGNORECASE)
        
        return sql
    
    def _advanced_sql_conversion(self, sql_statement: str) -> str:
        """
        使用SQLGlot进行高级SQL转换
        
        Args:
            sql_statement: 原始SQL语句
            
        Returns:
            str: 转换后的SQLite兼容SQL语句
        """
        try:
            import sqlglot
            
            # 转换为小写进行分析
            lower_statement = sql_statement.lower().strip()
            
            # 处理CREATE TABLE语句
            if lower_statement.startswith('create table'):
                return self._convert_create_table_with_sqlglot(sql_statement)
            
            # 处理INSERT语句
            elif lower_statement.startswith('insert into'):
                return self._convert_insert_with_sqlglot(sql_statement)
            
            # 处理DROP TABLE语句
            elif lower_statement.startswith('drop table'):
                return self._convert_drop_table_with_sqlglot(sql_statement)
            
            # 其他语句使用通用转换
            else:
                return sqlglot.transpile(sql_statement, read="mysql", write="sqlite")[0]
                
        except Exception as e:
            logger.error(f"SQLGlot高级转换失败: {str(e)}")
            raise
    
    def _convert_create_table_with_sqlglot(self, create_sql: str) -> str:
        """使用SQLGlot转换CREATE TABLE语句"""
        try:
            import sqlglot
            
            # 首先使用SQLGlot进行基本转换
            converted = sqlglot.transpile(create_sql, read="mysql", write="sqlite")[0]
            
            # 移除SQLite不支持的语法
            converted = re.sub(r'\s+ENGINE\s*=\s*\w+', '', converted, flags=re.IGNORECASE)
            converted = re.sub(r'\s+AUTO_INCREMENT\s*=\s*\d+', '', converted, flags=re.IGNORECASE)
            converted = re.sub(r'\s+CHARACTER SET\s*=\s*\w+', '', converted, flags=re.IGNORECASE)
            converted = re.sub(r'\s+COLLATE\s*=\s*\w+', '', converted, flags=re.IGNORECASE)
            # 移除COMMENT语法（包括 comment='...' 和 comment '...' 两种格式）
            converted = re.sub(r'\s+COMMENT\s*=\s*\'[^\']*\'', '', converted, flags=re.IGNORECASE)
            converted = re.sub(r'\s+COMMENT\s+\'[^\']*\'', '', converted, flags=re.IGNORECASE)
            
            # 移除KEY语法（MySQL中的索引定义）
            # 匹配模式：key 索引名 (字段名)
            converted = re.sub(r'\s+KEY\s+\w+\s*\([^)]+\)', '', converted, flags=re.IGNORECASE)
            # 匹配模式：key `索引名` (`字段名`)
            converted = re.sub(r'\s+KEY\s+`[^`]+`\s*\(`[^)]*`\)', '', converted, flags=re.IGNORECASE)
            # 匹配模式：key '索引名' ('字段名')
            converted = re.sub(r'\s+KEY\s+\'[^\']+\'\s*\(`[^)]*`\)', '', converted, flags=re.IGNORECASE)
            # 匹配模式：key "索引名" ("字段名")
            converted = re.sub(r'\s+KEY\s+\"[^\"]+\"\s*\(`[^)]*`\)', '', converted, flags=re.IGNORECASE)
            
            # 处理AUTO_INCREMENT关键字
            converted = re.sub(r'\bAUTO_INCREMENT\b', '', converted, flags=re.IGNORECASE)
            
            # 处理UNSIGNED关键字
            converted = re.sub(r'\bUNSIGNED\b', '', converted, flags=re.IGNORECASE)
            
            # 处理ZEROFILL关键字
            converted = re.sub(r'\bZEROFILL\b', '', converted, flags=re.IGNORECASE)
            
            # 移除多余的逗号和空格
            converted = re.sub(r',\s*\)', ')', converted)
            converted = re.sub(r'\s+', ' ', converted).strip()
            
            # 确保完全移除ENGINE关键字（包括可能的变体）
            converted = re.sub(r'\s*ENGINE\s*[^);]*', '', converted, flags=re.IGNORECASE)
            converted = re.sub(r'\)\s*ENGINE\s*[^);]', ')', converted, flags=re.IGNORECASE)
            
            # 再次清理多余的逗号和空格
            converted = re.sub(r',\s*\)', ')', converted)
            converted = re.sub(r'\s+', ' ', converted).strip()
            
            return converted
            
        except Exception as e:
            logger.error(f"CREATE TABLE转换失败: {str(e)}")
            raise
    
    def _convert_insert_with_sqlglot(self, insert_sql: str) -> str:
        """使用SQLGlot转换INSERT语句"""
        try:
            import sqlglot
            
            # 使用SQLGlot进行转换
            converted = sqlglot.transpile(insert_sql, read="mysql", write="sqlite")[0]
            
            # 处理MySQL特定的函数
            converted = re.sub(r'\bSYSDATE\(\)', "datetime('now')", converted, flags=re.IGNORECASE)
            converted = re.sub(r'\bNOW\(\)', "datetime('now')", converted, flags=re.IGNORECASE)
            converted = re.sub(r'\bCURDATE\(\)', "date('now')", converted, flags=re.IGNORECASE)
            converted = re.sub(r'\bCURTIME\(\)', "time('now')", converted, flags=re.IGNORECASE)
            
            # 处理TRUE/FALSE关键字
            converted = re.sub(r'\bTRUE\b', '1', converted, flags=re.IGNORECASE)
            converted = re.sub(r'\bFALSE\b', '0', converted, flags=re.IGNORECASE)
            
            return converted
            
        except Exception as e:
            logger.error(f"INSERT转换失败: {str(e)}")
            raise
    
    def _convert_drop_table_with_sqlglot(self, drop_sql: str) -> str:
        """使用SQLGlot转换DROP TABLE语句"""
        try:
            import sqlglot
            
            # 使用SQLGlot进行转换
            converted = sqlglot.transpile(drop_sql, read="mysql", write="sqlite")[0]
            
            # SQLite的DROP TABLE语法基本兼容，直接返回
            return converted
            
        except Exception as e:
            logger.error(f"DROP TABLE转换失败: {str(e)}")
            raise
    
    async def _batch_insert_data(self, conn: AsyncSession, insert_sql: str, batch_size: int):
        """
        批量插入数据优化
        
        Args:
            conn: 数据库连接
            insert_sql: INSERT SQL语句
            batch_size: 批量大小
        """
        try:
            # 解析INSERT语句
            table_name, columns, values_list = self._parse_insert_statement(insert_sql)
            
            if not table_name or not columns or not values_list:
                # 如果解析失败，回退到单条插入
                converted_sql = await self._convert_sql_to_sqlite(insert_sql)
                await conn.execute(text(converted_sql))
                return
            
            # 转换列名和数据类型
            converted_columns = []
            for col in columns:
                converted_columns.append(col.strip('`[]'))  # 移除引号
            
            # 批量插入数据
            total_values = len(values_list)
            for i in range(0, total_values, batch_size):
                batch_values = values_list[i:i + batch_size]
                
                # 构建批量插入SQL
                placeholders = ', '.join(['?' for _ in converted_columns])
                batch_placeholders = ', '.join([f'({placeholders})' for _ in batch_values])
                
                batch_sql = f"INSERT INTO {table_name} ({', '.join(converted_columns)}) VALUES {batch_placeholders}"
                
                # 执行批量插入
                if batch_values:
                    # 为每一行构建单独的INSERT语句
                    for row in batch_values:
                        converted_row = []
                        for value in row:
                            converted_value = self._convert_insert_value(value)
                            converted_row.append(converted_value)
                        
                        # 构建单行插入SQL
                        placeholders = ', '.join(['?' for _ in converted_columns])
                        single_row_sql = f"INSERT INTO {table_name} ({', '.join(converted_columns)}) VALUES ({placeholders})"
                        
                        # 确保converted_row是一个元组
                        if isinstance(converted_row, list):
                            converted_row = tuple(converted_row)
                        
                        # 执行单行插入
                        try:
                            # 直接构建完整的SQL语句，避免参数传递问题
                            if len(converted_columns) == 1:
                                # 单列情况
                                formatted_sql = single_row_sql.replace('?', repr(converted_row[0]))
                            else:
                                # 多列情况
                                formatted_values = []
                                for val in converted_row:
                                    if val is None:
                                        formatted_values.append('NULL')
                                    elif isinstance(val, str):
                                        formatted_values.append(repr(val))
                                    elif isinstance(val, (int, float)):
                                        formatted_values.append(str(val))
                                    else:
                                        formatted_values.append(repr(str(val)))
                                
                                formatted_sql = single_row_sql
                                for placeholder, formatted_val in zip(['?' for _ in converted_row], formatted_values):
                                    formatted_sql = formatted_sql.replace('?', formatted_val, 1)
                            
                            await conn.execute(text(formatted_sql))
                        except Exception as e:
                            logger.error(f"单行插入失败: {str(e)}, SQL: {formatted_sql if 'formatted_sql' in locals() else single_row_sql}")
                            raise
                
                logger.info(f"批量插入 {len(batch_values)} 条数据到表 {table_name}")
                
        except Exception as e:
            logger.error(f"批量插入数据失败: {str(e)}")
            # 回退到单条插入
            try:
                converted_sql = await self._convert_sql_to_sqlite(insert_sql)
                await conn.execute(text(converted_sql))
            except Exception as fallback_error:
                logger.error(f"回退插入也失败: {str(fallback_error)}")
                raise
    
    def _parse_insert_statement(self, insert_sql: str) -> tuple:
        """
        解析INSERT语句，提取表名、列名和值列表
        
        Args:
            insert_sql: INSERT SQL语句
            
        Returns:
            tuple: (table_name, columns, values_list)
        """
        try:
            # 转换为小写进行分析
            lower_sql = insert_sql.lower()
            
            # 提取表名
            table_match = re.search(r'insert\s+into\s+([^\s(]+)', lower_sql)
            if not table_match:
                return None, None, None
            
            table_name = table_match.group(1).strip('`[]')
            
            # 提取列名
            columns_match = re.search(r'insert\s+into\s+[^\s(]+\s*\(([^)]+)\)', insert_sql, re.IGNORECASE)
            columns = []
            if columns_match:
                columns_str = columns_match.group(1)
                columns = [col.strip() for col in columns_str.split(',')]
            
            # 提取值列表
            values_match = re.search(r'values\s*\((.*)\)', insert_sql, re.IGNORECASE | re.DOTALL)
            if not values_match:
                return None, None, None
            
            values_str = values_match.group(1)
            
            # 处理多个VALUES语句的情况
            if '),(' in values_str:
                # 多行插入的情况
                values_list = []
                # 使用正则表达式分割多行
                rows = re.findall(r'\(([^)]*(?:\([^)]*\)[^)]*)*)\)', values_str)
                
                for row in rows:
                    row_values = []
                    current_value = []
                    in_string = False
                    string_char = None
                    escape_next = False
                    
                    for char in row:
                        if escape_next:
                            current_value.append(char)
                            escape_next = False
                        elif char == '\\':
                            escape_next = True
                            current_value.append(char)
                        elif char in ('"', "'") and not in_string:
                            in_string = True
                            string_char = char
                            current_value.append(char)
                        elif char == string_char and in_string:
                            in_string = False
                            string_char = None
                            current_value.append(char)
                        elif char == ',' and not in_string:
                            row_values.append(''.join(current_value))
                            current_value = []
                        else:
                            current_value.append(char)
                    
                    if current_value:
                        row_values.append(''.join(current_value))
                    
                    values_list.append(row_values)
            else:
                # 单行插入的情况
                values_list = []
                current_value = []
                in_string = False
                string_char = None
                escape_next = False
                
                for char in values_str:
                    if escape_next:
                        current_value.append(char)
                        escape_next = False
                    elif char == '\\':
                        escape_next = True
                        current_value.append(char)
                    elif char in ('"', "'") and not in_string:
                        in_string = True
                        string_char = char
                        current_value.append(char)
                    elif char == string_char and in_string:
                        in_string = False
                        string_char = None
                        current_value.append(char)
                    elif char == ',' and not in_string:
                        values_list.append(''.join(current_value).strip())
                        current_value = []
                    else:
                        current_value.append(char)
                
                if current_value:
                    values_list.append(''.join(current_value).strip())
                
                # 将单行转换为多行格式
                values_list = [values_list]
            
            return table_name, columns, values_list
            
        except Exception as e:
            logger.error(f"解析INSERT语句失败: {str(e)}")
            return None, None, None
    
    def _convert_insert_value(self, value: str):
        """
        转换INSERT语句中的值
        
        Args:
            value: 原始值字符串
            
        Returns:
            转换后的值
        """
        if not isinstance(value, str):
            # 如果不是字符串，直接返回
            return value
            
        value = value.strip()
        
        # 处理NULL值
        if value.upper() == 'NULL':
            return None
        
        # 处理字符串值
        if (value.startswith('"') and value.endswith('"')) or (value.startswith("'") and value.endswith("'")):
            # 移除引号并处理转义字符
            str_value = value[1:-1]
            # 处理转义字符
            str_value = str_value.replace("\\'", "'")
            str_value = str_value.replace('\\"', '"')
            str_value = str_value.replace('\\\\', '\\')
            return str_value
        
        # 处理数值
        try:
            if '.' in value:
                return float(value)
            else:
                return int(value)
        except ValueError:
            pass
        
        # 处理布尔值
        if value.upper() == 'TRUE':
            return 1
        elif value.upper() == 'FALSE':
            return 0
        
        # 处理函数调用
        if value.upper() == 'SYSDATE()' or value.upper() == 'NOW()':
            return datetime.now().isoformat()
        
        # 其他情况返回字符串
        return value

    async def validate_migration(self, source_config: Dict[str, Any], target_config: Dict[str, Any]) -> Dict[str, Any]:
        """验证迁移结果"""
        try:
            source_engine = create_async_engine(self._build_connection_string(source_config))
            target_engine = create_async_engine(self._build_connection_string(target_config))
            
            async with source_engine.begin() as source_conn:
                async with target_engine.begin() as target_conn:
                    # 获取表列表
                    source_tables = await self._get_tables(source_conn)
                    target_tables = await self._get_tables(target_conn)
                    
                    validation_result = {
                        "source_tables": len(source_tables),
                        "target_tables": len(target_tables),
                        "table_validation": {},
                        "record_validation": {},
                        "errors": []
                    }
                    
                    # 验证表结构
                    for table_name in source_tables:
                        if table_name not in target_tables:
                            validation_result["errors"].append(f"目标数据库缺少表: {table_name}")
                            continue
                        
                        # 验证记录数
                        source_count = await self._get_table_record_count(source_conn, table_name)
                        target_count = await self._get_table_record_count(target_conn, table_name)
                        
                        validation_result["table_validation"][table_name] = {
                            "source_count": source_count,
                            "target_count": target_count,
                            "match": source_count == target_count
                        }
                        
                        if source_count != target_count:
                            validation_result["errors"].append(
                                f"表 {table_name} 记录数不匹配: 源={source_count}, 目标={target_count}"
                            )
                    
                    return validation_result
                    
        except Exception as e:
            logger.error(f"验证迁移结果失败: {str(e)}")
            return {"errors": [f"验证失败: {str(e)}"]}
        finally:
            if 'source_engine' in locals():
                await source_engine.dispose()
            if 'target_engine' in locals():
                await target_engine.dispose()


# 创建全局数据迁移管理器实例
data_migration_manager = DataMigrationManager()