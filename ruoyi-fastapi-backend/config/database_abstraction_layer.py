"""
数据库抽象层
提供统一的数据库配置管理、连接工厂和会话管理服务
支持多种数据库类型（MySQL、PostgreSQL、SQLite）
"""

import asyncio
import logging
from abc import ABC, abstractmethod
from contextlib import asynccontextmanager
from typing import Optional, AsyncGenerator, Dict, Any, Type
from sqlalchemy.ext.asyncio import create_async_engine, AsyncSession, AsyncEngine, async_sessionmaker
from sqlalchemy.ext.asyncio import AsyncAttrs
from sqlalchemy.orm import DeclarativeBase
from sqlalchemy.exc import SQLAlchemyError, DBAPIError, DisconnectionError
from urllib.parse import quote_plus
from config.env import DataBaseConfig
from config.database_file_manager import db_file_manager

# 设置日志
logger = logging.getLogger(__name__)


class DatabaseConfigManager:
    """
    数据库配置管理服务
    统一管理多数据库类型配置，提供配置验证和动态切换功能
    """
    
    def __init__(self):
        self._config_cache: Dict[str, Any] = {}
        self._config_listeners: list = []
    
    def get_database_config(self) -> DataBaseConfig:
        """
        获取数据库配置
        
        Returns:
            DataBaseConfig: 数据库配置对象
        """
        return DataBaseConfig
    
    def get_database_url(self) -> str:
        """
        动态获取数据库连接URL
        
        Returns:
            str: 数据库连接URL
        """
        config = self.get_database_config()
        
        if config.db_type == 'postgresql':
            return (
                f'postgresql+asyncpg://{config.db_username}:{quote_plus(config.db_password)}@'
                f'{config.db_host}:{config.db_port}/{config.db_database}'
            )
        elif config.db_type == 'sqlite':
            return f'sqlite+aiosqlite:///{config.effective_db_path}'
        else:  # 默认为 MySQL
            return (
                f'mysql+asyncmy://{config.db_username}:{quote_plus(config.db_password)}@'
                f'{config.db_host}:{config.db_port}/{config.db_database}'
            )
    
    def get_engine_config(self) -> Dict[str, Any]:
        """
        根据数据库类型获取引擎配置
        
        Returns:
            Dict[str, Any]: 引擎配置字典
        """
        config = self.get_database_config()
        
        base_config = {
            'echo': config.db_echo,
            'future': True,
        }
        
        if config.db_type == 'sqlite':
            # SQLite 特定配置
            sqlite_config = {
                'poolclass': None,  # SQLite 使用 NullPool
                'connect_args': config.sqlite_connection_args
            }
            return {**base_config, **sqlite_config}
        else:
            # MySQL/PostgreSQL 连接池配置
            pool_config = {
                'max_overflow': config.db_max_overflow,
                'pool_size': config.db_pool_size,
                'pool_recycle': config.db_pool_recycle,
                'pool_timeout': config.db_pool_timeout,
                'pool_pre_ping': True,  # 连接前检查连接是否有效
            }
            return {**base_config, **pool_config}
    
    def is_sqlite(self) -> bool:
        """
        检查是否为SQLite数据库
        
        Returns:
            bool: 是否为SQLite数据库
        """
        return self.get_database_config().db_type == 'sqlite'
    
    def add_config_listener(self, listener):
        """
        添加配置变更监听器
        
        Args:
            listener: 配置变更监听器函数
        """
        self._config_listeners.append(listener)
    
    def notify_config_change(self):
        """
        通知配置变更
        """
        for listener in self._config_listeners:
            try:
                listener()
            except Exception as e:
                logger.error(f"配置变更通知失败：{str(e)}")


class DatabaseConnectionFactory:
    """
    数据库连接工厂服务
    根据配置动态创建数据库连接，支持连接池管理和健康检查
    """
    
    def __init__(self, config_manager: DatabaseConfigManager):
        self._config_manager = config_manager
        self._engine: Optional[AsyncEngine] = None
        self._session_factory: Optional[async_sessionmaker] = None
        self._is_initialized = False
        self._connection_health_check_interval = 300  # 连接健康检查间隔（秒）
        self._max_reconnect_attempts = 3  # 最大重连尝试次数
        self._reconnect_delay = 1  # 重连延迟（秒）
    
    async def initialize(self):
        """
        初始化数据库连接工厂
        """
        if self._is_initialized:
            return
            
        try:
            # 如果是SQLite数据库，先初始化数据库文件
            if self._config_manager.is_sqlite():
                logger.info("检测到SQLite数据库，开始初始化数据库文件...")
                if not await db_file_manager.initialize_database_file():
                    raise RuntimeError("SQLite数据库文件初始化失败")
                logger.info("SQLite数据库文件初始化成功")
            
            # 创建异步引擎
            database_url = self._config_manager.get_database_url()
            engine_config = self._config_manager.get_engine_config()
            
            self._engine = create_async_engine(
                database_url,
                **engine_config
            )
            
            # 如果是SQLite，执行PRAGMA命令
            if self._config_manager.is_sqlite():
                await self._execute_sqlite_pragma_commands()
            
            # 创建会话工厂
            self._session_factory = async_sessionmaker(
                autocommit=False,
                autoflush=False,
                bind=self._engine,
                expire_on_commit=False
            )
            
            # 启动连接健康检查任务
            asyncio.create_task(self._connection_health_check())
            
            self._is_initialized = True
            logger.info(f"数据库连接工厂初始化成功，数据库类型：{self._config_manager.get_database_config().db_type}")
            
        except Exception as e:
            logger.error(f"数据库连接工厂初始化失败：{str(e)}")
            raise
    
    async def get_engine(self) -> AsyncEngine:
        """
        获取数据库引擎
        
        Returns:
            AsyncEngine: 数据库引擎
        """
        if not self._is_initialized:
            await self.initialize()
        return self._engine
    
    async def get_session_factory(self) -> async_sessionmaker:
        """
        获取会话工厂
        
        Returns:
            async_sessionmaker: 会话工厂
        """
        if not self._is_initialized:
            await self.initialize()
        return self._session_factory
    
    @asynccontextmanager
    async def create_session(self) -> AsyncGenerator[AsyncSession, None]:
        """
        创建数据库会话
        
        Yields:
            AsyncSession: 数据库会话
        """
        if not self._is_initialized:
            await self.initialize()
            
        session = None
        try:
            session = self._session_factory()
            yield session
            await session.commit()
        except Exception as e:
            if session:
                await session.rollback()
            logger.error(f"数据库会话操作失败：{str(e)}")
            raise
        finally:
            if session:
                await session.close()
    
    async def check_connection_health(self) -> bool:
        """
        检查数据库连接健康状态
        
        Returns:
            bool: 连接是否健康
        """
        if not self._is_initialized:
            return False
            
        try:
            from sqlalchemy import text
            async with self.create_session() as session:
                # 执行简单的健康检查查询
                await session.execute(text("SELECT 1"))
                return True
        except Exception as e:
            logger.warning(f"数据库连接健康检查失败：{str(e)}")
            return False
    
    async def _connection_health_check(self):
        """
        定期执行连接健康检查
        """
        while True:
            try:
                await asyncio.sleep(self._connection_health_check_interval)
                
                if not await self.check_connection_health():
                    logger.warning("数据库连接不健康，尝试重新连接...")
                    await self._reconnect()
                    
            except asyncio.CancelledError:
                logger.info("连接健康检查任务已取消")
                break
            except Exception as e:
                logger.error(f"连接健康检查任务执行失败：{str(e)}")
    
    async def _reconnect(self):
        """
        重新连接数据库
        """
        for attempt in range(self._max_reconnect_attempts):
            try:
                logger.info(f"尝试重新连接数据库，第 {attempt + 1} 次")
                
                # 关闭现有引擎
                if self._engine:
                    await self._engine.dispose()
                
                # 重新初始化
                self._is_initialized = False
                await self.initialize()
                
                # 验证连接
                if await self.check_connection_health():
                    logger.info("数据库重新连接成功")
                    return True
                    
            except Exception as e:
                logger.error(f"第 {attempt + 1} 次重连失败：{str(e)}")
                
            if attempt < self._max_reconnect_attempts - 1:
                await asyncio.sleep(self._reconnect_delay * (attempt + 1))
        
        logger.error("数据库重连失败，已达到最大重试次数")
        return False
    
    async def _execute_sqlite_pragma_commands(self):
        """
        执行SQLite PRAGMA命令
        """
        if not self._config_manager.is_sqlite():
            return
            
        try:
            from sqlalchemy import text
            pragma_commands = self._config_manager.get_database_config().sqlite_pragma_commands
            
            async with self._engine.connect() as conn:
                for pragma_command in pragma_commands:
                    await conn.execute(text(pragma_command))
                await conn.commit()
                
            logger.info("SQLite PRAGMA命令执行成功")
            
        except Exception as e:
            logger.error(f"执行SQLite PRAGMA命令失败：{str(e)}")
            raise
    
    async def close(self):
        """
        关闭数据库连接工厂
        """
        if self._engine:
            await self._engine.dispose()
            self._engine = None
            self._session_factory = None
            self._is_initialized = False
            logger.info("数据库连接工厂已关闭")


class DatabaseSessionManager:
    """
    数据库会话管理服务
    管理数据库会话生命周期，提供会话池和事务管理
    """
    
    def __init__(self, connection_factory: DatabaseConnectionFactory):
        self._connection_factory = connection_factory
        self._active_sessions: Dict[str, AsyncSession] = {}
        self._session_counter = 0
    
    @asynccontextmanager
    async def get_session(self) -> AsyncGenerator[AsyncSession, None]:
        """
        获取数据库会话
        
        Yields:
            AsyncSession: 数据库会话
        """
        session_id = f"session_{self._session_counter}"
        self._session_counter += 1
        
        session = None
        try:
            async with self._connection_factory.create_session() as session:
                self._active_sessions[session_id] = session
                yield session
        finally:
            if session_id in self._active_sessions:
                del self._active_sessions[session_id]
    
    async def get_active_sessions_count(self) -> int:
        """
        获取活跃会话数量
        
        Returns:
            int: 活跃会话数量
        """
        return len(self._active_sessions)
    
    async def close_all_sessions(self):
        """
        关闭所有活跃会话
        """
        for session_id, session in list(self._active_sessions.items()):
            try:
                await session.close()
            except Exception as e:
                logger.error(f"关闭会话 {session_id} 失败：{str(e)}")
            finally:
                if session_id in self._active_sessions:
                    del self._active_sessions[session_id]
        
        logger.info("所有数据库会话已关闭")
    
    @asynccontextmanager
    async def transaction(self) -> AsyncGenerator[AsyncSession, None]:
        """
        获取事务会话
        
        Yields:
            AsyncSession: 事务会话
        """
        async with self.get_session() as session:
            try:
                yield session
                await session.commit()
            except Exception as e:
                await session.rollback()
                logger.error(f"事务执行失败：{str(e)}")
                raise


class DatabaseAbstractionLayer:
    """
    数据库抽象层
    统一提供数据库配置管理、连接工厂和会话管理服务
    """
    
    def __init__(self):
        self._config_manager = DatabaseConfigManager()
        self._connection_factory = DatabaseConnectionFactory(self._config_manager)
        self._session_manager = DatabaseSessionManager(self._connection_factory)
        self._is_initialized = False
    
    async def initialize(self):
        """
        初始化数据库抽象层
        """
        if self._is_initialized:
            return
            
        try:
            await self._connection_factory.initialize()
            self._is_initialized = True
            logger.info("数据库抽象层初始化成功")
        except Exception as e:
            logger.error(f"数据库抽象层初始化失败：{str(e)}")
            raise
    
    @property
    def config_manager(self) -> DatabaseConfigManager:
        """
        获取配置管理器
        
        Returns:
            DatabaseConfigManager: 配置管理器
        """
        return self._config_manager
    
    @property
    def connection_factory(self) -> DatabaseConnectionFactory:
        """
        获取连接工厂
        
        Returns:
            DatabaseConnectionFactory: 连接工厂
        """
        return self._connection_factory
    
    @property
    def session_manager(self) -> DatabaseSessionManager:
        """
        获取会话管理器
        
        Returns:
            DatabaseSessionManager: 会话管理器
        """
        return self._session_manager
    
    @asynccontextmanager
    async def get_session(self) -> AsyncGenerator[AsyncSession, None]:
        """
        获取数据库会话
        
        Yields:
            AsyncSession: 数据库会话
        """
        if not self._is_initialized:
            await self.initialize()
        
        async with self._session_manager.get_session() as session:
            yield session
    
    @asynccontextmanager
    async def transaction(self) -> AsyncGenerator[AsyncSession, None]:
        """
        获取事务会话
        
        Yields:
            AsyncSession: 事务会话
        """
        if not self._is_initialized:
            await self.initialize()
        
        async with self._session_manager.transaction() as session:
            yield session
    
    async def get_engine(self) -> AsyncEngine:
        """
        获取数据库引擎
        
        Returns:
            AsyncEngine: 数据库引擎
        """
        if not self._is_initialized:
            await self.initialize()
        return await self._connection_factory.get_engine()
    
    async def close(self):
        """
        关闭数据库抽象层
        """
        await self._session_manager.close_all_sessions()
        await self._connection_factory.close()
        self._is_initialized = False
        logger.info("数据库抽象层已关闭")


# 创建全局数据库抽象层实例
db_abstraction_layer = DatabaseAbstractionLayer()

# 为了向后兼容，保留原有的全局变量和函数
async_engine = None
AsyncSessionLocal = None

# 初始化函数，用于在应用启动时调用
async def init_database():
    """
    初始化数据库连接
    """
    global async_engine, AsyncSessionLocal
    await db_abstraction_layer.initialize()
    async_engine = await db_abstraction_layer.get_engine()
    AsyncSessionLocal = await db_abstraction_layer.connection_factory.get_session_factory()

# 获取数据库会话的便捷函数
@asynccontextmanager
async def get_db_session() -> AsyncGenerator[AsyncSession, None]:
    """
    获取数据库会话的便捷函数
    """
    async with db_abstraction_layer.get_session() as session:
        yield session


class Base(AsyncAttrs, DeclarativeBase):
    """
    数据库基类
    """
    pass