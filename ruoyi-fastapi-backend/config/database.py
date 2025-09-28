import asyncio
import logging
from contextlib import asynccontextmanager
from typing import Optional, AsyncGenerator
from sqlalchemy.ext.asyncio import create_async_engine, AsyncSession
from sqlalchemy.ext.asyncio import async_sessionmaker
from sqlalchemy.ext.asyncio import AsyncAttrs
from sqlalchemy.orm import DeclarativeBase
from sqlalchemy.exc import SQLAlchemyError, DBAPIError, DisconnectionError
from urllib.parse import quote_plus
from config.env import DataBaseConfig
from config.database_file_manager import db_file_manager

# 设置日志
logger = logging.getLogger(__name__)

def get_database_url():
    """动态获取数据库连接URL"""
    if DataBaseConfig.db_type == 'postgresql':
        return (
            f'postgresql+asyncpg://{DataBaseConfig.db_username}:{quote_plus(DataBaseConfig.db_password)}@'
            f'{DataBaseConfig.db_host}:{DataBaseConfig.db_port}/{DataBaseConfig.db_database}'
        )
    elif DataBaseConfig.db_type == 'sqlite':
        return f'sqlite+aiosqlite:///{DataBaseConfig.effective_db_path}'
    else:  # 默认为 MySQL
        return (
            f'mysql+asyncmy://{DataBaseConfig.db_username}:{quote_plus(DataBaseConfig.db_password)}@'
            f'{DataBaseConfig.db_host}:{DataBaseConfig.db_port}/{DataBaseConfig.db_database}'
        )

class DatabaseConnectionManager:
    """
    数据库连接管理器
    负责管理数据库连接的生命周期、连接池配置、连接超时和重连机制
    """
    
    def __init__(self):
        self._engine = None
        self._session_factory = None
        self._connection_health_check_interval = 300  # 连接健康检查间隔（秒）
        self._max_reconnect_attempts = 3  # 最大重连尝试次数
        self._reconnect_delay = 1  # 重连延迟（秒）
        self._is_initialized = False
        
    async def initialize(self):
        """初始化数据库连接管理器"""
        if self._is_initialized:
            return
            
        try:
            print(f"DEBUG: 开始初始化数据库连接管理器，数据库类型：{DataBaseConfig.db_type}")
            
            # 如果是SQLite数据库，先初始化数据库文件
            if DataBaseConfig.db_type == 'sqlite':
                logger.info("检测到SQLite数据库，开始初始化数据库文件...")
                if not await db_file_manager.initialize_database_file():
                    raise RuntimeError("SQLite数据库文件初始化失败")
                logger.info("SQLite数据库文件初始化成功")
            
            # 根据数据库类型创建引擎配置
            engine_kwargs = self._get_engine_config()
            print(f"DEBUG: engine_kwargs = {engine_kwargs}")
            
            # 创建异步引擎
            database_url = get_database_url()
            print(f"DEBUG: database_url = {database_url}")
            self._engine = create_async_engine(
                database_url,
                **engine_kwargs
            )
            print(f"DEBUG: engine创建完成，self._engine = {self._engine}")
            
            # 创建会话工厂
            self._session_factory = async_sessionmaker(
                autocommit=False,
                autoflush=False,
                bind=self._engine,
                expire_on_commit=False
            )
            print(f"DEBUG: session_factory创建完成，self._session_factory = {self._session_factory}")
            
            # 启动连接健康检查任务
            asyncio.create_task(self._connection_health_check())
            
            self._is_initialized = True
            logger.info(f"数据库连接管理器初始化成功，数据库类型：{DataBaseConfig.db_type}")
            
        except Exception as e:
            logger.error(f"数据库连接管理器初始化失败：{str(e)}")
            raise
    
    def _get_engine_config(self):
        """根据数据库类型获取引擎配置"""
        base_config = {
            'echo': DataBaseConfig.db_echo,
            'future': True,
        }
        
        if DataBaseConfig.db_type == 'sqlite':
            # SQLite 特定配置
            sqlite_config = {
                'poolclass': None,  # SQLite 使用 NullPool
                'connect_args': DataBaseConfig.sqlite_connection_args
            }
            return {**base_config, **sqlite_config}
        else:
            # MySQL/PostgreSQL 连接池配置
            pool_config = {
                'max_overflow': DataBaseConfig.db_max_overflow,
                'pool_size': DataBaseConfig.db_pool_size,
                'pool_recycle': DataBaseConfig.db_pool_recycle,
                'pool_timeout': DataBaseConfig.db_pool_timeout,
                'pool_pre_ping': True,  # 连接前检查连接是否有效
            }
            return {**base_config, **pool_config}
    
    @asynccontextmanager
    async def get_session(self) -> AsyncGenerator[AsyncSession, None]:
        """
        获取数据库会话的上下文管理器
        自动处理会话的生命周期，包括提交、回滚和关闭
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
    
    async def get_engine(self):
        """获取数据库引擎"""
        if not self._is_initialized:
            await self.initialize()
        return self._engine
    
    async def check_connection_health(self) -> bool:
        """检查数据库连接健康状态"""
        if not self._is_initialized:
            return False
            
        try:
            from sqlalchemy import text
            async with self.get_session() as session:
                # 执行简单的健康检查查询
                await session.execute(text("SELECT 1"))
                return True
        except Exception as e:
            logger.warning(f"数据库连接健康检查失败：{str(e)}")
            return False
    
    async def _connection_health_check(self):
        """定期执行连接健康检查"""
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
        """重新连接数据库"""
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
    
    async def close(self):
        """关闭数据库连接管理器"""
        if self._engine:
            await self._engine.dispose()
            self._engine = None
            self._session_factory = None
            self._is_initialized = False
            logger.info("数据库连接管理器已关闭")


# 创建全局数据库连接管理器实例
db_manager = DatabaseConnectionManager()

# 为了向后兼容，保留原有的全局变量
async_engine = None
AsyncSessionLocal = None

# 初始化函数，用于在应用启动时调用
async def init_database():
    """初始化数据库连接"""
    global async_engine, AsyncSessionLocal
    print(f"DEBUG: db_manager._is_initialized = {db_manager._is_initialized}")
    print(f"DEBUG: db_manager._engine = {db_manager._engine}")
    await db_manager.initialize()
    async_engine = db_manager._engine
    AsyncSessionLocal = db_manager._session_factory
    # 添加调试信息
    print(f"DEBUG: async_engine = {async_engine}")
    print(f"DEBUG: AsyncSessionLocal = {AsyncSessionLocal}")

# 获取数据库会话的便捷函数
@asynccontextmanager
async def get_db_session() -> AsyncGenerator[AsyncSession, None]:
    """获取数据库会话的便捷函数"""
    async with db_manager.get_session() as session:
        yield session


class Base(AsyncAttrs, DeclarativeBase):
    pass
