"""
数据库抽象层测试脚本
测试数据库配置管理服务、连接工厂服务和会话管理服务
"""

import asyncio
import logging
import sys
import os

# 添加项目根目录到Python路径
sys.path.append(os.path.dirname(os.path.abspath(__file__)))

from config.database_abstraction_layer import db_abstraction_layer, DatabaseConfigManager, DatabaseConnectionFactory, DatabaseSessionManager
from config.env import DataBaseConfig
from sqlalchemy import text

# 设置日志
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


async def test_config_manager():
    """测试数据库配置管理服务"""
    logger.info("=== 测试数据库配置管理服务 ===")
    
    config_manager = DatabaseConfigManager()
    
    # 测试获取数据库配置
    config = config_manager.get_database_config()
    logger.info(f"数据库类型: {config.db_type}")
    logger.info(f"数据库主机: {config.db_host}")
    logger.info(f"数据库端口: {config.db_port}")
    logger.info(f"数据库用户名: {config.db_username}")
    logger.info(f"数据库密码: {config.db_password}")
    logger.info(f"数据库名称: {config.db_database}")
    
    # 测试获取数据库URL
    db_url = config_manager.get_database_url()
    logger.info(f"数据库连接URL: {db_url}")
    
    # 测试获取引擎配置
    engine_config = config_manager.get_engine_config()
    logger.info(f"引擎配置: {engine_config}")
    
    # 测试是否为SQLite
    is_sqlite = config_manager.is_sqlite()
    logger.info(f"是否为SQLite数据库: {is_sqlite}")
    
    logger.info("✅ 数据库配置管理服务测试通过\n")


async def test_connection_factory():
    """测试数据库连接工厂服务"""
    logger.info("=== 测试数据库连接工厂服务 ===")
    
    config_manager = DatabaseConfigManager()
    connection_factory = DatabaseConnectionFactory(config_manager)
    
    try:
        # 初始化连接工厂
        await connection_factory.initialize()
        logger.info("✅ 数据库连接工厂初始化成功")
        
        # 测试获取引擎
        engine = await connection_factory.get_engine()
        logger.info(f"✅ 数据库引擎获取成功: {engine}")
        
        # 测试获取会话工厂
        session_factory = await connection_factory.get_session_factory()
        logger.info(f"✅ 会话工厂获取成功: {session_factory}")
        
        # 测试创建会话
        async with connection_factory.create_session() as session:
            logger.info("✅ 数据库会话创建成功")
            
            # 测试简单查询
            result = await session.execute(text("SELECT 1 as test"))
            test_value = result.scalar()
            logger.info(f"✅ 数据库查询测试成功: {test_value}")
        
        # 测试连接健康检查
        is_healthy = await connection_factory.check_connection_health()
        logger.info(f"✅ 数据库连接健康检查: {is_healthy}")
        
    except Exception as e:
        logger.error(f"❌ 数据库连接工厂测试失败: {str(e)}")
        raise
    finally:
        # 关闭连接工厂
        await connection_factory.close()
        logger.info("✅ 数据库连接工厂已关闭")
    
    logger.info("✅ 数据库连接工厂服务测试通过\n")


async def test_session_manager():
    """测试数据库会话管理服务"""
    logger.info("=== 测试数据库会话管理服务 ===")
    
    config_manager = DatabaseConfigManager()
    connection_factory = DatabaseConnectionFactory(config_manager)
    session_manager = DatabaseSessionManager(connection_factory)
    
    try:
        # 初始化连接工厂
        await connection_factory.initialize()
        
        # 测试获取会话
        async with session_manager.get_session() as session:
            logger.info("✅ 数据库会话获取成功")
            
            # 测试查询
            result = await session.execute(text("SELECT 1 as test"))
            test_value = result.scalar()
            logger.info(f"✅ 数据库查询测试成功: {test_value}")
        
        # 测试活跃会话数量
        active_count = await session_manager.get_active_sessions_count()
        logger.info(f"✅ 活跃会话数量: {active_count}")
        
        # 测试事务会话
        async with session_manager.transaction() as session:
            logger.info("✅ 事务会话获取成功")
            
            # 测试查询
            result = await session.execute(text("SELECT 1 as test"))
            test_value = result.scalar()
            logger.info(f"✅ 事务查询测试成功: {test_value}")
        
        # 测试关闭所有会话
        await session_manager.close_all_sessions()
        logger.info("✅ 所有会话已关闭")
        
    except Exception as e:
        logger.error(f"❌ 数据库会话管理测试失败: {str(e)}")
        raise
    finally:
        # 关闭连接工厂
        await connection_factory.close()
    
    logger.info("✅ 数据库会话管理服务测试通过\n")


async def test_abstraction_layer():
    """测试数据库抽象层"""
    logger.info("=== 测试数据库抽象层 ===")
    
    try:
        # 初始化数据库抽象层
        await db_abstraction_layer.initialize()
        logger.info("✅ 数据库抽象层初始化成功")
        
        # 测试获取配置管理器
        config_manager = db_abstraction_layer.config_manager
        logger.info(f"✅ 配置管理器获取成功: {config_manager}")
        
        # 测试获取连接工厂
        connection_factory = db_abstraction_layer.connection_factory
        logger.info(f"✅ 连接工厂获取成功: {connection_factory}")
        
        # 测试获取会话管理器
        session_manager = db_abstraction_layer.session_manager
        logger.info(f"✅ 会话管理器获取成功: {session_manager}")
        
        # 测试获取会话
        async with db_abstraction_layer.get_session() as session:
            logger.info("✅ 数据库抽象层会话获取成功")
            
            # 测试查询
            result = await session.execute(text("SELECT 1 as test"))
            test_value = result.scalar()
            logger.info(f"✅ 数据库抽象层查询测试成功: {test_value}")
        
        # 测试事务会话
        async with db_abstraction_layer.transaction() as session:
            logger.info("✅ 数据库抽象层事务会话获取成功")
            
            # 测试查询
            result = await session.execute(text("SELECT 1 as test"))
            test_value = result.scalar()
            logger.info(f"✅ 数据库抽象层事务查询测试成功: {test_value}")
        
        # 测试获取引擎
        engine = await db_abstraction_layer.get_engine()
        logger.info(f"✅ 数据库抽象层引擎获取成功: {engine}")
        
    except Exception as e:
        logger.error(f"❌ 数据库抽象层测试失败: {str(e)}")
        raise
    finally:
        # 关闭数据库抽象层
        await db_abstraction_layer.close()
        logger.info("✅ 数据库抽象层已关闭")
    
    logger.info("✅ 数据库抽象层测试通过\n")


async def test_backward_compatibility():
    """测试向后兼容性"""
    logger.info("=== 测试向后兼容性 ===")
    
    try:
        # 测试导入旧的接口
        from config.database_abstraction_layer import async_engine, AsyncSessionLocal, Base, init_database, get_db_session
        
        logger.info("✅ 向后兼容接口导入成功")
        
        # 测试初始化数据库
        await init_database()
        logger.info("✅ 数据库初始化成功")
        
        # 测试获取引擎
        logger.info(f"✅ 数据库引擎获取成功: {async_engine}")
        
        # 测试获取会话工厂
        logger.info(f"✅ 会话工厂获取成功: {AsyncSessionLocal}")
        
        # 测试获取数据库会话
        async with get_db_session() as session:
            logger.info("✅ 向后兼容会话获取成功")
            
            # 测试查询
            result = await session.execute(text("SELECT 1 as test"))
            test_value = result.scalar()
            logger.info(f"✅ 向后兼容查询测试成功: {test_value}")
        
        # 测试Base类
        logger.info(f"✅ Base类获取成功: {Base}")
        
    except Exception as e:
        logger.error(f"❌ 向后兼容性测试失败: {str(e)}")
        raise
    
    logger.info("✅ 向后兼容性测试通过\n")


async def main():
    """主测试函数"""
    logger.info("开始数据库抽象层测试...")
    
    try:
        # 测试配置管理服务
        await test_config_manager()
        
        # 测试连接工厂服务
        await test_connection_factory()
        
        # 测试会话管理服务
        await test_session_manager()
        
        # 测试数据库抽象层
        await test_abstraction_layer()
        
        # 测试向后兼容性
        await test_backward_compatibility()
        
        logger.info("🎉 所有测试通过！数据库抽象层实现成功！")
        
    except Exception as e:
        logger.error(f"❌ 测试失败: {str(e)}")
        sys.exit(1)


if __name__ == "__main__":
    asyncio.run(main())