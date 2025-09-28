#!/usr/bin/env python3
"""
SQLite 数据库集成测试脚本
用于验证SQLite数据库文件生成与数据库连接管理的集成功能
"""

import asyncio
import os
import tempfile
import logging
import sys
from pathlib import Path

# 设置日志
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

# 添加当前目录到Python路径
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

# 导入相关模块
from config.env import DataBaseConfig
from config.database import db_manager, init_database
from config.database_file_manager import db_file_manager
from sqlalchemy import text


async def test_sqlite_database_integration():
    """测试SQLite数据库集成功能"""
    logger.info("开始测试SQLite数据库集成功能...")
    
    # 创建临时目录用于测试
    with tempfile.TemporaryDirectory() as temp_dir:
        test_db_path = os.path.join(temp_dir, "test_integration.db")
        
        # 保存原始配置
        original_db_type = DataBaseConfig.db_type
        original_db_path = DataBaseConfig.db_path
        
        try:
            # 设置SQLite配置
            DataBaseConfig.db_type = 'sqlite'
            DataBaseConfig.db_path = test_db_path
            
            logger.info(f"设置SQLite数据库路径: {test_db_path}")
            
            # 测试1: 数据库文件管理器初始化
            logger.info("测试1: 数据库文件管理器初始化...")
            file_init_result = await db_file_manager.initialize_database_file()
            if file_init_result:
                logger.info("✓ 数据库文件管理器初始化成功")
                
                # 验证文件是否创建
                if os.path.exists(test_db_path):
                    logger.info("✓ 数据库文件已创建")
                else:
                    logger.error("✗ 数据库文件未创建")
                    return False
            else:
                logger.error("✗ 数据库文件管理器初始化失败")
                return False
            
            # 测试2: 数据库连接管理器初始化
            logger.info("测试2: 数据库连接管理器初始化...")
            try:
                await init_database()
                logger.info("✓ 数据库连接管理器初始化成功")
            except Exception as e:
                logger.error(f"✗ 数据库连接管理器初始化失败: {str(e)}")
                return False
            
            # 测试3: 数据库连接健康检查
            logger.info("测试3: 数据库连接健康检查...")
            try:
                health_result = await db_manager.check_connection_health()
                if health_result:
                    logger.info("✓ 数据库连接健康检查通过")
                else:
                    logger.error("✗ 数据库连接健康检查失败")
                    return False
            except Exception as e:
                logger.error(f"✗ 数据库连接健康检查异常: {str(e)}")
                return False
            
            # 测试4: 数据库会话操作
            logger.info("测试4: 数据库会话操作...")
            try:
                async with db_manager.get_session() as session:
                    # 执行简单的查询测试
                    result = await session.execute(text("SELECT 1 as test_column"))
                    test_value = result.fetchone()[0]
                    if test_value == 1:
                        logger.info("✓ 数据库会话操作成功")
                    else:
                        logger.error(f"✗ 数据库查询结果异常: {test_value}")
                        return False
            except Exception as e:
                logger.error(f"✗ 数据库会话操作失败: {str(e)}")
                return False
            
            # 测试5: 创建测试表
            logger.info("测试5: 创建测试表...")
            try:
                async with db_manager.get_session() as session:
                    await session.execute(text("""
                        CREATE TABLE IF NOT EXISTS test_table (
                            id INTEGER PRIMARY KEY AUTOINCREMENT,
                            name TEXT NOT NULL,
                            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                        )
                    """))
                    await session.commit()
                    logger.info("✓ 测试表创建成功")
            except Exception as e:
                logger.error(f"✗ 测试表创建失败: {str(e)}")
                return False
            
            # 测试6: 插入和查询数据
            logger.info("测试6: 插入和查询数据...")
            try:
                async with db_manager.get_session() as session:
                    # 插入测试数据
                    await session.execute(
                        text("INSERT INTO test_table (name) VALUES (:name)"),
                        {"name": "test_name"}
                    )
                    await session.commit()
                    
                    # 查询测试数据
                    result = await session.execute(text("SELECT name FROM test_table WHERE name = :name"), {"name": "test_name"})
                    row = result.fetchone()
                    if row and row[0] == "test_name":
                        logger.info("✓ 数据插入和查询成功")
                    else:
                        logger.error("✗ 数据插入和查询失败")
                        return False
            except Exception as e:
                logger.error(f"✗ 数据插入和查询失败: {str(e)}")
                return False
            
            # 测试7: 获取数据库文件信息
            logger.info("测试7: 获取数据库文件信息...")
            file_info = db_file_manager.get_database_file_info()
            if file_info:
                logger.info("✓ 数据库文件信息获取成功")
                logger.info(f"  文件路径: {file_info['path']}")
                logger.info(f"  文件大小: {file_info['size']} bytes")
                logger.info(f"  文件权限: {file_info['permissions']}")
                
                # 验证文件大小应该大于0（因为已经创建了表和数据）
                if file_info['size'] > 0:
                    logger.info("✓ 数据库文件大小正确（包含数据）")
                else:
                    logger.warning("⚠ 数据库文件大小为0（可能为空数据库）")
            else:
                logger.error("✗ 数据库文件信息获取失败")
                return False
            
            logger.info("SQLite数据库集成功能测试完成")
            return True
            
        except Exception as e:
            logger.error(f"SQLite数据库集成测试出现异常: {str(e)}")
            import traceback
            traceback.print_exc()
            return False
            
        finally:
            # 恢复原始配置
            DataBaseConfig.db_type = original_db_type
            DataBaseConfig.db_path = original_db_path
            
            # 关闭数据库连接
            try:
                await db_manager.close()
            except Exception as e:
                logger.warning(f"关闭数据库连接时出现警告: {str(e)}")


async def test_mysql_database_compatibility():
    """测试MySQL数据库兼容性（确保不影响现有功能）"""
    logger.info("开始测试MySQL数据库兼容性...")
    
    # 保存原始配置
    original_db_type = DataBaseConfig.db_type
    
    try:
        # 设置MySQL配置
        DataBaseConfig.db_type = 'mysql'
        
        logger.info("测试MySQL数据库配置...")
        
        # 测试数据库文件管理器（应该跳过）
        file_init_result = await db_file_manager.initialize_database_file()
        if file_init_result:
            logger.info("✓ MySQL数据库正确跳过文件初始化")
        else:
            logger.error("✗ MySQL数据库文件初始化失败")
            return False
        
        # 测试获取文件信息（应该返回None）
        file_info = db_file_manager.get_database_file_info()
        if file_info is None:
            logger.info("✓ MySQL数据库正确返回None文件信息")
        else:
            logger.error("✗ MySQL数据库错误返回文件信息")
            return False
        
        logger.info("MySQL数据库兼容性测试完成")
        return True
        
    except Exception as e:
        logger.error(f"MySQL数据库兼容性测试出现异常: {str(e)}")
        return False
        
    finally:
        # 恢复原始配置
        DataBaseConfig.db_type = original_db_type


async def main():
    """主测试函数"""
    logger.info("开始SQLite数据库集成测试...")
    
    tests = [
        test_sqlite_database_integration,
        test_mysql_database_compatibility,
    ]
    
    passed = 0
    failed = 0
    
    for test in tests:
        try:
            result = await test()
            if result:
                passed += 1
            else:
                failed += 1
        except Exception as e:
            logger.error(f"测试 {test.__name__} 出现异常: {str(e)}")
            failed += 1
    
    logger.info(f"集成测试完成: 通过 {passed} 个, 失败 {failed} 个")
    
    if failed == 0:
        logger.info("🎉 所有集成测试通过！")
        return True
    else:
        logger.error("❌ 部分集成测试失败")
        return False


if __name__ == "__main__":
    # 运行测试
    success = asyncio.run(main())
    exit(0 if success else 1)