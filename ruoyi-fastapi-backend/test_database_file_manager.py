#!/usr/bin/env python3
"""
数据库文件管理器测试脚本
用于验证SQLite数据库文件生成功能
"""

import asyncio
import os
import tempfile
import shutil
import logging
from pathlib import Path

# 设置日志
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

# 导入数据库文件管理器
from config.database_file_manager import DatabaseFileManager
from config.env import DataBaseConfig


async def test_database_file_creation():
    """测试数据库文件创建功能"""
    logger.info("开始测试数据库文件创建功能...")
    
    # 创建临时目录用于测试
    with tempfile.TemporaryDirectory() as temp_dir:
        test_db_path = os.path.join(temp_dir, "test_database.db")
        
        # 临时修改数据库路径和类型配置
        original_db_path = DataBaseConfig.db_path
        original_db_type = DataBaseConfig.db_type
        DataBaseConfig.db_path = test_db_path
        DataBaseConfig.db_type = 'sqlite'
        
        try:
            # 创建数据库文件管理器实例
            db_file_manager = DatabaseFileManager()
            
            # 测试数据库文件初始化
            result = await db_file_manager.initialize_database_file()
            
            if result:
                logger.info("✓ 数据库文件初始化成功")
                
                # 验证文件是否存在
                if os.path.exists(test_db_path):
                    logger.info("✓ 数据库文件已创建")
                    
                    # 验证文件权限
                    if os.access(test_db_path, os.R_OK) and os.access(test_db_path, os.W_OK):
                        logger.info("✓ 数据库文件权限正确")
                    else:
                        logger.error("✗ 数据库文件权限不正确")
                        return False
                else:
                    logger.error("✗ 数据库文件未创建")
                    return False
            else:
                logger.error("✗ 数据库文件初始化失败")
                return False
                
        finally:
            # 恢复原始配置
            DataBaseConfig.db_path = original_db_path
            DataBaseConfig.db_type = original_db_type
    
    logger.info("数据库文件创建功能测试完成")
    return True


async def test_database_file_info():
    """测试数据库文件信息获取功能"""
    logger.info("开始测试数据库文件信息获取功能...")
    
    # 创建临时目录用于测试
    with tempfile.TemporaryDirectory() as temp_dir:
        test_db_path = os.path.join(temp_dir, "test_info_database.db")
        
        # 临时修改数据库路径和类型配置
        original_db_path = DataBaseConfig.db_path
        original_db_type = DataBaseConfig.db_type
        DataBaseConfig.db_path = test_db_path
        DataBaseConfig.db_type = 'sqlite'
        
        try:
            # 创建数据库文件管理器实例
            db_file_manager = DatabaseFileManager()
            
            # 先初始化数据库文件
            await db_file_manager.initialize_database_file()
            
            # 获取数据库文件信息
            file_info = db_file_manager.get_database_file_info()
            
            if file_info:
                logger.info("✓ 成功获取数据库文件信息")
                logger.info(f"  文件路径: {file_info['path']}")
                logger.info(f"  文件存在: {file_info['exists']}")
                logger.info(f"  文件大小: {file_info['size']} bytes")
                logger.info(f"  文件权限: {file_info['permissions']}")
                logger.info(f"  可读: {file_info['readable']}")
                logger.info(f"  可写: {file_info['writable']}")
                
                # 验证信息是否正确
                if (file_info['exists'] and
                    file_info['path'] == test_db_path and
                    file_info['readable'] and
                    file_info['writable']):
                    logger.info("✓ 数据库文件信息正确")
                else:
                    logger.error("✗ 数据库文件信息不正确")
                    return False
            else:
                logger.error("✗ 获取数据库文件信息失败")
                return False
                
        finally:
            # 恢复原始配置
            DataBaseConfig.db_path = original_db_path
            DataBaseConfig.db_type = original_db_type
    
    logger.info("数据库文件信息获取功能测试完成")
    return True


async def test_database_file_path_validation():
    """测试数据库文件路径验证功能"""
    logger.info("开始测试数据库文件路径验证功能...")
    
    # 创建数据库文件管理器实例
    db_file_manager = DatabaseFileManager()
    
    # 测试用例
    test_cases = [
        # (路径, 预期结果, 描述)
        ("valid_path.db", True, "有效路径"),
        ("", False, "空路径"),
        ("path/with/invalid*char.db", False, "包含非法字符的路径"),
        ("./relative_path.db", True, "相对路径"),
    ]
    
    for path, expected, description in test_cases:
        result = await db_file_manager.validate_database_file_path(path)
        
        if result == expected:
            logger.info(f"✓ {description}: {path} -> {result}")
        else:
            logger.error(f"✗ {description}: {path} -> {result} (预期: {expected})")
            return False
    
    logger.info("数据库文件路径验证功能测试完成")
    return True


async def test_non_sqlite_database():
    """测试非SQLite数据库的情况"""
    logger.info("开始测试非SQLite数据库的情况...")
    
    # 临时修改数据库类型配置
    original_db_type = DataBaseConfig.db_type
    DataBaseConfig.db_type = 'mysql'
    
    try:
        # 创建数据库文件管理器实例
        db_file_manager = DatabaseFileManager()
        
        # 测试初始化（应该跳过）
        result = await db_file_manager.initialize_database_file()
        if result:
            logger.info("✓ 非SQLite数据库正确跳过文件初始化")
        else:
            logger.error("✗ 非SQLite数据库初始化失败")
            return False
        
        # 测试获取文件信息（应该返回None）
        file_info = db_file_manager.get_database_file_info()
        if file_info is None:
            logger.info("✓ 非SQLite数据库正确返回None文件信息")
        else:
            logger.error("✗ 非SQLite数据库错误返回文件信息")
            return False
            
    finally:
        # 恢复原始配置
        DataBaseConfig.db_type = original_db_type
    
    logger.info("非SQLite数据库测试完成")
    return True


async def main():
    """主测试函数"""
    logger.info("开始数据库文件管理器功能测试...")
    
    tests = [
        test_database_file_creation,
        test_database_file_info,
        test_database_file_path_validation,
        test_non_sqlite_database,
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
    
    logger.info(f"测试完成: 通过 {passed} 个, 失败 {failed} 个")
    
    if failed == 0:
        logger.info("🎉 所有测试通过！")
        return True
    else:
        logger.error("❌ 部分测试失败")
        return False


if __name__ == "__main__":
    # 运行测试
    success = asyncio.run(main())
    exit(0 if success else 1)