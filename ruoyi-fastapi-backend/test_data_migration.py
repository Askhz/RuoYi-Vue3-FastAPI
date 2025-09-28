#!/usr/bin/env python3
"""
数据迁移功能测试
"""

import asyncio
import tempfile
import os
import sys
from pathlib import Path
import logging

# 添加项目根目录到Python路径
sys.path.insert(0, str(Path(__file__).parent))

from config.data_migration import data_migration_manager
from sqlalchemy.ext.asyncio import create_async_engine, AsyncSession
from sqlalchemy import text

# 设置日志
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


async def create_test_mysql_data():
    """创建测试用的MySQL数据"""
    # 这里使用SQLite作为模拟MySQL的测试数据库
    test_db_path = tempfile.mktemp(suffix='.db')
    
    # 创建测试数据库引擎
    engine = create_async_engine(f"sqlite+aiosqlite:///{test_db_path}")
    
    async with engine.begin() as conn:
        # 创建测试表
        await conn.execute(text("""
            CREATE TABLE test_users (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                username VARCHAR(50) NOT NULL,
                email VARCHAR(100),
                age INTEGER,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                is_active BOOLEAN DEFAULT TRUE
            )
        """))
        
        await conn.execute(text("""
            CREATE TABLE test_products (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                name VARCHAR(100) NOT NULL,
                price DECIMAL(10,2),
                description TEXT,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """))
        
        # 插入测试数据
        await conn.execute(text("""
            INSERT INTO test_users (username, email, age, is_active) VALUES
            ('user1', 'user1@example.com', 25, TRUE),
            ('user2', 'user2@example.com', 30, FALSE),
            ('user3', 'user3@example.com', 35, TRUE)
        """))
        
        await conn.execute(text("""
            INSERT INTO test_products (name, price, description) VALUES
            ('Product 1', 10.99, 'Description for product 1'),
            ('Product 2', 20.99, 'Description for product 2'),
            ('Product 3', 30.99, 'Description for product 3')
        """))
    
    await engine.dispose()
    return test_db_path


async def test_data_migration():
    """测试数据迁移功能"""
    logger.info("开始测试数据迁移功能...")
    
    try:
        # 创建测试源数据库
        source_db_path = await create_test_mysql_data()
        target_db_path = tempfile.mktemp(suffix='.db')
        
        # 创建源数据库和目标数据库配置
        source_config = {
            'db_type': 'sqlite',
            'db_path': source_db_path
        }
        
        target_config = {
            'db_type': 'sqlite',
            'db_path': target_db_path
        }
        
        logger.info(f"源数据库: {source_db_path}")
        logger.info(f"目标数据库: {target_db_path}")
        
        # 执行数据迁移
        migration_success = False
        async for progress in data_migration_manager.migrate_data(
            source_config=source_config,
            target_config=target_config,
            tables=None,  # 迁移所有表
            batch_size=100
        ):
            logger.info(f"迁移进度: {progress}")
            
            if progress['status'] == 'completed':
                migration_success = True
                break
            elif progress['status'] == 'failed':
                logger.error(f"迁移失败: {progress['errors']}")
                break
        
        if not migration_success:
            logger.error("数据迁移失败")
            return False
        
        # 验证迁移结果
        logger.info("验证迁移结果...")
        validation_result = await data_migration_manager.validate_migration(
            source_config=source_config,
            target_config=target_config
        )
        
        logger.info(f"验证结果: {validation_result}")
        
        # 检查验证结果
        if validation_result.get('errors'):
            logger.error(f"验证发现错误: {validation_result['errors']}")
            return False
        
        # 检查表数量
        if validation_result['source_tables'] != validation_result['target_tables']:
            logger.error(f"表数量不匹配: 源={validation_result['source_tables']}, 目标={validation_result['target_tables']}")
            return False
        
        # 检查每个表的记录数
        for table_name, table_validation in validation_result['table_validation'].items():
            if not table_validation['match']:
                logger.error(f"表 {table_name} 记录数不匹配: 源={table_validation['source_count']}, 目标={table_validation['target_count']}")
                return False
        
        logger.info("数据迁移测试通过!")
        return True
        
    except Exception as e:
        logger.error(f"测试过程中发生错误: {str(e)}")
        return False
    finally:
        # 清理测试文件
        try:
            if 'source_db_path' in locals():
                os.unlink(source_db_path)
            if 'target_db_path' in locals():
                os.unlink(target_db_path)
        except Exception as e:
            logger.warning(f"清理测试文件失败: {str(e)}")


async def test_migration_progress():
    """测试迁移进度跟踪功能"""
    logger.info("开始测试迁移进度跟踪功能...")
    
    try:
        # 创建测试源数据库
        source_db_path = await create_test_mysql_data()
        target_db_path = tempfile.mktemp(suffix='.db')
        
        # 创建源数据库和目标数据库配置
        source_config = {
            'db_type': 'sqlite',
            'db_path': source_db_path
        }
        
        target_config = {
            'db_type': 'sqlite',
            'db_path': target_db_path
        }
        
        # 测试进度跟踪
        progress_updates = []
        async for progress in data_migration_manager.migrate_data(
            source_config=source_config,
            target_config=target_config,
            tables=None,
            batch_size=1  # 小批量以产生更多进度更新
        ):
            progress_updates.append(progress)
            
            # 检查进度数据结构
            required_fields = ['status', 'total_tables', 'migrated_tables', 'table_progress', 
                             'total_records', 'migrated_records', 'record_progress', 'errors']
            for field in required_fields:
                if field not in progress:
                    logger.error(f"进度数据缺少字段: {field}")
                    return False
            
            if progress['status'] in ['completed', 'failed']:
                break
        
        # 检查是否有进度更新
        if len(progress_updates) < 2:
            logger.error("进度更新数量不足")
            return False
        
        # 检查最终状态
        final_progress = progress_updates[-1]
        if final_progress['status'] != 'completed':
            logger.error(f"迁移未成功完成，状态: {final_progress['status']}")
            return False
        
        logger.info("迁移进度跟踪测试通过!")
        return True
        
    except Exception as e:
        logger.error(f"测试过程中发生错误: {str(e)}")
        return False
    finally:
        # 清理测试文件
        try:
            if 'source_db_path' in locals():
                os.unlink(source_db_path)
            if 'target_db_path' in locals():
                os.unlink(target_db_path)
        except Exception as e:
            logger.warning(f"清理测试文件失败: {str(e)}")


async def main():
    """主测试函数"""
    logger.info("开始数据迁移功能测试...")
    
    # 运行测试
    test_results = []
    
    # 测试基本数据迁移功能
    test_results.append(await test_data_migration())
    
    # 测试迁移进度跟踪功能
    test_results.append(await test_migration_progress())
    
    # 输出测试结果
    passed_tests = sum(test_results)
    total_tests = len(test_results)
    
    logger.info(f"测试完成: {passed_tests}/{total_tests} 个测试通过")
    
    if passed_tests == total_tests:
        logger.info("所有测试通过!")
        return True
    else:
        logger.error("部分测试失败!")
        return False


if __name__ == '__main__':
    success = asyncio.run(main())
    sys.exit(0 if success else 1)