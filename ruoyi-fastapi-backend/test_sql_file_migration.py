#!/usr/bin/env python3
"""
SQL文件解析和数据迁移功能测试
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

# 设置日志
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


async def create_test_sql_file():
    """创建测试用的SQL文件"""
    test_sql_content = """
-- 测试SQL文件
DROP TABLE IF EXISTS test_users;
CREATE TABLE test_users (
    id INT PRIMARY KEY AUTO_INCREMENT,
    username VARCHAR(50) NOT NULL,
    email VARCHAR(100),
    age INT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    is_active BOOLEAN DEFAULT TRUE
);

DROP TABLE IF EXISTS test_products;
CREATE TABLE test_products (
    id INT PRIMARY KEY AUTO_INCREMENT,
    name VARCHAR(100) NOT NULL,
    price DECIMAL(10,2),
    description TEXT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- 插入测试数据
INSERT INTO test_users (username, email, age, is_active) VALUES
('user1', 'user1@example.com', 25, TRUE),
('user2', 'user2@example.com', 30, FALSE),
('user3', 'user3@example.com', 35, TRUE);

INSERT INTO test_products (name, price, description) VALUES
('Product 1', 10.99, 'Description for product 1'),
('Product 2', 20.99, 'Description for product 2'),
('Product 3', 30.99, 'Description for product 3');
"""
    
    # 创建临时SQL文件
    sql_file = tempfile.NamedTemporaryFile(mode='w', suffix='.sql', delete=False, encoding='utf-8')
    sql_file.write(test_sql_content)
    sql_file.close()
    
    return sql_file.name


async def test_sql_file_parsing():
    """测试SQL文件解析功能"""
    logger.info("开始测试SQL文件解析功能...")
    
    try:
        # 创建测试SQL文件
        sql_file_path = await create_test_sql_file()
        
        # 解析SQL文件
        sql_statements = await data_migration_manager._parse_sql_file(sql_file_path)
        
        logger.info(f"解析到 {len(sql_statements)} 个SQL语句")
        
        # 验证解析结果
        expected_statements = [
            ('DROP_TABLE', 'test_users'),
            ('CREATE_TABLE', 'test_users'),
            ('DROP_TABLE', 'test_products'),
            ('CREATE_TABLE', 'test_products'),
            ('INSERT_DATA', 'test_users'),
            ('INSERT_DATA', 'test_products')
        ]
        
        if len(sql_statements) != len(expected_statements):
            logger.error(f"SQL语句数量不匹配: 期望 {len(expected_statements)}, 实际 {len(sql_statements)}")
            return False
        
        for i, (expected_type, expected_table) in enumerate(expected_statements):
            actual_type, actual_table, actual_sql = sql_statements[i]
            
            if actual_type != expected_type:
                logger.error(f"语句类型不匹配: 期望 {expected_type}, 实际 {actual_type}")
                return False
            
            if actual_table != expected_table:
                logger.error(f"表名不匹配: 期望 {expected_table}, 实际 {actual_table}")
                return False
            
            logger.info(f"语句 {i+1}: {actual_type} - {actual_table}")
        
        logger.info("SQL文件解析测试通过!")
        return True
        
    except Exception as e:
        logger.error(f"SQL文件解析测试失败: {str(e)}")
        return False
    finally:
        # 清理测试文件
        try:
            if 'sql_file_path' in locals():
                os.unlink(sql_file_path)
        except Exception as e:
            logger.warning(f"清理测试文件失败: {str(e)}")


async def test_sql_conversion():
    """测试SQL转换功能"""
    logger.info("开始测试SQL转换功能...")
    
    try:
        # 测试CREATE TABLE语句转换
        create_sql = """
        CREATE TABLE test_table (
            id INT PRIMARY KEY AUTO_INCREMENT,
            name VARCHAR(50) NOT NULL,
            price DECIMAL(10,2),
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            is_active BOOLEAN DEFAULT TRUE
        ) ENGINE=InnoDB COMMENT='测试表'
        """
        
        converted_create = await data_migration_manager._convert_sql_to_sqlite(create_sql)
        logger.info(f"转换后的CREATE TABLE语句:\n{converted_create}")
        
        # 验证转换结果
        if 'ENGINE=' in converted_create:
            logger.error("CREATE TABLE转换失败: 仍包含ENGINE关键字")
            return False
        
        if 'AUTO_INCREMENT' in converted_create:
            logger.error("CREATE TABLE转换失败: 仍包含AUTO_INCREMENT关键字")
            return False
        
        # 测试INSERT语句转换
        insert_sql = "INSERT INTO test_table (name, price, created_at, is_active) VALUES ('test', 10.99, SYSDATE(), TRUE)"
        
        converted_insert = await data_migration_manager._convert_sql_to_sqlite(insert_sql)
        logger.info(f"转换后的INSERT语句:\n{converted_insert}")
        
        # 验证转换结果
        if 'SYSDATE()' in converted_insert:
            logger.error("INSERT转换失败: 仍包含SYSDATE()函数")
            return False
        
        if 'TRUE' in converted_insert:
            logger.error("INSERT转换失败: 仍包含TRUE关键字")
            return False
        
        logger.info("SQL转换测试通过!")
        return True
        
    except Exception as e:
        logger.error(f"SQL转换测试失败: {str(e)}")
        return False


async def test_sql_file_migration():
    """测试从SQL文件迁移数据功能"""
    logger.info("开始测试从SQL文件迁移数据功能...")
    
    try:
        # 创建测试SQL文件
        sql_file_path = await create_test_sql_file()
        target_db_path = tempfile.mktemp(suffix='.db')
        
        # 创建目标数据库配置
        target_config = {
            'db_type': 'sqlite',
            'db_path': target_db_path
        }
        
        logger.info(f"SQL文件: {sql_file_path}")
        logger.info(f"目标数据库: {target_db_path}")
        
        # 执行数据迁移
        migration_success = False
        async for progress in data_migration_manager.migrate_from_sql_file(
            sql_file_path=sql_file_path,
            target_config=target_config,
            tables=None,  # 迁移所有表
            batch_size=2  # 小批量以测试批量插入
        ):
            logger.info(f"迁移进度: {progress}")
            
            if progress['status'] == 'completed':
                migration_success = True
                break
            elif progress['status'] == 'failed':
                logger.error(f"迁移失败: {progress['errors']}")
                break
        
        if not migration_success:
            logger.error("从SQL文件迁移数据失败")
            return False
        
        # 验证迁移结果
        logger.info("验证迁移结果...")
        
        # 检查数据库文件是否存在
        if not os.path.exists(target_db_path):
            logger.error("目标数据库文件不存在")
            return False
        
        # 这里可以添加更多的验证逻辑，比如检查表和数据是否正确迁移
        logger.info("从SQL文件迁移数据测试通过!")
        return True
        
    except Exception as e:
        logger.error(f"从SQL文件迁移数据测试失败: {str(e)}")
        return False
    finally:
        # 清理测试文件
        try:
            if 'sql_file_path' in locals():
                os.unlink(sql_file_path)
            if 'target_db_path' in locals():
                os.unlink(target_db_path)
        except Exception as e:
            logger.warning(f"清理测试文件失败: {str(e)}")


async def test_batch_insert():
    """测试批量插入功能"""
    logger.info("开始测试批量插入功能...")
    
    try:
        # 创建包含大量INSERT语句的SQL文件
        test_sql_content = """
        DROP TABLE IF EXISTS test_batch;
        CREATE TABLE test_batch (
            id INT PRIMARY KEY AUTO_INCREMENT,
            name VARCHAR(50) NOT NULL,
            value INT
        );
        """
        
        # 添加100条INSERT语句
        for i in range(100):
            test_sql_content += f"INSERT INTO test_batch (name, value) VALUES ('name{i}', {i});\n"
        
        # 创建临时SQL文件
        sql_file = tempfile.NamedTemporaryFile(mode='w', suffix='.sql', delete=False, encoding='utf-8')
        sql_file.write(test_sql_content)
        sql_file.close()
        
        target_db_path = tempfile.mktemp(suffix='.db')
        
        # 创建目标数据库配置
        target_config = {
            'db_type': 'sqlite',
            'db_path': target_db_path
        }
        
        # 执行数据迁移，使用小批量大小
        migration_success = False
        async for progress in data_migration_manager.migrate_from_sql_file(
            sql_file_path=sql_file.name,
            target_config=target_config,
            tables=None,
            batch_size=10  # 每10条记录一批
        ):
            logger.info(f"批量插入进度: {progress}")
            
            if progress['status'] == 'completed':
                migration_success = True
                break
            elif progress['status'] == 'failed':
                logger.error(f"批量插入失败: {progress['errors']}")
                break
        
        if not migration_success:
            logger.error("批量插入测试失败")
            return False
        
        logger.info("批量插入测试通过!")
        return True
        
    except Exception as e:
        logger.error(f"批量插入测试失败: {str(e)}")
        return False
    finally:
        # 清理测试文件
        try:
            if 'sql_file' in locals():
                os.unlink(sql_file.name)
            if 'target_db_path' in locals():
                os.unlink(target_db_path)
        except Exception as e:
            logger.warning(f"清理测试文件失败: {str(e)}")


async def main():
    """主测试函数"""
    logger.info("开始SQL文件解析和数据迁移功能测试...")
    
    # 运行测试
    test_results = []
    
    # 测试SQL文件解析功能
    test_results.append(await test_sql_file_parsing())
    
    # 测试SQL转换功能
    test_results.append(await test_sql_conversion())
    
    # 测试从SQL文件迁移数据功能
    test_results.append(await test_sql_file_migration())
    
    # 测试批量插入功能
    test_results.append(await test_batch_insert())
    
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