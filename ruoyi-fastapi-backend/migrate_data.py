#!/usr/bin/env python3
"""
数据迁移命令行工具
用于从MySQL/PostgreSQL迁移数据到SQLite
"""

import asyncio
import argparse
import json
import logging
import sys
from typing import Dict, Any, List, Optional
from pathlib import Path

# 添加项目根目录到Python路径
sys.path.insert(0, str(Path(__file__).parent))

from config.data_migration import data_migration_manager
from config.env import DataBaseConfig

# 设置日志
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler('data_migration.log')
    ]
)
logger = logging.getLogger(__name__)


def create_source_config(args) -> Dict[str, Any]:
    """创建源数据库配置"""
    config = {
        'db_type': args.source_type,
        'db_host': args.source_host,
        'db_port': args.source_port,
        'db_username': args.source_username,
        'db_password': args.source_password,
        'db_database': args.source_database
    }
    
    if args.source_type == 'sqlite':
        config['db_path'] = args.source_path or args.source_database
    
    return config


def create_target_config(args) -> Dict[str, Any]:
    """创建目标数据库配置"""
    config = {
        'db_type': 'sqlite',
        'db_path': args.target_path
    }
    
    return config


async def migrate_data(args):
    """执行数据迁移"""
    try:
        # 检查是否是从SQL文件迁移
        if args.sql_file:
            await migrate_from_sql_file(args)
        else:
            await migrate_from_database(args)
        
    except Exception as e:
        logger.error(f"数据迁移失败: {str(e)}")
        sys.exit(1)


async def migrate_from_database(args):
    """从数据库迁移数据"""
    try:
        # 创建配置
        source_config = create_source_config(args)
        target_config = create_target_config(args)
        
        # 解析表列表
        tables = None
        if args.tables:
            tables = [table.strip() for table in args.tables.split(',')]
        
        logger.info("开始从数据库迁移数据...")
        logger.info(f"源数据库: {source_config['db_type']}")
        logger.info(f"目标数据库: {target_config['db_type']}")
        if tables:
            logger.info(f"迁移表: {', '.join(tables)}")
        
        # 执行迁移
        async for progress in data_migration_manager.migrate_data(
            source_config=source_config,
            target_config=target_config,
            tables=tables,
            batch_size=args.batch_size
        ):
            # 显示进度
            await display_migration_progress(progress)
        
        # 如果需要验证迁移结果
        if args.validate:
            await validate_migration_result(source_config, target_config)
        
    except Exception as e:
        logger.error(f"从数据库迁移数据失败: {str(e)}")
        raise


async def migrate_from_sql_file(args):
    """从SQL文件迁移数据"""
    try:
        # 创建目标数据库配置
        target_config = create_target_config(args)
        
        # 解析表列表
        tables = None
        if args.tables:
            tables = [table.strip() for table in args.tables.split(',')]
        
        logger.info("开始从SQL文件迁移数据...")
        logger.info(f"SQL文件: {args.sql_file}")
        logger.info(f"目标数据库: {target_config['db_type']}")
        if tables:
            logger.info(f"迁移表: {', '.join(tables)}")
        
        # 执行迁移
        async for progress in data_migration_manager.migrate_from_sql_file(
            sql_file_path=args.sql_file,
            target_config=target_config,
            tables=tables,
            batch_size=args.batch_size
        ):
            # 显示进度
            await display_migration_progress(progress)
        
    except Exception as e:
        logger.error(f"从SQL文件迁移数据失败: {str(e)}")
        raise


async def display_migration_progress(progress):
    """显示迁移进度"""
    status = progress['status']
    if status == 'running':
        table_progress = progress['table_progress']
        record_progress = progress['record_progress']
        current_table = progress['current_table']
        
        if current_table:
            print(f"\r正在处理: {current_table} | "
                  f"进度: {table_progress:.1f}%", end='', flush=True)
        else:
            print(f"\r进度: {table_progress:.1f}%", end='', flush=True)
    
    elif status == 'completed':
        print(f"\n迁移完成!")
        print(f"总表数: {progress['total_tables']}")
        print(f"已处理表数: {progress['migrated_tables']}")
        if progress.get('total_records'):
            print(f"总记录数: {progress['total_records']}")
            print(f"已迁移记录数: {progress['migrated_records']}")
        print(f"耗时: {progress['elapsed_time']:.2f} 秒")
        
        if progress['errors']:
            print(f"错误数量: {len(progress['errors'])}")
            for error in progress['errors']:
                print(f"  - {error}")
    
    elif status == 'failed':
        print(f"\n迁移失败!")
        print(f"错误: {progress['errors']}")


async def validate_migration_result(source_config, target_config):
    """验证迁移结果"""
    print("\n开始验证迁移结果...")
    validation_result = await data_migration_manager.validate_migration(
        source_config=source_config,
        target_config=target_config
    )
    
    print(f"源数据库表数: {validation_result['source_tables']}")
    print(f"目标数据库表数: {validation_result['target_tables']}")
    
    if validation_result['errors']:
        print("验证错误:")
        for error in validation_result['errors']:
            print(f"  - {error}")
    else:
        print("验证通过!")


def main():
    """主函数"""
    parser = argparse.ArgumentParser(description='数据迁移工具')
    
    # 迁移模式
    parser.add_argument('--sql-file',
                       help='从SQL文件迁移数据，指定SQL文件路径')
    
    # 源数据库配置（当不从SQL文件迁移时使用）
    parser.add_argument('--source-type',
                       choices=['mysql', 'postgresql', 'sqlite'],
                       help='源数据库类型')
    parser.add_argument('--source-host',
                       help='源数据库主机地址')
    parser.add_argument('--source-port',
                       type=int,
                       help='源数据库端口')
    parser.add_argument('--source-username',
                       help='源数据库用户名')
    parser.add_argument('--source-password',
                       help='源数据库密码')
    parser.add_argument('--source-database',
                       help='源数据库名称')
    parser.add_argument('--source-path',
                       help='源SQLite数据库文件路径')
    
    # 目标数据库配置
    parser.add_argument('--target-path',
                       required=True,
                       help='目标SQLite数据库文件路径')
    
    # 迁移选项
    parser.add_argument('--tables',
                       help='要迁移的表列表，用逗号分隔')
    parser.add_argument('--batch-size',
                       type=int,
                       default=1000,
                       help='批量处理大小 (默认: 1000)')
    parser.add_argument('--validate',
                       action='store_true',
                       help='迁移完成后验证结果')
    
    args = parser.parse_args()
    
    # 验证参数
    if args.sql_file:
        # 从SQL文件迁移模式
        if not Path(args.sql_file).exists():
            print(f"错误: SQL文件不存在: {args.sql_file}")
            sys.exit(1)
    else:
        # 从数据库迁移模式
        if not args.source_type:
            print("错误: --source-type 是必需的（当不使用 --sql-file 时）")
            sys.exit(1)
            
        if args.source_type != 'sqlite':
            required_args = ['source_host', 'source_port', 'source_username', 'source_password', 'source_database']
            for arg in required_args:
                if not getattr(args, arg):
                    print(f"错误: --{arg} 是必需的")
                    sys.exit(1)
    
    # 运行迁移
    asyncio.run(migrate_data(args))


if __name__ == '__main__':
    main()