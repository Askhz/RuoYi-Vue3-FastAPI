#!/usr/bin/env python3
"""
简单测试脚本
用于验证基本导入和语法
"""

import sys
import os

# 添加当前目录到Python路径
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

try:
    print("开始测试基本导入...")
    
    # 测试基本模块导入
    print("导入 config.env...")
    from config.env import DataBaseConfig
    print("✓ config.env 导入成功")
    
    print("导入 config.database...")
    from config.database import db_manager
    print("✓ config.database 导入成功")
    
    print("导入 sqlalchemy...")
    import sqlalchemy
    print("✓ sqlalchemy 导入成功")
    
    print("所有基本导入测试通过！")
    
except Exception as e:
    print(f"导入测试失败: {str(e)}")
    import traceback
    traceback.print_exc()
    sys.exit(1)