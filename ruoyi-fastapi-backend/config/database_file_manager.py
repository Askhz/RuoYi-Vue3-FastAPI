import os
import logging
import stat
from pathlib import Path
from typing import Optional
from config.env import DataBaseConfig

logger = logging.getLogger(__name__)


class DatabaseFileManager:
    """
    SQLite 数据库文件管理器
    负责数据库文件的创建、权限设置和管理
    """

    def __init__(self):
        # 不在初始化时缓存配置，而是在使用时动态获取
        pass
    
    @property
    def db_path(self):
        """动态获取数据库路径"""
        return DataBaseConfig.db_path
    
    @property
    def db_type(self):
        """动态获取数据库类型"""
        return DataBaseConfig.db_type

    async def initialize_database_file(self) -> bool:
        """
        初始化数据库文件
        检查并创建数据库文件，设置正确的权限
        
        Returns:
            bool: 初始化是否成功
        """
        if self.db_type != 'sqlite':
            logger.info(f"当前数据库类型为 {self.db_type}，跳过数据库文件初始化")
            return True

        try:
            # 获取数据库文件的完整路径
            db_file_path = self._get_absolute_db_path()
            
            # 检查并创建数据库文件目录
            await self._ensure_db_directory_exists(db_file_path)
            
            # 检查数据库文件是否存在
            if not os.path.exists(db_file_path):
                logger.info(f"数据库文件不存在，将创建新的数据库文件: {db_file_path}")
                # 创建空的数据库文件
                await self._create_database_file(db_file_path)
            else:
                logger.info(f"数据库文件已存在: {db_file_path}")
            
            # 设置数据库文件权限
            await self._set_database_file_permissions(db_file_path)
            
            # 验证数据库文件权限
            if await self._verify_database_file_permissions(db_file_path):
                logger.info("数据库文件初始化成功")
                return True
            else:
                logger.error("数据库文件权限验证失败")
                return False
                
        except Exception as e:
            logger.error(f"数据库文件初始化失败: {str(e)}")
            return False

    def _get_absolute_db_path(self) -> str:
        """
        获取数据库文件的绝对路径
        
        Returns:
            str: 数据库文件的绝对路径
        """
        # 如果路径已经是绝对路径，直接返回
        if os.path.isabs(self.db_path):
            return self.db_path
        
        # 否则，相对于当前工作目录
        current_dir = os.getcwd()
        return os.path.join(current_dir, self.db_path)

    async def _ensure_db_directory_exists(self, db_file_path: str) -> None:
        """
        确保数据库文件目录存在
        
        Args:
            db_file_path: 数据库文件路径
        """
        db_dir = os.path.dirname(db_file_path)
        
        if not db_dir:
            # 如果没有目录信息，使用当前目录
            db_dir = os.getcwd()
        
        if not os.path.exists(db_dir):
            logger.info(f"创建数据库文件目录: {db_dir}")
            os.makedirs(db_dir, exist_ok=True)
            
            # 设置目录权限
            await self._set_directory_permissions(db_dir)
        else:
            logger.info(f"数据库文件目录已存在: {db_dir}")

    async def _create_database_file(self, db_file_path: str) -> None:
        """
        创建空的数据库文件
        
        Args:
            db_file_path: 数据库文件路径
        """
        try:
            # 创建一个空文件
            with open(db_file_path, 'a'):
                pass
            logger.info(f"数据库文件创建成功: {db_file_path}")
        except Exception as e:
            logger.error(f"创建数据库文件失败: {str(e)}")
            raise

    async def _set_database_file_permissions(self, db_file_path: str) -> None:
        """
        设置数据库文件权限
        
        Args:
            db_file_path: 数据库文件路径
        """
        try:
            # 设置文件权限为 644 (所有者读写，组和其他用户只读)
            current_permissions = stat.S_IMODE(os.lstat(db_file_path).st_mode)
            desired_permissions = stat.S_IRUSR | stat.S_IWUSR | stat.S_IRGRP | stat.S_IROTH
            
            if current_permissions != desired_permissions:
                os.chmod(db_file_path, desired_permissions)
                logger.info(f"数据库文件权限设置成功: {db_file_path}")
            else:
                logger.info(f"数据库文件权限已正确: {db_file_path}")
                
        except Exception as e:
            logger.error(f"设置数据库文件权限失败: {str(e)}")
            raise

    async def _set_directory_permissions(self, dir_path: str) -> None:
        """
        设置目录权限
        
        Args:
            dir_path: 目录路径
        """
        try:
            # 设置目录权限为 755 (所有者读写执行，组和其他用户读执行)
            current_permissions = stat.S_IMODE(os.lstat(dir_path).st_mode)
            desired_permissions = stat.S_IRUSR | stat.S_IWUSR | stat.S_IXUSR | stat.S_IRGRP | stat.S_IXGRP | stat.S_IROTH | stat.S_IXOTH
            
            if current_permissions != desired_permissions:
                os.chmod(dir_path, desired_permissions)
                logger.info(f"目录权限设置成功: {dir_path}")
            else:
                logger.info(f"目录权限已正确: {dir_path}")
                
        except Exception as e:
            logger.error(f"设置目录权限失败: {str(e)}")
            raise

    async def _verify_database_file_permissions(self, db_file_path: str) -> bool:
        """
        验证数据库文件权限
        
        Args:
            db_file_path: 数据库文件路径
            
        Returns:
            bool: 权限验证是否成功
        """
        try:
            if not os.path.exists(db_file_path):
                logger.error(f"数据库文件不存在: {db_file_path}")
                return False
            
            # 检查文件是否可读
            if not os.access(db_file_path, os.R_OK):
                logger.error(f"数据库文件不可读: {db_file_path}")
                return False
            
            # 检查文件是否可写
            if not os.access(db_file_path, os.W_OK):
                logger.error(f"数据库文件不可写: {db_file_path}")
                return False
            
            # 检查目录是否可读
            db_dir = os.path.dirname(db_file_path)
            if not os.access(db_dir, os.R_OK):
                logger.error(f"数据库文件目录不可读: {db_dir}")
                return False
            
            # 检查目录是否可写
            if not os.access(db_dir, os.W_OK):
                logger.error(f"数据库文件目录不可写: {db_dir}")
                return False
            
            logger.info("数据库文件权限验证通过")
            return True
            
        except Exception as e:
            logger.error(f"验证数据库文件权限失败: {str(e)}")
            return False

    def get_database_file_info(self) -> Optional[dict]:
        """
        获取数据库文件信息
        
        Returns:
            Optional[dict]: 数据库文件信息，如果不是SQLite则返回None
        """
        if self.db_type != 'sqlite':
            return None
        
        try:
            db_file_path = self._get_absolute_db_path()
            
            if not os.path.exists(db_file_path):
                return {
                    'path': db_file_path,
                    'exists': False,
                    'size': 0,
                    'permissions': None
                }
            
            file_stat = os.stat(db_file_path)
            return {
                'path': db_file_path,
                'exists': True,
                'size': file_stat.st_size,
                'permissions': oct(file_stat.st_mode)[-3:],
                'last_modified': file_stat.st_mtime,
                'readable': os.access(db_file_path, os.R_OK),
                'writable': os.access(db_file_path, os.W_OK)
            }
            
        except Exception as e:
            logger.error(f"获取数据库文件信息失败: {str(e)}")
            return None

    async def validate_database_file_path(self, path: str) -> bool:
        """
        验证数据库文件路径是否有效
        
        Args:
            path: 数据库文件路径
            
        Returns:
            bool: 路径是否有效
        """
        try:
            # 检查路径是否为空
            if not path or not path.strip():
                logger.error("数据库文件路径不能为空")
                return False
            
            # 检查路径是否包含非法字符
            invalid_chars = ['<', '>', ':', '"', '|', '?', '*']
            for char in invalid_chars:
                if char in path:
                    logger.error(f"数据库文件路径包含非法字符: {char}")
                    return False
            
            # 如果是相对路径，转换为绝对路径
            if not os.path.isabs(path):
                path = os.path.join(os.getcwd(), path)
            
            # 检查父目录是否存在或是否可以创建
            parent_dir = os.path.dirname(path)
            if parent_dir and not os.path.exists(parent_dir):
                # 尝试创建父目录
                try:
                    os.makedirs(parent_dir, exist_ok=True)
                except Exception as e:
                    logger.error(f"无法创建数据库文件父目录: {parent_dir}, 错误: {str(e)}")
                    return False
            
            # 检查父目录是否可写
            if parent_dir and not os.access(parent_dir, os.W_OK):
                logger.error(f"数据库文件父目录不可写: {parent_dir}")
                return False
            
            return True
            
        except Exception as e:
            logger.error(f"验证数据库文件路径失败: {str(e)}")
            return False


# 创建全局数据库文件管理器实例
db_file_manager = DatabaseFileManager()