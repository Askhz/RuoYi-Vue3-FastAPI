import asyncio
import logging
from typing import Dict, Any, List, Optional
from fastapi import APIRouter, HTTPException, BackgroundTasks
from pydantic import BaseModel, Field
from config.data_migration import data_migration_manager

logger = logging.getLogger(__name__)
router = APIRouter(prefix="/migration", tags=["数据迁移"])


class MigrationRequest(BaseModel):
    """数据迁移请求模型"""
    sql_file: Optional[str] = Field(None, description="SQL文件路径")
    source_type: Optional[str] = Field(None, description="源数据库类型", pattern="^(mysql|postgresql|sqlite)$")
    source_host: Optional[str] = Field(None, description="源数据库主机地址")
    source_port: Optional[int] = Field(None, description="源数据库端口")
    source_username: Optional[str] = Field(None, description="源数据库用户名")
    source_password: Optional[str] = Field(None, description="源数据库密码")
    source_database: Optional[str] = Field(None, description="源数据库名称")
    source_path: Optional[str] = Field(None, description="源SQLite数据库文件路径")
    target_path: str = Field(..., description="目标SQLite数据库文件路径")
    tables: Optional[str] = Field(None, description="要迁移的表列表，用逗号分隔")
    batch_size: int = Field(1000, description="批量处理大小")


class MigrationResponse(BaseModel):
    """数据迁移响应模型"""
    status: str
    message: str
    data: Optional[Dict[str, Any]] = None


class MigrationProgressResponse(BaseModel):
    """迁移进度响应模型"""
    status: str
    table_progress: float
    record_progress: float
    current_table: str
    total_tables: int
    migrated_tables: int
    total_records: int
    migrated_records: int
    elapsed_time: Optional[float]
    errors: List[str]


# 全局变量存储迁移状态
migration_status = {
    "is_running": False,
    "progress": None,
    "task": None
}


def create_source_config(request: MigrationRequest) -> Dict[str, Any]:
    """创建源数据库配置"""
    config = {
        'db_type': request.source_type,
        'db_host': request.source_host,
        'db_port': request.source_port,
        'db_username': request.source_username,
        'db_password': request.source_password,
        'db_database': request.source_database
    }
    
    if request.source_type == 'sqlite':
        config['db_path'] = request.source_path or request.source_database
    
    return config


def create_target_config(request: MigrationRequest) -> Dict[str, Any]:
    """创建目标数据库配置"""
    return {
        'db_type': 'sqlite',
        'db_path': request.target_path
    }


async def run_migration(request: MigrationRequest):
    """运行迁移任务"""
    try:
        global migration_status
        
        # 解析表列表
        tables = None
        if request.tables:
            tables = [table.strip() for table in request.tables.split(',')]
        
        logger.info("开始数据迁移...")
        
        # 检查是否是从SQL文件迁移
        if request.sql_file:
            # 从SQL文件迁移
            target_config = create_target_config(request)
            
            async for progress in data_migration_manager.migrate_from_sql_file(
                sql_file_path=request.sql_file,
                target_config=target_config,
                tables=tables,
                batch_size=request.batch_size
            ):
                migration_status["progress"] = progress
                
                # 如果迁移完成或失败，更新状态
                if progress["status"] in ["completed", "failed"]:
                    migration_status["is_running"] = False
                    break
        else:
            # 从数据库迁移
            source_config = create_source_config(request)
            target_config = create_target_config(request)
            
            async for progress in data_migration_manager.migrate_data(
                source_config=source_config,
                target_config=target_config,
                tables=tables,
                batch_size=request.batch_size
            ):
                migration_status["progress"] = progress
                
                # 如果迁移完成或失败，更新状态
                if progress["status"] in ["completed", "failed"]:
                    migration_status["is_running"] = False
                    break
        
    except Exception as e:
        logger.error(f"数据迁移失败: {str(e)}")
        migration_status["is_running"] = False
        migration_status["progress"] = {
            "status": "failed",
            "errors": [str(e)]
        }


@router.post("/start", response_model=MigrationResponse, summary="开始数据迁移")
async def start_migration(request: MigrationRequest, background_tasks: BackgroundTasks):
    """
    开始数据迁移
    
    将数据从源数据库（MySQL/PostgreSQL/SQLite）迁移到目标SQLite数据库
    """
    global migration_status
    
    # 检查是否已有迁移任务在运行
    if migration_status["is_running"]:
        raise HTTPException(status_code=400, detail="已有迁移任务正在运行")
    
    # 验证参数
    if request.sql_file:
        # 从SQL文件迁移模式
        sql_file_path = Path(request.sql_file)
        if not sql_file_path.exists():
            raise HTTPException(status_code=400, detail=f"SQL文件不存在: {request.sql_file}")
    else:
        # 从数据库迁移模式
        if not request.source_type:
            raise HTTPException(status_code=400, detail="source_type 是必需的（当不使用 sql_file 时）")
            
        if request.source_type != 'sqlite':
            required_fields = ['source_host', 'source_port', 'source_username', 'source_password', 'source_database']
            for field in required_fields:
                if not getattr(request, field):
                    raise HTTPException(status_code=400, detail=f"{field} 是必需的")
    
    # 设置迁移状态
    migration_status["is_running"] = True
    migration_status["progress"] = None
    
    # 在后台运行迁移任务
    background_tasks.add_task(run_migration, request)
    
    return MigrationResponse(
        status="success",
        message="数据迁移任务已启动",
        data={"task_id": "migration_task"}
    )


@router.get("/progress", response_model=MigrationProgressResponse, summary="获取迁移进度")
async def get_migration_progress():
    """
    获取当前迁移进度
    """
    if not migration_status["progress"]:
        raise HTTPException(status_code=404, detail="没有正在运行的迁移任务")
    
    progress = migration_status["progress"]
    
    return MigrationProgressResponse(
        status=progress["status"],
        table_progress=progress["table_progress"],
        record_progress=progress["record_progress"],
        current_table=progress["current_table"],
        total_tables=progress["total_tables"],
        migrated_tables=progress["migrated_tables"],
        total_records=progress["total_records"],
        migrated_records=progress["migrated_records"],
        elapsed_time=progress["elapsed_time"],
        errors=progress["errors"]
    )


@router.post("/validate", response_model=MigrationResponse, summary="验证迁移结果")
async def validate_migration(request: MigrationRequest):
    """
    验证迁移结果
    
    比较源数据库和目标数据库的表结构和数据
    """
    try:
        # 创建配置
        source_config = create_source_config(request)
        target_config = create_target_config(request)
        
        # 执行验证
        validation_result = await data_migration_manager.validate_migration(
            source_config=source_config,
            target_config=target_config
        )
        
        return MigrationResponse(
            status="success",
            message="验证完成",
            data=validation_result
        )
        
    except Exception as e:
        logger.error(f"验证迁移结果失败: {str(e)}")
        raise HTTPException(status_code=500, detail=f"验证失败: {str(e)}")


@router.get("/status", response_model=MigrationResponse, summary="获取迁移状态")
async def get_migration_status():
    """
    获取迁移任务状态
    """
    return MigrationResponse(
        status="success",
        message="获取状态成功",
        data={
            "is_running": migration_status["is_running"],
            "has_progress": migration_status["progress"] is not None
        }
    )


@router.post("/stop", response_model=MigrationResponse, summary="停止迁移任务")
async def stop_migration():
    """
    停止正在运行的迁移任务
    """
    global migration_status
    
    if not migration_status["is_running"]:
        raise HTTPException(status_code=400, detail="没有正在运行的迁移任务")
    
    # 停止迁移任务
    migration_status["is_running"] = False
    
    return MigrationResponse(
        status="success",
        message="迁移任务已停止"
    )