from config.database_abstraction_layer import async_engine, AsyncSessionLocal, Base, init_database, db_abstraction_layer
from utils.log_util import logger


async def get_db():
    """
    每一个请求处理完毕后会关闭当前连接，不同的请求使用不同的连接

    :return:
    """
    async with AsyncSessionLocal() as current_db:
        yield current_db


async def init_create_table():
    """
    应用启动时初始化数据库连接

    :return:
    """
    logger.info('🔎 初始化数据库连接...')
    print("DEBUG: 开始初始化数据库连接")
    # 先初始化数据库连接
    await db_abstraction_layer.initialize()
    engine = await db_abstraction_layer.get_engine()
    session_factory = await db_abstraction_layer.connection_factory.get_session_factory()
    
    # 更新全局变量
    global async_engine, AsyncSessionLocal
    async_engine = engine
    AsyncSessionLocal = session_factory
    
    print(f"DEBUG: db_abstraction_layer初始化完成，engine = {engine}")
    print(f"DEBUG: AsyncSessionLocal = {AsyncSessionLocal}")
    
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    logger.info('✅️ 数据库连接成功')


def get_async_session_local():
    """
    获取当前的 AsyncSessionLocal
    
    :return: 当前的 AsyncSessionLocal
    """
    global AsyncSessionLocal
    return AsyncSessionLocal
