"""مولّد تلقائياً — مكتبة aioprocessing لـ APL.

مكتبة aioprocessing للغة APL.

كل الأسماء وُلّدت آلياً من معرّفات الحزمة الحقيقية aioprocessing، وتُرجم كل اسم إلى مسار
Python كامل. كل عنصر يشير إلى كائن Python حقيقي في الحزمة.
"""

import re

AIOPROCESSING_FUNCS = {
    "يوبروسيسينج_بروسيس_يو_بروسيس": "aioprocessing.process.AioProcess",
    "يوبروسيسينج_بروسيس_يو_بروسيس_كورو_اربط": "aioprocessing.process.AioProcess.coro_join",
    "يوبروسيسينج_بول_يو_بول": "aioprocessing.pool.AioPool",
    "يوبروسيسينج_بول_يو_بول_كورو_ابلي": "aioprocessing.pool.AioPool.coro_apply",
    "يوبروسيسينج_بول_يو_بول_كورو_اربط": "aioprocessing.pool.AioPool.coro_join",
    "يوبروسيسينج_بول_يو_بول_كورو_ستارماب": "aioprocessing.pool.AioPool.coro_starmap",
    "يوبروسيسينج_بول_يو_بول_كورو_طبّق": "aioprocessing.pool.AioPool.coro_map",
    "يوبروسيسينج_كونيكتيون_كورو_انتظار": "aioprocessing.connection.coro_wait",
    "يوبروسيسينج_كونيكتيون_كورو_انسوير_تشالينج": "aioprocessing.connection.coro_answer_challenge",
    "يوبروسيسينج_كونيكتيون_كورو_ديليفير_تشالينج": "aioprocessing.connection.coro_deliver_challenge",
    "يوبروسيسينج_كونيكتيون_يو_كلينت": "aioprocessing.connection.AioClient",
    "يوبروسيسينج_كونيكتيون_يو_كونيكتيون": "aioprocessing.connection.AioConnection",
    "يوبروسيسينج_كونيكتيون_يو_كونيكتيون_كورو_بول": "aioprocessing.connection.AioConnection.coro_poll",
    "يوبروسيسينج_كونيكتيون_يو_كونيكتيون_كورو_ريكف": "aioprocessing.connection.AioConnection.coro_recv",
    "يوبروسيسينج_كونيكتيون_يو_كونيكتيون_كورو_ريكف_بايتات": "aioprocessing.connection.AioConnection.coro_recv_bytes",
    "يوبروسيسينج_كونيكتيون_يو_كونيكتيون_كورو_ريكف_بايتات_ينتو": "aioprocessing.connection.AioConnection.coro_recv_bytes_into",
    "يوبروسيسينج_كونيكتيون_يو_كونيكتيون_كورو_سيند": "aioprocessing.connection.AioConnection.coro_send",
    "يوبروسيسينج_كونيكتيون_يو_كونيكتيون_كورو_سيند_بايتات": "aioprocessing.connection.AioConnection.coro_send_bytes",
    "يوبروسيسينج_كونيكتيون_يو_ليستينير": "aioprocessing.connection.AioListener",
    "يوبروسيسينج_كونيكتيون_يو_ليستينير_اكسيبت": "aioprocessing.connection.AioListener.accept",
    "يوبروسيسينج_كونيكتيون_يو_ليستينير_كورو_اكسيبت": "aioprocessing.connection.AioListener.coro_accept",
    "يوبروسيسينج_كويويس_يو_أساس_كويوي": "aioprocessing.queues.AioBaseQueue",
    "يوبروسيسينج_كويويس_يو_أساس_كويوي_كورو_بوت": "aioprocessing.queues.AioBaseQueue.coro_put",
    "يوبروسيسينج_كويويس_يو_أساس_كويوي_كورو_جلب": "aioprocessing.queues.AioBaseQueue.coro_get",
    "يوبروسيسينج_كويويس_يو_جوينابل_كويوي": "aioprocessing.queues.AioJoinableQueue",
    "يوبروسيسينج_كويويس_يو_جوينابل_كويوي_كورو_اربط": "aioprocessing.queues.AioJoinableQueue.coro_join",
    "يوبروسيسينج_كويويس_يو_سيمبل_كويوي": "aioprocessing.queues.AioSimpleQueue",
    "يوبروسيسينج_كويويس_يو_كويوي": "aioprocessing.queues.AioQueue",
    "يوبروسيسينج_لوكس_يو_R_قفل": "aioprocessing.locks.AioRLock",
    "يوبروسيسينج_لوكس_يو_أساس_قفل": "aioprocessing.locks.AioBaseLock",
    "يوبروسيسينج_لوكس_يو_أساس_قفل_ريليس": "aioprocessing.locks.AioBaseLock.release",
    "يوبروسيسينج_لوكس_يو_أساس_قفل_كورو_اكوير": "aioprocessing.locks.AioBaseLock.coro_acquire",
    "يوبروسيسينج_لوكس_يو_أساس_قفل_كورو_ريليس": "aioprocessing.locks.AioBaseLock.coro_release",
    "يوبروسيسينج_لوكس_يو_أساس_ويتير": "aioprocessing.locks.AioBaseWaiter",
    "يوبروسيسينج_لوكس_يو_أساس_ويتير_كورو_انتظار": "aioprocessing.locks.AioBaseWaiter.coro_wait",
    "يوبروسيسينج_لوكس_يو_بارير": "aioprocessing.locks.AioBarrier",
    "يوبروسيسينج_لوكس_يو_باونديد_سيمافور": "aioprocessing.locks.AioBoundedSemaphore",
    "يوبروسيسينج_لوكس_يو_سيمافور": "aioprocessing.locks.AioSemaphore",
    "يوبروسيسينج_لوكس_يو_شرط": "aioprocessing.locks.AioCondition",
    "يوبروسيسينج_لوكس_يو_شرط_كورو_انتظار_فور": "aioprocessing.locks.AioCondition.coro_wait_for",
    "يوبروسيسينج_لوكس_يو_شرط_كورو_نوتيفي": "aioprocessing.locks.AioCondition.coro_notify",
    "يوبروسيسينج_لوكس_يو_شرط_كورو_نوتيفي_كل": "aioprocessing.locks.AioCondition.coro_notify_all",
    "يوبروسيسينج_لوكس_يو_قفل": "aioprocessing.locks.AioLock",
    "يوبروسيسينج_لوكس_يو_يفينت": "aioprocessing.locks.AioEvent",
    "يوبروسيسينج_ماناجيرس_بروكسي_كورو_بويلدير": "aioprocessing.managers.ProxyCoroBuilder",
    "يوبروسيسينج_ماناجيرس_بروكسي_كورو_بويلدير_كورو_ماكير": "aioprocessing.managers.ProxyCoroBuilder.coro_maker",
    "يوبروسيسينج_ماناجيرس_يو_اكويرير_بروكسي": "aioprocessing.managers.AioAcquirerProxy",
    "يوبروسيسينج_ماناجيرس_يو_اكويرير_بروكسي_ريليس": "aioprocessing.managers.AioAcquirerProxy.release",
    "يوبروسيسينج_ماناجيرس_يو_اكويرير_بروكسي_كورو_اكوير": "aioprocessing.managers.AioAcquirerProxy.coro_acquire",
    "يوبروسيسينج_ماناجيرس_يو_اكويرير_بروكسي_كورو_ريليس": "aioprocessing.managers.AioAcquirerProxy.coro_release",
    "يوبروسيسينج_ماناجيرس_يو_بارير_بروكسي": "aioprocessing.managers.AioBarrierProxy",
    "يوبروسيسينج_ماناجيرس_يو_بارير_بروكسي_كورو_انتظار": "aioprocessing.managers.AioBarrierProxy.coro_wait",
    "يوبروسيسينج_ماناجيرس_يو_تزامن_ماناجير": "aioprocessing.managers.AioSyncManager",
    "يوبروسيسينج_ماناجيرس_يو_تزامن_ماناجير_يو_R_قفل": "aioprocessing.managers.AioSyncManager.AioRLock",
    "يوبروسيسينج_ماناجيرس_يو_تزامن_ماناجير_يو_بارير": "aioprocessing.managers.AioSyncManager.AioBarrier",
    "يوبروسيسينج_ماناجيرس_يو_تزامن_ماناجير_يو_باونديد_سيمافور": "aioprocessing.managers.AioSyncManager.AioBoundedSemaphore",
    "يوبروسيسينج_ماناجيرس_يو_تزامن_ماناجير_يو_سيمافور": "aioprocessing.managers.AioSyncManager.AioSemaphore",
    "يوبروسيسينج_ماناجيرس_يو_تزامن_ماناجير_يو_شرط": "aioprocessing.managers.AioSyncManager.AioCondition",
    "يوبروسيسينج_ماناجيرس_يو_تزامن_ماناجير_يو_قفل": "aioprocessing.managers.AioSyncManager.AioLock",
    "يوبروسيسينج_ماناجيرس_يو_تزامن_ماناجير_يو_كويوي": "aioprocessing.managers.AioSyncManager.AioQueue",
    "يوبروسيسينج_ماناجيرس_يو_تزامن_ماناجير_يو_يفينت": "aioprocessing.managers.AioSyncManager.AioEvent",
    "يوبروسيسينج_ماناجيرس_يو_شرط_بروكسي": "aioprocessing.managers.AioConditionProxy",
    "يوبروسيسينج_ماناجيرس_يو_شرط_بروكسي_كورو_انتظار": "aioprocessing.managers.AioConditionProxy.coro_wait",
    "يوبروسيسينج_ماناجيرس_يو_شرط_بروكسي_كورو_انتظار_فور": "aioprocessing.managers.AioConditionProxy.coro_wait_for",
    "يوبروسيسينج_ماناجيرس_يو_كويوي_بروكسي": "aioprocessing.managers.AioQueueProxy",
    "يوبروسيسينج_ماناجيرس_يو_كويوي_بروكسي_كورو_بوت": "aioprocessing.managers.AioQueueProxy.coro_put",
    "يوبروسيسينج_ماناجيرس_يو_كويوي_بروكسي_كورو_جلب": "aioprocessing.managers.AioQueueProxy.coro_get",
    "يوبروسيسينج_ماناجيرس_يو_يفينت_بروكسي": "aioprocessing.managers.AioEventProxy",
    "يوبروسيسينج_ماناجيرس_يو_يفينت_بروكسي_كورو_انتظار": "aioprocessing.managers.AioEventProxy.coro_wait",
    "يوبروسيسينج_وتيل_شغّل_ين_يكسيكوتور": "aioprocessing.util.run_in_executor",
    "يوبروسيسينج_يكسيكوتور_كورو_بويلدير": "aioprocessing.executor.CoroBuilder",
    "يوبروسيسينج_يكسيكوتور_كورو_بويلدير_كورو_ماكير": "aioprocessing.executor.CoroBuilder.coro_maker",
    "يوبروسيسينج_يكسيكوتور_ينيت_يكسيكوتور": "aioprocessing.executor.init_executor",
    "يوبروسيسينج_يو_R_قفل": "aioprocessing.AioRLock",
    "يوبروسيسينج_يو_بارير": "aioprocessing.AioBarrier",
    "يوبروسيسينج_يو_باونديد_سيمافور": "aioprocessing.AioBoundedSemaphore",
    "يوبروسيسينج_يو_بروسيس": "aioprocessing.AioProcess",
    "يوبروسيسينج_يو_بول": "aioprocessing.AioPool",
    "يوبروسيسينج_يو_بيب": "aioprocessing.AioPipe",
    "يوبروسيسينج_يو_جوينابل_كويوي": "aioprocessing.AioJoinableQueue",
    "يوبروسيسينج_يو_سيمافور": "aioprocessing.AioSemaphore",
    "يوبروسيسينج_يو_سيمبل_كويوي": "aioprocessing.AioSimpleQueue",
    "يوبروسيسينج_يو_شرط": "aioprocessing.AioCondition",
    "يوبروسيسينج_يو_قفل": "aioprocessing.AioLock",
    "يوبروسيسينج_يو_كويوي": "aioprocessing.AioQueue",
    "يوبروسيسينج_يو_ماناجير": "aioprocessing.AioManager",
    "يوبروسيسينج_يو_يفينت": "aioprocessing.AioEvent",
}

AIOPROCESSING_CONSTS = {
}

IMPORT_MODULES = ['aioprocessing', 'aioprocessing.connection', 'aioprocessing.executor', 'aioprocessing.locks', 'aioprocessing.managers', 'aioprocessing.pool', 'aioprocessing.process', 'aioprocessing.queues', 'aioprocessing.util']
IMPORT_CHECK = r"(?<![\w.])(?:aioprocessing)\."
IMPORT_STATEMENT = "import " + ", ".join(IMPORT_MODULES)

AIOPROCESSING_HELP = [
    "# aioprocessing - مكتبة aioprocessing للغة APL",
]

_AIOPROCESSING_TOKEN = re.compile(
    r"(?P<dot>\.)?"
    r"(?P<word>(?!\d)[\w\u064B-\u065F\u0670]+)"
    r"(?P<open>\s*\()?"
)

USER_NAMES = set()


def _aioprocessing_replace(match):
    dot = match.group("dot")
    word = match.group("word")
    open_paren = match.group("open")
    if word in USER_NAMES:
        return match.group(0)
    if dot:
        return match.group(0)
    if word in AIOPROCESSING_CONSTS:
        return AIOPROCESSING_CONSTS[word]
    if word in AIOPROCESSING_FUNCS:
        return AIOPROCESSING_FUNCS[word] + (open_paren or "")
    return match.group(0)


def AIOPROCESSING_SUBSTITUTE(text):
    """يترجم كلمات المكتبة في نص واحد ويُرجع المترجم."""
    if not text:
        return text
    return _AIOPROCESSING_TOKEN.sub(_aioprocessing_replace, text)
