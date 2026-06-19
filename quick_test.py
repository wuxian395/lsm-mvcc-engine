"""快速验证脚本"""
import tempfile, shutil, time
import logging
from engine import Engine

logging.basicConfig(level=logging.INFO, format='%(asctime)s [%(name)s] %(levelname)s: %(message)s')

def green(s): return f"\033[92m{s}\033[0m"
def red(s): return f"\033[91m{s}\033[0m"

def check(name, cond):
    if cond:
        print(f"  {green('[PASS]')} {name}")
    else:
        print(f"  {red('[FAIL]')} {name}")
    return cond

t = tempfile.mkdtemp()
e = Engine(t)
e.start()
passed = 0
total = 0

# 测试1: 基本写入/读取
total += 1
tx = e.begin(); tx.put(b'k1', b'v1'); tx.commit()
tx2 = e.begin(); v = tx2.get(b'k1')
if check("基本写入/读取", v == b'v1'): passed += 1

# 测试2: 删除
total += 1
tx = e.begin(); tx.delete(b'k1'); tx.commit()
tx2 = e.begin(); v = tx2.get(b'k1')
if check("删除操作", v is None): passed += 1

# 测试3: 快照隔离
total += 1
tx = e.begin(); tx.put(b'snap', b'v1'); tx.commit()
ta = e.begin(); tb = e.begin()
tb.put(b'snap', b'v2'); tb.commit()
va = ta.get(b'snap')
if check("快照隔离", va == b'v1'): passed += 1

# 测试4: 冲突检测
total += 1
tx = e.begin(); tx.put(b'balance', b'100'); tx.commit()
ta = e.begin(); tb = e.begin()
ta.get(b'balance'); ta.put(b'balance', b'90')
tb.get(b'balance'); tb.put(b'balance', b'80')
r1 = ta.commit()
r2 = tb.commit()
tx_final = e.begin(); final_v = tx_final.get(b'balance')
ok = (r1 and not r2 and final_v == b'90') or (r2 and not r1 and final_v == b'80')
if check("冲突检测（first-commit-wins）", ok): passed += 1

# 测试5: 回滚
total += 1
tx = e.begin(); tx.put(b'rb', b'should_disappear'); tx.rollback()
tx2 = e.begin(); v = tx2.get(b'rb')
if check("回滚操作", v is None): passed += 1

# 测试6: 范围扫描
total += 1
tx = e.begin()
for i in range(10):
    tx.put(f'key{i:03d}'.encode(), f'val{i:03d}'.encode())
tx.commit()
tx2 = e.begin()
results = list(tx2.scan(b'key003', b'key007'))
expected = [(f'key{i:03d}'.encode(), f'val{i:03d}'.encode()) for i in range(3, 7)]
if check("范围扫描", results == expected): passed += 1

# 测试7: 崩溃恢复
total += 1
tx = e.begin(); tx.put(b'persist', b'data'); tx.commit()
e.stop()
time.sleep(0.2)
e2 = Engine(t); e2.start()
tx2 = e2.begin(); v = tx2.get(b'persist')
if check("崩溃恢复", v == b'data'): passed += 1
e2.stop()

e.stop()
time.sleep(0.2)
shutil.rmtree(t)

print(f"\n{passed}/{total} tests passed")
