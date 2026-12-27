"""只读任务板：检查依赖与写锁，列出主代理下一步可以分派的任务。"""

from graphlib import TopologicalSorter
from pathlib import Path


def queue(text):
    if text.count('<!-- queue -->') != 1 or text.count('<!-- /queue -->') != 1:
        raise ValueError('找不到唯一任务表')
    table = text.split('<!-- queue -->')[1].split('<!-- /queue -->')[0]
    tasks, deps, locks = {}, {}, {}
    lines = table.strip().splitlines()
    if len(lines) < 3 or not lines[0].startswith('| ID |') or not lines[1].startswith('|---'):
        raise ValueError('任务表表头或内容缺失')
    for line in lines[2:]:
        key, state, after, lock, scope, check, note = (s.strip() for s in line.strip('|').split('|'))
        if not all((key, after, lock, scope, check, note)) or key in tasks:
            raise ValueError(f'{key}: 重复 ID 或缺少字段')
        if state not in ('TODO', 'RUN', 'REVIEW', 'BLOCKED', 'DONE'):
            raise ValueError(f'{key}: 未知状态 {state}')
        if state != 'TODO' and note == '-':
            raise ValueError(f'{key}: 缺少派工、阻塞或审核记录')
        if state in ('RUN', 'REVIEW'):
            if lock in locks:
                raise ValueError(f'{key} 与 {locks[lock]} 同时占用 {lock}')
            locks[lock] = key
        tasks[key] = state, lock, scope
        deps[key] = set() if after == '-' else {item.strip() for item in after.split(',')}

    # 终审必须覆盖每个任务，包括执行中新增的修复项。
    order = list(TopologicalSorter(deps).static_order())
    missing = set(order) - tasks.keys()
    if missing:
        raise ValueError(f'前置任务不存在: {sorted(missing)}')
    leaves = tasks.keys() - set().union(*deps.values())
    if leaves != {'G6'}:
        raise ValueError(f'有任务未接入 G6 或缺少终审，当前终点: {sorted(leaves)}')
    done = {key for key, (state, _, _) in tasks.items() if state == 'DONE'}
    if len(done) == len(tasks):
        return ['COMPLETE']
    result = [f'DONE {len(done)}/{len(tasks)}']
    for key, (state, _, _) in tasks.items():
        if state in ('RUN', 'REVIEW', 'DONE') and not deps[key] <= done:
            raise ValueError(f'{key}: 前置未通过 {sorted(deps[key] - done)}')
        if state in ('RUN', 'REVIEW', 'BLOCKED'):
            result.append(f'{state} {key}')
    if len(locks) > 4 or ('main' in locks and len(locks) != 1):
        raise ValueError('超过并发上限或主审关卡未独占')
    for key, (state, lock, scope) in tasks.items():
        if state != 'TODO' or not deps[key] <= done or lock in locks:
            continue
        if len(locks) >= 4 or 'main' in locks or (lock == 'main' and locks):
            break
        result.append(f'NEXT {key} [{lock}] {scope}')
        locks[lock] = key
    if not locks:
        result.append('STALLED 先解除阻塞，不可跳过审核')
    return result


if __name__ == '__main__':
    try:
        print(*queue(Path(__file__).with_name('README.md').read_text(encoding='utf-8')), sep='\n')
    except ValueError as exc:
        raise SystemExit(f'任务板无效：{exc}') from exc
