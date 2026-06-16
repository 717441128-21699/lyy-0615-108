#!/usr/bin/env python3
"""
并发状态机引擎运维 CLI (v4)

四个子命令:
  export-timeline   按对象批量导出时间线(终端或文件)
  run-recovery      从快照恢复并执行恢复调度(输出 RecoveryResult)
  diagnose          卡单诊断(单个对象)
  report            运行恢复调度后把统计报告导出 JSON

用法示例 (内置 demo 场景):
    python sm_cli.py diagnose --demo --object BG-DL
    python sm_cli.py export-timeline --demo --objects BG-OK,BG-DL,BG-PD
    python sm_cli.py run-recovery --demo
    python sm_cli.py report --demo --out ./report.json
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import tempfile
from typing import Any, Dict, List, Optional

from state_machine_core import State, Event, Transition, SideEffectStatus
from state_machine_impl import (
    CasStateMachine, LockStateMachine, StateMachineManager, RetryPolicy,
    SideEffectHandler,
)


ORDER_TRANSITIONS = [
    Transition(State.PENDING, Event.PAY, State.PAID),
    Transition(State.PENDING, Event.CANCEL, State.CANCELLED),
    Transition(State.PAID, Event.SHIP, State.SHIPPED),
    Transition(State.PAID, Event.APPLY_REFUND, State.REFUNDING),
    Transition(State.SHIPPED, Event.CONFIRM, State.COMPLETED),
    Transition(State.SHIPPED, Event.APPLY_REFUND, State.REFUNDING),
    Transition(State.REFUNDING, Event.COMPLETE_REFUND, State.REFUNDED),
]


# ─────────────────────────────────────────────────────────────
# Demo: 构造可直接运行的 Manager（3 个对象，模拟进程中断 / 死信 / 成功）
# ─────────────────────────────────────────────────────────────

CALLS: Dict[str, int] = {"ok": 0, "dl": 0, "pd": 0}


def _demo_pay_handler(tx: str, f: State, t: State, e: Event, ctx: Any) -> None:
    tag = ctx["tag"] if isinstance(ctx, dict) and "tag" in ctx else "x"
    CALLS[tag] = CALLS.get(tag, 0) + 1
    if tag == "dl":
        raise RuntimeError("永久故障-死信路线")


def _build_demo_manager(tmpdir: str) -> StateMachineManager:
    """把 Manager 持久化到 tmpdir 再返回路径，模拟真实快照。"""
    mgr = StateMachineManager(ORDER_TRANSITIONS, lock_mode=LockStateMachine.Mode.RELAXED)
    mgr.register_side_effect(Event.PAY, _demo_pay_handler)

    # BG-OK: 首次 fire 时失败1次
    def ok_once_fail(tx, f, t, e, c):
        CALLS["ok"] = CALLS.get("ok", 0) + 1
        if CALLS["ok"] <= 1:
            raise RuntimeError("第一次临时失败")

    sm_ok = mgr.get_or_create("BG-OK")
    sm_ok.register_side_effect(Event.PAY, ok_once_fail)
    sm_ok.fire_event(Event.PAY, context={"tag": "ok"})

    # BG-DL: 永远失败
    def dl_always(tx, f, t, e, c):
        CALLS["dl"] = CALLS.get("dl", 0) + 1
        raise RuntimeError("永久故障-死信路线")

    sm_dl = mgr.get_or_create("BG-DL")
    sm_dl.register_side_effect(Event.PAY, dl_always)
    sm_dl.fire_event(Event.PAY, context={"tag": "dl"})

    # BG-PD: PENDING 中断 (手写 entry)
    sm_pd = mgr.get_or_create("BG-PD")
    with sm_pd._lock:
        sm_pd._state = State.PAID
    pd_entry = sm_pd.transaction_log.create_entry(
        "BG-PD", State.PENDING, State.PAID, Event.PAY, {"tag": "pd"})
    assert pd_entry.status == SideEffectStatus.PENDING

    # 注册 per-event 策略（持久化后恢复时自动生效，不需 CLI 再传）
    mgr.set_retry_policy(Event.PAY, RetryPolicy(
        max_retries=2, base_backoff_ms=3, max_backoff_ms=15,
        exponential=False, jitter=False))

    mgr.persist(tmpdir)
    return mgr


def _load_manager(args: argparse.Namespace) -> StateMachineManager:
    """从快照目录恢复 Manager（demo 模式会临时造一份）。"""
    if getattr(args, "demo", False):
        tmp = tempfile.mkdtemp(prefix="sm_cli_demo_")
        _build_demo_manager(tmp)
        args.snapshot = tmp
    if not args.snapshot:
        print("错误: 必须指定 --snapshot DIR 或 --demo", file=sys.stderr)
        sys.exit(2)

    # 构造 side_effect_registry: 优先用户模块, 其次 demo 内置
    registry: Dict[Event, SideEffectHandler] = {}
    if getattr(args, "demo", False):
        registry[Event.PAY] = _demo_pay_handler
    if getattr(args, "handler_module", None):
        import importlib
        mod = importlib.import_module(args.handler_module)
        for ev_name, h in getattr(mod, "SIDE_EFFECT_REGISTRY", {}).items():
            registry[Event[ev_name]] = h

    auto = getattr(args, "auto_run_recovery", False)
    default = None
    if getattr(args, "max_retries", None) is not None:
        default = RetryPolicy(max_retries=args.max_retries,
                              base_backoff_ms=args.base_backoff_ms,
                              max_backoff_ms=args.max_backoff_ms,
                              exponential=not args.linear,
                              jitter=args.jitter)
    mgr, _ = StateMachineManager.restore(
        args.snapshot, ORDER_TRANSITIONS,
        side_effect_registry=registry,
        auto_run_recovery=auto,
        recovery_default_policy=default,
        verbose=getattr(args, "verbose", False),
    )
    return mgr


# ─────────────────────────────────────────────────────────────
# 子命令实现
# ─────────────────────────────────────────────────────────────

def cmd_export_timeline(args: argparse.Namespace) -> int:
    mgr = _load_manager(args)
    objects: List[str] = []
    if args.objects:
        objects = [o.strip() for o in args.objects.split(",") if o.strip()]
    if args.objects_file:
        with open(args.objects_file, "r", encoding="utf-8") as f:
            objects.extend([ln.strip() for ln in f if ln.strip()])
    if not objects:
        objects = [sm.object_id for sm in mgr.all_machines()]

    text = mgr.render_timeline_batch(objects)
    if args.out:
        mgr.write_timeline_to_file(objects, args.out)
        print(f"[OK] 时间线已写入 {args.out}  ({len(objects)} 个对象)")
    else:
        print(text)
    return 0


def cmd_run_recovery(args: argparse.Namespace) -> int:
    mgr = _load_manager(args)
    # 用户可以用 CLI 策略覆盖注册策略(传 per_event 参数)
    per_event_override = None
    if getattr(args, "max_retries", None) is not None:
        pol = RetryPolicy(max_retries=args.max_retries,
                          base_backoff_ms=args.base_backoff_ms,
                          max_backoff_ms=args.max_backoff_ms,
                          exponential=not args.linear,
                          jitter=args.jitter)
        per_event_override = {}
        if args.only_events:
            for en in [x.strip() for x in args.only_events.split(",") if x.strip()]:
                per_event_override[Event[en]] = pol
        else:
            for ev in Event:
                per_event_override[ev] = pol

    res = mgr.run_recovery(per_event_policies=per_event_override,
                           verbose=args.verbose)
    if getattr(args, "json_output", False):
        print(res.to_json(ensure_ascii=False))
    else:
        print(res.summary())

    if args.out:
        mgr.write_recovery_report(res, args.out)
        print(f"[OK] 报告 JSON 已写入 {args.out}")
    return 0


def cmd_diagnose(args: argparse.Namespace) -> int:
    mgr = _load_manager(args)
    out = mgr.render_diagnosis(args.object, recent_log_limit=args.limit)
    if args.json_output:
        print(json.dumps(mgr.diagnose(args.object, args.limit),
                         ensure_ascii=False, indent=2))
    else:
        print(out)
    return 0


def cmd_report(args: argparse.Namespace) -> int:
    mgr = _load_manager(args)
    res = mgr.run_recovery(verbose=args.verbose)
    if args.out:
        written = mgr.write_recovery_report(res, args.out, extra={
            "snapshot_dir": os.path.abspath(args.snapshot or "."),
            "total_objects": len(mgr.all_machines()),
            "total_logs": len(mgr.build_unified_log()),
        })
        print(f"[OK] 报告 JSON 已写入 {written}")
    if not args.out or args.stdout:
        print(res.to_json(ensure_ascii=False))
    return 0


# ─────────────────────────────────────────────────────────────
# argparse
# ─────────────────────────────────────────────────────────────

def _add_common(p: argparse.ArgumentParser) -> None:
    p.add_argument("--snapshot", type=str, default=None,
                   help="状态机快照目录 (包含 state_machines.json)")
    p.add_argument("--demo", action="store_true",
                   help="使用内置 demo 场景(临时造快照, 无需 --snapshot)")
    p.add_argument("--handler-module", type=str, default=None,
                   help="用户副作用模块名, 必须暴露 SIDE_EFFECT_REGISTRY: Dict[str, Callable]")
    p.add_argument("-v", "--verbose", action="store_true")


def _add_policy(p: argparse.ArgumentParser) -> None:
    p.add_argument("--max-retries", type=int, default=None,
                   help="覆盖所有(或 --only-events 指定事件)的最大重试次数")
    p.add_argument("--base-backoff-ms", type=float, default=50.0)
    p.add_argument("--max-backoff-ms", type=float, default=5000.0)
    p.add_argument("--linear", action="store_true", help="使用线性退避(默认指数)")
    p.add_argument("--jitter", action="store_true", help="退避加随机抖动")
    p.add_argument("--only-events", type=str, default=None,
                   help="只覆盖指定事件(逗号分隔, 如 PAY,SHIP)")


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="sm_cli",
                                description="并发状态机引擎运维 CLI v4")
    sub = p.add_subparsers(dest="cmd", required=True)

    p1 = sub.add_parser("export-timeline", help="批量导出对象时间线")
    _add_common(p1)
    p1.add_argument("--objects", type=str, default=None,
                    help="逗号分隔对象ID, 如 'A-1,A-2,BG-DL'")
    p1.add_argument("--objects-file", type=str, default=None,
                    help="每行一个对象ID的文件")
    p1.add_argument("-o", "--out", type=str, default=None, help="输出文件 (默认 stdout)")
    p1.set_defaults(func=cmd_export_timeline)

    p2 = sub.add_parser("run-recovery", help="执行恢复调度并打印统计")
    _add_common(p2)
    _add_policy(p2)
    p2.add_argument("--auto-run-recovery", action="store_true", default=False)
    p2.add_argument("--json", dest="json_output", action="store_true",
                    help="输出 JSON 而非人类可读表格")
    p2.add_argument("-o", "--out", type=str, default=None, help="同时写 JSON 报告到此文件")
    p2.set_defaults(func=cmd_run_recovery)

    p3 = sub.add_parser("diagnose", help="单对象卡单诊断")
    _add_common(p3)
    p3.add_argument("--object", type=str, required=True)
    p3.add_argument("--limit", type=int, default=5, help="最近日志条数 (默认 5)")
    p3.add_argument("--json", dest="json_output", action="store_true")
    p3.set_defaults(func=cmd_diagnose)

    p4 = sub.add_parser("report", help="跑一次恢复调度并输出 JSON 报告")
    _add_common(p4)
    _add_policy(p4)
    p4.add_argument("--auto-run-recovery", action="store_true", default=False)
    p4.add_argument("-o", "--out", type=str, default=None, help="写 JSON 报告到此文件")
    p4.add_argument("--stdout", action="store_true",
                    help="即使指定了 -o 也同时把 JSON 打到 stdout")
    p4.set_defaults(func=cmd_report)

    return p


def main(argv: Optional[List[str]] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    sys.exit(main())
