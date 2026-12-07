#!/usr/bin/env python3
"""小样本对比:磁盘顺序优先(sequential) vs 按完成期限插队(deadline)。

用法: python3 run_sample.py [--out out]
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path

from restore_service import (
    DeadlineScheduler,
    DiskGeometry,
    RestoreService,
    SequentialScheduler,
)
from restore_service.sample_workload import (
    build_cancellations,
    build_catalog,
    build_requests,
)

POLICIES = {
    "sequential": SequentialScheduler,
    "deadline": DeadlineScheduler,
}


def run_policy(name: str) -> dict:
    service = RestoreService(
        catalog=build_catalog(),
        geometry=DiskGeometry(num_blocks=128),
        scheduler=POLICIES[name](),
    )
    return service.restore(build_requests(), build_cancellations())


def fmt_request(r: dict) -> str:
    files_ok = sum(1 for f in r["files"] if f["restored"])
    crit = "".join("!" if f["critical"] and not f["in_time"] else ""
                   for f in r["files"])
    missing = ",".join(r["missing_files"]) if r["missing_files"] else "-"
    done = r["completed_at"] if r["completed_at"] is not None else "-"
    met = "✓" if r["deadline_met"] else ("-" if r["state"] == "cancelled" else "✗")
    return (f"  {r['request_id']:<4} {r['state']:<10} 完成于 {str(done):<7} "
            f"截止 {r['deadline']:<4} 按期 {met}  文件 {files_ok}/{len(r['files'])} "
            f"{crit} 缺失: {missing}")


def print_report(report: dict) -> None:
    print(f"\n=== 策略: {report['policy']} ===")
    print("请求结果 ('!' = 关键文件未在截止前恢复):")
    for r in report["requests"]:
        print(fmt_request(r))
    print("受影响的恢复请求:")
    for a in report["affected_requests"]:
        if a["type"] == "cancelled":
            print(f"  {a['request']} 于 t={a['at']} 被取消: "
                  f"在途共同块 {a['retained_shared_blocks_inflight']} 已保留给 {a['beneficiaries']}, "
                  f"待读共同块 {a['kept_pending_for_others']} 留在队列, "
                  f"独占块 {a['dropped_sole_blocks']} 被丢弃")
        elif a["type"] == "expired":
            print(f"  {a['request']} 于 t={a['at']} 过期(截止 {a['deadline']}): "
                  f"未恢复文件 {a['undelivered_files']}, "
                  f"错过的关键文件 {a['critical_files_missed'] or '无'}")
        else:
            print(f"  {a['request']} 逾期完成: 晚 {a['late_by']} (截止 {a['deadline']}), "
                  f"逾期的关键文件 {a['critical_files_late'] or '无'}")
    m = report["metrics"]
    print("指标: "
          f"总耗时 {m['makespan']}, 寻道 {m['seeks']} 次/{m['seek_time']}, "
          f"读块 {m['blocks_read']} (浪费 {m['blocks_wasted']}), "
          f"共享节省 {m['shared_read_savings']}, "
          f"一起取冷文件 {m['cold_files_cofetched']} 个/{m['cofetch_blocks_delivered']} 块, "
          f"按期 {m['deadlines_met']}/{m['deadlines_total']}, "
          f"关键文件按时 {m['critical_requests_in_time']}/{m['critical_requests_total']}")


def print_comparison(reports: dict[str, dict]) -> None:
    rows = [
        ("总耗时 makespan", "makespan"),
        ("寻道次数", "seeks"),
        ("寻道总耗时", "seek_time"),
        ("物理读块", "blocks_read"),
        ("投递块次", "blocks_delivered"),
        ("浪费读块", "blocks_wasted"),
        ("共享读节省", "shared_read_savings"),
        ("一起取冷文件(个)", "cold_files_cofetched"),
        ("一起取冷文件(块)", "cofetch_blocks_delivered"),
        ("按期完成", "deadlines_met"),
        ("关键文件全部按时(请求数)", "critical_requests_in_time"),
        ("过期请求", "requests_expired"),
    ]
    names = list(reports)
    print("\n=== 策略对比 ===")
    print(f"{'指标':<28}" + "".join(f"{n:>14}" for n in names))
    for label, key in rows:
        print(f"{label:<28}" + "".join(f"{reports[n]['metrics'][key]:>14}" for n in names))
    # 实际缺失文件(两种策略一致,取自依赖清单阶段)
    print("\n实际缺失文件(依赖清单阶段记录):")
    for r in reports[names[0]]["requests"]:
        if r["missing_files"]:
            print(f"  {r['request_id']}: {', '.join(r['missing_files'])}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", default="out", help="报告输出目录")
    args = parser.parse_args()

    reports = {name: run_policy(name) for name in POLICIES}
    for report in reports.values():
        print_report(report)
    print_comparison(reports)

    out_dir = Path(args.out)
    out_dir.mkdir(parents=True, exist_ok=True)
    for name, report in reports.items():
        (out_dir / f"report_{name}.json").write_text(
            json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    comparison = {name: r["metrics"] for name, r in reports.items()}
    comparison["missing_files"] = {
        r["request_id"]: r["missing_files"]
        for r in reports["sequential"]["requests"] if r["missing_files"]
    }
    (out_dir / "comparison.json").write_text(
        json.dumps(comparison, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"\n报告已写入 {out_dir}/")


if __name__ == "__main__":
    main()
