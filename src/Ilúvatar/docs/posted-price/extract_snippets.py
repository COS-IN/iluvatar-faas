#!/usr/bin/env python3
"""Extract exact, verified source slices for the PostedPrice literate document."""

from pathlib import Path
import textwrap

ROOT = Path("/home/prateeks/code/iluvatar-faas/src/Ilúvatar")
OUT = Path(__file__).resolve().parent / "snippets"
OUT.mkdir(parents=True, exist_ok=True)

SLICES = [
    # (out_name, rel_path, start_line, end_line)
    ("config_struct.rs", "iluvatar_worker_library/src/worker_api/worker_config.rs", 513, 561),
    ("stage_a_trait.rs", "iluvatar_worker_library/src/services/invocation/queueing/congestion_pricing.rs", 81, 148),
    ("stage_a_l0.rs", "iluvatar_worker_library/src/services/invocation/queueing/congestion_pricing.rs", 206, 274),
    ("stage_a_l1_core.rs", "iluvatar_worker_library/src/services/invocation/queueing/congestion_pricing.rs", 415, 480),
    ("stage_a_l1_update.rs", "iluvatar_worker_library/src/services/invocation/queueing/congestion_pricing.rs", 528, 569),
    ("stage_a_l2_observer.rs", "iluvatar_worker_library/src/services/invocation/queueing/congestion_pricing.rs", 798, 908),
    ("stage_b_unit_pricer.rs", "iluvatar_worker_library/src/services/invocation/queueing/congestion_pricing.rs", 987, 1028),
    ("stage_c_speed_detect.rs", "iluvatar_worker_library/src/services/invocation/queueing/congestion_pricing.rs", 1077, 1127),
    ("stage_c_inv_price.rs", "iluvatar_worker_library/src/services/invocation/queueing/congestion_pricing.rs", 1129, 1184),
    ("stage_c_express.rs", "iluvatar_worker_library/src/services/invocation/queueing/congestion_pricing.rs", 2135, 2188),
    ("stage_c_rank_domains.rs", "iluvatar_worker_library/src/services/invocation/queueing/congestion_pricing.rs", 2235, 2371),
    ("queue_pooled.rs", "iluvatar_worker_library/src/services/invocation/queueing/congestion_pricing.rs", 1735, 1756),
    ("queue_aging_snap.rs", "iluvatar_worker_library/src/services/invocation/queueing/congestion_pricing.rs", 1786, 1833),
    ("queue_nonhol_pop.rs", "iluvatar_worker_library/src/services/invocation/queueing/congestion_pricing.rs", 2425, 2515),
    ("raii_guards.rs", "iluvatar_worker_library/src/services/invocation/queueing/congestion_pricing.rs", 1310, 1415),
    ("invoke_monitor.rs", "iluvatar_worker_library/src/services/invocation/cpu_q_invoke.rs", 179, 268),
    ("invoke_feedback.rs", "iluvatar_worker_library/src/services/invocation/cpu_q_invoke.rs", 575, 665),
    ("invoke_postexec.rs", "iluvatar_worker_library/src/services/invocation/cpu_q_invoke.rs", 687, 730),
    ("docker_port_fix.rs", "iluvatar_worker_library/src/services/containers/docker/docker.rs", 320, 412),
    ("cpu_overcommit.rs", "iluvatar_worker_library/src/services/resources/cpu.rs", 542, 571),
    ("cpu_eevdf_nice.rs", "iluvatar_worker_library/src/services/resources/cpu.rs", 356, 426),
    ("bpf_pick_idle.c", "iluvatar_finesched/src/bpf/utils.bpf.c", 173, 217),
    ("bpf_select_cpu.c", "iluvatar_finesched/src/bpf/finesched.bpf.c", 494, 537),
    ("bpf_enqueue_vtime.c", "iluvatar_finesched/src/bpf/utils.bpf.c", 1801, 1844),
    ("bpf_dispatch_steal.c", "iluvatar_finesched/src/bpf/finesched.bpf.c", 562, 613),
]

for out_name, rel_path, start, end in SLICES:
    src = ROOT / rel_path
    lines = src.read_text(encoding="utf-8").splitlines()
    chunk = lines[start - 1 : end]
    dedented = textwrap.dedent("\n".join(chunk))
    # Normalize non-ASCII glyphs inside comments for clean LaTeX listings output
    dedented = dedented.replace("β", "beta").replace("ú", "u").replace("—", "--")
    header = f"// {rel_path}:L{start}-L{end}\n"
    (OUT / out_name).write_text(header + dedented + "\n", encoding="utf-8")

print(f"Extracted {len(SLICES)} snippets into {OUT}")
